// Package adminapi is the HTTP API that creates, changes and deletes client
// definitions.
package adminapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"

	"golang.org/x/crypto/bcrypt"

	"github.com/taumatix/natsmqtt5/internal/domains/auth/clients"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/clients/kvstore"
)

// maxBody bounds a request; a definition with every list full fits well inside.
const maxBody = 1 << 20

// Store is where the API keeps definitions.
type Store interface {
	Get(ctx context.Context, name string) (clients.Client, uint64, error)
	Put(ctx context.Context, c clients.Client, revision uint64) (uint64, error)
	Delete(ctx context.Context, name string, revision uint64) error
}

// Handler serves /v1/clients.
type Handler struct {
	Store    Store
	Registry *clients.Registry
	// TokenFile holds the bearer token, read at each request so that rotating
	// it needs no signal. Empty accepts no token.
	TokenFile string
	// Created is told of a name that did not exist, so that nothing left from
	// an earlier client of that name is inherited.
	Created func(ctx context.Context, name string) error
	Logger  *slog.Logger
}

// view is a definition as the API shows it: never with its hash.
type view struct {
	clients.Client
	Password *passwordView `json:"password,omitempty"`
	Source   string        `json:"source"`
	// Active is false for a definition that is not in force, and Reason says why.
	Active   bool   `json:"active"`
	Reason   string `json:"reason,omitempty"`
	Revision uint64 `json:"revision,omitempty"`
}

type passwordView struct {
	Set bool `json:"set"`
}

// input is a definition as a caller writes it.
type input struct {
	clients.Client
	Password *struct {
		// Value is the password, hashed here. Hash is a bcrypt hash made by
		// the caller. Neither keeps the stored one.
		Value string `json:"value"`
		Hash  string `json:"hash"`
	} `json:"password"`
}

func viewOf(s clients.State) view {
	v := view{Client: s.Client, Source: s.Source.String(), Active: s.Rejected == "", Reason: s.Rejected}
	if s.Client.Password != nil {
		v.Password = &passwordView{Set: true}
	}
	return v
}

// Routes serves the API. Every request is authenticated before it is routed: a
// client certificate the listener verified against the admin CA is enough, and
// without one the bearer token is required.
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/clients", h.list)
	mux.HandleFunc("GET /v1/clients/{name}", h.get)
	mux.HandleFunc("PUT /v1/clients/{name}", h.put)
	mux.HandleFunc("DELETE /v1/clients/{name}", h.delete)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !h.authorized(r) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			fail(w, http.StatusUnauthorized, "authentication required")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (h *Handler) authorized(r *http.Request) bool {
	if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 {
		return true
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || h.TokenFile == "" {
		return false
	}
	want, err := ReadToken(h.TokenFile)
	if err != nil {
		h.Logger.Error("could not read the admin token", "error", err)
		return false
	}
	// Digests, so the comparison takes the same time whatever the lengths.
	a, b := sha256.Sum256([]byte(token)), sha256.Sum256([]byte(want))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

// minTokenLen refuses a token short enough to guess.
const minTokenLen = 16

// ReadToken reads a bearer token from path.
func ReadToken(path string) (string, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the path is the operator's -admin-token-file
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(raw))
	if len(token) < minTokenLen {
		return "", errors.New("the admin token is shorter than 16 characters")
	}
	return token, nil
}

// states of one name, the API's own first.
func (h *Handler) find(name string) (found []clients.State) {
	for _, s := range h.Registry.States() {
		if s.Client.Name == name {
			found = append(found, s)
		}
	}
	return found
}

func (h *Handler) list(w http.ResponseWriter, _ *http.Request) {
	items := []view{}
	for _, s := range h.Registry.States() {
		items = append(items, viewOf(s))
	}
	reply(w, http.StatusOK, map[string]any{"clients": items})
}

// get answers from the store for the API's own definitions, so that a caller
// reads what it just wrote before the watch has delivered it.
func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c, rev, err := h.Store.Get(r.Context(), name)
	switch {
	case err == nil:
		v := viewOf(clients.State{Client: c, Source: clients.API, Rejected: h.Registry.Check(clients.API, c)})
		v.Revision = rev
		w.Header().Set("ETag", etag(rev))
		reply(w, http.StatusOK, v)
		return
	case !errors.Is(err, kvstore.ErrNotFound):
		h.unavailable(w, err)
		return
	}
	for _, s := range h.find(name) {
		if s.Source != clients.API {
			reply(w, http.StatusOK, viewOf(s))
			return
		}
	}
	fail(w, http.StatusNotFound, "no such client")
}

// writable refuses a write the API cannot own.
func (h *Handler) writable(w http.ResponseWriter, name string) bool {
	for _, s := range h.find(name) {
		if s.Source == clients.Kubernetes {
			fail(w, http.StatusConflict, "this client is a Kubernetes resource; change it there")
			return false
		}
	}
	return true
}

// expected is the revision a conditional request names, and whether it named one.
func expected(w http.ResponseWriter, r *http.Request) (uint64, bool, bool) {
	raw := r.Header.Get("If-Match")
	if raw == "" {
		return 0, false, true
	}
	rev, err := strconv.ParseUint(strings.Trim(raw, `"`), 10, 64)
	if err != nil || rev == 0 {
		fail(w, http.StatusBadRequest, "If-Match holds the ETag of a GET")
		return 0, false, false
	}
	return rev, true, true
}

func etag(rev uint64) string { return `"` + strconv.FormatUint(rev, 10) + `"` }

func (h *Handler) put(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	want, conditional, ok := expected(w, r)
	if !ok || !h.writable(w, name) {
		return
	}
	var in input
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		fail(w, http.StatusBadRequest, "the body is not a client definition: "+err.Error())
		return
	}
	if _, err := dec.Token(); err != io.EOF {
		fail(w, http.StatusBadRequest, "the body holds more than one value")
		return
	}
	if in.Name != "" && in.Name != name {
		fail(w, http.StatusBadRequest, "the name in the body differs from the one in the path")
		return
	}
	c := in.Client
	c.Name = name

	old, rev, err := h.Store.Get(r.Context(), name)
	switch {
	case errors.Is(err, kvstore.ErrNotFound):
		rev = 0
	case err != nil:
		h.unavailable(w, err)
		return
	}
	if r.Header.Get("If-None-Match") == "*" && rev != 0 {
		fail(w, http.StatusPreconditionFailed, "the client already exists")
		return
	}
	if conditional && want != rev {
		fail(w, http.StatusPreconditionFailed, "the client is at another revision")
		return
	}
	if p := in.Password; p != nil {
		c.Password = &clients.Password{Hash: p.Hash}
		switch {
		case p.Value != "" && p.Hash != "":
			fail(w, http.StatusBadRequest, "set password.value or password.hash, not both")
			return
		case p.Value != "":
			hash, err := bcrypt.GenerateFromPassword([]byte(p.Value), bcrypt.DefaultCost)
			if err != nil {
				fail(w, http.StatusBadRequest, err.Error())
				return
			}
			c.Password.Hash = string(hash)
		case p.Hash == "" && old.Password != nil:
			c.Password.Hash = old.Password.Hash
		case p.Hash == "":
			fail(w, http.StatusBadRequest, "set password.value or password.hash")
			return
		}
	}
	if err := c.Validate(); err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	if reason := h.Registry.Check(clients.API, c); reason != "" {
		fail(w, http.StatusConflict, reason)
		return
	}
	if rev == 0 && h.Created != nil {
		if err := h.Created(r.Context(), name); err != nil {
			h.unavailable(w, err)
			return
		}
	}
	next, err := h.Store.Put(r.Context(), c, rev)
	if errors.Is(err, kvstore.ErrConflict) {
		fail(w, http.StatusPreconditionFailed, err.Error())
		return
	}
	if err != nil {
		h.unavailable(w, err)
		return
	}
	h.Logger.Info("client definition written", "name", name, "revision", next, "remote", r.RemoteAddr)
	status := http.StatusOK
	if rev == 0 {
		status = http.StatusCreated
	}
	v := viewOf(clients.State{Client: c, Source: clients.API})
	v.Revision = next
	w.Header().Set("ETag", etag(next))
	reply(w, status, v)
}

func (h *Handler) delete(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	want, conditional, ok := expected(w, r)
	if !ok || !h.writable(w, name) {
		return
	}
	_, rev, err := h.Store.Get(r.Context(), name)
	if errors.Is(err, kvstore.ErrNotFound) {
		fail(w, http.StatusNotFound, "no such client")
		return
	}
	if err != nil {
		h.unavailable(w, err)
		return
	}
	if conditional && want != rev {
		fail(w, http.StatusPreconditionFailed, "the client is at another revision")
		return
	}
	if err := h.Store.Delete(r.Context(), name, rev); errors.Is(err, kvstore.ErrConflict) {
		fail(w, http.StatusPreconditionFailed, err.Error())
		return
	} else if err != nil {
		h.unavailable(w, err)
		return
	}
	h.Logger.Info("client definition deleted", "name", name, "remote", r.RemoteAddr)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) unavailable(w http.ResponseWriter, err error) {
	h.Logger.Warn("admin API: the store failed", "error", err)
	fail(w, http.StatusServiceUnavailable, "the store is unavailable")
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func fail(w http.ResponseWriter, status int, message string) {
	reply(w, status, map[string]string{"error": message})
}
