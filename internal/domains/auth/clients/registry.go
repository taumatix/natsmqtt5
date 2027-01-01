package clients

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"golang.org/x/crypto/bcrypt"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/credentials"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// Source is where a definition came from. A lower one wins a name or a Client
// Identifier that two of them claim.
type Source int

const (
	// Kubernetes is the custom resources.
	Kubernetes Source = iota
	// API is the admin API's store.
	API
	sources
)

func (s Source) String() string {
	if s == Kubernetes {
		return "kubernetes"
	}
	return "api"
}

// Static is what the command was started with, which keeps working beside the
// definitions and wins over them.
type Static struct {
	// Passwords is the password file and client CA authenticator; nil without either.
	Passwords *credentials.Authenticator
	// Rules is the rules file; nil without one. ClientIDGrants is its
	// identifier rules.
	Rules          auth.Authorizer
	ClientIDGrants func(identity string) (prefixes, exacts []string)
}

// Change is what a new set of definitions takes away from connected clients.
type Change struct {
	// Removed names no longer exist: their sessions end.
	Removed []string
	// Revoked names have another credential, or are disabled: they reconnect.
	Revoked []string
	// Permissions is set when somebody's topic filters changed.
	Permissions bool
}

func (c Change) empty() bool {
	return len(c.Removed) == 0 && len(c.Revoked) == 0 && !c.Permissions
}

// State is a definition and whether it is in force.
type State struct {
	Client Client
	Source Source
	// Rejected says why the definition is not in force, "" when it is.
	Rejected string
}

type entry struct {
	client     Client
	source     Source
	revocation *auth.Revocation
}

// Registry is an [auth.Authenticator] and [auth.Authorizer] over the definitions
// of every source and the static files. It is safe for concurrent use.
type Registry struct {
	static Static
	// allowUndefinedCertificates accepts a verified certificate no definition
	// names, as a broker without definitions does.
	allowUndefinedCertificates bool

	// apply serialises updates, so their Changes are applied in order.
	apply    sync.Mutex
	onChange func(Change)

	mu       sync.RWMutex
	defs     [sources]map[string]Client
	active   map[string]*entry
	rejected [sources]map[string]string
	// removed names stay denied until defined again, whatever the static
	// fallback would say about an identity it does not know.
	removed map[string]bool
	// held names are still written in a source but not in force: their sessions
	// are kept until the definition is mended or deleted.
	held map[string]bool
	// undefined are the certificate identities accepted without a definition,
	// so that one arriving can close their connections.
	undefined map[string]*auth.Revocation
}

// NewRegistry returns an empty registry: until a definition arrives, only the
// static users can connect.
func NewRegistry(static Static, allowUndefinedCertificates bool) *Registry {
	r := &Registry{
		static: static, allowUndefinedCertificates: allowUndefinedCertificates,
		active: map[string]*entry{}, removed: map[string]bool{},
		held: map[string]bool{}, undefined: map[string]*auth.Revocation{},
	}
	for s := range r.defs {
		r.defs[s], r.rejected[s] = map[string]Client{}, map[string]string{}
	}
	return r
}

// OnChange sets what is told about each update that takes something away. It is
// called outside the registry's lock, one update at a time.
func (r *Registry) OnChange(f func(Change)) {
	r.apply.Lock()
	defer r.apply.Unlock()
	r.onChange = f
}

// Replace installs the whole set of one source.
func (r *Registry) Replace(source Source, defs []Client) {
	next := make(map[string]Client, len(defs))
	for _, d := range defs {
		next[d.Name] = d
	}
	r.update(func() { r.defs[source] = next })
}

// Recompute re-checks the definitions against the static files, after those
// were reloaded.
func (r *Registry) Recompute() { r.update(func() {}) }

func (r *Registry) update(mutate func()) {
	r.apply.Lock()
	defer r.apply.Unlock()

	r.mu.Lock()
	mutate()
	change, revoke := r.rebuildLocked()
	r.mu.Unlock()

	for _, v := range revoke {
		v.revocation.Revoke(v.end)
	}
	if r.onChange != nil && !change.empty() {
		r.onChange(change)
	}
}

type revoking struct {
	revocation *auth.Revocation
	end        bool
}

func (r *Registry) rebuildLocked() (Change, []revoking) {
	next := map[string]*entry{}
	owned := newOwners(r.static)
	anonymous := ""
	for s := range r.defs {
		r.rejected[s] = map[string]string{}
		for _, name := range slices.Sorted(maps.Keys(r.defs[s])) {
			c := r.defs[s][name]
			reason := r.admit(&c, Source(s), next, owned, anonymous)
			if reason != "" {
				r.rejected[s][name] = reason
				continue
			}
			if c.Anonymous {
				anonymous = name
			}
			next[name] = &entry{client: c, source: Source(s)}
			owned.add(&c)
		}
	}

	var change Change
	var revoke []revoking
	for name, old := range r.active {
		now, kept := next[name]
		switch {
		case !kept && r.definedLocked(name):
			// Still written somewhere, but no longer in force: the client is
			// turned away and keeps its session until somebody fixes it.
			change.Revoked = append(change.Revoked, name)
			revoke = append(revoke, revoking{old.revocation, false})
			r.held[name] = true
		case !kept:
			change.Removed = append(change.Removed, name)
			revoke = append(revoke, revoking{old.revocation, true})
			// A certificate that may connect undefined does so again, on this
			// broker as on one that never saw the definition.
			if !r.allowUndefinedCertificates || old.client.Certificate == nil {
				r.removed[name] = true
			}
		case old.client.UID != now.client.UID:
			// Deleted and created again between two looks at the source.
			change.Removed = append(change.Removed, name)
			revoke = append(revoke, revoking{old.revocation, true})
		case !old.client.sameCredential(&now.client):
			change.Revoked = append(change.Revoked, name)
			revoke = append(revoke, revoking{old.revocation, false})
		default:
			now.revocation = old.revocation
			change.Permissions = change.Permissions || !old.client.samePermissions(&now.client)
		}
	}
	for name, e := range next {
		if e.revocation == nil {
			e.revocation = auth.NewRevocation()
		}
		delete(r.removed, name)
		delete(r.held, name)
	}
	for name := range r.held {
		if !r.definedLocked(name) {
			delete(r.held, name)
			change.Removed = append(change.Removed, name)
		}
	}
	// A name that is now written somewhere is no longer an undefined one.
	for name, revocation := range r.undefined {
		if r.definedLocked(name) {
			delete(r.undefined, name)
			change.Revoked = append(change.Revoked, name)
			revoke = append(revoke, revoking{revocation, false})
		}
	}
	r.active = next
	slices.Sort(change.Removed)
	slices.Sort(change.Revoked)
	return change, revoke
}

func (r *Registry) definedLocked(name string) bool {
	for s := range r.defs {
		if _, ok := r.defs[s][name]; ok {
			return true
		}
	}
	return false
}

// admit says why c cannot be in force beside what already is, "" when it can.
func (r *Registry) admit(c *Client, source Source, next map[string]*entry, owned *owners, anonymous string) string {
	if err := c.Validate(); err != nil {
		return err.Error()
	}
	if e, ok := next[c.Name]; ok {
		return fmt.Sprintf("the %s source already defines this name", e.source)
	}
	if p := r.static.Passwords; p != nil && p.HasUser(c.Name) {
		return "the password file already has a user of this name"
	}
	if c.Anonymous && anonymous != "" {
		return fmt.Sprintf("%q is already the anonymous definition", anonymous)
	}
	if other := owned.overlap(c); other != "" {
		return fmt.Sprintf("its Client Identifiers overlap those of %q, which could resume its sessions", other)
	}
	return ""
}

// Check says why c would not be in force if source held it, "" when it would.
func (r *Registry) Check(source Source, c Client) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	next := map[string]*entry{}
	owned := newOwners(r.static)
	anonymous := ""
	for name, e := range r.active {
		if name == c.Name && e.source >= source {
			continue // what c would replace or outrank
		}
		next[name] = e
		owned.add(&e.client)
		if e.client.Anonymous {
			anonymous = name
		}
	}
	return r.admit(&c, source, next, owned, anonymous)
}

// States lists every definition, in force or not, by name and source.
func (r *Registry) States() []State {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []State
	for s := range r.defs {
		for name, c := range r.defs[s] {
			out = append(out, State{Client: c, Source: Source(s), Rejected: r.rejected[s][name]})
		}
	}
	slices.SortFunc(out, func(a, b State) int {
		if n := strings.Compare(a.Client.Name, b.Client.Name); n != 0 {
			return n
		}
		return int(a.Source - b.Source)
	})
	return out
}

// lookup is the definition in force for name, or nil.
func (r *Registry) lookup(name string) *entry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.active[name]
}

func (r *Registry) anonymousEntry() *entry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, e := range r.active {
		if e.client.Anonymous {
			return e
		}
	}
	return nil
}

// dummyHash makes an unknown user cost what a wrong password does.
var dummyHash, _ = bcrypt.GenerateFromPassword([]byte("natsmqtt5"), bcrypt.DefaultCost)

// Authenticate implements [auth.Authenticator].
func (r *Registry) Authenticate(ctx context.Context, req *auth.AuthRequest) (*auth.AuthResult, error) {
	if req.Username != "" || req.Password != nil {
		return r.byPassword(ctx, req)
	}
	if name, presented := credentials.CertificateIdentity(req.TLS); presented {
		return r.byCertificate(ctx, req, name)
	}
	e := r.anonymousEntry()
	if e == nil || e.client.Disabled {
		return nil, &auth.ConnectError{Code: packet.NotAuthorized}
	}
	return r.accept(e, req.ClientID)
}

func (r *Registry) byPassword(ctx context.Context, req *auth.AuthRequest) (*auth.AuthResult, error) {
	refused := &auth.ConnectError{Code: packet.BadUserNameOrPassword}
	if p := r.static.Passwords; p != nil && p.HasUser(req.Username) {
		return r.byStatic(ctx, req)
	}
	e := r.lookup(req.Username)
	// A digest is compared in no time, so it pays what a hash or an unknown
	// user costs: response time would otherwise name the users.
	if e == nil || e.client.Password == nil || len(e.client.Password.SHA256) > 0 {
		_ = bcrypt.CompareHashAndPassword(dummyHash, req.Password)
	}
	if e == nil || e.client.Password == nil {
		return nil, refused
	}
	if !e.client.Password.matches(req.Password) || e.client.Disabled {
		return nil, refused
	}
	return r.accept(e, req.ClientID)
}

func (p *Password) matches(password []byte) bool {
	if len(p.SHA256) > 0 {
		sum := sha256.Sum256(password)
		return password != nil && subtle.ConstantTimeCompare(sum[:], p.SHA256) == 1
	}
	return bcrypt.CompareHashAndPassword([]byte(p.Hash), password) == nil
}

func (r *Registry) byCertificate(ctx context.Context, req *auth.AuthRequest, name string) (*auth.AuthResult, error) {
	refused := &auth.ConnectError{Code: packet.NotAuthorized}
	if e := r.lookup(name); e != nil {
		if e.client.Certificate == nil || e.client.Disabled {
			return nil, refused
		}
		return r.accept(e, req.ClientID)
	}
	if !r.allowUndefinedCertificates || r.static.Passwords == nil {
		return nil, refused
	}
	revocation := r.undefinedRevocation(name)
	if revocation == nil {
		return nil, refused
	}
	res, err := r.byStatic(ctx, req)
	if err != nil {
		return nil, err
	}
	res.Revocation, res.OwnSessionsOnly = revocation, true
	return res, nil
}

// undefinedRevocation is the handle of a certificate identity nothing defines,
// nil when one does or did. One lock for the check and the handle, so that a
// definition arriving meanwhile closes the connection.
func (r *Registry) undefinedRevocation(name string) *auth.Revocation {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.removed[name] || r.definedLocked(name) {
		return nil
	}
	if r.undefined[name] == nil {
		r.undefined[name] = auth.NewRevocation()
	}
	return r.undefined[name]
}

// byStatic asks the static authenticator, and then refuses an identifier a
// definition owns.
func (r *Registry) byStatic(ctx context.Context, req *auth.AuthRequest) (*auth.AuthResult, error) {
	res, err := r.static.Passwords.Authenticate(ctx, req)
	if err != nil || req.ClientID == "" || r.static.Passwords.AnyClientID {
		return res, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for name, e := range r.active {
		if name != res.Identity && owns(&e.client, req.ClientID) {
			return nil, &auth.ConnectError{Code: packet.ClientIdentifierNotValid,
				Reason: "the Client Identifier belongs to another client"}
		}
	}
	return res, nil
}

// accept applies the definition's Client Identifiers to an authenticated CONNECT.
func (r *Registry) accept(e *entry, clientID string) (*auth.AuthResult, error) {
	c := &e.client
	res := &auth.AuthResult{Identity: c.Name, Revocation: e.revocation, Instance: c.UID}
	prefixes, _ := c.idGrants()
	switch {
	case clientID == "":
		switch {
		case c.ClientIDs.Any:
			res.AssignClientID = c.Name + "-" + randomSuffix()
		case len(prefixes) > 0:
			res.AssignClientID = prefixes[0] + randomSuffix()
		default:
			return nil, &auth.ConnectError{Code: packet.ClientIdentifierNotValid,
				Reason: "this client has fixed Client Identifiers; send one"}
		}
	case c.ClientIDs.Any:
		// Not every owner can be listed (an undefined certificate, a definition
		// that is not in force), so the session itself is checked too.
		res.OwnSessionsOnly = true
		if r.ownedByAnother(c.Name, clientID) {
			return nil, &auth.ConnectError{Code: packet.ClientIdentifierNotValid,
				Reason: "the Client Identifier belongs to another client"}
		}
	case !owns(c, clientID):
		return nil, &auth.ConnectError{Code: packet.ClientIdentifierNotValid,
			Reason: "the Client Identifier is not one this client may use"}
	}
	return res, nil
}

func (r *Registry) ownedByAnother(name, clientID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for other, e := range r.active {
		if other != name && owns(&e.client, clientID) {
			return true
		}
	}
	if p := r.static.Passwords; p != nil {
		for _, user := range p.UserNames() {
			prefixes, exacts := staticGrants(r.static, user)
			if user != name && covers(prefixes, exacts, clientID) {
				return true
			}
		}
	}
	return false
}

// Authorize implements [auth.Authorizer]. A defined client has its definition's
// filters; a static identity has the rules file, or everything without one.
func (r *Registry) Authorize(ctx context.Context, req *auth.AuthzRequest) error {
	denied := fmt.Errorf("clients: %s %q not granted to %q", req.Action, req.Topic, req.Identity)
	r.mu.RLock()
	e, removed := r.active[req.Identity], r.removed[req.Identity] || r.definedLocked(req.Identity)
	r.mu.RUnlock()
	static := r.static.Passwords != nil && r.static.Passwords.HasUser(req.Identity)
	switch {
	case e != nil && !static:
		if e.client.Disabled || !e.client.grants().Allows(req) {
			return denied
		}
		return nil
	case removed && !static:
		return denied
	case static || r.allowUndefinedCertificates && req.Identity != "" && r.static.Passwords != nil:
		if r.static.Rules == nil {
			return nil
		}
		return r.static.Rules.Authorize(ctx, req)
	}
	return errors.Join(denied, errors.New("no definition for this identity"))
}

func owns(c *Client, clientID string) bool {
	prefixes, exacts := c.idGrants()
	return covers(prefixes, exacts, clientID)
}

func covers(prefixes, exacts []string, clientID string) bool {
	return slices.Contains(exacts, clientID) ||
		slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(clientID, p) })
}

func staticGrants(s Static, user string) (prefixes, exacts []string) {
	if s.ClientIDGrants != nil {
		return s.ClientIDGrants(user)
	}
	return []string{user + "-"}, []string{user}
}

// owners finds two identities that may use one Client Identifier.
type owners struct{ prefixes, exacts map[string]string }

func newOwners(s Static) *owners {
	o := &owners{prefixes: map[string]string{}, exacts: map[string]string{}}
	if s.Passwords != nil && !s.Passwords.AnyClientID {
		for _, user := range s.Passwords.UserNames() {
			p, e := staticGrants(s, user)
			o.put(user, p, e)
		}
	}
	return o
}

func (o *owners) add(c *Client) {
	p, e := c.idGrants()
	o.put(c.Name, p, e)
}

func (o *owners) put(owner string, prefixes, exacts []string) {
	for _, p := range prefixes {
		o.prefixes[p] = owner
	}
	for _, e := range exacts {
		o.exacts[e] = owner
	}
}

// overlap is an owner of an identifier c would also own, "" when none.
func (o *owners) overlap(c *Client) string {
	prefixes, exacts := c.idGrants()
	hit := func(owner string) bool { return owner != "" && owner != c.Name }
	for _, e := range exacts {
		if hit(o.exacts[e]) {
			return o.exacts[e]
		}
		for p, owner := range o.prefixes {
			if strings.HasPrefix(e, p) && hit(owner) {
				return owner
			}
		}
	}
	for _, mine := range prefixes {
		for e, owner := range o.exacts {
			if strings.HasPrefix(e, mine) && hit(owner) {
				return owner
			}
		}
		for p, owner := range o.prefixes {
			if (strings.HasPrefix(p, mine) || strings.HasPrefix(mine, p)) && hit(owner) {
				return owner
			}
		}
	}
	return ""
}

func randomSuffix() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
