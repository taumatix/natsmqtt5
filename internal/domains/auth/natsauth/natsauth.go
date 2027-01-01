// Package natsauth authenticates MQTT clients with the NATS server itself: each
// client's credentials open a NATS connection, and the server that would have
// checked them for its own MQTT listener checks them here. Users and their
// passwords, tokens, bearer JWTs, auth callout and no_auth_user need no second
// copy in the broker, and clients change nothing.
//
// The account and permissions come from $SYS.REQ.USER.INFO on that connection.
// A user whose permissions are restricted must be allowed to publish to it and to
// subscribe to _INBOX.>.
package natsauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
)

const (
	userInfoSubject = "$SYS.REQ.USER.INFO"
	timeout         = 5 * time.Second
)

// Auth is both the broker's Authenticator and its Authorizer.
type Auth struct {
	url    string
	opts   []nats.Option
	codec  topic.Codec
	logger *slog.Logger

	// account is the broker's own. A client of another account is refused: the
	// broker's connection, and so the client's messages, are in this one.
	account string

	mu      sync.Mutex
	clients map[string]*grant
}

// grant is what nats-server said about one connected principal, kept while a
// connection uses it.
type grant struct {
	permissions permissions
	uses        int
}

type permissions struct {
	Publish   *subjects `json:"publish"`
	Subscribe *subjects `json:"subscribe"`
}

type subjects struct {
	Allow []string `json:"allow"`
	Deny  []string `json:"deny"`
}

type userInfo struct {
	Data struct {
		User        string       `json:"user"`
		Account     string       `json:"account"`
		Permissions *permissions `json:"permissions"`
	} `json:"data"`
	Error *struct {
		Description string `json:"description"`
	} `json:"error"`
}

// New authenticates against servers, a NATS URL or a comma-separated list. opts
// carry what any connection to them needs (their CA), and none of the broker's own
// credentials. account is the broker's, from Account.
func New(servers string, opts []nats.Option, account string, names Naming, logger *slog.Logger) *Auth {
	return &Auth{
		url: withoutUserInfo(servers), opts: opts, account: account, logger: logger, clients: map[string]*grant{},
		codec: topic.Codec{Escape: names.Escape, Bare: names.Bare, Allow: names.Allow},
	}
}

// Naming is how the broker turns topics into subjects, which permissions are
// written about: no subject prefix (Bare), escaped NATS wildcards, and the $
// levels admitted.
type Naming struct {
	Escape, Bare bool
	Allow        []string
}

// withoutUserInfo removes the credentials from each URL. They are the broker's:
// a client that sent none would otherwise log in with them.
func withoutUserInfo(servers string) string {
	each := strings.Split(servers, ",")
	for i, s := range each {
		s = strings.TrimSpace(s)
		scheme, rest, found := strings.Cut(s, "://")
		if !found {
			scheme, rest = "nats", s
		}
		if at := strings.LastIndexByte(rest, '@'); at >= 0 {
			rest = rest[at+1:]
		}
		each[i] = scheme + "://" + rest
	}
	return strings.Join(each, ",")
}

// Account is the account a connection is in.
func Account(ctx context.Context, nc *nats.Conn) (string, error) {
	info, err := lookUp(ctx, nc)
	if err != nil {
		return "", err
	}
	return info.Data.Account, nil
}

func lookUp(ctx context.Context, nc *nats.Conn) (*userInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	m, err := nc.RequestWithContext(ctx, userInfoSubject, nil)
	if err != nil {
		return nil, fmt.Errorf("asking nats-server about the user (a user with restricted permissions needs "+
			"publish on %s and subscribe on _INBOX.>): %w", userInfoSubject, err)
	}
	var info userInfo
	if err := json.Unmarshal(m.Data, &info); err != nil {
		return nil, fmt.Errorf("reading nats-server's answer about the user: %w", err)
	}
	if info.Error != nil || info.Data.Account == "" {
		return nil, fmt.Errorf("nats-server did not say which account the user is in: %s", m.Data)
	}
	return &info, nil
}

// Authenticate opens a NATS connection with the client's credentials and keeps it
// for as long as the MQTT connection, so that a credential nats-server withdraws
// ends the client's connection too.
func (a *Auth) Authenticate(ctx context.Context, req *auth.AuthRequest) (*auth.AuthResult, error) {
	revocation := auth.NewRevocation()
	nc, err := a.connect(req.Username, string(req.Password), revocation)
	if err != nil {
		if errors.Is(err, nats.ErrAuthorization) || errors.Is(err, nats.ErrAuthExpired) {
			code := packet.NotAuthorized
			if req.Username != "" {
				code = packet.BadUserNameOrPassword
			}
			return nil, &auth.ConnectError{Code: code}
		}
		a.logger.Warn("could not ask nats-server to authenticate a client", "client_id", req.ClientID, "error", err)
		return nil, &auth.ConnectError{Code: packet.ServerUnavailable}
	}
	info, err := lookUp(ctx, nc)
	if err == nil && info.Data.Account != a.account {
		err = fmt.Errorf("the user is in account %q and this broker serves %q", info.Data.Account, a.account)
	}
	if err != nil {
		nc.Close()
		a.logger.Warn("refusing a client", "client_id", req.ClientID, "user", req.Username, "error", err)
		return nil, &auth.ConnectError{Code: packet.NotAuthorized}
	}

	identity := info.Data.User
	key := identity + "\x00" + req.ClientID
	g := a.hold(key, info.Data.Permissions)
	var once sync.Once
	return &auth.AuthResult{
		Identity:   identity,
		Revocation: revocation,
		Release: func() {
			once.Do(func() {
				nc.SetClosedHandler(nil) // closing it here is not the server withdrawing it
				nc.Close()
				a.release(key, g)
			})
		},
	}, nil
}

// connect tries the credentials the ways nats-server's MQTT listener reads them:
// a JWT or a token in the password, or a user name and password.
func (a *Auth) connect(user, password string, revocation *auth.Revocation) (*nats.Conn, error) {
	base := append([]nats.Option{
		nats.Name("natsmqtt5 client authentication"),
		nats.Timeout(timeout),
		// A server restart is not a withdrawal: reconnect. nats.go gives up, and
		// closes, when the server refuses the credential twice.
		nats.MaxReconnects(-1),
		nats.ClosedHandler(func(*nats.Conn) { revocation.Revoke(false) }),
	}, a.opts...)
	dial := func(credential ...nats.Option) (*nats.Conn, error) {
		return nats.Connect(a.url, append(base, credential...)...)
	}
	switch {
	case isJWT(password):
		// A bearer token: the server takes it without a signed challenge, which an
		// MQTT client could not give it either.
		// The user name and password go too: a server without JWTs ignores the JWT
		// field, and with nothing else would treat the client as anonymous and give
		// it no_auth_user, whatever it had sent.
		return dial(nats.UserInfo(user, password), nats.UserJWT(
			func() (string, error) { return password, nil },
			func([]byte) ([]byte, error) { return nil, nil },
		))
	case user == "" && password == "":
		return dial() // no_auth_user, or a server that asks for nothing
	}
	nc, err := dial(nats.UserInfo(user, password))
	if errors.Is(err, nats.ErrAuthorization) && password != "" {
		return dial(nats.Token(password))
	}
	return nc, err
}

func isJWT(s string) bool { return strings.HasPrefix(s, "eyJ") && strings.Count(s, ".") == 2 }

func (a *Auth) hold(key string, p *permissions) *grant {
	a.mu.Lock()
	defer a.mu.Unlock()
	g := &grant{uses: 1}
	if old := a.clients[key]; old != nil {
		g.uses += old.uses
	}
	if p != nil {
		g.permissions = *p
	}
	a.clients[key] = g
	return g
}

func (a *Auth) release(key string, _ *grant) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if g := a.clients[key]; g != nil {
		if g.uses--; g.uses <= 0 {
			delete(a.clients, key)
		}
	}
}

func (a *Auth) permissionsOf(identity, clientID string) (permissions, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	g := a.clients[identity+"\x00"+clientID]
	if g == nil {
		return permissions{}, false
	}
	return g.permissions, true
}

// Authorize applies the user's NATS permissions to the subject a topic becomes,
// as nats-server's MQTT listener does. A subscription is refused when no allow
// entry covers it or a deny entry covers it all; one that only overlaps a deny is
// granted, and Delivers keeps the denied messages back.
func (a *Auth) Authorize(_ context.Context, req *auth.AuthzRequest) error {
	p, known := a.permissionsOf(req.Identity, req.ClientID)
	if !known {
		return auth.ErrAuthorizerUnavailable // nobody is connected to ask about
	}
	if req.Action == auth.ActionPublish {
		subject, err := a.codec.NameToSubject(req.Topic)
		if err != nil {
			return err
		}
		return p.Publish.permit(subject)
	}
	filter := req.Topic
	if share, ok := strings.CutPrefix(filter, "$share/"); ok {
		_, filter, _ = strings.Cut(share, "/")
	}
	subject, err := a.codec.FilterToSubject(filter)
	if err != nil {
		return err
	}
	// "a/#" takes "a" too, and nats-server asks permission for both subjects.
	if parent, ok := topic.ParentSubject(subject); ok {
		if err := p.Subscribe.permit(parent); err != nil {
			return err
		}
	}
	return p.Subscribe.permit(subject)
}

// Delivers reports whether a message on name may be sent to the client: a deny
// entry inside a wildcard it subscribed to still applies.
func (a *Auth) Delivers(identity, clientID, name string) bool {
	p, known := a.permissionsOf(identity, clientID)
	if !known || p.Subscribe == nil || len(p.Subscribe.Deny) == 0 {
		return true
	}
	subject, err := a.codec.NameToSubject(name)
	if err != nil {
		return false
	}
	for _, deny := range p.Subscribe.Deny {
		if covers(deny, subject) {
			return false
		}
	}
	return true
}

var errDenied = errors.New("natsmqtt5: the NATS user's permissions do not allow it")

// permit checks subject, which may hold wildcards, against a permission. No
// permission allows everything; an allow list allows only what it covers.
func (s *subjects) permit(subject string) error {
	if s == nil {
		return nil
	}
	for _, deny := range s.Deny {
		if covers(deny, subject) {
			return errDenied
		}
	}
	if len(s.Allow) == 0 {
		return nil
	}
	for _, allow := range s.Allow {
		if covers(allow, subject) {
			return nil
		}
	}
	return errDenied
}

// covers reports whether every subject matching s also matches pattern, both in
// NATS syntax. A queue-qualified entry ("subject queue") allows no plain use.
func covers(pattern, s string) bool {
	if strings.ContainsRune(pattern, ' ') {
		return false
	}
	p, t := strings.Split(pattern, "."), strings.Split(s, ".")
	for i, tok := range p {
		if tok == ">" {
			return i < len(t)
		}
		if i >= len(t) || t[i] == ">" || (tok != "*" && tok != t[i]) {
			return false
		}
	}
	return len(p) == len(t)
}
