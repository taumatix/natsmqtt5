// Package credentials is an [auth.Authenticator] that takes passwords and client certificates on
// the same listener.
//
// It takes whichever a CONNECT brings:
//
//   - A User Name and Password, when Users is set. The password must match; a client that sends a
//     wrong one is refused even when its certificate is valid.
//   - A client certificate the TLS handshake verified, when Certificates is set. The certificate's
//     Common Name (else its first DNS name) is the identity. Verifying it is the listener's job
//     (tls.Config.ClientAuth), this package trusts only a verified chain.
//
// A CONNECT with neither is refused.
package credentials

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"

	"golang.org/x/crypto/bcrypt"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// Authenticator decides a CONNECT from its password or its verified client certificate.
type Authenticator struct {
	// Users maps a user name to a bcrypt hash. Nil turns password authentication off: a User Name
	// and Password in CONNECT are then ignored.
	Users map[string][]byte
	// Certificates accepts a verified client certificate as proof of identity.
	Certificates bool
	// AnyClientID lets a principal use any Client Identifier. Off, the identifier must be the
	// identity or the identity, a "-" and a suffix, because a session belongs to its Client
	// Identifier and not to whoever connected (see [auth.Authenticator]).
	AnyClientID bool
	// ClientIDs, when set, can replace that default per identity (see [ClientIDPolicy]).
	ClientIDs ClientIDPolicy

	// reloaded holds the table a later SetUsers installed; it wins over Users.
	reloaded atomic.Pointer[map[string][]byte]
}

// ClientIDPolicy decides which Client Identifiers an identity may use, where the default of the
// identity or the identity and a "-" does not fit (a bridge with a fixed identifier, a client that
// picks its own prefix).
type ClientIDPolicy interface {
	// ClientIDAllowed reports whether identity may use clientID. applies is false when the policy
	// has nothing to say about the identity, and the default stands.
	ClientIDAllowed(identity, clientID string) (allowed, applies bool)
	// AssignClientID is the prefix to add a random suffix to for a client that sent no identifier.
	// applies is false when the policy has nothing to say about the identity; an empty prefix with
	// applies set means the identity may only use whole identifiers, so an empty one is refused.
	AssignClientID(identity string) (prefix string, applies bool)
}

// SetUsers replaces the user table, safely while Authenticate runs on other goroutines. A client
// already connected is not asked again, so a removed user stays connected until its connection ends.
func (a *Authenticator) SetUsers(users map[string][]byte) { a.reloaded.Store(&users) }

// UserNames lists the users in force now, after any SetUsers.
func (a *Authenticator) UserNames() []string {
	users := a.users()
	names := make([]string, 0, len(users))
	for name := range users {
		names = append(names, name)
	}
	return names
}

func (a *Authenticator) users() map[string][]byte {
	if p := a.reloaded.Load(); p != nil {
		return *p
	}
	return a.Users
}

// dummyHash is compared against when the user is unknown, so a wrong user name costs as much time as
// a wrong password.
var dummyHash, _ = bcrypt.GenerateFromPassword([]byte("natsmqtt5"), bcrypt.DefaultCost)

// Authenticate implements [auth.Authenticator].
func (a *Authenticator) Authenticate(_ context.Context, req *auth.AuthRequest) (*auth.AuthResult, error) {
	var identity string
	users := a.users()
	switch {
	case users != nil && (req.Username != "" || req.Password != nil):
		hash, known := users[req.Username]
		if !known {
			hash = dummyHash
		}
		err := bcrypt.CompareHashAndPassword(hash, req.Password)
		if !known || err != nil {
			return nil, &auth.ConnectError{Code: packet.BadUserNameOrPassword}
		}
		identity = req.Username
	case a.Certificates && verifiedClientCert(req.TLS) != nil:
		identity = certIdentity(verifiedClientCert(req.TLS))
		if identity == "" {
			return nil, &auth.ConnectError{Code: packet.NotAuthorized, Reason: "the client certificate names no identity"}
		}
	default:
		return nil, &auth.ConnectError{Code: packet.NotAuthorized}
	}

	if a.AnyClientID {
		return &auth.AuthResult{Identity: identity}, nil
	}
	if a.ClientIDs != nil {
		if id := req.ClientID; id == "" {
			if prefix, applies := a.ClientIDs.AssignClientID(identity); applies {
				if prefix == "" {
					return nil, &auth.ConnectError{Code: packet.ClientIdentifierNotValid,
						Reason: "the rules give this identity fixed Client Identifiers; send one"}
				}
				return &auth.AuthResult{Identity: identity, AssignClientID: prefix + randomSuffix()}, nil
			}
		} else if allowed, applies := a.ClientIDs.ClientIDAllowed(identity, id); applies {
			if allowed {
				return &auth.AuthResult{Identity: identity}, nil
			}
			return nil, &auth.ConnectError{Code: packet.ClientIdentifierNotValid,
				Reason: "the Client Identifier is not one the rules allow this identity"}
		}
	}
	switch id := req.ClientID; {
	case id == "":
		return &auth.AuthResult{Identity: identity, AssignClientID: identity + "-" + randomSuffix()}, nil
	case id == identity || strings.HasPrefix(id, identity+"-"):
		return &auth.AuthResult{Identity: identity}, nil
	default:
		return nil, &auth.ConnectError{Code: packet.ClientIdentifierNotValid,
			Reason: fmt.Sprintf("the Client Identifier must be %q or start with %q", identity, identity+"-")}
	}
}

// verifiedClientCert is the leaf certificate the client presented and the handshake verified, or nil.
func verifiedClientCert(st *tls.ConnectionState) *x509.Certificate {
	if st == nil || len(st.VerifiedChains) == 0 || len(st.PeerCertificates) == 0 {
		return nil
	}
	return st.PeerCertificates[0]
}

func certIdentity(c *x509.Certificate) string {
	if c.Subject.CommonName != "" {
		return c.Subject.CommonName
	}
	if len(c.DNSNames) > 0 {
		return c.DNSNames[0]
	}
	return ""
}

// CertificateIdentity is the identity of the client certificate the handshake
// verified. presented is false when the client sent none.
func CertificateIdentity(st *tls.ConnectionState) (identity string, presented bool) {
	c := verifiedClientCert(st)
	if c == nil {
		return "", false
	}
	return certIdentity(c), true
}

// HasUser reports whether name is a password user in force now.
func (a *Authenticator) HasUser(name string) bool {
	_, ok := a.users()[name]
	return ok
}

func randomSuffix() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// LoadUsers reads "user:bcrypt-hash" lines, the form `htpasswd -nB user` writes. Blank lines and
// lines starting with # are skipped. A line that is not a bcrypt hash fails, so a typo does not
// become a user nobody can log in as.
func LoadUsers(path string) (map[string][]byte, error) {
	f, err := os.Open(path) //nolint:gosec // G304: the path is the operator's -auth-password-file
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	users := map[string][]byte{}
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		user, hash, ok := strings.Cut(line, ":")
		if !ok || user == "" {
			return nil, fmt.Errorf("%s:%d: want user:bcrypt-hash", path, n)
		}
		if _, err := bcrypt.Cost([]byte(hash)); err != nil {
			return nil, fmt.Errorf("%s:%d: the hash for %q is not bcrypt: %w", path, n, user, err)
		}
		if _, dup := users[user]; dup {
			return nil, fmt.Errorf("%s:%d: user %q appears twice", path, n, user)
		}
		users[user] = []byte(hash)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(users) == 0 {
		return nil, errors.New("no users in " + path)
	}
	return users, nil
}

// LoadClientCA reads the PEM certificates that sign the client certificates a listener accepts.
func LoadClientCA(path string) (*x509.CertPool, error) {
	pool, _, err := LoadClientCAs(path)
	return pool, err
}

// LoadClientCAs is [LoadClientCA] that also returns the certificates, which a CRL is checked against.
// A PEM block that is not a certificate, or one that does not parse, fails the load.
func LoadClientCAs(path string) (*x509.CertPool, []*x509.Certificate, error) {
	pemBytes, err := os.ReadFile(path) //nolint:gosec // G304: the path is the operator's -tls-client-ca
	if err != nil {
		return nil, nil, err
	}
	pool := x509.NewCertPool()
	var certs []*x509.Certificate
	for rest := pemBytes; ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", path, err)
		}
		pool.AddCert(cert)
		certs = append(certs, cert)
	}
	if len(certs) == 0 {
		return nil, nil, errors.New("no PEM certificate in " + path)
	}
	return pool, certs, nil
}
