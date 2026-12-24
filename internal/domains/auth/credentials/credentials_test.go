package credentials

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

func verified(cn string, dns ...string) *tls.ConnectionState {
	c := &x509.Certificate{Subject: pkix.Name{CommonName: cn}, DNSNames: dns}
	return &tls.ConnectionState{PeerCertificates: []*x509.Certificate{c}, VerifiedChains: [][]*x509.Certificate{{c}}}
}

// The identity is the certificate's Common Name, whole. It is not split at "@" or ".", and no
// domain is assumed.
func TestCertificateIdentityIsTheCommonNameWhole(t *testing.T) {
	a := &Authenticator{Certificates: true}
	for _, cn := range []string{"ha-bridge-01", "ops@example.com", "a.b.c", "Home Assistant", "x@y@z"} {
		res, err := a.Authenticate(context.Background(), &auth.AuthRequest{ClientID: cn + "-1", TLS: verified(cn)})
		require.NoError(t, err, cn)
		assert.Equal(t, cn, res.Identity)
	}
	t.Run("the first DNS name when there is no Common Name", func(t *testing.T) {
		res, err := a.Authenticate(context.Background(), &auth.AuthRequest{ClientID: "hq.example.com", TLS: verified("", "hq.example.com", "other")})
		require.NoError(t, err)
		assert.Equal(t, "hq.example.com", res.Identity)
	})
	t.Run("the default Client Identifier compares whole strings", func(t *testing.T) {
		_, err := a.Authenticate(context.Background(), &auth.AuthRequest{ClientID: "ops", TLS: verified("ops@example.com")})
		assert.Error(t, err, "the local part is not the identity")
		_, err = a.Authenticate(context.Background(), &auth.AuthRequest{ClientID: "ops@example.com-phone", TLS: verified("ops@example.com")})
		assert.NoError(t, err)
	})
}

func TestPasswordIdentityIsTheUserNameWhole(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("pw"), bcrypt.MinCost)
	require.NoError(t, err)
	a := &Authenticator{Users: map[string][]byte{"ops@example.com": hash}}
	res, err := a.Authenticate(context.Background(), &auth.AuthRequest{ClientID: "ops@example.com", Username: "ops@example.com", Password: []byte("pw")})
	require.NoError(t, err)
	assert.Equal(t, "ops@example.com", res.Identity)
	_, err = a.Authenticate(context.Background(), &auth.AuthRequest{ClientID: "ops", Username: "ops", Password: []byte("pw")})
	assert.Error(t, err)
}

type fakePolicy struct{ allowed, applies bool }

func (f fakePolicy) ClientIDAllowed(string, string) (bool, bool) { return f.allowed, f.applies }
func (f fakePolicy) AssignClientID(string) (string, bool) {
	if f.applies && f.allowed {
		return "pfx_", true
	}
	return "", f.applies
}

func TestClientIDPolicy(t *testing.T) {
	req := func(id string) *auth.AuthRequest { return &auth.AuthRequest{ClientID: id, TLS: verified("alice")} }
	run := func(p ClientIDPolicy, any bool, id string) (*auth.AuthResult, error) {
		return (&Authenticator{Certificates: true, ClientIDs: p, AnyClientID: any}).Authenticate(context.Background(), req(id))
	}
	_, err := run(fakePolicy{allowed: true, applies: true}, false, "whatever")
	assert.NoError(t, err, "the policy allows what the default would refuse")
	_, err = run(fakePolicy{applies: true}, false, "alice-1")
	var ce *auth.ConnectError
	require.ErrorAs(t, err, &ce, "the policy refuses what the default would allow")
	assert.Equal(t, packet.ClientIdentifierNotValid, ce.Code)
	_, err = run(fakePolicy{}, false, "alice-1")
	assert.NoError(t, err, "a policy with nothing to say leaves the default")
	_, err = run(fakePolicy{}, false, "bob")
	assert.Error(t, err)
	_, err = run(fakePolicy{applies: true}, true, "anything")
	assert.NoError(t, err, "-auth-any-client-id wins")
	res, err := run(fakePolicy{allowed: true, applies: true}, false, "")
	require.NoError(t, err)
	assert.Contains(t, res.AssignClientID, "pfx_")
	_, err = run(fakePolicy{applies: true}, false, "")
	assert.Error(t, err, "an identity limited to whole identifiers cannot be assigned one")
}
