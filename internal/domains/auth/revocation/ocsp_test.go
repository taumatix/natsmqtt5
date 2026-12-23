package revocation

import (
	"context"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A redirect is not followed: the URL the certificate names is the only one contacted.
func TestOCSPDoesNotFollowRedirects(t *testing.T) {
	root := newCert(t, nil, "root", 1, true)
	var target int
	hit := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { target++ }))
	defer hit.Close()
	redirector := httptest.NewServer(http.RedirectHandler(hit.URL, http.StatusTemporaryRedirect))
	defer redirector.Close()

	leaf := newCert(t, root, "leaf", 2, false)
	cert := *leaf.cert
	cert.OCSPServer = []string{redirector.URL}
	o := &OCSP{Timeout: time.Second}
	err := o.Check(context.Background(), []*x509.Certificate{&cert, root.cert})
	require.Error(t, err)
	assert.Zero(t, target, "the redirect target was not asked")

	o.SoftFail = true
	assert.NoError(t, o.Check(context.Background(), []*x509.Certificate{&cert, root.cert}))
}

func TestOCSPWithoutAnIssuerCannotAsk(t *testing.T) {
	root := newCert(t, nil, "root", 1, true)
	assert.Error(t, (&OCSP{}).Check(context.Background(), []*x509.Certificate{root.cert}))
}
