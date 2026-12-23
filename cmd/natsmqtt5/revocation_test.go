package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ocsp"
)

// wssRefused reports whether a wss:// dial with cert fails: a refused client certificate surfaces as
// a failed handshake, or on the first read with TLS 1.3.
func wssRefused(t *testing.T, addr string, cert *tls.Certificate) bool {
	t.Helper()
	conf := &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*cert}} //nolint:gosec // the server certificate is not what this checks
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, "wss://"+addr+"/mqtt", &websocket.DialOptions{
		Subprotocols: []string{"mqtt"},
		HTTPClient:   &http.Client{Transport: &http.Transport{TLSClientConfig: conf}},
	})
	if err != nil {
		return true
	}
	ws.CloseNow()
	return false
}

// A CRL named by -tls-client-crl refuses the certificates it lists at the handshake, on -listen and
// -ws-listen, and a CRL past its NextUpdate refuses every certificate its CA issued unless
// -tls-client-crl-stale allow.
func TestTheCommandRefusesClientCertificatesOnACRL(t *testing.T) {
	ns := startNATS(t)
	dir := t.TempDir()
	cert, key, pool := selfSigned(t, dir)
	ca := newRevCA(t, dir, "clients")
	alice, mallory := ca.issue(t, "alice", 10), ca.issue(t, "mallory", 11)
	now := time.Now()

	fresh := filepath.Join(dir, "fresh.crl")
	writePEM(t, fresh, "X509 CRL", ca.crl(t, 1, now.Add(-time.Minute), now.Add(time.Hour), 11))
	stale := filepath.Join(dir, "stale.crl")
	require.NoError(t, os.WriteFile(stale, ca.crl(t, 1, now.Add(-2*time.Hour), now.Add(-time.Hour), 11), 0o600)) // DER

	t.Run("a listed certificate is refused, an unlisted one is not", func(t *testing.T) {
		tcp, ws, _ := startCommand(t, ns, cert, key, "-tls-client-ca", ca.path, "-tls-client-crl", fresh)
		code, err := connackCode(t, tcp, pool, &alice, connectWith("alice-1", "", ""))
		require.NoError(t, err)
		assert.Equal(t, byte(0), code)
		_, err = connackCode(t, tcp, pool, &mallory, connectWith("mallory-1", "", ""))
		assert.Error(t, err, "the revoked certificate fails the handshake")
		assert.True(t, wssRefused(t, ws, &mallory))
		assert.False(t, wssRefused(t, ws, &alice))
	})

	t.Run("a stale CRL fails closed by default", func(t *testing.T) {
		tcp, _, logs := startCommand(t, ns, cert, key, "-tls-client-ca", ca.path, "-tls-client-crl", stale)
		_, err := connackCode(t, tcp, pool, &alice, connectWith("alice-2", "", ""))
		assert.Error(t, err, "even a certificate that is not listed")
		waitLog(t, logs, "past its NextUpdate", 1)
	})

	t.Run("-tls-client-crl-stale allow trusts it still", func(t *testing.T) {
		tcp, _, _ := startCommand(t, ns, cert, key, "-tls-client-ca", ca.path, "-tls-client-crl", stale, "-tls-client-crl-stale", "allow")
		code, err := connackCode(t, tcp, pool, &alice, connectWith("alice-3", "", ""))
		require.NoError(t, err)
		assert.Equal(t, byte(0), code)
		_, err = connackCode(t, tcp, pool, &mallory, connectWith("mallory-3", "", ""))
		assert.Error(t, err, "a stale list still refuses what it lists")
	})

	t.Run("a client without a certificate is left to its password", func(t *testing.T) {
		passwords := filepath.Join(dir, "pw")
		require.NoError(t, os.WriteFile(passwords, []byte(passwordLine(t, "bob", "s3cret")), 0o600))
		tcp, _, _ := startCommand(t, ns, cert, key, "-tls-client-ca", ca.path, "-tls-client-crl", fresh, "-auth-password-file", passwords)
		code, err := connackCode(t, tcp, pool, nil, connectWith("bob-1", "bob", "s3cret"))
		require.NoError(t, err)
		assert.Equal(t, byte(0), code)
	})
}

func TestRevocationFlagsFailTheStartWhenTheyCannotWork(t *testing.T) {
	dir := t.TempDir()
	cert, key, _ := selfSigned(t, dir)
	ca := newRevCA(t, dir, "clients")
	stranger := newRevCA(t, dir, "stranger")
	now := time.Now()
	write := func(name string, der []byte, typ string) string {
		p := filepath.Join(dir, name)
		writePEM(t, p, typ, der)
		return p
	}
	tlsArgs := []string{"-tls-cert", cert, "-tls-key", key, "-tls-client-ca", ca.path}
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"a CRL without a client CA":    {[]string{"-tls-cert", cert, "-tls-key", key, "-tls-client-crl", "x"}, "need -tls-client-ca"},
		"OCSP without a client CA":     {[]string{"-tls-client-ocsp"}, "need -tls-client-ca"},
		"a CRL that is not there":      {append(tlsArgs[:6:6], "-tls-client-crl", filepath.Join(dir, "missing")), "-tls-client-crl"},
		"a file that is not a CRL":     {append(tlsArgs[:6:6], "-tls-client-crl", write("junk", []byte("x"), "X509 CRL")), "-tls-client-crl"},
		"a CRL another CA signed":      {append(tlsArgs[:6:6], "-tls-client-crl", write("other", stranger.crl(t, 1, now, now.Add(time.Hour)), "X509 CRL")), "not signed by any certificate in -tls-client-ca"},
		"a PEM file with no CRL in it": {append(tlsArgs[:6:6], "-tls-client-crl", ca.path), "no X509 CRL block"},
		"a stale policy that is no":    {append(tlsArgs[:6:6], "-tls-client-crl-stale", "maybe"), "must be fail or allow"},
		"a negative OCSP timeout":      {append(tlsArgs[:6:6], "-tls-client-ocsp", "-tls-client-ocsp-timeout", "-1s"), "must not be negative"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseConfig(tc.args, env(nil), io.Discard)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

// ocspResponder is an OCSP responder on a real HTTP server: it answers for the serials in status,
// signed by signer, and counts its requests.
type ocspResponder struct {
	srv      *httptest.Server
	hits     atomic.Int32
	mu       sync.Mutex
	status   map[string]int // serial -> ocsp.Good, ocsp.Revoked, ocsp.Unknown
	oversize bool
}

func newOCSPResponder(t *testing.T, signer *revCA) *ocspResponder {
	t.Helper()
	r := &ocspResponder{status: map[string]int{}}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.hits.Add(1)
		body, _ := io.ReadAll(io.LimitReader(req.Body, 1<<16))
		parsed, err := ocsp.ParseRequest(body)
		if err != nil || req.Header.Get("Content-Type") != "application/ocsp-request" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		r.mu.Lock()
		st, oversize := r.status[parsed.SerialNumber.String()], r.oversize
		r.mu.Unlock()
		if oversize {
			_, _ = w.Write(make([]byte, 200<<10))
			return
		}
		now := time.Now()
		tmpl := ocsp.Response{Status: st, SerialNumber: parsed.SerialNumber, ThisUpdate: now.Add(-time.Minute), NextUpdate: now.Add(time.Hour)}
		if st == ocsp.Revoked {
			tmpl.RevokedAt = now.Add(-time.Hour)
		}
		out, err := ocsp.CreateResponse(signer.cert, signer.cert, tmpl, signer.key)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/ocsp-response")
		_, _ = w.Write(out)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

func countLog(l *syncBuffer, substr string) int { return strings.Count(l.String(), substr) }

func (r *ocspResponder) set(serial int64, status int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.status[strconv.FormatInt(serial, 10)] = status
}

// With -tls-client-ocsp the command asks the responder named in the certificate at each handshake.
func TestTheCommandChecksClientCertificatesWithOCSP(t *testing.T) {
	ns := startNATS(t)
	dir := t.TempDir()
	cert, key, pool := selfSigned(t, dir)
	ca := newRevCA(t, dir, "clients")
	stranger := newRevCA(t, dir, "stranger")

	responder := newOCSPResponder(t, ca)
	url := responder.srv.URL
	good, revoked, unknown := ca.issue(t, "good", 20, url), ca.issue(t, "revoked", 21, url), ca.issue(t, "unknown", 22, url)
	responder.set(20, ocsp.Good)
	responder.set(21, ocsp.Revoked)
	responder.set(22, ocsp.Unknown)
	noResponder := ca.issue(t, "plain", 23)
	ldap := ca.issue(t, "ldap", 24, "ldap://responder.invalid/ocsp")
	file := ca.issue(t, "file", 25, "file:///etc/passwd")

	// A responder whose answers are signed by a CA that is not the certificate's issuer.
	forger := newOCSPResponder(t, stranger)
	forged := ca.issue(t, "forged", 26, forger.srv.URL)
	forger.set(26, ocsp.Good)

	big := newOCSPResponder(t, ca)
	big.oversize = true
	huge := ca.issue(t, "huge", 27, big.srv.URL)

	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	unreachable := ca.issue(t, "unreachable", 28, deadURL)

	hard, hardWS, hardLogs := startCommand(t, ns, cert, key, "-tls-client-ca", ca.path, "-tls-client-ocsp", "-tls-client-ocsp-timeout", "2s")
	soft, _, _ := startCommand(t, ns, cert, key, "-tls-client-ca", ca.path, "-tls-client-ocsp", "-tls-client-ocsp-soft-fail", "-tls-client-ocsp-timeout", "2s")

	accepted := func(addr string, c *tls.Certificate, id string) bool {
		code, err := connackCode(t, addr, pool, c, connectWith(id, "", ""))
		return err == nil && code == 0
	}

	t.Run("good is accepted, on both listeners", func(t *testing.T) {
		assert.True(t, accepted(hard, &good, "good-1"))
		assert.False(t, wssRefused(t, hardWS, &good))
	})
	t.Run("revoked is refused even with soft-fail", func(t *testing.T) {
		assert.False(t, accepted(hard, &revoked, "revoked-1"))
		assert.False(t, accepted(soft, &revoked, "revoked-2"))
		assert.True(t, wssRefused(t, hardWS, &revoked))
		waitLog(t, hardLogs, "is revoked (OCSP)", 1)
	})
	t.Run("no definite answer refuses by default and passes with soft-fail", func(t *testing.T) {
		for name, c := range map[string]*tls.Certificate{
			"unknown to the responder": &unknown, "no responder named": &noResponder, "an ldap URL": &ldap,
			"a file URL": &file, "an answer signed by another CA": &forged, "an answer over 128 KiB": &huge,
			"a responder that is down": &unreachable,
		} {
			_, err := connackCode(t, hard, pool, c, connectWith(cnOf(c)+"-hard", "", ""))
			assert.Error(t, err, "hard-fail refuses at the handshake: %s", name)
			assert.True(t, accepted(soft, c, cnOf(c)+"-soft"), "soft-fail: %s", name)
		}
	})
	t.Run("the log says why", func(t *testing.T) {
		for _, want := range []string{"does not know the certificate", "larger than 128 KiB", "connection refused", "bad OCSP signature", "names no http or https OCSP responder"} {
			assert.Contains(t, hardLogs.String(), want)
		}
	})
	t.Run("only http and https URLs are contacted", func(t *testing.T) {
		assert.GreaterOrEqual(t, countLog(hardLogs, "names no http or https OCSP responder"), 3, "no URL, ldap:// and file:// are all passed over")
		assert.Equal(t, int32(2), big.hits.Load(), "the oversize responder was asked once by each command")
	})
	t.Run("an answer is cached until its NextUpdate", func(t *testing.T) {
		before := responder.hits.Load()
		for i := 0; i < 3; i++ {
			require.True(t, accepted(hard, &good, "good-cache"))
		}
		assert.Equal(t, before, responder.hits.Load(), "good was answered once already")
		// Revocation after the answer was cached is not seen until it expires: that is OCSP's window.
		responder.set(20, ocsp.Revoked)
		assert.True(t, accepted(hard, &good, "good-cache-2"))
	})
}

// cnOf is the Common Name of a client certificate, the prefix its Client Identifier must carry.
func cnOf(c *tls.Certificate) string {
	leaf, err := x509.ParseCertificate(c.Certificate[0])
	if err != nil {
		panic(err)
	}
	return leaf.Subject.CommonName
}
