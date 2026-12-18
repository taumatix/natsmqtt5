package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/coder/websocket"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

// testCA signs client certificates for the tests.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	path string
}

func newTestCA(t *testing.T, dir, name string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	path := filepath.Join(dir, name+".pem")
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	return &testCA{cert: cert, key: key, path: path}
}

// clientCert issues a client certificate whose Common Name is cn.
func (ca *testCA) clientCert(t *testing.T, cn string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// connectWith is a clean-start MQTT 5 CONNECT with a User Name and Password, from MQTT-5.0 §3.1.
func connectWith(clientID, user, pass string) []byte {
	flags := byte(0x02)
	if user != "" {
		flags |= 0x80
	}
	if pass != "" {
		flags |= 0x40
	}
	body := []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x05, flags, 0x00, 0x3C, 0x00}
	str := func(s string) { body = append(body, byte(len(s)>>8), byte(len(s))); body = append(body, s...) }
	str(clientID)
	if user != "" {
		str(user)
	}
	if pass != "" {
		str(pass)
	}
	return append([]byte{0x10, byte(len(body))}, body...)
}

// connackCode dials addr over TLS with cert (nil for none), sends CONNECT and returns the CONNACK's
// Reason Code. A refused handshake comes back as an error.
func connackCode(t *testing.T, addr string, pool *x509.CertPool, cert *tls.Certificate, connect []byte) (byte, error) {
	t.Helper()
	conf := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	if cert != nil {
		// Sent even when the server did not advertise its issuer, as a client holding one would
		// have it do: Go otherwise drops a certificate the server's CA list does not name.
		conf.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return cert, nil }
	}
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, conf)
	if err != nil {
		return 0, err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err = c.Write(connect); err != nil {
		return 0, err
	}
	head := make([]byte, 4)
	// TLS 1.3 reports a rejected client certificate on the first read, not on the handshake.
	if _, err = io.ReadFull(c, head); err != nil {
		return 0, err
	}
	require.Equal(t, byte(0x20), head[0], "a CONNACK")
	return head[3], nil
}

// The command takes passwords and client certificates on the one -listen port and the one
// -ws-listen port: a real NATS server, real sockets, a CONNECT and its CONNACK for each way in.
func TestTheCommandAcceptsPasswordsAndClientCertificatesOnOnePort(t *testing.T) {
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)

	dir := t.TempDir()
	certPath, keyPath, serverPool := selfSigned(t, dir)
	ca := newTestCA(t, dir, "clients")
	stranger := newTestCA(t, dir, "stranger")

	hash, err := bcrypt.GenerateFromPassword([]byte("s3cret"), bcrypt.MinCost)
	require.NoError(t, err)
	passwords := filepath.Join(dir, "passwords")
	require.NoError(t, os.WriteFile(passwords, []byte("# users\nbob:"+string(hash)+"\n"), 0o600))

	tcpAddr, wsAddr := freeAddr(t), freeAddr(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runContext(ctx, []string{
			"-nats", ns.ClientURL(), "-listen", tcpAddr, "-ws-listen", wsAddr,
			"-tls-cert", certPath, "-tls-key", keyPath, "-tls-client-ca", ca.path,
			"-auth-password-file", passwords, "-log-level", "error",
		}, env(nil), io.Discard, io.Discard)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err, "a clean shutdown")
		case <-time.After(10 * time.Second):
			t.Error("the command did not stop")
		}
	})

	alice := ca.clientCert(t, "alice")
	// Wait for the listener, with a CONNECT that is accepted.
	require.Eventually(t, func() bool {
		code, err := connackCode(t, tcpAddr, serverPool, &alice, connectWith("alice-1", "", ""))
		return err == nil && code == 0x00
	}, 15*time.Second, 100*time.Millisecond, "a client certificate is accepted")

	const (
		success       = 0x00
		badClientID   = 0x85
		badCredential = 0x86
		notAuthorized = 0x87
	)
	for _, tc := range []struct {
		name    string
		cert    *tls.Certificate
		connect []byte
		want    byte
	}{
		{"a verified certificate, no credentials", &alice, connectWith("alice-2", "", ""), success},
		{"a password, no certificate", nil, connectWith("bob-1", "bob", "s3cret"), success},
		{"a certificate and a matching password", &alice, connectWith("bob-2", "bob", "s3cret"), success},
		{"a wrong password", nil, connectWith("bob-3", "bob", "nope"), badCredential},
		{"an unknown user", nil, connectWith("eve-1", "eve", "s3cret"), badCredential},
		{"a wrong password is not rescued by a valid certificate", &alice, connectWith("alice-3", "bob", "nope"), badCredential},
		{"neither a certificate nor credentials", nil, connectWith("anon-1", "", ""), notAuthorized},
		{"a client identifier that belongs to another principal", nil, connectWith("alice-9", "bob", "s3cret"), badClientID},
		{"a certificate for another principal's identifier", &alice, connectWith("bob-4", "", ""), badClientID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, err := connackCode(t, tcpAddr, serverPool, tc.cert, tc.connect)
			require.NoError(t, err)
			assert.Equal(t, tc.want, code)
		})
	}

	t.Run("a certificate from another CA never reaches CONNECT", func(t *testing.T) {
		forged := stranger.clientCert(t, "alice")
		_, err := connackCode(t, tcpAddr, serverPool, &forged, connectWith("alice-4", "", ""))
		assert.Error(t, err)
	})

	t.Run("the WebSocket listener takes both too", func(t *testing.T) {
		dial := func(cert *tls.Certificate) *websocket.Conn {
			conf := &tls.Config{RootCAs: serverPool, MinVersion: tls.VersionTLS12}
			if cert != nil {
				conf.Certificates = []tls.Certificate{*cert}
			}
			dctx, dcancel := context.WithTimeout(ctx, 5*time.Second)
			defer dcancel()
			ws, _, err := websocket.Dial(dctx, "wss://"+wsAddr+"/mqtt", &websocket.DialOptions{
				Subprotocols: []string{"mqtt"},
				HTTPClient:   &http.Client{Transport: &http.Transport{TLSClientConfig: conf}},
			})
			require.NoError(t, err)
			t.Cleanup(func() { ws.CloseNow() })
			return ws
		}
		code := func(ws *websocket.Conn, connect []byte) byte {
			wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
			defer wcancel()
			require.NoError(t, ws.Write(wctx, websocket.MessageBinary, connect))
			_, connack, err := ws.Read(wctx)
			require.NoError(t, err)
			return connack[3]
		}
		assert.Equal(t, byte(success), code(dial(&alice), connectWith("alice-ws", "", "")))
		assert.Equal(t, byte(success), code(dial(nil), connectWith("bob-ws", "bob", "s3cret")))
		assert.Equal(t, byte(notAuthorized), code(dial(nil), connectWith("anon-ws", "", "")))
	})
}

func TestAuthFlagsFailTheStartWhenTheyCannotWork(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := selfSigned(t, dir)
	ca := newTestCA(t, dir, "clients")
	write := func(name, content string) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
		return p
	}
	hash, err := bcrypt.GenerateFromPassword([]byte("x"), bcrypt.MinCost)
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"a client CA without a server certificate": {[]string{"-tls-client-ca", ca.path}, "-tls-client-ca needs -tls-cert"},
		"a client CA with no certificate in it":    {[]string{"-tls-cert", certPath, "-tls-key", keyPath, "-tls-client-ca", write("empty.pem", "")}, "no PEM certificate"},
		"a password file that is not there":        {[]string{"-auth-password-file", filepath.Join(dir, "missing")}, "-auth-password-file"},
		"a line that is not a bcrypt hash":         {[]string{"-auth-password-file", write("plain", "bob:hunter2\n")}, "not bcrypt"},
		"a line without a colon":                   {[]string{"-auth-password-file", write("nocolon", "bob\n")}, "want user:bcrypt-hash"},
		"a user twice":                             {[]string{"-auth-password-file", write("dup", "bob:"+string(hash)+"\nbob:"+string(hash)+"\n")}, "appears twice"},
		"a file with no users":                     {[]string{"-auth-password-file", write("none", "# nobody\n")}, "no users"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseConfig(tc.args, env(nil), io.Discard)
			assert.ErrorContains(t, err, tc.want)
		})
	}

	t.Run("no auth flag leaves the broker open, as before", func(t *testing.T) {
		cfg, err := parseConfig(nil, env(nil), io.Discard)
		require.NoError(t, err)
		// A plain == nil: assert.Nil would also pass a nil pointer inside a non-nil interface.
		assert.True(t, cfg.broker.Authenticator == nil)
	})
}
