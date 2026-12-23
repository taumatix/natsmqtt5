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
	"os"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// waitLog waits until the command's log holds at least n copies of substr.
func waitLog(t *testing.T, logs *syncBuffer, substr string, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return strings.Count(logs.String(), substr) >= n }, 10*time.Second, 20*time.Millisecond,
		"the log should hold %d x %q, it holds:\n%s", n, substr, logs.String())
}

func startNATS(t *testing.T) *natsserver.Server {
	t.Helper()
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)
	return ns
}

// startCommand runs the command in this process on two free addresses and returns them and its log.
// It returns once the TLS listener answers a handshake.
func startCommand(t *testing.T, ns *natsserver.Server, serverCert, serverKey string, args ...string) (tcpAddr, wsAddr string, logs *syncBuffer) {
	t.Helper()
	tcpAddr, wsAddr, logs = freeAddr(t), freeAddr(t), &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	all := append([]string{"-nats", ns.ClientURL(), "-listen", tcpAddr, "-ws-listen", wsAddr,
		"-tls-cert", serverCert, "-tls-key", serverKey, "-log-level", "info"}, args...)
	go func() { done <- runContext(ctx, all, env(nil), io.Discard, logs) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err, "a clean shutdown")
		case <-time.After(10 * time.Second):
			t.Error("the command did not stop")
		}
	})
	require.Eventually(t, func() bool {
		c, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", tcpAddr, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}) //nolint:gosec // only waits for the listener
		if err != nil {
			return false
		}
		_ = c.Close()
		return true
	}, 15*time.Second, 50*time.Millisecond, "the command should listen; log:\n%s", logs.String())
	waitLog(t, logs, "serving WebSocket", 1)
	return tcpAddr, wsAddr, logs
}

// serverLeaf is the DER of the certificate addr presents, whoever signed it.
func serverLeaf(t *testing.T, addr string) []byte {
	t.Helper()
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}) //nolint:gosec // reads which certificate is served
	require.NoError(t, err)
	defer c.Close()
	return c.ConnectionState().PeerCertificates[0].Raw
}

// pemDER is the first certificate in a PEM file.
func pemDER(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	b, _ := pem.Decode(raw)
	require.NotNil(t, b)
	return b.Bytes
}

// openMQTT connects over TLS, sends connect and returns the connection once a CONNACK with
// Reason Code 0 came back.
func openMQTT(t *testing.T, addr string, pool *x509.CertPool, cert *tls.Certificate, connect []byte) *tls.Conn {
	t.Helper()
	conf := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	if cert != nil {
		conf.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return cert, nil }
	}
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, conf)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	_, err = c.Write(connect)
	require.NoError(t, err)
	head := make([]byte, 4)
	_, err = io.ReadFull(c, head)
	require.NoError(t, err)
	require.Equal(t, byte(0x20), head[0])
	require.Equal(t, byte(0), head[3], "CONNACK reason code")
	// The rest of the CONNACK (its properties), so the next read is the next packet.
	rest := make([]byte, int(head[1])-2)
	_, err = io.ReadFull(c, rest)
	require.NoError(t, err)
	return c
}

// pingWorks sends PINGREQ and expects PINGRESP: the connection is alive and served.
func pingWorks(c *tls.Conn) bool {
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte{0xC0, 0x00}); err != nil {
		return false
	}
	resp := make([]byte, 2)
	_, err := io.ReadFull(c, resp)
	return err == nil && resp[0] == 0xD0 && resp[1] == 0x00
}

// revCA is a CA that may sign CRLs and OCSP responses, unlike newTestCA's.
type revCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	path string
}

func newRevCA(t *testing.T, dir, name string) *revCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	path := dir + "/" + name + ".pem"
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	return &revCA{cert: cert, key: key, path: path}
}

// issue signs a client certificate with the given serial number and OCSP responder URLs.
func (ca *revCA) issue(t *testing.T, cn string, serial int64, ocspURLs ...string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		OCSPServer:   ocspURLs,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// crl is a DER CRL from ca revoking the serials.
func (ca *revCA) crl(t *testing.T, number int64, thisUpdate, nextUpdate time.Time, serials ...int64) []byte {
	t.Helper()
	var entries []x509.RevocationListEntry
	for _, s := range serials {
		entries = append(entries, x509.RevocationListEntry{SerialNumber: big.NewInt(s), RevocationTime: thisUpdate})
	}
	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number: big.NewInt(number), ThisUpdate: thisUpdate, NextUpdate: nextUpdate, RevokedCertificateEntries: entries,
	}, ca.cert, ca.key)
	require.NoError(t, err)
	return der
}

func writePEM(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600))
}
