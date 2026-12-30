package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeClientCert saves a certificate issued by testCA as PEM files and returns their paths.
func writeClientCert(t *testing.T, dir, name string, cert tls.Certificate) (certPath, keyPath string) {
	t.Helper()
	keyDER, err := x509.MarshalECPrivateKey(cert.PrivateKey.(*ecdsa.PrivateKey))
	require.NoError(t, err)
	certPath, keyPath = filepath.Join(dir, name+".crt"), filepath.Join(dir, name+".key")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certPath, keyPath
}

// A NATS server that, like the integrator's port 4222, requires TLS and a client certificate from a
// CA of its own. The command is started with nothing and then with the three flags; the proof is an
// MQTT 3.1.1 client getting a CONNACK from a broker that can only have one through that NATS server.
func TestTheCommandConnectsToANATSServerThatRequiresAClientCertificate(t *testing.T) {
	dir := t.TempDir()
	serverCert, serverKey, _ := selfSigned(t, dir) // also the CA the command must trust for this server
	natsCA := newTestCA(t, dir, "nats-clients")
	other := newTestCA(t, dir, "other-clients")

	tlsConf, err := natsserver.GenTLSConfig(&natsserver.TLSConfigOpts{CertFile: serverCert, KeyFile: serverKey, CaFile: natsCA.path, Verify: true})
	require.NoError(t, err)
	ns, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
		TLS: true, TLSVerify: true, TLSConfig: tlsConf, TLSTimeout: 5,
	})
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)

	goodCert, goodKey := writeClientCert(t, dir, "good", natsCA.clientCert(t, "natsmqtt5"))
	strangerCert, strangerKey := writeClientCert(t, dir, "stranger", other.clientCert(t, "natsmqtt5"))
	natsURL := "tls://" + ns.Addr().String()

	run := func(t *testing.T, extra ...string) (tcp string, stop func() error) {
		t.Helper()
		tcp = freeAddr(t)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- runContext(ctx, append([]string{"-nats", natsURL, "-listen", tcp, "-log-level", "error"}, extra...),
				env(nil), io.Discard, io.Discard)
		}()
		return tcp, func() error {
			cancel()
			select {
			case err := <-done:
				return err
			case <-time.After(15 * time.Second):
				t.Error("the command did not stop")
				return nil
			}
		}
	}

	t.Run("the three flags connect", func(t *testing.T) {
		tcp, stop := run(t, "-nats-tls-cert", goodCert, "-nats-tls-key", goodKey, "-nats-tls-ca", serverCert)
		defer func() { assert.NoError(t, stop(), "a clean shutdown") }()
		require.Eventually(t, func() bool {
			nc, err := net.DialTimeout("tcp", tcp, time.Second)
			if err != nil {
				return false
			}
			defer nc.Close()
			_ = nc.SetDeadline(time.Now().Add(5 * time.Second))
			if _, err := nc.Write(connect311("tls-ok")); err != nil {
				return false
			}
			head := make([]byte, 4)
			_, err = io.ReadFull(nc, head)
			return err == nil && head[0] == 0x20 && head[3] == 0x00
		}, 20*time.Second, 200*time.Millisecond, "a CONNACK through the NATS server that checks the certificate")
	})

	t.Run("the environment sets them too", func(t *testing.T) {
		cfg, err := parseConfig(nil, env(map[string]string{
			"NATSMQTT5_NATS_TLS_CERT": goodCert, "NATSMQTT5_NATS_TLS_KEY": goodKey, "NATSMQTT5_NATS_TLS_CA": serverCert,
		}), io.Discard)
		require.NoError(t, err)
		assert.NotNil(t, cfg)
	})

	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no flags: the server wants a certificate": {nil, ""},
		"a certificate from another CA":            {[]string{"-nats-tls-cert", strangerCert, "-nats-tls-key", strangerKey, "-nats-tls-ca", serverCert}, ""},
		"no CA for a server that signs itself":     {[]string{"-nats-tls-cert", goodCert, "-nats-tls-key", goodKey}, ""},
	} {
		t.Run("refused: "+name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			err := runContext(ctx, append([]string{"-nats", natsURL, "-listen", freeAddr(t), "-log-level", "error"}, tc.args...),
				env(nil), io.Discard, io.Discard)
			require.Error(t, err)
			assert.NotErrorIs(t, err, context.DeadlineExceeded, "it fails to connect, it does not hang")
		})
	}
}

func TestNATSTLSFlagsFailTheStartWhenTheyCannotWork(t *testing.T) {
	dir := t.TempDir()
	serverCert, serverKey, _ := selfSigned(t, dir)
	notPEM := filepath.Join(dir, "empty.pem")
	require.NoError(t, os.WriteFile(notPEM, []byte("not a certificate\n"), 0o600))

	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"a certificate without a key":         {[]string{"-nats-tls-cert", serverCert}, "-nats-tls-cert and -nats-tls-key go together"},
		"a key without a certificate":         {[]string{"-nats-tls-key", serverKey}, "-nats-tls-cert and -nats-tls-key go together"},
		"a missing certificate file":          {[]string{"-nats-tls-cert", filepath.Join(dir, "none"), "-nats-tls-key", serverKey}, "-nats-tls-cert"},
		"a key that is not the certificate's": {[]string{"-nats-tls-cert", serverCert, "-nats-tls-key", notPEM}, "-nats-tls-cert"},
		"a CA file with no certificate in it": {[]string{"-nats-tls-ca", notPEM}, "-nats-tls-ca"},
		"a missing CA file":                   {[]string{"-nats-tls-ca", filepath.Join(dir, "none")}, "-nats-tls-ca"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseConfig(tc.args, env(nil), io.Discard)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
