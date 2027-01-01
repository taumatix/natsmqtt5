package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// selfSignedRSA writes an RSA server certificate for 127.0.0.1, which the TLS_RSA_* suites need:
// they encrypt the pre-master secret to the server's key (RFC 5246 §7.4.7.1).
func selfSignedRSA(t *testing.T, dir string) (certPath, keyPath string, pool *x509.CertPool) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "natsmqtt5 test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	certPath, keyPath = filepath.Join(dir, "rsa.pem"), filepath.Join(dir, "rsa.key")
	writePEM(t, certPath, "CERTIFICATE", der)
	writePEM(t, keyPath, "PRIVATE KEY", pkcs8)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool = x509.NewCertPool()
	pool.AddCert(cert)
	return certPath, keyPath, pool
}

// oldClient is what a device that cannot be updated offers: at most one version and these suites.
func oldClient(pool *x509.CertPool, version uint16, suites ...uint16) *tls.Config {
	return &tls.Config{RootCAs: pool, MinVersion: version, MaxVersion: version, CipherSuites: suites} //nolint:gosec // the old client under test
}

// negotiate handshakes with addr and returns what was agreed.
func negotiate(addr string, conf *tls.Config) (tls.ConnectionState, error) {
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, conf)
	if err != nil {
		return tls.ConnectionState{}, err
	}
	defer c.Close()
	return c.ConnectionState(), nil
}

// connackOver sends an MQTT CONNECT over a connection made with conf and returns the Reason Code.
func connackOver(t *testing.T, addr string, conf *tls.Config) byte {
	t.Helper()
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, conf)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = c.Write(connectWith("old-device", "", ""))
	require.NoError(t, err)
	head := make([]byte, 4)
	_, err = io.ReadFull(c, head)
	require.NoError(t, err)
	require.Equal(t, byte(0x20), head[0], "a CONNACK")
	return head[3]
}

var oldClients = map[string]struct {
	version uint16
	suite   uint16
}{
	"TLS 1.2 with RSA key exchange": {tls.VersionTLS12, tls.TLS_RSA_WITH_AES_128_CBC_SHA},
	"TLS 1.2 with 3DES":             {tls.VersionTLS12, tls.TLS_RSA_WITH_3DES_EDE_CBC_SHA},
	"TLS 1.1":                       {tls.VersionTLS11, tls.TLS_RSA_WITH_AES_128_CBC_SHA},
	"TLS 1.0":                       {tls.VersionTLS10, tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA},
}

func TestOldClientsAreRefusedByDefault(t *testing.T) {
	cert, key, pool := selfSignedRSA(t, t.TempDir())
	tcpAddr, _, _ := startCommand(t, startNATS(t), cert, key)
	for name, old := range oldClients {
		t.Run(name, func(t *testing.T) {
			_, err := negotiate(tcpAddr, oldClient(pool, old.version, old.suite))
			assert.Error(t, err)
		})
	}
}

// The real command with the compatibility flags: each old client completes a handshake and an MQTT
// CONNECT on the TCP listener, a handshake on the WebSocket one, and current clients negotiate what
// they did before.
func TestTLSFlagsAdmitOldClientsAndLeaveCurrentOnesAlone(t *testing.T) {
	cert, key, pool := selfSignedRSA(t, t.TempDir())
	tcpAddr, wsAddr, logs := startCommand(t, startNATS(t), cert, key,
		"-tls-min-version", "1.0", "-tls-allow-insecure-cipher-suites",
		"-tls-cipher-suites", "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA,"+
			"TLS_RSA_WITH_AES_128_CBC_SHA,TLS_RSA_WITH_3DES_EDE_CBC_SHA")

	for name, old := range oldClients {
		t.Run(name, func(t *testing.T) {
			conf := oldClient(pool, old.version, old.suite)
			assert.Equal(t, byte(0), connackOver(t, tcpAddr, conf))
			st, err := negotiate(wsAddr, conf)
			require.NoError(t, err, "the WebSocket listener")
			assert.Equal(t, old.version, st.Version)
			assert.Equal(t, old.suite, st.CipherSuite)
		})
	}

	st, err := negotiate(tcpAddr, &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})
	require.NoError(t, err)
	assert.Equal(t, uint16(tls.VersionTLS13), st.Version)

	// A TLS 1.2 client that offers both a current suite and the weak ones gets the current one.
	st, err = negotiate(tcpAddr, oldClient(pool, tls.VersionTLS12,
		tls.TLS_RSA_WITH_3DES_EDE_CBC_SHA, tls.TLS_RSA_WITH_AES_128_CBC_SHA, tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256))
	require.NoError(t, err)
	assert.Equal(t, tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, st.CipherSuite)

	assert.Contains(t, logs.String(), "weaker TLS settings")
	assert.Contains(t, logs.String(), "TLS_RSA_WITH_3DES_EDE_CBC_SHA")
}

// "default" keeps what a current TLS 1.2 client uses while one old suite is added.
func TestDefaultInTheSuiteListKeepsCurrentClients(t *testing.T) {
	cert, key, pool := selfSignedRSA(t, t.TempDir())
	tcpAddr, _, _ := startCommand(t, startNATS(t), cert, key,
		"-tls-allow-insecure-cipher-suites", "-tls-cipher-suites", "default,TLS_RSA_WITH_AES_128_CBC_SHA")
	for _, suite := range []uint16{
		tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
		tls.TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,
		tls.TLS_RSA_WITH_AES_128_CBC_SHA,
	} {
		st, err := negotiate(tcpAddr, oldClient(pool, tls.VersionTLS12, suite))
		require.NoError(t, err, tls.CipherSuiteName(suite))
		assert.Equal(t, suite, st.CipherSuite)
	}
}

// A stock MQTT 3.1.1 client limited to an RSA suite connects, as the device in the field would.
func TestAnMQTT311ClientWithOnlyAnRSASuiteConnects(t *testing.T) {
	cert, key, pool := selfSignedRSA(t, t.TempDir())
	tcpAddr, _, _ := startCommand(t, startNATS(t), cert, key,
		"-tls-allow-insecure-cipher-suites", "-tls-cipher-suites", "TLS_RSA_WITH_AES_128_CBC_SHA")
	o := mqtt.NewClientOptions().AddBroker("ssl://" + tcpAddr).SetProtocolVersion(4).SetClientID("meter").
		SetConnectTimeout(5 * time.Second).SetAutoReconnect(false).
		SetTLSConfig(oldClient(pool, tls.VersionTLS12, tls.TLS_RSA_WITH_AES_128_CBC_SHA))
	c := mqtt.NewClient(o)
	tok := c.Connect()
	require.True(t, tok.WaitTimeout(10*time.Second))
	require.NoError(t, tok.Error())
	c.Disconnect(100)
}

func TestTLSCurvesLimitsTheKeyExchange(t *testing.T) {
	cert, key, pool := selfSignedRSA(t, t.TempDir())
	tcpAddr, _, _ := startCommand(t, startNATS(t), cert, key, "-tls-curves", "CurveP256,CurveP384")
	conf := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12, CurvePreferences: []tls.CurveID{tls.CurveP384}}
	_, err := negotiate(tcpAddr, conf)
	require.NoError(t, err)
	conf.CurvePreferences = []tls.CurveID{tls.X25519}
	_, err = negotiate(tcpAddr, conf)
	assert.Error(t, err)
}

// A SIGHUP builds a new TLS config, which has to keep the settings the first one had.
func TestTLSSettingsSurviveAReload(t *testing.T) {
	cert, key, _ := selfSignedRSA(t, t.TempDir())
	cfg, err := parseConfig([]string{"-tls-cert", cert, "-tls-key", key, "-tls-min-version", "1.0", "-tls-curves", "CurveP384"},
		env(nil), io.Discard)
	require.NoError(t, err)
	require.NoError(t, cfg.live.load())
	got := cfg.live.cur.Load()
	assert.Equal(t, uint16(tls.VersionTLS10), got.MinVersion)
	assert.Equal(t, []tls.CurveID{tls.CurveP384}, got.CurvePreferences)
}

func TestTLSSettingErrors(t *testing.T) {
	dir := t.TempDir()
	cert, key, _ := selfSignedRSA(t, dir)
	withCert := []string{"-tls-cert", cert, "-tls-key", key}
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"an insecure suite without the opt-in": {[]string{"-tls-cipher-suites", "TLS_RSA_WITH_AES_128_CBC_SHA"}, "-tls-allow-insecure-cipher-suites"},
		"an unknown suite":                     {[]string{"-tls-cipher-suites", "AES128-SHA"}, `"AES128-SHA"`},
		"a TLS 1.3 suite":                      {[]string{"-tls-cipher-suites", "TLS_AES_128_GCM_SHA256"}, "TLS 1.3"},
		"an empty suite list":                  {[]string{"-tls-cipher-suites", ","}, "names no cipher suite"},
		"an unknown version":                   {[]string{"-tls-min-version", "1.4"}, "-tls-min-version"},
		"an unknown curve":                     {[]string{"-tls-curves", "P256"}, `"P256"`},
		"an empty curve list":                  {[]string{"-tls-curves", ","}, "names no curve"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseConfig(append(append([]string{}, withCert...), tc.args...), env(nil), io.Discard)
			assert.ErrorContains(t, err, tc.want)
		})
	}
	for _, args := range [][]string{
		{"-tls-cipher-suites", "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
		{"-tls-min-version", "1.2"},
		{"-tls-curves", "CurveP256"},
		{"-tls-allow-insecure-cipher-suites"},
	} {
		_, err := parseConfig(args, env(nil), io.Discard)
		assert.ErrorContains(t, err, "need -tls-cert", args[0])
	}
	_, err := os.Stat(cert)
	require.NoError(t, err)
}
