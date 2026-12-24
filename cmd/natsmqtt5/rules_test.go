package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
)

// A raw MQTT 5 client. The packets are written byte for byte from MQTT-5.0 sections 3.1, 3.3, 3.8
// and 3.12, so what the broker answers is judged against the specification and not against this
// module's own codec.
type rawMQ struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

func dialMQ(t *testing.T, addr string, pool *x509.CertPool, cert *tls.Certificate) *rawMQ {
	t.Helper()
	conf := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	if cert != nil {
		conf.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return cert, nil }
	}
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, conf)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return &rawMQ{t: t, c: c, r: bufio.NewReader(c)}
}

func mqString(s string) []byte { return append([]byte{byte(len(s) >> 8), byte(len(s))}, s...) }

func mqPacket(first byte, body []byte) []byte {
	if len(body) > 127 {
		panic("test packets are short")
	}
	return append([]byte{first, byte(len(body))}, body...)
}

// connectBytes is a clean-start CONNECT. willTopic, when set, adds a Will Message on that topic.
func connectBytes(clientID, user, pass, willTopic string) []byte {
	flags := byte(0x02)
	if willTopic != "" {
		flags |= 0x04
	}
	if user != "" {
		flags |= 0x80
	}
	if pass != "" {
		flags |= 0x40
	}
	body := []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x05, flags, 0x00, 0x3C, 0x00}
	body = append(body, mqString(clientID)...)
	if willTopic != "" {
		body = append(body, 0x00) // Will Properties
		body = append(body, mqString(willTopic)...)
		body = append(body, mqString("bye")...)
	}
	if user != "" {
		body = append(body, mqString(user)...)
	}
	if pass != "" {
		body = append(body, mqString(pass)...)
	}
	return mqPacket(0x10, body)
}

func (m *rawMQ) send(b []byte) {
	m.t.Helper()
	require.NoError(m.t, m.c.SetWriteDeadline(time.Now().Add(5*time.Second)))
	_, err := m.c.Write(b)
	require.NoError(m.t, err)
}

// read returns the next packet's first byte and body.
func (m *rawMQ) read() (byte, []byte) {
	m.t.Helper()
	require.NoError(m.t, m.c.SetReadDeadline(time.Now().Add(5*time.Second)))
	first, err := m.r.ReadByte()
	require.NoError(m.t, err)
	n, shift := 0, 0
	for {
		b, err := m.r.ReadByte()
		require.NoError(m.t, err)
		n |= int(b&0x7f) << shift
		if b&0x80 == 0 {
			break
		}
		shift += 7
	}
	body := make([]byte, n)
	_, err = io.ReadFull(m.r, body)
	require.NoError(m.t, err)
	return first, body
}

// connect sends CONNECT and returns the CONNACK's Reason Code.
func (m *rawMQ) connect(connect []byte) byte {
	m.t.Helper()
	m.send(connect)
	first, body := m.read()
	require.Equal(m.t, byte(0x20), first, "a CONNACK")
	return body[1]
}

// publish sends a QoS 1 PUBLISH and returns the PUBACK's Reason Code.
func (m *rawMQ) publish(topic string, id uint16) byte {
	m.t.Helper()
	body := append(mqString(topic), byte(id>>8), byte(id), 0x00)
	m.send(mqPacket(0x32, append(body, "x"...)))
	first, ack := m.read()
	require.Equal(m.t, byte(0x40), first, "a PUBACK")
	if len(ack) == 2 {
		return 0x00 // MQTT-5.0 3.4.2.1: with no Reason Code the byte is Success
	}
	return ack[2]
}

// subscribe sends a SUBSCRIBE for one filter at QoS 1 and returns the SUBACK's Reason Code.
func (m *rawMQ) subscribe(filter string, id uint16) byte {
	m.t.Helper()
	body := append([]byte{byte(id >> 8), byte(id), 0x00}, mqString(filter)...)
	m.send(mqPacket(0x82, append(body, 0x01)))
	first, ack := m.read()
	require.Equal(m.t, byte(0x90), first, "a SUBACK")
	return ack[len(ack)-1]
}

// rulesEnv is a command started with every authentication flag and a rules file.
type rulesEnv struct {
	addr      string
	pool      *x509.CertPool
	ca        *testCA
	rulesPath string
	cfg       *config
	brk       *broker.Broker
}

const (
	pubOK       = 0x00
	pubNoSubs   = 0x10 // No matching subscribers: the publish was authorized, nobody listens
	subGranted1 = 0x01
	denied      = 0x87
)

func startRulesBroker(t *testing.T, rulesText string, extra ...string) *rulesEnv {
	t.Helper()
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)

	dir := t.TempDir()
	certPath, keyPath, pool := selfSigned(t, dir)
	ca := newTestCA(t, dir, "clients")
	hash, err := bcrypt.GenerateFromPassword([]byte("s3cret"), bcrypt.MinCost)
	require.NoError(t, err)
	passwords := filepath.Join(dir, "passwords")
	require.NoError(t, os.WriteFile(passwords, []byte("bob:"+string(hash)+"\ncarol:"+string(hash)+"\n"), 0o600))
	rulesPath := filepath.Join(dir, "rules")
	require.NoError(t, os.WriteFile(rulesPath, []byte(rulesText), 0o600))

	addr := freeAddr(t)
	args := append([]string{
		"-nats", ns.ClientURL(), "-listen", addr, "-tls-cert", certPath, "-tls-key", keyPath,
		"-tls-client-ca", ca.path, "-auth-password-file", passwords, "-auth-rules-file", rulesPath,
		"-log-level", "error",
	}, extra...)
	cfg, err := parseConfig(args, env(nil), io.Discard)
	require.NoError(t, err)
	cfg.broker.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	brk, err := broker.NewWithContext(ctx, cfg.broker)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- brk.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the broker did not stop")
		}
		_ = brk.Close()
	})
	return &rulesEnv{addr: brk.ListenAddr().String(), pool: pool, ca: ca, rulesPath: rulesPath, cfg: cfg, brk: brk}
}

func (e *rulesEnv) withCert(t *testing.T, cn string) *rawMQ {
	cert := e.ca.clientCert(t, cn)
	return dialMQ(t, e.addr, e.pool, &cert)
}

func (e *rulesEnv) withPassword(t *testing.T) *rawMQ { return dialMQ(t, e.addr, e.pool, nil) }

const rulesFile = `
# a bridge and Home Assistant style client, by certificate
identity ha-bridge-01
  publish   site/%u/#
  subscribe site/%u/#  cmd/%c
  clientid  homeassistant_  ha-bridge-01-

# identities with "@" and "." in them are ordinary strings
identity ops@example.com
  readwrite ops/%u/x

identity bob
  readwrite chat/#

identity *
  subscribe news/#
`

// What a client may publish and subscribe to follows the rules file: a real NATS server, TLS
// sockets, certificates from a CA, and the byte-level answers of MQTT-5.0 sections 3.4, 3.9 and 3.2.
func TestTheCommandAuthorizesTopicsFromTheRulesFile(t *testing.T) {
	e := startRulesBroker(t, rulesFile)

	t.Run("a certificate identity publishes under its %u and nowhere else", func(t *testing.T) {
		m := e.withCert(t, "ha-bridge-01")
		require.Equal(t, byte(0), m.connect(connectBytes("homeassistant_ab12", "", "", "")))
		assert.Contains(t, []byte{pubOK, pubNoSubs}, m.publish("site/ha-bridge-01/a/b", 1))
		assert.Equal(t, byte(denied), m.publish("site/other/a", 2), "another identity's tree")
		assert.Equal(t, byte(denied), m.publish("cmd/homeassistant_ab12", 3), "subscribe-only grant")
	})

	t.Run("a subscribe must be covered by a grant, not only match it", func(t *testing.T) {
		m := e.withCert(t, "ha-bridge-01")
		require.Equal(t, byte(0), m.connect(connectBytes("homeassistant_cd34", "", "", "")))
		assert.Equal(t, byte(subGranted1), m.subscribe("site/ha-bridge-01/#", 1))
		assert.Equal(t, byte(subGranted1), m.subscribe("site/ha-bridge-01/+/temp", 2))
		assert.Equal(t, byte(subGranted1), m.subscribe("cmd/homeassistant_cd34", 3), "%c is this client's identifier")
		assert.Equal(t, byte(denied), m.subscribe("cmd/homeassistant_other", 4))
		assert.Equal(t, byte(denied), m.subscribe("site/#", 5), "wider than the grant")
		assert.Equal(t, byte(denied), m.subscribe("#", 6))
		assert.Equal(t, byte(denied), m.subscribe("site/+/x", 7), "a + above the identity's level")
		assert.Equal(t, byte(subGranted1), m.subscribe("$share/g/site/ha-bridge-01/+", 8), "the filter under $share")
		assert.Equal(t, byte(denied), m.subscribe("$share/g/site/#", 9))
		assert.Equal(t, byte(subGranted1), m.subscribe("news/today", 10), "from identity *")
	})

	t.Run("a Will on a topic the identity may not publish to refuses the CONNECT", func(t *testing.T) {
		assert.Equal(t, byte(denied), e.withCert(t, "ha-bridge-01").connect(connectBytes("homeassistant_w1", "", "", "site/other/will")))
		assert.Equal(t, byte(0), e.withCert(t, "ha-bridge-01").connect(connectBytes("homeassistant_w2", "", "", "site/ha-bridge-01/will")))
	})

	t.Run("a password user has its own rules", func(t *testing.T) {
		m := e.withPassword(t)
		require.Equal(t, byte(0), m.connect(connectBytes("bob-1", "bob", "s3cret", "")))
		assert.Contains(t, []byte{pubOK, pubNoSubs}, m.publish("chat/room", 1))
		assert.Equal(t, byte(denied), m.publish("site/ha-bridge-01/a", 2))
		assert.Equal(t, byte(subGranted1), m.subscribe("chat/#", 1))
	})

	t.Run("an authenticated identity with no rule can connect and do nothing", func(t *testing.T) {
		m := e.withPassword(t)
		require.Equal(t, byte(0), m.connect(connectBytes("carol", "carol", "s3cret", "")))
		assert.Equal(t, byte(denied), m.publish("chat/room", 1))
		assert.Equal(t, byte(denied), m.subscribe("chat/#", 1))
		assert.Equal(t, byte(subGranted1), m.subscribe("news/#", 2), "identity * still applies")
	})

	t.Run("an identity holding an @ and a . is one string", func(t *testing.T) {
		m := e.withCert(t, "ops@example.com")
		require.Equal(t, byte(0), m.connect(connectBytes("ops@example.com-1", "", "", "")))
		assert.Contains(t, []byte{pubOK, pubNoSubs}, m.publish("ops/ops@example.com/x", 1))
		assert.Equal(t, byte(denied), m.publish("ops/ops/x", 2), "no local part")
		assert.Equal(t, byte(denied), m.publish("ops/example.com/x", 3), "no domain")

		// A certificate named for the local part alone is another identity with no rule.
		local := e.withCert(t, "ops")
		require.Equal(t, byte(0), local.connect(connectBytes("ops", "", "", "")))
		assert.Equal(t, byte(denied), local.publish("ops/ops@example.com/x", 1))
		assert.Equal(t, byte(denied), local.publish("ops/ops/x", 2))
	})

	t.Run("the rules decide which Client Identifiers an identity may use", func(t *testing.T) {
		const badClientID = 0x85
		assert.Equal(t, byte(badClientID), e.withCert(t, "ha-bridge-01").connect(connectBytes("ha-bridge-01", "", "", "")),
			"the identity itself is not listed, so the default no longer applies")
		assert.Equal(t, byte(badClientID), e.withCert(t, "ha-bridge-01").connect(connectBytes("bridge-other", "", "", "")))
		assert.Equal(t, byte(0), e.withCert(t, "ha-bridge-01").connect(connectBytes("ha-bridge-01-7", "", "", "")))
		assert.Equal(t, byte(0), e.withCert(t, "ha-bridge-01").connect(connectBytes("", "", "", "")), "an empty one is assigned from a listed prefix")
		assert.Equal(t, byte(badClientID), e.withPassword(t).connect(connectBytes("homeassistant_ab12", "bob", "s3cret", "")),
			"another identity cannot take a listed prefix")
		assert.Equal(t, byte(0), e.withPassword(t).connect(connectBytes("bob-9", "bob", "s3cret", "")), "the default holds where no rule lists identifiers")
	})
}

func TestRulesFileFlagFailsTheStartWhenItCannotWork(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := selfSigned(t, dir)
	ca := newTestCA(t, dir, "clients")
	write := func(s string) string {
		p := filepath.Join(dir, "r"+time.Now().Format("150405.000000000"))
		require.NoError(t, os.WriteFile(p, []byte(s), 0o600))
		return p
	}
	withCA := []string{"-tls-cert", certPath, "-tls-key", keyPath, "-tls-client-ca", ca.path}
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"rules without any authentication":  {[]string{"-auth-rules-file", write("identity a\n")}, "needs -auth-password-file or -tls-client-ca"},
		"a file that is not there":          {append([]string{"-auth-rules-file", filepath.Join(dir, "missing")}, withCA...), "-auth-rules-file"},
		"a rule that does not parse":        {append([]string{"-auth-rules-file", write("identity a\n  publish a+b\n")}, withCA...), "wildcard must be a level"},
		"two identities sharing identifier": {append([]string{"-auth-rules-file", write("identity a\n  clientid x-\nidentity b\n  clientid x-\n")}, withCA...), "can both use"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseConfig(tc.args, env(nil), io.Discard)
			assert.ErrorContains(t, err, tc.want)
		})
	}
	t.Run("-auth-any-client-id skips the identifier overlap check", func(t *testing.T) {
		_, err := parseConfig(append([]string{"-auth-any-client-id", "-auth-rules-file", write("identity a\n  clientid x-\nidentity b\n  clientid x-\n")}, withCA...), env(nil), io.Discard)
		assert.NoError(t, err)
	})
	t.Run("no rules flag leaves the Authorizer unset", func(t *testing.T) {
		cfg, err := parseConfig(withCA, env(nil), io.Discard)
		require.NoError(t, err)
		assert.True(t, cfg.broker.Authorizer == nil)
	})
}

// Reloading narrows what a connected client holds without disconnecting it: the subscription goes,
// the socket stays. A file that does not parse changes nothing.
func TestReloadingTheRulesNarrowsLiveSessions(t *testing.T) {
	e := startRulesBroker(t, "identity bob\n  readwrite chat/#\n")
	ctx := context.Background()

	listener := e.withPassword(t)
	require.Equal(t, byte(0), listener.connect(connectBytes("bob-listener", "bob", "s3cret", "")))
	require.Equal(t, byte(subGranted1), listener.subscribe("chat/#", 1))
	sender := e.withPassword(t)
	require.Equal(t, byte(0), sender.connect(connectBytes("bob-sender", "bob", "s3cret", "")))

	require.Contains(t, []byte{pubOK, pubNoSubs}, sender.publish("chat/before", 1))
	first, body := listener.read()
	require.Equal(t, byte(0x30), first&0xf0, "a PUBLISH reaches the subscriber")
	assert.Contains(t, string(body), "chat/before")

	t.Run("a file that does not parse leaves the rules as they were", func(t *testing.T) {
		require.NoError(t, os.WriteFile(e.rulesPath, []byte("identity bob\n  nonsense\n"), 0o600))
		assert.ErrorContains(t, e.cfg.reloadAuthRules(ctx, e.brk), "unchanged")
		assert.Contains(t, []byte{pubOK, pubNoSubs}, sender.publish("chat/still", 2))
		first, _ := listener.read()
		assert.Equal(t, byte(0x30), first&0xf0)
	})

	t.Run("a narrower file removes the subscription and keeps the connection", func(t *testing.T) {
		require.NoError(t, os.WriteFile(e.rulesPath, []byte("identity bob\n  publish chat/#\n"), 0o600))
		require.NoError(t, e.cfg.reloadAuthRules(ctx, e.brk))

		assert.Contains(t, []byte{pubOK, pubNoSubs}, sender.publish("chat/after", 3), "still allowed to publish")
		time.Sleep(300 * time.Millisecond)
		listener.send([]byte{0xC0, 0x00}) // PINGREQ
		first, _ := listener.read()
		assert.Equal(t, byte(0xD0), first, "the next packet is the PINGRESP: nothing was delivered after the reload")
		assert.Equal(t, byte(denied), listener.subscribe("chat/#", 2), "and it cannot subscribe again")
	})

	t.Run("a command started without rules has nothing to reload", func(t *testing.T) {
		assert.NoError(t, (&config{}).reloadAuthRules(ctx, e.brk))
	})
}
