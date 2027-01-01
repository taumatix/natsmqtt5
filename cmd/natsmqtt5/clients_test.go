package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

const adminToken = "test-admin-token-0123456789"

// managed is a running command with the admin API on.
type managed struct {
	t           *testing.T
	mqtt, admin string
	logs        *syncBuffer
	stop        func()
}

func startManaged(t *testing.T, ns *natsserver.Server, args ...string) *managed {
	t.Helper()
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte(adminToken+"\n"), 0o600))
	m := &managed{t: t, mqtt: freeAddr(t), admin: freeAddr(t), logs: &syncBuffer{}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	all := append([]string{"-nats", ns.ClientURL(), "-listen", m.mqtt, "-admin-listen", m.admin,
		"-admin-token-file", token, "-persistent-sessions"}, args...)
	go func() { done <- runContext(ctx, all, env(nil), io.Discard, m.logs) }()
	stopped := false
	m.stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err, "a clean shutdown")
		case <-time.After(10 * time.Second):
			t.Error("the command did not stop")
		}
	}
	t.Cleanup(m.stop)
	require.Eventually(t, func() bool {
		c, err := net.DialTimeout("tcp", m.mqtt, time.Second)
		if err != nil {
			return false
		}
		_ = c.Close()
		return strings.Contains(m.logs.String(), "serving the admin API")
	}, 15*time.Second, 50*time.Millisecond, "the command should listen; log:\n%s", m.logs.String())
	return m
}

// call makes one admin API request and returns the status and body.
func (m *managed) call(method, path, body string, header ...string) (int, string) {
	m.t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, "http://"+m.admin+path, strings.NewReader(body))
	require.NoError(m.t, err)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	require.NoError(m.t, err)
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	require.NoError(m.t, err)
	return res.StatusCode, string(raw)
}

// define writes a definition and waits until the broker acts on it.
func (m *managed) define(name, body string) {
	m.t.Helper()
	status, got := m.call(http.MethodPut, "/v1/clients/"+name, body)
	require.Less(m.t, status, 300, got)
	m.inForce(name)
}

func (m *managed) inForce(name string) {
	m.t.Helper()
	require.Eventually(m.t, func() bool {
		_, got := m.call(http.MethodGet, "/v1/clients", "")
		var list struct {
			Clients []struct {
				Name   string
				Active bool
			}
		}
		require.NoError(m.t, json.Unmarshal([]byte(got), &list))
		for _, c := range list.Clients {
			if c.Name == name {
				return c.Active
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond, "%s should be in force; log:\n%s", name, m.logs.String())
}

type mqttClient struct {
	*paho.Client
	ack      *paho.Connack
	messages chan *paho.Publish
	// gone receives the server's DISCONNECT.
	gone chan *paho.Disconnect
}

// dial connects with cp over conn and returns the client and the CONNECT error, if refused.
func dial(t *testing.T, conn net.Conn, cp *paho.Connect) (*mqttClient, error) {
	t.Helper()
	c := &mqttClient{messages: make(chan *paho.Publish, 16), gone: make(chan *paho.Disconnect, 1)}
	c.Client = paho.NewClient(paho.ClientConfig{
		Conn:               conn,
		OnServerDisconnect: func(d *paho.Disconnect) { c.gone <- d },
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){
			func(p paho.PublishReceived) (bool, error) { c.messages <- p.Packet; return true, nil },
		},
	})
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var err error
	c.ack, err = c.Connect(ctx, cp)
	return c, err
}

func (m *managed) connect(cp *paho.Connect) (*mqttClient, error) {
	m.t.Helper()
	conn, err := net.DialTimeout("tcp", m.mqtt, 5*time.Second)
	require.NoError(m.t, err)
	return dial(m.t, conn, cp)
}

func signIn(clientID, user, password string) *paho.Connect {
	return &paho.Connect{
		ClientID: clientID, KeepAlive: 30, CleanStart: true,
		Username: user, UsernameFlag: user != "", Password: []byte(password), PasswordFlag: password != "",
	}
}

func resume(clientID, user, password string) *paho.Connect {
	cp := signIn(clientID, user, password)
	cp.CleanStart = false
	expiry := uint32(600)
	cp.Properties = &paho.ConnectProperties{SessionExpiryInterval: &expiry}
	return cp
}

func (m *managed) accepted(cp *paho.Connect) *mqttClient {
	m.t.Helper()
	c, err := m.connect(cp)
	require.NoError(m.t, err, "log:\n%s", m.logs.String())
	return c
}

func (m *managed) refused(cp *paho.Connect, code byte) {
	m.t.Helper()
	c, err := m.connect(cp)
	require.Error(m.t, err)
	require.NotNil(m.t, c.ack, err)
	assert.Equal(m.t, code, c.ack.ReasonCode)
}

func (c *mqttClient) subscribe(t *testing.T, filter string) byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ack, _ := c.Subscribe(ctx, &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{{Topic: filter, QoS: 1}}})
	require.NotNil(t, ack)
	return ack.Reasons[0]
}

// publish sends at QoS 1 and returns the PUBACK's Reason Code.
func (c *mqttClient) publish(t *testing.T, topic, payload string) byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ack, err := c.Publish(ctx, &paho.Publish{Topic: topic, QoS: 1, Payload: []byte(payload)})
	require.NotNil(t, ack, err)
	return ack.ReasonCode
}

func (c *mqttClient) receives(t *testing.T, payload string) {
	t.Helper()
	select {
	case p := <-c.messages:
		assert.Equal(t, payload, string(p.Payload))
	case <-time.After(5 * time.Second):
		t.Fatalf("no %q", payload)
	}
}

func (c *mqttClient) disconnected(t *testing.T) {
	t.Helper()
	select {
	case d := <-c.gone:
		assert.Equal(t, byte(0x87), d.ReasonCode, "Not authorized")
	case <-time.After(5 * time.Second):
		t.Fatal("the broker should have disconnected the client")
	}
}

const (
	codeSuccess       = byte(0x00)
	codeBadLogin      = byte(0x86)
	codeNotAuthorized = byte(0x87)
	codeBadClientID   = byte(0x85)
)

func passwordClient(password string, filters string) string {
	return `{"password":{"value":"` + password + `"},"publish":["` + filters + `"],"subscribe":["` + filters + `"]}`
}

// A client defined through the API connects at once, with the topics it was
// given and no others; nobody connects before that.
func TestAClientDefinedThroughTheAPIConnectsWithItsPermissions(t *testing.T) {
	m := startManaged(t, startNATS(t))

	m.refused(signIn("anyone", "", ""), codeNotAuthorized)
	m.refused(signIn("sensor", "sensor", "pw-one"), codeBadLogin)

	m.define("sensor", passwordClient("pw-one", "site/%u/#"))

	m.refused(signIn("sensor", "sensor", "wrong"), codeBadLogin)
	m.refused(signIn("other", "sensor", "pw-one"), codeBadClientID)
	c := m.accepted(signIn("sensor", "sensor", "pw-one"))
	assert.Equal(t, codeSuccess+1, c.subscribe(t, "site/sensor/#"), "granted QoS 1")
	assert.Equal(t, codeNotAuthorized, c.subscribe(t, "site/other/#"))
	assert.Equal(t, codeSuccess, c.publish(t, "site/sensor/t", "21"))
	c.receives(t, "21")
	assert.Equal(t, codeNotAuthorized, c.publish(t, "site/other/t", "1"))
}

// Anonymous clients exist only once defined, beside the others, and have only
// what that definition grants.
func TestAnonymousClientsAreAnOptInDefinition(t *testing.T) {
	m := startManaged(t, startNATS(t))
	m.define("sensor", passwordClient("pw-one", "site/#"))

	m.define("guest", `{"anonymous":true,"clientIds":{"any":true},"subscribe":["public/#"]}`)

	c := m.accepted(signIn("whatever-1234", "", ""))
	assert.Equal(t, byte(1), c.subscribe(t, "public/#"))
	assert.Equal(t, codeNotAuthorized, c.subscribe(t, "site/#"))
	assert.Equal(t, codeNotAuthorized, c.publish(t, "public/x", "1"))
	m.refused(signIn("sensor-2", "", ""), codeBadClientID)
	m.accepted(signIn("sensor", "sensor", "pw-one"))

	status, body := m.call(http.MethodPut, "/v1/clients/guest2", `{"anonymous":true,"clientIds":{"prefixes":["g2-"]}}`)
	assert.Equal(t, http.StatusConflict, status, body)

	status, body = m.call(http.MethodDelete, "/v1/clients/guest", "")
	require.Equal(t, http.StatusNoContent, status, body)
	c.disconnected(t)
	m.refused(signIn("whatever-1234", "", ""), codeNotAuthorized)
}

// Defining a certificate identity that got in without a definition applies to
// its open connections, on every broker.
func TestDefiningAConnectedUndefinedCertificateApplies(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, pool := selfSigned(t, dir)
	ca := newTestCA(t, dir, "devices")
	device := ca.clientCert(t, "device-1")
	ns := startNATS(t)
	args := []string{"-tls-cert", certPath, "-tls-key", keyPath, "-tls-client-ca", ca.path, "-auth-allow-undefined-certificates"}
	first, second := startManaged(t, ns, args...), startManaged(t, ns, args...)
	c, err := dialTLS(t, second.mqtt, pool, &device, signIn("device-1", "", ""))
	require.NoError(t, err, second.logs.String())

	first.define("device-1", `{"certificate":{},"disabled":true}`)

	c.disconnected(t)
	_, err = dialTLS(t, second.mqtt, pool, &device, signIn("device-1", "", ""))
	require.Error(t, err)
}

// A client that may use any identifier does not get at a session somebody else
// left behind, even one whose owner the broker cannot list.
func TestAnyClientIDDoesNotReachAnotherIdentitysSession(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, pool := selfSigned(t, dir)
	ca := newTestCA(t, dir, "devices")
	device := ca.clientCert(t, "device-1")
	ns := startNATS(t)
	args := []string{"-tls-cert", certPath, "-tls-key", keyPath, "-tls-client-ca", ca.path, "-auth-allow-undefined-certificates"}
	first := startManaged(t, ns, args...)
	first.define("guest", `{"anonymous":true,"clientIds":{"any":true}}`)
	c, err := dialTLS(t, first.mqtt, pool, &device, resume("device-1", "", ""))
	require.NoError(t, err, first.logs.String())
	require.NoError(t, c.Disconnect(&paho.Disconnect{}))
	// A second broker, so the session is known only from the store.
	second := startManaged(t, ns, args...)
	second.inForce("guest")

	for _, m := range []*managed{first, second} {
		guest, err := dialTLS(t, m.mqtt, pool, &tls.Certificate{}, resume("device-1", "", ""))
		require.Error(t, err)
		assert.Equal(t, codeBadClientID, guest.ack.ReasonCode)
	}
	again, err := dialTLS(t, second.mqtt, pool, &device, resume("device-1", "", ""))
	require.NoError(t, err)
	assert.True(t, again.ack.SessionPresent, "its owner still resumes it")
}

// A session from before clients were defined has no owner: the client that may
// use its identifier takes it over. So it is for sessions imported from
// nats-server, and when authentication is turned on for an open broker.
func TestADefinedClientTakesOverASessionNobodyOwns(t *testing.T) {
	ns := startNATS(t)
	open, logs := freeAddr(t), &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runContext(ctx, []string{"-nats", ns.ClientURL(), "-listen", open, "-persistent-sessions"}, env(nil), io.Discard, logs)
	}()
	require.Eventually(t, func() bool {
		c, err := net.DialTimeout("tcp", open, time.Second)
		if err == nil {
			_ = c.Close()
		}
		return err == nil
	}, 15*time.Second, 50*time.Millisecond, logs.String())
	before := &managed{t: t, mqtt: open, logs: logs}
	c := before.accepted(resume("sensor", "", ""))
	c.subscribe(t, "site/cmd")
	require.NoError(t, c.Disconnect(&paho.Disconnect{}))
	cancel()
	require.NoError(t, <-done)

	m := startManaged(t, ns)
	m.define("sensor", passwordClient("pw", "site/#"))

	assert.True(t, m.accepted(resume("sensor", "sensor", "pw")).ack.SessionPresent)
}

// A new password closes the connection made with the old one, and keeps the session.
func TestChangingAPasswordDisconnectsAndKeepsTheSession(t *testing.T) {
	m := startManaged(t, startNATS(t))
	m.define("sensor", passwordClient("pw-one", "site/#"))
	m.define("watcher", passwordClient("pw-w", "site/#"))
	w := m.accepted(signIn("watcher", "watcher", "pw-w"))
	w.subscribe(t, "site/#")
	cp := resume("sensor", "sensor", "pw-one")
	cp.WillMessage = &paho.WillMessage{Topic: "site/will", QoS: 1, Payload: []byte("gone")}
	c := m.accepted(cp)
	c.subscribe(t, "site/cmd")

	m.define("sensor", passwordClient("pw-two", "site/#"))

	c.disconnected(t)
	m.refused(resume("sensor", "sensor", "pw-one"), codeBadLogin)
	again := m.accepted(resume("sensor", "sensor", "pw-two"))
	assert.True(t, again.ack.SessionPresent, "the session survives a new password")
	// The Will of the revoked connection is never published: the next message is this one.
	assert.Equal(t, codeSuccess, again.publish(t, "site/after", "after"))
	w.receives(t, "after")
}

// Deleting a client closes it and discards its session, so a later client of
// the same name inherits nothing; disabling it keeps the session.
func TestDeletingAClientEndsItsSessionAndDisablingKeepsIt(t *testing.T) {
	m := startManaged(t, startNATS(t))
	m.define("sensor", passwordClient("pw-one", "site/#"))
	c := m.accepted(resume("sensor", "sensor", "pw-one"))
	c.subscribe(t, "site/cmd")

	status, body := m.call(http.MethodPut, "/v1/clients/sensor",
		`{"disabled":true,"password":{},"publish":["site/#"],"subscribe":["site/#"]}`)
	require.Equal(t, http.StatusOK, status, body)
	c.disconnected(t)
	m.refused(resume("sensor", "sensor", "pw-one"), codeBadLogin)
	// An empty password object keeps the stored one.
	m.define("sensor", `{"password":{},"publish":["site/#"],"subscribe":["site/#"]}`)
	var again *mqttClient
	require.Eventually(t, func() bool {
		var err error
		again, err = m.connect(resume("sensor", "sensor", "pw-one"))
		return err == nil
	}, 5*time.Second, 50*time.Millisecond)
	assert.True(t, again.ack.SessionPresent)

	status, body = m.call(http.MethodDelete, "/v1/clients/sensor", "")
	require.Equal(t, http.StatusNoContent, status, body)
	again.disconnected(t)
	m.refused(resume("sensor", "sensor", "pw-one"), codeBadLogin)

	m.define("sensor", passwordClient("pw-one", "site/#"))
	fresh := m.accepted(resume("sensor", "sensor", "pw-one"))
	assert.False(t, fresh.ack.SessionPresent, "nothing of the deleted client's is inherited")
}

// A narrowed permission applies to the live subscription, without a reconnect.
func TestAPermissionChangeAppliesToConnectedClients(t *testing.T) {
	m := startManaged(t, startNATS(t))
	m.define("sensor", passwordClient("pw", "site/#"))
	m.define("boss", passwordClient("pw-b", "#"))
	c := m.accepted(signIn("sensor", "sensor", "pw"))
	c.subscribe(t, "site/a")
	c.subscribe(t, "site/b")
	boss := m.accepted(signIn("boss", "boss", "pw-b"))

	m.define("sensor", `{"password":{},"subscribe":["site/b"]}`)
	waitLog(t, m.logs, "removing a subscription whose permission was revoked", 1)

	boss.publish(t, "site/a", "a")
	boss.publish(t, "site/b", "b")
	c.receives(t, "b")
	select {
	case d := <-c.gone:
		t.Fatalf("disconnected: %v", d.ReasonCode)
	default:
	}
}

// Every broker on the NATS server follows the same definitions, and they are
// still there after a restart.
func TestDefinitionsReachEveryBrokerAndSurviveARestart(t *testing.T) {
	ns := startNATS(t)
	first := startManaged(t, ns)
	second := startManaged(t, ns)

	first.define("sensor", passwordClient("pw", "site/#"))
	second.inForce("sensor")
	c := second.accepted(signIn("sensor", "sensor", "pw"))

	status, body := first.call(http.MethodDelete, "/v1/clients/sensor", "")
	require.Equal(t, http.StatusNoContent, status, body)
	c.disconnected(t)

	first.define("keeper", passwordClient("pw-k", "site/#"))
	first.stop()
	second.stop()
	third := startManaged(t, ns)
	third.accepted(signIn("keeper", "keeper", "pw-k"))
	third.refused(signIn("sensor", "sensor", "pw"), codeBadLogin)
}

// The password file keeps working beside the API, and its names are taken.
func TestFileUsersKeepWorkingBesideDefinedClients(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("file-pw"), bcrypt.MinCost)
	require.NoError(t, err)
	passwords := filepath.Join(t.TempDir(), "passwords")
	require.NoError(t, os.WriteFile(passwords, []byte("legacy:"+string(hash)+"\n"), 0o600))
	m := startManaged(t, startNATS(t), "-auth-password-file", passwords)

	c := m.accepted(signIn("legacy", "legacy", "file-pw"))
	assert.Equal(t, byte(1), c.subscribe(t, "anything/#"), "a file user without a rules file is not restricted")

	status, body := m.call(http.MethodPut, "/v1/clients/legacy", passwordClient("x", "#"))
	assert.Equal(t, http.StatusConflict, status, body)
	status, body = m.call(http.MethodPut, "/v1/clients/thief", `{"password":{"value":"x"},"clientIds":{"exact":["legacy"]}}`)
	assert.Equal(t, http.StatusConflict, status, body)
	m.define("sensor", passwordClient("pw", "site/#"))
	m.accepted(signIn("sensor", "sensor", "pw"))
}

// A certificate connects when a definition names it, and deleting the
// definition refuses it although the CA still vouches for it.
func TestCertificateClientsAreDefinedByName(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, pool := selfSigned(t, dir)
	ca := newTestCA(t, dir, "devices")
	device := ca.clientCert(t, "device-1")
	stranger := ca.clientCert(t, "device-2")
	m := startManaged(t, startNATS(t), "-tls-cert", certPath, "-tls-key", keyPath, "-tls-client-ca", ca.path)
	secure := func(cert *tls.Certificate, clientID string) (*mqttClient, error) {
		return dialTLS(t, m.mqtt, pool, cert, signIn(clientID, "", ""))
	}

	_, err := secure(&device, "device-1")
	require.Error(t, err)
	m.define("device-1", `{"certificate":{},"publish":["d/%u"]}`)
	c, err := secure(&device, "device-1")
	require.NoError(t, err, m.logs.String())
	assert.Equal(t, codeSuccess, c.publish(t, "d/device-1", "1"))
	_, err = secure(&stranger, "device-2")
	require.Error(t, err, "a certificate nobody defined")

	status, body := m.call(http.MethodDelete, "/v1/clients/device-1", "")
	require.Equal(t, http.StatusNoContent, status, body)
	c.disconnected(t)
	_, err = secure(&device, "device-1")
	require.Error(t, err)
}

func dialTLS(t *testing.T, addr string, pool *x509.CertPool, cert *tls.Certificate, cp *paho.Connect) (*mqttClient, error) {
	t.Helper()
	conf := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return cert, nil }}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, conf)
	require.NoError(t, err)
	return dial(t, conn, cp)
}

// The API turns away callers without the token, never shows a hash, and does
// not overwrite a change the caller has not seen.
func TestTheAdminAPIGuardsWritesAndHidesHashes(t *testing.T) {
	m := startManaged(t, startNATS(t))

	status, _ := m.call(http.MethodGet, "/v1/clients", "", "Authorization", "")
	assert.Equal(t, http.StatusUnauthorized, status)
	status, _ = m.call(http.MethodPut, "/v1/clients/x", passwordClient("p", "#"), "Authorization", "Bearer wrong-token-0123456789")
	assert.Equal(t, http.StatusUnauthorized, status)

	status, body := m.call(http.MethodPut, "/v1/clients/sensor", passwordClient("pw", "#"), "If-None-Match", "*")
	require.Equal(t, http.StatusCreated, status, body)
	assert.NotContains(t, body, "$2a$")
	status, body = m.call(http.MethodPut, "/v1/clients/sensor", passwordClient("pw", "#"), "If-None-Match", "*")
	assert.Equal(t, http.StatusPreconditionFailed, status, body)
	status, body = m.call(http.MethodPut, "/v1/clients/sensor", passwordClient("pw2", "#"), "If-Match", `"999999"`)
	assert.Equal(t, http.StatusPreconditionFailed, status, body)
	status, body = m.call(http.MethodGet, "/v1/clients/sensor", "")
	assert.Equal(t, http.StatusOK, status)
	assert.NotContains(t, body, "$2a$")
	assert.Contains(t, body, `"set":true`)

	for name, bad := range map[string]string{
		"a field nobody reads":   `{"password":{"value":"p"},"publsh":["#"]}`,
		"no credential":          `{"publish":["#"]}`,
		"a bad filter":           `{"password":{"value":"p"},"publish":["a/#/b"]}`,
		"a plain hash":           `{"password":{"hash":"secret"}}`,
		"a costly hash":          `{"password":{"hash":"$2a$31$abcdefghijklmnopqrstuuSDFzGRPSWdBdmhDVK9qoeHnHcfOMcqe"}}`,
		"another name in a body": `{"name":"b","password":{"value":"p"}}`,
	} {
		status, body := m.call(http.MethodPut, "/v1/clients/bad", bad)
		assert.Equal(t, http.StatusBadRequest, status, "%s: %s", name, body)
	}
}

func TestTheCommandRefusesAnUnsafeAdminListener(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := selfSigned(t, dir)
	ca := newTestCA(t, dir, "clients")
	token := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(token, []byte(adminToken), 0o600))
	short := filepath.Join(dir, "short")
	require.NoError(t, os.WriteFile(short, []byte("abc"), 0o600))

	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no way to authenticate":     {[]string{"-admin-listen", "127.0.0.1:0"}, "-admin-token-file or -admin-client-ca"},
		"plaintext to the network":   {[]string{"-admin-listen", ":8443", "-admin-token-file", token}, "plaintext beyond this host"},
		"a short token":              {[]string{"-admin-listen", "127.0.0.1:0", "-admin-token-file", short}, "shorter than 16"},
		"a token without a listener": {[]string{"-admin-token-file", token}, "need -admin-listen"},
		"one CA for both": {[]string{"-admin-listen", ":8443", "-admin-tls-cert", certPath, "-admin-tls-key", keyPath,
			"-admin-client-ca", ca.path, "-tls-cert", certPath, "-tls-key", keyPath, "-tls-client-ca", ca.path}, "share a CA"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseConfig(tc.args, env(nil), io.Discard)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// Over TLS, a certificate from the admin CA needs no token.
func TestTheAdminAPITakesACertificateFromTheAdminCA(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, pool := selfSigned(t, dir)
	adminCA := newTestCA(t, dir, "admins")
	operator := adminCA.clientCert(t, "operator")
	m := startManaged(t, startNATS(t), "-admin-tls-cert", certPath, "-admin-tls-key", keyPath, "-admin-client-ca", adminCA.path)
	status := func(certs ...tls.Certificate) int {
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
			RootCAs: pool, Certificates: certs, MinVersion: tls.VersionTLS12}}}
		res, err := client.Get("https://" + m.admin + "/v1/clients")
		require.NoError(t, err)
		_ = res.Body.Close()
		return res.StatusCode
	}

	assert.Equal(t, http.StatusOK, status(operator))
	assert.Equal(t, http.StatusUnauthorized, status())
}
