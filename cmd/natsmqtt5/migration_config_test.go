package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

func login(user, pass string) func(*mqtt.ClientOptions) {
	return func(o *mqtt.ClientOptions) { o.SetUsername(user).SetPassword(pass) }
}

// nats-server's users with bcrypt passwords and permissions become a password file holding the
// same hashes and a rules file; the devices keep their credentials and Client Identifiers.
func TestMigrationUsersAndPermissions(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("s3cret"), bcrypt.MinCost)
	require.NoError(t, err)
	old := startOld(t, func(o *natsserver.Options) {
		o.Users = []*natsserver.User{
			{Username: "broker", Password: "broker-pass"},
			{Username: "sensor", Password: string(hash), Permissions: &natsserver.Permissions{
				Publish:   &natsserver.SubjectPermission{Allow: []string{"plant.>"}},
				Subscribe: &natsserver.SubjectPermission{Allow: []string{"plant.>"}},
			}},
		}
	})
	dir := t.TempDir()
	passwords := filepath.Join(dir, "passwords")
	require.NoError(t, os.WriteFile(passwords, []byte("sensor:"+string(hash)+"\n"), 0o600))
	rules := filepath.Join(dir, "rules")
	require.NoError(t, os.WriteFile(rules, []byte("identity sensor\n  readwrite plant/#\n"), 0o600))

	dns := newDNSName(t, old.mqtt)
	url := "tcp://" + dns.addr()
	keep := func(o *mqtt.ClientOptions) { o.SetCleanSession(false) }
	dev := newDevice(t, url, "line-7-sensor", login("sensor", "s3cret"), keep).mustDial()
	dev.sub("plant/cmd", 1)

	ns := old.disableMQTT(t)
	broker := []string{"-nats-user", "broker", "-nats-password", "broker-pass"}
	importState(t, ns.ClientURL(), broker...)
	addr, _ := startNew(t, ns.ClientURL(), append(append(broker, served...),
		"-auth-password-file", passwords, "-auth-rules-file", rules, "-auth-any-client-id")...)
	moveDNS(dns, addr)
	dev.waitReconnect(2)

	dev.pub("plant/cmd", 1, false, "allowed")
	dev.expect("allowed")
	assert.Equal(t, byte(0x80), dev.sub("office/#", 1), "a denied filter is refused, as nats-server refuses it")

	bad := newDevice(t, url, "line-8-sensor", login("sensor", "wrong"), func(o *mqtt.ClientOptions) { o.SetAutoReconnect(false) })
	assert.Error(t, bad.dial())
}

// With users configured, nats-server's no_auth_user lets a client without credentials in.
// The same is an anonymous client definition in natsmqtt5, and an imported session of such a
// client resumes under it.
func TestMigrationNoAuthUser(t *testing.T) {
	old := startOld(t, func(o *natsserver.Options) {
		o.Users = []*natsserver.User{{Username: "anon", Password: "x"}}
		o.NoAuthUser = "anon"
	})
	natsUser := []string{"-nats-user", "anon", "-nats-password", "x"}
	dns := newDNSName(t, old.mqtt)
	dev := newDevice(t, "tcp://"+dns.addr(), "open", keepSession).mustDial()
	dev.sub("public/x", 1)

	ns := old.disableMQTT(t)
	importState(t, ns.ClientURL(), natsUser...)
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("0123456789abcdef0123456789abcdef"), 0o600))
	admin := freeAddr(t)
	addr, _ := startNew(t, ns.ClientURL(), append(append(natsUser, served...), "-admin-listen", admin, "-admin-token-file", token)...)

	req, err := http.NewRequest(http.MethodPut, "http://"+admin+"/v1/clients/guest",
		strings.NewReader(`{"anonymous":true,"clientIds":{"any":true},"publish":["public/#"],"subscribe":["public/#"]}`))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer 0123456789abcdef0123456789abcdef")
	require.Eventually(t, func() bool {
		res, err := http.DefaultClient.Do(req.Clone(context.Background()))
		if err != nil {
			return false
		}
		_ = res.Body.Close()
		return res.StatusCode < 300
	}, 10*time.Second, 100*time.Millisecond, "the definition is accepted")

	moveDNS(dns, addr)
	dev.waitReconnect(2)
	dev.pub("public/x", 1, false, "without-credentials")
	dev.expect("without-credentials")
}

// Without authentication on nats-server, a client's credentials are ignored on both.
func TestMigrationIgnoredCredentials(t *testing.T) {
	old := startOld(t)
	addr, _ := startNew(t, old.ns.ClientURL())
	for _, url := range []string{old.mqtt, addr} {
		newDevice(t, "tcp://"+url, "legacy", login("any", "thing")).mustDial()
	}
}

func TestMigrationTLS(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, pool := selfSigned(t, dir)
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	require.NoError(t, err)
	old := startOld(t, func(o *natsserver.Options) {
		o.MQTT.TLSConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	})
	dns := newDNSName(t, old.mqtt)
	dev := newDevice(t, "ssl://"+dns.addr(), "tls", func(o *mqtt.ClientOptions) {
		o.SetTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})
	}).mustDial()

	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	addr := freeAddr(t)
	go func() {
		done <- runContext(ctx, []string{"-nats", old.ns.ClientURL(), "-subject-prefix", "", "-listen", addr,
			"-tls-cert", certPath, "-tls-key", keyPath}, env(nil), io.Discard, logs)
	}()
	t.Cleanup(func() { cancel(); <-done })
	require.Eventually(t, func() bool {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = c.Close()
		}
		return err == nil
	}, 10*time.Second, 20*time.Millisecond, logs.String)

	moveDNS(dns, addr)
	dev.waitReconnect(2)
	dev.sub("s", 1)
	dev.pub("s", 1, false, "over-tls")
	dev.expect("over-tls")
}

func TestMigrationWebSocket(t *testing.T) {
	old := startOld(t, func(o *natsserver.Options) {
		o.Websocket.Host, o.Websocket.Port, o.Websocket.NoTLS = "127.0.0.1", -1, true
	})
	oldWS := strings.TrimPrefix(old.ns.WebsocketURL(), "ws://")
	dns := newDNSName(t, oldWS)
	url := "ws://" + dns.addr() + "/mqtt"
	browser := func(o *mqtt.ClientOptions) {
		o.SetHTTPHeaders(http.Header{"Origin": {"https://dashboard.example.com"}})
	}
	dev := newDevice(t, url, "ws-device").mustDial()
	page := newDevice(t, url, "web-page", browser).mustDial()

	ws := freeAddr(t)
	startNew(t, old.ns.ClientURL(), "-ws-listen", ws, "-ws-origin", "*")
	require.Eventually(t, func() bool {
		c, err := net.DialTimeout("tcp", ws, time.Second)
		if err == nil {
			_ = c.Close()
		}
		return err == nil
	}, 10*time.Second, 20*time.Millisecond)
	moveDNS(dns, ws)
	for _, d := range []*device{dev, page} {
		d.waitReconnect(2)
	}
	page.sub("w", 1)
	dev.pub("w", 1, false, "over-websocket")
	page.expect("over-websocket")

	// nats-server accepts any browser origin unless told otherwise; natsmqtt5 does not.
	strict := freeAddr(t)
	startNew(t, old.ns.ClientURL(), "-ws-listen", strict)
	foreign := newDevice(t, "ws://"+strict+"/mqtt", "foreign", browser, func(o *mqtt.ClientOptions) { o.SetAutoReconnect(false) })
	assert.Error(t, foreign.dial(), "without -ws-origin a page on another host is refused")
}

// nats-server puts no length limit on a Client Identifier; MQTT's own is 65535 bytes. A
// client with a long one moves with its session, and keeps it when natsmqtt5 restarts.
func TestMigrationLongClientIDs(t *testing.T) {
	for _, length := range []int{128, 129, 1000, 65535} {
		t.Run(fmt.Sprint(length, " bytes"), func(t *testing.T) {
			old := startOld(t)
			id := strings.Repeat("x", length)
			dev := newDevice(t, "tcp://"+old.mqtt, id, keepSession).mustDial()
			dev.sub("long/#", 1)
			dev.Disconnect(100)
			newDevice(t, "tcp://"+old.mqtt, "publisher").mustDial().pub("long/1", 1, false, "queued")

			ns := old.disableMQTT(t)
			logs := importState(t, ns.ClientURL())
			assert.Contains(t, logs, "sessions=1 queued_messages=1 skipped=0")
			addr, stop := startStoppableNew(t, ns.ClientURL(), served...)
			moved := newDevice(t, "tcp://"+addr, id, keepSession, func(o *mqtt.ClientOptions) { o.SetAutoReconnect(false) }).mustDial()
			moved.expect("queued")
			moved.Disconnect(100)
			stop()

			again, _ := startNew(t, ns.ClientURL(), served...)
			back := newDevice(t, "tcp://"+again, id, keepSession).mustDial()
			newDevice(t, "tcp://"+again, "after").mustDial().pub("long/2", 1, false, "after-a-restart")
			back.expect("after-a-restart")
		})
	}
}

// What a NATS application sees of MQTT, and how it publishes to MQTT clients.
func TestMigrationNATSApplications(t *testing.T) {
	old := startOld(t)
	addr, _ := startNew(t, old.ns.ClientURL(), "-nats-ingest")
	nc, err := nats.Connect(old.ns.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	headers := func(url, subject string) nats.Header {
		in, err := nc.SubscribeSync(subject)
		require.NoError(t, err)
		require.NoError(t, nc.Flush())
		newDevice(t, "tcp://"+url, "hdr-"+subject).mustDial().pub(subject, 1, false, "x")
		m, err := in.NextMsg(5 * time.Second)
		require.NoError(t, err)
		return m.Header
	}
	assert.Equal(t, "1", headers(old.mqtt, "was").Get("Nmqtt-Pub"), "nats-server's header")
	now := headers(addr, "now")
	assert.Empty(t, now.Get("Nmqtt-Pub"), "gone: an application that reads it must read Mqtt5-Qos")
	assert.Equal(t, "1", now.Get("Mqtt5-Qos"))

	dev := newDevice(t, "tcp://"+addr, "subscriber").mustDial()
	dev.sub("app/#", 1)
	// QoS 1 from NATS: a header, where nats-server needed a publish into $MQTT.msgs.
	require.NoError(t, nc.PublishMsg(&nats.Msg{Subject: "app.cmd", Data: []byte("qos1"), Header: nats.Header{"Mqtt5-Qos": {"1"}}}))
	assert.Equal(t, byte(1), dev.expect("qos1").Qos())
	// A retained message from NATS: the ingest subject, where nats-server needed $MQTT.rmsgs.
	reply, err := nc.RequestMsg(&nats.Msg{Subject: "$ingest.app.state", Data: []byte("retained"), Header: nats.Header{"Mqtt5-Retain": {"1"}}}, 5*time.Second)
	require.NoError(t, err)
	assert.Empty(t, reply.Header.Get("Mqtt5-Ingest-Error"))
	late := newDevice(t, "tcp://"+addr, "late").mustDial()
	late.sub("app/state", 0)
	assert.True(t, late.expect("retained").Retained())
}

// A device that drops without DISCONNECT has its Will published, on the new broker as on the old.
func TestMigrationWill(t *testing.T) {
	old := startOld(t)
	addr, _ := startNew(t, old.ns.ClientURL())
	dns := newDNSName(t, addr)
	watch := newDevice(t, "tcp://"+addr, "watch").mustDial()
	watch.sub("gone/+", 1)
	newDevice(t, "tcp://"+dns.addr(), "fragile", func(o *mqtt.ClientOptions) {
		o.SetWill("gone/fragile", "lost", 1, false).SetAutoReconnect(false)
	}).mustDial()
	dns.drop()
	watch.expect("lost")
}
