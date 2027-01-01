package main

import (
	"context"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dnsName is the address the clients of a migration are configured with. Repointing it is the
// DNS change: new connections reach the new backend, and dropping the old ones is what stopping
// nats-server's MQTT listener does.
type dnsName struct {
	ln     net.Listener
	mu     sync.Mutex
	target string
	conns  []net.Conn
}

func newDNSName(t *testing.T, target string) *dnsName {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	d := &dnsName{ln: ln, target: target}
	t.Cleanup(func() {
		_ = ln.Close()
		d.drop()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			d.mu.Lock()
			to := d.target
			d.mu.Unlock()
			b, err := net.Dial("tcp", to)
			if err != nil {
				_ = c.Close()
				continue
			}
			d.mu.Lock()
			d.conns = append(d.conns, c, b)
			d.mu.Unlock()
			go func() { _, _ = io.Copy(b, c); _ = b.Close() }()
			go func() { _, _ = io.Copy(c, b); _ = c.Close() }()
		}
	}()
	return d
}

func (d *dnsName) addr() string { return d.ln.Addr().String() }

// point changes where new connections go and leaves established ones alone.
func (d *dnsName) point(target string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.target = target
}

// drop closes every established connection.
func (d *dnsName) drop() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.conns {
		_ = c.Close()
	}
	d.conns = nil
}

// oldDeployment is a nats-server with its built-in MQTT listener, as the deployment runs today.
type oldDeployment struct {
	ns   *natsserver.Server
	mqtt string
	opts *natsserver.Options
}

func startOld(t *testing.T, change ...func(*natsserver.Options)) oldDeployment {
	t.Helper()
	mqttAddr := freeAddr(t)
	host, port, err := net.SplitHostPort(mqttAddr)
	require.NoError(t, err)
	p, err := strconv.Atoi(port)
	require.NoError(t, err)
	opts := &natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(),
		NoLog: true, NoSigs: true, ServerName: "old",
	}
	opts.MQTT.Host, opts.MQTT.Port = host, p
	for _, f := range change {
		f(opts)
	}
	ns, err := natsserver.NewServer(opts)
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)
	return oldDeployment{ns: ns, mqtt: mqttAddr, opts: opts}
}

// disableMQTT restarts the nats-server on the same data and client port without its MQTT
// listener, which is what removing the mqtt block from its configuration does (the block cannot
// be reloaded).
func (o oldDeployment) disableMQTT(t *testing.T) *natsserver.Server {
	t.Helper()
	opts := o.opts.Clone()
	opts.Port = o.ns.Addr().(*net.TCPAddr).Port
	opts.MQTT = natsserver.MQTTOpts{}
	if len(opts.TrustedOperators) > 0 {
		opts.TrustedKeys = nil // the first start derived them from the operators
	}
	o.ns.Shutdown()
	o.ns.WaitForShutdown()
	ns, err := natsserver.NewServer(opts)
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)
	return ns
}

// importState runs natsmqtt5 -import-nats-mqtt and returns its log.
func importState(t *testing.T, natsURL string, args ...string) string {
	t.Helper()
	logs := &syncBuffer{}
	all := append([]string{"-nats", natsURL, "-subject-prefix", "", "-import-nats-mqtt",
		"-persistent-sessions", "-max-session-expiry", "720h"}, args...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, runContext(ctx, all, env(nil), io.Discard, logs), "log:\n%s", logs.String())
	return logs.String()
}

// keepSession is Clean Session 0.
func keepSession(o *mqtt.ClientOptions) { o.SetCleanSession(false) }

// served is the flags the broker that takes over from an import runs with.
var served = []string{"-persistent-sessions", "-max-session-expiry", "720h"}

// startNew runs natsmqtt5 as an operator would against the same nats-server and returns its
// address and log. It returns once the listener accepts.
func startNew(t *testing.T, natsURL string, args ...string) (string, *syncBuffer) {
	t.Helper()
	addr, _, logs := runNew(t, natsURL, args...)
	return addr, logs
}

// startStoppableNew is startNew with a handle that stops the broker, as a restart does.
func startStoppableNew(t *testing.T, natsURL string, args ...string) (addr string, stop func()) {
	t.Helper()
	addr, stop, _ = runNew(t, natsURL, args...)
	return addr, stop
}

func runNew(t *testing.T, natsURL string, args ...string) (string, func(), *syncBuffer) {
	t.Helper()
	addr, logs := freeAddr(t), &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	all := append([]string{"-nats", natsURL, "-listen", addr, "-subject-prefix", ""}, args...)
	go func() { done <- runContext(ctx, all, env(nil), io.Discard, logs) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err, "a clean shutdown")
		case <-time.After(10 * time.Second):
			t.Error("natsmqtt5 did not stop")
		}
	})
	t.Cleanup(stop)
	require.Eventually(t, func() bool {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			return false
		}
		_ = c.Close()
		return true
	}, 15*time.Second, 20*time.Millisecond, "natsmqtt5 should listen; log:\n%s", logs.String())
	return addr, stop, logs
}

// device is an unmodified MQTT 3.1.1 client (Eclipse Paho) that knows one address and
// reconnects on its own.
type device struct {
	mqtt.Client
	t       *testing.T
	mu      sync.Mutex
	got     []mqtt.Message
	connect int
}

func newDevice(t *testing.T, url, id string, change ...func(*mqtt.ClientOptions)) *device {
	t.Helper()
	d := &device{t: t}
	o := mqtt.NewClientOptions().AddBroker(url).SetClientID(id).SetProtocolVersion(4).
		SetAutoReconnect(true).SetMaxReconnectInterval(100 * time.Millisecond).
		SetConnectTimeout(5 * time.Second).SetResumeSubs(false).
		SetDefaultPublishHandler(func(_ mqtt.Client, m mqtt.Message) {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.got = append(d.got, m)
		}).
		SetOnConnectHandler(func(mqtt.Client) {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.connect++
		})
	for _, f := range change {
		f(o)
	}
	d.Client = mqtt.NewClient(o)
	return d
}

func (d *device) dial() error {
	tok := d.Connect()
	if !tok.WaitTimeout(10 * time.Second) {
		return context.DeadlineExceeded
	}
	return tok.Error()
}

func (d *device) mustDial() *device {
	d.t.Helper()
	require.NoError(d.t, d.dial())
	d.t.Cleanup(func() { d.Disconnect(50) })
	return d
}

func (d *device) connects() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.connect
}

func (d *device) waitReconnect(n int) {
	d.t.Helper()
	require.Eventually(d.t, func() bool { return d.connects() >= n && d.IsConnectionOpen() },
		10*time.Second, 20*time.Millisecond, "the client should reconnect by itself")
}

func (d *device) sub(filter string, qos byte) byte {
	d.t.Helper()
	tok := d.Subscribe(filter, qos, nil)
	require.True(d.t, tok.WaitTimeout(5*time.Second), "SUBACK for %q", filter)
	require.NoError(d.t, tok.Error())
	return tok.(*mqtt.SubscribeToken).Result()[filter]
}

func (d *device) pub(topic string, qos byte, retain bool, payload string) {
	d.t.Helper()
	tok := d.Publish(topic, qos, retain, payload)
	require.True(d.t, tok.WaitTimeout(5*time.Second), "publish to %q", topic)
	require.NoError(d.t, tok.Error())
}

// find returns the first message received with that payload, waiting up to wait for it.
func (d *device) find(payload string, wait time.Duration) mqtt.Message {
	deadline := time.Now().Add(wait)
	for {
		d.mu.Lock()
		for _, m := range d.got {
			if string(m.Payload()) == payload {
				d.mu.Unlock()
				return m
			}
		}
		d.mu.Unlock()
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (d *device) expect(payload string) mqtt.Message {
	d.t.Helper()
	m := d.find(payload, 5*time.Second)
	require.NotNil(d.t, m, "should receive %q", payload)
	return m
}

// count is how many messages with that payload have arrived so far.
func (d *device) count(payload string) (n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, m := range d.got {
		if string(m.Payload()) == payload {
			n++
		}
	}
	return n
}
