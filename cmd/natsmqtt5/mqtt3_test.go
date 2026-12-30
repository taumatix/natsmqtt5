package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/coder/websocket"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MQTT 3.1 and 3.1.1 clients against the command, started as an operator starts
// it, over each transport it serves: TCP, TLS, WebSocket and WebSocket over TLS.
// The raw bytes are written out from the MQTT 3.1.1 specification (section 3.1,
// 3.2 and 3.8, 3.9) and the IBM MQTT V3.1 specification (section 3.1); the client
// library is Eclipse Paho for Go (github.com/eclipse/paho.mqtt.golang), which
// this module did not write.

func startMQTT3Command(t *testing.T, args ...string) (tcpAddr, wsAddr string) {
	t.Helper()
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)

	tcpAddr, wsAddr = freeAddr(t), freeAddr(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runContext(ctx, append([]string{"-nats", ns.ClientURL(), "-listen", tcpAddr, "-ws-listen", wsAddr, "-log-level", "error"}, args...),
			env(nil), io.Discard, io.Discard)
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
	require.Eventually(t, func() bool {
		c, err := net.DialTimeout("tcp", tcpAddr, time.Second)
		if err == nil {
			_ = c.Close()
		}
		return err == nil
	}, 15*time.Second, 50*time.Millisecond)
	return tcpAddr, wsAddr
}

func str(s string) []byte { return append([]byte{byte(len(s) >> 8), byte(len(s))}, s...) }

func packetOf(first byte, body ...[]byte) []byte {
	var b []byte
	for _, p := range body {
		b = append(b, p...)
	}
	return append([]byte{first, byte(len(b))}, b...)
}

// 3.1.1 section 3.1: "MQTT", level 4, Clean Session, Keep Alive 60.
func connect311(id string) []byte {
	return packetOf(0x10, []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0x02, 0x00, 0x3C}, str(id))
}

// IBM V3.1 section 3.1: "MQIsdp", version 3.
func connect31(id string) []byte {
	return packetOf(0x10, []byte{0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, 0x02, 0x00, 0x3C}, str(id))
}

// subscribeA is SUBSCRIBE for "a" at QoS 1 with Packet Identifier 1 and the SUBACK
// that grants it (3.1.1 sections 3.8 and 3.9).
var (
	subscribeA = packetOf(0x82, []byte{0x00, 0x01}, str("a"), []byte{0x01})
	subackA    = []byte{0x90, 0x03, 0x00, 0x01, 0x01}
	connack    = []byte{0x20, 0x02, 0x00, 0x00}
)

// exchange sends a CONNECT, a SUBSCRIBE, a PINGREQ and a DISCONNECT over rw and
// requires the three answers byte for byte.
func exchange(t *testing.T, rw func(send []byte) []byte, connect []byte) {
	t.Helper()
	assert.Equal(t, connack, rw(connect))
	assert.Equal(t, subackA, rw(subscribeA))
	assert.Equal(t, []byte{0xD0, 0x00}, rw([]byte{0xC0, 0x00}))
}

func rawOver(t *testing.T, nc net.Conn) func([]byte) []byte {
	r := bufio.NewReader(nc)
	return func(send []byte) []byte {
		t.Helper()
		require.NoError(t, nc.SetDeadline(time.Now().Add(5*time.Second)))
		_, err := nc.Write(send)
		require.NoError(t, err)
		head, err := r.Peek(2)
		require.NoError(t, err)
		out := make([]byte, 2+int(head[1]))
		_, err = io.ReadFull(r, out)
		require.NoError(t, err)
		return out
	}
}

func rawOverWS(t *testing.T, ws *websocket.Conn) func([]byte) []byte {
	return func(send []byte) []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, ws.Write(ctx, websocket.MessageBinary, send))
		_, out, err := ws.Read(ctx)
		require.NoError(t, err)
		return out
	}
}

func dialWS(t *testing.T, url string, pool *x509.CertPool, subprotocol string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	opts := &websocket.DialOptions{Subprotocols: []string{subprotocol}}
	if pool != nil {
		opts.HTTPClient = &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}}
	}
	ws, _, err := websocket.Dial(ctx, url, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ws.CloseNow() })
	return ws
}

func TestTheCommandServesMQTT3OverEveryTransport(t *testing.T) {
	certPath, keyPath, pool := selfSigned(t, t.TempDir())
	plainTCP, plainWS := startMQTT3Command(t)
	tlsTCP, tlsWS := startMQTT3Command(t, "-tls-cert", certPath, "-tls-key", keyPath)
	tlsConf := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}

	for name, tc := range map[string]struct {
		connect func(t *testing.T, id string) func([]byte) []byte
	}{
		"tcp": {func(t *testing.T, id string) func([]byte) []byte {
			nc, err := net.DialTimeout("tcp", plainTCP, 5*time.Second)
			require.NoError(t, err)
			t.Cleanup(func() { _ = nc.Close() })
			return rawOver(t, nc)
		}},
		"tls": {func(t *testing.T, id string) func([]byte) []byte {
			nc, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", tlsTCP, tlsConf)
			require.NoError(t, err)
			t.Cleanup(func() { _ = nc.Close() })
			return rawOver(t, nc)
		}},
		"ws": {func(t *testing.T, id string) func([]byte) []byte {
			return rawOverWS(t, dialWS(t, "ws://"+plainWS+"/mqtt", nil, "mqtt"))
		}},
		"wss": {func(t *testing.T, id string) func([]byte) []byte {
			return rawOverWS(t, dialWS(t, "wss://"+tlsWS+"/mqtt", pool, "mqtt"))
		}},
	} {
		t.Run(name+" 3.1.1", func(t *testing.T) { exchange(t, tc.connect(t, "raw311-"+name), connect311("raw311-"+name)) })
		t.Run(name+" 3.1", func(t *testing.T) { exchange(t, tc.connect(t, "raw31-"+name), connect31("raw31-"+name)) })
	}

	// MQTT 3.1 WebSocket clients offer the subprotocol "mqttv3.1".
	exchange(t, rawOverWS(t, dialWS(t, "ws://"+plainWS+"/mqtt", nil, "mqttv3.1")), connect31("raw31-subprotocol"))
}

// A client this module did not write, Eclipse Paho for Go, on each transport and
// both protocol versions it speaks: connect, subscribe, publish at QoS 0, 1 and 2,
// a retained message, and a Will when the connection is cut.
func TestAThirdPartyMQTT3ClientWorksOverEveryTransport(t *testing.T) {
	certPath, keyPath, pool := selfSigned(t, t.TempDir())
	plainTCP, plainWS := startMQTT3Command(t)
	tlsTCP, tlsWS := startMQTT3Command(t, "-tls-cert", certPath, "-tls-key", keyPath)

	for name, tc := range map[string]struct{ url, plain string }{
		"tcp": {"tcp://" + plainTCP, plainTCP},
		"ssl": {"ssl://" + tlsTCP, tlsTCP},
		"ws":  {"ws://" + plainWS + "/mqtt", plainTCP},
		"wss": {"wss://" + tlsWS + "/mqtt", tlsTCP},
	} {
		for _, version := range []uint{3, 4} {
			t.Run(fmt.Sprintf("%s v%d", name, version), func(t *testing.T) {
				open := func(id string, configure func(*mqtt.ClientOptions)) mqtt.Client {
					o := mqtt.NewClientOptions().AddBroker(tc.url).SetClientID(id).SetProtocolVersion(version).
						SetCleanSession(true).SetAutoReconnect(false).SetConnectRetry(false).SetKeepAlive(30 * time.Second).
						SetConnectTimeout(5 * time.Second).SetTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})
					if configure != nil {
						configure(o)
					}
					c := mqtt.NewClient(o)
					tok := c.Connect()
					require.True(t, tok.WaitTimeout(10*time.Second), "connect timed out")
					require.NoError(t, tok.Error())
					t.Cleanup(func() { c.Disconnect(100) })
					return c
				}
				id := name + string(rune('0'+version))
				got := make(chan mqtt.Message, 16)
				sub := open("sub-"+id, nil)
				tok := sub.Subscribe("t/"+id+"/#", 2, func(_ mqtt.Client, m mqtt.Message) { got <- m })
				require.True(t, tok.WaitTimeout(5*time.Second))
				require.NoError(t, tok.Error())

				pub := open("pub-"+id, nil)
				for qos := byte(0); qos <= 2; qos++ {
					tok := pub.Publish("t/"+id+"/q", qos, false, []byte{'p', '0' + qos})
					require.True(t, tok.WaitTimeout(5*time.Second))
					require.NoError(t, tok.Error())
					select {
					case m := <-got:
						assert.Equal(t, []byte{'p', '0' + qos}, m.Payload())
						assert.Equal(t, "t/"+id+"/q", m.Topic())
						assert.False(t, m.Retained())
					case <-time.After(5 * time.Second):
						t.Fatalf("no message at QoS %d", qos)
					}
				}

				// Retained: kept for a subscriber that comes later, flagged retained.
				require.True(t, pub.Publish("r/"+id, 1, true, []byte("kept")).WaitTimeout(5*time.Second))
				late := open("late-"+id, nil)
				lateGot := make(chan mqtt.Message, 2)
				require.True(t, late.Subscribe("r/"+id, 1, func(_ mqtt.Client, m mqtt.Message) { lateGot <- m }).WaitTimeout(5*time.Second))
				select {
				case m := <-lateGot:
					assert.Equal(t, []byte("kept"), m.Payload())
					assert.True(t, m.Retained())
				case <-time.After(5 * time.Second):
					t.Fatal("no retained message")
				}

				// Will: the library's Disconnect sends DISCONNECT, which discards it, so the
				// connection is cut from under it. The library does not give its socket back,
				// so the dialling is done here, on plain TCP.
				if name != "tcp" {
					return
				}
				require.True(t, sub.Subscribe("w/"+id, 1, func(_ mqtt.Client, m mqtt.Message) { got <- m }).WaitTimeout(5*time.Second))
				var cut net.Conn
				open("will-"+id, func(o *mqtt.ClientOptions) {
					o.SetWill("w/"+id, "gone", 1, false)
					o.SetCustomOpenConnectionFn(func(u *url.URL, _ mqtt.ClientOptions) (net.Conn, error) {
						nc, err := net.DialTimeout("tcp", u.Host, 5*time.Second)
						cut = nc
						return nc, err
					})
				})
				require.NoError(t, cut.Close())
				select {
				case m := <-got:
					assert.Equal(t, "w/"+id, m.Topic())
					assert.Equal(t, []byte("gone"), m.Payload())
				case <-time.After(5 * time.Second):
					t.Fatal("no Will")
				}
			})
		}
	}
}

// With -mqtt3=false the command answers an MQTT 3.1.1 CONNECT as it did before
// 3.1.1 was accepted: a CONNACK with Reason Code 0x84, in the MQTT 5 layout.
func TestTheCommandRefusesMQTT3WithTheFlagOff(t *testing.T) {
	tcp, _ := startMQTT3Command(t, "-mqtt3=false")
	nc, err := net.DialTimeout("tcp", tcp, 5*time.Second)
	require.NoError(t, err)
	defer nc.Close()
	reply := rawOver(t, nc)(connect311("off"))
	require.GreaterOrEqual(t, len(reply), 4)
	assert.Equal(t, byte(0x20), reply[0])
	assert.Equal(t, byte(0x84), reply[3])
}

// IBM MQTT V3.1 section 3.1: "Server implementations must allow for the possibility that the User
// Name flag is set, but the User Name string is missing. This is valid, and connections should be
// allowed to continue." MQTT 3.1.1 has no such allowance, so the same shape is closed there without
// a CONNACK [3.1.4-1].
func TestTheCommandAcceptsA31ConnectWhoseFlaggedCredentialsAreMissing(t *testing.T) {
	tcp, _ := startMQTT3Command(t)
	dial := func(t *testing.T) func([]byte) []byte {
		nc, err := net.DialTimeout("tcp", tcp, 5*time.Second)
		require.NoError(t, err)
		t.Cleanup(func() { _ = nc.Close() })
		return rawOver(t, nc)
	}

	t.Run("3.1 with User Name and Password flags and neither field", func(t *testing.T) {
		connect := packetOf(0x10, []byte{0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, 0xC2, 0x00, 0x3C}, str("flagged31"))
		exchange(t, dial(t), connect)
	})

	t.Run("3.1.1 with the same flags is closed without a CONNACK", func(t *testing.T) {
		nc, err := net.DialTimeout("tcp", tcp, 5*time.Second)
		require.NoError(t, err)
		defer nc.Close()
		require.NoError(t, nc.SetDeadline(time.Now().Add(5*time.Second)))
		_, err = nc.Write(packetOf(0x10, []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0xC2, 0x00, 0x3C}, str("flagged311")))
		require.NoError(t, err)
		got, err := io.ReadAll(nc)
		require.NoError(t, err, "the broker closes the connection")
		assert.Empty(t, got, "and sends no CONNACK")
	})
}
