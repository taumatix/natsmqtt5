package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

// connectV3With is a Clean Session CONNECT with a User Name and Password. 3.1.1 section 3.1
// ("MQTT", level 4) and IBM MQTT V3.1 section 3.1 ("MQIsdp", level 3) lay the flags out the
// same way: User Name 0x80, Password 0x40, Clean Session 0x02.
func connectV3With(level byte, clientID, user, pass string) []byte {
	flags := byte(0x02)
	if user != "" {
		flags |= 0x80
	}
	if pass != "" {
		flags |= 0x40
	}
	var body []byte
	if level == 3 {
		body = append(body, str("MQIsdp")...)
	} else {
		body = append(body, str("MQTT")...)
	}
	body = append(body, level, flags, 0x00, 0x3C)
	body = append(body, str(clientID)...)
	if user != "" {
		body = append(body, str(user)...)
	}
	if pass != "" {
		body = append(body, str(pass)...)
	}
	return append([]byte{0x10, byte(len(body))}, body...)
}

// One port, one password file, one client CA, three protocol versions. The CONNACK return codes
// are the ones 3.1.1 section 3.2.2.3 defines: 0 accepted, 2 identifier rejected, 4 bad user name
// or password, 5 not authorized.
func TestTheSamePortAuthenticatesMQTT31And311And5(t *testing.T) {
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
	require.NoError(t, os.WriteFile(passwords, []byte("bob:"+string(hash)+"\n"), 0o600))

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
	require.Eventually(t, func() bool {
		code, err := connackCode(t, tcpAddr, serverPool, &alice, connectV3With(4, "alice-wait", "", ""))
		return err == nil && code == 0x00
	}, 15*time.Second, 100*time.Millisecond, "the listener answers a 3.1.1 client certificate")

	versions := []struct {
		name    string
		connect func(id, user, pass string) []byte
	}{
		{"3.1", func(id, u, p string) []byte { return connectV3With(3, id, u, p) }},
		{"3.1.1", func(id, u, p string) []byte { return connectV3With(4, id, u, p) }},
		{"5", connectWith},
	}
	// The code each version answers with: v3 has six return codes, v5 has reason codes.
	codes := map[string][3]byte{ // 3.1, 3.1.1, 5
		"ok":          {0x00, 0x00, 0x00},
		"badPassword": {0x04, 0x04, 0x86},
		"notAuth":     {0x05, 0x05, 0x87},
		"badClientID": {0x02, 0x02, 0x85},
	}
	for i, v := range versions {
		for _, tc := range []struct {
			name string
			cert *tls.Certificate
			conn func(id string) []byte
			want string
		}{
			{"a verified certificate", &alice, func(id string) []byte { return v.connect("alice-"+id, "", "") }, "ok"},
			{"a password", nil, func(id string) []byte { return v.connect("bob-"+id, "bob", "s3cret") }, "ok"},
			{"a certificate and a matching password", &alice, func(id string) []byte { return v.connect("bob-"+id, "bob", "s3cret") }, "ok"},
			{"a wrong password", nil, func(id string) []byte { return v.connect("bob-"+id, "bob", "nope") }, "badPassword"},
			{"a wrong password beside a valid certificate", &alice, func(id string) []byte { return v.connect("alice-"+id, "bob", "nope") }, "badPassword"},
			{"no certificate and no credentials", nil, func(id string) []byte { return v.connect("anon-"+id, "", "") }, "notAuth"},
			{"another principal's identifier", nil, func(id string) []byte { return v.connect("alice-"+id, "bob", "s3cret") }, "badClientID"},
		} {
			t.Run(fmt.Sprintf("%s/%s", v.name, tc.name), func(t *testing.T) {
				code, err := connackCode(t, tcpAddr, serverPool, tc.cert, tc.conn(fmt.Sprintf("v%d", i)))
				require.NoError(t, err)
				assert.Equal(t, codes[tc.want][i], code)
			})
		}
		t.Run(v.name+"/a certificate from another CA never reaches CONNECT", func(t *testing.T) {
			forged := stranger.clientCert(t, "alice")
			_, err := connackCode(t, tcpAddr, serverPool, &forged, v.connect("alice-forged", "", ""))
			assert.Error(t, err)
		})
	}

	// A client this module did not write, over mutual TLS and over a password, on the TLS
	// TCP port and the WebSocket one, for the two versions Paho speaks (3 is 3.1, 4 is 3.1.1).
	for _, tc := range []struct{ name, url string }{
		{"ssl", "ssl://" + tcpAddr},
		{"wss", "wss://" + wsAddr + "/mqtt"},
	} {
		for _, version := range []uint{3, 4} {
			for _, mode := range []string{"certificate", "password"} {
				t.Run(fmt.Sprintf("paho %s v%d %s", tc.name, version, mode), func(t *testing.T) {
					conf := &tls.Config{RootCAs: serverPool, MinVersion: tls.VersionTLS12}
					id := fmt.Sprintf("alice-paho-%s-%d", tc.name, version)
					o := mqtt.NewClientOptions().AddBroker(tc.url).SetProtocolVersion(version).SetCleanSession(true).
						SetAutoReconnect(false).SetConnectRetry(false).SetConnectTimeout(5 * time.Second)
					if mode == "certificate" {
						conf.Certificates = []tls.Certificate{alice}
					} else {
						id = fmt.Sprintf("bob-paho-%s-%d", tc.name, version)
						o.SetUsername("bob").SetPassword("s3cret")
					}
					c := mqtt.NewClient(o.SetClientID(id).SetTLSConfig(conf))
					tok := c.Connect()
					require.True(t, tok.WaitTimeout(10*time.Second))
					require.NoError(t, tok.Error())
					defer c.Disconnect(100)

					got := make(chan string, 1)
					require.NoError(t, subscribeWait(c, id+"/in", func(p string) { got <- p }))
					pub := c.Publish(id+"/in", 1, false, "hello")
					require.True(t, pub.WaitTimeout(5*time.Second))
					require.NoError(t, pub.Error())
					select {
					case p := <-got:
						assert.Equal(t, "hello", p)
					case <-time.After(5 * time.Second):
						t.Fatal("the message never came back")
					}
				})
			}
		}
	}

	t.Run("paho with a wrong password is refused", func(t *testing.T) {
		o := mqtt.NewClientOptions().AddBroker("ssl://" + tcpAddr).SetProtocolVersion(4).SetClientID("bob-paho-bad").
			SetUsername("bob").SetPassword("nope").SetAutoReconnect(false).SetConnectRetry(false).SetConnectTimeout(5 * time.Second).
			SetTLSConfig(&tls.Config{RootCAs: serverPool, MinVersion: tls.VersionTLS12})
		c := mqtt.NewClient(o)
		tok := c.Connect()
		require.True(t, tok.WaitTimeout(10*time.Second))
		assert.Error(t, tok.Error())
	})
}

func subscribeWait(c mqtt.Client, topic string, fn func(string)) error {
	tok := c.Subscribe(topic, 1, func(_ mqtt.Client, m mqtt.Message) { fn(string(m.Payload())) })
	if !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("subscribe to %s timed out", topic)
	}
	return tok.Error()
}
