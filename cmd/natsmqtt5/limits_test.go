package main

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// connectWithSessionExpiry is a clean-start CONNECT that asks for a Session Expiry Interval of
// seconds (the property 0x11, MQTT-5.0 §3.1.2.11.2).
func connectWithSessionExpiry(clientID string, seconds uint32) []byte {
	body := []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x05, 0x02, 0x00, 0x3C}
	body = append(body, 0x05, 0x11, byte(seconds>>24), byte(seconds>>16), byte(seconds>>8), byte(seconds))
	body = append(body, byte(len(clientID)>>8), byte(len(clientID)))
	body = append(body, clientID...)
	return append([]byte{0x10, byte(len(body))}, body...)
}

// sessionExpiryInConnack runs the command with args, asks for two hours, and returns the Session
// Expiry Interval the CONNACK names, or 0 if it names none. A broker that grants the request says
// nothing; one that cuts it says what it granted (MQTT-5.0 §3.2.2.3.2).
func sessionExpiryInConnack(t *testing.T, ns *natsserver.Server, args ...string) uint32 {
	t.Helper()
	addr := freeAddr(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runContext(ctx, append([]string{"-nats", ns.ClientURL(), "-listen", addr, "-log-level", "error"}, args...),
			env(nil), io.Discard, io.Discard)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the command did not stop")
		}
	})

	var conn net.Conn
	require.Eventually(t, func() bool {
		var err error
		conn, err = net.DialTimeout("tcp", addr, time.Second)
		return err == nil
	}, 15*time.Second, 100*time.Millisecond)
	defer conn.Close()
	_, err := conn.Write(connectWithSessionExpiry("limits-"+addr, 7200))
	require.NoError(t, err)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	buf := make([]byte, 64)
	n, err := conn.Read(buf)
	require.NoError(t, err)
	require.GreaterOrEqual(t, n, 5)
	require.Equal(t, byte(0x20), buf[0], "a CONNACK")
	require.Equal(t, byte(0x00), buf[3], "Success")

	propsLen := int(buf[4])
	props := buf[5 : 5+propsLen]
	for i := 0; i < len(props); {
		id := props[i]
		i++
		switch id {
		case 0x11:
			return uint32(props[i])<<24 | uint32(props[i+1])<<16 | uint32(props[i+2])<<8 | uint32(props[i+3])
		case 0x24, 0x25, 0x28, 0x29, 0x2A: // Maximum QoS, Retain Available, and the other one-byte flags
			i++
		case 0x13, 0x21, 0x22: // Server Keep Alive, Receive Maximum, Topic Alias Maximum: two bytes
			i += 2
		case 0x27: // Maximum Packet Size: four bytes
			i += 4
		default:
			t.Fatalf("a property the test does not skip: 0x%02x", id)
		}
	}
	return 0
}

// -max-session-expiry changes what a client is told: with the default a request for two hours is
// cut to one, and with -max-session-expiry 24h it is granted. Real NATS server, real socket, real CONNECT.
func TestTheCommandHonoursMaxSessionExpiry(t *testing.T) {
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)

	assert.Equal(t, uint32(3600), sessionExpiryInConnack(t, ns), "the default cap is one hour")
	assert.Equal(t, uint32(0), sessionExpiryInConnack(t, ns, "-max-session-expiry", "24h"),
		"a request under the cap is granted as asked, which the CONNACK does not repeat")
	assert.Equal(t, uint32(1800), sessionExpiryInConnack(t, ns, "-max-session-expiry", "30m"), "a lower cap cuts it")
}

func TestTombstoneAndRewindFlags(t *testing.T) {
	cfg, err := parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Zero(t, cfg.broker.RetainedTombstoneTTL, "unset keeps the engine's default of 24 hours")
	assert.Zero(t, cfg.broker.OfflineQueueRewind, "unset keeps the engine's default of 10 seconds")

	cfg, err = parseConfig([]string{"-retained-tombstone-ttl", "72h", "-offline-queue-rewind", "1m"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 72*time.Hour, cfg.broker.RetainedTombstoneTTL)
	assert.Equal(t, time.Minute, cfg.broker.OfflineQueueRewind)

	cfg, err = parseConfig([]string{"-retained-tombstone-ttl", "-1s"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Negative(t, cfg.broker.RetainedTombstoneTTL, "negative keeps tombstones for ever")

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_OFFLINE_QUEUE_REWIND": "30s"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 30*time.Second, cfg.broker.OfflineQueueRewind)

	_, err = parseConfig([]string{"-offline-queue-rewind", "-5s"}, env(nil), io.Discard)
	assert.ErrorContains(t, err, "-offline-queue-rewind")
}

func TestTopicAliasMaximumAndSweepFlags(t *testing.T) {
	cfg, err := parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Nil(t, cfg.broker.TopicAliasMaximum, "unset leaves the engine's default of 64")
	assert.Zero(t, cfg.broker.SessionSweepInterval)

	cfg, err = parseConfig([]string{"-topic-alias-maximum", "0", "-session-sweep-interval", "5s"}, env(nil), io.Discard)
	require.NoError(t, err)
	require.NotNil(t, cfg.broker.TopicAliasMaximum)
	assert.Zero(t, *cfg.broker.TopicAliasMaximum, "zero is a value: no inbound aliases")
	assert.Equal(t, 5*time.Second, cfg.broker.SessionSweepInterval)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_TOPIC_ALIAS_MAXIMUM": "200"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, uint16(200), *cfg.broker.TopicAliasMaximum)

	for _, bad := range [][]string{{"-topic-alias-maximum", "-2"}, {"-topic-alias-maximum", "70000"}, {"-session-sweep-interval", "-1s"}} {
		_, err := parseConfig(bad, env(nil), io.Discard)
		assert.Error(t, err, "%v", bad)
	}
}
