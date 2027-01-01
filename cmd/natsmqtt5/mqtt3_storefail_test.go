package main

import (
	"io"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MQTT 3.1.1 has no Reason Code on PUBACK or PUBREC, so acknowledging a publish that could
// not be stored tells the client it was delivered. The connection is closed instead, and the
// client sends it again (3.1.1 section 4.4).
func TestMQTT3PublishThatCannotBeStoredIsNotAcknowledged(t *testing.T) {
	for name, first := range map[string]byte{"QoS 1": 0x32, "QoS 2": 0x34} {
		t.Run(name, func(t *testing.T) {
			ns := startNATS(t)
			addr, logs := startNew(t, ns.ClientURL())
			client, _ := dialRawV3(t, addr, "publisher")
			nc, err := nats.Connect(ns.ClientURL())
			require.NoError(t, err)
			t.Cleanup(nc.Close)
			js, err := nc.JetStream()
			require.NoError(t, err)
			require.NoError(t, js.DeleteStream("MQTT5_queue"), "log:\n%s", logs)

			client.write(first, append(append(str("a/b"), 0, 7), "lost"...))

			require.NoError(t, client.c.SetReadDeadline(time.Now().Add(10*time.Second)))
			n, err := client.c.Read(make([]byte, 4))
			assert.Zero(t, n, "no acknowledgement")
			assert.ErrorIs(t, err, io.EOF, "the connection is closed")
		})
	}
}
