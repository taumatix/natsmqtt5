package main

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rawV3 is a hand-driven MQTT 3.1.1 connection with Clean Session 0, for stopping a QoS 2
// exchange part way, which no client library does on request (MQTT 3.1.1 section 4.3.3).
type rawV3 struct {
	t *testing.T
	c net.Conn
}

func dialRawV3(t *testing.T, addr, clientID string) (*rawV3, bool) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	body := append(str("MQTT"), 4, 0, 0, 60) // level 4, Clean Session off
	body = append(body, str(clientID)...)
	r := &rawV3{t: t, c: c}
	r.write(0x10, body)
	ack := r.read(4)
	require.Equal(t, byte(0x20), ack[0])
	require.Equal(t, byte(0), ack[3], "CONNACK return code")
	return r, ack[2]&1 == 1
}

func (r *rawV3) write(first byte, body []byte) {
	r.t.Helper()
	require.Less(r.t, len(body), 128)
	_, err := r.c.Write(append([]byte{first, byte(len(body))}, body...))
	require.NoError(r.t, err)
}

func (r *rawV3) read(n int) []byte {
	r.t.Helper()
	require.NoError(r.t, r.c.SetReadDeadline(time.Now().Add(5*time.Second)))
	b := make([]byte, n)
	_, err := io.ReadFull(r.c, b)
	require.NoError(r.t, err)
	return b
}

// publishQoS2 sends a QoS 2 PUBLISH (section 3.3) with Packet Identifier 7 and reads the PUBREC.
func (r *rawV3) publishQoS2(first byte, topic, payload string) {
	r.t.Helper()
	r.write(first, append(append(str(topic), 0, 7), payload...))
	assert.Equal(r.t, []byte{0x50, 2, 0, 7}, r.read(4), "PUBREC")
}

// release sends PUBREL (section 3.6) and reads the PUBCOMP.
func (r *rawV3) release() {
	r.t.Helper()
	r.write(0x62, []byte{0, 7})
	assert.Equal(r.t, []byte{0x70, 2, 0, 7}, r.read(4), "PUBCOMP")
}

// A QoS 2 publish stopped between PUBREC and PUBREL is held by nats-server and not yet
// delivered. After the move the client finishes the exchange, or, if the PUBREC never reached
// it, sends the PUBLISH again with DUP: either way it is delivered once.
func TestMigrationQoS2HalfWay(t *testing.T) {
	for name, resume := range map[string]func(*rawV3){
		"the client had the PUBREC": func(r *rawV3) { r.release() },
		"the client did not": func(r *rawV3) {
			r.publishQoS2(0x3c, "orders/1", "once") // DUP, QoS 2
			r.release()
		},
	} {
		t.Run(name, func(t *testing.T) {
			old := startOld(t)
			reader := newDevice(t, "tcp://"+old.mqtt, "reader", keepSession).mustDial()
			reader.sub("orders/#", 2)
			reader.Disconnect(100)
			writer, _ := dialRawV3(t, old.mqtt, "writer")
			writer.publishQoS2(0x34, "orders/1", "once")
			retainer, _ := dialRawV3(t, old.mqtt, "retainer")
			retainer.publishQoS2(0x35, "state/1", "kept") // RETAIN

			ns := old.disableMQTT(t)
			nc, err := nats.Connect(ns.ClientURL())
			require.NoError(t, err)
			t.Cleanup(nc.Close)
			app, err := nc.SubscribeSync("orders.>")
			require.NoError(t, err)
			require.NoError(t, nc.Flush())

			logs := importState(t, ns.ClientURL())
			addr, _ := startNew(t, ns.ClientURL(), served...)
			back, present := dialRawV3(t, addr, "writer")
			require.True(t, present, "Session Present; import log:\n%s", logs)
			resume(back)

			got := newDevice(t, "tcp://"+addr, "reader", keepSession).mustDial()
			assert.Equal(t, byte(2), got.expect("once").Qos())
			late := newDevice(t, "tcp://"+addr, "late").mustDial()
			late.sub("state/1", 1)
			assert.True(t, late.expect("kept").Retained())
			time.Sleep(500 * time.Millisecond)
			assert.Equal(t, 1, got.count("once"))
			_, err = app.NextMsg(time.Second)
			require.NoError(t, err, "a NATS application sees it")
			_, err = app.NextMsg(200 * time.Millisecond)
			assert.ErrorIs(t, err, nats.ErrTimeout, "and sees it once")
		})
	}
}
