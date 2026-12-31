package broker_test

import (
	"bufio"
	"net"
	"strconv"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// A NATS server running its own MQTT listener and a natsmqtt5 broker on the same
// JetStream account, with no subject prefix so both sit on the same subjects.
// They keep their data in different streams ($MQTT_rmsgs, $MQTT_sess, ... against
// MQTT5_retained and the KV buckets), so neither sees the other's retained
// messages or sessions, and neither damages the other's.

func startNATSWithMQTT(t *testing.T) (natsURL, mqttAddr string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())

	opts := &natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(),
		NoLog: true, NoSigs: true, ServerName: "coexist",
	}
	opts.MQTT.Host, opts.MQTT.Port = "127.0.0.1", port
	srv, err := natsserver.NewServer(opts)
	require.NoError(t, err)
	go srv.Start()
	require.True(t, srv.ReadyForConnections(10*time.Second))
	t.Cleanup(srv.Shutdown)
	return srv.ClientURL(), net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}

// mqtt311 is a hand-written MQTT 3.1.1 client, enough to talk to nats-server.
type mqtt311 struct {
	t  *testing.T
	nc net.Conn
	r  *bufio.Reader
}

func dialMQTT311(t *testing.T, addr, clientID string) (*mqtt311, bool) {
	t.Helper()
	nc, err := net.DialTimeout("tcp", addr, 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = nc.Close() })
	c := &mqtt311{t: t, nc: nc, r: bufio.NewReader(nc)}
	body := append([]byte{0, 4, 'M', 'Q', 'T', 'T', 4, 0, 0, 60}, c.str(clientID)...) // clean session off
	c.write(0x10, body)
	ack := c.readN(4)
	require.Equal(t, byte(0x20), ack[0])
	require.Equal(t, byte(0), ack[3], "CONNACK return code")
	return c, ack[2]&1 == 1
}

func (c *mqtt311) str(s string) []byte { return append([]byte{byte(len(s) >> 8), byte(len(s))}, s...) }

func (c *mqtt311) write(first byte, body []byte) {
	c.t.Helper()
	require.Less(c.t, len(body), 128)
	_, err := c.nc.Write(append([]byte{first, byte(len(body))}, body...))
	require.NoError(c.t, err)
}

func (c *mqtt311) readN(n int) []byte {
	c.t.Helper()
	require.NoError(c.t, c.nc.SetReadDeadline(time.Now().Add(5*time.Second)))
	b := make([]byte, n)
	_, err := c.r.Read(b[:1])
	require.NoError(c.t, err)
	for i := 1; i < n; i++ {
		_, err := c.r.Read(b[i : i+1])
		require.NoError(c.t, err)
	}
	return b
}

func (c *mqtt311) publishRetained(topic, payload string) {
	c.t.Helper()
	c.write(0x31, append(c.str(topic), payload...))
	time.Sleep(300 * time.Millisecond) // QoS 0 has no ack; let nats-server store it
}

// subscribe returns the payload of the retained message the subscription got, or "".
func (c *mqtt311) subscribe(topic string) string {
	c.t.Helper()
	c.write(0x82, append([]byte{0, 1}, append(c.str(topic), 0)...))
	require.Equal(c.t, byte(0x90), c.readN(5)[0], "SUBACK")
	require.NoError(c.t, c.nc.SetReadDeadline(time.Now().Add(700*time.Millisecond)))
	head, err := c.r.Peek(2)
	if err != nil {
		return ""
	}
	require.Equal(c.t, byte(0x31), head[0], "a retained PUBLISH")
	buf := make([]byte, 2+int(head[1]))
	_, err = c.r.Read(buf)
	require.NoError(c.t, err)
	tl := int(buf[2])<<8 | int(buf[3])
	return string(buf[4+tl:])
}

func TestBesideNATSServersMQTTNeitherSeesTheOthersRetainedMessagesOrSessions(t *testing.T) {
	natsURL, mqttAddr := startNATSWithMQTT(t)
	addr := startBroker(t, natsURL, withNoSubjectPrefix, func(o *broker.Options) { o.PersistentSessions = true })

	// nats-server's side: a session for "shared-id" and a retained message.
	theirs, present := dialMQTT311(t, mqttAddr, "shared-id")
	assert.False(t, present)
	theirs.publishRetained("from/natsserver", "theirs")
	assert.Equal(t, "theirs", theirs.subscribe("from/natsserver"), "nats-server serves its own retained message")

	// natsmqtt5's side, the same Client Identifier: a new session, and no retained message.
	ours := dialRaw(t, addr)
	ack := ours.connect(rawConnect("shared-id", 300))
	assert.False(t, ack.SessionPresent, "natsmqtt5 does not resume nats-server's session")
	ours.subscribe("from/natsserver", packet.QoS0)
	ours.expectNothing()

	// And the other way round.
	ours.send(&packet.Publish{Topic: "from/natsmqtt5", Payload: []byte("ours"), Retain: true})
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, "", theirs.subscribe("from/natsmqtt5"), "nats-server does not read MQTT5_retained")
	late := dialRaw(t, addr)
	late.connect(rawConnect("late", 0))
	late.subscribe("from/natsmqtt5", packet.QoS0)
	got := late.expectPublish()
	assert.Equal(t, "ours", string(got.Payload))

	// Neither side's session record was overwritten by the other's.
	theirs.nc.Close()
	_, present = dialMQTT311(t, mqttAddr, "shared-id")
	assert.True(t, present, "nats-server still has its session")
	ours.drop()
	again := dialRaw(t, addr)
	ack = again.connect(rawConnect("shared-id", 300))
	assert.True(t, ack.SessionPresent, "natsmqtt5 still has its session")
}
