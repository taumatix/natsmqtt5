package broker_test

import (
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// Options.NoSubjectPrefix: MQTT topic a/b is the NATS subject a.b, as in
// nats-server's own MQTT support, so a plain NATS client and an MQTT client meet
// on the same names. Each test runs a real nats-server and a broker on TCP.

func withNoSubjectPrefix(o *broker.Options) { o.NoSubjectPrefix = true }

func TestNoSubjectPrefixMeetsPlainNATSOnTheSameNames(t *testing.T) {
	natsURL := startNATS(t)
	addr := startBroker(t, natsURL, withNoSubjectPrefix)
	nc := plainNATS(t, natsURL)

	seen := make(chan *nats.Msg, 4)
	sub, err := nc.ChanSubscribe("sensors.>", seen)
	require.NoError(t, err)
	require.NoError(t, nc.Flush())
	defer func() { _ = sub.Unsubscribe() }()

	c := dialRaw(t, addr)
	c.connect(rawConnect("bare-1", 0))
	c.subscribe("sensors/#", packet.QoS0)

	// NATS to MQTT.
	require.NoError(t, nc.Publish("sensors.temp", []byte("from-nats")))
	got := c.expectPublish()
	assert.Equal(t, "sensors/temp", got.Topic)
	assert.Equal(t, "from-nats", string(got.Payload))
	<-seen // the NATS subscriber sees its own publish; drain it

	// MQTT to NATS.
	c.send(&packet.Publish{Topic: "sensors/hum/1", Payload: []byte("from-mqtt")})
	select {
	case m := <-seen:
		assert.Equal(t, "sensors.hum.1", m.Subject)
		assert.Equal(t, "from-mqtt", string(m.Data))
	case <-time.After(5 * time.Second):
		t.Fatal("the NATS subscriber saw nothing")
	}
}

// '#' is NATS's '>' with no prefix, which also matches every reply another NATS
// client is waiting for and NATS's own subjects. None of them may reach MQTT.
func TestNoSubjectPrefixKeepsNATSInternalsAwayFromMQTT(t *testing.T) {
	natsURL := startNATS(t)
	addr := startBroker(t, natsURL, withNoSubjectPrefix)
	nc := plainNATS(t, natsURL)

	c := dialRaw(t, addr)
	c.connect(rawConnect("bare-2", 0))
	c.subscribe("#", packet.QoS0)

	require.NoError(t, nc.Publish("_INBOX.someone.else", []byte("reply")))
	require.NoError(t, nc.Publish("$JS.API.INFO", []byte("api")))
	require.NoError(t, nc.Publish("_NATSMQTT5.x", []byte("own")))
	require.NoError(t, nc.Publish("plain.after", []byte("sentinel")))
	got := c.expectPublish()
	assert.Equal(t, "plain/after", got.Topic, "the first message to arrive is the ordinary one")
	c.expectNothing()

	// A client cannot reach them either, by publishing or by subscribing.
	for i, topic := range []string{"_INBOX/x", "$JS/API/STREAM/DELETE/MQTT5_queue", "_NATSMQTT5/reauthorize", "$queue/x"} {
		code := c.publishCode(topic, packet.QoS1, uint16(i+1))
		assert.NotEqual(t, packet.Success, code, "publish to %q", topic)
	}
	for _, filter := range []string{"_INBOX/#", "$JS/#", "$share/g/$KV/#"} {
		codes := c.subscribeCodes(filter, packet.QoS0)
		require.Len(t, codes, 1)
		assert.GreaterOrEqual(t, byte(codes[0]), byte(0x80), "subscribe to %q", filter)
	}
}

// A QoS 1 message a plain NATS client publishes with the Mqtt5-Qos header reaches a session that
// was away, and a retained message reaches a later subscriber: the queue group on ">" and the
// retained stream both work with no prefix.
func TestNoSubjectPrefixQueuesAndRetains(t *testing.T) {
	natsURL := startNATS(t)
	var logs syncBuffer
	addr := startBroker(t, natsURL, withNoSubjectPrefix, loggingBroker(t, &logs))
	startBroker(t, natsURL, withNoSubjectPrefix)

	away := dialRaw(t, addr)
	away.connect(rawConnect("bare-away", 300))
	away.subscribe("queued/away", packet.QoS1)
	away.drop()
	waitDetached(t, &logs, "bare-away")

	nc := plainNATS(t, natsURL)
	msg := nats.NewMsg("queued.away")
	msg.Data = []byte("kept")
	msg.Header.Set("Mqtt5-Qos", "1")
	require.NoError(t, nc.PublishMsg(msg))
	require.NoError(t, nc.Flush())

	pub := dialRaw(t, addr)
	pub.connect(rawConnect("bare-pub", 0))
	pub.send(&packet.Publish{Topic: "kept/retained", Payload: []byte("r"), Retain: true})

	back := dialRaw(t, addr)
	back.connect(rawConnect("bare-away", 300))
	p := back.expectPublish()
	assert.Equal(t, "queued/away", p.Topic)
	assert.Equal(t, "kept", string(p.Payload))
	back.send(&packet.Puback{Ack: packet.Ack{PacketID: p.PacketID}})

	late := dialRaw(t, addr)
	late.connect(rawConnect("bare-late", 0))
	late.subscribe("kept/#", packet.QoS0)
	r := late.expectPublish()
	assert.Equal(t, "kept/retained", r.Topic)
	assert.True(t, r.Retain)
}

// An empty value for the default is not no prefix: the default stays "mqtt" until v1.10.
func TestSubjectPrefixDefaultIsStillMqtt(t *testing.T) {
	natsURL := startNATS(t)
	addr := startBroker(t, natsURL)
	nc := plainNATS(t, natsURL)

	c := dialRaw(t, addr)
	c.connect(rawConnect("def-1", 0))
	c.subscribe("a/b", packet.QoS0)
	require.NoError(t, nc.Publish("a.b", []byte("no")))
	c.expectNothing()
	require.NoError(t, nc.Publish("mqtt.a.b", []byte("yes")))
	assert.Equal(t, "a/b", c.expectPublish().Topic)
}

// Started with the default prefix chosen by nobody, the broker says so in its log.
func TestDefaultedSubjectPrefixWarns(t *testing.T) {
	natsURL := startNATS(t)
	var logs syncBuffer
	startBroker(t, natsURL, loggingBroker(t, &logs), func(o *broker.Options) { o.SubjectPrefixDefaulted = true })
	assert.Eventually(t, func() bool { return strings.Contains(logs.String(), "from v1.10 the default will be no prefix") },
		5*time.Second, 20*time.Millisecond)

	var quiet syncBuffer
	startBroker(t, natsURL, loggingBroker(t, &quiet))
	assert.Eventually(t, func() bool { return strings.Contains(quiet.String(), "mqtt broker listening") },
		5*time.Second, 20*time.Millisecond)
	assert.NotContains(t, quiet.String(), "v1.10")
}
