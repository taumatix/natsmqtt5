package broker_test

import (
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// Options.AllowDollarTopics: nats-server's MQTT support carries "$app/x" as the
// subject "$app.x"; a broker with no prefix refuses it unless the level is listed.
// Each test runs a real nats-server and a broker on TCP.

func withAllowedDollar(levels ...string) func(*broker.Options) {
	return func(o *broker.Options) {
		o.NoSubjectPrefix = true
		o.AllowDollarTopics = levels
	}
}

func TestAllowedDollarTopicMeetsPlainNATSAndOtherClients(t *testing.T) {
	natsURL := startNATS(t)
	addr := startBroker(t, natsURL, withAllowedDollar("$app"))
	nc := plainNATS(t, natsURL)

	sub := dialRaw(t, addr)
	sub.connect(rawConnect("dollar-sub", 0))
	sub.subscribe("$app/#", packet.QoS0)

	// MQTT to MQTT.
	pub := dialRaw(t, addr)
	pub.connect(rawConnect("dollar-pub", 0))
	pub.send(&packet.Publish{Topic: "$app/state/1", Payload: []byte("m")})
	got := sub.expectPublish()
	assert.Equal(t, "$app/state/1", got.Topic)
	assert.Equal(t, "m", string(got.Payload))

	// NATS to MQTT, on the subject nats-server's MQTT would use.
	require.NoError(t, nc.Publish("$app.state.2", []byte("n")))
	got = sub.expectPublish()
	assert.Equal(t, "$app/state/2", got.Topic)
	assert.Equal(t, "n", string(got.Payload))

	// MQTT to NATS.
	seen := make(chan *nats.Msg, 2)
	ns, err := nc.ChanSubscribe("$app.>", seen)
	require.NoError(t, err)
	defer func() { _ = ns.Unsubscribe() }()
	require.NoError(t, nc.Flush())
	pub.send(&packet.Publish{Topic: "$app/state/3", Payload: []byte("o")})
	m := <-seen
	assert.Equal(t, "$app.state.3", m.Subject)
}

// §4.7.2: a '#' or '+' subscription does not receive a '$' topic, listed or not.
func TestAllowedDollarTopicStaysOutOfWildcardSubscriptions(t *testing.T) {
	natsURL := startNATS(t)
	addr := startBroker(t, natsURL, withAllowedDollar("$app"))
	nc := plainNATS(t, natsURL)

	c := dialRaw(t, addr)
	c.connect(rawConnect("dollar-wild", 0))
	c.subscribe("#", packet.QoS0)
	c.subscribe("+/x", packet.QoS0)

	require.NoError(t, nc.Publish("$app.x", []byte("no")))
	require.NoError(t, nc.Publish("plain.after", []byte("sentinel")))
	got := c.expectPublish()
	assert.Equal(t, "plain/after", got.Topic, "the first message to arrive is the ordinary one")
	c.expectNothing()
}

// Listing one level opens that level only, and never NATS's or the broker's own.
func TestAllowedDollarTopicOpensOnlyTheListedLevel(t *testing.T) {
	natsURL := startNATS(t)
	addr := startBroker(t, natsURL, withAllowedDollar("$app"))

	c := dialRaw(t, addr)
	c.connect(rawConnect("dollar-closed", 0))

	assert.Equal(t, packet.Success, c.publishCode("$app/x", packet.QoS1, 1))
	for i, topic := range []string{"$other/x", "$JS/API/STREAM/DELETE/MQTT5_queue", "$KV/x", "$SYS/x", "$queue/x", "$retained/x", "_INBOX/x", "_NATSMQTT5/x"} {
		code := c.publishCode(topic, packet.QoS1, uint16(i+2))
		assert.NotEqual(t, packet.Success, code, "publish to %q", topic)
	}
	for _, filter := range []string{"$other/#", "$JS/#", "$share/g/$KV/#", "$share/g/$other/#"} {
		codes := c.subscribeCodes(filter, packet.QoS0)
		require.Len(t, codes, 1)
		assert.GreaterOrEqual(t, byte(codes[0]), byte(0x80), "subscribe to %q", filter)
	}
	codes := c.subscribeCodes("$share/g/$app/#", packet.QoS0)
	require.Len(t, codes, 1)
	assert.Less(t, byte(codes[0]), byte(0x80), "a shared subscription under the listed level")
}

// The broker's queue and retained streams work under a listed level too.
func TestAllowedDollarTopicQueuesAndRetains(t *testing.T) {
	natsURL := startNATS(t)
	var logs syncBuffer
	addr := startBroker(t, natsURL, withAllowedDollar("$app"), loggingBroker(t, &logs))
	startBroker(t, natsURL, withAllowedDollar("$app"))

	away := dialRaw(t, addr)
	away.connect(rawConnect("dollar-away", 300))
	away.subscribe("$app/queued", packet.QoS1)
	away.drop()
	waitDetached(t, &logs, "dollar-away")

	nc := plainNATS(t, natsURL)
	msg := nats.NewMsg("$app.queued")
	msg.Data = []byte("kept")
	msg.Header.Set("Mqtt5-Qos", "1")
	require.NoError(t, nc.PublishMsg(msg))
	require.NoError(t, nc.Flush())

	pub := dialRaw(t, addr)
	pub.connect(rawConnect("dollar-pub", 0))
	pub.send(&packet.Publish{Topic: "$app/retained", Payload: []byte("r"), Retain: true})

	back := dialRaw(t, addr)
	back.connect(rawConnect("dollar-away", 300))
	p := back.expectPublish()
	assert.Equal(t, "$app/queued", p.Topic)
	assert.Equal(t, "kept", string(p.Payload))
	back.send(&packet.Puback{Ack: packet.Ack{PacketID: p.PacketID}})

	late := dialRaw(t, addr)
	late.connect(rawConnect("dollar-late", 0))
	late.subscribe("$app/retained", packet.QoS0)
	r := late.expectPublish()
	assert.Equal(t, "$app/retained", r.Topic)
	assert.True(t, r.Retain)
}

func TestAllowDollarTopicsIsRejectedWhenItCannotWork(t *testing.T) {
	natsURL := startNATS(t)
	for name, o := range map[string]broker.Options{
		"with a prefix":      {NATSURL: natsURL, AllowDollarTopics: []string{"$app"}},
		"a level of NATS":    {NATSURL: natsURL, NoSubjectPrefix: true, AllowDollarTopics: []string{"$JS"}},
		"a level of broker":  {NATSURL: natsURL, NoSubjectPrefix: true, AllowDollarTopics: []string{"$queue"}},
		"no dollar":          {NATSURL: natsURL, NoSubjectPrefix: true, AllowDollarTopics: []string{"app"}},
		"more than a level":  {NATSURL: natsURL, NoSubjectPrefix: true, AllowDollarTopics: []string{"$app/x"}},
		"a NATS wildcard":    {NATSURL: natsURL, NoSubjectPrefix: true, AllowDollarTopics: []string{"$app*"}},
		"a MQTT wildcard":    {NATSURL: natsURL, NoSubjectPrefix: true, AllowDollarTopics: []string{"$app#"}},
		"a bare dollar sign": {NATSURL: natsURL, NoSubjectPrefix: true, AllowDollarTopics: []string{"$"}},
	} {
		_, err := broker.New(o)
		assert.ErrorIs(t, err, broker.ErrInvalidOptions, name)
	}
}
