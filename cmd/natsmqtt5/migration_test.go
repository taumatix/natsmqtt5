package main

import (
	"strings"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// moveDNS repoints the name at natsmqtt5 and drops the connections to nats-server.
func moveDNS(d *dnsName, to string) {
	d.point(to)
	d.drop()
}

func TestMigrationLiveTraffic(t *testing.T) {
	old := startOld(t)
	dns := newDNSName(t, old.mqtt)
	url := "tcp://" + dns.addr()

	sub := newDevice(t, url, "dashboard").mustDial()
	pub := newDevice(t, url, "sensor").mustDial()
	app, err := nats.Connect(old.ns.ClientURL())
	require.NoError(t, err)
	t.Cleanup(app.Close)
	fromMQTT, err := app.SubscribeSync("plant.>")
	require.NoError(t, err)

	addr, _ := startNew(t, old.ns.ClientURL())
	moveDNS(dns, addr)
	sub.waitReconnect(2)
	pub.waitReconnect(2)

	for qos := byte(0); qos <= 2; qos++ {
		payload := "q" + string('0'+rune(qos))
		filter := "plant/" + payload + "/+"
		assert.Equal(t, qos, sub.sub(filter, qos), "granted QoS")
		pub.pub("plant/"+payload+"/temp", qos, false, payload)
		assert.Equal(t, qos, sub.expect(payload).Qos(), "delivered QoS")
		m, err := fromMQTT.NextMsg(5 * time.Second)
		require.NoError(t, err, "a NATS application still sees the MQTT publish")
		assert.Equal(t, "plant."+payload+".temp", m.Subject)
		assert.Equal(t, payload, string(m.Data))
	}
	require.NoError(t, app.Publish("plant.q1.cmd", []byte("from-nats")))
	assert.Equal(t, byte(0), sub.expect("from-nats").Qos())
}

func TestMigrationRetained(t *testing.T) {
	old := startOld(t)
	dns := newDNSName(t, old.mqtt)
	url := "tcp://" + dns.addr()

	pub := newDevice(t, url, "sensor").mustDial()
	pub.pub("home/kitchen/temp", 1, true, "21.5")
	pub.pub("home/hall/temp", 0, true, "19")
	pub.pub("a.b//c/", 1, true, "odd-levels")
	pub.pub("lit/*", 1, true, "star-level") // stored by nats-server as the literal token "*"
	pub.pub("lit/zzz", 1, true, "neighbour")
	pub.pub("home/gone", 1, true, "cleared")
	pub.pub("home/gone", 1, true, "")
	pub.Disconnect(50)

	logs := cutOver(t, old, dns, "-escape-nats-wildcards")

	late := newDevice(t, url, "late").mustDial()
	late.sub("home/#", 1)
	late.sub("a.b//c/", 1)
	late.sub("lit/#", 1)
	for _, want := range []string{"21.5", "19", "odd-levels", "star-level", "neighbour"} {
		m := late.find(want, 3*time.Second)
		if assert.NotNil(t, m, "retained %q set before the move; log:\n%s", want, logs) {
			assert.True(t, m.Retained())
		}
	}
	assert.Nil(t, late.find("cleared", 300*time.Millisecond))
}

// cutOver is the documented procedure: nats-server restarts without its MQTT listener, the
// import runs, natsmqtt5 starts and the name points at it. It returns the import's log.
func cutOver(t *testing.T, old oldDeployment, dns *dnsName, flags ...string) string {
	t.Helper()
	ns := old.disableMQTT(t)
	logs := importState(t, ns.ClientURL(), flags...)
	addr, _ := startNew(t, ns.ClientURL(), append(flags, served...)...)
	moveDNS(dns, addr)
	return logs
}

// A client that connects with Clean Session 0 subscribes once and relies on the session.
func TestMigrationPersistentSession(t *testing.T) {
	old := startOld(t)
	dns := newDNSName(t, old.mqtt)
	url := "tcp://" + dns.addr()
	keep := func(o *mqtt.ClientOptions) { o.SetCleanSession(false) }

	actuator := newDevice(t, url, "actuator", keep).mustDial()
	actuator.sub("valve/+/set", 1)
	actuator.sub("house/#", 2)
	actuator.sub("status", 0)

	logs := cutOver(t, old, dns)
	actuator.waitReconnect(2)

	cmd := newDevice(t, url, "controller").mustDial()
	for _, topic := range []string{"valve/1/set", "house", "house/a/b", "status"} {
		cmd.pub(topic, 2, false, topic)
		assert.NotNil(t, actuator.find(topic, 3*time.Second), "subscribed before the move: %s; import log:\n%s", topic, logs)
	}
}

// Messages published while a persistent client was away, before the move.
func TestMigrationQueuedMessages(t *testing.T) {
	old := startOld(t)
	dns := newDNSName(t, old.mqtt)
	url := "tcp://" + dns.addr()
	keep := func(o *mqtt.ClientOptions) { o.SetCleanSession(false) }

	cmd := newDevice(t, url, "controller").mustDial()

	sleeper := newDevice(t, url, "sleeper", keep).mustDial()
	sleeper.sub("jobs/#", 2)
	// A second session that stays connected and acknowledges, on an overlapping filter: what it
	// has had must not come again because the sleeper is owed it.
	awake := newDevice(t, url, "awake", keep).mustDial()
	awake.sub("jobs/+", 1)
	cmd.pub("jobs/0", 1, false, "read-by-both")
	sleeper.expect("read-by-both")
	awake.expect("read-by-both")
	time.Sleep(200 * time.Millisecond) // the acknowledgements reach nats-server
	sleeper.Disconnect(100)
	cmd.pub("jobs/1", 1, false, "queued-qos1")
	cmd.pub("jobs/2/deep", 2, false, "queued-qos2")
	cmd.pub("jobs", 1, false, "queued-parent")
	awake.expect("queued-qos1")
	time.Sleep(200 * time.Millisecond)

	logs := cutOver(t, old, dns)
	awake.waitReconnect(2)

	back := newDevice(t, url, "sleeper", keep).mustDial()
	for payload, qos := range map[string]byte{"queued-qos1": 1, "queued-qos2": 2, "queued-parent": 1} {
		m := back.find(payload, 3*time.Second)
		if assert.NotNil(t, m, "queued by nats-server, delivered after the move: %s; import log:\n%s", payload, logs) {
			assert.Equal(t, qos, m.Qos(), payload)
		}
	}
	time.Sleep(500 * time.Millisecond)
	assert.Zero(t, back.count("read-by-both"), "acknowledged before the move")
	assert.Equal(t, 1, back.count("queued-qos1"))
	assert.Equal(t, 1, awake.count("queued-qos1"), "the other session had acknowledged it")
	assert.Equal(t, 1, awake.count("read-by-both"))
}

// Running the import twice, or against a nats-server that never served MQTT, changes nothing.
func TestMigrationImportAgain(t *testing.T) {
	ns := startNATS(t)
	assert.Contains(t, importState(t, ns.ClientURL()), "retained=0 sessions=0 queued_messages=0 skipped=0")

	old := startOld(t)
	dev := newDevice(t, "tcp://"+old.mqtt, "keeper", func(o *mqtt.ClientOptions) { o.SetCleanSession(false) }).mustDial()
	dev.sub("x/y", 1)
	dev.pub("r", 1, true, "kept")
	after := old.disableMQTT(t)
	nc, err := nats.Connect(after.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	require.NoError(t, err)
	// The layout nats-server wrote before it moved the fields into headers (mqttRetainedMsg in
	// server/mqtt.go): a JSON document whose msg is base64, "legacy" here.
	_, err = js.Publish("$MQTT.rmsgs.old.layout", []byte(`{"subject":"old.layout","topic":"old/layout","msg":"bGVnYWN5","flags":3}`))
	require.NoError(t, err)

	// nats-server's own data is only read, so turning its listener back on is the way back.
	state := func() (seqs []uint64) {
		for _, name := range []string{"$MQTT_sess", "$MQTT_msgs", "$MQTT_rmsgs"} {
			info, err := js.StreamInfo(name)
			require.NoError(t, err)
			seqs = append(seqs, info.State.Msgs, info.State.LastSeq)
		}
		return seqs
	}
	was := state()
	assert.Contains(t, importState(t, after.ClientURL()), "retained=2 sessions=1")
	assert.Contains(t, importState(t, after.ClientURL()), "retained=0 sessions=0 queued_messages=0 skipped=3")
	assert.Equal(t, was, state())

	addr, _ := startNew(t, after.ClientURL(), served...)
	late := newDevice(t, "tcp://"+addr, "late").mustDial()
	late.sub("old/layout", 1)
	assert.True(t, late.expect("legacy").Retained())
}

// While a DNS change spreads, some clients are on the old listener and some on natsmqtt5.
func TestMigrationBothRunning(t *testing.T) {
	old := startOld(t)
	addr, _ := startNew(t, old.ns.ClientURL())

	onOld := newDevice(t, "tcp://"+old.mqtt, "on-old").mustDial()
	onNew := newDevice(t, "tcp://"+addr, "on-new").mustDial()
	for _, q := range []byte{0, 1, 2} {
		s := string('0' + rune(q))
		onOld.sub("to-old/"+s, q)
		onNew.sub("to-new/"+s, q)
		onNew.pub("to-old/"+s, q, false, "n2o-"+s)
		onOld.pub("to-new/"+s, q, false, "o2n-"+s)
		// Across the two, a message is a plain NATS publish to the side that receives it.
		assert.Equal(t, byte(0), onOld.expect("n2o-"+s).Qos(), "natsmqtt5 to nats-server")
		assert.Equal(t, byte(0), onNew.expect("o2n-"+s).Qos(), "nats-server to natsmqtt5")
		assert.Equal(t, 1, onOld.count("n2o-"+s))
		assert.Equal(t, 1, onNew.count("o2n-"+s))
	}
}

// Topic Names nats-server's MQTT accepts.
func TestMigrationTopicNames(t *testing.T) {
	old := startOld(t)
	plain, _ := startNew(t, old.ns.ClientURL())
	addr, logs := startNew(t, old.ns.ClientURL(), "-escape-nats-wildcards", "-allow-dollar-topics", "$app,$share-like")
	// What the default flags refuse and the two flags above admit.
	needsFlags := map[string]bool{"star*/x": true, "gt>/x": true, "*": true, "$app/x": true, "$share-like/x": true}

	topics := []string{
		"a/b", "/leading", "trailing/", "a//b", "a.b/c", "Ünïcode/température", "with space/x",
		"star*/x", "gt>/x", "*", "$app/x", "$share-like/x", strings.Repeat("deep/", 40) + "end",
	}
	try := func(url, topic string) string {
		sub := newDevice(t, url, "t-sub", func(o *mqtt.ClientOptions) { o.SetAutoReconnect(false) })
		require.NoError(t, sub.dial())
		defer sub.Disconnect(20)
		tok := sub.Subscribe(topic, 1, nil)
		if !tok.WaitTimeout(3 * time.Second) {
			return "SUBSCRIBE unanswered"
		}
		if tok.Error() != nil {
			return "SUBSCRIBE: " + tok.Error().Error()
		}
		if tok.(*mqtt.SubscribeToken).Result()[topic] == 0x80 {
			return "SUBACK 0x80"
		}
		pt := sub.Publish(topic, 1, false, "x")
		if !pt.WaitTimeout(3*time.Second) || pt.Error() != nil {
			return "PUBLISH failed"
		}
		if sub.find("x", 2*time.Second) == nil {
			return "not delivered"
		}
		return "ok"
	}
	for _, topic := range topics {
		before, after := try("tcp://"+old.mqtt, topic), try("tcp://"+addr, topic)
		byDefault := try("tcp://"+plain, topic)
		t.Logf("%-20.20q nats-server: %-14s natsmqtt5: %-14s with flags: %s", topic, before, byDefault, after)
		if before == "ok" {
			assert.Equal(t, "ok", after, "topic %q works on nats-server; log:\n%s", topic, logs)
			assert.Equal(t, needsFlags[topic], byDefault != "ok", "needs a flag: %q", topic)
		}
	}
}
