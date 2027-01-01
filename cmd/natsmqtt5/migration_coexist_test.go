package main

import (
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// besides is the flags of a natsmqtt5 that runs beside nats-server's MQTT listener.
var besides = append([]string{"-nats-mqtt-coexist"}, served...)

// settle lets acknowledgements, and what follows a publish on the other side, happen.
func settle() { time.Sleep(700 * time.Millisecond) }

// With both listeners up, a message crosses at its QoS, once.
func TestCoexistLiveTraffic(t *testing.T) {
	old := startOld(t)
	// nats-server makes its streams when its first MQTT client connects.
	onOld := newDevice(t, "tcp://"+old.mqtt, "on-old").mustDial()
	addr, _ := startNew(t, old.ns.ClientURL(), besides...)
	onNew := newDevice(t, "tcp://"+addr, "on-new").mustDial()

	for q := byte(0); q <= 2; q++ {
		s := string('0' + rune(q))
		onOld.sub("to-old/"+s, q)
		onNew.sub("to-new/"+s, q)
		onNew.pub("to-old/"+s, q, false, "n2o-"+s)
		onOld.pub("to-new/"+s, q, false, "o2n-"+s)
		assert.Equal(t, q, onOld.expect("n2o-"+s).Qos(), "natsmqtt5 to nats-server")
		assert.Equal(t, q, onNew.expect("o2n-"+s).Qos(), "nats-server to natsmqtt5")
	}
	settle()
	for _, s := range []string{"0", "1", "2"} {
		assert.Equal(t, 1, onOld.count("n2o-"+s), "QoS %s", s)
		assert.Equal(t, 1, onNew.count("o2n-"+s), "QoS %s", s)
	}
}

// The one thing that comes twice: natsmqtt5 publishes nats-server's QoS 1 and 2 messages
// again with an id, and a nats-server subscription at QoS 0 takes both copies, as does a
// plain NATS subscriber. A message it publishes itself reaches each once.
func TestCoexistQoS0OnNATSServerSeesItsQoS1PublishesTwice(t *testing.T) {
	old := startOld(t)
	onOld := newDevice(t, "tcp://"+old.mqtt, "dashboard").mustDial()
	onOld.sub("t/#", 0)
	addr, _ := startNew(t, old.ns.ClientURL(), besides...)

	newDevice(t, "tcp://"+old.mqtt, "pub-old").mustDial().pub("t/a", 1, false, "from-old")
	newDevice(t, "tcp://"+addr, "pub-new").mustDial().pub("t/b", 1, false, "from-new")
	settle()
	assert.Equal(t, 2, onOld.count("from-old"))
	assert.Equal(t, 1, onOld.count("from-new"))
}

// A persistent client that is away on one side gets what is published on the other.
func TestCoexistAwaySessions(t *testing.T) {
	old := startOld(t)
	sleeperOld := newDevice(t, "tcp://"+old.mqtt, "sleeper-old", keepSession).mustDial()
	sleeperOld.sub("for-old/#", 1)
	sleeperOld.Disconnect(100)
	addr, _ := startNew(t, old.ns.ClientURL(), besides...)
	sleeperNew := newDevice(t, "tcp://"+addr, "sleeper-new", keepSession).mustDial()
	sleeperNew.sub("for-new/#", 1)
	sleeperNew.Disconnect(100)

	newDevice(t, "tcp://"+addr, "pub-new").mustDial().pub("for-old/a", 1, false, "from-new")
	newDevice(t, "tcp://"+old.mqtt, "pub-old").mustDial().pub("for-new/a", 1, false, "from-old")
	settle()

	newDevice(t, "tcp://"+old.mqtt, "sleeper-old", keepSession).mustDial().expect("from-new")
	newDevice(t, "tcp://"+addr, "sleeper-new", keepSession).mustDial().expect("from-old")
}

func TestCoexistRetained(t *testing.T) {
	old := startOld(t)
	onOld := newDevice(t, "tcp://"+old.mqtt, "old").mustDial()
	onOld.pub("r/before", 1, true, "set-before")
	addr, _ := startNew(t, old.ns.ClientURL(), besides...)
	onNew := newDevice(t, "tcp://"+addr, "new").mustDial()

	onOld.pub("r/old", 1, true, "set-on-old")
	onNew.pub("r/new", 1, true, "set-on-new")
	settle()
	see := func(url, topic string) string {
		d := newDevice(t, "tcp://"+url, "look", func(o *mqtt.ClientOptions) { o.SetAutoReconnect(false) })
		require.NoError(t, d.dial())
		defer d.Disconnect(20)
		d.sub(topic, 1)
		time.Sleep(400 * time.Millisecond)
		d.mu.Lock()
		defer d.mu.Unlock()
		if len(d.got) == 0 {
			return ""
		}
		return string(d.got[len(d.got)-1].Payload())
	}
	for _, url := range []string{old.mqtt, addr} {
		assert.Equal(t, "set-before", see(url, "r/before"))
		assert.Equal(t, "set-on-old", see(url, "r/old"))
		assert.Equal(t, "set-on-new", see(url, "r/new"))
	}

	// Changes and removals cross too.
	onOld.pub("r/new", 1, true, "changed-on-old")
	onNew.pub("r/old", 1, true, "")
	onOld.pub("r/before", 1, true, "")
	settle()
	for _, url := range []string{old.mqtt, addr} {
		assert.Equal(t, "changed-on-old", see(url, "r/new"))
		assert.Equal(t, "", see(url, "r/old"), "removed on natsmqtt5")
		assert.Equal(t, "", see(url, "r/before"), "removed on nats-server")
	}
}

// A client moves by reconnecting, with nothing stopped: its subscriptions and what it
// had not acknowledged come with it, and what it had acknowledged does not come again.
func TestCoexistSessionMoves(t *testing.T) {
	old := startOld(t)
	dns := newDNSName(t, old.mqtt)
	url := "tcp://" + dns.addr()
	publisher := newDevice(t, "tcp://"+old.mqtt, "publisher").mustDial()
	mover := newDevice(t, url, "mover", keepSession).mustDial()
	mover.sub("jobs/#", 2)
	publisher.pub("jobs/0", 1, false, "done-on-old")
	mover.expect("done-on-old")
	settle()
	mover.Disconnect(100)
	publisher.pub("jobs/1", 1, false, "queued-qos1")
	publisher.pub("jobs/2", 2, false, "queued-qos2")

	addr, logs := startNew(t, old.ns.ClientURL(), besides...)
	publisher.pub("jobs/3", 1, false, "published-on-old-while-both-run")
	newDevice(t, "tcp://"+addr, "other").mustDial().pub("jobs/4", 1, false, "published-on-new")
	settle()
	dns.point(addr)

	moved := newDevice(t, url, "mover", keepSession).mustDial()
	want := []string{"queued-qos1", "queued-qos2", "published-on-old-while-both-run", "published-on-new"}
	for _, payload := range want {
		assert.NotNil(t, moved.find(payload, 5*time.Second), "%s; log:\n%s", payload, logs)
	}
	publisher.pub("jobs/5", 1, false, "after-the-move")
	moved.expect("after-the-move")
	settle()
	for _, payload := range append(want, "after-the-move") {
		assert.Equal(t, 1, moved.count(payload), payload)
	}
	assert.Zero(t, moved.count("done-on-old"), "acknowledged on nats-server")

	// nats-server no longer holds it: going back starts a new session there.
	moved.Disconnect(100)
	_, present := dialRawV3(t, old.mqtt, "mover")
	assert.False(t, present)
}

// A client still connected to nats-server is disconnected when the same Client
// Identifier connects to natsmqtt5, as MQTT asks of one server (3.1.1 section 3.1.4).
func TestCoexistTakesOverAConnectedClient(t *testing.T) {
	old := startOld(t)
	first := newDevice(t, "tcp://"+old.mqtt, "twin", keepSession, func(o *mqtt.ClientOptions) { o.SetAutoReconnect(false) }).mustDial()
	first.sub("t/#", 1)
	addr, _ := startNew(t, old.ns.ClientURL(), besides...)

	second := newDevice(t, "tcp://"+addr, "twin", keepSession).mustDial()
	require.Eventually(t, func() bool { return !first.IsConnectionOpen() }, 5*time.Second, 20*time.Millisecond)
	newDevice(t, "tcp://"+addr, "pub").mustDial().pub("t/x", 1, false, "to-the-survivor")
	second.expect("to-the-survivor")
}
