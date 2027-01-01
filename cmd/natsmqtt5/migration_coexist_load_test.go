package main

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A publisher keeps publishing at QoS 1 and 2 while the subscriber, and then the publisher,
// move from nats-server to natsmqtt5. Every message arrives. QoS 2 ones arrive once.
func TestCoexistNothingIsLostWhileClientsMove(t *testing.T) {
	for _, qos := range []byte{1, 2} {
		t.Run(fmt.Sprintf("QoS %d", qos), func(t *testing.T) {
			old := startOld(t)
			subName := newDNSName(t, old.mqtt)
			pubName := newDNSName(t, old.mqtt)
			sub := newDevice(t, "tcp://"+subName.addr(), "consumer", keepSession).mustDial()
			sub.sub("line/#", qos)
			pub := newDevice(t, "tcp://"+pubName.addr(), "producer", keepSession,
				func(o *mqtt.ClientOptions) { o.SetOrderMatters(true) }).mustDial()
			addr, logs := startNew(t, old.ns.ClientURL(), besides...)

			var sent atomic.Int64
			stop, stopped := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(stopped)
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					// A publish made while the connection is down is kept by the client and sent
					// after the reconnect, as its session requires.
					tok := pub.Publish("line/m", qos, false, fmt.Sprint(i))
					tok.WaitTimeout(3 * time.Second)
					sent.Store(int64(i + 1))
					time.Sleep(5 * time.Millisecond)
				}
			}()
			wait := func(n int64) {
				require.Eventually(t, func() bool { return sent.Load() >= n }, 30*time.Second, 5*time.Millisecond)
			}

			wait(50)
			moveDNS(subName, addr)
			sub.waitReconnect(2)
			wait(sent.Load() + 100)
			moveDNS(pubName, addr)
			pub.waitReconnect(2)
			wait(sent.Load() + 100)
			close(stop)
			<-stopped
			time.Sleep(2 * time.Second)

			total := int(sent.Load())
			var lost, repeated []int
			for i := 0; i < total; i++ {
				switch n := sub.count(fmt.Sprint(i)); {
				case n == 0:
					lost = append(lost, i)
				case n > 1:
					repeated = append(repeated, i)
				}
			}
			t.Logf("sent %d, lost %d, repeated %d", total, len(lost), len(repeated))
			assert.Empty(t, lost, "log:\n%s", logs)
			if qos == 2 {
				assert.Empty(t, repeated)
			}
		})
	}
}

// The listener can be switched off whenever convenient: a client that has not moved yet, and
// was away all along, still gets its session afterwards.
func TestCoexistListenerRemovedLater(t *testing.T) {
	old := startOld(t)
	sleeper := newDevice(t, "tcp://"+old.mqtt, "sleeper", keepSession).mustDial()
	sleeper.sub("jobs/#", 1)
	sleeper.Disconnect(100)
	newDevice(t, "tcp://"+old.mqtt, "early").mustDial().pub("jobs/1", 1, false, "before-natsmqtt5")
	addr, logs := startNew(t, old.ns.ClientURL(), besides...)
	newDevice(t, "tcp://"+old.mqtt, "during").mustDial().pub("jobs/2", 1, false, "while-both-run")
	settle()

	old.disableMQTT(t)
	var pub *device
	require.Eventually(t, func() bool {
		pub = newDevice(t, "tcp://"+addr, "after", func(o *mqtt.ClientOptions) { o.SetAutoReconnect(false) })
		if pub.dial() != nil {
			return false
		}
		tok := pub.Publish("jobs/3", 1, false, "after-the-restart")
		return tok.WaitTimeout(3*time.Second) && tok.Error() == nil
	}, 30*time.Second, 200*time.Millisecond)

	back := newDevice(t, "tcp://"+addr, "sleeper", keepSession).mustDial()
	for _, payload := range []string{"before-natsmqtt5", "while-both-run", "after-the-restart"} {
		assert.NotNil(t, back.find(payload, 5*time.Second), "%s; log:\n%s", payload, logs)
	}
	settle()
	assert.Equal(t, 1, back.count("before-natsmqtt5"))
	assert.Equal(t, 1, back.count("while-both-run"))
}

// A QoS 2 publish stopped before PUBREL on nats-server is finished on natsmqtt5 while both run.
func TestCoexistQoS2HalfWay(t *testing.T) {
	old := startOld(t)
	onOld := newDevice(t, "tcp://"+old.mqtt, "on-old").mustDial()
	onOld.sub("orders/#", 2)
	writer, _ := dialRawV3(t, old.mqtt, "writer")
	writer.publishQoS2(0x34, "orders/1", "once")
	addr, _ := startNew(t, old.ns.ClientURL(), besides...)
	onNew := newDevice(t, "tcp://"+addr, "on-new").mustDial()
	onNew.sub("orders/#", 2)

	back, present := dialRawV3(t, addr, "writer")
	require.True(t, present)
	back.release()

	onOld.expect("once")
	onNew.expect("once")
	settle()
	assert.Equal(t, 1, onOld.count("once"))
	assert.Equal(t, 1, onNew.count("once"))
}
