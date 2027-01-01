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

// dialSoon retries a first connection: a cluster may be electing a stream leader.
func dialSoon(t *testing.T, addr, id string, change ...func(*mqtt.ClientOptions)) *device {
	t.Helper()
	var d *device
	require.Eventually(t, func() bool {
		d = newDevice(t, "tcp://"+addr, id, change...)
		return d.dial() == nil
	}, 30*time.Second, 200*time.Millisecond, "%s should connect to %s", id, addr)
	t.Cleanup(func() { d.Disconnect(50) })
	return d
}

// The one-step move on a cluster: clients spread over three nodes, every node's listener
// switched off, one import, then two natsmqtt5 brokers on different nodes.
func TestClusterMigrationCutOver(t *testing.T) {
	c := startOldCluster(t)
	sleeper := dialSoon(t, c.mqtt[0], "sleeper", keepSession)
	sleeper.sub("jobs/#", 2)
	awake := dialSoon(t, c.mqtt[1], "awake", keepSession)
	awake.sub("jobs/+", 1)
	sleeper.Disconnect(100)
	publisher := dialSoon(t, c.mqtt[2], "publisher")
	publisher.pub("jobs/1", 1, false, "queued-qos1")
	publisher.pub("jobs/2/deep", 2, false, "queued-qos2")
	publisher.pub("state/a", 1, true, "retained-from-node-2")
	awake.expect("queued-qos1")
	writer, _ := dialRawV3(t, c.mqtt[1], "writer")
	writer.publishQoS2(0x34, "jobs/3", "held")
	settle()

	for i := range 3 {
		c.disableMQTT(i)
	}
	logs := importState(t, c.urls(0), "-replicas", "3")
	first, _ := startNew(t, c.urls(1), replicated...)
	second, _ := startNew(t, c.urls(2), replicated...)

	back := dialSoon(t, second, "sleeper", keepSession)
	for _, want := range []string{"queued-qos1", "queued-qos2", "held"} {
		assert.NotNil(t, back.find(want, 10*time.Second), "%s; import log:\n%s", want, logs)
	}
	raw, present := dialRawV3(t, first, "writer")
	require.True(t, present)
	raw.release()
	moved := dialSoon(t, first, "awake", keepSession)
	late := dialSoon(t, second, "late")
	late.sub("state/#", 1)
	assert.True(t, late.expect("retained-from-node-2").Retained())
	dialSoon(t, first, "after").pub("jobs/4", 1, false, "after")
	back.expect("after")
	moved.expect("after")
	settle()
	for _, once := range []string{"queued-qos2", "held", "after"} {
		assert.Equal(t, 1, back.count(once), once)
	}
	assert.Equal(t, 0, moved.count("queued-qos1"), "acknowledged before the move")
}

// Side by side on a cluster: nats-server listeners on three nodes, natsmqtt5 brokers on two.
func TestClusterCoexist(t *testing.T) {
	c := startOldCluster(t)
	var onOld [3]*device
	for i := range onOld {
		onOld[i] = dialSoon(t, c.mqtt[i], fmt.Sprintf("old-%d", i))
	}
	onOld[0].pub("r/before", 1, true, "set-before")
	first, _ := startNew(t, c.urls(0), append([]string{"-nats-mqtt-coexist"}, replicated...)...)
	second, logs := startNew(t, c.urls(1), append([]string{"-nats-mqtt-coexist"}, replicated...)...)
	onNew := []*device{dialSoon(t, first, "new-0"), dialSoon(t, second, "new-1")}
	everyone := append(onNew, onOld[:]...)
	for _, d := range everyone {
		d.sub("all/#", 2)
	}

	// Every client publishes at QoS 1 and 2; every client gets each message once.
	var sent []string
	for i, d := range everyone {
		for q := byte(1); q <= 2; q++ {
			payload := fmt.Sprintf("from-%d-qos-%d", i, q)
			d.pub("all/x", q, false, payload)
			sent = append(sent, payload)
		}
	}
	for _, d := range everyone {
		for _, payload := range sent {
			assert.NotNil(t, d.find(payload, 10*time.Second), "%s; log:\n%s", payload, logs)
		}
	}
	settle()
	for i, d := range everyone {
		for _, payload := range sent {
			assert.Equal(t, 1, d.count(payload), "client %d, %s", i, payload)
		}
	}

	// Retained messages set on each side, through different nodes and brokers.
	onOld[2].pub("r/old", 1, true, "set-on-old")
	onNew[1].pub("r/new", 1, true, "set-on-new")
	settle()
	for i, addr := range []string{first, second, c.mqtt[0], c.mqtt[1], c.mqtt[2]} {
		look := dialSoon(t, addr, fmt.Sprintf("look-%d", i))
		look.sub("r/#", 1)
		for _, want := range []string{"set-before", "set-on-old", "set-on-new"} {
			assert.NotNil(t, look.find(want, 5*time.Second), "%s on %s", want, addr)
		}
	}

	// A session made on one node moves to either broker, and is taken over between them.
	mover := dialSoon(t, c.mqtt[2], "mover", keepSession)
	mover.sub("jobs/#", 1)
	onOld[0].pub("jobs/0", 1, false, "done-on-old")
	mover.expect("done-on-old")
	settle()
	mover.Disconnect(100)
	onOld[1].pub("jobs/1", 1, false, "queued-from-old")
	onNew[0].pub("jobs/2", 1, false, "queued-from-new")
	settle()
	moved := dialSoon(t, second, "mover", keepSession)
	moved.expect("queued-from-old")
	moved.expect("queued-from-new")
	settle()
	assert.Zero(t, moved.count("done-on-old"))
	assert.Equal(t, 1, moved.count("queued-from-old"))
	assert.Equal(t, 1, moved.count("queued-from-new"))
	moved.Disconnect(100)
	onOld[0].pub("jobs/3", 1, false, "while-away-again")
	settle()
	dialSoon(t, first, "mover", keepSession).expect("while-away-again")
}

// The whole move without an outage: a publisher never stops while clients move to natsmqtt5
// and the listeners are switched off one node at a time.
func TestClusterCoexistRollingRemoval(t *testing.T) {
	for _, qos := range []byte{1, 2} {
		t.Run(fmt.Sprintf("QoS %d", qos), func(t *testing.T) {
			c := startOldCluster(t)
			subName := newDNSName(t, c.mqtt[0])
			pubName := newDNSName(t, c.mqtt[1])
			sub := dialSoon(t, subName.addr(), "consumer", keepSession)
			sub.sub("line/#", qos)
			pub := dialSoon(t, pubName.addr(), "producer", keepSession)
			// A client that stays away for the whole move.
			sleeper := dialSoon(t, c.mqtt[2], "sleeper", keepSession)
			sleeper.sub("line/#", 1)
			sleeper.Disconnect(100)
			first, logs := startNew(t, c.urls(0), append([]string{"-nats-mqtt-coexist"}, replicated...)...)
			second, logs2 := startNew(t, c.urls(1), append([]string{"-nats-mqtt-coexist"}, replicated...)...)
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("first broker:\n%s\nsecond broker:\n%s", logs, logs2)
				}
			})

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
					tok := pub.Publish("line/m", qos, false, fmt.Sprint(i))
					tok.WaitTimeout(10 * time.Second)
					sent.Store(int64(i + 1))
					time.Sleep(10 * time.Millisecond)
				}
			}()
			more := func(n int64) {
				target := sent.Load() + n
				require.Eventually(t, func() bool { return sent.Load() >= target }, 60*time.Second, 5*time.Millisecond,
					"the publisher stalled at %d; log:\n%s", sent.Load(), logs)
			}

			more(30)
			moveDNS(subName, first)
			more(50)
			moveDNS(pubName, second)
			more(50)
			for i := range 3 {
				c.disableMQTT(i)
				more(50)
			}
			close(stop)
			<-stopped

			total := int(sent.Load())
			check := func(name string, d *device, exactly bool) {
				require.Eventually(t, func() bool { return d.count(fmt.Sprint(total-1)) > 0 }, 30*time.Second, 50*time.Millisecond, name)
				settle()
				var lost, repeated []int
				for i := range total {
					switch n := d.count(fmt.Sprint(i)); {
					case n == 0:
						lost = append(lost, i)
					case n > 1:
						repeated = append(repeated, i)
					}
				}
				t.Logf("%s: sent %d, lost %d, repeated %d", name, total, len(lost), len(repeated))
				assert.Empty(t, lost, "%s; log:\n%s", name, logs)
				if exactly {
					assert.Empty(t, repeated, name)
				}
			}
			check("the subscriber that moved", sub, qos == 2)
			check("the client that was away", dialSoon(t, second, "sleeper", keepSession), false)
		})
	}
}
