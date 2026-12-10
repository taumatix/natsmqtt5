package broker_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// A broker whose NATS server is cut off from its cluster is alive and silent,
// which the survivors cannot tell from dead: they release its sessions
// [MQTT-4.1.0-2]. Once the partition heals it must find that out and disconnect
// the client it still serves with 0x8E [MQTT-3.1.4-3], and the session, which
// has not reached its interval, is still there for the client [MQTT-3.1.2-23].
//
// Durable Wills are pinned off: with them on the cut-off broker closes its
// clients by itself, which would leave the release unexercised.
func TestClusterASessionReleasedFromACutOffBrokerIsDisconnectedThereAndResumedElsewhere_MQTT_4_1_0_2(t *testing.T) {
	broker.SetOrphanRelease(t, time.Second, 5*time.Second)
	c := startNATSCluster(t)
	options := func(o *broker.Options) {
		persistentWithQueue(o)
		clusterReplicas(o)
		o.PinDurableWills = broker.Ptr(false)
	}
	cutAddr := startBroker(t, c.URL(0), options)
	survivor := startBroker(t, c.URL(1)+","+c.URL(2), options)

	client := dialRaw(t, cutAddr)
	client.connect(noKeepAlive(rawConnect("ke-cut", 600)))
	client.subscribe("ke/cut", packet.QoS1)

	c.Isolate(0)
	t.Cleanup(func() { c.Heal(0) })
	require.Eventually(t, func() bool {
		rec, err := readStoredSession(c.URL(1), "ke-cut")
		return err == nil && rec["Attached"] == false && rec["Orphaned"] == true
	}, 90*time.Second, time.Second, "the survivors never released the cut-off broker's session")
	c.Heal(0)

	require.NoError(t, client.nc.SetReadDeadline(time.Now().Add(90*time.Second)))
	p, err := packet.Read(client.r, 0)
	require.NoError(t, err, "the healed broker never said anything to the client it lost")
	d, ok := p.(*packet.Disconnect)
	require.True(t, ok, "expected a DISCONNECT, got %s", p.Type())
	assert.Equal(t, packet.SessionTakenOver, d.ReasonCode, "[MQTT-3.1.4-3]")

	// The healed server rejoining can unseat a stream leader, and the claim of
	// the session waits for the election: seconds, which read's 5 s deadline
	// does not allow for. A CONNECT that hangs still fails.
	back := dialRaw(t, survivor)
	started := time.Now()
	back.send(rawConnect("ke-cut", 600))
	require.NoError(t, back.nc.SetReadDeadline(time.Now().Add(60*time.Second)))
	p, err = packet.Read(back.r, 0)
	require.NoError(t, err, "no CONNACK from the surviving broker")
	t.Logf("CONNACK %s after the heal", time.Since(started).Round(time.Millisecond))
	ack, ok := p.(*packet.Connack)
	require.True(t, ok, "expected a CONNACK, got %s", p.Type())
	require.False(t, ack.ReasonCode.IsError(), "CONNACK refused with 0x%02X", byte(ack.ReasonCode))
	assert.True(t, ack.SessionPresent, "[MQTT-3.1.2-23]")
}
