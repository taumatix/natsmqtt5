package broker_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// arrivesWithin reads and discards the next packet, if one arrives within d.
func (c *rawClient) arrivesWithin(d time.Duration) bool {
	c.t.Helper()
	require.NoError(c.t, c.nc.SetReadDeadline(time.Now().Add(d)))
	_, err := packet.Read(c.r, 0)
	return err == nil
}

// "The PUBLISH packet sent to a Client by the Server MUST contain a Message
// Expiry Interval set to the received value minus the time that the message has
// been waiting in the Server" [MQTT-3.3.2-6].
//
// The wait that Options.PublisherClockExpiry exists to count is the one between
// two brokers. Here it is real: the subscriber's NATS server is frozen while the
// message is on the route to it, and thawed 3 s later.
func TestClusterPublisherClockExpiryCountsTheTimeOnASlowRoute_MQTT_3_3_2_6(t *testing.T) {
	c := startNATSCluster(t)

	for name, tc := range map[string]struct {
		publisherClock bool
		atLeast        int64
		atMost         int64
	}{
		"off": {publisherClock: false, atLeast: 10, atMost: 10},
		"on":  {publisherClock: true, atLeast: 5, atMost: 7},
	} {
		t.Run(name, func(t *testing.T) {
			// No offline queue: its stream can be led by the frozen server, and the
			// delay measured is to be the route's alone.
			options := func(o *broker.Options) {
				o.DisableOfflineQueue = true
				o.PublisherClockExpiry = tc.publisherClock
			}
			pubAddr := startBroker(t, c.URL(0), options)
			subAddr := startBroker(t, c.URL(1), options)

			filter := "expiry/route/" + name
			sub := dialRaw(t, subAddr)
			sub.connect(rawConnect("route-sub-"+name, 0))
			sub.subscribe(filter, packet.QoS1)
			pub, _ := connectClient(t, pubAddr, connectOpts("route-pub-"+name))

			// The interest has crossed the route once a message does.
			require.Eventually(t, func() bool {
				publishExpiring(pub, filter, "probe", nil, false)
				return sub.arrivesWithin(500 * time.Millisecond)
			}, 20*time.Second, 10*time.Millisecond, "no message crossed the route")
			for sub.arrivesWithin(500 * time.Millisecond) {
			}

			c.Freeze(1)
			publishExpiring(pub, filter, "late", ptrU32(10), false)
			time.Sleep(3 * time.Second)
			c.Thaw(1)

			p := sub.readPublishWithin(20 * time.Second)
			require.Equal(t, "late", string(p.Payload))
			got := expiryOf(p)
			assert.GreaterOrEqual(t, got, tc.atLeast)
			assert.LessOrEqual(t, got, tc.atMost)
		})
	}
}
