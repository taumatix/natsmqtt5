package broker_test

import (
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// A broker killed outright records no disconnect, so the sessions it served used
// to be resumable whatever their Session Expiry Interval was, until the sweep
// reclaimed them after MaxSessionExpiry. A surviving broker that finds their
// broker silent now ends their network connection for them: the interval starts
// then, which is never earlier than the real disconnect.
//
// Statement wording, read from the OASIS MQTT 5.0 specification (os edition):
//
//	[MQTT-3.1.2-23] "The Client and Server MUST store the Session State after
//	  the Network Connection is closed if the Session Expiry Interval is greater
//	  than 0"
//	[MQTT-4.1.0-2] "The Server MUST discard the Session State when the Network
//	  Connection is closed and the Session Expiry Interval has passed"
//	[MQTT-3.1.2-5] "If a CONNECT packet is received with Clean Start set to 0
//	  and there is a Session associated with the Client Identifier, the Server
//	  MUST resume communications with the Client based on state from the existing
//	  Session"
//	§3.1.2.11.2 (no statement id) "If it is set to 0, or is absent, the Session
//	  ends when the Network Connection is closed."

// killedSession connects a persistent session with a subscription to one broker,
// kills that broker and returns a second broker on the same NATS.
func killedSession(t *testing.T, natsURL, clientID string, expiry uint32) (survivor string) {
	t.Helper()
	a, addrA, stopA := startBrokerHandle(t, natsURL, persistentWithQueue)
	survivor = startBroker(t, natsURL, persistentWithQueue)

	victim := dialRaw(t, addrA)
	require.False(t, victim.connect(rawConnect(clientID, expiry)).SessionPresent)
	victim.subscribe("ke/"+clientID, packet.QoS1)

	broker.Kill(a)
	stopA()
	return survivor
}

// An interval of 0 ends the session with the connection, and the broker's death
// ended it: no window has to pass for the next CONNECT to be told so.
func TestAKilledBrokersSessionWithNoExpiryIsNotPresent_MQTT_4_1_0_2(t *testing.T) {
	natsURL := startNATS(t)
	survivor := killedSession(t, natsURL, "ke-zero", 0)

	back := dialRaw(t, survivor)
	assert.False(t, back.connect(rawConnect("ke-zero", 0)).SessionPresent)
}

// The same when the client asked for nothing before its broker died: the claim
// itself records the interval, before any SUBSCRIBE or checkpoint.
func TestAKilledBrokersSessionThatNeverWroteIsJudgedByItsOwnInterval_MQTT_4_1_0_2(t *testing.T) {
	natsURL := startNATS(t)
	a, addrA, stopA := startBrokerHandle(t, natsURL, persistentWithQueue, func(o *broker.Options) {
		o.SessionCheckpointInterval = -1
	})
	survivor := startBroker(t, natsURL, persistentWithQueue)
	victim := dialRaw(t, addrA)
	victim.connect(rawConnect("ke-silent", 300))
	broker.Kill(a)
	stopA()

	rec := storedSession(t, natsURL, "ke-silent")
	assert.EqualValues(t, 300, rec["ExpirySeconds"])
	back := dialRaw(t, survivor)
	assert.True(t, back.connect(rawConnect("ke-silent", 300)).SessionPresent, "[MQTT-3.1.2-5]")
}

// Once a survivor has seen the broker silent for long enough, the session's
// interval runs; when it has passed the session is gone.
func TestAKilledBrokersSessionEndsWhenItsIntervalHasPassed_MQTT_4_1_0_2(t *testing.T) {
	broker.SetOrphanRelease(t, 200*time.Millisecond, 600*time.Millisecond)
	natsURL := startNATS(t)
	survivor := killedSession(t, natsURL, "ke-short", 2)

	awaitReleased(t, natsURL, "ke-short")
	time.Sleep(3 * time.Second)

	back := dialRaw(t, survivor)
	assert.False(t, back.connect(rawConnect("ke-short", 2)).SessionPresent)
}

// Inside the interval the session is still there, with what was published for it
// while nothing served it.
func TestAKilledBrokersSessionIsResumedWithinItsInterval_MQTT_3_1_2_23(t *testing.T) {
	broker.SetOrphanRelease(t, 200*time.Millisecond, 600*time.Millisecond)
	natsURL := startNATS(t)
	survivor := killedSession(t, natsURL, "ke-long", 300)

	pub, _ := connectClient(t, survivor, connectOpts("ke-pub"))
	pub.publish(&paho.Publish{Topic: "ke/ke-long", QoS: 1, Payload: []byte("kept")})
	awaitReleased(t, natsURL, "ke-long")

	back := dialRaw(t, survivor)
	require.True(t, back.connect(rawConnect("ke-long", 300)).SessionPresent, "[MQTT-3.1.2-5]")
	p := back.expectPublish()
	assert.Equal(t, "kept", string(p.Payload))
}

// A broker that answers is not touched however long its sessions last.
func TestALiveBrokersSessionIsNotReleasedByAnother(t *testing.T) {
	broker.SetOrphanRelease(t, 100*time.Millisecond, 300*time.Millisecond)
	natsURL := startNATS(t)
	addrA := startBroker(t, natsURL, persistentWithQueue)
	startBroker(t, natsURL, persistentWithQueue)

	c := dialRaw(t, addrA)
	c.connect(rawConnect("ke-alive", 1))
	c.subscribe("ke/alive", packet.QoS1)
	time.Sleep(1500 * time.Millisecond)

	rec := storedSession(t, natsURL, "ke-alive")
	assert.Equal(t, true, rec["Attached"])
	pub, _ := connectClient(t, addrA, connectOpts("ke-alive-pub"))
	pub.publish(&paho.Publish{Topic: "ke/alive", QoS: 1, Payload: []byte("still")})
	assert.Equal(t, "still", string(c.expectPublish().Payload))
}

// A shared member whose broker died keeps its message for as long as its session
// lives, the release by a survivor included [MQTT-4.8.2-4], [MQTT-4.8.2-5], and
// the group gets it once the session has ended: before, the group waited for the
// record to be reclaimed after MaxSessionExpiry, an hour by default.
func TestAKilledBrokersSharedMessageGoesToTheGroupWhenTheSessionExpires_MQTT_4_1_0_2(t *testing.T) {
	broker.SetSharedAckWait(t, 900*time.Millisecond)
	broker.SetOrphanRelease(t, 200*time.Millisecond, 600*time.Millisecond)
	natsURL := startNATS(t)
	a, addrA, stopA := startBrokerHandle(t, natsURL, persistentWithQueue)
	survivor := startBroker(t, natsURL, persistentWithQueue)

	holder := dialRaw(t, addrA)
	holder.connect(noKeepAlive(rawConnect("ke-holder", 5)))
	holder.subscribe(group, packet.QoS1)
	sharedFleet{a: survivor, b: survivor}.publish(t, "job-ke")
	sent := holder.expectPublish()
	awaitCheckpointedInflight(t, natsURL, "ke-holder", sent.PacketID, false)

	other := dialRaw(t, survivor)
	other.connect(noKeepAlive(rawConnect("ke-other", 300)))
	other.subscribe(group, packet.QoS1)
	broker.Kill(a)
	stopA()

	awaitReleased(t, natsURL, "ke-holder")
	// Several AckWaits inside the session's interval: still the holder's.
	other.expectNoPublishFor(3 * time.Second)

	p := other.readPublishWithin(15 * time.Second)
	assert.Equal(t, "job-ke", string(p.Payload))
}

// awaitReleased waits until a survivor has written the record as no longer
// attached.
func awaitReleased(t *testing.T, natsURL, clientID string) {
	t.Helper()
	require.Eventually(t, func() bool {
		rec, err := readStoredSession(natsURL, clientID)
		return err == nil && rec["Attached"] == false
	}, 10*time.Second, 20*time.Millisecond, "no surviving broker released the session")
}
