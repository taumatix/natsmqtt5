package broker_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

func memberEntries(t *testing.T, natsURL string) int {
	t.Helper()
	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv, err := js.KeyValue(ctx, "MQTT5_share_members")
	require.NoError(t, err)
	keys, err := kv.Keys(ctx)
	if err != nil {
		require.ErrorIs(t, err, jetstream.ErrNoKeysFound)
		return 0
	}
	// Member entries only: the bucket also holds a group's lock and consumer start.
	members := 0
	for _, k := range keys {
		if !strings.HasPrefix(k, "lock.") && !strings.HasPrefix(k, "start.") {
			members++
		}
	}
	return members
}

// A refresh that read a subscription before its UNSUBSCRIBE and writes after it
// must not leave an entry for a session that is no longer a member: the entry
// would keep the group, and its backlog, alive until it lapsed (§4.8.2).
func TestARefreshDoesNotRestoreAMemberThatLeft_MQTT_5_0_4_8_2(t *testing.T) {
	natsURL := startNATS(t)
	b, addr, _ := startBrokerHandle(t, natsURL, sweeping)

	m1 := dialRaw(t, addr)
	m1.connect(rawConnect("m1", 300))
	m1.subscribe(group, packet.QoS1)
	requireConsumers(t, natsURL, 1)
	require.Equal(t, 1, memberEntries(t, natsURL))

	broker.SetBeforeMemberRefreshWrite(t, func() { m1.unsubscribe(group) })
	broker.RefreshMembers(b)

	require.Equal(t, 0, memberEntries(t, natsURL), "the refresh wrote back the entry of a session that left")
	requireConsumers(t, natsURL, 0)
}

// Kill leaves a broker's background loops running, as a process that is gone
// would not; the harness must end them with the test, or a later test sees the
// dead broker's refresh fire its hook (macOS CI, 2026-10-11).
func TestAKilledBrokerStopsRefreshingWhenItsTestEndsAndItsHandleIsStopped(t *testing.T) {
	broker.SetShareMemberSlack(t, time.Second)
	natsURL := startNATS(t)
	short := func(o *broker.Options) { o.MaxSessionExpiry = time.Second } // a refresh every 0.67 s
	a, addr, stop := startBrokerHandle(t, natsURL, short)

	m1 := dialRaw(t, addr)
	m1.connect(rawConnect("m1", 1))
	m1.subscribe(group, packet.QoS1)
	broker.Kill(a)
	stop()

	var fired atomic.Int32
	broker.SetBeforeMemberRefreshWrite(t, func() { fired.Add(1) })
	time.Sleep(1500 * time.Millisecond)
	require.Zero(t, fired.Load(), "the killed broker's refresh loop outlived the broker")
}
