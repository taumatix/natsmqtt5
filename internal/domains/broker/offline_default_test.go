package broker_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// The offline queue became the default in a minor release, so a deployment
// that upgrades without touching its Options must keep starting. These tests
// pin the three ways it might not.

// startNATSWithoutJetStream runs an embedded NATS server with no JetStream, the
// server DisableRetained exists for.
func startNATSWithoutJetStream(t *testing.T) string {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host:   "127.0.0.1",
		Port:   -1,
		NoLog:  true,
		NoSigs: true,
	})
	require.NoError(t, err)
	go srv.Start()
	require.True(t, srv.ReadyForConnections(10*time.Second), "embedded NATS server did not start")
	t.Cleanup(srv.Shutdown)
	return srv.ClientURL()
}

// A broker told not to use JetStream does not start using it for the queue:
// it starts, and a session that was away gets what was published meanwhile
// from the broker's memory (away_buffer_test.go), not from a stream.
func TestABrokerWithoutJetStreamStillStartsWithNoQueue(t *testing.T) {
	var logs syncBuffer
	b, addr, _ := startBrokerHandle(t, startNATSWithoutJetStream(t), func(o *broker.Options) {
		o.DisableRetained = true
		o.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	})

	away := dialRaw(t, addr)
	away.connect(rawConnect("no-js", 300))
	away.subscribe("q/#", packet.QoS1)
	away.drop()
	waitDetached(t, &logs, "no-js")

	pub, _ := connectClient(t, addr, connectOpts("pub-no-js"))
	seen := broker.LiveCopies(b)
	pub.publish(&paho.Publish{Topic: "q/1", QoS: 1, Payload: []byte("1")})
	// As in TestWithoutTheOfflineQueueNothingPublishedWhileAwayArrives: let
	// the live copy reach the detached session before it resumes.
	awaitLiveCopies(t, b, seen, 1)

	back := dialRaw(t, addr)
	require.True(t, back.connect(rawConnect("no-js", 300)).SessionPresent)
	got := back.expectPublish()
	assert.Equal(t, "q/1", got.Topic, "Session Present 1 and the message published while away [MQTT-3.1.2-23]")
	back.send(&packet.Puback{Ack: packet.Ack{PacketID: got.PacketID}})
	back.expectNothing()
}

// squatQueueSubjects creates a stream that already holds the queue's subjects,
// so the broker's own queue stream cannot be created: what a deployment meets
// when its JetStream account is out of streams or storage, made reproducible.
func squatQueueSubjects(t *testing.T, natsURL string) {
	t.Helper()
	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	_, err = js.CreateStream(context.Background(), jetstream.StreamConfig{
		Name:     "SQUATTER",
		Subjects: []string{broker.DefaultSubjectPrefix + ".$queue.>"},
	})
	require.NoError(t, err)
}

// syncBuffer is a log sink a test can read while the broker writes to it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// When the queue is on only because it is the default and its stream cannot be
// created, the broker starts without it and says so at warn level, rather than
// an upgrade refusing to start. QoS 1 publishes go through as they did before.
func TestADefaultQueueThatCannotBeCreatedIsAWarningNotAFailure(t *testing.T) {
	natsURL := startNATS(t)
	squatQueueSubjects(t, natsURL)

	var logs syncBuffer
	addr := startBroker(t, natsURL, func(o *broker.Options) {
		o.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	})
	assert.Contains(t, logs.String(), "offline queue")
	assert.Contains(t, logs.String(), "level=WARN")

	sub, _ := connectClient(t, addr, connectOpts("sub-squat"))
	sub.subscribe(paho.SubscribeOptions{Topic: "q/#", QoS: 1})
	pub, _ := connectClient(t, addr, connectOpts("pub-squat"))
	pub.publish(&paho.Publish{Topic: "q/1", QoS: 1, Payload: []byte("1")})
	assert.Equal(t, "1", sub.expectMessage().Payload)
}

// Asked for explicitly, the queue is a requirement: a broker that cannot have
// it does not start, as before the default changed.
func TestAnExplicitQueueThatCannotBeCreatedFailsTheBroker(t *testing.T) {
	natsURL := startNATS(t)
	squatQueueSubjects(t, natsURL)

	_, err := broker.New(broker.Options{NATSURL: natsURL, Listen: "127.0.0.1:0", OfflineQueue: true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "offline queue")
}

func TestAskingForTheQueueAndDisablingItIsRefused(t *testing.T) {
	_, err := broker.New(broker.Options{OfflineQueue: true, DisableOfflineQueue: true})
	require.ErrorIs(t, err, broker.ErrInvalidOptions)
}

// waitDetached waits until the broker logging to logs has detached clientID's
// session, which it logs once the connection's teardown is done.
func waitDetached(t *testing.T, logs *syncBuffer, clientID string) {
	t.Helper()
	waitDetachedTimes(t, logs, clientID, 1)
}

// waitDetachedTimes waits for the n-th time a connection of clientID has ended, for a client that
// connects more than once on brokers sharing logs.
func waitDetachedTimes(t *testing.T, logs *syncBuffer, clientID string, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return detachedCount(logs, clientID) >= n
	}, 5*time.Second, 5*time.Millisecond, "the broker never detached %s (%d)", clientID, n)
}

// detachedCount is how many connections of clientID the broker logging to logs has ended.
func detachedCount(logs *syncBuffer, clientID string) int {
	seen := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `msg="mqtt client disconnected"`) && strings.Contains(line, "client_id="+clientID+" ") {
			seen++
		}
	}
	return seen
}
