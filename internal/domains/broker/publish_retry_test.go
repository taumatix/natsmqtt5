package broker_test

import (
	"context"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

func retryWrites(o *broker.Options) { o.PublishTimeout = 10 * time.Second; o.DurablePublish = true }

// Lose the first confirmation after the stream actually accepted the message.
// Both writes must refer to the one stored copy. The client gets one live copy.
func TestRetryAfterLostQueueConfirmation(t *testing.T) {
	url := startNATS(t)
	b, addr, _ := startBrokerHandle(t, url, retryWrites)
	sub, _ := connectClient(t, addr, connectOpts("lost-reader"))
	sub.subscribe(paho.SubscribeOptions{Topic: "lost/ack", QoS: 1})
	pub, _ := connectClient(t, addr, connectOpts("lost-writer"))
	type confirmation struct {
		id  string
		seq uint64
	}
	attempts := make(chan confirmation, 16)
	broker.SetQueueAttempt(b, func(m *nats.Msg, write func() error) error {
		if err := write(); err != nil {
			return err
		}
		attempts <- confirmation{m.Header.Get(jetstream.MsgIDHeader), natsmsg.QueueSeq(m)}
		if len(attempts) == 1 {
			m.Header.Del(natsmsg.HeaderQueueSeq)
			return context.DeadlineExceeded
		}
		return nil
	})
	pub.publish(&paho.Publish{Topic: "lost/ack", QoS: 1, Payload: []byte("once")})
	sub.expectPayloads("once")
	require.Len(t, attempts, 2)
	first, second := <-attempts, <-attempts
	require.NotEmpty(t, first.id)
	require.NotZero(t, first.seq)
	require.Equal(t, first, second)
	stream := queueStream(t, url)
	require.Equal(t, 1, queuedCopies(t, stream, "lost.ack"))
	stored, err := stream.GetMsg(t.Context(), first.seq)
	require.NoError(t, err)
	require.Equal(t, first.id, stored.Header.Get(jetstream.MsgIDHeader))
}

// Delay storage before the successful attempt. Check both the live delivery
// and a later resume for expiry and the reduced interval [MQTT-3.3.2-5] [MQTT-3.3.2-6].
func TestExpiryDuringQueueRetry(t *testing.T) {
	for _, clock := range []bool{false, true} {
		name := "local"
		if clock {
			name = "publisher"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b, addr, _ := startBrokerHandle(t, startNATS(t), retryWrites, func(o *broker.Options) { o.PublisherClockExpiry = clock })
			subscribe := func(id string) *rawClient {
				c := dialRaw(t, addr)
				c.connect(rawConnect(id, 300))
				c.subscribe("delay/#", packet.QoS1)
				return c
			}
			live := subscribe("live")
			subscribe("away").drop()
			pub, _ := connectClient(t, addr, connectOpts("delay-pub"))
			failed := false
			broker.SetQueueAttempt(b, func(m *nats.Msg, write func() error) error {
				if !failed {
					failed = true
					time.Sleep(waited)
					return nats.ErrNoResponders
				}
				failed = false
				return write()
			})
			publishExpiring(pub, "delay/a", "expired", ptrU32(1), false)
			publishExpiring(pub, "delay/b", "remaining", ptrU32(60), false)
			live.expectDelivered("remaining", 59)
			back := dialRaw(t, addr)
			require.True(t, back.connect(rawConnect("away", 300)).SessionPresent)
			back.expectDelivered("remaining", 59)
			live.expectNothing()
			back.expectNothing()
		})
	}
}

// The queue wait and the wait for send quota together exceed the interval,
// though neither does alone [MQTT-3.3.2-5].
func TestExpiryAcrossQueueRetryAndSendQuota(t *testing.T) {
	for _, clock := range []bool{false, true} {
		name := "local"
		if clock {
			name = "publisher"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b, addr, _ := startBrokerHandle(t, startNATS(t), retryWrites, func(o *broker.Options) { o.PublisherClockExpiry = clock })
			sub := dialRaw(t, addr)
			cp := rawConnect("quota-reader", 0)
			cp.Properties.ReceiveMaximum = packet.Uint16(1)
			sub.connect(cp)
			sub.subscribe("delay/#", packet.QoS1)
			pub, _ := connectClient(t, addr, connectOpts("quota-writer"))
			publishExpiring(pub, "delay/a", "head", nil, false)
			head := sub.expectPublish()

			// Including the first backoff, about 1.5 seconds elapse before storage.
			failed := false
			broker.SetQueueAttempt(b, func(_ *nats.Msg, write func() error) error {
				if !failed {
					failed = true
					time.Sleep(1400 * time.Millisecond)
					return nats.ErrNoResponders
				}
				return write()
			})
			publishExpiring(pub, "delay/b", "expired", ptrU32(2), false)
			publishExpiring(pub, "delay/c", "marker", nil, false)
			time.Sleep(750 * time.Millisecond)
			sub.send(&packet.Puback{Ack: packet.Ack{PacketID: head.PacketID}})
			sub.expectDelivered("marker", -1)
		})
	}
}
