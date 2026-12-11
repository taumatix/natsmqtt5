package broker_test

import (
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
)

// nats.go closes a connection for good after 60 failed attempts at each server, two minutes with
// its defaults. The broker keeps trying: it cannot serve anyone without NATS. The test shortens
// the wait between attempts and leaves their number to the broker.
func TestTheBrokerReconnectsAfterAnOutageLongerThanNATSsDefaultAttempts(t *testing.T) {
	natsURL := startNATS(t)
	proxy := newDropProxy(t, natsURL)
	brk, addr, _ := startBrokerHandle(t, proxy.url(), func(o *broker.Options) {
		o.NATSOptions = append(o.NATSOptions, nats.ReconnectWait(10*time.Millisecond), nats.ReconnectJitter(0, 0))
	})

	proxy.drop()
	require.Eventually(t, func() bool { return !brk.NATS().IsConnected() }, 10*time.Second,
		5*time.Millisecond, "the broker never noticed it was cut off")
	// 200 waits, against a default budget of 60 attempts.
	time.Sleep(2 * time.Second)
	assert.False(t, brk.NATS().IsClosed(), "the broker gave up on NATS")
	proxy.restore()
	require.Eventually(t, func() bool { return brk.NATS().IsConnected() }, 10*time.Second,
		5*time.Millisecond, "the broker never reconnected")

	sub, _ := connectClient(t, addr, connectOpts("rf-sub"))
	sub.subscribe(paho.SubscribeOptions{Topic: "rf/one", QoS: 1})
	pub, _ := connectClient(t, addr, connectOpts("rf-pub"))
	pub.publish(&paho.Publish{Topic: "rf/one", QoS: 1, Payload: []byte("back")})
	assert.Equal(t, "back", sub.expectMessage().Payload)
}
