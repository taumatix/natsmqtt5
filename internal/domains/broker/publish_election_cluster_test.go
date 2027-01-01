package broker_test

import (
	"context"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
)

// Kill the queue leader just before a QoS 1 publish. The writer remains
// connected to another node and must get a successful PUBACK. The reader
// stays on a surviving server to isolate publish order [MQTT-4.6.0-6].
func TestClusterPublishAcrossQueueLeaderElection(t *testing.T) {
	c := startNATSCluster(t)
	opts := func(o *broker.Options) {
		o.PersistentSessions = true
		o.DurablePublish = true
		o.PublishTimeout = 30 * time.Second
		o.NATSOptions = append(o.NATSOptions, nats.IgnoreDiscoveredServers())
	}
	reader := startBroker(t, c.URL(2), clusterReplicas, quickReconnect, opts)
	writer := startBroker(t, c.URL(1), clusterReplicas, quickReconnect, opts)
	c.LeadStream(broker.DefaultStreamPrefix+"_queue", 0)
	sub, _ := connectClient(t, reader, connectOpts("election-reader"))
	sub.subscribe(paho.SubscribeOptions{Topic: "election/one", QoS: 1})
	pub, _ := connectClient(t, writer, connectOpts("election-writer"), func(cfg *paho.ClientConfig) {
		cfg.PacketTimeout = 40 * time.Second
	})
	send := func(payload string) {
		ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
		defer cancel()
		ack, err := pub.Client.Publish(ctx, &paho.Publish{Topic: "election/one", QoS: 1, Payload: []byte(payload)})
		require.NoError(t, err)
		require.NotNil(t, ack)
		require.Equal(t, byte(0), ack.ReasonCode)
	}
	send("before")
	sub.expectPayloads("before")
	c.StopServer(0, false)
	send("during")
	send("after")
	sub.expectPayloads("during", "after")
}
