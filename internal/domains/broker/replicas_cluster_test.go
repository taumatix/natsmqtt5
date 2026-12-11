package broker_test

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An operator who raises a stream to three replicas (`nats stream edit --replicas 3`) keeps
// them: a restart declares the assets again, and with no replica count asked for it must not
// put them back to one.
func TestClusterARestartKeepsTheReplicaCountOfExistingAssets(t *testing.T) {
	c := startNATSCluster(t)

	// First start: three replicas asked for, which is how an operator gets them today.
	_, _, stop := startBrokerHandle(t, c.URL(0)+","+c.URL(1)+","+c.URL(2), persistentWithQueue, clusterReplicas)
	stop()

	// Restart with nothing said about replicas.
	_, _, stop = startBrokerHandle(t, c.URL(0)+","+c.URL(1)+","+c.URL(2), persistentWithQueue)
	defer stop()

	nc, err := nats.Connect(c.URL(0))
	require.NoError(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, name := range []string{"MQTT5_retained", "MQTT5_queue", "KV_MQTT5_sessions", "KV_MQTT5_wills", "KV_MQTT5_share_members"} {
		stream, err := js.Stream(ctx, name)
		require.NoError(t, err, name)
		assert.Equal(t, 3, stream.CachedInfo().Config.Replicas, "%s was put back to %d replica(s) by the restart", name, stream.CachedInfo().Config.Replicas)
	}
}
