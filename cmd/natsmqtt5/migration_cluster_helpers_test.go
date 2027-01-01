package main

import (
	"net"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/require"
)

// oldCluster is three nats-servers in one cluster, each with its MQTT listener: routes
// between them, JetStream replicated by Raft, all over real sockets on this machine.
type oldCluster struct {
	t     *testing.T
	nodes [3]*natsserver.Server
	opts  [3]*natsserver.Options
	mqtt  [3]string
}

func splitPort(t *testing.T, addr string) (string, int) {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	p, err := strconv.Atoi(port)
	require.NoError(t, err)
	return host, p
}

func startOldCluster(t *testing.T) *oldCluster {
	t.Helper()
	c := &oldCluster{t: t}
	var clientAddrs, routeAddrs, mqttAddrs [3]string
	var routes []*url.URL
	for i := range 3 {
		clientAddrs[i], routeAddrs[i], mqttAddrs[i] = freeAddr(t), freeAddr(t), freeAddr(t)
		routes = append(routes, &url.URL{Scheme: "nats", Host: routeAddrs[i]})
	}
	for i := range 3 {
		o := &natsserver.Options{
			ServerName: "node-" + strconv.Itoa(i), JetStream: true, StoreDir: t.TempDir(),
			NoLog: true, NoSigs: true, Routes: routes,
		}
		o.Host, o.Port = splitPort(t, clientAddrs[i])
		o.Cluster.Name = "old"
		o.Cluster.Host, o.Cluster.Port = splitPort(t, routeAddrs[i])
		o.MQTT.Host, o.MQTT.Port = splitPort(t, mqttAddrs[i])
		c.opts[i], c.mqtt[i] = o, mqttAddrs[i]
		c.start(i)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Shutdown()
		}
	})
	c.awaitCluster()
	return c
}

func (c *oldCluster) start(i int) {
	c.t.Helper()
	// A server that has just shut down can hold its ports for a moment.
	require.Eventually(c.t, func() bool {
		n, err := natsserver.NewServer(c.opts[i].Clone())
		if err != nil {
			return false
		}
		go n.Start()
		if !n.ReadyForConnections(10 * time.Second) {
			n.Shutdown()
			return false
		}
		c.nodes[i] = n
		return true
	}, 30*time.Second, 200*time.Millisecond, "node %d did not start", i)
}

// awaitCluster waits for every node to have caught up and for the JetStream meta leader,
// which alone lists the peers, to see all three.
func (c *oldCluster) awaitCluster() {
	c.t.Helper()
	require.Eventually(c.t, func() bool {
		var peers int
		for _, n := range c.nodes {
			if !n.JetStreamIsCurrent() {
				return false
			}
			peers += len(n.JetStreamClusterPeers())
		}
		return peers == 3
	}, 60*time.Second, 100*time.Millisecond, "the cluster did not form")
}

// disableMQTT restarts node i without its MQTT listener, one step of a rolling change to
// the servers' configuration.
func (c *oldCluster) disableMQTT(i int) {
	c.t.Helper()
	c.opts[i].MQTT = natsserver.MQTTOpts{}
	c.nodes[i].Shutdown()
	c.nodes[i].WaitForShutdown()
	c.start(i)
	c.awaitCluster()
}

// url is node i's NATS URL; urls is all three, for a client that survives a node restart.
func (c *oldCluster) url(i int) string {
	return "nats://" + net.JoinHostPort(c.opts[i].Host, strconv.Itoa(c.opts[i].Port))
}

func (c *oldCluster) urls(first int) string {
	return strings.Join([]string{c.url(first), c.url((first + 1) % 3), c.url((first + 2) % 3)}, ",")
}

// replicated is the flags of a natsmqtt5 broker of a fleet on a three-server cluster.
// -reconnect-catch-up sends connected clients what was published while their broker was
// between two servers; without it a restart can cost them a message.
var replicated = append([]string{"-replicas", "3", "-reconnect-catch-up"}, served...)
