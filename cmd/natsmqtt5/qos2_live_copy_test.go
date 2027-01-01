package main

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A cluster can hand a subscriber one published message twice while a server restarts. The
// second copy of a QoS 2 message is not delivered [MQTT-4.3.3-10]; another message is.
func TestAQoS2LiveCopyThatArrivesTwiceIsDeliveredOnce(t *testing.T) {
	ns := startNATS(t)
	addr, _ := startNew(t, ns.ClientURL())
	sub := newDevice(t, "tcp://"+addr, "subscriber").mustDial()
	sub.sub("a/b", 2)
	nc, err := nats.Connect(ns.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	tap, err := nc.SubscribeSync("a.b")
	require.NoError(t, err)
	require.NoError(t, nc.Flush())

	pub := newDevice(t, "tcp://"+addr, "publisher").mustDial()
	pub.pub("a/b", 2, false, "first")
	live, err := tap.NextMsg(5 * time.Second)
	require.NoError(t, err)
	sub.expect("first")
	require.NoError(t, nc.PublishMsg(&nats.Msg{Subject: live.Subject, Header: live.Header, Data: live.Data}))
	pub.pub("a/b", 2, false, "second")
	sub.expect("second")
	time.Sleep(300 * time.Millisecond)

	assert.Equal(t, 1, sub.count("first"))
}
