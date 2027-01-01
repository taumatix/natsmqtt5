package main

import (
	"strings"
	"testing"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
)

// With both listeners up, a client with the longest identifier MQTT allows is taken over
// with its session, and its Will Message, kept in JetStream under that identifier, is
// published when it drops.
func TestCoexistLongestClientID(t *testing.T) {
	old := startOld(t)
	id := strings.Repeat("y", 65535)
	first := newDevice(t, "tcp://"+old.mqtt, id, keepSession).mustDial()
	first.sub("long/#", 1)
	first.Disconnect(100)
	addr, logs := startNew(t, old.ns.ClientURL(), besides...)
	newDevice(t, "tcp://"+addr, "publisher").mustDial().pub("long/1", 1, false, "while-away")
	watch := newDevice(t, "tcp://"+addr, "watch").mustDial()
	watch.sub("gone", 1)
	settle()

	dns := newDNSName(t, addr)
	moved := newDevice(t, "tcp://"+dns.addr(), id, keepSession, func(o *mqtt.ClientOptions) {
		o.SetWill("gone", "dropped", 1, false).SetAutoReconnect(false)
	}).mustDial()
	moved.expect("while-away")
	dns.drop()
	watch.expect("dropped")
	settle()
	assert.NotContains(t, logs.String(), "level=ERROR")
	assert.NotContains(t, logs.String(), "level=WARN msg=\"storing")
}
