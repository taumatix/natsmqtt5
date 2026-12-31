package broker

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/taumatix/natsmqtt5/internal/domains/cluster"
)

// With QueuePlainPublishes off the liveness subject is the one v1.1.0 used, so a mixed v1.1 and
// v1.2 fleet agrees; with it on, the subject leaves the prefix the plain-publish queue group
// subscribes to (<prefix>.>), so a dead broker still answers "no responders" at once.
func TestLivenessSubjectMovesOnlyWithQueuePlainPublishes(t *testing.T) {
	assert.Equal(t, "mqtt.$broker.abc.ping", cluster.PingSubject(cluster.LivenessBase("mqtt", false), "abc"))
	assert.Equal(t, "mqtt$broker.abc.ping", cluster.PingSubject(cluster.LivenessBase("mqtt", true), "abc"))
}

// With no prefix there is nothing to be outside of, so the subject lives under _NATSMQTT5, which a
// bare broker refuses in topics; neither form may begin with a dot.
func TestLivenessSubjectWithNoPrefix(t *testing.T) {
	assert.Equal(t, "_NATSMQTT5.broker.abc.ping", cluster.PingSubject(cluster.LivenessBase("", false), "abc"))
	assert.Equal(t, "_NATSMQTT5.broker.abc.ping", cluster.PingSubject(cluster.LivenessBase("", true), "abc"))
}

func TestReauthorizeSubjectWithNoPrefix(t *testing.T) {
	assert.Equal(t, "_NATSMQTT5.reauthorize", (&Broker{opts: &resolved{Options: Options{}}}).reauthorizeSubject())
	assert.Equal(t, "_NATSMQTT5.reauthorize.mqtt", (&Broker{opts: &resolved{Options: Options{SubjectPrefix: "mqtt"}}}).reauthorizeSubject())
}
