package sessionstore

import (
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/taumatix/natsmqtt5/internal/domains/cluster"
)

// The index follows the bucket: a record that is deleted, which is how a
// session with an interval of 0 ends, leaves it, or it would grow with every
// client that ever connected to another broker.
func TestTheAttachedIndexForgetsARecordThatIsDeletedOrReleased(t *testing.T) {
	s := &Store{owner: "me", attached: newAttachedIndex(), onLost: func(string, uint64) {}}
	attached := func(is bool) []byte {
		return EncodeRecord(&Record{
			Version: SessionRecordVersion, ClientID: "c", Owner: "them", Attached: is, ExpiryKnown: true,
		})
	}
	put := fakeEntry{key: cluster.Key("c"), value: attached(true), op: jetstream.KeyValuePut}

	for name, end := range map[string]fakeEntry{
		"deleted":  {key: cluster.Key("c"), op: jetstream.KeyValueDelete},
		"purged":   {key: cluster.Key("c"), op: jetstream.KeyValuePurge},
		"released": {key: cluster.Key("c"), value: attached(false), op: jetstream.KeyValuePut},
	} {
		t.Run(name, func(t *testing.T) {
			s.onUpdate(put)
			assert.Equal(t, map[string][]string{"them": {cluster.Key("c")}}, s.attached.byOwner())

			s.onUpdate(end)
			assert.Empty(t, s.attached.byOwner())
		})
	}
}
