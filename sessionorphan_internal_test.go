package natsmqtt5

import (
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
)

// The index follows the bucket: a record that is deleted, which is how a
// session with an interval of 0 ends, leaves it, or it would grow with every
// client that ever connected to another broker.
func TestTheAttachedIndexForgetsARecordThatIsDeletedOrReleased(t *testing.T) {
	s := &sessionStore{owner: "me", attached: newAttachedIndex(), onLost: func(string, uint64) {}}
	attached := func(is bool) []byte {
		return encodeRecord(&sessionRecord{
			Version: sessionRecordVersion, ClientID: "c", Owner: "them", Attached: is, ExpiryKnown: true,
		})
	}
	put := fakeEntry{key: sessionKey("c"), value: attached(true), op: jetstream.KeyValuePut}

	for name, end := range map[string]fakeEntry{
		"deleted":  {key: sessionKey("c"), op: jetstream.KeyValueDelete},
		"purged":   {key: sessionKey("c"), op: jetstream.KeyValuePurge},
		"released": {key: sessionKey("c"), value: attached(false), op: jetstream.KeyValuePut},
	} {
		t.Run(name, func(t *testing.T) {
			s.onUpdate(put)
			assert.Equal(t, map[string][]string{"them": {sessionKey("c")}}, s.attached.byOwner())

			s.onUpdate(end)
			assert.Empty(t, s.attached.byOwner())
		})
	}
}
