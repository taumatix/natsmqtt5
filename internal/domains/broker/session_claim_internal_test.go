package broker

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
)

// When a second CONNECT takes a Client Identifier over on the same broker, the
// connection it displaced is still finishing on its own goroutine and still
// holds a revision — one that its successor's claim superseded rather than
// invalidated, so the compare-and-swap would succeed and hand back a session
// that is being served. The claim generation is what stops it.
func TestADisplacedConnectionCannotWriteItsSuccessorsClaim(t *testing.T) {
	s := newSession("x")

	displaced := s.bindRecord(&sessionstore.Record{ClientID: "x"}, 7)
	current := s.bindRecord(&sessionstore.Record{ClientID: "x"}, 9)

	rec, _ := s.snapshot(displaced)
	assert.Nil(t, rec, "the displaced connection must not be given a record to write")

	rec, rev := s.snapshot(current)
	require.NotNil(t, rec, "the connection holding the current claim must be")
	assert.Equal(t, uint64(9), rev)

	// The same rule applies to a write that was already in flight when the
	// successor claimed: committing it would install a superseded revision.
	s.commitRecord(displaced, rec, 8)
	_, rev = s.snapshot(current)
	assert.Equal(t, uint64(9), rev, "a late commit from a displaced connection must be ignored")
}
