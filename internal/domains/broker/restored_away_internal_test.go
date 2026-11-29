package broker

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
)

// A record written before it held the replay position must still decode, with
// the position empty, so the replay falls back to AwayAt as it did. The version
// stays 1: a field an older broker does not know is ignored by it.
func TestARecordWrittenBeforeTheReplayPositionStillDecodes(t *testing.T) {
	old := `{"Version":1,"ClientID":"c","Owner":"o","Attached":false,"Identity":"","Username":"",` +
		`"Subscriptions":null,"ExpirySeconds":300,"ExpiresAt":"2030-01-01T00:00:00Z","AwayAt":"2029-12-31T00:00:00Z"}`
	rec, err := sessionstore.DecodeRecord([]byte(old))
	require.NoError(t, err)
	assert.False(t, rec.AwayAt.IsZero())
	assert.Zero(t, rec.AwayFromSeq)
	assert.Empty(t, rec.Delivered)
}

func TestTheReplayPositionAndRecentIDsRoundTripThroughARecord(t *testing.T) {
	rec := &sessionstore.Record{Version: sessionstore.SessionRecordVersion, ClientID: "c",
		AwayFromSeq: 7, Delivered: []sessionstore.Delivered{{ID: "a", Seq: 9}}}
	back, err := sessionstore.DecodeRecord(sessionstore.EncodeRecord(rec))
	require.NoError(t, err)
	assert.Equal(t, uint64(7), back.AwayFromSeq)
	assert.Equal(t, []sessionstore.Delivered{{ID: "a", Seq: 9}}, back.Delivered)

	empty, err := sessionstore.DecodeRecord(sessionstore.EncodeRecord(&sessionstore.Record{Version: sessionstore.SessionRecordVersion}))
	require.NoError(t, err)
	assert.Zero(t, empty.AwayFromSeq)
	assert.NotContains(t, string(sessionstore.EncodeRecord(&sessionstore.Record{Version: sessionstore.SessionRecordVersion})), "Delivered")
}

// An id can be met again by the replay if its queue copy is at or above the
// replay's start, or if the replay's time rewind reaches it (delivered within
// OfflineQueueRewind), so those are kept; the rest of the session's memory of
// what it delivered is irrelevant to the next broker.
func TestOnlyIDsTheReplayCanMeetAgainAreStored(t *testing.T) {
	s := newSession("c")
	long := time.Now().Add(-time.Hour)
	s.delivered = map[string]deliveredMark{
		"below-old":       {at: long, seq: 4},
		"unqueued-old":    {at: long},
		"at":              {at: long, seq: 5},
		"above":           {at: long, seq: 8},
		"below-recent":    {at: time.Now(), seq: 3},
		"unqueued-recent": {at: time.Now()},
	}
	s.markAwayLocked(away{at: time.Now(), fromSeq: 5})

	from, _, ids, dropped := awayStateOf(s)
	assert.Equal(t, uint64(5), from)
	var got []string
	for _, d := range ids {
		got = append(got, d.ID)
	}
	assert.ElementsMatch(t, []string{"at", "above", "below-recent", "unqueued-recent"}, got)
	assert.Zero(t, dropped)
}

func TestOnlyRecentIDsAreStoredWhenThereIsNoReplayPosition(t *testing.T) {
	s := newSession("c")
	s.delivered = map[string]deliveredMark{
		"old":    {at: time.Now().Add(-time.Hour), seq: 5},
		"recent": {at: time.Now(), seq: 6},
	}
	s.markAwayLocked(away{at: time.Now()})

	from, _, ids, _ := awayStateOf(s)
	assert.Zero(t, from)
	assert.Equal(t, []sessionstore.Delivered{{ID: "recent", Seq: 6}}, ids)
}

func TestTheStoredIDsAreBounded(t *testing.T) {
	s := newSession("c")
	for i := 1; i <= maxStoredDelivered+10; i++ {
		s.noteDelivered(fmt.Sprintf("id%d", i), uint64(i))
	}
	s.markAwayLocked(away{at: time.Now(), fromSeq: 1})

	_, _, ids, dropped := awayStateOf(s)
	assert.Len(t, ids, maxStoredDelivered, "the value holds the lowest sequences")
	assert.Zero(t, dropped, "the ten past it are for chunks beside the record")

	was := spilledDeliveredBound.Swap(4)
	t.Cleanup(func() { spilledDeliveredBound.Store(was) })
	_, _, _, dropped = awayStateOf(s)
	assert.Equal(t, 6, dropped, "past the chunks' bound too, the highest sequences are left out")
}

// What the record carries is what keeps the rewind from repeating a message: a
// restored session knows the ids, so the replay that starts below them skips them.
func TestARestoredSessionKnowsWhatItAlreadyDelivered(t *testing.T) {
	s := newSession("c")
	s.markAwayRestored(time.Now(), 5, 0, time.Time{}, []sessionstore.Delivered{{ID: "seen", Seq: 8}}, 0, nil, 0)

	a, ok := s.takeAway()
	require.True(t, ok)
	assert.Equal(t, uint64(5), a.fromSeq)
	assert.True(t, a.restored)
	assert.True(t, s.deliveredIDs()["seen"])
}

// awayStateOf is what a release writes of the absence: the replay's start, the
// late copy's sequence, the ids, and how many were left out.
func awayStateOf(s *session) (from, late uint64, ids []sessionstore.Delivered, dropped int) {
	var rec sessionstore.Record
	dropped = s.awayStateInto(&rec)
	return rec.AwayFromSeq, rec.AwayLateSeq, rec.Delivered, dropped
}
