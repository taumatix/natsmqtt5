package broker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
)

// The delivered ids a record cannot hold in its value go to chunks beside it,
// so a record can keep the replay cursor however many ids lie above it
// [MQTT-4.4.0-1]: the cursor promises every one.

func deliveredIDs(from, to int) []sessionstore.Delivered {
	var ids []sessionstore.Delivered
	for i := from; i < to; i++ {
		ids = append(ids, sessionstore.Delivered{ID: fmt.Sprintf("msg-%06d", i), Seq: uint64(i)})
	}
	return ids
}

func withCursor(clientID string, inline, over []sessionstore.Delivered) *sessionstore.Record {
	return &sessionstore.Record{
		ClientID: clientID, Delivered: inline, DeliveredOver: over,
		ReplayCursor: 3, ReplayHoles: []sessionstore.Delivered{{ID: "hole", Seq: 1}},
	}
}

func TestSpillDeliveredKeepsEveryIDAndTheCursor(t *testing.T) {
	s := smallPayloadStore(t)
	all := deliveredIDs(3, 3003)
	rec := withCursor("spill-all", all[:100], all[100:])

	require.Zero(t, s.SpillDelivered(rec, s.ValueLimit(), nil))
	assert.LessOrEqual(t, len(rec.Delivered), 100, "a small value holds fewer still")
	assert.Greater(t, len(rec.DeliveredSpill), 1, "a small max_payload cuts several chunks")
	assert.Equal(t, uint64(3), rec.ReplayCursor, "every id is kept, so the cursor is")
	assert.NotEmpty(t, rec.ReplayHoles)

	back, unreadable := s.LoadDeliveredSpill(context.Background(), rec.DeliveredSpill)
	require.Zero(t, unreadable)
	assert.Equal(t, all, append(append([]sessionstore.Delivered(nil), rec.Delivered...), back...), "in order, none missing")
}

// A write after ids were trimmed off the front and others appended at the back
// names the chunks in between again without writing them.
func TestSpillDeliveredLeavesTheChunksBetweenTheEndsAlone(t *testing.T) {
	s := smallPayloadStore(t)
	first := withCursor("spill-stable", nil, deliveredIDs(0, 3000))
	require.Zero(t, s.SpillDelivered(first, s.ValueLimit(), nil))
	require.Greater(t, len(first.DeliveredSpill), 4)

	second := withCursor("spill-stable", nil, deliveredIDs(300, 3300))
	require.Zero(t, s.SpillDelivered(second, s.ValueLimit(), nil))
	shared := 0
	have := map[string]bool{}
	for _, k := range first.DeliveredSpill {
		have[k] = true
	}
	for _, k := range second.DeliveredSpill {
		if have[k] {
			shared++
		}
	}
	assert.Greater(t, shared, len(first.DeliveredSpill)/2, "most chunks keep their key, so most are not written again")
}

func TestSpillDeliveredWithNothingOverLeavesTheRecordAlone(t *testing.T) {
	s := smallPayloadStore(t)
	rec := withCursor("spill-none", deliveredIDs(3, 10), nil)

	require.Zero(t, s.SpillDelivered(rec, s.ValueLimit(), nil))
	assert.Empty(t, rec.DeliveredSpill, "a record that fits is written as it always was")
	assert.Equal(t, uint64(3), rec.ReplayCursor)
}

// Ids that are not written leave the record without a cursor, which would
// otherwise promise them.
func TestSpillDeliveredThatCannotWriteDropsTheCursor(t *testing.T) {
	s := smallPayloadStore(t)
	rec := withCursor("spill-fail", deliveredIDs(3, 10), deliveredIDs(10, 2000))
	s.Conn.Close()

	assert.Positive(t, s.SpillDelivered(rec, s.ValueLimit(), nil))
	assert.Zero(t, rec.ReplayCursor)
	assert.Nil(t, rec.ReplayHoles)
}

// A record from a broker that predates the chunks has no DeliveredSpill and
// restores exactly as it did: its ids, and its cursor.
func TestARecordWithoutDeliveredSpillRestoresAsItDid(t *testing.T) {
	old := []byte(`{"Version":1,"ClientID":"old","Owner":"x","ReplayCursor":7,` +
		`"ReplayHoles":[{"ID":"h","Seq":2}],"Delivered":[{"ID":"a","Seq":7},{"ID":"b","Seq":9}]}`)
	rec, err := sessionstore.DecodeRecord(old)
	require.NoError(t, err)
	assert.Empty(t, rec.DeliveredSpill)

	s := smallPayloadStore(t)
	b := &Broker{store: s, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	rec.DeliveredWas, rec.DeliveredSpillWas = rec.Delivered, rec.DeliveredSpill
	rec.ReplayCursorWas, rec.ReplayHolesWas = rec.ReplayCursor, rec.ReplayHoles
	b.restoreDeliveredSpill(context.Background(), newSession("old"), rec)

	assert.Equal(t, []sessionstore.Delivered{{ID: "a", Seq: 7}, {ID: "b", Seq: 9}}, rec.DeliveredWas)
	assert.Equal(t, uint64(7), rec.ReplayCursorWas)
	assert.Len(t, rec.ReplayHolesWas, 1)
}

// A chunk that is gone leaves ids out, so the restored replay does not use the
// cursor: it starts at the time rewind and may repeat, never loses.
func TestAnUnreadableDeliveredChunkDropsTheRestoredCursor(t *testing.T) {
	s := smallPayloadStore(t)
	rec := withCursor("spill-gone", deliveredIDs(3, 10), deliveredIDs(10, 1500))
	require.Zero(t, s.SpillDelivered(rec, s.ValueLimit(), nil))
	require.NoError(t, s.DeleteBlob(context.Background(), rec.DeliveredSpill[0]))

	b := &Broker{store: s, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	rec.DeliveredWas, rec.DeliveredSpillWas = rec.Delivered, rec.DeliveredSpill
	rec.ReplayCursorWas, rec.ReplayHolesWas = rec.ReplayCursor, rec.ReplayHoles
	b.restoreDeliveredSpill(context.Background(), newSession("spill-gone"), rec)

	assert.Zero(t, rec.ReplayCursorWas)
	assert.Nil(t, rec.ReplayHolesWas)
	assert.Greater(t, len(rec.DeliveredWas), 10, "the chunks that could be read are still used")
}
