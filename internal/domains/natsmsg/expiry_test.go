package natsmsg

import (
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

func TestLiveQueueWaitCountsTheFractionOnce(t *testing.T) {
	start := time.Unix(100, 0)
	for _, wait := range []time.Duration{500 * time.Millisecond, 1500 * time.Millisecond} {
		h := nats.Header{}
		h.Set(HeaderPublishedAt, strconv.FormatInt(start.UnixNano(), 10))
		h.Set(hdrMessageExpiry, "2")
		sent := start.Add(wait)
		require.False(t, ApplyQueueWait(h, 2, start, sent))
		left, err := strconv.ParseUint(h.Get(hdrMessageExpiry), 10, 32)
		require.NoError(t, err)
		require.Equal(t, uint64(2)-uint64(wait/time.Second), left)
		msg := &nats.Msg{Header: h}
		for _, clock := range []bool{false, true} {
			now := sent
			if !clock {
				now = now.Add(time.Hour) // unrelated subscriber clock
			}
			arrived := ArrivedAt(msg, now, clock)
			require.Equal(t, 500*time.Millisecond, now.Sub(arrived))
			deadline := now.Add(2*time.Second - wait)
			_, expired := RemainingExpiry(uint32(left), arrived, deadline.Add(-time.Nanosecond))
			require.False(t, expired)
			_, expired = RemainingExpiry(uint32(left), arrived, deadline)
			require.True(t, expired)
		}
	}
}
