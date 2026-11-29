package broker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
)

func TestABlobWrittenInTheFutureOrNeverIsStale(t *testing.T) {
	s := &sessionstore.Store{MaxSessionExpiry: 4 * time.Hour}
	assert.True(t, s.BlobStale(time.Time{}), "never written")
	assert.True(t, s.BlobStale(time.Now().Add(time.Hour)), "another broker's clock is ahead")
	assert.False(t, s.BlobStale(time.Now().Add(-time.Minute)), "written a minute ago")
	assert.True(t, s.BlobStale(time.Now().Add(-3*time.Hour)), "older than a quarter of the TTL (2h)")
}
