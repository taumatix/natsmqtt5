package willstore

import (
	"encoding/json"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// A Will record is read by brokers of other releases, which adopt and publish it,
// so its stored keys are only ever added, and added here too. A field this broker
// keeps for itself must be tagged `json:"-"`.
func TestAStoredWillHasExactlyItsFrozenKeys(t *testing.T) {
	// No field of the record is omitted when empty, so one set field is enough.
	raw := encodeWillRecord(&willRecord{Will: &packet.Will{}, DueAt: time.Unix(1, 0)})

	var written map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &written))
	assert.ElementsMatch(t,
		[]string{"Version", "ClientID", "Owner", "Will", "Delay", "Ended", "DueAt", "Adopted"},
		slices.Collect(maps.Keys(written)))
}
