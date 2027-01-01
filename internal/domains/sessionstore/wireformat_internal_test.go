package sessionstore

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What these types write to JetStream is read by brokers of other releases, so a
// stored key is only ever added, and added here too. The lists were taken from
// the source of v1.2.2's successor on main (ca10497), before the store became a
// package.
//
// A field the broker keeps for itself must be tagged `json:"-"`: exporting one
// for another package to read would otherwise start storing it, which is how 14
// such fields reached the record when the store was first moved out of the
// engine.

func TestAStoredRecordHasExactlyItsFrozenKeys(t *testing.T) {
	for name, tc := range map[string]struct {
		value any
		keys  []string
	}{
		"record": {&Record{}, []string{
			"Version", "ClientID", "Owner", "Attached", "Identity", "Username", "Instance", "Subscriptions",
			"ExpirySeconds", "ExpiryKnown", "Orphaned", "ExpiresAt", "AwayAt", "AwayFromSeq", "Delivered",
			"DeliveredSince", "AwayLateSeq", "ReplayCursor", "ReplayHoles", "RestartCursor", "RestartBase",
			"RestartHoles", "Inflight", "ReceivedQoS2", "Withdrawn", "Spill", "DeliveredSpill",
		}},
		"subscription": {&Subscription{}, []string{"Filter", "Opts", "GrantedQoS", "ID", "SinceSeq"}},
		"withdrawn":    {&Withdrawn{}, []string{"ID", "Owed", "Age"}},
		"in-flight": {&Inflight{}, []string{
			"ID", "QoS", "Rel", "Seq", "Retain", "SubID", "Ack", "Pub", "Blob", "BlobAt", "At", "Exp",
		}},
		"delivered": {&Delivered{}, []string{"ID", "Seq"}},
	} {
		t.Run(name, func(t *testing.T) {
			// Every field set, so that no omitempty hides a key.
			fill(reflect.ValueOf(tc.value).Elem())
			raw, err := json.Marshal(tc.value)
			require.NoError(t, err)
			var written map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &written))
			assert.ElementsMatch(t, tc.keys, slices.Collect(maps.Keys(written)))
		})
	}
}

// An empty record is written byte for byte as before.
func TestAnEmptyRecordIsEncodedAsBefore(t *testing.T) {
	assert.Equal(t, `{"Version":0,"ClientID":"","Owner":"","Attached":false,"Identity":"","Username":"",`+
		`"Subscriptions":null,"ExpirySeconds":0,"ExpiresAt":"0001-01-01T00:00:00Z"}`,
		string(EncodeRecord(&Record{})))
}

// fill sets every exported field under v to something other than its zero value.
func fill(v reflect.Value) {
	if v.Type() == reflect.TypeOf(time.Time{}) {
		v.Set(reflect.ValueOf(time.Unix(1, 0).UTC()))
		return
	}
	switch v.Kind() {
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Field(i).CanSet() {
				fill(v.Field(i))
			}
		}
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fill(v.Index(0))
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem())
	case reflect.Bool:
		v.SetBool(true)
	case reflect.String:
		v.SetString("x")
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(1)
	}
}
