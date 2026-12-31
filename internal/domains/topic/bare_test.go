package topic

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// With no subject prefix every MQTT topic is a NATS subject at the root of the
// subject space, next to $JS.API, $KV, $SYS and every _INBOX.
// A Codec in Bare mode must keep clients away from those and never hand them
// to a subscriber.
func TestBareCodecReservesNATSInternals(t *testing.T) {
	bare := Codec{Bare: true}
	plain := Codec{}

	refused := []string{"$JS/API/STREAM/DELETE/x", "$KV/x", "$SYS/x", "$anything", "_INBOX/abc", "_NATSMQTT5/reauthorize"}
	for _, n := range refused {
		if err := bare.ValidateName(n); err == nil {
			t.Errorf("bare ValidateName(%q) accepted it", n)
		}
		if err := bare.ValidateFilter(n); err == nil {
			t.Errorf("bare ValidateFilter(%q) accepted it", n)
		}
		if err := bare.ValidateFilter("$share/g/" + n); err == nil {
			t.Errorf("bare ValidateFilter($share/g/%s) accepted it", n)
		}
	}
	for _, n := range []string{"sensors/temp", "a", "_other/x", "x/$JS", "x/_INBOX"} {
		if err := bare.ValidateName(n); err != nil {
			t.Errorf("bare ValidateName(%q) = %v", n, err)
		}
		if err := bare.ValidateFilter(n); err != nil {
			t.Errorf("bare ValidateFilter(%q) = %v", n, err)
		}
	}
	// With a prefix those names stay what they were.
	if err := plain.ValidateName("_INBOX/abc"); err != nil {
		t.Errorf("prefixed ValidateName(_INBOX/abc) = %v", err)
	}

	for _, s := range []string{"$JS.ACK.x", "_INBOX.abc.def", "_NATSMQTT5.x", "$queue.a"} {
		if !bare.Hidden(s) {
			t.Errorf("bare Hidden(%q) = false", s)
		}
		if plain.Hidden(s) {
			t.Errorf("prefixed Hidden(%q) = true", s)
		}
	}
	if bare.Hidden("sensors.temp") || bare.Hidden("x._INBOX") {
		t.Error("bare Hidden hides an ordinary subject")
	}
}

// A listed '$' level opens that level and no other, and NATS's own and the
// broker's levels can never be listed.
func TestBareCodecAllowedLevels(t *testing.T) {
	bare := Codec{Bare: true, Allow: []string{"$app"}}

	for _, n := range []string{"$app", "$app/x", "$app/x/y"} {
		assert.NoError(t, bare.ValidateName(n), n)
		assert.NoError(t, bare.ValidateFilter(n), n)
		assert.True(t, bare.AllowsDollar(n), n)
	}
	for _, f := range []string{"$app/#", "$share/g/$app/+", "$app/+/x"} {
		assert.NoError(t, bare.ValidateFilter(f), f)
		assert.True(t, bare.AllowsDollar(f), f)
	}
	for _, n := range []string{"$apple/x", "$other", "$JS/API", "$queue/x", "_INBOX/x", "_NATSMQTT5/x", "x/$app"} {
		assert.False(t, bare.AllowsDollar(n), n)
	}
	for _, n := range []string{"$apple/x", "$other", "$JS/API", "$queue/x", "_INBOX/x", "_NATSMQTT5/x"} {
		assert.Error(t, bare.ValidateName(n), n)
	}
	assert.Error(t, bare.ValidateFilter("$share/g/$other/#"))

	// A shared subscription on an ordinary filter is not a '$' topic.
	assert.NoError(t, bare.ValidateFilter("$share/g/sensors/#"))
	assert.False(t, bare.AllowsDollar("$share/g/sensors/#"))

	assert.False(t, bare.Hidden("$app.x"))
	assert.True(t, bare.Hidden("$apple.x"))
	assert.True(t, bare.Hidden("$JS.ACK.x"))

	// Without Bare the list does nothing: the prefix already confines every topic.
	assert.False(t, Codec{Allow: []string{"$app"}}.AllowsDollar("$app/x"))
}

func TestValidateAllowedLevel(t *testing.T) {
	for _, ok := range []string{"$app", "$data2", "$_x"} {
		assert.NoError(t, ValidateAllowedLevel(ok), ok)
	}
	for _, bad := range []string{"", "$", "app", "$app/x", "$app.x", "$app*", "$app#", "$a b", "$JS", "$KV", "$SYS", "$MQTT", "$G", "$retained", "$queue", "$ingest"} {
		assert.Error(t, ValidateAllowedLevel(bad), bad)
	}
}
