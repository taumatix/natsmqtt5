package topic

import "testing"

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
