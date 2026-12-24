package packet

import (
	"bufio"
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// FuzzRead checks that no byte sequence makes the decoder panic or read out of
// bounds, and that anything it does accept re-encodes and re-decodes to the
// same thing. A broker parses bytes from unauthenticated peers before it has
// decided whether to trust them, so the decoder is the first thing an attacker
// reaches.
func FuzzRead(f *testing.F) {
	seeds := []Packet{
		&Connect{ClientID: "c", CleanStart: true, KeepAlive: 10},
		&Connack{ReasonCode: Success},
		&Publish{Topic: "a/b", QoS: QoS1, PacketID: 1, Payload: []byte("x")},
		&Puback{Ack{PacketID: 1}},
		&Subscribe{PacketID: 1, Subscriptions: []Subscription{{Filter: "a/#", QoS: QoS2}}},
		&Suback{PacketID: 1, ReasonCodes: []ReasonCode{GrantedQoS2}},
		&Unsubscribe{PacketID: 1, Filters: []string{"a/#"}},
		&Unsuback{PacketID: 1, ReasonCodes: []ReasonCode{Success}},
		&Pingreq{}, &Pingresp{}, &Disconnect{}, &Auth{},
	}
	for _, p := range seeds {
		raw, err := Encode(p)
		require.NoError(f, err)
		f.Add(raw)
	}
	f.Add([]byte{})
	f.Add([]byte{0x00, 0x00})
	f.Add([]byte{0x10, 0xFF, 0xFF, 0xFF, 0xFF})

	f.Fuzz(func(t *testing.T, data []byte) {
		p, err := Read(bufio.NewReader(bytes.NewReader(data)), 0)
		if err != nil {
			return
		}
		raw, err := Encode(p)
		if err != nil {
			t.Fatalf("decoded a %s that will not re-encode: %v", p.Type(), err)
		}
		again, err := Read(bufio.NewReader(bytes.NewReader(raw)), 0)
		if err != nil {
			t.Fatalf("re-encoded %s will not decode: %v", p.Type(), err)
		}
		raw2, err := Encode(again)
		if err != nil {
			t.Fatalf("second encode of %s failed: %v", p.Type(), err)
		}
		if !bytes.Equal(raw, raw2) {
			t.Fatalf("%s does not round-trip stably:\nfirst  % X\nsecond % X", p.Type(), raw, raw2)
		}
	})
}

// FuzzReadLegacy is FuzzRead for MQTT 3.1 and 3.1.1: no byte sequence may
// panic the decoder, and what it accepts must encode and decode to the same
// bytes again. The seeds are the packets of the specifications' examples.
func FuzzReadLegacy(f *testing.F) {
	for _, raw := range [][]byte{
		{0x10, 0x0D, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0x02, 0x00, 0x0A, 0x00, 0x01, 'a'},
		{0x10, 0x0F, 0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, 0x02, 0x00, 0x0A, 0x00, 0x01, 'a'},
		{0x10, 0x1A, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0xCE, 0x00, 0x0A, 0x00, 0x01, 'a', 0x00, 0x01, 't', 0x00, 0x02, 'h', 'i', 0x00, 0x01, 'u', 0x00, 0x01, 'p'},
		{0x20, 0x02, 0x01, 0x00},
		{0x32, 0x09, 0x00, 0x03, 'a', '/', 'b', 0x00, 0x0A, 'h', 'i'},
		{0x40, 0x02, 0x00, 0x01}, {0x62, 0x02, 0x00, 0x01},
		{0x82, 0x0E, 0x00, 0x0A, 0x00, 0x03, 'a', '/', 'b', 0x01, 0x00, 0x03, 'c', '/', 'd', 0x02},
		{0x90, 0x05, 0x00, 0x0A, 0x00, 0x02, 0x80},
		{0xA2, 0x0C, 0x00, 0x0A, 0x00, 0x03, 'a', '/', 'b', 0x00, 0x03, 'c', '/', 'd'},
		{0xB0, 0x02, 0x00, 0x0A}, {0xC0, 0x00}, {0xD0, 0x00}, {0xE0, 0x00},
	} {
		f.Add(raw)
	}
	f.Add([]byte{0x10, 0xFF, 0xFF, 0xFF, 0xFF})

	f.Fuzz(func(t *testing.T, data []byte) {
		if first, err := ReadFirst(bufio.NewReader(bytes.NewReader(data)), 0, true); err == nil {
			if c, ok := first.(*Connect); ok && Version(c.ProtocolVersion).Legacy() {
				data = mustEncodeV(t, c, Version(c.ProtocolVersion))
			}
		}
		for _, v := range []Version{V31, V311} {
			p, err := ReadVersion(bufio.NewReader(bytes.NewReader(data)), 0, v)
			if err != nil {
				continue
			}
			raw, err := EncodeVersion(p, v)
			if err != nil {
				t.Fatalf("decoded a %s that will not re-encode under %s: %v", p.Type(), v, err)
			}
			again, err := ReadVersion(bufio.NewReader(bytes.NewReader(raw)), 0, v)
			if err != nil {
				t.Fatalf("re-encoded %s will not decode under %s: %v", p.Type(), v, err)
			}
			if raw2 := mustEncodeV(t, again, v); !bytes.Equal(raw, raw2) {
				t.Fatalf("%s does not round-trip stably under %s:\nfirst  % X\nsecond % X", p.Type(), v, raw, raw2)
			}
		}
	})
}

func mustEncodeV(t *testing.T, p Packet, v Version) []byte {
	t.Helper()
	raw, err := EncodeVersion(p, v)
	if err != nil {
		t.Fatalf("encoding %s under %s: %v", p.Type(), v, err)
	}
	return raw
}
