package packet

import (
	"bufio"
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func readLegacy(t *testing.T, v Version, raw []byte) (Packet, error) {
	t.Helper()
	return ReadVersion(bufio.NewReader(bytes.NewReader(raw)), 0, v)
}

func readFirst(t *testing.T, raw []byte, legacy bool) (Packet, error) {
	t.Helper()
	return ReadFirst(bufio.NewReader(bytes.NewReader(raw)), 0, legacy)
}

// The bytes below are written out from the specifications: MQTT 3.1.1 section
// 3.1 (Protocol Name 00 04 'M' 'Q' 'T' 'T', Level 4) and the IBM MQTT V3.1
// section 3.1 (00 06 'M' 'Q' 'I' 's' 'd' 'p', version 3, a 12-byte variable
// header), with the Remaining Length worked out by hand.
func TestLegacyConnectBytes(t *testing.T) {
	v311 := []byte{0x10, 0x0D, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0x02, 0x00, 0x0A, 0x00, 0x01, 'a'}
	v31 := []byte{0x10, 0x0F, 0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, 0x02, 0x00, 0x0A, 0x00, 0x01, 'a'}

	for name, tc := range map[string]struct {
		raw []byte
		v   Version
	}{"3.1.1": {v311, V311}, "3.1": {v31, V31}} {
		t.Run(name, func(t *testing.T) {
			p, err := readFirst(t, tc.raw, true)
			require.NoError(t, err)
			c := p.(*Connect)
			assert.Equal(t, byte(tc.v), c.ProtocolVersion)
			assert.Equal(t, "a", c.ClientID)
			assert.True(t, c.CleanStart)
			assert.Equal(t, uint16(10), c.KeepAlive)

			out, err := EncodeVersion(c, tc.v)
			require.NoError(t, err)
			assert.Equal(t, tc.raw, out)
		})
	}
}

// IBM MQTT V3.1 section 3.1 and MQTT 3.1.1 section 3.1.2.3 give the example
// flag byte with User Name, Password, Will QoS 1, Will Flag and Clean Session
// set: 11001110, 0xCE.
func TestLegacyConnectFlagsExample(t *testing.T) {
	raw := []byte{0x10, 0x1E,
		0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0xCE, 0x00, 0x0A,
		0x00, 0x01, 'a', // client id
		0x00, 0x01, 't', 0x00, 0x02, 'h', 'i', // will topic and message
		0x00, 0x01, 'u', // user name
		0x00, 0x01, 'p'} // password
	raw[1] = byte(len(raw) - 2)
	p, err := readFirst(t, raw, true)
	require.NoError(t, err)
	c := p.(*Connect)
	assert.Equal(t, QoS1, c.Will.QoS)
	assert.False(t, c.Will.Retain)
	assert.Equal(t, "t", c.Will.Topic)
	assert.Equal(t, []byte("hi"), c.Will.Payload)
	assert.Equal(t, "u", c.Username)
	assert.Equal(t, []byte("p"), c.Password)
	out, err := EncodeVersion(c, V311)
	require.NoError(t, err)
	assert.Equal(t, raw, out)
}

// [3.1.1:3.1.2-2]: a level the server does not support is refused with return
// code 1. A name and a level that do not belong together are such a case.
func TestLegacyConnectNameAndLevelMustAgree(t *testing.T) {
	for name, raw := range map[string][]byte{
		"MQIsdp level 4": {0x10, 0x0F, 0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x04, 0x02, 0x00, 0x0A, 0x00, 0x01, 'a'},
		"MQTT level 3":   {0x10, 0x0D, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x03, 0x02, 0x00, 0x0A, 0x00, 0x01, 'a'},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readFirst(t, raw, true)
			var ue *ErrUnsupportedProtocolVersion
			require.ErrorAs(t, err, &ue)
			assert.True(t, ue.Legacy)
		})
	}
	// Without the legacy switch the same bytes are an unsupported version, as
	// before, and not a legacy one.
	raw := []byte{0x10, 0x0D, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0x02, 0x00, 0x0A, 0x00, 0x01, 'a'}
	_, err := readFirst(t, raw, false)
	var ue *ErrUnsupportedProtocolVersion
	require.ErrorAs(t, err, &ue)
	assert.False(t, ue.Legacy)
}

// [3.1.1:3.1.4-1]: a CONNECT that does not conform is closed without a CONNACK;
// the decoder says so with a LegacyConnectError.
func TestLegacyConnectFaults(t *testing.T) {
	hdr := []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04}
	cases := map[string][]byte{
		"reserved flag [3.1.1:3.1.2-3]":               append(append([]byte{}, hdr...), 0x03, 0x00, 0x0A, 0x00, 0x01, 'a'),
		"will QoS without will flag [3.1.1:3.1.2-13]": append(append([]byte{}, hdr...), 0x0A, 0x00, 0x0A, 0x00, 0x01, 'a'),
		"will QoS 3 [3.1.1:3.1.2-14]":                 append(append([]byte{}, hdr...), 0x1E, 0x00, 0x0A, 0x00, 0x01, 'a', 0x00, 0x01, 't', 0x00, 0x00),
		"will retain without will [3.1.1:3.1.2-15]":   append(append([]byte{}, hdr...), 0x22, 0x00, 0x0A, 0x00, 0x01, 'a'),
		"password without user name [3.1.1:3.1.2-22]": append(append([]byte{}, hdr...), 0x42, 0x00, 0x0A, 0x00, 0x01, 'a', 0x00, 0x01, 'p'),
		"truncated":                        append(append([]byte{}, hdr...), 0x02, 0x00),
		"trailing bytes":                   append(append([]byte{}, hdr...), 0x02, 0x00, 0x0A, 0x00, 0x01, 'a', 0xFF),
		"NUL in client id [3.1.1:1.5.3-2]": append(append([]byte{}, hdr...), 0x02, 0x00, 0x0A, 0x00, 0x01, 0x00),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			raw := append([]byte{0x10, byte(len(body))}, body...)
			_, err := readFirst(t, raw, true)
			var le *LegacyConnectError
			require.ErrorAs(t, err, &le)
			assert.ErrorIs(t, err, ErrMalformed)
		})
	}
}

// IBM MQTT V3.1 section 3.1, User Name and Password: "Server implementations must allow for the
// possibility that the User Name flag is set, but the User Name string is missing" (the same for
// Password), "This is valid, and connections should be allowed to continue", because the Remaining
// Length takes precedence over the flags. MQTT 3.1.1 has no such allowance: a flag whose field is
// missing is a malformed CONNECT there [3.1.1:3.1.2-18], [3.1.1:3.1.2-19].
func TestLegacyConnectAcceptsFlaggedFieldsThatAreMissingOnlyIn31(t *testing.T) {
	v31 := []byte{0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03}
	v311 := []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04}
	id := []byte{0x00, 0x0A, 0x00, 0x01, 'a'}
	frame := func(hdr []byte, flags byte, tail ...byte) []byte {
		body := append(append(append([]byte{}, hdr...), flags), id...)
		body = append(body, tail...)
		return append([]byte{0x10, byte(len(body))}, body...)
	}

	t.Run("3.1 user name flag, no user name", func(t *testing.T) {
		p, err := readFirst(t, frame(v31, 0x82), true)
		require.NoError(t, err)
		c := p.(*Connect)
		assert.Equal(t, "a", c.ClientID)
		assert.Empty(t, c.Username)
		assert.Nil(t, c.Password)
	})
	t.Run("3.1 user name and password flags, neither present", func(t *testing.T) {
		p, err := readFirst(t, frame(v31, 0xC2), true)
		require.NoError(t, err)
		c := p.(*Connect)
		assert.Empty(t, c.Username)
		assert.Nil(t, c.Password)
	})
	t.Run("3.1 user name present, password flag, no password", func(t *testing.T) {
		p, err := readFirst(t, frame(v31, 0xC2, 0x00, 0x01, 'u'), true)
		require.NoError(t, err)
		c := p.(*Connect)
		assert.Equal(t, "u", c.Username)
		assert.Nil(t, c.Password)
	})
	t.Run("3.1 a present user name is still read", func(t *testing.T) {
		p, err := readFirst(t, frame(v31, 0x82, 0x00, 0x01, 'u'), true)
		require.NoError(t, err)
		assert.Equal(t, "u", p.(*Connect).Username)
	})
	t.Run("3.1 a will does not make the user name optional before it", func(t *testing.T) {
		_, err := readFirst(t, frame(v31, 0x86, 0x00, 0x01, 't'), true) // will topic, no will message
		var le *LegacyConnectError
		require.ErrorAs(t, err, &le)
	})
	t.Run("3.1 half a user name is still malformed", func(t *testing.T) {
		_, err := readFirst(t, frame(v31, 0x82, 0x00, 0x05, 'u'), true)
		var le *LegacyConnectError
		require.ErrorAs(t, err, &le)
	})
	for name, tc := range map[string][]byte{
		"3.1.1 user name flag, no user name": frame(v311, 0x82),
		"3.1.1 password flag, no password":   frame(v311, 0xC2, 0x00, 0x01, 'u'),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readFirst(t, tc, true)
			var le *LegacyConnectError
			require.ErrorAs(t, err, &le)
			assert.ErrorIs(t, err, ErrMalformed)
		})
	}
}

// CONNACK: MQTT 3.1.1 section 3.2.2 and Table 3.1; IBM MQTT V3.1 section 3.2.
func TestLegacyConnackBytes(t *testing.T) {
	cases := []struct {
		name string
		ack  *Connack
		v    Version
		raw  []byte
	}{
		{"accepted", &Connack{}, V311, []byte{0x20, 0x02, 0x00, 0x00}},
		{"session present [3.1.1:3.2.2-2]", &Connack{SessionPresent: true}, V311, []byte{0x20, 0x02, 0x01, 0x00}},
		{"3.1 has no session present bit", &Connack{SessionPresent: true}, V31, []byte{0x20, 0x02, 0x00, 0x00}},
		{"unacceptable protocol version", &Connack{ReasonCode: UnsupportedProtocolVersion}, V311, []byte{0x20, 0x02, 0x00, 0x01}},
		{"identifier rejected", &Connack{ReasonCode: ClientIdentifierNotValid}, V31, []byte{0x20, 0x02, 0x00, 0x02}},
		{"server unavailable", &Connack{ReasonCode: ServerUnavailable}, V311, []byte{0x20, 0x02, 0x00, 0x03}},
		{"bad user name or password", &Connack{ReasonCode: BadUserNameOrPassword}, V311, []byte{0x20, 0x02, 0x00, 0x04}},
		{"not authorized", &Connack{ReasonCode: NotAuthorized}, V311, []byte{0x20, 0x02, 0x00, 0x05}},
		{"quota exceeded has no v3 code", &Connack{ReasonCode: QuotaExceeded}, V311, []byte{0x20, 0x02, 0x00, 0x03}},
		{"refusal never has session present [3.1.1:3.2.2-4]", &Connack{SessionPresent: true, ReasonCode: NotAuthorized}, V311, []byte{0x20, 0x02, 0x00, 0x05}},
		{"properties are dropped", &Connack{Properties: &Properties{ReasonString: "x"}}, V311, []byte{0x20, 0x02, 0x00, 0x00}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, err := EncodeVersion(tc.ack, tc.v)
			require.NoError(t, err)
			assert.Equal(t, tc.raw, out)
		})
	}
}

// SUBSCRIBE and SUBACK examples: MQTT 3.1.1 Tables 3.5 and 3.6 ("a/b" at QoS 1,
// "c/d" at QoS 2; return codes 0, 2 and 0x80), Packet Identifier 10.
func TestLegacySubscribeSubackBytes(t *testing.T) {
	sub := []byte{0x82, 0x0E, 0x00, 0x0A, 0x00, 0x03, 'a', '/', 'b', 0x01, 0x00, 0x03, 'c', '/', 'd', 0x02}
	p, err := readLegacy(t, V311, sub)
	require.NoError(t, err)
	s := p.(*Subscribe)
	assert.Equal(t, uint16(10), s.PacketID)
	assert.Equal(t, []Subscription{{Filter: "a/b", QoS: QoS1}, {Filter: "c/d", QoS: QoS2}}, s.Subscriptions)
	out, err := EncodeVersion(s, V311)
	require.NoError(t, err)
	assert.Equal(t, sub, out)

	// [3.1.1:3.9.3-2]: only 0, 1, 2 and 0x80 are used.
	ack := &Suback{PacketID: 10, ReasonCodes: []ReasonCode{GrantedQoS0, GrantedQoS2, NotAuthorized}}
	out, err = EncodeVersion(ack, V311)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x90, 0x05, 0x00, 0x0A, 0x00, 0x02, 0x80}, out)
	back, err := readLegacy(t, V311, out)
	require.NoError(t, err)
	assert.Equal(t, []ReasonCode{0, 2, 0x80}, back.(*Suback).ReasonCodes)
}

func TestLegacySubscribeFaults(t *testing.T) {
	// Requested QoS byte with a reserved bit: malformed in 3.1.1 [3.1.1:3-8.3-4],
	// not used in 3.1.
	reserved := []byte{0x82, 0x08, 0x00, 0x01, 0x00, 0x03, 'a', '/', 'b', 0x04}
	_, err := readLegacy(t, V311, reserved)
	assert.ErrorIs(t, err, ErrMalformed)
	_, err = readLegacy(t, V31, reserved)
	assert.NoError(t, err)

	qos3 := []byte{0x82, 0x08, 0x00, 0x01, 0x00, 0x03, 'a', '/', 'b', 0x03}
	for _, v := range []Version{V31, V311} {
		_, err = readLegacy(t, v, qos3)
		assert.ErrorIs(t, err, ErrMalformed, "%s", v)
	}

	empty := []byte{0x82, 0x02, 0x00, 0x01}
	_, err = readLegacy(t, V311, empty) // [3.1.1:3.8.3-3]
	assert.ErrorIs(t, err, ErrProtocol)

	zeroID := []byte{0x82, 0x08, 0x00, 0x00, 0x00, 0x03, 'a', '/', 'b', 0x00}
	_, err = readLegacy(t, V311, zeroID) // [3.1.1:2.3.1-1]
	assert.ErrorIs(t, err, ErrProtocol)

	// [3.1.1:2.2.2-2]: flags 0000 instead of 0010 on SUBSCRIBE close the connection.
	badFlags := []byte{0x80, 0x08, 0x00, 0x01, 0x00, 0x03, 'a', '/', 'b', 0x00}
	_, err = readLegacy(t, V311, badFlags)
	assert.ErrorIs(t, err, ErrMalformed)
}

// MQTT 3.1.1 section 3.10 and 3.11, Table 3.7 shape: filters packed with no QoS
// byte; UNSUBACK is a bare identifier.
func TestLegacyUnsubscribeBytes(t *testing.T) {
	raw := []byte{0xA2, 0x0C, 0x00, 0x0A, 0x00, 0x03, 'a', '/', 'b', 0x00, 0x03, 'c', '/', 'd'}
	p, err := readLegacy(t, V311, raw)
	require.NoError(t, err)
	assert.Equal(t, []string{"a/b", "c/d"}, p.(*Unsubscribe).Filters)
	out, err := EncodeVersion(p, V311)
	require.NoError(t, err)
	assert.Equal(t, raw, out)

	out, err = EncodeVersion(&Unsuback{PacketID: 10, ReasonCodes: []ReasonCode{NoSubscriptionExisted}}, V311)
	require.NoError(t, err)
	assert.Equal(t, []byte{0xB0, 0x02, 0x00, 0x0A}, out)
}

// PUBLISH, the four acknowledgements, PINGREQ, PINGRESP and DISCONNECT: the
// fixed headers of MQTT 3.1.1 Table 2.2 and the bodies of sections 3.3 to 3.7
// and 3.12 to 3.14.
func TestLegacySmallPacketBytes(t *testing.T) {
	pub := []byte{0x32, 0x09, 0x00, 0x03, 'a', '/', 'b', 0x00, 0x0A, 'h', 'i'}
	p, err := readLegacy(t, V311, pub)
	require.NoError(t, err)
	pp := p.(*Publish)
	assert.Equal(t, QoS1, pp.QoS)
	assert.Equal(t, "a/b", pp.Topic)
	assert.Equal(t, uint16(10), pp.PacketID)
	assert.Equal(t, []byte("hi"), pp.Payload)
	out, err := EncodeVersion(pp, V311)
	require.NoError(t, err)
	assert.Equal(t, pub, out)

	// A v5 PUBLISH's properties do not reach a v3 subscriber.
	rich := &Publish{Topic: "a/b", QoS: QoS1, PacketID: 10, Payload: []byte("hi"),
		Properties: &Properties{ContentType: "text/plain", User: []UserProperty{{Key: "k", Value: "v"}}}}
	out, err = EncodeVersion(rich, V311)
	require.NoError(t, err)
	assert.Equal(t, pub, out)

	for _, tc := range []struct {
		pkt Packet
		raw []byte
	}{
		{&Puback{Ack{PacketID: 1, ReasonCode: NotAuthorized}}, []byte{0x40, 0x02, 0x00, 0x01}},
		{&Pubrec{Ack{PacketID: 1}}, []byte{0x50, 0x02, 0x00, 0x01}},
		{&Pubrel{Ack{PacketID: 1}}, []byte{0x62, 0x02, 0x00, 0x01}},
		{&Pubcomp{Ack{PacketID: 1, ReasonCode: PacketIdentifierNotFound}}, []byte{0x70, 0x02, 0x00, 0x01}},
		{&Pingreq{}, []byte{0xC0, 0x00}},
		{&Pingresp{}, []byte{0xD0, 0x00}},
		{&Disconnect{ReasonCode: ProtocolError}, []byte{0xE0, 0x00}},
	} {
		out, err := EncodeVersion(tc.pkt, V311)
		require.NoError(t, err, tc.pkt.Type().String())
		assert.Equal(t, tc.raw, out, tc.pkt.Type().String())
		back, err := readLegacy(t, V311, tc.raw)
		require.NoError(t, err, tc.pkt.Type().String())
		assert.Equal(t, tc.pkt.Type(), back.Type())
	}
}

func TestLegacyPublishFaults(t *testing.T) {
	for name, raw := range map[string][]byte{
		"QoS 3 [3.1.1:3.3.1-4]":                 {0x36, 0x05, 0x00, 0x01, 'a', 0x00, 0x01},
		"DUP at QoS 0 [3.1.1:3.3.1-2]":          {0x38, 0x03, 0x00, 0x01, 'a'},
		"empty topic [3.1.1:4.7.3-1]":           {0x30, 0x02, 0x00, 0x00},
		"packet id 0 [3.1.1:2.3.1-1]":           {0x32, 0x05, 0x00, 0x01, 'a', 0x00, 0x00},
		"truncated before the packet id":        {0x32, 0x03, 0x00, 0x01, 'a'},
		"NUL in the topic [3.1.1:1.5.3-2]":      {0x30, 0x03, 0x00, 0x01, 0x00},
		"PUBREL flags 0 [3.1.1:3.6.1-1]":        {0x60, 0x02, 0x00, 0x01},
		"AUTH does not exist in 3.1.1":          {0xF0, 0x00},
		"reserved type 0 (3.1.1 section 2.2.1)": {0x00, 0x00},
		"PINGREQ with a body":                   {0xC0, 0x01, 0x00},
		"DISCONNECT flags set [3.1.1:3.14.1-1]": {0xE1, 0x00},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readLegacy(t, V311, raw)
			require.Error(t, err)
			assert.True(t, err != nil && (isFault(err)), "%v", err)
		})
	}
	// 3.1 does not fix the flags of its acknowledgements.
	_, err := readLegacy(t, V31, []byte{0x60, 0x02, 0x00, 0x01})
	assert.NoError(t, err)
}

func isFault(err error) bool {
	return errors.Is(err, ErrMalformed) || errors.Is(err, ErrProtocol)
}

// An AUTH packet cannot be written to an MQTT 3 client.
func TestLegacyHasNoAuth(t *testing.T) {
	_, err := EncodeVersion(&Auth{}, V311)
	assert.Error(t, err)
}

func TestVersionStrings(t *testing.T) {
	assert.Equal(t, "3.1", V31.String())
	assert.Equal(t, "3.1.1", V311.String())
	assert.Equal(t, "5.0", V5.String())
	assert.True(t, V31.Legacy() && V311.Legacy() && !V5.Legacy())
}

func TestEncodedLenVersionMatchesEncode(t *testing.T) {
	p := &Publish{Topic: "a/b", QoS: QoS1, PacketID: 10, Payload: []byte("hi"), Properties: &Properties{ContentType: "x"}}
	for _, v := range []Version{V31, V311, V5} {
		raw, err := EncodeVersion(p, v)
		require.NoError(t, err)
		n, err := EncodedLenVersion(p, v)
		require.NoError(t, err)
		assert.Equal(t, len(raw), n, v.String())
	}
}

// The fuzzer found a CONNECT with the User Name flag set and a zero-length name
// followed by a password: it decodes, and must encode again, with the flag still
// set [3.1.1:3.1.2-22].
func TestLegacyEmptyUserNameWithAPasswordEncodesAgain(t *testing.T) {
	raw := []byte{0x10, 0x14, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0xC2, 0x00, 0x0A,
		0x00, 0x01, 'a', 0x00, 0x00, 0x00, 0x01, 'p'}
	raw[1] = byte(len(raw) - 2)
	p, err := readFirst(t, raw, true)
	require.NoError(t, err)
	assert.Equal(t, []byte("p"), p.(*Connect).Password)
	out, err := EncodeVersion(p, V311)
	require.NoError(t, err)
	assert.Equal(t, raw, out)
}
