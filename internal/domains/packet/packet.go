// Package packet implements the MQTT version 5.0 wire format as specified by
// the OASIS Standard of 07 March 2019.
//
//	https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html
//
// Section numbers in the comments and tests refer to that document. Normative
// statement labels such as [MQTT-3.3.1-4] are quoted verbatim from it, so a
// reader can check any rule this package claims to enforce.
//
// MQTT 3.1 and 3.1.1 are read and written too (legacy.go): ReadFirst, ReadVersion and
// EncodeVersion take a Version, and the packets decode into the same structs with
// their properties empty. Statements of the 3.1.1 specification are cited in the
// form [3.1.1:3.1.2-24].
//
// The package is transport-agnostic: Read decodes one packet from a reader and
// Write encodes one to a writer. It has no dependencies outside the standard
// library, and holds no connection or session state.
package packet

import (
	"bufio"
	"io"
)

// Packet is a decoded MQTT Control Packet. The interface is closed — every
// implementation lives in this package — so that adding a packet type or a
// field cannot break code that switches over it.
type Packet interface {
	// Type reports the control packet type.
	Type() Type
	// encode returns the low nibble of the fixed header and the packet body
	// (variable header plus payload).
	encode() (flags byte, body []byte, err error)
}

// Read decodes one MQTT Control Packet.
//
// maxPacketSize bounds the total packet size in bytes, as advertised by the
// Maximum Packet Size property (MQTT-5.0 §3.1.2.11.4); pass 0 for no limit.
// A packet that would exceed it returns ErrPacketTooLarge without the body
// being buffered, so a hostile length prefix cannot exhaust memory.
//
// The returned error wraps ErrMalformed, ErrProtocol or ErrPacketTooLarge for
// protocol faults; io.EOF and other I/O errors pass through unwrapped.
func Read(r *bufio.Reader, maxPacketSize uint32) (Packet, error) {
	return readPacket(r, maxPacketSize, V5, false)
}

// ReadVersion is Read for a connection that has settled on version v. A
// CONNECT is not read this way: it comes first and names the version itself, see
// ReadFirst.
//
// Under MQTT 3.1 or 3.1.1 the packets are the v3 wire shapes (no properties,
// no reason codes), decoded into the same structs with the missing fields
// empty or at the value the v3 packet implies. Under 3.1 the fixed-header flags
// the specification calls unused are not checked.
func ReadVersion(r *bufio.Reader, maxPacketSize uint32, v Version) (Packet, error) {
	return readPacket(r, maxPacketSize, v, false)
}

// ReadFirst reads the first packet of a connection. With legacy set, a CONNECT
// naming MQTT 3.1 ("MQIsdp", level 3) or MQTT 3.1.1 ("MQTT", level 4) is
// decoded and its ProtocolVersion says which; without it, only MQTT 5 is, and
// the others fail with ErrUnsupportedProtocolVersion, as Read does.
func ReadFirst(r *bufio.Reader, maxPacketSize uint32, legacy bool) (Packet, error) {
	return readPacket(r, maxPacketSize, V5, legacy)
}

func readPacket(r *bufio.Reader, maxPacketSize uint32, v Version, legacyConnect bool) (Packet, error) {
	first, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	t := Type(first >> 4)
	flags := first & 0x0F

	if t == 0 {
		return nil, malformed("control packet type 0 is reserved")
	}
	if t != PUBLISH && flags != reservedFlags[t] && v != V31 {
		return nil, malformed("%s has fixed header flags 0x%X, must be 0x%X [MQTT-2.1.3-1]",
			t, flags, reservedFlags[t])
	}

	remaining, headerLen, err := readRemainingLength(r)
	if err != nil {
		return nil, err
	}
	if maxPacketSize > 0 && int64(1+headerLen+remaining) > int64(maxPacketSize) {
		return nil, ErrPacketTooLarge
	}

	body := make([]byte, remaining)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if v.Legacy() {
		return decodeLegacy(t, flags, body, v)
	}
	if t == CONNECT && legacyConnect {
		return decodeConnectAny(&reader{buf: body})
	}
	return decode(t, flags, body)
}

// readRemainingLength decodes the fixed header's Remaining Length field,
// returning the value and the number of bytes it occupied (MQTT-5.0 §2.1.4).
func readRemainingLength(r *bufio.Reader) (value, width int, err error) {
	multiplier := 0
	for i := 0; i < 4; i++ {
		b, err := r.ReadByte()
		if err != nil {
			if err == io.EOF {
				return 0, 0, io.ErrUnexpectedEOF
			}
			return 0, 0, err
		}
		value += int(b&0x7F) << multiplier
		if b&0x80 == 0 {
			if i > 0 && b == 0 {
				return 0, 0, malformed("non-minimal Remaining Length encoding")
			}
			return value, i + 1, nil
		}
		multiplier += 7
	}
	return 0, 0, malformed("Remaining Length longer than 4 bytes")
}

func decode(t Type, flags byte, body []byte) (Packet, error) {
	r := &reader{buf: body}
	switch t {
	case CONNECT:
		return decodeConnect(r)
	case CONNACK:
		return decodeConnack(r)
	case PUBLISH:
		return decodePublish(flags, r)
	case PUBACK, PUBREC, PUBREL, PUBCOMP:
		return decodeAck(t, r)
	case SUBSCRIBE:
		return decodeSubscribe(r)
	case SUBACK:
		return decodeSuback(r)
	case UNSUBSCRIBE:
		return decodeUnsubscribe(r)
	case UNSUBACK:
		return decodeUnsuback(r)
	case PINGREQ:
		if r.remaining() != 0 {
			return nil, malformed("PINGREQ has a %d-byte body, must be empty", r.remaining())
		}
		return &Pingreq{}, nil
	case PINGRESP:
		if r.remaining() != 0 {
			return nil, malformed("PINGRESP has a %d-byte body, must be empty", r.remaining())
		}
		return &Pingresp{}, nil
	case DISCONNECT:
		return decodeDisconnect(r)
	case AUTH:
		return decodeAuth(r)
	default:
		return nil, malformed("unknown control packet type %d", byte(t))
	}
}

// Encode serialises a packet, fixed header included.
func Encode(p Packet) ([]byte, error) {
	return EncodeVersion(p, V5)
}

// EncodeVersion serialises a packet as version v carries it. For MQTT 3.1 and
// 3.1.1 that leaves out what those versions have no field for: properties,
// the reason code of an acknowledgement, the subscription options past the
// maximum QoS. A Connack's reason code becomes the Connect Return Code
// (0 to 5), and a Suback's failures become 0x80. A v5-only packet (AUTH) is an
// error.
func EncodeVersion(p Packet, v Version) ([]byte, error) {
	flags, body, err := encodeFor(p, v)
	if err != nil {
		return nil, err
	}
	if len(body) > MaxVarByteInt {
		return nil, malformed("%s body is %d bytes, exceeds the %d-byte Remaining Length limit",
			p.Type(), len(body), MaxVarByteInt)
	}
	out := make([]byte, 0, 5+len(body))
	out = append(out, byte(p.Type())<<4|flags)
	out = appendVarByteInt(out, len(body))
	return append(out, body...), nil
}

func encodeFor(p Packet, v Version) (byte, []byte, error) {
	if v.Legacy() {
		return encodeLegacy(p, v)
	}
	return p.encode()
}

// Write encodes a packet and writes it to w in a single call, so that a packet
// is never interleaved with another writer's bytes at the transport layer.
func Write(w io.Writer, p Packet) error {
	b, err := Encode(p)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

// EncodedLen reports the total wire size of p in bytes, without allocating a
// second copy of the body. It is what Maximum Packet Size is measured against
// (MQTT-5.0 §2.1.4).
func EncodedLen(p Packet) (int, error) {
	return EncodedLenVersion(p, V5)
}

// EncodedLenVersion is EncodedLen for version v.
func EncodedLenVersion(p Packet, v Version) (int, error) {
	_, body, err := encodeFor(p, v)
	if err != nil {
		return 0, err
	}
	return 1 + varByteIntLen(len(body)) + len(body), nil
}
