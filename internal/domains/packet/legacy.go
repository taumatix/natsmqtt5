package packet

import "fmt"

// Version is the MQTT protocol version a connection speaks, as the CONNECT
// Protocol Level byte names it.
type Version byte

// The three versions the package can read and write. MQTT 3.1 is protocol
// name "MQIsdp" and level 3 (IBM MQTT V3.1 §3.1); MQTT 3.1.1 is name "MQTT"
// and level 4 (MQTT-3.1.1 §3.1.2.2).
const (
	V31  Version = 3
	V311 Version = 4
	V5   Version = ProtocolVersion5
)

// legacyProtocolName is the Protocol Name of MQTT 3.1 (IBM MQTT V3.1 §3.1).
const legacyProtocolName = "MQIsdp"

// Legacy reports whether v is MQTT 3.1 or 3.1.1, the two versions that have
// no properties and no reason codes.
func (v Version) Legacy() bool { return v == V31 || v == V311 }

func (v Version) String() string {
	switch v {
	case V31:
		return "3.1"
	case V311:
		return "3.1.1"
	case V5:
		return "5.0"
	}
	return fmt.Sprintf("Version(%d)", byte(v))
}

// LegacyConnectError wraps the error of a CONNECT that named MQTT 3.1 or 3.1.1
// and then did not parse. MQTT 3.1.1 asks the server to close such a connection
// without sending a CONNACK [3.1.1:3.1.4-1], so the broker tells this apart from
// the same fault in a v5 CONNECT, which is answered with 0x81 or 0x82.
type LegacyConnectError struct {
	Version Version
	Err     error
}

func (e *LegacyConnectError) Error() string {
	return "mqtt " + e.Version.String() + " CONNECT: " + e.Err.Error()
}
func (e *LegacyConnectError) Unwrap() error { return e.Err }

// legacyConnack maps the reason code the broker produced onto the Connect
// Return Code of MQTT 3.1.1 Table 3.1 (the same six values as 3.1 §3.2).
//
// Codes with no counterpart become 3 ("Server unavailable"), the closest
// "try again later" a v3 client understands; 5 ("not authorized") is kept for
// the ones that mean a policy said no.
func legacyConnack(code ReasonCode) byte {
	switch code {
	case Success:
		return 0
	case UnsupportedProtocolVersion:
		return 1
	case ClientIdentifierNotValid:
		return 2
	case BadUserNameOrPassword:
		return 4
	case NotAuthorized, Banned, BadAuthenticationMethod:
		return 5
	default:
		return 3
	}
}

// legacySuback maps a v5 SUBACK reason code onto the granted-QoS byte of
// MQTT 3.1.1 §3.9.3: 0, 1 and 2 stay, any failure is 0x80 [3.1.1:3.9.3-2].
func legacySuback(code ReasonCode) byte {
	if code <= GrantedQoS2 {
		return byte(code)
	}
	return 0x80
}

// decodeConnectLegacy reads the rest of a CONNECT whose Protocol Name and
// Level the caller has already read and matched to v (MQTT-3.1.1 §3.1, IBM
// MQTT V3.1 §3.1).
func decodeConnectLegacy(r *reader, v Version) (*Connect, error) {
	flags, err := r.byte()
	if err != nil {
		return nil, err
	}
	if flags&0x01 != 0 {
		return nil, malformed("CONNECT reserved flag is set [3.1.1:3.1.2-3]")
	}
	var (
		cleanSession = flags&0x02 != 0
		willFlag     = flags&0x04 != 0
		willQoS      = QoS(flags >> 3 & 0x03)
		willRetain   = flags&0x20 != 0
		hasPassword  = flags&0x40 != 0
		hasUsername  = flags&0x80 != 0
	)
	if !willFlag {
		if willQoS != 0 {
			return nil, malformed("Will QoS is %d with Will Flag 0 [3.1.1:3.1.2-13]", willQoS)
		}
		if willRetain {
			return nil, malformed("Will Retain is set with Will Flag 0 [3.1.1:3.1.2-15]")
		}
	} else if !willQoS.Valid() {
		return nil, malformed("Will QoS is 3 [3.1.1:3.1.2-14]")
	}
	if hasPassword && !hasUsername {
		return nil, malformed("Password Flag set with User Name Flag 0 [3.1.1:3.1.2-22]")
	}
	keepAlive, err := r.uint16()
	if err != nil {
		return nil, err
	}
	c := &Connect{
		CleanStart:      cleanSession,
		KeepAlive:       keepAlive,
		Properties:      &Properties{},
		ProtocolVersion: byte(v),
	}
	if c.ClientID, err = r.string(); err != nil {
		return nil, err
	}
	if willFlag {
		will := &Will{QoS: willQoS, Retain: willRetain, Properties: &Properties{}}
		if will.Topic, err = r.string(); err != nil {
			return nil, err
		}
		payload, err := r.binary()
		if err != nil {
			return nil, err
		}
		will.Payload = append([]byte(nil), payload...)
		c.Will = will
	}
	// IBM MQTT V3.1 section 3.1: the Remaining Length takes precedence over the User Name and
	// Password flags, so a flagged field that is not there is valid and the connection continues.
	// MQTT 3.1.1 drops that allowance, and a flag whose field is missing is malformed.
	if hasUsername && !(v == V31 && r.empty()) {
		if c.Username, err = r.string(); err != nil {
			return nil, err
		}
	}
	if hasPassword && !(v == V31 && r.empty()) {
		password, err := r.binary()
		if err != nil {
			return nil, err
		}
		c.Password = append([]byte(nil), password...)
	}
	if !r.empty() {
		return nil, malformed("CONNECT has %d trailing bytes", r.remaining())
	}
	return c, nil
}

// decodeLegacy decodes the body of any packet under MQTT 3.1 or 3.1.1. The
// structs are the v5 ones with their properties empty and reason codes at the
// value the v3 packet implies, so the rest of the program handles them alike.
func decodeLegacy(t Type, flags byte, body []byte, v Version) (Packet, error) {
	r := &reader{buf: body}
	switch t {
	case CONNECT:
		name, err := r.string()
		if err != nil {
			return nil, err
		}
		level, err := r.byte()
		if err != nil {
			return nil, err
		}
		if want := legacyName(Version(level)); want != name || !Version(level).Legacy() {
			return nil, &ErrUnsupportedProtocolVersion{Version: level, Name: name, Legacy: true}
		}
		return decodeConnectLegacy(r, Version(level))
	case CONNACK:
		ackFlags, err := r.byte()
		if err != nil {
			return nil, err
		}
		code, err := r.byte()
		if err != nil {
			return nil, err
		}
		if !r.empty() {
			return nil, malformed("CONNACK has %d trailing bytes", r.remaining())
		}
		ack := &Connack{Properties: &Properties{}, ReasonCode: legacyConnackReason(code)}
		if v == V311 {
			if ackFlags&0xFE != 0 {
				return nil, malformed("CONNACK reserved acknowledge flags are set [3.1.1:3.2.2-1]")
			}
			ack.SessionPresent = ackFlags&0x01 != 0
		}
		return ack, nil
	case PUBLISH:
		return decodePublishLegacy(flags, r)
	case PUBACK, PUBREC, PUBREL, PUBCOMP:
		id, err := r.uint16()
		if err != nil {
			return nil, err
		}
		if id == 0 {
			return nil, protocolError("%s has Packet Identifier 0 [3.1.1:2.3.1-1]", t)
		}
		if !r.empty() {
			return nil, malformed("%s has %d trailing bytes", t, r.remaining())
		}
		a := Ack{PacketID: id, Properties: &Properties{}}
		switch t {
		case PUBACK:
			return &Puback{a}, nil
		case PUBREC:
			return &Pubrec{a}, nil
		case PUBREL:
			return &Pubrel{a}, nil
		default:
			return &Pubcomp{a}, nil
		}
	case SUBSCRIBE:
		return decodeSubscribeLegacy(r, v)
	case SUBACK:
		id, err := r.uint16()
		if err != nil {
			return nil, err
		}
		s := &Suback{PacketID: id, Properties: &Properties{}}
		for !r.empty() {
			b, _ := r.byte()
			if b > 2 && b != 0x80 {
				return nil, malformed("SUBACK return code 0x%02X is not 0, 1, 2 or 0x80 [3.1.1:3.9.3-2]", b)
			}
			s.ReasonCodes = append(s.ReasonCodes, ReasonCode(b))
		}
		if len(s.ReasonCodes) == 0 {
			return nil, malformed("SUBACK carries no return codes")
		}
		return s, nil
	case UNSUBSCRIBE:
		u := &Unsubscribe{Properties: &Properties{}}
		var err error
		if u.PacketID, err = r.uint16(); err != nil {
			return nil, err
		}
		if u.PacketID == 0 {
			return nil, protocolError("UNSUBSCRIBE has Packet Identifier 0 [3.1.1:2.3.1-1]")
		}
		for !r.empty() {
			f, err := r.string()
			if err != nil {
				return nil, err
			}
			u.Filters = append(u.Filters, f)
		}
		if len(u.Filters) == 0 {
			return nil, protocolError("UNSUBSCRIBE has no Topic Filters [3.1.1:3.10.3-2]")
		}
		return u, nil
	case UNSUBACK:
		id, err := r.uint16()
		if err != nil {
			return nil, err
		}
		if !r.empty() {
			return nil, malformed("UNSUBACK has %d trailing bytes", r.remaining())
		}
		return &Unsuback{PacketID: id, Properties: &Properties{}, ReasonCodes: []ReasonCode{Success}}, nil
	case PINGREQ, PINGRESP, DISCONNECT:
		if !r.empty() {
			return nil, malformed("%s has a %d-byte body, must be empty", t, r.remaining())
		}
		switch t {
		case PINGREQ:
			return &Pingreq{}, nil
		case PINGRESP:
			return &Pingresp{}, nil
		}
		return &Disconnect{Properties: &Properties{}}, nil
	default:
		// Type 15 is AUTH in MQTT 5 and reserved before it (3.1.1 section 2.2.1).
		return nil, malformed("control packet type %d does not exist in MQTT %s", byte(t), v)
	}
}

// legacyName is the Protocol Name a CONNECT of version v carries.
func legacyName(v Version) string {
	if v == V31 {
		return legacyProtocolName
	}
	return protocolName
}

// legacyConnackReason is the v5 reason code a v3 Connect Return Code stands
// for, so a client built on this package can read a refusal.
func legacyConnackReason(code byte) ReasonCode {
	switch code {
	case 0:
		return Success
	case 1:
		return UnsupportedProtocolVersion
	case 2:
		return ClientIdentifierNotValid
	case 3:
		return ServerUnavailable
	case 4:
		return BadUserNameOrPassword
	case 5:
		return NotAuthorized
	}
	return UnspecifiedError
}

func decodePublishLegacy(flags byte, r *reader) (*Publish, error) {
	p := &Publish{
		Dup:    flags&0x08 != 0,
		QoS:    QoS(flags >> 1 & 0x03),
		Retain: flags&0x01 != 0,
	}
	if !p.QoS.Valid() {
		return nil, malformed("PUBLISH has both QoS bits set [3.1.1:3.3.1-4]")
	}
	if p.QoS == QoS0 && p.Dup {
		return nil, malformed("PUBLISH has DUP set at QoS 0 [3.1.1:3.3.1-2]")
	}
	var err error
	if p.Topic, err = r.string(); err != nil {
		return nil, err
	}
	if p.Topic == "" {
		return nil, protocolError("PUBLISH has a zero-length Topic Name [3.1.1:4.7.3-1]")
	}
	if p.QoS > QoS0 {
		if p.PacketID, err = r.uint16(); err != nil {
			return nil, err
		}
		if p.PacketID == 0 {
			return nil, protocolError("PUBLISH at %s has Packet Identifier 0 [3.1.1:2.3.1-1]", p.QoS)
		}
	}
	p.Properties = &Properties{}
	p.Payload = append([]byte(nil), r.buf[r.pos:]...)
	r.pos = len(r.buf)
	return p, nil
}

func decodeSubscribeLegacy(r *reader, v Version) (*Subscribe, error) {
	s := &Subscribe{Properties: &Properties{}}
	var err error
	if s.PacketID, err = r.uint16(); err != nil {
		return nil, err
	}
	if s.PacketID == 0 {
		return nil, protocolError("SUBSCRIBE has Packet Identifier 0 [3.1.1:2.3.1-1]")
	}
	for !r.empty() {
		filter, err := r.string()
		if err != nil {
			return nil, err
		}
		qos, err := r.byte()
		if err != nil {
			return nil, err
		}
		// 3.1.1 makes the upper six bits reserved and zero [3.1.1:3-8.3-4]; 3.1
		// says only that they are not used.
		if v == V311 && qos&0xFC != 0 {
			return nil, malformed("requested QoS byte 0x%02X has reserved bits set [3.1.1:3-8.3-4]", qos)
		}
		sub := Subscription{Filter: filter, QoS: QoS(qos & 0x03)}
		if !sub.QoS.Valid() {
			return nil, malformed("requested QoS is 3 [3.1.1:3-8.3-4]")
		}
		s.Subscriptions = append(s.Subscriptions, sub)
	}
	if len(s.Subscriptions) == 0 {
		return nil, protocolError("SUBSCRIBE has no Topic Filters [3.1.1:3.8.3-3]")
	}
	return s, nil
}

// encodeLegacy serialises p as MQTT 3.1 or 3.1.1 would carry it. What v3 has
// no field for is left out: properties, reason codes on acknowledgements, and
// the subscription options other than the maximum QoS.
func encodeLegacy(p Packet, v Version) (flags byte, body []byte, err error) {
	var w writer
	switch p := p.(type) {
	case *Connect:
		if err := checkStringLen("Client Identifier", p.ClientID); err != nil {
			return 0, nil, err
		}
		var cf byte
		if p.CleanStart {
			cf |= 0x02
		}
		if p.Will != nil {
			if !p.Will.QoS.Valid() {
				return 0, nil, malformed("Will QoS is %d [3.1.1:3.1.2-14]", p.Will.QoS)
			}
			cf |= 0x04 | byte(p.Will.QoS)<<3
			if p.Will.Retain {
				cf |= 0x20
			}
		}
		// A password needs the User Name flag [3.1.1:3.1.2-22], so one with no user name
		// goes out with an empty one, which is a valid string.
		hasUser := p.Username != "" || p.Password != nil
		if hasUser {
			cf |= 0x80
		}
		if p.Password != nil {
			cf |= 0x40
		}
		w.string(legacyName(v))
		w.byte(byte(v))
		w.byte(cf)
		w.uint16(p.KeepAlive)
		w.string(p.ClientID)
		if p.Will != nil {
			if err := checkStringLen("Will Topic", p.Will.Topic); err != nil {
				return 0, nil, err
			}
			if err := checkBinaryLen("Will Payload", p.Will.Payload); err != nil {
				return 0, nil, err
			}
			w.string(p.Will.Topic)
			w.binary(p.Will.Payload)
		}
		if hasUser {
			if err := checkStringLen("User Name", p.Username); err != nil {
				return 0, nil, err
			}
			w.string(p.Username)
		}
		if p.Password != nil {
			if err := checkBinaryLen("Password", p.Password); err != nil {
				return 0, nil, err
			}
			w.binary(p.Password)
		}
		return 0, w.buf, nil
	case *Connack:
		// 3.1 has no Session Present bit; its first byte is reserved.
		var ackFlags byte
		if v == V311 && p.SessionPresent && !p.ReasonCode.IsError() {
			ackFlags = 1
		}
		w.byte(ackFlags)
		w.byte(legacyConnack(p.ReasonCode))
		return 0, w.buf, nil
	case *Publish:
		if !p.QoS.Valid() {
			return 0, nil, malformed("PUBLISH QoS is %d [3.1.1:3.3.1-4]", byte(p.QoS))
		}
		if err := checkStringLen("Topic Name", p.Topic); err != nil {
			return 0, nil, err
		}
		if p.Dup && p.QoS != QoS0 {
			flags |= 0x08
		}
		flags |= byte(p.QoS) << 1
		if p.Retain {
			flags |= 0x01
		}
		w.string(p.Topic)
		if p.QoS > QoS0 {
			w.uint16(p.PacketID)
		}
		w.bytes(p.Payload)
		return flags, w.buf, nil
	case *Puback:
		w.uint16(p.PacketID)
		return reservedFlags[PUBACK], w.buf, nil
	case *Pubrec:
		w.uint16(p.PacketID)
		return reservedFlags[PUBREC], w.buf, nil
	case *Pubrel:
		w.uint16(p.PacketID)
		return reservedFlags[PUBREL], w.buf, nil
	case *Pubcomp:
		w.uint16(p.PacketID)
		return reservedFlags[PUBCOMP], w.buf, nil
	case *Subscribe:
		if len(p.Subscriptions) == 0 {
			return 0, nil, protocolError("SUBSCRIBE has no Topic Filters [3.1.1:3.8.3-3]")
		}
		w.uint16(p.PacketID)
		for _, s := range p.Subscriptions {
			if err := checkStringLen("Topic Filter", s.Filter); err != nil {
				return 0, nil, err
			}
			if !s.QoS.Valid() {
				return 0, nil, protocolError("subscription to %q has QoS %d", s.Filter, byte(s.QoS))
			}
			w.string(s.Filter)
			w.byte(byte(s.QoS))
		}
		return reservedFlags[SUBSCRIBE], w.buf, nil
	case *Suback:
		if len(p.ReasonCodes) == 0 {
			return 0, nil, protocolError("SUBACK carries no return codes")
		}
		w.uint16(p.PacketID)
		for _, c := range p.ReasonCodes {
			w.byte(legacySuback(c))
		}
		return 0, w.buf, nil
	case *Unsubscribe:
		if len(p.Filters) == 0 {
			return 0, nil, protocolError("UNSUBSCRIBE has no Topic Filters [3.1.1:3.10.3-2]")
		}
		w.uint16(p.PacketID)
		for _, f := range p.Filters {
			if err := checkStringLen("Topic Filter", f); err != nil {
				return 0, nil, err
			}
			w.string(f)
		}
		return reservedFlags[UNSUBSCRIBE], w.buf, nil
	case *Unsuback:
		w.uint16(p.PacketID)
		return 0, w.buf, nil
	case *Pingreq, *Pingresp, *Disconnect:
		return 0, nil, nil
	}
	return 0, nil, malformed("%s does not exist in MQTT %s", p.Type(), v)
}
