package broker_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// MQTT 3.1 and 3.1.1 over a real TCP socket, driven by bytes written out from
// the specifications and judged against bytes written out from them: MQTT
// Version 3.1.1, OASIS Standard, 29 October 2014
// (https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html) and the
// IBM MQTT V3.1 Protocol Specification
// (https://public.dhe.ibm.com/software/dw/webservices/ws-mqtt/mqtt-v3r1.html),
// both read on 2026-12-24.
//
// Statements of the 3.1.1 specification are cited as [3.1.1:3.1.2-24] and in a
// test name as V311_3_1_2_24, not as [MQTT-3.1.2-24]: that form is MQTT 5's, whose
// statement with the same number says something else, and conformance/mqtt5-statements.tsv
// is checked against it.

// frame builds one control packet: a fixed header with the Remaining Length
// worked out, then the parts.
func frame(first byte, parts ...[]byte) []byte {
	var body []byte
	for _, p := range parts {
		body = append(body, p...)
	}
	out := []byte{first}
	n := len(body)
	for {
		b := byte(n % 128)
		n /= 128
		if n > 0 {
			b |= 0x80
		}
		out = append(out, b)
		if n == 0 {
			break
		}
	}
	return append(out, body...)
}

// utf is a length-prefixed UTF-8 string (3.1.1 §1.5.3).
func utf(s string) []byte { return append([]byte{byte(len(s) >> 8), byte(len(s))}, s...) }

// v311Connect is a CONNECT of MQTT 3.1.1 (3.1.1 §3.1): the Protocol Name "MQTT",
// Level 4, then the flags, a Keep Alive of 60 s and the payload parts.
func v311Connect(flags byte, parts ...[]byte) []byte {
	return frame(0x10, []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, flags, 0x00, 0x3C}, join(parts...))
}

// v31Connect is a CONNECT of MQTT 3.1 (IBM V3.1 §3.1): "MQIsdp", version 3.
func v31Connect(flags byte, parts ...[]byte) []byte {
	return frame(0x10, []byte{0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, flags, 0x00, 0x3C}, join(parts...))
}

func join(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

const (
	cleanSession = 0x02
	willFlag     = 0x04
	willQoS1     = 0x08
	willRetain   = 0x20
	passwordFlag = 0x40
	userNameFlag = 0x80
)

var (
	connackAccepted       = []byte{0x20, 0x02, 0x00, 0x00}
	connackSessionPresent = []byte{0x20, 0x02, 0x01, 0x00}
	v3Disconnect          = []byte{0xE0, 0x00}
)

// v3Client is a socket and the bytes read from it.
type v3Client struct {
	t  *testing.T
	nc net.Conn
	r  *bufio.Reader
}

func dialV3(t *testing.T, addr string) *v3Client {
	t.Helper()
	nc, err := net.DialTimeout("tcp", addr, 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = nc.Close() })
	return &v3Client{t: t, nc: nc, r: bufio.NewReader(nc)}
}

// connectV3 sends a CONNECT and requires the CONNACK of an accepted one,
// returning it so a test can look at Session Present.
func connectV3(t *testing.T, addr string, connect []byte) (*v3Client, []byte) {
	t.Helper()
	c := dialV3(t, addr)
	c.send(connect)
	ack := c.frame()
	require.Equal(t, byte(0x20), ack[0], "a CONNACK")
	require.Equal(t, byte(0), ack[3], "accepted")
	return c, ack
}

func (c *v3Client) send(parts ...[]byte) {
	c.t.Helper()
	require.NoError(c.t, c.nc.SetWriteDeadline(time.Now().Add(5*time.Second)))
	_, err := c.nc.Write(join(parts...))
	require.NoError(c.t, err)
}

// frameWithin reads one whole control packet, fixed header included.
func (c *v3Client) frameWithin(d time.Duration) ([]byte, error) {
	if err := c.nc.SetReadDeadline(time.Now().Add(d)); err != nil {
		return nil, err
	}
	first, err := c.r.ReadByte()
	if err != nil {
		return nil, err
	}
	out := []byte{first}
	n, mult := 0, 1
	for {
		b, err := c.r.ReadByte()
		if err != nil {
			return nil, err
		}
		out = append(out, b)
		n += int(b&0x7F) * mult
		mult *= 128
		if b&0x80 == 0 {
			break
		}
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(c.r, body); err != nil {
		return nil, err
	}
	return append(out, body...), nil
}

func (c *v3Client) frame() []byte {
	c.t.Helper()
	f, err := c.frameWithin(5 * time.Second)
	require.NoError(c.t, err, "a packet from the broker")
	return f
}

func (c *v3Client) expect(want ...byte) {
	c.t.Helper()
	assert.Equal(c.t, want, c.frame())
}

// expectClosed requires the broker to close the connection having sent nothing
// more: MQTT 3 has no server DISCONNECT, so a broker ending a connection says so
// by closing it.
func (c *v3Client) expectClosed() {
	c.t.Helper()
	f, err := c.frameWithin(5 * time.Second)
	require.Error(c.t, err, "the broker should close the connection, but sent % X", f)
	var ne net.Error
	require.False(c.t, errors.As(err, &ne) && ne.Timeout(), "the broker did not close the connection: %v", err)
	assert.Empty(c.t, f)
}

func (c *v3Client) expectSilence(d time.Duration) {
	c.t.Helper()
	f, err := c.frameWithin(d)
	var ne net.Error
	require.True(c.t, errors.As(err, &ne) && ne.Timeout(), "expected nothing for %v, got % X (%v)", d, f, err)
}

// subscribeV3 sends a SUBSCRIBE of one filter at qos with the Packet Identifier
// id (3.1.1 §3.8) and returns the SUBACK payload's return code.
func (c *v3Client) subscribe(id uint16, filter string, qos byte) byte {
	c.t.Helper()
	c.send(frame(0x82, []byte{byte(id >> 8), byte(id)}, utf(filter), []byte{qos}))
	ack := c.frame()
	require.Equal(c.t, []byte{0x90, 0x03, byte(id >> 8), byte(id)}, ack[:4], "a SUBACK for the SUBSCRIBE's identifier [3.1.1:3.8.4-2]")
	return ack[4]
}

func v3Publish(first byte, topic string, id uint16, payload string) []byte {
	var idb []byte
	if first&0x06 != 0 {
		idb = []byte{byte(id >> 8), byte(id)}
	}
	return frame(first, utf(topic), idb, []byte(payload))
}

// A CONNECT of MQTT 3.1.1 is answered with the four bytes of 3.1.1 §3.2: type 2,
// Remaining Length 2, Session Present 0, return code 0 [3.1.1:3.1.4-4], [3.1.1:3.2.2-1].
func TestV311_3_1_4_4_AConnectIsAnsweredByAConnack(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	c := dialV3(t, addr)
	c.send(v311Connect(cleanSession, utf("v311-a")))
	c.expect(connackAccepted...)
	c.send(v3Disconnect)
	c.expectClosed()
}

// 3.1 §3.1: protocol name "MQIsdp" and version 3. Its CONNACK has no Session
// Present bit, the byte is reserved (§3.2).
func TestV31_ConnectAndConnack(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	c := dialV3(t, addr)
	c.send(v31Connect(cleanSession, utf("v31-a")))
	c.expect(connackAccepted...)
	c.send([]byte{0xC0, 0x00})
	c.expect(0xD0, 0x00)
}

// [3.1.1:3.2.2-1] to [3.1.1:3.2.2-3]: Session Present is 0 for Clean Session 1 and for
// a first connection with Clean Session 0, and 1 when a session is found. 3.1
// never sets it.
func TestV311_3_2_2_SessionPresent(t *testing.T) {
	addr := startBroker(t, startNATS(t))

	c, ack := connectV3(t, addr, v311Connect(0, utf("v311-sp")))
	assert.Equal(t, connackAccepted, ack, "no stored session [3.1.1:3.2.2-3]")
	c.send(v3Disconnect)
	c.expectClosed()

	c, ack = connectV3(t, addr, v311Connect(0, utf("v311-sp")))
	assert.Equal(t, connackSessionPresent, ack, "the session is found [3.1.1:3.2.2-2]")
	c.send(v3Disconnect)
	c.expectClosed()

	c, ack = connectV3(t, addr, v311Connect(cleanSession, utf("v311-sp")))
	assert.Equal(t, connackAccepted, ack, "Clean Session 1 discards it [3.1.1:3.2.2-1]")
	c.send(v3Disconnect)
	c.expectClosed()

	// 3.1: the first byte is reserved.
	_, ack = connectV3(t, addr, v31Connect(0, utf("v31-sp")))
	assert.Equal(t, connackAccepted, ack)
	c31, _ := connectV3(t, addr, v31Connect(0, utf("v31-sp")))
	_ = c31
}

func TestV31_ASessionResumesWithoutASessionPresentBit(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	c, _ := connectV3(t, addr, v31Connect(0, utf("v31-resume")))
	require.Equal(t, byte(0), c.subscribe(1, "v31/resume", 0))
	c.send(v3Disconnect)
	c.expectClosed()

	c = dialV3(t, addr)
	c.send(v31Connect(0, utf("v31-resume")))
	c.expect(connackAccepted...) // 3.1 §3.2: byte 1 is "Reserved values. Not used."
	pub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("v31-resume-pub")))
	pub.send(v3Publish(0x30, "v31/resume", 0, "still subscribed"))
	c.expect(v3Publish(0x30, "v31/resume", 0, "still subscribed")...)
}

// [3.1.1:3.1.2-2] and 3.1 §3.2: a level the server does not support is refused with
// return code 1, and the connection is closed [3.1.1:3.2.2-5]. A name and a level that do not
// belong together are such a CONNECT.
func TestV311_3_1_2_2_AMismatchedNameAndLevelIsRefusedWithCode1(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	for name, connect := range map[string][]byte{
		"MQIsdp with level 4": frame(0x10, []byte{0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x04, 0x02, 0x00, 0x3C}, utf("x")),
		"MQTT with level 3":   frame(0x10, []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x03, 0x02, 0x00, 0x3C}, utf("x")),
	} {
		t.Run(name, func(t *testing.T) {
			c := dialV3(t, addr)
			c.send(connect)
			c.expect(0x20, 0x02, 0x00, 0x01)
			c.expectClosed()
		})
	}
}

// [3.1.1:3.1.3-7], [3.1.1:3.1.3-8]: a zero-length Client Identifier needs Clean
// Session 1, else the code is 2 and the connection closes. With Clean Session 1
// the server assigns one [3.1.1:3.1.3-6]. 3.1 §3.1 wants 1 to 23 characters, so
// a zero-length one is refused there either way.
func TestV311_3_1_3_ClientIdentifierRules(t *testing.T) {
	addr := startBroker(t, startNATS(t))

	c := dialV3(t, addr)
	c.send(v311Connect(0, utf("")))
	c.expect(0x20, 0x02, 0x00, 0x02)
	c.expectClosed()

	c = dialV3(t, addr)
	c.send(v311Connect(cleanSession, utf("")))
	c.expect(connackAccepted...)

	c = dialV3(t, addr)
	c.send(v31Connect(cleanSession, utf("")))
	c.expect(0x20, 0x02, 0x00, 0x02)
	c.expectClosed()

	// More than 23 characters: 3.1 says "identifier rejected", 3.1.1 asks a server
	// to accept up to 23 and allows more. Both are accepted here, as other brokers do.
	long := "a-client-identifier-of-more-than-23-characters"
	for _, connect := range [][]byte{v311Connect(cleanSession, utf(long)), v31Connect(cleanSession, utf(long))} {
		c = dialV3(t, addr)
		c.send(connect)
		c.expect(connackAccepted...)
	}
}

// [3.1.4-1]: a CONNECT that does not conform is closed without a CONNACK.
// [3.1.1:3.1.2-22]: a Password Flag with no User Name Flag is such a CONNECT;
// so is a reserved flag set [3.1.1:3.1.2-3] and a Will QoS of 3 [3.1.1:3.1.2-14].
func TestV311_3_1_4_1_ANonConformingConnectIsClosedWithoutAConnack(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	for name, connect := range map[string][]byte{
		"password without user name": v311Connect(cleanSession|passwordFlag, utf("x"), utf("p")),
		"reserved flag":              v311Connect(cleanSession|0x01, utf("x")),
		"will QoS 3":                 v311Connect(cleanSession|willFlag|0x18, utf("x"), utf("t"), utf("m")),
		"will retain without will":   v311Connect(cleanSession|willRetain, utf("x")),
		"truncated payload":          frame(0x10, []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x05, 'x'}),
		"NUL in the identifier":      v311Connect(cleanSession, []byte{0x00, 0x01, 0x00}),
		"ill-formed UTF-8":           v311Connect(cleanSession, []byte{0x00, 0x02, 0xC3, 0x28}),
	} {
		t.Run(name, func(t *testing.T) {
			c := dialV3(t, addr)
			c.send(connect)
			c.expectClosed()
		})
	}
}

// [3.1.1:3.1.0-1]: the first packet must be CONNECT. [3.1.1:3.1.0-2]: a second CONNECT
// is a violation and the server disconnects.
func TestV311_3_1_0_ConnectComesOnceAndFirst(t *testing.T) {
	addr := startBroker(t, startNATS(t))

	c := dialV3(t, addr)
	c.send([]byte{0xC0, 0x00})
	c.expectClosed()

	c, _ = connectV3(t, addr, v311Connect(cleanSession, utf("twice")))
	c.send(v311Connect(cleanSession, utf("twice")))
	c.expectClosed()
}

// 3.1.1 §2.2.1: packet type 15 is reserved and AUTH does not exist; a client that
// sends one is closed. [3.1.1:2.2.2-2]: so is a packet with invalid flags.
func TestV311_2_2_ReservedTypesAndFlagsCloseTheConnection(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	for name, bad := range map[string][]byte{
		"AUTH (type 15)":          {0xF0, 0x00},
		"type 0":                  {0x00, 0x00},
		"SUBSCRIBE flags 0000":    frame(0x80, []byte{0x00, 0x01}, utf("a"), []byte{0x00}),
		"PUBREL flags 0000":       {0x60, 0x02, 0x00, 0x01},
		"PINGREQ flags 0001":      {0xC1, 0x00},
		"CONNACK from the client": {0x20, 0x02, 0x00, 0x00},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := connectV3(t, addr, v311Connect(cleanSession, utf("flags")))
			c.send(bad)
			c.expectClosed()
		})
	}
}

// A username and password reach the Authenticator, and a refusal is one of the
// five codes of 3.1.1 Table 3.1: 4 for bad credentials, 5 for not authorized, 3
// for the rest, each followed by the close [3.1.1:3.2.2-5].
func TestV311_3_2_2_RefusalsUseTheV3ReturnCodes(t *testing.T) {
	var seen []*auth.AuthRequest
	authn := auth.AuthenticatorFunc(func(_ context.Context, req *auth.AuthRequest) (*auth.AuthResult, error) {
		seen = append(seen, req)
		switch req.Username {
		case "good":
			return &auth.AuthResult{Identity: "good"}, nil
		case "badpw":
			return nil, &auth.ConnectError{Code: packet.BadUserNameOrPassword}
		case "denied":
			return nil, &auth.ConnectError{Code: packet.NotAuthorized}
		case "banned":
			return nil, &auth.ConnectError{Code: packet.Banned}
		case "busy":
			return nil, &auth.ConnectError{Code: packet.ServerBusy}
		}
		return nil, errors.New("unknown")
	})
	addr := startBroker(t, startNATS(t), func(o *broker.Options) { o.Authenticator = authn })

	for _, tc := range []struct {
		user string
		code byte
	}{{"badpw", 4}, {"denied", 5}, {"banned", 5}, {"busy", 3}, {"other", 5}} {
		c := dialV3(t, addr)
		c.send(v311Connect(cleanSession|userNameFlag|passwordFlag, utf("auth-"+tc.user), utf(tc.user), utf("pw")))
		c.expect(0x20, 0x02, 0x00, tc.code)
		c.expectClosed()
	}

	c := dialV3(t, addr)
	c.send(v311Connect(cleanSession|userNameFlag|passwordFlag, utf("auth-good"), utf("good"), utf("s3cret")))
	c.expect(connackAccepted...)
	require.NotEmpty(t, seen)
	last := seen[len(seen)-1]
	assert.Equal(t, "good", last.Username)
	assert.Equal(t, []byte("s3cret"), last.Password)
	assert.Equal(t, "auth-good", last.ClientID)

	// 3.1.1 §3.1.2.9 allows a user name with no password.
	c = dialV3(t, addr)
	c.send(v311Connect(cleanSession|userNameFlag, utf("auth-nopw"), utf("good")))
	c.expect(connackAccepted...)
}

// [3.1.1:3.12.4-1]: PINGREQ is answered with PINGRESP, C0 00 and D0 00.
// [3.1.1:3.14.4-3]: after DISCONNECT the Will is discarded; the server closes.
func TestV311_3_12_4_1_PingAndDisconnect(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	c, _ := connectV3(t, addr, v311Connect(cleanSession, utf("ping")))
	c.send([]byte{0xC0, 0x00})
	c.expect(0xD0, 0x00)
	c.send(v3Disconnect)
	c.expectClosed()
}

// [3.1.1:3.1.2-24]: with a Keep Alive of 1 s, a client silent for one and a half
// times that is disconnected. The server sends nothing: 3.1.1 has no server DISCONNECT.
func TestV311_3_1_2_24_ASilentClientIsClosedAfterOneAndAHalfKeepAlives(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	c := dialV3(t, addr)
	c.send(frame(0x10, []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, cleanSession, 0x00, 0x01}, utf("keepalive")))
	c.expect(connackAccepted...)
	start := time.Now()
	c.expectClosed()
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, elapsed, 1400*time.Millisecond, "not before 1.5 x Keep Alive")
	assert.Less(t, elapsed, 3*time.Second)

	// A PINGREQ every second keeps it alive past that.
	c = dialV3(t, addr)
	c.send(frame(0x10, []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, cleanSession, 0x00, 0x01}, utf("keepalive-ping")))
	c.expect(connackAccepted...)
	for range 3 {
		time.Sleep(900 * time.Millisecond)
		c.send([]byte{0xC0, 0x00})
		c.expect(0xD0, 0x00)
	}
}

// SUBSCRIBE and SUBACK: the example of 3.1.1 §3.8.3 (a/b at QoS 1, c/d at QoS 2) is
// answered by one SUBACK holding a code per filter in order [3.1.1:3.9.3-1], with only
// 0, 1, 2 and 0x80 [3.1.1:3.9.3-2]; an invalid filter is the failure 0x80.
func TestV311_3_9_3_SubackReturnCodes(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	c, _ := connectV3(t, addr, v311Connect(cleanSession, utf("suback")))

	c.send(frame(0x82, []byte{0x00, 0x0A}, utf("a/b"), []byte{0x01}, utf("c/d"), []byte{0x02}, utf("e/#/f"), []byte{0x01}, utf("g"), []byte{0x00}))
	c.expect(0x90, 0x06, 0x00, 0x0A, 0x01, 0x02, 0x80, 0x00)

	// [3.1.1:3.8.4-3]: a subscription to a filter already held is replaced.
	assert.Equal(t, byte(0x00), c.subscribe(11, "a/b", 0))
	// The six reserved bits of the requested QoS byte must be zero [3.1.1:3-8.3-4].
	c.send(frame(0x82, []byte{0x00, 0x0C}, utf("a/b"), []byte{0x04}))
	c.expectClosed()
}

// QoS 0 and QoS 1 from one MQTT 3.1.1 client to another, byte for byte: the
// PUBLISH fixed headers of 3.1.1 §3.3.1 (0x30; 0x32 with a Packet Identifier),
// PUBACK 0x40 0x02 [3.1.1:3.3.4-1], and the delivery QoS being the lower of the
// published and granted QoS [3.1.1:3.8.4-6].
func TestV311_3_3_QoS0AndQoS1BetweenV3Clients(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	sub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("qos-sub")))
	require.Equal(t, byte(1), sub.subscribe(1, "q/+", 1))
	pub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("qos-pub")))

	pub.send(v3Publish(0x30, "q/zero", 0, "m0"))
	sub.expect(v3Publish(0x30, "q/zero", 0, "m0")...)

	pub.send(v3Publish(0x32, "q/one", 7, "m1"))
	pub.expect(0x40, 0x02, 0x00, 0x07)
	got := sub.frame()
	require.Equal(t, byte(0x32), got[0], "QoS 1, DUP 0, RETAIN 0")
	id := got[len(got)-4:][:2] // the Packet Identifier precedes "m1"
	assert.Equal(t, v3Publish(0x32, "q/one", uint16(id[0])<<8|uint16(id[1]), "m1"), got)
	sub.send([]byte{0x40, 0x02, id[0], id[1]})

	// Published at QoS 2, delivered at the granted QoS 1.
	pub.send(v3Publish(0x34, "q/two", 8, "m2"))
	pub.expect(0x50, 0x02, 0x00, 0x08)
	pub.send([]byte{0x62, 0x02, 0x00, 0x08})
	pub.expect(0x70, 0x02, 0x00, 0x08)
	got = sub.frame()
	assert.Equal(t, byte(0x32), got[0])
	assert.Equal(t, []byte("m2"), got[len(got)-2:])
}

// The QoS 2 exchange of 3.1.1 §4.3.3 in both directions with the fixed headers of Table
// 2.2: PUBREC 0x50, PUBREL 0x62, PUBCOMP 0x70, each with a two-byte body.
func TestV311_4_3_3_QoS2BothWays(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	sub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("q2-sub")))
	require.Equal(t, byte(2), sub.subscribe(1, "q2", 2))
	pub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("q2-pub")))

	pub.send(v3Publish(0x34, "q2", 5, "exactly once"))
	pub.expect(0x50, 0x02, 0x00, 0x05)
	pub.send([]byte{0x62, 0x02, 0x00, 0x05})
	pub.expect(0x70, 0x02, 0x00, 0x05)

	got := sub.frame()
	require.Equal(t, byte(0x34), got[0], "QoS 2")
	id := []byte{got[len(got)-14], got[len(got)-13]} // before "exactly once" (12 bytes)
	sub.send([]byte{0x50, 0x02, id[0], id[1]})
	sub.expect(0x62, 0x02, id[0], id[1])
	sub.send([]byte{0x70, 0x02, id[0], id[1]})
	sub.expectSilence(300 * time.Millisecond)
}

// [3.1.1:3.10.4-4], [3.1.1:3.10.4-5]: UNSUBACK carries the identifier and comes even when
// nothing was subscribed; afterwards the filter delivers nothing [3.1.1:3.10.4-2].
func TestV311_3_10_4_Unsubscribe(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	c, _ := connectV3(t, addr, v311Connect(cleanSession, utf("unsub")))
	require.Equal(t, byte(0), c.subscribe(1, "u/x", 0))
	pub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("unsub-pub")))

	pub.send(v3Publish(0x30, "u/x", 0, "before"))
	c.expect(v3Publish(0x30, "u/x", 0, "before")...)

	c.send(frame(0xA2, []byte{0x00, 0x09}, utf("u/x")))
	c.expect(0xB0, 0x02, 0x00, 0x09)
	pub.send(v3Publish(0x30, "u/x", 0, "after"))
	c.expectSilence(300 * time.Millisecond)

	c.send(frame(0xA2, []byte{0x00, 0x0A}, utf("never/subscribed"), utf("u/x")))
	c.expect(0xB0, 0x02, 0x00, 0x0A)
}

// [3.1.1:3.3.1-8] and [3.1.1:3.3.1-9]: a retained message is sent to a new subscription
// with RETAIN 1 and to an existing one with RETAIN 0; [3.1.1:3.3.1-10]: a zero-length
// retained message clears it.
func TestV311_3_3_1_RetainedMessages(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	pub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("ret-pub")))
	// QoS 1, so the PUBACK says the message is retained before anyone subscribes.
	// At QoS 0 the subscriber could win the race and get "kept" as a live
	// delivery with RETAIN 0 (seen on CI, 2026-12-24).
	pub.send(v3Publish(0x33, "r/a", 7, "kept"))
	pub.expect(0x40, 0x02, 0x00, 0x07)

	sub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("ret-sub")))
	require.Equal(t, byte(0), sub.subscribeAfterRetained(t, 1, "r/a", 0))
	sub.expect(v3Publish(0x31, "r/a", 0, "kept")...)

	pub.send(v3Publish(0x31, "r/a", 0, "newer"))
	sub.expect(v3Publish(0x30, "r/a", 0, "newer")...) // RETAIN 0 for an established subscription

	pub.send(v3Publish(0x31, "r/a", 0, ""))
	sub.expect(v3Publish(0x30, "r/a", 0, "")...)
	late, _ := connectV3(t, addr, v311Connect(cleanSession, utf("ret-late")))
	late.subscribe(1, "r/a", 0)
	late.expectSilence(300 * time.Millisecond)
}

// subscribeAfterRetained sends a SUBSCRIBE and returns the code of the SUBACK, which
// may come after the retained message it earned.
func (c *v3Client) subscribeAfterRetained(t *testing.T, id uint16, filter string, qos byte) byte {
	t.Helper()
	c.send(frame(0x82, []byte{byte(id >> 8), byte(id)}, utf(filter), []byte{qos}))
	ack := c.frame()
	require.Equal(t, byte(0x90), ack[0])
	return ack[4]
}

// [3.1.1:3.1.2-8], [3.1.1:3.1.2-9]: a Will is published when the connection ends without a
// DISCONNECT, with the Will QoS and Retain [3.1.1:3.1.2-16], [3.1.1:3.1.2-17]; [3.1.1:3.14.4-3]: not
// after a DISCONNECT.
func TestV311_3_1_2_8_Will(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	watch, _ := connectV3(t, addr, v311Connect(cleanSession, utf("will-watch")))
	require.Equal(t, byte(1), watch.subscribe(1, "will/#", 1))

	// The CONNECT is the flags byte 0x2E-ish: Will Flag, Will QoS 1, Will Retain, Clean Session.
	gone, _ := connectV3(t, addr, v311Connect(cleanSession|willFlag|willQoS1|willRetain,
		utf("will-gone"), utf("will/gone"), utf("bye")))
	require.NoError(t, gone.nc.Close())
	got := watch.frame()
	assert.Equal(t, byte(0x32), got[0], "QoS 1, RETAIN 0 on a live delivery")
	assert.Equal(t, []byte("bye"), got[len(got)-3:])
	assert.Contains(t, string(got), "will/gone")
	watch.send([]byte{0x40, 0x02, got[len(got)-5], got[len(got)-4]})

	clean, _ := connectV3(t, addr, v311Connect(cleanSession|willFlag, utf("will-clean"), utf("will/clean"), utf("no")))
	clean.send(v3Disconnect)
	clean.expectClosed()
	watch.expectSilence(500 * time.Millisecond)

	// The Will was retained: a later subscriber gets it [3.1.1:3.1.2-17].
	late, _ := connectV3(t, addr, v311Connect(cleanSession, utf("will-late")))
	late.send(frame(0x82, []byte{0x00, 0x01}, utf("will/gone"), []byte{0x00}))
	first := late.frame()
	second := late.frame()
	retained := first
	if first[0] == 0x90 {
		retained = second
	}
	assert.Equal(t, v3Publish(0x31, "will/gone", 0, "bye"), retained)
}

// 3.1.1 §3.1.2.4: Clean Session 0 keeps the session, and the QoS 1 messages published
// to it while the client is away are sent on reconnection [3.1.1:3.1.2-5], [3.1.1:4.4.0-1].
func TestV311_3_1_2_5_AMessageForAnAbsentPersistentSession(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	sub, _ := connectV3(t, addr, v311Connect(0, utf("away")))
	require.Equal(t, byte(1), sub.subscribe(1, "away/#", 1))
	sub.send(v3Disconnect)
	sub.expectClosed()

	pub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("away-pub")))
	pub.send(v3Publish(0x32, "away/1", 3, "while you were out"))
	pub.expect(0x40, 0x02, 0x00, 0x03)

	back, ack := connectV3(t, addr, v311Connect(0, utf("away")))
	assert.Equal(t, connackSessionPresent, ack)
	got := back.frame()
	require.Equal(t, byte(0x32), got[0])
	assert.Equal(t, []byte("while you were out"), got[len(got)-18:])
	back.send([]byte{0x40, 0x02, got[len(got)-20], got[len(got)-19]})
}

// An unacknowledged QoS 1 delivery is sent again on reconnection with DUP 1 and the
// same Packet Identifier [3.1.1:4.4.0-1], [3.1.1:3.3.1-1].
func TestV311_4_4_0_1_AnUnacknowledgedPublishIsResentWithDup(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	sub, _ := connectV3(t, addr, v311Connect(0, utf("resend")))
	require.Equal(t, byte(1), sub.subscribe(1, "resend", 1))
	pub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("resend-pub")))
	pub.send(v3Publish(0x30|0x02, "resend", 1, "once"))
	pub.expect(0x40, 0x02, 0x00, 0x01)

	first := sub.frame()
	require.Equal(t, byte(0x32), first[0])
	require.NoError(t, sub.nc.Close())

	back, ack := connectV3(t, addr, v311Connect(0, utf("resend")))
	assert.Equal(t, connackSessionPresent, ack)
	again := back.frame()
	assert.Equal(t, byte(0x3A), again[0], "DUP 1, QoS 1")
	assert.Equal(t, first[1:], again[1:], "the same Packet Identifier and content")
}

// Messages crossing the versions: what a v5 publisher attaches is not sent to a
// v3 subscriber, which gets the plain PUBLISH of 3.1.1 §3.3, and what a v3
// publisher sends reaches a v5 subscriber as a message with no properties.
func TestMQTT3AndMQTT5ExchangeMessages(t *testing.T) {
	addr := startBroker(t, startNATS(t))

	// v5 publisher -> v3 subscriber
	v3sub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("x-v3-sub")))
	require.Equal(t, byte(1), v3sub.subscribe(1, "x/+", 1))
	v5pub, _ := connectClient(t, addr, connectOpts("x-v5-pub"))
	v5pub.publish(&paho.Publish{Topic: "x/props", QoS: 1, Payload: []byte("rich"), Properties: &paho.PublishProperties{
		ContentType:   "text/plain",
		ResponseTopic: "x/reply",
		MessageExpiry: paho.Uint32(60),
		PayloadFormat: paho.Byte(1),
		User:          paho.UserProperties{{Key: "k", Value: "v"}},
	}})
	got := v3sub.frame()
	require.Equal(t, byte(0x32), got[0])
	id := got[len(got)-6:][:2]
	assert.Equal(t, v3Publish(0x32, "x/props", uint16(id[0])<<8|uint16(id[1]), "rich"), got, "only topic, identifier and payload")
	v3sub.send([]byte{0x40, 0x02, id[0], id[1]})

	// v3 publisher -> v5 subscriber
	v5sub, _ := connectClient(t, addr, connectOpts("x-v5-sub"))
	v5sub.subscribe(paho.SubscribeOptions{Topic: "y/#", QoS: 2})
	v3pub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("x-v3-pub")))
	v3pub.send(v3Publish(0x32, "y/plain", 9, "plain"))
	v3pub.expect(0x40, 0x02, 0x00, 0x09)
	m := v5sub.expectMessage()
	assert.Equal(t, "y/plain", m.Topic)
	assert.Equal(t, "plain", m.Payload)
	assert.Equal(t, byte(1), m.QoS)
	assert.False(t, m.Retain)
	if m.Properties != nil {
		assert.Empty(t, m.Properties.User)
		assert.Empty(t, m.Properties.ContentType)
		assert.Nil(t, m.Properties.MessageExpiry)
	}

	// v3 QoS 2 -> v5 QoS 2
	v3pub.send(v3Publish(0x34, "y/two", 10, "twice"))
	v3pub.expect(0x50, 0x02, 0x00, 0x0A)
	v3pub.send([]byte{0x62, 0x02, 0x00, 0x0A})
	v3pub.expect(0x70, 0x02, 0x00, 0x0A)
	m = v5sub.expectMessage()
	assert.Equal(t, "twice", m.Payload)
	assert.Equal(t, byte(2), m.QoS)
}

// Retained messages and Wills are shared by the versions in both directions.
func TestMQTT3AndMQTT5ShareRetainedMessagesAndWills(t *testing.T) {
	addr := startBroker(t, startNATS(t))

	v5pub, _ := connectClient(t, addr, connectOpts("rw-v5-pub"))
	v5pub.publish(&paho.Publish{Topic: "rw/from5", QoS: 1, Retain: true, Payload: []byte("r5"),
		Properties: &paho.PublishProperties{ContentType: "text/plain"}})
	v3sub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("rw-v3-sub")))
	v3sub.send(frame(0x82, []byte{0x00, 0x01}, utf("rw/#"), []byte{0x01}))
	var retained []byte
	for range 2 {
		f := v3sub.frame()
		if f[0] != 0x90 {
			retained = f
		}
	}
	require.NotNil(t, retained)
	assert.Equal(t, byte(0x33), retained[0], "RETAIN 1, QoS 1")
	assert.Contains(t, string(retained), "rw/from5")
	v3sub.send([]byte{0x40, 0x02, retained[len(retained)-4], retained[len(retained)-3]})

	v3pub, _ := connectV3(t, addr, v311Connect(cleanSession, utf("rw-v3-pub")))
	v3pub.send(v3Publish(0x31, "rw/from3", 0, "r3"))
	v5sub, _ := connectClient(t, addr, connectOpts("rw-v5-sub"))
	v5sub.subscribe(paho.SubscribeOptions{Topic: "rw/from3", QoS: 1})
	m := v5sub.expectMessage()
	assert.Equal(t, "r3", m.Payload)
	assert.True(t, m.Retain)

	// A v3 Will reaches a v5 subscriber.
	willy, _ := connectV3(t, addr, v311Connect(cleanSession|willFlag|willQoS1, utf("rw-will"), utf("rw/will"), utf("gone")))
	v5sub.subscribe(paho.SubscribeOptions{Topic: "rw/will", QoS: 1})
	require.NoError(t, willy.nc.Close())
	m = v5sub.expectMessage()
	assert.Equal(t, "gone", m.Payload)
	assert.Equal(t, "rw/will", m.Topic)
}

// A session belongs to the Client Identifier, not to the version that made it. A v5
// session with subscriptions and a message waiting is resumed by a v3 client with
// Clean Session 0, and the reverse. What v3 has no field for (the subscription
// options No Local, Retain As Published, Retain Handling and the subscription
// identifier) stays in the session as the v5 client set it.
func TestASessionIsResumedByAClientOfAnotherVersion(t *testing.T) {
	addr := startBroker(t, startNATS(t))

	// v5 session -> v3 client
	five, _ := connectClient(t, addr, &paho.Connect{ClientID: "swap-a", CleanStart: true, KeepAlive: 30,
		Properties: &paho.ConnectProperties{SessionExpiryInterval: paho.Uint32(300)}})
	five.subscribe(paho.SubscribeOptions{Topic: "swap/a", QoS: 1})
	five.dropConnection()
	time.Sleep(200 * time.Millisecond)
	pub, _ := connectClient(t, addr, connectOpts("swap-pub"))
	pub.publish(&paho.Publish{Topic: "swap/a", QoS: 1, Payload: []byte("for the v3 client")})

	three, ack := connectV3(t, addr, v311Connect(0, utf("swap-a")))
	assert.Equal(t, connackSessionPresent, ack)
	got := three.frame()
	assert.Equal(t, byte(0x32), got[0])
	assert.Equal(t, []byte("for the v3 client"), got[len(got)-17:])
	three.send([]byte{0x40, 0x02, got[len(got)-19], got[len(got)-18]})
	three.send(v3Disconnect)
	three.expectClosed()

	// v3 session -> v5 client
	b, _ := connectV3(t, addr, v311Connect(0, utf("swap-b")))
	require.Equal(t, byte(1), b.subscribe(1, "swap/b", 1))
	b.send(v3Disconnect)
	b.expectClosed()
	pub.publish(&paho.Publish{Topic: "swap/b", QoS: 1, Payload: []byte("for the v5 client")})
	back, connack := connectClient(t, addr, &paho.Connect{ClientID: "swap-b", CleanStart: false, KeepAlive: 30,
		Properties: &paho.ConnectProperties{SessionExpiryInterval: paho.Uint32(300)}})
	assert.True(t, connack.SessionPresent)
	m := back.expectMessage()
	assert.Equal(t, "for the v5 client", m.Payload)
}

// A v3 client takes the session of a live v5 client with the same identifier
// [3.1.1:3.1.4-2]: the older connection is closed.
func TestAV3ConnectionDisplacesAV5ConnectionWithTheSameIdentifier(t *testing.T) {
	addr := startBroker(t, startNATS(t))
	five, _ := connectClient(t, addr, connectOpts("same-id"))
	_, _ = connectV3(t, addr, v311Connect(cleanSession, utf("same-id")))
	assert.Equal(t, byte(0x8E), five.expectServerDisconnect(), "Session taken over")
}

// The broker's limits that a v3 client was not told: a packet over the broker's
// Maximum Packet Size closes the connection, with nothing sent first.
func TestAV3PacketOverTheMaximumPacketSizeClosesTheConnection(t *testing.T) {
	addr := startBroker(t, startNATS(t), func(o *broker.Options) { o.MaximumPacketSize = 64 })
	c, _ := connectV3(t, addr, v311Connect(cleanSession, utf("big")))
	c.send(v3Publish(0x30, "big", 0, string(make([]byte, 100))))
	c.expectClosed()
}

// QoS above the broker's maximum cannot be refused with a reason code that v3 can carry: the connection closes.
func TestAV3PublishAboveTheMaximumQoSClosesTheConnection(t *testing.T) {
	addr := startBroker(t, startNATS(t), func(o *broker.Options) { o.MaximumQoS = broker.Ptr(uint8(1)) })
	c, _ := connectV3(t, addr, v311Connect(cleanSession, utf("maxqos")))
	assert.Equal(t, byte(1), c.subscribe(1, "m", 2), "granted the broker's maximum")
	c.send(v3Publish(0x34, "m", 2, "x"))
	c.expectClosed()
}

// [3.1.1:3.3.5-2]: a publish the Authorizer refuses gets the normal acknowledgement (or the close);
// a v3 client cannot be told 0x87, so it is acknowledged and the message is dropped. A
// SUBSCRIBE it refuses is the failure code 0x80.
func TestAV3ClientRefusedByTheAuthorizerGetsAnAcknowledgementAndAFailureCode(t *testing.T) {
	az := auth.AuthorizerFunc(func(_ context.Context, req *auth.AuthzRequest) error {
		if req.Topic == "denied" {
			return errors.New("denied")
		}
		return nil
	})
	addr := startBroker(t, startNATS(t), func(o *broker.Options) { o.Authorizer = az })
	c, _ := connectV3(t, addr, v311Connect(cleanSession, utf("authz")))
	assert.Equal(t, byte(0x80), c.subscribe(1, "denied", 1))
	assert.Equal(t, byte(0), c.subscribe(2, "allowed", 0))
	c.send(v3Publish(0x32, "denied", 3, "x"))
	c.expect(0x40, 0x02, 0x00, 0x03)
	// A QoS 2 publish that is refused is also answered, and its PUBREL after it.
	c.send(v3Publish(0x34, "denied", 4, "x"))
	c.expect(0x50, 0x02, 0x00, 0x04)
	c.send([]byte{0x62, 0x02, 0x00, 0x04})
	c.expect(0x70, 0x02, 0x00, 0x04)
}

// With the pin off, as before this change, a client of 3.1.1 is answered by a v5
// CONNACK with Reason Code 0x84 and the connection is closed.
func TestPinAcceptMQTT3OffRefusesV3ClientsAsBefore(t *testing.T) {
	addr := startBroker(t, startNATS(t), func(o *broker.Options) { o.PinAcceptMQTT3 = broker.Ptr(false) })
	// What those clients were answered before this change, kept: level 4 is an
	// unsupported version, and the name "MQIsdp" is a malformed packet.
	for connect, want := range map[string]packet.ReasonCode{
		string(v311Connect(cleanSession, utf("off"))): packet.UnsupportedProtocolVersion,
		string(v31Connect(cleanSession, utf("off"))):  packet.MalformedPacket,
	} {
		c := dialV3(t, addr)
		c.send([]byte(connect))
		f := c.frame()
		p, err := packet.Read(bufio.NewReader(&byteReader{f}), 0)
		require.NoError(t, err)
		assert.Equal(t, want, p.(*packet.Connack).ReasonCode, "% X", f)
		c.expectClosed()
	}
	// MQTT 5 is unaffected.
	connectClient(t, addr, connectOpts("off-v5"))
}

type byteReader struct{ b []byte }

func (r *byteReader) Read(p []byte) (int, error) {
	if len(r.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.b)
	r.b = r.b[n:]
	return n, nil
}
