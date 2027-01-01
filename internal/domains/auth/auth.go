package auth

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"net"
)

// AuthRequest describes a connection attempt for an Authenticator.
type AuthRequest struct {
	// ClientID is the Client Identifier from CONNECT, before the broker
	// assigns one for an empty value.
	ClientID string
	// Username is empty when the User Name Flag was not set.
	Username string
	// Password is nil when the Password Flag was not set. MQTT v5 permits a
	// password with no username (MQTT-5.0 §3.1.2.9).
	Password []byte
	// RemoteAddr is the client's network address.
	RemoteAddr net.Addr
	// TLS is the connection's TLS state, or nil for a plaintext connection.
	// Use it for client-certificate authentication.
	TLS *tls.ConnectionState
	// Properties are the CONNECT properties, including any User Properties.
	Properties *packet.Properties
}

// AuthResult is an Authenticator's verdict.
type AuthResult struct {
	// Identity, when non-empty, names the authenticated principal. It is
	// passed to the Authorizer and included in log records; it does not change
	// the Client Identifier.
	Identity string
	// AssignClientID, when non-empty, overrides the Client Identifier for the
	// session and is returned to the client as the Assigned Client Identifier
	// [MQTT-3.1.3-7].
	AssignClientID string
	// OwnSessionsOnly refuses the CONNECT when the Client Identifier has a
	// session of another identity. Set it when the Authenticator cannot tell
	// from the identifier alone whose it is.
	OwnSessionsOnly bool
	// Instance, when set, names this incarnation of the identity. A session
	// left under the Client Identifier by another instance, or by another
	// identity where OwnSessionsOnly is not set, is discarded, not resumed.
	Instance string
	// Revocation, when set, lets the Authenticator end this connection later.
	Revocation *Revocation
	// Release, when set, is called when this connection has ended.
	Release func()
}

// DeliveryFilter is an Authorizer that also decides, message by message, what a
// granted subscription may be sent.
type DeliveryFilter interface {
	Delivers(identity, clientID, topicName string) bool
}

// Authenticator decides whether a CONNECT is accepted.
//
// Returning a nil error accepts the connection. Returning an error rejects it;
// wrap or return a *ConnectError to choose the CONNACK Reason Code, otherwise
// the broker answers 0x87 (Not authorized) and does not disclose the reason.
//
// # The Client Identifier is the session key
//
// A Session is identified by its Client Identifier alone (MQTT-5.0 §4.1), so
// every connection an implementation accepts under a given identifier inherits
// that session: its subscriptions, its unacknowledged messages and its QoS 2
// receive state. An implementation that authenticates a principal but lets it
// choose any ClientID therefore lets it read another principal's session.
//
// So an implementation must either refuse a CONNECT whose AuthRequest.ClientID
// is not one the authenticated principal owns, or ignore it and return an
// AuthResult.AssignClientID derived from the principal. Nothing downstream can
// make up for this: the Authorizer decides topics, not sessions.
//
// The broker re-runs the Authorizer over a resumed session's Topic Filters, so
// a permission narrowed between two connections takes effect on the second one
// rather than when the session expires. That bounds the damage; it does not
// replace binding the identifier, because the filters a principal is allowed
// are usually not what distinguishes it from the session's rightful owner.
type Authenticator interface {
	Authenticate(ctx context.Context, req *AuthRequest) (*AuthResult, error)
}

// AuthenticatorFunc adapts a function to the Authenticator interface.
type AuthenticatorFunc func(ctx context.Context, req *AuthRequest) (*AuthResult, error)

// Authenticate calls f.
func (f AuthenticatorFunc) Authenticate(ctx context.Context, req *AuthRequest) (*AuthResult, error) {
	return f(ctx, req)
}

// ConnectError carries the CONNACK Reason Code an Authenticator wants the
// broker to send. Any refusal code MQTT-5.0 Table 3-1 lists for a CONNACK is
// sent as given; common choices are BadUserNameOrPassword (0x86), NotAuthorized
// (0x87), Banned (0x8A) and ClientIdentifierNotValid (0x85). A code the table
// does not list, success codes included, is logged and sent as
// UnspecifiedError (0x80) [MQTT-3.2.2-8].
type ConnectError struct {
	Code   packet.ReasonCode
	Reason string
}

func (e *ConnectError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("natsmqtt5: connection refused: %s (%s)", e.Code, e.Reason)
	}
	return fmt.Sprintf("natsmqtt5: connection refused: %s", e.Code)
}

// Action is an operation an Authorizer decides on.
type Action int

const (
	// ActionPublish is a client publishing to a Topic Name.
	ActionPublish Action = iota
	// ActionSubscribe is a client subscribing to a Topic Filter.
	ActionSubscribe
)

func (a Action) String() string {
	if a == ActionPublish {
		return "publish"
	}
	return "subscribe"
}

// AuthzRequest describes an operation for an Authorizer.
type AuthzRequest struct {
	Action Action
	// Resume distinguishes a filter being re-checked because a session is
	// being resumed from one the client has just asked for in a SUBSCRIBE. It
	// is only ever set with ActionSubscribe.
	//
	// The two are otherwise identical, and an implementation that audit-logs,
	// meters or rate-limits subscriptions needs to tell them apart: the client
	// performed no action, and the same filters come back on every reconnect.
	// It is also the cheap way out of the latency this check adds to a CONNACK
	// — an implementation may answer a resume from a cache it would not trust
	// for a fresh SUBSCRIBE.
	Resume bool
	// Will marks the Will Message of a CONNECT, asked about as an
	// ActionPublish before the connection is accepted. It is only ever set with
	// ActionPublish.
	//
	// The broker publishes a Will on the client's behalf after the client has
	// gone, so this is the only chance to refuse it: a denial refuses the
	// CONNECT with 0x87 (Not authorized), and the Will is not re-checked when it
	// fires. An implementation that audit-logs publishes can use the flag to
	// tell a Will — which may never be sent — from a PUBLISH the client made.
	Will bool
	// ClientID is the session's Client Identifier, after any assignment.
	ClientID string
	// Identity is the AuthResult.Identity from authentication, if any.
	Identity string
	// Username is the User Name from CONNECT, if any.
	Username string
	// Topic is the Topic Name for ActionPublish or the Topic Filter, shared
	// prefix included, for ActionSubscribe.
	Topic string
	// QoS is the requested QoS.
	QoS packet.QoS
	// Retain is set for a publish with the RETAIN flag.
	Retain bool
}

// Authorizer decides whether a session may publish to or subscribe to a topic.
// A nil error permits the operation.
//
// A denied publish is answered with 0x87 (Not authorized) in the PUBACK or
// PUBREC, or dropped silently at QoS 0, as MQTT-5.0 §3.3.4 requires. A denied
// SUBSCRIBE is answered with 0x87 in the SUBACK for that filter. A denied Will
// Message, asked about with AuthzRequest.Will set, refuses the CONNECT with
// 0x87 in the CONNACK.
//
// # It is also called while a session is being resumed
//
// A session is keyed by its Client Identifier alone, so the broker puts every
// filter of a resumed session back past the Authorizer before answering the
// CONNECT — once per live filter, with AuthzRequest.Resume set. That is what
// makes a permission narrowed between two connections take effect on the
// second one rather than when the session expires.
//
// Two consequences an implementation has to plan for:
//
// A slow Authorizer delays the CONNACK in proportion to how many filters the
// session holds. The ctx carries no deadline of the broker's making.
//
// A denial there is silent and it is final. There is no per-filter Reason Code
// in a CONNACK, so the filter is torn down, logged at warn level, and the
// client is told SessionPresent: true with no indication that anything is
// missing. With Options.PersistentSessions the reduced set is written straight
// back to the durable record. An error returned because the policy store could
// not be reached is therefore indistinguishable from a decision to deny, and
// costs the client its subscription permanently — an implementation that cannot
// decide should return ErrAuthorizerUnavailable, which refuses the CONNECT with
// 0x83 and leaves the session as it was, rather than any other error.
type Authorizer interface {
	Authorize(ctx context.Context, req *AuthzRequest) error
}

// ErrAuthorizerUnavailable is what an Authorizer returns (bare or wrapped, it is
// matched with errors.Is) when it could not reach its policy and so cannot say
// either way. The broker then does not treat it as a denial where a denial
// would be wrong:
//
//   - a SUBSCRIBE gets Reason Code 0x83 in its SUBACK, a PUBLISH 0x83 in its
//     PUBACK or PUBREC, and a CONNECT whose Will cannot be checked 0x83 in the
//     CONNACK, instead of 0x87 Not authorized, so the client knows to retry;
//   - [Broker.Reauthorize] leaves the subscriptions and the Will it could not
//     check as they are, and returns this error once the sweep is over;
//   - a CONNECT that resumes a session is refused with 0x83 before the session is
//     claimed or the connection holding it displaced, so the stored filters and
//     the live connection are untouched and the client can retry.
//
// The resume check runs before the takeover, over the filters the session holds
// in memory and in the store. A filter that appears in between is checked again
// at resume, and an unavailable answer there keeps it: the filter was authorised
// when it was subscribed and no CONNECT is left to refuse.
var ErrAuthorizerUnavailable = errors.New("natsmqtt5: the Authorizer could not decide")

// AuthorizerFunc adapts a function to the Authorizer interface.
type AuthorizerFunc func(ctx context.Context, req *AuthzRequest) error

// Authorize calls f.
func (f AuthorizerFunc) Authorize(ctx context.Context, req *AuthzRequest) error {
	return f(ctx, req)
}
