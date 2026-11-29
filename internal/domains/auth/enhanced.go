package auth

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
)

// Auther drives enhanced authentication, the challenge/response exchange of
// MQTT-5.0 §4.12 that a CONNECT starts by naming an Authentication Method
// (SCRAM, Kerberos, a signed token) and that AUTH packets carry on. It is set
// in [Options.Auther]. With none set a CONNECT carrying an Authentication Method
// is refused with 0x8C (Bad authentication method), as before.
//
// BeginAuth is called once per exchange, for the CONNECT (and again for every
// re-authentication a client starts, [AuthBegin.Reauth]). The exchange it
// returns holds that exchange's state; the broker calls it from the connection's
// own reader, so it is never used concurrently, and drops it when the exchange
// ends.
//
// A CONNECT that names a method is decided by the Auther alone: the
// [Authenticator], which sees only a user name and password, is not asked. The
// [Authorizer] is, with the identity the exchange returned.
//
// As with an Authenticator, the Client Identifier names a session, and nothing
// downstream stops a principal from naming another's: BeginAuth must refuse a
// CONNECT whose [AuthBegin.ClientID] the authenticated principal does not own
// (or return an [AuthStep.AssignClientID] derived from it).
type Auther interface {
	BeginAuth(ctx context.Context, req *AuthBegin) (AuthExchange, error)
}

// AuthBegin describes the start of an enhanced authentication exchange.
type AuthBegin struct {
	// Method is the Authentication Method the client named. Return
	// [ErrBadAuthMethod] from BeginAuth for one the Auther does not support.
	Method string
	// Data is the Authentication Data the client sent with it, which is the
	// first input of the exchange. It is also passed to the first Next call.
	Data []byte

	ClientID   string
	Username   string
	RemoteAddr net.Addr
	TLS        *tls.ConnectionState

	// Reauth is true for a re-authentication on an established connection
	// (§4.12.1); Identity is then what the connection authenticated as.
	Reauth   bool
	Identity string
}

// AuthExchange is one run of an authentication method.
type AuthExchange interface {
	// Next consumes the client's Authentication Data (the CONNECT's for the
	// first call, then each AUTH's) and says what happens next: a step with
	// Done false sends the step's Data to the client in an AUTH packet with
	// Reason Code 0x18 and waits for the client's reply; Done true accepts.
	//
	// A non-nil error rejects the exchange. A CONNECT is refused with the
	// [ConnectError]'s code (0x87 otherwise; [ErrBadAuthMethod] gives 0x8C); a
	// re-authentication ends in a DISCONNECT with that code, since the
	// connection can no longer be trusted [MQTT-4.12.1-2].
	Next(ctx context.Context, data []byte) (AuthStep, error)
}

// AuthStep is an AuthExchange's answer to the client's input.
type AuthStep struct {
	// Data is sent as Authentication Data: in the AUTH that continues the
	// exchange, or, when Done, in the final CONNACK (or the AUTH 0x00 that ends a
	// re-authentication), where a method puts its server-final message.
	Data []byte
	// Done accepts the client.
	Done bool
	// Identity names the authenticated principal, as [AuthResult.Identity]. A
	// re-authentication must come out as the identity the connection already
	// has, or else the Authorizer is re-run over the session's subscriptions and
	// Will for the new identity, as Broker.Reauthorize does, and those it no
	// longer allows are dropped. If that check cannot be completed the client is
	// disconnected with 0x87.
	Identity string
	// AssignClientID is [AuthResult.AssignClientID]; CONNECT only.
	AssignClientID string
}

// ErrBadAuthMethod is what an Auther returns (bare or wrapped) for an
// Authentication Method it does not support: 0x8C Bad authentication method.
var ErrBadAuthMethod = errors.New("natsmqtt5: unsupported authentication method")
