package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// authCode maps an Auther's error onto the Reason Code the client is given.
func authCode(err error) (packet.ReasonCode, string) {
	var ce *auth.ConnectError
	switch {
	case errors.Is(err, auth.ErrBadAuthMethod):
		return packet.BadAuthenticationMethod, ""
	case errors.As(err, &ce) && isConnackError(ce.Code):
		return ce.Code, ce.Reason
	}
	return packet.NotAuthorized, ""
}

// authProps is the AUTH packet's properties: the connection's method, and
// the data when there is some [MQTT-4.12.0-5].
func authProps(method string, data []byte) *packet.Properties {
	return &packet.Properties{AuthenticationMethod: method, AuthenticationData: data}
}

// enhancedAuth runs the CONNECT side of the exchange, returning the identity
// and the Authentication Data the successful CONNACK carries. It has already
// answered and closed for every failure it returns.
func (c *conn) enhancedAuth(ctx context.Context, cp *packet.Connect, props *packet.Properties) (step auth.AuthStep, err error) {
	method := props.AuthenticationMethod
	exch, err := c.broker.opts.Auther.BeginAuth(ctx, &auth.AuthBegin{
		Method: method, Data: props.AuthenticationData,
		ClientID: cp.ClientID, Username: cp.Username,
		RemoteAddr: c.nc.RemoteAddr(), TLS: c.tlsState(),
	})
	if err != nil {
		return step, c.refuseAuth(err, cp.ClientID)
	}
	data := props.AuthenticationData
	for {
		step, err = exch.Next(ctx, data)
		if err != nil {
			return step, c.refuseAuth(err, cp.ClientID)
		}
		if step.Done {
			c.authMethod = method
			return step, nil
		}
		if err := c.write(&packet.Auth{ReasonCode: packet.ContinueAuthentication, Properties: authProps(method, step.Data)}); err != nil {
			return step, err
		}
		// A client that goes quiet mid-exchange is held no longer than one that
		// never sends its CONNECT.
		if err := c.nc.SetReadDeadline(time.Now().Add(c.broker.opts.connectTimeout)); err != nil {
			return step, err
		}
		pkt, err := packet.Read(c.r, c.broker.opts.maximumPacketSize)
		if err != nil {
			return step, c.rejectHandshake(err)
		}
		auth, ok := pkt.(*packet.Auth)
		switch {
		case !ok:
			c.refuse(packet.ProtocolError, "expected AUTH to continue authentication, got "+pkt.Type().String())
			return step, fmt.Errorf("%s during enhanced authentication", pkt.Type())
		case auth.ReasonCode != packet.ContinueAuthentication: // [MQTT-4.12.0-3]
			c.refuse(packet.ProtocolError, "an AUTH answering the server must carry Reason Code 0x18")
			return step, fmt.Errorf("AUTH with reason code %s during enhanced authentication", auth.ReasonCode)
		case auth.Properties == nil || auth.Properties.AuthenticationMethod != method: // [MQTT-4.12.0-5]
			c.refuse(packet.BadAuthenticationMethod, "the AUTH names a different Authentication Method than the CONNECT")
			return step, errors.New("authentication method changed mid-exchange")
		}
		data = auth.Properties.AuthenticationData
	}
}

func (c *conn) refuseAuth(err error, clientID string) error {
	code, reason := authCode(err)
	c.refuse(code, reason)
	return fmt.Errorf("enhanced authentication refused for %q: %w", clientID, err)
}

// handleAuth is a client-sent AUTH on an established connection: the start
// (0x19) or the continuation (0x18) of a re-authentication (§4.12.1).
func (c *conn) handleAuth(ctx context.Context, p *packet.Auth) error {
	if c.authMethod == "" {
		// The CONNECT named no method (or the broker has no Auther): nothing
		// to re-authenticate [MQTT-4.12.0-7].
		c.sendDisconnect(packet.ProtocolError, "AUTH on a connection that did not use enhanced authentication")
		return errors.New("unexpected AUTH")
	}
	if p.Properties == nil || p.Properties.AuthenticationMethod != c.authMethod { // [MQTT-4.12.1-1]
		c.stopReauth()
		c.sendDisconnect(packet.BadAuthenticationMethod, "the AUTH names a different Authentication Method than the CONNECT")
		return errors.New("authentication method changed on re-authentication")
	}
	switch {
	case p.ReasonCode == packet.ReAuthenticate && c.reauth == nil:
		_, username := c.sess.principal()
		exch, err := c.broker.opts.Auther.BeginAuth(ctx, &auth.AuthBegin{
			Method: c.authMethod, Data: p.Properties.AuthenticationData,
			ClientID: c.sess.clientID, Username: username,
			RemoteAddr: c.nc.RemoteAddr(), TLS: c.tlsState(),
			Reauth: true, Identity: c.authIdentity,
		})
		if err != nil {
			return c.failReauth(err)
		}
		c.reauth = exch
		// A client that starts a re-authentication and leaves it open is
		// dropped like one that stalls a CONNECT.
		c.reauthTimer = time.AfterFunc(c.broker.opts.connectTimeout, func() {
			c.shutdown(packet.NotAuthorized, "re-authentication timed out")
		})
	case p.ReasonCode == packet.ContinueAuthentication && c.reauth != nil:
	default:
		c.stopReauth()
		c.sendDisconnect(packet.ProtocolError, fmt.Sprintf("AUTH with Reason Code %s out of sequence", p.ReasonCode))
		return fmt.Errorf("AUTH %s out of sequence", p.ReasonCode)
	}
	step, err := c.reauth.Next(ctx, p.Properties.AuthenticationData)
	if err != nil {
		return c.failReauth(err)
	}
	if !step.Done {
		return c.write(&packet.Auth{ReasonCode: packet.ContinueAuthentication, Properties: authProps(c.authMethod, step.Data)})
	}
	c.stopReauth()
	if step.Identity != "" && step.Identity != c.authIdentity {
		// The subscriptions and the Will were authorised for the first identity:
		// re-check them for the new one, as Broker.Reauthorize does, before the
		// client is told it succeeded. Failing closed: anything the sweep could
		// not decide would stay held on the old identity's say-so, so it
		// disconnects instead.
		_, username := c.sess.principal()
		c.sess.setPrincipal(step.Identity, username)
		c.authIdentity = step.Identity
		if _, err := c.broker.reauthorizeLocal(ctx, c.sess.clientID); err != nil {
			c.sendDisconnect(packet.NotAuthorized, "re-authentication changed the identity and its permissions could not be re-checked")
			return fmt.Errorf("re-authentication changed the identity: %w", err)
		}
	}
	return c.write(&packet.Auth{ReasonCode: packet.Success, Properties: authProps(c.authMethod, step.Data)})
}

func (c *conn) failReauth(err error) error {
	c.stopReauth()
	code, reason := authCode(err)
	if reason == "" {
		reason = "re-authentication failed"
	}
	c.sendDisconnect(code, reason) // [MQTT-4.12.1-2]
	return fmt.Errorf("re-authentication failed: %w", err)
}

func (c *conn) stopReauth() {
	c.reauth = nil
	if c.reauthTimer != nil {
		c.reauthTimer.Stop()
		c.reauthTimer = nil
	}
}
