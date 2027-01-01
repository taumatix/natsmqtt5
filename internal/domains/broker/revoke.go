package broker

import (
	"context"
	"fmt"

	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// watchRevocation disconnects the client when its credential is withdrawn.
func (c *conn) watchRevocation() {
	select {
	case <-c.done:
	case <-c.revocation.Done():
		c.logger.Warn("disconnecting a client whose credential was withdrawn")
		// Before the socket goes: finish may already be running for a client that
		// dropped on its own, and the Will must not go out either way.
		_, _, lease := c.sess.takeWill(c)
		c.broker.wills.Drop(lease)
		c.shutdown(packet.NotAuthorized, "the client's credential was withdrawn")
	}
}

// checkSessionOwner looks at the session held under clientID, here or in the
// store. One of another identity refuses the CONNECT when ownOnly is set. With
// an instance, one made by another incarnation is to be discarded.
func (c *conn) checkSessionOwner(ctx context.Context, clientID, identity, instance string, ownOnly bool) (discard bool, err error) {
	var owner, made string
	var held bool
	if s := c.broker.peekSession(clientID); s != nil {
		owner, _ = s.principal()
		made, held = s.definitionInstance(), true
	} else if c.broker.store != nil {
		if owner, made, held, err = c.broker.store.PeekIdentity(ctx, clientID); err != nil {
			c.refuse(packet.ImplementationSpecificError, "the session store is unavailable")
			return false, fmt.Errorf("checking who owns the session %q: %w", clientID, err)
		}
	}
	switch {
	// A session with no identity was made without authentication, or imported
	// from nats-server: whoever may use its identifier takes it over.
	case !held, owner == "" && made == "":
		return false, nil
	case owner != identity && ownOnly:
		c.refuse(packet.ClientIdentifierNotValid, "the Client Identifier belongs to another client")
		return false, fmt.Errorf("client identifier %q holds a session of another identity than %q", clientID, identity)
	}
	return instance != "" && (owner != identity || made != instance), nil
}

func (s *session) setInstance(instance string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.instanceOfDefinition = instance
}

func (s *session) definitionInstance() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.instanceOfDefinition
}

// RevokeIdentity withdraws what the broker holds for an identity that may not
// keep it: Will Messages waiting out their delay, and with endSessions every
// Session, in memory and in the session store. Open connections are closed by
// their auth.Revocation, not here.
func (b *Broker) RevokeIdentity(ctx context.Context, identity string, endSessions bool) error {
	b.mu.Lock()
	sessions := make([]*session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	b.mu.Unlock()

	for _, s := range sessions {
		if id, _ := s.principal(); id != identity {
			continue
		}
		b.wills.Drop(s.cancelWills())
		if !endSessions {
			continue
		}
		s.setExpiry(0)
		if c := s.currentConn(); c != nil {
			c.shutdown(packet.NotAuthorized, "the client's credential was withdrawn")
		}
		b.leaveGroups(s, s.discard())
		b.releaseSession(s)
	}
	if endSessions && b.store != nil {
		if err := b.store.DeleteIdentity(ctx, identity); err != nil {
			return fmt.Errorf("discarding the stored sessions of %q: %w", identity, err)
		}
	}
	return nil
}
