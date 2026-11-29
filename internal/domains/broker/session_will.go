package broker

import (
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/willstore"
	"time"
)

// setWill makes w the Will of connection c. It returns the stored record of a
// Will it replaced, which the caller removes: left in the Will store, a broker
// that outlived this one would publish it [MQTT-3.1.2-10].
func (s *session) setWill(c *conn, w *packet.Will, delay time.Duration, lease *willstore.Lease) (replaced *willstore.Lease) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.will != nil {
		replaced = s.willLease
	}
	s.will, s.willDelay, s.willLease, s.willConn = w, delay, lease, c
	return replaced
}

// takeWill removes and returns connection c's Will Message, so it can only ever
// be published once, with the stored record that goes with it. A Will that
// another connection set is not c's to take.
func (s *session) takeWill(c *conn) (*packet.Will, time.Duration, *willstore.Lease) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.willConn != c {
		return nil, 0, nil
	}
	w, d, l := s.will, s.willDelay, s.willLease
	s.will, s.willDelay, s.willLease, s.willConn = nil, 0, nil, nil
	return w, d, l
}

// takeWillToPublish is takeWill for a connection that ended: the Will leaves the connection and becomes the
// session's pending Will in one step, so Broker.Reauthorize always finds it in one place or the other. Between
// the two, the Will was in neither while the stored record was rewritten, and a revocation that landed in that
// gap discarded nothing and the revoked Will was published. The caller owns it until takePendingWill.
func (s *session) takeWillToPublish(c *conn) (*packet.Will, time.Duration, *willstore.Lease) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.willConn != c || s.will == nil {
		return nil, 0, nil
	}
	w, d, l := s.will, s.willDelay, s.willLease
	s.will, s.willDelay, s.willConn = nil, 0, nil
	s.pendingWill = w
	return w, d, l
}

// cancelWills forgets every Will the session holds, the connection's and one
// waiting out its delay, and returns their stored records, for a new connection
// that is about to be attached [MQTT-3.1.2-8], [MQTT-3.1.3-9]. The client is
// live again: none of them may be published.
func (s *session) cancelWills() *willstore.Lease {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.will == nil && s.pendingWill == nil {
		return nil
	}
	l := s.willLease
	s.will, s.willDelay, s.willLease, s.willConn = nil, 0, nil, nil
	s.pendingWill = nil
	return l
}

// takePendingWill reports whether w is still the pending Will, and clears it
// if so, so that it is published at most once.
func (s *session) takePendingWill(w *packet.Will) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pendingWill != w {
		return false
	}
	s.pendingWill = nil
	return true
}

// currentWill returns the Will that would be published for this session: the
// connection's, or one already waiting out its delay.
func (s *session) currentWill() *packet.Will {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.will != nil {
		return s.will
	}
	return s.pendingWill
}

// discardWill drops w, wherever it is held, so it is never published. It
// returns the stored record of w, which the caller removes.
func (s *session) discardWill(w *packet.Will) *willstore.Lease {
	s.mu.Lock()
	defer s.mu.Unlock()
	var l *willstore.Lease
	if s.will == w {
		s.will, s.willDelay = nil, 0
		l, s.willLease = s.willLease, nil
	}
	if s.pendingWill == w {
		s.pendingWill = nil
		l, s.willLease = s.willLease, nil
	}
	return l
}
