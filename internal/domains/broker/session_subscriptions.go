package broker

import (
	"github.com/nats-io/nats.go"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
	"sync/atomic"
)

// subscription is one entry in a session's subscription set. A Session cannot
// hold two non-shared subscriptions with the same Topic Filter, so the filter
// keys the set (MQTT-5.0 §4.8.1).
type subscription struct {
	filter string
	// subject is the NATS subject the filter maps to, prefix included.
	subject string
	// share is the ShareName of a shared subscription, empty otherwise. It
	// becomes the NATS queue group (MQTT-5.0 §4.8.2).
	share string
	opts  packet.Subscription
	// grantedQoS may be below the requested QoS [MQTT-3.8.4-7].
	grantedQoS packet.QoS
	// id is the Subscription Identifier to echo on matching PUBLISH packets,
	// or 0 when the SUBSCRIBE carried none (MQTT-5.0 §3.3.2.3.8).
	id int

	// natsSubs are the NATS subscriptions backing this filter. A filter ending
	// in '#' needs two: one on "x.>" and one on "x", because MQTT's '#' also
	// matches the parent level while NATS's '>' does not (MQTT-5.0 §4.7.1.2).
	natsSubs []*nats.Subscription
	// backlogAt is the durable consumer a shared subscription's QoS 1 and 2
	// messages are pulled from, when the offline queue is on; see shared.go.
	// Set once: by bindNATS, or by the broker when the queue came up after the
	// subscription was made (giveBacklog), so it is read through backlog().
	backlogAt atomic.Pointer[sharedBacklog]

	// live gates delivery. The NATS subscriptions are created before the
	// subscription is installed, and their handler resolves the session's
	// current connection — so until installSubscription has checked who that
	// is, a message must not go anywhere. Cleared again when the subscription
	// leaves the session.
	live atomic.Bool

	// replacedBy is the subscription that took this one's place when the client
	// subscribed again to the same Topic Filter [MQTT-3.8.4-3]. A message that
	// reaches or waits for the replaced one is delivered by its successor
	// instead of being dropped: "Application Messages MUST NOT be lost due to
	// replacing the Subscription" [MQTT-3.8.4-4].
	replacedBy atomic.Pointer[subscription]
	// cell is shared by a subscription and the ones that replace it on the same
	// NATS subscriptions (see subscribeOne), and always holds the newest. The
	// NATS handler reads it to find who is to deliver.
	cell *atomic.Pointer[subscription]

	// since is the offline queue's last sequence when the subscription's
	// interest reached NATS: a message stored after it reaches the subscription
	// live, and one stored at or before it was never owed through it, which is
	// what keeps it from holding the replay cursor back (replay_cursor.go). 0 for a
	// subscription restored from a record that predates it (owed everything),
	// sinceUnknown until it is read.
	since atomic.Uint64
}

// latest follows the chain of replacements to the subscription now in force.
func (s *subscription) latest() *subscription {
	for {
		next := s.replacedBy.Load()
		if next == nil {
			return s
		}
		s = next
	}
}

// wanted reports whether a message queued for s is still wanted: s is live, or
// something that replaced it is.
func (s *subscription) wanted() bool {
	for ; s != nil; s = s.replacedBy.Load() {
		if s.live.Load() {
			return true
		}
	}
	return false
}

func unsubscribeAll(sub *subscription) {
	for _, ns := range sub.natsSubs {
		_ = ns.Unsubscribe()
	}
	sub.natsSubs = nil
}

// drainAll ends sub's NATS subscriptions after their handlers have seen the
// messages already queued for them, which unsubscribeAll would discard.
func drainAll(sub *subscription) {
	for _, ns := range sub.natsSubs {
		_ = ns.Drain()
	}
	sub.natsSubs = nil
}

func (s *session) subscription(filter string) (*subscription, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[filter]
	return sub, ok
}

// subscriptions returns the session's live subscription set. The slice is the
// caller's, so it can be walked while the set is being changed; the
// subscriptions it points at are the live ones and must not be modified.
func (s *session) subscriptions() []*subscription {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*subscription, 0, len(s.subs))
	for _, sub := range s.subs {
		out = append(out, sub)
	}
	return out
}

// installSubscription puts sub into the session on behalf of c, replacing and
// returning any subscription already held on the same filter. It refuses, and
// changes nothing, when c is no longer the session's connection.
//
// The check and the install are one critical section on purpose. The decision
// to allow sub was made by the Authorizer on c's principal, and a takeover can
// happen while that call is out: the new connection attaches, then sweeps the
// session's subscriptions past the Authorizer again. Checked under the same
// lock attach takes, an install either lands before the attach — and the sweep
// sees it — or after, and is refused here. Checked any earlier, it could land
// after the sweep had already run and be delivered to a principal nobody asked.
//
// A sub that has no NATS subscriptions of its own (natsSubs empty) takes over
// the ones the subscription it replaces holds, so a repeated SUBSCRIBE on a
// non-shared filter never leaves the NATS server: there is no instant when the
// interest is gone, or doubled. When there is nothing to take over, rebind is
// true and nothing is changed.
func (s *session) installSubscription(c *conn, sub *subscription) (old *subscription, installed, rebind bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != c {
		return nil, false, false
	}
	old = s.subs[sub.filter]
	if len(sub.natsSubs) == 0 {
		if old == nil || old.cell == nil || len(old.natsSubs) == 0 {
			return nil, false, true
		}
		sub.natsSubs, old.natsSubs = old.natsSubs, nil
		sub.cell = old.cell
	}
	if old != nil && keepsSince(old, sub) {
		sub.since.Store(old.since.Load())
	}
	s.subs[sub.filter] = sub
	// Live before the old one is retired, so a message arriving between the two
	// is delivered by one of them and not by neither.
	sub.live.Store(true)
	if old != nil {
		old.replacedBy.Store(sub)
		sub.cell.Store(sub)
		old.live.Store(false)
	}
	return old, true, false
}

// holdsBound reports whether the session holds a subscription on filter whose
// NATS subscriptions can be taken over by its replacement.
func (s *session) holdsBound(filter string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.subs[filter]
	return old != nil && old.cell != nil && len(old.natsSubs) > 0
}

// removeSubscriptionFor removes filter on behalf of c, which must still be the
// session's connection; owner is false, and nothing is changed, when it is not.
// The check and the removal share the lock attach takes, as they do in
// installSubscription.
func (s *session) removeSubscriptionFor(c *conn, filter string) (sub *subscription, ok, owner bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != c {
		return nil, false, false
	}
	sub, ok = s.subs[filter]
	if ok {
		delete(s.subs, filter)
		sub.live.Store(false)
	}
	return sub, ok, true
}

func (s *session) removeSubscription(filter string) (*subscription, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[filter]
	if ok {
		delete(s.subs, filter)
		sub.live.Store(false)
	}
	return sub, ok
}

// setUnrestored records the stored subscriptions a connection is about to
// rebuild into this session, and nil once it has. A second CONNECT can take the
// session over while the first is still restoring (the Authorizer call on a
// resume has no bound), find a session in memory with only some of its filters
// installed, and answer Session Present 1 for it; the filters not yet installed
// are then lost, and the empty set is written back to the record. Keeping the
// list here lets that connection finish the restore.
func (s *session) setUnrestored(stored []sessionstore.Subscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unrestored = stored
}

// unrestoredSubscriptions is the stored subscriptions a displaced connection did
// not finish rebuilding; see setUnrestored.
func (s *session) unrestoredSubscriptions() []sessionstore.Subscription {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unrestored
}
