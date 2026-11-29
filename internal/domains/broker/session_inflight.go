package broker

import (
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
	"sort"
	"time"
)

// outbound tracks a QoS 1 or QoS 2 message the broker has sent to the client
// and is still waiting to have acknowledged (MQTT-5.0 §4.3).
type outbound struct {
	packetID uint16
	qos      packet.QoS
	// msgID is the Mqtt5-Msg-Id of the queue copy a restored entry was read
	// back from, so that the replay does not deliver it a second time.
	msgID string
	// awaitingPubcomp is false while we expect a PUBREC (QoS 2) or PUBACK
	// (QoS 1), true once PUBREL has gone out and we expect PUBCOMP.
	awaitingPubcomp bool
	publish         *packet.Publish
	// arrived and expiry are when the broker took the message in and the
	// Message Expiry Interval it arrived with (nil for none), which a resend
	// needs to say how much of the interval is left; see natsmsg/expiry.go.
	arrived time.Time
	expiry  *uint32
	// seq counts sends, so the in-flight set can be put back in the order it
	// went out. Packet Identifiers cannot do that job: they cycle through
	// 1..65535 and wrap.
	seq uint64
	// queueSeq is the stream sequence of the message's copy in the offline
	// queue, or 0 when it has none. It is what a session record keeps in place
	// of the payload; see sessionstore.Record.Inflight.
	queueSeq uint64
	// blobKey and blobAt are where the PUBLISH of a message with no queue copy
	// and too large for the record was last written to the payload bucket, and
	// when, so a record is not followed by a rewrite of the payload each time.
	blobKey string
	blobAt  time.Time
	// quotaHeld records that this entry holds a slot in the current
	// connection's send quota, so that its acknowledgement returns that slot
	// and an acknowledgement for anything else does not.
	//
	// It has to be per entry rather than a bare count, because the quota is per
	// connection and the in-flight set is per session: an entry carried into a
	// new connection was paid for on the old one. Without this, a client that
	// reconnects and then acknowledges what it received before gets a slot
	// back for each — and the broker exceeds the Receive Maximum that same
	// client just advertised.
	quotaHeld bool
	// resentOn is the connection that last put this entry back on the wire
	// after a resumption. An acknowledgement that completes the entry on any
	// other connection (one displaced by a takeover, still draining its
	// socket) leaves resentOn's client owing an acknowledgement for the copy
	// it was sent; see completeInflight.
	resentOn *conn
	// ackSubject is the JetStream acknowledgement subject of the message a
	// shared subscription's member was given, still unacknowledged to the group's
	// backlog: acknowledged when this entry completes, handed back to the group
	// when the session ends with the entry in flight. Empty for any other.
	ackSubject string
	// heldSince is when this broker started holding the backlog message above;
	// zero until the hold loop first sees it. See Options.SharedHoldLimit.
	heldSince time.Time
}

// forgetStaleWithdrawals drops the withdrawn identifiers whose acknowledgement
// the client has had two connections to send.
//
// A timer would be the wrong instrument: the client may be offline, and MQTT
// puts no deadline on an acknowledgement. Two CONNECTs completed after the
// withdrawal without it is evidence it will not come: a client flushes what it
// owes when it reconnects. The identifier is then free again, and an
// acknowledgement that does arrive later is answered as for any unknown one.
// Called with s.mu held.
func (s *session) forgetStaleWithdrawals() {
	for id, w := range s.withdrawn {
		if s.attaches-w.madeAt >= 2 {
			delete(s.withdrawn, id)
		}
	}
}

// ackOwed names a resent identifier's connection and the acknowledgement the
// client owes for it.
type ackOwed struct {
	conn *conn
	typ  packet.Type
	// written is set once the resent PUBLISH is about to be written. An
	// acknowledgement that completes the entry before then can only be for the
	// original, since the client has not been sent the copy; after it, the same
	// acknowledgement could be either the original's or the copy's.
	written bool
	// quota is set when the original's acknowledgement overtook the resend: the
	// send-quota slot the resend took then belongs to the copy, and the client's
	// acknowledgement of the copy returns it [MQTT-3.3.4-9].
	quota bool
}

// owedAck is the acknowledgement that closes o's exchange from the client's
// side: a PUBACK for QoS 1, and for QoS 2 the PUBCOMP (the PUBREC before it is
// answered by handlePubrec, which does not disconnect).
func owedAck(o *outbound) packet.Type {
	if o.qos == packet.QoS1 {
		return packet.PUBACK
	}
	return packet.PUBCOMP
}

// withdrawal is an identifier the session no longer holds a message for, but
// whose acknowledgement the client may still send.
type withdrawal struct {
	// madeAt is the session's attach count when the identifier was withdrawn.
	madeAt uint64
	// owed is the acknowledgement that settles the identifier, from owedAck. An
	// acknowledgement of another type does not.
	owed packet.Type
	// quotaHolder is the connection whose send-quota slot the owed
	// acknowledgement returns, or nil when it returns none.
	quotaHolder *conn
}

// holdSink is where a session's backlog messages go: acknowledged when the
// client has acknowledged them, handed back to the group when it will not.
type holdSink interface {
	ack(subject string)
	handBack(subjects []string)
}

// handBackHeld gives the shared subscriptions' backlogs back the messages the
// in-flight set holds for them, because the session that was given them has
// ended or no longer wants them. The group's other members can have them now:
// "If the Client's Session terminates before the Client reconnects, the Server
// SHOULD send the Application Message to another Client that is subscribed to
// the same Shared Subscription" (MQTT-5.0 §4.8.2).
func (s *session) handBackHeld() {
	s.mu.Lock()
	var held []string
	for _, o := range s.inflight {
		if o.ackSubject != "" && !o.awaitingPubcomp {
			held = append(held, o.ackSubject)
			o.ackSubject = ""
		}
	}
	s.mu.Unlock()
	if len(held) > 0 && s.holds != nil {
		s.holds.handBack(held)
	}
}

// heldSubjects lists the acknowledgement subjects of the backlog messages the
// session is holding, for holdLoop. With a limit, the messages held for longer
// are not listed but returned in expired, and are no longer held: the caller
// hands them back to the group. The message is no longer this session's, so its
// entry leaves the in-flight set and a later reconnect does not resend it to a
// client the group has since given it to. The Packet Identifier stays owed, as
// a withdrawn one does: a late PUBACK is ignored and returns the send-quota slot
// (the client counts the message against its Receive Maximum until then,
// MQTT-5.0 §4.9), and the identifier is not reused before it.
func (s *session) heldSubjects(now time.Time, limit time.Duration) (held, expired []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, o := range s.inflight {
		if o.ackSubject == "" {
			continue
		}
		if o.heldSince.IsZero() {
			o.heldSince = now
		}
		if limit > 0 && now.Sub(o.heldSince) >= limit && !o.awaitingPubcomp {
			expired = append(expired, o.ackSubject)
			delete(s.inflight, id)
			s.retireBlobLocked(o)
			w := withdrawal{madeAt: s.attaches, owed: owedAck(o)}
			if o.quotaHeld {
				w.quotaHolder = s.conn
			}
			s.withdrawn[id] = w
			continue
		}
		held = append(held, o.ackSubject)
	}
	return held, expired
}

// nextID allocates a Packet Identifier that is not currently in flight. It
// returns false when all 65535 identifiers are in use, which the caller turns
// into back-pressure rather than a protocol error.
//
// A withdrawn identifier counts as in use. The client was sent that message and
// still owes an acknowledgement for it, so handing the identifier to a new
// message would let that acknowledgement complete the new one — which is then
// silently never resent.
func (s *session) nextID() (uint16, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := 0; i < 0xFFFF; i++ {
		s.nextPacketID++
		if s.nextPacketID == 0 {
			s.nextPacketID = 1
		}
		_, busy := s.inflight[s.nextPacketID]
		_, owed := s.withdrawn[s.nextPacketID]
		if !busy && !owed {
			return s.nextPacketID, true
		}
	}
	return 0, false
}

func (s *session) trackInflight(o *outbound) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sendSeq++
	o.seq = s.sendSeq
	s.inflight[o.packetID] = o
}

// unacknowledged returns the in-flight set in the order it was sent, which is
// the order it has to be resent in [MQTT-4.6.0-5].
//
// The entries are copies. The caller resends without holding the lock, and the
// live entries keep changing underneath as acknowledgements arrive — including
// being deleted, which is why a copy is safer than a slice of pointers. The
// packet each copy points at is not copied and must not be modified.
func (s *session) unacknowledged() []outbound {
	s.mu.Lock()
	out := make([]outbound, 0, len(s.inflight))
	for _, o := range s.inflight {
		out = append(out, *o)
	}
	s.mu.Unlock()

	// Sorted outside the lock: the slice is the caller's already, and the lock
	// is also taken on the NATS dispatcher path for every delivered message.
	sort.Slice(out, func(i, j int) bool { return out[i].seq < out[j].seq })
	return out
}

// takeQuotaSlot records that the entry for id now holds a slot in the current
// connection's send quota, and reports whether the entry was still there to
// record it against.
func (s *session) takeQuotaSlot(c *conn, id uint16) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.inflight[id]
	if ok {
		o.quotaHeld = true
		o.resentOn = c
		s.resent[id] = ackOwed{conn: c, typ: owedAck(o)}
	}
	return ok
}

// markResent records that c is about to resend the PUBREL for id, and reports
// whether the exchange is still in flight.
func (s *session) markResent(c *conn, id uint16) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.inflight[id]
	if ok {
		o.resentOn = c
		s.resent[id] = ackOwed{conn: c, typ: owedAck(o)}
	}
	return ok
}

// forgetResent reports whether c resent id and the acknowledgement of type t
// is the one owed for it, and forgets the record if so. quota reports that the
// copy holds a send-quota slot that this acknowledgement returns.
func (s *session) forgetResent(c *conn, id uint16, t packet.Type) (ok, quota bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, found := s.resent[id]
	if !found || r.conn != c || r.typ != t {
		return false, false
	}
	delete(s.resent, id)
	return true, r.quota
}

// markResentWritten records that c is about to write the copy of id, after which
// an acknowledgement for it is ambiguous; see ackOwed.written.
func (s *session) markResentWritten(c *conn, id uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.resent[id]; ok && r.conn == c {
		r.written = true
		s.resent[id] = r
	}
}

// abandonResend forgets the record of a resend that did not go out after all.
func (s *session) abandonResend(c *conn, id uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.resent[id]; ok && r.conn == c {
		delete(s.resent, id)
	}
}

// awaitPubcomp records that PUBREL has gone out for id, so the broker now
// expects PUBCOMP rather than PUBREC (MQTT-5.0 §4.3.3). What turns on it is
// which packet a resend after a reconnect has to be: past the PUBREC the client
// owns the message, so it is the PUBREL that is repeated and not the PUBLISH
// [MQTT-4.4.0-1].
func (s *session) awaitPubcomp(id uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o, ok := s.inflight[id]; ok {
		o.awaitingPubcomp = true
	}
}

// heldGroupMessage reports whether the in-flight entry for id is a shared-subscription
// backlog message still held in JetStream.
func (s *session) heldGroupMessage(id uint16) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.inflight[id]
	return ok && o.ackSubject != ""
}

// settleOwned acknowledges to its group the shared-subscription backlog message
// of a QoS 2 entry that is past its PUBREC, and no longer holds it. The client
// owns that message [MQTT-4.3.3-8], so the group must never give it to another
// member, whatever happens to the session or to this broker next; what is left
// to do is a PUBREL, and that needs no backlog message. Called once the record
// that names the PUBREL has been written, which carries the subject, so that a
// broker killed before this runs acknowledges it when the session is restored.
func (s *session) settleOwned(id uint16) {
	s.mu.Lock()
	var subject string
	if o, ok := s.inflight[id]; ok && o.awaitingPubcomp {
		subject, o.ackSubject = o.ackSubject, ""
	}
	s.mu.Unlock()
	if subject != "" && s.holds != nil {
		s.holds.ack(subject)
	}
}

// completeInflight removes the entry for id and reports whether one existed.
// The entry's backlog message, if it has one, is acknowledged to its group: the
// exchange is over, however it ended. That includes a PUBACK carrying a Reason
// Code of 0x80 or greater, after which the message must not be sent to any
// other subscriber [MQTT-4.8.2-6].
func (s *session) completeInflight(c *conn, id uint16) (outbound, bool) {
	done, ok := s.completeInflightLocked(c, id)
	if ok && done.ackSubject != "" && s.holds != nil {
		s.holds.ack(done.ackSubject)
	}
	return done, ok
}

func (s *session) completeInflightLocked(c *conn, id uint16) (outbound, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.inflight[id]
	if !ok {
		return outbound{}, false
	}
	delete(s.inflight, id)
	s.retireBlobLocked(o)
	done := *o
	if r, resent := s.resent[id]; resent && r.conn == c && !r.written && !r.quota && o.quotaHeld && o.resentOn == c {
		// The original's acknowledgement overtook a resend that has taken a
		// slot and not yet written the copy. The copy will go out, so the slot
		// is its, and the acknowledgement of the copy returns it; returning it
		// now would let the client hold one message more than its Receive
		// Maximum [MQTT-3.3.4-9].
		r.quota = true
		s.resent[id] = r
		done.quotaHeld = false
	}
	if o.resentOn != nil && o.resentOn != c {
		// The acknowledgement came from a connection displaced by a takeover,
		// for a message its successor has since resent. It stands: the client
		// did receive the message, and the session is the Client Identifier's,
		// not the connection's (MQTT-5.0 §4.1). But the successor's client will
		// acknowledge the copy it was sent too. Keep the identifier as owed,
		// so that acknowledgement is ignored rather than answered with 0x82 and
		// the identifier is not handed to a new message first; and leave the
		// send-quota slot for that acknowledgement to return, on the connection
		// that spent it.
		w := withdrawal{madeAt: s.attaches, owed: owedAck(o)}
		if o.quotaHeld {
			w.quotaHolder = o.resentOn
		}
		s.withdrawn[id] = w
		done.quotaHeld = false
	}
	return done, true
}

// inflightEntry returns a copy of the entry for id. It is a copy for the same
// reason unacknowledged returns copies: awaitingPubcomp is mutable state that
// two goroutines reach — the connection serving the session and, for as long as
// a displaced connection is still draining its socket, that one too.
func (s *session) inflightEntry(id uint16) (outbound, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.inflight[id]
	if !ok {
		return outbound{}, false
	}
	return *o, true
}

// withdrawInflight takes back the unacknowledged messages a denied filter
// earned, and returns the Packet Identifiers it took. It is how a subscription
// denied on resume stops the payloads it earned from being put back on the wire
// by the retransmission that follows.
//
// An entry has to match a denied filter and no surviving one. "Matches no
// surviving filter" alone is not the same test and would take back messages the
// broker MUST resend [MQTT-4.4.0-1]: handleUnsubscribe deliberately leaves the
// in-flight set alone, so a message earned by a filter the client has since
// unsubscribed from matches nothing live and is still owed.
//
// An entry past its PUBREC is left alone. The client took ownership of that
// message when it sent the PUBREC [MQTT-4.3.3-8], so what is outstanding is a
// PUBREL carrying no payload; withholding it would leave the client waiting for
// a PUBCOMP forever, and its Packet Identifier unusable, to prevent a
// disclosure that has already happened.
//
// At the handshake attach has just cleared every entry's claim on the send
// quota. From Broker.Reauthorize, on a live connection, an entry may hold one,
// and the withdrawal records it so the acknowledgement still returns it.
func (s *session) withdrawInflight(denied, surviving []string) []uint16 {
	var handBack []string
	taken := s.withdrawInflightLocked(denied, surviving, &handBack)
	if len(handBack) > 0 && s.holds != nil {
		// What was withdrawn is no longer this session's: the group's other
		// members can have it (MQTT-5.0 §4.8.2).
		s.holds.handBack(handBack)
	}
	return taken
}

func (s *session) withdrawInflightLocked(denied, surviving []string, handBack *[]string) []uint16 {
	s.mu.Lock()
	defer s.mu.Unlock()

	var taken []uint16
	for id, o := range s.inflight {
		if o.awaitingPubcomp {
			continue
		}
		name := o.publish.Topic
		if !topic.MatchAny(denied, name) || topic.MatchAny(surviving, name) {
			continue
		}
		delete(s.inflight, id)
		s.retireBlobLocked(o)
		if o.ackSubject != "" {
			*handBack = append(*handBack, o.ackSubject)
		}
		w := withdrawal{madeAt: s.attaches, owed: owedAck(o)}
		if o.quotaHeld {
			// Only on a live connection: attach clears every claim at the
			// handshake. The client's acknowledgement returns this slot.
			w.quotaHolder = s.conn
		}
		s.withdrawn[id] = w
		taken = append(taken, id)
	}
	return taken
}

// forgetWithdrawn reports whether id names a message the broker took back that
// is owed an acknowledgement of type t, and forgets it if so. That
// acknowledgement is the last one owed for it; one of another type leaves the
// record for the right one.
func (s *session) forgetWithdrawn(id uint16, t packet.Type) (withdrawal, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.withdrawn[id]
	if !ok || w.owed != t {
		return withdrawal{}, false
	}
	delete(s.withdrawn, id)
	return w, true
}

// markQoS2Received records a QoS 2 Packet Identifier and reports whether it
// was already present, i.e. whether this PUBLISH is a redelivery that must not
// be forwarded a second time (MQTT-5.0 §4.3.3).
func (s *session) markQoS2Received(id uint16) (duplicate bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, duplicate = s.receivedQoS2[id]
	s.receivedQoS2[id] = struct{}{}
	if !duplicate {
		s.qos2Forwarding[id] = struct{}{}
	}
	return duplicate
}

// qos2Forwarded says the message of a received QoS 2 PUBLISH has been
// forwarded, so a record may hold its identifier [MQTT-4.3.3-10].
func (s *session) qos2Forwarded(id uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.qos2Forwarding, id)
}

// releaseQoS2 clears a Packet Identifier on PUBREL and reports whether it was
// outstanding. A PUBREL for an unknown identifier is answered with 0x92
// (Packet Identifier not found) (MQTT-5.0 §3.6.2.1).
func (s *session) releaseQoS2(id uint16) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.receivedQoS2[id]
	delete(s.receivedQoS2, id)
	delete(s.qos2Forwarding, id)
	return ok
}
