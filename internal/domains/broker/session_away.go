package broker

import (
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
	"sort"
	"time"
)

// markAwayLocked records that the last connection ended. A replay no connection has
// taken yet is still owed, and is kept: the earlier start wins, and the lower
// of two sequences.
func (s *session) markAwayLocked(a away) {
	a.lateSeq = lowestSeq(a.lateSeq, s.lateSeq, s.awayLateSeq)
	s.lateSeq = 0
	if !s.awayAt.IsZero() {
		a.at, a.restored, a.rewoundTo = s.awayAt, s.awayRestored, s.awayRewoundTo
		switch {
		case s.awayFromSeq == 0:
			a.fromSeq = 0
		case a.fromSeq == 0 || s.awayFromSeq < a.fromSeq:
			a.fromSeq = s.awayFromSeq
		}
	}
	s.awayAt, s.awayRestored, s.awayFromSeq, s.awayLateSeq = a.at, a.restored, a.fromSeq, a.lateSeq
	s.awayRewoundTo = a.rewoundTo
}

// lowestSeq is the lowest of the sequences that are set, or 0 when none is.
func lowestSeq(seqs ...uint64) uint64 {
	var lowest uint64
	for _, q := range seqs {
		if q != 0 && (lowest == 0 || q < lowest) {
			lowest = q
		}
	}
	return lowest
}

// markAwayRestored records the absence a session store record describes: when
// the session was released, and, if the record has them, the sequence the
// replay starts at and the ids delivered at or above it.
func (s *session) markAwayRestored(at time.Time, fromSeq, lateSeq uint64, rewoundTo time.Time, delivered []sessionstore.Delivered,
	cursor uint64, holes []sessionstore.Delivered, base uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.awayAt, s.awayRestored, s.awayFromSeq, s.awayLateSeq = at, true, fromSeq, lateSeq
	s.awayRewoundTo = rewoundTo
	// The record carried every id at or above its cursor, which is what lets it
	// carry the cursor at all (cursorIntoLocked).
	s.restoreCursorLocked(cursor, holes)
	if s.cur.next != 0 {
		s.cur.base = base
	}
	if len(delivered) == 0 {
		return
	}
	if s.delivered == nil {
		s.delivered = make(map[string]deliveredMark, len(delivered))
	}
	now := time.Now()
	for _, d := range delivered {
		s.delivered[d.ID] = deliveredMark{at: now, seq: d.Seq}
		if d.Seq > s.maxDeliveredSeq {
			s.maxDeliveredSeq = d.Seq
		}
	}
}

// away is what takeAway hands the replay.
type away struct {
	at       time.Time
	restored bool // read from the session store; see session.awayRestored
	// rewoundTo is how far back the stored delivered ids reach, when restored
	// and the record says; zero otherwise.
	rewoundTo time.Time
	fromSeq   uint64
	// lateSeq is the lowest queue sequence a live copy reached the session with
	// after the connection that was owed it had ended; see session.lateCopy.
	lateSeq uint64
}

// lateCopy handles the live copy of a queued message (queue sequence seq) that
// reached a connection which has ended, or no connection at all. Its queue copy
// was stored before the live one was published, so a replay that starts above
// seq cannot find it, and nothing else says the session was owed it. It is
// noted so the next replay starts at or below it, however long the copy took
// [MQTT-4.4.0-1].
//
// from is the ended connection the copy reached, nil when it found none. It
// returns the session's connection when that is a different one: the copy
// belongs to it, as a live delivery. persist is true when the note changed a
// released session, whose stored record then has to say so.
//
// With a replay cursor, a copy below it is a hole (replay_cursor.go), so the replay
// from the cursor sends it however far below everything else it is; one at or
// above it is read by that replay anyway.
func (s *session) lateCopy(from *conn, seq uint64, id string) (successor *conn, persist bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil && s.conn != from {
		return s.conn, false
	}
	holed := false
	if next := s.cur.next; next != 0 && seq < next {
		before := len(s.cur.holes)
		s.addHoleLocked(seq, id)
		holed = len(s.cur.holes) != before
	}
	// A restarted cursor is kept in the record under its own keys, which a broker
	// that predates them ignores, so what that broker's record says of a late copy
	// follows the rule without a cursor.
	safe := s.lateSeqSafeLocked(seq)
	if s.cur.base != 0 {
		safe = s.windowSafeLocked(seq)
	}
	switch {
	case s.conn != nil:
		// Still attached, and ending: detach folds it into the absence.
		if safe {
			s.lateSeq = lowestSeq(s.lateSeq, seq)
		}
		return nil, false
	case s.awayAt.IsZero():
		// Nothing is waiting to replay: the session has no absence to correct.
		return nil, false
	}
	if !safe || (s.awayLateSeq != 0 && s.awayLateSeq <= seq) {
		return nil, holed && s.rec != nil
	}
	s.awayLateSeq = seq
	return nil, s.rec != nil
}

// lateSeqSafeLocked says whether a replay may start at seq: the ids delivered at
// or above it must still be known, or a QoS 2 message would be sent twice
// [MQTT-4.3.3-2]. With a replay cursor they are kept from the cursor up, and a
// copy below it that is not a hole was delivered or never owed. Without one they
// are kept for the span deliveredSeqWindow below the highest delivered sequence.
func (s *session) lateSeqSafeLocked(seq uint64) bool {
	if s.cur.next != 0 {
		if seq >= s.cur.next {
			return true
		}
		_, hole := s.cur.holes[seq]
		return hole
	}
	return s.windowSafeLocked(seq)
}

// windowSafeLocked is lateSeqSafeLocked's rule without a cursor.
func (s *session) windowSafeLocked(seq uint64) bool {
	return s.maxDeliveredSeq == 0 || seq+deliveredSeqWindow >= s.maxDeliveredSeq
}

// takeAway returns when the last connection ended, once.
func (s *session) takeAway() (a away, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a = away{at: s.awayAt, restored: s.awayRestored, rewoundTo: s.awayRewoundTo, fromSeq: s.awayFromSeq, lateSeq: s.awayLateSeq}
	s.awayAt, s.awayRestored, s.awayFromSeq, s.awayLateSeq = time.Time{}, false, 0, 0
	s.awayRewoundTo = time.Time{}
	return a, !a.at.IsZero()
}

// deliveredMark is when a message was delivered and the queue sequence of its
// copy, 0 when it had none.
type deliveredMark struct {
	at  time.Time
	seq uint64
}

// noteDelivered records a delivered message id. It forgets those older than a
// time-based replay could rewind to, unless their queue sequence is near the
// newest: a replay starting at a sequence reaches those however old they are.
// It keeps every id at or above the replay cursor, and drops the cursor when
// they outgrow cursorIDBound. scan is true when enough have piled up above the
// cursor for a scan to move it (conn.scanCursor), which the caller starts.
func (s *session) noteDelivered(id string, seq uint64) (scan bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if s.delivered == nil {
		s.delivered = make(map[string]deliveredMark)
	}
	s.delivered[id] = deliveredMark{at: now, seq: seq}
	if seq > s.maxDeliveredSeq {
		s.maxDeliveredSeq = seq
	}
	s.cur.removeHole(id)
	if s.cur.next != 0 && seq >= s.cur.next || s.cur.next == 0 && seq != 0 {
		// Without a cursor, the count is of deliveries since the last restart
		// scan (restartCursor).
		s.cur.above++
	}
	// The ids at or above keep are the cursor's (or a replay's that may start
	// one): a replay from it meets them again.
	keep := lowestSeq(s.cur.next, s.cur.pin)
	if len(s.delivered) > 64 && len(s.delivered)%64 == 0 {
		kept := 0
		for k, m := range s.delivered {
			if keep != 0 && m.seq >= keep {
				kept++
				continue
			}
			if now.Sub(m.at) > 2*s.window() && (m.seq == 0 || m.seq+deliveredSeqWindow < s.maxDeliveredSeq) {
				delete(s.delivered, k)
			}
		}
		if int64(kept) > cursorIDBound.Load() {
			s.dropCursorLocked()
		}
	}
	if int64(s.cur.above) >= cursorScanAfter.Load() && (s.cur.next != 0 || s.cur.pin == 0) {
		if !s.cur.scanning {
			s.cur.scanning = true
			return true
		}
		// The scan running may have read past this delivery or not, and may
		// end without moving the cursor: it runs once more (scanCursor).
		s.cur.asked = true
	}
	return false
}

func (s *session) deliveredIDs() map[string]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]bool, len(s.delivered))
	for k := range s.delivered {
		out[k] = true
	}
	return out
}

// deliveredFromLocked lists the delivered ids whose queue copy is at or above
// fromSeq, lowest first, leaving out those whose sequence is in exclude. The
// first maxStoredDelivered are for the record's value and the rest for chunks
// (splitDelivered). s.mu is held.
func (s *session) deliveredFromLocked(fromSeq uint64, exclude map[uint64]bool) (delivered, over []sessionstore.Delivered, dropped int) {
	floor := s.deliveredFloor()
	for id, m := range s.delivered {
		if (m.seq >= fromSeq || !m.at.Before(floor)) && !exclude[m.seq] {
			delivered = append(delivered, sessionstore.Delivered{ID: id, Seq: m.seq})
		}
	}
	sort.Slice(delivered, func(i, j int) bool {
		if delivered[i].Seq != delivered[j].Seq {
			return delivered[i].Seq < delivered[j].Seq
		}
		return delivered[i].ID < delivered[j].ID
	})
	return splitDelivered(delivered)
}

func (s *session) deliveredSinceLocked(fromSeq, lateSeq uint64, since time.Time) (delivered, over []sessionstore.Delivered, dropped int) {
	from := lowestSeq(fromSeq, lateSeq)
	for id, m := range s.delivered {
		if (from != 0 && m.seq >= from) || !m.at.Before(since) {
			delivered = append(delivered, sessionstore.Delivered{ID: id, Seq: m.seq})
		}
	}
	sort.Slice(delivered, func(i, j int) bool {
		if delivered[i].Seq != delivered[j].Seq {
			return delivered[i].Seq < delivered[j].Seq
		}
		return delivered[i].ID < delivered[j].ID
	})
	return splitDelivered(delivered)
}
