package broker

import (
	"context"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
	"math"
	"sort"
	"time"
)

// splitDelivered divides the delivered ids, lowest sequence first, into those
// the record's value carries, those that go to chunks, and how many are left out
// for neither bound (the highest sequences, which a replay would repeat).
func splitDelivered(all []sessionstore.Delivered) (inline, over []sessionstore.Delivered, dropped int) {
	bound := int(storedDeliveredBound.Load())
	if len(all) <= bound {
		return all, nil, 0
	}
	inline, over = all[:bound], all[bound:]
	if room := int(spilledDeliveredBound.Load()); len(over) > room {
		dropped = len(over) - room
		over = over[:room]
	}
	return inline, over, dropped
}

// awayStateInto writes what the session record keeps of the last connection's
// absence beyond its time into rec: the replay's starting sequence, the replay
// cursor, and the ids delivered at or above either, lowest sequence first. It
// returns how many ids were left out for the bound.
func (s *session) awayStateInto(rec *sessionstore.Record) (dropped int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	late := lowestSeq(s.awayLateSeq, s.lateSeq)
	from := lowestSeq(s.awayFromSeq, late, s.cur.next)
	if from == 0 {
		from = math.MaxUint64 // no sequence: only the ids of the rewind's span
	}
	rec.Delivered, rec.DeliveredOver, dropped = s.deliveredFromLocked(from, nil)
	rec.DeliveredSpill = nil // spillDelivered names the chunks again
	rec.AwayFromSeq, rec.AwayLateSeq = s.awayFromSeq, late
	s.cursorIntoLocked(rec, dropped)
	return dropped
}

// cursorIntoLocked writes the replay cursor into rec, whose Delivered was just
// taken from the ids at or above it, or clears it when the record cannot carry
// it: dropped ids, which may be above it, or a subscription whose since is not
// known yet. A record without a cursor is replayed from the time rewind.
func (s *session) cursorIntoLocked(rec *sessionstore.Record, dropped int) {
	rec.ClearCursor()
	if s.cur.next == 0 || dropped > 0 || !s.sinceKnownLocked() {
		return
	}
	v := s.cursorViewLocked()
	if s.cur.base != 0 {
		rec.RestartCursor, rec.RestartBase, rec.RestartHoles = v.next, s.cur.base, v.stored()
		return
	}
	rec.ReplayCursor, rec.ReplayHoles = v.next, v.stored()
}

// lateRecord is the released record with a late copy's sequence folded in, the
// revision to write it at, and the claim it belongs to. It returns nil when the
// session has no released record to correct.
func (s *session) lateRecord() (rec *sessionstore.Record, rev, gen uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rec == nil || s.rec.Attached || (s.awayLateSeq == 0 && s.cur.next == 0) {
		return nil, 0, 0
	}
	cp := *s.rec
	cp.AwayFromSeq = s.awayFromSeq
	cp.AwayLateSeq = s.awayLateSeq
	// Ids past the record's bound are left out here as at release, which
	// already logged them.
	var dropped int
	cp.Delivered, cp.DeliveredOver, dropped = s.deliveredFromLocked(lowestSeq(s.awayFromSeq, s.awayLateSeq, s.cur.next), nil)
	cp.DeliveredSpill = nil // spillDelivered names the chunks again
	cp.DeliveredSince = s.deliveredFloor()
	s.cursorIntoLocked(&cp, dropped)
	return &cp, s.rev, s.claimGen
}

// deliveredSinceInto writes into a checkpoint's record the delivered ids it
// keeps with a replay from fromSeq: those at or above it, or at or above the
// replay cursor. A replay with no sequence starts at a time, and the ids
// delivered since that time are the ones it must not repeat. The
// unacknowledged messages are among them: they are resent from the record's
// in-flight list, not by the replay.
func (s *session) deliveredSinceInto(rec *sessionstore.Record, fromSeq uint64, since time.Time) (dropped int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec.Delivered, rec.DeliveredOver, dropped = s.deliveredSinceLocked(fromSeq, s.cur.next, since)
	rec.DeliveredSpill = nil // spillDelivered names the chunks again
	s.cursorIntoLocked(rec, dropped)
	return dropped
}

// bindRecord attaches the durable record this broker has just claimed and
// returns the generation the claiming connection must present to write it.
func (s *session) bindRecord(rec *sessionstore.Record, rev uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rec, s.rev = rec, rev
	s.claimGen++
	return s.claimGen
}

// snapshot folds the session's live state into a copy of its record, together
// with the revision the write must present. It returns nil when the broker does
// not persist this session, or when gen is no longer the current claim — that
// is, when another connection has taken the record over since.
//
// The copy matters: the caller writes it to JetStream without holding the
// session lock, and the live session keeps changing underneath.
func (s *session) snapshot(gen uint64) (*sessionstore.Record, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rec == nil || gen != s.claimGen {
		return nil, 0
	}

	subs := make([]sessionstore.Subscription, 0, len(s.subs))
	for _, sub := range s.subs {
		since := sub.since.Load()
		if since == sinceUnknown {
			since = 0
		}
		subs = append(subs, sessionstore.Subscription{
			Filter:     sub.filter,
			Opts:       sub.opts,
			GrantedQoS: sub.grantedQoS,
			ID:         sub.id,
			SinceSeq:   since,
		})
	}
	// Map iteration order is random, so without this the same subscription set
	// serialises differently on every write and no two records can be compared.
	sort.Slice(subs, func(i, j int) bool { return subs[i].Filter < subs[j].Filter })

	cp := *s.rec
	cp.Subscriptions = subs
	cp.ExpirySeconds = s.expirySeconds
	// Every write of the record carries the withdrawn set, so the one persistSession
	// makes after a withdrawal on resume (and the checkpoint after it) reaches a
	// successor of a broker that is killed outright.
	cp.Withdrawn = s.withdrawnLocked()
	return &cp, s.rev
}

// supersedes reports whether the record this broker holds for the session is
// newer than bucket revision rev, so a write at rev cannot be another broker
// taking the session away. A session with no bound record, or a rev of 0
// (unknown), is never superseded.
func (s *session) supersedes(rev uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rec != nil && rev != 0 && s.rev >= rev
}

// commitRecord records the state and revision a successful write leaves behind,
// unless the record was claimed again while the write was in flight.
func (s *session) commitRecord(gen uint64, rec *sessionstore.Record, rev uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if gen != s.claimGen {
		return
	}
	s.rec, s.rev = rec, rev
}

// inflightState is what the session record keeps of the unacknowledged messages
// and the received QoS 2 identifiers: the entries in the order they were sent,
// and the identifiers in ascending order. unrecorded counts in-flight messages
// left out because they have no copy in the offline queue to be read back and no
// way to keep their PUBLISH, so a restored session could not resend them.
//
// With blobs set, a PUBLISH too large for the record is not counted as left out
// but returned in pending, for the caller to write to the payload bucket and
// name in the entry at pending[i].index (stashBlobs): the write is a JetStream
// round trip and this runs under the session lock.
func (s *session) inflightState(blobs *sessionstore.Store) (inflight []sessionstore.Inflight, received []uint16, unrecorded int, pending []pendingBlob) {
	// Under a small max_payload a record of several 16 KiB PUBLISHes would not fit, so
	// the inline share shrinks with it and the rest goes to the payload bucket.
	// Together the inline PUBLISHes get a quarter of the value, so that many of them cannot push the
	// record past it and have sessionstore.FitRecord cut the newest.
	inlineLimit, inlineLeft := sessionstore.MaxStoredPublish, int(^uint(0)>>1)
	if blobs != nil {
		if q := blobs.ValueLimit() / 4; q < inlineLimit {
			inlineLimit = q
		}
		inlineLeft = blobs.ValueLimit() / 4
	}
	s.mu.Lock()
	entries := make([]*outbound, 0, len(s.inflight))
	for _, o := range s.inflight {
		entries = append(entries, o)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].seq < entries[j].seq })
	for _, o := range entries {
		st := sessionstore.Inflight{ID: o.packetID, QoS: o.qos}
		switch {
		case o.awaitingPubcomp:
			st.Rel = true
			// Still named until the group has been told, so a broker killed in
			// between is not the reason the group gives the message away.
			st.Ack = o.ackSubject
		case o.queueSeq != 0:
			st.Seq = o.queueSeq
			st.Ack = o.ackSubject
			st.Retain = o.publish.Retain
			if p := o.publish.Properties; p != nil && len(p.SubscriptionIdentifiers) > 0 {
				st.SubID = p.SubscriptionIdentifiers[0]
			}
		default:
			raw, ok := encodeStorable(o)
			switch {
			case !ok:
				unrecorded++
				continue
			case len(raw) <= inlineLimit && len(raw) <= inlineLeft:
				st.Pub = raw
				inlineLeft -= len(raw)
			case blobs == nil || len(raw) > blobs.BlobLimit():
				unrecorded++
				continue
			case o.blobKey != "" && !blobs.BlobStale(o.blobAt):
				st.Blob, st.BlobAt = o.blobKey, o.blobAt
			default:
				pending = append(pending, pendingBlob{index: len(inflight), o: o, raw: raw})
			}
			st.At, st.Exp = o.arrived, o.expiry
		}
		inflight = append(inflight, st)
	}
	for id := range s.receivedQoS2 {
		if _, forwarding := s.qos2Forwarding[id]; !forwarding {
			received = append(received, id)
		}
	}
	s.mu.Unlock()
	sort.Slice(received, func(i, j int) bool { return received[i] < received[j] })
	return inflight, received, unrecorded, pending
}

// withdrawnLocked is the withdrawn identifiers for the session record, in
// identifier order. Called with s.mu held.
func (s *session) withdrawnLocked() []sessionstore.Withdrawn {
	var out []sessionstore.Withdrawn
	for id, w := range s.withdrawn {
		out = append(out, sessionstore.Withdrawn{ID: id, Owed: w.owed, Age: s.attaches - w.madeAt})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// restoreWithdrawn puts back the withdrawn identifiers a claim found. The
// session is new, so its attach count is set to a base that leaves room for
// each entry's age; the connection that restores them then attaches, as for a
// session that never left memory. The send-quota slot a withdrawal held died
// with its connection (MQTT-5.0 §4.9), so none is restored.
func (s *session) restoreWithdrawn(ws []sessionstore.Withdrawn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	const base = 2
	if s.attaches < base {
		s.attaches = base
	}
	for _, w := range ws {
		if w.Age >= base {
			continue
		}
		if _, inflight := s.inflight[w.ID]; inflight {
			continue
		}
		s.withdrawn[w.ID] = withdrawal{madeAt: s.attaches - w.Age, owed: w.Owed}
	}
}

// heldBlobs is the payload keys the session clientID, if this broker holds it,
// names in memory: its in-flight entries' payloads and the spilled chunks its
// last record named. The store sweep reads them (sessionstore.Store.held).
func (b *Broker) heldBlobs(clientID string) ([]string, bool) {
	s := b.peekSession(clientID)
	if s == nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := append([]string(nil), s.spillKeys...)
	keys = append(keys, s.deliveredKeys...)
	for _, o := range s.inflight {
		if o.blobKey != "" {
			keys = append(keys, o.blobKey)
		}
	}
	return keys, true
}

// blobsStale reports whether a payload this session keeps in the payload bucket
// is due to be written again, which a checkpoint does even when nothing else has
// moved: an unacknowledged message can stay unacknowledged for longer than the
// bucket keeps its payload.
func (s *session) blobsStale(store *sessionstore.Store) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, o := range s.inflight {
		if o.blobKey != "" && store.BlobStale(o.blobAt) {
			return true
		}
	}
	return len(s.spillKeys) > 0 && store.BlobStale(s.spillAt) ||
		len(s.deliveredKeys) > 0 && store.BlobStale(s.deliveredKeysAt)
}

// spillInto makes rec fit one value, keeping what it can in spilled values
// (sessionstore.Store.SpillRecord), and returns how many in-flight entries were left
// out.
func (s *session) spillInto(store *sessionstore.Store, rec *sessionstore.Record) (lost int, err error) {
	s.spillDeliveredInto(store, rec)
	// The chunks the last record named are written again only when their
	// payloads are about to expire; until then a chunk that did not change is
	// named, not written.
	s.mu.Lock()
	var known map[string]struct{}
	if len(s.spillKeys) > 0 && !store.BlobStale(s.spillAt) {
		known = make(map[string]struct{}, len(s.spillKeys))
		for _, k := range s.spillKeys {
			known[k] = struct{}{}
		}
	}
	s.spillReused = known != nil
	s.mu.Unlock()
	return store.SpillRecordReusing(rec, store.ValueLimit(), known)
}

// commitSpill notes that rec, now written, names its spilled values as of
// wroteAt, and deletes those an earlier record named that this one does not.
func (s *session) commitSpill(store *sessionstore.Store, rec *sessionstore.Record, wroteAt time.Time) {
	s.commitDeliveredSpill(store, rec, wroteAt)
	s.mu.Lock()
	old := s.spillKeys
	// Chunks carried over from the last record were written then, not now, so
	// the oldest write time stays until a pass rewrites them all.
	if !s.spillReused || len(old) == 0 {
		s.spillAt = wroteAt
	}
	s.spillKeys = rec.Spill
	s.mu.Unlock()
	named := make(map[string]struct{}, len(rec.Spill))
	for _, k := range rec.Spill {
		named[k] = struct{}{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionstore.OpTimeout) // for all of them
	defer cancel()
	for _, k := range old {
		if _, still := named[k]; still {
			continue
		}
		_ = store.DeleteBlob(ctx, k) // the bucket's TTL removes what this cannot
	}
}

// retireBlobLocked notes that the payload an entry kept in the payload bucket is no
// longer needed. It is removed by reapBlobs once a record that does not name it
// has been written. s.mu is held.
func (s *session) retireBlobLocked(o *outbound) {
	if o.blobKey != "" {
		s.deadBlobs = append(s.deadBlobs, o.blobKey)
		o.blobKey = ""
	}
}

// reapBlobs deletes the payloads of entries that have completed, after a record
// that no longer names them was written. A key an entry holds again (the same
// message, with the same identifier, sent again) is kept. A failed delete is
// tried again at the next checkpoint, and the bucket's TTL removes the payload if
// none succeeds. persistMu is held, which is what keeps a payload from being
// written between the check and the delete.
func (s *session) reapBlobs(store *sessionstore.Store) {
	s.mu.Lock()
	dead := s.deadBlobs
	s.deadBlobs = nil
	held := make(map[string]struct{}, len(s.inflight))
	for _, o := range s.inflight {
		if o.blobKey != "" {
			held[o.blobKey] = struct{}{}
		}
	}
	s.mu.Unlock()
	var failed []string
	ctx, cancel := context.WithTimeout(context.Background(), sessionstore.OpTimeout) // for all of them
	defer cancel()
	for _, key := range dead {
		if _, still := held[key]; still {
			continue
		}
		if err := store.DeleteBlob(ctx, key); err != nil {
			failed = append(failed, key)
		}
	}
	if len(failed) > 0 {
		s.mu.Lock()
		s.deadBlobs = append(s.deadBlobs, failed...)
		s.mu.Unlock()
	}
}

// pendingBlob is an in-flight entry whose PUBLISH is to be written to the
// payload bucket before the record that names it.
type pendingBlob struct {
	index int
	o     *outbound
	raw   []byte
}

// stashBlobs writes the payloads in pending and names them in rec.Inflight. An
// entry whose payload could not be written is dropped from the record, as one
// too large to keep always was, and counted in the result.
//
// Each payload has a deadline of its own: they are up to a value each, and one
// budget for all of them would let a few starve the record write that follows.
func (s *session) stashBlobs(store *sessionstore.Store, rec *sessionstore.Record, pending []pendingBlob) (unrecorded int, err error) {
	if len(pending) == 0 {
		return 0, nil
	}
	drop := make(map[int]struct{})
	// One bound for all of them: a store that answers nothing would otherwise cost
	// sessionOpTimeout for each payload, and finish and awayFloor wait for this.
	// Past it the rest fail at once and are counted as unrecorded.
	ctx, cancel := context.WithTimeout(context.Background(), sessionstore.OpTimeout)
	defer cancel()
	for _, p := range pending {
		wroteAt := time.Now()
		key, perr := store.PutBlob(ctx, sessionstore.BlobOwner(s.clientID), p.raw)
		if perr != nil {
			err = perr
			drop[p.index] = struct{}{}
			continue
		}
		rec.Inflight[p.index].Blob, rec.Inflight[p.index].BlobAt = key, wroteAt
		s.mu.Lock()
		p.o.blobKey, p.o.blobAt = key, wroteAt
		s.mu.Unlock()
	}
	if len(drop) > 0 {
		kept := rec.Inflight[:0]
		for i, st := range rec.Inflight {
			if _, gone := drop[i]; !gone {
				kept = append(kept, st)
			}
		}
		rec.Inflight = kept
	}
	return len(drop), err
}

// encodeStorable encodes the PUBLISH of an in-flight message that has no copy
// in the offline queue, as it should be resent: the DUP flag is the resend's to
// set. It reports false for a message that cannot be encoded.
func encodeStorable(o *outbound) ([]byte, bool) {
	if o.publish == nil {
		return nil, false
	}
	p := *o.publish
	p.Dup = false
	raw, err := packet.Encode(&p)
	if err != nil {
		return nil, false
	}
	return raw, true
}

// restoreReceivedQoS2 puts back the identifiers of QoS 2 PUBLISH packets the
// previous broker had received and not released.
func (s *session) restoreReceivedQoS2(ids []uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		s.receivedQoS2[id] = struct{}{}
	}
}

// restoreInflight puts back one unacknowledged message. sendSeq is advanced as
// for a send, so the entries are resent in the order they are restored in.
func (s *session) restoreInflight(o *outbound) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.inflight[o.packetID]; dup {
		return
	}
	s.sendSeq++
	o.seq = s.sendSeq
	s.inflight[o.packetID] = o
}

// spillDeliveredInto moves the delivered ids rec cannot carry in its value to
// chunks in the payload bucket, named in rec.DeliveredSpill, and returns how many
// ids it could not keep. A record that lost any carries no replay cursor, which
// promises every id above it (sessionstore.Store.spillDelivered).
func (s *session) spillDeliveredInto(store *sessionstore.Store, rec *sessionstore.Record) (lost int) {
	s.mu.Lock()
	var known map[string]struct{}
	if len(s.deliveredKeys) > 0 && !store.BlobStale(s.deliveredKeysAt) {
		known = make(map[string]struct{}, len(s.deliveredKeys))
		for _, k := range s.deliveredKeys {
			known[k] = struct{}{}
		}
	}
	s.deliveredReused = known != nil
	s.mu.Unlock()
	return store.SpillDelivered(rec, store.ValueLimit(), known)
}

// commitDeliveredSpill is commitSpill for the chunks of delivered ids: it notes
// the chunks rec, now written, names, and deletes those an earlier record named
// that this one does not.
func (s *session) commitDeliveredSpill(store *sessionstore.Store, rec *sessionstore.Record, wroteAt time.Time) {
	rec.DeliveredOver = nil
	s.mu.Lock()
	old := s.deliveredKeys
	if !s.deliveredReused || len(old) == 0 {
		s.deliveredKeysAt = wroteAt
	}
	s.deliveredKeys = rec.DeliveredSpill
	s.mu.Unlock()
	named := make(map[string]struct{}, len(rec.DeliveredSpill))
	for _, k := range rec.DeliveredSpill {
		named[k] = struct{}{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionstore.OpTimeout) // for all of them
	defer cancel()
	for _, k := range old {
		if _, still := named[k]; !still {
			_ = store.DeleteBlob(ctx, k) // the bucket's TTL removes what this cannot
		}
	}
}

// adoptDeliveredSpill notes the chunks a restored record named, so that the
// first record written without them deletes them. They count as stale: the first
// write names them again with a fresh age.
func (s *session) adoptDeliveredSpill(keys []string) {
	s.mu.Lock()
	s.deliveredKeys, s.deliveredKeysAt = keys, time.Time{}
	s.mu.Unlock()
}
