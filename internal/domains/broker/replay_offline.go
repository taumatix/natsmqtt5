package broker

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
)

// The offline queue (Options.OfflineQueue).
//
// Core NATS delivers to whoever is subscribed when a message is published and
// keeps nothing, so a session whose client is away misses everything published
// meanwhile. With the queue on, the broker publishes a copy of each QoS 1 and
// QoS 2 message under <prefix>.$queue.<subject>, into a stream of its own. A
// stream on <prefix>.> would overlap the retained stream's <prefix>.$retained.>,
// which JetStream refuses, and the "$" keeps the copies from matching any MQTT
// wildcard subscription [MQTT-4.7.2-1].
//
// When a session resumes, its delivery loop replays from the stream what the
// session's filters match, up to the stream's end, before it starts on live
// deliveries. It starts at the lowest sequence the previous connection had not
// delivered (conn.awayFloor), which can be minutes back for a client that was
// behind, or when there is none from a little before that connection ended.
// The replay has no deadline: it goes at the client's pace. Two sets of
// message ids keep that exactly once: what the previous connection delivered
// (so a rewind does not repeat it), and what the replay delivered (so a live
// copy that arrives late is skipped).

// replayRead is what a replay for subs hands to replay and queue.ReplaySeq: queue.ReplayFilters, or an empty
// non-nil set, which reads nothing, when no subscription is a non-shared one. A shared
// subscription's messages come from its backlog, never from the replay, so such a session has
// nothing to read and would otherwise pay for the whole span.
func replayRead(q *queue.Queue, subs []*subscription) []string {
	if !hasNonShared(subs) {
		return []string{}
	}
	return q.ReplayFilters(unsharedFilters(subs))
}

// unsharedFilters is the Topic Filters of the subscriptions that are not shared.
func unsharedFilters(subs []*subscription) []string {
	var out []string
	for _, sub := range subs {
		if sub.share == "" {
			out = append(out, sub.filter)
		}
	}
	return out
}

// replayHoles hands each of cur's holes to handle, in sequence order, read by
// its sequence: a replay that read the stream from the lowest hole instead paid
// for everything stored above it, once per resume, however long the hole was
// kept. A hole whose copy is gone (the stream's age limit) is skipped, as the
// read from it skipped it. It returns the highest sequence it read.
func (c *conn) replayHoles(ctx context.Context, q *queue.Queue, cur cursorView, handle func(*nats.Msg)) (uint64, error) {
	seqs := make([]uint64, 0, len(cur.holes))
	for seq := range cur.holes {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	var last uint64
	for _, seq := range seqs {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		msg, err := q.Message(ctx, seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return last, err
		}
		handle(msg)
		last = seq
	}
	return last, nil
}

// deliverQueued delivers a message read from the queue stream to each of the
// session's non-shared subscriptions it matches, and records it as replayed so
// its live copy, arriving late, is skipped. It runs on the delivery goroutine.
func (c *conn) deliverQueued(id string, msg *nats.Msg) error {
	return c.deliverQueuedOwed(id, msg, false)
}

// deliverQueuedOwed is deliverQueued; with owedOnly it also skips a
// subscription made after the message was stored (subscription.since), for a
// read that starts before the session's subscriptions may have existed.
func (c *conn) deliverQueuedOwed(id string, msg *nats.Msg, owedOnly bool) error {
	qos, _, _, _ := natsmsg.Decode(msg)
	if qos == packet.QoS0 {
		return nil
	}
	subject, ok := topic.TrimPrefix(c.broker.opts.SubjectPrefix, msg.Subject)
	if !ok || c.broker.codec.Hidden(subject) {
		return nil
	}
	name := c.broker.codec.SubjectToName(subject)
	matched := false
	for _, sub := range c.sess.subscriptions() {
		if sub.share != "" || !topic.Match(sub.filter, name) {
			// A shared subscription's messages come from its own backlog
			// (shared.go), to whichever connected member pulls them.
			continue
		}
		if since := sub.since.Load(); owedOnly && since != sinceUnknown && natsmsg.QueueSeq(msg) <= since {
			continue
		}
		d := c.deliveryFor(sub, name, msg)
		if d == nil || d.qos == packet.QoS0 {
			continue
		}
		matched = true
		if err := c.deliver(d); err != nil {
			return err
		}
	}
	if matched {
		c.replayed[id] = true
	}
	return nil
}

// A resume whose queue read fails is read again while the client stays
// connected, from the first retry after readRetryFirst and doubling to
// readRetryMax, for at most readRetryFor in all. Re-reading is safe: the ids
// already sent are skipped, and the cursor or rewind a read starts from is not
// moved by one that failed. Past the limit the read gives up as it always did, so
// a queue that stays broken does not hold live messages back for ever.
const (
	readRetryFirst = 250 * time.Millisecond
	readRetryMax   = 5 * time.Second
	readRetryFor   = 30 * time.Second
)

// readUntilDone runs read until it succeeds, the connection ends, stop reports
// a delivery error, or readRetryFor has passed. Cancellation and a closed
// connection end it with the error read gave.
func (c *conn) readUntilDone(ctx context.Context, stop func() bool, read func() (uint64, error)) (uint64, error) {
	return c.readWithProgress(ctx, stop, nil, read)
}

// A resume has its original fixed retry window. During catch-up, each
// uninterrupted run of failures gets its own window. A slow client can
// spend longer than readRetryFor acknowledging a successful batch.
func (c *conn) readWithProgress(ctx context.Context, stop func() bool, progress func() uint64, read func() (uint64, error)) (uint64, error) {
	var deadline time.Time
	if progress == nil {
		deadline = time.Now().Add(readRetryFor)
	}
	var previous uint64
	wait := readRetryFirst
	for {
		last, err := read()
		if err == nil || errors.Is(err, context.Canceled) || stop() || c.isClosed() {
			return last, err
		}
		if progress != nil {
			if next := progress(); deadline.IsZero() || next > previous {
				previous = next
				deadline = time.Now().Add(readRetryFor)
				wait = readRetryFirst
			}
		}
		if time.Now().Add(wait).After(deadline) {
			return last, err
		}
		c.logger.Warn("reading the offline queue failed; reading again",
			"client_id", c.sess.clientID, "error", err, "in", wait)
		select {
		case <-ctx.Done():
			return last, err
		case <-time.After(wait):
		}
		// A disconnect during backoff hands the unfinished read back to
		// the reconnect watcher, even if the next pull would succeed.
		if stop() || c.isClosed() || ctx.Err() != nil {
			return last, err
		}
		wait = min(wait*2, readRetryMax)
	}
}

// replayOffline delivers what the queue holds for this session since its last
// connection ended. It runs on the delivery goroutine, after retransmit and
// before the live loop, which is what keeps queued messages ahead of live ones
// [MQTT-4.6.0-5].
func (c *conn) replayOffline() error {
	// Whatever way this returns, the position the connection was resumed with has
	// been taken, and the checkpoint may start replacing it.
	defer c.markPositioned()
	q := c.broker.queue.Load()
	if q == nil {
		return nil
	}
	c.sess.awaitPredecessor(c)
	a, ok := c.sess.takeAway()
	if !ok {
		return nil
	}
	c.resume.Store(&a)
	c.markPositioned()

	// No deadline: the replay goes at the client's pace, as a catch-up does,
	// and ends with the connection.
	ctx, cancel := c.streamContext()
	defer cancel()
	if cur, ok := c.sess.cursorForReplay(); ok {
		last, err := q.LastSeq(ctx)
		if err == nil && cur.next <= last+1 {
			return c.replayFromCursor(ctx, q, cur)
		}
		if err == nil {
			// The stream ends below the cursor: it was purged or made again, and
			// the sequences the cursor names are not the ones it counted.
			c.logger.Warn("the offline queue restarted below the session's replay cursor; "+
				"replaying from the time rewind", "client_id", c.sess.clientID)
			c.sess.dropCursor()
		}
	}
	since := a.at.Add(-c.sess.window())
	rewindable := !a.restored
	if a.restored && !a.rewoundTo.IsZero() {
		// The record names how far back its delivered ids reach, so the rewind
		// is as safe as one held in memory.
		since, rewindable = a.rewoundTo, true
	} else if a.restored {
		// Restored from the session store with no replay sequence in the
		// record (one written before it held them, or a connection that
		// delivered everything): the ids delivered before the release are not
		// known, so a rewind could deliver a message twice, which QoS 2
		// forbids. A message lost in the moments the connection was going
		// down is the cost.
		since = a.at
	}
	delivered := c.sess.deliveredIDs()

	var deliverErr error
	var first uint64 // the lowest sequence handled, where a cursor may start
	read := 0
	handle := func(msg *nats.Msg) {
		if deliverErr != nil || c.isClosed() {
			return
		}
		read++
		if first == 0 {
			first = natsmsg.QueueSeq(msg)
		}
		id := natsmsg.ID(msg)
		if id != "" && !delivered[id] && !c.wasReplayed(id) {
			deliverErr = c.deliverQueued(id, msg)
		}
		if deliverErr == nil && !c.isClosed() {
			c.streamNext.Store(natsmsg.QueueSeq(msg) + 1)
		}
	}
	// A live copy that reached the session after its connection ended names a
	// message the queue stored before then, however long ago: the replay starts
	// at or below it [MQTT-4.4.0-1]. The time start already reaches it when it
	// was stored after that.
	fromSeq := a.fromSeq
	if a.lateSeq != 0 && (fromSeq == 0 || a.lateSeq < fromSeq) &&
		!(fromSeq == 0 && q.StoredAfter(ctx, a.lateSeq, since)) {
		fromSeq = a.lateSeq
	}
	filters := replayRead(q, c.sess.subscriptions())
	var err error
	var last uint64
	byTime := fromSeq == 0 || (rewindable && q.StoredAfter(ctx, fromSeq, since))
	if byTime {
		c.sess.pinForReplay(1)
	} else {
		c.sess.pinForReplay(fromSeq)
	}
	stop := func() bool { return deliverErr != nil }
	if fromSeq != 0 && byTime {
		// The sequence is the lowest message the connection knew it owed. A
		// message stored before it, whose live copy was still on its way when
		// the connection ended, is owed too and has no sequence to name: a live
		// copy reaching an ended connection is dropped. So the replay starts
		// from the rewind time instead, which is earlier, and the ids of what
		// the connection delivered since then (the session keeps them for as
		// long as this rewind reaches) stop it sending those again. Position is
		// left unset until a message is handled, so a connection that ends
		// first hands the same absence on (awayFloor).
		last, err = c.readUntilDone(ctx, stop, func() (uint64, error) { return q.Replay(ctx, since, filters, handle) })
	} else if fromSeq != 0 {
		c.streamNext.Store(fromSeq)
		last, err = c.readUntilDone(ctx, stop, func() (uint64, error) { return q.ReplaySeq(ctx, fromSeq, filters, handle) })
	} else {
		last, err = c.readUntilDone(ctx, stop, func() (uint64, error) { return q.Replay(ctx, since, filters, handle) })
	}
	complete := err == nil && deliverErr == nil && !c.isClosed()
	c.logger.Debug("read the offline queue for a resume", "client_id", c.sess.clientID,
		"by_time", byTime, "since", since, "from_seq", fromSeq, "stream_last", last, "read", read,
		"sent", len(c.replayed), "error", err)
	if !complete {
		c.sess.unpin()
	}
	if deliverErr != nil {
		return deliverErr
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		c.logger.Warn("replaying the offline queue failed; what it held is lost for this session",
			"client_id", c.sess.clientID, "error", err)
	}
	if err == nil || !errors.Is(err, context.Canceled) {
		c.resume.Store(nil)
		c.streamNext.Store(0)
	}
	if complete {
		// Read to the stream's end: the session can have a cursor from here on.
		start := first
		if !byTime {
			start = fromSeq
		} else if start == 0 {
			start = last + 1
		}
		c.replayedTo(cursorView{}, false, start, last)
	}
	if n := len(c.replayed); n > 0 {
		c.logger.Info("delivered messages queued while the client was away",
			"client_id", c.sess.clientID, "count", n)
	}
	return nil
}

// replayFromCursor is replayOffline for a session with a replay cursor: it
// reads each hole by its sequence and the stream from the cursor, and sends the holes and whatever
// at or above the cursor the session has no id for [MQTT-4.4.0-1]. Below the
// cursor everything else was sent or never owed, so a copy that never reached
// a connection, however long ago it was stored, is found, and one sent long ago
// is not sent again [MQTT-4.3.3-2].
func (c *conn) replayFromCursor(ctx context.Context, q *queue.Queue, cur cursorView) error {
	delivered := c.sess.deliveredIDs()
	start := cur.start()
	var deliverErr error
	read := 0
	handle := func(msg *nats.Msg) {
		if deliverErr != nil || c.isClosed() {
			return
		}
		read++
		seq, id := natsmsg.QueueSeq(msg), natsmsg.ID(msg)
		_, hole := cur.holes[seq]
		if (hole || seq >= cur.next) && id != "" && !delivered[id] && !c.wasReplayed(id) {
			deliverErr = c.deliverQueued(id, msg)
		}
		if deliverErr == nil && !c.isClosed() {
			c.streamNext.Store(seq + 1)
		}
	}
	c.streamNext.Store(start)
	last, err := c.readUntilDone(ctx, func() bool { return deliverErr != nil }, func() (uint64, error) {
		last, err := c.replayHoles(ctx, q, cur, handle)
		if err == nil && deliverErr == nil && !c.isClosed() {
			var to uint64
			to, err = q.ReplaySeq(ctx, cur.next, replayRead(q, c.sess.subscriptions()), handle)
			last = max(last, to)
		}
		return last, err
	})
	complete := err == nil && deliverErr == nil && !c.isClosed()
	c.logger.Debug("read the offline queue for a resume from its cursor", "client_id", c.sess.clientID,
		"cursor", cur.next, "holes", len(cur.holes), "stream_last", last, "read", read,
		"sent", len(c.replayed), "error", err)
	if deliverErr != nil {
		return deliverErr
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		c.logger.Warn("replaying the offline queue failed; what it held is lost for this session",
			"client_id", c.sess.clientID, "error", err)
	}
	if err == nil || !errors.Is(err, context.Canceled) {
		c.resume.Store(nil)
		c.streamNext.Store(0)
	}
	if complete {
		c.replayedTo(cur, true, start, last)
	}
	if n := len(c.replayed); n > 0 {
		c.logger.Info("delivered messages queued while the client was away",
			"client_id", c.sess.clientID, "count", n)
	}
	return nil
}
