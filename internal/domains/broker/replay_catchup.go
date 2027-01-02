package broker

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
)

// Catching up from the offline queue.
//
// A connection holds at most deliveryQueueDepth messages waiting for its
// client. A client slower than its publishers reaches that, and the broker
// used to drop what came next, QoS 1 and 2 included [MQTT-4.1.0-1],
// [MQTT-4.5.0-1]. With the offline queue on, every QoS 1 and 2 message that
// passed through a broker has a copy in the queue stream, and its live copy
// carries the copy's sequence. So a connection that cannot take a message
// stops taking live ones at all, notes the lowest sequence it turned away, and
// its delivery goroutine reads from the stream from there: the client gets
// everything, in stream order, at its own pace, and nothing is held in memory
// for it but the stream position.
//
// While behind, every live copy with a sequence is turned away, so nothing
// newer can overtake what is being read from the stream [MQTT-4.6.0-6]. A
// round reads up to the stream's end as it was when the round began; the copies
// turned away meanwhile set up the next round. When a round ends with nothing
// turned away during it, the connection goes back to live delivery, and a live
// copy of something a round already delivered is recognised by its id and
// skipped.
//
// If the connection ends while behind, the same positions say where the next
// one starts: awayFloor hands the session the lowest sequence the client was
// owed and did not get, and the resume replay starts there.
//
// Messages without a queued copy (QoS 0, or published straight onto NATS, or
// with the queue off) are dropped when the client is this far behind, as
// before; QoS 0 is at most once.

// enqueueQueued is enqueue for a message whose copy is in the queue stream. It
// runs on a NATS dispatcher goroutine and does not block.
func (c *conn) enqueueQueued(d *delivery) {
	c.placeQueued(d)
	// After the copy is where owedFloor finds it, so the replay cursor either
	// stopped below it or sees it here (replay_cursor.go).
	c.sess.noteLiveCopy(d.seq, d.id)
}

func (c *conn) placeQueued(d *delivery) {
	c.catchMu.Lock()
	if c.isClosed() {
		// The connection has ended but the session has not yet let go of it, so
		// the live copy still comes here. Nothing will send it, and it must not
		// be left to a select between a queue with room and a closed done, which
		// drops it half the time: a later message that does reach the queue sets
		// the replay's start above it. Noting it as owed makes awayFloor start
		// the replay at or before it, if that has not run yet; if it has, the
		// session notes it for the absence it is recording.
		c.noteOwedLocked(d.seq)
		c.catchMu.Unlock()
		c.lateOnEndedConn(d)
		return
	}
	defer c.catchMu.Unlock()
	if !c.behind {
		// Counted before it is queued, so a checkpoint never sees it in neither.
		c.pending.add(d.seq)
		select {
		case c.deliveries <- d:
			c.activity.Add(1)
			return
		case <-c.done:
			// Ended since the check above.
			c.pending.remove(d.seq)
			c.noteOwedLocked(d.seq)
			go c.lateOnEndedConn(d)
			return
		default:
			c.pending.remove(d.seq)
		}
		c.behind = true
		c.logger.Info("client is not keeping up; catching up from the offline queue",
			"topic", d.topic, "queue_depth", deliveryQueueDepth)
	}
	c.noteOwedLocked(d.seq)
	select {
	case c.catchup <- struct{}{}:
	default:
	}
}

// lateOnEndedConn hands the session a live copy that reached this ended
// connection, or the connection that has since replaced it.
func (c *conn) lateOnEndedConn(d *delivery) {
	if c.sess == nil {
		return
	}
	successor, persist := c.sess.lateCopy(c, d.seq, d.id)
	if persist {
		go c.broker.persistLateCopy(c.sess)
	}
	if successor != nil {
		successor.enqueue(d)
	}
}

// noteOwedLocked records seq as owed to the client and not sent, so the stream
// is read from it or from something lower. catchMu is held.
func (c *conn) noteOwedLocked(seq uint64) {
	if c.fromSeq == 0 || seq < c.fromSeq {
		c.fromSeq = seq
	}
}

// catchUp runs on the delivery goroutine. It first sends what was already
// waiting, which is all older than anything turned away, then reads the stream
// from the lowest sequence turned away, round after round, until a round turns
// nothing away.
func (c *conn) catchUp() error {
	q := c.broker.queue.Load()
	if q == nil {
		return nil
	}
	sent := map[uint64]bool{}
	if err := c.drainDeliveries(sent); err != nil {
		return err
	}
	c.replayedBefore, c.replayed = c.replayed, make(map[string]bool)
	if err := c.catchUpHoles(q, sent); err != nil {
		return err
	}

	for {
		c.catchMu.Lock()
		if c.held {
			// The broker is off NATS and its reconnect has not said where the
			// read starts: a round now would send newer copies before what the
			// drop lost. releaseLive wakes the loop again.
			c.catchMu.Unlock()
			return nil
		}
		from, owedOnly := c.fromSeq, c.owedOnly
		c.fromSeq, c.owedOnly = 0, false
		if from == 0 {
			c.behind = false
			c.catchMu.Unlock()
			return nil
		}
		c.streamNext.Store(from)
		c.catchMu.Unlock()

		reconnects := c.natsReconnects()
		delivered := c.sess.deliveredIDs()
		ctx, cancel := c.streamContext()
		var deliverErr error
		handle := func(msg *nats.Msg) {
			if deliverErr != nil || c.isClosed() {
				return
			}
			seq := natsmsg.QueueSeq(msg)
			id := natsmsg.ID(msg)
			if id != "" && !delivered[id] && !c.wasReplayed(id) && !sent[seq] {
				deliverErr = c.deliverQueuedOwed(id, msg, owedOnly)
			}
			// Not once the connection has ended: deliver then returns without
			// sending, and the message has not been handled.
			if deliverErr == nil && !c.isClosed() {
				c.streamNext.Store(seq + 1)
			}
		}
		// The NATS connection can be healthy again before the stream or
		// consumer is ready. Retry from the first unhandled sequence, keeping
		// live copies behind this round. A new disconnect still hands the
		// position back to the reconnect watcher via retryAfterDrop.
		stop := func() bool {
			return deliverErr != nil || !c.broker.opts.ReconnectCatchUp ||
				!c.broker.nc.IsConnected() || c.natsReconnects() != reconnects
		}
		filters := replayRead(q, c.sess.subscriptions())
		_, err := c.readWithProgress(ctx, stop, c.streamNext.Load, func() (uint64, error) {
			return q.ReplaySeq(ctx, c.streamNext.Load(), filters, handle)
		})
		cancel()
		if deliverErr != nil {
			return deliverErr
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			if c.retryAfterDrop(reconnects, from, owedOnly) {
				return nil
			}
			return err
		}
		if err == nil {
			c.streamNext.Store(0)
		}
	}
}

// catchUpHoles sends the session's replay-cursor holes, each read by its sequence and in order,
// before the stream read: a hole is a message the session is owed that lies below the cursor, so
// the read from the catch-up's start (which the cursor floors) never meets it. Without this it
// waited for the next resume. A failed read leaves the holes for that resume.
func (c *conn) catchUpHoles(q *queue.Queue, sent map[uint64]bool) error {
	c.catchMu.Lock()
	want := c.withHoles && !c.held
	if want {
		c.withHoles = false
	}
	c.catchMu.Unlock()
	if !want {
		return nil
	}
	cur, ok := c.sess.cursorForReplay()
	if !ok || len(cur.holes) == 0 {
		return nil
	}
	delivered := c.sess.deliveredIDs()
	ctx, cancel := c.streamContext()
	defer cancel()
	var deliverErr error
	_, err := c.replayHoles(ctx, q, cur, func(msg *nats.Msg) {
		if deliverErr != nil || c.isClosed() {
			return
		}
		seq, id := natsmsg.QueueSeq(msg), natsmsg.ID(msg)
		if id != "" && !delivered[id] && !c.wasReplayed(id) && !sent[seq] {
			deliverErr = c.deliverQueuedOwed(id, msg, false)
		}
	})
	if deliverErr != nil {
		return deliverErr
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		c.logger.Warn("could not send the replay cursor's holes while catching up; they wait for the next resume",
			"client_id", c.sess.clientID, "error", err)
	}
	return nil
}

// natsReconnects is how many times the broker's NATS connection has
// reconnected, read only when Options.ReconnectCatchUp is on (0 otherwise).
func (c *conn) natsReconnects() uint64 {
	if !c.broker.opts.ReconnectCatchUp {
		return 0
	}
	return c.broker.nc.Stats().Reconnects
}

// retryAfterDrop keeps a catch-up round that failed because the NATS
// connection dropped while it read, with Options.ReconnectCatchUp: the round's
// position is owed again, and the reconnect's releaseLive wakes the loop (or
// already has: its signal waits in the channel). Without the option, or when
// the connection stayed up, the failure ends the connection as before.
func (c *conn) retryAfterDrop(reconnects, from uint64, owedOnly bool) bool {
	if !c.broker.opts.ReconnectCatchUp ||
		c.broker.nc.IsConnected() && c.broker.nc.Stats().Reconnects == reconnects {
		return false
	}
	at := c.streamNext.Load()
	if at == 0 {
		at = from
	}
	c.catchMu.Lock()
	c.noteOwedLocked(at)
	c.owedOnly = c.owedOnly || owedOnly
	c.catchMu.Unlock()
	c.streamNext.Store(0)
	c.logger.Debug("a catch-up read was cut by a NATS reconnect; it starts again after it", "from_seq", at)
	return true
}

// streamContext is the context for reading the queue stream. It has no
// deadline: a read goes at the client's pace, which is the point, and ends with
// the connection.
func (c *conn) streamContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-c.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// isClosed reports whether the connection has been closed.
func (c *conn) isClosed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// deliverTracked is deliver for a message taken off the connection's queue,
// noting its sequence while it is being sent: if the connection ends meanwhile,
// the message may not have gone out.
func (c *conn) deliverTracked(d *delivery) error {
	c.inHand.Store(d.seq)
	c.pending.remove(d.seq)
	err := c.deliver(d)
	select {
	case <-c.done:
		// Left set: deliver returns nil when the connection ended while it
		// waited for room. A replay sending it again is stopped by its id if it
		// did go out.
	default:
		c.inHand.Store(0)
	}
	return err
}

// awayFloor says where a replay for this connection's session should start,
// once the connection has ended. Instead of a time it names the lowest queue
// sequence the client was owed and did not get: a message waiting in the
// connection's queue, the one being sent, the position of a stream read in
// progress, or the lowest message a catch-up turned away. A client minutes
// behind when its network failed gets those minutes back.
//
// Only a sequence that was never delivered, or whose delivery is recorded by
// id (session.noteDelivered keeps those near the newest sequence), can be
// replayed from: starting earlier would send a delivered QoS 2 message twice.
// A session with a stored record has the sequence and those ids written into it
// on release (sessionstore.Record.AwayFromSeq, Delivered), so a restored session
// rewinds the same way.
func (c *conn) awayFloor() away {
	a := away{at: time.Now()}
	if !c.loopStarted.Load() {
		return a
	}
	c.close()
	<-c.loopDone

	if r := c.resume.Load(); r != nil && c.streamNext.Load() == 0 {
		// The resume replay never handled a message: what it was owed is still
		// owed, from the time it was to start at.
		return *r
	}
	lowest := func(seq uint64) {
		if seq != 0 && (a.fromSeq == 0 || seq < a.fromSeq) {
			a.fromSeq = seq
		}
	}
	lowest(c.inHand.Load())
	lowest(c.streamNext.Load())
	c.catchMu.Lock()
	lowest(c.fromSeq)
	c.catchMu.Unlock()
	for {
		select {
		case d := <-c.deliveries:
			lowest(d.seq)
			continue
		default:
		}
		break
	}
	return a
}

// drainDeliveries sends everything already waiting for the client, recording
// the stream sequence of each so the stream read does not send it again. A
// message that was waiting can have a higher sequence than one turned away,
// because two publishers' live copies need not arrive in sequence order.
func (c *conn) drainDeliveries(sent map[uint64]bool) error {
	for {
		select {
		case <-c.done:
			return nil
		default:
		}
		select {
		case d := <-c.deliveries:
			if d.id != "" && c.wasReplayed(d.id) {
				c.pending.remove(d.seq)
				continue
			}
			if d.sub != nil && !d.sub.wanted() {
				c.pending.remove(d.seq)
				continue
			}
			if d.seq != 0 {
				sent[d.seq] = true
			}
			if err := c.deliverTracked(d); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

// wasReplayed reports whether the message with this id was delivered from the
// queue stream by this connection, in this catch-up or the one before.
func (c *conn) wasReplayed(id string) bool {
	return c.replayed[id] || c.replayedBefore[id]
}
