package broker

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// Catching up after the broker's NATS connection comes back
// (Options.ReconnectCatchUp).
//
// A broker without a NATS connection has no interest on the server, so a live
// copy published meanwhile reaches none of its sessions. Its queue copy is in
// the stream, stored before the live copy was published (queue.Queue.keep).
// So the drop holds every connected session's live QoS 1 and 2 copies back, as
// a catch-up turns them away (replay_catchup.go), and the reconnect starts each
// session's catch-up at the first message stored OfflineQueueRewind before the
// drop (a live copy can still be on its way when the connection goes), or at
// the one after the newest the broker had seen, if lower (a server that died
// behind an open socket is noticed only when the pings fail). The catch-up
// starts no lower than the session can read without sending a message twice
// (session.catchUpFloor), and sends a subscription only what was stored after
// it was made (subscription.since). It skips what the session delivered by id, so the
// rewind sends nothing twice, and reads in stream order up to the copies held
// back, so nothing newer overtakes what was missed [MQTT-4.6.0-5].
//
// Nothing here changes a session that is away: its resume replays as before.

// natsWatch is the broker's record of its NATS connection being down.
type natsWatch struct {
	mu sync.Mutex
	// lostAt is when the connection dropped; zero while it is up or once a
	// reconnect has started the sessions' catch-up.
	lostAt time.Time
	// seenAt is the highest queue sequence the broker had stored or been
	// handed a live copy of when the connection dropped (queue.Queue.seen).
	// A dead server can go unnoticed until the pings fail, minutes later and
	// past the rewind; nothing above seenAt reached the broker live, so the
	// catch-up starts at or below the one after it too.
	seenAt uint64
	// gen counts drops, so a catch-up computed for one is not applied after
	// another.
	gen uint64
	// prevDisconnect and prevReconnect are the handlers the connection had
	// before the broker chained its own; they are called after it and put back
	// on Close.
	prevDisconnect nats.ConnErrHandler
	prevReconnect  nats.ConnHandler
	prevError      nats.ErrHandler
	// slowTimer starts the catch-up once no slow-consumer error has come for slowSettle.
	slowTimer *time.Timer
}

// slowSettle is how long after the last slow-consumer error the catch-up starts: nats.go reports
// an overflow once per episode, when the first copy is dropped, and the handler is still behind.
const slowSettle = 1500 * time.Millisecond

// watchReconnects chains the broker's handlers onto its NATS connection's.
func (b *Broker) watchReconnects() {
	w := &b.natsWatch
	w.prevDisconnect, w.prevReconnect = b.nc.Opts.DisconnectedErrCB, b.nc.Opts.ReconnectedCB
	w.prevError = b.nc.Opts.AsyncErrorCB
	b.nc.SetErrorHandler(func(nc *nats.Conn, sub *nats.Subscription, err error) {
		if errors.Is(err, nats.ErrSlowConsumer) {
			b.slowConsumer(sub)
		}
		if w.prevError != nil {
			w.prevError(nc, sub, err)
		}
	})
	b.nc.SetDisconnectErrHandler(func(nc *nats.Conn, err error) {
		b.natsLost()
		if w.prevDisconnect != nil {
			w.prevDisconnect(nc, err)
		}
	})
	b.nc.SetReconnectHandler(func(nc *nats.Conn) {
		b.natsBack()
		if w.prevReconnect != nil {
			w.prevReconnect(nc)
		}
	})
}

// unwatchReconnects puts back the handlers watchReconnects replaced, for a
// connection the caller passed in and keeps.
func (b *Broker) unwatchReconnects() {
	if !b.opts.ReconnectCatchUp || b.ownsNC {
		return
	}
	b.nc.SetDisconnectErrHandler(b.natsWatch.prevDisconnect)
	b.nc.SetReconnectHandler(b.natsWatch.prevReconnect)
	b.nc.SetErrorHandler(b.natsWatch.prevError)
	b.natsWatch.mu.Lock()
	defer b.natsWatch.mu.Unlock()
	if b.natsWatch.slowTimer != nil {
		b.natsWatch.slowTimer.Stop()
	}
}

// slowConsumer runs when nats.go dropped a live copy because a subscription's handler fell
// behind its pending limits. The queue holds the copy, so it is treated as a short drop: live
// copies are held back, and once the errors stop the sessions catch up from the queue.
func (b *Broker) slowConsumer(sub *nats.Subscription) {
	if b.queue.Load() == nil {
		return
	}
	subject := ""
	if sub != nil {
		subject = sub.Subject
	}
	b.logger.Warn("a live subscription fell behind and NATS dropped copies; connected sessions will catch up from the offline queue", "subject", subject)
	b.natsLost()
	w := &b.natsWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.slowTimer != nil {
		w.slowTimer.Stop()
	}
	w.slowTimer = time.AfterFunc(slowSettle, b.natsBack)
}

// connectedConns is every connection currently serving a session.
func (b *Broker) connectedConns() []*conn {
	b.mu.Lock()
	sessions := make([]*session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	b.mu.Unlock()
	conns := make([]*conn, 0, len(sessions))
	for _, s := range sessions {
		if c := s.currentConn(); c != nil {
			conns = append(conns, c)
		}
	}
	return conns
}

// natsLost runs when the NATS connection drops: every connected session holds
// its live copies back until the reconnect says where its catch-up starts.
func (b *Broker) natsLost() {
	q := b.queue.Load()
	if q == nil {
		// No live copy has a queue sequence, so there is nothing to hold.
		return
	}
	w := &b.natsWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.lostAt.IsZero() {
		w.lostAt, w.seenAt = time.Now(), q.Seen.Load()
	}
	w.gen++
	for _, c := range b.connectedConns() {
		c.holdLive()
	}
}

// natsBack runs when the NATS connection is back. Finding where the catch-up
// starts reads the stream, which the handler must not wait for.
func (b *Broker) natsBack() {
	w := &b.natsWatch
	w.mu.Lock()
	at, seen, gen := w.lostAt, w.seenAt, w.gen
	w.mu.Unlock()
	if at.IsZero() {
		return
	}
	// Added under b.mu, where Close sets closed before it waits, so no catch-up starts after the wait.
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.catchUpWG.Add(1)
	b.mu.Unlock()
	go func() {
		defer b.catchUpWG.Done()
		if f := b.catchUpHook.Load(); f != nil {
			(*f)()
		}
		b.catchUpAfterReconnect(at, seen, gen)
	}()
}

// catchUpAfterReconnect finds the first queue sequence stored a rewind before
// the drop, or the one after seen if that is lower, and starts every connected
// session's catch-up there. It tries until it can read the stream (a cluster
// may still be electing its leader), the broker shuts down, or the connection
// drops again, whose reconnect takes over.
func (b *Broker) catchUpAfterReconnect(lostAt time.Time, seen, gen uint64) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-b.shutdown:
			cancel()
		case <-ctx.Done():
		}
	}()
	from, wait := uint64(0), 100*time.Millisecond
	for {
		q := b.queue.Load()
		if q == nil {
			break
		}
		seq, err := q.FirstSeqSince(ctx, lostAt.Add(-q.Window()))
		if err == nil {
			from = seq
			if seen != 0 && seen+1 < from {
				from = seen + 1
			}
			break
		}
		if b.natsWatch.dropped(gen) {
			return
		}
		select {
		case <-b.shutdown:
			return
		case <-time.After(wait):
		}
		b.logger.Warn("could not read the offline queue after reconnecting to NATS; retrying", "error", err)
		wait = min(2*wait, 2*time.Second)
	}
	w := &b.natsWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.gen != gen {
		return
	}
	w.lostAt = time.Time{}
	conns := b.connectedConns()
	for _, c := range conns {
		c.releaseLive(from)
	}
	b.logger.Info("reconnected to NATS; connected sessions catch up from the offline queue",
		"sessions", len(conns), "from_seq", from, "down_for", time.Since(lostAt).Round(time.Millisecond))
}

// dropped reports whether the connection dropped again since drop gen.
func (w *natsWatch) dropped(gen uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.gen != gen
}

// holdLive stops the connection handing its client live QoS 1 and 2 copies:
// they are noted, as a catch-up notes them, and read from the stream once
// releaseLive says where to start.
func (c *conn) holdLive() {
	c.catchMu.Lock()
	defer c.catchMu.Unlock()
	c.held, c.behind = true, true
}

// releaseLive starts the connection's catch-up at from, or at the lowest
// sequence the session can be read from without sending a delivered message
// twice, whichever is higher (session.catchUpFloor). from 0 only lets go.
func (c *conn) releaseLive(from uint64) {
	if from != 0 {
		from = c.sess.catchUpFloor(from)
	}
	c.catchMu.Lock()
	defer c.catchMu.Unlock()
	c.held = false
	if from != 0 && c.broker.queue.Load() != nil {
		c.behind = true
		// The cursor passes what the drop lost without the session having it, as a hole
		// below the catch-up's start, which the read from `from` never meets.
		c.withHoles = true
		c.noteOwedLocked(from)
		// Read from before the drop: a message stored before one of the
		// session's subscriptions was made is not owed to it.
		c.owedOnly = true
	} else if c.fromSeq == 0 {
		c.behind = false
	}
	if c.behind {
		select {
		case c.catchup <- struct{}{}:
		default:
		}
	}
}

// catchUpFloor is from, raised to the lowest queue sequence a read may start
// at without sending a delivered message again [MQTT-4.3.3-2]: the replay
// cursor, which keeps every id above it, or deliveredSeqWindow below the
// highest delivered sequence (session.lateSeqSafeLocked's rule).
func (s *session) catchUpFloor(from uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur.next != 0 {
		return max(from, s.cur.next)
	}
	if s.maxDeliveredSeq > deliveredSeqWindow {
		return max(from, s.maxDeliveredSeq-deliveredSeqWindow)
	}
	return from
}

// versionSlot maps a protocol version to its place in Broker.connected.
func versionSlot(v packet.Version) int {
	switch v {
	case packet.V31:
		return 0
	case packet.V311:
		return 1
	}
	return 2
}

// ConnectedClients counts the clients whose CONNECT was accepted and whose connection is still
// open, by protocol version ("3.1", "3.1.1", "5.0"). A client counts from its CONNACK until its
// connection ends, whether or not its session lives on.
func (b *Broker) ConnectedClients() map[string]int {
	return map[string]int{
		packet.V31.String():  int(b.connected[0].Load()),
		packet.V311.String(): int(b.connected[1].Load()),
		packet.V5.String():   int(b.connected[2].Load()),
	}
}

// NATSConnected reports whether the broker's connection to NATS is up. A health check
// should fail while it is not: the broker keeps accepting MQTT connections without it.
func (b *Broker) NATSConnected() bool {
	return b.nc != nil && b.nc.IsConnected()
}
