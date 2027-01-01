package broker

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
	"github.com/taumatix/natsmqtt5/internal/domains/retained"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
	"github.com/taumatix/natsmqtt5/internal/domains/willstore"
)

// Broker is an MQTT v5 broker backed by a NATS server. Create one with New,
// run it with Serve, and release its resources with Close.
//
// A Broker is safe for concurrent use.
type Broker struct {
	opts  *resolved
	codec topic.Codec

	// connected counts open, accepted connections per protocol version; see versionSlot.
	connected [3]atomic.Int64

	nc     *nats.Conn
	ownsNC bool
	js     jetstream.JetStream
	retain *retained.Store
	// store is nil unless Options.PersistentSessions is set.
	store *sessionstore.Store
	// wills is nil unless Options.DurableWills is set; see willstore/store.go.
	wills  *willstore.Store
	logger *slog.Logger

	listener net.Listener

	// resendGate, when set, is called by a resend between claiming the in-flight
	// entry and writing it. It is a seam for tests; see export_test.go.
	resendGate atomic.Pointer[func(id uint16)]
	// pubrecGate, when set, is called with the Packet Identifier of a PUBREC
	// accepted for a QoS 2 delivery, before the record naming its PUBREL is
	// written. A seam for tests.
	pubrecGate atomic.Pointer[func(id uint16)]
	// livePendingLimit, when above zero, caps the messages a live NATS subscription may hold
	// unhandled; liveGate, when set, runs first in each live handler. Seams for tests that
	// make nats.go drop a live copy as a slow consumer.
	livePendingLimit atomic.Int64
	liveGate         atomic.Pointer[func()]
	// sharedFetchHook, when set, sees the size asked of each batch pull of a
	// shared subscription's backlog and the number it returned. A seam for tests.
	sharedFetchHook atomic.Pointer[func(asked, got int)]
	// pullWG counts the goroutines pulling a shared subscription's backlog, so
	// Close can wait for them to stop.
	pullWG sync.WaitGroup
	// catchUpWG counts the catch-ups after a NATS reconnect (catchUpAfterReconnect), so Close
	// can wait for them before it lets go of the queue and the connection they read.
	catchUpWG sync.WaitGroup
	// catchUpHook, when set, is called as a catch-up starts. A seam for tests.
	catchUpHook atomic.Pointer[func()]
	// pullers is how many of them are running, for tests.
	pullers atomic.Int64
	// publishFlushGate, when set, is called by a durable publish between the
	// live publish and the flush that confirms it. A seam for tests.
	publishFlushGate atomic.Pointer[func()]
	// subackGate, when set, is called by a SUBSCRIBE after its SUBACK is written and
	// before the retained messages are sent. A seam for tests.
	subackGate atomic.Pointer[func()]
	// Test hook around a queue write, including its confirmation.
	queueAttempt atomic.Pointer[func(*nats.Msg, func() error) error]

	// publishQueuedGate, when set, is called with a QoS 1 or 2 message's payload after
	// its queue copy is stored and before its live publish. A seam for tests.
	publishQueuedGate atomic.Pointer[func(payload []byte)]
	// queueRetryGate, when set, is asked before each retry of a default queue that
	// failed at start-up, and the retry waits for its next turn while it says no.
	// A seam for tests.
	queueRetryGate atomic.Pointer[func() bool]
	// liveCopyGate, when set, is called by a publish between storing the queue
	// copy and publishing the live one, and the live publish is left out when it
	// returns false: a publisher killed or stalled in between. A seam for tests.
	liveCopyGate atomic.Pointer[func(*nats.Msg) bool]
	// resumeGate, when set, is called with each stored filter after it has been
	// authorised and before it is rebuilt: the window a takeover can land in.
	resumeGate atomic.Pointer[func(filter string)]
	// scanGate, when set, is called by a replay-cursor scan after it has read
	// the queue and before it applies the result (a restart scan too): the
	// window a live copy, or a subscription, can land in. A seam for tests.
	scanGate atomic.Pointer[func()]

	// liveSeen counts the live NATS copies the subscription handlers have
	// finished with, delivered or dropped. Tests wait on it for a copy to have
	// reached a session instead of sleeping; see export_test.go.
	liveSeen atomic.Int64

	// onSessionExpired, when set, is called after the sweep has expired a
	// detached session, with the subscriptions it held (already torn down). It
	// is a seam for tests. Handing a shared member's unacknowledged messages
	// back to its group is done by the sweep itself; see shared_held.go.
	onSessionExpired atomic.Pointer[func(s *session, subs []*subscription)]

	mu       sync.Mutex
	sessions map[string]*session
	// queue holds QoS 1 and 2 messages for disconnected sessions, when
	// Options.OfflineQueue is set; see replay_offline.go. It is nil when the queue
	// is off, and is set later than start-up when the default queue could
	// not be created then (nats_queueretry.go).
	queue atomic.Pointer[queue.Queue]
	// natsWatch holds live copies back while the NATS connection is down, for
	// Options.ReconnectCatchUp; see nats_reconnect.go.
	natsWatch natsWatch
	// reauthSub answers other brokers' Reauthorize; see session_reauthorize.go.
	reauthSub *nats.Subscription
	// ingestSub takes messages from the ingest subject, with
	// Options.NATSIngest; see nats_ingest.go.
	ingestSub *nats.Subscription
	// plainSub takes plain publishes that ask for a queue copy, with
	// Options.QueuePlainPublishes; see nats_plainpublish.go.
	plainSub *nats.Subscription
	// coexist follows nats-server's MQTT streams, with Options.NATSMQTTCoexist.
	coexist *coexist
	conns   map[*conn]struct{}
	closed  bool
	// shutdown closes when Close is called, so background work such as a
	// delayed Will publication stops rather than firing into a dead broker.
	shutdown chan struct{}

	// serveDone closes when Serve returns, so Close can wait for the accept
	// loop rather than racing it.
	wg sync.WaitGroup
}

// New connects to NATS, provisions the JetStream assets the broker needs and
// binds the MQTT listener. It does not accept connections until Serve is
// called, so a caller can read ListenAddr first.
//
// The returned Broker must be closed with Close.
func New(opts Options) (*Broker, error) {
	return NewWithContext(context.Background(), opts)
}

// NewWithContext is New with a context bounding the NATS connection and
// JetStream setup.
func NewWithContext(ctx context.Context, opts Options) (*Broker, error) {
	r, err := opts.resolve()
	if err != nil {
		return nil, err
	}

	b := &Broker{
		opts:     r,
		codec:    topic.Codec{Escape: r.EscapeNATSWildcards, Bare: r.SubjectPrefix == "", Allow: r.AllowDollarTopics},
		logger:   r.logger,
		sessions: make(map[string]*session),
		conns:    make(map[*conn]struct{}),
		shutdown: make(chan struct{}),
	}

	if r.Conn != nil {
		b.nc = r.Conn
	} else {
		// The broker is no use off NATS, so it never stops reconnecting: nats.go's default
		// closes the connection for good after about two minutes, or after the same
		// authentication error twice.
		natsOpts := append([]nats.Option{
			nats.Name("natsmqtt5"), nats.MaxReconnects(-1), nats.IgnoreAuthErrorAbort(),
			nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
				b.logger.Warn("NATS connection lost; MQTT clients can still connect but publishes will be refused until it returns", "error", err)
			}),
			nats.ReconnectHandler(func(nc *nats.Conn) {
				b.logger.Info("NATS connection restored", "url", nc.ConnectedUrlRedacted())
			}),
		}, r.NATSOptions...)
		nc, err := nats.Connect(r.NATSURL, natsOpts...)
		if err != nil {
			return nil, fmt.Errorf("natsmqtt5: connecting to NATS at %s: %w", r.NATSURL, err)
		}
		b.nc = nc
		b.ownsNC = true
	}

	if !r.DisableRetained || r.PersistentSessions || r.OfflineQueue || r.DurableWills {
		js, err := jetstream.New(b.nc)
		if err != nil {
			b.closeNATS()
			return nil, fmt.Errorf("natsmqtt5: initialising JetStream: %w", err)
		}
		b.js = js
	}
	if !r.DisableRetained {
		var err error
		if b.retain, err = retained.Open(ctx, b.js, r.retainedConfig(), b.logger); err != nil {
			b.closeNATS()
			return nil, fmt.Errorf("natsmqtt5: setting up the retained-message store: %w", err)
		}
	}
	if r.PersistentSessions {
		var err error
		if b.store, err = sessionstore.Open(ctx, b.js, b.nc, r.sessionConfig(), b.logger, b.sessionLost); err != nil {
			b.closeRetain()
			b.closeNATS()
			return nil, fmt.Errorf("natsmqtt5: setting up the session store: %w", err)
		}
		held := b.heldBlobs
		b.store.Held.Store(&held)
	}

	queueRetryNeeded := false
	if r.defaultQueue {
		q, err := queue.Open(ctx, b.js, r.queueConfig(), r.logger)
		if err != nil {
			b.logger.Warn("running without the offline queue: QoS 1 and 2 messages published while a session "+
				"is disconnected are dropped for it, until the broker manages to create it (retrying); set "+
				"DisableOfflineQueue to silence this, or OfflineQueue to make it a startup failure", "error", err)
			queueRetryNeeded = true
		} else {
			b.queue.Store(q)
		}
	}
	if r.OfflineQueue {
		q, err := queue.Open(ctx, b.js, r.queueConfig(), r.logger)
		if err != nil {
			b.closeSessionStore()
			b.closeRetain()
			b.closeNATS()
			return nil, fmt.Errorf("natsmqtt5: setting up the offline queue: %w", err)
		}
		b.queue.Store(q)
	}
	if r.DurableWills {
		var err error
		if b.wills, err = willstore.Open(ctx, b.js, b.nc, r.willConfig(), b.logger, b.publishAdoptedWill, b.fenceConns, b.shutdown); err != nil {
			b.closeSessionStore()
			b.closeRetain()
			b.closeNATS()
			return nil, fmt.Errorf("natsmqtt5: setting up the Will store: %w", err)
		}
	}
	if err := b.listenForReauthorize(); err != nil {
		b.closeWills()
		b.closeSessionStore()
		b.closeRetain()
		b.closeNATS()
		return nil, err
	}
	if err := b.listenForIngest(); err != nil {
		b.stopReauthorize()
		b.closeWills()
		b.closeSessionStore()
		b.closeRetain()
		b.closeNATS()
		return nil, err
	}
	if err := b.listenForPlain(); err != nil {
		b.stopIngest()
		b.stopReauthorize()
		b.closeWills()
		b.closeSessionStore()
		b.closeRetain()
		b.closeNATS()
		return nil, err
	}
	if err := b.startCoexist(ctx); err != nil {
		b.stopPlain()
		b.stopIngest()
		b.stopReauthorize()
		b.closeWills()
		b.closeSessionStore()
		b.closeRetain()
		b.closeNATS()
		return nil, fmt.Errorf("natsmqtt5: running beside nats-server's MQTT: %w", err)
	}
	if err := b.listen(); err != nil {
		b.stopCoexist()
		b.stopPlain()
		b.stopIngest()
		b.stopReauthorize()
		b.closeWills()
		b.closeSessionStore()
		b.closeRetain()
		b.closeNATS()
		return nil, err
	}
	b.wg.Add(1)
	go b.sweepSessionsLoop(r.SessionSweepInterval)
	if q := b.queue.Load(); q != nil {
		b.startQueueLoops(q)
	}
	if r.ReconnectCatchUp {
		b.watchReconnects()
		b.wg.Add(1)
		go b.watchRoutes()
	}
	if queueRetryNeeded {
		b.wg.Add(1)
		// The start-up context ends when New returns; the loop outlives it and ends on b.shutdown.
		go b.retryQueueLoop(r) //nolint:gosec // G118: deliberately not tied to New's start-up context
	}
	return b, nil
}

func (b *Broker) listen() error {
	ln := b.opts.Listener
	if ln == nil {
		var err error
		ln, err = net.Listen("tcp", b.opts.Listen)
		if err != nil {
			return fmt.Errorf("natsmqtt5: listening on %s: %w", b.opts.Listen, err)
		}
	}
	if b.opts.TLSConfig != nil {
		ln = tls.NewListener(ln, b.opts.TLSConfig)
	}
	b.listener = ln
	return nil
}

// ListenAddr reports the address the broker accepts MQTT connections on. It is
// valid as soon as New returns, which lets a test bind :0 and discover the
// port.
func (b *Broker) ListenAddr() net.Addr { return b.listener.Addr() }

// NATS returns the NATS connection the broker uses, so an embedding
// application can share it rather than opening a second one.
func (b *Broker) NATS() *nats.Conn { return b.nc }

// Serve accepts MQTT connections until ctx is cancelled or Close is called.
// It returns nil on a clean shutdown.
func (b *Broker) Serve(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Unblock Accept when the context is cancelled.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			_ = b.listener.Close() // unblocks Accept; a close error has nothing to act on
		case <-stop:
		}
	}()

	if b.opts.SubjectPrefixDefaulted {
		b.logger.Warn(SubjectPrefixDefaultWarning, "subject_prefix", b.opts.SubjectPrefix)
	}
	b.logger.Info("mqtt broker listening",
		"addr", b.listener.Addr().String(),
		"nats", b.nc.ConnectedUrl(),
		"subject_prefix", b.opts.SubjectPrefix)

	for {
		nc, err := b.listener.Accept()
		if err != nil {
			if b.isClosed() || ctx.Err() != nil {
				b.drainConns()
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			b.drainConns()
			return fmt.Errorf("natsmqtt5: accept: %w", err)
		}

		c := newConn(b, nc)
		b.trackConn(c, true)
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			defer b.trackConn(c, false)
			c.serve(ctx)
		}()
	}
}

// Close stops the broker: it closes the listener, disconnects every client
// with 0x8B (Server shutting down) and releases the NATS resources it owns. A
// NATS connection passed in through Options.Conn is left open.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	close(b.shutdown)
	b.mu.Unlock()

	if b.listener != nil {
		_ = b.listener.Close() // the broker is shutting down; a close error has nothing to act on
	}
	// The other brokers in the ingest queue group take what comes next.
	b.stopPlain()
	b.stopIngest()
	b.drainConns()
	b.stopCoexist()
	// Waiting for the connections means every session has been through finish
	// and has released its stored record, so a broker that shuts down cleanly
	// leaves no record claiming it is still being served.
	b.wg.Wait()
	// Explicitly, since a NATS connection the caller passed in is not drained.
	b.stopReauthorize()
	b.closeWills()
	b.closeSessionStore()
	b.closeRetain()
	b.unwatchReconnects()
	b.closeNATS()
	// A pull blocked in JetStream returns once its connection is closed, or
	// within sharedPullWait for a connection the caller keeps.
	b.pullWG.Wait()
	// A catch-up after a NATS reconnect can sit inside a JetStream read that retries while its
	// connection is down (a killed server), which only closing the connection ends; so it is
	// waited for here, after closeNATS, as the pulls are.
	b.catchUpWG.Wait()
	return nil
}

// closing is closed when the broker starts shutting down.
func (b *Broker) closing() <-chan struct{} { return b.shutdown }

func (b *Broker) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

func (b *Broker) trackConn(c *conn, add bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if add {
		b.conns[c] = struct{}{}
		return
	}
	delete(b.conns, c)
}

func (b *Broker) drainConns() {
	b.mu.Lock()
	conns := make([]*conn, 0, len(b.conns))
	for c := range b.conns {
		conns = append(conns, c)
	}
	b.mu.Unlock()

	for _, c := range conns {
		c.shutdown(packet.ServerShuttingDown, "broker shutting down")
	}
}

// fenceConns closes every client connection without a DISCONNECT, for a broker
// that has lost the cluster. Closing the socket is the one thing that does not
// depend on NATS.
func (b *Broker) fenceConns() {
	b.mu.Lock()
	conns := make([]*conn, 0, len(b.conns))
	for c := range b.conns {
		conns = append(conns, c)
	}
	b.mu.Unlock()
	for _, c := range conns {
		_ = c.nc.Close()
	}
}

func (b *Broker) stopReauthorize() {
	if b.reauthSub != nil {
		_ = b.reauthSub.Unsubscribe()
	}
}

func (b *Broker) closeSessionStore() {
	if b.store != nil {
		// b.store is not cleared: a late NATS callback still reads it to
		// persist a copy, and finds a store whose writes now fail and are
		// logged, where a cleared field would be a data race.
		b.store.Close()
	}
}

func (b *Broker) closeWills() {
	// b.wills is not cleared: a delayed Will fires on shutdown and reads it
	// without a lock, and a closed store answers with an error.
	if b.wills != nil {
		b.wills.Close()
	}
}

func (b *Broker) closeRetain() {
	if b.retain != nil {
		b.retain.Close()
		b.retain = nil
	}
}

func (b *Broker) closeNATS() {
	// b.nc is not cleared: Serve's start-up and a delayed Will firing on
	// shutdown read it without a lock, and a drained connection answers them
	// with an error where a nil one would race or panic.
	if b.ownsNC && b.nc != nil {
		if err := b.nc.Drain(); err != nil {
			b.logger.Debug("draining the NATS connection", "error", err)
		}
	}
}

// retainAvailable reports whether the broker supports retained messages, which
// is advertised in CONNACK (MQTT-5.0 §3.2.2.3.5).
func (b *Broker) retainAvailable() bool { return b.retain != nil }

// takeOverSession implements step 1 of MQTT-5.0 §3.1.4: a CONNECT using a
// Client Identifier that is already connected displaces the existing
// connection with 0x8E (Session taken over) [MQTT-3.1.4-3].
//
// It returns the stored session when the new connection may resume it, that is
// when the client did not ask for a clean start and the stored session had not
// expired.
func (b *Broker) takeOverSession(clientID string, cleanStart bool) (*session, bool) {
	b.mu.Lock()
	existing, ok := b.sessions[clientID]
	b.mu.Unlock()

	if ok {
		if !cleanStart {
			// The client connects again with its session: the connection it is
			// displacing ends with a new one already open, so its Will is not
			// published, and cancelling it first is what keeps the displaced
			// connection's end from racing this decision [MQTT-3.1.2-8],
			// [MQTT-3.1.3-9]. With a clean start the session ends instead, and
			// the Will goes out with it.
			b.wills.Drop(existing.cancelWills())
		}
		existing.takeOver()
	}

	if cleanStart || !ok || !existing.claimForResume() {
		if ok {
			// The session ends here, unlike sessionLost, where it goes on elsewhere.
			b.leaveGroups(existing, existing.discard())
		}
		b.mu.Lock()
		delete(b.sessions, clientID)
		b.mu.Unlock()
		return nil, false
	}
	return existing, true
}

// peekSession returns the session held in memory for clientID without
// displacing it.
func (b *Broker) peekSession(clientID string) *session {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sessions[clientID]
}

func (b *Broker) registerSession(s *session) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sessions[s.clientID] = s
}

// releaseSession drops a session once its connection has gone and it cannot be
// resumed, i.e. its Session Expiry Interval is zero (MQTT-5.0 §3.1.2.11.2).
func (b *Broker) releaseSession(s *session) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if cur, ok := b.sessions[s.clientID]; ok && cur == s {
		delete(b.sessions, s.clientID)
	}
}

// persistsSessions reports whether session state is mirrored into JetStream.
func (b *Broker) persistsSessions() bool { return b.store != nil }

// persistSession writes the session's current subscription set to JetStream.
//
// A failure is logged and not reported to the client. The subscriptions are
// live on this broker either way, so refusing them would turn a JetStream
// hiccup into an outage for a client that would otherwise be served exactly as
// a broker without persistence would serve it. The one failure that matters —
// the compare-and-swap losing to another broker — is already being handled by
// the bucket watcher, which disconnects this client with 0x8E.
func (b *Broker) persistSession(c *conn) {
	if b.store == nil {
		return
	}
	s := c.sess
	s.persistMu.Lock()
	defer s.persistMu.Unlock()

	rec, rev := s.snapshot(c.claimGen)
	if rec == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionstore.OpTimeout)
	defer cancel()

	newRev, err := b.store.Save(ctx, rec, rev)
	if err != nil {
		b.logger.Warn("could not store the session state",
			"client_id", s.clientID, "error", err)
		return
	}
	s.commitRecord(c.claimGen, rec, newRev)
}

// releaseStoredSession hands the record back when the connection ends, so that
// the next broker to read it knows nobody is serving the session and when it
// stops being resumable.
//
// A connection that was displaced rather than closed has nothing to hand back:
// snapshot refuses it, because the claim it wrote under is no longer the
// current one.
func (b *Broker) releaseStoredSession(c *conn) {
	if b.store == nil {
		return
	}
	s := c.sess
	s.persistMu.Lock()
	defer s.persistMu.Unlock()

	rec, rev := s.snapshot(c.claimGen)
	if rec == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionstore.OpTimeout)
	defer cancel()

	// Where the next broker's replay starts, so that it does not begin at the
	// release time and lose what the client was still owed.
	dropped := s.awayStateInto(rec)
	rec.DeliveredSince = s.deliveredFloor()
	if dropped > 0 {
		b.logger.Warn("the session record keeps only some of the delivered message ids; "+
			"a restored replay may repeat the rest", "client_id", s.clientID, "dropped", dropped)
	}

	// What the client has not acknowledged, and what it sent that is not yet
	// released, so a broker that restores the session can resend and dedupe
	// [MQTT-4.4.0-1], [MQTT-4.3.3-10].
	var pending []pendingBlob
	var unrecorded int
	rec.Inflight, rec.ReceivedQoS2, unrecorded, pending = s.inflightState(b.store)
	stashed, err := s.stashBlobs(b.store, rec, pending)
	if err != nil {
		b.logger.Warn("could not store the payload of an unacknowledged message beside the session record",
			"client_id", s.clientID, "error", err)
	}
	unrecorded += stashed
	if unrecorded > 0 {
		b.logger.Warn("unacknowledged messages with no copy in the offline queue and a PUBLISH too large "+
			"for the payload bucket are not kept, so a restored session will not resend them",
			"client_id", s.clientID, "count", unrecorded)
	}
	spillStart := time.Now()
	var spillLost int
	if rec.ExpirySeconds == 0 {
		rec.DeliveredSpill = nil // the record is deleted, and its chunks with the session
	} else {
		var serr error
		spillLost, serr = s.spillInto(b.store, rec)
		if serr != nil {
			b.logger.Warn("could not store unacknowledged messages beside the session record",
				"client_id", s.clientID, "error", serr)
		}
	}
	cutInflight, cutQoS2 := sessionstore.FitRecord(rec, b.store.ValueLimit())
	if cutInflight += spillLost; cutInflight+cutQoS2 > 0 {
		b.logger.Warn("the session record is too large for one key-value value; "+
			"the newest unacknowledged messages and received QoS 2 identifiers were left out",
			"client_id", s.clientID, "inflight_left_out", cutInflight, "qos2_left_out", cutQoS2,
			"value_limit", b.store.ValueLimit())
	}

	newRev, err := b.store.Release(ctx, rec, rev)
	if err != nil {
		// Losing the compare-and-swap here is the ordinary outcome of a client
		// that moved to another broker: that broker owns the record now and
		// there is nothing to hand back.
		b.logger.Debug("could not release the stored session",
			"client_id", s.clientID, "error", err)
		return
	}
	s.commitRecord(c.claimGen, rec, newRev)
	s.commitSpill(b.store, rec, spillStart)
	if rec.ExpirySeconds == 0 {
		// The record was deleted, not kept: nothing will restore these payloads.
		s.mu.Lock()
		for _, o := range s.inflight {
			s.retireBlobLocked(o)
		}
		s.mu.Unlock()
	}
	s.reapBlobs(b.store)
}

// persistLateCopy rewrites the record of a released session so that the broker
// which claims it next replays from the sequence of a live copy that reached it
// after the release [MQTT-4.4.0-1]. The write is a compare-and-swap at the
// revision the release left: a broker that has claimed the session already
// wins, and the copy is then a live delivery for that broker's own replay to
// find, as far as its rewind reaches.
func (b *Broker) persistLateCopy(s *session) {
	if b.store == nil {
		return
	}
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	rec, rev, gen := s.lateRecord()
	if rec == nil {
		return
	}
	deliveredStart := time.Now()
	s.spillDeliveredInto(b.store, rec)
	ctx, cancel := context.WithTimeout(context.Background(), sessionstore.OpTimeout)
	defer cancel()
	newRev, err := b.store.Save(ctx, rec, rev)
	if err != nil {
		b.logger.Debug("could not record a late live copy in the stored session",
			"client_id", s.clientID, "error", err)
		return
	}
	s.commitRecord(gen, rec, newRev)
	s.commitDeliveredSpill(b.store, rec, deliveredStart)
}

// sessionLost runs when another broker claims a Client Identifier this one is
// holding. The client is told 0x8E [MQTT-3.1.4-3] and the session is torn down,
// which also unsubscribes it from NATS — without that, a session that moved
// away would leave this broker subscribed to its subjects for good.
//
// revision is the bucket revision of the write that named the other broker. The
// watcher can deliver an old write late (a consumer recreated under load reads
// it again), after this broker has claimed the record itself; tearing the
// session down for that would disconnect the client that just arrived here.
// Revisions only grow, so a write at or below the revision this broker holds
// for the session is history, not a takeover.
func (b *Broker) sessionLost(clientID string, revision uint64) {
	b.mu.Lock()
	s, ok := b.sessions[clientID]
	if ok && s.supersedes(revision) {
		b.mu.Unlock()
		return
	}
	if ok {
		delete(b.sessions, clientID)
	}
	b.mu.Unlock()
	if !ok {
		return
	}

	b.logger.Info("another broker claimed this session", "client_id", clientID)
	s.takeOver()
	s.discardMoved()
}
