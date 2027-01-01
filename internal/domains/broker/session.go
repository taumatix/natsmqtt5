package broker

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nuid"

	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
	"github.com/taumatix/natsmqtt5/internal/domains/willstore"
)

// session is the MQTT Session State the broker holds for a Client Identifier
// (MQTT-5.0 §4.1).
//
// By default a session lives in the broker process: it survives a client
// reconnecting to the same broker within the Session Expiry Interval, but not
// a broker restart, and it is not shared between brokers. Subscriptions and
// retained messages do travel through NATS, so a client reconnecting to a
// different broker still reaches the same publishers and subscribers; it just
// has to re-subscribe.
//
// With Options.PersistentSessions the subscription set is mirrored into a
// JetStream key-value bucket, and rec and rev below are this session's half of
// that mirror.
type session struct {
	clientID string
	// instance tells this session from another with the same Client Identifier,
	// on this broker or another. A shared subscription's membership entry holds
	// it, so that the end of a session does not remove the entry of the one that
	// replaced it; see shared_members.go.
	instance string
	// holds acknowledges, or hands back to its group, the shared-subscription
	// backlog messages the in-flight entries carry; see outbound.ackSubject. Set
	// when the session is made, before anything else can reach it; nil in a
	// session that has no backlog, which is every one in a unit test.
	holds    holdSink
	identity string
	// instanceOfDefinition is auth.AuthResult.Instance of the connection that
	// last served the session.
	instanceOfDefinition string
	username             string

	// persistMu serialises writes of the durable record, so two changes cannot
	// present their revisions to JetStream out of order. It is always taken
	// before mu and never held across a call that takes mu twice.
	persistMu sync.Mutex

	mu sync.Mutex
	// conn is the connection currently serving this session, or nil while the
	// session is disconnected but not yet expired.
	conn *conn

	subs map[string]*subscription
	// unrestored is what a connection restoring the session from its stored
	// record has yet to rebuild; see setUnrestored.
	unrestored []sessionstore.Subscription

	// nextPacketID cycles 1..65535 for broker-to-client packets
	// (MQTT-5.0 §2.2.1).
	nextPacketID uint16
	inflight     map[uint16]*outbound
	deadBlobs    []string
	// spillKeys are the payload-bucket values the last record named in
	// sessionstore.Record.Spill, and spillAt when they were written; zero when they
	// were read back from another broker's record, which makes them stale.
	spillKeys []string
	spillAt   time.Time
	// spillReused is whether the last spillInto named chunks it did not write.
	spillReused bool
	// deliveredKeys, deliveredKeysAt and deliveredReused are the same for the
	// chunks of delivered ids (sessionstore.Record.DeliveredSpill).
	deliveredKeys   []string
	deliveredKeysAt time.Time
	deliveredReused bool
	// sendSeq numbers sends so that unacknowledged returns the in-flight set in
	// the order it left.
	sendSeq uint64
	// receivedQoS2 holds the Packet Identifiers of QoS 2 PUBLISH packets that
	// have been accepted and not yet released, so a redelivered PUBLISH is
	// acknowledged without being forwarded twice (MQTT-5.0 §4.3.3).
	receivedQoS2 map[uint16]struct{}
	// qos2Forwarding is those of receivedQoS2 whose message has not yet been
	// forwarded. They are not written to the session record: a client whose
	// broker died before forwarding must be able to send the PUBLISH again.
	qos2Forwarding map[uint16]struct{}
	// publishIDs keeps the message id of a refused publish for its retry (Options.DurablePublishDedupe).
	// It has its own lock.
	publishIDs publishIDs
	// withdrawn holds the Packet Identifiers of in-flight messages the broker
	// took back rather than resent, because the filter that earned them was
	// denied on resume. The client was sent those messages and may still owe an
	// acknowledgement for them, so one has to be ignored rather than answered
	// with a protocol error.
	withdrawn map[uint16]withdrawal
	// attaches counts the connections attached to this session. A withdrawal
	// records the count it was made under, which is how attach finds the ones
	// the client has had two connections to settle; see forgetStaleWithdrawals.
	attaches uint64
	// resent records the Packet Identifiers the current connection put back on
	// the wire after a resumption, and the acknowledgement each one is owed.
	//
	// Reading the in-flight entry and writing the packet cannot be one step
	// without holding this lock across a socket write, so an acknowledgement
	// can complete the exchange in between. The copy then goes out for an
	// exchange the session has finished, and the client's acknowledgement of it
	// is unmatched. A client that did what [MQTT-4.4.0-1] asks of it must not be
	// disconnected for that, so an unmatched acknowledgement of the kind a
	// resend is owed is ignored; see forgetResent.
	//
	// It is not emptied by the ordinary acknowledgement, which cannot be told
	// from the late one, so an entry can outlive its exchange. The cost is that
	// a client acknowledging an identifier the broker resent, twice, is not
	// disconnected for the second; the set is per connection and is cleared by
	// the next attach.
	resent map[uint16]ackOwed

	will      *packet.Will
	willDelay time.Duration
	// willConn is the connection that set will. Only that connection's end
	// takes it: a connection that was replaced finishes after its successor
	// has set its own, and must neither publish nor cancel that one
	// [MQTT-3.1.2-8].
	willConn *conn
	// willLease is the stored record of the Will held in will or pendingWill,
	// or nil when Options.DurableWills is off; see willstore/store.go.
	willLease *willstore.Lease
	// awayAt is when the session's last connection ended, for the offline
	// queue's replay; zero when there is nothing to replay.
	awayAt time.Time
	// awayRestored marks an awayAt read from the session store. The ids the
	// previous connection delivered are not stored with it, so its replay
	// cannot rewind past them; see replayOffline.
	awayRestored bool
	// awayRewoundTo is the time the record's delivered ids reach back to, for
	// an absence read from the session store that has it (sessionstore.Record.DeliveredSince).
	awayRewoundTo time.Time
	// awayFromSeq is the lowest offline-queue sequence the last connection had
	// not delivered when it ended, or 0 when it did not note one. A replay
	// starts there rather than at a time; see conn.awayFloor.
	awayFromSeq uint64
	// awayLateSeq is the lowest queue sequence whose live copy reached the
	// session after its connection ended, while it waits for the next one. The
	// copy found no connection to take it, and nothing else says the session
	// was owed that message; see lateCopy.
	awayLateSeq uint64
	// lateSeq is the same for a copy that reached the connection as it was
	// ending, after it worked out where a replay starts and before the session
	// let go of it. detach folds it into the absence.
	lateSeq uint64
	// predecessor is the connection the latest one displaced.
	predecessor *conn
	// delivered is the offline-queue ids recently delivered to the client,
	// so a replay that rewinds past them does not repeat them. See
	// noteDelivered for how long one is kept.
	delivered map[string]deliveredMark
	// maxDeliveredSeq is the highest queue sequence noteDelivered has seen.
	maxDeliveredSeq uint64

	// cursorMu orders the replay cursor's moves against live copies arriving
	// (session.noteLiveCopy). It is taken before the connection's locks and
	// before mu.
	cursorMu sync.Mutex
	// cur is the replay cursor (replay_cursor.go), guarded by mu.
	cur replayCursor

	// pendingWill is a Will whose connection has gone and which is waiting
	// out its Will Delay Interval. It is published only if it is still here
	// when the delay ends.
	pendingWill   *packet.Will
	expirySeconds uint32
	// disconnectedAt is when the connection went away, used with
	// expirySeconds to decide whether the session may still be resumed.
	disconnectedAt time.Time
	// discarded marks a session that must not be resumed.
	discarded bool
	// away holds the QoS 1 and 2 messages that arrived between connections when the broker has no
	// offline queue, in arrival order; attach hands them to the next connection. awayLost is set
	// when one did not fit (or could not be held): the session then cannot be resumed with its
	// promise kept, so claimForResume refuses it and the client gets Session Present 0.
	away     []*delivery
	awayLost bool

	// rec is the durable record backing this session, nil when the broker does
	// not persist sessions. rev is the JetStream revision this broker's
	// ownership of the record rests on.
	rec *sessionstore.Record
	rev uint64
	// claimGen counts claims of the record. A connection remembers the
	// generation it claimed under and may only write the record while that is
	// still current, which is what stops a connection being displaced on this
	// broker from handing back the record its successor has just claimed — the
	// two run concurrently, and the displaced one holds a revision that has
	// since been superseded by a claim, not invalidated by one.
	claimGen uint64
	// rewind is how far this session's replays reach back (Options.OfflineQueueRewind).
	rewind time.Duration
}

// window is how far a replay for this session rewinds.
func (s *session) window() time.Duration {
	if s.rewind <= 0 {
		return queue.DefaultRewind
	}
	return s.rewind
}

// deliveredFloor is the time a record written now says its delivered ids reach
// back to: the replay's rewind before the connection's end, with the
// checkpoint's skew.
func (s *session) deliveredFloor() time.Time {
	return time.Now().Add(-s.window() - checkpointSkew)
}

func newSession(clientID string) *session {
	return &session{
		clientID:       clientID,
		instance:       nuid.Next(),
		subs:           make(map[string]*subscription),
		inflight:       make(map[uint16]*outbound),
		receivedQoS2:   make(map[uint16]struct{}),
		qos2Forwarding: make(map[uint16]struct{}),
		withdrawn:      make(map[uint16]withdrawal),
		resent:         make(map[uint16]ackOwed),
	}
}

// attach binds a connection to the session, returning the connection it
// displaced, if any.
func (s *session) attach(c *conn) *conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev := s.conn
	if prev != nil {
		s.predecessor = prev
	}
	s.conn = c
	s.disconnectedAt = time.Time{}
	// What arrived between connections goes ahead of anything the new connection is sent live: it
	// is queued here, under the lock routeAway takes, before routeAway can name c. The queue is
	// empty and at least as deep as the buffer is allowed to be.
	for _, d := range s.away {
		c.deliveries <- d
	}
	s.away = nil
	// A resumption cancels a delayed Will [MQTT-3.1.3-9]; clearing it here
	// keeps it cancelled even if this connection ends before the delay does.
	s.pendingWill = nil

	// "The send quota and Receive Maximum value are not preserved across
	// Network Connections, and are re-initialized with each new Network
	// Connection ... They are not part of the session state" (MQTT-5.0 §4.9).
	// So nothing carried into this connection holds a slot in its quota until a
	// resend takes one. This runs during the handshake, before the CONNACK, so
	// no acknowledgement can be in flight against the new quota yet.
	for _, o := range s.inflight {
		o.quotaHeld = false
	}
	s.resent = make(map[uint16]ackOwed)
	s.attaches++
	s.forgetStaleWithdrawals()
	return prev
}

// detach unbinds the connection and starts the expiry clock. A non-nil a is
// recorded as what the connection left undelivered, in the same step, so that
// no one sees the session unbound and without it.
func (s *session) detach(c *conn, a *away) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn == c {
		s.conn = nil
		s.disconnectedAt = time.Now()
	}
	if a != nil {
		s.markAwayLocked(*a)
	}
}

// awaitPredecessor returns once the connection this one displaced, if it did,
// has recorded what it left undelivered, or when c ends. A client that
// reconnects at once is attached before the old connection has finished; its
// replay must not run before that connection says where it stood.
func (s *session) awaitPredecessor(c *conn) {
	s.mu.Lock()
	prev := s.predecessor
	s.mu.Unlock()
	if prev == nil || prev == c {
		return
	}
	select {
	case <-prev.ended:
	case <-c.done:
	case <-time.After(predecessorWait):
	}
}

// awaitPredecessorLoop returns once the delivery goroutine of the connection
// this one displaced, if it ran one, has stopped, or when c ends. Until then
// it can still send and track a message the successor's resend would miss.
//
// It does not wait for the predecessor's reader, which awaitPredecessor does:
// that one can be held up arbitrarily by an Authorizer or a slow packet, and a
// resumed client must not wait for it. A PUBACK still unread there is applied
// when it is read, and the successor's resend of that message carries DUP
// [MQTT-4.4.0-1]; see completeInflight.
func (s *session) awaitPredecessorLoop(c *conn) {
	s.mu.Lock()
	prev := s.predecessor
	s.mu.Unlock()
	if prev == nil || prev == c || !prev.loopStarted.Load() {
		return
	}
	select {
	case <-prev.loopDone:
	case <-c.done:
	case <-time.After(predecessorWait):
	}
}

// predecessorWait bounds awaitPredecessor, which is only waiting for the
// displaced connection to stop its delivery goroutine.
const predecessorWait = 10 * time.Second

// takeOver tells the session's current connection that another CONNECT has
// claimed the Client Identifier [MQTT-3.1.4-3].
func (s *session) takeOver() {
	s.mu.Lock()
	c := s.conn
	s.mu.Unlock()
	if c != nil {
		c.shutdown(packet.SessionTakenOver, "another connection used this Client Identifier")
	}
}

func (s *session) expiredLocked() bool {
	switch {
	case s.discarded:
		return true
	case s.conn != nil:
		return false
	case s.expirySeconds == 0:
		return true
	case s.expirySeconds == 0xFFFFFFFF:
		// UINT_MAX means the session never expires.
		return false
	}
	return time.Since(s.disconnectedAt) > time.Duration(s.expirySeconds)*time.Second
}

// claimForResume is the negation of expired for a CONNECT that is about to
// resume the session: it decides and restarts the expiry clock in one step, so
// the sweep cannot expire the session between the CONNECT deciding to resume it
// and attaching to it. Restarting the clock lengthens the session by the time
// the handshake takes, which [MQTT-3.1.2-23] allows: the session must live at
// least as long as the interval, not at most.
func (s *session) claimForResume() (resumable bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expiredLocked() || s.awayLost {
		return false
	}
	if s.conn == nil {
		s.disconnectedAt = time.Now()
	}
	return true
}

// expireIfDue discards a detached session whose Session Expiry Interval has
// passed and returns the subscriptions it held, or ok false when it is not due.
// Only a session that is disconnected, has a non-zero interval (an interval of 0
// ends with the connection, in conn.finish) and has been disconnected for longer
// than that interval is due [MQTT-3.1.2-23]. The NATS subscriptions are left
// for the caller to tear down, outside the session's lock.
func (s *session) expireIfDue() (subs []*subscription, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.discarded || s.conn != nil || s.disconnectedAt.IsZero() ||
		s.expirySeconds == 0 || !s.expiredLocked() {
		return nil, false
	}
	for _, sub := range s.subs {
		sub.live.Store(false)
		subs = append(subs, sub)
	}
	s.subs = make(map[string]*subscription)
	s.discarded = true
	return subs, true
}

// discard marks the session unusable and tears down its NATS subscriptions. The
// shared-subscription messages it still held go back to their groups.
//
// It returns the subscriptions the session held. Whether the session has ended
// or only moved to another broker is the caller's to say: an ended session
// leaves its shared subscriptions' members (Broker.leaveGroups), a moved one
// has not left them.
func (s *session) discard() []*subscription {
	subs := s.discardKeeping()
	s.handBackHeld()
	return subs
}

// discardMoved is discard for a session another broker has claimed. The messages
// it holds are not handed back: they are the session's still, and the broker that
// claimed it reads them from the stored record and holds them. Handing them back
// would give the group's other members a message the client is about to be sent
// again, or, for a QoS 2 message, one it may already own [MQTT-4.3.3-8].
func (s *session) discardMoved() []*subscription {
	subs := s.discardKeeping()
	s.mu.Lock()
	for _, o := range s.inflight {
		o.ackSubject = ""
	}
	s.mu.Unlock()
	return subs
}

func (s *session) discardKeeping() []*subscription {
	s.mu.Lock()
	held := s.subs
	s.subs = make(map[string]*subscription)
	s.discarded = true
	s.mu.Unlock()

	subs := make([]*subscription, 0, len(held))
	for _, sub := range held {
		sub.live.Store(false)
		unsubscribeAll(sub)
		subs = append(subs, sub)
	}
	return subs
}

// maxStoredDelivered bounds the delivered ids a session record carries. The ids
// that matter are those at or above the replay's start, which is the messages
// the client was sent out of order or ahead of one it was not; that is a few
// hundred at most for a client behind by its connection's queue, and the bound
// keeps the record far below a key-value value's size limit however it came to
// be larger. Dropping one can repeat that message on a restored replay.
const maxStoredDelivered = 4096

// storedDeliveredBound is the bound in force on the ids a record carries in its
// value; only a test changes it. Those past it go to payload-bucket chunks
// (sessionstore.Record.DeliveredSpill), up to spilledDeliveredBound more.
var storedDeliveredBound = func() *atomic.Int64 {
	var n atomic.Int64
	n.Store(maxStoredDelivered)
	return &n
}()

// maxSpilledDelivered bounds the ids a record carries in chunks beside it. The
// replay cursor drops itself past cursorIDBound (16384) ids above it, so this
// holds every id a cursor can need, and the ids of a session without one for as
// long as the rewind keeps them; past it ids are dropped, as they were past
// maxStoredDelivered before the chunks existed.
const maxSpilledDelivered = 1 << 16

// spilledDeliveredBound is the bound in force; only a test changes it.
var spilledDeliveredBound = func() *atomic.Int64 {
	var n atomic.Int64
	n.Store(maxSpilledDelivered)
	return &n
}()

// deliveredSeqWindow is how far below the highest delivered queue sequence a
// delivered id is kept however old it is. A replay may start at the lowest
// sequence not yet delivered, and delivered messages above it must not be sent
// again; those lie within the span two publishers' copies can arrive out of
// order by, plus the connection's waiting messages.
const deliveredSeqWindow = 8192

// currentConn returns the connection serving the session, or nil while it is
// disconnected but not yet expired.
func (s *session) currentConn() *conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn
}

func (s *session) hasConn() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn != nil
}

// setPrincipal records who the connection now serving this session
// authenticated as. It is guarded like every other mutable field, and for a
// sharper reason than most: a connection displaced by this one goes on decoding
// the packets its socket had already buffered, so it can be inside
// subscribeOne reading these two while the CONNECT that displaced it writes
// them. An unsynchronised string assignment can be observed half-written.
func (s *session) setPrincipal(identity, username string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.identity, s.username = identity, username
}

// principal returns the identity and User Name every authorisation decision is
// made against.
func (s *session) principal() (identity, username string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.identity, s.username
}

func (s *session) setExpiry(seconds uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expirySeconds = seconds
}

func (s *session) expiry() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expirySeconds
}
