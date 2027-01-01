package retained

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/jsassets"
	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
)

// retainStoreTimeout bounds a single write to the retained-message stream.
const RetainStoreTimeout = 5 * time.Second

// retained is one stored retained message.
type Message struct {
	TopicName string
	Payload   []byte
	QoS       packet.QoS
	Props     *packet.Properties
	// stored is when the message was stored, which is when its Message Expiry
	// Interval starts to run; seq is its stream sequence, 0 if unknown.
	Stored time.Time
	Seq    uint64
	// id is the Mqtt5-Msg-Id of the PUBLISH it came from, which its offline-queue
	// copy carries too, so a session sent it as a retained message is not also
	// replayed that copy. Empty for one stored before ids were kept.
	ID string
}

// expired reports whether the message's Message Expiry Interval has passed
// [MQTT-3.3.2-5].
func (r *Message) expired(now time.Time) bool {
	if r.Props == nil || r.Props.MessageExpiryInterval == nil {
		return false
	}
	_, expired := natsmsg.RemainingExpiry(*r.Props.MessageExpiryInterval, r.Stored, now)
	return expired
}

// properties returns a copy, so a subscriber-specific Subscription Identifier
// cannot leak into the stored message and reach the next subscriber.
func (r *Message) Properties() *packet.Properties {
	if r.Props == nil {
		return &packet.Properties{}
	}
	cp := *r.Props
	cp.SubscriptionIdentifiers = nil
	return &cp
}

// tombstone is the stream position and write time of a cleared topic's marker.
type tombstone struct {
	seq    uint64
	stored time.Time
}

// Store keeps the retained message for each topic.
//
// The durable copy lives in a JetStream stream configured with
// MaxMsgsPerSubject 1, so publishing to a subject both replaces the previous
// retained message and compacts the old one away — which is exactly the
// semantics of [MQTT-3.3.1-5]. Every broker against the same NATS server
// consumes that stream, so retained messages are shared: a client that
// subscribes through one broker sees a message retained through another.
//
// A local map mirrors the stream so that matching a Topic Filter against the
// retained set is an in-memory operation, as it is in any other broker.
type Store struct {
	js     jetstream.JetStream
	stream jetstream.Stream
	prefix string
	codec  topic.Codec
	logger *slog.Logger

	mu sync.RWMutex
	// byTopic is keyed by MQTT Topic Name.
	byTopic map[string]*Message
	// tombstones are the zero-length messages that record a cleared topic, keyed
	// by Topic Name. They stay in the stream until sweep purges them.
	tombstones map[string]tombstone
	// tombstoneTTL is how long a tombstone is kept; zero or less keeps it forever.
	tombstoneTTL time.Duration
	// verifiedAt is the reconnect count at which sweep last checked the whole view
	// against the stream. Only the broker's sweep goroutine touches it.
	verifiedAt uint64
	// verifyEvery is Options.RetainedVerifyInterval; lastFull is when the whole view was last
	// checked against the stream. Only the broker's sweep goroutine touches lastFull.
	verifyEvery time.Duration
	lastFull    time.Time

	cancel context.CancelFunc
	// ready closes once the initial replay has caught up, so New does not
	// return a broker that would report an empty retained set.
	ready   chan struct{}
	closeMu sync.Mutex
	closed  bool
}

// plant, forget and payload are seams for the engine's end-to-end tests, which
// have to make the view disagree with the stream the way a clear missed during a
// NATS outage does. Nothing else calls them.

// plant puts an entry into the view that the stream does not hold.
func (s *Store) Plant(topicName string, payload []byte, seq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byTopic[topicName] = &Message{TopicName: topicName, Payload: payload, Seq: seq, Stored: time.Now()}
}

// Known reports whether the store holds a message for the topic, or the marker
// of one that was cleared.
func (s *Store) Known(topicName string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, held := s.byTopic[topicName]
	_, cleared := s.tombstones[topicName]
	return held || cleared
}

// forget removes a topic from the view.
func (s *Store) Forget(topicName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.byTopic, topicName)
}

// payload is what the view holds for a topic.
func (s *Store) Payload(topicName string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.byTopic[topicName]
	if !ok {
		return nil, false
	}
	return r.Payload, true
}

// retainedConfig is what the retained-message store needs to know.
type Config struct {
	// StreamPrefix names the stream, <StreamPrefix>_retained.
	StreamPrefix string
	// SubjectPrefix is the root of the brokers' NATS subjects.
	SubjectPrefix       string
	EscapeNATSWildcards bool
	Storage             jetstream.StorageType
	Replicas            int
	// TombstoneTTL is how long the marker of a cleared topic is kept; zero or less
	// keeps it forever.
	TombstoneTTL time.Duration
	// VerifyInterval, when above zero, checks every entry against the stream at
	// least this often.
	VerifyInterval time.Duration
}

func Open(ctx context.Context, js jetstream.JetStream, opts Config, logger *slog.Logger) (*Store, error) {
	name := opts.StreamPrefix + "_retained"
	subject := Subject(opts.SubjectPrefix, ">")

	storage := opts.Storage
	replicas := jsassets.Replicas(ctx, js, name, opts.Replicas)
	cfg := jetstream.StreamConfig{
		Name:        name,
		Description: "MQTT v5 retained messages held by natsmqtt5",
		Subjects:    []string{subject},
		Storage:     storage,
		Replicas:    replicas,
		// One message per subject is the whole retention model: a new retained
		// message replaces the old one [MQTT-3.3.1-5].
		MaxMsgsPerSubject: 1,
		Discard:           jetstream.DiscardOld,
		AllowDirect:       true,
	}
	stream, err := js.CreateOrUpdateStream(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("creating stream %s on subject %s: %w", name, subject, err)
	}

	s := &Store{
		js:      js,
		stream:  stream,
		prefix:  opts.SubjectPrefix,
		codec:   topic.Codec{Escape: opts.EscapeNATSWildcards},
		logger:  logger,
		byTopic: make(map[string]*Message),
		ready:   make(chan struct{}),

		tombstones:   make(map[string]tombstone),
		tombstoneTTL: opts.TombstoneTTL,
		verifyEvery:  opts.VerifyInterval,
		lastFull:     time.Now(),
	}

	runCtx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	if err := s.startConsumer(runCtx); err != nil {
		cancel()
		return nil, err
	}

	// Wait for the replay to catch up before the broker starts serving, so a
	// client that subscribes immediately gets the retained messages that were
	// already there.
	select {
	case <-s.ready:
	case <-ctx.Done():
		cancel()
		return nil, fmt.Errorf("waiting for the retained-message replay: %w", ctx.Err())
	}
	return s, nil
}

// Subject namespaces the retained stream away from live traffic, so
// that the stream does not capture every published message.
func Subject(prefix, subject string) string {
	return topic.Prefix(prefix, "$retained."+subject)
}

func (s *Store) startConsumer(ctx context.Context) error {
	cons, err := s.stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return fmt.Errorf("creating the retained-message consumer: %w", err)
	}
	iter, err := cons.Messages()
	if err != nil {
		return fmt.Errorf("consuming retained messages: %w", err)
	}

	// An empty stream never delivers a message, so the caught-up signal has to
	// come from the stream state rather than from the first delivery.
	info, err := s.stream.Info(ctx)
	if err != nil {
		iter.Stop()
		return fmt.Errorf("reading retained stream info: %w", err)
	}
	if info.State.Msgs == 0 {
		close(s.ready)
	}

	go func() {
		defer iter.Stop()
		caughtUp := info.State.Msgs == 0
		for {
			msg, err := iter.Next()
			if err != nil {
				if ctx.Err() == nil && !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
					s.logger.Warn("the retained-message consumer stopped", "error", err)
				}
				if !caughtUp {
					close(s.ready)
				}
				return
			}
			s.apply(msg)
			if !caughtUp {
				if md, err := msg.Metadata(); err == nil && md.NumPending == 0 {
					caughtUp = true
					close(s.ready)
				}
			}
		}
	}()
	return nil
}

// apply folds one stream message into the in-memory view. A zero-length
// payload is the tombstone MQTT prescribes: it removes the retained message
// and is itself not stored [MQTT-3.3.1-6, MQTT-3.3.1-7].
func (s *Store) apply(msg jetstream.Msg) {
	subject, ok := topic.TrimPrefix(s.prefix, msg.Subject())
	if !ok {
		return
	}
	subject, ok = trimRetainedMarker(subject)
	if !ok {
		return
	}
	name := s.codec.SubjectToName(subject)

	s.mu.Lock()
	defer s.mu.Unlock()
	if len(msg.Data()) == 0 {
		delete(s.byTopic, name)
		t := tombstone{stored: time.Now()}
		if md, err := msg.Metadata(); err == nil {
			t.seq, t.stored = md.Sequence.Stream, md.Timestamp
		}
		if t.seq != 0 {
			s.tombstones[name] = t
		}
		return
	}
	delete(s.tombstones, name)
	r := newRetained(name, msg.Data(), msg.Headers())
	// The stream's timestamp, so a message stored before this broker started
	// has been waiting since then and not since the broker read it.
	if md, err := msg.Metadata(); err == nil {
		r.Stored, r.Seq = md.Timestamp, md.Sequence.Stream
	}
	s.byTopic[name] = r
}

// newRetained builds the view's entry for a stream message's payload and headers.
func newRetained(name string, data []byte, hdr nats.Header) *Message {
	qos, _, _, props := natsmsg.Decode(&nats.Msg{Header: hdr, Data: data})
	return &Message{
		TopicName: name,
		Payload:   data,
		QoS:       qos,
		Props:     props,
		Stored:    time.Now(),
		ID:        natsmsg.ID(&nats.Msg{Header: hdr}),
	}
}

func trimRetainedMarker(subject string) (string, bool) {
	const marker = "$retained."
	if len(subject) <= len(marker) || subject[:len(marker)] != marker {
		return "", false
	}
	return subject[len(marker):], true
}

// store writes a retained message, or removes it when the payload is empty.
//
// The write is synchronous: PublishMsg waits for the JetStream acknowledgement
// so that a PUBACK to the client is not sent before the retained message is
// durable.
func (s *Store) Put(ctx context.Context, subject, originClientID, id string, p *packet.Publish) error {
	msg := natsmsg.Encode(Subject(s.prefix, subject), originClientID, p)
	if id != "" {
		msg.Header.Set(natsmsg.HeaderMsgID, id)
	}
	if len(p.Payload) == 0 {
		// "If the Payload contains zero bytes ... any retained message with
		// the same topic name MUST be removed" [MQTT-3.3.1-6]. The empty
		// message becomes the tombstone; MaxMsgsPerSubject 1 drops the old
		// message it replaces.
		msg.Data = nil
	}
	ack, err := s.js.PublishMsg(ctx, msg)
	if err != nil {
		return err
	}

	// Update the local view immediately rather than waiting for the consumer
	// to loop it back, so a subscribe on this broker right after a retained
	// publish cannot miss it.
	name := s.codec.SubjectToName(subject)
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(p.Payload) == 0 {
		delete(s.byTopic, name)
		s.tombstones[name] = tombstone{seq: ack.Sequence, stored: time.Now()}
		return nil
	}
	delete(s.tombstones, name)
	// The properties are read back from the message just written, not taken from
	// the PUBLISH: this copy must equal the one the stream consumer builds from
	// the same message, which carries only what natsmsg.Encode keeps. A Topic Alias is a
	// mapping on the publisher's connection and means nothing on another, so it
	// is not part of a retained message [MQTT-3.1.2-26], [MQTT-3.1.2-27],
	// [MQTT-3.3.2-11].
	_, _, _, props := natsmsg.Decode(msg)
	s.byTopic[name] = &Message{
		TopicName: name,
		Payload:   p.Payload,
		QoS:       p.QoS,
		Props:     props,
		Stored:    time.Now(),
		Seq:       ack.Sequence,
		ID:        natsmsg.ID(msg),
	}
	return nil
}

// match returns the retained messages whose Topic Name matches the filter and
// have not expired. An expired one is deleted, here and from the stream, as
// the specification requires of a message that has passed its interval
// [MQTT-3.3.2-5]; doing it when a subscription looks is the sweep, and it
// costs nothing while no one asks.
func (s *Store) Match(filter string) []*Message {
	now := time.Now()
	var out, expired []*Message
	s.mu.RLock()
	for name, r := range s.byTopic {
		if !topic.Match(filter, name) {
			continue
		}
		if r.expired(now) {
			expired = append(expired, r)
			continue
		}
		out = append(out, r)
	}
	s.mu.RUnlock()
	if len(expired) > 0 {
		s.discard(expired)
	}
	return out
}

// sweep discards every retained message whose interval has passed, including
// those no subscription has asked for since [MQTT-3.3.2-5]. It runs on the
// broker's session sweep, so a message outlives its interval by up to
// Options.SessionSweepInterval.
//
// reconnects is the NATS client's reconnect count. When it has moved since the last
// full check, the view is verified against the stream whatever the counts say.
func (s *Store) Sweep(reconnects uint64) {
	now := time.Now()
	var expired []*Message
	s.mu.RLock()
	for _, r := range s.byTopic {
		if r.expired(now) {
			expired = append(expired, r)
		}
	}
	s.mu.RUnlock()
	if len(expired) > 0 {
		s.discard(expired)
	}
	s.purgeTombstones(now)
	due := s.verifyEvery > 0 && now.Sub(s.lastFull) >= s.verifyEvery
	if s.reconcile(reconnects != s.verifiedAt || due) {
		s.verifiedAt = reconnects
		if due {
			s.lastFull = now
		}
	}
}

// verifyAfterReconnect checks every entry of the view against the stream when
// reconnects, the NATS client's reconnect count, has moved since the last full
// check. A check that fails (JetStream not answering yet) is left to the next
// sweep, which sees the same count.
func (s *Store) VerifyAfterReconnect(reconnects uint64) {
	if reconnects != s.verifiedAt && s.reconcile(true) {
		s.verifiedAt = reconnects
	}
}

// reconcile drops what this broker still holds although the stream no longer does. The
// consumer resumes after the last message it saw, so a clear whose tombstone was purged
// while the broker was cut off from NATS never reaches it; the stream holds one message
// per topic, so a local view with more entries than the stream has messages must hold
// some the stream has dropped. Counting is one request; only a mismatch pays for
// looking each entry up. A reconnect (full) looks every entry up whatever the counts say:
// a stale entry cancelled by one message the consumer has not delivered yet leaves the
// counts equal, and a NATS outage is when the consumer can have missed such a clear. It
// costs one lookup per entry, not a replay. It reports whether the check was made.
func (s *Store) reconcile(full bool) bool {
	ctx, cancel := context.WithTimeout(context.Background(), RetainStoreTimeout)
	defer cancel()

	s.mu.RLock()
	local := len(s.byTopic) + len(s.tombstones)
	s.mu.RUnlock()
	if local == 0 {
		return true
	}
	info, err := s.stream.Info(ctx)
	if err != nil {
		return false
	}
	if !full && uint64(local) <= info.State.Msgs {
		return true
	}

	s.mu.RLock()
	entries := make([]*Message, 0, len(s.byTopic))
	for _, r := range s.byTopic {
		if r.Seq != 0 {
			entries = append(entries, r)
		}
	}
	s.mu.RUnlock()
	for _, r := range entries {
		if _, err := s.stream.GetMsg(ctx, r.Seq); !errors.Is(err, jetstream.ErrMsgNotFound) {
			continue // present, or unknown: leave it
		}
		// Replaced by a newer message the consumer has yet to deliver: that one will
		// arrive and take its place. Anything else is a topic the stream has cleared.
		subject, err := s.codec.NameToSubject(r.TopicName)
		if err != nil {
			continue
		}
		last, err := s.stream.GetLastMsgForSubject(ctx, Subject(s.prefix, subject))
		if err == nil && len(last.Data) > 0 {
			// Retained again by another broker. The consumer will deliver it, but
			// until it does the stale message is what a subscriber is sent.
			s.mu.Lock()
			if s.byTopic[r.TopicName] == r {
				n := newRetained(r.TopicName, last.Data, last.Header)
				n.Stored, n.Seq = last.Time, last.Sequence
				s.byTopic[r.TopicName] = n
			}
			s.mu.Unlock()
			continue
		}
		if err != nil && !errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		s.mu.Lock()
		if s.byTopic[r.TopicName] == r {
			delete(s.byTopic, r.TopicName)
			s.logger.Debug("dropped a retained message the stream had cleared", "topic", r.TopicName)
		}
		s.mu.Unlock()
	}
	s.mu.RLock()
	tombs := make(map[string]tombstone, len(s.tombstones))
	for name, t := range s.tombstones {
		tombs[name] = t
	}
	s.mu.RUnlock()
	for name, t := range tombs {
		if _, err := s.stream.GetMsg(ctx, t.seq); !errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		s.mu.Lock()
		if s.tombstones[name] == t {
			delete(s.tombstones, name)
		}
		s.mu.Unlock()
	}
	return true
}

// purgeTombstones deletes the markers of cleared topics older than the
// tombstone TTL, so a workload that clears many distinct topics does not grow
// the stream without bound. A broker that was cut off from NATS for longer than
// the TTL can miss a clear whose marker is gone, and keeps that message until
// it restarts or the topic is retained again.
func (s *Store) purgeTombstones(now time.Time) {
	if s.tombstoneTTL <= 0 {
		return
	}
	type old struct {
		name string
		t    tombstone
	}
	var due []old
	s.mu.RLock()
	for name, t := range s.tombstones {
		if now.Sub(t.stored) >= s.tombstoneTTL {
			due = append(due, old{name, t})
		}
	}
	s.mu.RUnlock()
	if len(due) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), RetainStoreTimeout)
	defer cancel()
	for _, d := range due {
		// Another broker may have purged it first, which is as good.
		if err := s.stream.DeleteMsg(ctx, d.t.seq); err != nil &&
			!msgGone(err) {
			s.logger.Debug("purging a retained tombstone failed", "topic", d.name, "error", err)
			continue
		}
		s.mu.Lock()
		if s.tombstones[d.name] == d.t {
			delete(s.tombstones, d.name)
		}
		s.mu.Unlock()
	}
}

// discard removes expired messages from the local view and from the stream.
// A message replaced since it was seen stays: only the one that expired goes.
func (s *Store) discard(expired []*Message) {
	s.mu.Lock()
	for _, r := range expired {
		if s.byTopic[r.TopicName] == r {
			delete(s.byTopic, r.TopicName)
		}
	}
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), RetainStoreTimeout)
	defer cancel()
	for _, r := range expired {
		if r.Seq == 0 {
			continue
		}
		// Another broker may have deleted it first, which is as good.
		if err := s.stream.DeleteMsg(ctx, r.Seq); err != nil &&
			!msgGone(err) {
			s.logger.Debug("deleting an expired retained message failed", "topic", r.TopicName, "error", err)
		}
	}
}

func (s *Store) Close() {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
}

// msgGone reports that a delete found nothing to delete. A clustered server answers a
// delete of a sequence that is already gone with error 10043 ("sequence N not found"),
// not the 10037 the client library maps to ErrMsgNotFound.
func msgGone(err error) bool {
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return true
	}
	var api *jetstream.APIError
	return errors.As(err, &api) && api.ErrorCode == 10043
}
