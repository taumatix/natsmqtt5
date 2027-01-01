package broker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/cluster"
	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
)

// The names nats-server's MQTT support stores its state under (server/mqtt.go, v2.15.3).
const (
	nmqttRetainedStream = "$MQTT_rmsgs"
	nmqttRetainedRoot   = "$MQTT.rmsgs."
	nmqttSessionStream  = "$MQTT_sess"
	nmqttMessageStream  = "$MQTT_msgs"
	nmqttMessageRoot    = "$MQTT.msgs."
	nmqttHeldStream     = "$MQTT_qos2in"
	nmqttHeldRoot       = "$MQTT.qos2.in."
	nmqttSubjectHeader  = "Nmqtt-Subject"
	nmqttFlagsHeader    = "Nmqtt-RFlags"
	nmqttQoSHeader      = "Nmqtt-Pub"
	// nmqttParentSuffix ends the key of the extra subscription nats-server makes on
	// "a" for the filter "a/#"; natsmqtt5 covers the parent itself.
	nmqttParentSuffix = " fwc"
)

// ImportResult counts what ImportNATSMQTT copied.
type ImportResult struct {
	Retained int
	Sessions int
	Queued   int
	// Skipped says what was left behind and why, one line each.
	Skipped []string
}

func (r *ImportResult) skip(format string, args ...any) {
	r.Skipped = append(r.Skipped, fmt.Sprintf(format, args...))
}

type nmqttSession struct {
	ID    string                          `json:"id"`
	Clean bool                            `json:"clean"`
	Subs  map[string]byte                 `json:"subs"`
	Cons  map[string]*nats.ConsumerConfig `json:"cons"`
	// PubRel is the consumer that carries a QoS 2 subscriber's PUBREL.
	PubRel *nats.ConsumerConfig `json:"pubrel"`
}

type nmqttQueued struct {
	id      string // the Mqtt5-Msg-Id of its offline-queue copy
	subject string // the NATS subject, without nats-server's "$MQTT.msgs."
	qos     packet.QoS
	data    []byte
}

// importedSession is a session read from nats-server and not yet written here.
type importedSession struct {
	rec *sessionstore.Record
	// filters are the NATS subjects of its subscriptions, owed the sequences in
	// nats-server's message stream it has not acknowledged.
	filters []string
	owed    map[uint64]bool
	// heldFrom is the queue sequence of the first publish forwardHeld forwarded, 0 without one.
	heldFrom uint64
}

// ImportNATSMQTT copies what nats-server's own MQTT support stored in this
// account: retained messages, the sessions of clients that connected with Clean
// Session 0, and the QoS 1 and 2 messages those sessions have not acknowledged.
// It only reads nats-server's streams. Run it with nats-server's MQTT listener
// off and before any client reaches a natsmqtt5 broker: what natsmqtt5 already
// holds for a topic or a Client Identifier is left as it is.
func (b *Broker) ImportNATSMQTT(ctx context.Context) (ImportResult, error) {
	var res ImportResult
	q := b.queue.Load()
	if b.retain == nil || b.store == nil || q == nil {
		return res, errors.New("natsmqtt5: the import needs retained messages, persistent sessions and the offline queue")
	}
	if err := b.importRetained(ctx, &res); err != nil {
		return res, fmt.Errorf("natsmqtt5: importing retained messages: %w", err)
	}
	if err := b.importSessions(ctx, q, &res); err != nil {
		return res, fmt.Errorf("natsmqtt5: importing sessions: %w", err)
	}
	return res, nil
}

// askAgain makes a read of nats-server's data again while it gets no answer. On a
// cluster, a stream or consumer whose replicas are electing a leader, as after a
// restart, stays silent, so each request has its own limit and ctx bounds them all.
func askAgain[T any](ctx context.Context, logger *slog.Logger, what string, read func(context.Context) (T, error)) (T, error) {
	for {
		try, cancel := context.WithTimeout(ctx, 5*time.Second)
		v, err := read(try)
		cancel()
		unanswered := errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) ||
			errors.Is(err, nats.ErrNoResponders)
		if !unanswered || ctx.Err() != nil {
			return v, err
		}
		logger.Warn("no answer from JetStream, asking again", "what", what, "error", err)
		select {
		case <-ctx.Done():
			return v, err
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// nmqttMessage is the first message of stream at or after seq on a subject matching filter.
func (b *Broker) nmqttMessage(ctx context.Context, stream jetstream.Stream, seq uint64, filter string) (*jetstream.RawStreamMsg, error) {
	return askAgain(ctx, b.logger, filter, func(try context.Context) (*jetstream.RawStreamMsg, error) {
		return stream.GetMsg(try, seq, jetstream.WithGetMsgSubject(filter))
	})
}

func (b *Broker) nmqttStream(ctx context.Context, name string) (jetstream.Stream, error) {
	return askAgain(ctx, b.logger, name, func(try context.Context) (jetstream.Stream, error) {
		return b.js.Stream(try, name)
	})
}

// lastMessages calls fn with each message of a stream that keeps the newest per
// subject. A missing stream holds nothing.
func (b *Broker) lastMessages(ctx context.Context, name string, fn func(*jetstream.RawStreamMsg) error) error {
	stream, err := b.nmqttStream(ctx, name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	// These streams keep one message per subject, so every message in them is the newest of
	// its own. They are walked by sequence: a topic level that is just "*" or ">" is a
	// literal token in the stored subject, and asking for that subject would match others.
	for seq := uint64(1); ; seq++ {
		m, err := b.nmqttMessage(ctx, stream, seq, ">")
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading %s: %w", name, err)
		}
		seq = m.Sequence
		if err := fn(m); err != nil {
			return err
		}
	}
}

func (b *Broker) importRetained(ctx context.Context, res *ImportResult) error {
	return b.lastMessages(ctx, nmqttRetainedStream, func(m *jetstream.RawStreamMsg) error {
		natsSubject, ok := strings.CutPrefix(m.Subject, nmqttRetainedRoot)
		if !ok {
			return nil
		}
		payload, qos, ok := decodeNMQTTRetained(m)
		if !ok {
			return nil // a delete marker
		}
		name := b.codec.SubjectToName(natsSubject)
		subject, err := b.codec.NameToSubject(name)
		if err != nil {
			res.skip("retained message on %q: %v", name, err)
			return nil
		}
		if b.retain.Known(name) {
			res.skip("retained message on %q: natsmqtt5 already has one, or cleared it", name)
			return nil
		}
		p := &packet.Publish{Topic: name, Payload: payload, QoS: qos, Retain: true}
		if err := b.retain.Put(ctx, subject, "", "", p); err != nil {
			return fmt.Errorf("storing the retained message on %q: %w", name, err)
		}
		res.Retained++
		return nil
	})
}

// decodeNMQTTRetained reads both layouts nats-server has written: headers with
// the payload as the body, and before them a JSON document.
func decodeNMQTTRetained(m *jetstream.RawStreamMsg) (payload []byte, qos packet.QoS, ok bool) {
	if flags := m.Header.Get(nmqttFlagsHeader); flags != "" {
		f, err := strconv.ParseUint(flags, 16, 8) // a delete marker starts with "-"
		if err != nil || len(m.Data) == 0 {
			return nil, 0, false
		}
		return m.Data, packet.QoS(f >> 1 & 3), true
	}
	var old struct {
		Msg   string `json:"msg"`
		Flags byte   `json:"flags"`
	}
	if json.Unmarshal(m.Data, &old) != nil {
		return nil, 0, false
	}
	data, err := base64.StdEncoding.DecodeString(old.Msg)
	if err != nil || len(data) == 0 {
		return nil, 0, false
	}
	return data, packet.QoS(old.Flags >> 1 & 3), true
}

func (b *Broker) importSessions(ctx context.Context, q *queue.Queue, res *ImportResult) error {
	var sessions []*importedSession
	queued := map[uint64]nmqttQueued{}
	err := b.lastMessages(ctx, nmqttSessionStream, func(m *jetstream.RawStreamMsg) error {
		var old nmqttSession
		if err := json.Unmarshal(m.Data, &old); err != nil {
			res.skip("session record %s: %v", m.Subject, err)
			return nil
		}
		if old.Clean || old.ID == "" {
			return nil
		}
		s, err := b.readSession(ctx, old, queued, res)
		if s != nil {
			sessions = append(sessions, s)
		}
		return err
	})
	if err != nil || len(sessions) == 0 {
		return err
	}

	// The queue copies first, in nats-server's order, then the records that point at them.
	order := make([]uint64, 0, len(queued))
	for seq := range queued {
		order = append(order, seq)
	}
	slices.Sort(order)
	copies := make(map[uint64]sessionstore.Delivered, len(order))
	for _, seq := range order {
		m := queued[seq]
		name := b.codec.SubjectToName(m.subject)
		subject, err := b.codec.NameToSubject(name)
		if err != nil {
			res.skip("queued message on %q: %v", name, err)
			continue
		}
		// A store failure ends the import before any session is written: a record
		// made without the message would be skipped by the next run, and lose it.
		d, err := b.queueImported(ctx, q, name, subject, m)
		if err != nil {
			return fmt.Errorf("queueing the message on %q: %w", name, err)
		}
		copies[seq] = d
		res.Queued++
	}
	if err := b.forwardHeld(ctx, q, sessions, res); err != nil {
		return err
	}
	last, err := q.LastSeq(ctx)
	if err != nil {
		return err
	}
	for _, s := range sessions {
		from, delivered := replayOf(s, order, queued, copies, last)
		if err := b.createImported(ctx, s, from, delivered, res); err != nil {
			return err
		}
	}
	return nil
}

// forwardHeld delivers the QoS 2 publishes nats-server had received and was waiting
// to have released ($MQTT_qos2in), for the sessions being imported, and records each
// Packet Identifier as received. natsmqtt5 forwards a QoS 2 message when its PUBLISH
// arrives, which MQTT allows (3.1.1 section 4.3.3), so this leaves the session as if it
// had received it: the client's PUBREL is answered, and a PUBLISH sent again is not
// forwarded twice.
func (b *Broker) forwardHeld(ctx context.Context, q *queue.Queue, sessions []*importedSession, res *ImportResult) error {
	byID := make(map[string]*importedSession, len(sessions))
	for _, s := range sessions {
		byID[s.rec.ClientID] = s
	}
	return b.lastMessages(ctx, nmqttHeldStream, func(m *jetstream.RawStreamMsg) error {
		// $MQTT.qos2.in.<client id>.<packet identifier>; a client id has no ".".
		clientID, id, _ := strings.Cut(strings.TrimPrefix(m.Subject, nmqttHeldRoot), ".")
		pi, err := strconv.ParseUint(id, 10, 16)
		s := byID[clientID]
		if err != nil || s == nil {
			return nil // a session that is not kept, or was imported before
		}
		// "2" and then the PUBLISH flags as one hex digit; RETAIN is the low bit.
		h := m.Header.Get(nmqttQoSHeader)
		retain := len(h) > 1 && strings.IndexByte("13579bdf", h[1]) >= 0
		name := b.codec.SubjectToName(m.Header.Get(nmqttSubjectHeader))
		subject, err := b.codec.NameToSubject(name)
		if err != nil {
			res.skip("session %q, unreleased QoS 2 publish on %q: %v", clientID, name, err)
			return nil
		}
		p := &packet.Publish{Topic: name, Payload: m.Data, QoS: packet.QoS2, Retain: retain}
		msgID := "nats-mqtt-qos2-" + strconv.FormatUint(m.Sequence, 10)
		if retain {
			if err := b.retain.Put(ctx, subject, clientID, msgID, p); err != nil {
				return fmt.Errorf("storing the retained message on %q: %w", name, err)
			}
			if err := b.retainForNATSMQTT(ctx, subject, p); err != nil {
				return fmt.Errorf("storing the retained message on %q for nats-server: %w", name, err)
			}
		}
		msg := natsmsg.Encode(q.LiveSubject(subject), clientID, p)
		msg.Header.Set(natsmsg.HeaderMsgID, msgID)
		// Beside nats-server's listener its subscribers are owed the message too.
		if err := b.toNATSMQTT(ctx, subject, p.QoS, msg); err != nil {
			return fmt.Errorf("storing the message on %q for nats-server: %w", name, err)
		}
		copied, err := b.keepImported(ctx, q, subject, msgID, msg)
		if err != nil {
			return fmt.Errorf("queueing the message on %q: %w", name, err)
		}
		if err := b.nc.PublishMsg(msg); err != nil {
			return fmt.Errorf("publishing on %q: %w", name, err)
		}
		s.rec.ReceivedQoS2 = append(s.rec.ReceivedQoS2, uint16(pi))
		res.Queued++
		// Nobody has had it: every session's replay has to start at or before it.
		for _, each := range sessions {
			if each.heldFrom == 0 {
				each.heldFrom = copied.Seq
			}
		}
		return b.nc.FlushWithContext(ctx)
	})
}

// readSession turns one of nats-server's session records into ours and adds to
// queued the messages it is still owed.
func (b *Broker) readSession(ctx context.Context, old nmqttSession, queued map[uint64]nmqttQueued, res *ImportResult) (*importedSession, error) {
	if len(old.ID) > sessionstore.MaxPersistentClientIDLen {
		res.skip("session %q: the Client Identifier is over %d bytes", old.ID, sessionstore.MaxPersistentClientIDLen)
		return nil, nil
	}
	_, err := b.store.KV.Get(ctx, cluster.Key(old.ID))
	if err == nil {
		res.skip("session %q: natsmqtt5 already has one", old.ID)
		return nil, nil
	}
	if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}

	expiry := uint32(min(b.opts.MaxSessionExpiry/time.Second, math.MaxUint32)) //nolint:gosec // bounded by min, and not negative
	s := &importedSession{
		rec: &sessionstore.Record{
			Version:       sessionstore.SessionRecordVersion,
			ClientID:      old.ID,
			Owner:         "nats-server-import",
			ExpirySeconds: expiry,
			ExpiryKnown:   true,
		},
		owed: map[uint64]bool{},
	}
	keys := make([]string, 0, len(old.Subs))
	for k := range old.Subs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if strings.HasSuffix(key, nmqttParentSuffix) {
			continue
		}
		filter := nmqttFilter(b.codec.SubjectToName(key))
		subject, err := b.codec.FilterToSubject(filter)
		if err != nil {
			res.skip("session %q, subscription %q: %v", old.ID, filter, err)
			continue
		}
		qos := packet.QoS(min(old.Subs[key], 2))
		s.filters = append(s.filters, subject)
		s.rec.Subscriptions = append(s.rec.Subscriptions, sessionstore.Subscription{
			Filter:     filter,
			Opts:       packet.Subscription{Filter: filter, QoS: qos},
			GrantedQoS: qos,
		})
	}
	for _, cfg := range old.Cons {
		if cfg == nil || cfg.Durable == "" {
			continue
		}
		if err := b.readOwed(ctx, cfg, s.owed, queued); err != nil {
			return nil, fmt.Errorf("session %q: %w", old.ID, err)
		}
	}
	return s, nil
}

// nmqttFilter turns the NATS wildcards left in a converted subject back into MQTT's.
func nmqttFilter(name string) string {
	levels := strings.Split(name, "/")
	for i, l := range levels {
		switch l {
		case "*":
			levels[i] = "+"
		case ">":
			levels[i] = "#"
		}
	}
	return strings.Join(levels, "/")
}

// readOwed collects the messages one of nats-server's consumers has not had
// acknowledged: those above its acknowledgement floor.
func (b *Broker) readOwed(ctx context.Context, cfg *nats.ConsumerConfig, owed map[uint64]bool, queued map[uint64]nmqttQueued) error {
	info, err := b.nmqttConsumer(ctx, cfg.Durable)
	if errors.Is(err, nats.ErrConsumerNotFound) || errors.Is(err, nats.ErrStreamNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading consumer %s: %w", cfg.Durable, err)
	}
	stream, err := b.nmqttStream(ctx, nmqttMessageStream)
	if err != nil {
		return err
	}
	for seq := info.AckFloor.Stream + 1; ; seq++ {
		m, err := b.nmqttMessage(ctx, stream, seq, info.Config.FilterSubject)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading %s: %w", nmqttMessageStream, err)
		}
		seq = m.Sequence
		// Without the header nats-server does not deliver it either.
		h := m.Header.Get(nmqttQoSHeader)
		if h == "" || h[0] < '1' || h[0] > '2' {
			continue
		}
		owed[seq] = true
		// One natsmqtt5 stored for nats-server's subscribers keeps its own id.
		id := m.Header.Get(natsmsg.HeaderMsgID)
		if id == "" {
			id = "nats-mqtt-" + strconv.FormatUint(seq, 10)
		}
		queued[seq] = nmqttQueued{
			id:      id,
			subject: strings.TrimPrefix(m.Subject, nmqttMessageRoot),
			qos:     packet.QoS(h[0] - '0'),
			data:    m.Data,
		}
	}
}

// nmqttConsumer is the state of one of nats-server's consumers.
func (b *Broker) nmqttConsumer(ctx context.Context, durable string) (*nats.ConsumerInfo, error) {
	legacy, err := b.nc.JetStream()
	if err != nil {
		return nil, err
	}
	return askAgain(ctx, b.logger, "consumer "+durable, func(try context.Context) (*nats.ConsumerInfo, error) {
		return legacy.ConsumerInfo(nmqttMessageStream, durable, nats.Context(try))
	})
}

// queueImported stores one message in the offline queue.
func (b *Broker) queueImported(ctx context.Context, q *queue.Queue, name, subject string, m nmqttQueued) (sessionstore.Delivered, error) {
	msg := natsmsg.Encode(q.LiveSubject(subject), "", &packet.Publish{Topic: name, Payload: m.data, QoS: m.qos})
	return b.keepImported(ctx, q, subject, m.id, msg)
}

// keepImported stores msg's queue copy under id, which also marks the live copy.
func (b *Broker) keepImported(ctx context.Context, q *queue.Queue, subject, id string, msg *nats.Msg) (sessionstore.Delivered, error) {
	msg.Header.Set(natsmsg.HeaderMsgID, id)
	msg.Header.Set(jetstream.MsgIDHeader, id)
	if err := q.Keep(ctx, b.js, subject, msg); err != nil {
		return sessionstore.Delivered{}, err
	}
	stored, err := strconv.ParseUint(msg.Header.Get(natsmsg.HeaderQueueSeq), 10, 64)
	return sessionstore.Delivered{ID: id, Seq: stored}, err
}

// replayOf is where an imported session's replay starts, the first message it is
// owed, and the copies from there it is not owed (another session's, which its
// filters also match), which are recorded as delivered.
func replayOf(s *importedSession, order []uint64, queued map[uint64]nmqttQueued,
	copies map[uint64]sessionstore.Delivered, last uint64) (from uint64, delivered []sessionstore.Delivered) {
	from = last + 1
	if s.heldFrom != 0 {
		from = s.heldFrom
	}
	for seq := range s.owed {
		if c, ok := copies[seq]; ok && c.Seq < from {
			from = c.Seq
		}
	}
	for _, seq := range order {
		c, ok := copies[seq]
		if !ok || s.owed[seq] || c.Seq < from {
			continue
		}
		if slices.ContainsFunc(s.filters, func(f string) bool { return subjectMatches(f, queued[seq].subject) }) {
			delivered = append(delivered, c)
		}
	}
	return from, delivered
}

// createImported writes the released record of one imported session.
func (b *Broker) createImported(ctx context.Context, s *importedSession, from uint64, delivered []sessionstore.Delivered, res *ImportResult) error {
	rec := s.rec
	rec.AwayAt = time.Now()
	rec.AwayFromSeq = from
	rec.DeliveredOver = delivered
	rec.ExpiresAt = time.Now().Add(time.Duration(rec.ExpirySeconds) * time.Second)
	if lost := b.store.SpillDelivered(rec, b.store.ValueLimit(), nil); lost > 0 {
		res.skip("session %q: %d already-acknowledged ids not kept, it may be sent those again", rec.ClientID, lost)
	}
	_, err := b.store.KV.Create(ctx, cluster.Key(rec.ClientID), sessionstore.EncodeRecord(rec))
	if errors.Is(err, jetstream.ErrKeyExists) {
		res.skip("session %q: natsmqtt5 already has one", rec.ClientID)
		return nil
	}
	if err != nil {
		return fmt.Errorf("storing session %q: %w", rec.ClientID, err)
	}
	res.Sessions++
	return nil
}

// subjectMatches reports whether the NATS subject is one filter subscribes to,
// counting the parent of a trailing ">" as MQTT's "#" does.
func subjectMatches(filter, subject string) bool {
	f, s := strings.Split(filter, "."), strings.Split(subject, ".")
	for i, tok := range f {
		if tok == ">" {
			return true
		}
		if i >= len(s) || (tok != "*" && tok != s[i]) {
			return false
		}
	}
	return len(f) == len(s)
}
