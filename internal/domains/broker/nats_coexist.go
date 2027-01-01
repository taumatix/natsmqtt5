package broker

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"

	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
)

// Running beside nats-server's MQTT listener (Options.NATSMQTTCoexist), so that
// clients move one at a time and nothing is stopped.
//
// Each side publishes what the other's subscribers look for:
//
//   - natsmqtt5 marks a live copy with the Nmqtt-Pub header and stores QoS 1 and 2
//     publishes under $MQTT.msgs, as nats-server's own publisher does, and writes
//     retained messages to $MQTT.rmsgs in nats-server's format.
//   - natsmqtt5 reads $MQTT.msgs through a consumer of its own, and $MQTT.rmsgs as
//     it changes. A message takes the id "nats-mqtt-<sequence>" from its place in
//     nats-server's stream, so a session taken over later can tell which queued
//     copies its client had acknowledged.
//
// A client's session moves when it first connects here.

const (
	// coexistConsumer is natsmqtt5's consumer on nats-server's message stream. The
	// brokers share it, so each message is handled once and in order.
	coexistConsumer = "natsmqtt5_coexist"
	// nmqttOrigin marks the retained messages natsmqtt5 writes for nats-server.
	nmqttOrigin       = "natsmqtt5"
	nmqttOriginHeader = "Nmqtt-ROrigin"
	nmqttTopicHeader  = "Nmqtt-RTopic"
	nmqttOutStream    = "$MQTT_out"
	// coexistWait bounds how long a CONNECT waits for the messages nats-server
	// already holds to reach the offline queue.
	coexistWait = 15 * time.Second
)

type coexist struct {
	messages jetstream.ConsumeContext
	retained jetstream.ConsumeContext
	consumer jetstream.Consumer
}

// startCoexist begins following nats-server's MQTT streams. It returns once the
// retained messages nats-server holds are in natsmqtt5's.
func (b *Broker) startCoexist(ctx context.Context) error {
	if !b.opts.NATSMQTTCoexist {
		return nil
	}
	q := b.queue.Load()
	if b.opts.SubjectPrefix != "" || b.retain == nil || b.store == nil || q == nil {
		return errors.New("running beside nats-server's MQTT needs no subject prefix, retained messages, persistent sessions and the offline queue")
	}
	if !b.opts.ReconnectCatchUp {
		b.logger.Warn("running beside nats-server's MQTT without ReconnectCatchUp (-reconnect-catch-up): " +
			"a NATS server restart can cost a connected client a message")
	}
	msgs, err := b.js.Stream(ctx, nmqttMessageStream)
	if err != nil {
		return fmt.Errorf("reading %s, which nats-server makes when its first MQTT client connects: %w", nmqttMessageStream, err)
	}
	// Everything the stream holds, not only what comes next: it holds what
	// nats-server's sessions have yet to acknowledge.
	cons, err := msgs.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       coexistConsumer,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		MaxAckPending: 1, // one at a time keeps the order [MQTT-4.6.0-5]
	})
	if err != nil {
		return fmt.Errorf("creating the consumer %s on %s: %w", coexistConsumer, nmqttMessageStream, err)
	}
	c := &coexist{consumer: cons}
	since := cons.CachedInfo().Created
	c.messages, err = cons.Consume(func(m jetstream.Msg) { b.bridgeMessage(q, since, m) })
	if err != nil {
		return fmt.Errorf("consuming %s: %w", nmqttMessageStream, err)
	}
	if err := b.followRetained(ctx, c); err != nil {
		c.messages.Stop()
		return err
	}
	b.coexist = c
	return nil
}

func (b *Broker) stopCoexist() {
	if c := b.coexist; c != nil {
		c.messages.Stop()
		c.retained.Stop()
	}
}

// bridgeMessage takes one publish from nats-server's message stream into the
// offline queue and, when it is new, to the sessions connected here.
func (b *Broker) bridgeMessage(q *queue.Queue, since time.Time, m jetstream.Msg) {
	meta, err := m.Metadata()
	h := m.Headers().Get(nmqttQoSHeader)
	// One with a Mqtt5-Msg-Id is natsmqtt5's own, stored for nats-server's subscribers.
	if err != nil || m.Headers().Get(natsmsg.HeaderMsgID) != "" || h == "" || h[0] < '1' || h[0] > '2' {
		_ = m.Ack()
		return
	}
	name := b.codec.SubjectToName(strings.TrimPrefix(m.Subject(), nmqttMessageRoot))
	subject, err := b.codec.NameToSubject(name)
	if err != nil {
		b.logger.Warn("a message from nats-server's MQTT has a topic natsmqtt5 cannot carry", "topic", name, "error", err)
		_ = m.Ack()
		return
	}
	msg := natsmsg.Encode(q.LiveSubject(subject), "",
		&packet.Publish{Topic: name, Payload: m.Data(), QoS: packet.QoS(h[0] - '0')})
	// nats-server's QoS 1 and 2 subscribers skip a copy carrying this: they have it
	// from the stream.
	msg.Header.Set(nmqttQoSHeader, h[:1])
	ctx, cancel := context.WithTimeout(context.Background(), queue.KeepTimeout)
	defer cancel()
	id := "nats-mqtt-" + strconv.FormatUint(meta.Sequence.Stream, 10)
	if _, err := b.keepImported(ctx, q, subject, id, msg); err != nil {
		b.logger.Warn("queueing a message from nats-server's MQTT failed, trying again", "topic", name, "error", err)
		_ = m.NakWithDelay(time.Second)
		return
	}
	// A message from before the consumer is only for sessions that are away:
	// publishing it now would send connected subscribers old traffic.
	if !meta.Timestamp.Before(since) {
		if err := b.nc.PublishMsg(msg); err != nil {
			b.logger.Warn("publishing a message from nats-server's MQTT failed, trying again", "topic", name, "error", err)
			_ = m.NakWithDelay(time.Second)
			return
		}
	}
	_ = m.Ack()
}

// followRetained applies nats-server's retained messages, those it holds and each
// change to them.
func (b *Broker) followRetained(ctx context.Context, c *coexist) error {
	stream, err := b.js.Stream(ctx, nmqttRetainedStream)
	if err != nil {
		return fmt.Errorf("reading %s: %w", nmqttRetainedStream, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return err
	}
	cons, err := stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{DeliverPolicy: jetstream.DeliverAllPolicy})
	if err != nil {
		return fmt.Errorf("following %s: %w", nmqttRetainedStream, err)
	}
	ready := make(chan struct{})
	caughtUp := info.State.Msgs == 0
	if caughtUp {
		close(ready)
	}
	c.retained, err = cons.Consume(func(m jetstream.Msg) {
		meta, err := m.Metadata()
		if err != nil {
			return
		}
		b.bridgeRetained(stream, meta.Sequence.Stream, &jetstream.RawStreamMsg{Subject: m.Subject(), Header: m.Headers(), Data: m.Data()})
		if !caughtUp && meta.NumPending == 0 {
			caughtUp = true
			close(ready)
		}
	})
	if err != nil {
		return fmt.Errorf("following %s: %w", nmqttRetainedStream, err)
	}
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		c.retained.Stop()
		return fmt.Errorf("waiting for nats-server's retained messages: %w", ctx.Err())
	}
}

func (b *Broker) bridgeRetained(stream jetstream.Stream, seq uint64, m *jetstream.RawStreamMsg) {
	natsSubject, ok := strings.CutPrefix(m.Subject, nmqttRetainedRoot)
	if !ok || m.Header.Get(nmqttOriginHeader) == nmqttOrigin {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), queue.KeepTimeout)
	defer cancel()
	payload, qos, ok := decodeNMQTTRetained(m)
	// A change that a newer one has replaced (the stream keeps one per topic) is
	// not applied: the newer one may be ours, already in place. A clear is applied
	// anyway, because nats-server deletes its own marker at once.
	if ok {
		if _, err := stream.GetMsg(ctx, seq); errors.Is(err, jetstream.ErrMsgNotFound) {
			return
		}
	}
	name := b.codec.SubjectToName(natsSubject)
	subject, err := b.codec.NameToSubject(name)
	if err != nil {
		b.logger.Warn("a retained message from nats-server's MQTT has a topic natsmqtt5 cannot carry", "topic", name, "error", err)
		return
	}
	if !ok {
		payload = nil
	}
	p := &packet.Publish{Topic: name, Payload: payload, QoS: qos, Retain: true}
	if err := b.retain.Put(ctx, subject, "", "nats-mqtt-r"+strconv.FormatUint(seq, 10), p); err != nil {
		b.logger.Warn("storing a retained message from nats-server's MQTT failed", "topic", name, "error", err)
	}
}

// toNATSMQTT prepares a publish for nats-server's subscribers: msg's live copy is
// marked, and a QoS 1 or 2 message is stored where their consumers read. It runs
// before the offline queue's copy is stored, so that a session taken over never
// finds a message in the queue that nats-server's side does not know yet.
func (b *Broker) toNATSMQTT(ctx context.Context, subject string, qos packet.QoS, msg *nats.Msg) error {
	if b.coexist == nil {
		return nil
	}
	level := strconv.Itoa(int(qos))
	msg.Header.Set(nmqttQoSHeader, level)
	if qos == packet.QoS0 {
		return nil
	}
	id := msg.Header.Get(natsmsg.HeaderMsgID)
	_, err := b.js.PublishMsg(ctx, &nats.Msg{
		Subject: nmqttMessageRoot + subject,
		// The JetStream id drops the copy a resend of the same publish would add.
		Header: nats.Header{nmqttQoSHeader: {level}, natsmsg.HeaderMsgID: {id}, jetstream.MsgIDHeader: {id}},
		Data:   msg.Data,
	})
	return err
}

// retainForNATSMQTT writes a retained message, or its removal, as nats-server
// stores one.
func (b *Broker) retainForNATSMQTT(ctx context.Context, subject string, p *packet.Publish) error {
	if b.coexist == nil {
		return nil
	}
	flags := strconv.FormatUint(uint64(byte(p.QoS)<<1|1), 16)
	if len(p.Payload) == 0 {
		flags = "-" + flags
	}
	_, err := b.js.PublishMsg(ctx, &nats.Msg{
		Subject: nmqttRetainedRoot + subject,
		Header:  nats.Header{nmqttTopicHeader: {p.Topic}, nmqttOriginHeader: {nmqttOrigin}, nmqttFlagsHeader: {flags}},
		Data:    p.Payload,
	})
	return err
}

// nmqttSessionSubject is where nats-server keeps a client's session: a hash of the
// Client Identifier as getHash in server/events.go computes it.
func nmqttSessionSubject(clientID string) string {
	const digits = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	sum := sha256.Sum256([]byte(clientID))
	hash := make([]byte, 8)
	for i := range hash {
		hash[i] = digits[int(sum[i])%len(digits)]
	}
	return "$MQTT.sess." + string(hash)
}

// takeFromNATSMQTT moves the session nats-server holds for clientID here, unless
// natsmqtt5 already has one, and removes it there. A Clean Start only removes it.
func (b *Broker) takeFromNATSMQTT(ctx context.Context, clientID string, cleanStart bool) error {
	if b.coexist == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, coexistWait)
	defer cancel()
	sessions, err := b.js.Stream(ctx, nmqttSessionStream)
	if err != nil {
		return err
	}
	raw, err := sessions.GetLastMsgForSubject(ctx, nmqttSessionSubject(clientID))
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var old nmqttSession
	if err := json.Unmarshal(raw.Data, &old); err != nil || old.ID != clientID {
		return err
	}
	// First, so nats-server closes a connection still using the identifier and
	// acknowledges nothing more for it.
	seq, err := b.claimFromNATSServer(ctx, clientID, raw.Data)
	if err != nil {
		return err
	}
	if !old.Clean && !cleanStart {
		if err := b.moveSession(ctx, old); err != nil {
			return err
		}
	}
	return b.forgetNATSSession(ctx, sessions, seq, old)
}

// claimFromNATSServer writes the session record again the way a nats-server taking
// a client over does: every server watches the acknowledgements of those writes
// ($MQTT.JSA.<server>.SP.<client hash>.<n>), drops its copy of the session and
// closes the client's connection. It returns the sequence of the written record.
func (b *Broker) claimFromNATSServer(ctx context.Context, clientID string, record []byte) (uint64, error) {
	subject := nmqttSessionSubject(clientID)
	reply := "$MQTT.JSA." + nmqttOrigin + ".SP." + strings.TrimPrefix(subject, "$MQTT.sess.") + "." + nuid.Next()
	sub, err := b.nc.SubscribeSync(reply)
	if err != nil {
		return 0, err
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := b.nc.PublishMsg(&nats.Msg{Subject: subject, Reply: reply, Data: record}); err != nil {
		return 0, err
	}
	answer, err := sub.NextMsgWithContext(ctx)
	if err != nil {
		return 0, fmt.Errorf("claiming the session from nats-server: %w", err)
	}
	var ack struct {
		Seq   uint64          `json:"seq"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(answer.Data, &ack); err != nil || ack.Error != nil {
		return 0, fmt.Errorf("claiming the session from nats-server: %s", answer.Data)
	}
	return ack.Seq, nil
}

// moveSession writes natsmqtt5's record of one of nats-server's sessions.
func (b *Broker) moveSession(ctx context.Context, old nmqttSession) error {
	q := b.queue.Load()
	if err := b.awaitBridge(ctx); err != nil {
		return err
	}
	// Read before what the client is owed: a message queued up to here that is not
	// owed, the client has acknowledged.
	last, err := q.LastSeq(ctx)
	if err != nil {
		return err
	}
	var res ImportResult
	queued := map[uint64]nmqttQueued{}
	s, err := b.readSession(ctx, old, queued, &res)
	if err != nil || s == nil {
		return err // nil: natsmqtt5 has one already
	}
	owed := map[string]nmqttQueued{}
	for seq := range s.owed {
		owed[queued[seq].id] = queued[seq]
	}
	rec := s.rec
	from := uint64(math.MaxUint64)
	seen := map[string]uint64{}
	filters := make([]string, 0, len(rec.Subscriptions))
	for _, sub := range rec.Subscriptions {
		filters = append(filters, sub.Filter)
	}
	if read := q.ReplayFilters(filters); len(read) > 0 {
		if _, err := q.ReplaySeq(ctx, 1, read, func(m *nats.Msg) {
			id := natsmsg.ID(m)
			seq, _ := strconv.ParseUint(m.Header.Get(natsmsg.HeaderQueueSeq), 10, 64)
			seen[id] = seq
			if _, isOwed := owed[id]; isOwed {
				from = min(from, seq)
			}
		}); err != nil {
			return fmt.Errorf("reading the offline queue: %w", err)
		}
	}
	// Owed and no longer queued (the queue's age limit is not nats-server's): queue it.
	order := make([]uint64, 0, len(s.owed))
	for seq := range s.owed {
		order = append(order, seq)
	}
	slices.Sort(order)
	for _, seq := range order {
		m := queued[seq]
		if _, have := seen[m.id]; have {
			continue
		}
		name := b.codec.SubjectToName(m.subject)
		subject, err := b.codec.NameToSubject(name)
		if err != nil {
			continue
		}
		d, err := b.queueImported(ctx, q, name, subject, m)
		if err != nil {
			return err
		}
		from = min(from, d.Seq)
	}
	if err := b.forwardHeld(ctx, q, []*importedSession{s}, &res); err != nil {
		return err
	}
	if s.heldFrom != 0 {
		from = min(from, s.heldFrom)
	}
	from = min(from, last+1)
	delivered := deliveredBetween(seen, owed, from, last)
	if err := b.createImported(ctx, s, from, delivered, &res); err != nil {
		return err
	}
	for _, skipped := range res.Skipped {
		b.logger.Warn("not taken over from nats-server's MQTT", "client_id", old.ID, "what", skipped)
	}
	return nil
}

// awaitBridge waits until what nats-server's stream holds now has reached the
// offline queue.
func (b *Broker) awaitBridge(ctx context.Context) error {
	stream, err := b.js.Stream(ctx, nmqttMessageStream)
	if err != nil {
		return err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return err
	}
	target := info.State.LastSeq
	for {
		ci, err := b.coexist.consumer.Info(ctx)
		if err != nil {
			return err
		}
		if ci.AckFloor.Stream >= target || (ci.NumPending == 0 && ci.NumAckPending == 0) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("nats-server's messages have not all reached the offline queue: %w", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// forgetNATSSession removes a session nats-server held. Its consumers would
// otherwise keep every later message in nats-server's stream for a client that
// has left.
func (b *Broker) forgetNATSSession(ctx context.Context, sessions jetstream.Stream, seq uint64, old nmqttSession) error {
	legacy, err := b.nc.JetStream()
	if err != nil {
		return err
	}
	gone := func(err error) bool {
		return err == nil || errors.Is(err, nats.ErrConsumerNotFound) || errors.Is(err, nats.ErrStreamNotFound)
	}
	for _, cfg := range old.Cons {
		if cfg == nil || cfg.Durable == "" {
			continue
		}
		if err := legacy.DeleteConsumer(nmqttMessageStream, cfg.Durable, nats.Context(ctx)); !gone(err) {
			return err
		}
	}
	if old.PubRel != nil && old.PubRel.Durable != "" {
		if err := legacy.DeleteConsumer(nmqttOutStream, old.PubRel.Durable, nats.Context(ctx)); !gone(err) {
			return err
		}
	}
	// A QoS 2 publish left unreleased would be delivered in place of the next one
	// with its Packet Identifier, should the client ever go back.
	held, err := b.js.Stream(ctx, nmqttHeldStream)
	if err == nil {
		err = held.Purge(ctx, jetstream.WithPurgeSubject(nmqttHeldRoot+old.ID+".*"))
	}
	if err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		return err
	}
	if err := sessions.DeleteMsg(ctx, seq); err != nil && !errors.Is(err, jetstream.ErrMsgNotFound) {
		return err
	}
	return nil
}

// deliveredBetween is the queued copies from from to last that the client is not
// owed: nats-server's session had acknowledged them.
func deliveredBetween(seen map[string]uint64, owed map[string]nmqttQueued, from, last uint64) []sessionstore.Delivered {
	var out []sessionstore.Delivered
	for id, seq := range seen {
		if _, isOwed := owed[id]; !isOwed && seq >= from && seq <= last {
			out = append(out, sessionstore.Delivered{ID: id, Seq: seq})
		}
	}
	slices.SortFunc(out, func(a, b sessionstore.Delivered) int { return cmp.Compare(a.Seq, b.Seq) })
	return out
}
