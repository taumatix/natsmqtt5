package broker

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
)

// The shared-subscription backlog.
//
// A shared subscription hands each message to one of its member sessions,
// chosen "on a message by message basis" by whatever criteria the server likes
// (MQTT-5.0 §4.8.2), and once chosen the message is part of that session's
// state [MQTT-4.5.0-1]. A NATS queue group alone chooses among members whether
// or not their client is connected, and a member with no connection had
// nowhere to put its share: a probe of v0.9.0 lost 27 of 40 messages that way.
//
// With the offline queue on, every QoS 1 and 2 message already has a copy in
// the queue stream, so each shared subscription gets a durable pull consumer
// on that stream, filtered to its Topic Filter. Only a member with a
// connection pulls from it, one message at a time and only when its client has
// room under Receive Maximum, so the work goes to members that can take it, on
// any broker. With no member connected the messages wait in the consumer for
// the first one back, which is §4.8.2's "undelivered messages associated with"
// the subscription. The live copy of a queued message is skipped by every
// member, so each message reaches the group once.
//
// QoS 0 messages, and messages published straight onto NATS, have no queue copy
// and still go through the NATS queue group.

// sharedPullWait bounds one pull request. An idle member re-issues one this
// often, which is also how quickly it notices that its connection has gone or
// its subscription was removed.
const sharedPullWait = 2 * time.Second

// memberOf is s as a member of the shared subscription sub.
func memberOf(s *session, sub *subscription) queue.Member {
	return queue.Member{Share: sub.share, Subject: sub.subject, ClientID: s.clientID, Instance: s.instance}
}

// sharedItem is a message a member pulled from a backlog, on its way to the
// delivery goroutine. done receives whether the session took it.
type sharedItem struct {
	sub *subscription
	msg *nats.Msg
	// ack is the JetStream acknowledgement subject of the pulled message, and
	// seq its sequence in the queue stream.
	ack  string
	seq  uint64
	done chan bool
	// held is set by the delivery goroutine, before it answers on done, when a
	// PUBLISH awaiting a PUBACK now stands for the message. The session then
	// owns the JetStream acknowledgement (see session.completeInflight and
	// session.handBackHeld) and the puller must not give it.
	held bool
}

// sharedBacklog is a shared subscription's backlog consumer. above is 0 for the
// backlog a subscription was made with, which holds every queued message it
// matches. One given to a subscription made while the queue was off
// (Broker.giveBacklog) holds only the messages queued after above.
type sharedBacklog struct {
	cons  jetstream.Consumer
	above uint64
}

// delivers reports whether the backlog holds the queued message seq, so that its
// live copy is to be skipped.
func (b *sharedBacklog) delivers(seq uint64) bool { return b.above == 0 || seq > b.above }

// backlog is the subscription's backlog, or nil when it has none.
func (s *subscription) backlog() *sharedBacklog { return s.backlogAt.Load() }

// startPulling makes this connection a puller for every shared subscription
// with a backlog that its session holds. It is idempotent per subscription,
// so the delivery goroutine and a SUBSCRIBE may both call it.
func (c *conn) startPulling() {
	for _, sub := range c.sess.subscriptions() {
		c.startPull(sub)
	}
}

func (c *conn) startPull(sub *subscription) {
	if sub.backlog() == nil {
		return
	}
	c.pullMu.Lock()
	defer c.pullMu.Unlock()
	if c.pulling[sub] {
		return
	}
	c.pulling[sub] = true
	c.broker.pullWG.Add(1)
	c.broker.pullers.Add(1)
	go c.pull(sub)
}

// pull takes the subscription's messages from its backlog for as long as this
// connection is the session's and the subscription is in it.
func (c *conn) pull(sub *subscription) {
	defer c.broker.pullWG.Done()
	defer c.broker.pullers.Add(-1)
	defer func() {
		c.pullMu.Lock()
		delete(c.pulling, sub)
		c.pullMu.Unlock()
	}()
	for sub.live.Load() {
		// Room under the client's Receive Maximum first (MQTT-5.0 §4.9), so a
		// member never holds a message it cannot send while another could.
		select {
		case c.quota <- struct{}{}:
		case <-c.done:
			return
		}
		// Any further room is taken without waiting, so a backlog comes in one
		// round trip per quota's worth rather than one per message, and the
		// member still never holds more than its client could be sent.
		slots := 1
		for slots < sharedMaxBatch {
			select {
			case c.quota <- struct{}{}:
				slots++
				continue
			default:
			}
			break
		}
		var msgs []jetstream.Msg
		var err error
		if slots > 1 {
			msgs, err = c.fetchNoWait(sub, slots)
		}
		if len(msgs) == 0 {
			// Nothing waiting (or a single slot): wait for one message.
			for ; slots > 1; slots-- {
				c.releaseQuota()
			}
			var m jetstream.Msg
			if m, err = c.fetchOne(sub); m != nil {
				msgs = []jetstream.Msg{m}
			}
		}
		for ; slots > len(msgs); slots-- {
			c.releaseQuota()
		}
		if len(msgs) == 0 {
			if err != nil {
				c.healBacklog(sub)
				select {
				case <-time.After(sharedPullWait):
				case <-c.done:
					return
				}
			}
			continue
		}
		for i, m := range msgs {
			if !c.pullOne(sub, m) {
				// The connection ended with messages still in hand: others can have them.
				for _, rest := range msgs[i+1:] {
					_ = rest.Nak()
					c.releaseQuota()
				}
				return
			}
		}
	}
}

// pullOne hands one pulled message, whose quota slot the caller holds, to the
// delivery goroutine and settles it. It reports false when the connection ended
// before the delivery goroutine took it.
func (c *conn) pullOne(sub *subscription, m jetstream.Msg) bool {
	header := m.Headers()
	var seq uint64
	if meta, err := m.Metadata(); err == nil {
		header = natsmsg.SetArrived(header, meta.Timestamp)
		seq = meta.Sequence.Stream
	}
	it := &sharedItem{
		seq:  seq,
		sub:  sub,
		msg:  &nats.Msg{Subject: c.broker.queue.Load().LiveSubject(m.Subject()), Header: header, Data: m.Data()},
		ack:  m.Reply(),
		done: make(chan bool, 1),
	}
	var taken bool
	select {
	case c.shared <- it:
		// The delivery goroutine answers every item it takes, even on a
		// connection that is closing: once a PUBLISH is in flight the
		// session owns the message, and handing it to another member too
		// would deliver it twice.
		taken = <-it.done
	case <-c.done:
		c.releaseQuota()
		_ = m.Nak()
		return false
	}
	if taken {
		// A QoS 1 message in flight stays unacknowledged until the PUBACK, so
		// that it can go to another member if this session ends first
		// (MQTT-5.0 §4.8.2). Anything else is settled: QoS 0 has no
		// acknowledgement, and a message no member wants is done with.
		if !it.held {
			_ = m.Ack()
		}
	} else {
		// Not this member's after all: another can have it now.
		_ = m.Nak()
	}
	return true
}

// healBacklog makes the member's backlog again after a pull failed. The usual
// cause is that the last member of the group left just as this session joined
// and deleted the consumer (shared_members.go); the group is this session's now,
// and what was in the old consumer went with the subscription it belonged to.
// It is the same call that created the consumer, so it is harmless when the
// failure was only NATS being away.
func (c *conn) healBacklog(sub *subscription) {
	q := c.broker.queue.Load()
	if q == nil || !sub.live.Load() {
		return
	}
	select {
	case <-c.done:
		// A puller whose connection has ended (its fetch was still running)
		// must not make the group again, nor write the entry, for a session
		// that is away: its entry is the refresh's and the sweep's to keep or
		// drop.
		return
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), natsFlushTimeout)
	defer cancel()
	if _, err := q.JoinGroup(ctx, memberOf(c.sess, sub)); err != nil {
		c.logger.Debug("making a shared subscription's backlog again failed", "filter", sub.filter, "error", err)
		return
	}
	if !sub.live.Load() {
		// Unsubscribed while this ran: the entry just written is not wanted.
		c.broker.leaveGroup(c.sess, sub.filter)
	}
}

// fetchOne pulls at most one message, waiting up to sharedPullWait. It
// returns a nil message and nil error when there was none to take.
func (c *conn) fetchOne(sub *subscription) (jetstream.Msg, error) {
	batch, err := sub.backlog().cons.Fetch(1, jetstream.FetchMaxWait(sharedPullWait))
	if err != nil {
		c.logger.Debug("pulling from a shared subscription's backlog failed", "filter", sub.filter, "error", err)
		return nil, err
	}
	var got jetstream.Msg
	for m := range batch.Messages() {
		got = m
	}
	if err := batch.Error(); got == nil && err != nil &&
		!errors.Is(err, nats.ErrTimeout) && !errors.Is(err, jetstream.ErrNoMessages) {
		c.logger.Debug("pulling from a shared subscription's backlog failed", "filter", sub.filter, "error", err)
		return nil, err
	}
	return got, nil
}

// sharedMaxBatch bounds how many messages one pull asks for. The free room
// under the client's Receive Maximum bounds it further.
const sharedMaxBatch = 64

// fetchNoWait takes up to n messages that are waiting now, without waiting for
// more. It returns none when the backlog is empty.
func (c *conn) fetchNoWait(sub *subscription, n int) ([]jetstream.Msg, error) {
	batch, err := sub.backlog().cons.FetchNoWait(n)
	if err != nil {
		c.logger.Debug("pulling from a shared subscription's backlog failed", "filter", sub.filter, "error", err)
		return nil, err
	}
	var got []jetstream.Msg
	for m := range batch.Messages() {
		got = append(got, m)
	}
	if hook := c.broker.sharedFetchHook.Load(); hook != nil {
		(*hook)(n, len(got))
	}
	if err := batch.Error(); len(got) == 0 && err != nil &&
		!errors.Is(err, nats.ErrTimeout) && !errors.Is(err, jetstream.ErrNoMessages) {
		c.logger.Debug("pulling from a shared subscription's backlog failed", "filter", sub.filter, "error", err)
		return nil, err
	}
	return got, nil
}

// deliverShared runs on the delivery goroutine. The puller holds a quota slot
// for it, which this either spends on the PUBLISH or gives back. It reports
// whether the session took the message.
func (c *conn) deliverShared(it *sharedItem) (bool, error) {
	if !it.sub.live.Load() {
		c.releaseQuota()
		return false, nil
	}
	subject, ok := topic.TrimPrefix(c.broker.opts.SubjectPrefix, it.msg.Subject)
	name := c.broker.codec.SubjectToName(subject)
	if !ok || c.broker.codec.Hidden(subject) || !topic.Match(it.sub.filter, name) {
		// The consumer's filter is coarser than MQTT's, as a NATS subscription
		// is (MQTT-5.0 §4.7.2): no member of this group wants it.
		c.releaseQuota()
		return true, nil
	}
	d := c.deliveryFor(it.sub, name, it.msg)
	if d == nil {
		c.releaseQuota()
		return false, nil
	}
	d.ackSubject, d.recordSeq = it.ack, it.seq
	d.quotaHeld = true
	if d.qos == packet.QoS0 {
		// Granted QoS 0: nothing will be in flight to hold the slot.
		c.releaseQuota()
		d.quotaHeld = false
	}
	err := c.deliver(d)
	it.held = d.held
	return true, err
}
