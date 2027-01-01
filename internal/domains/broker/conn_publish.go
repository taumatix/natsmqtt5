package broker

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
	"github.com/taumatix/natsmqtt5/internal/domains/retained"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
)

// handlePublish processes a PUBLISH from the client: resolve any Topic Alias,
// check the topic and the QoS, authorize, store or clear the retained message,
// hand the message to NATS, and acknowledge as the QoS requires
// (MQTT-5.0 §3.3.4, Table 3-3).
func (c *conn) handlePublish(ctx context.Context, p *packet.Publish) error {
	// "A PUBLISH packet sent from a Client to a Server MUST NOT contain a
	// Subscription Identifier" [MQTT-3.3.4-6]. The decoder accepts the property
	// because the server sends it; from a client it is a Protocol Error, answered
	// with DISCONNECT 0x82 and the connection closed [MQTT-4.13.1-1] before
	// anything is acknowledged or forwarded.
	if p.Properties != nil && len(p.Properties.SubscriptionIdentifiers) > 0 {
		c.sendDisconnect(packet.ProtocolError, "a PUBLISH from a client must not carry a Subscription Identifier")
		return errors.New("PUBLISH carrying a Subscription Identifier")
	}

	if p.QoS > c.broker.opts.maxQoS {
		// [MQTT-3.2.2-11] makes this a protocol error the server reports with
		// 0x9B.
		c.sendDisconnect(packet.QoSNotSupported,
			fmt.Sprintf("QoS %d exceeds the broker's maximum of %d", p.QoS, c.broker.opts.maxQoS))
		return fmt.Errorf("PUBLISH at QoS %d above the broker maximum", p.QoS)
	}
	if p.Retain && !c.broker.retainAvailable() {
		// [MQTT-3.2.2-14]
		c.sendDisconnect(packet.RetainNotSupported, "this broker has retained messages disabled")
		return errors.New("retained PUBLISH but retained messages are disabled")
	}

	// "The Response Topic MUST NOT contain wildcard characters" [MQTT-3.3.2-14].
	// The packet parsed, so it is not Malformed; it holds data the protocol does
	// not allow, which is a Protocol Error (MQTT-5.0 §1.2): DISCONNECT 0x82 and
	// the connection closed [MQTT-4.13.1-1]. 0x90 would describe this PUBLISH's own
	// Topic Name, and a QoS 0 PUBLISH has no acknowledgement to carry it.
	if p.Properties != nil && hasWildcard(p.Properties.ResponseTopic) {
		c.sendDisconnect(packet.ProtocolError,
			fmt.Sprintf("the Response Topic %q contains a wildcard", p.Properties.ResponseTopic))
		return errors.New("PUBLISH with a wildcard in its Response Topic")
	}

	topicName, err := c.resolveAlias(p)
	if err != nil {
		return err
	}
	if err := c.broker.codec.ValidateName(topicName); err != nil {
		return c.rejectPublish(p, packet.TopicNameInvalid, err.Error())
	}
	if c.broker.restrictsName(topicName) {
		// MQTT-5.0 §4.7.2 (dollar.go).
		return c.rejectPublish(p, packet.TopicNameInvalid, "clients may not publish to topics starting with $")
	}

	// "If it receives more than Receive Maximum QoS 1 and QoS 2 PUBLISH packets
	// where it has not sent a PUBACK or PUBCOMP in response, the Server uses a
	// DISCONNECT packet with Reason Code 0x93 (Receive Maximum exceeded)"
	// (MQTT-5.0 §3.3.4), a Protocol Error the Server answers by closing the
	// connection [MQTT-4.13.1-1]. A QoS 1 PUBLISH is answered before the next
	// packet is read, so only QoS 2 can pile up.
	if p.QoS == packet.QoS2 {
		if _, resent := c.openQoS2[p.PacketID]; !resent {
			if len(c.openQoS2) >= int(c.receiveMax) {
				c.sendDisconnect(packet.ReceiveMaximumExceeded,
					fmt.Sprintf("more than the Receive Maximum of %d QoS 2 PUBLISH packets are unacknowledged", c.receiveMax))
				return errors.New("PUBLISH over the Receive Maximum")
			}
			if c.openQoS2 == nil {
				c.openQoS2 = make(map[uint16]struct{})
			}
			c.openQoS2[p.PacketID] = struct{}{}
		}
	}

	// A QoS 2 PUBLISH whose Packet Identifier is already outstanding is a
	// redelivery: acknowledge it, but do not deliver the message twice
	// (MQTT-5.0 §4.3.3).
	if p.QoS == packet.QoS2 && c.sess.markQoS2Received(p.PacketID) {
		return c.write(&packet.Pubrec{Ack: packet.Ack{PacketID: p.PacketID}})
	}

	if a := c.broker.opts.Authorizer; a != nil {
		identity, username := c.sess.principal()
		req := &auth.AuthzRequest{
			Action: auth.ActionPublish, ClientID: c.sess.clientID, Identity: identity,
			Username: username, Topic: topicName, QoS: p.QoS, Retain: p.Retain,
		}
		if err := a.Authorize(ctx, req); err != nil {
			c.logger.Debug("publish denied", "topic", topicName, "error", err)
			if errors.Is(err, auth.ErrAuthorizerUnavailable) {
				return c.rejectPublish(p, packet.ImplementationSpecificError, "")
			}
			return c.rejectPublish(p, packet.NotAuthorized, "")
		}
	}

	subject, err := c.broker.codec.NameToSubject(topicName)
	if err != nil {
		return c.rejectPublish(p, packet.TopicNameInvalid, err.Error())
	}
	full := topic.Prefix(c.broker.opts.SubjectPrefix, subject)

	// The retained store is updated before the message is fanned out, so a
	// subscriber that arrives immediately after cannot see the message on the
	// wire but miss it in the retained set.
	id := natsmsg.NewID()
	dedupe := c.broker.opts.DurablePublishDedupe && p.QoS > packet.QoS0
	if chosen := c.clientChosenID(p); chosen != "" {
		id, dedupe = chosen, true
	} else if dedupe {
		id = c.sess.publishIDs.idFor(p.PacketID, p.Dup, topicName, p.Payload, id)
	}
	if p.Retain {
		if err := c.broker.retain.Put(ctx, subject, c.sess.clientID, id, p); err != nil {
			c.logger.Warn("storing a retained message failed", "topic", topicName, "error", err)
			return c.rejectPublish(p, packet.UnspecifiedError, "could not store the retained message")
		}
		if err := c.broker.retainForNATSMQTT(ctx, subject, p); err != nil {
			c.logger.Warn("storing a retained message for nats-server failed", "topic", topicName, "error", err)
			return c.rejectPublish(p, packet.UnspecifiedError, "could not store the retained message")
		}
	}

	msg := natsmsg.Encode(full, c.sess.clientID, p)
	var queuedAt time.Time
	msg.Header.Set(natsmsg.HeaderMsgID, id)
	if dedupe {
		// JetStream drops a second publish with the same id inside the stream's duplicate window.
		msg.Header.Set(jetstream.MsgIDHeader, id)
	}
	if c.broker.opts.PublisherClockExpiry && p.Properties != nil && p.Properties.MessageExpiryInterval != nil {
		msg.Header.Set(natsmsg.HeaderPublishedAt, strconv.FormatInt(time.Now().UnixNano(), 10))
	}
	if err := c.broker.toNATSMQTT(ctx, subject, p.QoS, msg); err != nil {
		c.logger.Warn("storing a message for nats-server's subscribers failed", "subject", full, "error", err)
		return c.rejectPublish(p, packet.ImplementationSpecificError, "the message could not be queued")
	}
	if q := c.broker.queue.Load(); q != nil && p.QoS > packet.QoS0 {
		// Queued first, and confirmed; see queue.Queue.keep for why the
		// order matters. Refusing on failure lets the client try again rather
		// than have the message reach only the sessions that are connected.
		budget := c.broker.opts.PublishTimeout
		// Reuse one ID even when the write succeeded but its acknowledgement was lost.
		temporaryID := budget > 0 && !dedupe
		if temporaryID {
			msg.Header.Set(jetstream.MsgIDHeader, id)
		}
		if budget > 0 && p.Properties != nil && p.Properties.MessageExpiryInterval != nil {
			queuedAt = time.Now()
			msg.Header.Set(natsmsg.HeaderQueueReceived, strconv.FormatInt(queuedAt.UnixNano(), 10))
		}
		err := keepWithBudget(ctx, budget, func(attempt context.Context) error {
			write := func() error { return q.Keep(attempt, c.broker.js, subject, msg) }
			if f := c.broker.queueAttempt.Load(); f != nil {
				return (*f)(msg, write)
			}
			return write()
		})
		if temporaryID {
			msg.Header.Del(jetstream.MsgIDHeader)
		}
		if err != nil {
			c.logger.Warn("queueing a message for disconnected sessions failed", "subject", full, "error", err)
			return c.rejectPublish(p, packet.ImplementationSpecificError, "the message could not be queued")
		}
	}
	if f := c.broker.publishQueuedGate.Load(); f != nil {
		(*f)(p.Payload)
	}
	// Charge the local wait once. The live copy has its own arrival time,
	// while the stored copy carries the original receipt time for replay.
	if !queuedAt.IsZero() {
		if natsmsg.ApplyQueueWait(msg.Header, *p.Properties.MessageExpiryInterval, queuedAt, time.Now()) {
			return c.acknowledgePublish(p, dedupe)
		}
	}
	// A publish handed to a connected NATS client is written to the socket at
	// once. If the connection drops before the server read it, the client has
	// nothing buffered to send again, yet its flush is still answered after the
	// reconnect. A publish made while the client is already reconnecting waits in
	// its buffer and is sent first, so only the connected case needs the check.
	connected, reconnects := c.broker.nc.IsConnected(), c.broker.nc.Stats().Reconnects
	// A test can leave the live copy out: the queue copy is stored and nothing follows.
	withheld := false
	if f := c.broker.liveCopyGate.Load(); f != nil {
		withheld = !(*f)(msg)
	}
	if !withheld {
		if err := c.broker.nc.PublishMsg(msg); err != nil {
			c.logger.Warn("publishing to NATS failed", "subject", full, "error", err)
			return c.rejectPublish(p, packet.ImplementationSpecificError, "the NATS server rejected the message")
		}
	}
	if f := c.broker.publishFlushGate.Load(); f != nil {
		(*f)()
	}
	if c.broker.opts.DurablePublish && p.QoS > packet.QoS0 {
		// The queue copy is stored; now wait until the NATS server has
		// processed the live publish too (Options.DurablePublish). A refusal
		// lets the client send it again.
		fctx, cancel := context.WithTimeout(ctx, queue.KeepTimeout)
		err := c.broker.nc.FlushWithContext(fctx)
		cancel()
		if err != nil {
			c.logger.Warn("NATS did not confirm a durable publish", "subject", full, "error", err)
			return c.rejectPublish(p, packet.ImplementationSpecificError, "the NATS server did not confirm the message")
		}
		if connected && c.broker.nc.Stats().Reconnects != reconnects {
			c.logger.Warn("NATS reconnected while a durable publish was in flight", "subject", full)
			return c.rejectPublish(p, packet.ImplementationSpecificError, "the NATS connection was lost before the message was confirmed")
		}
	}

	return c.acknowledgePublish(p, dedupe)
}

func (c *conn) acknowledgePublish(p *packet.Publish, dedupe bool) error {
	if dedupe {
		c.sess.publishIDs.done(p.PacketID)
	}
	switch p.QoS {
	case packet.QoS0:
		return nil
	case packet.QoS1:
		return c.write(&packet.Puback{Ack: packet.Ack{PacketID: p.PacketID}})
	default:
		// The identifier is in the stored record before the PUBREC that tells the
		// client its PUBLISH need not be sent again; a successor of a broker killed
		// after it must not forward a resend [MQTT-4.3.3-10].
		c.sess.qos2Forwarded(p.PacketID)
		c.checkpointNow()
		return c.write(&packet.Pubrec{Ack: packet.Ack{PacketID: p.PacketID}})
	}
}

// hasWildcard reports whether a Response Topic holds a wildcard character
// [MQTT-3.3.2-14].
func hasWildcard(responseTopic string) bool {
	return strings.ContainsAny(responseTopic, "+#")
}

// resolveAlias applies the Topic Alias rules of MQTT-5.0 §3.3.2.3.4: a PUBLISH
// with a non-empty Topic Name and an alias establishes the mapping, and one
// with an empty Topic Name uses it.
func (c *conn) resolveAlias(p *packet.Publish) (string, error) {
	props := p.Properties
	if props == nil || props.TopicAlias == nil {
		return p.Topic, nil
	}
	alias := *props.TopicAlias

	// "A Server MUST accept all Topic Alias values greater than 0 and less
	// than or equal to the Topic Alias Maximum value that it returned in the
	// CONNACK" [MQTT-3.3.2-12]; anything above it is 0x94.
	if alias > c.topicAliasMax {
		c.sendDisconnect(packet.TopicAliasInvalid,
			fmt.Sprintf("Topic Alias %d exceeds the advertised maximum of %d", alias, c.topicAliasMax))
		return "", fmt.Errorf("topic alias %d above maximum", alias)
	}

	c.aliasMu.Lock()
	defer c.aliasMu.Unlock()
	if p.Topic != "" {
		c.aliases[alias] = p.Topic
		return p.Topic, nil
	}
	name, ok := c.aliases[alias]
	if !ok {
		c.sendDisconnect(packet.TopicAliasInvalid,
			fmt.Sprintf("Topic Alias %d has not been mapped on this connection", alias))
		return "", fmt.Errorf("unmapped topic alias %d", alias)
	}
	return name, nil
}

// rejectPublish answers a refused PUBLISH. At QoS 0 there is no acknowledgement
// to carry the reason, so the message is simply dropped (MQTT-5.0 Table 3-3).
func (c *conn) rejectPublish(p *packet.Publish, code packet.ReasonCode, reason string) error {
	if !c.requestProblemInfo {
		// With Request Problem Information 0 the server must not put a Reason
		// String on a PUBACK or PUBREC [MQTT-3.1.2-29].
		reason = ""
	}
	var props *packet.Properties
	if reason != "" {
		props = &packet.Properties{ReasonString: reason}
	}

	switch p.QoS {
	case packet.QoS0:
		c.logger.Debug("dropping a QoS 0 publish", "topic", p.Topic, "reason", code.String())
		return nil
	case packet.QoS1:
		return c.write(&packet.Puback{Ack: packet.Ack{PacketID: p.PacketID, ReasonCode: code, Properties: props}})
	default:
		c.sess.releaseQoS2(p.PacketID)
		delete(c.openQoS2, p.PacketID) // a PUBREC of 0x80 or more gives the quota back (§4.9)
		return c.write(&packet.Pubrec{Ack: packet.Ack{PacketID: p.PacketID, ReasonCode: code, Properties: props}})
	}
}

// handlePuback completes a QoS 1 delivery to the client and returns its slot
// in the receive quota (MQTT-5.0 §4.9).
func (c *conn) handlePuback(p *packet.Puback) error {
	o, ok := c.sess.completeInflight(c, p.Ack.PacketID)
	if !ok {
		if c.forgetWithdrawn(p.Ack.PacketID, packet.PUBACK) || c.forgetResent(p.Ack.PacketID, packet.PUBACK) {
			return nil
		}
		c.sendDisconnect(packet.ProtocolError,
			fmt.Sprintf("PUBACK for unknown Packet Identifier %d", p.Ack.PacketID))
		return fmt.Errorf("PUBACK for unknown packet id %d", p.Ack.PacketID)
	}
	if o.qos != packet.QoS1 {
		c.sendDisconnect(packet.ProtocolError,
			fmt.Sprintf("PUBACK for Packet Identifier %d, which is a QoS 2 exchange", p.Ack.PacketID))
		return errors.New("PUBACK for a QoS 2 message")
	}
	c.activity.Add(1)
	c.releaseQuotaFor(o)
	return nil
}

// handlePubrec is stage 1 of a broker-to-client QoS 2 delivery. An error code
// ends the exchange there [MQTT-4.8.2-6].
func (c *conn) handlePubrec(p *packet.Pubrec) error {
	o, ok := c.sess.inflightEntry(p.Ack.PacketID)
	if !ok {
		return c.write(&packet.Pubrel{Ack: packet.Ack{
			PacketID:   p.Ack.PacketID,
			ReasonCode: packet.PacketIdentifierNotFound,
		}})
	}
	if o.qos != packet.QoS2 {
		// The mirror of the check handlePuback makes, down to ending the
		// exchange before the disconnect: letting it through would move a QoS 1
		// exchange on to expecting a PUBCOMP that its client has no reason to
		// send, and a resumed session would then resend a PUBREL for it on
		// every resumption [MQTT-4.4.0-1].
		c.sess.completeInflight(c, p.Ack.PacketID)
		c.sendDisconnect(packet.ProtocolError,
			fmt.Sprintf("PUBREC for Packet Identifier %d, which is a QoS 1 exchange", p.Ack.PacketID))
		return errors.New("PUBREC for a QoS 1 message")
	}
	if p.Ack.ReasonCode.IsError() {
		// "If PUBACK or PUBREC is received containing a Reason Code of 0x80 or
		// greater the corresponding PUBLISH packet is treated as acknowledged,
		// and MUST NOT be retransmitted" [MQTT-4.4.0-2].
		done, _ := c.sess.completeInflight(c, p.Ack.PacketID)
		c.activity.Add(1)
		c.releaseQuotaFor(done)
		return nil
	}
	if f := c.broker.pubrecGate.Load(); f != nil {
		(*f)(p.Ack.PacketID)
	}
	c.sess.awaitPubcomp(p.Ack.PacketID)
	c.activity.Add(1)
	// The record says PUBREL before the PUBREL goes out: the client may answer it
	// and the broker be killed before the next tick, and a successor that still
	// resent the PUBLISH would break [MQTT-4.3.3-6].
	if c.broker.store != nil && c.sess.expiry() != 0 && c.broker.opts.SessionCheckpointInterval > 0 {
		c.queuePubrel(p.Ack.PacketID)
		return nil
	}
	c.checkpointNow()
	c.sess.settleOwned(p.Ack.PacketID)
	return c.write(&packet.Pubrel{Ack: packet.Ack{PacketID: p.Ack.PacketID}})
}

// queuePubrel sends a PUBREL once the record says so, sharing that record with
// the PUBRELs queued while it is written: the reader goes on to the next PUBREC
// instead of waiting for the write, so a client that answers a burst of QoS 2
// messages costs one record write for the burst, not one for each. A single
// goroutine at a time drains the queue and ends when it is empty.
func (c *conn) queuePubrel(id uint16) {
	c.relMu.Lock()
	c.relIDs = append(c.relIDs, id)
	start := !c.relRunning
	c.relRunning = true
	c.relMu.Unlock()
	if start {
		go c.drainPubrels()
	}
}

func (c *conn) drainPubrels() {
	for {
		c.relMu.Lock()
		ids := c.relIDs
		c.relIDs = nil
		if len(ids) == 0 {
			c.relRunning = false
			c.relMu.Unlock()
			return
		}
		c.relMu.Unlock()
		failed := c.checkpointNowErr()
		for _, id := range ids {
			if failed != nil && c.sess.heldGroupMessage(id) {
				// The record does not say PUBREL, so a broker killed now leaves the
				// message the group's to give to another member after the AckWait;
				// a PUBREL sent now would have the client complete a message that
				// is then given to someone else. The connection ends, and the
				// PUBREL goes when the client is back and the record can be written.
				c.logger.Warn("a shared QoS 2 message was not released: the session record "+
					"could not be written", "client_id", c.sess.clientID, "error", failed)
				c.close()
				return
			}
			c.sess.settleOwned(id)
			if err := c.write(&packet.Pubrel{Ack: packet.Ack{PacketID: id}}); err != nil {
				c.close()
				return
			}
		}
	}
}

// handlePubrel is stage 2 of a client-to-broker QoS 2 delivery: the client
// releases the Packet Identifier and the broker confirms with PUBCOMP.
func (c *conn) handlePubrel(p *packet.Pubrel) error {
	code := packet.Success
	delete(c.openQoS2, p.Ack.PacketID) // the PUBCOMP below gives the quota back (§4.9)
	if !c.sess.releaseQoS2(p.Ack.PacketID) {
		// "If the Packet Identifier is not found, the receiver uses 0x92"
		// (MQTT-5.0 §3.6.2.1).
		code = packet.PacketIdentifierNotFound
	}
	// Released in the stored record before the PUBCOMP, after which the
	// identifier is a new message again [MQTT-4.3.3-12]: a successor that still
	// held it would take that PUBLISH for a repeat and drop it.
	c.checkpointNow()
	return c.write(&packet.Pubcomp{Ack: packet.Ack{PacketID: p.Ack.PacketID, ReasonCode: code}})
}

// handlePubcomp is stage 3 of a broker-to-client QoS 2 delivery.
func (c *conn) handlePubcomp(p *packet.Pubcomp) error {
	o, ok := c.sess.completeInflight(c, p.Ack.PacketID)
	if !ok {
		// A withdrawn QoS 2 exchange reaches here by way of handlePubrec, which
		// answers an identifier it no longer holds with 0x92 and leaves the
		// client owing the PUBCOMP that closes it (MQTT-5.0 §3.6.2.1).
		if c.forgetWithdrawn(p.Ack.PacketID, packet.PUBCOMP) || c.forgetResent(p.Ack.PacketID, packet.PUBCOMP) {
			return nil
		}
		c.sendDisconnect(packet.ProtocolError,
			fmt.Sprintf("PUBCOMP for unknown Packet Identifier %d", p.Ack.PacketID))
		return fmt.Errorf("PUBCOMP for unknown packet id %d", p.Ack.PacketID)
	}
	c.activity.Add(1)
	c.releaseQuotaFor(o)
	return nil
}

// forgetWithdrawn settles an acknowledgement for an identifier the session
// only remembers as owed, returning the send-quota slot it was holding if that
// slot is this connection's.
func (c *conn) forgetWithdrawn(id uint16, t packet.Type) bool {
	w, ok := c.sess.forgetWithdrawn(id, t)
	if ok && w.quotaHolder == c {
		c.releaseQuota()
	}
	return ok
}

// forgetResent settles the acknowledgement of a copy the broker resent after the
// original had been acknowledged, returning the send-quota slot the copy held
// if the original's acknowledgement left it to the copy.
func (c *conn) forgetResent(id uint16, t packet.Type) bool {
	ok, quota := c.sess.forgetResent(c, id, t)
	if ok && quota {
		c.releaseQuota()
	}
	return ok
}

// releaseQuotaFor returns the send-quota slot a completed exchange was holding,
// if it was holding one on this connection. An exchange begun on an earlier
// connection is not: the quota was re-initialised when this one started
// (MQTT-5.0 §4.9), and a resend takes a fresh slot or, in the case of a PUBREL,
// none at all.
func (c *conn) releaseQuotaFor(o outbound) {
	if o.quotaHeld {
		c.releaseQuota()
	}
}

func (c *conn) releaseQuota() {
	select {
	case <-c.quota:
	default:
	}
}

// publishWill publishes a session's Will Message (MQTT-5.0 §3.1.2.5). It runs
// on the broker rather than the connection, because the Will may fire after
// the connection object is gone.
func (b *Broker) publishWill(s *session, will *packet.Will) {
	b.publishWillFor(s.clientID, will)
}

// publishAdoptedWill publishes the Will of a connection whose broker is gone.
func (b *Broker) publishAdoptedWill(clientID string, will *packet.Will) {
	b.publishWillFor(clientID, will)
}

func (b *Broker) publishWillFor(clientID string, will *packet.Will) {
	name := will.Topic
	subject, err := b.codec.NameToSubject(name)
	if err != nil {
		b.logger.Warn("dropping a will message with an unusable topic",
			"client_id", clientID, "topic", name, "error", err)
		return
	}

	p := &packet.Publish{
		Topic:      name,
		QoS:        will.QoS,
		Retain:     will.Retain,
		Payload:    will.Payload,
		Properties: willProperties(will),
	}
	id := natsmsg.NewID()
	if will.Retain && b.retain != nil {
		ctx, cancel := context.WithTimeout(context.Background(), retained.RetainStoreTimeout)
		if err := b.retain.Put(ctx, subject, clientID, id, p); err != nil {
			b.logger.Warn("storing a retained will message failed", "topic", name, "error", err)
		}
		if err := b.retainForNATSMQTT(ctx, subject, p); err != nil {
			b.logger.Warn("storing a retained will message for nats-server failed", "topic", name, "error", err)
		}
		cancel()
	}

	full := topic.Prefix(b.opts.SubjectPrefix, subject)
	msg := natsmsg.Encode(full, clientID, p)
	msg.Header.Set(natsmsg.HeaderMsgID, id)
	sctx, scancel := context.WithTimeout(context.Background(), queue.KeepTimeout)
	if err := b.toNATSMQTT(sctx, subject, p.QoS, msg); err != nil {
		b.logger.Warn("storing a will message for nats-server's subscribers failed", "topic", name, "error", err)
	}
	scancel()
	if q := b.queue.Load(); q != nil && p.QoS > packet.QoS0 {
		if err := b.keepWill(q, subject, msg); err != nil {
			// A Will has no one to refuse to; it still goes out live.
			b.logger.Warn("queueing a will message failed", "topic", name, "error", err)
		}
	}
	if err := b.nc.PublishMsg(msg); err != nil {
		b.logger.Warn("publishing a will message failed", "topic", name, "error", err)
		return
	}
	b.logger.Info("published will message", "client_id", clientID, "topic", name)
}

// willKeepAttempts is how many times a Will's queue copy is tried when DurablePublish is on, and
// willKeepGap the wait between tries. A Will has no client to refuse to, so the broker is the one
// that sends it again; a try that timed out may have stored its copy, so a retry can leave a second
// one, which QoS 1 allows ([MQTT-4.3.2-2]).
const (
	willKeepAttempts = 3
	willKeepGap      = 200 * time.Millisecond
)

// keepWill stores a Will's queue copy. With DurablePublish it tries again after a refusal, so a
// session that was away is not left without the Will the option exists to keep for it.
func (b *Broker) keepWill(q *queue.Queue, subject string, msg *nats.Msg) error {
	attempts := 1
	if b.opts.DurablePublish {
		attempts = willKeepAttempts
	}
	var err error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			time.Sleep(willKeepGap)
		}
		kctx, cancel := context.WithTimeout(context.Background(), queue.KeepTimeout)
		err = q.Keep(kctx, b.js, subject, msg)
		cancel()
		if err == nil {
			return nil
		}
	}
	return err
}

// willProperties selects the Will Properties that describe the message itself.
// Will Delay Interval is not among them: it controls when the message is
// published, not what subscribers receive (MQTT-5.0 §3.1.3.2.2).
func willProperties(will *packet.Will) *packet.Properties {
	if will.Properties == nil {
		return nil
	}
	src := will.Properties
	return &packet.Properties{
		PayloadFormat:         src.PayloadFormat,
		MessageExpiryInterval: src.MessageExpiryInterval,
		ContentType:           src.ContentType,
		ResponseTopic:         src.ResponseTopic,
		CorrelationData:       src.CorrelationData,
		User:                  src.User,
	}
}

// The connection reader waits here, bounding pending work to one write per client.
// Only the idempotent queue write is retried, never the live Core publish.
func keepWithBudget(ctx context.Context, budget time.Duration, keep func(context.Context) error) error {
	retry := budget > 0
	if !retry {
		budget = queue.KeepTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	for delay := 100 * time.Millisecond; ; delay = min(delay*2, time.Second) {
		attempt, stop := context.WithTimeout(ctx, queue.KeepTimeout)
		err := keep(attempt)
		stop()
		if !retry || !(errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) || errors.Is(err, nats.ErrNoResponders) || errors.Is(err, jetstream.ErrNoStreamResponse) || errors.Is(err, nats.ErrDisconnected)) {
			return err
		}
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
		if cause := ctx.Err(); cause != nil {
			return fmt.Errorf("%w (last queue write: %w)", cause, err)
		}
	}
}
