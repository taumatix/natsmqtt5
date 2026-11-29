package broker

import (
	"time"

	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// delivery is a message on its way to a client, after the subscription that
// matched it has been resolved.
type delivery struct {
	// sub is the subscription that earned the message. A delivery queued
	// before its subscription was removed is dropped rather than sent; see
	// deliverLoop.
	sub *subscription
	// id is the message's Mqtt5-Msg-Id, which ties its live delivery to its
	// offline-queue copy. Empty for a message published straight onto NATS.
	id string
	// seq is the stream sequence of the message's offline-queue copy, or 0
	// when it has none; see replay_catchup.go.
	seq     uint64
	topic   string
	payload []byte
	qos     packet.QoS
	retain  bool
	props   *packet.Properties
	// arrived is when the broker took the message in, and expiry the Message
	// Expiry Interval it arrived with (nil for none); see the natsmsg package.
	arrived time.Time
	expiry  *uint32
	// quotaHeld is set when the send-quota slot for this delivery was taken
	// before it was queued, as a shared-subscription puller does.
	quotaHeld bool
	// ackSubject is the JetStream acknowledgement subject of the backlog message
	// a shared subscription's member pulled, which the in-flight entry carries
	// until the PUBACK; empty for anything else. held reports, once deliver has
	// returned, that the entry now carries it.
	ackSubject string
	held       bool
	// recordSeq is the queue sequence of a shared subscription's message, which
	// the session record keeps so that a restored session can send it again. It
	// is not seq, because a delivery with a seq is one the replay of the offline
	// queue has to account for (see session.noteDelivered), and the backlog
	// delivers its messages without it.
	recordSeq uint64
}

// applyExpiry sets the interval a delivery carries to what is left of it, or
// reports that it has expired. A delivery with no interval never expires. The
// interval the message arrived with is kept in d.expiry for a later resend.
func (d *delivery) applyExpiry(now time.Time) (expired bool) {
	if d.props == nil || d.props.MessageExpiryInterval == nil {
		return false
	}
	if d.expiry == nil {
		d.expiry = packet.Uint32(*d.props.MessageExpiryInterval)
	}
	remaining, expired := natsmsg.RemainingExpiry(*d.expiry, d.arrived, now)
	if expired {
		return true
	}
	d.props.MessageExpiryInterval = packet.Uint32(remaining)
	return false
}
