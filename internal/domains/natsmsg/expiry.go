package natsmsg

import (
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
)

// Message Expiry Interval (MQTT-5.0 §3.3.2.3.3).
//
//	"If the Message Expiry Interval has passed and the Server has not managed
//	to start onward delivery to a matching subscriber, then it MUST delete the
//	copy of the message for that subscriber" [MQTT-3.3.2-5].
//
//	"The PUBLISH packet sent to a Client by the Server MUST contain a Message
//	Expiry Interval set to the received value minus the time that the message
//	has been waiting in the Server" [MQTT-3.3.2-6].
//
// The wait starts when the broker took the message in: the moment its NATS
// copy arrived for a live delivery, the JetStream timestamp of its stored copy
// for a queue replay, a catch-up or a shared backlog, and the moment it was
// stored for a retained message (the stream's timestamp once read back). Every
// path goes through RemainingExpiry, so they agree on what a second is.
//
// The interval is whole seconds and so is the time waited, rounded down. A
// message therefore goes out with its interval less the whole seconds it has
// waited: 2 s with 1.3 s waited leaves 1. That can overstate what is left by
// less than a second, and never the other way, which is the side to err on:
// the alternative, rounding the remaining time down, would send a still-live
// message with an interval of 0 for its last second, which a receiver
// reads as already expired. The cut-off itself is exact in whole seconds: a
// message has expired once it has waited its whole interval.
//
// An interval of 0 is not "already expired" for a message that has waited
// under a second, and an absent one never expires.

// hdrArrived is set on the copy of a message read back from JetStream, with the
// stream's timestamp in nanoseconds. It never reaches NATS: the copies it is
// set on are built inside the broker for delivery.
const hdrArrived = "Mqtt5-Arrived"

// hdrPublishedAt is the publishing broker's receipt time of a message that carries a Message Expiry
// Interval, in nanoseconds since the epoch, set only with Options.PublisherClockExpiry.
const HeaderPublishedAt = "Mqtt5-Published-At"

// The live interval already accounts for whole seconds spent queueing.
// Carry the fraction as a duration so the local clock needs no synchronization.
const hdrQueueRemainder = "Mqtt5-Queue-Remainder-Ns"

// ArrivedAt is when the broker took the message in: the stream timestamp of a
// copy read back from JetStream, or local arrival less any queue remainder for a live copy. With
// publisherClock (Options.PublisherClockExpiry) a live message counts from the
// time the publishing broker stamped on it instead, which is never later than now:
// a stamp from a clock ahead of this one counts as no wait, so it cannot shorten
// the interval the message was sent with.
func ArrivedAt(msg *nats.Msg, now time.Time, publisherClock bool) time.Time {
	if msg.Header != nil {
		if v := msg.Header.Get(hdrArrived); v != "" {
			if ns, err := strconv.ParseInt(v, 10, 64); err == nil {
				return time.Unix(0, ns)
			}
		}
		// A publisher timestamp already includes the remaining fraction.
		if publisherClock {
			if v := msg.Header.Get(HeaderPublishedAt); v != "" {
				if ns, err := strconv.ParseInt(v, 10, 64); err == nil {
					if at := time.Unix(0, ns); at.Before(now) {
						return at
					}
				}
			}
		}
		if v := msg.Header.Get(hdrQueueRemainder); v != "" {
			if ns, err := strconv.ParseInt(v, 10, 64); err == nil && ns > 0 && ns < int64(time.Second) {
				return now.Add(-time.Duration(ns))
			}
		}
	}
	return now
}

// HeaderQueueReceived records the start of an opt-in queue write on the stored copy only.
const HeaderQueueReceived = "Mqtt5-Queue-Received-At"

// ApplyQueueWait prepares the live copy after storage and reports whether
// it expired. The stored copy retains the original interval and receipt time.
func ApplyQueueWait(h nats.Header, interval uint32, queuedAt, now time.Time) bool {
	h.Del(HeaderQueueReceived)
	left, expired := RemainingExpiry(interval, queuedAt, now)
	if expired {
		return true
	}
	if left != interval {
		h.Set(hdrMessageExpiry, strconv.FormatUint(uint64(left), 10))
	}
	if remainder := now.Sub(queuedAt) % time.Second; remainder > 0 {
		h.Set(hdrQueueRemainder, strconv.FormatInt(int64(remainder), 10))
	}
	if h.Get(HeaderPublishedAt) != "" {
		anchor := queuedAt.Add(time.Duration(interval-left) * time.Second)
		h.Set(HeaderPublishedAt, strconv.FormatInt(anchor.UnixNano(), 10))
	}
	return false
}

// SetArrived records the stream timestamp on a copy read back from JetStream.
func SetArrived(h nats.Header, at time.Time) nats.Header {
	if h == nil {
		h = nats.Header{}
	}
	// An election can delay storage. Count this time on replay too, without
	// extending the lifetime if the publisher clock runs ahead of the stream.
	if v := h.Get(HeaderQueueReceived); v != "" {
		if ns, err := strconv.ParseInt(v, 10, 64); err == nil && ns < at.UnixNano() {
			at = time.Unix(0, ns)
		}
	}
	h.Set(hdrArrived, strconv.FormatInt(at.UnixNano(), 10))
	return h
}

// RemainingExpiry is the interval to send for a message received with
// interval that arrived at arrived, and whether it has expired. When it has,
// remaining is 0.
func RemainingExpiry(interval uint32, arrived, now time.Time) (remaining uint32, expired bool) {
	waitedSeconds := int64(now.Sub(arrived) / time.Second)
	if waitedSeconds <= 0 {
		return interval, false
	}
	if waitedSeconds >= int64(interval) {
		return 0, true
	}
	return interval - uint32(waitedSeconds), false //nolint:gosec // G115: 0 < waitedSeconds < interval, checked above
}
