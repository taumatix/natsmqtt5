package broker

import (
	"hash/crc32"
	"sync"

	"github.com/nats-io/nats.go"

	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
)

// recentCopies is the last QoS 2 messages a subscription was handed, by the queue
// sequence and payload of their live copy. A cluster can deliver one publish twice
// while a server restarts, and a publisher's resend that the queue recognised is
// published live again under the same sequence: neither is a new message, and a
// QoS 2 subscriber is to get it once [MQTT-4.3.3-10].
type recentCopies struct {
	mu   sync.Mutex
	ring [64]copyKey
	next int
}

type copyKey struct {
	seq uint64
	sum uint32
}

// again reports whether msg is a QoS 2 copy already seen, and remembers it. A
// message with no queue sequence cannot be told from a new one.
func (r *recentCopies) again(msg *nats.Msg) bool {
	seq := natsmsg.QueueSeq(msg)
	if seq == 0 || msg.Header.Get(natsmsg.HeaderQoS) != "2" {
		return false
	}
	key := copyKey{seq: seq, sum: crc32.ChecksumIEEE(msg.Data)}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range r.ring {
		if k == key {
			return true
		}
	}
	r.ring[r.next] = key
	r.next = (r.next + 1) % len(r.ring)
	return false
}
