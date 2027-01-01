package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"time"

	"github.com/nats-io/nats.go"
)

// What the brokers sharing a NATS cluster agree on: how one of them is asked
// whether it is alive, and how a Client Identifier is written as a key. Both are
// part of the contract between brokers of different releases, so neither may
// change.

// PingTimeout bounds the liveness check against the broker a record says
// owns it. A NATS server that supports no-responders answers a request to a
// subject nobody listens on immediately, so this is the fallback for one that
// does not.
const PingTimeout = 2 * time.Second

// replyEmpty answers a liveness request.
func ReplyEmpty(m *nats.Msg) { _ = m.Respond(nil) }

// LivenessBase is the subject, up to the instance id, where brokers answer liveness
// checks. It is "<prefix>.$broker." as in v1.1.0, so a mixed v1.1/v1.2 fleet agrees.
// With -queue-plain-publishes it is "<prefix>$broker.", a sibling of the prefix
// ("mqtt$broker.<id>.ping" for "mqtt"): the queue group that takes plain NATS
// publishes subscribes to everything under the prefix, and a subscription that
// matched the ping subject would turn the immediate "no responders" a dead broker
// gives into a timeout, slowing every Will adoption and session takeover. Brokers
// sharing a bucket must agree on the option.
func LivenessBase(prefix string, moved bool) string {
	if prefix == "" {
		// No prefix: nothing lies outside it, so the base moves under _NATSMQTT5, a
		// first level a bare broker refuses in topics. With -queue-plain-publishes the
		// queue group on ">" still matches it, so the ping to a dead broker times out
		// after PingTimeout instead of failing at once.
		return "_NATSMQTT5.broker."
	}
	if moved {
		return prefix + "$broker."
	}
	return prefix + ".$broker."
}

// PingSubject is where a broker instance answers liveness checks.
func PingSubject(base, owner string) string {
	return base + owner + ".ping"
}

// Answers sends one liveness request to a broker instance.
func Answers(ctx context.Context, nc *nats.Conn, base, owner string) bool {
	ctx, cancel := context.WithTimeout(ctx, PingTimeout)
	defer cancel()
	_, err := nc.RequestWithContext(ctx, PingSubject(base, owner), nil)
	return err == nil
}

// encodedKeyMax is the longest Client Identifier written whole into its key. It is
// the most a broker of v1.7.0 or before accepted with persistent sessions, so
// every key one of those wrote keeps its form.
const encodedKeyMax = 128

// Key encodes a Client Identifier into a key-value key. A Client
// Identifier is arbitrary UTF-8 and a key must match ^[-/_=.a-zA-Z0-9]+$, so
// the identifier is base64url encoded: that alphabet is a strict subset of what
// a key allows, and the encoding is total, which no escaping scheme over so
// small a legal alphabet would be. The record carries the identifier in clear
// text so an operator reading the bucket can still see whose session it is.
//
// A key is part of a NATS subject, and an identifier may be 65535 bytes, so one
// over encodedKeyMax is keyed by its SHA-256, marked with "=", which base64url
// without padding never produces.
func Key(clientID string) string {
	if len(clientID) > encodedKeyMax {
		sum := sha256.Sum256([]byte(clientID))
		return "=" + hex.EncodeToString(sum[:])
	}
	return base64.RawURLEncoding.EncodeToString([]byte(clientID))
}

// ClientIDFromKey reverses Key for an identifier written whole; the key of a
// longer one is an error.
func ClientIDFromKey(key string) (string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(key)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}
