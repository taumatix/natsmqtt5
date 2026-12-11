package queue

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/taumatix/natsmqtt5/internal/domains/jsassets"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Who is subscribed to a shared subscription.
//
// "A Shared Subscription ends, and any undelivered messages associated with it
// are deleted, when there are no longer any Sessions subscribed to it"
// (MQTT-5.0 §4.8.2). The backlog consumer (shared.go) belongs to the whole group,
// across brokers, so no one broker can tell that its session was the last: the
// brokers keep a key-value entry per member session, keyed by the group and the
// Client Identifier. A session joins by writing its entry and leaves by deleting
// it; the one whose deletion leaves the group with no entry deletes the consumer,
// and the messages it holds go with it.
//
// An entry per member rather than a counter makes joining idempotent, so a
// SUBSCRIBE that replaces a subscription, a session restored on another broker
// and a retry after a failure cannot skew a count, and two last members leaving
// at once both find the group empty and both delete a consumer that is deleted
// once. The entry holds the instance that wrote it, so the end of a session
// that has since moved to another broker (or been replaced by a Clean Start)
// does not remove the entry of its successor.
//
// Two things are not ended by a count. A session that vanishes without
// unsubscribing (its broker was killed) leaves its entry behind: every broker
// rewrites the entries of the sessions it holds, and the bucket drops an entry
// nobody has rewritten for longer than any session can last, which is also how
// long the consumer survives with no member pulling (InactiveThreshold). With
// persistent sessions a surviving broker does not wait that long: once the
// session store has reclaimed the session's record, the entry goes too
// (sweepShareMembers). And a
// member joining just as the last one leaves can find the consumer gone: the
// member's pull loop creates it again (conn.pull).

// Serialising a group's last leave against a join.
//
// A joiner records its entry, makes sure the consumer exists and answers its
// SUBACK; a last leaver deletes its entry, finds the group empty and deletes the
// consumer. JetStream has no conditional consumer delete, so a joiner whose
// consumer was made before the leaver's delete lost it after its SUBACK, and the
// consumer its puller made again started at the next message: what was
// published in between was in no backlog. Both sides therefore take a short
// lock on the group (a create-only key, which the stream orders for every
// broker) around what must not interleave: the joiner around "make sure the
// consumer exists", the leaver around "is the group still empty? delete the
// consumer". Whichever comes second sees the other's result: a joiner after the
// delete makes a consumer that begins before its SUBACK; a leaver after the join
// finds the joiner's entry and keeps the consumer. A lock a broker died holding
// is taken over after shareLockStale. Brokers of earlier releases do not take
// the lock, and between them the race is as it was.

const (
	lockKeyPrefix  = "lock."
	startKeyPrefix = "start."
	// unlockTimeout bounds giving a group's lock back.
	unlockTimeout = 5 * time.Second
)

// The start of a group's consumer, kept beside it. The consumer's own metadata
// holds it (shared.go, MetaStartSeq), but a broker of an earlier release that
// updates the consumer replaces the metadata and drops it. This copy is in the
// members bucket, where nothing else writes it, tagged with the consumer's
// creation time so that a copy left by a consumer since deleted is never taken
// for the new one's. A broker that joins the group puts it back into the
// metadata (sharedConsumer).

// SharedAckWait is how long JetStream waits for a sign of life from the member
// holding a message before it hands the message to another member. A member
// keeps the message until its client's PUBACK, and says it is still holding it
// every sharedAckWait/3 (holdLoop), so this only elapses when the broker holding
// the message has died. A variable so that a test need not wait it out.
var SharedAckWait = 30 * time.Second

// ConsumerName names the durable consumer behind a shared subscription.
// Brokers sharing a StreamPrefix compute the same name, which is what makes the
// subscription one group across them. The share name and filter can hold
// characters a consumer name cannot, so they are hashed.
func ConsumerName(streamPrefix, share, subject string) string {
	sum := sha256.Sum256([]byte(share + "\x00" + subject))
	return streamPrefix + "_share_" + hex.EncodeToString(sum[:16])
}

// groupMember is one session joining a shared subscription.
type Member struct {
	// Share is the ShareName, and Subject the NATS subject of the filter, subject
	// prefix included.
	Share, Subject string
	// ClientID and Instance say which session this is.
	ClientID, Instance string
}

// JoinGroup makes m a member of its shared subscription and returns the group's
// backlog, creating the consumer if the group has none. The member is recorded
// first: a member that leaves in between sees this one and does not delete the
// consumer, and if it had already looked, the consumer is made again by the
// puller (conn.healBacklog).
func (q *Queue) JoinGroup(ctx context.Context, m Member) (jetstream.Consumer, error) {
	if q.Members != nil {
		subject, ok := topic.TrimPrefix(q.Prefix, m.Subject)
		if !ok {
			return nil, errors.New("shared subscription subject outside the subject prefix")
		}
		group := ConsumerName(q.streamPrefix, m.Share, subject)
		if err := q.Members.Join(ctx, group, m.ClientID, m.Instance); err != nil {
			return nil, fmt.Errorf("recording the member of a shared subscription: %w", err)
		}
		// Under the group's lock, so that a last leaver either finds the entry just
		// written or deletes the consumer before this one makes it (EndGroup). A lock
		// that cannot be taken leaves the race as it was; the puller makes the
		// consumer again if it is deleted.
		unlock, _ := q.Members.lock(ctx, group)
		defer unlock()
	}
	return q.sharedConsumerRetrying(ctx, m.Share, m.Subject)
}

// sharedConsumerRetrying is sharedConsumer, tried again while the answer is one
// JetStream gives when the consumer is being deleted underneath the call: the
// last member of the group leaving as this one joins (shared_members.go) makes
// an update of the consumer find it gone ("consumer does not exist") or fail
// to build its store while it is torn down. The deletion is over within
// moments, and then the same call creates the consumer afresh.
func (q *Queue) sharedConsumerRetrying(ctx context.Context, share, liveSubject string) (jetstream.Consumer, error) {
	var (
		cons jetstream.Consumer
		err  error
	)
	for delay := 5 * time.Millisecond; ; delay *= 2 {
		cons, err = q.sharedConsumer(ctx, share, liveSubject)
		if err == nil || !consumerBeingDeleted(err) {
			return cons, err
		}
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, err
		}
	}
}

// consumerBeingDeleted reports whether err is what creating a consumer returns
// while a deletion of the same consumer is in progress.
func consumerBeingDeleted(err error) bool {
	return errors.Is(err, jetstream.ErrConsumerDoesNotExist) ||
		errors.Is(err, jetstream.ErrConsumerNotFound) ||
		errors.Is(err, jetstream.ErrConsumerCreate)
}

// sharedConsumer creates, or finds, the durable consumer for a shared
// subscription. Creating it is idempotent across brokers.
func (q *Queue) sharedConsumer(ctx context.Context, share, liveSubject string) (jetstream.Consumer, error) {
	subject, ok := topic.TrimPrefix(q.Prefix, liveSubject)
	if !ok {
		return nil, errors.New("shared subscription subject outside the subject prefix")
	}
	filters := []string{Subject(q.Prefix, subject)}
	if parent, ok := topic.ParentSubject(subject); ok {
		filters = append(filters, Subject(q.Prefix, parent))
	}
	name := ConsumerName(q.streamPrefix, share, subject)
	cfg := jetstream.ConsumerConfig{
		Durable:        name,
		Description:    "natsmqtt5 shared subscription $share/" + share + "/" + subject,
		FilterSubjects: filters,
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        SharedAckWait,
		// A shared subscription ends when no session is subscribed to it
		// (MQTT-5.0 §4.8.2). No member pulling for longer than any session can
		// be away means every member's session has ended.
		InactiveThreshold: q.maxSessionExpiry + time.Minute,
	}
	// An update replaces the metadata, so the start the consumer already
	// carries is passed back.
	if existing, err := q.stream.Consumer(ctx, name); err == nil {
		info := existing.CachedInfo()
		if v, ok := info.Config.Metadata[MetaStartSeq]; ok {
			cfg.Metadata = map[string]string{MetaStartSeq: v}
		} else if q.Members != nil {
			// A broker of an earlier release updated the consumer and dropped its
			// start: the copy kept beside it (putStart) puts it back.
			if v, ok := q.Members.start(ctx, name, info.Created); ok {
				cfg.Metadata = map[string]string{MetaStartSeq: v}
			}
		}
	}
	cons, err := q.stream.CreateOrUpdateConsumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return q.noteStart(ctx, cons, cfg), nil
}

// MetaStartSeq is the consumer metadata key holding the stream sequence the
// consumer started after: every queued message above it is in the group's
// backlog (or was acknowledged from it), every message at or below it was stored
// before the consumer and has only its live copy.
const MetaStartSeq = "natsmqtt5-start-seq"

// noteStart records the consumer's start in its metadata while it is known
// exactly, which is while nothing has been delivered from it: a new consumer's
// delivered stream sequence is then the stream's last sequence when it was made.
// Brokers that join the group later read it (consumerStart) to tell a message
// the group has acknowledged from one stored before the consumer. Racing brokers
// write the same value. A failure leaves the consumer without it, and so does a
// broker of an earlier release that updates the consumer (it replaces the
// metadata): in both cases the start is as if never recorded.
func (q *Queue) noteStart(ctx context.Context, cons jetstream.Consumer, cfg jetstream.ConsumerConfig) jetstream.Consumer {
	info := cons.CachedInfo()
	if info == nil || info.Config.Metadata[MetaStartSeq] != "" ||
		info.Delivered.Consumer != 0 || info.AckFloor.Consumer != 0 || info.NumAckPending != 0 {
		return cons
	}
	start := strconv.FormatUint(info.Delivered.Stream, 10)
	cfg.Metadata = map[string]string{MetaStartSeq: start}
	if updated, err := q.stream.UpdateConsumer(ctx, cfg); err == nil {
		if q.Members != nil {
			q.Members.PutStart(ctx, cfg.Durable, info.Created, start)
		}
		return updated
	}
	return cons
}

// consumerStart is the stream sequence a group consumer started after, when its
// metadata records it.
func ConsumerStart(cons jetstream.Consumer) (uint64, bool) {
	info := cons.CachedInfo()
	if info == nil {
		return 0, false
	}
	v, ok := info.Config.Metadata[MetaStartSeq]
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(v, 10, 64)
	return n, err == nil
}

// EndGroup deletes the consumer of group if no session is a member, under the
// group's lock so that a joiner is either seen here or makes its consumer after.
// A lock that cannot be taken is not waited on for ever: the group then ends as
// it did before the lock, which can lose what a joiner racing it was owed.
func (q *Queue) EndGroup(ctx context.Context, group string) (deleted bool, err error) {
	unlock, lerr := q.Members.lock(ctx, group)
	defer unlock()
	if lerr == nil {
		has, err := q.Members.HasMember(ctx, group)
		if err != nil || has {
			return false, err
		}
		if fn := AfterGroupLock.Load(); fn != nil {
			(*fn)()
		}
	}
	if err := q.stream.DeleteConsumer(ctx, group); err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return false, err
	}
	q.Members.forgetStart(ctx, group)
	return true, nil
}

// shareMemberSlack is added to MaxSessionExpiry for the life of a membership
// entry that is not being rewritten. A variable so that a test need not wait it
// out.
var ShareMemberSlack = time.Minute

// shareMemberSweepGrace is how long an entry must have gone unrewritten before
// the sweep (sweepShareMembers) may remove it because its session has no record.
// A live member's entry is rewritten every refreshEvery, and a session's record
// is written by its first CONNECT, before any SUBSCRIBE writes an entry, so an
// entry this old with no record belongs to nobody. A variable so that a test
// need not wait it out.
var ShareMemberSweepGrace = time.Minute

// memberValue is what an entry holds: the instance that wrote it (the one thing
// leave compares), then the consumer's name and the Client Identifier, which the
// key only holds hashed and which the sweep needs. None contains NUL (a
// Client Identifier is an MQTT UTF-8 string, which may not). An entry written
// before this held the instance alone, and is never swept, only left or lapsed.
func memberValue(instance, group, clientID string) []byte {
	return []byte(instance + "\x00" + group + "\x00" + clientID)
}

func ParseMemberValue(v []byte) (instance, group, clientID string) {
	parts := strings.SplitN(string(v), "\x00", 3)
	instance = parts[0]
	if len(parts) == 3 {
		group, clientID = parts[1], parts[2]
	}
	return instance, group, clientID
}

// Members is the key-value bucket of member sessions, one entry per group
// and Client Identifier.
type Members struct {
	KV jetstream.KeyValue
	// ttl is how long an entry survives without being rewritten.
	ttl time.Duration
}

func newShareMembers(ctx context.Context, js jetstream.JetStream, opts Config) (*Members, error) {
	ttl := opts.MaxSessionExpiry + ShareMemberSlack
	bucket := opts.StreamPrefix + "_share_members"
	kv, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      bucket,
		Description: "Sessions subscribed to each shared subscription, kept by natsmqtt5",
		Storage:     opts.Storage,
		Replicas:    jsassets.BucketReplicas(ctx, js, bucket, opts.Replicas),
		History:     1,
		TTL:         ttl,
	})
	if err != nil {
		return nil, err
	}
	return &Members{KV: kv, ttl: ttl}, nil
}

// shareLockStale is how long a group's lock may be held before another broker
// takes it over. A variable so that a test need not wait it out.
var ShareLockStale = 10 * time.Second

func groupHash(group string) string {
	g := sha256.Sum256([]byte(group))
	return hex.EncodeToString(g[:12])
}

// lock takes the group's lock, waiting while another broker holds it. The
// returned function releases it, and is safe to call when err is not nil.
func (m *Members) lock(ctx context.Context, group string) (unlock func(), err error) {
	key := lockKeyPrefix + groupHash(group)
	release := func(rev uint64) func() {
		return func() {
			rctx, cancel := context.WithTimeout(context.Background(), unlockTimeout)
			defer cancel()
			_ = m.KV.Delete(rctx, key, jetstream.LastRevision(rev))
		}
	}
	stamp := func() []byte { return []byte(strconv.FormatInt(time.Now().UnixNano(), 10)) }
	for delay := 2 * time.Millisecond; ; delay = min(delay*2, 100*time.Millisecond) {
		rev, err := m.KV.Create(ctx, key, stamp())
		if err == nil {
			return release(rev), nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return func() {}, err
		}
		if entry, gerr := m.KV.Get(ctx, key); gerr == nil {
			if at, perr := strconv.ParseInt(string(entry.Value()), 10, 64); perr != nil ||
				time.Since(time.Unix(0, at)) > ShareLockStale {
				// Its holder died, or wrote what cannot be read: take it over, once
				// across the brokers that find it so.
				if rev, uerr := m.KV.Update(ctx, key, stamp(), entry.Revision()); uerr == nil {
					return release(rev), nil
				}
				continue
			}
		}
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return func() {}, ctx.Err()
		}
	}
}

func startValue(created time.Time, start string) []byte {
	return []byte(strconv.FormatInt(created.UnixNano(), 10) + " " + start)
}

// putStart records start as the start of the consumer made at created.
func (m *Members) PutStart(ctx context.Context, group string, created time.Time, start string) {
	_, _ = m.KV.Put(ctx, startKeyPrefix+groupHash(group), startValue(created, start))
}

// start is the recorded start of the consumer made at created.
func (m *Members) start(ctx context.Context, group string, created time.Time) (string, bool) {
	entry, err := m.KV.Get(ctx, startKeyPrefix+groupHash(group))
	if err != nil {
		return "", false
	}
	at, start, ok := strings.Cut(string(entry.Value()), " ")
	if !ok || at != strconv.FormatInt(created.UnixNano(), 10) {
		return "", false
	}
	if _, err := strconv.ParseUint(start, 10, 64); err != nil {
		return "", false
	}
	return start, true
}

// forgetStart drops the group's recorded start, with its consumer.
func (m *Members) forgetStart(ctx context.Context, group string) {
	_ = m.KV.Delete(ctx, startKeyPrefix+groupHash(group))
}

// refreshEvery is how often the sessions a broker holds rewrite their entries.
func (m *Members) RefreshEvery() time.Duration { return m.ttl / 3 }

// memberKey names the entry of one session in one group. Both halves are
// hashed: a consumer name carries the StreamPrefix, and a Client Identifier is
// any string, neither of which a key is free to hold.
func memberKey(group, clientID string) string {
	g := sha256.Sum256([]byte(group))
	c := sha256.Sum256([]byte(clientID))
	return hex.EncodeToString(g[:12]) + "." + hex.EncodeToString(c[:12])
}

func groupPrefix(group string) string {
	g := sha256.Sum256([]byte(group))
	return hex.EncodeToString(g[:12]) + ".*"
}

// join records that clientID's session, whose instance is the given one, is
// subscribed to group.
func (m *Members) Join(ctx context.Context, group, clientID, instance string) error {
	_, err := m.KV.Put(ctx, memberKey(group, clientID), memberValue(instance, group, clientID))
	return err
}

// leave removes the session's entry and reports whether the group is left with
// no member. An entry written by another instance is not this session's to
// remove, and then the group is not reported empty.
func (m *Members) Leave(ctx context.Context, group, clientID, instance string) (empty bool, err error) {
	key := memberKey(group, clientID)
	entry, err := m.KV.Get(ctx, key)
	switch {
	case err == nil:
		if written, _, _ := ParseMemberValue(entry.Value()); written != instance {
			return false, nil
		}
		if err := m.KV.Delete(ctx, key, jetstream.LastRevision(entry.Revision())); err != nil {
			// Rewritten since it was read: the session is subscribed again.
			if errors.Is(err, jetstream.ErrKeyExists) {
				return false, nil
			}
			return false, err
		}
	case errors.Is(err, jetstream.ErrKeyNotFound):
		// Expired or never written; the count below is still the answer.
	default:
		return false, err
	}
	has, err := m.HasMember(ctx, group)
	return !has, err
}

// hasMember reports whether any session's entry is in the group.
func (m *Members) HasMember(ctx context.Context, group string) (bool, error) {
	lister, err := m.KV.ListKeysFiltered(ctx, groupPrefix(group))
	if err != nil {
		return false, err
	}
	for range lister.Keys() {
		_ = lister.Stop()
		return true, nil
	}
	return false, nil
}

// afterGroupLock, when set, runs while a leaver holds the group's lock, having
// found the group empty and before it deletes the consumer. A test uses it to
// hold the leaver there while a joiner arrives.
var AfterGroupLock atomic.Pointer[func()]
