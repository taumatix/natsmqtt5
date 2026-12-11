package queue

import (
	"context"
	"errors"
	"fmt"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/taumatix/natsmqtt5/internal/domains/jsassets"
	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultRewind is how far before the previous connection ended a replay
// starts when it has no better one. A message published while the connection was
// going down may have reached neither the client nor anything that resends it;
// starting earlier and skipping what was delivered catches it. A connection
// that ended with messages undelivered gives the lowest of their sequences
// instead (conn.awayFloor), however long ago they were published.
const DefaultRewind = 2 * time.Second

// window is how far a replay rewinds (Options.OfflineQueueRewind). It is safe
// on a nil queue, for a session that has no broker yet.
func (q *Queue) Window() time.Duration {
	if q == nil || q.rewind <= 0 {
		return DefaultRewind
	}
	return q.rewind
}

type Queue struct {
	stream jetstream.Stream
	// emptyFetches makes that many of the next replay fetches come back empty,
	// as a loaded server's can. A seam for tests.
	EmptyFetches atomic.Int64
	// unansweredFetches makes that many of the next replay fetches fail with
	// no responders, as a pull to a consumer just made on another server of a
	// cluster can. A seam for tests.
	UnansweredFetches atomic.Int64
	// failedFetches makes that many of the next replay fetches fail with an
	// error the read does not retry itself. A seam for tests.
	FailedFetches atomic.Int64
	// staleInfos makes that many of the next reads of a consumer's info say it
	// is at the start with nothing pending, as a replica of the stream still
	// catching up after a restart does. A seam for tests.
	StaleInfos atomic.Int64
	Prefix     string
	// streamPrefix and maxSessionExpiry are queueConfig's, for the shared
	// subscriptions' consumers.
	streamPrefix     string
	maxSessionExpiry time.Duration
	// rewind is Options.OfflineQueueRewind, resolved.
	rewind time.Duration
	codec  topic.Codec
	// infoMu serialises stream.Info, which writes a cached copy into the
	// shared stream handle and so races between two connections replaying at
	// once (found by -race on CI, once the queue became the default).
	infoMu sync.Mutex
	// seen is the highest stream sequence this broker has stored or been
	// handed a live copy of: at or below the stream's end (replay_cursor.go).
	Seen atomic.Uint64
	// members says which sessions are subscribed to each shared subscription,
	// so that its backlog can end with the last of them (shared_members.go). Nil
	// when the bucket could not be made, and then the backlog ends only by the
	// consumer's inactivity threshold.
	Members *Members
	logger  *slog.Logger
}

// queueConfig is what the offline queue needs to know.
type Config struct {
	// StreamPrefix names the stream, <StreamPrefix>_queue, the membership bucket
	// and the shared subscriptions' consumers.
	StreamPrefix        string
	SubjectPrefix       string
	EscapeNATSWildcards bool
	Storage             jetstream.StorageType
	Replicas            int
	// MaxAge is how long a queued message is kept.
	MaxAge time.Duration
	// Rewind is how far a replay with no better position goes back; zero or less
	// means DefaultRewind.
	Rewind time.Duration
	// MaxSessionExpiry is the longest a session may outlive its connection.
	MaxSessionExpiry time.Duration
}

func Open(ctx context.Context, js jetstream.JetStream, opts Config, logger *slog.Logger) (*Queue, error) {
	name := opts.StreamPrefix + "_queue"
	cfg := jetstream.StreamConfig{
		Name:        name,
		Description: "MQTT v5 QoS 1 and 2 messages kept for disconnected sessions by natsmqtt5",
		Subjects:    []string{Subject(opts.SubjectPrefix, ">")},
		Storage:     opts.Storage,
		Replicas:    jsassets.Replicas(ctx, js, name, opts.Replicas),
		MaxAge:      opts.MaxAge,
		Discard:     jetstream.DiscardOld,
	}
	stream, err := js.CreateOrUpdateStream(ctx, cfg)
	if err != nil {
		return nil, err
	}
	q := &Queue{stream: stream, Prefix: opts.SubjectPrefix, rewind: opts.Rewind,
		codec: topic.Codec{Escape: opts.EscapeNATSWildcards}, logger: logger,
		streamPrefix: opts.StreamPrefix, maxSessionExpiry: opts.MaxSessionExpiry}
	if q.Members, err = newShareMembers(ctx, js, opts); err != nil {
		// The backlog still works; it just outlives its last member by the
		// consumer's inactivity threshold, as it did before there was a count.
		logger.Warn("shared subscriptions will not end with their last member: "+
			"the membership bucket could not be created", "error", err)
		q.Members = nil
	}
	return q, nil
}

// ReplayFilters is the set of queue subjects a replay for a session has to read:
// the ones the Topic Filters of its non-shared subscriptions can match. A replay reads the whole
// rewind window otherwise, at a cost per message that every other session's
// traffic adds to. It returns nil, which reads everything, when there is
// nothing to narrow by or a filter cannot be converted. Overlapping filters are
// reduced to a set that does not overlap, which JetStream requires.
func (q *Queue) ReplayFilters(topicFilters []string) []string {
	var out []string
	add := func(f string) {
		// The server refuses overlapping filters, so f is folded into the set
		// until it overlaps nothing: a broader entry swallows it, f swallows a
		// narrower one, and two that cross (a.*.c, a.b.*) become one subject
		// that covers both. A broader read is safe: the replay matches each
		// message against the subscriptions again.
		for {
			merged := false
			for i, have := range out {
				if !subjectsOverlap(have, f) {
					continue
				}
				if covers(have, f) {
					return
				}
				if !covers(f, have) {
					f = joinSubjects(have, f)
				}
				out = append(out[:i], out[i+1:]...)
				merged = true
				break
			}
			if !merged {
				out = append(out, f)
				return
			}
		}
	}
	for _, filter := range topicFilters {
		subject, err := q.codec.FilterToSubject(filter)
		if err != nil {
			return nil
		}
		add(Subject(q.Prefix, subject))
		if parent, ok := topic.ParentSubject(subject); ok {
			add(Subject(q.Prefix, parent))
		}
	}
	return out
}

// joinSubjects is a NATS filter that covers every subject matching a or b,
// which overlap: the tokens they agree on are kept, the others become "*",
// and a ">" in either ends it there.
func joinSubjects(a, b string) string {
	at, bt := strings.Split(a, "."), strings.Split(b, ".")
	out := make([]string, 0, len(at))
	for i := 0; i < len(at) && i < len(bt); i++ {
		switch {
		case at[i] == ">" || bt[i] == ">":
			return strings.Join(append(out, ">"), ".")
		case at[i] == bt[i]:
			out = append(out, at[i])
		default:
			out = append(out, "*")
		}
	}
	return strings.Join(out, ".")
}

// subjectsOverlap reports whether some subject matches both NATS filters.
func subjectsOverlap(a, b string) bool {
	at, bt := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; i < len(at) && i < len(bt); i++ {
		if at[i] == ">" || bt[i] == ">" {
			return true
		}
		if at[i] != bt[i] && at[i] != "*" && bt[i] != "*" {
			return false
		}
	}
	return len(at) == len(bt)
}

// covers reports whether every subject matching b also matches the NATS filter a.
func covers(a, b string) bool {
	at, bt := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; i < len(at); i++ {
		if at[i] == ">" {
			return len(bt) > i
		}
		if i >= len(bt) || bt[i] == ">" {
			return false
		}
		if at[i] != "*" && at[i] != bt[i] {
			return false
		}
	}
	return len(at) == len(bt)
}

func Subject(prefix, subject string) string {
	return topic.Prefix(prefix, "$queue."+subject)
}

// keep stores the queue's copy of msg, a message about to be published on
// subject (without the prefix), and returns once JetStream has it.
//
// It runs before the live publish, and waits, and that order is what makes a
// resume lose nothing. A replay reads up to the stream's end as it is when the
// replay starts, which is after the session has its connection again. A copy
// stored after that point belongs to a live publish made after it too, which
// the reattached session receives live. Stored the other way round, a message
// published just before a resume had its live copy dropped while the session
// was away and its queued copy stored too late for the replay, and was lost
// (found on CI, on #36's merge commit).
func (q *Queue) Keep(ctx context.Context, js jetstream.JetStream, subject string, msg *nats.Msg) error {
	// The mark travels on the live copy too, which shares the header: that is
	// how a shared subscription knows its backlog has this message.
	msg.Header.Set(natsmsg.HeaderQueued, "1")
	copied := &nats.Msg{Subject: Subject(q.Prefix, subject), Header: msg.Header, Data: msg.Data}
	ack, err := js.PublishMsg(ctx, copied)
	if err != nil {
		return err
	}
	// Set after the copy is stored, so only the live copy carries it.
	msg.Header.Set(natsmsg.HeaderQueueSeq, strconv.FormatUint(ack.Sequence, 10))
	q.Saw(ack.Sequence)
	return nil
}

// offlineKeepTimeout bounds waiting for JetStream to store a queue copy.
const KeepTimeout = 5 * time.Second

// replay calls fn with every queued message stored since `since`, in order,
// up to the end of the stream as it is when replay starts. The subject handed
// to fn is the live one, without the "$queue." part.
func (q *Queue) Replay(ctx context.Context, since time.Time, filters []string, fn func(*nats.Msg)) (uint64, error) {
	return q.replayFrom(ctx, jetstream.OrderedConsumerConfig{
		DeliverPolicy:  jetstream.DeliverByStartTimePolicy,
		OptStartTime:   &since,
		FilterSubjects: filters,
	}, fn)
}

// storedAfter reports whether the queue copy at seq was stored after t, so that
// a replay from t starts before it. A copy that is gone, or that cannot be read,
// is not: the replay from the sequence is the one that reports it.
func (q *Queue) StoredAfter(ctx context.Context, seq uint64, t time.Time) bool {
	raw, err := q.stream.GetMsg(ctx, seq)
	return err == nil && raw.Time.After(t)
}

// ReplaySeq is replay from a stream sequence rather than a time. It returns
// the last sequence it read up to, which is the stream's end when it started.
func (q *Queue) ReplaySeq(ctx context.Context, from uint64, filters []string, fn func(*nats.Msg)) (uint64, error) {
	return q.replayFrom(ctx, jetstream.OrderedConsumerConfig{
		DeliverPolicy:  jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:    from,
		FilterSubjects: filters,
	}, fn)
}

// streamLeaderWait bounds how long ledInfo waits for a replicated stream to elect a leader. NATS
// waits 4 to 9 s before it starts an election.
const streamLeaderWait = 12 * time.Second

// ledInfo is the stream's info once it has a leader. A replicated stream without one still answers
// from the replica that received the request, with the state that replica last saw: after a
// partition that is the state from before it, and a replay that ends at that stream end never sends
// what was published meanwhile (found on CI and the three-server cluster: a catch-up after a route
// came back ended at the old last sequence, and the session never got the two messages in between).
// A stream that is not replicated has no cluster section and is returned as it is.
func (q *Queue) ledInfo(ctx context.Context) (*jetstream.StreamInfo, error) {
	deadline := time.Now().Add(streamLeaderWait)
	for {
		q.infoMu.Lock()
		info, err := q.stream.Info(ctx)
		q.infoMu.Unlock()
		if err != nil || info.Cluster == nil || info.Cluster.Leader != "" {
			return info, err
		}
		if time.Now().After(deadline) {
			return nil, errors.New("the offline queue's stream has no leader")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (q *Queue) replayFrom(ctx context.Context, start jetstream.OrderedConsumerConfig, fn func(*nats.Msg)) (uint64, error) {
	info, err := q.ledInfo(ctx)
	if err != nil {
		return 0, err
	}
	last := info.State.LastSeq
	q.Saw(last)
	if last == 0 {
		return 0, nil
	}
	if start.FilterSubjects != nil && len(start.FilterSubjects) == 0 ||
		start.DeliverPolicy == jetstream.DeliverByStartSequencePolicy && start.OptStartSeq > last {
		// replayRead's "nothing to read", or a start past the stream's end: the
		// stream's end is all the caller wanted.
		return last, nil
	}
	if start.MaxResetAttempts == 0 {
		// The client library retries creating the consumer for ever by default, with a
		// context nothing here can cancel, so a read begun while NATS goes away never ends,
		// even once the connection is closed. The callers retry a failed read themselves.
		start.MaxResetAttempts = 3
	}
	cons, err := q.stream.OrderedConsumer(ctx, start)
	if err != nil {
		return last, err
	}
	queuedPrefix := Subject(q.Prefix, "")
	empty := 0
	for {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		batch, err := q.Fetch(ctx, cons)
		if err != nil {
			return last, err
		}
		n := 0
		for m := range batch.Messages() {
			n++
			meta, err := m.Metadata()
			if err != nil {
				continue
			}
			if meta.Sequence.Stream > last {
				return last, nil
			}
			subject := m.Subject()
			if len(subject) > len(queuedPrefix) && subject[:len(queuedPrefix)] == queuedPrefix {
				subject = topic.Prefix(q.Prefix, subject[len(queuedPrefix):])
			}
			// A copy read back carries its own sequence, as its live copy does.
			header := m.Headers()
			if header == nil {
				header = nats.Header{}
			}
			header.Set(natsmsg.HeaderQueueSeq, strconv.FormatUint(meta.Sequence.Stream, 10))
			fn(&nats.Msg{Subject: subject, Header: natsmsg.SetArrived(header, meta.Timestamp), Data: m.Data()})
			if meta.Sequence.Stream >= last {
				return last, nil
			}
		}
		// No responders is a fetch that reached no consumer: nats.go makes a new
		// one for every fetch, a cluster can place it on another server, and a
		// pull can get to ours before the new consumer's interest has. It is
		// read again as an empty fetch is (nats.go's own ordered Consume resets
		// on it); failing the read sent the resume nothing.
		if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) &&
			!errors.Is(err, jetstream.ErrNoMessages) && !errors.Is(err, nats.ErrNoResponders) {
			return last, err
		}
		if n > 0 {
			empty = 0
			continue
		}
		// An empty fetch is the end only when the consumer has nothing
		// pending: nats.go makes an ordered consumer afresh for every fetch,
		// and on a loaded server one can answer with nothing although messages
		// it matches are stored. Taking that for the end made a resume skip
		// what the session was owed and move its cursor past it.
		info, err := cons.Info(ctx)
		if err == nil && q.StaleInfos.Load() > 0 && q.StaleInfos.Add(-1) >= 0 {
			info = &jetstream.ConsumerInfo{}
		}
		// NumPending is the count of the consumer's own server. In a cluster that
		// can be a replica of the stream still catching up (a restarted member),
		// which has stored less than the leader and so reports nothing pending
		// at a position short of last. So the leader is asked whether the read
		// is owed anything between there and last.
		behind := false
		if err == nil && info.NumPending == 0 {
			behind, _ = q.replicaBehind(ctx, start, info.Delivered.Stream, last)
		}
		if err == nil && info.NumPending == 0 && !behind {
			q.logger.Debug("an offline queue read ended on an empty fetch", "filters", start.FilterSubjects,
				"stream_last", last, "consumer_delivered", info.Delivered.Stream, "consumer_server", consumerServer(info))
			return last, nil
		}
		if empty++; empty >= maxEmptyFetches {
			if err == nil {
				err = fmt.Errorf("the queue stream still reports %d messages pending (the consumer is at %d of %d) after %d empty fetches",
					info.NumPending, info.Delivered.Stream, last, empty)
			}
			return last, err
		}
	}
}

// replicaBehind reports whether the stream holds a message the read matches
// above delivered (the consumer's position) and up to last: the leader's own
// answer, which a lagging replica's pending count is not. A start time skips
// what was stored before it. An error counts as not behind, so a read that
// cannot ask ends as it did before the question.
func (q *Queue) replicaBehind(ctx context.Context, start jetstream.OrderedConsumerConfig, delivered, last uint64) (bool, error) {
	filters := start.FilterSubjects
	if len(filters) == 0 {
		filters = []string{Subject(q.Prefix, ">")}
	}
	for _, filter := range filters {
		from := max(delivered+1, start.OptStartSeq)
		for from <= last {
			msg, err := q.stream.GetMsg(ctx, from, jetstream.WithGetMsgSubject(filter))
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				break
			}
			if err != nil {
				return false, err
			}
			if msg.Sequence > last {
				break
			}
			if start.OptStartTime != nil && msg.Time.Before(*start.OptStartTime) {
				from = msg.Sequence + 1
				continue
			}
			return true, nil
		}
	}
	return false, nil
}

// consumerServer names the NATS server a consumer runs on, for a log line.
func consumerServer(info *jetstream.ConsumerInfo) string {
	if info.Cluster == nil {
		return ""
	}
	return info.Cluster.Leader
}

// fetch is one fetch of a replay read. It returns when ctx ends even if the fetch has not:
// an ordered consumer that lost its server re-creates itself inside Fetch, with a context
// of its own (10 s a try, MaxResetAttempts tries) that nothing here can cancel, so a read
// begun while NATS was down held its caller, and through it Broker.Close, for over 30 s.
// The fetch is left to end on its own, which closing the NATS connection hastens.
func (q *Queue) Fetch(ctx context.Context, cons jetstream.Consumer) (jetstream.MessageBatch, error) {
	if q.EmptyFetches.Load() > 0 && q.EmptyFetches.Add(-1) >= 0 {
		return emptyBatch{}, nil
	}
	if q.UnansweredFetches.Load() > 0 && q.UnansweredFetches.Add(-1) >= 0 {
		return emptyBatch{err: nats.ErrNoResponders}, nil
	}
	if q.FailedFetches.Load() > 0 && q.FailedFetches.Add(-1) >= 0 {
		return nil, errors.New("injected queue read failure")
	}
	type result struct {
		batch jetstream.MessageBatch
		err   error
	}
	done := make(chan result, 1)
	go func() {
		batch, err := cons.Fetch(256, jetstream.FetchMaxWait(500*time.Millisecond))
		done <- result{batch, err}
	}()
	select {
	case r := <-done:
		return r.batch, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// emptyBatch is a fetch that came back with nothing, and err.
type emptyBatch struct{ err error }

func (emptyBatch) Messages() <-chan jetstream.Msg {
	ch := make(chan jetstream.Msg)
	close(ch)
	return ch
}

func (b emptyBatch) Error() error { return b.err }

// message reads the queue copy at seq as a live message would look: the subject
// is the one it was published on, and the headers carry its own sequence and
// the time the broker took it in.
func (q *Queue) Message(ctx context.Context, seq uint64) (*nats.Msg, error) {
	raw, err := q.stream.GetMsg(ctx, seq)
	if err != nil {
		return nil, err
	}
	header := raw.Header
	if header == nil {
		header = nats.Header{}
	}
	header.Set(natsmsg.HeaderQueueSeq, strconv.FormatUint(raw.Sequence, 10))
	return &nats.Msg{Subject: q.LiveSubject(raw.Subject), Header: natsmsg.SetArrived(header, raw.Time), Data: raw.Data}, nil
}

// lastSeq is the stream's last sequence.
func (q *Queue) LastSeq(ctx context.Context) (uint64, error) {
	q.infoMu.Lock()
	defer q.infoMu.Unlock()
	info, err := q.stream.Info(ctx)
	if err != nil {
		return 0, err
	}
	q.Saw(info.State.LastSeq)
	return info.State.LastSeq, nil
}

// saw records that the stream holds seq, for Queue.seen.
func (q *Queue) Saw(seq uint64) {
	for {
		cur := q.Seen.Load()
		if seq <= cur || q.Seen.CompareAndSwap(cur, seq) {
			return
		}
	}
}

// firstSeqSince is the sequence of the first message the queue stored at or
// after t, or the one after the stream's end when there is none.
func (q *Queue) FirstSeqSince(parent context.Context, t time.Time) (uint64, error) {
	ctx, cancel := context.WithTimeout(parent, firstSeqReadTimeout)
	defer cancel()
	stop, stopRead := context.WithCancel(ctx)
	defer stopRead()
	var first uint64
	last, err := q.replayFrom(stop, jetstream.OrderedConsumerConfig{
		DeliverPolicy: jetstream.DeliverByStartTimePolicy,
		OptStartTime:  &t,
	}, func(msg *nats.Msg) {
		if first == 0 {
			first = natsmsg.QueueSeq(msg)
			stopRead()
		}
	})
	switch {
	case first != 0:
		return first, nil
	case err != nil:
		return 0, err
	}
	return last + 1, nil
}

// liveSubject turns the subject of a queued copy back into the subject the
// message was published on.
func (q *Queue) LiveSubject(subject string) string {
	queuedPrefix := Subject(q.Prefix, "")
	if len(subject) > len(queuedPrefix) && subject[:len(queuedPrefix)] == queuedPrefix {
		return topic.Prefix(q.Prefix, subject[len(queuedPrefix):])
	}
	return subject
}
