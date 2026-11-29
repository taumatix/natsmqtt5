package broker

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/cluster"
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
)

// sweepShareMembers removes the entries of sessions that have no record in the
// session store (persistent sessions), which the entry's lapse would take
// MaxSessionExpiry plus a minute to do: a session killed with its broker whose
// record the store's sweep has since reclaimed, or one whose record was removed
// by a discard that never reached the group. A group left with no member has its
// backlog deleted, as when the last session leaves.
//
// An entry is only removed when it has gone unrewritten for shareMemberSweepGrace
// (a live member is rewritten every refreshEvery) and the record is known to be
// absent; a failed read keeps it. The deletion is conditional on the revision
// read, so a session that subscribes again in between keeps its entry. Without
// persistent sessions there are no records and nothing is swept.
func (b *Broker) sweepShareMembers(ctx context.Context) error {
	q := b.queue.Load()
	if q == nil || q.Members == nil || b.store == nil {
		return nil
	}
	m := q.Members
	keys, err := m.KV.Keys(ctx)
	if errors.Is(err, jetstream.ErrNoKeysFound) {
		return nil
	}
	if err != nil {
		return err
	}
	touched := map[string]bool{}
	for _, key := range keys {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		entry, err := m.KV.Get(ctx, key)
		if err != nil {
			continue
		}
		_, group, clientID := queue.ParseMemberValue(entry.Value())
		if group == "" || time.Since(entry.Created()) < queue.ShareMemberSweepGrace {
			continue
		}
		if b.sessionMayHoldGroup(ctx, clientID, group) {
			continue
		}
		if err := m.KV.Delete(ctx, key, jetstream.LastRevision(entry.Revision())); err != nil {
			continue
		}
		b.logger.Debug("swept the membership of a session with no record", "client_id", clientID)
		touched[group] = true
	}
	for group := range touched {
		has, err := m.HasMember(ctx, group)
		if err != nil || has {
			continue
		}
		if _, err := q.EndGroup(ctx, group); err != nil {
			b.logger.Warn("could not delete the backlog of an ended shared subscription", "group", group, "error", err)
		}
	}
	return nil
}

// sessionMayHoldGroup reports whether the stored session of clientID could be a
// member of group, and is true whenever that cannot be told: a record that
// cannot be read or decoded, and a record a broker is serving (Attached), which
// is the one place its subscriptions can be newer than the record (a SUBSCRIBE
// writes the entry before the record, and a failed record write is only
// logged). It is false for a missing record, one past its expiry, and one
// released (or left by a broker the store has not yet reclaimed) that does not
// list the group, such as a restore that failed and kept the record.
func (b *Broker) sessionMayHoldGroup(ctx context.Context, clientID, group string) bool {
	entry, err := b.store.KV.Get(ctx, cluster.Key(clientID))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false
	}
	if err != nil {
		return true
	}
	rec, err := sessionstore.DecodeRecord(entry.Value())
	if err != nil {
		return true
	}
	if !rec.Resumable(time.Now()) {
		return false
	}
	if rec.Attached {
		return true
	}
	for _, sub := range rec.Subscriptions {
		if name, ok := b.groupName(sub.Filter); ok && name == group {
			return true
		}
	}
	return false
}

// groupName is the name of the consumer behind a shared subscription, which
// names the group across brokers. ok is false for a filter that is not shared.
func (b *Broker) groupName(filter string) (name string, ok bool) {
	share, _, err := topic.SplitShared(filter)
	q := b.queue.Load()
	if err != nil || share == "" || q == nil {
		return "", false
	}
	subject, err := b.codec.FilterToSubject(filter)
	if err != nil {
		return "", false
	}
	trimmed, ok := topic.TrimPrefix(q.Prefix, topic.Prefix(b.opts.SubjectPrefix, subject))
	if !ok {
		return "", false
	}
	return queue.ConsumerName(b.opts.StreamPrefix, share, trimmed), true
}

// leaveGroup is called when s no longer holds filter. It takes the session out
// of the shared subscription's members, and deletes the group's backlog when
// that was the last of them. A session that still holds the filter (a SUBSCRIBE
// replaced the subscription, or another connection of the session installed
// it) is still a member and nothing is done.
func (b *Broker) leaveGroup(s *session, filter string) {
	q := b.queue.Load()
	if q == nil || q.Members == nil {
		return
	}
	if _, held := s.subscription(filter); held {
		return
	}
	group, ok := b.groupName(filter)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), natsFlushTimeout)
	defer cancel()
	empty, err := q.Members.Leave(ctx, group, s.clientID, s.instance)
	if err != nil {
		// Left to the entry's expiry and the consumer's inactivity threshold,
		// which end the group late rather than never.
		b.logger.Warn("could not leave a shared subscription's members",
			"client_id", s.clientID, "filter", filter, "error", err)
		return
	}
	if !empty {
		return
	}
	if fn := beforeGroupDelete.Load(); fn != nil {
		(*fn)()
	}
	// The held messages of this session were handed back before this, so the
	// consumer deleted here takes them with it, as it does the undelivered ones.
	deleted, err := q.EndGroup(ctx, group)
	if err != nil {
		b.logger.Warn("could not delete the backlog of an ended shared subscription",
			"filter", filter, "error", err)
		return
	}
	if deleted {
		b.logger.Debug("a shared subscription ended: no session is subscribed", "filter", filter)
	}
}

// leaveGroups is leaveGroup for every shared subscription of a session that
// has ended.
func (b *Broker) leaveGroups(s *session, subs []*subscription) {
	for _, sub := range subs {
		if sub.share != "" {
			b.leaveGroup(s, sub.filter)
		}
	}
}

// refreshMembers rewrites the entries of the sessions this broker holds, so
// that only a session nobody serves any more lets its entry expire.
func (b *Broker) refreshMembersLoop(q *queue.Queue) {
	defer b.wg.Done()
	t := time.NewTicker(q.Members.RefreshEvery())
	defer t.Stop()
	for {
		select {
		case <-b.shutdown:
			return
		case <-t.C:
			b.refreshMembers(q)
		}
	}
}

// beforeGroupDelete, when set, runs between a leaving session finding the group
// empty and deleting its consumer, which is where a joiner can arrive. A test
// uses it to hold the leaver there.
var beforeGroupDelete atomic.Pointer[func()]

// beforeMemberRefreshWrite, when set, runs between a refresh reading a session's
// subscription and writing its entry. A test uses it to unsubscribe there.
var beforeMemberRefreshWrite atomic.Pointer[func()]

func (b *Broker) refreshMembers(q *queue.Queue) {
	b.mu.Lock()
	sessions := make([]*session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	b.mu.Unlock()
	for _, s := range sessions {
		for _, sub := range s.subscriptions() {
			if sub.share == "" {
				continue
			}
			if sub.backlog() == nil {
				// Made while the queue was off, and missed when it came up
				// (a SUBSCRIBE that read the queue just before it was set).
				b.giveBacklog(q, s, sub)
				continue
			}
			group, ok := b.groupName(sub.filter)
			if !ok {
				continue
			}
			if fn := beforeMemberRefreshWrite.Load(); fn != nil {
				(*fn)()
			}
			ctx, cancel := context.WithTimeout(context.Background(), natsFlushTimeout)
			err := q.Members.Join(ctx, group, s.clientID, s.instance)
			cancel()
			if err != nil {
				b.logger.Debug("could not refresh a shared subscription's member", "filter", sub.filter, "error", err)
				continue
			}
			// The copy of the consumer's start beside it lapses like an entry does.
			if bl := sub.backlog(); bl != nil {
				if info := bl.cons.CachedInfo(); info != nil {
					if start, ok := info.Config.Metadata[queue.MetaStartSeq]; ok {
						sctx, scancel := context.WithTimeout(context.Background(), natsFlushTimeout)
						q.Members.PutStart(sctx, group, info.Created, start)
						scancel()
					}
				}
			}
			// The subscription was read before this write. If it was dropped in
			// between, leaving found no entry (or the old one) and this write
			// has put one back for a session that is not a member.
			if _, held := s.subscription(sub.filter); !held {
				b.leaveGroup(s, sub.filter)
			}
		}
	}
}
