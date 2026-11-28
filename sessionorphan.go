package natsmqtt5

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// A broker that is killed outright releases none of its sessions. Their records
// stay Attached, which has no expiry, so the Session Expiry Interval of a client
// whose connection died with the broker never started: the session, and its share
// of a shared subscription, lasted until the sweep reclaimed the record after
// MaxSessionExpiry. "The Server MUST discard the Session State when the Network
// Connection is closed and the Session Expiry Interval has passed"
// [MQTT-4.1.0-2].
//
// So the surviving brokers end the connection on the dead broker's behalf. Each
// keeps an index of the records attached elsewhere and asks their owners, a
// handful of brokers whatever the number of sessions, whether they still answer.
// An owner silent for orphanSilence has its records released: a session with an
// interval of 0 is deleted, any other starts its interval now, which is never
// earlier than the real disconnect. The release names the releasing broker as
// owner, so an owner that was only cut off learns it lost the session and
// disconnects its client with 0x8E.
//
// Only a record that says its interval is the client's own (ExpiryKnown) is
// released. A broker of an earlier release does not write it, and may answer on
// another liveness subject, so its records keep the old rule.

var (
	// orphanCheckEvery is how often a broker asks the brokers that own attached
	// session records whether they still answer.
	orphanCheckEvery = 10 * time.Second
	// orphanSilence is how long an owner must have gone on not answering before its
	// sessions are released.
	orphanSilence = 30 * time.Second
)

// attachedIndex is the keys of the records attached to other brokers, by owner.
// It may be a step behind the bucket: a release reads the record again and writes
// it by revision.
type attachedIndex struct {
	mu     sync.Mutex
	owners map[string]string // record key to owner
}

func newAttachedIndex() *attachedIndex { return &attachedIndex{owners: map[string]string{}} }

// note records what a bucket entry says about key; self is this broker.
func (x *attachedIndex) note(key string, rec *sessionRecord, self string) {
	if x == nil {
		return // a store built without one releases nothing
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if rec == nil || !rec.Attached || !rec.ExpiryKnown || rec.Owner == self {
		delete(x.owners, key)
		return
	}
	x.owners[key] = rec.Owner
}

// seed adds what a listing read, unless the watcher has since said something of
// the key: the read can be older than that. A stale addition is corrected by the
// read releaseOrphan makes; a stale removal would never be.
func (x *attachedIndex) seed(key string, rec *sessionRecord, self string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, ok := x.owners[key]; ok || !rec.Attached || !rec.ExpiryKnown || rec.Owner == self {
		return
	}
	x.owners[key] = rec.Owner
}

func (x *attachedIndex) byOwner() map[string][]string {
	x.mu.Lock()
	defer x.mu.Unlock()
	out := map[string][]string{}
	for key, owner := range x.owners {
		out[owner] = append(out[owner], key)
	}
	return out
}

// seedAttached puts into the index the records that were there before the
// watcher, which reports only changes.
func (s *sessionStore) seedAttached(ctx context.Context) error {
	keys, err := s.kv.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil
		}
		return err
	}
	for _, key := range keys {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		entry, err := s.kv.Get(ctx, key)
		if err != nil {
			continue
		}
		if rec, err := decodeRecord(entry.Value()); err == nil {
			s.attached.seed(key, rec, s.owner)
		}
	}
	return nil
}

// seedAttachedUntilDone lists until a listing succeeds. A listing reads through a
// consumer made for it, which in a partitioned cluster can be one that never
// answers, so an attempt is short and only a bucket too large for it gets longer.
func (s *sessionStore) seedAttachedUntilDone(ctx context.Context, every time.Duration) {
	for timeout := sessionOpTimeout; ctx.Err() == nil; timeout = min(2*timeout, sessionSweepInterval/2) {
		sctx, cancel := context.WithTimeout(ctx, timeout)
		err := s.seedAttached(sctx)
		cancel()
		if err == nil {
			return
		}
		s.logger.Debug("could not list the attached sessions", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(every):
		}
	}
}

// orphanLoop releases the sessions of brokers that have stopped answering.
func (s *sessionStore) orphanLoop(ctx context.Context, every, silence time.Duration) {
	// Beside the loop: what the watcher reports is judged while the listing, which
	// can take or hang for a long time, is still running.
	go s.seedAttachedUntilDone(ctx, every)
	silentSince := map[string]time.Time{}
	var reconnects uint64
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		// Silence heard by a broker that was itself away says nothing about the
		// others, which may be reconnecting as it did.
		if n := s.nc.Stats().Reconnects; !s.nc.IsConnected() || n != reconnects {
			reconnects = n
			clear(silentSince)
			continue
		}
		owners := s.attached.byOwner()
		for owner := range silentSince {
			if _, ok := owners[owner]; !ok {
				delete(silentSince, owner)
			}
		}
		for owner, keys := range owners {
			if s.ownerAlive(ctx, owner) || ctx.Err() != nil {
				delete(silentSince, owner)
				continue
			}
			first, ok := silentSince[owner]
			if !ok {
				silentSince[owner] = time.Now()
				continue
			}
			// A broker that cannot hear itself is in no position to judge.
			if time.Since(first) < silence || !s.ownerAlive(ctx, s.owner) {
				continue
			}
			for _, key := range keys {
				s.releaseOrphan(ctx, key, owner)
			}
		}
	}
}

// releaseOrphan ends the network connection of the record at key, which owner
// left attached. Losing the compare-and-swap means somebody else, a claim or
// another survivor, got there first.
func (s *sessionStore) releaseOrphan(ctx context.Context, key, owner string) {
	ctx, cancel := context.WithTimeout(ctx, sessionOpTimeout)
	defer cancel()
	entry, err := s.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			s.attached.note(key, nil, s.owner)
		}
		return
	}
	rec, err := decodeRecord(entry.Value())
	if err != nil || !rec.Attached || !rec.ExpiryKnown || rec.Owner != owner {
		if err != nil {
			rec = nil
		}
		s.attached.note(key, rec, s.owner)
		return
	}
	if rec.ExpirySeconds == 0 {
		if err := s.kv.Delete(ctx, key, jetstream.LastRevision(entry.Revision())); err == nil {
			s.deleteOwnerBlobs(ctx, rec.ClientID)
			s.attached.note(key, nil, s.owner)
			s.logger.Info("ended the session of a broker that is gone", "client_id", rec.ClientID)
		}
		return
	}
	now := time.Now()
	if rec.AwayAt.IsZero() && s.queueMaxAge > 0 {
		// No position was ever written: whatever the queue holds may be owed, as
		// claim assumes for such a record.
		rec.AwayAt = now.Add(-s.queueMaxAge)
	}
	rec.Owner = s.owner
	rec.Attached = false
	rec.Orphaned = true
	rec.ExpiresAt = expiryDeadline(now, rec.ExpirySeconds)
	if _, err := s.kv.Update(ctx, key, encodeRecord(rec), entry.Revision()); err != nil {
		s.logger.Debug("could not release the session of a broker that is gone",
			"client_id", rec.ClientID, "error", err)
		return
	}
	s.attached.note(key, rec, s.owner)
	s.logger.Info("released the session of a broker that is gone",
		"client_id", rec.ClientID, "expires_at", rec.ExpiresAt)
}
