// Package kvstore keeps the admin API's client definitions in a JetStream
// key-value bucket, which every broker on the NATS server watches.
//
// Anyone who may write the bucket's subjects may define clients, so NATS
// permissions are what protect it.
package kvstore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/auth/clients"
)

var (
	// ErrNotFound is returned for a name the store does not hold.
	ErrNotFound = errors.New("no such client")
	// ErrConflict is returned when the revision a write expected is not current.
	ErrConflict = errors.New("the client was changed by another write")
)

// Options describe the bucket.
type Options struct {
	Bucket   string
	Storage  jetstream.StorageType
	Replicas int
	Logger   *slog.Logger
}

// Store is the bucket.
type Store struct {
	kv     jetstream.KeyValue
	logger *slog.Logger
	// resync is how often the watcher is restarted, which catches a change it missed.
	resync time.Duration
}

// Open creates the bucket if it does not exist.
func Open(ctx context.Context, js jetstream.JetStream, opts Options) (*Store, error) {
	kv, err := js.KeyValue(ctx, opts.Bucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		kv, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket: opts.Bucket, Storage: opts.Storage, Replicas: opts.Replicas,
			Description: "natsmqtt5 client definitions",
		})
		if errors.Is(err, jetstream.ErrBucketExists) {
			kv, err = js.KeyValue(ctx, opts.Bucket)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("opening the client bucket %q: %w", opts.Bucket, err)
	}
	return &Store{kv: kv, logger: opts.Logger, resync: 5 * time.Minute}, nil
}

// A name may hold characters a key may not.
func key(name string) string { return base64.RawURLEncoding.EncodeToString([]byte(name)) }

// Get reads one definition and its revision.
func (s *Store) Get(ctx context.Context, name string) (clients.Client, uint64, error) {
	e, err := s.kv.Get(ctx, key(name))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return clients.Client{}, 0, ErrNotFound
	}
	if err != nil {
		return clients.Client{}, 0, err
	}
	c, err := decode(e)
	return c, e.Revision(), err
}

// Put writes a definition. A revision of 0 creates it, any other replaces that
// revision; either fails with ErrConflict when it no longer holds.
func (s *Store) Put(ctx context.Context, c clients.Client, revision uint64) (uint64, error) {
	raw, err := json.Marshal(c)
	if err != nil {
		return 0, err
	}
	var next uint64
	if revision == 0 {
		next, err = s.kv.Create(ctx, key(c.Name), raw)
	} else {
		next, err = s.kv.Update(ctx, key(c.Name), raw, revision)
	}
	return next, conflict(err)
}

// Delete removes the definition at revision.
func (s *Store) Delete(ctx context.Context, name string, revision uint64) error {
	return conflict(s.kv.Delete(ctx, key(name), jetstream.LastRevision(revision)))
}

func conflict(err error) error {
	var api *jetstream.APIError
	if errors.Is(err, jetstream.ErrKeyExists) ||
		errors.As(err, &api) && api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence {
		return ErrConflict
	}
	return err
}

func decode(e jetstream.KeyValueEntry) (clients.Client, error) {
	var c clients.Client
	if err := json.Unmarshal(e.Value(), &c); err != nil {
		return c, fmt.Errorf("decoding the client definition at revision %d: %w", e.Revision(), err)
	}
	if key(c.Name) != e.Key() {
		return c, fmt.Errorf("the client definition %q is stored under another name's key", c.Name)
	}
	return c, nil
}

// Watch gives apply the whole set of definitions, now and after every change,
// until ctx ends. It returns once the first set has been applied. While NATS
// cannot be reached the last set stays in force.
func (s *Store) Watch(ctx context.Context, apply func([]clients.Client)) error {
	w, set, err := s.load(ctx)
	if err != nil {
		return err
	}
	apply(values(set))
	go func() {
		for ctx.Err() == nil {
			s.follow(ctx, w, set, apply)
			_ = w.Stop()
			for ctx.Err() == nil {
				if w, set, err = s.load(ctx); err == nil {
					apply(values(set))
					break
				}
				s.logger.Warn("could not read the client definitions; the last ones stay in force", "error", err)
				select {
				case <-ctx.Done():
				case <-time.After(time.Second):
				}
			}
		}
	}()
	return nil
}

// load starts a watcher and reads it up to the present.
func (s *Store) load(ctx context.Context) (jetstream.KeyWatcher, map[string]clients.Client, error) {
	w, err := s.kv.WatchAll(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("watching the client definitions: %w", err)
	}
	set := map[string]clients.Client{}
	timeout := time.NewTimer(30 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case e, open := <-w.Updates():
			if !open {
				return nil, nil, errors.New("the watch of the client definitions closed")
			}
			if e == nil {
				return w, set, nil
			}
			s.record(set, e)
		case <-ctx.Done():
			_ = w.Stop()
			return nil, nil, ctx.Err()
		case <-timeout.C:
			_ = w.Stop()
			return nil, nil, errors.New("timed out reading the client definitions")
		}
	}
}

func (s *Store) follow(ctx context.Context, w jetstream.KeyWatcher, set map[string]clients.Client, apply func([]clients.Client)) {
	resync := time.NewTimer(s.resync)
	defer resync.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-resync.C:
			return
		case e, open := <-w.Updates():
			if !open {
				return
			}
			if e == nil {
				continue
			}
			s.record(set, e)
			apply(values(set))
		}
	}
}

// record folds one entry into set, which is keyed by bucket key. An entry that
// cannot be read takes the definition out: a client nobody can read the rules
// of must not keep the old ones.
func (s *Store) record(set map[string]clients.Client, e jetstream.KeyValueEntry) {
	if e.Operation() != jetstream.KeyValuePut {
		delete(set, e.Key())
		return
	}
	c, err := decode(e)
	if err != nil {
		s.logger.Error("ignoring a client definition", "error", err)
		delete(set, e.Key())
		return
	}
	set[e.Key()] = c
}

func values(set map[string]clients.Client) []clients.Client {
	out := make([]clients.Client, 0, len(set))
	for _, c := range set {
		out = append(out, c)
	}
	return out
}
