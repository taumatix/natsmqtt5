package sessionstore

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/cluster"
)

// PeekIdentity is the identity a stored, resumable session belongs to, and the
// instance of its definition. found is false when there is none; an error means
// it could not be told.
func (s *Store) PeekIdentity(ctx context.Context, clientID string) (identity, instance string, found bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, OpTimeout)
	defer cancel()
	entry, err := s.KV.Get(ctx, cluster.Key(clientID))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	rec, err := DecodeRecord(entry.Value())
	if err != nil || !rec.Resumable(time.Now()) {
		return "", "", false, nil
	}
	return rec.Identity, rec.Instance, true, nil
}

// DeleteIdentity deletes the record of every session that belongs to identity,
// with its payloads, so an identity later created under the same name does not
// resume them.
func (s *Store) DeleteIdentity(ctx context.Context, identity string) error {
	if identity == "" {
		return nil
	}
	keys, err := s.KV.Keys(ctx)
	if errors.Is(err, jetstream.ErrNoKeysFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var errs []error
	for _, key := range keys {
		entry, err := s.KV.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		rec, err := DecodeRecord(entry.Value())
		if err != nil || rec.Identity != identity {
			continue // the sweep deals with an unreadable record
		}
		// Unconditional: a write that raced this one is still this identity's session.
		if err := s.KV.Delete(ctx, key); err != nil {
			errs = append(errs, err)
			continue
		}
		s.deleteOwnerBlobs(ctx, rec.ClientID)
	}
	return errors.Join(errs...)
}
