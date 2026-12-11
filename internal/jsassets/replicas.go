// Package jsassets holds what the packages that declare JetStream assets share.
package jsassets

import (
	"context"

	"github.com/nats-io/nats.go/jetstream"
)

// Replicas is the replica count to declare a stream with. A count that was asked
// for (above zero) is used as it is. With none asked for, an existing stream
// keeps the count it has, because declaring it again with the server's default
// of one would undo `nats stream edit --replicas 3` at every restart; a stream
// that does not exist yet gets one.
func Replicas(ctx context.Context, js jetstream.JetStream, stream string, asked int) int {
	if asked > 0 {
		return asked
	}
	existing, err := js.Stream(ctx, stream)
	if err != nil {
		return 1
	}
	if n := existing.CachedInfo().Config.Replicas; n > 0 {
		return n
	}
	return 1
}

// BucketReplicas is Replicas for a key-value bucket, which is a stream named
// KV_<bucket>.
func BucketReplicas(ctx context.Context, js jetstream.JetStream, bucket string, asked int) int {
	return Replicas(ctx, js, "KV_"+bucket, asked)
}
