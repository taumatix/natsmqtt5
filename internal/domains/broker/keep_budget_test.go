package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestKeepWithBudget(t *testing.T) {
	permanent := errors.New("permanent")
	for _, tc := range []struct {
		name        string
		budget      time.Duration
		first, want error
		attempts    int
	}{
		{"default", 0, nats.ErrTimeout, nats.ErrTimeout, 1},
		{"election", 2 * time.Second, jetstream.ErrNoStreamResponse, nil, 2},
		{"lost confirmation", 2 * time.Second, context.DeadlineExceeded, nil, 2},
		{"permanent", time.Second, permanent, permanent, 1},
		{"exhausted", 20 * time.Millisecond, nats.ErrNoResponders, context.DeadlineExceeded, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			err := keepWithBudget(t.Context(), tc.budget, func(ctx context.Context) error {
				if _, ok := ctx.Deadline(); !ok {
					t.Fatal("no deadline")
				}
				calls++
				if calls == 1 {
					return tc.first
				}
				return nil
			})
			if calls != tc.attempts || !errors.Is(err, tc.want) {
				t.Fatalf("got %d attempts, %v", calls, err)
			}
			if tc.want == context.DeadlineExceeded && !errors.Is(err, tc.first) {
				t.Fatalf("lost the queue error %v when the budget expired: %v", tc.first, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := keepWithBudget(ctx, time.Second, func(context.Context) error { t.Fatal("called after cancellation"); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
