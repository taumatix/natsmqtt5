package broker

import (
	"github.com/taumatix/natsmqtt5/internal/domains/queue"
	"testing"
	"time"
)

// The hooks that write a package-level variable the brokers read must refuse a
// parallel test: it would write while another parallel test's broker reads it,
// which is a data race (seen in CI as SetSharedAckWait against NewWithContext).
func TestAHookThatWritesASharedVariableRefusesAParallelTest(t *testing.T) {
	t.Run("parallel", func(t *testing.T) {
		t.Parallel()
		defer func() {
			if recover() == nil {
				t.Error("SetSharedAckWait did not refuse a parallel test")
			}
		}()
		SetSharedAckWait(t, time.Second)
	})
}

func TestAHookThatWritesASharedVariableAcceptsASerialTest(t *testing.T) {
	was := queue.SharedAckWait
	t.Cleanup(func() {
		if queue.SharedAckWait != was {
			t.Errorf("not restored: %v", queue.SharedAckWait)
		}
	})
	SetSharedAckWait(t, time.Second)
	if queue.SharedAckWait != time.Second {
		t.Fatalf("sharedAckWait = %v", queue.SharedAckWait)
	}
}
