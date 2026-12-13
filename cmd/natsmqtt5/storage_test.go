package main

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStorageFlag(t *testing.T) {
	cfg, err := parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, jetstream.FileStorage, cfg.broker.RetainedStorage, "files by default")

	cfg, err = parseConfig([]string{"-storage", "memory"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, jetstream.MemoryStorage, cfg.broker.RetainedStorage)
	assert.Equal(t, jetstream.MemoryStorage, cfg.broker.SessionStorage)
	assert.Equal(t, jetstream.MemoryStorage, cfg.broker.OfflineQueueStorage)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_STORAGE": "memory"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, jetstream.MemoryStorage, cfg.broker.SessionStorage)

	_, err = parseConfig([]string{"-storage", "disk"}, env(nil), io.Discard)
	assert.ErrorContains(t, err, "-storage")
}

// With -storage memory the assets the command creates live in memory: its streams and buckets, as
// the NATS server reports them, and nothing is written to the server's store for them.
func TestTheCommandCreatesItsAssetsInMemory(t *testing.T) {
	ns := startNATSAt(t, -1, t.TempDir())
	t.Cleanup(ns.Shutdown)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runContext(ctx, []string{
			"-nats", ns.ClientURL(), "-listen", freeAddr(t), "-stream-prefix", "memtest",
			"-persistent-sessions", "-offline-queue", "-storage", "memory", "-log-level", "error",
		}, env(nil), io.Discard, io.Discard)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the command did not stop")
		}
	})

	nc, err := nats.Connect(ns.ClientURL())
	require.NoError(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	require.NoError(t, err)

	var ours []jetstream.StreamInfo
	require.Eventually(t, func() bool {
		ours = nil
		lctx, lcancel := context.WithTimeout(ctx, 3*time.Second)
		defer lcancel()
		infos := js.ListStreams(lctx)
		for info := range infos.Info() {
			if strings.Contains(strings.ToLower(info.Config.Name), "memtest") {
				ours = append(ours, *info)
			}
		}
		return len(ours) >= 2
	}, 15*time.Second, 200*time.Millisecond, "the command's streams did not appear")
	for _, info := range ours {
		assert.Equal(t, jetstream.MemoryStorage, info.Config.Storage, info.Config.Name)
	}
}

// JetStream does not let an existing stream change its storage type, so starting the command with
// -storage memory over streams it made with files fails instead of switching them. The docs tell an
// operator to delete the streams first; this is what they would see.
func TestSwitchingStorageOverExistingAssetsIsRefused(t *testing.T) {
	ns := startNATSAt(t, -1, t.TempDir())
	t.Cleanup(ns.Shutdown)
	args := func(extra ...string) []string {
		return append([]string{"-nats", ns.ClientURL(), "-listen", freeAddr(t), "-stream-prefix", "switch", "-persistent-sessions", "-offline-queue", "-log-level", "error"}, extra...)
	}

	// First run: files, then a clean stop.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runContext(ctx, args(), env(nil), io.Discard, io.Discard) }()
	nc, err := nats.Connect(ns.ClientURL())
	require.NoError(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		lctx, lcancel := context.WithTimeout(ctx, 3*time.Second)
		defer lcancel()
		n := 0
		for range js.ListStreams(lctx).Info() {
			n++
		}
		return n >= 2
	}, 15*time.Second, 200*time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the first run did not stop")
	}

	// Second run, asking for memory.
	var logs syncBuffer
	err = runContext(context.Background(), args("-storage", "memory"), env(nil), io.Discard, &logs)

	require.Error(t, err, "the command started over streams it cannot move to memory")
	assert.ErrorContains(t, err, "can not change storage type", "the message an operator will search for")
}
