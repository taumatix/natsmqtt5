package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestHealthFlag(t *testing.T) {
	cfg, err := parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Empty(t, cfg.healthListen, "no health listener unless asked for")

	cfg, err = parseConfig([]string{"-health-listen", ":8084"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, ":8084", cfg.healthListen)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_HEALTH_LISTEN": ":9"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, ":9", cfg.healthListen)
}

func startNATSAt(t *testing.T, port int, store string) *natsserver.Server {
	t.Helper()
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: port, JetStream: true, StoreDir: store, NoLog: true, NoSigs: true})
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	return ns
}

func healthStatus(addr string) int {
	resp, err := http.Get("http://" + addr + "/healthz")
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

// The command's health endpoint answers 200 while it is connected to NATS and 503 while it is not,
// and the log says when the connection was lost and when it came back. A NATS server is killed and
// started again on the same port under a running command.
func TestTheHealthEndpointFollowsTheNATSConnection(t *testing.T) {
	store := t.TempDir()
	natsAddr := freeAddr(t)
	_, portText, err := net.SplitHostPort(natsAddr)
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)
	ns := startNATSAt(t, port, store)
	t.Cleanup(func() { ns.Shutdown() })

	healthAddr, tcpAddr := freeAddr(t), freeAddr(t)
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runContext(ctx, []string{
			"-nats", "nats://" + natsAddr, "-listen", tcpAddr, "-health-listen", healthAddr, "-log-level", "info",
		}, env(nil), io.Discard, logs)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err, "a clean shutdown")
		case <-time.After(10 * time.Second):
			t.Error("the command did not stop")
		}
	})

	require.Eventually(t, func() bool { return healthStatus(healthAddr) == http.StatusOK },
		15*time.Second, 100*time.Millisecond, "healthy while NATS is up")

	ns.Shutdown()
	ns.WaitForShutdown()
	require.Eventually(t, func() bool { return healthStatus(healthAddr) == http.StatusServiceUnavailable },
		15*time.Second, 100*time.Millisecond, "unhealthy once NATS is gone")
	// The client reports itself disconnected before it calls the handler that writes the line.
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "NATS connection lost") },
		5*time.Second, 20*time.Millisecond, "the log says the connection was lost")

	ns = startNATSAt(t, port, store)
	t.Cleanup(func() { ns.Shutdown() })
	require.Eventually(t, func() bool { return healthStatus(healthAddr) == http.StatusOK },
		30*time.Second, 100*time.Millisecond, "healthy again once NATS is back")
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "NATS connection restored") },
		5*time.Second, 20*time.Millisecond, "the log says the connection was restored")
}
