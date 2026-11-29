package broker

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"github.com/taumatix/natsmqtt5/internal/domains/sessionstore"
)

// engineStore is a session store, configured as a broker configures it, against a
// new embedded NATS server.
func engineStore(t *testing.T) *sessionstore.Store {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true,
		StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
	})
	require.NoError(t, err)
	go srv.Start()
	require.True(t, srv.ReadyForConnections(10*time.Second))
	t.Cleanup(srv.Shutdown)
	return engineStoreOn(t, srv.ClientURL())
}

// engineStoreOn is engineStore against a NATS server that already exists.
func engineStoreOn(t *testing.T, natsURL string) *sessionstore.Store {
	t.Helper()

	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	require.NoError(t, err)

	r, err := Options{PersistentSessions: true}.resolve()
	require.NoError(t, err)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	s, err := sessionstore.Open(context.Background(), js, nc, r.sessionConfig(), logger, func(string, uint64) {})
	require.NoError(t, err)
	t.Cleanup(s.Close)
	return s
}
