package main

import (
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
)

// serveHealth answers GET /healthz on addr: 200 while the broker is connected to NATS, 503 while
// it is not. A TCP check on the MQTT port passes through an outage, because the broker keeps
// accepting connections it cannot serve.
func serveHealth(brk *broker.Broker, addr string, logger *slog.Logger) (stop func(), err error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if brk.NATSConnected() {
			_, _ = w.Write([]byte("ok\n"))
			return
		}
		http.Error(w, "NATS disconnected", http.StatusServiceUnavailable)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("the health listener stopped", "error", err)
		}
	}()
	logger.Info("serving health", "listen", ln.Addr().String(), "path", "/healthz")
	return func() { _ = srv.Close() }, nil
}
