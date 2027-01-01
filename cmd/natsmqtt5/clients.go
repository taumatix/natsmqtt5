package main

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/adminapi"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/clients"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/clients/kvstore"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/credentials"
	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/kubeclients"
)

// dynamicClients is the client definitions that change while the broker runs.
type dynamicClients struct {
	registry *clients.Registry
	// kubernetes watches MQTTClient resources, nil without -clients-kubernetes.
	kubernetes *kubeclients.Source

	// adminListen is the admin API's address, "" for none; adminTLS is its
	// certificate and client CA, nil to serve plaintext.
	adminListen string
	adminTLS    *liveFiles
	tokenFile   string
	// mqttClientCA is -tls-client-ca, which the admin CA must stay apart from.
	mqttClientCA string

	bucket   string
	storage  jetstream.StorageType
	replicas int
}

// checkAdmin refuses an admin listener that would take a credential in the clear
// from the network, or none at all.
func checkAdmin(listen, tokenFile, cert, key, clientCA, mqttClientCA string) error {
	if listen == "" {
		if tokenFile != "" || cert != "" || key != "" || clientCA != "" {
			return errors.New("-admin-token-file, -admin-tls-cert, -admin-tls-key and -admin-client-ca need -admin-listen")
		}
		return nil
	}
	if (cert == "") != (key == "") {
		return errors.New("-admin-tls-cert and -admin-tls-key go together")
	}
	if clientCA != "" && cert == "" {
		return errors.New("-admin-client-ca needs -admin-tls-cert and -admin-tls-key")
	}
	if tokenFile == "" && clientCA == "" {
		return errors.New("-admin-listen needs -admin-token-file or -admin-client-ca")
	}
	if cert == "" && !loopback(listen) {
		return fmt.Errorf("-admin-listen %q serves plaintext beyond this host; set -admin-tls-cert and -admin-tls-key, or listen on 127.0.0.1", listen)
	}
	if tokenFile != "" {
		if _, err := adminapi.ReadToken(tokenFile); err != nil {
			return fmt.Errorf("-admin-token-file: %w", err)
		}
	}
	if clientCA != "" && mqttClientCA != "" {
		return distinctCAs(clientCA, mqttClientCA)
	}
	return nil
}

// distinctCAs refuses one CA for both roles, or an admin CA that signed an MQTT
// one: every MQTT client certificate would administer the broker.
func distinctCAs(admin, mqtt string) error {
	_, a, err := credentials.LoadClientCAs(admin)
	if err != nil {
		return fmt.Errorf("-admin-client-ca: %w", err)
	}
	_, m, err := credentials.LoadClientCAs(mqtt)
	if err != nil {
		return fmt.Errorf("-tls-client-ca: %w", err)
	}
	for _, cert := range a {
		if slices.ContainsFunc(m, func(other *x509.Certificate) bool {
			return cert.Equal(other) || other.CheckSignatureFrom(cert) == nil
		}) {
			return errors.New("-admin-client-ca and -tls-client-ca share a CA, so every MQTT client certificate would administer the broker; use a CA of its own")
		}
	}
	return nil
}

func loopback(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// reloadAdminTLS re-reads the admin listener's files, unless the CAs on disk no
// longer keep the two roles apart.
func (d *dynamicClients) reloadAdminTLS() error {
	if d.adminTLS.clientCAPath != "" && d.mqttClientCA != "" {
		if err := distinctCAs(d.adminTLS.clientCAPath, d.mqttClientCA); err != nil {
			return err
		}
	}
	return d.adminTLS.load()
}

// start loads the definitions, keeps them current and serves the admin API. It
// returns before the broker accepts connections, so that no client is judged
// against a half-loaded set.
func (d *dynamicClients) start(ctx context.Context, brk *broker.Broker, logger *slog.Logger) (stop func(), err error) {
	d.registry.OnChange(func(change clients.Change) { applyChange(ctx, brk, change, logger) })

	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		if err != nil {
			cancel()
		}
	}()

	if k := d.kubernetes; k != nil {
		k.Logger = logger
		k.Apply = func(defs []clients.Client) map[string]string {
			d.registry.Replace(clients.Kubernetes, defs)
			rejected := map[string]string{}
			for _, s := range d.registry.States() {
				if s.Source == clients.Kubernetes && s.Rejected != "" {
					rejected[s.Client.Name] = s.Rejected
				}
			}
			return rejected
		}
		if err := k.Run(ctx); err != nil {
			return nil, fmt.Errorf("-clients-kubernetes: %w", err)
		}
	}
	if d.adminListen == "" {
		return cancel, nil
	}

	js, err := jetstream.New(brk.NATS())
	if err != nil {
		return nil, err
	}
	openCtx, done := context.WithTimeout(ctx, 30*time.Second)
	defer done()
	store, err := kvstore.Open(openCtx, js, kvstore.Options{
		Bucket: d.bucket, Storage: d.storage, Replicas: d.replicas, Logger: logger,
	})
	if err != nil {
		return nil, fmt.Errorf("-admin-listen stores client definitions in JetStream: %w", err)
	}
	if err := store.Watch(ctx, func(defs []clients.Client) {
		d.registry.Replace(clients.API, defs)
		logRejected(d.registry, logger)
	}); err != nil {
		return nil, err
	}

	api := &adminapi.Handler{Store: store, Registry: d.registry, TokenFile: d.tokenFile, Logger: logger}
	stopAPI, err := d.serve(api.Routes(), logger)
	if err != nil {
		return nil, err
	}
	return func() {
		stopAPI()
		cancel()
	}, nil
}

func (d *dynamicClients) serve(handler http.Handler, logger *slog.Logger) (stop func(), err error) {
	ln, err := net.Listen("tcp", d.adminListen)
	if err != nil {
		return nil, fmt.Errorf("-admin-listen: %w", err)
	}
	srv := &http.Server{
		Handler: handler, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 60 * time.Second, IdleTimeout: 2 * time.Minute,
	}
	if d.adminTLS != nil {
		d.adminTLS.logger = logger
		srv.TLSConfig = d.adminTLS.listenerConfig()
	}
	// Read before serving starts, which writes to srv.
	secure := srv.TLSConfig != nil
	go func() {
		var err error
		if secure {
			err = srv.ServeTLS(ln, "", "")
		} else {
			err = srv.Serve(ln)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("the admin listener stopped", "error", err)
		}
	}()
	logger.Info("serving the admin API", "listen", ln.Addr().String(), "tls", secure)
	return func() { _ = srv.Close() }, nil
}

// applyChange takes from connected clients what the new definitions no longer
// give them. Their connections are closed by their auth.Revocation.
func applyChange(ctx context.Context, brk *broker.Broker, change clients.Change, logger *slog.Logger) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	revoke := func(names []string, endSessions bool) {
		for _, name := range names {
			if err := brk.RevokeIdentity(ctx, name, endSessions); err != nil {
				logger.Error("could not revoke a client", "name", name, "error", err)
			}
		}
	}
	revoke(change.Removed, true)
	revoke(change.Revoked, false)
	if change.Permissions || len(change.Removed)+len(change.Revoked) > 0 {
		if err := brk.ReauthorizeAll(ctx); err != nil {
			logger.Error("could not apply the new permissions to every session", "error", err)
		}
	}
	logger.Info("client definitions changed", "removed", change.Removed, "revoked", change.Revoked, "permissions", change.Permissions)
}

func logRejected(r *clients.Registry, logger *slog.Logger) {
	for _, s := range r.States() {
		if s.Rejected != "" {
			logger.Warn("a client definition is not in force", "name", s.Client.Name, "source", s.Source.String(), "reason", s.Rejected)
		}
	}
}
