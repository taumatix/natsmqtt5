package main

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go"

	"github.com/taumatix/natsmqtt5/internal/domains/auth/natsauth"
)

// natsAuthConfig is what -auth-nats needs: the options of the broker's own NATS
// connection, and those of the connections made with a client's credentials.
type natsAuthConfig struct {
	brokerOpts, clientOpts []nats.Option
}

// useNATSAuth sets the broker up to have nats-server authenticate MQTT clients. It
// first asks which account the broker is in, as only that account's users may
// use it.
func useNATSAuth(ctx context.Context, cfg *config) error {
	nc, err := nats.Connect(cfg.broker.NATSURL, cfg.authNATS.brokerOpts...)
	if err != nil {
		return fmt.Errorf("-auth-nats: connecting to NATS: %w", err)
	}
	defer nc.Close()
	account, err := natsauth.Account(ctx, nc)
	if err != nil {
		return fmt.Errorf("-auth-nats: finding the broker's account: %w", err)
	}
	names := natsauth.Naming{
		Escape: cfg.broker.EscapeNATSWildcards,
		Bare:   cfg.broker.NoSubjectPrefix || cfg.broker.SubjectPrefix == "",
		Allow:  cfg.broker.AllowDollarTopics,
	}
	a := natsauth.New(cfg.broker.NATSURL, cfg.authNATS.clientOpts, account, names, cfg.broker.Logger)
	cfg.broker.Authenticator, cfg.broker.Authorizer = a, a
	return nil
}
