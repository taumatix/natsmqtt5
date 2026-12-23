package main

import (
	"context"
	"fmt"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
)

// reloadAuthRules reads -auth-rules-file again and, when it parses, applies it to the sessions
// that are connected: a subscription or Will the new rules no longer grant is removed, without
// dropping the connection. A file that does not parse changes nothing. It does nothing when the
// command was started without -auth-rules-file.
//
// It is the entry point for a reload signal. Client Identifier rules apply to the next CONNECT;
// a client already connected keeps the identifier it has.
func (c *config) reloadAuthRules(ctx context.Context, brk *broker.Broker) error {
	if c.authRules == nil {
		return nil
	}
	if err := c.authRules.Reload(); err != nil {
		return fmt.Errorf("reloading -auth-rules-file (the rules in force are unchanged): %w", err)
	}
	if err := brk.ReauthorizeAll(ctx); err != nil {
		return fmt.Errorf("applying reloaded rules to connected clients: %w", err)
	}
	return nil
}
