// Command natsmqtt5 runs an MQTT v5 broker against an existing NATS server.
//
//	natsmqtt5 -nats nats://localhost:4222 -listen :1883
//
// Every flag has an environment variable twin, named by upper-casing it and
// replacing '-' with '_' behind a NATSMQTT5_ prefix, so the container image is
// configurable without a command line:
//
//	NATSMQTT5_NATS=nats://nats:4222 natsmqtt5
//
// It is a thin wrapper over the natsmqtt5 package; anything it can do, an
// application embedding the package can do too.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
)

//go:generate go run github.com/taumatix/taumatix.github.io/sitegen@v0.1.0 -dir ../../site

// version is stamped at build time with -ldflags "-X main.version=v1.2.3",
// which is how the container image knows which release it is. Left empty for
// every other build, where binaryVersion falls back to what Go recorded.
var version = ""

// binaryVersion is what -version reports. A `go install ...@v0.2.0` build
// carries no ldflags but does record the module version, so reporting "dev"
// for it would be a lie the user cannot check.
func binaryVersion() string {
	if version != "" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "dev"
}

// importFromNATSServer is -import-nats-mqtt. Anything it leaves behind is logged, one line each.
func importFromNATSServer(ctx context.Context, brk *broker.Broker, logger *slog.Logger) error {
	res, err := brk.ImportNATSMQTT(ctx)
	for _, s := range res.Skipped {
		logger.Warn("not imported", "what", s)
	}
	logger.Info("imported from nats-server's MQTT support", "retained", res.Retained,
		"sessions", res.Sessions, "queued_messages", res.Queued, "skipped", len(res.Skipped))
	return err
}

func main() {
	err := run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	switch {
	case err == nil:
		return
	case errors.Is(err, flag.ErrHelp):
		os.Exit(0)
	default:
		fmt.Fprintln(os.Stderr, "natsmqtt5:", err)
		os.Exit(1)
	}
}

func run(args []string, getenv func(string) string, stdout, stderr io.Writer) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runContext(ctx, args, getenv, stdout, stderr)
}

// runContext is run until ctx is cancelled, which a test does in place of a signal.
func runContext(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) error {
	cfg, err := parseConfig(args, getenv, stderr)
	if err != nil {
		return err
	}
	if cfg.showVersion {
		fmt.Fprintln(stdout, "natsmqtt5", binaryVersion())
		return nil
	}

	cfg.broker.Logger = slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: cfg.level}))

	if cfg.live != nil {
		cfg.live.logger = cfg.broker.Logger
		if cfg.tls != nil {
			cfg.live.policy.warn(cfg.broker.Logger)
		}
	}
	startCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	if cfg.authNATS != nil {
		if err := useNATSAuth(startCtx, cfg); err != nil {
			cancel()
			return err
		}
	}
	brk, err := broker.NewWithContext(startCtx, cfg.broker)
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		if err := brk.Close(); err != nil {
			cfg.broker.Logger.Warn("closing the broker", "error", err)
		}
	}()

	if cfg.importNATS {
		return importFromNATSServer(ctx, brk, cfg.broker.Logger)
	}

	// After the password file reload, so the identifier check sees the users now in force; the
	// broker exists only now, which is why this one is not appended in parseConfig.
	if cfg.authRules != nil {
		cfg.reloaders = append(cfg.reloaders, func() error { return cfg.reloadAuthRules(ctx, brk) })
	}
	if cfg.dynamic != nil {
		stopClients, err := cfg.dynamic.start(ctx, brk, cfg.broker.Logger)
		if err != nil {
			return err
		}
		defer stopClients()
		// After the files are re-read: a definition may now clash with a user of theirs.
		cfg.reloaders = append(cfg.reloaders, func() error { cfg.dynamic.registry.Recompute(); return nil })
	}
	reloadOnSignal(ctx, cfg.reloaders, cfg.broker.Logger)
	cfg.broker.Logger.Info("starting", "version", binaryVersion(), "listen", cfg.broker.Listen, "nats", cfg.broker.NATSURL)
	if cfg.healthListen != "" {
		stopHealth, err := serveHealth(brk, cfg.healthListen, cfg.broker.Logger)
		if err != nil {
			return err
		}
		defer stopHealth()
	}
	if cfg.wsListen != "" {
		stopWS, err := serveWebSocket(brk, cfg, cfg.broker.Logger)
		if err != nil {
			return err
		}
		defer stopWS()
	}
	if err := brk.Serve(ctx); err != nil {
		return err
	}
	cfg.broker.Logger.Info("shut down cleanly")
	return nil
}
