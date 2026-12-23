package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
)

// runReloaders runs every function in reloaders, in order, and logs the result of each. One that
// fails does not stop the others; each keeps whatever it served before. Reloads are serialised, so
// two signals in quick succession do not interleave.
func runReloaders(reloaders []func() error, logger *slog.Logger) {
	for _, reload := range reloaders {
		if err := reload(); err != nil {
			logger.Error("reload failed, the previous files stay in use", "error", err)
			continue
		}
		logger.Info("reloaded")
	}
}

// reloadOnSignal runs reloaders each time one of reloadSignals arrives, until ctx ends. It returns
// at once when there is nothing to reload or the platform has no such signal.
func reloadOnSignal(ctx context.Context, reloaders []func() error, logger *slog.Logger) {
	sigs := reloadSignals()
	if len(reloaders) == 0 || len(sigs) == 0 {
		return
	}
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, sigs...)
	go func() {
		defer signal.Stop(ch)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ch:
				logger.Info("reloading", "files", "TLS certificate, client CA, CRLs, password file, rules file")
				runReloaders(reloaders, logger)
			}
		}
	}()
}
