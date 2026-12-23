//go:build !windows

package main

import (
	"os"
	"syscall"
)

// reloadSignals are the signals that re-read the TLS and password files.
func reloadSignals() []os.Signal { return []os.Signal{syscall.SIGHUP} }
