//go:build windows

package main

import "os"

// reloadSignals is empty: Windows has no SIGHUP, so the files are read at start-up only.
func reloadSignals() []os.Signal { return nil }
