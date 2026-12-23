//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// SIGHUP re-reads the rules file: a real signal to the running command, then the effect seen from
// connected and new clients. A connection stays up while the subscription it lost is removed, a
// file that does not parse changes nothing, and a later good file applies.
func TestSIGHUPReloadsTheRulesAndNarrowsLiveSessions(t *testing.T) {
	ns := startNATS(t)
	dir := t.TempDir()
	cert, key, pool := selfSigned(t, dir)
	passwords := filepath.Join(dir, "passwords")
	require.NoError(t, os.WriteFile(passwords, []byte(passwordLine(t, "bob", "s3cret")+passwordLine(t, "carol", "s3cret")), 0o600))
	rulesPath := filepath.Join(dir, "rules")
	writeRules := func(s string) { require.NoError(t, os.WriteFile(rulesPath, []byte(s), 0o600)) }
	writeRules("identity bob\n  readwrite chat/#\nidentity carol\n  publish chat/#\n")

	tcp, _, logs := startCommand(t, ns, cert, key, "-auth-password-file", passwords, "-auth-rules-file", rulesPath)
	connect := func(id, user string) *rawMQ {
		m := dialMQ(t, tcp, pool, nil)
		require.Equal(t, byte(0), m.connect(connectBytes(id, user, "s3cret", "")))
		return m
	}
	bob, carol := connect("bob-1", "bob"), connect("carol-1", "carol")
	require.Equal(t, byte(subGranted1), bob.subscribe("chat/#", 1))
	require.Contains(t, []byte{pubOK, pubNoSubs}, carol.publish("chat/one", 1))
	first, body := bob.read()
	require.Equal(t, byte(0x30), first&0xf0)
	require.Contains(t, string(body), "chat/one")

	// Bob may now publish but not subscribe, and carol loses publishing.
	writeRules("identity bob\n  publish chat/#\n")
	hup(t, logs, func() int { return 1 })
	waitLog(t, logs, "msg=reloaded", 2) // the TLS and password files, then the rules: each pass logs once

	assert.Equal(t, byte(denied), carol.publish("chat/two", 2), "a live connection is held to the new rules")
	bob.send([]byte{0xC0, 0x00})
	first, _ = bob.read()
	assert.Equal(t, byte(0xD0), first, "bob's subscription was removed and his connection was not")
	assert.Equal(t, byte(denied), bob.subscribe("chat/#", 2))
	assert.Equal(t, byte(denied), connect("carol-2", "carol").publish("chat/three", 1), "and so is a new one")

	// A file that does not parse: the rules in force stay.
	writeRules("identity bob\n  nonsense\n")
	hup(t, logs, func() int { return 2 })
	waitLog(t, logs, "reload failed", 1)
	assert.Contains(t, logs.String(), "-auth-rules-file")
	assert.Contains(t, []byte{pubOK, pubNoSubs}, bob.publish("chat/four", 3))

	// A later good file applies.
	writeRules("identity bob\n  readwrite chat/#\n")
	hup(t, logs, func() int { return 3 })
	waitLog(t, logs, "msg=reloaded", 5)
	assert.Equal(t, byte(subGranted1), bob.subscribe("chat/#", 4))
}
