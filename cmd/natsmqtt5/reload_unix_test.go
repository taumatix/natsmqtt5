//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

// hup sends this process a real SIGHUP, which the command's signal handler receives, and waits
// for the log to show the pass that followed it.
func hup(t *testing.T, logs *syncBuffer, wantLines func() int) {
	t.Helper()
	require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGHUP))
	waitLog(t, logs, "reloading", wantLines())
}

func passwordLine(t *testing.T, user, pass string) string {
	t.Helper()
	h, err := bcrypt.GenerateFromPassword([]byte(pass), bcrypt.MinCost)
	require.NoError(t, err)
	return user + ":" + string(h) + "\n"
}

// SIGHUP re-reads the server certificate, the client CA and the password file for both listeners.
// A client that is connected stays connected through the swap, a new connection sees the new
// material, and a replacement that does not parse changes nothing, including the files beside it that
// were fine.
func TestSIGHUPReloadsTheTLSFilesWithoutDroppingClients(t *testing.T) {
	ns := startNATS(t)
	dir := t.TempDir()
	cert1Dir, cert2Dir := filepath.Join(dir, "1"), filepath.Join(dir, "2")
	require.NoError(t, os.Mkdir(cert1Dir, 0o700))
	require.NoError(t, os.Mkdir(cert2Dir, 0o700))
	cert1, key1, pool1 := selfSigned(t, cert1Dir)
	cert2, key2, pool2 := selfSigned(t, cert2Dir)
	der1, der2 := pemDER(t, cert1), pemDER(t, cert2)
	require.NotEqual(t, der1, der2)

	oldCA := newTestCA(t, dir, "old-clients")
	newCA := newTestCA(t, dir, "new-clients")
	passwords := filepath.Join(dir, "passwords")
	require.NoError(t, os.WriteFile(passwords, []byte(passwordLine(t, "bob", "s3cret")), 0o600))

	// The files the command reads: copies of generation 1.
	liveCert, liveKey, liveCA := filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"), filepath.Join(dir, "clients.pem")
	copyFile := func(from, to string) {
		raw, err := os.ReadFile(from)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(to, raw, 0o600))
	}
	copyFile(cert1, liveCert)
	copyFile(key1, liveKey)
	copyFile(oldCA.path, liveCA)

	tcp, ws, logs := startCommand(t, ns, liveCert, liveKey, "-tls-client-ca", liveCA, "-auth-password-file", passwords)
	require.Equal(t, der1, serverLeaf(t, tcp))
	require.Equal(t, der1, serverLeaf(t, ws))

	alice := oldCA.clientCert(t, "alice")
	bobConn := openMQTT(t, tcp, pool1, nil, connectWith("bob-live", "bob", "s3cret"))
	aliceConn := openMQTT(t, tcp, pool1, &alice, connectWith("alice-live", "", ""))
	require.True(t, pingWorks(bobConn))

	// Generation 2 everywhere: another certificate and key, another client CA, another user.
	copyFile(cert2, liveCert)
	copyFile(key2, liveKey)
	copyFile(newCA.path, liveCA)
	require.NoError(t, os.WriteFile(passwords, []byte(passwordLine(t, "carol", "pw")), 0o600))
	hup(t, logs, func() int { return 1 })
	waitLog(t, logs, "msg=reloaded", 1)

	assert.Equal(t, der2, serverLeaf(t, tcp), "a new connection on -listen gets the new certificate")
	assert.Equal(t, der2, serverLeaf(t, ws), "and on -ws-listen")
	code, err := connackCode(t, tcp, pool2, nil, connectWith("carol-1", "carol", "pw"))
	require.NoError(t, err)
	assert.Equal(t, byte(0x00), code, "a user added to the password file can connect")
	code, err = connackCode(t, tcp, pool2, nil, connectWith("bob-2", "bob", "s3cret"))
	require.NoError(t, err)
	assert.Equal(t, byte(0x86), code, "a removed user cannot connect again")
	_, err = connackCode(t, tcp, pool2, &alice, connectWith("alice-2", "", ""))
	assert.Error(t, err, "a certificate from the CA that was removed is refused")
	newAlice := newCA.clientCert(t, "alice")
	code, err = connackCode(t, tcp, pool2, &newAlice, connectWith("alice-3", "", ""))
	require.NoError(t, err)
	assert.Equal(t, byte(0x00), code, "a certificate from the new CA is accepted")

	assert.True(t, pingWorks(bobConn), "bob was removed, his open connection is not touched")
	assert.True(t, pingWorks(aliceConn), "nor is the one authenticated by the old CA")

	// A bad certificate file beside a good password file: nothing is applied.
	require.NoError(t, os.WriteFile(passwords, []byte(passwordLine(t, "dave", "pw")), 0o600))
	require.NoError(t, os.WriteFile(liveCert, []byte("not a certificate"), 0o600))
	hup(t, logs, func() int { return 2 })
	waitLog(t, logs, "reload failed", 1)
	assert.Equal(t, der2, serverLeaf(t, tcp), "the old certificate keeps serving")
	assert.Equal(t, der2, serverLeaf(t, ws))
	code, err = connackCode(t, tcp, pool2, nil, connectWith("dave-1", "dave", "pw"))
	require.NoError(t, err)
	assert.Equal(t, byte(0x86), code, "the password file is not applied when the certificate failed to load")
	code, err = connackCode(t, tcp, pool2, nil, connectWith("carol-2", "carol", "pw"))
	require.NoError(t, err)
	assert.Equal(t, byte(0x00), code)

	// A certificate that does not match its key.
	copyFile(cert1, liveCert)
	hup(t, logs, func() int { return 3 })
	waitLog(t, logs, "reload failed", 2)
	assert.Equal(t, der2, serverLeaf(t, tcp))
	assert.Contains(t, logs.String(), "-tls-cert/-tls-key")

	// The matching pair, and the password file, apply on the next signal.
	copyFile(key1, liveKey)
	hup(t, logs, func() int { return 4 })
	waitLog(t, logs, "msg=reloaded", 2)
	assert.Equal(t, der1, serverLeaf(t, tcp))
	code, err = connackCode(t, tcp, pool1, nil, connectWith("dave-2", "dave", "pw"))
	require.NoError(t, err)
	assert.Equal(t, byte(0x00), code)
	assert.True(t, pingWorks(bobConn), "still connected after four reloads")
	assert.NotContains(t, logs.String(), "level=ERROR msg=\"the broker")
	_ = time.Second
}

// A CRL that is replaced and signalled applies to the next handshake only: the connection that was
// open when the certificate got revoked is not re-checked.
func TestSIGHUPReloadsTheCRL(t *testing.T) {
	ns := startNATS(t)
	dir := t.TempDir()
	cert, key, pool := selfSigned(t, dir)
	ca := newRevCA(t, dir, "clients")
	stranger := newRevCA(t, dir, "stranger")
	alice, mallory := ca.issue(t, "alice", 10), ca.issue(t, "mallory", 11)

	crlPath := filepath.Join(dir, "clients.crl")
	now := time.Now()
	require.NoError(t, os.WriteFile(crlPath, ca.crl(t, 1, now.Add(-time.Minute), now.Add(time.Hour), 11), 0o600))
	tcp, _, logs := startCommand(t, ns, cert, key, "-tls-client-ca", ca.path, "-tls-client-crl", crlPath)

	aliceConn := openMQTT(t, tcp, pool, &alice, connectWith("alice-1", "", ""))
	_, err := connackCode(t, tcp, pool, &mallory, connectWith("mallory-1", "", ""))
	require.Error(t, err, "the revoked certificate is refused from the start")

	// alice is revoked, mallory is not any longer.
	require.NoError(t, os.WriteFile(crlPath, ca.crl(t, 2, now.Add(-time.Minute), now.Add(time.Hour), 10), 0o600))
	hup(t, logs, func() int { return 1 })
	waitLog(t, logs, "msg=reloaded", 1)
	_, err = connackCode(t, tcp, pool, &alice, connectWith("alice-2", "", ""))
	assert.Error(t, err, "a certificate revoked by the new CRL is refused")
	code, err := connackCode(t, tcp, pool, &mallory, connectWith("mallory-2", "", ""))
	require.NoError(t, err)
	assert.Equal(t, byte(0), code)
	assert.True(t, pingWorks(aliceConn), "an open connection is not checked again")

	// A CRL the CA did not sign, and a file that is not a CRL, leave the list as it is.
	require.NoError(t, os.WriteFile(crlPath, stranger.crl(t, 3, now.Add(-time.Minute), now.Add(time.Hour)), 0o600))
	hup(t, logs, func() int { return 2 })
	waitLog(t, logs, "reload failed", 1)
	require.NoError(t, os.WriteFile(crlPath, []byte("garbage"), 0o600))
	hup(t, logs, func() int { return 3 })
	waitLog(t, logs, "reload failed", 2)
	_, err = connackCode(t, tcp, pool, &alice, connectWith("alice-3", "", ""))
	assert.Error(t, err, "alice is still revoked")
}
