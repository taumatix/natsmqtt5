package main

import (
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A broker is in one account. A user of another account is refused, never let into this one,
// and no_auth_user lets a client without credentials in, as on nats-server.
func TestNATSAuthAccountsAndNoAuthUser(t *testing.T) {
	ours, theirs := natsserver.NewAccount("ours"), natsserver.NewAccount("theirs")
	ns, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
		Accounts: []*natsserver.Account{ours, theirs},
		Users: []*natsserver.User{
			{Username: "broker", Password: "b", Account: ours},
			{Username: "stranger", Password: "s", Account: theirs},
			{Username: "guest", Password: "g", Account: ours},
		},
		NoAuthUser: "guest",
	})
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)
	account, err := ns.LookupAccount("ours")
	require.NoError(t, err)
	require.NoError(t, account.EnableJetStream(nil, nil))

	addr, logs := startNew(t, ns.ClientURL(), append([]string{"-nats-user", "broker", "-nats-password", "b"}, byNATS...)...)
	newDevice(t, "tcp://"+addr, "own", login("guest", "g")).mustDial()
	newDevice(t, "tcp://"+addr, "nameless").mustDial()
	// A wrong password shaped like a JWT, on a server that does not read JWTs: it must not
	// count as no credentials and fall to no_auth_user.
	assert.Error(t, newDevice(t, "tcp://"+addr, "shaped", login("guest", "eyJub3Q.a.jwt"), once).dial())
	assert.Error(t, newDevice(t, "tcp://"+addr, "other", login("stranger", "s"), once).dial(),
		"another account's user is refused; log:\n%s", logs)
}
