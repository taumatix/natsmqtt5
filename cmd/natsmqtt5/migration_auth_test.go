package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/nats-io/jwt/v2"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nkeys"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

var byNATS = append([]string{"-auth-nats"}, served...)

func once(o *mqtt.ClientOptions) { o.SetAutoReconnect(false) }

// moved takes a deployment through the one-step move with the server's authentication
// untouched, the broker logging in to NATS as args say.
func moved(t *testing.T, old oldDeployment, dns *dnsName, args ...string) (addr string, logs *syncBuffer) {
	t.Helper()
	ns := old.disableMQTT(t)
	importState(t, ns.ClientURL(), args...)
	addr, logs = startNew(t, ns.ClientURL(), append(args, byNATS...)...)
	moveDNS(dns, addr)
	return addr, logs
}

// nats-server's users, with their permissions, deny entries included: the configuration
// changes only to let a restricted user ask what it may do.
func TestMigrationNATSUsersUnchanged(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("s3cret"), bcrypt.MinCost)
	require.NoError(t, err)
	old := startOld(t, func(o *natsserver.Options) {
		o.Users = []*natsserver.User{
			{Username: "broker", Password: "broker-pass"},
			{Username: "sensor", Password: string(hash), Permissions: &natsserver.Permissions{
				Publish:   &natsserver.SubjectPermission{Allow: []string{"plant.>", "$SYS.REQ.USER.INFO"}, Deny: []string{"plant.locked"}},
				Subscribe: &natsserver.SubjectPermission{Allow: []string{"plant.>", "_INBOX.>"}, Deny: []string{"plant.secret"}},
			}},
		}
	})
	dns := newDNSName(t, old.mqtt)
	url := "tcp://" + dns.addr()
	dev := newDevice(t, url, "line-7", login("sensor", "s3cret"), keepSession).mustDial()
	require.Equal(t, byte(1), dev.sub("plant/+", 1))
	require.Equal(t, byte(0x80), dev.sub("plant/#", 1), "nats-server wants the parent, plant, allowed too")
	addr, logs := moved(t, old, dns, "-nats-user", "broker", "-nats-password", "broker-pass")
	dev.waitReconnect(2)

	dev.pub("plant/temp", 1, false, "allowed")
	require.NotNil(t, dev.find("allowed", 5*time.Second), "log:\n%s", logs)
	dev.pub("plant/locked", 1, false, "denied-publish")
	assert.Equal(t, byte(0x80), dev.sub("plant/#", 1), "refused as nats-server refuses it")
	assert.Equal(t, byte(0x80), dev.sub("office/#", 1), "outside the allow list")
	assert.Equal(t, byte(0x80), dev.sub("plant/secret", 1), "denied outright")
	other := newDevice(t, "tcp://"+addr, "admin", login("broker", "broker-pass")).mustDial()
	other.pub("plant/secret", 1, false, "inside-the-wildcard")
	other.pub("plant/temp", 1, false, "after")
	dev.expect("after")
	settle()
	assert.Zero(t, dev.count("inside-the-wildcard"), "a deny inside a granted wildcard still applies")
	assert.Zero(t, dev.count("denied-publish"))

	assert.Error(t, newDevice(t, url, "line-8", login("sensor", "wrong"), once).dial())
	assert.Error(t, newDevice(t, url, "line-9", once).dial(), "no credentials")
}

// A user removed from the server's configuration loses its MQTT connection, as it does on
// nats-server's own listener.
func TestMigrationNATSAuthRevoked(t *testing.T) {
	var opts *natsserver.Options
	old := startOld(t, func(o *natsserver.Options) {
		o.Users = []*natsserver.User{{Username: "broker", Password: "b"}, {Username: "gone", Password: "g"}}
		opts = o
	})
	addr, _ := startNew(t, old.ns.ClientURL(), append([]string{"-nats-user", "broker", "-nats-password", "b"}, byNATS...)...)
	dev := newDevice(t, "tcp://"+addr, "revoked", login("gone", "g"), once).mustDial()

	next := opts.Clone()
	next.Users = next.Users[:1]
	require.NoError(t, old.ns.ReloadOptions(next))
	require.Eventually(t, func() bool { return !dev.IsConnectionOpen() }, 15*time.Second, 50*time.Millisecond)
}

// One token for every client. The broker's own is in its NATS URL here, and a client that
// sends nothing must not be given it.
func TestMigrationNATSToken(t *testing.T) {
	old := startOld(t, func(o *natsserver.Options) { o.Authorization = "the-shared-token" })
	dns := newDNSName(t, old.mqtt)
	url := "tcp://" + dns.addr()
	dev := newDevice(t, url, "t1", login("anything", "the-shared-token"), keepSession).mustDial()
	dev.sub("t/#", 1)

	ns := old.disableMQTT(t)
	withToken := strings.Replace(ns.ClientURL(), "://", "://the-shared-token@", 1)
	importState(t, withToken)
	addr, logs := startNew(t, withToken, byNATS...)
	moveDNS(dns, addr)
	dev.waitReconnect(2)
	dev.pub("t/x", 1, false, "with-the-token")
	require.NotNil(t, dev.find("with-the-token", 5*time.Second), "log:\n%s", logs)

	assert.Error(t, newDevice(t, url, "t2", once).dial(), "no credentials")
	assert.Error(t, newDevice(t, url, "t3", login("anything", "guess"), once).dial())
}

// A server in operator mode: each client's password is a bearer JWT.
func TestMigrationNATSJWT(t *testing.T) {
	operator, _ := nkeys.CreateOperator()
	account, _ := nkeys.CreateAccount()
	system, _ := nkeys.CreateAccount()
	opub, _ := operator.PublicKey()
	apub, _ := account.PublicKey()
	spub, _ := system.PublicKey()
	resolver := &natsserver.MemAccResolver{}
	for key, limits := range map[string]bool{apub: true, spub: false} {
		claims := jwt.NewAccountClaims(key)
		if limits {
			claims.Limits.JetStreamLimits = jwt.JetStreamLimits{MemoryStorage: -1, DiskStorage: -1, Streams: -1, Consumer: -1}
		}
		token, err := claims.Encode(operator)
		require.NoError(t, err)
		require.NoError(t, resolver.Store(key, token))
	}
	issue := func(name string, bearer bool, allow ...string) (token string, seed []byte) {
		user, err := nkeys.CreateUser()
		require.NoError(t, err)
		upub, _ := user.PublicKey()
		claims := jwt.NewUserClaims(upub)
		claims.Name, claims.BearerToken = name, bearer
		claims.Pub.Allow.Add(allow...)
		token, err = claims.Encode(account)
		require.NoError(t, err)
		seed, _ = user.Seed()
		return token, seed
	}
	deviceJWT, _ := issue("device", true)
	brokerJWT, brokerSeed := issue("broker", false)
	creds, err := jwt.FormatUserConfig(brokerJWT, brokerSeed)
	require.NoError(t, err)
	credsFile := filepath.Join(t.TempDir(), "broker.creds")
	require.NoError(t, os.WriteFile(credsFile, creds, 0o600))

	old := startOld(t, func(o *natsserver.Options) {
		trusted := jwt.NewOperatorClaims(opub)
		o.TrustedOperators = []*jwt.OperatorClaims{trusted}
		o.AccountResolver = resolver
		o.SystemAccount = spub
		o.JetStream = true
	})
	dns := newDNSName(t, old.mqtt)
	url := "tcp://" + dns.addr()
	dev := newDevice(t, url, "jwt-device", login("ignored", deviceJWT), keepSession).mustDial()
	dev.sub("j/#", 1)
	_, logs := moved(t, old, dns, "-creds", credsFile)
	dev.waitReconnect(2)
	dev.pub("j/x", 1, false, "with-a-jwt")
	require.NotNil(t, dev.find("with-a-jwt", 5*time.Second), "log:\n%s", logs)

	forged, _ := issue("forged", true)
	bad := forged[:len(forged)-6] + "AAAAAA"
	assert.Error(t, newDevice(t, url, "forger", login("x", bad), once).dial())
}
