package main

import (
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
)

// env builds a getenv function over a map, so a test never touches the real
// environment and cases can run in parallel.
func env(pairs map[string]string) func(string) string {
	return func(name string) string { return pairs[name] }
}

func TestParseConfigDefaults(t *testing.T) {
	cfg, err := parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)

	assert.Equal(t, "nats://127.0.0.1:4222", cfg.broker.NATSURL)
	assert.Equal(t, broker.DefaultListen, cfg.broker.Listen)
	assert.Equal(t, broker.DefaultSubjectPrefix, cfg.broker.SubjectPrefix)
	assert.False(t, cfg.broker.DisableRetained)
	assert.False(t, cfg.broker.PersistentSessions, "session persistence is opt-in")
	assert.False(t, cfg.broker.OfflineQueue, "the queue is left to its default, which a broken stream only warns about")
	assert.False(t, cfg.broker.DisableOfflineQueue, "the offline queue is on by default")
	require.NotNil(t, cfg.broker.MaximumQoS)
	assert.Equal(t, uint8(2), *cfg.broker.MaximumQoS)
}

// The container image is configured through the environment, so every flag has
// to be reachable that way — including the bool and int ones.
func TestParseConfigFromEnvironment(t *testing.T) {
	cfg, err := parseConfig(nil, env(map[string]string{
		"NATSMQTT5_NATS":                  "nats://nats:4222",
		"NATSMQTT5_LISTEN":                "0.0.0.0:8883",
		"NATSMQTT5_SUBJECT_PREFIX":        "mqtt5",
		"NATSMQTT5_STREAM_PREFIX":         "MQTT5",
		"NATSMQTT5_NO_RETAINED":           "true",
		"NATSMQTT5_PERSISTENT_SESSIONS":   "true",
		"NATSMQTT5_OFFLINE_QUEUE":         "true",
		"NATSMQTT5_OFFLINE_QUEUE_MAX_AGE": "2h",
		"NATSMQTT5_MAX_QOS":               "1",
		"NATSMQTT5_SERVER_KEEP_ALIVE":     "60",
		"NATSMQTT5_LOG_LEVEL":             "debug",
	}), io.Discard)
	require.NoError(t, err)

	assert.Equal(t, "nats://nats:4222", cfg.broker.NATSURL)
	assert.Equal(t, "0.0.0.0:8883", cfg.broker.Listen)
	assert.Equal(t, "mqtt5", cfg.broker.SubjectPrefix)
	assert.Equal(t, "MQTT5", cfg.broker.StreamPrefix)
	assert.True(t, cfg.broker.DisableRetained)
	assert.True(t, cfg.broker.PersistentSessions)
	assert.True(t, cfg.broker.OfflineQueue)
	assert.Equal(t, 2*time.Hour, cfg.broker.OfflineQueueMaxAge)
	require.NotNil(t, cfg.broker.MaximumQoS)
	assert.Equal(t, uint8(1), *cfg.broker.MaximumQoS)
	assert.Equal(t, uint16(60), cfg.broker.ServerKeepAlive)
	assert.Equal(t, "DEBUG", cfg.level.String())
}

// Overriding one setting on the command line of an otherwise env-configured
// container must work, so the flag has to win.
func TestFlagBeatsEnvironment(t *testing.T) {
	cfg, err := parseConfig(
		[]string{"-listen", ":1884"},
		env(map[string]string{"NATSMQTT5_LISTEN": ":9999", "NATSMQTT5_NATS": "nats://nats:4222"}),
		io.Discard,
	)
	require.NoError(t, err)

	assert.Equal(t, ":1884", cfg.broker.Listen)
	assert.Equal(t, "nats://nats:4222", cfg.broker.NATSURL, "an unrelated variable still applies")
}

func TestTheOfflineQueueCanBeTurnedOff(t *testing.T) {
	cfg, err := parseConfig([]string{"-no-offline-queue"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.DisableOfflineQueue)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_NO_OFFLINE_QUEUE": "true"}), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.DisableOfflineQueue)
}

// A variable an orchestrator interpolated from a missing value arrives empty;
// that must not blank out the default and leave the broker with no NATS URL.
func TestEmptyEnvironmentVariableIsIgnored(t *testing.T) {
	cfg, err := parseConfig(nil, env(map[string]string{"NATSMQTT5_NATS": ""}), io.Discard)
	require.NoError(t, err)

	assert.Equal(t, "nats://127.0.0.1:4222", cfg.broker.NATSURL)
}

func TestParseConfigRejectsBadValues(t *testing.T) {
	cases := map[string]struct {
		args []string
		env  map[string]string
	}{
		"max QoS above 2":        {args: []string{"-max-qos", "3"}},
		"negative keep alive":    {args: []string{"-server-keep-alive", "-1"}},
		"keep alive above 65535": {args: []string{"-server-keep-alive", "70000"}},
		"unknown log level":      {args: []string{"-log-level", "chatty"}},
		"stray argument":         {args: []string{"serve"}},
		"unparseable env int":    {env: map[string]string{"NATSMQTT5_MAX_QOS": "loud"}},
		"unparseable env bool":   {env: map[string]string{"NATSMQTT5_NO_RETAINED": "perhaps"}},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := parseConfig(tc.args, env(tc.env), io.Discard)
			assert.Error(t, err)
		})
	}
}

func TestEnvName(t *testing.T) {
	assert.Equal(t, "NATSMQTT5_NATS", envName("nats"))
	assert.Equal(t, "NATSMQTT5_NATS_PASSWORD", envName("nats-password"))
	assert.Equal(t, "NATSMQTT5_SERVER_KEEP_ALIVE", envName("server-keep-alive"))
}

func TestVersionFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-version"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.showVersion)
}

// The container image stamps the version with ldflags. Every other build has
// to get it from what Go recorded, or `go install ...@v0.1.1` would report
// "dev" for a binary that is demonstrably a release.
func TestBinaryVersion(t *testing.T) {
	t.Run("a stamped build reports the stamp", func(t *testing.T) {
		stamped := version
		t.Cleanup(func() { version = stamped })

		version = "v9.9.9"
		assert.Equal(t, "v9.9.9", binaryVersion())
	})

	t.Run("an unstamped build reports what Go recorded", func(t *testing.T) {
		stamped := version
		t.Cleanup(func() { version = stamped })

		version = ""
		// Under `go test` the recorded main module version is the one for this
		// module, so the only safe claim is that it says something, and never
		// the empty string a bare fmt.Println would produce.
		assert.NotEmpty(t, binaryVersion())
	})
}

func TestDurableWillsFlags(t *testing.T) {
	cfg, err := parseConfig([]string{"-durable-wills", "-will-check-interval", "2s"}, env(nil), io.Discard)
	require.NoError(t, err)
	require.NotNil(t, cfg.broker.PinDurableWills)
	assert.True(t, *cfg.broker.PinDurableWills)
	assert.Equal(t, 2*time.Second, cfg.broker.WillCheckInterval)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_DURABLE_WILLS": "true"}), io.Discard)
	require.NoError(t, err)
	require.NotNil(t, cfg.broker.PinDurableWills)
	assert.True(t, *cfg.broker.PinDurableWills)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Nil(t, cfg.broker.PinDurableWills, "left out: the v1 default (on with JetStream) applies")
}

func TestCloseBehindClientsFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-close-behind-clients"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.CloseBehindClients)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_CLOSE_BEHIND_CLIENTS": "true"}), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.CloseBehindClients)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.False(t, cfg.broker.CloseBehindClients, "off unless asked for")
}

func TestAwayBufferMessagesFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-away-buffer-messages", "50"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 50, cfg.broker.AwayBufferMessages)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_AWAY_BUFFER_MESSAGES": "-1"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, -1, cfg.broker.AwayBufferMessages)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Zero(t, cfg.broker.AwayBufferMessages, "0 is the default of 1000")
}

func TestDurablePublishFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-durable-publish"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.DurablePublish)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_DURABLE_PUBLISH": "true"}), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.DurablePublish)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.False(t, cfg.broker.DurablePublish, "off unless asked for")
}

func TestDurablePublishDedupeFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-durable-publish", "-durable-publish-dedupe"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.DurablePublishDedupe)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_DURABLE_PUBLISH_DEDUPE": "true"}), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.DurablePublishDedupe)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.False(t, cfg.broker.DurablePublishDedupe, "off unless asked for")
}

func TestDurablePublishIDPropertyFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-durable-publish", "-durable-publish-id-property", "msg-id"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, "msg-id", cfg.broker.DurablePublishIDProperty)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_DURABLE_PUBLISH_ID_PROPERTY": "msg-id"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, "msg-id", cfg.broker.DurablePublishIDProperty)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Empty(t, cfg.broker.DurablePublishIDProperty, "off unless asked for")
}

func TestRetainedVerifyIntervalFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-retained-verify-interval", "10m"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 10*time.Minute, cfg.broker.RetainedVerifyInterval)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Zero(t, cfg.broker.RetainedVerifyInterval, "off unless asked for")
}

func TestNATSIngestFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-nats-ingest"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.NATSIngest)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_NATS_INGEST": "true"}), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.NATSIngest)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.False(t, cfg.broker.NATSIngest, "off unless asked for")
}

func TestReconnectCatchUpFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-reconnect-catch-up"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.ReconnectCatchUp)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_RECONNECT_CATCH_UP": "true"}), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.ReconnectCatchUp)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.False(t, cfg.broker.ReconnectCatchUp, "off unless asked for")
}

// The defaults that flipped in v1.0.0 and v1.3.0 (MIGRATION.md): a flag or its
// environment variable, given either way, pins the option; left out, it pins nothing.
func TestFlippingDefaultsCanBePinnedEitherWay(t *testing.T) {
	for _, tc := range []struct {
		flag string
		pin  func(*config) *bool
	}{
		{"durable-wills", func(c *config) *bool { return c.broker.PinDurableWills }},
		{"restrict-dollar-topics", func(c *config) *bool { return c.broker.PinRestrictDollarTopics }},
		{"outbound-topic-aliases", func(c *config) *bool { return c.broker.PinOutboundTopicAliases }},
		{"shared-qos2", func(c *config) *bool { return c.broker.PinSharedQoS2 }},
		{"queue-plain-publishes", func(c *config) *bool { return c.broker.PinQueuePlainPublishes }},
		{"mqtt3", func(c *config) *bool { return c.broker.PinAcceptMQTT3 }},
	} {
		t.Run(tc.flag, func(t *testing.T) {
			cfg, err := parseConfig(nil, env(nil), io.Discard)
			require.NoError(t, err)
			assert.Nil(t, tc.pin(cfg), "not given: nothing pinned, the default applies")

			cfg, err = parseConfig([]string{"-" + tc.flag}, env(nil), io.Discard)
			require.NoError(t, err)
			require.NotNil(t, tc.pin(cfg))
			assert.True(t, *tc.pin(cfg))

			cfg, err = parseConfig([]string{"-" + tc.flag + "=false"}, env(nil), io.Discard)
			require.NoError(t, err)
			require.NotNil(t, tc.pin(cfg))
			assert.False(t, *tc.pin(cfg))

			cfg, err = parseConfig(nil, env(map[string]string{envName(tc.flag): "false"}), io.Discard)
			require.NoError(t, err)
			require.NotNil(t, tc.pin(cfg))
			assert.False(t, *tc.pin(cfg), "the environment pins too")
		})
	}
}

func TestEscapeNATSWildcardsFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-escape-nats-wildcards"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.EscapeNATSWildcards)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_ESCAPE_NATS_WILDCARDS": "true"}), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.EscapeNATSWildcards)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.False(t, cfg.broker.EscapeNATSWildcards)
}

func TestPublisherClockExpiryFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-publisher-clock-expiry"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.True(t, cfg.broker.PublisherClockExpiry)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.False(t, cfg.broker.PublisherClockExpiry, "off unless asked for")
}

func TestReplicasFlag(t *testing.T) {
	cfg, err := parseConfig([]string{"-replicas", "3"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 3, cfg.broker.RetainedReplicas)
	assert.Equal(t, 3, cfg.broker.SessionReplicas)
	assert.Equal(t, 3, cfg.broker.OfflineQueueReplicas)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_REPLICAS": "5"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 5, cfg.broker.SessionReplicas)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Zero(t, cfg.broker.RetainedReplicas, "unset leaves an existing asset's count alone")

	for _, bad := range []string{"-1", "6"} {
		_, err = parseConfig([]string{"-replicas", bad}, env(nil), io.Discard)
		assert.ErrorContains(t, err, "-replicas must be between 0 and 5", bad)
	}
}

// The limits the command used to fix are flags. Zero is each one's default, so an unset flag
// changes nothing.
func TestLimitFlags(t *testing.T) {
	cfg, err := parseConfig([]string{
		"-max-session-expiry", "24h", "-receive-maximum", "200", "-maximum-packet-size", "1048576",
		"-connect-timeout", "30s", "-shared-hold-limit", "5m",
	}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 24*time.Hour, cfg.broker.MaxSessionExpiry)
	assert.Equal(t, uint16(200), cfg.broker.ReceiveMaximum)
	assert.Equal(t, uint32(1048576), cfg.broker.MaximumPacketSize)
	assert.Equal(t, 30*time.Second, cfg.broker.ConnectTimeout)
	assert.Equal(t, 5*time.Minute, cfg.broker.SharedHoldLimit)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_MAX_SESSION_EXPIRY": "72h"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 72*time.Hour, cfg.broker.MaxSessionExpiry)

	cfg, err = parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Zero(t, cfg.broker.MaxSessionExpiry)
	assert.Zero(t, cfg.broker.ReceiveMaximum)
	assert.Zero(t, cfg.broker.MaximumPacketSize)
	assert.Zero(t, cfg.broker.ConnectTimeout)
	assert.Zero(t, cfg.broker.SharedHoldLimit)

	for flag, bad := range map[string]string{
		"-max-session-expiry":  "-1s",
		"-receive-maximum":     "65536",
		"-maximum-packet-size": "268435456",
		"-connect-timeout":     "-1s",
		"-shared-hold-limit":   "-1s",
	} {
		_, err = parseConfig([]string{flag, bad}, env(nil), io.Discard)
		assert.ErrorContains(t, err, flag, bad)
	}
}
