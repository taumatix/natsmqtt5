package main

import (
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/clients"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/credentials"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/revocation"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/rules"
	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/kube"
	"github.com/taumatix/natsmqtt5/internal/domains/kubeclients"
	"io"
	"log/slog"
	"strings"
	"time"
)

// envPrefix is prepended to every flag's environment variable twin.
const envPrefix = "NATSMQTT5_"

// config is the command's settings, resolved from the flags and the
// environment. The Logger is left for run to fill in from level.
type config struct {
	broker      broker.Options
	level       slog.Level
	showVersion bool
	// wsListen is the address to serve MQTT over WebSocket on, "" for none; wsPath is the URL
	// path it is mounted at; tls is shared by the TCP listener and the WebSocket one.
	wsListen string
	wsPath   string
	tls      *tls.Config
	// healthListen is the address of the health endpoint, "" for none.
	healthListen string
	// reloaders are run, in order, on SIGHUP. Each parses what it re-reads before it swaps anything in,
	// and returns an error to keep the old material.
	reloaders []func() error
	// live is the TLS and password material the first reloader re-reads; nil with neither.
	live *liveFiles
	// authRules is the parsed -auth-rules-file, nil without one; see reloadAuthRules.
	authRules *rules.Rules
	// dynamic is the client definitions that change at run time, nil without a source of them.
	dynamic *dynamicClients
	// importNATS makes the command copy nats-server's MQTT state and exit.
	importNATS bool
	// authNATS has MQTT clients authenticated by nats-server, nil without -auth-nats.
	authNATS *natsAuthConfig
}

// parseConfig resolves the command line against the environment. An explicit
// flag beats the environment, which beats the default.
func parseConfig(args []string, getenv func(string) string, stderr io.Writer) (*config, error) {
	fs := flag.NewFlagSet("natsmqtt5", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		natsURL         = fs.String("nats", nats.DefaultURL, "URL of the NATS server to use")
		listen          = fs.String("listen", broker.DefaultListen, "address to accept MQTT connections on")
		subjectPrefix   = fs.String("subject-prefix", broker.DefaultSubjectPrefix, "NATS subject prefix for MQTT traffic; an empty value (-subject-prefix \"\") means none, so topic a/b is the subject a.b, as nats-server's MQTT does. The default \"mqtt\" becomes none in v1.10; set it to keep it")
		noSubjectPrefix = fs.Bool("no-subject-prefix", false, "use no NATS subject prefix, like -subject-prefix \"\" (which the environment cannot say, as an empty variable counts as unset)")
		streamPrefix    = fs.String("stream-prefix", broker.DefaultStreamPrefix, "name prefix for the JetStream assets")
		creds           = fs.String("creds", "", "path to a NATS credentials file")
		natsUser        = fs.String("nats-user", "", "NATS username")
		natsPass        = fs.String("nats-password", "", "NATS password")
		natsTLSCert     = fs.String("nats-tls-cert", "", "path to a PEM client certificate for the NATS connection (needs -nats-tls-key); read again at each connect")
		natsTLSKey      = fs.String("nats-tls-key", "", "path to the PEM private key for -nats-tls-cert")
		natsTLSCA       = fs.String("nats-tls-ca", "", "path to PEM CA certificates the NATS server's certificate is checked against, instead of the system's; read again at each connect")
		noRetained      = fs.Bool("no-retained", false, "disable retained messages, so JetStream is not required")
		persistSess     = fs.Bool("persistent-sessions", false, "keep session state in JetStream, so it survives a restart and moves between brokers")
		durableWills    = fs.Bool("durable-wills", true, "keep Will Messages in JetStream so the Will of a killed broker is published by a surviving one; on whenever JetStream is in use, give =false to keep Wills in memory")
		willCheck       = fs.Duration("will-check-interval", 0, "how often to look for Wills whose broker has died, with -durable-wills; 0 means 5s")
		retainVerify    = fs.Duration("retained-verify-interval", 0, "check every retained message against its stream at least this often, to find a stale entry a short NATS partition left behind; 0 turns it off")
		checkpoint      = fs.Duration("session-checkpoint-interval", 0, "with -persistent-sessions, how often a connected client's replay position is written to its session record, so a broker that is killed costs a client that long of repeats and not the whole queue; 0 means 1s, negative turns it off")
		offlineQueue    = fs.Bool("offline-queue", false, "require the offline queue, failing to start without it (it is on by default whenever JetStream is used)")
		closeBehind     = fs.Bool("close-behind-clients", false, "with no offline queue, disconnect (0x97) a client that is 2048 messages behind instead of silently dropping its QoS 1 and 2 messages; its session is kept to resume unless more was lost than -away-buffer-messages holds")
		awayBuffer      = fs.Int("away-buffer-messages", 0, "with no offline queue, how many QoS 1 and 2 messages to hold in memory per session that is away (0 means 1000, negative holds none, at most 2048); a session that overflows is ended and its client told Session Present 0")
		noOffline       = fs.Bool("no-offline-queue", false, "do not store QoS 1 and 2 messages for disconnected sessions in JetStream; they are held in memory instead, see -away-buffer-messages")
		offlineMaxAge   = fs.Duration("offline-queue-max-age", 24*time.Hour, "how long a queued message is kept for a disconnected session")
		durableIDProp   = fs.String("durable-publish-id-property", "", "with -durable-publish, the name of a User Property whose value a client chooses to identify a publish: the queue stream drops a second copy with the same value from the same client inside its duplicate window")
		durableDedupe   = fs.Bool("durable-publish-dedupe", false, "with -durable-publish, let the queue stream drop the copy a client's retry of a refused publish would add (inside its duplicate window)")
		durablePub      = fs.Bool("durable-publish", false, "acknowledge QoS 1 and 2 publishes only once the offline queue has stored them and NATS has confirmed the live copy (implies -offline-queue)")
		queuePlain      = fs.Bool("queue-plain-publishes", true, "queue a message a plain NATS client publishes on a live subject with an Mqtt5-Qos header of 1 or 2, by having a broker publish it again with an id; plain subscribers see it twice, the broker liveness subject moves to <subject-prefix>$broker.<id>.ping (allow it in NATS permissions), and every broker must agree on this setting")
		natsIngest      = fs.Bool("nats-ingest", false, "take messages plain NATS clients publish on <subject-prefix>.$ingest.<subject> and publish them as an MQTT client's, queue copy included")
		reconnectCatch  = fs.Bool("reconnect-catch-up", false, "after the broker's NATS connection comes back, send each connected session the QoS 1 and 2 messages published while it was down, from the offline queue")
		escapeWildcards = fs.Bool("escape-nats-wildcards", false, "accept topics containing *, >, spaces and other whitespace by escaping them in the NATS subject (not readable by nats-server's own MQTT listener; choose before you have data)")
		restrictDollar  = fs.Bool("restrict-dollar-topics", true, "refuse publishes and subscriptions on topics starting with $ (MQTT 5.0 section 4.7.2), except $share/ subscriptions; give =false to allow them")
		allowDollar     = fs.String("allow-dollar-topics", "", "comma-separated first levels starting with $ (such as $app,$data) that a broker with no subject prefix admits, as nats-server's MQTT support admits every $ topic; they are exempt from -restrict-dollar-topics, and # and + subscriptions still do not match them. NATS's own levels ($JS, $KV, $SYS, $MQTT, ...) and the broker's ($retained, $queue, $ingest) cannot be listed. Needs -no-subject-prefix")
		outboundAliases = fs.Bool("outbound-topic-aliases", true, "send Topic Aliases to a client that offers a Topic Alias Maximum; give =false to send none")
		mqtt3           = fs.Bool("mqtt3", true, "accept MQTT 3.1 and 3.1.1 clients on the same listeners as MQTT 5; on by default since v1.5.0, give =false to answer them with CONNACK 0x84 as before")
		maxQoS          = fs.Int("max-qos", 2, "highest QoS the broker accepts (0, 1 or 2)")
		storage         = fs.String("storage", "file", "where the JetStream assets the broker creates keep their data: file or memory; memory loses retained messages, sessions and queued messages when the NATS server restarts, and an existing asset cannot change storage")
		replicas        = fs.Int("replicas", 0, "JetStream replicas for the assets the broker creates (1 to 5); 0 gives a new asset one and leaves an existing one at the count it has")
		sharedQoS2      = fs.Bool("shared-qos2", true, "grant QoS 2 on shared subscriptions; on by default since v1.3.0, give =false to grant QoS 1 as before")
		pubClock        = fs.Bool("publisher-clock-expiry", false, "count a message's expiry from when the publishing broker received it (trusts synchronised clocks and that only brokers publish on the subjects)")
		keepAlive       = fs.Int("server-keep-alive", 0, "override the client's Keep Alive, in seconds; 0 leaves it to the client")
		maxSessionExp   = fs.Duration("max-session-expiry", 0, "the longest Session Expiry Interval a client can get; a longer request is answered with this in the CONNACK; 0 means 1h")
		receiveMaximum  = fs.Int("receive-maximum", 0, "how many unacknowledged QoS 1 and 2 publishes one client may have in flight, at most 65535; 0 means 1024")
		maxPacketSize   = fs.Int("maximum-packet-size", 0, "the largest packet accepted from a client, in bytes, at most 268435455 (the MQTT limit); 0 means 64 MiB")
		connectTimeout  = fs.Duration("connect-timeout", 0, "how long a new connection has to send CONNECT; 0 means 10s")
		aliasMaximum    = fs.Int("topic-alias-maximum", -1, "the highest Topic Alias the broker accepts from a client, advertised in CONNACK (0 to 65535); 0 turns inbound aliases off; unset means 64")
		sweepInterval   = fs.Duration("session-sweep-interval", 0, "how often the broker discards detached sessions whose Session Expiry Interval has passed, so a session outlives its interval by up to this long; 0 means the default")
		tombstoneTTL    = fs.Duration("retained-tombstone-ttl", 0, "how long the marker left by clearing a retained message is kept before the sweep deletes it; 0 means 24h, negative keeps them for ever (a broker cut off from NATS for longer than this can miss a clear)")
		queueRewind     = fs.Duration("offline-queue-rewind", 0, "how far before a session's connection ended its resume reads the offline queue, to find a message whose live copy came late; 0 means 10s; a longer rewind costs memory per session and a read of that much queue on every resume")
		sharedHold      = fs.Duration("shared-hold-limit", 0, "how long a shared-subscription member may hold a QoS 1 message without acknowledging it before it goes back to the group; 0 holds for as long as the session lives")
		wsListen        = fs.String("ws-listen", "", "address to accept MQTT over WebSocket on (for example :8083); empty serves none")
		wsPath          = fs.String("ws-path", "/mqtt", "URL path the WebSocket handler is mounted at")
		wsOrigin        = fs.String("ws-origin", "", "comma-separated Origin hosts (path.Match patterns such as app.example.com or *.example.com) a browser page may connect from besides the broker's own host; a client with no Origin header is always accepted. Empty allows no other host")
		healthListen    = fs.String("health-listen", "", "address to serve /healthz and /metrics on (for example :8084): /healthz is 200 while connected to NATS, 503 while not, /metrics counts clients by protocol; empty serves none")
		tlsCert         = fs.String("tls-cert", "", "path to a PEM certificate chain; with -tls-key, the MQTT listener and the -ws-listen one serve TLS (mqtts:// and wss://); re-read on SIGHUP")
		tlsKey          = fs.String("tls-key", "", "path to the PEM private key for -tls-cert")
		tlsClientCA     = fs.String("tls-client-ca", "", "path to PEM CA certificates; with -tls-cert, a client may present a certificate signed by one of them, and its Common Name is its identity. A client without a certificate still connects, so it can use -auth-password-file; with neither a certificate nor a password it is refused; re-read on SIGHUP")
		authPasswords   = fs.String("auth-password-file", "", "path to a file of user:bcrypt-hash lines (as htpasswd -nB writes); a client that sends a User Name must send the matching Password; re-read on SIGHUP")
		authAnyClientID = fs.Bool("auth-any-client-id", false, "let an authenticated client use any Client Identifier; by default it must be the client's identity or start with the identity and a '-', since a session belongs to its identifier and another client that takes it over gets its subscriptions and queued messages")
		authRulesFile   = fs.String("auth-rules-file", "", "path to a rules file saying which topics each identity may publish to and subscribe to, and which Client Identifiers it may use (see the README, \"Authorizing clients\"); with it, anything not granted is denied; needs -auth-password-file or -tls-client-ca")
		logLevel        = fs.String("log-level", "info", "debug, info, warn or error")
		showVersion     = fs.Bool("version", false, "print the version and exit")
	)

	// The admin API for client definitions.
	adminListen := fs.String("admin-listen", "", "address to serve the client definition API on (for example :8443); it turns authentication on: only the files' users and defined clients can connect. Definitions are kept in JetStream; empty serves none")
	adminToken := fs.String("admin-token-file", "", "path to a file holding the API's bearer token (16 characters or more); read at each request")
	adminCert := fs.String("admin-tls-cert", "", "path to a PEM certificate chain for the admin API; required unless -admin-listen is a loopback address; re-read on SIGHUP")
	adminKey := fs.String("admin-tls-key", "", "path to the PEM private key for -admin-tls-cert")
	adminClientCA := fs.String("admin-client-ca", "", "path to PEM CA certificates; an API caller presenting a certificate one of them signed needs no token. Not the -tls-client-ca; re-read on SIGHUP")
	allowUndefined := fs.Bool("auth-allow-undefined-certificates", false, "with -admin-listen or -clients-kubernetes, still accept a -tls-client-ca certificate that no client definition names; by default only a defined certificate client connects")

	authNATS := fs.Bool("auth-nats", false, "have the NATS server authenticate MQTT clients, as its own MQTT support does: user and password, token, JWT in the password, auth callout and no_auth_user, with the user's permissions; only users of the broker's own account, and restricted users need publish on $SYS.REQ.USER.INFO and subscribe on _INBOX.>")

	coexistNATS := fs.Bool("nats-mqtt-coexist", false, "run beside nats-server's own MQTT listener so that clients move one at a time: messages and retained messages cross between the two at their QoS, and a client's session moves here when it first connects (needs -subject-prefix \"\", -persistent-sessions and -max-session-expiry; writes to nats-server's $MQTT streams; see https://natsmqtt5.taumatix.dev/migrate/)")

	// Client definitions from Kubernetes.
	kubeOn := fs.Bool("clients-kubernetes", false, "watch MQTTClient resources and apply them as client definitions; it turns authentication on, as -admin-listen does (see deploy/kubernetes)")
	kubeNamespace := fs.String("kube-namespace", "", "namespace of the MQTTClient resources and their Secrets; the Pod's own by default")
	kubeServer := fs.String("kube-api-server", "", "URL of the Kubernetes API server, to run outside a cluster; the Pod's by default")
	kubeToken := fs.String("kube-token-file", "", "path to the token for -kube-api-server, read at each request; the Pod's service account token by default")
	kubeCA := fs.String("kube-ca-file", "", "path to the PEM CA of -kube-api-server; the Pod's by default")

	importNATS := fs.Bool("import-nats-mqtt", false, "copy the retained messages, persistent sessions and unacknowledged messages that nats-server's own MQTT support stored, then exit without serving; run it once, with that listener off and no natsmqtt5 broker running yet (needs -persistent-sessions and -max-session-expiry; see https://natsmqtt5.taumatix.dev/migrate/)")

	// What a handshake on the MQTT and WebSocket listeners accepts, for devices that cannot be updated.
	tlsMinVersion := fs.String("tls-min-version", "", "lowest TLS version the listeners accept: 1.0, 1.1, 1.2 or 1.3; empty means 1.2 (needs -tls-cert)")
	tlsCipherSuites := fs.String("tls-cipher-suites", "", "comma-separated cipher suites for TLS 1.0 to 1.2, by Go's names, replacing the default list (the word default stands for that list); TLS 1.3 suites cannot be chosen (needs -tls-cert)")
	tlsInsecureSuites := fs.Bool("tls-allow-insecure-cipher-suites", false, "let -tls-cipher-suites name suites Go lists as insecure, such as RSA key exchange and 3DES")
	tlsCurveList := fs.String("tls-curves", "", "comma-separated key exchange curves (CurveP256, CurveP384, CurveP521, X25519, X25519MLKEM768, SecP256r1MLKEM768, SecP384r1MLKEM1024), replacing the default list (needs -tls-cert)")

	// Revocation of client certificates.
	tlsClientCRL := fs.String("tls-client-crl", "", "comma-separated paths of PEM or DER CRLs (needs -tls-client-ca); a client certificate listed in one is refused at the handshake, and so is one whose issuer has no CRL here. Each CRL must be signed by a CA in -tls-client-ca. Re-read on SIGHUP")
	tlsClientCRLStale := fs.String("tls-client-crl-stale", "fail", "what a CRL past its NextUpdate means: fail refuses client certificates it covers, allow accepts them")
	tlsClientOCSP := fs.Bool("tls-client-ocsp", false, "ask the OCSP responder named in a client certificate (http or https only) whether it is revoked, at each handshake; answers are cached until their NextUpdate (needs -tls-client-ca)")
	tlsClientOCSPSoftFail := fs.Bool("tls-client-ocsp-soft-fail", false, "with -tls-client-ocsp, accept a certificate when no definite answer comes (no responder, unreachable, timeout, bad response); by default it is refused. A revoked answer always refuses")
	tlsClientOCSPTimeout := fs.Duration("tls-client-ocsp-timeout", 5*time.Second, "with -tls-client-ocsp, how long one request to a responder may take")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage of natsmqtt5:\n")
		fs.PrintDefaults()
		fmt.Fprintf(stderr, "\nEvery flag can also be set from the environment: -subject-prefix is %sSUBJECT_PREFIX.\n", envPrefix)
	}

	if err := applyEnv(fs, getenv); err != nil {
		return nil, err
	}
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	level, err := parseLevel(*logLevel)
	if err != nil {
		return nil, err
	}
	if *maxQoS < 0 || *maxQoS > 2 {
		return nil, fmt.Errorf("-max-qos must be 0, 1 or 2, got %d", *maxQoS)
	}
	var storageType jetstream.StorageType
	switch *storage {
	case "file":
		storageType = jetstream.FileStorage
	case "memory":
		storageType = jetstream.MemoryStorage
	default:
		return nil, fmt.Errorf("-storage must be file or memory, got %q", *storage)
	}
	var topicAliasMaximum *uint16
	if *aliasMaximum != -1 {
		if *aliasMaximum < 0 || *aliasMaximum > 65535 {
			return nil, fmt.Errorf("-topic-alias-maximum must be between 0 and 65535, got %d", *aliasMaximum)
		}
		v := uint16(*aliasMaximum)
		topicAliasMaximum = &v
	}
	if *replicas < 0 || *replicas > 5 {
		return nil, fmt.Errorf("-replicas must be between 0 and 5, got %d", *replicas)
	}
	for flagName, d := range map[string]time.Duration{
		"-max-session-expiry": *maxSessionExp, "-connect-timeout": *connectTimeout, "-shared-hold-limit": *sharedHold,
		"-offline-queue-rewind": *queueRewind, "-session-sweep-interval": *sweepInterval,
	} {
		if d < 0 {
			return nil, fmt.Errorf("%s must not be negative, got %s", flagName, d)
		}
	}
	if *receiveMaximum < 0 || *receiveMaximum > 65535 {
		return nil, fmt.Errorf("-receive-maximum must be between 0 and 65535, got %d", *receiveMaximum)
	}
	if *maxPacketSize < 0 || *maxPacketSize > 268435455 {
		return nil, fmt.Errorf("-maximum-packet-size must be between 0 and 268435455, got %d", *maxPacketSize)
	}
	if *keepAlive < 0 || *keepAlive > 65535 {
		return nil, fmt.Errorf("-server-keep-alive must be between 0 and 65535, got %d", *keepAlive)
	}

	if !strings.HasPrefix(*wsPath, "/") {
		return nil, fmt.Errorf("-ws-path must start with /, got %q", *wsPath)
	}
	if (*tlsCert == "") != (*tlsKey == "") {
		return nil, errors.New("-tls-cert and -tls-key go together")
	}
	if (*natsTLSCert == "") != (*natsTLSKey == "") {
		return nil, errors.New("-nats-tls-cert and -nats-tls-key go together")
	}
	if *tlsClientCA != "" && *tlsCert == "" {
		return nil, errors.New("-tls-client-ca needs -tls-cert and -tls-key")
	}
	if (len(splitList(*tlsClientCRL)) > 0 || *tlsClientOCSP) && *tlsClientCA == "" {
		return nil, errors.New("-tls-client-crl and -tls-client-ocsp need -tls-client-ca")
	}
	if *tlsClientCRLStale != "fail" && *tlsClientCRLStale != "allow" {
		return nil, fmt.Errorf("-tls-client-crl-stale must be fail or allow, got %q", *tlsClientCRLStale)
	}
	if *tlsClientOCSPTimeout < 0 {
		return nil, fmt.Errorf("-tls-client-ocsp-timeout must not be negative, got %s", *tlsClientOCSPTimeout)
	}
	if *importNATS {
		// An imported session expires as a disconnected one does, so the default of an hour
		// would discard it before a device that sleeps longer came back.
		if !*persistSess || *maxSessionExp == 0 {
			return nil, errors.New("-import-nats-mqtt needs -persistent-sessions and -max-session-expiry: " +
				"nats-server keeps a session for ever, so say how long natsmqtt5 should (the brokers you serve with need the same)")
		}
		if *noRetained || *noOffline {
			return nil, errors.New("-import-nats-mqtt needs retained messages and the offline queue")
		}
	}
	if *tlsCert == "" && (*tlsMinVersion != "" || *tlsCipherSuites != "" || *tlsInsecureSuites || *tlsCurveList != "") {
		return nil, errors.New("-tls-min-version, -tls-cipher-suites, -tls-allow-insecure-cipher-suites and -tls-curves need -tls-cert and -tls-key")
	}
	policy, err := parseTLSPolicy(*tlsMinVersion, *tlsCipherSuites, *tlsInsecureSuites, *tlsCurveList)
	if err != nil {
		return nil, err
	}
	live := &liveFiles{
		certPath: *tlsCert, keyPath: *tlsKey, clientCAPath: *tlsClientCA,
		crlPaths: splitList(*tlsClientCRL), passwordPath: *authPasswords,
		allowStaleCRL: *tlsClientCRLStale == "allow",
		policy:        policy,
	}
	if *tlsClientOCSP {
		live.ocsp = &revocation.OCSP{SoftFail: *tlsClientOCSPSoftFail, Timeout: *tlsClientOCSPTimeout}
	}
	if *coexistNATS && (!*persistSess || *maxSessionExp == 0 || *noRetained || *noOffline || *importNATS) {
		return nil, errors.New("-nats-mqtt-coexist needs -persistent-sessions and -max-session-expiry, retained messages " +
			"and the offline queue, and does not go with -import-nats-mqtt")
	}
	var tlsConfig *tls.Config
	if *tlsCert != "" {
		tlsConfig = live.listenerConfig()
	}
	if *tlsClientCA != "" || *authPasswords != "" {
		live.authn = &credentials.Authenticator{Certificates: *tlsClientCA != "", AnyClientID: *authAnyClientID}
	}
	if err := live.load(); err != nil {
		return nil, err
	}

	var authRules *rules.Rules
	if *authRulesFile != "" {
		if live.authn == nil {
			return nil, errors.New("-auth-rules-file needs -auth-password-file or -tls-client-ca: rules are per identity")
		}
		// UserNames follows a password-file reload, so the identifier check sees the users in force.
		opts := rules.Options{SkipClientIDCheck: *authAnyClientID, Identities: live.authn.UserNames}
		var err error
		if authRules, err = rules.Open(*authRulesFile, opts); err != nil {
			return nil, fmt.Errorf("-auth-rules-file: %w", err)
		}
		live.authn.ClientIDs = authRules
	}

	if err := checkAdmin(*adminListen, *adminToken, *adminCert, *adminKey, *adminClientCA, *tlsClientCA); err != nil {
		return nil, err
	}
	var kubeSource *kubeclients.Source
	if *kubeOn {
		conf, err := kube.InCluster(kube.Config{Server: *kubeServer, TokenFile: *kubeToken, CAFile: *kubeCA}, getenv)
		if err != nil {
			return nil, fmt.Errorf("-clients-kubernetes: %w", err)
		}
		namespace := *kubeNamespace
		if namespace == "" {
			if namespace, err = kube.PodNamespace(); err != nil {
				return nil, fmt.Errorf("-clients-kubernetes: set -kube-namespace outside a Pod: %w", err)
			}
		}
		client, err := kube.New(conf)
		if err != nil {
			return nil, fmt.Errorf("-clients-kubernetes: %w", err)
		}
		kubeSource = &kubeclients.Source{Client: client, Namespace: namespace}
	} else if *kubeNamespace != "" || *kubeServer != "" || *kubeToken != "" || *kubeCA != "" {
		return nil, errors.New("the -kube flags need -clients-kubernetes")
	}
	var dynamic *dynamicClients
	if *adminListen != "" || kubeSource != nil {
		static := clients.Static{Passwords: live.authn}
		if authRules != nil {
			static.Rules, static.ClientIDGrants = authRules, authRules.ClientIDGrants
		}
		dynamic = &dynamicClients{
			registry:    clients.NewRegistry(static, *allowUndefined),
			kubernetes:  kubeSource,
			adminListen: *adminListen, tokenFile: *adminToken, mqttClientCA: *tlsClientCA,
			bucket: *streamPrefix + "_CLIENTS", storage: storageType, replicas: *replicas,
		}
		if *adminCert != "" {
			dynamic.adminTLS = &liveFiles{certPath: *adminCert, keyPath: *adminKey, clientCAPath: *adminClientCA}
			if err := dynamic.adminTLS.load(); err != nil {
				return nil, fmt.Errorf("the admin listener: %w", err)
			}
		}
	} else if *allowUndefined {
		return nil, errors.New("-auth-allow-undefined-certificates needs -admin-listen or -clients-kubernetes")
	}

	var natsOpts []nats.Option
	if *creds != "" {
		natsOpts = append(natsOpts, nats.UserCredentials(*creds))
	}
	if *natsUser != "" {
		natsOpts = append(natsOpts, nats.UserInfo(*natsUser, *natsPass))
	}
	if *natsTLSCert != "" {
		natsOpts = append(natsOpts, nats.ClientCert(*natsTLSCert, *natsTLSKey))
	}
	if *natsTLSCA != "" {
		natsOpts = append(natsOpts, nats.RootCAs(*natsTLSCA))
	}

	// A flag given on the command line or in the environment, true or false, pins the option; one
	// left out pins nothing, so the broker's notice about a default that is about to flip can fire.
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	pinned := func(name string, v bool) *bool {
		if !given[name] {
			return nil
		}
		return &v
	}

	// -subject-prefix "" on the command line means no prefix. In the environment an empty
	// value counts as unset (see applyEnv), so NATSMQTT5_NO_SUBJECT_PREFIX=true says it there.
	if *noSubjectPrefix && given["subject-prefix"] && *subjectPrefix != "" {
		return nil, fmt.Errorf("-no-subject-prefix and -subject-prefix %q contradict each other", *subjectPrefix)
	}
	bare := *noSubjectPrefix || (given["subject-prefix"] && *subjectPrefix == "")

	cfg := &config{
		broker: broker.Options{
			NoSubjectPrefix:           bare,
			AllowDollarTopics:         splitList(*allowDollar),
			SubjectPrefixDefaulted:    !bare && !given["subject-prefix"],
			NATSURL:                   *natsURL,
			NATSOptions:               natsOpts,
			Listen:                    *listen,
			TLSConfig:                 tlsConfig,
			WebSocketOriginPatterns:   splitList(*wsOrigin),
			SubjectPrefix:             *subjectPrefix,
			StreamPrefix:              *streamPrefix,
			DisableRetained:           *noRetained,
			PersistentSessions:        *persistSess,
			PinDurableWills:           pinned("durable-wills", *durableWills),
			PinRestrictDollarTopics:   pinned("restrict-dollar-topics", *restrictDollar),
			PinOutboundTopicAliases:   pinned("outbound-topic-aliases", *outboundAliases),
			EscapeNATSWildcards:       *escapeWildcards,
			WillCheckInterval:         *willCheck,
			SessionCheckpointInterval: *checkpoint,
			RetainedVerifyInterval:    *retainVerify,
			DurablePublish:            *durablePub,
			DurablePublishDedupe:      *durableDedupe,
			DurablePublishIDProperty:  *durableIDProp,
			NATSIngest:                *natsIngest,
			ReconnectCatchUp:          *reconnectCatch,
			OfflineQueue:              *offlineQueue,
			DisableOfflineQueue:       *noOffline,
			CloseBehindClients:        *closeBehind,
			AwayBufferMessages:        *awayBuffer,
			OfflineQueueMaxAge:        *offlineMaxAge,
			MaxSessionExpiry:          *maxSessionExp,
			ReceiveMaximum:            uint16(*receiveMaximum),
			MaximumPacketSize:         uint32(*maxPacketSize),
			ConnectTimeout:            *connectTimeout,
			RetainedTombstoneTTL:      *tombstoneTTL,
			OfflineQueueRewind:        *queueRewind,
			TopicAliasMaximum:         topicAliasMaximum,
			SessionSweepInterval:      *sweepInterval,
			SharedHoldLimit:           *sharedHold,
			RetainedStorage:           storageType,
			SessionStorage:            storageType,
			OfflineQueueStorage:       storageType,
			RetainedReplicas:          *replicas,
			SessionReplicas:           *replicas,
			OfflineQueueReplicas:      *replicas,
			MaximumQoS:                broker.Ptr(uint8(*maxQoS)),
			PinSharedQoS2:             pinned("shared-qos2", *sharedQoS2),
			PinAcceptMQTT3:            pinned("mqtt3", *mqtt3),
			PinQueuePlainPublishes:    pinned("queue-plain-publishes", *queuePlain),
			PublisherClockExpiry:      *pubClock,
			NATSMQTTCoexist:           *coexistNATS,
			ServerKeepAlive:           uint16(*keepAlive),
		},
		level:        level,
		showVersion:  *showVersion,
		wsListen:     *wsListen,
		wsPath:       *wsPath,
		healthListen: *healthListen,
		tls:          tlsConfig,
		authRules:    authRules,
		importNATS:   *importNATS,
	}
	if cfg.importNATS {
		cfg.broker.Listen = "127.0.0.1:0" // the broker binds one; the import serves nobody
	}
	if *authNATS && !cfg.importNATS {
		if *authPasswords != "" || *authRulesFile != "" || *tlsClientCA != "" || dynamic != nil {
			return nil, errors.New("-auth-nats asks nats-server who may connect and what they may do; it does not go " +
				"with -auth-password-file, -auth-rules-file, -tls-client-ca, -admin-listen or -clients-kubernetes")
		}
		cfg.authNATS = &natsAuthConfig{brokerOpts: natsOpts}
		if *natsTLSCA != "" {
			cfg.authNATS.clientOpts = []nats.Option{nats.RootCAs(*natsTLSCA)}
		}
	}
	// Set only when there is one: a nil *Authenticator stored in the interface field is not a nil
	// interface, and the broker would call it.
	if live.authn != nil {
		cfg.broker.Authenticator = live.authn
	}
	// SIGHUP runs these. Anything else with files to re-read appends its own function here.
	if *tlsCert != "" || *authPasswords != "" {
		cfg.live = live
		cfg.reloaders = append(cfg.reloaders, live.load)
	}
	if authRules != nil {
		cfg.broker.Authorizer = authRules
	}
	if dynamic != nil {
		// The registry answers for the files as well as the definitions.
		cfg.dynamic = dynamic
		cfg.broker.Authenticator, cfg.broker.Authorizer = dynamic.registry, dynamic.registry
		if dynamic.adminTLS != nil {
			cfg.reloaders = append(cfg.reloaders, dynamic.reloadAdminTLS)
		}
	}
	return cfg, nil
}

// applyEnv seeds each flag from its environment twin before parsing, which
// leaves an explicitly given flag winning. An empty variable counts as unset,
// so an orchestrator that interpolates a missing value gets the default rather
// than an empty NATS URL.
func applyEnv(fs *flag.FlagSet, getenv func(string) string) error {
	var err error
	fs.VisitAll(func(f *flag.Flag) {
		name := envName(f.Name)
		value := getenv(name)
		if err != nil || value == "" {
			return
		}
		if setErr := fs.Set(f.Name, value); setErr != nil {
			err = fmt.Errorf("%s=%q: %w", name, value, setErr)
		}
	})
	return err
}

// envName is the environment variable a flag can be set from: -nats-password
// becomes NATSMQTT5_NATS_PASSWORD.
func envName(flagName string) string {
	return envPrefix + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
}

func parseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return 0, fmt.Errorf("unknown -log-level %q", s)
}

// splitList splits a comma-separated flag value into its non-empty, trimmed items.
func splitList(value string) []string {
	var items []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}
	return items
}
