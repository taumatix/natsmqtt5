## How settings are read

Every flag has an environment variable: upper-case it, turn `-` into `_` and put `NATSMQTT5_` in front, so `-subject-prefix` is `NATSMQTT5_SUBJECT_PREFIX`. A flag on the command line beats the variable. An empty variable counts as unset. Boolean variables take `true` or `false`.

In the container image, pass flags after the image name or set variables with `-e`. `natsmqtt5 -h` prints the list, and `natsmqtt5 -version` the version.

## Connections

| Flag | Default | Effect |
|---|---|---|
| `-nats` | `nats://127.0.0.1:4222` | NATS server URL. In a container you must set it. |
| `-creds` | | NATS credentials file |
| `-nats-user` | | NATS user name |
| `-nats-password` | | NATS password. `NATSMQTT5_NATS_PASSWORD` keeps it out of the process list. |
| `-nats-tls-cert` | | PEM client certificate for the NATS connection, for a server that asks for one. Needs `-nats-tls-key`. |
| `-nats-tls-key` | | PEM private key for `-nats-tls-cert`. |
| `-nats-tls-ca` | | PEM CA certificates the NATS server's certificate is checked against, instead of the system's. |
| `-listen` | `:1883` | MQTT listener |
| `-ws-listen` | | MQTT over WebSocket listener, for example `:8083`. Empty serves none. |
| `-ws-path` | `/mqtt` | WebSocket URL path. Must start with `/`. |
| `-ws-origin` | | Comma-separated `Origin` hosts (patterns such as `app.example.com` or `*.example.com`) a browser page may connect from besides the broker's own host. Empty allows no other host. |
| `-health-listen` | | Address for `GET /healthz` and `GET /metrics`, for example `:8084`: `/healthz` is 200 while connected to NATS, 503 while not; `/metrics` counts connected clients by protocol. Empty serves none. |
| `-tls-cert` | | PEM certificate chain. Both listeners then serve TLS only. |
| `-tls-key` | | PEM key for `-tls-cert` |
| `-tls-min-version` | `1.2` | `1.0` to `1.3`. |
| `-tls-cipher-suites` | | Cipher suites for TLS 1.0 to 1.2, replacing Go's default list. See [Old clients](/security/#old-clients-that-cannot-be-updated). |
| `-tls-allow-insecure-cipher-suites` | `false` | Needed to list a suite Go calls insecure. |
| `-tls-curves` | | Key exchange curves, replacing Go's default list. |
| `-tls-client-crl` | | Comma-separated PEM or DER CRLs; a listed client certificate is refused. Needs `-tls-client-ca`. |
| `-tls-client-crl-stale` | `fail` | `fail` refuses certificates a CRL past its NextUpdate covers; `allow` accepts them. |
| `-tls-client-ocsp` | `false` | Ask the OCSP responder in the client certificate. |
| `-tls-client-ocsp-soft-fail` | `false` | Accept a certificate when no definite OCSP answer comes. |
| `-tls-client-ocsp-timeout` | `5s` | Time allowed for one OCSP request. |
| `-log-level` | `info` | `debug`, `info`, `warn` or `error`. Logs go to standard error. |
| `-nats-mqtt-coexist` | `false` | Run beside `nats-server`'s MQTT listener and move clients as they connect. Writes into its `$MQTT_*` data. See [Migrate from nats-server](/migrate/#move-without-an-outage). |
| `-import-nats-mqtt` | `false` | Copy what `nats-server`'s own MQTT support stored, then exit. Needs `-persistent-sessions` and `-max-session-expiry`. See [Migrate from nats-server](/migrate/). |

## Protocol behaviour

| Flag | Default | Effect |
|---|---|---|
| `-max-qos` | `2` | Highest QoS accepted: 0, 1 or 2 |
| `-server-keep-alive` | `0` | Seconds to impose as the Keep Alive. 0 leaves it to the client. |
| `-restrict-dollar-topics` | `true` | Refuse topics starting with `$`, except `$share/` subscriptions |
| `-allow-dollar-topics` | none | With `-no-subject-prefix`, comma-separated first levels starting with `$` (`$app,$data`) to accept instead of refusing. See [moving from nats-server](/nats/#moving-from-nats-servers-mqtt-support). |
| `-escape-nats-wildcards` | `false` | Accept topics containing `*`, `>`, spaces and other whitespace. See [topic names](/nats/#topic-names). |
| `-outbound-topic-aliases` | `true` | Send Topic Aliases to clients that offer a Topic Alias Maximum |
| `-mqtt3` | `true` | Accept MQTT 3.1 and 3.1.1 clients on the same listeners. With `false`, they get CONNACK `0x84`. |
| `-shared-qos2` | `true` | Grant QoS 2 on shared subscriptions. With `false`, QoS 1 is granted. |

## Storage, sessions and delivery

| Flag | Default | Effect |
|---|---|---|
| `-subject-prefix` | `mqtt` | NATS subject prefix for MQTT traffic. Empty means none: topic `a/b` is the subject `a.b`. **The default becomes empty in v1.10**; set `mqtt` to keep it. |
| `-no-subject-prefix` | `false` | Same as an empty prefix, for the environment (an empty variable counts as unset) |
| `-stream-prefix` | `MQTT5` | Name prefix of the JetStream streams and buckets |
| `-no-retained` | `false` | Turn retained messages off, so the broker can run without JetStream |
| `-persistent-sessions` | `false` | Keep sessions in JetStream: they survive a restart and move between brokers |
| `-session-checkpoint-interval` | `0` (1 s) | How often a connected client's position is saved. Negative turns it off. |
| `-offline-queue` | `false` | Fail to start if the offline queue cannot be created. The queue is on anyway when JetStream is in use. |
| `-no-offline-queue` | `false` | Hold messages for away sessions in memory only |
| `-offline-queue-max-age` | `24h0m0s` | How long a queued message is kept |
| `-max-session-expiry` | `0` (1 h) | The longest Session Expiry Interval a client can get. A longer request is answered with this in the CONNACK. |
| `-receive-maximum` | `0` (1024) | Unacknowledged QoS 1 and 2 publishes one client may have in flight, at most 65535. |
| `-maximum-packet-size` | `0` (64 MiB) | The largest packet accepted from a client, in bytes, at most 268435455. |
| `-connect-timeout` | `0` (10 s) | How long a new connection has to send CONNECT. |
| `-shared-hold-limit` | `0` (no limit) | How long a shared-subscription member may hold a QoS 1 message unacknowledged before it goes back to the group. |
| `-replicas` | `0` | JetStream replicas for the assets the broker creates, 1 to 5. With 0 a new asset gets one and an existing one keeps the count it has. |
| `-storage` | `file` | `file` or `memory` for the retained, session and queue assets. Memory loses their data when the NATS server restarts. An existing asset cannot change storage. |
| `-topic-alias-maximum` | `64` | The highest Topic Alias the broker accepts from a client, advertised in CONNACK. 0 turns inbound aliases off. |
| `-session-sweep-interval` | | How often detached sessions past their Session Expiry Interval are discarded. A session outlives its interval by up to this long. |
| `-retained-tombstone-ttl` | `24h` | How long the marker left by clearing a retained message is kept before the sweep deletes it. Negative keeps them for ever. A broker cut off from NATS for longer can miss a clear. |
| `-offline-queue-rewind` | `10s` | How far before a session's connection ended its resume reads the offline queue. Longer finds a message whose live copy came late, at a cost in memory per session and a queue read on every resume. |
| `-away-buffer-messages` | `0` (1000) | Without the queue, messages held in memory per away session, at most 2048. Negative holds none. |
| `-close-behind-clients` | `false` | Without the queue, disconnect a client that falls 2048 messages behind, with reason `0x97` |
| `-publish-timeout` | `0` | Total time to retry transient offline queue writes for QoS 1 and 2. At `0` the broker makes one 5 s attempt. The maximum is `1m`. The broker reads no other packets on that connection during retries. Set the client's acknowledgement timeout longer than this budget and allow time for the live publish and flush. The queue stream's duplicate window must cover the budget or a retry can store the same message twice. With retries enabled, the queue wait counts against the Message Expiry Interval. Upgrade all brokers before enabling retries and keep broker and NATS clocks synchronised. |
| `-durable-publish` | `false` | Acknowledge QoS 1 and 2 only once the message is stored and routed. See [durability](/operate/#durability). |
| `-durable-publish-dedupe` | `false` | With `-durable-publish`, drop a client's retransmission from the queue |
| `-durable-publish-id-property` | | With `-durable-publish`, the name of a User Property that identifies a publish. A second copy with the same value from the same client is dropped from the queue. |
| `-reconnect-catch-up` | `false` | After the broker reconnects to NATS, send connected clients what they missed |
| `-durable-wills` | `true` | Keep Wills in JetStream so a surviving broker publishes those of a dead one |
| `-will-check-interval` | `0` (5 s) | How often to look for Wills of dead brokers |
| `-retained-verify-interval` | `0` (off) | Re-check retained messages against the stream on a timer |
| `-publisher-clock-expiry` | `false` | Count Message Expiry from the publishing broker's clock. Needs synchronised clocks. |

## NATS-side publishing

| Flag | Default | Effect |
|---|---|---|
| `-nats-ingest` | `false` | Accept publishes on `<subject-prefix>.$ingest.<subject>` and treat them as MQTT publishes |
| `-queue-plain-publishes` | `true` | Queue plain NATS publishes that carry an `Mqtt5-Qos` header of 1 or 2 |

`-version` prints the version and exits.

## Fixed limits

The command has no flag for these.

| Limit | Value |
|---|---|
| Session Expiry Interval a client can get | 1 hour, or `-max-session-expiry` after v1.3.0. A longer request is answered with the cap in the CONNACK. |
| Receive Maximum (unacknowledged QoS 1 and 2 publishes from one client) | 1024, or `-receive-maximum` after v1.3.0 |
| Topic Alias Maximum accepted from clients | 64 |
| Maximum packet size | 64 MiB, or `-maximum-packet-size` after v1.3.0 |
| Time allowed to send CONNECT | 10 s, or `-connect-timeout` after v1.3.0 |
| Messages waiting in memory for one connection | 2048 |
| Client Identifier with `-persistent-sessions` | 128 bytes |
| JetStream storage | file, 1 replica ([why this matters](/operate/#jetstream-storage)) |

## Startup errors

The broker exits with status 1. These are real messages from v1.3.0:

| Message ends with | Cause |
|---|---|
| `connecting to NATS at nats://127.0.0.1:1: nats: no servers available for connection` | NATS is not reachable. In a container, `127.0.0.1` is the container itself. |
| `creating stream MQTT5_retained on subject mqtt.$retained.>: nats: no responders available for request` | JetStream is not enabled. Enable it or pass `-no-retained`. |
| `listen tcp 127.0.0.1:47883: bind: address already in use` | The port is taken |
| `-tls-cert and -tls-key go together` | Only one of the two was given |
| `-max-qos must be 0, 1 or 2, got 3` | Out of range |
| `NATSMQTT5_PERSISTENT_SESSIONS="yes": parse error` | A boolean variable needs `true` or `false` |
