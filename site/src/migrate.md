## What this covers

Moving the MQTT clients of a `nats-server` with an `mqtt {}` block to natsmqtt5, without changing the clients: they keep their address, credentials, Client Identifiers and topics. natsmqtt5 runs against the same NATS server, so NATS applications stay where they are.

There are two ways. **[Side by side](#move-without-an-outage)** (`-nats-mqtt-coexist`) runs natsmqtt5 next to `nats-server`'s listener and moves each client when it reconnects. **[Cut over](#cut-over-in-one-step)** (`-import-nats-mqtt`) switches the listener off, copies the state once, and is down for that long; it only reads `nats-server`'s data.

Both are on `main` and the `:main` image, and in the first release after v1.7.0.

The tests behind this page run `nats-server` v2.15.3 with its MQTT listener, connect Eclipse Paho for Go (MQTT 3.1.1) to a fixed address, and repoint that address: [migration_test.go](https://github.com/taumatix/natsmqtt5/blob/main/cmd/natsmqtt5/migration_test.go) and [migration_config_test.go](https://github.com/taumatix/natsmqtt5/blob/main/cmd/natsmqtt5/migration_config_test.go).

Both ways are also tested on a three-server cluster with an MQTT listener on every server and two natsmqtt5 brokers ([migration_cluster_test.go](https://github.com/taumatix/natsmqtt5/blob/main/cmd/natsmqtt5/migration_cluster_test.go)). **Leafnodes, gateways and JetStream domains have not been tried.**

## Can you move without touching a client?

**Yes**, if the clients are in one NATS account and authenticate with anything `nats-server` checks (users and passwords, a token, a bearer JWT, `no_auth_user`, permissions with `deny`) or with a client certificate.

**Not today** if any of these is true:

| You use | Why |
|---|---|
| Several accounts behind one address | one natsmqtt5 serves one account; each account needs its own address |
| Sparkplug B certificates (`$sparkplug/certificates/...`) | natsmqtt5 does not create them or restamp NDEATH (from source, no test) |
| Client Identifiers over 128 bytes with Clean Session 0 | natsmqtt5 caps them when sessions are persistent |

## Keeping your authentication

`-auth-nats` has `nats-server` authenticate each MQTT client: natsmqtt5 opens a NATS connection with the client's credentials, takes the user's permissions from it, and keeps it until the client leaves. Users, passwords, tokens and JWTs stay where they are, and a user removed or a JWT that expires disconnects the client. Auth callout goes through the same path but has not been tested, and a callout that looks for the MQTT client ID or connection type will not see them.

The server configuration, not the clients, may need two changes:

- A user with `publish` or `subscribe` permissions needs publish on `$SYS.REQ.USER.INFO` and subscribe on `_INBOX.>`. Without them its clients are refused.
- A user limited by `allowed_connection_types: ["MQTT"]` needs `STANDARD` added.

Credentials set only inside `mqtt { authorization {} }` go away with that block: move them to the top-level `authorization`. Client certificates do not go through `-auth-nats`; use `-tls-client-ca` below.

## Steps

### 1. Give the clients an address you can move

The DNS name your clients use for MQTT is what you will repoint. **If NATS clients use the same name, do not move the name**: either run natsmqtt5 on the same host, on port 1883, once the `mqtt` block is gone (no DNS change at all), or move only port 1883 with a load balancer, Kubernetes Service or port forward. Lower the record's TTL a day ahead.

Serve the same TLS certificate (`-tls-cert`, `-tls-key`) on the same name, so clients trust it as before.

MQTT over WebSocket shares `nats-server`'s WebSocket port with NATS WebSocket clients. If you have both, route the path `/mqtt` to natsmqtt5 in a reverse proxy instead of moving the port.

### 2. Translate the configuration

Always:

```
-subject-prefix ""            # topic a/b stays the subject a.b
-persistent-sessions          # off by default; nats-server's sessions survive restarts
-max-session-expiry 720h      # the default is 1h; nats-server keeps a session for ever
-offline-queue-max-age 720h   # the default is 24h; nats-server has no age limit
-reconnect-catch-up           # off by default; without it a NATS server restart can cost a connected client a message
-auth-nats                    # if nats-server authenticates its clients today
```

Then, for what you have:

| nats-server | natsmqtt5 |
|---|---|
| `mqtt { port: 1883 }` | `-listen :1883` |
| `mqtt { tls {...} }` | `-tls-cert`, `-tls-key`. If you set `min_version`, `cipher_suites` or `curve_preferences`, see [Old clients](/security/#old-clients-that-cannot-be-updated) |
| `tls { verify_and_map: true }` | `-tls-client-ca`. The identity is the Common Name, else the first DNS name; nats-server matches email, DNS name, URI, then subject. **nats-server refuses a certificate that maps to no user; natsmqtt5 accepts any certificate the CA signed**, so add `-auth-rules-file` |
| users, token, JWT, `no_auth_user`, `permissions` | `-auth-nats` (see [above](#keeping-your-authentication)) |
| passwords you would rather keep in natsmqtt5 | `-auth-password-file` with `-auth-any-client-id`, and `-auth-rules-file` for permissions ([Security](/security/)) |
| `websocket {}` | `-ws-listen`, and `-ws-origin '*'` or your origins: `nats-server` accepts any browser origin by default, natsmqtt5 only its own host. The path is `/mqtt`; `nats-server` accepts any path ending in `/mqtt`, so set `-ws-path` if yours is longer |
| topics containing `*`, `>`, space or tab | `-escape-nats-wildcards`. NATS applications see `*` as `/s`, `>` as `/g`, a space as `/p` |
| topics starting with `$` | `-allow-dollar-topics '$app,$data'`, naming each first level |
| `max_ack_pending` | `-receive-maximum` (both default to 1024) |
| `reject_qos2_publish` | `-max-qos 1` is the nearest |
| `stream_replicas: 3` | `-replicas 3` |

natsmqtt5's own NATS user needs the permissions in [Security](/security/), and for the import also the JetStream API on the `$MQTT_*` streams.

### 3. Update NATS applications

| An application that | did this with nats-server | does this with natsmqtt5 |
|---|---|---|
| subscribes to MQTT topics | `a.b` | `a.b`, unchanged |
| publishes to MQTT clients at QoS 0 | plain publish | unchanged |
| reads the publisher's QoS | header `Nmqtt-Pub` | header `Mqtt5-Qos` |
| publishes at QoS 1 or 2 | into `$MQTT.msgs.a.b` with `Nmqtt-Pub` | publish `a.b` with header `Mqtt5-Qos: 1` |
| sets a retained message | into `$MQTT.rmsgs.a.b` | request `$ingest.a.b` with header `Mqtt5-Retain: 1`, broker run with `-nats-ingest` |
| counts MQTT clients in `/connz` | `mqtt_client` | `/metrics` on `-health-listen` |

A plain subscriber sees a message published with `Mqtt5-Qos` 1 or 2 twice; the second copy has `Mqtt5-Msg-Id`.

### 4. Rehearse

Start natsmqtt5 beside `nats-server` on another port **with another `-stream-prefix`** (say `REHEARSAL`) and neither migration flag, and connect a test client. Delete the `REHEARSAL` streams and buckets before moving: they hold the subjects the real ones need. Rehearsing with the real `-stream-prefix` would leave sessions and retained messages that the move then leaves as they are.

## Move without an outage

```sh
natsmqtt5 -nats nats://your-nats:4222 -subject-prefix "" \
  -persistent-sessions -max-session-expiry 720h -offline-queue-max-age 720h \
  -reconnect-catch-up -nats-mqtt-coexist
```

1. Start it beside `nats-server`, on its own address. At least one MQTT client must have connected to `nats-server` before, so that its `$MQTT_*` streams exist.
2. Point the name at it. A client moves when it next connects: its subscriptions, unacknowledged messages and unfinished QoS 2 publishes come with it, and `nats-server` forgets it.
3. A DNS change does not close connections that are open. Close them at your load balancer, restart the devices, wait, or remove the `mqtt {}` block and restart `nats-server`. In a cluster, do that one server at a time, waiting for each to be healthy: clients stay served throughout. Give `-nats` every server so natsmqtt5 fails over. With a single `nats-server`, the restart is an outage for NATS, natsmqtt5 included.
4. Keep `-nats-mqtt-coexist` until `nats stream info '$MQTT_sess'` shows no messages, or you accept that the clients still listed will start with a new session. Then remove the flag and delete the `$MQTT_*` streams.

While both run, both sides see each other's messages at their QoS, retained messages set and cleared on either side, and away sessions get what is published on the other. Connecting to natsmqtt5 with a Client Identifier that is still connected to `nats-server` disconnects that one.

What to know first:

- **It writes into `nats-server`'s `$MQTT_*` data.** A client that has moved and goes back gets a new session there and has to subscribe again.
- **A QoS 0 subscriber on `nats-server` gets another `nats-server` client's QoS 1 or 2 publish twice**, and so does a plain NATS subscriber. This ends when the publisher moves.
- A retained message cleared on `nats-server` while natsmqtt5 is not running stays on natsmqtt5 (from source, no test). Clear it there too.
- QoS 1 and 2 messages from `nats-server` clients cross one at a time. The rate has not been measured.
- natsmqtt5's NATS user needs publish on `$MQTT.>`, subscribe on `$MQTT.JSA.natsmqtt5.>`, and the JetStream API on the `$MQTT_*` streams.
- On a cluster, pass the same flags to every natsmqtt5 broker, with `-replicas 3`.

Under a steady publisher, with the subscriber and then the publisher moving, and on a cluster with the listeners then removed one server at a time, the tests lose no message at QoS 1 or 2 and repeat none at QoS 2 ([migration_coexist_load_test.go](https://github.com/taumatix/natsmqtt5/blob/main/cmd/natsmqtt5/migration_coexist_load_test.go)).

## Cut over in one step

Clients are without a broker from step 1 until step 3 finishes. Plan for the restart plus the import, which reads each queued message one at a time.

1. Remove the `mqtt {}` block and restart `nats-server` (the block cannot be reloaded). In a cluster, do every server before going on.
2. Import, once:

   ```sh
   natsmqtt5 -nats nats://your-nats:4222 -subject-prefix "" \
     -persistent-sessions -max-session-expiry 720h -offline-queue-max-age 720h \
     -import-nats-mqtt
   ```

   It exits after logging `retained=… sessions=… queued_messages=… skipped=…`, with one `not imported` line per thing it left behind. Pass the same `-stream-prefix`, `-replicas`, `-storage`, `-escape-nats-wildcards` and `-allow-dollar-topics` you will serve with. If it fails, fix the cause and run it again before starting the broker.
3. Start natsmqtt5 without `-import-nats-mqtt`.
4. Point the name at it. Clients reconnect on their own. One that resolves the name only at start-up has to be restarted.

## What the import carries over

It only reads `nats-server`'s streams.

| State | Result |
|---|---|
| Retained messages, with their QoS | Copied. Cleared topics stay cleared |
| Sessions of Clean Session 0 clients, with their subscriptions | Copied: the client gets Session Present 1 and does not need to subscribe again |
| QoS 1 and 2 messages not yet acknowledged | Delivered when the client reconnects. One that was in flight at the restart arrives again, without the DUP flag (from source, no test) |
| A QoS 2 publish still waiting for the client's PUBREL | Delivered by the import. When the client finishes the exchange, or sends the PUBLISH again, it is not delivered twice. A Clean Session 1 client's is dropped with its session |
| Will Messages | Not stored by `nats-server`; each client's next CONNECT sets its Will again |
| Clean Session 1 sessions | Nothing to copy |

## What behaves differently afterwards

| | nats-server | natsmqtt5 |
|---|---|---|
| Unacknowledged QoS 1 on a live connection | resent after `ack_wait` (30s) | resent when the client reconnects, as MQTT requires |
| `$share/group/filter` | an ordinary topic name | a shared subscription |
| Sessions | kept for ever | dropped `-max-session-expiry` after disconnecting |
| Queued messages | kept until acknowledged | dropped after `-offline-queue-max-age` |
| MQTT 5 | refused | accepted |

Live publish and subscribe at QoS 0, 1 and 2, Will Messages, a user's denied subscription (SUBACK `0x80`), TLS and WebSocket behave the same in the tests.

## Running both without `-nats-mqtt-coexist`

The two can serve one NATS server, but messages cross between them at QoS 0 and neither sees the other's sessions or retained messages.

## Going back from a one-step cut-over

Restore the `mqtt {}` block, restart, and point the name back. `nats-server` still has what it had at the cutover. Subscriptions and retained messages changed on natsmqtt5 are not copied back, and messages queued at the cutover are delivered again.

When you are sure, delete the old data: `nats stream rm '$MQTT_sess'`, and the same for `$MQTT_msgs`, `$MQTT_rmsgs`, `$MQTT_out` and `$MQTT_qos2in`.
