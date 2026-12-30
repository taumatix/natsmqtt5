## The container image

`ghcr.io/taumatix/natsmqtt5` is built for `linux/amd64` and `linux/arm64`. A release such as v1.5.0 is tagged `:v1.5.0`, `:1.5.0`, `:1.5` and `:latest`. The image is distroless: no shell, no package manager, and the broker runs as a non-root user.

On SIGINT or SIGTERM the broker disconnects its clients with reason `0x8B` (Server shutting down) and logs `shut down cleanly`.

## NATS outages

**On v1.3.0 and earlier, restart the broker after a NATS outage longer than about two minutes.** v1.4.0 keeps reconnecting. Those releases keep the NATS client's default of 60 reconnection attempts per server, two seconds apart. Once they are used up it never reconnects. The process stays alive and the MQTT port still accepts connections, so a TCP health check passes, while publishes that need the queue are refused.

We tested it: after NATS was down for three minutes and came back, a QoS 1 publish got reason `0x83`, "the message could not be queued", and the log said:

```
level=WARN msg="queueing a message for disconnected sessions failed" ... error="nats: connection closed"
```

A health check that catches this publishes a QoS 1 message and checks the reason code in the PUBACK. Alerting on `nats: connection closed` in the log also works. There is no flag that changes the limit.

Shorter outages reconnect by themselves on v1.3.0 too. Messages that other brokers published in the meantime do not reach this broker's connected clients unless you set `-reconnect-catch-up`.

## Several brokers

Brokers that share a NATS server and a `-subject-prefix` act as one: a client on one reaches subscribers on all. Put any TCP load balancer in front.

To let a client resume its session on another broker, set `-persistent-sessions` on every broker, with the same `-stream-prefix`. The compose file starts two brokers this way, on ports 1883 and 1884:

```sh
NATSMQTT5_PERSISTENT_SESSIONS=true docker compose --profile cluster up -d
```

Give every broker in the fleet the same values for `-subject-prefix`, `-stream-prefix`, `-no-offline-queue` and `-queue-plain-publishes`.

If a broker is killed outright (`kill -9`, a lost machine):

- Surviving brokers publish the Wills of its clients, after the Will Delay Interval. Detection takes a few multiples of `-will-check-interval`.
- Its clients can reconnect to a survivor and resume, with `-persistent-sessions`. QoS 1 messages sent or acknowledged in the last checkpoint interval (1 s) are sent again.
- Once the broker has been silent for 30 s, the survivors release its sessions. A session with a Session Expiry Interval of 0 is deleted; any other starts its interval then.

A broker that was only cut off from NATS for that long disconnects those clients with reason `0x8E` when it returns.

A broker cut off from NATS for about twice `-will-check-interval` closes its client connections, so that a survivor can publish their Wills once. This applies while durable Wills are on, which is the default.

## Durability

With JetStream in use, QoS 1 and 2 messages for a session that is away are stored in the `MQTT5_queue` stream and delivered when it resumes, within `-offline-queue-max-age`. QoS 0 is not stored.

By default a PUBACK means the queue stored the message and the broker handed the live copy to its NATS connection. A broker killed in that instant loses the live copy. With `-durable-publish`, the PUBACK or PUBREC waits until NATS has the live copy too, at the cost of one more round trip per publish. If either step fails, or takes more than 5 s, the client gets `0x83` and may retry. A retry can leave a second copy in the queue unless you also set `-durable-publish-dedupe`.

Delivery from one broker to a subscriber connected to another still crosses core NATS, which is at most once.

The queue costs a JetStream round trip per QoS 1 or 2 publish. On an Apple M2 Pro over loopback, one client waiting for each PUBACK got about 29,000 publishes per second without the queue, 11,000 with it and 9,000 with `-durable-publish`. Your network round trip to NATS will dominate these numbers.

## JetStream storage

The broker creates these, with `-stream-prefix` `MQTT5`:

| Name | Holds | When |
|---|---|---|
| `MQTT5_retained` | retained messages | unless `-no-retained` |
| `MQTT5_queue` | queued QoS 1 and 2 messages | unless `-no-offline-queue` |
| `KV_MQTT5_share_members` | members of shared subscriptions | with the queue |
| `KV_MQTT5_wills` | Will messages, in clear text | with durable Wills |
| `KV_MQTT5_sessions` | session state | with `-persistent-sessions` |
| `KV_MQTT5_inflight` | large unacknowledged messages with no queued copy | when first needed |

All use file storage unless `-storage memory` is set, which keeps them in memory: retained messages, sessions and queued messages are then lost when the NATS server restarts, and an asset that already exists cannot change its storage until it is deleted: the command stops at start-up with `stream configuration update can not change storage type`. A new asset gets one replica, or the count of `-replicas`; an existing one keeps the count it has. On v1.3.0 and earlier there is no such flag and a restart puts every asset back to one replica, even after `nats stream edit --replicas 3` (seen on a three-server cluster). With one replica, losing the server that holds a stream loses the stream, so back up what you cannot lose.

## Without JetStream

`-no-retained` without `-persistent-sessions` runs the broker on core NATS alone. Retained messages are off. Messages for a session that is away are held in the broker's memory (`-away-buffer-messages`), are lost on restart, and a session that overflows is ended: its next connection gets Session Present 0.

## WebSocket

`-ws-listen :8083` serves MQTT over WebSocket at `/mqtt`. Clients must offer the `mqtt` subprotocol. A browser page is accepted only if its `Origin` host matches the host it connects to; any other origin gets HTTP 403. `-ws-origin app.example.com,*.example.net` (`NATSMQTT5_WS_ORIGIN`) names other hosts a page may come from, as `path.Match` patterns; `*` allows every host, which is only safe when the broker's authentication is what protects it, and the command has none. Serving the page and the broker behind one hostname needs no flag. Clients that send no `Origin` header are accepted.

## Health check

While NATS is down the broker still accepts MQTT connections, so a TCP check on `-listen` passes through an outage. `-health-listen :8084` serves `GET /healthz`: 200 while the broker is connected to NATS, 503 while it is not. The listener is plain HTTP with no authentication; bind it to an interface the checker can reach and clients cannot. The log gets a warning when the NATS connection drops and an info line when it returns.

The same listener serves `GET /metrics` in the Prometheus text format: `natsmqtt5_connected_clients{protocol="3.1"}`, `"3.1.1"` and `"5.0"` count the clients with an open connection on each protocol version. A client counts from its CONNACK until its connection closes, so a persistent session with no connection is not counted. Check the 3.1 line before you turn `-mqtt3` off.

## Upgrading

Read the [changelog](https://github.com/taumatix/natsmqtt5/blob/main/CHANGELOG.md) and [migration notes](https://github.com/taumatix/natsmqtt5/blob/main/MIGRATION.md) first.

**v1.3.0 turns on `-shared-qos2` and `-queue-plain-publishes` by default.** To keep the v1.2 behaviour, set both to `false`.

Before you upgrade from v1.2:

- If the broker's NATS user has restricted permissions, [allow `mqtt$broker.>`](/security/#nats-login-and-permissions). Without it, a broker with durable Wills closes its clients' connections.
- With durable Wills (the default) or persistent sessions, do not run a v1.2 broker beside a v1.3 one that has `-queue-plain-publishes` on: they take each other for dead. Upgrade with `-queue-plain-publishes=false`, or stop all the old brokers first.

From a 0.x release to 1.x, three defaults changed: `-durable-wills`, `-restrict-dollar-topics` and `-outbound-topic-aliases` are on.
