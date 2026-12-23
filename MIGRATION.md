# MQTT 3.1 and 3.1.1 clients are accepted by default

Before this change a CONNECT of protocol level 3 or 4 got CONNACK `0x84` and the connection was closed;
the broker spoke MQTT 5 only. Now it accepts them, and `-mqtt3=false` (`NATSMQTT5_MQTT3=false`,
`Options.PinAcceptMQTT3: Ptr(false)`) gives the old answer.

You are affected if something relied on the refusal: a client that tried 3.1.1 first and fell back to 5
on `0x84` now stays on 3.1.1 and loses properties, reason codes and the other v5 features, and a
deployment that uses the refusal to keep old clients off needs the flag. A client that already speaks
MQTT 5 sees no difference. With Authenticator and Authorizer configured, a v3 client goes through both
as any client does; a refusal reaches it as a v3 return code (4 for bad credentials, 5 for not
authorized, 3 for anything else) instead of a reason code.

Nothing else changes, and nothing is stored differently: a session belongs to the Client Identifier and
can be resumed by a client of either version.

# Migrating from v1.2 to v1.3.0

v1.3.0 turns two flags on by default, both opt-in since v1.2.0. A deployment that set neither
behaves differently after the upgrade.

| Flag | Environment | v1.2 default | v1.3.0 default |
|---|---|---|---|
| `-shared-qos2` | `NATSMQTT5_SHARED_QOS2` | `false` (QoS 1 granted) | `true` |
| `-queue-plain-publishes` | `NATSMQTT5_QUEUE_PLAIN_PUBLISHES` | `false` | `true` |

Set a flag or its variable to `false` to keep the v1.2 behaviour.

v1.3.0 also removes the Go packages. A program that imports `github.com/taumatix/natsmqtt5`, or its
`packet`, `topic` or `scram` packages, should stay on v1.2.2.

**What changes with `-shared-qos2` on.** A QoS 2 request on a `$share/` filter is granted QoS 2 in the
SUBACK, not QoS 1, and members are sent QoS 2 through the four-step exchange. A shared QoS 1 message
held for a dead session stays held for as long as that session lasts instead of going back to the
group after the AckWait. With `-persistent-sessions` the brokers read the session records every 10 s.

**What changes with `-queue-plain-publishes` on.**

- A plain NATS subscriber sees a queued message twice: the original without `Mqtt5-Msg-Id`, then the
  broker's copy with one.
- The broker liveness subject moves from `<prefix>.$broker.<id>.ping` to `<prefix>$broker.<id>.ping`.
  Restricted NATS permissions must allow `<prefix>$broker.>` for both publish and subscribe. Without
  it, brokers with durable Wills (the default) close their clients' connections.
- **Rolling upgrades.** Brokers on the two sides of this change do not see each other's liveness
  pings. With durable Wills or persistent sessions, a v1.2 broker and a v1.3 broker sharing a bucket
  take each other's sessions and Wills for dead.
- Brokers sharing a `-subject-prefix` must agree on the setting.

## Checklist before you upgrade

1. If the broker's NATS user has restricted permissions, add `<prefix>$broker.>` to its publish and
   subscribe lists.
2. On v1.2, set both flags to what you run today.
3. Upgrade to v1.3.0. Both settings behave as before.
4. Turn the flags on when you want the new behaviour. With durable Wills or persistent sessions,
   stop every broker before starting them with `-queue-plain-publishes` on.

# Migrating from v0.x to v1.0.0

v1.0.0 flips the default of three options, all of which were deprecated in v0.14.0. The Go module
path is unchanged (`github.com/taumatix/natsmqtt5`, no `/v2`), and no exported identifier was
removed: the behaviour differs only for a deployment that left these options unset. A deployment
that pinned all three on v0.14.0 changes nothing.

| Option | v0.x default | v1.0.0 default | Keep the old behaviour with |
|---|---|---|---|
| Durable Wills | off | on whenever JetStream is in use | `Options.PinDurableWills: natsmqtt5.Ptr(false)`, `-durable-wills=false` |
| Restricting `$` topics | off | on | `Options.PinRestrictDollarTopics: natsmqtt5.Ptr(false)`, `-restrict-dollar-topics=false` |
| Outbound topic aliases | off | on | `Options.PinOutboundTopicAliases: natsmqtt5.Ptr(false)`, `-outbound-topic-aliases=false` |

A pin beats the plain option (`DurableWills`, `RestrictDollarTopics`, `OutboundTopicAliases`) when
both are set. Because the defaults are now on, the plain bools can no longer say "off": a Go
program that wrote `DurableWills: false` (or left it out) to mean off must use the pin. The binary
takes the same settings from `NATSMQTT5_DURABLE_WILLS`, `NATSMQTT5_RESTRICT_DOLLAR_TOPICS` and
`NATSMQTT5_OUTBOUND_TOPIC_ALIASES`; a variable or flag set either way pins, and one left out leaves
the v1.0.0 default. The INFO line v0.14.0 logged for unpinned options, and the WARN on the first `$`
topic use, are gone.

## Durable Wills on by default

**What changes.** Every connection's Will Message is also written to the `<StreamPrefix>_wills`
JetStream key-value bucket, so that the Will of a broker killed outright is published by a
surviving one. The Will's payload sits in that bucket in clear text.

**Who is affected.** Deployments that use JetStream and whose clients send Wills. They gain the bucket, one write per connection with a Will, the
liveness pings between brokers, and the need to give the bucket the same access control as the
session bucket. A broker that cannot reach NATS for about twice `WillCheckInterval` now closes its
clients (so that a survivor can publish their Wills exactly once) where before it kept serving them. Deployments with no Wills notice nothing beyond the bucket existing.

**Keep the old behaviour.** `Options.PinDurableWills: natsmqtt5.Ptr(false)`, or `-durable-wills=false`.

## Restricting `$` topics by default

**What changes.** A PUBLISH or Will on a topic starting with `$` is refused with Topic Name invalid
(0x90), and a subscription to one with Topic Filter invalid (0x8F). `$share/...` stays allowed
unless the filter inside it starts with `$`. `$retained` and `$queue` are refused today and
stay refused.

**Who is affected.** Applications that use `$app/...`, `$SYS/...` or any other `$` namespace as
ordinary topics. Their publishes and subscriptions fail after the upgrade. A subscription a
persistent session stored earlier is dropped on resume.

**Keep the old behaviour.** `Options.PinRestrictDollarTopics: natsmqtt5.Ptr(false)`, or
`-restrict-dollar-topics=false`.

## Outbound topic aliases on by default

**What changes.** A client that offers a Topic Alias Maximum in its CONNECT is sent Topic Aliases:
a topic of 8 bytes or more that repeats goes out as an alias with an empty name, up to the client's
maximum. Packets get smaller; a resend after a reconnect carries the full name.

**Who is affected.** Clients that advertise a Topic Alias Maximum but handle incoming aliases
badly (an MQTT 5 client is required to handle them, and one that does not is broken against any
other broker that sends them). Clients that offer no maximum see no change.

**Keep the old behaviour.** `Options.PinOutboundTopicAliases: natsmqtt5.Ptr(false)`, or
`-outbound-topic-aliases=false`.

## Checklist before you upgrade

1. On v0.14.0 or later, pin all three options to what you run today.
2. Upgrade to v1.0.0; nothing should change.
3. Unpin one option at a time when you want the new behaviour.

Without step 1, the pins above restore the old behaviour in one line each after the upgrade.
