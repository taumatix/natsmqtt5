## How MQTT maps onto NATS

| MQTT | NATS |
|---|---|
| Topic `sensors/7/temp` | Subject `mqtt.sensors.7.temp` |
| A literal `.` in a topic | `//` |
| An empty topic level | `./` or `/.`, depending on position |
| Filter wildcard `+` | `*` |
| Filter wildcard `#` | `>`, plus a subscription on the parent level |
| Shared subscription `$share/g/f` | QoS 0: a queue group. QoS 1 and 2: a JetStream consumer on the offline queue |
| MQTT 5 properties | `Mqtt5-*` headers |

`mqtt` is the default `-subject-prefix`, and the default becomes empty in v1.10 (see [MIGRATION.md](https://github.com/taumatix/natsmqtt5/blob/main/MIGRATION.md)). Brokers or applications that must not share traffic need different prefixes. With `-subject-prefix ""`, topic `a/b` is the subject `a.b`, and topics starting with `$`, `_INBOX` or `_NATSMQTT5` are refused, unless the `$` level is one you list with `-allow-dollar-topics` (see [below](#moving-from-nats-servers-mqtt-support)).

## Subscribing from NATS

```sh
nats sub 'mqtt.sensors.>'
```

Avoid `mqtt.>` for this: it also matches the broker's own storage subjects, so you see each queued message under `mqtt.$queue.sensors...`.

## Publishing from NATS

A plain publish reaches connected MQTT subscribers. Without headers it arrives as QoS 0 with no properties:

```sh
nats pub mqtt.sensors.7.temp 21.5
```

Without an `Mqtt5-Qos` header of 1 or 2 it is not stored, so a client that is away never gets it. It does not become a retained message.

With that header, a broker queues it (`-queue-plain-publishes`, on by default). Plain NATS subscribers then see the message twice, the second copy with an `Mqtt5-Msg-Id` header, and nothing tells the publisher about a refusal. All brokers must agree on the setting.

## Publishing with QoS, through a broker

Start the brokers with `-nats-ingest` and publish on the `$ingest` subject. One broker handles the message as an MQTT publish, with queueing and retention:

```sh
nats request 'mqtt.$ingest.sensors.7.temp' 21.5 -H 'Mqtt5-Qos: 1'
```

The reply has an empty body and tells you what happened:

```
Mqtt5-Msg-Id: 2c807600e0cac13c11714883
Mqtt5-Queue-Seq: 7
```

A refused message gets an `Mqtt5-Ingest-Error` header with the reason. NATS permissions on `mqtt.$ingest.>` decide who may use it.

## Topic names

By default, a topic containing a space, a tab, `*`, `>` or `DEL` is refused with Topic Name invalid (`0x90`), because a NATS subject cannot carry it safely:

```
Warning: Publish 1 failed: Topic Name invalid.
mqtt topic: invalid: contains ' ' at offset 1, which cannot be carried in a NATS subject
```

`-escape-nats-wildcards` accepts them and writes each into the subject as `/` and a letter. `nats-server`'s own MQTT listener does not understand that form, so decide before you have data.

Topics starting with `$` are refused too, unless `-restrict-dollar-topics=false`. `$retained` and `$queue` are always refused.

## Moving from nats-server's MQTT support

With `-no-subject-prefix`, a topic is the same NATS subject in both brokers, so plain NATS clients and MQTT clients keep meeting on the names they use today. The steps, the import of retained messages, sessions and queued messages, and what cannot move are on [Migrate from nats-server](/migrate/).

**`$` topics.** nats-server accepts any topic and carries `$app/x` as the subject `$app.x`. natsmqtt5 refuses topics that start with `$` when there is no prefix, because those subjects are NATS's own. List the levels your clients use:

```sh
natsmqtt5 -no-subject-prefix -allow-dollar-topics '$app,$data'
```

`NATSMQTT5_ALLOW_DOLLAR_TOPICS` does the same. A listed level skips `-restrict-dollar-topics`, and `#` and `+` subscriptions still do not match it, as MQTT 5.0 section 4.7.2 asks. `$JS`, `$KV`, `$SYS`, `$MQTT`, `$G`, `$NRG`, `$GR`, `$GW`, `$LDS`, `$SRV`, `$OBJ`, `$retained`, `$queue` and `$ingest` cannot be listed, and `_INBOX` and `_NATSMQTT5` stay refused. Allow the same subjects in the NATS permissions of the broker's user.

A shared subscription such as `$share/g/sensors/#` is not a `$` topic: only the filter after the group is checked, so it works with no prefix.
