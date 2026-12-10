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

`mqtt` is the default `-subject-prefix`. Brokers or applications that must not share traffic need different prefixes.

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

It is not stored: a client that is away never gets it, even with an `Mqtt5-Qos: 1` header, and it does not become a retained message.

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

If publishers cannot change subject, `-queue-plain-publishes` queues ordinary publishes that carry `Mqtt5-Qos: 1` or `2`. Plain NATS subscribers then see each of those messages twice, the second copy with an `Mqtt5-Msg-Id` header, and nothing tells the publisher about a refusal. All brokers must agree on the setting.

## Topic names

By default, a topic containing a space, a tab, `*`, `>` or `DEL` is refused with Topic Name invalid (`0x90`), because a NATS subject cannot carry it safely:

```
Warning: Publish 1 failed: Topic Name invalid.
mqtt topic: invalid: contains ' ' at offset 1, which cannot be carried in a NATS subject
```

`-escape-nats-wildcards` accepts them and writes each into the subject as `/` and a letter. `nats-server`'s own MQTT listener does not understand that form, so decide before you have data.

Topics starting with `$` are refused too, unless `-restrict-dollar-topics=false`. `$retained` and `$queue` are always refused.
