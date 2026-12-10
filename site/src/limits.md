## MQTT 5 coverage

All fifteen control packet types are handled. The repository has a [statement-by-statement review](https://github.com/taumatix/natsmqtt5/blob/main/CONFORMANCE.md) of the specification's 252 numbered conformance statements, with the tests that cite each one. It lists no statement as violated. It is the project's own review, so also look at the outside check.

The [Eclipse Paho MQTT 5 interoperability suite](https://github.com/taumatix/natsmqtt5/blob/main/conformance/PAHO.md) has 27 tests; 24 pass in at least one of three broker configurations. The other three expect behaviour this setup does not have:

- a subscription the broker is configured to refuse (the command has no deny list);
- a Topic Alias on a topic shorter than 8 bytes (the broker aliases only longer ones);
- one copy of a message for overlapping subscriptions (the broker sends one per subscription, which MQTT 5 allows).

QoS 2 on shared subscriptions is granted as QoS 1 unless you set `-shared-qos2`.

## Known gaps in v1.2.2

Operations:

- No authentication or authorization ([Security](/security/)).
- Stops reconnecting to NATS after a long outage ([NATS outages](/operate/#nats-outages)).
- JetStream assets are created with one replica, and a restart undoes a higher count ([JetStream storage](/operate/#jetstream-storage)).
- No metrics or health endpoint.
- No certificate reload and no WebSocket origin setting.
- The [fixed limits](/configuration/#fixed-limits), including a one-hour cap on session expiry.

Delivery:

- Without the offline queue, a client more than 2048 messages behind loses QoS 1 and 2 messages. `-close-behind-clients` disconnects it so that it knows.
- A message published straight onto NATS is not queued ([Working from NATS](/nats/#publishing-from-nats)).
- A resume reads everything queued since the client left, so a long absence on a busy broker takes longer.
- A retained message cleared on one broker can be served briefly by another after a short NATS partition. `-retained-verify-interval` bounds this.
- If reading the offline queue fails during a resume, the client gets nothing until it resumes again.
- With `-reconnect-catch-up`, some losses with no disconnect event, such as a slow consumer, wait until the session next resumes.

## Fixed but not yet released

These are on the main branch and will be in the next release:

- Sessions of a killed broker are released after about 30 s of silence, and expire on their own interval.
- The queue replay and `-reconnect-catch-up` losses above, and the position of a restarted replay is saved.
- A `-durable-publish-id-property` flag for deduplicating retried publishes.

## Versioning

natsmqtt5 follows [semantic versioning](https://semver.org/). The command's flags, their environment variables, defaults and the image name are the interface. Changed defaults are listed in the [migration notes](https://github.com/taumatix/natsmqtt5/blob/main/MIGRATION.md); read them before a minor upgrade too, since the next release changes two ([Upgrading](/operate/#upgrading)).

## Built against

v1.2.2 implements MQTT Version 5.0 (OASIS Standard, 7 March 2019), is built with Go 1.26 and the `nats.go` v1.55.0 client, and is tested with an embedded `nats-server` v2.15.2. [UPSTREAM.md](https://github.com/taumatix/natsmqtt5/blob/main/UPSTREAM.md) lists the versions the main branch tracks.
