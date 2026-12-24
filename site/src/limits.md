## MQTT 5 coverage

All fifteen control packet types are handled. The repository has a [statement-by-statement review](https://github.com/taumatix/natsmqtt5/blob/main/CONFORMANCE.md) of the specification's 252 numbered conformance statements, with the tests that cite each one. It lists no statement as violated. It is the project's own review, so also look at the outside check.

The [Eclipse Paho MQTT 5 interoperability suite](https://github.com/taumatix/natsmqtt5/blob/main/conformance/PAHO.md) has 27 tests; 24 pass in at least one of three broker configurations. The other three expect behaviour this setup does not have:

- a subscription the broker is configured to refuse (the command has no deny list);
- a Topic Alias on a topic shorter than 8 bytes (the broker aliases only longer ones);
- one copy of a message for overlapping subscriptions (the broker sends one per subscription, which MQTT 5 allows).

QoS 2 is granted on shared subscriptions; `-shared-qos2=false` grants QoS 1.

## Known gaps in v1.4.0

Operations:

- Authentication is off unless you set it, and v1.4.0 has no per-topic authorization; `-auth-rules-file` is in the next release ([Security](/security/#authorizing-clients)).
- v1.3.0 and earlier stop reconnecting to NATS after a long outage, and put JetStream assets back to one replica at every restart. Both are fixed in v1.4.0 ([NATS outages](/operate/#nats-outages), [JetStream storage](/operate/#jetstream-storage)).
- No metrics endpoint. `-health-listen` serves a health check, nothing more ([Health check](/operate/#health-check)).
- Certificates, CA, CRLs and the password file reload on SIGHUP after v1.4.0; v1.4.0 reads them at start-up only.
- The [fixed limits](/configuration/#fixed-limits). The one-hour cap on session expiry is a flag after v1.3.0.

Delivery:

- Without the offline queue, a client more than 2048 messages behind loses QoS 1 and 2 messages. `-close-behind-clients` disconnects it so that it knows.
- A message published straight onto NATS is queued only if it carries `Mqtt5-Qos: 1` or `2` ([Working from NATS](/nats/#publishing-from-nats)).
- A resume reads everything queued since the client left, so a long absence on a busy broker takes longer.
- A retained message cleared on one broker can be served briefly by another after a short NATS partition. `-retained-verify-interval` bounds this.
- If the offline queue cannot be read for 30 s during a resume, the client gets nothing from it until it resumes again.

## Versioning

natsmqtt5 follows [semantic versioning](https://semver.org/). The command's flags, their environment variables, defaults and the image name are the interface. Changed defaults are listed in the [migration notes](https://github.com/taumatix/natsmqtt5/blob/main/MIGRATION.md); read them before a minor upgrade too, since v1.3.0 changed two ([Upgrading](/operate/#upgrading)).

## Built against

v1.4.0 implements MQTT Version 5.0 (OASIS Standard, 7 March 2019), is built with Go 1.26 and the `nats.go` v1.56.0 client, and is tested with an embedded `nats-server` v2.15.3. [UPSTREAM.md](https://github.com/taumatix/natsmqtt5/blob/main/UPSTREAM.md) lists the versions the main branch tracks.
