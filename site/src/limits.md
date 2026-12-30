## MQTT 5 coverage

All fifteen control packet types are handled. The repository has a [statement-by-statement review](https://github.com/taumatix/natsmqtt5/blob/main/CONFORMANCE.md) of the specification's 252 numbered conformance statements, with the tests that cite each one. It lists no statement as violated. It is the project's own review, so also look at the outside check.

The [Eclipse Paho MQTT 5 interoperability suite](https://github.com/taumatix/natsmqtt5/blob/main/conformance/PAHO.md) has 27 tests; 24 pass in at least one of three broker configurations. The other three expect behaviour this setup does not have:

- a subscription the broker is configured to refuse (the command has no deny list);
- a Topic Alias on a topic shorter than 8 bytes (the broker aliases only longer ones);
- one copy of a message for overlapping subscriptions (the broker sends one per subscription, which MQTT 5 allows).

QoS 2 is granted on shared subscriptions; `-shared-qos2=false` grants QoS 1.

## MQTT 3.1 and 3.1.1 clients

The CONNECT names the version (`MQTT` level 4 for 3.1.1, `MQIsdp` level 3 for 3.1) and the connection keeps it. `-mqtt3=false` refuses them as releases before v1.5.0 did.

- A v5 publisher's properties are not sent to a v3 subscriber; a v3 publisher's message reaches a v5 subscriber with none. Retained messages and Will Messages are shared.
- Clean Session 0 keeps the session for `-max-session-expiry` after the connection ends. A session belongs to the Client Identifier, so a v3 client can resume a session a v5 client left, and the reverse.
- v3 has no server DISCONNECT, so where an MQTT 5 client is sent one, a v3 client's connection is closed with nothing sent. A refused publish is acknowledged and dropped; a refused SUBSCRIBE is SUBACK `0x80`.
- A refused CONNECT gets one of the six v3 return codes. An empty Client Identifier needs Clean Session 1 in 3.1.1, and 3.1 refuses it. Identifiers over 23 characters are accepted.
- `$share/` subscriptions work for v3 clients as they do for v5.

The README has the full list.

## Known gaps in v1.5.0

Operations:

- Authentication is off unless you set it, and per-topic authorization needs `-auth-rules-file` ([Security](/security/#authorizing-clients)).
- v1.3.0 and earlier stop reconnecting to NATS after a long outage, and put JetStream assets back to one replica at every restart. Both are fixed in v1.4.0 ([NATS outages](/operate/#nats-outages), [JetStream storage](/operate/#jetstream-storage)).
- One metric. `-health-listen` serves a health check and `/metrics` with the number of connected clients per protocol version, and nothing else: no message rates, queue depths or session counts ([Health check](/operate/#health-check)).
- Certificates, CA, CRLs, the password file and the rules file reload on SIGHUP since v1.5.0; v1.4.0 reads them at start-up only. An open connection is not re-checked against a new CRL.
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

v1.5.0 implements MQTT Version 5.0 (OASIS Standard, 7 March 2019), is built with Go 1.26 and the `nats.go` v1.56.0 client, and is tested with an embedded `nats-server` v2.15.3. [UPSTREAM.md](https://github.com/taumatix/natsmqtt5/blob/main/UPSTREAM.md) lists the versions the main branch tracks.
