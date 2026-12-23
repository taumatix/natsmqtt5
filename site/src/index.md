## What it is for

`nats-server` speaks MQTT 3.1.1, and its maintainers have [said they will not add MQTT 5](https://github.com/nats-io/nats-server/issues/3369). If your devices need MQTT 5 and your backend already runs on NATS, natsmqtt5 sits between them as a NATS client.

```
MQTT 5, 3.1.1 and 3.1 clients ──TCP, TLS or WebSocket──▶ natsmqtt5 ──▶ your NATS server
```

A message an MQTT client publishes on `sensors/7/temp` arrives on the NATS subject `mqtt.sensors.7.temp`. A NATS client that publishes on that subject reaches the MQTT subscribers of `sensors/7/temp`. The mapping is the one `nats-server` uses for its own MQTT support.

## One example

With a broker running on `localhost` ([Get started](/get-started/) takes three commands) and the Mosquitto clients installed, a session that is away still gets its QoS 1 messages:

```sh
# A client subscribes, asks the broker to keep its session for 600 s, and leaves.
mosquitto_sub -V 5 -h localhost -i meter-1 -c -x 600 -q 1 -t 'alerts/#' -E

# Something happens while it is away.
mosquitto_pub -V 5 -h localhost -t alerts/boiler -m overheated -q 1

# The client comes back.
mosquitto_sub -V 5 -h localhost -i meter-1 -c -x 600 -q 1 -t 'alerts/#' -v -C 1
```

```
alerts/boiler overheated
```

Add `-persistent-sessions` and the client may come back to a different broker, or to the same one after a restart.

## Read before you deploy

- **Authentication is off unless you set it.** Without `-auth-password-file` or `-tls-client-ca` (new in v1.4.0), every client that can reach the port may publish, subscribe and take over another client's session. v1.4.0 has no per-topic authorization; the next release adds `-auth-rules-file`. See [Security](/security/).
- **MQTT 3.1.1 and 3.1 clients connect to the same ports, with fewer features.** They get no properties, no reason codes and no server DISCONNECT; see [MQTT 3.1 and 3.1.1 clients](/limits/#mqtt-31-and-311-clients).
- **A NATS outage longer than about two minutes needs a broker restart.** See [NATS outages](/operate/#nats-outages).
- There is no clustering protocol of its own, no bridge to other MQTT brokers, no metrics endpoint and no configuration file.

The rest of the gaps are on [Limits and conformance](/limits/). These pages describe v1.4.0.
