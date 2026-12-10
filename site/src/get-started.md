## What you need

Docker. For the NATS-side steps, also the [`nats` command-line tool](https://github.com/nats-io/natscli).

To use a NATS server you already have, it needs JetStream enabled, or the broker needs `-no-retained` (see [Without JetStream](/operate/#without-jetstream)).

## Start NATS and the broker

```sh
docker network create mqtt
docker run -d --name nats --network mqtt -p 4222:4222 nats:2-alpine -js
docker run -d --name broker --network mqtt -p 1883:1883 \
  -e NATSMQTT5_NATS=nats://nats:4222 \
  ghcr.io/taumatix/natsmqtt5:v1.3.0
```

`docker logs broker` shows the broker listening:

```
time=2026-12-11T00:25:26.872+01:00 level=INFO msg=starting version=v1.3.0 listen=:1883 nats=...
time=2026-12-11T00:25:26.872+01:00 level=INFO msg="mqtt broker listening" addr=[::]:1883 nats=... subject_prefix=mqtt
```

## Send a message

Subscribe in one terminal, using the Mosquitto clients from their image:

```sh
docker run --rm --network mqtt eclipse-mosquitto:2 \
  mosquitto_sub -V 5 -h broker -t 'sensors/#' -v
```

Publish from another:

```sh
docker run --rm --network mqtt eclipse-mosquitto:2 \
  mosquitto_pub -V 5 -h broker -t sensors/7/temp -m 21.5
```

The subscriber prints:

```
sensors/7/temp 21.5
```

## See it from NATS

With the subscriber still running, publish on the NATS side:

```sh
nats pub mqtt.sensors.7.temp 19.0
```

The MQTT subscriber prints `sensors/7/temp 19.0`. In the other direction, `nats sub 'mqtt.sensors.>'` receives what MQTT clients publish.

Clean up with `docker rm -f broker nats && docker network rm mqtt`.

## With Docker Compose

The repository has a `compose.yaml` that starts the same pair, with the JetStream data in a volume:

```sh
curl -O https://raw.githubusercontent.com/taumatix/natsmqtt5/v1.3.0/compose.yaml
docker compose up -d
```

## Without Docker

With Go 1.26 or newer:

```sh
go install github.com/taumatix/natsmqtt5/cmd/natsmqtt5@v1.3.0
natsmqtt5 -nats nats://localhost:4222 -listen :1883
```

Next: [Configuration](/configuration/), and [Security](/security/) before you expose the port.
