## Clients are not authenticated

**The broker accepts every client that can reach its listening ports.** This applies to `-listen` and `-ws-listen`.

- User name and password in CONNECT are ignored.
- Any client can publish and subscribe on any topic, apart from `$` topics.
- Any client can take over another's session, with its subscriptions and pending messages, by using its Client Identifier.
- TLS does not check client certificates.
- A CONNECT that names an Authentication Method is refused with `0x8C`.

So:

1. Make the ports reachable only by clients you trust, with a firewall, a private network or a VPN. A proxy in front can require client certificates for you.
2. Give the broker its own NATS user with only the permissions below. They limit what the broker, and therefore all MQTT clients together, can reach in NATS.

Do not put natsmqtt5 on the public internet by itself. Authentication in the command is an open item on the [roadmap](https://github.com/taumatix/natsmqtt5/blob/main/ROADMAP.md).

If you need per-client authentication today, the v1.2.2 Go package has `Authenticator`, `Authorizer` and `Auther` hooks, which a program of your own can set. v1.3.0 removed the Go packages, so that program stays on v1.2.2.

## TLS

```sh
natsmqtt5 -nats nats://localhost:4222 \
  -listen :8883 -ws-listen :8084 \
  -tls-cert server.pem -tls-key server.key
```

Clients then connect with `mqtts://` on 8883 and `wss://` on 8084. TLS 1.2 is the minimum. One certificate serves both listeners, and a listener cannot be left in plain text while the other uses TLS. The certificate is read at startup: restart the broker to rotate it.

## NATS login and permissions

Use `-creds` for a credentials file, or `-nats-user` and `-nats-password`.

This user definition for `nats-server` was tested with v1.3.0, with the default prefixes, persistent sessions, retained messages, a shared subscription and a Will, and caused no permission violation:

```
authorization {
  users: [
    {
      user: natsmqtt5, password: change-me
      permissions: {
        publish: ["mqtt.>", "mqtt$broker.>", "$JS.API.>", "$JS.ACK.>", "$KV.>", "_INBOX.>", "_NATSMQTT5.>"]
        subscribe: ["mqtt.>", "mqtt$broker.>", "_INBOX.>", "_NATSMQTT5.>"]
        allow_responses: true
      }
    }
  ]
}
```

- If you change `-subject-prefix`, replace `mqtt` in the list.
- Brokers check that each other are alive on `mqtt$broker.>`. With `-queue-plain-publishes=false` they use a subject under `mqtt.>` instead.
- `$JS.API.>` and `$KV.>` are wider than the broker's own streams. If the account holds other JetStream data, put the broker in its own account or narrow these to the names in [JetStream storage](/operate/#jetstream-storage).

## Who else can read and write

Other NATS users in the same account matter as much as MQTT clients:

- Whoever can publish under `mqtt.>` can send messages to MQTT subscribers.
- Whoever can read `KV_MQTT5_wills` can read every client's Will; whoever can write it can have a Will published that no client set. Allow only the brokers' user on it, and on the session bucket.
- Restrict `_NATSMQTT5.>` to the brokers' user.
