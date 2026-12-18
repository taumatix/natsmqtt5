## Authenticating clients

**Without the flags below the broker accepts every client that can reach its listening ports.** This applies to `-listen` and `-ws-listen`. The flags are on the main branch and not in a release yet; v1.3.0 cannot authenticate a client.

One port can take passwords and client certificates together:

```sh
natsmqtt5 -nats nats://localhost:4222 -listen :8883 -ws-listen :8084 \
  -tls-cert server.pem -tls-key server.key \
  -tls-client-ca clients-ca.pem \
  -auth-password-file passwords
```

- **Password.** `passwords` holds one `user:bcrypt-hash` line per user, as `htpasswd -nB user` prints it. A CONNECT with a User Name must carry the matching Password, or it gets `0x86`. A wrong password is refused even when the client's certificate is valid.
- **Client certificate.** A certificate signed by a CA in `-tls-client-ca` identifies the client by its Common Name, or its first DNS name when the Common Name is empty. A certificate from another CA fails the TLS handshake. The broker asks for a certificate and does not insist on one, so a client with a password can connect without it.
- **Neither** gets `0x87`.
- **Client Identifier.** A session belongs to its Client Identifier, so a client that could choose any identifier could take over another client's subscriptions and queued messages. The identifier must be the client's identity or start with the identity and a `-` (`alice`, `alice-phone`). An empty identifier is assigned `identity-<random>`. `-auth-any-client-id` lifts the rule.
- Either flag works alone. `-tls-client-ca` needs `-tls-cert`. With only `-tls-client-ca`, the User Name and Password are ignored and the certificate decides.
- The password file and the CA are read at startup. Restart the broker to change them.

Limits:

- An authenticated client can still publish and subscribe on any topic, apart from `$` topics. There is no per-topic authorization.
- A CONNECT that names an Authentication Method is refused with `0x8C`.
- Without `-tls-cert`, passwords cross the network in clear text.
- Give the broker its own NATS user with only the permissions below. They limit what the broker, and therefore all MQTT clients together, can reach in NATS.

Without these flags, make the ports reachable only by clients you trust, with a firewall, a private network or a VPN. Authentication beyond this is an open item on the [roadmap](https://github.com/taumatix/natsmqtt5/blob/main/ROADMAP.md).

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
