## Authenticating clients

**Without the flags below the broker accepts every client that can reach its listening ports.** This applies to `-listen` and `-ws-listen`. The flags are new in v1.4.0; v1.3.0 and earlier cannot authenticate a client.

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
- SIGHUP re-reads the password file and the CA without dropping clients ([Reloading](#reloading-the-files)), and `-tls-client-crl` and `-tls-client-ocsp` refuse revoked certificates ([Revoked certificates](#revoked-client-certificates)). Both are new in v1.5.0.

Limits:

- Without `-auth-rules-file` (new in v1.5.0, see [below](#authorizing-clients)), an authenticated client can publish and subscribe on any topic, apart from `$` topics.
- A CONNECT that names an Authentication Method is refused with `0x8C`.
- Without `-tls-cert`, passwords cross the network in clear text.
- Give the broker its own NATS user with only the permissions below. They limit what the broker, and therefore all MQTT clients together, can reach in NATS.

Without these flags, make the ports reachable only by clients you trust, with a firewall, a private network or a VPN. Authentication beyond this is an open item on the [roadmap](https://github.com/taumatix/natsmqtt5/blob/main/ROADMAP.md).

## Authorizing clients

`-auth-rules-file` is new in v1.5.0; v1.4.0 has no per-topic authorization.

`-auth-rules-file rules` says which topics each identity may publish to and subscribe to, and which Client Identifiers it may use. It needs `-auth-password-file` or `-tls-client-ca`. Once it is given, anything not granted is denied, so an identity with no block can connect and do nothing. Grants only add up; there are no deny lines.

```
# Blank lines and lines starting with # are skipped.
identity bridge-hq
  publish    site/%u/#
  subscribe  commands/%u/+  shared/#
  clientid   bridge-hq-

identity bob
  readwrite  chat/#

identity *
  subscribe  announcements/#
```

- `identity NAME` opens a block. NAME is a password user or a certificate's Common Name (else first DNS name), compared as one string: `ops@example.com` is a name like any other. Quote a name with spaces. An unquoted `*` is every identity.
- `publish`, `subscribe` and `readwrite` take topic filters. `%u` is the identity, `%c` the Client Identifier, `%%` a `%`. A rule whose `%u` or `%c` value is empty or holds `+`, `#` or `/` grants nothing.
- A publish is allowed when the topic matches a granted filter. A subscribe is allowed when a granted filter **covers** the requested one: `sensors/#` covers `sensors/a/+`, `sensors/+` does not cover `sensors/#`, and `#` needs a grant of `#`. A shared subscription is checked on the filter under `$share/group/`. A Will is checked as a publish at CONNECT.
- A denied publish gets `0x87` in the PUBACK or PUBREC, a denied filter `0x87` in the SUBACK.
- `clientid` lists prefixes and `clientid-exact` whole identifiers an identity may use, with `%u` for the identity. If the identity's block or the `*` block lists any, they replace the default of the identity or `identity-` and a suffix. `-auth-any-client-id` overrides them.

A session belongs to its Client Identifier, so an identity that may use an identifier can resume the session under it. The broker refuses to start, and refuses a reload, when two identities it knows (block names and password users) could use the same identifier. It cannot see a certificate identity that has no block: have the CA issue only the Common Names you intend, give each identity a prefix no other identity's identifiers start with, and do not issue a certificate whose Common Name is a password user's name, since the rules treat the two as the same identity.

A Mosquitto bridge's `remote_clientid` defaults to `name.hostname` ([mosquitto.conf](https://mosquitto.org/man/mosquitto-conf-5.html)). For a bridge connection named `hq` with a certificate whose Common Name is `bridge-hq`:

```
identity bridge-hq
  publish    site/#
  subscribe  commands/#
  clientid   hq.
```

Home Assistant generates a client ID unless one is set under *Other settings* of the broker ([docs](https://www.home-assistant.io/integrations/mqtt/)), so a prefix cannot match it. Set the Client ID and list a prefix that covers it:

```
identity ha-home
  readwrite  ha/%u/#
  clientid   homeassistant-
```

`kill -HUP` re-reads the rules file along with the TLS files and the password file. A subscription or Will the new rules no longer grant is removed from connected sessions without closing the connection. A file that does not parse changes nothing. Identifier rules apply to the next CONNECT; a client that is connected keeps its identifier.

## Managing clients while the broker runs

Not in v1.7.0; it is on `main` and in `ghcr.io/taumatix/natsmqtt5:main`.

`-admin-listen` serves an HTTP API that creates, changes and deletes password, certificate and anonymous clients, each with its own Client Identifiers and topic filters. Definitions are kept in JetStream, so every broker on the NATS server applies a change without a restart. Turning it on turns authentication on.

```sh
openssl rand -hex 24 > admin-token
natsmqtt5 -nats nats://localhost:4222 -admin-listen 127.0.0.1:8090 -admin-token-file admin-token

curl -H "Authorization: Bearer $(cat admin-token)" -X PUT localhost:8090/v1/clients/sensor-1 \
  -d '{"password": {"value": "change-me"}, "publish": ["site/%u/#"]}'
```

The [README](https://github.com/taumatix/natsmqtt5#managing-clients-while-the-broker-runs) lists the fields, what each change does to connected clients, and what to protect in NATS.

On Kubernetes, `-clients-kubernetes` takes the same definitions from `MQTTClient` resources and the Secrets they name. The [README](https://github.com/taumatix/natsmqtt5#clients-as-kubernetes-resources) has the CRD, the permissions and an example.

## TLS

```sh
natsmqtt5 -nats nats://localhost:4222 \
  -listen :8883 -ws-listen :8084 \
  -tls-cert server.pem -tls-key server.key
```

Clients then connect with `mqtts://` on 8883 and `wss://` on 8084. TLS 1.2 is the minimum unless you lower it. One certificate serves both listeners, and a listener cannot be left in plain text while the other uses TLS. Send the process SIGHUP to rotate the certificate without a restart ([Reloading](#reloading-the-files); new in v1.5.0).

## Old clients that cannot be updated

New in v1.7.0. A device that only speaks TLS 1.0 or 1.1, RSA key exchange or 3DES fails the handshake by default. `-tls-min-version`, `-tls-cipher-suites`, `-tls-allow-insecure-cipher-suites` and `-tls-curves` change what both listeners accept. For TLS 1.0 with RSA key exchange:

```sh
natsmqtt5 -tls-cert server.pem -tls-key server.key \
  -tls-min-version 1.0 -tls-allow-insecure-cipher-suites \
  -tls-cipher-suites default,TLS_RSA_WITH_AES_128_CBC_SHA
```

- `-tls-cipher-suites` replaces the default list; the word `default` in it stands for that list. It takes [Go's names](https://pkg.go.dev/crypto/tls#pkg-constants). TLS 1.3 suites cannot be chosen and stay on.
- A weak setting is open to every client on these listeners. A client that also offers a current suite is given the current one.
- `TLS_RSA_*` and `TLS_ECDHE_RSA_*` suites need an RSA certificate; `TLS_ECDHE_ECDSA_*` need an ECDSA one.
- A TLS 1.2 client that offers only SHA-1 signatures, or no list of them, fails with `ECDHE` suites. Set `GODEBUG=tlssha1=1` in the broker's environment to accept it.
- SSLv3, finite-field DHE, CCM and PSK are not available. Put a TLS terminator in front for a client that needs one.
- nats-server's `cipher_suites`, `allow_insecure_cipher_suites`, `curve_preferences` and `min_version` map to these flags, with the same suite and curve names.

## Reloading the files

New in v1.5.0. `kill -HUP <pid>` re-reads the server certificate and key, the client CA, the CRLs and the password file. New handshakes on both listeners use the new files, and connected clients stay connected. All files are parsed before any is installed: if one fails, the log has an error line starting `reload failed` and the broker keeps the old files. A user or CA that you remove cannot connect again, but a connection it already has stays up until it ends. Windows has no SIGHUP.

## Revoked client certificates

New in v1.5.0. Both checks run in the handshake of a client that presents a certificate and need `-tls-client-ca`. A connection that is already open is not checked again.

- `-tls-client-crl` takes PEM or DER CRLs. Each must be signed by a CA in `-tls-client-ca`. Every certificate below the root needs a CRL from its issuer, or it is refused. A CRL past its `NextUpdate` refuses the certificates it covers, unless `-tls-client-crl-stale allow`. The broker never downloads a CRL: replace the file and send SIGHUP. Delta CRLs and CRLs with an Issuing Distribution Point are not supported.
- `-tls-client-ocsp` asks the responder in the certificate's Authority Information Access extension, over `http` or `https`, without following redirects, reading at most 128 KiB, in at most `-tls-client-ocsp-timeout` (5s). Answers are cached until their `NextUpdate`. With no definite answer the certificate is refused, or accepted with `-tls-client-ocsp-soft-fail`; a revoked answer always refuses. This is an outbound request to a URL the certificate names, so use it only with a CA you trust.

## NATS login and permissions

Use `-creds` for a credentials file, or `-nats-user` and `-nats-password`.

For a NATS server that asks for a client certificate (`verify` or `verify_and_map`), use `-nats-tls-cert` and `-nats-tls-key`; `-nats-tls-ca` names the CA of the server's certificate when the system does not trust it. The files are read again each time the broker connects to NATS, so a renewed certificate needs no restart and no SIGHUP. These three flags are new in v1.6.0.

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
- With no prefix, allow the topics your clients use in place of `mqtt.>`. The liveness subject is `_NATSMQTT5.broker.>`, already covered by `_NATSMQTT5.>`.
- Brokers check that each other are alive on `mqtt$broker.>`. With `-queue-plain-publishes=false` they use a subject under `mqtt.>` instead.
- `$JS.API.>` and `$KV.>` are wider than the broker's own streams. If the account holds other JetStream data, put the broker in its own account or narrow these to the names in [JetStream storage](/operate/#jetstream-storage).

## Who else can read and write

Other NATS users in the same account matter as much as MQTT clients:

- Whoever can publish under `mqtt.>` can send messages to MQTT subscribers.
- Whoever can read `KV_MQTT5_wills` can read every client's Will; whoever can write it can have a Will published that no client set. Allow only the brokers' user on it, and on the session bucket.
- Restrict `_NATSMQTT5.>` to the brokers' user.
