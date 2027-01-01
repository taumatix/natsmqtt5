# natsmqtt5

An MQTT v5.0 broker that uses an existing NATS server as its messaging core. MQTT 3.1.1 and 3.1
clients connect to the same ports.

Documentation: https://natsmqtt5.taumatix.dev

`nats-server` speaks MQTT 3.1.1 and [will not be adding v5][issue3369]: "we don't
want to own the ongoing maintenance cost for the *massive* API surface increase
that comes with MQTT 5 at this time." This is the other option raised in that
thread: a separate broker that keeps NATS as the messaging engine. You point it
at the NATS cluster you already run instead of deploying a second message bus.

[issue3369]: https://github.com/nats-io/nats-server/issues/3369

> **Built against:** MQTT 5.0 (OASIS, 2019-03-07). The latest release, v1.7.0, is built with `nats.go`
> v1.56.0 and tested against `nats-server` v2.15.3; [UPSTREAM.md](UPSTREAM.md) has what `main` tracks.
> Since v1.3.0 natsmqtt5 is only a program; code that imports its Go packages stays on v1.2.2.
> Since v0.9.1 this
> module needs **Go 1.26** ([#11](https://github.com/taumatix/natsmqtt5/issues/11)). Go 1.25 left
> upstream security support on 2026-08-19, and both NATS releases declare `go 1.26.0`. Holding the
> floor had kept `golang.org/x/crypto` below the fix for two `x/crypto/ssh` DoS advisories
> ([GO-2026-6354][g54], [GO-2026-6355][g55]). See
> [CHANGELOG.md](CHANGELOG.md) for what each release changed under you,
> [CONFORMANCE.md](CONFORMANCE.md) for a statement-by-statement review against the MQTT 5
> specification, and [ROADMAP.md](ROADMAP.md) for where the broker knowingly does not yet conform,
> in the order it will be fixed.

[g54]: https://pkg.go.dev/vuln/GO-2026-6354
[g55]: https://pkg.go.dev/vuln/GO-2026-6355

Already using `nats-server`'s MQTT? [Migrate from nats-server](https://natsmqtt5.taumatix.dev/migrate/)
keeps your clients' addresses, sessions and retained messages.

```
MQTT 5, 3.1.1, 3.1 ──TCP/TLS/WS──▶ natsmqtt5 ──▶ your existing NATS server
                             (a NATS client, not a fork)
```

## What it does

- **Speaks MQTT v5 to clients** (and 3.1.1 and 3.1, below). All fifteen control packets, all 27 properties.
  Tested with the [Eclipse Paho v5][paho] client over a real socket, and with the Eclipse Paho
  interoperability suite, which runs on every pull request ([conformance/PAHO.md](conformance/PAHO.md)).
- **Accepts MQTT 3.1.1 and 3.1 clients on the same listeners.** The CONNECT names the version
  and the connection keeps it, so Home Assistant, mosquitto bridges and embedded devices can share
  a broker with MQTT 5 clients, and each sees the other's messages and retained messages. See
  [MQTT 3.1 and 3.1.1 clients](#mqtt-31-and-311-clients).
- **Uses NATS for everything underneath.** Topics become NATS subjects,
  subscriptions become NATS subscriptions, shared subscriptions become NATS
  queue groups, retained messages live in a JetStream stream.
- **Interoperates on the subject level.** The topic-to-subject mapping is
  byte-for-byte the one `nats-server` uses for its own MQTT support, so
  `sensors/7/temp` lands on `mqtt.sensors.7.temp` either way. A NATS-native
  publisher reaches MQTT subscribers and vice versa, with no bridge.
- **Scales horizontally by adding brokers.** Two brokers against one NATS server
  are one logical broker: a client on either reaches subscribers on both.
- **Keeps sessions across brokers, if you ask it to.** With
  `-persistent-sessions`, a client that reconnects with Clean Start 0 resumes its
  subscriptions on a broker that has never served it, and after a restart. Off
  by default; see [Persistent sessions](#persistent-sessions).
- **Queues messages for a client that is away.** QoS 1 and 2 messages
  published while a session is disconnected are delivered when it resumes, as
  MQTT 5 requires. On by default whenever JetStream is in use; see
  [Offline queue](#offline-queue).
- **Speaks MQTT over WebSocket as well as TCP and TLS.** `-ws-listen` turns it
  on; see [MQTT over WebSocket](#mqtt-over-websocket).

[paho]: https://github.com/eclipse/paho.golang

## Install

As a container, against a NATS server you already run:

```sh
docker run --rm -p 1883:1883 \
  -e NATSMQTT5_NATS=nats://your-nats-server:4222 \
  ghcr.io/taumatix/natsmqtt5:v1.7.0
```

Images are published for `linux/amd64` and `linux/arm64` on every release, as
`:v1.7.0`, `:1.7.0`, `:1.7` and `:latest`. They are built from
[distroless/static][distroless], so there is no shell and no package manager in
them, and the broker runs as a non-root user.

If you have no NATS server yet, [compose.yaml](compose.yaml) starts one with
JetStream enabled and the broker in front of it:

```sh
curl -O https://raw.githubusercontent.com/taumatix/natsmqtt5/v1.7.0/compose.yaml
docker compose up -d
mosquitto_pub -V 5 -h localhost -p 1883 -t sensors/7/temp -m 21.5
```

Every flag has an environment variable twin: upper-case, `-` becomes `_`,
behind a `NATSMQTT5_` prefix, so `-subject-prefix` is
`NATSMQTT5_SUBJECT_PREFIX`. An explicit flag beats the environment. Run
`docker run --rm ghcr.io/taumatix/natsmqtt5:v1.7.0 -h` for the full list. `ghcr.io/taumatix/natsmqtt5:main` is built from the tip of `main` on every merge, for trying a change before its release.

[distroless]: https://github.com/GoogleContainerTools/distroless

As a binary:

```sh
go install github.com/taumatix/natsmqtt5/cmd/natsmqtt5@v1.7.0
natsmqtt5 -nats nats://localhost:4222 -listen :1883
```

`go install` requires Go 1.26 or newer (v0.8.0 and earlier build on Go 1.25). The broker needs a
NATS server with JetStream enabled (or `-no-retained` / `NATSMQTT5_NO_RETAINED=true` to run without
it).

## Authenticating clients

**With the NATS server.** `-auth-nats` has the NATS server authenticate each MQTT client, as its own MQTT
support does: user and password, token, a bearer JWT as the password, auth callout (not tested) and
`no_auth_user`, with the user's publish and subscribe permissions, `deny` entries included. Only users of
the broker's own account connect. Each MQTT client holds one NATS connection open, so that withdrawing the
credential disconnects it. A user with restricted permissions needs publish on `$SYS.REQ.USER.INFO` and
subscribe on `_INBOX.>`. It does not go with the other authentication flags below.

**Without the flags below the broker accepts every client that can reach its listening port.** That
applies to `-listen` and `-ws-listen`, and the flags are new in v1.4.0
(v1.3.0 and earlier have no way to authenticate a client).

`-auth-password-file` and `-tls-client-ca` can be used together, and one port then takes both kinds of
client:

```sh
natsmqtt5 -nats nats://localhost:4222 -listen :8883 -ws-listen :8084 \
  -tls-cert server.pem -tls-key server.key \
  -tls-client-ca clients-ca.pem \
  -auth-password-file passwords
```

- **Password.** `passwords` has one `user:bcrypt-hash` line per user, the form `htpasswd -nB user`
  prints. A CONNECT with a User Name must carry the matching Password, or it gets `0x86 Bad User Name or
  Password`. A client that sends a wrong password is refused even if its certificate is valid.
- **Client certificate.** A client may present a certificate signed by a CA in `-tls-client-ca`. Its Common
  Name (or first DNS name, if the Common Name is empty) is the identity. A certificate from any other CA
  fails the TLS handshake. The server asks for a certificate but does not require one, so a client with a
  password can connect without it.
- **Neither** gets `0x87 Not authorized`.
- **Client Identifier.** A session belongs to its Client Identifier, so a client that could pick any
  identifier could take over another client's subscriptions and queued messages. A client must use its
  identity as the identifier or start it with the identity and a `-` (`alice`, `alice-phone`). An empty
  identifier is assigned `identity-<random>`. `-auth-any-client-id` lifts this.
- Either flag alone works too. `-tls-client-ca` needs `-tls-cert`. With only `-tls-client-ca`, a
  User Name and Password in CONNECT are ignored and the certificate decides.
- **Reloading.** `kill -HUP <pid>` re-reads the server certificate and key, the client CA, the CRLs and
  the password file; see [Reloading without a restart](#reloading-without-a-restart).
- **Revoked certificates.** `-tls-client-crl` and `-tls-client-ocsp` refuse a client certificate that
  was revoked; see [Revoking client certificates](#revoking-client-certificates).

### Reloading without a restart

Send the process SIGHUP and it re-reads `-tls-cert` and `-tls-key`, `-tls-client-ca`,
`-tls-client-crl`, `-auth-password-file` and `-auth-rules-file`. This is a rotation, not a restart: clients that are
connected stay connected.

- New handshakes, on `-listen` and on `-ws-listen`, use the new certificate and CA from the moment the
  reload finishes. A connection that is already open keeps the session it negotiated.
- Everything is parsed first and installed together. If any file is missing, malformed, or a
  certificate does not match its key, nothing changes: the log has an error line starting
  `reload failed` that names the flag, and the broker keeps serving the old files.
- A user removed from the password file, or a CA removed from the bundle, cannot connect again, but a
  connection that user already has stays up until it ends. There is no flag to close it.
- The log says `reloading` when the signal arrives and `reloaded` after each successful pass.
- The rules file is parsed like the others, and a subscription or Will the new rules no longer grant is removed from
  connected sessions without closing the connection (the client is not told which filters it lost).
- Windows has no SIGHUP, so there the files are read at start-up only.
- Changing a flag or an environment variable still needs a restart.

### Revoking client certificates

Both checks run in the TLS handshake of a client that presents a certificate, on `-listen` and
`-ws-listen`, and both need `-tls-client-ca`. A client that sends no certificate is not affected. A
connection that is already open is not checked again, so revoking a certificate ends nothing until the
client reconnects.

- **CRL.** `-tls-client-crl crl1.pem,crl2.der` (PEM or DER, several CRLs per PEM file allowed). The
  broker refuses a certificate whose serial number is listed (RFC 5280, section 5). Each CRL must be signed
  by a certificate in `-tls-client-ca`, or the command will not start. Each certificate in the chain
  below the root needs a CRL from its issuer: with a CRL configured, a missing one refuses the
  certificate instead of letting it through. Delta CRLs and CRLs with an Issuing Distribution Point
  are rejected at load. A CRL past its `NextUpdate` refuses the certificates it covers, which
  `-tls-client-crl-stale allow` turns off; the broker does not fetch CRLs itself, so replace the file
  and send SIGHUP before it expires.
- **OCSP.** `-tls-client-ocsp` asks the responder named in the certificate's Authority Information Access
  extension (RFC 6960), with a POST, once per handshake. Only `http` and `https` URLs are used (the first three),
  redirects are not followed, a response may be at most 128 KiB, and a request takes at most
  `-tls-client-ocsp-timeout` (5s). The response signature is checked against the certificate's
  issuer. A good or revoked answer is cached until its `NextUpdate`, so a certificate revoked after a
  good answer is accepted until that answer expires. By default a certificate is refused when no definite
  answer comes (no responder in the certificate, responder down or slow, bad signature, status unknown).
  `-tls-client-ocsp-soft-fail` accepts it instead; a revoked answer is refused either way. Only the
  leaf is asked about. The broker makes this outbound request to a URL the client's certificate
  contains, so use it only with a CA whose certificates you trust to name their own responder.
  For a deployment that cannot reach responders, `-tls-client-crl` needs no network.
- With both flags a certificate has to pass both.

What this does not do: a CONNECT that asks for Enhanced Authentication is still refused with `0x8C Bad
authentication method`. Passwords sent without `-tls-cert` cross the network in clear text. NATS permissions
on the broker's NATS user apply to the broker as a whole, not to individual MQTT clients. By itself this
leaves every authenticated client free to publish and subscribe anywhere; `-auth-rules-file` below narrows
that. Tracked in [ROADMAP.md](ROADMAP.md).

### Old clients that cannot be updated

The listeners take TLS 1.2 or later with Go's default cipher suites. Four flags change that, on `-listen`
and `-ws-listen` together:

| Flag | Value |
|---|---|
| `-tls-min-version` | `1.0`, `1.1`, `1.2` (default) or `1.3` |
| `-tls-cipher-suites` | Comma-separated [Go suite names](https://pkg.go.dev/crypto/tls#pkg-constants) for TLS 1.0 to 1.2. It replaces the default list; the word `default` in it stands for that list. TLS 1.3 suites cannot be chosen and stay on |
| `-tls-allow-insecure-cipher-suites` | Needed to name a suite Go lists as insecure: RSA key exchange (`TLS_RSA_*`), 3DES, RC4, CBC-SHA256 |
| `-tls-curves` | `CurveP256`, `CurveP384`, `CurveP521`, `X25519`, `X25519MLKEM768`, `SecP256r1MLKEM768`, `SecP384r1MLKEM1024` |

For a device that only speaks TLS 1.0 with RSA key exchange:

```sh
natsmqtt5 -tls-cert server.pem -tls-key server.key \
  -tls-min-version 1.0 -tls-allow-insecure-cipher-suites \
  -tls-cipher-suites default,TLS_RSA_WITH_AES_128_CBC_SHA
```

- A weak suite or version is open to every client that connects to these listeners. A client that also offers a
  current suite is given the current one.
- `TLS_RSA_*` and `TLS_ECDHE_RSA_*` suites need an RSA certificate in `-tls-cert`; `TLS_ECDHE_ECDSA_*` need an
  ECDSA one.
- A TLS 1.2 client that offers only SHA-1 signatures, or sends no list of them, fails with `ECDHE` suites
  even when the suite is listed. Start the broker with `GODEBUG=tlssha1=1` in its environment to accept it.
- There is no SSLv3, finite-field DHE, CCM or PSK. A client that needs one of those needs a TLS terminator in
  front of the broker.
- Coming from nats-server's `mqtt { tls { ... } }`: `cipher_suites`, `allow_insecure_cipher_suites`,
  `curve_preferences` and `min_version` are these four flags, with the same suite and curve names.

### Authorizing clients

`-auth-rules-file rules` says which topics each identity may publish to and subscribe to, and which Client
Identifiers it may use. It needs `-auth-password-file` or `-tls-client-ca`, because rules belong to an
identity. Once the flag is given **everything not granted is denied**: an identity with no block can
connect and do nothing. There are no deny rules; grants only add up.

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

- `identity NAME` opens a block. NAME is the user name of a password user or the Common Name (else first DNS
  name) of a certificate, compared as a whole string: `ha-bridge-01` and `ops@example.com` are each one
  name, and nothing splits at `@` or `.`. Quote a name with spaces (`identity "Home Assistant"`). An
  unquoted `*` is every identity; a quoted `"*"` is a user called `*`.
- `publish`, `subscribe` and `readwrite` (both) take one or more topic filters. `+` and `#` work as in MQTT.
  `%u` is the identity, `%c` the Client Identifier and `%%` a `%`. If the identity or identifier holds
  `+`, `#` or `/`, or is empty, a rule using it grants nothing, so a client cannot choose an identifier that
  widens its own rule.
- A publish is allowed when the Topic Name matches a granted filter. A **subscribe is allowed when a granted
  filter covers the filter asked for**: every topic the request could match must be inside the grant.
  `sensors/#` covers `sensors/a/+` and `sensors`; `sensors/+` does not cover `sensors/#`, and a request for
  `#` needs a grant of `#`. For `$share/group/filter` the filter under it is checked. A Will Message is checked
  as a publish when the client connects, and a denied one refuses the CONNECT with `0x87`.
- A denied publish gets `0x87` in its PUBACK or PUBREC (QoS 0 is dropped), a denied filter `0x87` in the
  SUBACK.
- `clientid` lists prefixes and `clientid-exact` whole identifiers the identity may use; `%u` is the identity.
  If the identity's block or the `*` block has any, they **replace** the default of "the identity or the
  identity, `-` and a suffix"; to keep it write `clientid %u-` and `clientid-exact %u`. A client that sends an
  empty identifier is assigned the first prefix plus a random suffix. `-auth-any-client-id` still lets every
  authenticated client use any identifier, and then `%c` in a rule restricts nothing.

**Session hijack.** A session belongs to its Client Identifier, so an identity allowed an identifier can
resume whatever session exists under it. A prefix allows every identifier that starts with it. The
broker therefore refuses to start, and a reload is refused, when two identities it knows (every block name
and every password user) could use the same identifier: `clientid x-` for one identity and `clientid x-y-` for
another, or `alice` and `alice-b` both in use, since the default hands `alice` the identifiers starting
`alice-`. It cannot know a certificate identity that has no block. So: have the CA issue only the Common
Names you intend, give each identity a prefix no other identity's identifiers start with, and do not issue a
certificate whose Common Name equals a password user, since both are the same identity to the rules.
Identifier rules are checked at CONNECT; a client already connected keeps its identifier.

**A bridge.** Mosquitto's `remote_clientid` defaults to `name.hostname`, where name is the connection name
([mosquitto.conf](https://mosquitto.org/man/mosquitto-conf-5.html)), which the default rule would refuse. With
a certificate whose Common Name is `bridge-hq` (`bridge_certfile`, `bridge_keyfile`) and a bridge connection
named `hq`:

```
identity bridge-hq
  publish    site/#              # the bridge's "topic site/# out"
  subscribe  commands/#          # and "topic commands/# in"
  clientid   hq.                 # the default remote_clientid, name.hostname
```

**Home Assistant.** Its MQTT integration generates a client ID unless you set one under the broker's *Other
settings* ([docs](https://www.home-assistant.io/integrations/mqtt/)), so a prefix cannot match a generated
ID. Set the Client ID there and give the identity a rule for it. If the certificate's Common Name is
`ha-home` and the Client ID is set to `ha-home-1`, the default already accepts it; for a name of your own:

```
identity ha-home
  readwrite  ha/%u/#
  clientid   homeassistant-
```

SIGHUP re-reads the rules file ([Reloading without a restart](#reloading-without-a-restart)). Identifier rules apply to the next CONNECT; a client that is connected keeps its identifier. A user added to the password file by a reload is refused any identifier another identity's rules grant, even before the rules file is re-checked.

### Managing clients while the broker runs

`-admin-listen` serves an HTTP API that creates, changes and deletes clients without a restart or a signal. Definitions are stored in the JetStream bucket `MQTT5_CLIENTS`, so every broker on the NATS server applies a change, and they survive restarts.

```sh
openssl rand -hex 24 > admin-token
natsmqtt5 -nats nats://localhost:4222 -admin-listen 127.0.0.1:8090 -admin-token-file admin-token
```

**Turning the API on turns authentication on.** Until you define a client, only the users of `-auth-password-file` can connect.

```sh
auth="Authorization: Bearer $(cat admin-token)"

# A password client, limited to its own topics.
curl -H "$auth" -X PUT localhost:8090/v1/clients/sensor-1 -d '{
  "password": {"value": "change-me"},
  "publish": ["site/%u/#"],
  "subscribe": ["commands/%u/+"]
}'

# Anonymous clients: none connect unless this definition exists.
curl -H "$auth" -X PUT localhost:8090/v1/clients/guest -d '{
  "anonymous": true,
  "clientIds": {"any": true},
  "subscribe": ["public/#"]
}'

# A certificate client: a -tls-client-ca certificate with this Common Name.
curl -H "$auth" -X PUT localhost:8090/v1/clients/device-7 -d '{"certificate": {}, "publish": ["d/%u/#"]}'

curl -H "$auth" localhost:8090/v1/clients
curl -H "$auth" -X DELETE localhost:8090/v1/clients/sensor-1
```

| Field | Meaning |
|---|---|
| `password` | `value` (hashed by the broker) or `hash` (bcrypt, cost 14 at most). `{}` on an update keeps the stored one. Never returned. |
| `certificate` | `{}`. The certificate's Common Name, else first DNS name, must be the client's name. |
| `anonymous` | Clients that send neither. One definition at most. |
| `disabled` | Refuse the client and keep its sessions. |
| `clientIds` | `prefixes`, `exact`, or `any`. By default the name, or the name, `-` and a suffix. |
| `publish`, `subscribe` | Topic filters, as in the rules file above. Anything not listed is denied. |

What a change does to connected clients:

- A new password, a changed `clientIds`, or `disabled` closes the connection with `0x87` and discards its Will. The session is kept.
- `DELETE` does the same and discards the session and its queued messages.
- A change of `publish` or `subscribe` removes the subscriptions it no longer grants and leaves the connection open.

`GET` returns an `ETag`; send it back in `If-Match` to refuse an overwrite of somebody else's change, or `If-None-Match: *` to create only.

- The API needs `-admin-token-file` (re-read at each request) or `-admin-client-ca`. Without `-admin-tls-cert` it listens on loopback only. `-admin-client-ca` must not share a CA with `-tls-client-ca`.
- The password file and rules file keep working. Their users are not in the API, and a definition cannot take their names or Client Identifiers.
- With the API or [Kubernetes resources](#clients-as-kubernetes-resources) on, a `-tls-client-ca` certificate connects only if a definition names it. `-auth-allow-undefined-certificates` accepts the others as before, including one whose definition was deleted: block a certificate with `disabled` or a CRL.
- A session belongs to the definition that made it. A client deleted and created again, or moved from the password file to the API, starts a new session.
- A client with `clientIds.any` can only resume a session it created.
- `-auth-any-client-id` applies to password-file and undefined-certificate clients, which can then use a defined client's identifiers.
- Anyone who can publish to `$KV.MQTT5_CLIENTS.>` in NATS can define clients. Allow it to the brokers' user only.
- With `-storage memory`, definitions are lost when the NATS server restarts.

### Clients as Kubernetes resources

With `-clients-kubernetes` the broker watches `MQTTClient` resources in its namespace and applies each change as it arrives. It needs no JetStream for them, and `-admin-listen` is not required.

```sh
base=https://raw.githubusercontent.com/taumatix/natsmqtt5/main/deploy/kubernetes
kubectl apply -f $base/crd.yaml
kubectl apply -n mqtt -f $base/rbac.yaml
kubectl apply -n mqtt -f $base/rbac-secrets.yaml   # only for secretRef and hashSecretRef
```

Run the broker's Pod with `serviceAccountName: natsmqtt5` and `NATSMQTT5_CLIENTS_KUBERNETES=true`. The `main` image has the flag; no release does yet.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: sensor-1
  labels:
    natsmqtt5.taumatix.dev/client-credential: "true"   # the broker reads no Secret without it
stringData:
  password: change-me
---
apiVersion: natsmqtt5.taumatix.dev/v1alpha1
kind: MQTTClient
metadata:
  name: sensor-1
spec:
  password:
    secretRef: {name: sensor-1, key: password}
  publish: ["site/%u/#"]
  subscribe: ["commands/%u/+"]
```

- `spec` has the fields of the HTTP API above. `username` overrides `metadata.name` as the identity.
- `password` is one of `secretRef` (the password), `hashSecretRef` (a bcrypt hash in a Secret) or `hash` (a bcrypt hash in the resource, which needs no access to Secrets).
- The same rules apply as for the API: turning this on turns authentication on, and a certificate needs a definition.
- `kubectl get mqttclients` shows whether each is in force, and `.status.conditions` says why not.
- A missing Secret or an invalid resource turns its client away and keeps its session. Deleting the resource discards the session.
- Kubernetes resources win over the API on a name or Client Identifier, and the password file wins over both. The API lists resources and refuses to change them.
- While the API server cannot be reached, the last definitions stay in force. A broker that starts without it does not start.
- `rbac-secrets.yaml` lets the broker read every Secret in the namespace, since Kubernetes cannot limit `list` by label. Give it a namespace of its own, or use `hash`.
- Outside a cluster, set `-kube-api-server`, `-kube-token-file`, `-kube-ca-file` and `-kube-namespace`.

## MQTT over WebSocket

Browsers and many hosted deployments can reach MQTT only through WebSocket. `-ws-listen :8083`
(`NATSMQTT5_WS_LISTEN`) serves it, at the path `-ws-path` (`NATSMQTT5_WS_PATH`, `/mqtt` by default).
The connection joins the same broker, sessions and subscriptions as the TCP listener. `-tls-cert` and
`-tls-key` (`NATSMQTT5_TLS_CERT`, `NATSMQTT5_TLS_KEY`) make both that listener (`wss://`) and
`-listen` (`mqtts://`) serve TLS. SIGHUP re-reads the certificate, so rotation needs no restart
([Reloading without a restart](#reloading-without-a-restart)).

The broker negotiates the `mqtt` subprotocol and closes a client that offers none, and closes one that
sends a text frame (MQTT-5.0 section 6). A browser's `Origin` must match the request's host, or a pattern in
`-ws-origin` (`NATSMQTT5_WS_ORIGIN`, comma-separated, such as `app.example.com,*.example.net`). A request without an `Origin` header (any non-browser
client) is accepted. On shutdown, WebSocket clients are disconnected with 0x8B like any other. A
message is read up to the maximum packet size (fixed at 64 MiB) plus 64 KiB (for packets pipelined
behind it); a larger one is refused with close status 1009 before it is buffered.

## MQTT 3.1 and 3.1.1 clients

A CONNECT with protocol name `MQTT` and level 4 (3.1.1), or `MQIsdp` and level 3 (3.1), is accepted on
`-listen`, `-ws-listen` and over TLS, alongside MQTT 5. Level 5 is MQTT 5; any other pairing of name and
level is refused with return code 1. Before v1.5.0 every such CONNECT was answered with CONNACK `0x84`;
`-mqtt3=false` brings that back ([MIGRATION.md](MIGRATION.md)). A WebSocket client may offer the
subprotocol `mqtt` or, for 3.1, `mqttv3.1`.

Passwords and client certificates apply to all three versions on the same port. A v3 client sends its User
Name and Password in CONNECT and presents its certificate in the TLS handshake, as a v5 client does, and the
refusals come back as the v3 return codes: 4 for a wrong password, 5 for no credentials, 2 for a Client
Identifier that belongs to another principal. `cmd/natsmqtt5/mqtt3_auth_test.go` runs 3.1, 3.1.1 and 5, and
Paho for Go over TCP and WebSocket, through the same cases.

What a v3 connection gets, because the protocol has no field for the rest:

- **Messages cross versions.** A v5 publisher's User Properties, Content Type, Response Topic,
  Correlation Data, Message Expiry and Payload Format are not sent to a v3 subscriber (the broker still
  drops a message whose expiry has passed). A v3 publisher's message reaches a v5 subscriber as a message
  with no properties. Retained messages and Will Messages are shared by all versions.
- **Subscriptions.** The options are No Local off, Retain As Published off and Retain Handling 0, which is
  what v3 defines. A `$share/group/filter` subscription is a shared subscription for a v3 client too, as
  in other brokers that offer it; it is not part of the v3 specifications.
- **Sessions.** Clean Session 1 is a session that ends with the connection. Clean Session 0 keeps it for
  `-max-session-expiry` (an hour unless set) after the connection ends, since v3 has no expiry interval to
  ask for. A session belongs to the Client Identifier and not to the version: a v3 client with Clean Session 0
  resumes a session a v5 client left, with its messages, and the reverse. Subscription options a v5 client
  set (No Local, Retain As Published, Retain Handling, a Subscription Identifier) stay with the session
  and apply to the v3 client that resumes it. 3.1 has no Session Present flag, so its CONNACK never sets it.
- **Client Identifier.** An empty identifier needs Clean Session 1 in 3.1.1 and is refused otherwise, with return
  code 2; 3.1 refuses it always. Identifiers longer than the 23 characters 3.1 allows are accepted.
- **Refusals.** The reason codes the broker produces become the six return codes of the v3 CONNACK: `0x84`
  is 1, `0x85` is 2, `0x86` is 4, `0x87`, `0x8A` and `0x8C` are 5, and every other refusal is 3 (server
  unavailable). A CONNECT that is malformed is closed without a CONNACK, as 3.1.1 asks.
- **No server DISCONNECT.** v3 has none, so every case where an MQTT 5 client is sent a DISCONNECT (a
  packet over the maximum size, QoS above `-max-qos`, a keep-alive timeout, a takeover, shutdown) closes the
  connection with nothing sent first. A PUBLISH the Authorizer refuses is acknowledged normally and
  dropped, which 3.1.1 allows ([MQTT 3.1.1] section 3.3.5); a refused SUBSCRIBE is the SUBACK code `0x80`.
  A QoS 1 or 2 PUBLISH the broker could not take for a reason that can pass (NATS or JetStream could not store it,
  a policy service did not answer) is not acknowledged: the connection is closed and the client sends it again.
- **Keep alive.** The client's interval, closed after one and a half of it. `-server-keep-alive` does not
  apply, since a v3 client cannot be told.
- **Limits.** A v3 client is not told the Receive Maximum or Maximum Packet Size. Outbound QoS 1 and 2 is
  held to `-receive-maximum` messages in flight, and a packet over `-maximum-packet-size` closes the
  connection. There are no topic aliases and no AUTH packet.

Checked against the specifications' own bytes and a client this project did not write (Eclipse Paho for
Go), on TCP, TLS, WebSocket and WebSocket over TLS; the fuzz target `FuzzReadLegacy` covers the decoder.
[UPSTREAM.md](UPSTREAM.md) has the versions and dates. The statement-by-statement review in
[CONFORMANCE.md](CONFORMANCE.md) is for MQTT 5; it says how the 3.1.1 statements are cited.

[MQTT 3.1.1]: https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html

## Health check

While NATS is down the broker still accepts MQTT connections, so a TCP check on `-listen` passes.
`-health-listen :8084` (`NATSMQTT5_HEALTH_LISTEN`) serves `GET /healthz` instead: 200 while the broker
is connected to NATS, 503 while it is not. The listener is plain HTTP and answers anyone who can reach
it. The broker logs a warning when the NATS connection drops and an info line when it comes back.

The same listener serves `GET /metrics` in the Prometheus text format, with one gauge:

```
natsmqtt5_connected_clients{protocol="3.1"} 0
natsmqtt5_connected_clients{protocol="3.1.1"} 2
natsmqtt5_connected_clients{protocol="5.0"} 14
```

A client is counted from its CONNACK until its connection closes, so a persistent session with no connection is not
counted. Use it to see whether 3.1 devices still connect before you turn `-mqtt3` off.

## Offline queue

Core NATS delivers a message to whoever is subscribed when it is published and
keeps nothing. MQTT 5 counts the QoS 1 and 2 messages pending for a session as
part of its state, which outlives a disconnect while the Session Expiry Interval
lasts [MQTT-3.1.2-23], so the broker keeps them in a JetStream stream and
delivers them when the session resumes.

The queue is on by default whenever the broker uses JetStream: with retained
messages (the default) or `-persistent-sessions`. That default arrived in
v0.10.0; up to v0.9.1 the queue is off unless `-offline-queue` is given. A broker run with
`-no-retained` and no `-persistent-sessions` does not touch JetStream and has
no queue. If the queue's stream cannot be created, because the JetStream account
is out of streams or storage for instance, the broker logs a warning and runs
without it, retrying in the background (every 5 seconds, doubling to a minute) and
logging at info when it comes up. The settings:

| Flag | Environment | Effect |
|---|---|---|
| `-offline-queue-max-age` | `NATSMQTT5_OFFLINE_QUEUE_MAX_AGE` | How long a queued message is kept (default 24h) |
| `-max-session-expiry` | `NATSMQTT5_MAX_SESSION_EXPIRY` | Longest Session Expiry Interval a client can get (default 1h) |
| `-receive-maximum` | `NATSMQTT5_RECEIVE_MAXIMUM` | Unacknowledged QoS 1 and 2 publishes in flight per client (default 1024, at most 65535) |
| `-maximum-packet-size` | `NATSMQTT5_MAXIMUM_PACKET_SIZE` | Largest packet accepted from a client, in bytes (default 64 MiB, at most 268435455) |
| `-connect-timeout` | `NATSMQTT5_CONNECT_TIMEOUT` | How long a new connection has to send CONNECT (default 10s) |
| `-shared-hold-limit` | `NATSMQTT5_SHARED_HOLD_LIMIT` | How long a shared-subscription member may hold a QoS 1 message unacknowledged (default: as long as the session lives) |
| `-replicas` | `NATSMQTT5_REPLICAS` | JetStream replicas, 1 to 5. With 0 a new asset gets 1 and an existing one keeps its count |
| `-retained-tombstone-ttl` | `NATSMQTT5_RETAINED_TOMBSTONE_TTL` | How long the marker left by clearing a retained message is kept before the sweep deletes it: 24h by default, negative for ever. A broker cut off from NATS for longer than this can miss a clear and keep the cleared message until it restarts |
| `-offline-queue-rewind` | `NATSMQTT5_OFFLINE_QUEUE_REWIND` | How far before a session's connection ended its resume reads the offline queue: 10s by default. Longer finds a message whose live copy came late, and costs memory per session and a read of that much queue on every resume |
| `-topic-alias-maximum` | `NATSMQTT5_TOPIC_ALIAS_MAXIMUM` | The highest Topic Alias the broker accepts from a client, advertised in CONNACK: 0 to 65535, 0 turns inbound aliases off, unset means 64 |
| `-session-sweep-interval` | `NATSMQTT5_SESSION_SWEEP_INTERVAL` | How often detached sessions past their Session Expiry Interval are discarded; a session outlives its interval by up to this long. Unset means the default |
| `-storage` | `NATSMQTT5_STORAGE` | `file` (default) or `memory` for the retained, session and queue assets. Memory loses their data when the NATS server restarts, and an existing asset cannot change storage: the command stops with `stream configuration update can not change storage type`, and the streams must be deleted first |
| `-offline-queue` | `NATSMQTT5_OFFLINE_QUEUE=true` | Require the queue: fail to start without it |
| `-no-offline-queue` | `NATSMQTT5_NO_OFFLINE_QUEUE=true` | Off |

The queue's stream uses file storage unless `-storage memory` is set. Its replica count is `-replicas`.

**Without the queue (no JetStream, or `-no-offline-queue`)** the broker holds the QoS 1 and 2 messages
published while a session is away in its own memory, up to
the away-buffer limit per session (1000 by default, at most 2048;
`-away-buffer-messages` / `NATSMQTT5_AWAY_BUFFER_MESSAGES`), and delivers them in
publish order when the client resumes, ahead of anything newer. A session that
is away and misses more than that is ended: its client's next CONNECT with
Clean Start 0 is answered with Session Present 0 and it subscribes again. So a
client told Session Present 1 has been sent everything published while it was
away [MQTT-3.1.2-23], [MQTT-4.5.0-1]. What the memory buffer does not give you
is survival of a broker restart (sessions held in memory end with the process,
and the CONNACK says so with Session Present 0), a second broker taking the
session over, or a bound in bytes; for any of those keep the queue on.

The same stream serves a client that is connected but slower than its
publishers. A connection holds up to 2048 messages waiting for its client;
past that it reads the rest from the stream, at the client's pace and in order,
and goes back to live delivery once it has caught up. Without the queue, QoS 1
and 2 messages past that point are dropped, as QoS 0 always is.

When the session resumes, the client gets what its filters matched while it was
away, in publish order, before anything published after it reconnected. A
message is delivered once: what the client received before it dropped and what
arrives live during the resume are not repeated.

What it costs and what it does not cover yet:

- Each QoS 1 and 2 message is published twice: first under
  `<prefix>.$queue.<subject>` into the `MQTT5_queue` stream, which keeps it for
  `-offline-queue-max-age` (24 hours by default), and then live. A message whose live copy never
  reached the session (its publisher stopped between the two writes), or reached it after the
  session was released, is replayed however long ago it was stored: each session keeps a replay
  cursor, a queue sequence below which everything it was owed was sent except a short list of
  holes, and moves it by reading the stream without delivering once 1024 ids have piled up above
  it. That costs one read of the session's subjects per 1024 messages it is sent, and one
  JetStream request per SUBSCRIBE, to note where the new subscription starts (waited for at most
  250 ms; without an answer the highest queue sequence the broker has seen is used, which can only
  owe the subscription more). A session without a
  cursor (one restored from a record written before it existed, or one that left more than 1024
  holes or 16384 ids above it) replays from the queue rewind (10 seconds, `-offline-queue-rewind`) before it
  was released instead, and starts a cursor once that replay has read the queue to its end. The
  broker waits
  for JetStream to confirm the first before publishing live and acknowledging
  the client, which adds a JetStream round trip to every QoS 1 and 2 publish.
  If JetStream cannot store it, the publish is refused, so the client tries
  again. QoS 0 is not queued.
- With `-persistent-sessions` it also covers a session restored after a restart
  or on another broker: the stored record says when the session was released,
  and, for a client that was behind, the lowest queue sequence it had not been
  sent and the ids it had been sent above that (up to 4096 in the record, 65536 more beside it), so the replay starts
  where the client stopped, as for a session held in memory. Limits there. A
  record without that position (one from a connection that had delivered
  everything) replays from the release itself rather than a moment before it,
  because going back further could deliver a QoS 2 message twice; a message
  caught in the moments the connection went down can be lost that way. And a
  broker killed outright cannot release its sessions itself, so a connected session
  writes its replay position to its record while it moves, once per
  checkpoint interval (`-session-checkpoint-interval`,
  `NATSMQTT5_SESSION_CHECKPOINT_INTERVAL`; one second by default, negative turns
  it off). The next broker to resume the session sees it attached to an owner
  that no longer answers and replays from the last position written, so a kill
  costs the client the messages it was sent in that last interval, sent again,
  and loses none. A QoS 2 message is the exception: its record is written before the
  PUBLISH goes out and before the PUBREL does (about 0.3 ms each against a local NATS
  server, so a lockstep QoS 2 delivery takes about 0.77 ms instead of 0.16 ms;
  `BenchmarkQoS2Delivery`), so a kill at any step of the exchange resends the PUBLISH or
  the PUBREL and never delivers the message again as a new one [MQTT-4.3.3-6]. A QoS 1
  message acknowledged in the last interval is sent again, as any at-least-once sender
  that dies before it records the PUBACK must. With the checkpoint off, or for a
  record written before it existed, the replay is everything the queue still
  holds, up to `-offline-queue-max-age`. The cost is one key-value write per
  interval for each client that received or was sent something in it.
- A message published straight onto NATS rather than through a broker is queued
  only if it carries an `Mqtt5-Qos` header of 1 or 2
  ([Queueing plain NATS publishes](#queueing-plain-nats-publishes)).
- A resume reads everything queued since the client left and matches it in the
  broker, so a long absence on a busy broker takes longer to catch up.

### What the queue and a durable PUBACK cost

One client publishing QoS 1 (128-byte payload) and waiting for each PUBACK, over loopback TCP to
an embedded NATS server with file-backed JetStream, on an Apple M2 Pro (`go test -run '^$' -bench
QoS1Publish -benchtime 3s ./internal/domains/broker`, three runs each, see
`internal/domains/broker/bench_publish_test.go`):

| | time per publish | publishes per second (one client) |
|---|---|---|
| no queue (`-no-offline-queue`) | about 34 µs | about 29,000 |
| queue, the default | about 88 µs | about 11,000 |
| queue and `-durable-publish` | about 111 µs | about 9,000 |

So the queue costs about 54 µs per QoS 1 publish here and `-durable-publish` about 23 µs more. Those
are loopback numbers with a local disk: against a NATS server across a network the cost is the
round trips, which is why the figures are not a forecast. The queue adds one JetStream round trip,
`-durable-publish` one more, so add twice or three times your round trip to NATS, plus the server's
fsync policy for file storage. A busy broker serves many clients at once, so total throughput is
higher than one client's.

### A PUBACK that means the message is safe

By default the broker waits for JetStream to store the queue's copy, then hands the live copy to its
NATS connection and acknowledges at once. nats.go writes that from another goroutine, so a broker
killed in that window loses a live copy it told the client it had. `-durable-publish`
(`NATSMQTT5_DURABLE_PUBLISH=true`) closes it: for QoS 1 and 2 the PUBACK or
PUBREC is sent only after (1) the queue stream stored the message (JetStream's publish
acknowledgement) and (2) a flush of the broker's NATS connection came back, which means the NATS
server has received the live publish. The flush says nothing about JetStream: the live copy is core
NATS and is not stored by it, and the only stored copy is the queue's, from (1). If either
fails or takes over 5 seconds the client gets 0x83 Implementation specific error and may send the
message again. It implies the offline queue (the broker will not start without it) and is an error
with `-no-offline-queue`. The default is off.

What the guarantee is: an acknowledged message is in the queue stream (for `-offline-queue-max-age`, to
the stream's replication, set with `-replicas`) and the NATS server has routed the live copy. A session that was away gets
it from the queue; a connected subscriber gets it once, as without the option.

What it is not: live delivery stays core NATS, at most once per hop, so a connected subscriber whose
own NATS path fails at the wrong moment can still miss it; `-reconnect-catch-up` below closes the case
where that path is its broker's NATS connection ([ROADMAP.md](ROADMAP.md)). A retry after
a refusal can leave a second queue copy; `-durable-publish-dedupe`
(`NATSMQTT5_DURABLE_PUBLISH_DEDUPE=true`, off by default) gives the publish a `Nats-Msg-Id` so the
stream drops the retransmission (same packet identifier, DUP set, same topic and payload) inside its
duplicate window, 2 minutes unless you changed the stream's. The live copy is still sent again. QoS 0 is not covered.
A client that cannot rely on that (it retries under a new packet identifier, without DUP, or after a Clean Start) can name
its own id: `-durable-publish-id-property`
(`NATSMQTT5_DURABLE_PUBLISH_ID_PROPERTY`) is the name of a User Property whose value, together with the client
identifier, becomes the `Nats-Msg-Id`. One value per message: a second message under a value still inside the window is
dropped from the queue. Nor are Wills: a Will goes through
the queue's keep like any other message but is not flushed, because there is no client to refuse to
and nothing a refusal could ask it to retry; the record of a durable Will is already removed by the
broker that publishes it ([ROADMAP.md](ROADMAP.md)).

### Messages published while a broker was off NATS

A broker whose NATS connection drops has no interest on the server until it reconnects, so a
message another broker publishes meanwhile reaches none of its connected sessions, and by default
nothing sends it later: only a session that was away is replayed. `-reconnect-catch-up`
(`NATSMQTT5_RECONNECT_CATCH_UP=true`) closes that for QoS 1 and 2 messages
that have a queue copy. When the connection drops, the broker holds its sessions' live QoS 1 and 2
copies back; when it is back, each connected session reads the queue from the queue rewind (10 seconds, `-offline-queue-rewind`)
before the drop, or from just after the newest message the broker had seen if that is earlier (a
server that died behind an open socket is noticed only when the pings fail). What the session has
not been sent goes out in stream order, then live delivery resumes, so nothing newer overtakes
it. The ids each session keeps stop a message going out twice, and a subscription is sent only
what was stored after it was made. Off by default; an error with `-no-offline-queue`.

It costs one read of the queue stream per connected session after each reconnect, filtered to the
session's subjects. It also catches up after a route between NATS servers drops while both brokers stay
connected: the broker watches the server list its connection learns from the server, and a change
starts the same hold and catch-up. A loss that raises no event, such as a route the server has not
yet noticed is dead or a flap shorter than 200 ms, is found by a scan of each connection's replay
cursor every 30 s and sent once it is 30 s old, at the cost of one stream read per connected session
each time. It does not cover a message with no queue copy, such as one published straight onto a
live subject without an `Mqtt5-Qos` header of 1 or 2.

## How MQTT maps onto NATS

| MQTT | NATS |
|---|---|
| Topic `sensors/7/temp` | Subject `mqtt.sensors.7.temp` |
| Topic level `/` | Subject token separator `.` |
| A literal `.` in a topic | `//` |
| An empty topic level | `./` or `/.` depending on position |
| Filter wildcard `+` | `*` |
| Filter wildcard `#` | `>`, plus a second subscription on the parent |
| Shared subscription `$share/g/f` | Durable JetStream consumer on the offline queue for QoS 1 and 2, pulled only by connected members; queue group on the subject for `f` for QoS 0 |
| Retained message | JetStream stream, `MaxMsgsPerSubject: 1` |
| Session state (opt-in) | JetStream key-value bucket, one key per Client Identifier |
| v5 properties | NATS headers (`Mqtt5-Content-Type`, `Mqtt5-User`, …) |

`#` gets two NATS subscriptions because MQTT's `#` matches the parent level
(`sport/#` matches `sport`) and NATS's `>` does not.

The `mqtt` subject prefix is configurable with `-subject-prefix` (`NATSMQTT5_SUBJECT_PREFIX`); brokers that
should share traffic must agree on it, and brokers that must not share traffic
must differ. `-subject-prefix ""` (or `-no-subject-prefix`, `NATSMQTT5_NO_SUBJECT_PREFIX=true`) uses no prefix:
topic `a/b` is the subject `a.b`, as in nats-server's own MQTT support, and topics starting with `$`, `_INBOX` or
`_NATSMQTT5` are refused. nats-server's MQTT support carries `$app/x` as the subject `$app.x`; to let your own `$` levels
through, name them with `-allow-dollar-topics '$app,$data'` (`NATSMQTT5_ALLOW_DOLLAR_TOPICS`). They then skip
`-restrict-dollar-topics` and still stay out of `#` and `+` subscriptions. `$JS`, `$KV`, `$SYS`, `$MQTT`, `$retained`,
`$queue`, `$ingest` and the other levels NATS or the broker use cannot be listed. `$share/g/sensors/#` needs nothing:
only the filter inside it is checked.

> **The default prefix becomes empty in v1.10.** Until then `mqtt` stays the default, and the broker logs a
> warning at every start that uses it. Set `-subject-prefix mqtt` to keep it. See [MIGRATION.md](MIGRATION.md).

A NATS message with no `Mqtt5-*` headers is delivered as a QoS 0 message with
no properties, which is what makes plain `nats pub` reach MQTT subscribers.

### Queueing plain NATS publishes

A message a plain NATS client publishes on a live subject, `<prefix>.<subject>`, with an
`Mqtt5-Qos` header of 1 or 2 is queued when `-queue-plain-publishes`
(`NATSMQTT5_QUEUE_PLAIN_PUBLISHES`) is on, which it is by default since v1.3.0.
`-queue-plain-publishes=false` or `NATSMQTT5_QUEUE_PLAIN_PUBLISHES=false` turns it off, and
then nothing below applies. Every broker with an offline queue leaves the first copy to plain NATS
subscribers and one broker, chosen by a NATS queue group on `<prefix>.>`, handles it as it handles an
ingest message (below): the queue copy is stored and the live copy is published again with
`Mqtt5-Msg-Id` and `Mqtt5-Queue-Seq`, which is the copy MQTT sessions are delivered. A session that
was away gets it when it comes back, and a shared group's QoS 1 and 2 work goes only to members whose
client is connected.

    nats pub 'mqtt.sensors.7.temp' 21.5 -H 'Mqtt5-Qos: 1'

What it does to a deployment:

- A plain NATS **subscriber** sees such a message twice: the original (no `Mqtt5-Msg-Id`) and the
  broker's copy (with one). Filter on the header. A message with no `Mqtt5-Qos`, QoS 0, a subject
  starting with `$` and a message that already has an id are not touched.
- Nothing answers the publisher; the broker logs a refusal (a topic that fails validation, a QoS above
  `-max-qos`) at WARN, and the message is then dropped for MQTT sessions. Use `-nats-ingest` to be told.
- The broker liveness subject moves from `<prefix>.$broker.<id>.ping` to `<prefix>$broker.<id>.ping`,
  out of reach of the subscription on `<prefix>.>`; a dead broker would otherwise answer a liveness
  request with a timeout instead of "no responders". **Restricted NATS permissions must allow
  `<prefix>$broker.>` for publish and subscribe**, and with `-durable-wills` or `-persistent-sessions`
  every broker of the fleet must have the same value, or a broker cannot see the others' pings. With
  the option off the subject is the one releases before v1.3.0 use by default
  ([MIGRATION.md](MIGRATION.md)).
- Every broker has one more NATS subscription, on `<prefix>.>`, which sees every message under the
  prefix; measure it on a busy subject space.
- A publish to a JetStream stream that does not exist (a missing offline queue under `-durable-publish`)
  waits for its timeout, up to 5 s, instead of failing at once with "no responders".
- Brokers sharing a `-subject-prefix` must agree on the option, or a broker that does not hold the first
  copy back delivers it as well as the republished one.

### Publishing from plain NATS through a broker

A message published straight onto a live subject has no queue copy unless it carries `Mqtt5-Qos`
1 or 2 and `-queue-plain-publishes` is on: a session that was away never gets it, and a shared
subscription gets it only through its NATS queue group, which can pick a member whose client is away
and drop it there. With
`-nats-ingest` (`NATSMQTT5_NATS_INGEST=true`) the brokers also listen on
`<prefix>.$ingest.<subject>`, in one NATS queue group, and the broker that takes a message handles
it as an MQTT PUBLISH on `<subject>`. It checks the topic and the QoS (and refuses a topic starting
with `$` whatever `-restrict-dollar-topics` says, so the subject cannot write `$retained` or `$queue`), stores a retained message,
stores the queue copy of a QoS 1 or 2 message, and publishes the live copy with its id and
sequence. That copy reaches away sessions, shared groups and `-reconnect-catch-up` like any other.

    nats request 'mqtt.$ingest.sensors.7.temp' 21.5 -H 'Mqtt5-Qos: 1'

The reply is empty, with `Mqtt5-Msg-Id` and, when queued, `Mqtt5-Queue-Seq`. If the broker refused
the message, the reply carries `Mqtt5-Ingest-Error` with the reason, and nothing was published.
A plain `nats pub` without a reply subject works too, but nothing tells it the outcome. Headers
that do not start with `Mqtt5-` are passed on to the live copy. NATS permissions on `<prefix>.$ingest.>` decide who
may publish there. Each broker handles ingest messages one at a time, so a publisher that waits for
each reply keeps its order. Off by default, and then nothing answers on the subject.

## Persistent sessions

By default a session lives in the broker process: a client reconnecting to the
*same* broker within its Session Expiry Interval resumes its subscriptions, and
one reconnecting to a different broker, or after a restart, has to subscribe
again.

A session whose client never comes back is dropped once its Session Expiry Interval (capped at
one hour by default, `-max-session-expiry`) has passed: a sweep, every minute by default
(`-session-sweep-interval`), unsubscribes it from NATS and forgets it. A session can therefore outlive its interval by up to one
sweep interval, never fall short of it, and a client that returns after the interval gets Session
Present 0 whether or not the sweep has run.

Turn it on with `-persistent-sessions` or `NATSMQTT5_PERSISTENT_SESSIONS=true`; it is off by default. Every broker
that should share sessions needs it set, and needs the same `-stream-prefix`, since that names the
bucket. The bucket uses file storage unless `-storage memory` is set; its replica count is `-replicas`.

The subscription set is mirrored into a JetStream key-value bucket
(`MQTT5_sessions` by default), keyed by Client Identifier. A CONNECT claims the
record with a compare-and-swap on its revision, so of two brokers racing for one
Client Identifier exactly one wins, and the loser disconnects its client with
`0x8E Session taken over` rather than serving it in parallel [MQTT-3.1.4-3].
That claim is also what makes the `Session Present` flag mean something across a
restart.

[compose.yaml](compose.yaml) runs two brokers this way:

```sh
NATSMQTT5_PERSISTENT_SESSIONS=true docker compose --profile cluster up -d
```

What it costs and what it does not cover:

- One JetStream write per CONNECT, SUBSCRIBE, UNSUBSCRIBE and DISCONNECT. None
  of those are the throughput path; PUBLISH is untouched.
- **A Client Identifier may be as long as MQTT allows, 65535 bytes.** One over 128 bytes is keyed in the
  bucket by its SHA-256. Brokers of v1.7.0 and earlier refuse it, so let a long-identifier client connect
  only once every broker sharing the bucket is upgraded.
- **In-flight QoS 1 and QoS 2 messages are persisted as references.** When a
  connection ends, the record keeps the Packet Identifier, QoS state and
  offline-queue sequence of each message the client has not acknowledged, and the
  identifiers of the client's QoS 2 PUBLISH packets received and not yet
  released. A session restored from the store, after a restart or on another
  broker, reads the payloads back from the queue and resends them with their
  original identifiers and DUP 1, resends the PUBREL for a QoS 2 exchange the
  client had taken ownership of, and acknowledges a resent QoS 2 PUBLISH without
  forwarding it twice. A message that expired in the meantime is dropped. Limits:
  a message with a copy in the offline queue is read back from it; one with none
  (retained, or with the queue off) travels in the record as its encoded PUBLISH
  when that is 16 KiB or less, and a larger one is written to the `<stream-prefix>_inflight`
  bucket (named by the client and the SHA-256 of the PUBLISH, created on first use, deleted when the
  message is acknowledged, when the session ends or is replaced by a Clean Start, or when the
  expired record is swept, and aged out after twice the maximum Session Expiry Interval otherwise) and read back by the broker that restores the session. One whose
  queue copy has aged out, or whose PUBLISH exceeds the server's `max_payload` less 512 bytes,
  is logged and not resent; a broker killed outright leaves what its connections last checkpointed
  (`-session-checkpoint-interval`, one second): a QoS 1 message sent or
  acknowledged in that last interval is not (or no longer) in the record and is sent
  again, while a QoS 2 message is recorded before each packet that moves its exchange on;
  and a record is cut to fit
  the NATS server's `max_payload` (1 MiB by default), newest in-flight entries
  first, which is about 15000 entries, so a client with a Receive Maximum beyond
  that and that many messages unacknowledged loses the newest, logged.
- **Clients may not use `$` topics, unless you allow them (since v1.0.0).** MQTT 5.0 §4.7.2 says
  a server SHOULD prevent clients exchanging messages on topics starting with
  `$`. A PUBLISH or Will on a `$` topic is refused with Topic Name invalid (0x90)
  and a subscription to one with Topic Filter invalid (0x8F); `$share/...` stays
  allowed unless the filter inside it starts with `$`. Applications using
  `$app/...` keep working with
 `-restrict-dollar-topics=false` / `NATSMQTT5_RESTRICT_DOLLAR_TOPICS=false`
  (`$retained` and `$queue`, where the broker keeps its own data, are refused either way).
  While the restriction is on, a `$` subscription that a persistent session stored earlier is
  dropped when the session is restored from the store. The CONNACK then carries one
  `natsmqtt5-dropped-filter` User Property per dropped filter. A CONNACK has no per-filter Reason
  Code, and the property is this broker's own, not part of MQTT v5: a client that does not read it
  still sees `SessionPresent: true` and finds out by not receiving. It is left out when the CONNACK
  would exceed the client's Maximum Packet Size.
- **The Will Message of a killed broker is published by a survivor whenever JetStream is in use
  (since v1.0.0).** With `-durable-wills=false` (`NATSMQTT5_DURABLE_WILLS=false`) a
  Will belongs to the connection in memory: a broker that shuts down cleanly publishes its
  clients' Wills, one killed outright does not. See [Durable Will Messages](#durable-will-messages).
- **A session whose broker was killed outright is ended by the survivors** (since v1.3.0). A `kill -9`
  records no disconnect, so each broker asks the brokers that other records name whether
  they still answer (every 10 s). Once one has been silent for 30 s, its sessions are
  released: one with a Session Expiry Interval of 0 is deleted, and any other starts its
  interval then, never earlier than the real disconnect, so it can outlive it by those
  30 to 40 s [MQTT-4.1.0-2]. A client that comes back first resumes its session; one with
  an interval of 0 gets Session Present 0 at once. A broker that was only cut off from
  NATS for that long learns it lost the sessions and disconnects their clients with 0x8E.
  With no surviving broker the interval starts when one runs again. A record written by
  an earlier release is not released this way: it stays resumable until the sweep
  reclaims it, once it is older than the one-hour maximum Session Expiry Interval and its broker has stopped
  answering.

## Durable Will Messages

A Will Message is published by the broker holding the connection, so a broker
that is killed outright (`kill -9`, a lost machine) takes its clients' Wills
with it. Since v1.0.0 this is on whenever JetStream is in use (retained messages,
`-persistent-sessions` or `-offline-queue`); `-durable-wills[=false]`
(`NATSMQTT5_DURABLE_WILLS`) chooses either way. Every connection's Will is
also written to the `<stream-prefix>_wills` key-value bucket, keyed by connection
so a reconnect never overwrites its predecessor's record.

- A broker whose owner has stopped answering its liveness subject (two missed
  pings, so a busy broker is not mistaken for a dead one) has its Wills adopted
  by a survivor, which waits out the rest of the Will Delay Interval and
  publishes. Whoever wins a compare-and-swap delete of the record publishes it,
  so there is one publication however many brokers noticed
  [MQTT-3.1.2-8], [MQTT-3.1.2-10].
- A client that reconnects inside the delay cancels the Will if its session is
  resumed [MQTT-3.1.3-9]; one that starts a new session (Clean Start, or the
  session had ended) gets the old Will published first.
- A DISCONNECT with Reason Code 0x00 leaves nothing to publish
  [MQTT-3.1.2-8], [MQTT-3.1.2-10]; a Will on a live connection stays put.
- `-will-check-interval` (`NATSMQTT5_WILL_CHECK_INTERVAL`, default 5s) is how often a
  broker looks; the delay is counted from when a survivor notices, up to that
  long after the connection was lost.

The bucket has no time-to-live, because the record of a connection that stays open can
be years old: a record is removed by the broker that publishes, cancels or drops it, or
adopted by a survivor if that broker dies. A record that ended and has been overdue for more than
24 hours (counted from its due time, so no Will Delay Interval can outlast it) is deleted by any
broker without being published, since what is left is one a fault leaked.
Each broker's index holds a small fixed reference per record, not the Will, so many large Wills
cost the bucket's storage and not every broker's memory.

The Will's payload sits in clear text in that
bucket, and the feature needs JetStream. **Requirement:** nothing in the broker protects the bucket
from other NATS users, so whoever can read the key-value bucket `<stream-prefix>_wills` (its
`$KV.<stream-prefix>_wills.>` subjects and `$JS.API` calls on it) can read every client's Will, and
whoever can write it can have a Will published that no client set. Give the bucket the NATS
permissions of the session bucket: the brokers' own NATS user and no other. It works with or without `-persistent-sessions`.
A broker cut off from NATS but still serving clients looks dead to the others,
so it fences itself: if it cannot reach NATS (its connection, its own liveness
subject and the Will bucket) for twice `-will-check-interval`, it closes its client
sockets, and a survivor adopts a silent owner's Wills only after the silence has
outlasted that and the time the owner takes to notice (about 5 times
`-will-check-interval`, on top of the ping timeout). A Will is therefore published
only after its client's connection is closed [MQTT-3.1.2-8]. The price is that
the Will of a broker that really died waits that long longer than it did.

## Three defaults that changed in v1.0.0

Three behaviours are on by default since v1.0.0. Each can be set either way, and `=false` keeps the
old behaviour. [MIGRATION.md](MIGRATION.md) says per change what differs and who is affected.

| Behaviour | Flag | Environment |
|---|---|---|
| Durable Wills | `-durable-wills[=false]` | `NATSMQTT5_DURABLE_WILLS` |
| Restricting `$` topics | `-restrict-dollar-topics[=false]` | `NATSMQTT5_RESTRICT_DOLLAR_TOPICS` |
| Outbound topic aliases | `-outbound-topic-aliases[=false]` | `NATSMQTT5_OUTBOUND_TOPIC_ALIASES` |

v1.3.0 turned on two more: `-shared-qos2` (`NATSMQTT5_SHARED_QOS2`) and `-queue-plain-publishes`
(`NATSMQTT5_QUEUE_PLAIN_PUBLISHES`).

## What it does not do

- **The offline queue needs JetStream, and covers what passes through a
  broker.** A broker without JetStream, or with `-no-offline-queue`, holds QoS
  1 and 2 messages for a session that is away in memory only, up to
  `-away-buffer-messages` (an overflowing session is ended, Session Present 0). A
  message published straight onto NATS is queued only with the queue on and an
  `Mqtt5-Qos` header of 1 or 2. See [Offline queue](#offline-queue).
- **A shared subscription hands QoS 1 and 2 work only to connected members,
  through a backlog in the offline queue.** A QoS 1 message stays unacknowledged
  in the backlog until the member's PUBACK, and goes to another member if the
  member's session ends first. The backlog is deleted when no session is
  subscribed to the group any more (§4.8.2), tracked in a key-value bucket
  `<stream-prefix>_share_members`. Without the queue it is a plain NATS
  queue group, which also chooses members whose client is away, and their share
  is dropped. Brokers sharing a `-subject-prefix` must agree on the queue, or a
  message can reach a group twice. QoS 0 messages always go through the queue
  group.
- **Without the queue, a client that falls behind loses QoS 1 and 2.** A
  connection holds 2048 messages waiting for its client; with the queue on, a
  client slower than its publishers reads the rest from the stream, and with
  `-no-offline-queue` (or no JetStream) there is no copy to read, so the
  broker drops what does not fit and logs "dropping a message: the client is not
  keeping up". That is a deviation from [MQTT-4.1.0-1] and [MQTT-4.5.0-1] that
  the queue exists to close, and there is no option to hold publishers back
  instead: the only place to block is the NATS subscription's handler, which
  does not slow a publisher down, it moves the loss into the NATS client's
  pending buffer (and the server's slow-consumer handling of the broker's one
  connection, which every client shares). Run with the queue on if QoS 1 and 2
  must not be lost to a slow client. `-close-behind-clients`
  (`NATSMQTT5_CLOSE_BEHIND_CLIENTS=true`, off by default)
  makes the loss visible instead: with no queue, the connection of a client that
  lost a QoS 1 or 2 message this way is closed with DISCONNECT 0x97 (Quota
  exceeded). The message is still lost; the client now knows. Its session is
  kept to resume while what waits for it fits `-away-buffer-messages` and ended
  (Session Present 0) when more than that was lost.
- **Retransmission on reconnect needs the session to still exist.** A client
  that reconnects with Clean Start 0 to a broker still holding its session is
  resent the PUBLISH and PUBREL packets that connection left unacknowledged,
  with their original Packet Identifiers [MQTT-4.4.0-1]. A session restored
  from the store, after a restart or on another broker, resends what its record
  names; see [Persistent sessions](#persistent-sessions) for the limits.
- **Shared subscriptions are granted QoS 2 by default (since v1.3.0).** A QoS 2 request on a
  `$share/` filter is answered with `Granted QoS 2` in the SUBACK. `-shared-qos2=false`
  (`NATSMQTT5_SHARED_QOS2=false`) grants QoS 1 as v1.2 did, which [MQTT-3.8.4-7] permits. With QoS 2: the
  member that is sent a message owns it from then on, a held message survives a
  killed broker and a takeover (also for a client that stays away longer than the
  group's 30 s AckWait: the surviving brokers keep saying the message is being
  worked on while the dead broker's session lasts), and the group is told
  at PUBREC. Across a killed broker the guarantee is that of QoS 2 without a
  shared subscription: it needs `-persistent-sessions` and a
  `-session-checkpoint-interval` that is not negative, and a shared message whose record cannot be
  written goes back to the group unsent and the connection closes. A group consumer made by a release before the start was
  recorded does not carry the start the late-backlog check reads. There is no limit on how long a
  member may hold a message: it is fixed at the default, which holds it for as long as the session
  lives, and is not settable from the command.
- **The broker sends topic aliases only if asked to.** It accepts them from clients always; Since v1.0.0 it sends them to a client that offered a Topic Alias Maximum; `-outbound-topic-aliases=false` (`NATSMQTT5_OUTBOUND_TOPIC_ALIASES=false`) sends none.
- **`Message Expiry Interval` counts whole seconds.** A message is deleted once it
  has waited its whole interval, and one still live goes out with the interval less
  the whole seconds it waited (2 s with 1.3 s waited leaves 1), on every delivery
  path including retained messages, which wait from the moment they were stored.
  An interval of 0 still reaches a subscriber served within a second. The wire
  carries whole seconds, so a finer cut-off could not be told to the receiver.
  The time is the broker's own clock and the JetStream timestamp, so brokers that
  share a NATS server agree to within clock skew between them. A retained message
  found expired is removed from the stream by the first subscription that looks;
  one nobody subscribes to stays until replaced. A live message's wait starts when
  the receiving broker got it, so time spent in NATS between brokers is free.
  `-publisher-clock-expiry` (`NATSMQTT5_PUBLISHER_CLOCK_EXPIRY=true`) counts it from the
  publishing broker's receipt instead, at the price of trusting the clocks: a
  publisher running behind, or a forged `Mqtt5-Published-At` header from anything
  that can publish on the subjects, makes a message expire early (a stamp in the
  future counts as no wait). Off by default.
- **A broker's retained view can briefly serve a message another broker cleared.**
  It is checked against the stream when the counts disagree and after every NATS
  reconnect it notices, but a partition shorter than the client's ping interval is
  neither. `-retained-verify-interval` (`NATSMQTT5_RETAINED_VERIFY_INTERVAL`, off by
  default) also checks every entry on that timer, at one lookup per entry.
- **A PUBACK does not mean the message reached NATS.** The broker hands the
  message to its NATS connection and acknowledges; the write is flushed
  microseconds later. A broker killed in that window loses a QoS 1 message it
  has already acknowledged. A SUBACK, by contrast, does wait for the NATS
  server to confirm the subscription, because a message published
  immediately after subscribing could otherwise be dropped, a loss the client
  has no way to notice.
- **Topics containing a space, a tab, `*`, `>` or `DEL` are refused** with
  `0x90 Topic Name invalid` unless `-escape-nats-wildcards` is set. MQTT
  permits them; a NATS subject cannot carry them. `nats-server` lets `*` and `>` through, which silently turns an MQTT
  subscription to `a/*/b` into a NATS wildcard that receives topics it must not
  see. Failing loudly is the default. `-escape-nats-wildcards` /
  `NATSMQTT5_ESCAPE_NATS_WILDCARDS=true` accepts them
  instead and writes each into the subject as `/` and a letter (`*` is `/s`, `>`
  is `/g`, space is `/p`, tab, line feed, carriage return, form feed and DEL are
  `/t` `/n` `/r` `/f` `/d`), a sequence the `nats-server` mapping never
  produces. Topics without those characters keep exactly the subject they had;
  the ones with them are no longer readable as the same subject by
  `nats-server`'s own MQTT listener, so choose before you have data. **Switching
  on** needs nothing done: every topic the plain mapping could store has the same
  subject under the escaping one, so retained, queued and in-flight messages are
  found as before. **Switching off** has no rewrite to offer, because a topic that
  needed escaping cannot be written under the plain mapping at all, but what is
  stored is still read back under its real name (`ret/a*b` stays `ret/a*b`), so
  it keeps being served; clients can no longer publish to such a topic, nor
  subscribe to one by name, so publish an empty retained message to clear one
  before switching off if it should go.

## Known limits

What the broker cannot do because of NATS or the specification, as opposed to what it does not do yet
([ROADMAP.md](ROADMAP.md)). Each says what would lift it.

- **A shared group's last leave is serialised against a join only among brokers of this release.** JetStream has no
  conditional consumer delete, so the broker takes a per-group lock in the `<stream-prefix>_share_members` bucket around a
  join and around the last leave's recheck-then-delete. A broker of an earlier release takes no lock, so a fleet that
  mixes releases keeps the old window (a message published just after a joiner's SUBACK can go with the consumer the
  leaver deletes). A broker killed holding the lock delays the group's next join by up to 10 s. Lifted by upgrading every
  broker, or by a NATS release with a delete that checks the consumer is unchanged.
- **A killed shared member's QoS 1 message can arrive twice with `-shared-qos2=false`.** The survivors then do not
  hold it, so a client back after the group's 30 s AckWait is resent it while another member was given it too; it is
  never lost, which is what QoS 1 promises. The default (`-shared-qos2` on, with `-persistent-sessions`) holds it for the
  client for as long as its session lasts.
- **A group consumer's start can be missing.** A consumer made by an earlier release, or one that had already delivered
  when a broker of this release first saw it, has no recorded start, and the late backlog of a default queue that failed at
  startup falls back to the acknowledgement floor: a message the group acknowledged before its live copy arrived can be
  delivered twice. JetStream cannot change a consumer's `DeliverPolicy` after it is made, so a consumer cannot be created
  by start sequence without breaking brokers that did not; lifted by upgrading the fleet together.
- **A lone QoS 2 delivery costs two record writes.** The record must say PUBLISH before the PUBLISH and PUBREL before the
  PUBREL goes out [MQTT-4.3.3-6]; messages waiting together share a write, one client in lockstep has nothing to share.
  Lifted only by a faster key-value store.
- **QoS 2 across a killed broker can duplicate where no record is written.** With `-session-checkpoint-interval` negative, or
  without `-persistent-sessions`, there is no record, and a message that is not held in a shared group is sent after a failed
  write. A shared message (with `-shared-qos2` on) is not sent when its record cannot be written.

## Correctness

The MQTT layer is written against the [OASIS MQTT v5.0 Standard][spec] of
07 March 2019, and the tests cite it:

- The codec tests assert the literal bytes from the spec's own worked examples
  (Figures 3-6, 3-9, 3-19, 3-21) and every boundary in Table 1-1, rather than
  only round-tripping our own encoder against our own decoder.
- The topic mapping is checked against all 40 conversion fixtures from
  `nats-server`'s `TestMQTTTopicAndSubjectConversion` and
  `TestMQTTFilterConversion`, so a divergence from `nats-server` fails the
  build.
- The matching tests use the examples in §4.7.1.2, §4.7.1.3, §4.7.2 and §4.8.2.
- Integration tests run a real NATS server in-process with JetStream, a real
  broker, and the Eclipse Paho v5 client over a real TCP socket.
- The packet decoder and the topic mapping are fuzzed in CI.
- A change that touches a conformance statement comes with an integration test against a real NATS
  server that cites its `[MQTT-x.y.z-n]` id; see [CONTRIBUTING.md](CONTRIBUTING.md).

[spec]: https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Licence

Apache 2.0. See [LICENSE](LICENSE).
