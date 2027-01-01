# Architecture

natsmqtt5 is one program. Clients speak MQTT 5 to it, and it is a client of a NATS server.

```
cmd/natsmqtt5            flags, environment, TLS files, SIGHUP reload, signals; the passwords and client certificates (auth/credentials), the rules file (auth/rules)
  ├─ auth/natsauth       authentication and permissions by the NATS server itself (-auth-nats)
  ├─ adminapi            the HTTP API for client definitions (-admin-listen)
  ├─ auth/clients        client definitions that change at run time, merged with the files; auth/clients/kvstore keeps the API's
  ├─ kubeclients         client definitions from MQTTClient resources (-clients-kubernetes), over kube
  │    └─ kube           the little of the Kubernetes API needed: a list-and-watch informer and a status patch
  └─ broker              the protocol engine: connections, sessions, delivery
       ├─ queue          offline queue stream, shared-subscription consumers and members
       ├─ sessionstore   session records, compare-and-swap claims, dead-broker sessions
       ├─ willstore      Will Messages that outlive their broker
       ├─ retained       retained messages
       ├─ natsmsg        MQTT message ⇄ NATS message, message expiry
       ├─ cluster        broker liveness subjects, Client Identifier keys
       ├─ jsassets       the replica count a JetStream asset is declared with
       ├─ auth           authentication and authorization interfaces (auth/scram, auth/credentials and auth/rules implement one each; auth/revocation checks CRLs and OCSP for the command)
       ├─ topic          topic rules and the topic ⇄ subject mapping
       └─ packet         the MQTT 5 wire codec, and the 3.1 and 3.1.1 one (legacy.go)
```

Everything but `cmd/` is under `internal/domains/`.

## Where a change goes

| To change… | Start in |
|---|---|
| A flag or environment variable | `cmd/natsmqtt5/config.go`, then `broker/options.go` |
| How a packet is read or written | `packet` |
| Which topics are valid, matching, subject names | `topic` |
| What a NATS subscriber sees in a message's headers | `natsmsg` |
| CONNECT, SUBSCRIBE, PUBLISH, acknowledgements | `broker/conn*.go` |
| What a client is sent after being away or falling behind | `broker/replay*.go` (decides), `queue` (reads the stream) |
| Shared subscriptions | `broker/shared*.go` (delivery), `queue/groups.go` (consumers, membership) |
| What survives a restart or moves between brokers | `sessionstore`, `willstore`, `retained` |
| NATS reconnects and cluster routes | `broker/nats*.go` |

`broker/doc.go` lists the engine's file groups and the order its locks are taken in.

## Which package may import which

An arrow points from a package to one it uses. Nothing points back up.

| Package | May import (of this module) |
|---|---|
| `cmd/natsmqtt5` | `broker`, `adminapi`, `auth/clients`, `auth/clients/kvstore`, `auth/credentials`, `auth/revocation`, `auth/rules`, `auth/natsauth`, `kube`, `kubeclients` |
| `auth/natsauth` | `auth`, `packet`, `topic` |
| `kubeclients` | `auth/clients`, `kube` |
| `kube` | none |
| `adminapi` | `auth/clients`, `auth/clients/kvstore` |
| `auth/clients` | `auth`, `auth/credentials`, `auth/rules`, `packet` |
| `auth/clients/kvstore` | `auth/clients` |
| `broker` | all of the below except `auth/scram`, `auth/credentials`, `auth/revocation`, `auth/rules` and `auth/natsauth` |
| `queue` | `jsassets`, `natsmsg`, `topic` |
| `retained` | `jsassets`, `natsmsg`, `packet`, `topic` |
| `sessionstore`, `willstore` | `cluster`, `jsassets`, `packet` |
| `natsmsg`, `auth` | `packet` |
| `auth/scram`, `auth/credentials` | `auth`, `packet` |
| `auth/revocation` | none |
| `auth/rules` | `auth`, `topic` |
| `packet`, `topic`, `cluster`, `jsassets` | none |

`internal/repocheck/imports_test.go` fails the build on any other import, on a package missing from
that table, on one without a package comment, and on one outside `internal/` and `cmd/`. Changing the
table is a design decision: change the test and this document in the same pull request.

Rules behind it:

- **A package under the engine does not know the engine.** It takes a `Config` of its own, never
  `broker.Options`, and is told about sessions with strings (`queue.Member`), never `*session`.
  Where it must call back, the engine passes a function (`willstore.Open`'s `publish` and `fence`).
- **Slice by what the code is about**, not by technical layer. There is no `handlers/`, `store/` or
  `models/`: the session record, its encoding, its claims and its sweep are all in `sessionstore`.
- **No interface with one implementation.** The engine uses the stores' concrete types. Add an
  interface when a second implementation or a fake needs one.

## What must not change between releases

Brokers of different releases run side by side during an upgrade and share one NATS server, so these
are interfaces too, although no Go type names them:

| Contract | Defined in |
|---|---|
| `Mqtt5-*` headers | `natsmsg` |
| Subjects: `<prefix>.>`, `$queue`, `$retained`, `$ingest`, `_NATSMQTT5.reauthorize.*` | `topic`, `queue`, `retained`, `broker/nats_ingest.go`, `broker/session_reauthorize.go` |
| Liveness subjects and key encoding | `cluster` |
| Stream, bucket and consumer names | `queue`, `retained`, `sessionstore`, `willstore`, `auth/clients/kvstore` (`<stream-prefix>_CLIENTS`) |
| Stored JSON: session records, Will records and client definitions | `sessionstore`, `willstore` (`wireformat_internal_test.go` in each), `auth/clients` |

A JSON field is stored if it is exported. A field that one package exports only so another can read it
needs `json:"-"`.

## The engine

`broker` is the large package: about 11,800 lines against 7,800 in the other ten. Its three types,
`Broker`, `conn` and `session`, hold state that the replay, shared-subscription and checkpoint code
reads and writes together, under locks that must be taken in a fixed order. Moving that code into other packages
means first giving each piece of state an owner with methods, which changes concurrent code rather
than only moving it. Until then the file prefixes are the map. ROADMAP.md, "Splitting the engine",
names the first pieces to take out.

## Alternatives considered

| Option | Why not |
|---|---|
| Keep one package and rename files | Nothing would stop a store from reaching into a connection, and a contributor would still have to read the whole package to change a store. |
| Layers (`transport/`, `handlers/`, `storage/`) | One feature, for instance the replay cursor, would be spread over all of them. |
| Ports and adapters, with an interface in front of every store | There is one implementation of each, NATS. The interfaces would be a second place to edit with nothing to swap in. |
| Split `conn` and `session` into packages now | They call each other and share locks. It is a redesign, to be done one owner of state at a time. |

## Tests

| Kind | Where | What it needs |
|---|---|---|
| End to end: embedded `nats-server`, a broker, a client over a socket | `broker`, package `broker_test` | nothing |
| Inside the engine | `broker`, package `broker` | nothing, or the embedded server |
| One module alone | beside the module | nothing, or the embedded server |
| The repository: install versions, conformance table, imports, image | `repocheck` | nothing |
| The command line | `cmd/natsmqtt5` (`testdata/usage.txt`) | nothing |

`packet`, `topic`, `queue`, `sessionstore`, `willstore` and `auth/scram` have tests of their own.
`retained`, `natsmsg`, `cluster` and `auth` are covered only through the engine's tests.
