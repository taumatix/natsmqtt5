# Upstream

This broker implements a published specification and runs against a server neither of which it
controls. This file says which versions it was built and checked against.

```yaml
- name: mqtt-specification
  kind: literal
  value: "MQTT Version 5.0, OASIS Standard, 2019-03-07"
  checked: 2026-11-23
  note: >-
    the normative reference; source clauses are cited inline as MQTT-5.0 §x.y.z.
    Re-read at docs.oasis-open.org on 2026-09-24: the document's own status line
    still says "OASIS Standard, 07 March 2019", its "Latest version" link still
    resolves to itself, and no errata document exists (3.1.1 has one; 5.0 does not).
    Re-checked 2026-09-27 at oasis-open.org/standard/mqtt-v5-0-os: still the
    approved standard, with no successor listed. Re-checked 2026-11-02 and 2026-11-13: unchanged. 2026-11-16: fetched the spec HTML,
    still "OASIS Standard, 7 March 2019"; the committee page for successors was not fetched.
    2026-11-19: fetched oasis-open.org/standard/mqtt-v5-0-os: still the current approved
    standard (07 Mar 2019), no successor or errata mentioned; the TC home page redirected to
    a community portal and was not fetched. 2026-11-23: fetched the same page again: still
    the approved standard (07 March 2019), no successor or errata mentioned.

- name: mqtt-3-1-1-specification
  kind: literal
  value: "MQTT Version 3.1.1, OASIS Standard, 2014-10-29"
  checked: 2026-12-24
  note: >-
    the contract for clients that connect with protocol name "MQTT" and level 4. Fetched
    docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html on 2026-12-24 and read chapters 1 to
    4 (the byte layouts of every packet, Tables 2.2 and 3.1, and the statements up to 4.8.0-1);
    chapter 5 on security and chapter 6 on WebSocket were not read. The tests cite its statements
    as [3.1.1:3.1.2-24] and not as [MQTT-3.1.2-24], which is MQTT 5's form. The OASIS errata for
    3.1.1 were not read.

- name: mqtt-3-1-specification
  kind: literal
  value: "MQTT V3.1 Protocol Specification, IBM and Eurotech, 2010"
  checked: 2026-12-24
  note: >-
    the contract for clients that connect with protocol name "MQIsdp" and level 3. Fetched
    public.dhe.ibm.com/software/dw/webservices/ws-mqtt/mqtt-v3r1.html on 2026-12-24 (mqtt.org lists it as
    kept for historical reference) and read sections 2 to 3 and 4.1. It defines no SUBACK failure
    code and no Session Present bit; the broker sends 0x80 and never sets the bit.

- name: scram-rfcs
  kind: literal
  value: "RFC 5802 (SCRAM), RFC 7677 (SCRAM-SHA-256)"
  checked: 2026-11-23
  note: >-
    the `scram` sub-package's contract. The RFC 7677 section 3 example exchange is
    asserted byte for byte in scram/scram_internal_test.go; RFC 5802 and 7677 are
    Proposed Standards with no successor. 2026-11-02: RFC 7677 is now updated by RFC 9266
    (TLS 1.3 channel bindings, SCRAM-*-PLUS only), which does not touch the non-PLUS exchange asserted here.
    2026-11-19: fetched rfc-editor.org/info/rfc5802 and rfc7677: both still Standards Track,
    5802 updated by 7677 and 9266, 7677 updated by 9266, neither obsoleted.
    2026-11-23: fetched both again: unchanged.

- name: nats-server
  kind: github-release
  repo: nats-io/nats-server
  tag: v2.15.3
  checked: 2026-12-16
  hold: >-
    v2.15.4 declares go 1.27.0 and this module is at go 1.26.0; the server is test-only, so
    taking it would raise the floor of a shipped program for a dependency users never run.
    Release the hold when the floor is raised on purpose.
  note: >-
    test-only: the embedded server the end-to-end tests run against. Held at v2.14.5
    from 2026-09-21 until 2026-10-07 because v2.15.0 declares go 1.26.0; the floor
    was raised to Go 1.26 on 2026-10-07 (issue #11), which released the hold.
    Held at v2.15.3 since 2026-12-16: v2.15.4 (2026-12-15) declares go 1.27.0, and taking
    it would raise this module's go directive from 1.26 for a test-only dependency; its
    notes list post-quantum JWT signing, an OCSP clock-skew option and dependency bumps,
    nothing the tests here use. Release the hold when the floor is raised on purpose.

- name: nats-go
  kind: github-release
  repo: nats-io/nats.go
  tag: v1.56.0
  checked: 2026-12-16
  note: >-
    the NATS client the broker is built on; in the shipped build, not just the tests.
    Held at v1.53.1 from 2026-09-21 until 2026-10-07 because v1.54.0 declares
    go 1.26.0. Taking it with the Go 1.26 floor (issue #11) also moved
    golang.org/x/crypto from v0.55.0 to v0.57.0, past the x/crypto/ssh DoS
    advisories GO-2026-6354 and GO-2026-6355 that the hold had kept in the graph.

- name: paho-golang
  kind: github-release
  repo: eclipse-paho/paho.golang
  tag: v0.24.0
  checked: 2026-12-16
  note: >-
    the third-party MQTT client the end-to-end tests drive the broker with. Only the tests
    import it. v0.24.0 (2026-11-24) resolves inbound topic aliases before delivery, fixes
    drops during a QoS 1 or 2 exchange and needs Go 1.26.0, which go.mod already requires;
    the suite passes on it.
- name: paho-mqtt-golang
  kind: github-release
  repo: eclipse-paho/paho.mqtt.golang
  tag: v1.5.2
  checked: 2026-12-24
  note: >-
    the third-party MQTT 3.1.1 and 3.1 client the end-to-end tests of those protocols use
    (cmd/natsmqtt5/mqtt3_test.go). Only the tests import it. It is dual-licensed EPL-2.0 or
    EDL-1.0 (BSD-3-Clause), the licence family of paho.golang above, and brings
    gorilla/websocket, golang.org/x/net and golang.org/x/sync into the module graph.
```

## What each pin means

**The MQTT 5.0 specification** is the contract this broker exists to honour, and it does not
move: MQTT 5.0 is a finished OASIS standard. Clauses are cited inline in the source
(`MQTT-5.0 §3.8.2.1.2` and so on) so a reader can check a behaviour against the text rather than
against an assertion here. Where the broker deliberately does not conform, `ROADMAP.md` says so
and why.

**`nats-server` and `nats.go` track their latest releases, and the floor is Go 1.26.** From
2026-09-21 to 2026-10-07 both were held one release back (v2.14.5 and v1.53.1), because
nats-server v2.15.0 and nats.go v1.54.0 declare `go 1.26.0` and this module's floor was Go 1.25.
The hold had three costs. Users ran a NATS client one minor version behind; `nats.go` is in the
shipped build. It kept `golang.org/x/crypto` at v0.55.0, below the fix for two `x/crypto/ssh` DoS
advisories ([GO-2026-6354][g54], [GO-2026-6355][g55]). `govulncheck` showed those as not called
here, but they could not be patched from a Go 1.25 floor. And Go 1.25 itself left upstream
security support on 2026-08-19, when Go 1.27.0 shipped. On 2026-10-07 the floor was raised to
Go 1.26 (issue #11). That released both holds and moved `x/crypto` to v0.57.0. `govulncheck` now
reports no advisory affecting this module, and no fixable advisory anywhere in its graph.

`nats-server` is test-only: the broker speaks to whatever NATS server it is pointed at. `nats.go`
is the client the broker is built on.

[g54]: https://pkg.go.dev/vuln/GO-2026-6354
[g55]: https://pkg.go.dev/vuln/GO-2026-6355

**`paho.golang` is the independent client** the end-to-end tests use. A test that drives the
broker with its own encoder shows only that the encoder and decoder agree. A third-party client
that has never seen this code can catch a wire-format mistake.

**`compose.yaml` runs the `nats:2-alpine` image**, a floating tag that resolves to whatever 2.x
is current. It differs from the go.mod pin on purpose: the compose stack runs the broker
against a newer server than the test suite compiles in. A break there is an early warning and
does not fail the build.

## How this file is kept honest

`checked` is bumped on every maintenance pass whether or not anything moved, because an
unrefreshed date cannot be told apart from an unchecked one. It moves only as far as that pass
actually checked. All five pins read 2026-11-23: the three `github-release` ones because the drift checker
queried them that day, and `mqtt-specification` and `scram-rfcs` because the OASIS page and the
two RFC pages were fetched and read.
A drift check compares each pin with upstream and reports any that moved.

A pin may carry a `hold:` with a reason, and the checker then reports it as **HELD** rather than
DRIFTED. The gap is still measured and printed; only the alarm is suppressed. A checker that
cries drift on a decision already taken gets its exit code ignored, and then it stops catching
real drift. No pin
here is held today; the NATS holds were removed on 2026-10-07 when their reason went away.

Remove a `hold:` the moment the reason stops being true, so the alarm comes back on.
