# Roadmap

natsmqtt5's goal is MQTT 5 coverage, so this list is ordered by conformance: violated MUST
statements a conforming client hits in normal use, then MUSTs on rare or optional paths, then
SHOULDs, then features the spec defines that the broker does not offer. Operational work that is
not about conformance comes last. The order comes from the statement-by-statement review in
`CONFORMANCE.md`; re-run it when the code or the spec has moved a lot. Each entry says what breaks
today and cites the statements it touches.

**No known MUST violation is open.** The table in `conformance/mqtt5-statements.tsv` has no VIOLATED
or UNSURE row (a test enforces it). Tiers 1 and 2 are windows inside MUSTs the table counts as met:
each needs a particular failure (a broker killed at one instant, a payload near `max_payload`) and
names it. Entries are checked against the code each time the review is re-run (last: 2026-11-26; the Receive Maximum entry, which §4.13.1-1 made a MUST, was done in v0.11.3).
Every entry opens with a **Blocked by:** line saying what stops it: *nothing* (a pass can take it), *a decision*,
*a release*, *a major version*, *a cross-broker design*, or *real deployments* (evidence only a user's workload gives).
Tier 3 was closed on 2026-11-28. The whole file was audited against `main` on 2026-11-26 (Tier 2 closed 2026-11-25, #264-#268; the v1.3.0 defaults, #270, left the entries under Operations).

# Migration from nats-server's MQTT

The second goal, beside conformance: every supported deployment moves from nats-server's built-in MQTT with **no
change on the client side**. `site/src/migrate.md` lists what moves and `cmd/natsmqtt5/migration*_test.go` proves
it. No MUST entry is open, so these come next, from the most disruptive (clients must change or cannot move, times
how common) to the least.

## Several accounts behind one address

**Blocked by:** a design. A multi-tenant nats-server serves every account on one MQTT port; one natsmqtt5 serves one
account, so tenants cannot keep their address. `-auth-nats` already learns each client's account; what is missing is
per-account NATS connections and JetStream assets in one process.

## Sparkplug B certificate topics

**Blocked by:** nothing. nats-server keeps NBIRTH and DBIRTH as retained copies under `$sparkplug/certificates/` and
restamps NDEATH and DDEATH; Sparkplug host applications subscribed there see nothing after the move.

## Auth callout under -auth-nats

**Blocked by:** nothing. Untested, and a callout is not told the MQTT client ID or connection type.

## Leafnodes, gateways and JetStream domains

**Blocked by:** nothing. The migration tests cover one server and a three-server cluster. Run both ways of moving
against a leafnode with a JetStream domain (which may need a `-js-domain` flag) and across a gateway.

## Close the connections still on nats-server

**Blocked by:** a design. With `-nats-mqtt-coexist` a client moves when it reconnects, and a DNS change closes
nothing. nats-server can kick a connection through its system account; test that, or a natsmqtt5 option for it.

## Side by side: what comes twice, and how fast

**Blocked by:** real deployments. A nats-server QoS 0 subscription gets another nats-server client's QoS 1 or 2
publish twice. The bridge handles those one at a time and its rate is not measured.

## Smaller gaps

**Blocked by:** real deployments. `deny` in natsmqtt5's own rules files; client certificates that nats-server maps
to a user by email or subject (`verify_and_map`); the import holds the whole backlog in memory.

# Tier 1: MUST statements a conforming client hits in normal use

No entry is open. The replay cursor (2026-10-31, `replay_cursor.go`, `replay_cursor_test.go`) closed the last two: a
resume replays from a per-session cursor, so a message whose live copy never came, or came late, is sent however long
ago it was stored, and nothing completed is sent again [MQTT-4.4.0-1], [MQTT-4.3.3-2], [MQTT-4.3.3-6]. What it left is
in Tier 2.

# Tier 2: MUST statements on rare or optional paths

Nothing open. Every entry that was here is implemented; their records, with what each left behind, are under
"Implemented, with what each left behind" below.

# Decisions for a major version

Nothing open. `SharedQoS2` and `QueuePlainPublishes` were the last two entries; both became the default in v1.3.0
(2026-11-26, CHANGELOG 1.3.0, MIGRATION.md) without a major version, on the maintainer's decision that the
current adoption allows it. Each has a pin (`PinSharedQoS2`, `PinQueuePlainPublishes`) for the old behaviour.

# Tier 3: SHOULD statements

Nothing open (closed 2026-11-28). What could be built is built; what could not is a limit of the specification or of
NATS and is in the README, "Known limits". The records are below, under "Implemented, with what each left behind".

# Tier 4: features MQTT 5 defines that the broker does not offer

## Outbound topic aliases: what is still not measured

**Blocked by:** a trial. A full table now admits a name on its second sighting (CHANGELOG 1.3.0; measured
2026-11-01 in `outalias_measure_internal_test.go`: the skewed mix at a table of 8 saves 32% against 19%, a round robin
over 40 names 6% against 0%, no mix or table sends more bytes than before). A seen-once set larger than 32 names did
worse on the skewed mix (256: 26%).

- [ ] CPU of the encode (aliasing encodes twice on a miss), and clients in the field that mishandle aliases, which only a
  trial tells; v1.0.0 users who see one pin `PinOutboundTopicAliases: Ptr(false)`.

# Implemented, with what each left behind

## Settings only an embedding application could change

**Done (2026-12-17):** the entry counted 13 fields of `broker.Options` the command never set. Thirteen became flags on
2026-12-12 and 2026-12-13, and a recount on 2026-12-17 of the fields of `Options` against `cmd/natsmqtt5` (a field counts as
reached when the command names it or its `Pin` twin) finds five unreached: `Conn` and `Listener`, which the command builds
itself, and `Authenticator`, `Authorizer` and `Auther`, which are the entry "The program cannot authenticate or authorize
clients" under Tier 4. The five defaults that became on by default (`RestrictDollarTopics`, `DurableWills`,
`QueuePlainPublishes`, `SharedQoS2`, `OutboundTopicAliases`) were already flags, `-restrict-dollar-topics` and the like,
through their `Pin*` fields. **Left:** the `Pin*` fields could fold into the plain settings, since only Go code needed to
tell "unset" from false; nothing in the program needs it.

## A killed broker's sessions end on their own interval

**Done (2026-11-28):** the Tier 3 membership entry said a killed broker's session holding its shared group until the
store's reclaim (`MaxSessionExpiry`, an hour) "needs nothing built". It was a MUST window [MQTT-4.1.0-2]: an `Attached`
record was resumable whatever its interval, so a client that asked for 0 got Session Present 1. The claim now records
the CONNECT's interval (`ExpiryKnown`), a claim of a dead broker's interval-0 session starts a new one, and each broker
releases the records of an owner silent for 30 s (`sessionstore/orphan.go`), marked `Orphaned` so their shared messages stay
held until the interval passes (`killed_expiry_test.go`; a cut-off broker over three servers in
`killed_expiry_cluster_test.go`). **Left:** see "Releasing a dead broker's sessions" under Operations.

## A held shared message: the killed-broker window and the packet identifier

**Done.** With the defaults (`SharedQoS2` on, persistent sessions) the survivors hold a killed broker's QoS 1 and 2
messages for the client past the AckWait
(`TestWithTheDefaultsAKilledBrokersHeldSharedMessageStaysTheClientsPastTheAckWait`, `NATSMQTT5_SLOW_TESTS=1`, in CI).
With `SharedQoS2` pinned off the message can be seen twice, never lost; that and the Receive Maximum slot a handed-back
message keeps [MQTT-3.3.4-9] are in the README's Known limits.

**Decided (2026-11-01):** no per-group `SharedHoldLimit`: measured over a three-server cluster
(`TestClusterAMessageHeldPastTheSharedHoldLimitGoesToAMemberOnAnotherServer`) the one limit behaves as on one server,
and no deployment has asked for a value per group. Revisit if one does.

## A message's wait is counted from this broker's receipt, and in whole seconds

**Done (opt-in):** `Options.PublisherClockExpiry` (`-publisher-clock-expiry`, off by default) makes the publishing
broker stamp `Mqtt5-Published-At` (nanoseconds) on a PUBLISH that carries a Message Expiry Interval, and a receiving
broker counts a live copy's wait from it (`arrivedAt`, `natsmsg/expiry.go`). A stamp later than the receiver's clock counts as
no wait, so a clock running ahead cannot shorten the interval; a stored copy still counts from the JetStream timestamp.
The trust caveat is on the option and in the README. Tested with a delayed NATS leg
(`publisher_clock_expiry_test.go`) and, since 2026-11-28, with the delay on the route between two cluster servers
(`TestClusterPublisherClockExpiryCountsTheTimeOnASlowRoute_MQTT_3_3_2_6`). Whole seconds are the wire's, in the
README's Known limits.

## A shared subscription's membership: the edges left

**Done.** A shared subscription ends when its last session does (`shared_members.go`), a killed broker's included, now
that its sessions end on their interval (above). A record that a broker still serves (`Attached`) and that does not list
the group is not swept, because a SUBSCRIBE writes the entry before the record; a released one that does not list it is.

- **Done (2026-11-01):** the race of a last leaver and a joiner is closed by a lock. JetStream has no conditional consumer
  delete, so a join (`joinGroup`) and the last leave's recheck-then-delete (`endGroup`) take a per-group lock, a create-only
  key `lock.<hash>` in the `<StreamPrefix>_share_members` bucket (taken over by compare-and-set after `shareLockStale`, 10 s,
  if its holder was killed). The leaver rechecks the members under the lock, so it finds a joiner's entry and keeps the
  consumer; a joiner arriving while the leaver deletes waits for the delete and then makes a consumer that begins before
  its SUBACK. Tested with the leaver held at both points, embedded and on a three-server cluster in containers
  (`shared_race_test.go`, `TestClusterALastLeaverDoesNotDeleteTheBacklogOfAJoinerOnAnotherBroker_MQTT_5_0_4_8_2`); both
  fail without the lock. **Limit, not buildable:** the lock binds only brokers that take it. An earlier release's broker
  deletes unconditionally, so in a mixed fleet its leave can still take a joiner's backlog (a message published after the
  joiner's SUBACK and before the delete is lost to that group). The consumer cannot be fenced from the server side: a
  delete cannot name a revision or a consumer-info version, and an update cannot stand in for a delete. Lifted by upgrading
  every broker, or by NATS offering a delete conditional on the consumer being unchanged (none up to nats-server 2.15.2).

## QoS 2 on shared subscriptions

**Blocked by:** nothing; the default flip is done (2026-11-26, v1.3.0, taken as a documented default flip with
a pin, `PinSharedQoS2`, as v1.0.0 did). Every duplicate window below is closed, or is the same as what QoS 2 without a
shared subscription has.

1. **Closed (2026-11-01).** The late backlog (*A default queue that failed at startup*): a message the group acknowledged
   from the backlog before its live copy reached this broker was delivered live as well. A group consumer now carries the
   stream sequence it started after in its metadata (`natsmqtt5-start-seq`, written by whichever broker makes it, while
   nothing has been delivered from it, so the value is exact), and a late backlog skips the live copy of everything
   above it (`TestALateBacklogSkipsTheLiveCopyOfAMessageTheGroupAlreadyAcknowledged_MQTT_4_3_3_2_MQTT_4_8_2_5`, which
   failed before: 3 to 7 of ten came twice). It changes no `DeliverPolicy`, so a mixed-version fleet still
   works; what an earlier release's broker does is update the consumer and drop the metadata, and then the check falls
   back to the acknowledgement floor, with the window as it was. A consumer that has already delivered when a new
   broker first sees it has no start either.
2. **Closed within AckWait.** A message pulled and sent but not yet checkpointed: for QoS 2 there is no such moment,
   since `deliver` and `deliverBurst` (`conn_subscribe.go`) write the record before the PUBLISH. Killed the instant the
   client has the PUBLISH, the survivor resends it with DUP and the original identifier and the other member is never
   given it (`TestAKilledBrokersSharedQoS2MessageJustSentIsCompletedByTheSameClient_MQTT_4_8_2_4_MQTT_4_8_2_5`, which
   fails with the write before the PUBLISH removed).
3. **Closed within AckWait.** A broker killed after reading the PUBREC and before writing the record that names the
   PUBREL: the record still names the PUBLISH, the survivor holds the message again and resends it with DUP, the client
   answers PUBREC again ([MQTT-4.3.3-10]) and the exchange completes; the other member is never given it
   (`TestAKilledBrokersSharedQoS2MessageAnsweredBeforeItsRecordIsCompletedByTheSameClient_MQTT_4_8_2_4_MQTT_4_8_2_5`, with
   `SetPubrecGate` holding the PUBREC before `awaitPubcomp`; it fails if a restore hands a pre-PUBREC entry back).
4. **Closed (2026-11-01).** A killed broker's held messages were held again only when the session was restored, so a
   client away longer than the AckWait (30 s) found its message given to another member and was then sent it as well.
   `Broker.holdOrphans` (`shared_held.go`, started with `SharedQoS2` and persistent sessions) reads the session records every
   AckWait/3 and says `+WPI` for the Ack subjects that a record Attached to a broker that does not answer a liveness
   request names (`sessionStore.orphanedHolds`), without restoring the session. It lasts as long as the record, or
   `SharedHoldLimit` from the first sighting, after which the message goes back to the group once
   (`TestAKilledBrokersSharedQoS2MessageIsHeldForAClientAwayPastTheAckWait_MQTT_4_8_2_4_MQTT_4_8_2_5`, which failed
   before: the other member was given the message). The scan reads every session record each interval, which is why it
   runs only with `SharedQoS2` (on by default since v1.3.0, so for every deployment with persistent sessions: see
   "The v1.3.0 defaults" under Operations).
5. **Closed for a held shared message (2026-11-01); the rest is a documented limit.** `checkpointNow` dropped the record
   write's error, so a PUBLISH could go out after a failed write. For a message held in a shared group (`recordQoS2`,
   `conn_subscribe.go`) the delivery now fails when the write does: the message is not sent but handed back to the group, the
   connection ends, and a PUBREL whose record cannot be written is held (`drainPubrels`, `conn_publish.go`) until the client is
   back (`shared_qos2_record_test.go`, both fail without the change; the write is made to fail with
   `SetSessionSaveFault`). **Limit, not buildable:** with `SessionCheckpointInterval` negative, or without
   `PersistentSessions`, no record is written, and a message that is not held in a shared group is still sent after a
   failed write (it is the session's alone, so there is nowhere better for it to go). A broker killed then loses the
   in-flight state, and the client may get the message twice, as for QoS 2 without a shared subscription; the README says
   so. Lifted by turning the checkpoint on (not a NATS limit).
   Item 5's two tests and the killed-broker case of item 4 now also run over a three-server cluster with replicated streams
   and buckets (`shared_qos2_cluster_test.go`, `TestClusterASharedQoS2...`): the hand-back goes to a member on another
   server, and a PUBREL waits for a client that returns to another server. The orphan scan reads the replicated session
   bucket within AckWait/3, which does not fit at the tests' 900 ms AckWait, so that test uses 4 s; the default AckWait
   (30 s) gives it 10 s.

Flipping the default is no longer blocked by a duplicate. It is blocked by the decision above; do it with the entry 3
below (an `Options` field and a `*bool` pin like `PinDurableWills`, a CHANGELOG line that names the SUBACK change, a
MIGRATION.md note) in a major release, or earlier only if the human takes it as a default flip.

**Today:** a QoS 2 request on a `$share/` filter is granted QoS 1, reported
honestly in the SUBACK, which [MQTT-3.8.4-7] permits.

**Why it is hard:** a shared subscription is a work queue, and QoS 2 is a
four-step conversation with one specific client. Once a QoS 2 message has been
offered to a group member it must stop being the group's message and become
that member's, durably, so a broker that has never seen the exchange can still
tell "delivered" from "possibly lost". JetStream can record "unacked on
consumer G" but has no concept of "unacked by member B".

**Shape:** a separate arbitration stream with create-only compare-and-set for
ownership, a private per-member copy of the message, and cleanup for every way
the exchange can end: unsubscribe, disconnect, session expiry, takeover.

The shared backlog changed this: a member takes a message off the group's consumer
and the message becomes that session's in-flight state, exactly the handover
described above, and QoS 1 is held in JetStream until its PUBACK (`shared_held.go`). The
separate arbitration stream is therefore not needed; what is needed is below, in
the order that ships something each time. SUBACK keeps granting QoS 1 on `$share/`
(`conn_subscribe.go`, the cap before `granted`) until the last piece is done, so the
first two change nothing a client sees.

### 1. Done (2026-10-31): a held QoS 2 message survives a killed broker and a takeover

`Options.SharedQoS2` (`-shared-qos2`, on by default since v1.3.0) lifts the cap; with it a message held
before its PUBREC is resent with DUP and its original identifier after a SIGKILL
and after a takeover, and the group's other member is not given it
(`shared_qos2_test.go`). Found on the way: a broker that lost a session to another
broker handed its held messages back to the group (`discardMoved` now keeps them).
Not covered then: a message pulled but not yet checkpointed when its broker dies. For
QoS 2 the record is written before the PUBLISH, so within the AckWait this is closed
(**Blocked by**, window 2); a client away past it is window 4.

### 2. Done (2026-10-31): the ownership point, acknowledged to the group at PUBREC

Once the record naming the PUBREL is written (`handlePubrec`, `settleOwned`) the
JetStream message is acknowledged, `handBackHeld` skips an entry that
`awaitingPubcomp`, and a restore acknowledges a `Rel` entry still naming one. Tested
past PUBREC with an unsubscribe, a clean start, a session expiry, a returning client
and a SIGKILLed broker; before PUBREC the end of the session still gives the message
to another member. An UNSUBSCRIBE does not hand back a message already sent (QoS 1
either): it stays the session's until the exchange ends. Not covered then: a broker
killed after the PUBREC is read and before its record is written. Closed for a client
back within the AckWait (**Blocked by**, window 3); one away past it is window 4.

### 3. Done (2026-11-26): grant QoS 2 on `$share/` by default

Done in v1.3.0 (pins, flag, CHANGELOG and MIGRATION.md as described). It asked to make `Options.SharedQoS2` the default once the duplicates under **Blocked by** are settled,
keep an explicit opt-out (an `Options` field and a flag, since `false` is the zero value), add a CHANGELOG line that
names the SUBACK change, and document it in the README. The SUBACK test moves from QoS 1 to the
requested QoS ([MQTT-3.8.4-7]); with the switch off a QoS 2 request is still
granted QoS 1.

## The replay cursor: what falls back to the time rewind, and what waits for a resume

**Done.** What is left is costs not yet measured (see "Operations").

**Measured (2026-11-01, `TestClusterReplayCursorCostPerSubscribeAndPerDelivery_MQTT_4_4_0_1`, three `nats:2-alpine`
servers in Apple containers, an R3 queue):** a SUBSCRIBE costs one stream info request (3-7 ms). 4496 deliveries
behind a hole take 2.5 s with the scans on (33 consumer creates, 25 deletes, 8 stream infos, about 8 creates per 1024
deliveries) and 3.0 s with them off, so the scans are not visible in the delivery rate. The 400 ids past the record's
bound are written as 2 chunks, at the checkpoint and the release. The cost is bounded and small; no change made.

**Today:** a session whose record or memory has a replay cursor (`replay_cursor.go`) is replayed from it; one without is
replayed from `OfflineQueueRewind` before its release, as before, and keeps the rewind's limits: a message whose live
copy never came and that is older than the rewind is lost, and a late copy more than `deliveredSeqWindow` (8192)
sequences below what the session has delivered is not noted [MQTT-4.4.0-1]. A session is without a cursor when:

1. it was restored from a record written before the cursor existed, until its first replay reads the queue to its
   end (one absence, once, after the upgrade);
2. it left more than 1024 holes (`maxReplayHoles`), or more than 16384 ids above the cursor (`cursorIDBound`);
3. a SUBSCRIBE could not read the queue's last sequence, or its filter cannot be narrowed to queue subjects.

**Recovered while connected (2026-10-31):** after 1024 deliveries without a cursor (`cursorScanAfter`), a restart scan
(`restartCursor`) reads the session's subjects from where a rewind started now would (`OfflineQueueRewind` ago,
the cursor's *base*) and sets the cursor with the holes it found. So (1), (2) and the unreadable-sequence half of (3)
recover without a resume. It promises only what the rewind would, never more, because it cannot know what was owed
before it. Three interleavings defeat a naive restart (the cursor at the stream's end, or from the scan with no base),
and each has a guard. The randomized model in `cursor_model_internal_test.go` (400 seeds) fails with either of the
first two removed; it keeps every id, so the third is a unit test:

- *A live copy below base, late.* Message f, stored more than a rewind ago, has its live copy arrive after the
  restart, and is unsent when the connection ends; the rewind starts at f (`away.fromSeq`) and sends h, f < h < base,
  whose live copy never came. The restart never read h. Guard: a live or late copy below base drops the cursor
  (`addHoleLocked`), and the rewind runs.
- *The connection holds a message below base* when the restart applies: the same, with f already in hand. Guard: the
  restart refuses.
- *A scan longer than the rewind*: the ids delivered from base up are kept for twice the rewind, and are what tell a
  hole from a delivered message; past that a completed QoS 2 message reads as a hole [MQTT-4.3.3-2]. Guard: refused.

A subscription made or replaced while any scan reads (the plain scan included, since 2026-10-31) makes it throw its
result away: the new filter may be owed what the scan read past without looking.

**Done (2026-11-25):** a restarted cursor is in the record, under keys of its own (`RestartCursor`, `RestartBase`,
`RestartHoles`), so a broker restart or a session restored elsewhere replays the hole the time rewind no longer reaches
(`replay_cursor_restarted_record_test.go`, which fails without it: a broker killed after the scan, a new one on the
same NATS). It needed no major version: `ReplayCursor` is never written for it, which is what an older broker would
have misread (it trusts that cursor for everything below it, and a restarted one does not), and an older broker
ignores the new keys and uses the time rewind as before. **Left:** a record an older broker rewrites loses the keys
(a rolling upgrade), so the session is on the time rewind again until its next scan. The other half of (3), a filter that cannot be narrowed, still never scans. Each restart
scan reads up to one rewind of the session's subjects per 1024 deliveries while it keeps being refused (a session
with more than 1024 holes inside one rewind); not measured.

**Recorded with the cursor (2026-10-31):** a record carries the delivered ids past `maxStoredDelivered` (4096) in
chunks in the payload bucket (`DeliveredSpill`, `spillDelivered`), up to 65536 more, so a session with more ids than
that above its cursor keeps the cursor in its record (`replay_cursor_spill_test.go`: 4396 ids, a restart, the message
older than the rewind sent and none repeated). The chunks are cut where an id's hash says (`endsChunk`), so ids trimmed
off the front or appended leave the others' keys alone and only the changed ones are written; they share one
deadline (`sessionOpTimeout`); ids not written (the deadline, a failed put, over 1024 chunks) take the cursor out of
the record as before, and a chunk that cannot be read on restore does the same (the replay uses the time rewind and
may repeat). They go with the session: Clean Start and the sweep delete the owner's payloads, and a record that stops
naming a chunk has it deleted. A record with 4096 ids or fewer is written as it was, so an older broker reads it, and
an older broker reading one with chunks restores the ids in the value and ignores the key. Left from it: the
checkpoint and late-copy writes are tested for the chunks (`spill_delivered_internal_test.go`) but only the release is
driven over a socket and a killed broker's checkpoint with chunks is not; a restore reads the chunks one after the
other (up to 128 gets at the cursor's bound), and a checkpoint sorts every id each time, neither measured; a failed
chunk write is retried at the next change, not by itself.

**Also:** a hole is sent only at the next resume. A message whose live copy never comes stays owed while the client is
connected, which [MQTT-4.4.0-1] allows (it requires the resend on reconnect) but a client cannot tell from a lost one.
A scan that finds a hole older than a few seconds could hand it to the catch-up path: **done (2026-11-24)** under `ReconnectCatchUp` (`holeLoop`, see DurablePublish item 1 below); without that option a hole still waits for the next resume. **Done (2026-11-04):** a resume
whose queue read fails (an error other than an empty or unanswered fetch, which are read again since 2026-10-31) is
read again while the client stays connected, 250 ms doubling to 5 s for at most 30 s (`readUntilDone`, `replay_offline.go`;
`replay_read_retry_test.go`, which fails without it). **Left:** past 30 s it gives up and logs "what it held is lost
for this session" as before, until the next resume; the retry holds live messages back while it runs
([MQTT-4.6.0-5]), so a queue that is down for the whole 30 s delays a resumed client's live traffic by that much (not
measured); the time-rewind path shares the helper but only the cursor path is tested. Each SUBSCRIBE costs a
stream info request and each 1024 deliveries a filtered read; both measured above.

## DurablePublish does not cover live delivery to subscribers on other brokers

**Done.** Items 1-3 below are implemented.

**Reproduced and closed for routes (2026-11-01):** with the subscriber's server cut off from its peers (`Isolate`) and
both brokers still connected to their own servers, a QoS 1 message published meanwhile was stored in the R3 queue and
never reached the subscriber. The event exists after all: the server sends its clients an INFO with the cluster's
client URLs when a route goes or comes, which nats.go keeps as `DiscoveredServers()`. `nats_routewatch.go` polls that set
(every 200 ms) under `ReconnectCatchUp`; a change is treated as a drop (live copies held), and once it has stayed the
same for 1.5 s the sessions catch up from the queue as after a reconnect. Test:
`TestClusterReconnectCatchUpSendsWhatARouteLostWhileBothBrokersStayConnected`. What it does not see: a flap shorter
than the poll, a route the server has not noticed is dead (its pings take minutes unless `ping_interval` is set), and
a broker that sets `nats.IgnoreDiscoveredServers`. An isolation longer than the broker's will-bucket check (about
14.5 s) closes its clients regardless.

**Design (2026-10-31).** No new stream and no subject change: the queue stream already holds a copy of every QoS 1
and 2 message published through a broker, stored before its live copy goes out (`offlineQueue.keep`), and a
connected session can already read it in order (the catch-up of `replay_catchup.go`). So the smallest closure is to make a
connected session catch up when its broker knows it missed live copies. The one event a broker sees is its own NATS
connection dropping (nats.go's disconnect and reconnect handlers, chained onto any the caller set). A stream over
the live subjects would overlap `$retained.>` (JetStream refuses it) and needs a subject layout change; per-session
JetStream consumers cost a consumer per subscription. Neither is needed for the drop.

**Done (2026-10-31):** `Options.ReconnectCatchUp` (`-reconnect-catch-up`), off by default, an error with
`DisableOfflineQueue` (`nats_reconnect.go`). On the drop every connected session holds its live QoS 1 and 2 copies back;
on the reconnect each reads the queue from `OfflineQueueRewind` before the drop, or from just after the newest
sequence the broker had seen if lower (a server dead behind an open socket is noticed only when the pings fail), no
lower than it can read without sending a delivered id twice (`session.catchUpFloor`), and only what was stored after
each subscription (`subscription.since`). A catch-up read cut by a second drop starts again after it rather than
closing the client. Tests: `reconnect_catchup_test.go` (two brokers on one NATS, a proxy that drops or stalls one
broker's connection: QoS 1 in order, QoS 2 once, repeated drops, a stall noticed past the rewind, a subscription
made after the message) and `TestClusterReconnectCatchUpSendsWhatWasPublishedWhileTheSubscribersServerWasDown`
(three servers, the subscriber's server killed and restarted).

**Left:**

1. **Done (2026-11-24):** route flaps and the losses no event reports. nats.go has no event for them
   (`DiscoveredServersCB` fires only for a URL the connection has never seen, so a route that comes back after a
   flap is silent, and `IgnoreDiscoveredServers` stops `DiscoveredServers` changing at all), so the broker no longer
   waits for one: under `ReconnectCatchUp` each connection runs `holeLoop` (`replay_holewatch.go`), which every 30 s scans
   its session's cursor for holes and sends those at least that old while the client stays connected
   (`TestReconnectCatchUpSendsAHoleWhileTheClientStaysConnected_MQTT_4_4_0_1`, a live copy withheld with no drop at
   all; fails without the loop). A lost live copy is found and sent within one to two intervals whatever lost it.
   **Left:** that is one stream read per connected session per interval (a scan reads from the cursor to the
   stream's end; not measured), and a session without a cursor (see the replay-cursor entry) is not scanned.
2. **Done (2026-11-24):** a live copy nats.go drops as a slow consumer is reported through the connection's error
   handler; `slowConsumer` (`nats_reconnect.go`) holds live copies and 1.5 s after the last report starts the same catch-up
   as a reconnect, from `OfflineQueueRewind` before the report (`reconnect_slow_consumer_test.go`, which fails without
   it: a held handler and a two-message pending cap make nats.go drop five of eight). Not measured: a slow consumer
   that keeps reporting holds live copies back for as long as it does.
3. **Done (2026-11-24):** a message the drop lost that a cursor scan had made a hole before the reconnect's catch-up
   started (the catch-up starts at the cursor) is now sent by the catch-up, which reads the session's holes first, each
   by its sequence, and skips them afterwards (`catchUpHoles`, `replay_catchup.go`;
   `TestReconnectCatchUpSendsAHoleTheCursorLeftBelowItsStart_MQTT_4_4_0_1`, which times out without it). A hole made by
   anything other than a drop is still sent only at the next resume (the *Also* item above).

## DurablePublish: a retry after a refused flush leaves a second queue copy

**Done (2026-10-31):** `Options.DurablePublishDedupe` (off, needs `DurablePublish`). The 2026-10-30 decision rejected
deriving the id from the packet id, because a packet id is reused after its PUBACK and a later message would be
dropped, and asked for a client-chosen id. The broker can keep the packet id safe without the client: the id of a
publish is held per session only until it is acknowledged, and a PUBLISH reuses it only when it is marked DUP and
has the same topic and payload. So an acknowledged publish is never matched, and a different message under a refused
packet id is queued (`durable_dedupe_test.go`, over a socket with real NATS and the flush refused by `cutProxy`; the
default-off behaviour stays pinned by `TestDurablePublishRetryAfterARefusedFlushLeavesASecondQueueCopy`).

**Done (2026-11-24):** `Options.DurablePublishIDProperty`: a client-chosen User Property id, with the client identifier,
becomes the `Nats-Msg-Id`, so a retry under a new packet identifier, without DUP, or after a Clean Start is dropped from
the queue too (`durable_id_property_test.go`).

**Left:** both options are off by default, so the duplicate stays for anyone who sets neither. A retry after the stream's
duplicate window is still queued twice, and the live copy is sent again either way, so a connected subscriber can see it
twice (QoS 1 allows both).

## MQTT 3.1 and 3.1.1 clients: what is left

**Done (2026-12-24):** the broker accepts 3.1.1 and 3.1 on every listener, by default (`-mqtt3`, README, CHANGELOG).
**Done (2026-12-30):** the Paho MQTT 3.1.1 suite runs in CI (`conformance/run-paho311.sh`, 9 of 10; the tenth cannot run, see `conformance/PAHO.md`), and a test sends 3.1, 3.1.1 and 5 through passwords and client certificates on one port.
**Left, in the order it limits a deployment:**

- [ ] **Blocked by:** nothing. Add a per-statement table for 3.1.1, `conformance/mqtt311-statements.tsv`, like
  `conformance/mqtt5-statements.tsv`: id, section, who it binds, class, verdict and the tests that cite it, for the 141
  statements of Appendix B. The ids are all listed (checked against Appendix B on 2026-12-30); the table is not. Take it
  chapter by chapter (3.1 first, since the 3.1 CONNECT differences sit there) and have the repocheck fail when a listed id has no row.
  Read the errata first: the 3.1.1 errata were not fetched, and Appendix B's `3.1.2.7` and `3-8.3-4` are typos of the body's ids.
- [ ] **Blocked by:** real deployments. A v3 client whose publish the Authorizer refuses is acknowledged and the message dropped (3.1.1
  section 3.3.5 allows it); closing the connection is the other allowed answer, and the one that tells the client. Which
  one fleets of old devices want is not known.
- [ ] **Blocked by:** real deployments. Clean Session 0 is bounded by `-max-session-expiry` (an hour by default); a device that is away
  longer loses its session. A separate cap for v3 sessions is an option if that bites.

# Operations (not conformance)

## Client definitions at run time: what is left

1. **A second store for the admin API. Blocked by:** a decision (which backend). The API keeps definitions in a
   JetStream bucket and refuses to start without JetStream. `adminapi.Store` is the seam; `Watch`, now on
   `kvstore.Store`, would have to move into the interface.
2. **A killed broker's Will for a revoked client. Blocked by:** nothing. A broker that adopts a dead broker's
   stored Will publishes it without asking whether the client has since been deleted or disabled.
3. **`clientIds.any` and a session appearing during a CONNECT. Blocked by:** nothing. The owner of the session
   under an identifier is checked before the claim, not inside it, so one created in the milliseconds between is
   resumed. `sessionstore.ClaimFor` could refuse a resumable record of another identity.
4. **`MQTTClient` resources from one namespace only. Blocked by:** real deployments. Watching several, or a
   label selector so that two brokers of one namespace take different clients, is not there. The informer reads
   the API server's CA once, at start.
5. **Password-file users stay connected when removed. Blocked by:** a decision. A defined client is disconnected;
   a user taken out of `-auth-password-file` keeps its connection, as before. Making the file behave the same is a
   change of behaviour.

## The program authenticates and authorizes clients, but cannot reload or check revocation

**Done (2026-12-18):** `-auth-password-file` (bcrypt) and `-tls-client-ca` on one listener, with the Client
Identifier bound to the identity (`cmd/natsmqtt5/auth_test.go`: a real NATS server, TLS sockets and wss).

**Done (2026-12-24):** reload on SIGHUP of the TLS certificate and key, the client CA and the password file
(`cmd/natsmqtt5/reload_unix_test.go`: live connections survive, a bad file changes nothing), and
revocation of client certificates by CRL (`-tls-client-crl`) and OCSP (`-tls-client-ocsp`)
(`cmd/natsmqtt5/revocation_test.go`, real TLS sockets, a real OCSP responder over HTTP).

**Done (2026-12-24):** `-auth-rules-file` (`internal/domains/auth/rules`, `cmd/natsmqtt5/rules_test.go`): publish and
subscribe grants per identity with `%u`/`%c`, subscribe checked by filter coverage, deny by default, and per-identity
Client Identifier prefixes with a check that two known identities cannot claim the same one. The identity is
the Common Name or user name as one string (pinned in `credentials_test.go` and the e2e test). SIGHUP re-reads the
rules and removes the subscriptions and Wills they no longer grant without closing connections.

**Left, in this order:**

1. SCRAM-SHA-256 through `-auth-password-file`: `auth/scram` exists and the command does not offer it, so
   a client that cannot send a password over TLS cannot use enhanced authentication.
2. Close live sessions on revocation. A certificate revoked, a user removed or a CA dropped only stops the
   next connection; the open one runs until it ends. The broker needs a way to close sessions by identity
   (or by certificate serial), then an opt-in flag to do it after a reload.
3. Fetch CRLs without an operator. `-tls-client-crl` reads files, so a CRL that expires fails the
   certificates it covers until someone replaces it. Reload on a timer or a file change, and fetching the CRL
   Distribution Point URLs, would close that; delta CRLs and Issuing Distribution Points are refused today.
4. OCSP only asks about the leaf certificate, one request per uncached handshake and no single-flight, and
   does not use must-staple or a nonce. An offline option (a file of pre-fetched responses) is not built.
5. Rules follow-ups: (a) explicit `deny` lines, for "everything under `site/` except `site/private/#`"; (b) a
   password user and a certificate share one identity namespace, so a certificate whose Common Name equals a user
   name gets that user's rules; tagging the two (or refusing the clash at CONNECT) would remove the operator's
   burden; (c) the identifier-overlap check cannot see certificate identities that have no block, so a
   prefix granted to a named identity can still collide with a certificate identity issued later; (d) a rule's
   maximum QoS and retain flag; (e) a reload that removes an identity's rights leaves its connection open and
   its client is not told which filters it lost.

## Weak TLS settings apply to every client on the listeners

**Blocked by:** *a decision*.

`-tls-min-version`, `-tls-cipher-suites` and `-tls-curves` (done 2027-01-01, `cmd/natsmqtt5/tlspolicy_test.go`) let
an old device in, and they let every other client on those listeners negotiate the same weak settings. The suite is
chosen before the broker has read the CONNECT, so the restriction has to come after the handshake: the listener
accepts the weak setting, and CONNECT is refused when a client not named for it (by identity, Client Identifier or
MQTT version) negotiated it. Where that is written down (`-auth-rules-file` or a file of its own) is the decision.
Choosing at the handshake instead has only what the ClientHello carries (SNI, offered versions and suites) and the
source address to go on.

Also left: the broker does not say which suite and version each client negotiated, so an operator cannot tell when
the last old device is gone and the setting can be removed.

## Splitting the engine

**Blocked by:** a design.

`internal/domains/broker` is still 11,833 lines: `conn` has 131 methods, `session` 111 and `Broker` 82, and the
replay, shared-subscription and checkpoint code reads and writes the fields of all three
([docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), "The engine"). Each step moves state behind a type of its own
before it can move to a package. The first candidates are the replay cursor (`replayCursor` and its holes, which
`replay_cursor_test.go` already models separately), the in-flight set with its Packet Identifiers and send quota,
and the outbound topic aliases.

## The default subject prefix becomes empty in v1.10

**Blocked by:** *a release* (v1.10). The goal is that a default natsmqtt5 is 100% compatible with nats-server's
own MQTT support, which has no prefix. The empty prefix has been selectable since the release after v1.6.0
(`-subject-prefix ""`, `-no-subject-prefix`); the default stays `mqtt` until v1.10, with a warning in the log at
every start that uses it, and the same notice in every release's notes until then.

For v1.10: change `DefaultSubjectPrefix` to none, keep `-subject-prefix mqtt` working, and say in that
release's notes and MIGRATION.md that the default has moved. Until then every release's CHANGELOG entry
repeats the notice, and the warning stays.

What is not covered: a pass over the full conformance run with no prefix (the Paho MQTT 3.1.1 suite and the
conformance tests run with the default), what happens to streams left over from a prefixed run (MIGRATION.md says
to delete them), and the 2 s ping to a dead broker with `-queue-plain-publishes` on.

**Done (2026-12-31), from a user moving off nats-server's MQTT support:** `-allow-dollar-topics` admits named `$` levels
with no prefix (`allow_dollar_topics_test.go`), `$share/g/sensors/#` is pinned as accepted, and a test runs nats-server's
MQTT listener and natsmqtt5 on one account (`nats_server_mqtt_coexist_test.go`): different streams, no shared sessions
or retained messages. **Left:**

- [ ] Carry retained messages over: a `-import-nats-server-retained` pass (or a small command) that reads
  `$MQTT_rmsgs` and stores each message in `MQTT5_retained`. **Blocked by:** nothing, but the stream's record format
  must be read from nats-server's `server/mqtt.go` (v2.15.3 stores them under `$MQTT.rmsgs.<subject>`) and pinned in
  `UPSTREAM.md`. Until then the docs tell users to publish them again with the retain flag, which is untested.
- [ ] The coexistence test runs with the defaults of both servers, one broker and no cluster. Not covered: nats-server's
  QoS 1 and 2 queued messages (`$MQTT_msgs`) for a client that later connects to natsmqtt5, and a user with a
  `$`-level permission set in NATS for MQTT.
- [ ] Conformance run with `-allow-dollar-topics` set (the Paho suite uses the defaults).

## The v1.3.0 defaults: a mixed fleet, a cost and a slower failure

`SharedQoS2` and `QueuePlainPublishes` became the default without a major version (CHANGELOG 1.3.0,
MIGRATION.md). What that left, in the order it limits a deployment:

1. **A rolling upgrade across the liveness subject. Blocked by:** nothing. A v1.2 broker answers liveness checks on
   `<prefix>.$broker.<id>.ping` and a v1.3 one on `<prefix>$broker.<id>.ping` (`livenessBase`, `sessionstore/store.go`), so each
   side finds the other dead and, with `DurableWills` or `PersistentSessions`, adopts its Wills and takes its sessions.
   The upgrade note says to pin `QueuePlainPublishes` off first, which every operator has to read and do. A v1.3.x
   broker could subscribe to both subjects, and ask on both, which makes the mixed fleet safe by construction; the pin
   then only matters for brokers older than that release. Test: two brokers on one NATS, one pinned to the old subject.
2. **The hold-orphans scan, now on by default. Blocked by:** a measurement. `Broker.holdOrphans` reads every session
   record every AckWait/3 (10 s) whenever `SharedQoS2` and persistent sessions are both on, which is now every deployment
   with persistent sessions. The cost per record count is not measured; a bucket of a few hundred thousand sessions may
   want a longer interval or an index of the sessions that hold a message.
3. **A request to a subject nothing serves now times out. Blocked by:** nothing. The plain-publish queue group
   subscribes to `<prefix>.>`, so a request to a subject only a broker would serve (`$ingest` with the option off, a
   JetStream publish to a missing offline-queue stream) is no longer answered "no responders" at once but after the
   client's timeout. Visible in `TestNATSIngestIsOffByDefault` and `TestDurablePublishWithoutTheStreamRefuses...`, which
   pin the option off for that reason. The broker could answer such a request itself, or the queue group could
   subscribe to narrower subjects.
4. **Held shared QoS 1 messages are not handed back after the AckWait. Blocked by:** a decision. With `SharedQoS2` on, a
   shared QoS 1 message held for a dead session stays held until `SharedHoldLimit` (the AckWait-then-hand-back of v1.2 is
   `PinSharedQoS2: Ptr(false)`). Whether the default limit suits an operator whose members are often away is for
   real deployments to say.

## Releasing a dead broker's sessions: what is not measured or covered

**Blocked by:** nothing, but none limits a deployment that has said so.

1. Each broker lists every session record once, 10 s after it starts, to find those attached elsewhere; after that it
   follows the bucket's watcher. The cost of that listing per record count is not measured.
2. The 10 s check and the 30 s of silence are constants. A deployment whose NATS outages cut one broker off for longer
   than 30 s will see its clients disconnected with 0x8E when it returns (their sessions kept for their interval).
3. A record written by an earlier release has no `ExpiryKnown` and keeps the old rule, so the window stays open for a
   broker of an earlier release killed during a rolling upgrade, until the reclaim.
4. Brokers of this release that disagree on `QueuePlainPublishes` answer liveness on different subjects and now release
   each other's sessions after 30 s, where before it took a takeover or the reclaim. The options must agree already;
   item 1 of "The v1.3.0 defaults" (answer and ask on both subjects) removes the hazard.

## The replay cursor and the hole loop: costs and paths not yet measured

Not MUST statements; what the Tier 2 work left unmeasured or untested:

- A filter that cannot be narrowed to queue subjects never scans, and a session without a cursor is not scanned by the
  hole loop.
- Each restart scan reads up to one rewind of the session's subjects per 1024 deliveries while it keeps being refused
  (a session with more than 1024 holes inside one rewind).
- The hole loop reads the stream once per session every 30 s; a slow consumer that keeps reporting holds live copies
  back for as long as it does.
- Spill chunks: a killed broker's checkpoint with chunks is not driven over a socket; a restore reads chunks one after
  the other and a checkpoint sorts every id each time; a failed chunk write is retried at the next change.
- A resume's queue read gives up after 30 s and holds live messages back while it retries; the time-rewind path shares
  the helper but only the cursor path is tested.

## A lone QoS 2 message still waits for two record writes

**Limit, not buildable (audited 2026-11-01; README, Known limits):** the record must say PUBLISH before the PUBLISH and
PUBREL before the PUBREL [MQTT-4.3.3-6], and a client in lockstep has no second message to share a write with, so the two
writes per message are the floor. JetStream has no cheaper durable write than a key-value update, and a write that is not
waited for would let a broker killed after the client has the PUBLISH lose the exchange's state. Lifted only by a faster
store (a quicker disk or `sync_interval` on the NATS server; the broker cannot choose either).

**Done (2026-10-30):** messages waiting together share the record written before their PUBLISH
(`deliverBurst`, `conn_subscribe.go`) and PUBRELs queued while a record is written share the next one
(`queuePubrel`, `conn_publish.go`), so a burst of 32 costs 0.42 ms a message instead of 1.43
(`BenchmarkQoS2DeliveryBurst/Durable`, a subscriber with a persistent session, one client; the
non-persistent ceiling is 0.09 ms). Killed-broker tests cover the burst (`killed_qos2_burst_test.go`).
**Left:** one client in lockstep (`BenchmarkQoS2Delivery`) has nothing to share: two writes a message,
about 2 ms on a loaded host. That needs a write that is not waited for, which [MQTT-4.3.3-6] does not
allow, or a faster store. Not measured with `sync_always` on the NATS server.

A session attached to a broker that died still has its unnamed payloads judged only once its record is reclaimed, or
they age out.

## Retained view: a stale entry that cancels an unseen one

**Done:** a broker cut off past `RetainedTombstoneTTL` no longer serves a retained message another broker cleared
(the sweep compares the view with the stream's count; the purge treats error 10043 as already purged), and after a NATS
reconnect every entry of the view is checked against the stream whatever the counts say
(`TestARetainedViewIsVerifiedAfterANATSReconnectEvenWhenTheCountsAgree`). One lookup per entry per reconnect.
**Done (2026-10-31):** that check runs when the NATS client reports the reconnect (a status listener, so an
application's own reconnect handler on `Options.Conn` is untouched), not at the next sweep up to
`SessionSweepInterval` later (`TestARetainedViewIsVerifiedAsSoonAsTheNATSClientReconnects_MQTT_3_3_1_6`). A check that
fails because JetStream is not answering yet is left to the next sweep.

**Done (opt-in):** `Options.RetainedVerifyInterval` (`-retained-verify-interval`, off by default) makes the sweep check
every entry against the stream at least that often, which finds a stale entry a partition too short for the NATS client to
notice left behind (`TestARetainedViewIsVerifiedOnATimerWhenAskedTo_MQTT_3_3_1_6`). One lookup per entry per interval.

**Left:** without the option, such an entry is served until a count disagrees; no event reveals the partition, so the
default cannot do better without paying a lookup per entry on a timer for every deployment.

## Offline queue for messages published by plain NATS clients

**Blocked by:** a major version, for what is left only: `Options.QueuePlainPublishes` (v1.2.0, on by default since
v1.3.0) queues a plain publish, which is most of this entry. What it cannot do is queue one *without* a second delivery:
a plain NATS subscriber sees the original and then the broker's copy. Avoiding that needs the brokers to be the first to
see the message, which is a subject layout change (MQTT subscribers on subjects only brokers publish to), a wire break
for every broker and plain NATS subscriber.

Only messages that pass through a broker are copied to the queue. They also
reach a shared subscription only through its NATS queue group, as QoS 0
messages do, and NATS still picks members whose client is away, whose share is
dropped.

**Design (2026-10-31).** A copy stored *after* a plain publish cannot be told apart from it: the live copy has
reached subscribers with no id, so every session that had it would get the queue copy again on a resume or a
catch-up, and a shared group would get it twice (queue group and backlog). The broker has to come first. So a
plain NATS client that wants the queue publishes through a broker: on `<prefix>.$ingest.<subject>`, which
nothing but the brokers subscribes to (one NATS queue group), and the broker that takes it does what it does for
an MQTT PUBLISH. The live copy then carries the id and queue sequence, so away sessions are replayed, the shared
backlog hands QoS 1 and 2 work only to connected members (which closes the shared half of this entry for those
messages without touching queue groups), and `ReconnectCatchUp` covers it. Off by default.

**Done (2026-10-31):** `Options.NATSIngest` (`-nats-ingest`, `nats_ingest.go`): topic and QoS checked as a PUBLISH's, a `$`
topic always refused (it would write `$retained` or `$queue`), retained stored, queue copy kept, live copy published, `DurablePublish`'s flush honoured; a request is answered
with `Mqtt5-Msg-Id` and `Mqtt5-Queue-Seq`, or `Mqtt5-Ingest-Error`. Tests (`ingest_test.go`, two brokers on one
NATS, a plain nats.go client): an away session is replayed, a connected one gets it once with its properties, 30
shared jobs all reach the connected member with the other away, QoS 0 is live only, a retained message is stored,
refusals are answered, and nothing answers with the option off.

**Left:**

1. Messages published unchanged on a live subject (above): not queued, and a shared group still gets them
   through its queue group.
2. For those, a QoS 0 or unqueued share NATS hands to a member whose client is away is dropped. MQTT allows that
   for QoS 0; it matters only for a plain publish with `Mqtt5-Qos` 1 or 2, which `NATSIngest` now serves. Leaving
   the queue group while away was evaluated and not built:

The queue group is a property of a NATS subscription on one broker,
while "nobody left" is a fact about every broker's members, which only the membership bucket
knows and which changes between the check and the unsubscribe. A broker that leaves on the
strength of a stale read, or a member that returns while the group is empty, loses live QoS 0
messages that today are at worst dropped for an absent client. Doing it safely needs the
decision to be made against the bucket with a revision check and a re-subscribe on the
reconnect before the CONNACK, which is a design of its own.

## A default queue that failed at startup: a duplicate across brokers

**Blocked by:** nothing buildable; what is left is a documented limit (README, Known limits). A consumer's `DeliverPolicy`
cannot be changed once it exists, so a consumer cannot be created by start sequence without breaking the SUBSCRIBE of a
broker that did not; the recorded start (below) is the additive substitute. It is missing for a consumer made by an
earlier release, for one that had already delivered when a broker of this release first saw it, and, until a broker of this
release next joins, for one whose metadata an earlier release's update dropped. Lifted by upgrading the fleet together, or
by a NATS release that lets a consumer's start be changed.

**Done (2026-10-11):** the broker retries a default queue it could not create, with a doubling wait from 5 s to a
minute, logs at info when it comes up, and `Broker.OfflineQueueActive` says whether it is on.
**Done (2026-10-30):** what the retry starts (`startQueueLoops`) is driven by tests on a broker whose queue came up late
(`queueretry_shared_test.go`): the hold-back loop hands a held shared message to another member after
`SharedHoldLimit`, and the membership refresh keeps the entry of a member that subscribed after the queue came up.
**Decided (2026-10-30):** a session that went away and came back while the queue was off still gets Session Present 1
with nothing replayed, and CONNACK is not changed. [MQTT-3.2.2-3] says the Server MUST set Session Present to 1 when it
has stored Session State for the client, and it has: the subscriptions and the in-flight messages. What the gap lost is
messages that were never kept, the deviation the start-up warning already names; answering 0 would make the client
resubscribe and would drop the state that is there, to report a loss it could not repair.
**Done (2026-10-31):** when the retry succeeds, each live shared subscription made while the queue was off gets its
membership entry and its group's backlog consumer (`Broker.giveBacklogs`, and the refresh for one a SUBSCRIBE made
just as the queue came up), and its connection pulls from it. `TestASharedSubscriptionMadeWhileTheQueueWasOffKeepsItsShareWhileAway`
publishes to the group while that member is away and sees the message wait for it; before, it was lost.
**Done (2026-10-31):** the backlog given late skips the live copy of every message above the group consumer's
acknowledgement floor as it was given, not above the queue's last sequence. A consumer that members on another broker
had made holds every message stored since; their live copies, reaching this broker after the backlog was given, were
delivered too, so the group got them twice, which a shared QoS 2 grant (`SharedQoS2`) forbids [MQTT-4.3.3-2]
(`TestALateBacklogSkipsTheLiveCopyOfAMessageTheGroupsConsumerAlreadyHeld_MQTT_4_3_3_2`; before, about half of ten held
messages came twice). JetStream starts a new consumer's floor one below its first sequence, so a message stored before
the consumer is still delivered live (`TestALateBacklogStillDeliversTheLiveCopyOfAMessageStoredBeforeItsConsumer_MQTT_4_5_0_1_MQTT_4_3_3_2`).
**Done (2026-11-01):** a message the group acknowledged from the backlog before its live copy reached this broker, which
the floor could not tell from one stored before the consumer, is skipped: the group consumer records, in its metadata,
the stream sequence it started after (exact while nothing has been delivered from it), and the late backlog uses that
instead of the floor (`TestALateBacklogSkipsTheLiveCopyOfAMessageTheGroupAlreadyAcknowledged_MQTT_4_3_3_2_MQTT_4_8_2_5`).
The consumer's `DeliverPolicy` is untouched, so a mixed-version fleet still works. **Left:** a consumer with no recorded start (made
by an earlier release, or whose metadata an earlier release's update dropped) is judged by the floor as before.

**Done (2026-11-01):** the start survives an earlier release's update. It is also kept in `start.<hash>` in the
`<StreamPrefix>_share_members` bucket (written with the consumer's creation time, so a copy left by a group that was
deleted and made again is not mistaken for the new one's), and a broker of this release joining the group puts it back
into the consumer's metadata (`TestALateBacklogStillSkipsAnAcknowledgedMessageAfterAnEarlierReleaseDroppedTheConsumersStart_MQTT_4_3_3_2_MQTT_4_8_2_5`,
and on a cluster `TestClusterAJoiningBrokerRestoresTheConsumerStartAnEarlierReleaseDropped_MQTT_4_3_3_2`; the first
fails without the restore). **Limit, not buildable:** a consumer that had already delivered when this release first saw it
has a start that can no longer be known exactly, so it keeps the floor.

**Looked at 2026-10-31, not built, and why it is not an opt-in either:** the fix is to create the group consumer by
start sequence, and there is no additive form of it. (1) A consumer's `DeliverPolicy` cannot be changed on an existing
one, so a broker given the option would fail to update a consumer that a broker without it created `DeliverNew` (and the
reverse), which breaks the SUBSCRIBE of the second broker to join the group: an opt-in that is safe only when every
broker has it set is a flag day, not an option, and the break is in the shared SUBSCRIBE and not in a feature that stays
off. (2) The window is narrower than the cost of closing it: it needs a live copy slower than a member's whole
PUBLISH-to-acknowledgement exchange, in the moment the backlog is given after a default queue failed at startup. (3) A
check by message id against the group's acknowledged set, instead of the floor, would be additive but is a lookup on
every live shared delivery in that window and needs the acknowledged set the consumer does not expose per message.
**Still blocked by:** a release that ships the consumer-by-start-sequence handling readable by old brokers (an updated
consumer config older brokers accept), or a fleet that can be upgraded together; neither is something a pass can decide.

## Without the queue, a client that falls behind still loses QoS 1 and 2

**Done (2026-10-31):** `Options.CloseBehindClients` (off by default): with no queue, the connection of a client that
lost a QoS 1 or 2 message because it was 2048 behind is closed with DISCONNECT 0x97 and its session is kept
(`close_behind_test.go`: a client that reads nothing while 2300 messages are published through a real broker and NATS,
the DISCONNECT, the session resumed, a default broker that stays connected, a client that keeps up, and one with the
queue on that is never closed). The DISCONNECT is written with a short write deadline because the delivery loop holds
the write lock while it is blocked on this very client.
**Decided (2026-10-30), unchanged:** back-pressure (blocking the subscription's NATS handler) is not built. It holds
back only that client's subscriptions, does not slow the publishers, and moves the loss into nats.go's pending buffer
and a slow-consumer report on the broker's one shared connection.
**Done (2026-11-01):** the loss of a message published while a session is away is closed without JetStream:
`Options.AwayBufferMessages` (`-away-buffer-messages`) holds QoS 1 and 2 messages in memory per session and
delivers them in order on resume, and a session that overflows is ended so the CONNACK says Session Present 0
rather than 1 with a gap (`away_buffer_test.go`). Chosen over making Session Present 0 for every no-queue
session because [MQTT-3.1.2-23] requires the session state to be kept for the Session Expiry Interval.
It is memory only: a restart, or another broker taking the session over, loses it (the CONNACK says 0).
**Left:** the message that triggered the close and the ones queued behind it are still lost; without a queue they have
no copy. The limit is the fixed 2048 (`deliveryQueueDepth`), not an option; a deployment that wants a lower or higher
one should say so. QoS 0, and messages published straight onto NATS, are dropped without closing, as with the queue on.

## `Broker.Close` with a client that never reads (found via #216's report, fixed 2026-11-01)

#216's author saw a `Broker.Close` hang. Reproduced under cluster conditions
(`TestClusterCloseReturnsWhenItsNATSServerFreezesDiesOrIsCutOff`: the broker's server frozen, killed and cut off): it
hung, with every fault, because of a client that never reads its socket. Its delivery loop sat inside `Write` holding
the connection's write lock, and `Close` -> `drainConns` -> `conn.shutdown` -> the DISCONNECT write waited for that
lock for ever. `shutdown` now sets a write deadline (`closeBehindGrace`, 2 s) first, which fails the stuck write.
Regression test without a cluster: `TestCloseReturnsWhileAClientThatNeverReadsHasAFullSocket` (fails without the fix).
With the fix all three faults return (about 35 s for the test; the NATS drain's own timeout is 30 s). The shared pull
goroutines (`pullWG`) did not hang with NATS frozen, killed or cut off while one was inside a fetch.

`Close` racing the `catchUpAfterReconnect` goroutine is closed: it is counted in `catchUpWG`, which `Close` waits on after the
connections (a race that could read the queue after `closeNATS`; `TestCloseWaitsForACatchUpAfterAReconnectThatIsStillRunning`
fails without the wait). No hang was ever seen from it.

The Will fence margin from #220 (`fenceAfter = 2*every + selfEvery`): the mechanism is confirmed by
`TestAWillBucketOutageShorterThanTwiceTheCheckIntervalClosesNoClientWhereverItFalls` (a fault on the probe write, 3.5 checks
long at eight phases: it closes the client with the old margin and not with the new). What stays unconfirmed is that a
leader election of 7.5 to 9 s was the cause of the CI flake: `TestClusterAKilledWillBucketLeaderClosesNoClientAtTheDefaultCheckInterval`
passes with and without the fix (the election it gets is shorter than 7.5 s), so no real-NATS test fails without it.

## A claim of a session during a leader election was refused after 5 s (limit raised to 20 s, 2026-12-24)

`sessionstore.ClaimTimeout` (20 s) replaced `OpTimeout` on `ClaimFor`, after the third failure below. Whether it holds is known
once the `cluster` job has run some weeks without `0x83` at `killed_expiry_cluster_test.go:64`; the election time itself is still
unmeasured (the test logs the CONNACK time). If it fails again, measure before raising the limit further. The text below is what
was known before the change.

On 2026-12-21, CI on the merge commit of the v1.4.0 release failed once in the `cluster` job:
`TestClusterASessionReleasedFromACutOffBrokerIsDisconnectedThereAndResumedElsewhere_MQTT_4_1_0_2` got its CONNACK 5.001 s after the
heal with reason `0x83` (implementation specific error), where it expects the session resumed (`killed_expiry_cluster_test.go:64`).
The same job passed on the release PR's identical tree and on a re-run of the failed job, and the test's own comment says the claim
of the session "waits for the election: seconds" after the healed server rejoins and can unseat a stream leader. A 5.001 s refusal
points at a 5 s limit on that wait in the broker, not at the test, though I have not read the code that sets it. What is open:
whether 5 s is the right limit while a leader election runs (the test allows the client 60 s), whether a client that meets it should
get `0x83` or have its CONNECT held longer, and how often this happens off CI. Run the test with `-count` on a loaded machine and
print the time the election takes before changing either side. The run that failed is `50713763767` on `61316ed`.

It has now failed three times in nine days, each time the same test with `CONNACK refused with 0x83` at `killed_expiry_cluster_test.go:64`
and each time green on a re-run of the failed job: 2026-12-16 on the CI of #292 (a change to `UPSTREAM.md` only), 2026-12-21 as above, and
2026-12-24 on `057b084` (run `51482251068`, 26.64 s test time). I have not counted the CI runs in that window, so the rate is not known;
that is the measurement this entry asks for.

## A conformance test that can see its own publish first (2026-12-31)

**Blocked by:** nothing. `TestConformance_MQTT_4_9_0_3_PacketsAreStillProcessedWhileTheQuotaIsZero` (`conformance_part3_test.go`) failed once on
`test (stable, macos-latest)` in run `53036431936` (PR #319, a change that does not touch the code it exercises): it expected `m2` and got `own`.
The client subscribes to `zq/#`, then publishes `own` on `zq/elsewhere`, which its own subscription matches. `m2` was queued for it first, but the
two arrive by different paths, so on a loaded machine `own` can be delivered before `m2` is released by the PUBACK. The job took 993 s of the
20 minute limit. It passed on the re-run of the failed job, on the other three jobs of that run, and 30 times in a row on a quiet laptop.

- [ ] Publish the test's own PUBLISH on a topic outside `zq/#` (the subscription can be `zq/x`), or have the test read until `m2` and fail only if it
  never comes, so the assertion is about the quota and not about delivery order between two paths. This is a reading of one failure; the order
  of delivery was not logged.
