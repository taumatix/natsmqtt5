package sessionstore

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/taumatix/natsmqtt5/internal/domains/cluster"
)

// These are the store's own tests: the end-to-end suite in persistent_test.go
// proves a client sees its session come back, and these pin the decisions that
// a client cannot observe — how a Client Identifier becomes a key, which
// records the sweep is allowed to delete, and who wins when two brokers claim
// the same session at once.

func TestSessionKeyRoundTripsEveryClientIdentifier(t *testing.T) {
	for _, clientID := range []string{
		"plain",
		"with.dots",
		"with spaces",
		"with/slashes",
		"nats>wildcards*here",
		"café ☕ δοκιμή",
		"\x00\x01\xff",
		strings.Repeat("x", 128),
	} {
		key := cluster.Key(clientID)
		assert.True(t, keyLegalForNATS(key), "key %q for client %q is not a legal key-value key", key, clientID)

		back, err := cluster.ClientIDFromKey(key)
		require.NoError(t, err)
		assert.Equal(t, clientID, back)
	}
}

// An identifier over 128 bytes is keyed by its hash: short whatever its length, distinct for
// distinct identifiers, and never the key of one written whole.
func TestSessionKeyOfALongClientIdentifier(t *testing.T) {
	long := strings.Repeat("x", 65535)
	key := cluster.Key(long)
	assert.True(t, keyLegalForNATS(key), key)
	assert.Len(t, key, 65)
	assert.Equal(t, key, cluster.Key(long))
	assert.NotEqual(t, key, cluster.Key(long[1:]))
	_, err := cluster.ClientIDFromKey(key)
	assert.Error(t, err)
}

// keyLegalForNATS mirrors the key rule nats.go enforces, so a change to the
// encoding that produced an unusable key would fail here rather than at a
// client's first reconnect.
func keyLegalForNATS(key string) bool {
	if key == "" {
		return false
	}
	for _, r := range key {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-', r == '/', r == '_', r == '=', r == '.':
		default:
			return false
		}
	}
	return true
}

func TestRecordResumability(t *testing.T) {
	now := time.Date(2026, 9, 13, 12, 0, 0, 0, time.UTC)

	for name, tc := range map[string]struct {
		rec  Record
		want bool
	}{
		"attached to a broker": {
			rec:  Record{Owner: "broker-a", Attached: true},
			want: true,
		},
		"attached to a broker that died past the deadline it would have had": {
			rec:  Record{Owner: "broker-a", Attached: true, ExpiresAt: now.Add(-time.Hour)},
			want: true,
		},
		"released, deadline ahead": {
			rec:  Record{Owner: "broker-a", ExpiresAt: now.Add(time.Minute)},
			want: true,
		},
		"released, deadline passed": {
			rec:  Record{Owner: "broker-a", ExpiresAt: now.Add(-time.Second)},
			want: false,
		},
		"released, never expires": {
			rec:  Record{Owner: "broker-a", ExpirySeconds: neverExpires},
			want: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.rec.Resumable(now))
		})
	}
}

func TestExpiryDeadline(t *testing.T) {
	now := time.Date(2026, 9, 13, 12, 0, 0, 0, time.UTC)
	assert.Equal(t, now.Add(30*time.Second), expiryDeadline(now, 30))
	assert.True(t, expiryDeadline(now, neverExpires).IsZero(),
		"a session that never expires must carry no deadline")
}

// A record written by a broker speaking a version this one does not know is
// refused rather than half-read, which is what lets the format change later.
func TestDecodeRecordRefusesAnotherVersion(t *testing.T) {
	_, err := DecodeRecord([]byte(`{"Version":99,"ClientID":"x"}`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "version 99")

	_, err = DecodeRecord([]byte(`not json`))
	assert.Error(t, err)
}

// fakeEntry is a key-value entry a test can hand straight to onUpdate, so the
// decision can be examined without racing a real bucket to produce the event.
type fakeEntry struct {
	key   string
	value []byte
	op    jetstream.KeyValueOp
}

func (e fakeEntry) Bucket() string                  { return "test" }
func (e fakeEntry) Key() string                     { return e.key }
func (e fakeEntry) Value() []byte                   { return e.value }
func (e fakeEntry) Revision() uint64                { return 1 }
func (e fakeEntry) Created() time.Time              { return time.Time{} }
func (e fakeEntry) Delta() uint64                   { return 0 }
func (e fakeEntry) Operation() jetstream.KeyValueOp { return e.op }

// What the watcher does with each kind of bucket event, which is the whole of
// this broker's answer to "have I lost this session?".
func TestOnUpdateDecidesWhoHasLostASession(t *testing.T) {
	const mine, theirs = "broker-me", "broker-them"

	for name, tc := range map[string]struct {
		entry fakeEntry
		want  string // the Client Identifier reported lost, "" for none
	}{
		// A Clean Start deletes the record before writing a fresh one, and a
		// delete carries no value — nothing in the event says who did it. Acting
		// on it means disconnecting the client that has just connected. Nothing
		// is lost by ignoring deletes: a claim that takes a session away always
		// finishes with a Put naming its new owner.
		"a delete says nothing about who deleted it": {
			entry: fakeEntry{key: cluster.Key("c"), op: jetstream.KeyValueDelete},
			want:  "",
		},
		"a purge says nothing either": {
			entry: fakeEntry{key: cluster.Key("c"), op: jetstream.KeyValuePurge},
			want:  "",
		},
		"another broker's claim is a loss": {
			entry: fakeEntry{
				key:   cluster.Key("c"),
				value: EncodeRecord(&Record{Version: SessionRecordVersion, ClientID: "c", Owner: theirs}),
				op:    jetstream.KeyValuePut,
			},
			want: "c",
		},
		"our own write is not": {
			entry: fakeEntry{
				key:   cluster.Key("c"),
				value: EncodeRecord(&Record{Version: SessionRecordVersion, ClientID: "c", Owner: mine}),
				op:    jetstream.KeyValuePut,
			},
			want: "",
		},
		"a record we cannot read is not": {
			entry: fakeEntry{key: cluster.Key("c"), value: []byte("{"), op: jetstream.KeyValuePut},
			want:  "",
		},
	} {
		t.Run(name, func(t *testing.T) {
			var lost []string
			s := &Store{owner: mine, onLost: func(id string, _ uint64) { lost = append(lost, id) }}

			s.onUpdate(tc.entry)

			if tc.want == "" {
				assert.Empty(t, lost, "nothing should have been reported lost")
				return
			}
			assert.Equal(t, []string{tc.want}, lost)
		})
	}
}

// storeFixture is a session store against a real embedded NATS server.
func storeFixture(t *testing.T, customise ...func(*Config)) (*Store, chan string) {
	t.Helper()

	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true,
		StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
	})
	require.NoError(t, err)
	go srv.Start()
	require.True(t, srv.ReadyForConnections(10*time.Second))
	t.Cleanup(srv.Shutdown)

	return storeOn(t, srv.ClientURL(), customise...)
}

// storeOn builds another store against a NATS server that already exists, so a
// test can have two brokers race for one session.
func storeOn(t *testing.T, natsURL string, customise ...func(*Config)) (*Store, chan string) {
	t.Helper()

	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	require.NoError(t, err)

	// The broker's own defaults.
	cfg := Config{
		StreamPrefix: "MQTT5", SubjectPrefix: "mqtt", QueuePlainPublishes: true,
		Replicas: 1, MaxSessionExpiry: time.Hour, QueueMaxAge: 24 * time.Hour,
	}
	for _, fn := range customise {
		fn(&cfg)
	}

	lost := make(chan string, 16)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	s, err := Open(context.Background(), js, nc, cfg, logger, func(id string, _ uint64) { lost <- id })
	require.NoError(t, err)
	t.Cleanup(s.Close)

	return s, lost
}

func TestClaimCreatesThenResumes(t *testing.T) {
	s, _ := storeFixture(t)
	ctx := context.Background()

	rec, rev, present, err := s.Claim(ctx, "c1", "id", "user", false)
	require.NoError(t, err)
	assert.False(t, present, "there was no stored session to resume")
	assert.Equal(t, s.owner, rec.Owner)

	rec.Subscriptions = []Subscription{{Filter: "a/#", GrantedQoS: 1}}
	rev, err = s.Save(ctx, rec, rev)
	require.NoError(t, err)

	rec.ExpirySeconds = 300
	_, err = s.Release(ctx, rec, rev)
	require.NoError(t, err)

	back, _, present, err := s.Claim(ctx, "c1", "id", "user", false)
	require.NoError(t, err)
	assert.True(t, present, "a released session inside its expiry must be resumable")
	require.Len(t, back.Subscriptions, 1)
	assert.Equal(t, "a/#", back.Subscriptions[0].Filter)
}

func TestCleanStartClaimDropsTheStoredSubscriptions(t *testing.T) {
	s, _ := storeFixture(t)
	ctx := context.Background()

	rec, rev, _, err := s.Claim(ctx, "c2", "", "", false)
	require.NoError(t, err)
	rec.Subscriptions = []Subscription{{Filter: "a/#"}}
	rec.ExpirySeconds = 300
	rev, err = s.Save(ctx, rec, rev)
	require.NoError(t, err)
	_, err = s.Release(ctx, rec, rev)
	require.NoError(t, err)

	fresh, _, present, err := s.Claim(ctx, "c2", "", "", true)
	require.NoError(t, err)
	assert.False(t, present)
	assert.Empty(t, fresh.Subscriptions)
}

// A Session Expiry Interval of zero ends the session with its connection
// (MQTT-5.0 §3.1.2.11.2), so releasing it must leave nothing behind.
func TestReleaseDeletesAZeroExpirySession(t *testing.T) {
	s, _ := storeFixture(t)
	ctx := context.Background()

	rec, rev, _, err := s.Claim(ctx, "c3", "", "", false)
	require.NoError(t, err)
	_, err = s.Release(ctx, rec, rev)
	require.NoError(t, err)

	_, err = s.KV.Get(ctx, cluster.Key("c3"))
	assert.ErrorIs(t, err, jetstream.ErrKeyNotFound)
}

// The write that follows a lost claim must fail rather than overwrite the
// broker that won it — this is the whole point of holding a revision.
func TestSaveFailsOnceTheSessionHasBeenClaimedElsewhere(t *testing.T) {
	s, _ := storeFixture(t)
	ctx := context.Background()

	rec, rev, _, err := s.Claim(ctx, "c4", "", "", false)
	require.NoError(t, err)

	// Another broker claims the same Client Identifier.
	other, _ := storeOn(t, s.Conn.ConnectedUrl())
	_, _, _, err = other.Claim(ctx, "c4", "", "", false)
	require.NoError(t, err)

	_, err = s.Save(ctx, rec, rev)
	assert.ErrorIs(t, err, ErrLostSession)
}

// The broker that loses a session has to be told, because its client is still
// connected and must be disconnected with 0x8E.
func TestTheDisplacedBrokerIsNotified(t *testing.T) {
	s, lost := storeFixture(t)
	ctx := context.Background()

	_, _, _, err := s.Claim(ctx, "c5", "", "", false)
	require.NoError(t, err)

	other, _ := storeOn(t, s.Conn.ConnectedUrl())
	_, _, _, err = other.Claim(ctx, "c5", "", "", false)
	require.NoError(t, err)

	select {
	case id := <-lost:
		assert.Equal(t, "c5", id)
	case <-time.After(5 * time.Second):
		t.Fatal("the displaced broker was never told it lost the session")
	}
}

func TestSweepDeletesExpiredRecordsAndKeepsLiveOnes(t *testing.T) {
	s, _ := storeFixture(t)
	ctx := context.Background()

	// Expired: released a second ago with a one-second interval.
	gone, rev, _, err := s.Claim(ctx, "expired", "", "", false)
	require.NoError(t, err)
	gone.Attached = false
	gone.ExpirySeconds = 1
	gone.ExpiresAt = time.Now().Add(-time.Second)
	_, err = s.Save(ctx, gone, rev)
	require.NoError(t, err)

	// Live: released with an hour to run.
	alive, rev, _, err := s.Claim(ctx, "alive", "", "", false)
	require.NoError(t, err)
	alive.Attached = false
	alive.ExpirySeconds = 3600
	alive.ExpiresAt = time.Now().Add(time.Hour)
	_, err = s.Save(ctx, alive, rev)
	require.NoError(t, err)

	require.NoError(t, s.Sweep(ctx))

	_, err = s.KV.Get(ctx, cluster.Key("expired"))
	assert.ErrorIs(t, err, jetstream.ErrKeyNotFound, "an expired record must be swept")
	_, err = s.KV.Get(ctx, cluster.Key("alive"))
	assert.NoError(t, err, "a record still inside its expiry must survive the sweep")
}

// A broker killed outright leaves a record claiming it is still serving the
// session, and nothing else will ever remove it. The sweep reclaims one only
// when the record is older than any expiry this broker would grant and the
// owner does not answer.
func TestSweepReclaimsARecordFromAnUnreachableOwner(t *testing.T) {
	// MaxSessionExpiry of one nanosecond makes every record instantly old
	// enough, which leaves the owner's silence as the only thing under test.
	s, _ := storeFixture(t, func(c *Config) { c.MaxSessionExpiry = time.Nanosecond })
	ctx := context.Background()

	dead, rev, _, err := s.Claim(ctx, "orphan", "", "", false)
	require.NoError(t, err)
	dead.Owner = "a-broker-that-is-not-running"
	_, err = s.Save(ctx, dead, rev)
	require.NoError(t, err)

	// A second live store owns a record of its own; the sweep must leave it be.
	other, _ := storeOn(t, s.Conn.ConnectedUrl())
	_, _, _, err = other.Claim(ctx, "served", "", "", false)
	require.NoError(t, err)

	require.NoError(t, s.Sweep(ctx))

	_, err = s.KV.Get(ctx, cluster.Key("orphan"))
	assert.ErrorIs(t, err, jetstream.ErrKeyNotFound,
		"a record whose owner does not answer must be reclaimed")
	_, err = s.KV.Get(ctx, cluster.Key("served"))
	assert.NoError(t, err, "a record whose owner is running must survive the sweep")
}

// The sweep deletes a payload under an owner with no record, and one from
// before keys named an owner unless a record still names it; a released
// record's payloads are kept only if it names them, in-flight or spilled.
func TestSweepDeletesOnlyPayloadsNoRecordCanNeed(t *testing.T) {
	s, _ := storeFixture(t)
	s.BlobGrace = time.Millisecond
	ctx := context.Background()

	rec, rev, _, err := s.Claim(ctx, "owner", "", "", false)
	require.NoError(t, err)
	rec.Attached = false
	rec.ExpirySeconds = 3600
	rec.ExpiresAt = time.Now().Add(time.Hour)
	kept, err := s.PutBlob(ctx, BlobOwner("owner"), []byte("kept"))
	require.NoError(t, err)
	const legacyKept = "cafef00d"
	rec.Inflight = []Inflight{{Blob: legacyKept}}
	rec.Spill = []string{kept}
	_, err = s.Save(ctx, rec, rev)
	require.NoError(t, err)

	kv, err := s.BlobBucket(ctx, false)
	require.NoError(t, err)
	orphan, err := s.PutBlob(ctx, BlobOwner("ghost"), []byte("orphan"))
	require.NoError(t, err)
	_, err = kv.Put(ctx, legacyKept, []byte("legacy kept"))
	require.NoError(t, err)
	_, err = kv.Put(ctx, "deadbeef", []byte("legacy orphan"))
	require.NoError(t, err)
	time.Sleep(10 * time.Millisecond)

	require.NoError(t, s.Sweep(ctx))

	for key, want := range map[string]bool{kept: true, legacyKept: true, orphan: false, "deadbeef": false} {
		_, err := kv.Get(ctx, key)
		if want {
			assert.NoError(t, err, key)
		} else {
			assert.ErrorIs(t, err, jetstream.ErrKeyNotFound, key)
		}
	}
}

// SpillRecord keeps the entries that do not fit a record in values beside it, in
// order, and LoadSpill gives them back.
func TestSpillRecordKeepsEveryEntryThatDoesNotFit(t *testing.T) {
	s, _ := storeFixture(t)
	ctx := context.Background()
	rec := &Record{ClientID: "spiller"}
	for i := 1; i <= 300; i++ {
		rec.Inflight = append(rec.Inflight, Inflight{ID: uint16(i), QoS: 1, Seq: uint64(i)})
	}
	want := append([]Inflight(nil), rec.Inflight...)

	limit := 4096
	lost, err := s.SpillRecord(rec, limit)
	require.NoError(t, err)
	assert.Zero(t, lost)
	assert.LessOrEqual(t, len(EncodeRecord(rec)), limit)
	require.NotEmpty(t, rec.Spill)
	assert.Less(t, len(rec.Inflight), len(want))

	spilled, unreadable := s.LoadSpill(ctx, rec.Spill)
	assert.Zero(t, unreadable)
	assert.Equal(t, want, append(append([]Inflight(nil), rec.Inflight...), spilled...))

	small := &Record{ClientID: "spiller", Inflight: want[:2]}
	lost, err = s.SpillRecord(small, 1<<20)
	require.NoError(t, err)
	assert.Zero(t, lost)
	assert.Empty(t, small.Spill, "a record that fits is left alone")
}

// When even the names of the values do not fit, the newest entries are the ones
// left out and are counted.
func TestSpillRecordCountsWhatEvenTheValueNamesCannotHold(t *testing.T) {
	s, _ := storeFixture(t)
	rec := &Record{ClientID: "spiller-lost"}
	for i := 1; i <= 60000; i++ {
		rec.Inflight = append(rec.Inflight, Inflight{ID: uint16(i), QoS: 1, Seq: uint64(i)})
	}
	limit := 300
	lost, err := s.SpillRecord(rec, limit)
	require.NoError(t, err)
	assert.Positive(t, lost)
	assert.LessOrEqual(t, len(EncodeRecord(rec)), limit)
	spilled, _ := s.LoadSpill(context.Background(), rec.Spill)
	got := append(append([]Inflight(nil), rec.Inflight...), spilled...)
	assert.Equal(t, 60000-lost, len(got))
	for i, e := range got {
		assert.Equal(t, uint16(i+1), e.ID, "what is kept is the oldest, in order")
	}
}

// A claim right after a partition heals waits out a stream leader election, 7.5 to
// 9 s in CI. The 5 s of OpTimeout refused such a CONNECT with 0x83.
func TestClaimOutlastsALeaderElection(t *testing.T) {
	const longestElectionSeen = 9 * time.Second
	assert.Greater(t, ClaimTimeout, longestElectionSeen)
	assert.Greater(t, ClaimTimeout, OpTimeout)
}
