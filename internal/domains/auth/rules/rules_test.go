package rules

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
)

func mustNew(t *testing.T, src string) *Rules {
	t.Helper()
	r, err := New(src, Options{})
	require.NoError(t, err)
	return r
}

func can(r *Rules, action auth.Action, identity, clientID, topic string) bool {
	return r.Authorize(context.Background(), &auth.AuthzRequest{Action: action, Identity: identity, ClientID: clientID, Topic: topic}) == nil
}

func TestAuthorizeIsDenyByDefault(t *testing.T) {
	r := mustNew(t, `
identity ha-bridge-01
  publish   ha/%u/#
  subscribe cmd/%c  sensors/#
  readwrite shared/+
identity *
  subscribe news/#
`)
	pub, sub := auth.ActionPublish, auth.ActionSubscribe
	for _, tc := range []struct {
		name     string
		action   auth.Action
		identity string
		clientID string
		topic    string
		want     bool
	}{
		{"publish under %u", pub, "ha-bridge-01", "c1", "ha/ha-bridge-01/x/y", true},
		{"publish under another identity's %u", pub, "ha-bridge-01", "c1", "ha/other/x", false},
		{"publish where only subscribe is granted", pub, "ha-bridge-01", "c1", "sensors/a", false},
		{"subscribe with %c", sub, "ha-bridge-01", "c1", "cmd/c1", true},
		{"subscribe with another client's %c", sub, "ha-bridge-01", "c1", "cmd/c2", false},
		{"subscribe narrower than the grant", sub, "ha-bridge-01", "c1", "sensors/a/+/b", true},
		{"subscribe wider than the grant", sub, "ha-bridge-01", "c1", "#", false},
		{"subscribe to the grant's own wildcard", sub, "ha-bridge-01", "c1", "sensors/#", true},
		{"a + grant does not cover #", sub, "ha-bridge-01", "c1", "shared/#", false},
		{"a + grant covers +", sub, "ha-bridge-01", "c1", "shared/+", true},
		{"readwrite grants publish", pub, "ha-bridge-01", "c1", "shared/x", true},
		{"shared subscription checks the filter under it", sub, "ha-bridge-01", "c1", "$share/g/sensors/a", true},
		{"shared subscription on a filter not granted", sub, "ha-bridge-01", "c1", "$share/g/secret", false},
		{"malformed shared subscription", sub, "ha-bridge-01", "c1", "$share/g", false},
		{"identity * applies to anyone", sub, "someone-else", "x", "news/today", true},
		{"identity * grants nothing else", pub, "someone-else", "x", "news/today", false},
		{"an identity with no rule gets nothing", pub, "nobody", "x", "ha/nobody/x", false},
		{"no identity gets nothing", pub, "", "x", "news/today", false},
		{"a publish to a name with a wildcard", pub, "ha-bridge-01", "c1", "ha/ha-bridge-01/+", false},
	} {
		assert.Equal(t, tc.want, can(r, tc.action, tc.identity, tc.clientID, tc.topic), tc.name)
	}
}

// %u and %c are filled with values a client chooses (the identifier) or a certificate carries (the
// identity); a value that holds a wildcard or a level separator must not widen the rule.
func TestPlaceholderValuesCannotReshapeAFilter(t *testing.T) {
	r := mustNew(t, "identity *\n  publish t/%c/x\n  subscribe u/%u/x\n")
	for _, bad := range []string{"#", "+", "a/b", "", "a#", "a+b"} {
		assert.False(t, can(r, auth.ActionPublish, "id", bad, "t/"+bad+"/x"), "client id %q", bad)
		assert.False(t, can(r, auth.ActionSubscribe, bad, "c", "u/"+bad+"/x"), "identity %q", bad)
	}
	assert.False(t, can(r, auth.ActionPublish, "id", "#", "t/anything/x"))
	assert.True(t, can(r, auth.ActionPublish, "id", "ok", "t/ok/x"))
}

// An identity is a string. "@", "." and "-" are ordinary characters in it, compared whole.
func TestIdentitiesAreOpaque(t *testing.T) {
	r := mustNew(t, `
identity ops@example.com
  readwrite users/%u/#
identity "Home Assistant"
  publish ha/%u
identity example.com
  publish only-domain
`)
	assert.True(t, can(r, auth.ActionPublish, "ops@example.com", "c", "users/ops@example.com/a"))
	assert.False(t, can(r, auth.ActionPublish, "ops", "c", "users/ops/a"), "no local part split")
	assert.False(t, can(r, auth.ActionPublish, "ops@example.com", "c", "only-domain"), "no domain rule inherited")
	assert.False(t, can(r, auth.ActionPublish, "example.com", "c", "users/example.com/a"))
	assert.False(t, can(r, auth.ActionPublish, "ops@example.org", "c", "users/ops@example.org/a"))
	assert.True(t, can(r, auth.ActionPublish, "Home Assistant", "c", "ha/Home Assistant"))
	assert.True(t, can(r, auth.ActionPublish, "example.com", "c", "only-domain"))
}

func TestQuotedStarIsALiteralName(t *testing.T) {
	r := mustNew(t, "identity \"*\"\n  publish only/star\n")
	assert.True(t, can(r, auth.ActionPublish, "*", "c", "only/star"))
	assert.False(t, can(r, auth.ActionPublish, "alice", "c", "only/star"))
}

func TestParseErrorsNameTheLine(t *testing.T) {
	for name, tc := range map[string]struct{ src, want string }{
		"a rule before any identity": {"publish a\n", "rules:1: \"publish\" comes before any identity"},
		"an unknown directive":       {"identity a\n  allow b\n", "rules:2: unknown directive"},
		"a directive with no value":  {"identity a\n  publish\n", "rules:2: publish needs"},
		"a wildcard inside a level":  {"identity a\n  publish a+/b\n", "wildcard must be a level"},
		"# before the end":           {"identity a\n  subscribe a/#/b\n", "# must be the last"},
		"an unknown placeholder":     {"identity a\n  publish a/%x\n", "unknown placeholder %x"},
		"a trailing %":               {"identity a\n  publish a/%\n", "a % ends the value"},
		"%c in a client identifier":  {"identity a\n  clientid %c\n", "only %u"},
		"the same identity twice":    {"identity a\nidentity a\n", "appears twice"},
		"a shared filter":            {"identity a\n  subscribe $share/g/x\n", "not the shared form"},
		"an open quote":              {"identity \"a\n", "quote is not closed"},
		"an identity with no name":   {"identity\n", "identity takes one name"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := New(tc.src, Options{})
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

func TestClientIDRules(t *testing.T) {
	r := mustNew(t, `
identity bridge-hq
  clientid bridge-hq-  homeassistant_
  clientid-exact hq-main
identity ha
  clientid homeassistant-
identity *
  subscribe x
`)
	for _, tc := range []struct {
		identity, id     string
		allowed, applies bool
	}{
		{"bridge-hq", "bridge-hq-1", true, true},
		{"bridge-hq", "homeassistant_ab12", true, true},
		{"bridge-hq", "hq-main", true, true},
		{"bridge-hq", "hq-main2", false, true},
		{"bridge-hq", "bridge-hq", false, true}, // listed rules replace the default
		{"bridge-hq", "ha-1", false, true},
		{"nobody", "nobody", false, false},
	} {
		allowed, applies := r.ClientIDAllowed(tc.identity, tc.id)
		assert.Equal(t, tc.allowed, allowed, "%s %s", tc.identity, tc.id)
		assert.Equal(t, tc.applies, applies, "%s %s", tc.identity, tc.id)
	}
	prefix, applies := r.AssignClientID("bridge-hq")
	assert.True(t, applies)
	assert.Equal(t, "bridge-hq-", prefix)
	_, applies = r.AssignClientID("nobody")
	assert.False(t, applies)
}

func TestClientIDStarBlockAppliesToEveryone(t *testing.T) {
	r := mustNew(t, "identity *\n  clientid %u-\n  clientid-exact %u\n")
	for _, id := range []string{"alice", "alice-1"} {
		allowed, applies := r.ClientIDAllowed("alice", id)
		assert.True(t, allowed && applies, id)
	}
	allowed, applies := r.ClientIDAllowed("alice", "alicia")
	assert.False(t, allowed)
	assert.True(t, applies)
}

func TestOverlappingClientIDGrantsAreRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		src   string
		known []string
		want  string
	}{
		"one prefix inside another":                {"identity a\n  clientid x-\nidentity b\n  clientid x-y-\n", nil, "can both use"},
		"the same prefix":                          {"identity a\n  clientid x-\nidentity b\n  clientid x-\n", nil, "can both use"},
		"an exact inside a prefix":                 {"identity a\n  clientid x\nidentity b\n  clientid-exact xyz\n", nil, "can both use"},
		"two equal exacts":                         {"identity a\n  clientid-exact z\nidentity b\n  clientid-exact z\n", nil, "can both use"},
		"a prefix over another identity's default": {"identity a\n  clientid b-x\nidentity b\n  publish t\n", nil, "can both use"},
		"a prefix over a password user's default":  {"identity a\n  clientid bob\n", []string{"bob"}, "can both use"},
		"a - extension of another identity":        {"identity alice\n  publish t\nidentity alice-b\n  publish t\n", nil, "can both use"},
		"the * block's %u- over a known user":      {"identity *\n  clientid %u-\n", []string{"al", "al-b"}, "can both use"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := New(tc.src, Options{Identities: func() []string { return tc.known }})
			assert.ErrorContains(t, err, tc.want)
		})
	}
	t.Run("disjoint prefixes are fine", func(t *testing.T) {
		_, err := New("identity a\n  clientid a-\nidentity b\n  clientid b-\n  clientid-exact a\n", Options{})
		assert.NoError(t, err)
	})
	t.Run("the check can be turned off", func(t *testing.T) {
		_, err := New("identity a\n  clientid x-\nidentity b\n  clientid x-\n", Options{SkipClientIDCheck: true})
		assert.NoError(t, err)
	})
}

func TestReloadSwapsAtomicallyAndKeepsTheOldRulesOnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules")
	write := func(s string) { require.NoError(t, os.WriteFile(path, []byte(s), 0o600)) }
	write("identity a\n  publish one\n")
	r, err := Open(path, Options{})
	require.NoError(t, err)
	assert.True(t, can(r, auth.ActionPublish, "a", "c", "one"))

	write("identity a\n  publish two\n")
	require.NoError(t, r.Reload())
	assert.False(t, can(r, auth.ActionPublish, "a", "c", "one"))
	assert.True(t, can(r, auth.ActionPublish, "a", "c", "two"))

	write("identity a\n  bogus\n")
	assert.Error(t, r.Reload())
	assert.True(t, can(r, auth.ActionPublish, "a", "c", "two"), "a bad file leaves the rules in force")

	require.NoError(t, os.Remove(path))
	assert.Error(t, r.Reload())
	assert.True(t, can(r, auth.ActionPublish, "a", "c", "two"))
}

func TestReloadIsSafeUnderConcurrentUse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules")
	require.NoError(t, os.WriteFile(path, []byte("identity a\n  publish one\n"), 0o600))
	r, err := Open(path, Options{})
	require.NoError(t, err)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				can(r, auth.ActionPublish, "a", "c", "one")
				r.ClientIDAllowed("a", "a")
			}
		}()
	}
	for j := 0; j < 50; j++ {
		require.NoError(t, r.Reload())
	}
	wg.Wait()
}

// A user added by a password reload after the rules were checked cannot take an identifier another
// identity owns, even though the load-time check never saw it.
func TestAUserAddedLaterCannotTakeAnotherIdentitysIdentifier(t *testing.T) {
	users := []string{"bob"}
	r, err := New("identity hq\n  clientid hq-\n", Options{Identities: func() []string { return users }})
	require.NoError(t, err)
	allowed, applies := r.ClientIDAllowed("bob", "bob-1")
	assert.True(t, !applies, "the default stands for bob")
	assert.False(t, allowed)

	users = append(users, "hq-ops")
	allowed, applies = r.ClientIDAllowed("hq-ops", "hq-ops")
	assert.False(t, allowed)
	assert.True(t, applies, "hq-ops's own identifier is in hq's prefix, so it is refused")
	allowed, applies = r.ClientIDAllowed("hq", "hq-1")
	assert.True(t, allowed && applies, "the owner is unaffected")
}
