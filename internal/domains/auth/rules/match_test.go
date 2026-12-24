package rules

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMatches(t *testing.T) {
	for _, tc := range []struct {
		filter, name string
		want         bool
	}{
		{"a/b", "a/b", true},
		{"a/b", "a/c", false},
		{"a/b", "a", false},
		{"a", "a/b", false},
		{"a/+", "a/b", true},
		{"a/+", "a", false},
		{"a/+", "a/b/c", false},
		{"a/+/c", "a/b/c", true},
		{"a/#", "a", true},
		{"a/#", "a/b/c", true},
		{"a/#", "b", false},
		{"#", "a/b", true},
		{"#", "$SYS/x", false},
		{"+/x", "$SYS/x", false},
		{"$SYS/#", "$SYS/x", true},
		{"a//b", "a//b", true},
		{"a/+/b", "a//b", true},
		{"a/b", "a/+", false}, // a name with a wildcard is not a Topic Name
		{"+", "+", false},
		{"#", "#", false},
	} {
		assert.Equal(t, tc.want, matches(tc.filter, tc.name), "%s vs %s", tc.filter, tc.name)
	}
}

func TestCovers(t *testing.T) {
	for _, tc := range []struct {
		granted, want string
		covered       bool
	}{
		{"a/b", "a/b", true},
		{"a/b", "a/+", false},
		{"a/b", "a/#", false},
		{"a/+", "a/b", true},
		{"a/+", "a/+", true},
		{"a/+", "a/#", false},
		{"a/+", "a", false},
		{"a/#", "a", true},
		{"a/#", "a/b", true},
		{"a/#", "a/+/c", true},
		{"a/#", "a/#", true},
		{"a/#", "a/b/#", true},
		{"a/#", "+/b", false},
		{"a/#", "#", false},
		{"#", "#", true},
		{"#", "a/+/#", true},
		{"#", "$SYS/x", false},
		{"#", "$SYS/#", false},
		{"+/x", "$SYS/x", false},
		{"$SYS/#", "$SYS/x", true},
		{"+/b", "a/b", true},
		{"+/b", "+/b", true},
		{"+/b", "a/+", false},
		{"a/+/c", "a/b/c", true},
		{"a/+/c", "a/+/c", true},
		{"a/+/c", "a/b/d", false},
		{"a/b/c", "a/b", false},
		{"a/b", "a/b/c", false},
		{"a//b", "a//b", true},
		{"a/+", "a//", false},
	} {
		assert.Equal(t, tc.covered, covers(tc.granted, tc.want), "%s covers %s", tc.granted, tc.want)
	}
}

// A grant that covers a filter must match every Topic Name the filter matches. Checked against
// every name over a small alphabet, which holds the one level ("c") neither filter mentions.
func TestCoversNeverGrantsWhatTheGrantDoesNotMatch(t *testing.T) {
	levels := []string{"a", "b", "+", "#", "$s"}
	random := rand.New(rand.NewSource(1))
	filter := func() string {
		n := 1 + random.Intn(3)
		var l []string
		for i := 0; i < n; i++ {
			x := levels[random.Intn(len(levels))]
			if x == "#" {
				l = append(l, x)
				break
			}
			l = append(l, x)
		}
		return strings.Join(l, "/")
	}
	var names []string
	var build func(prefix []string)
	alphabet := []string{"a", "b", "c", "$s"}
	build = func(prefix []string) {
		if len(prefix) > 0 {
			names = append(names, strings.Join(prefix, "/"))
		}
		if len(prefix) == 5 {
			return
		}
		for _, x := range alphabet {
			build(append(append([]string{}, prefix...), x))
		}
	}
	build(nil)

	covered := 0
	for i := 0; i < 3000; i++ {
		g, w := filter(), filter()
		if !covers(g, w) {
			continue
		}
		covered++
		for _, n := range names {
			if matches(w, n) && !matches(g, n) {
				t.Fatalf("%q covers %q but %q matches only the second", g, w, n)
			}
		}
	}
	assert.Greater(t, covered, 100, "the property was exercised")
}

// A filter always covers itself, and a literal topic grant covers exactly itself.
func TestCoversIsReflexive(t *testing.T) {
	for _, f := range []string{"a", "a/b", "a/+", "+/+", "a/#", "#", "+", "$x/#", "a//b"} {
		assert.True(t, covers(f, f), f)
	}
}
