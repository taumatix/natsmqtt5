package queue

import (
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
)

func TestReplayFilters(t *testing.T) {
	q := &Queue{Prefix: "p"}
	subs := func(fs ...string) []string { return fs }
	cases := []struct {
		name string
		in   []string
		want []string
	}{
		{"none", nil, nil},
		{"plain", subs("a/b"), []string{"p.$queue.a.b"}},
		{"hash adds parent", subs("a/#"), []string{"p.$queue.a.>", "p.$queue.a"}},
		{"covered", subs("a/#", "a/b"), []string{"p.$queue.a.>", "p.$queue.a"}},
		{"widened", subs("a/b", "a/+"), []string{"p.$queue.a.*"}},
		{"disjoint", subs("a/b", "c/d"), []string{"p.$queue.a.b", "p.$queue.c.d"}},
		{"crossing wildcards are joined", subs("a/+/c", "a/b/+"), []string{"p.$queue.a.*.*"}},
		{"crossing under a hash", subs("a/b/#", "a/+/c/d"), []string{"p.$queue.a.b", "p.$queue.a.*.>"}},
		{"a later broad filter swallows every narrower one", subs("a/b", "a/+/c", "a/#"), []string{"p.$queue.a.>", "p.$queue.a"}},
		{"a join that overlaps a third is folded again", subs("a/+/c", "a/b/+", "a/b/c/d/e", "a/+/+/d/+"), []string{"p.$queue.a.*.*", "p.$queue.a.*.*.d.*"}},
		{"all", subs("#"), []string{"p.$queue.>"}},
	}
	for _, c := range cases {
		if got := q.ReplayFilters(c.in); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

// Whatever the subscriptions, the filters handed to JetStream overlap nothing
// and cover every filter the session holds.
func TestReplayFiltersNeverOverlapAndCoverEverySubscription(t *testing.T) {
	q := &Queue{Prefix: "p"}
	toks := []string{"a", "b", "+", "#"}
	var filters []string
	var gen func(prefix []string, depth int)
	gen = func(prefix []string, depth int) {
		if len(prefix) > 0 {
			filters = append(filters, strings.Join(prefix, "/"))
		}
		if depth == 0 || (len(prefix) > 0 && prefix[len(prefix)-1] == "#") {
			return
		}
		for _, tk := range toks {
			gen(append(append([]string{}, prefix...), tk), depth-1)
		}
	}
	gen(nil, 3)
	rng := rand.New(rand.NewPCG(1, 2))
	for n := 0; n < 3000; n++ {
		var held []string
		for k := 0; k < 2+rng.IntN(4); k++ {
			held = append(held, filters[rng.IntN(len(filters))])
		}
		got := q.ReplayFilters(held)
		for i := range got {
			for j := i + 1; j < len(got); j++ {
				if subjectsOverlap(got[i], got[j]) {
					t.Fatalf("%v: %q and %q overlap", held, got[i], got[j])
				}
			}
		}
		for _, f := range held {
			subj, _ := q.codec.FilterToSubject(f)
			want := Subject("p", subj)
			ok := false
			for _, g := range got {
				ok = ok || covers(g, want)
			}
			if !ok {
				t.Fatalf("%v: %q is not covered by %v", held, want, got)
			}
		}
	}
}
