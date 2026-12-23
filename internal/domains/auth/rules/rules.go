package rules

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
)

// Options tune how a rules file is checked.
type Options struct {
	// Identities lists identities that exist outside the file (password users). They take part in
	// the check that no two identities can claim the same Client Identifier. Called on every load.
	Identities func() []string
	// SkipClientIDCheck turns that check off, for a deployment that lets any client use any
	// identifier anyway.
	SkipClientIDCheck bool
}

// Rules is an [auth.Authorizer] and a Client Identifier policy for [credentials.Authenticator]. It
// is safe for concurrent use; Reload swaps the parsed file in one step.
type Rules struct {
	path string
	opts Options
	cur  atomic.Pointer[ruleset]
}

// Open reads and checks the rules file at path.
func Open(path string, opts Options) (*Rules, error) {
	r := &Rules{path: path, opts: opts}
	if err := r.Reload(); err != nil {
		return nil, err
	}
	return r, nil
}

// New parses rules from text, for a caller with no file. Reload on it fails.
func New(src string, opts Options) (*Rules, error) {
	rs, err := parse(src, "rules")
	if err != nil {
		return nil, err
	}
	r := &Rules{opts: opts}
	if err := r.check(rs); err != nil {
		return nil, err
	}
	r.cur.Store(rs)
	return r, nil
}

// Reload reads the file again. A file that does not parse, or that lets two identities claim the
// same Client Identifier, is refused as a whole and the rules in force stay as they were.
func (r *Rules) Reload() error {
	if r.path == "" {
		return errors.New("rules: not read from a file")
	}
	src, err := os.ReadFile(r.path)
	if err != nil {
		return fmt.Errorf("rules: %w", err)
	}
	rs, err := parse(string(src), r.path)
	if err != nil {
		return err
	}
	if err := r.check(rs); err != nil {
		return fmt.Errorf("%s: %w", r.path, err)
	}
	r.cur.Store(rs)
	return nil
}

// Authorize implements [auth.Authorizer]: deny unless a rule of the identity, or of "identity *",
// grants it.
func (r *Rules) Authorize(_ context.Context, req *auth.AuthzRequest) error {
	rs := r.cur.Load()
	deny := func(why string) error {
		return fmt.Errorf("rules: %s %q not granted to %q%s", req.Action, req.Topic, req.Identity, why)
	}
	if req.Identity == "" {
		return deny(": no identity")
	}
	filter := req.Topic
	if req.Action == auth.ActionSubscribe {
		_, f, err := topic.SplitShared(req.Topic)
		if err != nil {
			return deny(": " + err.Error())
		}
		filter = f
	}
	for _, b := range rs.blocksFor(req.Identity) {
		grants := b.publish
		if req.Action == auth.ActionSubscribe {
			grants = b.subscribe
		}
		for _, tmpl := range grants {
			g, ok := expand(tmpl, req.Identity, req.ClientID)
			if !ok {
				continue
			}
			if req.Action == auth.ActionPublish && matches(g, filter) ||
				req.Action == auth.ActionSubscribe && covers(g, filter) {
				return nil
			}
		}
	}
	return deny("")
}

func (rs *ruleset) blocksFor(identity string) []*block {
	var out []*block
	if b := rs.blocks[identity]; b != nil && identity != anyIdentity {
		out = append(out, b)
	}
	if b := rs.blocks[anyIdentity]; b != nil {
		out = append(out, b)
	}
	return out
}

// grant is a prefix, or with exact set a whole identifier, an identity may use.
type grant struct {
	value string
	exact bool
}

// grants is what identity may use as Client Identifier: what its blocks list, or when they list
// nothing the identity itself and the identity, a '-' and anything.
func (rs *ruleset) grants(identity string) []grant {
	var out []grant
	for _, b := range rs.blocksFor(identity) {
		for _, p := range b.prefixes {
			if v, ok := expand(p, identity, ""); ok {
				out = append(out, grant{v, false})
			}
		}
		for _, e := range b.exacts {
			if v, ok := expand(e, identity, ""); ok {
				out = append(out, grant{v, true})
			}
		}
	}
	listed := false
	for _, b := range rs.blocksFor(identity) {
		listed = listed || len(b.prefixes)+len(b.exacts) > 0
	}
	if !listed {
		return []grant{{identity, true}, {identity + "-", false}}
	}
	return out
}

// ClientIDAllowed reports whether identity may use clientID. applies is false when no rule lists
// client identifiers for the identity, and the caller's default stands.
func (r *Rules) ClientIDAllowed(identity, clientID string) (allowed, applies bool) {
	rs := r.cur.Load()
	if r.ownedByAnother(rs, identity, clientID) {
		return false, true
	}
	if !rs.hasClientIDRules(identity) {
		return false, false
	}
	for _, g := range rs.grants(identity) {
		if g.exact && clientID == g.value || !g.exact && strings.HasPrefix(clientID, g.value) {
			return true, true
		}
	}
	return false, true
}

// ownedByAnother reports whether another known identity may use clientID. The load-time check
// makes that impossible for the identities it saw; this one covers a user a password reload added
// since, until the rules are reloaded too.
func (r *Rules) ownedByAnother(rs *ruleset, identity, clientID string) bool {
	if r.opts.SkipClientIDCheck {
		return false
	}
	owns := func(other string) bool {
		if other == identity || other == anyIdentity {
			return false
		}
		for _, g := range rs.grants(other) {
			if g.exact && clientID == g.value || !g.exact && strings.HasPrefix(clientID, g.value) {
				return true
			}
		}
		return false
	}
	for name := range rs.blocks {
		if owns(name) {
			return true
		}
	}
	if r.opts.Identities != nil {
		for _, name := range r.opts.Identities() {
			if owns(name) {
				return true
			}
		}
	}
	return false
}

// AssignClientID is the first listed prefix of the identity, for a client that sent no identifier
// and gets a random suffix after it. applies is false when no rule lists identifiers for the
// identity; the prefix is empty when it may only use whole identifiers.
func (r *Rules) AssignClientID(identity string) (prefix string, applies bool) {
	rs := r.cur.Load()
	if !rs.hasClientIDRules(identity) {
		return "", false
	}
	for _, g := range rs.grants(identity) {
		if !g.exact {
			return g.value, true
		}
	}
	return "", true
}

func (rs *ruleset) hasClientIDRules(identity string) bool {
	for _, b := range rs.blocksFor(identity) {
		if len(b.prefixes)+len(b.exacts) > 0 {
			return true
		}
	}
	return false
}

// check refuses a ruleset in which two known identities may use overlapping Client Identifiers: a
// session belongs to its identifier, so the one with the broader grant could resume the other's.
// Identities are those with a block and those Options.Identities names; a certificate identity
// neither names cannot be checked.
func (r *Rules) check(rs *ruleset) error {
	if r.opts.SkipClientIDCheck {
		return nil
	}
	known := map[string]bool{}
	for name := range rs.blocks {
		if name != anyIdentity {
			known[name] = true
		}
	}
	if r.opts.Identities != nil {
		for _, id := range r.opts.Identities() {
			known[id] = true
		}
	}
	type owned struct {
		grant
		owner string
	}
	var all []owned
	for id := range known {
		for _, g := range rs.grants(id) {
			all = append(all, owned{g, id})
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].value != all[j].value {
			return all[i].value < all[j].value
		}
		return all[i].owner < all[j].owner
	})
	for i, a := range all {
		for _, b := range all[i+1:] {
			if a.exact && b.value != a.value || !a.exact && !strings.HasPrefix(b.value, a.value) {
				break
			}
			if a.owner != b.owner {
				return fmt.Errorf("identities %q and %q can both use Client Identifiers like %q: "+
					"one could resume the other's session; give each a distinct prefix", a.owner, b.owner, b.value)
			}
		}
	}
	return nil
}
