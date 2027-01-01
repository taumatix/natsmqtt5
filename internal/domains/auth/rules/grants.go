package rules

import (
	"fmt"
	"strings"

	"github.com/taumatix/natsmqtt5/internal/domains/auth"
	"github.com/taumatix/natsmqtt5/internal/domains/topic"
)

// Grants is the topic filters one identity may publish to and subscribe to,
// written as the publish and subscribe lines of a rules file are.
type Grants struct {
	Publish, Subscribe []string
}

// Validate checks the syntax and placeholders of every filter.
func (g Grants) Validate() error {
	for _, list := range [][]string{g.Publish, g.Subscribe} {
		for _, f := range list {
			if err := validateTemplate(f, false); err != nil {
				return fmt.Errorf("topic filter %q: %w", f, err)
			}
			if strings.HasPrefix(f, "$share/") {
				return fmt.Errorf("write the filter under %q, not the shared form: %q", "$share/<name>/", f)
			}
		}
	}
	return nil
}

// Allows reports whether the grants cover req. Anything not granted is denied.
func (g Grants) Allows(req *auth.AuthzRequest) bool {
	filter, grants := req.Topic, g.Publish
	if req.Action == auth.ActionSubscribe {
		_, f, err := topic.SplitShared(req.Topic)
		if err != nil {
			return false
		}
		filter, grants = f, g.Subscribe
	}
	for _, tmpl := range grants {
		granted, ok := expand(tmpl, req.Identity, req.ClientID)
		if !ok {
			continue
		}
		if req.Action == auth.ActionPublish && matches(granted, filter) ||
			req.Action == auth.ActionSubscribe && covers(granted, filter) {
			return true
		}
	}
	return false
}

// ClientIDGrants is the Client Identifiers identity may use: prefixes and whole
// identifiers, the defaults when no rule lists any.
func (r *Rules) ClientIDGrants(identity string) (prefixes, exacts []string) {
	for _, g := range r.cur.Load().grants(identity) {
		if g.exact {
			exacts = append(exacts, g.value)
		} else {
			prefixes = append(prefixes, g.value)
		}
	}
	return prefixes, exacts
}
