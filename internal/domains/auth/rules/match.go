package rules

import "strings"

// matches reports whether the Topic Name name matches the filter (MQTT 5.0 section 4.7). A name
// with a wildcard in it is not a Topic Name and matches nothing.
func matches(filter, name string) bool {
	if strings.ContainsAny(name, "+#") {
		return false
	}
	f := strings.Split(filter, "/")
	n := strings.Split(name, "/")
	// MQTT-4.7.2-1: a filter that starts with a wildcard does not match a $ topic.
	if strings.HasPrefix(name, "$") && (f[0] == "+" || f[0] == "#") {
		return false
	}
	for i, level := range f {
		if level == "#" {
			return true // also matches the parent: "a/#" matches "a"
		}
		if i >= len(n) {
			return false
		}
		if level != "+" && level != n[i] {
			return false
		}
	}
	return len(n) == len(f)
}

// covers reports whether every Topic Name that the filter want can match also matches the filter
// granted. It is the check for a subscription: a rule that matches a topic the client asked about
// is not enough, because the client asked for more than that topic.
func covers(granted, want string) bool {
	g := strings.Split(granted, "/")
	w := strings.Split(want, "/")
	// MQTT-4.7.2-1: want's first level is a literal $ name, which a wildcard first level in the
	// grant never matches.
	if strings.HasPrefix(w[0], "$") && (g[0] == "+" || g[0] == "#") {
		return false
	}
	for i, gl := range g {
		if gl == "#" {
			return true
		}
		if i >= len(w) {
			return false
		}
		wl := w[i]
		switch {
		case wl == "#":
			return false // gl is not #: the request reaches deeper than the grant
		case gl == "+":
			// any single level, a literal or a "+", is inside it
		case wl == "+" || gl != wl:
			return false
		}
	}
	return len(w) == len(g)
}
