package rules

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// anyIdentity is the key of the block written "identity *".
const anyIdentity = "\x00*"

type block struct {
	publish, subscribe []string // filters, %u and %c not yet expanded
	prefixes, exacts   []string // client identifiers, %u not yet expanded
}

type ruleset struct {
	blocks map[string]*block
}

type token struct {
	text   string
	quoted bool
}

// tokens splits a line into whitespace separated words; a word in double quotes may hold spaces
// and backslash escapes as strconv.Unquote reads them.
func tokens(line string) ([]token, error) {
	var out []token
	for i := 0; i < len(line); {
		switch c := line[i]; {
		case c == ' ' || c == '\t':
			i++
		case c == '"':
			end := i + 1
			for end < len(line) && line[end] != '"' {
				if line[end] == '\\' {
					end++
				}
				end++
			}
			if end >= len(line) {
				return nil, errors.New("a quote is not closed")
			}
			s, err := strconv.Unquote(line[i : end+1])
			if err != nil {
				return nil, fmt.Errorf("bad quoted word: %w", err)
			}
			out = append(out, token{s, true})
			i = end + 1
		default:
			end := i
			for end < len(line) && line[end] != ' ' && line[end] != '\t' {
				end++
			}
			out = append(out, token{line[i:end], false})
			i = end
		}
	}
	return out, nil
}

func parse(src, name string) (*ruleset, error) {
	rs := &ruleset{blocks: map[string]*block{}}
	var cur *block
	for n, line := range strings.Split(src, "\n") {
		n++
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fail := func(format string, a ...any) (*ruleset, error) {
			return nil, fmt.Errorf("%s:%d: %s", name, n, fmt.Sprintf(format, a...))
		}
		toks, err := tokens(line)
		if err != nil {
			return fail("%v", err)
		}
		if toks[0].quoted {
			return fail("a line starts with a directive, not a quoted word")
		}
		args := toks[1:]
		directive := toks[0].text
		if directive == "identity" {
			if len(args) != 1 || args[0].text == "" {
				return fail("identity takes one name")
			}
			key := args[0].text
			if !args[0].quoted && key == "*" {
				key = anyIdentity
			}
			if _, dup := rs.blocks[key]; dup {
				return fail("identity %q appears twice; put its rules in one block", args[0].text)
			}
			cur = &block{}
			rs.blocks[key] = cur
			continue
		}
		if cur == nil {
			return fail("%q comes before any identity line", directive)
		}
		if len(args) == 0 {
			return fail("%s needs at least one value", directive)
		}
		for _, a := range args {
			v := a.text
			if err := validateTemplate(v, directive == "clientid" || directive == "clientid-exact"); err != nil {
				return fail("%s %q: %v", directive, v, err)
			}
			switch directive {
			case "publish":
				cur.publish = append(cur.publish, v)
			case "subscribe":
				cur.subscribe = append(cur.subscribe, v)
			case "readwrite":
				cur.publish = append(cur.publish, v)
				cur.subscribe = append(cur.subscribe, v)
			case "clientid":
				cur.prefixes = append(cur.prefixes, v)
			case "clientid-exact":
				cur.exacts = append(cur.exacts, v)
			default:
				return fail("unknown directive %q (identity, publish, subscribe, readwrite, clientid, clientid-exact)", directive)
			}
			if strings.HasPrefix(v, "$share/") && (directive == "publish" || directive == "subscribe" || directive == "readwrite") {
				return fail("write the filter under %q, not the shared form: %q", "$share/<name>/", v)
			}
		}
	}
	return rs, nil
}

// validateTemplate checks a topic filter, or a client identifier when clientID is set, for syntax
// and for placeholders: %u, %c (filters only) and %%.
func validateTemplate(v string, clientID bool) error {
	if v == "" {
		return errors.New("empty")
	}
	for i := 0; i < len(v); i++ {
		if v[i] != '%' {
			continue
		}
		if i+1 >= len(v) {
			return errors.New("a % ends the value; write %% for a literal %")
		}
		i++
		switch v[i] {
		case 'u', '%':
		case 'c':
			if clientID {
				return errors.New("%c is the identifier being checked, only %u is available")
			}
		default:
			return fmt.Errorf("unknown placeholder %%%c (use %%u, %%c or %%%%)", v[i])
		}
	}
	if clientID {
		return nil
	}
	levels := strings.Split(v, "/")
	for i, l := range levels {
		if strings.ContainsAny(l, "+#") && l != "+" && l != "#" {
			return fmt.Errorf("a wildcard must be a level of its own, in %q", l)
		}
		if l == "#" && i != len(levels)-1 {
			return errors.New("# must be the last level")
		}
	}
	return nil
}

// expand substitutes %u and %c in a template. ok is false when a value is empty or could change
// the shape of a filter (it holds '+', '#', '/' or NUL), in which case the template grants nothing.
func expand(tmpl, identity, clientID string) (string, bool) {
	if !strings.Contains(tmpl, "%") {
		return tmpl, true
	}
	var b strings.Builder
	for i := 0; i < len(tmpl); i++ {
		if tmpl[i] != '%' {
			b.WriteByte(tmpl[i])
			continue
		}
		i++
		var v string
		switch tmpl[i] {
		case '%':
			b.WriteByte('%')
			continue
		case 'u':
			v = identity
		case 'c':
			v = clientID
		}
		if v == "" || strings.ContainsAny(v, "+#/\x00") {
			return "", false
		}
		b.WriteString(v)
	}
	return b.String(), true
}
