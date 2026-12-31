package topic

import (
	"strings"
)

// Codec maps Topic Names and Filters to NATS subjects and back. With Escape set
// (-escape-nats-wildcards) it uses the escaping variants, which admit '*', '>'
// and whitespace in a topic; without it, the plain mapping that matches
// nats-server's own. With Bare set the broker has no subject prefix, so topics
// share the root of the subject space with NATS's own subjects and the codec
// keeps clients out of those (bareReserved, Hidden).
//
// Allow lists first levels starting with '$' that a Bare codec admits, as
// nats-server's own MQTT support does for every '$' topic (ValidateAllowedLevel
// says which names may be listed). It does nothing without Bare.
type Codec struct {
	Escape, Bare bool
	Allow        []string
}

// neverAllowed are the '$' levels that belong to NATS (JetStream, KV, system
// and MQTT assets, clustering) or to this broker's own data. Admitting a topic
// under one would let a client read or write them.
var neverAllowed = map[string]bool{
	"$JS": true, "$KV": true, "$SYS": true, "$MQTT": true, "$G": true, "$NRG": true,
	"$GR": true, "$GW": true, "$LDS": true, "$SRV": true, "$OBJ": true,
	"$retained": true, "$queue": true, "$ingest": true,
}

// ValidateAllowedLevel reports why name cannot be listed in Codec.Allow, or nil.
func ValidateAllowedLevel(name string) error {
	switch {
	case !strings.HasPrefix(name, "$") || len(name) < 2:
		return invalid("%q is not a '$' level such as $app", name)
	case strings.ContainsAny(name, "/.*>+# \t\r\n"):
		return invalid("%q must be a single topic level, without '/', '.', wildcards or whitespace", name)
	case neverAllowed[name]:
		return invalid("%q belongs to NATS or to the broker and cannot be allowed", name)
	}
	return nil
}

func (k Codec) allowed(level string) bool {
	for _, a := range k.Allow {
		if a == level {
			return true
		}
	}
	return false
}

// reservedLevel reports whether a first level is one a Bare codec keeps back.
func (k Codec) reservedLevel(first string) bool {
	if first == "_INBOX" || first == "_NATSMQTT5" {
		return true
	}
	return strings.HasPrefix(first, "$") && !k.allowed(first)
}

// AllowsDollar reports whether a Topic Name or Filter, or the Filter under a
// $share/ prefix, starts at a '$' level this codec admits. The broker's
// restriction on '$' topics (MQTT 5.0 §4.7.2) does not apply to those.
func (k Codec) AllowsDollar(s string) bool {
	if k.Bare {
		if strings.HasPrefix(s, SharedPrefix) {
			if _, rest, err := SplitShared(s); err == nil {
				s = rest
			}
		}
		first, _, _ := strings.Cut(s, "/")
		return strings.HasPrefix(first, "$") && k.allowed(first)
	}
	return false
}

// ValidateName reports why n cannot be used as a Topic Name, or nil.
func (k Codec) ValidateName(n string) error {
	if k.Escape {
		if err := ValidateNameEscaped(n); err != nil {
			return err
		}
	} else if err := ValidateName(n); err != nil {
		return err
	}
	if k.Bare && k.bareReserved(n) {
		return invalid("Topic Name %q is under a level that NATS and the broker keep for themselves when there is no subject prefix", n)
	}
	return nil
}

// ValidateFilter reports why f cannot be used as a Topic Filter, or nil.
func (k Codec) ValidateFilter(f string) error {
	if k.Escape {
		if err := ValidateFilterEscaped(f); err != nil {
			return err
		}
	} else if err := ValidateFilter(f); err != nil {
		return err
	}
	if k.Bare && k.bareReserved(f) {
		return invalid("Topic Filter %q is under a level that NATS and the broker keep for themselves when there is no subject prefix", f)
	}
	return nil
}

// NameToSubject maps a Topic Name to a NATS subject, without the prefix.
func (k Codec) NameToSubject(n string) (string, error) {
	if k.Escape {
		return NameToSubjectEscaped(n)
	}
	return NameToSubject(n)
}

// FilterToSubject maps a Topic Filter to a NATS subject, without the prefix.
func (k Codec) FilterToSubject(f string) (string, error) {
	if k.Escape {
		return FilterToSubjectEscaped(f)
	}
	return FilterToSubject(f)
}

// SubjectToName maps a NATS subject back to the Topic Name.
func (k Codec) SubjectToName(s string) string {
	if k.Escape {
		return SubjectToNameEscaped(s)
	}
	return SubjectToName(s)
}

// bareReserved reports whether a Topic Name, or the Topic Filter under a
// $share/ prefix, starts at a level a broker with no subject prefix must keep
// for NATS and itself: every '$' level ($JS, $KV, $SYS, $retained, $queue, ...),
// _INBOX, whose replies belong to other NATS clients, and _NATSMQTT5.
func (k Codec) bareReserved(s string) bool {
	if strings.HasPrefix(s, SharedPrefix) {
		if _, rest, err := SplitShared(s); err == nil {
			s = rest
		}
	}
	first, _, _ := strings.Cut(s, "/")
	return k.reservedLevel(first)
}

// Hidden reports whether a NATS subject, already without the prefix, is one a
// Bare broker must not deliver to an MQTT client: the subscription behind '#'
// is NATS's '>', which also matches the replies other NATS clients are waiting
// for. It is always false when Bare is not set, as the prefix confines the
// subscription.
func (k Codec) Hidden(subject string) bool {
	if !k.Bare {
		return false
	}
	first, _, _ := strings.Cut(subject, ".")
	return k.reservedLevel(first)
}
