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
type Codec struct{ Escape, Bare bool }

// ValidateName reports why n cannot be used as a Topic Name, or nil.
func (k Codec) ValidateName(n string) error {
	if k.Escape {
		if err := ValidateNameEscaped(n); err != nil {
			return err
		}
	} else if err := ValidateName(n); err != nil {
		return err
	}
	if k.Bare && bareReserved(n) {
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
	if k.Bare && bareReserved(f) {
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
func bareReserved(s string) bool {
	if strings.HasPrefix(s, SharedPrefix) {
		if _, rest, err := SplitShared(s); err == nil {
			s = rest
		}
	}
	first, _, _ := strings.Cut(s, "/")
	return strings.HasPrefix(first, "$") || first == "_INBOX" || first == "_NATSMQTT5"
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
	return strings.HasPrefix(first, "$") || first == "_INBOX" || first == "_NATSMQTT5"
}
