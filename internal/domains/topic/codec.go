package topic

// Codec maps Topic Names and Filters to NATS subjects and back. With Escape set
// (-escape-nats-wildcards) it uses the escaping variants, which admit '*', '>'
// and whitespace in a topic; without it, the plain mapping that matches
// nats-server's own.
type Codec struct{ Escape bool }

// ValidateName reports why n cannot be used as a Topic Name, or nil.
func (k Codec) ValidateName(n string) error {
	if k.Escape {
		return ValidateNameEscaped(n)
	}
	return ValidateName(n)
}

// ValidateFilter reports why f cannot be used as a Topic Filter, or nil.
func (k Codec) ValidateFilter(f string) error {
	if k.Escape {
		return ValidateFilterEscaped(f)
	}
	return ValidateFilter(f)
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
