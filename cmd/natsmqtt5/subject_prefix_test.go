package main

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The default subject prefix is "mqtt" until v1.10. Choosing it, in any form, silences the
// warning; choosing no prefix needs the command line or NATSMQTT5_NO_SUBJECT_PREFIX, because an
// empty NATSMQTT5_SUBJECT_PREFIX counts as unset (an orchestrator interpolating a missing value).
func TestSubjectPrefixChoices(t *testing.T) {
	cases := []struct {
		name         string
		args         []string
		env          map[string]string
		wantPrefix   string
		wantNone     bool
		wantDefaults bool
	}{
		{"nothing chosen", nil, nil, "mqtt", false, true},
		{"empty variable is unset", nil, map[string]string{"NATSMQTT5_SUBJECT_PREFIX": ""}, "mqtt", false, true},
		{"empty flag is none", []string{"-subject-prefix", ""}, nil, "", true, false},
		{"empty flag with =", []string{"-subject-prefix="}, nil, "", true, false},
		{"flag chooses mqtt", []string{"-subject-prefix", "mqtt"}, nil, "mqtt", false, false},
		{"variable chooses mqtt", nil, map[string]string{"NATSMQTT5_SUBJECT_PREFIX": "mqtt"}, "mqtt", false, false},
		{"another prefix", []string{"-subject-prefix", "home"}, nil, "home", false, false},
		{"no-subject-prefix flag", []string{"-no-subject-prefix"}, nil, "", true, false},
		{"no-subject-prefix variable", nil, map[string]string{"NATSMQTT5_NO_SUBJECT_PREFIX": "true"}, "", true, false},
		{"no-subject-prefix with an empty prefix", []string{"-no-subject-prefix", "-subject-prefix", ""}, nil, "", true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := parseConfig(c.args, env(c.env), io.Discard)
			require.NoError(t, err)
			assert.Equal(t, c.wantNone, cfg.broker.NoSubjectPrefix)
			assert.Equal(t, c.wantDefaults, cfg.broker.SubjectPrefixDefaulted)
			if !c.wantNone {
				assert.Equal(t, c.wantPrefix, cfg.broker.SubjectPrefix)
			}
		})
	}
}

func TestNoSubjectPrefixContradictsAPrefix(t *testing.T) {
	_, err := parseConfig([]string{"-no-subject-prefix", "-subject-prefix", "home"}, env(nil), io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "contradict")
}
