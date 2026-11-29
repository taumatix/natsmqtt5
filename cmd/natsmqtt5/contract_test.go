package main

import (
	"bytes"
	"context"
	"flag"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The command line is the product's interface (CONTRIBUTING.md): every flag, its
// default and its environment twin. testdata/usage.txt is what `natsmqtt5 -h`
// printed on main at ca10497, before the packages were reorganised.
//
// A new flag, or reworded help, updates the file in the same pull request. A flag
// that disappears, or a default that changes, breaks deployments: it needs a
// major version and an entry in MIGRATION.md.
func TestTheCommandLineMatchesItsRecordedUsage(t *testing.T) {
	want, err := os.ReadFile("testdata/usage.txt")
	require.NoError(t, err)

	var stdout, stderr bytes.Buffer
	err = runContext(context.Background(), []string{"-h"}, func(string) string { return "" }, &stdout, &stderr)

	require.ErrorIs(t, err, flag.ErrHelp)
	assert.Equal(t, string(want), stderr.String())
}

// Every flag has an environment twin, which is how the image is configured.
func TestEveryFlagCanBeSetFromTheEnvironment(t *testing.T) {
	usage, err := os.ReadFile("testdata/usage.txt")
	require.NoError(t, err)
	var asked []string
	_, err = parseConfig(nil, func(name string) string {
		asked = append(asked, name)
		return ""
	}, &bytes.Buffer{})
	require.NoError(t, err)

	flags := 0
	for _, line := range strings.Split(string(usage), "\n") {
		if rest, ok := strings.CutPrefix(line, "  -"); ok {
			flags++
			assert.Contains(t, asked, envName(strings.Fields(rest)[0]))
		}
	}
	assert.Greater(t, flags, 30, "usage.txt lists too few flags; this test would pass vacuously")
	assert.Len(t, asked, flags)
}
