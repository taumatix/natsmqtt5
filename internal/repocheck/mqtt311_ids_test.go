package repocheck

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Statements of MQTT 3.1.1 are cited as [3.1.1:3.1.2-24], not as [MQTT-3.1.2-24]: the
// second form is MQTT 5's, where the same number is a different statement, and
// conformance/mqtt5-statements.tsv is checked against it. This test checks the first
// form against the ids printed in the 3.1.1 specification, so a mistyped one fails.
func TestEveryMQTT311StatementACommentCitesIsInTheSpecification(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("conformance", "mqtt311-statement-ids.txt"))
	require.NoError(t, err)
	known := map[string]bool{}
	for _, l := range strings.Split(string(raw), "\n") {
		if l = strings.TrimSpace(l); l != "" && !strings.HasPrefix(l, "#") {
			known[l] = true
		}
	}
	require.Greater(t, len(known), 100)

	cite := regexp.MustCompile(`\[3\.1\.1:([0-9.\-]+)\]`)
	cited := 0
	err = filepath.WalkDir(".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == ".git" || d.Name() == "node_modules") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(p, ".go") {
			return nil
		}
		src, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for _, m := range cite.FindAllStringSubmatch(string(src), -1) {
			cited++
			require.True(t, known[m[1]], "%s cites [3.1.1:%s], which the 3.1.1 specification does not have", p, m[1])
		}
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, cited, 20, "the walk found too few citations; this test would pass vacuously")
}
