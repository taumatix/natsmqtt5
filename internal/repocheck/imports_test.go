package repocheck

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const module = "github.com/taumatix/natsmqtt5/"

// allowedImports is the dependency graph of docs/ARCHITECTURE.md: for each
// package of this module, the packages of this module its code may import.
// Tests are not held to it. A new package, or a new arrow, is a design change:
// add it here and to the document in the same pull request.
var allowedImports = map[string][]string{
	"cmd/natsmqtt5": {
		"internal/domains/adminapi", "internal/domains/auth/clients", "internal/domains/auth/clients/kvstore",
		"internal/domains/auth/credentials", "internal/domains/auth/revocation", "internal/domains/auth/rules", "internal/domains/broker",
		"internal/domains/kube", "internal/domains/kubeclients", "internal/domains/auth/natsauth",
	},
	"internal/domains/auth/natsauth": {"internal/domains/auth", "internal/domains/packet", "internal/domains/topic"},

	"internal/domains/kube":        {},
	"internal/domains/kubeclients": {"internal/domains/auth/clients", "internal/domains/kube"},

	"internal/domains/adminapi":     {"internal/domains/auth/clients", "internal/domains/auth/clients/kvstore"},
	"internal/domains/auth/clients": {"internal/domains/auth", "internal/domains/auth/credentials", "internal/domains/auth/rules", "internal/domains/packet"}, "internal/domains/auth/clients/kvstore": {"internal/domains/auth/clients"},

	"internal/domains/broker": {
		"internal/domains/auth", "internal/domains/cluster", "internal/domains/natsmsg",
		"internal/domains/packet", "internal/domains/queue", "internal/domains/retained",
		"internal/domains/sessionstore", "internal/domains/topic", "internal/domains/willstore",
	},

	"internal/domains/queue":        {"internal/domains/jsassets", "internal/domains/natsmsg", "internal/domains/topic"},
	"internal/domains/retained":     {"internal/domains/jsassets", "internal/domains/natsmsg", "internal/domains/packet", "internal/domains/topic"},
	"internal/domains/sessionstore": {"internal/domains/cluster", "internal/domains/jsassets", "internal/domains/packet"},
	"internal/domains/willstore":    {"internal/domains/cluster", "internal/domains/jsassets", "internal/domains/packet"},

	"internal/domains/auth":             {"internal/domains/packet"},
	"internal/domains/auth/scram":       {"internal/domains/auth", "internal/domains/packet"},
	"internal/domains/auth/revocation":  {},
	"internal/domains/auth/credentials": {"internal/domains/auth", "internal/domains/packet"},
	"internal/domains/auth/rules":       {"internal/domains/auth", "internal/domains/topic"},
	"internal/domains/natsmsg":          {"internal/domains/packet"},
	"internal/domains/cluster":          {},
	"internal/domains/jsassets":         {},
	"internal/domains/packet":           {},
	"internal/domains/topic":            {},

	"internal/repocheck": {},
}

// packageImports reads, for every directory holding non-test Go code, the
// packages of this module that code imports.
func packageImports(t *testing.T) map[string][]string {
	t.Helper()
	got := map[string][]string{}
	err := filepath.WalkDir(".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && p != "." && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), p, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		pkg := filepath.ToSlash(filepath.Dir(p))
		if got[pkg] == nil {
			got[pkg] = []string{}
		}
		for _, im := range f.Imports {
			path, err := strconv.Unquote(im.Path.Value)
			if err != nil {
				return err
			}
			if local, ok := strings.CutPrefix(path, module); ok && !slices.Contains(got[pkg], local) {
				got[pkg] = append(got[pkg], local)
			}
		}
		return nil
	})
	require.NoError(t, err)
	return got
}

func TestPackagesImportOnlyWhatTheArchitectureAllows(t *testing.T) {
	got := packageImports(t)
	require.Contains(t, got, "internal/domains/broker", "the walk found no engine; this test would pass vacuously")

	for pkg, imports := range got {
		allowed, known := allowedImports[pkg]
		if !assert.True(t, known, "%s is not in the architecture: add it to allowedImports and docs/ARCHITECTURE.md", pkg) {
			continue
		}
		for _, im := range imports {
			assert.Contains(t, allowed, im, "%s must not import %s (docs/ARCHITECTURE.md)", pkg, im)
		}
	}
	for pkg := range allowedImports {
		assert.Contains(t, got, pkg, "allowedImports names %s, which no longer exists", pkg)
	}
}

// Every package of the program says what it is for, since that comment is what a
// new contributor reads first.
func TestEveryPackageHasADocComment(t *testing.T) {
	for pkg := range packageImports(t) {
		files, err := filepath.Glob(filepath.Join(pkg, "*.go"))
		require.NoError(t, err)
		documented := false
		for _, p := range files {
			f, err := parser.ParseFile(token.NewFileSet(), p, nil, parser.PackageClauseOnly|parser.ParseComments)
			require.NoError(t, err)
			documented = documented || f.Doc != nil && !strings.HasSuffix(p, "_test.go")
		}
		assert.True(t, documented, "%s has no package comment", pkg)
	}
}

// The command is the product's interface and the packages are not: everything
// but cmd/ lives under internal/, so no other module can come to depend on it.
func TestNoPackageIsImportableFromOutside(t *testing.T) {
	for pkg := range packageImports(t) {
		assert.True(t, strings.HasPrefix(pkg, "internal/") || strings.HasPrefix(pkg, "cmd/"),
			"%s is outside internal/ and cmd/", pkg)
	}
}
