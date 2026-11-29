package repocheck

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The container image's name, entry point and user are part of the product's
// interface (CONTRIBUTING.md): a deployment passes flags to the entry point and
// pulls the image by this name.
func TestTheImageKeepsItsNameAndEntryPoint(t *testing.T) {
	dockerfile := readRepoFile(t, "Dockerfile")
	assert.Contains(t, dockerfile, "-o /out/natsmqtt5 ./cmd/natsmqtt5\n")
	assert.Contains(t, dockerfile, "\nENTRYPOINT [\"/usr/local/bin/natsmqtt5\"]\n")
	assert.Contains(t, dockerfile, "\nUSER nonroot:nonroot\n")
	assert.Contains(t, dockerfile, "\nEXPOSE 1883\n")

	// The release publishes ghcr.io/<owner>/<repository>, which is the name the
	// install instructions and compose.yaml use.
	assert.Contains(t, readRepoFile(t, ".github/workflows/release.yml"), "images: ghcr.io/${{ github.repository }}\n")
	assert.Contains(t, readRepoFile(t, "compose.yaml"), "ghcr.io/taumatix/natsmqtt5:v")
}
