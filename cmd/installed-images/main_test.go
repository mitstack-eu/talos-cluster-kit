// installed-images prints each image from another project a cluster the kit builds pulls, one per line, followed by the images the base commit installed in its place.
package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

func TestRun_PrintsEachInstalledImageOnALineOfItsOwn(t *testing.T) {
	want, err := controlplane.InstalledImages()
	require.NoError(t, err)
	require.NotEmpty(t, want)
	var stdout, stderr bytes.Buffer

	code := run(nil, &stdout, &stderr)

	assert.Equal(t, 0, code, "stderr: %s", stderr.String())
	assert.Equal(t, strings.Join(want, "\n")+"\n", stdout.String(), "one reference per line, which the scan job reads")
}

func TestRun_WithTheBaseCommitsListNamesAnUnchangedImageAsItsOwnPredecessor(t *testing.T) {
	want, err := controlplane.InstalledImages()
	require.NoError(t, err)
	base := filepath.Join(t.TempDir(), "base-images")
	require.NoError(t, os.WriteFile(base, []byte(want[0]+"\n"), 0o600))
	var stdout, stderr bytes.Buffer

	code := run([]string{"-base", base}, &stdout, &stderr)

	assert.Equal(t, 0, code, "stderr: %s", stderr.String())
	assert.True(t, strings.HasPrefix(stdout.String(), want[0]+" "+want[0]+"\n"), "an unchanged image names itself as its predecessor")
}

func TestRun_FailsOnABaseListItCannotRead(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := run([]string{"-base", filepath.Join(t.TempDir(), "missing")}, &stdout, &stderr)

	assert.Equal(t, 1, code, "a base list it cannot read fails the job")
	assert.Contains(t, stderr.String(), "reading the base commit's list")
	assert.Empty(t, stdout.String(), "no list is printed without the base commit's")
}

func TestPredecessors_NamesTheSameReferenceElseEveryBaseImageOfTheSameRepository(t *testing.T) {
	base := []string{"quay.io/a/x:1@sha256:1", "quay.io/a/x:1.1@sha256:2", "quay.io/a/y:1@sha256:3", "quay.io/a/x-y:1@sha256:4", "localhost:5000/x:1@sha256:7"}
	for ref, want := range map[string][]string{
		"quay.io/a/y:1@sha256:3":      {"quay.io/a/y:1@sha256:3"},
		"quay.io/a/x:2@sha256:5":      {"quay.io/a/x:1@sha256:1", "quay.io/a/x:1.1@sha256:2"},
		"quay.io/a/z:1@sha256:6":      nil,
		"localhost:5000/x:2@sha256:8": {"localhost:5000/x:1@sha256:7"},
	} {
		assert.Equal(t, want, predecessors(ref, base), "%s", ref)
	}
}
