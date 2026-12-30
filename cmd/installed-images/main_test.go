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

	"github.com/mitstack-eu/talos-cluster-kit/components"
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

func TestRun_WithTheBaseCommitsListNamesAnUnchangedImageAsItsOwnPredecessorAndAnUpgradedOneByItsOtherTag(t *testing.T) {
	want, err := controlplane.InstalledImages()
	require.NoError(t, err)
	last, err := components.ParseImage(want[len(want)-1])
	require.NoError(t, err)
	first, err := components.ParseImage(want[0])
	require.NoError(t, err)
	require.NotEqual(t, first.Name, last.Name)
	older := last.Name + ":0.0.0-base@sha256:" + strings.Repeat("a", 64)
	base := filepath.Join(t.TempDir(), "base-images")
	require.NoError(t, os.WriteFile(base, []byte(want[0]+"\n"+older+"\n"), 0o600))
	var stdout, stderr bytes.Buffer

	code := run([]string{"-base", base}, &stdout, &stderr)

	assert.Equal(t, 0, code, "stderr: %s", stderr.String())
	lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
	assert.Equal(t, want[0]+" "+want[0], lines[0], "an unchanged image names itself as its predecessor")
	assert.Equal(t, want[len(want)-1]+" "+older, lines[len(lines)-1], "an upgraded image names the base image of its name")
}

func TestRun_FailsOnABaseListItCannotRead(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := run([]string{"-base", filepath.Join(t.TempDir(), "missing")}, &stdout, &stderr)

	assert.Equal(t, 1, code, "a base list it cannot read fails the job")
	assert.Contains(t, stderr.String(), "reading the base commit's list")
	assert.Empty(t, stdout.String(), "no list is printed without the base commit's")
}

func TestPredecessors_NamesTheImageOfTheSameDigestAlthoughItsProjectMovedToAnotherRegistry(t *testing.T) {
	digest := "@sha256:" + strings.Repeat("a", 64)
	moved := "registry.example.com/library/x:1" + digest

	assert.Equal(t, []string{moved}, predecessors("docker.io/library/x:1"+digest, []string{"docker.io/library/x:0@sha256:" + strings.Repeat("b", 64), moved}))
}

func TestPredecessors_NamesTheSameReferenceElseEveryBaseImageOfTheSameName(t *testing.T) {
	image := func(name, tag, hex string) string { return name + ":" + tag + "@sha256:" + strings.Repeat(hex, 64) }
	base := []string{image("quay.io/a/x", "1", "1"), image("quay.io/a/x", "1.1", "2"), image("quay.io/a/y", "1", "3"), image("quay.io/a/x-y", "1", "4")}
	for ref, want := range map[string][]string{
		base[2]:                          {base[2]},
		image("quay.io/a/x", "2", "5"):   {base[0], base[1]},
		image("quay.io/a/z", "1", "6"):   nil,
		image("quay.io/a/x-y", "2", "7"): {base[3]},
	} {
		assert.Equal(t, want, predecessors(ref, base), "%s", ref)
	}
}
