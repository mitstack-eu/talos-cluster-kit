// image-copies prints each image of another registry the kit pins with the copy on GitHub it is taken from, one pair per line.
package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/internal/testimages"
	"github.com/mitstack-eu/talos-cluster-kit/mirror"
)

const (
	goImage   = "docker.io/library/golang:1.27.5-alpine@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	goCopy    = mirror.Copies + ":docker.io-library-golang-1.27.5-alpine-aaaaaaaaaaaa@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	onGitHub  = "ghcr.io/acme/runner:v2@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	tagLength = 128 // the most characters a registry takes in a tag
)

// tree is a repository's root holding one image directory with dockerfile in it.
func tree(t *testing.T, dockerfile string) string {
	t.Helper()
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "tool"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, "tool", "Dockerfile"), []byte(dockerfile), 0o600))
	return root
}

func TestRun_NamesEachImageAClusterAGatewayABuildAndATestPullFromAnotherRegistryAndNoneOnGitHub(t *testing.T) {
	want := []string{goImage}
	installed, err := controlplane.InstalledImages()
	require.NoError(t, err)
	for _, ref := range append(installed, testimages.All()...) {
		if !strings.HasPrefix(ref, "ghcr.io/") {
			want = append(want, ref)
		}
	}
	for _, image := range gateway.StartImages() {
		want = append(want, image.Ref())
	}
	slices.Sort(want)
	want = slices.Compact(want)
	var stdout, stderr bytes.Buffer

	code := run(nil, tree(t, "FROM "+goImage+" AS build\nRUN go build\nFROM "+onGitHub+"\nCOPY --from=build /x /x\n"), &stdout, &stderr)

	require.Equal(t, 0, code, "stderr: %s", stderr.String())
	var listed []string
	for line := range strings.Lines(stdout.String()) {
		ref, source, _ := strings.Cut(strings.TrimSpace(line), " ")
		listed = append(listed, ref)
		image, err := components.ParseImage(ref)
		require.NoError(t, err)
		assert.Equal(t, mirror.Source(image), source, "the copy of %s", ref)
		copied, err := components.ParseImage(source)
		require.NoError(t, err, "a registry takes the copy's name and tag")
		assert.LessOrEqual(t, len(copied.Tag), tagLength, "the tag %s", copied.Tag)
	}
	assert.Equal(t, want, listed, "every pinned image of another registry, sorted and each once")
}

func TestRun_WithReferencesPrintsWhereEachOfThemComesFromAlone(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := run([]string{onGitHub, goImage}, t.TempDir(), &stdout, &stderr)

	assert.Equal(t, 0, code, "stderr: %s", stderr.String())
	assert.Equal(t, onGitHub+" "+onGitHub+"\n"+goImage+" "+goCopy+"\n", stdout.String())
}

func TestRun_FailsNamingAReferenceOrABaseImagePinnedByNoDigest(t *testing.T) {
	const unpinned = "docker.io/library/alpine:3.22"
	for name, c := range map[string]struct {
		args       []string
		dockerfile string
	}{
		"a reference":           {[]string{unpinned}, ""},
		"a Dockerfile's FROM":   {nil, "FROM " + unpinned + "\n"},
		"a FROM for a platform": {nil, "FROM --platform=linux/amd64 " + unpinned + " AS build\n"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer

			code := run(c.args, tree(t, c.dockerfile), &stdout, &stderr)

			assert.Equal(t, 1, code)
			assert.Contains(t, stderr.String(), unpinned)
			assert.Empty(t, stdout.String(), "no partial list")
		})
	}
}
