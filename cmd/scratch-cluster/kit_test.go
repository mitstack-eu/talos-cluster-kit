// The run compiles the named kit commit with the tools image it built from that commit, as a release pins its own.
package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const toolsSource = `package tools

// Image is the tools image this release published and signed, which the release job writes into the commit it tags.
const Image = "ghcr.io/release-owner/talos-cluster-kit-tools:v0.88.0@sha256:1fe1a6b7fc4d6a666557390c0571ac6491179f1639756fb52a25464e176d5dbf"

const ScriptDir = "/usr/local/lib/mitstack"
`

func TestPinToolsImage_ReplacesOnlyTheImageLine(t *testing.T) {
	got, err := pinToolsImage([]byte(toolsSource), testToolsImage)

	require.NoError(t, err, "pinning the tools image")
	want := `package tools

// Image is the tools image this release published and signed, which the release job writes into the commit it tags.
const Image = "` + testToolsImage + `"

const ScriptDir = "/usr/local/lib/mitstack"
`
	assert.Equal(t, want, string(got), "tools.go with the run's image pinned")
}

func TestPinToolsImage_RefusesASourceWithNoImageLine(t *testing.T) {
	_, err := pinToolsImage([]byte("package tools\n"), testToolsImage)

	assert.Error(t, err, "a tools.go with no Image line")
}

func TestPinToolsImage_RefusesAnImageWithNoDigest(t *testing.T) {
	_, err := pinToolsImage([]byte(toolsSource), "ghcr.io/scratch-owner/talos-cluster-kit-tools:mit7286.bb5dd48190a0")

	assert.Error(t, err, "an image named by its tag alone")
}
