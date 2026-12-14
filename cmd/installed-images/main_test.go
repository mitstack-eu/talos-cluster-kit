// installed-images prints each image from another project a cluster the kit builds pulls, one per line.
package main

import (
	"bytes"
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

	code := run(&stdout, &stderr)

	assert.Equal(t, 0, code, "stderr: %s", stderr.String())
	assert.Equal(t, strings.Join(want, "\n")+"\n", stdout.String(), "one reference per line, which the scan job reads")
}
