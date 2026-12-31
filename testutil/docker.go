package testutil

import (
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/mirror"
)

// Docker runs the docker command with args, failing the test with its output unless it succeeds, and returns that output.
func Docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	require.NoError(t, err, "docker %v: %s", args, out)
	return string(out)
}

// Pull pulls ref's copy on GitHub, or ref itself when the copy does not pull, and returns the reference it pulled.
func Pull(t *testing.T, ref string) string {
	t.Helper()
	image, err := components.ParseImage(ref)
	require.NoError(t, err)
	source := mirror.Source(image)
	out, err := exec.Command("docker", "pull", "--quiet", source).CombinedOutput()
	if err == nil {
		return source
	}
	require.NotEqual(t, ref, source, "docker pull %s: %s", ref, out)
	t.Logf("%s comes from its own registry, since its copy did not pull: %s", ref, out)
	Docker(t, "pull", "--quiet", ref)
	return ref
}

// Startable is what Pull pulls for ref, a copy the gateway's cloud-config starts.
func Startable(t *testing.T, ref string) string {
	t.Helper()
	for _, image := range gateway.StartImages() {
		if mirror.Source(image) == ref {
			return Pull(t, image.Ref())
		}
	}
	require.Fail(t, "no gateway starts "+ref)
	return ""
}
