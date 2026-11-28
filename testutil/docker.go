package testutil

import (
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

// Docker runs the docker command with args, failing the test with its output unless it succeeds, and returns that output.
func Docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	require.NoError(t, err, "docker %v: %s", args, out)
	return string(out)
}
