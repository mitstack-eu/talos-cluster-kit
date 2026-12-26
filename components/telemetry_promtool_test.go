//go:build promtool

package components_test

// Prometheus's own promtool evaluates the kit's metric rules over the series each case of testdata/rules feeds them.

import (
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

const promtoolImage = "docker.io/prom/prometheus:v3.17.0@sha256:a6f2ddb4d32d78318cb4b13444db5bc15121785be19b74599ae1067a9a20761c"

func TestPromtool_TheClusterRulesFireOnAMissingInstanceAndStaySilentThroughARestartOfEachInTurn(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "metrics"), 0o755))
	group, err := fs.ReadFile(components.TelemetryRules(), "metrics/cluster.yaml")
	require.NoError(t, err)
	// A ruler takes one group, and promtool a list of them.
	listed := "groups:\n- " + strings.ReplaceAll(strings.TrimSpace(string(group)), "\n", "\n  ") + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "metrics", "cluster.yaml"), []byte(listed), 0o644))
	cases, err := os.ReadFile(filepath.Join("testdata", "rules", "cluster.yaml"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cases.yaml"), cases, 0o644))

	out, err := exec.Command("docker", "run", "--rm", "--network", "none", "--read-only", "--tmpfs", "/tmp", "-v", fmt.Sprintf("%s:/rules:ro", dir),
		"--entrypoint", "promtool", promtoolImage, "test", "rules", "/rules/cases.yaml").CombinedOutput()

	require.NoError(t, err, "promtool's verdict:\n%s", out)
}
