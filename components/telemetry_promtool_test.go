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
	"github.com/mitstack-eu/talos-cluster-kit/internal/testimages"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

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
		"--entrypoint", "promtool", testutil.Pull(t, testimages.Prometheus), "test", "rules", "/rules/cases.yaml").CombinedOutput()

	require.NoError(t, err, "promtool's verdict:\n%s", out)
}
