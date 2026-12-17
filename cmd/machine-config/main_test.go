// machine-config prints the configuration a release gives a running node from that node's configuration on stdin.
package main

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const release = "sha256:5f0c1b2a3d4e5f60718293a4b5c6d7e8f90123456789abcdef0123456789abcd"

func TestRun_PrintsTheConfigurationTheReleaseGivesTheRunningNodeOnStdinForwardingItsLogsOnlyWhenTold(t *testing.T) {
	for _, forwardLogs := range []bool{false, true} {
		cluster := testutil.NewCluster(t)
		cluster.ForwardsLogs = false
		running, err := nodeconfig.Render(cluster, nodeconfig.Node{})
		require.NoError(t, err)
		cluster.Release, cluster.ForwardsLogs = release, forwardLogs
		want, err := nodeconfig.Render(cluster, nodeconfig.Node{})
		require.NoError(t, err)
		var stdout, stderr bytes.Buffer

		code := run([]string{"--release", release, fmt.Sprintf("--forward-logs=%t", forwardLogs)}, bytes.NewReader(running), &stdout, &stderr)

		require.Equal(t, 0, code, stderr.String())
		assert.Equal(t, testutil.Documents(t, want), testutil.Documents(t, stdout.Bytes()), "forwarding logs %t", forwardLogs)
		assert.Empty(t, stderr.String())
	}
}

func TestRun_PrintsTheConfigurationWhoseAPIServerVerifiesEachKubeletOnlyWhenTold(t *testing.T) {
	for _, verifyKubelets := range []bool{false, true} {
		cluster := testutil.NewCluster(t)
		running, err := nodeconfig.Render(cluster, nodeconfig.Node{})
		require.NoError(t, err)
		cluster.Release, cluster.VerifiesKubelets = release, verifyKubelets
		want, err := nodeconfig.Render(cluster, nodeconfig.Node{})
		require.NoError(t, err)
		var stdout, stderr bytes.Buffer

		code := run([]string{"--release", release, "--forward-logs", fmt.Sprintf("--verify-kubelets=%t", verifyKubelets)}, bytes.NewReader(running), &stdout, &stderr)

		require.Equal(t, 0, code, stderr.String())
		assert.Equal(t, testutil.Documents(t, want), testutil.Documents(t, stdout.Bytes()), "verifying kubelets %t", verifyKubelets)
	}
}

func TestRun_ExitsWithRebootOnlyAndPrintsNothingWhenTheReleaseChangesASettingTheNodeTakesOnlyAtBoot(t *testing.T) {
	cluster := testutil.NewCluster(t)
	current, err := nodeconfig.Render(cluster, nodeconfig.Node{})
	require.NoError(t, err)
	running := strings.Replace(string(current), "    etcd:\n", "    etcd:\n        extraArgs:\n            election-timeout: \"5000\"\n", 1)
	require.NotEqual(t, string(current), running, "the running configuration carries an etcd setting the release does not")
	var stdout, stderr bytes.Buffer

	code := run([]string{"--release", release}, strings.NewReader(running), &stdout, &stderr)

	assert.Equal(t, exitRefused, code)
	assert.Empty(t, stdout.String())
	assert.Contains(t, stderr.String(), "cluster.etcd")
}

func TestRun_ExitsRefusedAndPrintsNothingForANodeWhoseKubeletRunsAnotherMinorThanTheKitPins(t *testing.T) {
	cluster := testutil.NewCluster(t)
	current, err := nodeconfig.Render(cluster, nodeconfig.Node{})
	require.NoError(t, err)
	var major, minor int
	_, err = fmt.Sscanf(components.PinnedVersions.Kubernetes, "%d.%d.", &major, &minor)
	require.NoError(t, err)
	other := fmt.Sprintf("v%d.%d.0", major, minor-1)
	pinned := "kubelet:v" + components.PinnedVersions.Kubernetes
	running := strings.Replace(string(current), pinned, "kubelet:"+other, 1)
	require.NotEqual(t, string(current), running, "the running kubelet runs %s", other)
	var stdout, stderr bytes.Buffer

	code := run([]string{"--release", release}, strings.NewReader(running), &stdout, &stderr)

	assert.Equal(t, exitRefused, code, "a refusal a retry of the rollout renders again")
	assert.Empty(t, stdout.String())
	assert.Contains(t, stderr.String(), other)
}

func TestRun_RefusesNamingWhatIsWrongWhenItCannotRenderTheNode(t *testing.T) {
	cluster := testutil.NewCluster(t)
	running, err := nodeconfig.Render(cluster, nodeconfig.Node{})
	require.NoError(t, err)
	cases := []struct {
		name     string
		args     []string
		stdin    string
		wantCode int
		wantText string
	}{
		{"no release", nil, string(running), exitUsage, "--release"},
		{"an argument beside the release", []string{"--release", release, "extra"}, string(running), exitUsage, "extra"},
		{"no configuration on stdin", []string{"--release", release}, "", exitFailed, "config not found"},
		{"no machine configuration on stdin", []string{"--release", release}, "kind: ConfigMap\napiVersion: v1\n", exitFailed, "v1/ConfigMap"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer

			code := run(tc.args, strings.NewReader(tc.stdin), &stdout, &stderr)

			assert.Equal(t, tc.wantCode, code)
			assert.Empty(t, stdout.String())
			assert.Contains(t, stderr.String(), tc.wantText)
		})
	}
}
