// The run compiles the named kit commit with the tools image the kit's CI pushed for that commit under the run's label.
package main

import (
	"errors"
	"testing"
	"time"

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

func TestCommitRunArgs_PassesEachSwitchedOnComponentToTheRunInsideTheCommitsTree(t *testing.T) {
	base := []string{"-label", "mit7286", "-commit", "bb5dd48190a03ab21ee8e357951686313f2761e7",
		"-tools-image", testToolsImage, "-in-commit-tree"}
	for name, c := range map[string]struct {
		harbor, harborOnDisk, autoscaler, routeKeeper, everyLocation, telemetry, podSecurityRules bool
		egressPorts                                                                               []int
		want                                                                                      []string
	}{
		"the route keeper on":          {routeKeeper: true, want: append(append([]string{}, base...), "-route-keeper")},
		"telemetry on":                 {telemetry: true, want: append(append([]string{}, base...), "-telemetry")},
		"neither switched on":          {want: base},
		"Harbor on":                    {harbor: true, want: append(append([]string{}, base...), "-harbor")},
		"Harbor on its disks":          {harbor: true, harborOnDisk: true, want: append(append([]string{}, base...), "-harbor-on-disk")},
		"the autoscaler on":            {autoscaler: true, want: append(append([]string{}, base...), "-autoscaler")},
		"Harbor and the autoscaler on": {harbor: true, autoscaler: true, want: append(append([]string{}, base...), "-harbor", "-autoscaler")},
		"a worker in every location":   {everyLocation: true, want: append(append([]string{}, base...), "-every-location")},
		"the pod-security rules":       {podSecurityRules: true, want: append(append([]string{}, base...), "-pod-security-rules")},
		"two gateway egress ports":     {egressPorts: []int{80, 8080}, want: append(append([]string{}, base...), "-gateway-egress-ports", "80,8080")},
	} {
		t.Run(name, func(t *testing.T) {
			in := inputs{label: "mit7286", commit: "bb5dd48190a03ab21ee8e357951686313f2761e7", toolsImage: testToolsImage,
				harbor: c.harbor, harborOnDisk: c.harborOnDisk, autoscaler: c.autoscaler, everyLocation: c.everyLocation, gatewayEgressPorts: c.egressPorts,
				telemetry: c.telemetry, podSecurityRules: c.podSecurityRules, routeKeeper: c.routeKeeper}

			got := commitRunArgs(in)

			assert.Equal(t, c.want, got, "commitRunArgs(%+v)", in)
		})
	}
}

func TestCommitRunArgs_PassesTheCallsThroughTheClusterBesideTheUpdatesReadings(t *testing.T) {
	in := inputs{label: "mit7286", commit: "bb5dd48190a03ab21ee8e357951686313f2761e7", toolsImage: testToolsImage,
		everyLocation: true, updateReadings: true, callsThroughCluster: true}

	got := commitRunArgs(in)

	assert.ElementsMatch(t, []string{"-every-location", "-update-readings", "-calls-through-cluster"}, got[len(got)-3:], "commitRunArgs(%+v)", in)
}

func TestCommitRunArgs_PassesTheSlowPushBesideItsHarbor(t *testing.T) {
	in := inputs{label: "mit7286", commit: "bb5dd48190a03ab21ee8e357951686313f2761e7", toolsImage: testToolsImage,
		harbor: true, harborOnDisk: true, harborSlowPush: 90 * time.Second}

	got := commitRunArgs(in)

	assert.Equal(t, []string{"-in-commit-tree", "-harbor-on-disk", "-harbor-slow-push", "1m30s"}, got[len(got)-4:], "commitRunArgs(%+v)", in)
}

func TestPinToolsImage_RefusesASourceWithNoImageLine(t *testing.T) {
	_, err := pinToolsImage([]byte("package tools\n"), testToolsImage)

	assert.Error(t, err, "a tools.go with no Image line")
}

func TestPinToolsImage_RefusesAnImageWithNoDigest(t *testing.T) {
	_, err := pinToolsImage([]byte(toolsSource), "ghcr.io/scratch-owner/talos-cluster-kit-tools:mit7286.bb5dd48190a0")

	assert.Error(t, err, "an image named by its tag alone")
}

const toolsDigest = "@sha256:a2337af9d3fc2a76595681ab6f3dfef2cbaa8fab681dc751ab52f27f60199897"

func TestCheckToolsImage_TakesOnlyTheRunsTagForTheCommitInTheKitsOwnPackage(t *testing.T) {
	for _, tc := range []struct {
		name  string
		image string
		taken bool
	}{
		{"the run's tag for the commit, pinned by digest in the kit's package, is taken whichever organisation holds the repository",
			testToolsImage, true},
		{"another run's tag is refused", "ghcr.io/mitstack-eu/talos-cluster-kit-tools:mit7287.bb5dd48190a0" + toolsDigest, false},
		{"another commit's tag is refused", "ghcr.io/mitstack-eu/talos-cluster-kit-tools:mit7286.0123456789ab" + toolsDigest, false},
		{"a release's tag is refused", "ghcr.io/mitstack-eu/talos-cluster-kit-tools:v0.213.0" + toolsDigest, false},
		{"the run's tag with no digest is refused", "ghcr.io/mitstack-eu/talos-cluster-kit-tools:mit7286.bb5dd48190a0", false},
		{"a digest that is no sha256 is refused", "ghcr.io/mitstack-eu/talos-cluster-kit-tools:mit7286.bb5dd48190a0@sha256:a2337af9", false},
		{"a package of the repository's organisation, which teardown never reads, is refused",
			"ghcr.io/scratch-owner/talos-cluster-kit-tools:mit7286.bb5dd48190a0" + toolsDigest, false},
		{"another package of the kit's organisation is refused", "ghcr.io/mitstack-eu/other-tools:mit7286.bb5dd48190a0" + toolsDigest, false},
		{"another registry is refused", "docker.io/mitstack-eu/talos-cluster-kit-tools:mit7286.bb5dd48190a0" + toolsDigest, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := inputs{label: "mit7286", commit: "bb5dd48190a03ab21ee8e357951686313f2761e7", githubOwner: "scratch-owner",
				toolsImage: tc.image}

			err := in.checkToolsImage()

			if tc.taken {
				assert.NoError(t, err, "checkToolsImage(%s)", tc.image)
				return
			}
			var refused *refusal
			assert.True(t, errors.As(err, &refused), "checkToolsImage(%s) = %v; want a refusal before the run makes anything", tc.image, err)
		})
	}
}
