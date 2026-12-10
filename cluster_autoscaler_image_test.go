// The kit's cluster autoscaler is the official release's image with only its binary rebuilt from the patches.
package talosclusterkit

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	autoscalerImageDir    = "cluster-autoscaler"
	autoscalerImageScript = "scripts/cluster-autoscaler-image.sh"
	autoscalerBuild       = autoscalerImageScript + " build "
)

func TestClusterAutoscalerDockerfile_BuildsTheOfficialReleaseFromItsTagWithEveryPatchTestsTheProviderAndUsesTheReleaseFlags(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(autoscalerImageDir, "Dockerfile"))
	require.NoError(t, err)
	dockerfile := string(raw)
	release := clusterAutoscalerRelease(t, dockerfile)
	tag := regexp.QuoteMeta("cluster-autoscaler-" + release)

	for _, line := range []string{
		`FROM docker\.io/library/golang:\S+-alpine@sha256:[0-9a-f]{64} AS build`,
		`ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOTOOLCHAIN=local`,
		`COPY \*\.patch /tmp/patches/`,
		` && git fetch -q --depth 1 https://github\.com/kubernetes/autoscaler tag ` + tag + ` \\`,
		` && git checkout -q ` + tag + ` \\`,
		` && test "\$\(git rev-parse HEAD\)" = [0-9a-f]{40} \\`,
		` && git apply /tmp/patches/\*\.patch \\`,
		` && cd cluster-autoscaler \\`,
		` && go test \./cloudprovider/hetzner/ \\`,
		` && go build -ldflags "-s -X k8s\.io/autoscaler/cluster-autoscaler/version\.ClusterAutoscalerVersion=` + regexp.QuoteMeta(release) + `" \\`,
		`      -o /cluster-autoscaler \.`,
		`COPY --from=build /cluster-autoscaler /cluster-autoscaler`,
	} {
		assert.Regexp(t, `(?m)^`+line+`$`, dockerfile)
	}
	assert.Less(t, strings.Index(dockerfile, "git apply"), strings.Index(dockerfile, "go test"), "the provider's tests run on the patched source")
	assert.Less(t, strings.Index(dockerfile, "go test"), strings.Index(dockerfile, "go build"), "a failing provider test stops the build")
}

func TestClusterAutoscalerPatches_AreNumberedInOrderAndEachNamesTheCommitItCarries(t *testing.T) {
	patches, err := filepath.Glob(filepath.Join(autoscalerImageDir, "*.patch"))
	require.NoError(t, err)
	require.NotEmpty(t, patches, "the directory holds the fix's patches")
	slices.Sort(patches)

	for i, patch := range patches {
		raw, err := os.ReadFile(patch)
		require.NoError(t, err)
		name := filepath.Base(patch)

		assert.Regexp(t, `^`+fmt.Sprintf("%04d", i+1)+`-[a-z0-9-]+\.patch$`, name, "a patch is named by its place in the series, with no gap, and its subject")
		assert.Regexp(t, `^From [0-9a-f]{40}\nSubject: \S`, string(raw), "%s opens with the full SHA and subject of the commit it carries", name)
		assert.NotContains(t, string(raw), "Signed-off-by:", "%s carries no author's address, since the kit is public", name)
	}
}

// A change to the Dockerfile or to any patch gives the image a new tag, so a published tag never needs pushing over.
func TestClusterAutoscalerImageScript_TagsTheImageWithItsReleaseAndTheDirectorysCommittedContent(t *testing.T) {
	tree, err := exec.Command("git", "rev-parse", "HEAD:"+autoscalerImageDir).Output()
	require.NoError(t, err, "the directory is committed")
	tag, err := exec.Command("bash", autoscalerImageScript, "tag").Output()
	require.NoError(t, err)

	assert.Regexp(t, `^v\d+\.\d+\.\d+-`+string(tree[:12])+"\n$", string(tag), "the tag is the cluster autoscaler release and the first 12 hex digits of the directory's tree")
}

func TestClusterAutoscalerImageScript_BuildPrintsTheBinarysBuildInformationThenScansTheImage(t *testing.T) {
	raw, err := os.ReadFile(autoscalerImageScript)
	require.NoError(t, err)
	script := string(raw)
	modules := strings.Index(script, `go version -m "$bin"`)
	scan := strings.Index(script, `bash "$kit/scripts/scan-image.sh" "$image"`)

	assert.Contains(t, script, `docker cp "$id:/cluster-autoscaler" "$bin"`, "the binary read is the one the image runs")
	assert.Contains(t, script, "kit=$(cd ci && go mod download -json github.com/mitstack-eu/block-kit | jq -r .Dir)", "the scanner is the one the ci module's block-kit release ships")
	require.GreaterOrEqual(t, modules, 0, "the build prints the Go release, commit and modules of the binary")
	assert.Less(t, modules, scan, "the build information prints even when the scan refuses the image")
}

func TestCI_ClusterAutoscalerImageJobBuildsAndScansTheImageOnEveryEventAndPushesNothing(t *testing.T) {
	steps := ciJobSteps(t, "cluster-autoscaler-image")
	at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == autoscalerBuild+"cluster-autoscaler:ci" })

	require.GreaterOrEqual(t, at, 0, "the job builds and scans the image")
	assert.Empty(t, steps[at].If, "every event builds and scans the image")
	assert.Nil(t, steps[at].ContinueOnError, "a refused scan fails the job")
	for _, step := range steps {
		assert.NotRegexp(t, `docker (login|push)`, step.Run, "the job pushes nothing")
	}
}

// The gateway copies the image into a cluster's mirror with no credential, so each release proves the pull works.
func TestCI_ReleasePushesTheClusterAutoscalerImageOnlyWhileItsTagIsMissingOrUnsignedAndPullsItWithNoLogin(t *testing.T) {
	release := ciJobs(t)["release"]
	steps := ciJobSteps(t, "release")
	find := func(s string) int {
		return slices.IndexFunc(steps, func(st ciStep) bool { return strings.Contains(st.Run, s) })
	}
	probe, push, pull := find(autoscalerImageScript+" tag"), find(autoscalerBuild+`"$image"`), find(`docker pull "$ref"`)
	require.True(t, probe >= 0 && push >= 0 && pull >= 0, "the release job probes the tag, pushes the image and pulls it")
	identity := `--certificate-identity "$KIT_CI_IDENTITY"`

	assert.Contains(t, release.Needs, "cluster-autoscaler-image", "a release runs only once the image's build and scan pass")
	assert.Equal(t, "ghcr.io/mitstack-eu/talos-cluster-kit-cluster-autoscaler", release.Env["AUTOSCALER_PACKAGE"])
	assert.Equal(t, "steps.version.outputs.release == 'true'", steps[probe].If, "each kit release probes the tag")
	assert.Contains(t, steps[probe].Run, "${AUTOSCALER_PACKAGE##*/}", "the probe reads the cluster autoscaler's package")
	assert.Contains(t, steps[probe].Run, "(HTTP 404)", "only a missing package reads as a missing tag, and any other failed probe fails the release")
	assert.Contains(t, steps[probe].Run, identity, "a tag whose signature does not verify reads as missing, so a re-run signs it")
	assert.Equal(t, "steps.version.outputs.release == 'true' && steps.autoscaler-image.outputs.published == 'false'", steps[push].If)
	assert.Contains(t, steps[push].Run, `image="$AUTOSCALER_PACKAGE:$TAG"`)
	assert.Less(t, strings.Index(steps[push].Run, autoscalerBuild), strings.Index(steps[push].Run, "docker push"), "the scan runs before any push")
	assert.Less(t, strings.Index(steps[push].Run, "docker push"), strings.Index(steps[push].Run, `cosign sign --yes "$ref"`), "the pushed digest is signed")
	assert.Equal(t, "${{ steps.autoscaler-push.outputs.ref || steps.autoscaler-image.outputs.ref }}", steps[pull].Env["AUTOSCALER_REF"], "the pull reads the digest pushed now or found published")
	assert.Contains(t, steps[pull].Run, `for ref in "$TOOLS_REF" "$RUNNER_REF" "$KYVERNO_REF" "$AUTOSCALER_REF"; do`, "the image verifies and pulls beside the kit's other images")
	assert.Contains(t, steps[pull].Run, identity)
	assert.NotContains(t, steps[pull].Run, "docker login", "the pull runs with no login")
	for _, at := range []int{probe, push, pull} {
		assert.Nil(t, steps[at].ContinueOnError, "a failed probe, scan, push, signature or pull fails the release")
	}
}

// clusterAutoscalerRelease returns the release whose official image the Dockerfile builds on, as 1.37.0.
func clusterAutoscalerRelease(t *testing.T, dockerfile string) string {
	t.Helper()
	base := regexp.MustCompile(`(?m)^FROM registry\.k8s\.io/autoscaling/cluster-autoscaler:v(\d+\.\d+\.\d+)@sha256:[0-9a-f]{64}$`).FindStringSubmatch(dockerfile)
	require.NotNil(t, base, "the Dockerfile builds on the official cluster autoscaler image of a release, pinned by its digest")
	return base[1]
}
