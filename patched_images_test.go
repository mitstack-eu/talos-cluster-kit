// Each of the kit's patched images is an official release's image with only its binary rebuilt from the patches.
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

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const kitCIIdentity, kitCIIdentityFlag = "https://github.com/mitstack-eu/talos-cluster-kit/.github/workflows/ci.yml@refs/heads/main", `--certificate-identity "$KIT_CI_IDENTITY"`

// patchedImage is one image the kit builds from an official release's tag with its own patches.
type patchedImage struct {
	dir, script, binary, ciJob string
	// pkg is the release job's environment variable naming the image's package, and step the prefix of its step ids.
	pkg, step string
	// dockerfileLines returns the Dockerfile's lines, as patterns, for the official release the Dockerfile builds on.
	dockerfileLines func(t *testing.T, dockerfile string) []string
	// buildOrder matches the Dockerfile's commands in the order they run.
	buildOrder string
}

var patchedImages = map[string]patchedImage{
	"kyverno's background controller": {
		dir: "kyverno-background-controller", script: "scripts/kyverno-background-controller-image.sh",
		binary: "/ko-app/background-controller", ciJob: "kyverno-background-controller-image",
		pkg: "KYVERNO", step: "kyverno",
		dockerfileLines: func(t *testing.T, _ string) []string {
			release := regexp.QuoteMeta(testutil.KyvernoBackgroundControllerRelease(t, filepath.Join("kyverno-background-controller", "Dockerfile")))
			return []string{
				` && git fetch -q --depth 1 https://github\.com/kyverno/kyverno tag ` + release + ` \\`,
				` && git checkout -q ` + release + ` \\`,
				` && go build -trimpath -ldflags "-s -w -X github\.com/kyverno/kyverno/pkg/version\.BuildVersion=` + release + `" \\`,
				`      -o /background-controller \./cmd/background-controller`,
				`COPY --from=build /background-controller /ko-app/background-controller`,
			}
		},
		buildOrder: `(?s)git apply.*go build`,
	},
	"the cluster autoscaler, whose provider's tests run before the build": {
		dir: "cluster-autoscaler", script: "scripts/cluster-autoscaler-image.sh",
		binary: "/cluster-autoscaler", ciJob: "cluster-autoscaler-image",
		pkg: "AUTOSCALER", step: "autoscaler",
		dockerfileLines: func(t *testing.T, dockerfile string) []string {
			base := regexp.MustCompile(`(?m)^FROM registry\.k8s\.io/autoscaling/cluster-autoscaler:v(\d+\.\d+\.\d+)@sha256:[0-9a-f]{64}$`).FindStringSubmatch(dockerfile)
			require.NotNil(t, base, "the Dockerfile builds on the official cluster autoscaler image of a release, pinned by its digest")
			release, tag := regexp.QuoteMeta(base[1]), regexp.QuoteMeta("cluster-autoscaler-"+base[1])
			return []string{
				` && git fetch -q --depth 1 https://github\.com/kubernetes/autoscaler tag ` + tag + ` \\`,
				` && git checkout -q ` + tag + ` \\`,
				` && cd cluster-autoscaler \\`,
				` && go test \./cloudprovider/hetzner/ \\`,
				` && go build -ldflags "-s -X k8s\.io/autoscaler/cluster-autoscaler/version\.ClusterAutoscalerVersion=` + release + `" \\`,
				`      -o /cluster-autoscaler \.`,
				`COPY --from=build /cluster-autoscaler /cluster-autoscaler`,
			}
		},
		buildOrder: `(?s)git apply.*go test.*go build`,
	},
}

func forEachPatchedImage(t *testing.T, test func(t *testing.T, image patchedImage)) {
	t.Helper()
	for name, image := range patchedImages {
		t.Run(name, func(t *testing.T) { test(t, image) })
	}
}

func TestPatchedImageDockerfile_BuildsTheOfficialReleaseFromItsTagWithEveryPatchAndTheReleaseFlags(t *testing.T) {
	forEachPatchedImage(t, func(t *testing.T, image patchedImage) {
		raw, err := os.ReadFile(filepath.Join(image.dir, "Dockerfile"))
		require.NoError(t, err)
		dockerfile := string(raw)

		for _, line := range append([]string{
			`FROM docker\.io/library/golang:\S+-alpine@sha256:[0-9a-f]{64} AS build`,
			`ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOTOOLCHAIN=local`,
			`COPY \*\.patch /tmp/patches/`,
			` && test "\$\(git rev-parse HEAD\)" = [0-9a-f]{40} \\`,
			` && git apply /tmp/patches/\*\.patch \\`,
		}, image.dockerfileLines(t, dockerfile)...) {
			assert.Regexp(t, `(?m)^`+line+`$`, dockerfile)
		}
		assert.Regexp(t, image.buildOrder, dockerfile, "the patches apply before the build and anything that must pass first")
	})
}

func TestPatchedImagePatches_AreNumberedInOrderAndEachNamesTheCommitItCarries(t *testing.T) {
	forEachPatchedImage(t, func(t *testing.T, image patchedImage) {
		patches, err := filepath.Glob(filepath.Join(image.dir, "*.patch"))
		require.NoError(t, err)
		require.NotEmpty(t, patches, "the directory holds the fix's patches")

		for i, patch := range patches {
			raw, err := os.ReadFile(patch)
			require.NoError(t, err)
			name := filepath.Base(patch)

			assert.Regexp(t, `^`+fmt.Sprintf("%04d", i+1)+`-[a-z0-9-]+\.patch$`, name, "a patch is named by its place in the series, with no gap, and its subject")
			assert.Regexp(t, `^From [0-9a-f]{40}\nSubject: \S`, string(raw), "%s opens with the full SHA and subject of the commit it carries", name)
			assert.NotContains(t, string(raw), "Signed-off-by:", "%s carries no author's address, since the kit is public", name)
		}
	})
}

// A change to the Dockerfile or to any patch gives the image a new tag, so a published tag never needs pushing over.
func TestPatchedImageScript_TagsTheImageWithItsReleaseAndTheDirectorysCommittedContent(t *testing.T) {
	forEachPatchedImage(t, func(t *testing.T, image patchedImage) {
		tree, err := exec.Command("git", "rev-parse", "HEAD:"+image.dir).Output()
		require.NoError(t, err, "the directory is committed")
		tag, err := exec.Command("bash", image.script, "tag").Output()
		require.NoError(t, err)

		assert.Regexp(t, `^v\d+\.\d+\.\d+-`+string(tree[:12])+"\n$", string(tag), "the tag is the release and the first 12 hex digits of the directory's tree")
	})
}

func TestPatchedImageScript_BuildPrintsTheBinarysBuildInformationThenScansTheImage(t *testing.T) {
	forEachPatchedImage(t, func(t *testing.T, image patchedImage) {
		raw, err := os.ReadFile(image.script)
		require.NoError(t, err)
		script := string(raw)
		modules := strings.Index(script, `go version -m "$bin"`)
		scan := strings.Index(script, `bash "$kit/scripts/scan-image.sh" "$image"`)

		assert.Contains(t, script, `docker cp "$id:`+image.binary+`" "$bin"`, "the binary read is the one the image runs")
		assert.Contains(t, script, "kit=$(cd ci && go mod download -json github.com/mitstack-eu/block-kit | jq -r .Dir)", "the scanner is the one the ci module's block-kit release ships")
		require.GreaterOrEqual(t, modules, 0, "the build prints the Go release, commit and modules of the binary")
		assert.Less(t, modules, scan, "the build information prints even when the scan refuses the image")
	})
}

func TestCI_PatchedImageJobBuildsAndScansTheImageOnEveryEventAndPushesNothing(t *testing.T) {
	forEachPatchedImage(t, func(t *testing.T, image patchedImage) {
		steps := ciJobSteps(t, image.ciJob)
		at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == image.script+" build "+image.dir+":ci" })

		require.GreaterOrEqual(t, at, 0, "the job builds and scans the image")
		assert.Empty(t, steps[at].If, "every event builds and scans the image")
		assert.Nil(t, steps[at].ContinueOnError, "a refused scan fails the job")
		for _, step := range steps {
			assert.NotRegexp(t, `docker (login|push)`, step.Run, "the job pushes nothing")
		}
	})
}

// The gateway copies each image into a cluster's mirror with no credential, so each release proves the pull works.
func TestCI_ReleasePushesEachPatchedImageOnlyWhileItsTagIsMissingOrUnsignedAndPullsItWithNoLogin(t *testing.T) {
	release := ciJobs(t)["release"]
	steps := ciJobSteps(t, "release")
	find := func(s string) int {
		return slices.IndexFunc(steps, func(st ciStep) bool { return strings.Contains(st.Run, s) })
	}
	pull := find(`docker pull "$ref"`)
	require.GreaterOrEqual(t, pull, 0, "the release job pulls the images")

	assert.Equal(t, kitCIIdentity, release.Env["KIT_CI_IDENTITY"], "signatures verify against the kit's own CI on main")
	assert.Contains(t, steps[pull].Run, `for ref in "$TOOLS_REF" "$RUNNER_REF" "$KYVERNO_REF" "$AUTOSCALER_REF"; do`, "every patched image verifies and pulls beside the tools and runner images")
	assert.Contains(t, steps[pull].Run, kitCIIdentityFlag, "each pulled image's signature verifies against the kit's CI")
	assert.Contains(t, steps[pull].Run, `if docker image inspect "${ref%@*}" > /dev/null 2>&1; then`, "an image this run did not push has no local copy to remove")
	assert.NotContains(t, steps[pull].Run, "docker login", "the pull runs with no login")
	assert.Nil(t, steps[pull].ContinueOnError, "a failed signature or pull fails the release")
	forEachPatchedImage(t, func(t *testing.T, image patchedImage) {
		probe, push := find(image.script+" tag"), find(image.script+` build "$image"`)
		require.True(t, probe >= 0 && push >= 0, "the release job probes the tag and pushes the image")
		pkg := image.pkg + "_PACKAGE"

		assert.Contains(t, release.Needs, image.ciJob, "a release runs only once the image's build and scan pass")
		assert.Equal(t, "ghcr.io/mitstack-eu/talos-cluster-kit-"+image.dir, release.Env[pkg])
		assert.Equal(t, "steps.version.outputs.release == 'true'", steps[probe].If, "each kit release probes the tag")
		assert.Contains(t, steps[probe].Run, "${"+pkg+"##*/}", "the probe reads the image's own package")
		assert.Contains(t, steps[probe].Run, "(HTTP 404)", "only a missing package reads as a missing tag, and any other failed probe fails the release")
		assert.Contains(t, steps[probe].Run, kitCIIdentityFlag, "a tag whose signature does not verify reads as missing, so a re-run signs it")
		assert.Nil(t, steps[probe].ContinueOnError, "a failed probe fails the release")
		assert.Equal(t, "steps.version.outputs.release == 'true' && steps."+image.step+"-image.outputs.published == 'false'", steps[push].If)
		assert.Contains(t, steps[push].Run, `image="$`+pkg+`:$TAG"`)
		assert.Less(t, strings.Index(steps[push].Run, image.script+" build"), strings.Index(steps[push].Run, "docker push"), "the scan runs before any push")
		assert.Less(t, strings.Index(steps[push].Run, "docker push"), strings.Index(steps[push].Run, `cosign sign --yes "$ref"`), "the pushed digest is signed")
		assert.Nil(t, steps[push].ContinueOnError, "a failed scan, push or signature fails the release")
		assert.Equal(t, "${{ steps."+image.step+"-push.outputs.ref || steps."+image.step+"-image.outputs.ref }}", steps[pull].Env[image.pkg+"_REF"], "the pull reads the digest pushed now or found published")
	})
}

func TestCI_ComponentsJobJudgesTheAdmissionPoliciesWithTheKyvernoCLIOfTheReleaseTheBackgroundControllerIsBuiltFrom(t *testing.T) {
	release := testutil.KyvernoBackgroundControllerRelease(t, filepath.Join("kyverno-background-controller", "Dockerfile"))
	cli := "https://github.com/kyverno/kyverno/releases/download/" + release + "/kyverno-cli_" + release + "_linux_x86_64.tar.gz"
	checked := regexp.MustCompile(`(?m)^echo "[0-9a-f]{64}  kyverno-cli\.tar\.gz" \| sha256sum -c -$`)

	install, judge := -1, -1
	for i, step := range ciJobSteps(t, "components") {
		switch {
		case strings.Contains(step.Run, cli) && checked.MatchString(step.Run):
			install = i
		case strings.TrimSpace(step.Run) == "kyverno test components/admission/tests":
			judge = i
		}
	}

	require.NotEqual(t, -1, install, "the components job installs the Kyverno CLI %s from %s and checks its sha256", release, cli)
	require.NotEqual(t, -1, judge, "the components job runs the admission policies' tests")
	assert.Less(t, install, judge, "the admission policies' tests run with the CLI of Kyverno %s", release)
}
