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

const patchedImageScript = "scripts/patched-image.sh"

// patchedImage is one image the kit builds from an official release's tag with its own patches.
type patchedImage struct {
	dir, ciJob, official string
	// pkg prefixes the release job's environment variables naming the image's package and ref, and step its output.
	pkg, step string
	// dockerfileLines returns the Dockerfile's lines, as patterns, for the official release the Dockerfile builds on.
	dockerfileLines func(release string) []string
	// buildOrder matches the Dockerfile's commands in the order they run.
	buildOrder string
}

var patchedImages = map[string]patchedImage{
	"kyverno's background controller": {
		dir: "kyverno-background-controller", ciJob: "kyverno-background-controller-image", pkg: "KYVERNO", step: "kyverno",
		official: "ghcr.io/kyverno/background-controller",
		dockerfileLines: func(release string) []string {
			release = regexp.QuoteMeta(release)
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
		dir: "cluster-autoscaler", ciJob: "cluster-autoscaler-image", pkg: "AUTOSCALER", step: "autoscaler",
		official: "registry.k8s.io/autoscaling/cluster-autoscaler",
		dockerfileLines: func(release string) []string {
			release = strings.TrimPrefix(release, "v")
			tag := regexp.QuoteMeta("cluster-autoscaler-" + release)
			release = regexp.QuoteMeta(release)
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
		}, image.dockerfileLines(testutil.OfficialRelease(t, filepath.Join(image.dir, "Dockerfile"), image.official))...) {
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
		tag, err := exec.Command("bash", patchedImageScript, "tag", image.dir).Output()
		require.NoError(t, err)

		assert.Regexp(t, `^v\d+\.\d+\.\d+-`+string(tree[:12])+"\n$", string(tag), "the tag is the release and the first 12 hex digits of the directory's tree")
	})
}

func TestPatchedImageScript_BuildPrintsTheBinarysBuildInformationThenScansTheImage(t *testing.T) {
	raw, err := os.ReadFile(patchedImageScript)
	require.NoError(t, err)
	script := string(raw)

	assert.Contains(t, script, `docker image inspect --format '{{if .Config.Entrypoint}}{{index .Config.Entrypoint 0}}{{else}}{{index .Config.Cmd 0}}{{end}}' "$image"`, "the binary read is the program the image runs")
	assert.Contains(t, script, "kit=$(cd ci && go mod download -json github.com/mitstack-eu/block-kit | jq -r .Dir)", "the scanner is the one the ci module's block-kit release ships")
	assert.Regexp(t, `(?s)docker cp "\$id:\$binary" "\$bin".*go version -m "\$bin".*bash "\$kit/scripts/scan-image\.sh" "\$image"`, script, "the build information prints even when the scan refuses the image")
}

func TestPatchedImageScript_BuildTakesEachBaseImageOfAnotherRegistryFromItsCopy(t *testing.T) {
	forEachPatchedImage(t, func(t *testing.T, image patchedImage) {
		raw, err := os.ReadFile(filepath.Join(image.dir, "Dockerfile"))
		require.NoError(t, err)
		bases := regexp.MustCompile(`(?m)^FROM (\S+)`).FindAllStringSubmatch(string(raw), -1)
		require.NotEmpty(t, bases)
		stopAfterBuild := `case "$1 $2" in "image inspect") exit 1 ;; esac`
		copyOf := `for ref; do :; done; case $ref in ghcr.io/*) echo "$ref $ref" ;; *) echo "$ref ghcr.io/example/copy-of-$ref" ;; esac`
		tools := testutil.NewTools(t, map[string]string{"docker": stopAfterBuild, "go": copyOf})

		_, _ = testutil.RunBash(t, "exec bash "+patchedImageScript+` "$@"`, tools.Env(), "build", image.dir, image.dir+":ci")

		calls := tools.Calls(t)
		at := slices.IndexFunc(calls, func(c string) bool { return strings.HasPrefix(c, "docker build ") })
		require.GreaterOrEqual(t, at, 0, "the script builds the image: %v", calls)
		for _, base := range bases {
			context := "--build-context " + base[1] + "=docker-image://ghcr.io/example/copy-of-" + base[1] + " "
			assert.Equal(t, !strings.HasPrefix(base[1], "ghcr.io/"), strings.Contains(calls[at], context), "the build of %s: %s", base[1], calls[at])
		}
	})
}

func TestCI_PatchedImageJobBuildsAndScansTheImageOnEveryEventAndPushesNothing(t *testing.T) {
	forEachPatchedImage(t, func(t *testing.T, image patchedImage) {
		steps := ciJobSteps(t, image.ciJob)
		at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == patchedImageScript+" build "+image.dir+" "+image.dir+":ci" })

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
	pull, publish := find(`docker pull "$ref"`), find("publish() {")
	require.True(t, pull >= 0 && publish >= 0, "one release step publishes every patched image, and a later one pulls the images")

	assert.Equal(t, kitCIIdentity, release.Env["KIT_CI_IDENTITY"], "signatures verify against the kit's own CI on main")
	assert.Contains(t, steps[pull].Run, `for ref in "$TOOLS_REF" "$RUNNER_REF" "$KYVERNO_REF" "$AUTOSCALER_REF"; do`, "every patched image verifies and pulls beside the tools and runner images")
	assert.Contains(t, steps[pull].Run, kitCIIdentityFlag, "each pulled image's signature verifies against the kit's CI")
	assert.Contains(t, steps[pull].Run, `if docker image inspect "${ref%@*}" > /dev/null 2>&1; then`, "an image this run did not push has no local copy to remove")
	assert.NotContains(t, steps[pull].Run, "docker login", "the pull runs with no login")
	assert.Nil(t, steps[pull].ContinueOnError, "a failed signature or pull fails the release")

	run := steps[publish].Run
	assert.Equal(t, "patched-images", steps[publish].ID)
	assert.Less(t, publish, pull, "the pull reads what the publish step found or pushed")
	assert.Equal(t, "steps.version.outputs.release == 'true'", steps[publish].If, "each kit release probes every tag")
	assert.Contains(t, run, `"orgs/mitstack-eu/packages/container/${package##*/}/versions"`, "the probe reads the image's own package")
	assert.Contains(t, run, "(HTTP 404)", "only a missing package reads as a missing tag, and any other failed probe fails the release")
	assert.Contains(t, run, kitCIIdentityFlag, "a tag whose signature does not verify reads as missing, so a re-run signs it")
	missing := regexp.MustCompile(`(?m)^ *if \[ -n "\$digest" \]; then\n *echo "already published: \$ref"\n *else\n((?:.*\n)*?) *fi\n`).FindStringSubmatch(run)
	require.NotNil(t, missing, "a tag found published and signed is only reported")
	assert.Equal(t, 1, strings.Count(run, "docker push"), "only a missing or unsigned tag is pushed")
	assert.Regexp(t, `(?s)`+regexp.QuoteMeta(patchedImageScript+` build "$dir" "$package:$tag"`)+`.*docker push "\$package:\$tag".*cosign sign --yes "\$ref"`, missing[1], "a missing or unsigned tag is scanned before its push, and the pushed digest is signed")
	assert.Nil(t, steps[publish].ContinueOnError, "a failed probe, scan, push or signature fails the release")
	forEachPatchedImage(t, func(t *testing.T, image patchedImage) {
		assert.Contains(t, release.Needs, image.ciJob, "a release runs only once the image's build and scan pass")
		assert.Equal(t, "ghcr.io/mitstack-eu/talos-cluster-kit-"+image.dir, release.Env[image.pkg+"_PACKAGE"])
		assert.Contains(t, run, "\n"+`publish `+image.step+`-ref "$`+image.pkg+`_PACKAGE" `+image.dir+"\n", "the release publishes the image from its own package and directory")
		assert.Equal(t, "${{ steps.patched-images.outputs."+image.step+"-ref }}", steps[pull].Env[image.pkg+"_REF"], "the pull reads the digest pushed now or found published")
	})
}

func TestCI_ComponentsJobJudgesTheAdmissionPoliciesWithTheKyvernoCLIOfTheReleaseTheBackgroundControllerIsBuiltFrom(t *testing.T) {
	release := testutil.OfficialRelease(t, filepath.Join("kyverno-background-controller", "Dockerfile"), "ghcr.io/kyverno/background-controller")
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
