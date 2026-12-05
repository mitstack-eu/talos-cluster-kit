// The kit's Kyverno background controller is the official release's image with only its binary rebuilt from the patches.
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
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	kyvernoImageDir    = "kyverno-background-controller"
	kyvernoImageScript = "scripts/kyverno-background-controller-image.sh"
	kyvernoBuild       = kyvernoImageScript + " build "
	kitCIIdentity      = "https://github.com/mitstack-eu/talos-cluster-kit/.github/workflows/ci.yml@refs/heads/main"
)

func TestKyvernoBackgroundControllerDockerfile_BuildsTheOfficialReleaseFromItsTagWithEveryPatchAndKyvernosReleaseFlags(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(kyvernoImageDir, "Dockerfile"))
	require.NoError(t, err)
	dockerfile := string(raw)
	release := regexp.QuoteMeta(testutil.KyvernoBackgroundControllerRelease(t, filepath.Join(kyvernoImageDir, "Dockerfile")))

	for _, line := range []string{
		`FROM docker\.io/library/golang:\S+-alpine@sha256:[0-9a-f]{64} AS build`,
		`ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOTOOLCHAIN=local`,
		`COPY \*\.patch /tmp/patches/`,
		` && git fetch -q --depth 1 https://github\.com/kyverno/kyverno tag ` + release + ` \\`,
		` && git checkout -q ` + release + ` \\`,
		` && test "\$\(git rev-parse HEAD\)" = [0-9a-f]{40} \\`,
		` && git apply /tmp/patches/\*\.patch \\`,
		` && go build -trimpath -ldflags "-s -w -X github\.com/kyverno/kyverno/pkg/version\.BuildVersion=` + release + `" \\`,
		`      -o /background-controller \./cmd/background-controller`,
		`COPY --from=build /background-controller /ko-app/background-controller`,
	} {
		assert.Regexp(t, `(?m)^`+line+`$`, dockerfile)
	}
	assert.Less(t, strings.Index(dockerfile, "git apply"), strings.Index(dockerfile, "go build"), "the patches apply before the build")
}

func TestKyvernoBackgroundControllerPatches_AreNumberedInOrderAndEachNamesTheCommitItCarries(t *testing.T) {
	patches, err := filepath.Glob(filepath.Join(kyvernoImageDir, "*.patch"))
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
func TestKyvernoBackgroundControllerImageScript_TagsTheImageWithItsReleaseAndTheDirectorysCommittedContent(t *testing.T) {
	tree, err := exec.Command("git", "rev-parse", "HEAD:"+kyvernoImageDir).Output()
	require.NoError(t, err, "the directory is committed")
	tag, err := exec.Command("bash", kyvernoImageScript, "tag").Output()
	require.NoError(t, err)

	assert.Regexp(t, `^v\d+\.\d+\.\d+-`+string(tree[:12])+"\n$", string(tag), "the tag is the Kyverno release and the first 12 hex digits of the directory's tree")
}

func TestKyvernoBackgroundControllerImageScript_BuildPrintsTheBinarysBuildInformationThenScansTheImage(t *testing.T) {
	raw, err := os.ReadFile(kyvernoImageScript)
	require.NoError(t, err)
	script := string(raw)
	modules := strings.Index(script, `go version -m "$bin"`)
	scan := strings.Index(script, `bash "$kit/scripts/scan-image.sh" "$image"`)

	assert.Contains(t, script, `docker cp "$id:/ko-app/background-controller" "$bin"`, "the binary read is the one the image runs")
	assert.Contains(t, script, "kit=$(cd ci && go mod download -json github.com/mitstack-eu/block-kit | jq -r .Dir)", "the scanner is the one the ci module's block-kit release ships")
	require.GreaterOrEqual(t, modules, 0, "the build prints the Go release, commit and modules of the binary")
	assert.Less(t, modules, scan, "the build information prints even when the scan refuses the image")
}

func TestCI_KyvernoBackgroundControllerImageJobBuildsAndScansTheImageOnEveryEventAndPushesNothing(t *testing.T) {
	steps := ciJobSteps(t, "kyverno-background-controller-image")
	at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == kyvernoBuild+"kyverno-background-controller:ci" })

	require.GreaterOrEqual(t, at, 0, "the job builds and scans the image")
	assert.Empty(t, steps[at].If, "every event builds and scans the image")
	assert.Nil(t, steps[at].ContinueOnError, "a refused scan fails the job")
	for _, step := range steps {
		assert.NotRegexp(t, `docker (login|push)`, step.Run, "the job pushes nothing")
	}
}

// The gateway copies the image into a cluster's mirror with no credential, so each release proves the pull works.
func TestCI_ReleasePushesTheKyvernoBackgroundControllerImageOnlyWhileItsTagIsMissingOrUnsignedAndPullsItWithNoLogin(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/ci.yml")
	require.NoError(t, err)
	var ci struct {
		Jobs map[string]struct {
			Needs []string          `yaml:"needs"`
			Env   map[string]string `yaml:"env"`
		} `yaml:"jobs"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &ci))
	steps := ciJobSteps(t, "release")
	find := func(s string) int {
		return slices.IndexFunc(steps, func(st ciStep) bool { return strings.Contains(st.Run, s) })
	}
	probe, push, pull := find(kyvernoImageScript+" tag"), find(`docker push "$image"`), find(`docker pull "$ref"`)
	require.True(t, probe >= 0 && push >= 0 && pull >= 0, "the release job probes the tag, pushes the image and pulls it")
	identity := `--certificate-identity "$KIT_CI_IDENTITY"`

	assert.Contains(t, ci.Jobs["release"].Needs, "kyverno-background-controller-image", "a release runs only once the image's build and scan pass")
	assert.Equal(t, kitCIIdentity, ci.Jobs["release"].Env["KIT_CI_IDENTITY"], "signatures verify against the kit's own CI on main")
	assert.Equal(t, "steps.version.outputs.release == 'true'", steps[probe].If, "each kit release probes the tag")
	assert.Contains(t, steps[probe].Run, "(HTTP 404)", "only a missing package reads as a missing tag, and any other failed probe fails the release")
	assert.Contains(t, steps[probe].Run, identity, "a tag whose signature does not verify reads as missing, so a re-run signs it")
	assert.Equal(t, "steps.version.outputs.release == 'true' && steps.kyverno-image.outputs.published == 'false'", steps[push].If)
	require.Contains(t, steps[push].Run, kyvernoBuild+`"$image"`, "the release builds and scans the image it pushes")
	assert.Less(t, strings.Index(steps[push].Run, kyvernoBuild), strings.Index(steps[push].Run, "docker push"), "the scan runs before any push")
	assert.Less(t, strings.Index(steps[push].Run, "docker push"), strings.Index(steps[push].Run, `cosign sign --yes "$ref"`), "the pushed digest is signed")
	assert.Equal(t, "${{ steps.kyverno-push.outputs.ref || steps.kyverno-image.outputs.ref }}", steps[pull].Env["KYVERNO_REF"], "the pull reads the digest pushed now or found published")
	assert.Contains(t, steps[pull].Run, `for ref in "$TOOLS_REF" "$RUNNER_REF" "$KYVERNO_REF"; do`, "the image verifies and pulls beside the tools and runner images")
	assert.Contains(t, steps[pull].Run, identity)
	assert.Contains(t, steps[pull].Run, `if docker image inspect "${ref%@*}" > /dev/null 2>&1; then`, "an image this run did not push has no local copy to remove")
	assert.NotContains(t, steps[pull].Run, "docker login", "the pull runs with no login")
	for _, at := range []int{probe, push, pull} {
		assert.Nil(t, steps[at].ContinueOnError, "a failed probe, scan, push, signature or pull fails the release")
	}
}

func TestCI_ComponentsJobJudgesTheAdmissionPoliciesWithTheKyvernoCLIOfTheReleaseTheBackgroundControllerIsBuiltFrom(t *testing.T) {
	release := testutil.KyvernoBackgroundControllerRelease(t, filepath.Join(kyvernoImageDir, "Dockerfile"))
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
