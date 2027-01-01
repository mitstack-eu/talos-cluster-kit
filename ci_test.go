package talosclusterkit

import (
	"encoding/json"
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
	pollingCheckRun  = `go tool checkpolls -base "$BASE_SHA"`
	pollingCheckTool = "github.com/mitstack-eu/block-kit/cmd/checkpolls"
	pullRequestBase  = "${{ github.event.pull_request.base.sha }}"
)

type ciStep struct {
	ID               string            `yaml:"id"`
	Uses             string            `yaml:"uses"`
	With             map[string]any    `yaml:"with"`
	If               string            `yaml:"if"`
	Run              string            `yaml:"run"`
	Env              map[string]string `yaml:"env"`
	WorkingDirectory string            `yaml:"working-directory"`
	ContinueOnError  any               `yaml:"continue-on-error"`
}

func TestCI_TestJobFailsAPullRequestThatAddsAFixedSleepOrAPollingIntervalAgainstItsBaseCommit(t *testing.T) {
	steps := ciJobSteps(t, "test")

	at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == pollingCheckRun })

	require.GreaterOrEqual(t, at, 0, "the test job runs `%s`, so a pull request adding a fixed sleep or a polling interval fails", pollingCheckRun)
	check := steps[at]
	assert.Equal(t, "github.event_name == 'pull_request'", check.If, "the polling check runs on a pull request alone")
	assert.Equal(t, pullRequestBase, check.Env["BASE_SHA"], "the polling check compares the tree with the pull request's base commit")
	assert.Equal(t, "ci", check.WorkingDirectory, "the polling check runs from the ci module, whose go.mod names its block-kit")
	assert.Nil(t, check.ContinueOnError, "a failed polling check fails the job")
	assert.EqualValues(t, 0, steps[0].With["fetch-depth"], "the test job checks out the full history, so the base commit is present")
}

// GitHub's hosted runners are free for a public repository, so every job of the kit's own CI runs on one.
func TestCI_EveryJobRunsOnGitHubsHostedUbuntuRunner(t *testing.T) {
	for name, job := range ciJobs(t) {
		if job.Uses != "" {
			assert.Nil(t, job.With["runs-on"], "the %s job leaves the template on its default hosted runner", name)
			continue
		}
		assert.Equal(t, "ubuntu-latest", job.RunsOn, "the %s job runs on GitHub's hosted ubuntu-latest", name)
	}
}

// The ci module's go.mod alone names the check's block-kit release, so no workflow names it and a block requiring this kit inherits none of it.
func TestCI_ThePollingCheckRunsAtTheReleaseTheCIModuleRequires(t *testing.T) {
	ciMod, err := os.ReadFile("ci/go.mod")
	require.NoError(t, err, "the ci module holds the polling check")
	rootMod, err := os.ReadFile("go.mod")
	require.NoError(t, err)
	workflows, err := filepath.Glob(".github/workflows/*.y*ml")
	require.NoError(t, err)
	require.NotEmpty(t, workflows)

	toolLine := regexp.MustCompile(`(?m)^\s*(?:tool\s+)?` + regexp.QuoteMeta(pollingCheckTool) + `\s*$`)

	assert.Regexp(t, toolLine, string(ciMod), "ci/go.mod declares checkpolls as a tool")
	assert.NotRegexp(t, toolLine, string(rootMod), "the kit's own go.mod carries no checkpolls tool, so a block requiring the kit inherits no block-kit from it")
	for _, path := range workflows {
		body, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.NotContains(t, string(body), pollingCheckTool+"@", "%s names no version of checkpolls, which ci/go.mod alone holds", path)
	}
}

// The polling check and the Go template come from one block-kit release, so a pin bump cannot move one and leave the other.
func TestCI_TheCIModuleRequiresTheBlockKitReleaseTheGoTemplateRunsAt(t *testing.T) {
	ciMod, err := os.ReadFile("ci/go.mod")
	require.NoError(t, err)

	assert.Regexp(t, `(?m)^\s*(?:require\s+)?github\.com/mitstack-eu/block-kit `+regexp.QuoteMeta(goTemplateRelease)+`(?:\s+//.*)?$`, string(ciMod),
		"ci/go.mod requires block-kit %s, the release the go job's template runs at", goTemplateRelease)
}

func TestCI_ComponentsJobJudgesTheSignaturePolicyReachingOnlyTheHostsItsEgressLimitAdmitsAndAgainWithoutSigstore(t *testing.T) {
	const (
		tests  = "components/admission/tests/mitstack-verify-image-signatures"
		proxy  = "HTTPS_PROXY=http://127.0.0.1:9"
		hosts  = "sed -n 's/^ *- matchName: //p' " + tests + "/egress.yaml"
		system = "kyverno apply " + tests + "/policy.yaml --resource " + tests + "/system.yaml"
	)
	var admitted, unreachable, systemPods int
	for _, step := range ciJobSteps(t, "components") {
		behindTheProxy := strings.Contains(step.Run, proxy) && strings.Contains(step.Run, hosts) && strings.Contains(step.Run, `NO_PROXY="$hosts"`)
		switch {
		case behindTheProxy && strings.Contains(step.Run, "grep -v sigstore") && strings.Contains(step.Run, "kyverno test "+tests+" -f sigstore-unreachable.yaml"):
			unreachable++
		case behindTheProxy && strings.HasSuffix(strings.TrimSpace(step.Run), "kyverno test "+tests):
			admitted++
		case strings.Contains(step.Run, system) && strings.Contains(step.Run, "pass: 0, fail: 0, warn: 0, error: 0, skip: 0"):
			systemPods++
		}
	}

	assert.Equal(t, 1, admitted, "steps that run the signature policy's test behind a proxy no host answers, with only the egress limit's hosts exempt")
	assert.Equal(t, 1, unreachable, "steps that run it again with Sigstore's host no longer exempt, against sigstore-unreachable.yaml")
	assert.Equal(t, 1, systemPods, "steps that apply the policy to the pods in mitstack-node and kube-system and want no result")
}

const (
	goTemplate        = "mitstack-eu/block-kit/.github/workflows/ci-go.yml"
	goTemplateRelease = "v0.139.1"
	templateIdentity  = "https://github.com/" + goTemplate + "@refs/tags/" + goTemplateRelease
)

type templateImage struct {
	Name       string `json:"name"`
	Dockerfile string `json:"dockerfile"`
	Context    string `json:"context"`
}

// The template builds, vets, lints and tests every module, runs every scan, and builds, gates, pushes and signs the
// kit's own images, so the kit's workflow keeps no step of its own that does any of that.
func TestCI_BuildsTestsScansAndPushesTheKitsGoAndImagesThroughTheGoTemplateAtItsReleaseTag(t *testing.T) {
	job := ciJobs(t)["go"]
	raw, err := os.ReadFile(".github/workflows/ci.yml")
	require.NoError(t, err)

	require.Equal(t, goTemplate+"@"+goTemplateRelease, job.Uses, "the go job calls the Go template by its release tag")
	var images []templateImage
	require.NoError(t, json.Unmarshal([]byte(job.With["images"].(string)), &images), "the images input is a JSON list")
	assert.ElementsMatch(t, []templateImage{
		{Name: "talos-cluster-kit-tools", Dockerfile: "tools/Dockerfile", Context: "."},
		{Name: "talos-cluster-kit-runner", Dockerfile: "runner/Dockerfile", Context: "runner"},
	}, images, "the template builds both of the kit's own images under their package names")
	assert.Equal(t, "ghcr.io/mitstack-eu", job.With["registry"])
	assert.Equal(t, "github-packages", job.With["login"])
	assert.Equal(t, "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}", job.With["push"], "only a push to main pushes the images")
	assert.Equal(t, imageCheck, job.With["extra-check"], "the image gate runs the kit's own checks of each image before any push")
	assert.Equal(t, true, job.With["race"], "the suites run under the race detector")
	assert.Contains(t, job.With["setup"], `echo "GOFLAGS=-timeout=60m" >> "$GITHUB_ENV"`,
		"the control plane's and the robot cluster's race runs take longer than go test's default ten minutes")
	assert.EqualValues(t, 32, job.With["test-shards"], "the robot cluster's slowest share takes 45 minutes on twenty-four runners")
	assert.Equal(t, map[string]string{"contents": "read", "packages": "write", "id-token": "write"}, job.Permissions,
		"the template pushes with the run's token and signs keyless")
	assert.NotRegexp(t, `go vet|golangci-lint|govulncheck`, string(raw), "the template alone vets, lints and scans the Go")
	for name, other := range ciJobs(t) {
		for _, step := range other.Steps {
			for _, line := range strings.Split(step.Run, "\n") {
				if strings.Contains(line, "go test") && name != "release" {
					assert.Contains(t, line, "-tags", "the %s job runs only a suite the template's untagged run leaves out: %s", name, line)
				}
			}
		}
	}
	for _, step := range ciJobSteps(t, "release") {
		assert.NotContains(t, step.Run, "tools/Dockerfile", "the release builds no tools image of its own")
		assert.NotContains(t, step.Run, "docker buildx build --push", "the release pushes no image the template built")
		assert.NotContains(t, step.Run, "cosign sign --yes \"$TOOLS", "the template signs the tools image right after its push")
	}
}

// A finding in another project's software stops a change only when the change makes it worse, so the template judges
// the images and every chart the kit renders from another project against the base commit, and the kit's own files
// stay strict.
func TestCI_JudgesTheImagesAndEveryRenderedChartAgainstTheBaseCommit(t *testing.T) {
	job := ciJobs(t)["go"]
	assert.Equal(t, true, job.With["judge-images-against-base"], "the template judges each image against the same image built from the base commit")
	list, ok := job.With["third-party-files"].(string)
	require.True(t, ok, "the go job names the settings files the kit takes from other projects")

	out, err := exec.Command("bash", "-o", "pipefail", "-c", list).Output()
	require.NoError(t, err, "the listing command runs in a copy of the repository's files, with no git")

	// A chart render either comes from the kit's own render script or is copied whole from another repository's.
	header := regexp.MustCompile(`^# (Generated by scripts/render-components\.sh from (the |\S+ v[0-9]\S*'s )|Copied from \S+ \S+, its .* chart render)`)
	var rendered []string
	require.NoError(t, filepath.WalkDir("components", func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err == nil && header.Match(data) {
			rendered = append(rendered, path)
		}
		return err
	}))
	require.Contains(t, rendered, "components/cilium/policy-crd.yaml", "a CRD rendered from another project's source is that project's")
	assert.ElementsMatch(t, rendered, strings.Fields(string(out)), "the command lists every rendered chart and no file the kit writes itself")
}

const renderedSettingsJob = "rendered-settings"

// renderedSettingsStep is the place of the rendered settings job's step whose script holds command.
func renderedSettingsStep(t *testing.T, command string) (int, ciStep) {
	t.Helper()
	steps := ciJobSteps(t, renderedSettingsJob)
	at := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, command) })
	require.GreaterOrEqual(t, at, 0, "the %s job runs %s", renderedSettingsJob, command)
	return at, steps[at]
}

// The template's settings scan reads no Go template, so a scan of what the templates render joins its report.
func TestCI_ScansTheSettingsTheTemplatesRenderAndHandsItsFindingsToTheTemplatesReport(t *testing.T) {
	render, rendering := renderedSettingsStep(t, `go run ./cmd/rendered-manifests "$RUNNER_TEMP/rendered"`)
	scan, scanning := renderedSettingsStep(t, `bash "$kit/scripts/scan-source.sh" trivy-config "$RUNNER_TEMP/rendered" "$RUNNER_TEMP/findings"`)
	steps := ciJobSteps(t, renderedSettingsJob)
	upload := slices.IndexFunc(steps, func(s ciStep) bool { return strings.HasPrefix(s.Uses, "actions/upload-artifact@") })
	report := ciJobs(t)["go"]

	assert.Less(t, render, scan, "the scan reads what the program wrote")
	assert.Contains(t, scanning.Run, "kit=$(cd ci && go mod download -json github.com/mitstack-eu/block-kit | jq -r .Dir)", "the scan is the pinned block-kit release's own")
	assert.Contains(t, rendering.Run, "security/exceptions.yaml", "an exception holds for a rendered file as for one in the tree")
	assert.Contains(t, scanning.Run, `yq '.jobs.go.with["third-party-files"]' .github/workflows/ci.yml`,
		"a chart's own finding stops neither scan, by the one list of charts the template's scan reads")
	require.Greater(t, upload, scan, "the job uploads what the scan found")
	assert.Equal(t, "always()", steps[upload].If, "a finding that stops the scan reaches the report")
	assert.Equal(t, "findings-rendered-settings", steps[upload].With["name"], "the template's report reads every artifact named findings-")
	assert.Equal(t, "${{ runner.temp }}/findings/trivy-config.findings.json", steps[upload].With["path"])
	assert.Equal(t, "error", steps[upload].With["if-no-files-found"], "a scan that judged nothing is no clean one")
	assert.Contains(t, report.Needs, renderedSettingsJob, "the findings are there before the template writes its report")
	assert.Equal(t, "${{ !cancelled() }}", report.If, "a refused setting leaves every other gate running")
}

// The scanner passes over a file it cannot parse without a word, which would read as a file with no finding.
func TestCI_FailsWhenTheSettingsScanReadNoneOfARenderedFile(t *testing.T) {
	_, check := renderedSettingsStep(t, ".Results[]?.Target")
	for _, tc := range []struct {
		name, report string
		fails        bool
	}{
		{"every file read", `{"Results": [{"Target": "a/a.yaml"}, {"Target": "b.yaml"}, {"Target": "b.yaml"}]}`, false},
		{"one file unread", `{"Results": [{"Target": "a/a.yaml"}]}`, true},
		{"nothing read", `{}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			work := t.TempDir()
			for name, content := range map[string]string{"rendered/a/a.yaml": "a: 1\n", "rendered/b.yaml": "b: 1\n",
				"rendered/security/exceptions.yaml": "exceptions: []\n", "findings/trivy-config.json": tc.report} {
				path := filepath.Join(work, name)
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
				require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
			}
			run := exec.Command("bash", "-c", check.Run)
			run.Env = append(os.Environ(), "RUNNER_TEMP="+work)

			out, err := run.CombinedOutput()

			if !tc.fails {
				require.NoError(t, err, string(out))
				return
			}
			require.Error(t, err)
			assert.Contains(t, string(out), "b.yaml", "it names the file")
			assert.NotContains(t, string(out), "exceptions.yaml", "the exceptions are no manifest")
		})
	}
}

// One job gathers every gate but the key gate, so a branch protection requires it and the key gate.
func TestCI_SecurityJobFailsUnlessEveryJobItNeedsSucceeded(t *testing.T) {
	jobs := ciJobs(t)
	security := jobs["security"]

	var gates []string
	for name := range jobs {
		if !slices.Contains([]string{"security", "release", "record-delivery", "pr-key-gate", scratchToolsJob}, name) {
			gates = append(gates, name)
		}
	}
	assert.ElementsMatch(t, gates, security.Needs, "the security job needs every job a pull request runs but the key gate")
	assert.Equal(t, "always()", security.If, "it reports even when a job it needs failed or was skipped")
	require.Len(t, security.Steps, 1)
	assert.Equal(t, "${{ toJSON(needs) }}", security.Steps[0].Env["NEEDS"], "it reads the results of the jobs it needs")
	for needs, passes := range map[string]bool{
		`{"go": {"result": "success"}, "copy-images": {"result": "success"}}`:   true,
		`{"go": {"result": "success"}, "copy-images": {"result": "skipped"}}`:   true, // no pull request copies
		`{"go": {"result": "success"}, "copy-images": {"result": "failure"}}`:   false,
		`{"go": {"result": "success"}, "copy-images": {"result": "cancelled"}}`: false,
		`{"go": {"result": "skipped"}, "copy-images": {"result": "success"}}`:   false,
		`{"go": {"result": "failure"}, "copy-images": {"result": "success"}}`:   false,
	} {
		out, err := testutil.RunBash(t, security.Steps[0].Run, append(os.Environ(), "NEEDS="+needs))

		assert.Equal(t, passes, err == nil, "%s printed:\n%s", needs, out)
	}
}

// A release publishes only what every gate passed, so it waits on the gathering job.
func TestCI_ReleaseNeedsEveryGateAndPinsTheDigestsTheTemplatePushedAndSigned(t *testing.T) {
	release := ciJobs(t)["release"]
	steps := ciJobSteps(t, "release")

	assert.Contains(t, release.Needs, "security", "the release waits on every gate")
	assert.Contains(t, release.Needs, "go", "the release reads the digests the template reports")
	read := slices.IndexFunc(steps, func(s ciStep) bool { return s.Env["DIGESTS"] == "${{ needs.go.outputs.digests }}" })
	require.GreaterOrEqual(t, read, 0, "the release reads the digests the template pushed")
	assert.Equal(t, "template-images", steps[read].ID)
	assert.Contains(t, steps[read].Run, `jq -er '."talos-cluster-kit-tools"'`, "it reads the tools image's digest by its name")
	assert.Contains(t, steps[read].Run, `jq -er '."talos-cluster-kit-runner"'`, "it reads the runner image's digest by its name")
	assert.Contains(t, steps[read].Run, `:$GITHUB_SHA@`, "each reference names the commit tag the template pushed beside its digest")
	pin := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, `git tag "$TAG"`) })
	require.GreaterOrEqual(t, pin, 0)
	assert.Equal(t, "${{ steps.template-images.outputs.tools-ref }}", steps[pin].Env["REF"], "the release pins the tools image the template pushed")
	assert.Equal(t, "${{ steps.template-images.outputs.runner-ref }}", steps[pin].Env["RUNNER_REF"], "the release pins the runner image the template pushed")
	verify := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, `--certificate-identity "$TEMPLATE_IDENTITY"`) })
	require.GreaterOrEqual(t, verify, 0, "the release verifies the template's signature of each image before it pins")
	assert.Less(t, read, verify, "it verifies the images it read")
	assert.Less(t, verify, pin, "it verifies before it pins")
	assert.Equal(t, templateIdentity, steps[verify].Env["TEMPLATE_IDENTITY"], "the template's push signs under the template's own workflow")
	assert.Equal(t, "${{ steps.template-images.outputs.tools-ref }}", steps[verify].Env["TOOLS_REF"])
	assert.Equal(t, "${{ steps.template-images.outputs.runner-ref }}", steps[verify].Env["RUNNER_REF"])
	assert.Contains(t, steps[verify].Run, `--certificate-identity "$TEMPLATE_IDENTITY" --certificate-github-workflow-repository "$GITHUB_REPOSITORY" --certificate-github-workflow-ref "$GITHUB_REF"`,
		"the template is public, so only a signature it made in a run of this repository on this branch passes")
}

// A cosign older than the template's finds no signature on the images the template signs.
func TestCI_ReleaseVerifiesAndSignsWithTheCosignTheTemplatesReleasePins(t *testing.T) {
	steps := ciJobSteps(t, "release")

	install := slices.IndexFunc(steps, func(s ciStep) bool {
		return strings.Contains(s.Run, `pinned_tool_from "$kit/security/tools.pin" cosign`)
	})
	use := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, "cosign verify") })
	require.GreaterOrEqual(t, install, 0, "the release installs the cosign block-kit pins")
	assert.Contains(t, steps[install].Run, "kit=$(cd ci && go mod download -json github.com/mitstack-eu/block-kit | jq -r .Dir)", "the pin is read from the block-kit release the ci module names")
	assert.Contains(t, steps[install].Run, `>> "$GITHUB_PATH"`, "the later steps find it by its name")
	assert.Less(t, install, use, "it is installed before the first signature is read")
	for _, step := range steps {
		assert.NotContains(t, step.Run, "sigstore/cosign/releases", "no step fetches a cosign of its own")
	}
}

// Every image from another project that a cluster pulls is scanned by digest against the images the base commit installed
// in its place, and a refused one stops the release.
func TestCI_ScansEachImageTheKitInstallsAgainstItsPredecessorsWithTheScanScriptAlone(t *testing.T) {
	steps := ciJobSteps(t, "installed-images")

	list := slices.IndexFunc(steps, func(s ciStep) bool {
		return strings.Contains(s.Run, `go run ./cmd/installed-images) > "$RUNNER_TEMP/base-images"`)
	})
	scan := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, "scan-image.sh") })
	require.GreaterOrEqual(t, list, 0, "the job lists the images the base commit installed, with the base commit's own program")
	require.Greater(t, scan, list, "the job runs block-kit's scan-image.sh once the base list is written")
	assert.EqualValues(t, 0, steps[0].With["fetch-depth"], "the job checks out the full history, so the base commit is present")
	assert.Equal(t, "${{ github.event_name == 'pull_request' && github.event.pull_request.base.sha || github.event.before || 'origin/main' }}", steps[list].Env["BASE"],
		"a manual run names no commit of its own, so it is judged against main")
	run := steps[scan].Run
	assert.Contains(t, run, `go run ./cmd/installed-images -base "$RUNNER_TEMP/base-images"`, "it scans the list the kit's own program prints")
	assert.Regexp(t, `scripts/scan-image\.sh "\$\{scanned\[@\]\}" < /dev/null(\s|$)`, run, "it hands the scan the image followed by its predecessors, and no read of the loop's list")
	assert.Contains(t, run, `[ -n "$images" ] ||`, "an empty list fails the job by name rather than scanning nothing")
	assert.NotContains(t, run, "docker pull", "it pulls each image by its digest from GitHub, through scripts/image-copies.sh alone")
}

const copyImagesJob = "copy-images"

// No pull request run copies an image, so a new pin gets its copy on main or by a dispatch on the branch that brings it.
func TestCI_CopiesThePinnedImagesOnMainAndOnADispatchThatAsksBeforeTheirCopiesAreCheckedAndScanned(t *testing.T) {
	ci, jobs := ciWorkflowFile(t), ciJobs(t)
	job := jobs[copyImagesJob]

	assert.Equal(t, "boolean", ci.On.WorkflowDispatch.Inputs["copy_images"].Type, "a dispatch says so when it wants the copies made")
	assert.Equal(t, "github.event_name == 'push' || github.event_name == 'workflow_dispatch' && inputs.copy_images", job.If)
	assert.Equal(t, map[string]string{"contents": "read", "packages": "write"}, job.Permissions)
	assert.Nil(t, job.Concurrency, "no run waits for or cancels another's copies, which are the same bytes")
	at := slices.IndexFunc(job.Steps, func(s ciStep) bool { return s.Run == "scripts/image-copies.sh copy" })
	require.GreaterOrEqual(t, at, 0, "the job copies the images with the kit's own script")
	assert.Equal(t, "${{ github.token }}", job.Steps[at].Env["REGISTRY_TOKEN"])
	assert.Contains(t, jobs["installed-images"].Needs, copyImagesJob, "the scan reads what the copy just made")
	assert.Equal(t, "${{ !cancelled() }}", jobs["installed-images"].If, "a pull request skips the copy and still scans")
}

func TestCI_RefusesAPinWithNoCopyOnEveryEventAndLetsAReleaseOffForNone(t *testing.T) {
	steps := ciJobSteps(t, "installed-images")

	at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == `scripts/image-copies.sh check "$BASE"` })

	require.GreaterOrEqual(t, at, 0, "the job checks that every pinned image has its copy")
	assert.Equal(t, "${{ !cancelled() }}", steps[at].If, "a refused scan hides no missing copy")
	assert.Nil(t, steps[at].ContinueOnError)
	assert.Equal(t, "${{ github.event_name == 'pull_request' && github.event.pull_request.base.sha || github.event_name == 'workflow_dispatch' && 'origin/main' || '' }}", steps[at].Env["BASE"],
		"a push to main, which releases, names no base commit, so there every missing copy fails it")
	assert.Contains(t, ciJobs(t)["security"].Needs, "installed-images", "the release waits on this check through the security job")
}

// The template's report lists each image a findings file names, so the job writes one file per image and hands it every one.
func TestCI_HandsTheTemplatesReportTheFindingsOfEveryInstalledImageEvenOnceOneIsRefused(t *testing.T) {
	steps := ciJobSteps(t, "installed-images")
	scan := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, "scan-image.sh") })
	upload := slices.IndexFunc(steps, func(s ciStep) bool { return strings.HasPrefix(s.Uses, "actions/upload-artifact@") })
	require.Greater(t, upload, scan, "the job uploads what the scans found")
	images := []string{"registry.example.com/a/proxy:1@sha256:aa", "registry.example.com/b/proxy:1@sha256:aa"}

	work, out, err := runInstalledImagesScan(t, steps[scan].Run, images, "exit 0", `echo "$1" > "$FINDINGS_FILE"; [ "$1" != "copy-of-`+images[0]+`" ]`)

	require.Error(t, err, "a refused image fails the job: %s", out)
	files, err := filepath.Glob(strings.Replace(steps[upload].With["path"].(string), "${{ runner.temp }}", work, 1))
	require.NoError(t, err)
	var scanned []string
	for _, file := range files {
		assert.True(t, strings.HasSuffix(file, ".findings.json"), "the report reads only a file with this ending: %s", file)
		found, err := os.ReadFile(file)
		require.NoError(t, err)
		scanned = append(scanned, strings.TrimSpace(string(found)))
	}
	assert.ElementsMatch(t, []string{"copy-of-" + images[0], "copy-of-" + images[1]}, scanned, "each image's copy is scanned into a file of its own: %s", out)
	assert.Equal(t, "${{ !cancelled() }}", steps[upload].If, "a refused image reaches the report")
	assert.Equal(t, "findings-installed-images", steps[upload].With["name"], "the template's report reads every artifact named findings-")
	assert.Equal(t, "error", steps[upload].With["if-no-files-found"], "a job that scanned nothing is no clean one")
	assert.Contains(t, ciJobs(t)["go"].Needs, "installed-images", "the findings are there before the template writes its report")
}

func TestCI_ScansTheCopyOfAnInstalledImageAndOfItsPredecessor(t *testing.T) {
	steps := ciJobSteps(t, "installed-images")
	scan := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, "scan-image.sh") })
	const pinned = "registry.example.com/proxy:2@sha256:aa registry.example.com/proxy:1@sha256:bb"

	work, out, err := runInstalledImagesScan(t, steps[scan].Run, []string{pinned}, "exit 0", `echo "$*" > "$RUNNER_TEMP/scanned"`)

	require.NoError(t, err, "%s", out)
	scanned, err := os.ReadFile(filepath.Join(work, "scanned"))
	require.NoError(t, err)
	assert.Equal(t, "copy-of-registry.example.com/proxy:2@sha256:aa copy-of-registry.example.com/proxy:1@sha256:bb", strings.TrimSpace(string(scanned)))

	_, out, err = runInstalledImagesScan(t, steps[scan].Run, []string{pinned}, `[ "$1" != pull ]`, "exit 0")

	require.Error(t, err, "an image no registry serves fails the job: %s", out)
}

// runInstalledImagesScan runs the job's scan step on a kit that installs images, whose copies are each named copy-of- and
// the image, with docker and scan-image.sh replaced by the scripts given, and returns the runner's folder and the output.
func runInstalledImagesScan(t *testing.T, step string, images []string, docker, scanImage string) (string, []byte, error) {
	t.Helper()
	work := t.TempDir()
	for name, script := range map[string]string{
		"bin/docker":            docker,
		"bin/go":                `case "$*" in mod*) echo "{\"Dir\": \"$RUNNER_TEMP\"}" ;; *image-copies*) echo "${!#} copy-of-${!#}" ;; *) printf '%s\n' '` + strings.Join(images, "' '") + `' ;; esac`,
		"scripts/scan-image.sh": scanImage,
	} {
		path := filepath.Join(work, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte("#!/usr/bin/env bash\n"+script+"\n"), 0o700))
	}
	run := exec.Command("bash", "-c", step)
	run.Env = append(os.Environ(), "RUNNER_TEMP="+work, "PATH="+filepath.Join(work, "bin")+":"+os.Getenv("PATH"))
	out, err := run.CombinedOutput()
	return work, out, err
}

// A layer the runner's own images already unpacked is never fetched by a pull, and Docker then saves the pulled image
// without it, so the job empties the image store before its first pull and fails when an image is left.
func TestCI_EmptiesTheRunnersImageStoreBeforeTheFirstPull(t *testing.T) {
	steps := ciJobSteps(t, "installed-images")

	empty := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, "docker image prune --all --force") })
	scan := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, "image-copies.sh pull") })
	require.GreaterOrEqual(t, empty, 0, "the job removes every image the runner image ships")
	assert.Less(t, empty, scan, "it empties the store before the first pull")
	assert.Contains(t, steps[empty].Run, `[ -z "$(docker image ls --all --quiet)" ]`, "it fails when an image is left in the store")
}

// The record delivery job runs only on a push to main, so a pin that moved or stopped naming a release fails here first.
func TestCI_RunsEachBoardCommandFromPlainDeliveryAtAReleaseTag(t *testing.T) {
	for job, command := range map[string]string{"pr-key-gate": "pr-keys", "record-delivery": "board-delivery"} {
		pinned := regexp.MustCompile(`^go run github\.com/mitstack-eu/plain-delivery/cmd/` + command + `@v\d+\.\d+\.\d+ `)
		runs := 0
		for _, step := range ciJobSteps(t, job) {
			if pinned.MatchString(step.Run) {
				runs++
			}
		}
		assert.Equal(t, 1, runs, "the %s job runs %s from plain-delivery at a release tag", job, command)
	}
}

type ciJob struct {
	Uses        string            `yaml:"uses"`
	With        map[string]any    `yaml:"with"`
	RunsOn      any               `yaml:"runs-on"`
	If          string            `yaml:"if"`
	Needs       []string          `yaml:"needs"`
	Permissions map[string]string `yaml:"permissions"`
	Concurrency any               `yaml:"concurrency"`
	Env         map[string]string `yaml:"env"`
	Steps       []ciStep          `yaml:"steps"`
}

func ciJobs(t *testing.T) map[string]ciJob {
	t.Helper()
	raw, err := os.ReadFile(".github/workflows/ci.yml")
	require.NoError(t, err)
	var ci struct {
		Jobs map[string]ciJob `yaml:"jobs"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &ci))
	require.NotEmpty(t, ci.Jobs, "the CI workflow has jobs")
	return ci.Jobs
}

func ciJobSteps(t *testing.T, job string) []ciStep {
	t.Helper()
	steps := ciJobs(t)[job].Steps
	require.NotEmpty(t, steps, "the CI workflow has a %s job", job)
	return steps
}

// A block requires the operator module, an operator the robot cluster module, and k3s-cluster-kit the state watcher, each
// by its own tag, so each release tags all three at the commit the kit's tag names.
func TestCI_ReleaseTagsEachModuleAnotherRepositoryRequiresInTheSameAtomicPushAsTheKit(t *testing.T) {
	steps := ciJobSteps(t, "release")

	at := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, `git tag "$TAG"`) })

	require.GreaterOrEqual(t, at, 0, "the release job tags the kit's release")
	run := steps[at].Run
	assert.Contains(t, run, `git tag "operator/$TAG"`, "the release tags the operator module beside the kit")
	assert.Contains(t, run, `git tag "operator/robotcluster/$TAG"`, "the release tags the robot cluster module beside the kit")
	assert.Contains(t, run, `git tag "cmd/state-watcher/$TAG"`, "the release tags the state watcher module beside the kit")
	assert.Contains(t, run, `git push --atomic origin "refs/tags/$TAG" "refs/tags/operator/$TAG" "refs/tags/operator/robotcluster/$TAG" "refs/tags/cmd/state-watcher/$TAG"`,
		"one atomic push carries every tag, so a rerun finds none when the push failed")
}

// Main starts block-kit's egress forwarder and its fetch loop, and its test runs kittest's fetch check, so the operator module needs a release holding all three.
func TestOperatorModule_RequiresBlockKitAtAReleaseWithTheEgressForwarderAndTheFetchLoopAndNotTheKitItself(t *testing.T) {
	mod, err := os.ReadFile("operator/go.mod")
	require.NoError(t, err, "the operator module has its own go.mod")

	required := regexp.MustCompile(`(?m)^\s*(?:require\s+)?github\.com/mitstack-eu/block-kit (v\S+)`).FindSubmatch(mod)

	require.NotNil(t, required, "operator/go.mod requires github.com/mitstack-eu/block-kit")
	assert.Equal(t, "v0.134.0", string(required[1]), "the block-kit release operator/go.mod requires")
	assert.NotRegexp(t, `github\.com/mitstack-eu/talos-cluster-kit\s+v`, string(mod),
		"the operator module requires no release of the kit, so requiring it moves no block's kit")
}

const (
	scratchToolsJob     = "scratch-tools-image"
	scratchCommit       = "bb5dd48190a03ab21ee8e357951686313f2761e7"
	scratchImageDigest  = "sha256:a2337af9d3fc2a76595681ab6f3dfef2cbaa8fab681dc751ab52f27f60199897"
	singleImageManifest = "application/vnd.oci.image.manifest.v1+json"
	imageIndex          = "application/vnd.oci.image.index.v1+json"
)

type ciWorkflow struct {
	On struct {
		WorkflowDispatch struct {
			Inputs map[string]struct {
				Type     string `yaml:"type"`
				Required bool   `yaml:"required"`
			} `yaml:"inputs"`
		} `yaml:"workflow_dispatch"`
	} `yaml:"on"`
	Permissions map[string]string `yaml:"permissions"`
	Env         map[string]string `yaml:"env"`
}

func ciWorkflowFile(t *testing.T) ciWorkflow {
	t.Helper()
	raw, err := os.ReadFile(".github/workflows/ci.yml")
	require.NoError(t, err)
	var ci ciWorkflow
	require.NoError(t, yaml.Unmarshal(raw, &ci))
	return ci
}

// A fork's pull request never dispatches a workflow, so only someone with write access to the kit starts a job that can write a package.
func TestCI_ScratchToolsImageJobRunsOnADispatchNamingARunLabelAloneWithPackageWrite(t *testing.T) {
	ci := ciWorkflowFile(t)
	job := ciJobs(t)[scratchToolsJob]

	input, declared := ci.On.WorkflowDispatch.Inputs["scratch_label"]
	push := scratchPushStep(t)

	require.True(t, declared, "a dispatch of the CI workflow takes a scratch_label input")
	assert.Equal(t, "string", input.Type, "scratch_label's type")
	assert.False(t, input.Required, "a dispatch with no scratch_label runs the CI alone")
	assert.Equal(t, "github.event_name == 'workflow_dispatch' && inputs.scratch_label != ''", job.If,
		"the job runs on a dispatch that names a scratch run's label alone")
	assert.Equal(t, map[string]string{"contents": "read", "packages": "write"}, job.Permissions,
		"the job's token reads the code and writes packages, and nothing else")
	assert.Equal(t, map[string]string{"contents": "read"}, ci.Permissions, "every other job's token reads the code alone")
	assert.Equal(t, "${{ inputs.scratch_label }}", push.Env["SCRATCH_LABEL"], "the label reaches the script through the environment")
	assert.Equal(t, "${{ github.token }}", push.Env["REGISTRY_TOKEN"], "the push logs in with the workflow's own token")
}

func TestCI_ScratchToolsImageJobPushesOneImageManifestUnderTheRunsLabelAndCommit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		label      string
		pushedType string
		pushed     bool
	}{
		{"a run's label pushes one image manifest tagged with the label and the commit's first 12 characters",
			"mit7286", singleImageManifest, true},
		{"a label that is no scratch run's name fails before docker runs", "Mit 7286;$(id)", singleImageManifest, false},
		{"a push that leaves an index, whose untagged children teardown cannot tell apart from a release's, fails",
			"mit7286", imageIndex, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ci := ciWorkflowFile(t)
			require.Equal(t, "ghcr.io/mitstack-eu/talos-cluster-kit-tools", ci.Env["TOOLS_PACKAGE"],
				"the workflow names the tools package once, for the release and the scratch push")
			image := ci.Env["TOOLS_PACKAGE"] + ":mit7286.bb5dd48190a0"
			work := t.TempDir()
			push := scratchPush(t, work, "SCRATCH_LABEL="+tc.label, "STUB_MEDIA_TYPE="+tc.pushedType,
				"TOOLS_PACKAGE="+ci.Env["TOOLS_PACKAGE"])

			out, err := push.CombinedOutput()

			recorded, _ := os.ReadFile(filepath.Join(work, "summary.md"))
			if !tc.pushed {
				assert.Error(t, err, "the push step with label %q and a pushed %s succeeded; output: %s", tc.label, tc.pushedType, out)
				assert.NotContains(t, string(recorded), image+"@", "the summary names no image for the run")
				_, statErr := os.Stat(filepath.Join(work, "docker-calls"))
				assert.Equal(t, tc.label == "mit7286", statErr == nil, "docker ran for label %q", tc.label)
				return
			}
			require.NoError(t, err, "the push step with label %q; output: %s", tc.label, out)
			build := dockerCall(t, work, "buildx", "build")
			for _, arg := range []string{"--push", "--provenance=false", "--sbom=false", image} {
				assert.Contains(t, build, arg, "docker buildx build %v", build)
			}
			assert.Contains(t, string(recorded), image+"@"+scratchImageDigest, "the summary names the pushed image by its digest")
		})
	}
}

func scratchPushStep(t *testing.T) ciStep {
	t.Helper()
	steps := ciJobSteps(t, scratchToolsJob)
	at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Env["SCRATCH_LABEL"] != "" })
	require.GreaterOrEqual(t, at, 0, "the %s job has a step that reads SCRATCH_LABEL", scratchToolsJob)
	return steps[at]
}

// scratchPush runs the push step's script as the runner does, with a stub docker that records its calls in work.
func scratchPush(t *testing.T, work string, env ...string) *exec.Cmd {
	t.Helper()
	push := exec.Command("bash", "-c", scratchPushStep(t).Run)
	push.Env = append(os.Environ(), "PATH="+stubDocker(t)+string(os.PathListSeparator)+os.Getenv("PATH"),
		"DOCKER_CALLS="+filepath.Join(work, "docker-calls"), "STUB_DIGEST="+scratchImageDigest, "REGISTRY_TOKEN=workflow-token",
		"GITHUB_SHA="+scratchCommit, "GITHUB_ACTOR=github-actions[bot]", "GITHUB_REPOSITORY=kit-owner/talos-cluster-kit",
		"RUNNER_TEMP="+work, "GITHUB_STEP_SUMMARY="+filepath.Join(work, "summary.md"))
	push.Env = append(push.Env, env...)
	return push
}

// stubDocker stands in for docker: it records each call, writes the build's digest where --metadata-file names, and
// answers an inspect with a manifest of STUB_MEDIA_TYPE.
func stubDocker(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	script := `#!/usr/bin/env bash
set -euo pipefail
(IFS=$'\x1f'; printf '%s\n' "$*") >> "$DOCKER_CALLS"
case "$1 ${2:-}" in
  "login "*) cat > /dev/null ;;
  "buildx build")
    while [ $# -gt 0 ]; do
      if [ "$1" = --metadata-file ]; then printf '{"containerimage.digest":"%s"}' "$STUB_DIGEST" > "$2"; fi
      shift
    done ;;
  "buildx imagetools") printf '{"schemaVersion":2,"mediaType":"%s"}' "$STUB_MEDIA_TYPE" ;;
esac
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "docker"), []byte(script), 0o755))
	return dir
}

func dockerCall(t *testing.T, work string, command ...string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(work, "docker-calls"))
	require.NoError(t, err, "docker ran")
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		args := strings.Split(line, "\x1f")
		if len(args) >= len(command) && slices.Equal(args[:len(command)], command) {
			return args
		}
	}
	require.Failf(t, "no docker call", "docker %v never ran; calls:\n%s", command, raw)
	return nil
}
