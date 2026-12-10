package talosclusterkit

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

const (
	pollingCheckRun  = `go tool checkpolls -base "$BASE_SHA"`
	pollingCheckTool = "github.com/mitstack-eu/block-kit/cmd/checkpolls"
	pullRequestBase  = "${{ github.event.pull_request.base.sha }}"
)

var firstKitWithPollingCheck = []int{0, 49, 1}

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
	required := regexp.MustCompile(`(?m)^\s*(?:require\s+)?github\.com/mitstack-eu/block-kit v(\d+)\.(\d+)\.(\d+)\b`).FindSubmatch(ciMod)

	assert.Regexp(t, toolLine, string(ciMod), "ci/go.mod declares checkpolls as a tool")
	require.NotNil(t, required, "ci/go.mod requires github.com/mitstack-eu/block-kit")
	version := make([]int, 3)
	for i := range version {
		version[i], _ = strconv.Atoi(string(required[i+1]))
	}
	assert.GreaterOrEqual(t, slices.Compare(version, firstKitWithPollingCheck), 0,
		"ci/go.mod requires block-kit v%d.%d.%d, want v0.49.1 or later, the first release that holds checkpolls", version[0], version[1], version[2])
	assert.NotRegexp(t, toolLine, string(rootMod), "the kit's own go.mod carries no checkpolls tool, so a block requiring the kit inherits no block-kit from it")
	for _, path := range workflows {
		body, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.NotContains(t, string(body), pollingCheckTool+"@", "%s names no version of checkpolls, which ci/go.mod alone holds", path)
	}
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

func TestCI_ToolsImageJobShipsAContainerLogLineThroughThePinnedCollector(t *testing.T) {
	const run = "TOOLS_IMAGE=talos-tools:ci go test -tags apiserver,collector -count=1 -run '^TestCollector_' ."
	steps := ciJobSteps(t, "tools-image")

	at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == run })

	require.GreaterOrEqual(t, at, 0, "the tools image job, the one with Docker and the API server's images, runs `%s`", run)
	assert.Equal(t, "${{ !cancelled() }}", steps[at].If, "the Collector runs even when an earlier check in the job failed")
	assert.Nil(t, steps[at].ContinueOnError, "a failed Collector test fails the job")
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
	RunsOn      any               `yaml:"runs-on"`
	If          string            `yaml:"if"`
	Needs       []string          `yaml:"needs"`
	Permissions map[string]string `yaml:"permissions"`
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

// The root's go test never reaches a nested module, so the test job vets and tests the operator module from its own directory.
func TestCI_TestJobVetsAndTestsTheOperatorModule(t *testing.T) {
	steps := ciJobSteps(t, "test")

	for _, run := range []string{"go vet ./...", "go test -race -timeout 25m ./..."} {
		at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == run && s.WorkingDirectory == "operator" })

		require.GreaterOrEqual(t, at, 0, "the test job runs `%s` in the operator module", run)
		assert.Nil(t, steps[at].ContinueOnError, "a failed `%s` fails the job", run)
	}
}

// A block requires the operator module by its own tag, so each release tags it at the commit the kit's tag names.
func TestCI_ReleaseTagsTheOperatorModuleAtTheKitsReleaseCommit(t *testing.T) {
	steps := ciJobSteps(t, "release")

	at := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, `git tag "$TAG"`) })

	require.GreaterOrEqual(t, at, 0, "the release job tags the kit's release")
	run := steps[at].Run
	assert.Contains(t, run, `git tag "operator/$TAG"`, "the release tags the operator module beside the kit")
	assert.Contains(t, run, `git push --atomic origin "refs/tags/$TAG" "refs/tags/operator/$TAG"`, "one atomic push carries both tags, so a rerun finds neither when the push failed")
}

// The robot cluster module is nested in the operator module, whose ./... skips it, so the test job vets and tests it from its own directory.
func TestCI_TestJobVetsAndTestsTheRobotClusterModule(t *testing.T) {
	steps := ciJobSteps(t, "test")

	for _, run := range []string{"go vet ./...", "go test -race -timeout 25m ./..."} {
		at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == run && s.WorkingDirectory == "operator/robotcluster" })

		require.GreaterOrEqual(t, at, 0, "the test job runs `%s` in the robot cluster module", run)
		assert.Nil(t, steps[at].ContinueOnError, "a failed `%s` fails the job", run)
	}
}

// The scratch cluster command is a module of its own, which the root's ./... skips, so the test job vets and tests it from its own directory.
func TestCI_TestJobVetsAndTestsTheScratchClusterCommand(t *testing.T) {
	steps := ciJobSteps(t, "test")

	for _, run := range []string{"go vet ./...", "go test -race ./..."} {
		at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == run && s.WorkingDirectory == "cmd/scratch-cluster" })

		require.GreaterOrEqual(t, at, 0, "the test job runs `%s` in the scratch cluster command's module", run)
		assert.Nil(t, steps[at].ContinueOnError, "a failed `%s` fails the job", run)
	}
}

// An operator requires the robot cluster module by its own tag, so each release tags it in the same atomic push as the kit.
func TestCI_ReleaseTagsTheRobotClusterModuleInTheSamePushAsTheKit(t *testing.T) {
	steps := ciJobSteps(t, "release")

	at := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, `git tag "$TAG"`) })

	require.GreaterOrEqual(t, at, 0, "the release job tags the kit's release")
	run := steps[at].Run
	assert.Contains(t, run, `git tag "operator/robotcluster/$TAG"`, "the release tags the robot cluster module beside the kit")
	assert.Contains(t, run, `git push --atomic origin "refs/tags/$TAG" "refs/tags/operator/$TAG" "refs/tags/operator/robotcluster/$TAG"`,
		"one atomic push carries all three tags, so a rerun finds none when the push failed")
}

// The logs reader needs the first block-kit release with the log-values operation and the store-failure mark, so every block on the operator module moves to it.
func TestOperatorModule_RequiresBlockKitAtTheFirstReleaseWithLogValuesAndTheStoreFailureMarkAndNotTheKitItself(t *testing.T) {
	mod, err := os.ReadFile("operator/go.mod")
	require.NoError(t, err, "the operator module has its own go.mod")

	required := regexp.MustCompile(`(?m)^\s*(?:require\s+)?github\.com/mitstack-eu/block-kit (v\S+)`).FindSubmatch(mod)

	require.NotNil(t, required, "operator/go.mod requires github.com/mitstack-eu/block-kit")
	assert.Equal(t, "v0.92.0", string(required[1]), "the block-kit release operator/go.mod requires")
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
		{"a label that is no scratch run's name fails", "Mit 7286;id", singleImageManifest, false},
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

func TestCI_ScratchToolsImageJobRunsNoDockerForALabelThatIsNoRunsName(t *testing.T) {
	work := t.TempDir()
	push := scratchPush(t, work, "SCRATCH_LABEL=$(id)", "STUB_MEDIA_TYPE="+singleImageManifest,
		"TOOLS_PACKAGE=ghcr.io/kit-owner/talos-cluster-kit-tools")

	out, err := push.CombinedOutput()

	assert.Error(t, err, "the push step with the label $(id); output: %s", out)
	_, statErr := os.Stat(filepath.Join(work, "docker-calls"))
	assert.True(t, os.IsNotExist(statErr), "docker ran for a label that is no run's name")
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
