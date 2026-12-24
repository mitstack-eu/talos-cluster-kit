package talosclusterkit

import (
	"encoding/json"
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

func TestCI_GoSuitesJobFailsAPullRequestThatAddsAFixedSleepOrAPollingIntervalAgainstItsBaseCommit(t *testing.T) {
	steps := ciJobSteps(t, goSuitesJob)

	at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == pollingCheckRun })

	require.GreaterOrEqual(t, at, 0, "the go suites job runs `%s`, so a pull request adding a fixed sleep or a polling interval fails", pollingCheckRun)
	check := steps[at]
	assert.Equal(t, "github.event_name == 'pull_request'", check.If, "the polling check runs on a pull request alone")
	assert.Equal(t, pullRequestBase, check.Env["BASE_SHA"], "the polling check compares the tree with the pull request's base commit")
	assert.Equal(t, "ci", check.WorkingDirectory, "the polling check runs from the ci module, whose go.mod names its block-kit")
	assert.Nil(t, check.ContinueOnError, "a failed polling check fails the job")
	assert.EqualValues(t, 0, steps[0].With["fetch-depth"], "the go suites job checks out the full history, so the base commit is present")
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
	Name        string            `yaml:"name"`
	RunsOn      any               `yaml:"runs-on"`
	If          string            `yaml:"if"`
	Needs       []string          `yaml:"needs"`
	Permissions map[string]string `yaml:"permissions"`
	Env         map[string]string `yaml:"env"`
	Strategy    struct {
		FailFast *bool `yaml:"fail-fast"`
		Matrix   struct {
			Shard []int `yaml:"shard"`
		} `yaml:"matrix"`
	} `yaml:"strategy"`
	Steps []ciStep `yaml:"steps"`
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

const (
	goSuitesJob     = "go-suites"
	robotClusterJob = "robot-cluster"
	robotClusterDir = "operator/robotcluster"
)

// The root's ./... reaches no nested module, and the operator module's skips the robot cluster module nested in it, so the
// go suites job vets each from its own directory and tests each but the robot cluster module, whose shards test it.
func TestCI_GoSuitesJobVetsEachNestedModuleAndTestsEachButTheRobotClusterModuleFromItsOwnDirectory(t *testing.T) {
	steps := ciJobSteps(t, goSuitesJob)

	for dir, runs := range map[string][]string{
		"operator":            {"go vet ./...", "go test -race -timeout 25m ./..."},
		robotClusterDir:       {"go vet ./..."},
		"cmd/scratch-cluster": {"go vet ./...", "go test -race ./..."},
		"cmd/egress-report":   {"go vet ./...", "go test -race ./..."},
		"cmd/run-with-lease":  {"go vet ./...", "go test -race ./..."},
	} {
		for _, run := range runs {
			at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Run == run && s.WorkingDirectory == dir })

			require.GreaterOrEqual(t, at, 0, "the go suites job runs `%s` in %s", run, dir)
			assert.Nil(t, steps[at].ContinueOnError, "a failed `%s` in %s fails the job", run, dir)
		}
	}
	tested := slices.IndexFunc(steps, func(s ciStep) bool {
		return s.WorkingDirectory == robotClusterDir && strings.Contains(s.Run, "go test")
	})
	assert.Equal(t, -1, tested, "the go suites job leaves the robot cluster module's tests to the %s job's shards", robotClusterJob)
}

// One runner's cores cap the robot cluster module's parallel tests, so its shards each take a share on a runner of their own.
func TestCI_RobotClusterJobRunsEachTestOfTheModuleInExactlyOneShardAndPrintsItsTime(t *testing.T) {
	job := ciJobs(t)[robotClusterJob]
	step := robotClusterShardStep(t)
	module := goFixtureModule(t, map[string]string{
		"root_test.go":    fixtureTests("fixture", "TestAlpha", "TestBravo", "TestCharlie", "TestDelta", "TestEcho"),
		"sub/sub_test.go": fixtureTests("sub", "TestAlpha", "TestGolf", "TestHotel"),
	})
	want := []string{"fixture.TestAlpha", "fixture.TestBravo", "fixture.TestCharlie", "fixture.TestDelta", "fixture.TestEcho",
		"fixture/sub.TestAlpha", "fixture/sub.TestGolf", "fixture/sub.TestHotel"}

	var ran []string
	for _, shard := range job.Strategy.Matrix.Shard {
		out, tests, err := runRobotClusterShard(t, step, module, shard, len(job.Strategy.Matrix.Shard))
		require.NoError(t, err, "shard %d of %d; output: %s", shard, len(job.Strategy.Matrix.Shard), out)
		for _, test := range tests {
			pkg, name, _ := strings.Cut(test, ".")
			assert.Regexp(t, `(?m)^[0-9.]+s\tpass\t`+regexp.QuoteMeta(pkg)+`\t`+name+`$`, out, "shard %d prints the time of %s", shard, test)
		}
		ran = append(ran, tests...)
	}

	slices.Sort(ran)
	assert.Equal(t, want, ran, "every test of every package runs once across the shards")
	assert.Equal(t, robotClusterDir, step.WorkingDirectory, "the shards test the robot cluster module")
	assert.Equal(t, "${{ matrix.shard }}", step.Env["SHARD"], "each shard takes its own place in the matrix")
	assert.Equal(t, "${{ strategy.job-total }}", step.Env["SHARDS"], "the shards split the tests by the matrix's own size")
	assert.Equal(t, "45m", step.Env["TIMEOUT"], "each shard keeps the 45-minute limit")
	require.NotNil(t, job.Strategy.FailFast, "the %s job sets fail-fast", robotClusterJob)
	assert.False(t, *job.Strategy.FailFast, "a failed shard leaves the others running, so every shard prints its times")
}

// go test -json files a timeout's panic and its list of running tests under a test that already passed, and gives the
// hung test no fail event, so the shard prints all its package printed from the panic on, whatever else failed.
func TestCI_RobotClusterShardThatTimesOutFailsAndPrintsWhichTestsWereRunning(t *testing.T) {
	module := goFixtureModule(t, map[string]string{
		"root_test.go": fixtureTests("fixture", "TestAlpha") + "\nfunc TestHangs(t *testing.T) { select {} }\n",
	})

	out, tests, err := runRobotClusterShard(t, robotClusterShardStep(t), module, 0, 1, "TIMEOUT=5s")

	assert.Error(t, err, "a shard whose test outlasts the limit fails; output: %s", out)
	assert.Contains(t, out, "panic: test timed out after 5s", "the shard prints the timeout's panic")
	assert.Regexp(t, `(?m)^\s+TestHangs \(`, out, "the shard prints the test that was still running")
	assert.Equal(t, []string{"fixture.TestAlpha"}, tests, "the shard's other test passed")
}

func TestCI_RobotClusterShardThatTimesOutAfterAnotherTestFailedPrintsBoth(t *testing.T) {
	module := goFixtureModule(t, map[string]string{
		"root_test.go": fixtureTests("fixture", "TestAlpha") +
			"\nfunc TestBroken(t *testing.T) { t.Fatal(\"the broken test's own message\") }\n" +
			"\nfunc TestHangs(t *testing.T) { select {} }\n",
	})

	out, _, err := runRobotClusterShard(t, robotClusterShardStep(t), module, 0, 1, "TIMEOUT=5s")

	assert.Error(t, err, "a shard with a failing test and a hung one fails; output: %s", out)
	assert.Contains(t, out, "the broken test's own message", "the shard prints the failing test's output")
	assert.Contains(t, out, "panic: test timed out after 5s", "the shard prints the timeout's panic")
	assert.Regexp(t, `(?m)^\s+TestHangs \(`, out, "the shard prints the test that was still running")
}

func TestCI_RobotClusterShardWithAFailingTestFailsAndPrintsTheTestsOutput(t *testing.T) {
	module := goFixtureModule(t, map[string]string{
		"root_test.go": fixtureTests("fixture", "TestAlpha") + "\nfunc TestBroken(t *testing.T) { t.Fatal(\"the broken test's own message\") }\n",
	})

	out, tests, err := runRobotClusterShard(t, robotClusterShardStep(t), module, 0, 1)

	assert.Error(t, err, "a shard holding a failing test fails; output: %s", out)
	assert.Contains(t, out, "the broken test's own message", "the shard prints the failing test's output")
	assert.Regexp(t, `(?m)^[0-9.]+s\tfail\tfixture\tTestBroken$`, out, "the shard prints the failing test's time")
	assert.Equal(t, []string{"fixture.TestAlpha"}, tests, "the shard's other tests still pass")
}

// A required check that is skipped counts as passed, so the test check runs whatever its needs ended with and fails on any but success.
func TestCI_TestCheckPassesOnlyWhenTheGoSuitesAndEveryRobotClusterShardPassed(t *testing.T) {
	job := ciJobs(t)["test"]
	require.Len(t, job.Steps, 1, "the test job holds one step, which judges the jobs it needs")
	step := job.Steps[0]

	assert.Equal(t, "test", job.Name, "the job keeps the required check's name")
	assert.ElementsMatch(t, []string{goSuitesJob, robotClusterJob}, job.Needs, "the test check waits for the go suites and every shard")
	assert.Equal(t, "always()", job.If, "the test check runs, and so reports, even when a job it needs failed or was cancelled")
	assert.Equal(t, "${{ join(needs.*.result, ' ') }}", step.Env["RESULTS"], "the step reads every needed job's result")
	for _, tc := range []struct {
		name    string
		results string
		passes  bool
	}{
		{"the go suites and the shards passed", "success success", true},
		{"a shard failed", "success failure", false},
		{"the go suites failed", "failure success", false},
		{"the run was cancelled", "success cancelled", false},
		{"a needed job was skipped", "skipped success", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := exec.Command("bash", "-c", step.Run)
			check.Env = append(os.Environ(), "RESULTS="+tc.results)

			out, err := check.CombinedOutput()

			if tc.passes {
				assert.NoError(t, err, "results %q; output: %s", tc.results, out)
				return
			}
			assert.Error(t, err, "results %q passed; output: %s", tc.results, out)
			assert.Contains(t, string(out), tc.results, "the failure names every needed job's result")
		})
	}
}

func robotClusterShardStep(t *testing.T) ciStep {
	t.Helper()
	steps := ciJobSteps(t, robotClusterJob)
	at := slices.IndexFunc(steps, func(s ciStep) bool { return s.Env["SHARD"] != "" })
	require.GreaterOrEqual(t, at, 0, "the %s job has a step that reads SHARD", robotClusterJob)
	return steps[at]
}

// runRobotClusterShard runs the shard step's script in module as the runner does, with the step's own limit unless env
// names another, and returns its output and the package-qualified names of the top-level tests that passed in it.
func runRobotClusterShard(t *testing.T, step ciStep, module string, shard, shards int, env ...string) (string, []string, error) {
	t.Helper()
	work := t.TempDir()
	run := exec.Command("bash", "-c", step.Run)
	run.Dir = module
	run.Env = append(os.Environ(), "SHARD="+strconv.Itoa(shard), "SHARDS="+strconv.Itoa(shards), "RUNNER_TEMP="+work,
		"TIMEOUT="+step.Env["TIMEOUT"], "GOWORK=off", "GOFLAGS=")
	run.Env = append(run.Env, env...)

	out, err := run.CombinedOutput()

	return string(out), passedTests(t, work), err
}

// passedTests reads every go test -json file the shard left in work.
func passedTests(t *testing.T, work string) []string {
	t.Helper()
	files, globErr := filepath.Glob(filepath.Join(work, "*.json"))
	require.NoError(t, globErr)
	var passed []string
	for _, file := range files {
		raw, err := os.ReadFile(file)
		require.NoError(t, err)
		for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
			var event struct{ Action, Package, Test string }
			if json.Unmarshal([]byte(line), &event) != nil || event.Action != "pass" || event.Test == "" || strings.Contains(event.Test, "/") {
				continue
			}
			passed = append(passed, event.Package+"."+event.Test)
		}
	}
	slices.Sort(passed)
	return passed
}

func goFixtureModule(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	files["go.mod"] = "module fixture\n\ngo 1.22\n"
	for name, body := range files {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644))
	}
	return dir
}

// fixtureTests writes a test file of package pkg whose tests each pass, the second with two subtests.
func fixtureTests(pkg string, names ...string) string {
	var body strings.Builder
	body.WriteString("package " + pkg + "\n\nimport \"testing\"\n")
	for i, name := range names {
		if i == 1 {
			body.WriteString("\nfunc " + name + "(t *testing.T) {\n\tt.Run(\"one\", func(t *testing.T) {})\n\tt.Run(\"two\", func(t *testing.T) {})\n}\n")
			continue
		}
		body.WriteString("\nfunc " + name + "(t *testing.T) {}\n")
	}
	return body.String()
}

// A block requires the operator module, and an operator the robot cluster module, by its own tag, so each release tags
// both at the commit the kit's tag names.
func TestCI_ReleaseTagsTheOperatorAndRobotClusterModulesInTheSameAtomicPushAsTheKit(t *testing.T) {
	steps := ciJobSteps(t, "release")

	at := slices.IndexFunc(steps, func(s ciStep) bool { return strings.Contains(s.Run, `git tag "$TAG"`) })

	require.GreaterOrEqual(t, at, 0, "the release job tags the kit's release")
	run := steps[at].Run
	assert.Contains(t, run, `git tag "operator/$TAG"`, "the release tags the operator module beside the kit")
	assert.Contains(t, run, `git tag "operator/robotcluster/$TAG"`, "the release tags the robot cluster module beside the kit")
	assert.Contains(t, run, `git push --atomic origin "refs/tags/$TAG" "refs/tags/operator/$TAG" "refs/tags/operator/robotcluster/$TAG"`,
		"one atomic push carries all three tags, so a rerun finds none when the push failed")
}

// Main starts block-kit's egress forwarder and its fetch loop, and its test runs kittest's fetch check, so the operator module needs a release holding all three.
func TestOperatorModule_RequiresBlockKitAtAReleaseWithTheEgressForwarderAndTheFetchLoopAndNotTheKitItself(t *testing.T) {
	mod, err := os.ReadFile("operator/go.mod")
	require.NoError(t, err, "the operator module has its own go.mod")

	required := regexp.MustCompile(`(?m)^\s*(?:require\s+)?github\.com/mitstack-eu/block-kit (v\S+)`).FindSubmatch(mod)

	require.NotNil(t, required, "operator/go.mod requires github.com/mitstack-eu/block-kit")
	assert.Equal(t, "v0.118.2", string(required[1]), "the block-kit release operator/go.mod requires")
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
