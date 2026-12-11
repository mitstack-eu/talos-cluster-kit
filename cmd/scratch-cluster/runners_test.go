// With a runner image and a Docker image named, the run switches the runner services on and judges job pods of the cluster's own scale set.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testRunnerImage = "ghcr.io/release-owner/talos-cluster-kit-runner:v0.88.0@sha256:a2337af9d3fc2a76595681ab6f3dfef2cbaa8fab681dc751ab52f27f60199897"
	testDockerImage = "docker.io/library/docker:29.10.0-dind@sha256:1fe1a6b7fc4d6a666557390c0571ac6491179f1639756fb52a25464e176d5dbf"
)

func TestCLI_TakesTheRunnerAndDockerImagesOnlyTogether(t *testing.T) {
	for name, c := range map[string]struct {
		flags []string
		want  int
	}{
		"both switch the runner services on": {flags: []string{"-runner-image", testRunnerImage, "-docker-image", testDockerImage}, want: exitOK},
		"the runner image alone is refused":  {flags: []string{"-runner-image", testRunnerImage}, want: exitRefused},
		"the Docker image alone is refused":  {flags: []string{"-docker-image", testDockerImage}, want: exitRefused},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			args := append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, c.flags...)

			code := cli(args, envWithout(), &stderr, func(context.Context, inputs) error { return nil })

			assert.Equal(t, c.want, code, "cli(%v); stderr: %s", c.flags, stderr.String())
		})
	}
}

func TestCLI_HandsEachNamedImageToTheRun(t *testing.T) {
	var got inputs
	var stderr bytes.Buffer
	args := []string{"-label", "mit7286", "-tools-image", testToolsImage, "-runner-image", testRunnerImage, "-docker-image", testDockerImage}

	code := cli(args, envWithout(), &stderr, func(_ context.Context, in inputs) error { got = in; return nil })

	require.Equal(t, exitOK, code, "cli; stderr: %s", stderr.String())
	assert.Equal(t, testRunnerImage, got.runnerImage, "the runner image")
	assert.Equal(t, testDockerImage, got.dockerImage, "the Docker daemon's image")
}

func TestCLI_RefusesARunnerOrDockerImageNamedByItsTagAlone(t *testing.T) {
	for name, flags := range map[string][]string{
		"a runner image by its tag": {"-runner-image", "ghcr.io/release-owner/talos-cluster-kit-runner:v0.88.0", "-docker-image", testDockerImage},
		"a Docker image by its tag": {"-runner-image", testRunnerImage, "-docker-image", "docker.io/library/docker:29.10.0-dind"},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			args := append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, flags...)

			code := cli(args, envWithout(), &stderr, func(context.Context, inputs) error { return nil })

			assert.Equal(t, exitRefused, code, "cli(%v)", flags)
			assert.Contains(t, stderr.String(), "@sha256:<digest>", "the refusal says how to name the image")
		})
	}
}

func TestScratchCluster_RunsTheRunnerServicesOnTheNamedImagesOnlyWhenTheyAreNamed(t *testing.T) {
	in := scratchInputs(false)
	in.runnerImage, in.dockerImage = testRunnerImage, testDockerImage

	on, err := robotcluster.New(scratchConfig(in, testToolsImage)).PlaneFor(nil, scratchRequest(in, []byte("recipient"), nil))
	require.NoError(t, err, "the plane of a request with the images named")
	off, err := robotcluster.New(scratchConfig(scratchInputs(false), testToolsImage)).PlaneFor(nil, scratchRequest(in, []byte("recipient"), nil))
	require.NoError(t, err, "the plane of a request with no image named")

	require.NotNil(t, on.Runners, "the plane runs the runner services")
	assert.Equal(t, testRunnerImage, on.Runners.RunnerImage, "the runner image")
	assert.Equal(t, testDockerImage, on.Runners.DindImage, "the Docker daemon's image")
	assert.Nil(t, off.Runners, "the plane runs no runner services")
}

func TestScratchRequest_IsOneTheKitsEnsureTakesWithTheRunnerServicesOn(t *testing.T) {
	in := scratchInputs(false)
	in.runnerImage, in.dockerImage = testRunnerImage, testDockerImage
	recipient, err := keptRecipient(t.TempDir())
	require.NoError(t, err, "the run's recovery key")
	d := scratchRequest(in, recipient, nil)
	env := robotclustertest.New(t, d.SubscriptionID,
		robotclustertest.WithOperator(scratchConfig(in, testToolsImage)), robotclustertest.WithParams(d.Params))
	env.NoRobotLogin = true

	err = env.Ensure()

	if err != nil && !robotclustertest.Waiting(err) {
		t.Fatalf("the kit's Ensure on the run's request = %v; want it to build or ask again", err)
	}
}

func TestScratchRequest_KeepsASecondWorkerForTheJobPodsWhileTheRunnerServicesAreOn(t *testing.T) {
	for name, c := range map[string]struct {
		runners, autoscaler bool
		min, max            string
	}{
		"runners alone":            {runners: true, min: "2", max: "2"},
		"runners and autoscaler":   {runners: true, autoscaler: true, min: "2", max: "3"},
		"neither keeps one worker": {min: "1", max: "1"},
		"the autoscaler alone":     {autoscaler: true, min: "1", max: "2"},
	} {
		t.Run(name, func(t *testing.T) {
			in := scratchInputs(false)
			in.autoscaler = c.autoscaler
			if c.runners {
				in.runnerImage, in.dockerImage = testRunnerImage, testDockerImage
			}

			d := scratchRequest(in, []byte("recipient"), nil)

			assert.Equal(t, c.min, d.Params["cloudPoolMin"], "the pool's minimum")
			assert.Equal(t, c.max, d.Params["cloudPoolMax"], "the pool's maximum")
		})
	}
}

func TestRunnerCheckJob_ChangesOnlyTheRunnersCommandInTheScaleSetsPod(t *testing.T) {
	var template map[string]any
	require.NoError(t, json.Unmarshal([]byte(`{"metadata":{"labels":{"a":"b"}},"spec":{"hostUsers":false,"initContainers":[{"name":"dind","image":"d"}],
		"containers":[{"name":"runner","image":"r","command":["/home/runner/run.sh"]}]}}`), &template), "the scale set's template")

	job, err := runnerCheckJob("check", "mit7286", template)

	require.NoError(t, err, "the check's Job")
	got, err := json.Marshal(job["spec"])
	require.NoError(t, err, "the Job's spec")
	assert.JSONEq(t, `{"backoffLimit":0,"template":{"metadata":{"labels":{"a":"b"}},"spec":{"hostUsers":false,"initContainers":[{"name":"dind","image":"d"}],
		"containers":[{"name":"runner","image":"r","command":["docker","info"]}]}}}`, string(got), "the Job's pod")
	assert.Equal(t, []any{"/home/runner/run.sh"}, template["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["command"],
		"the scale set's own template is left as it was")
}

func TestRunnerCheckJob_CarriesTheRunsLabelTheNextRunDeletesBy(t *testing.T) {
	template := map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "runner"}}}}

	job, err := runnerCheckJob("check", "mit7286", template)

	require.NoError(t, err, "the check's Job")
	got, err := json.Marshal(job["metadata"])
	require.NoError(t, err, "the Job's metadata")
	assert.JSONEq(t, `{"name":"check","labels":{"mitstack.dev/loop":"mit7286"}}`, string(got), "the Job's name and labels")
	assert.Contains(t, earlierRunnerChecks("mit7286"), "labelSelector=mitstack.dev%2Floop%3Dmit7286",
		"the next run selects the Job by the same label")
}

func TestEarlierRunnerChecks_DeletesOnlyTheRunsOwnJobsAndTheirPods(t *testing.T) {
	assert.Equal(t, "/apis/batch/v1/namespaces/mitstack-runners/jobs?labelSelector=mitstack.dev%2Floop%3Dmit7286&propagationPolicy=Background",
		earlierRunnerChecks("mit7286"), "the Jobs an earlier run on the cluster left")
}

func TestRunnerCheckJob_RefusesATemplateWithNoRunner(t *testing.T) {
	_, err := runnerCheckJob("check", "mit7286", map[string]any{"spec": map[string]any{"containers": []any{}}})

	assert.Error(t, err, "a template with no runner container")
}

const startedPod = `{"metadata":{"name":"check-x"},"spec":{"nodeName":"worker-1","initContainers":[
	{"name":"init-dind-externals","resources":{"limits":{"cpu":"1100m"}}},
	{"name":"dind","resources":{"limits":{"cpu":"1400m"}},"startupProbe":{"periodSeconds":1}}]},
	"status":{"initContainerStatuses":[
	{"name":"init-dind-externals","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-11T18:00:00Z","finishedAt":"2026-12-11T18:00:03Z"}}},
	{"name":"dind","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-11T18:00:04Z","finishedAt":"2026-12-11T18:00:09Z"}}}],
	"containerStatuses":[{"name":"runner","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-11T18:00:06Z","finishedAt":"2026-12-11T18:00:07Z"}}}]}}`

func podFrom(t *testing.T, raw string) jobPod {
	t.Helper()
	var pod jobPod
	require.NoError(t, json.Unmarshal([]byte(raw), &pod), "the pod")
	return pod
}

func TestJudgeJobPod_ReadsTheCopysCPUAndTimeAndTheDockerDaemonsProbeAndStart(t *testing.T) {
	lines, err := judgeJobPod(podFrom(t, startedPod))

	require.NoError(t, err, "a pod whose every container ended well")
	assert.Equal(t, []string{"job pod check-x on worker-1",
		"init-dind-externals: CPU limit 1100m, took 3s, exit 0",
		"dind: CPU limit 1400m, probed every 1s, ready and the runner started 2s after it started"}, lines, "the pod's start")
}

func TestJudgeJobPod_QuotesTheSchedulersAnswerForAPodNoServerTook(t *testing.T) {
	pod := podFrom(t, `{"metadata":{"name":"check-x"},"spec":{"initContainers":[{"name":"init-dind-externals"}]},
		"status":{"phase":"Pending","conditions":[{"type":"PodScheduled","status":"False","reason":"Unschedulable",
		"message":"0/4 nodes are available: 1 Insufficient cpu."}]}}`)

	_, err := judgeJobPod(pod)

	assert.ErrorContains(t, err, "no server took the pod: Unschedulable: 0/4 nodes are available: 1 Insufficient cpu.", "the pod's verdict")
}

func TestJudgeJobPod_QuotesWhyAPlacedContainerWaits(t *testing.T) {
	pod := podFrom(t, `{"metadata":{"name":"check-x"},"spec":{"nodeName":"worker-1","initContainers":[{"name":"init-dind-externals"}]},
		"status":{"initContainerStatuses":[{"name":"init-dind-externals","state":{"waiting":{"reason":"ErrImagePull",
		"message":"pull refused"}}}]}}`)

	_, err := judgeJobPod(pod)

	assert.ErrorContains(t, err, "init-dind-externals never ended: ErrImagePull: pull refused", "the pod's verdict")
}

func TestPodEventLines_QuotesEachEventOfThePodInTheOrderItHappened(t *testing.T) {
	var events podEvents
	require.NoError(t, json.Unmarshal([]byte(`{"items":[
		{"lastTimestamp":"2026-12-11T18:55:04Z","type":"Warning","reason":"FailedScheduling","message":"0/4 nodes are available","count":2},
		{"lastTimestamp":"2026-12-11T18:53:42Z","type":"Normal","reason":"Scheduled","message":"assigned to worker-1"}]}`), &events), "the events")

	assert.Equal(t, []string{"event 2026-12-11T18:53:42Z Normal Scheduled: assigned to worker-1",
		"event 2026-12-11T18:55:04Z Warning FailedScheduling (2 times): 0/4 nodes are available"}, podEventLines(events), "the pod's events")
}

func TestPodEventsPath_SelectsTheEventsOfOnePod(t *testing.T) {
	assert.Equal(t, "/api/v1/namespaces/mitstack-runners/events?fieldSelector=involvedObject.name%3Dcheck-x",
		podEventsPath("check-x"), "the pod's events")
}

func TestJudgeJobPod_NamesEachContainerThatDidNotEndWell(t *testing.T) {
	for name, c := range map[string]struct{ old, new, want string }{
		"a failed copy":                  {`"init-dind-externals","state":{"terminated":{"exitCode":0`, `"init-dind-externals","state":{"terminated":{"exitCode":1`, "init-dind-externals exited 1"},
		"a runner Docker never answered": {`"runner","state":{"terminated":{"exitCode":0`, `"runner","state":{"terminated":{"exitCode":1`, "runner exited 1"},
	} {
		t.Run(name, func(t *testing.T) {
			raw := string(bytes.Replace([]byte(startedPod), []byte(c.old), []byte(c.new), 1))
			require.NotEqual(t, startedPod, raw, "the case changes the pod")

			_, err := judgeJobPod(podFrom(t, raw))

			assert.ErrorContains(t, err, c.want, "the pod's verdict")
		})
	}
}

// sidecarPod is a placed job pod whose Docker daemon runs as a sidecar, given the daemon's and the runner's statuses.
func sidecarPod(t *testing.T, dind, runner string) jobPod {
	t.Helper()
	return podFrom(t, fmt.Sprintf(`{"metadata":{"name":"check-x"},"spec":{"nodeName":"worker-1","initContainers":[
		{"name":"dind","resources":{"limits":{"cpu":"1400m"}},"startupProbe":{"periodSeconds":1}}]},
		"status":{"initContainerStatuses":[%s],"containerStatuses":[%s]}}`, dind, runner))
}

func TestJudgeJobPod_ReadsARunningDaemonAsReadyOnceTheRunnerStarted(t *testing.T) {
	pod := sidecarPod(t, `{"name":"dind","started":true,"state":{"running":{"startedAt":"2026-12-11T18:00:04Z"}}}`,
		`{"name":"runner","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-11T18:00:06Z","finishedAt":"2026-12-11T18:00:07Z"}}}`)

	lines, err := judgeJobPod(pod)

	require.NoError(t, err, "a pod whose runner ended well")
	assert.Equal(t, []string{"job pod check-x on worker-1",
		"dind: CPU limit 1400m, probed every 1s, ready and the runner started 2s after it started"}, lines, "the pod's start")
}

func TestJudgeJobPod_SaysARunningDaemonWhoseProbeNeverPassedNeverBecameReady(t *testing.T) {
	pod := sidecarPod(t, `{"name":"dind","started":false,"state":{"running":{"startedAt":"2026-12-11T18:00:04Z"}}}`,
		`{"name":"runner","state":{"waiting":{"reason":"PodInitializing"}}}`)

	_, err := judgeJobPod(pod)

	assert.EqualError(t, err, "dind never became ready, so the runner never ran", "the pod's verdict")
}

func TestJudgeJobPod_QuotesWhyTheDaemonNeverStarted(t *testing.T) {
	pod := sidecarPod(t, `{"name":"dind","state":{"waiting":{"reason":"ErrImagePull","message":"pull refused"}}}`,
		`{"name":"runner","state":{"waiting":{"reason":"PodInitializing"}}}`)

	_, err := judgeJobPod(pod)

	assert.EqualError(t, err, "dind never started: ErrImagePull: pull refused", "the pod's verdict")
}

func TestJudgeJobPod_QuotesWhyTheRunnerNeverStartedBesideAReadyDaemon(t *testing.T) {
	pod := sidecarPod(t, `{"name":"dind","started":true,"state":{"running":{"startedAt":"2026-12-11T18:00:04Z"}}}`,
		`{"name":"runner","state":{"waiting":{"reason":"ErrImagePull","message":"pull refused"}}}`)

	_, err := judgeJobPod(pod)

	assert.EqualError(t, err, "runner never started: ErrImagePull: pull refused", "the pod's verdict")
}

func TestPodEventLines_TimesAnEventWithNoLastTimestampByItsEventTime(t *testing.T) {
	var events podEvents
	require.NoError(t, json.Unmarshal([]byte(`{"items":[
		{"eventTime":"2026-12-11T18:55:04.123456Z","lastTimestamp":null,"type":"Warning","reason":"FailedScheduling","message":"0/4 nodes are available"},
		{"lastTimestamp":"2026-12-11T18:53:42Z","type":"Normal","reason":"Scheduled","message":"assigned to worker-1"}]}`), &events), "the events")

	assert.Equal(t, []string{"event 2026-12-11T18:53:42Z Normal Scheduled: assigned to worker-1",
		"event 2026-12-11T18:55:04Z Warning FailedScheduling: 0/4 nodes are available"}, podEventLines(events), "the pod's events")
}

// fakeKube answers the calls of the runner check as a cluster whose every check pod ends well, and logs each call.
type fakeKube struct {
	mu    sync.Mutex
	calls []string
}

func (f *fakeKube) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.calls = append(f.calls, r.Method+" "+r.URL.RequestURI())
	f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Query().Get("watch") == "true":
		fmt.Fprint(w, `{"type":"MODIFIED","object":{"status":{"conditions":[{"type":"Complete","status":"True"}]}}}`)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/autoscalingrunnersets/mit7286"):
		fmt.Fprint(w, `{"spec":{"template":{"spec":{"containers":[{"name":"runner","image":"r"}]}}}}`)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
		fmt.Fprint(w, `{"items":[`+startedPod+`]}`)
	default:
		fmt.Fprint(w, `{}`)
	}
}

func TestCheckRunners_DeletesOnlyTheRunsOwnEarlierJobsBeforeItStartsAny(t *testing.T) {
	fake := &fakeKube{}
	server := httptest.NewServer(fake)
	defer server.Close()

	err := checkRunners(context.Background(), inputs{label: "mit7286"}, &access{kube: server.Client(), base: server.URL})

	require.NoError(t, err, "a check whose every pod ended well")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	var deletes, posts []string
	for _, call := range fake.calls {
		switch {
		case strings.HasPrefix(call, http.MethodDelete+" "):
			deletes = append(deletes, call)
		case strings.HasPrefix(call, http.MethodPost+" "):
			posts = append(posts, call)
		}
	}
	require.NotEmpty(t, fake.calls, "the check's calls")
	assert.Equal(t, "DELETE "+earlierRunnerChecks("mit7286"), fake.calls[0], "the first call")
	assert.Equal(t, []string{"DELETE " + earlierRunnerChecks("mit7286")}, deletes, "every delete")
	assert.Len(t, posts, runnerCheckPods, "the Jobs started")
}
