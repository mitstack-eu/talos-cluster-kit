package report_test

// A step that waits on a node report asks for one, and the Jobs that answer it run what the report's CronJobs run.

import (
	"fmt"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const bootingGateway = "10.0.0.248"

var (
	askedAt     = time.Date(2026, 10, 23, 15, 45, 0, 0, time.UTC)
	bootingAsk  = report.Ask{At: askedAt, Gateways: map[string]report.Window{bootingGateway: {From: askedAt.Add(-time.Minute), Until: askedAt.Add(76 * time.Minute)}}}
	askedLimits = map[string]time.Time{"asked": askedAt.Add(report.Interval), "serving": bootingAsk.Gateways[bootingGateway].Until}
	releaseAsk  = report.Ask{Release: &report.ReleaseWait{Window: report.Window{From: askedAt, Until: askedAt.Add(report.ReleaseLimit)},
		Markers: map[string]string{"component-cilium": "component-cilium-0123456789ab", "component-istiod": "component-istiod-0123456789ab"}}}
)

func renderedAsk(t *testing.T, ask report.Ask) []map[string]any {
	t.Helper()
	rendered, err := ask.Manifests(manifests(t, reportURL))
	require.NoError(t, err)
	return testutil.Documents(t, rendered)
}

// askedJob is the one Job of docs whose name starts with prefix, and its container.
func askedJob(t *testing.T, docs []map[string]any, prefix string) (map[string]any, map[string]any) {
	t.Helper()
	jobs := slices.DeleteFunc(testutil.Kind(docs, "Job"), func(job map[string]any) bool {
		return !strings.HasPrefix(testutil.Field(t, job, "metadata", "name").(string), prefix)
	})
	require.Len(t, jobs, 1, "the Jobs named %s", prefix)
	return jobs[0], testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0").(map[string]any)
}

func TestAsk_RunsEachCronJobsPodOnceWithinTheStepsLimitAndKeepsNoFailedJobInArgoCDsHealth(t *testing.T) {
	docs := slices.Concat(renderedAsk(t, bootingAsk), renderedAsk(t, releaseAsk))

	require.Len(t, testutil.Kind(docs, "Job"), 5, "a probe and a report for the step and for the gateway that boots, and a report for the release")
	for _, tc := range []struct {
		name, wait string
		limit      time.Duration
	}{
		{"mitstack-mesh-probe", "asked", report.Interval},
		{"mitstack-node-report", "asked", report.Interval},
		{"mitstack-mesh-probe", "serving", 77 * time.Minute},
		{"mitstack-node-report", "serving", 77 * time.Minute},
		{"mitstack-node-report", "release", time.Hour},
	} {
		cron, _, runs := cronJob(t, manifests(t, reportURL), tc.name)
		job, container := askedJob(t, docs, tc.name+"-"+tc.wait+"-")
		template := testutil.Field(t, cron, "spec", "jobTemplate")
		assert.Equal(t, testutil.Field(t, cron, "metadata", "namespace"), testutil.Field(t, job, "metadata", "namespace"))
		assert.Equal(t, "true", testutil.Field(t, job, "metadata", "annotations", "argocd.argoproj.io/ignore-healthcheck"))
		assert.Nil(t, testutil.Field(t, job, "spec", "ttlSecondsAfterFinished"), "a Job the cluster deletes would be created and run again")
		assert.Equal(t, int(tc.limit.Seconds())+testutil.Field(t, template, "spec", "activeDeadlineSeconds").(int), testutil.Field(t, job, "spec", "activeDeadlineSeconds"))
		assert.Equal(t, testutil.Field(t, runs, "command"), container["command"].([]any)[4:], "the command the Job runs once its wait ends")
		for name, value := range testutil.ContainerEnv(t, runs) {
			assert.Equal(t, value, testutil.ContainerEnv(t, container)[name], "the variable %s", name)
		}
		container["command"], container["env"] = testutil.Field(t, runs, "command"), testutil.Field(t, runs, "env")
		assert.Equal(t, testutil.Field(t, template, "spec", "template"), testutil.Field(t, job, "spec", "template"), "the rest of the pod")
	}
}

func TestAsk_ALaterStepKeepsTheJobsOfAGatewayStillAwaitedAndReplacesTheEarlierStepsOwn(t *testing.T) {
	first := renderedAsk(t, bootingAsk)
	stream, err := bootingAsk.Manifests(manifests(t, reportURL))
	require.NoError(t, err)
	later, err := report.ReadAsk(stream)
	require.NoError(t, err)
	assert.Equal(t, bootingAsk, later, "the ask its own file reads back as")
	later.At = askedAt.Add(time.Second)

	second := renderedAsk(t, later)

	for _, name := range []string{"mitstack-mesh-probe", "mitstack-node-report"} {
		kept, _ := askedJob(t, first, name+"-serving-")
		still, _ := askedJob(t, second, name+"-serving-")
		assert.Equal(t, kept, still, "the Job that waits on the gateway")
		replaced, _ := askedJob(t, first, name+"-asked-")
		by, _ := askedJob(t, second, name+"-asked-")
		assert.NotEqual(t, testutil.RefOf(t, replaced), testutil.RefOf(t, by), "a finished Job of the same name would never run again")
	}
}

func TestAsk_RetriesTheWaitOfAReportButNeverAReportThatRan(t *testing.T) {
	for prefix, ask := range map[string]report.Ask{"mitstack-node-report-asked-": bootingAsk, "mitstack-node-report-release-": releaseAsk} {
		job, _ := askedJob(t, renderedAsk(t, ask), prefix)

		assert.Equal(t, 3, testutil.Field(t, job, "spec", "backoffLimit"), prefix)
		assert.Equal(t, []any{map[string]any{"action": "FailJob", "onExitCodes": map[string]any{"operator": "In", "values": []any{1}}}},
			testutil.Field(t, job, "spec", "podFailurePolicy", "rules"), "a second run of %s would send a second report", prefix)
	}
}

func TestAsk_ALaterStepCarriesOverOnlyWhatIsStillAwaited(t *testing.T) {
	next := report.Ask{Gateways: map[string]report.Window{"10.0.1.248": {From: askedAt, Until: askedLimits["serving"]}}}

	within := next.Beside(bootingAsk, askedLimits["asked"].Add(-time.Second))
	past := next.Beside(bootingAsk, askedLimits["asked"])
	overdue := next.Beside(bootingAsk, askedLimits["serving"])

	assert.Equal(t, askedAt, within.At)
	assert.Len(t, within.Gateways, 2)
	assert.Zero(t, past.At, "a five-minute report was made since")
	assert.Equal(t, next.Gateways, overdue.Gateways, "the first gateway ran past its deadline")
}

func TestAsk_GrantsTheReportOnlyTheWaitOnTheProbesConfigMapAndForAReleaseTheWatchOnArgoCDsApplications(t *testing.T) {
	probe := []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"configmaps"}, "resourceNames": []any{"mitstack-mesh-probe"}, "verbs": []any{"get", "list", "watch"}}}
	applications := []any{map[string]any{"apiGroups": []any{"argoproj.io"}, "resources": []any{"applications"}, "verbs": []any{"watch"}}}
	for name, grants := range map[string]map[string]any{"a step": {"kube-system": probe}, "a release": {"kube-system": probe, "argocd": applications}} {
		docs, granted := renderedAsk(t, map[string]report.Ask{"a step": bootingAsk, "a release": releaseAsk}[name]), map[string]any{}

		roles, bindings := testutil.Kind(docs, "Role"), testutil.Kind(docs, "RoleBinding")
		require.Len(t, docs, len(testutil.Kind(docs, "Job"))+len(roles)+len(bindings), "the documents of %s", name)
		require.True(t, len(roles) == len(grants) && len(bindings) == len(grants), "%s grants in %d Roles and %d bindings", name, len(roles), len(bindings))
		for i, role := range roles {
			namespace := testutil.Field(t, role, "metadata", "namespace").(string)
			granted[namespace] = role["rules"]
			assert.Equal(t, namespace, testutil.Field(t, bindings[i], "metadata", "namespace"), name)
			assert.Equal(t, map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": testutil.Field(t, role, "metadata", "name")}, bindings[i]["roleRef"])
			assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-node-report", "namespace": "mitstack-node"}}, bindings[i]["subjects"])
		}
		assert.Equal(t, grants, granted, "what %s grants by namespace", name)
	}
}

func TestAsk_KeepsAReleaseBesideALaterStepForAnHourUntilALaterReleaseTakesItsPlace(t *testing.T) {
	step, limit := report.Ask{At: askedAt}, releaseAsk.Release.Until
	next := report.Ask{Release: &report.ReleaseWait{Window: report.Window{From: askedAt.Add(time.Minute), Until: limit.Add(time.Minute)}, Markers: releaseAsk.Release.Markers}}

	assert.Equal(t, releaseAsk.Release, step.Beside(releaseAsk, limit.Add(-time.Second)).Release)
	assert.Nil(t, step.Beside(releaseAsk, limit).Release, "a release no step waits on any more")
	assert.Equal(t, next.Release, next.Beside(releaseAsk, askedAt.Add(time.Minute)).Release)
	first, _ := askedJob(t, renderedAsk(t, releaseAsk), "mitstack-node-report-release-")
	second, _ := askedJob(t, renderedAsk(t, next), "mitstack-node-report-release-")
	assert.NotEqual(t, testutil.RefOf(t, first), testutil.RefOf(t, second), "a finished Job of the same name would never run again")
}

func TestAsk_ReportsOnceEachApplicationOfTheReleaseIsAppliedAndEndsQuietlyAtItsLimit(t *testing.T) {
	limit := releaseAsk.Release.Until
	app := func(name, sync, health, phase, marker, listed string) string {
		return fmt.Sprintf(`'{"metadata":{"name":%q},"status":{"sync":{"status":%q},"health":{"status":%q},"operationState":{"phase":%q},"resources":[{"kind":"ConfigMap","name":%q,"status":%q}]}}'`,
			name, sync, health, phase, marker, listed)
	}
	const cilium, istiod, mark = "component-cilium", "component-istiod", "-0123456789ab"
	applied := func(name string) string { return app(name, "Synced", "Healthy", "Succeeded", name+mark, "Synced") }
	starting := app(istiod, "Synced", "Progressing", "Succeeded", istiod+mark, "Synced")
	// open keeps the watch open after its last event, as the API server does.
	const open = "; exec tail -f /dev/null"
	watch := []string{"kubectl get applications.argoproj.io -n argocd --watch -o json"}
	reported := slices.Concat(watch, []string{"cron-command .*"})
	for name, tc := range map[string]struct {
		events []string
		then   string
		run    askedRun
	}{
		"every Application is applied":                     {[]string{applied(cilium), applied(istiod)}, open, askedRun{askedAt, askedAt, "", reported, 0}},
		"the last Application is applied later":            {[]string{applied(cilium), starting, applied(istiod)}, open, askedRun{askedAt, askedAt, "", reported, 0}},
		"an Application applied before is starting again":  {[]string{applied(istiod), starting, applied(cilium)}, "", askedRun{askedAt, askedAt, "", watch, 75}},
		"an Application is out of sync":                    {[]string{applied(cilium), app(istiod, "OutOfSync", "Healthy", "Succeeded", istiod+mark, "Synced")}, "", askedRun{askedAt, askedAt, "", watch, 75}},
		"an Application still syncs":                       {[]string{applied(cilium), app(istiod, "Synced", "Healthy", "Running", istiod+mark, "Synced")}, "", askedRun{askedAt, askedAt, "", watch, 75}},
		"an Application lists an earlier release's marker": {[]string{applied(cilium), app(istiod, "Synced", "Healthy", "Succeeded", istiod+"-ba9876543210", "Synced")}, "", askedRun{askedAt, askedAt, "", watch, 75}},
		"an Application's marker is out of sync":           {[]string{applied(cilium), app(istiod, "Synced", "Healthy", "Succeeded", istiod+mark, "OutOfSync")}, "", askedRun{askedAt, askedAt, "", watch, 75}},
		"an Application is missing":                        {[]string{applied(cilium)}, "", askedRun{askedAt, askedAt, "", watch, 75}},
		"the release is not applied by the limit":          {[]string{applied(cilium), starting}, "", askedRun{askedAt, limit, "", watch, 0}},
		"it starts at the limit":                           {nil, "", askedRun{limit, limit, "", nil, 0}},
		"the report fails, which may be after it was sent": {[]string{applied(cilium), applied(istiod)}, open, askedRun{askedAt, askedAt, "exit 2", reported, 1}},
	} {
		t.Run(name, func(t *testing.T) {
			_, container := askedJob(t, renderedAsk(t, releaseAsk), "mitstack-node-report-release-")

			assertRuns(t, container, map[string]string{"kubectl": `printf '%s\n' ` + strings.Join(tc.events, " ") + tc.then}, tc.run)
		})
	}
}

func TestAsk_RendersNothingForAComponentThatHoldsNoNodeReport(t *testing.T) {
	rendered, err := bootingAsk.Manifests([]byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: other\n"))

	require.NoError(t, err)
	assert.Empty(t, rendered)
}

func TestAsk_EachJobActsOnceItsWaitEndsAndEndsQuietlyAtItsLimit(t *testing.T) {
	limit := askedLimits["serving"]
	mark := `kubectl patch configmap mitstack-mesh-probe -n kube-system --type merge --patch \{"data":\{"served-10-0-0-248":"` + strconv.FormatInt(limit.Unix(), 10) + `"\}\}`
	curl := func(host, address string) string {
		return fmt.Sprintf(`curl -q .*--connect-to ::%s: --max-time 5 --retry \d+ --retry-delay 10 --retry-all-errors --retry-max-time 4560 https://%s/v2/`, address, host)
	}
	wait := `kubectl wait configmap/mitstack-mesh-probe -n kube-system --for=jsonpath=\{\.data\.served-10-0-0-248\}=` + strconv.FormatInt(limit.Unix(), 10) + ` --timeout=4560s`
	const probe, reports = "mitstack-mesh-probe-serving-", "mitstack-node-report-serving-"
	for name, tc := range map[string]struct {
		job, wait string
		env       []string
		run       askedRun
	}{
		"a gateway answers":                                  {probe, "", nil, askedRun{askedAt, askedAt, "", []string{curl("10.0.0.248", "10.0.0.248"), "cron-command .*", mark}, 0}},
		"a standby answers under its gateway's name":         {probe, "", []string{"GATEWAYS=10.0.0.2 10.0.0.248@10.0.0.2:443"}, askedRun{askedAt, askedAt, "", []string{curl("10.0.0.2:443", "10.0.0.248"), "cron-command .*", mark}, 0}},
		"a gateway never answers":                            {probe, "exit 28", nil, askedRun{askedAt, limit, "", []string{curl("10.0.0.248", "10.0.0.248")}, 0}},
		"the check of a gateway ends before its limit":       {probe, "exit 35", nil, askedRun{askedAt, askedAt, "", []string{curl("10.0.0.248", "10.0.0.248")}, 35}},
		"the probe reads no such gateway":                    {probe, "", []string{"GATEWAYS=10.0.0.2"}, askedRun{askedAt, askedAt, "", nil, 0}},
		"a probe starts at its limit":                        {probe, "", nil, askedRun{limit, limit, "", nil, 0}},
		"the probe marked its result":                        {reports, "", nil, askedRun{askedAt, askedAt, "", []string{wait, "cron-command .*"}, 0}},
		"the probe never marks a result":                     {reports, "exit 1", nil, askedRun{askedAt, limit, "", []string{wait}, 0}},
		"the wait on the probe's mark ends before its limit": {reports, "exit 1", nil, askedRun{askedAt, askedAt, "", []string{wait}, 75}},
		"the report fails, which may be after it was sent":   {reports, "", nil, askedRun{askedAt, askedAt, "exit 2", []string{wait, "cron-command .*"}, 1}},
		"a report starts at its limit":                       {reports, "", nil, askedRun{limit, limit, "", nil, 0}},
	} {
		t.Run(name, func(t *testing.T) {
			_, container := askedJob(t, renderedAsk(t, bootingAsk), tc.job)
			env := append([]string{"GATEWAYS=10.0.0.2 10.0.0.248", "POD_NAMESPACE=kube-system"}, tc.env...)

			assertRuns(t, container, map[string]string{"curl": tc.wait, "kubectl": tc.wait}, tc.run, env...)
		})
	}
}

// askedRun is one run of an asked Job's script, which reads the clock at started first, and at read after its wait.
type askedRun struct {
	started, read time.Time
	command       string
	calls         []string
	exits         int
}

// assertRuns runs container's script on tools and env, and checks each call it makes but date's and how it ends.
func assertRuns(t *testing.T, container map[string]any, tools map[string]string, run askedRun, env ...string) {
	t.Helper()
	tools["cron-command"] = run.command
	tools["date"] = fmt.Sprintf(`if [ -e %[1]s ]; then echo %[3]d; else touch %[1]s; echo %[2]d; fi`, filepath.Join(t.TempDir(), "read"), run.started.Unix(), run.read.Unix())
	on := testutil.NewTools(t, tools)
	on.AddImageJq(t)
	for name, value := range testutil.ContainerEnv(t, container) {
		env = append([]string{name + "=" + value}, env...)
	}
	out, err := testutil.RunBash(t, testutil.KubeletCommand(t, container)[2], on.Env(env...), "cron-command")
	var exit *exec.ExitError
	if run.exits == 0 {
		require.NoError(t, err, out)
	} else if assert.ErrorAs(t, err, &exit, out) {
		assert.Equal(t, run.exits, exit.ExitCode(), out)
	}
	calls := slices.DeleteFunc(on.Calls(t), func(call string) bool { return strings.HasPrefix(call, "date ") })
	require.Len(t, calls, len(run.calls), "the calls %v\n%s", calls, out)
	for i, want := range run.calls {
		assert.Regexp(t, "^"+want+"$", calls[i])
	}
}
