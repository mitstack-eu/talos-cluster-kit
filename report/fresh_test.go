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
	docs := renderedAsk(t, bootingAsk)

	require.Len(t, testutil.Kind(docs, "Job"), 4, "a probe and a report for the step, and for the gateway that boots")
	for wait, limit := range askedLimits {
		for _, name := range []string{"mitstack-mesh-probe", "mitstack-node-report"} {
			cron, _, runs := cronJob(t, manifests(t, reportURL), name)
			job, container := askedJob(t, docs, name+"-"+wait+"-")
			from, template := askedAt, testutil.Field(t, cron, "spec", "jobTemplate")
			if wait == "serving" {
				from = bootingAsk.Gateways[bootingGateway].From
			}
			assert.Equal(t, testutil.Field(t, cron, "metadata", "namespace"), testutil.Field(t, job, "metadata", "namespace"))
			assert.Equal(t, "true", testutil.Field(t, job, "metadata", "annotations", "argocd.argoproj.io/ignore-healthcheck"))
			assert.Nil(t, testutil.Field(t, job, "spec", "ttlSecondsAfterFinished"), "a Job the cluster deletes would be created and run again")
			assert.Equal(t, int(limit.Sub(from).Seconds())+testutil.Field(t, template, "spec", "activeDeadlineSeconds").(int), testutil.Field(t, job, "spec", "activeDeadlineSeconds"))
			assert.Equal(t, testutil.Field(t, runs, "command"), container["command"].([]any)[4:], "the command the Job runs once its wait ends")
			for name, value := range testutil.ContainerEnv(t, runs) {
				assert.Equal(t, value, testutil.ContainerEnv(t, container)[name], "the variable %s", name)
			}
			container["command"], container["env"] = testutil.Field(t, runs, "command"), testutil.Field(t, runs, "env")
			assert.Equal(t, testutil.Field(t, template, "spec", "template"), testutil.Field(t, job, "spec", "template"), "the rest of the pod")
		}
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
	job, _ := askedJob(t, renderedAsk(t, bootingAsk), "mitstack-node-report-asked-")

	assert.Equal(t, 3, testutil.Field(t, job, "spec", "backoffLimit"))
	assert.Equal(t, []any{map[string]any{"action": "FailJob", "onExitCodes": map[string]any{"operator": "In", "values": []any{1}}}},
		testutil.Field(t, job, "spec", "podFailurePolicy", "rules"), "a second run would send a second report")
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

func TestAsk_GrantsTheReportOnlyTheWaitOnTheProbesOwnConfigMap(t *testing.T) {
	docs := renderedAsk(t, bootingAsk)

	roles, bindings := testutil.Kind(docs, "Role"), testutil.Kind(docs, "RoleBinding")
	require.Len(t, docs, 4+len(roles)+len(bindings), "the ask's documents")
	require.Len(t, roles, 1)
	require.Len(t, bindings, 1)
	assert.Equal(t, []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"configmaps"}, "resourceNames": []any{"mitstack-mesh-probe"},
		"verbs": []any{"get", "list", "watch"}}}, roles[0]["rules"])
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-node-report", "namespace": "mitstack-node"}}, bindings[0]["subjects"])
}

func TestAsk_RunsOneReportForAReleaseWithinAnHourAndNeverAgainOnceItRan(t *testing.T) {
	cron, _, runs := cronJob(t, manifests(t, reportURL), "mitstack-node-report")

	docs := renderedAsk(t, releaseAsk)

	require.Len(t, testutil.Kind(docs, "Job"), 1, "the Jobs of a release")
	job, container := askedJob(t, docs, "mitstack-node-report-release-")
	assert.Equal(t, 3600+testutil.Field(t, cron, "spec", "jobTemplate", "spec", "activeDeadlineSeconds").(int), testutil.Field(t, job, "spec", "activeDeadlineSeconds"))
	assert.Nil(t, testutil.Field(t, job, "spec", "ttlSecondsAfterFinished"), "a Job the cluster deletes would be created and run again")
	assert.Equal(t, []any{map[string]any{"action": "FailJob", "onExitCodes": map[string]any{"operator": "In", "values": []any{1}}}},
		testutil.Field(t, job, "spec", "podFailurePolicy", "rules"), "a second run would send a second report")
	assert.Equal(t, "true", testutil.Field(t, job, "metadata", "annotations", "argocd.argoproj.io/ignore-healthcheck"))
	assert.Equal(t, testutil.Field(t, runs, "command"), container["command"].([]any)[4:], "the command the Job runs once its wait ends")
	assert.JSONEq(t, `{"component-cilium":"component-cilium-0123456789ab","component-istiod":"component-istiod-0123456789ab"}`,
		testutil.ContainerEnv(t, container)["ASK_APPLICATIONS"], "the marker each Application must list")
}

func TestAsk_GrantsTheReportTheWatchOnArgoCDsApplicationsOnlyInARequestThatHoldsARelease(t *testing.T) {
	inArgoCD := func(docs []map[string]any, kind string) []map[string]any {
		return slices.DeleteFunc(testutil.Kind(docs, kind), func(doc map[string]any) bool {
			return testutil.Field(t, doc, "metadata", "namespace") != "argocd"
		})
	}
	docs, without := renderedAsk(t, releaseAsk), renderedAsk(t, bootingAsk)

	roles, bindings := inArgoCD(docs, "Role"), inArgoCD(docs, "RoleBinding")
	require.Len(t, roles, 1)
	require.Len(t, bindings, 1)
	assert.Equal(t, []any{map[string]any{"apiGroups": []any{"argoproj.io"}, "resources": []any{"applications"}, "verbs": []any{"watch"}}}, roles[0]["rules"])
	assert.Equal(t, map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": testutil.Field(t, roles[0], "metadata", "name")}, bindings[0]["roleRef"])
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-node-report", "namespace": "mitstack-node"}}, bindings[0]["subjects"])
	assert.Len(t, docs, 1+2+2, "the ask's documents: its Job, and a Role and its binding in each of the two namespaces")
	assert.Empty(t, slices.Concat(inArgoCD(without, "Role"), inArgoCD(without, "RoleBinding")), "what an ask for no release grants in Argo CD's namespace")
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
		events        []string
		then          string
		started, read time.Time
		command       string
		calls         []string
		exits         int
	}{
		"every Application is applied":                     {events: []string{applied(cilium), applied(istiod)}, then: open, started: askedAt, read: askedAt, calls: reported},
		"the last Application is applied later":            {events: []string{applied(cilium), starting, applied(istiod)}, then: open, started: askedAt, read: askedAt, calls: reported},
		"an Application applied before is starting again":  {events: []string{applied(istiod), starting, applied(cilium)}, started: askedAt, read: askedAt, calls: watch, exits: 75},
		"an Application is out of sync":                    {events: []string{applied(cilium), app(istiod, "OutOfSync", "Healthy", "Succeeded", istiod+mark, "Synced")}, started: askedAt, read: askedAt, calls: watch, exits: 75},
		"an Application still syncs":                       {events: []string{applied(cilium), app(istiod, "Synced", "Healthy", "Running", istiod+mark, "Synced")}, started: askedAt, read: askedAt, calls: watch, exits: 75},
		"an Application lists an earlier release's marker": {events: []string{applied(cilium), app(istiod, "Synced", "Healthy", "Succeeded", istiod+"-ba9876543210", "Synced")}, started: askedAt, read: askedAt, calls: watch, exits: 75},
		"an Application's marker is out of sync":           {events: []string{applied(cilium), app(istiod, "Synced", "Healthy", "Succeeded", istiod+mark, "OutOfSync")}, started: askedAt, read: askedAt, calls: watch, exits: 75},
		"an Application is missing":                        {events: []string{applied(cilium)}, started: askedAt, read: askedAt, calls: watch, exits: 75},
		"the release is not applied by the limit":          {events: []string{applied(cilium), starting}, started: askedAt, read: limit, calls: watch},
		"it starts at the limit":                           {started: limit, read: limit},
		"the report fails, which may be after it was sent": {events: []string{applied(cilium), applied(istiod)}, then: open, started: askedAt, read: askedAt, command: "exit 2", calls: reported, exits: 1},
	} {
		t.Run(name, func(t *testing.T) {
			_, container := askedJob(t, renderedAsk(t, releaseAsk), "mitstack-node-report-release-")
			clock := filepath.Join(t.TempDir(), "read")
			tools := testutil.NewTools(t, map[string]string{"kubectl": `printf '%s\n' ` + strings.Join(tc.events, " ") + tc.then, "cron-command": tc.command,
				"date": fmt.Sprintf(`if [ -e %[1]s ]; then echo %[3]d; else touch %[1]s; echo %[2]d; fi`, clock, tc.started.Unix(), tc.read.Unix())})
			tools.AddImageJq(t)
			var env []string
			for name, value := range testutil.ContainerEnv(t, container) {
				env = append(env, name+"="+value)
			}

			out, err := testutil.RunBash(t, testutil.KubeletCommand(t, container)[2], tools.Env(env...), "cron-command")

			var exit *exec.ExitError
			if tc.exits == 0 {
				require.NoError(t, err, out)
			} else if assert.ErrorAs(t, err, &exit, out) {
				assert.Equal(t, tc.exits, exit.ExitCode(), out)
			}
			calls := slices.DeleteFunc(tools.Calls(t), func(call string) bool { return strings.HasPrefix(call, "date ") })
			require.Len(t, calls, len(tc.calls), "the calls %v\n%s", calls, out)
			for i, want := range tc.calls {
				assert.Regexp(t, "^"+want+"$", calls[i])
			}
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
		// started and then are when the script reads the clock first, and after its wait.
		started, then time.Time
		calls         []string
		command       string
		exits         int
	}{
		"a gateway answers":                                  {job: probe, started: askedAt, then: askedAt, calls: []string{curl("10.0.0.248", "10.0.0.248"), "cron-command .*", mark}},
		"a standby answers under its gateway's name":         {job: probe, env: []string{"GATEWAYS=10.0.0.2 10.0.0.248@10.0.0.2:443"}, started: askedAt, then: askedAt, calls: []string{curl("10.0.0.2:443", "10.0.0.248"), "cron-command .*", mark}},
		"a gateway never answers":                            {job: probe, wait: "exit 28", started: askedAt, then: limit, calls: []string{curl("10.0.0.248", "10.0.0.248")}},
		"the check of a gateway ends before its limit":       {job: probe, wait: "exit 35", started: askedAt, then: askedAt, calls: []string{curl("10.0.0.248", "10.0.0.248")}, exits: 35},
		"the probe reads no such gateway":                    {job: probe, env: []string{"GATEWAYS=10.0.0.2"}, started: askedAt, then: askedAt},
		"a probe starts at its limit":                        {job: probe, started: limit, then: limit},
		"the probe marked its result":                        {job: reports, started: askedAt, then: askedAt, calls: []string{wait, "cron-command .*"}},
		"the probe never marks a result":                     {job: reports, wait: "exit 1", started: askedAt, then: limit, calls: []string{wait}},
		"the wait on the probe's mark ends before its limit": {job: reports, wait: "exit 1", started: askedAt, then: askedAt, calls: []string{wait}, exits: 75},
		"the report fails, which may be after it was sent":   {job: reports, started: askedAt, then: askedAt, calls: []string{wait, "cron-command .*"}, command: "exit 2", exits: 1},
		"a report starts at its limit":                       {job: reports, started: limit, then: limit},
	} {
		t.Run(name, func(t *testing.T) {
			_, container := askedJob(t, renderedAsk(t, bootingAsk), tc.job)
			read := filepath.Join(t.TempDir(), "read")
			tools := testutil.NewTools(t, map[string]string{"curl": tc.wait, "kubectl": tc.wait, "cron-command": tc.command,
				"date": fmt.Sprintf(`if [ -e %[1]s ]; then echo %[3]d; else touch %[1]s; echo %[2]d; fi`, read, tc.started.Unix(), tc.then.Unix())})
			env := []string{"GATEWAYS=10.0.0.2 10.0.0.248"}
			for name, value := range testutil.ContainerEnv(t, container) {
				if name != "GATEWAYS" && name != "POD_NAMESPACE" {
					env = append(env, name+"="+value)
				}
			}

			out, err := testutil.RunBash(t, testutil.KubeletCommand(t, container)[2], tools.Env(slices.Concat(env, []string{"POD_NAMESPACE=kube-system"}, tc.env)...), "cron-command")

			var exit *exec.ExitError
			if tc.exits == 0 {
				require.NoError(t, err, out)
			} else if assert.ErrorAs(t, err, &exit, out) {
				assert.Equal(t, tc.exits, exit.ExitCode(), out)
			}
			calls := slices.DeleteFunc(tools.Calls(t), func(call string) bool { return strings.HasPrefix(call, "date ") })
			require.Len(t, calls, len(tc.calls), "the calls %v\n%s", calls, out)
			for i, want := range tc.calls {
				assert.Regexp(t, "^"+want+"$", calls[i])
			}
		})
	}
}
