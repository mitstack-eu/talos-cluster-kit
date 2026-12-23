package report_test

// securityscan_test.go pins the scan CronJob that runs kube-bench and kubescape and keeps their summaries for the report.

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const scanAt = "echo 2026-11-07T03:17:00Z"

// kubescapeWriting is a fake kubescape that writes testdata/scan/kubescape.json where its --output names.
const kubescapeWriting = `while [ $# -gt 0 ]; do if [ "$1" = --output ]; then cp testdata/scan/kubescape.json "$2"; fi; shift; done`

type scanRun struct {
	tools  *testutil.Tools
	config string
	data   map[string]string
	out    string
	err    error
}

// summary is one summary the scan patched into its ConfigMap, decoded.
func (r scanRun) summary(t *testing.T, key string) map[string]any {
	t.Helper()
	var s map[string]any
	require.NoError(t, json.Unmarshal([]byte(r.data[key]), &s), "%s: %q", key, r.data[key])
	return s
}

func runScan(t *testing.T, fakes map[string]string) scanRun {
	t.Helper()
	patch := filepath.Join(t.TempDir(), "patch.json")
	all := map[string]string{"date": scanAt, "kubectl": `cp "${@: -1}" ` + patch, "process-list": "",
		"kube-bench": "cat testdata/scan/kube-bench.json", "kubescape": kubescapeWriting}
	maps.Copy(all, fakes)
	tools := testutil.NewTools(t, all)
	tools.AddImageJq(t)
	script, env := renderedScript(t, reportURL, "mitstack-security-scan")
	reader := testutil.ContainerEnv(t, testutil.Item(t, scanPod(t), "processes", "initContainers"))
	bench := testutil.ContainerEnv(t, testutil.Item(t, scanPod(t), "kube-bench", "initContainers"))
	results, config := "SCAN_RESULTS="+t.TempDir(), testutil.KubeBenchConfig(t)

	readerOut, readerErr := testutil.RunBash(t, script, tools.Env(results, "SCAN_PROCESSES="+reader["SCAN_PROCESSES"], "HOST_IP=10.0.0.6"), "processes")
	require.NoError(t, readerErr, "the reader's step keeps a failure for kube-bench's summary: %s", readerOut)
	benchOut, benchErr := testutil.RunBash(t, script, tools.Env(results, "SCAN_BENCH_CONFIG="+config, "SCAN_PROCESSES="+bench["SCAN_PROCESSES"],
		"SCAN_BENCH_VERSION="+bench["SCAN_BENCH_VERSION"]), "bench")
	require.NoError(t, benchErr, "kube-bench's step keeps a failure in its summary, so kubescape still runs: %s", benchOut)
	out, err := testutil.RunBash(t, script, tools.Env(results, "SCAN_CONFIGMAP="+env["SCAN_CONFIGMAP"], "KUBESCAPE_ARTIFACTS=testdata/scan",
		"KUBESCAPE_CONTROLS_VERSION="+env["KUBESCAPE_CONTROLS_VERSION"]))
	run := scanRun{tools: tools, config: config, out: out, err: err}
	var written struct{ Data map[string]string }
	data, readErr := os.ReadFile(patch)
	require.NoError(t, readErr, "the scan patched its ConfigMap: %s", out)
	require.NoError(t, json.Unmarshal(data, &written))
	run.data = written.Data
	return run
}

func TestSecurityScan_RunsKubeBenchOnTheTalosBenchmarkAndKubescapeOnNSAAndPatchesBothSummariesIntoItsConfigMap(t *testing.T) {
	run := runScan(t, nil)
	require.NoError(t, run.err, run.out)

	calls := run.tools.Calls(t)
	assert.Equal(t, "process-list 10.0.0.6 /processes", calls[0], "the reader reads its own node's process list before kube-bench runs")
	assert.Regexp(t, `(?m)^kube-bench run --config-dir \S+ --benchmark cis-1.10 --targets master,etcd,controlplane,node,policies --json$`,
		strings.Join(calls, "\n"), "the benchmark Sidero documents for Talos, since kube-bench's version mapping picks none for Talos")
	for _, call := range calls {
		if strings.HasPrefix(call, "kubescape ") {
			assert.Regexp(t, `^kubescape scan framework nsa --use-from testdata/scan/nsa --controls-config \S+/inputs\.json `+
				`--exceptions \S+/exceptions\.json --host-scan=false --format json --output \S+/kubescape\.json --cache-dir \S+$`, call,
				"an empty exception list, since only the platform may exempt a finding, and no host sensor")
		}
	}
	assert.Regexp(t, `^kubectl patch configmap mitstack-security-scans -n kube-system --type merge --patch-file \S+$`, calls[len(calls)-1])

	assert.Equal(t, map[string]any{"tool": "kube-bench", "version": tools.Pin("KUBE_BENCH_VERSION"), "startedAt": "2026-11-07T03:17:00Z",
		"finishedAt": "2026-11-07T03:17:00Z", "profile": "cis-1.10",
		"totals": map[string]any{"pass": float64(69), "fail": float64(3), "warn": float64(46), "info": float64(14)},
		"failed": []any{
			map[string]any{"id": "1.1.9", "scored": true,
				"text": "Ensure that the Container Network Interface file permissions are set to 600 or more restrictive (Automated)"},
			map[string]any{"id": "1.1.10", "scored": true, "text": "Ensure that the Container Network Interface file ownership is set to root:root (Automated)"},
			map[string]any{"id": "1.2.30", "scored": true,
				"text": "Ensure that the --service-account-extend-token-expiration parameter is set to false (Automated)"},
		}}, run.summary(t, "kube-bench"))

	scan := run.summary(t, "kubescape")
	failed := scan["failed"].([]any)
	delete(scan, "failed")
	assert.Equal(t, map[string]any{"tool": "kubescape", "version": "v4.0.15", "startedAt": "2026-11-07T03:17:00Z",
		"finishedAt": "2026-11-07T03:17:00Z", "framework": "NSA", "controlsVersion": "v2.0.38",
		"failedControlsBySeverity": map[string]any{"criticalSeverity": float64(0), "highSeverity": float64(2), "mediumSeverity": float64(8),
			"lowSeverity": float64(1)}}, scan)
	var order []string
	for _, c := range failed {
		order = append(order, testutil.Field(t, c, "id").(string))
	}
	assert.Equal(t, []string{"C-0270", "C-0271", "C-0002", "C-0013", "C-0016", "C-0030", "C-0034", "C-0035", "C-0054", "C-0055", "C-0017"}, order,
		"every failed control, the most severe first, then by id")
	workload := func(name string) any {
		return map[string]any{"namespace": "kube-system", "kind": "Deployment", "name": name}
	}
	assert.Equal(t, map[string]any{"id": "C-0270", "name": testutil.Field(t, failed[0], "name"), "severity": "High", "failedResources": float64(3),
		"resources": []any{workload("coredns"), workload("local-path-provisioner"), workload("metrics-server")}}, failed[0])
	assert.Equal(t, []any{workload("local-path-provisioner"), workload("metrics-server")}, testutil.Field(t, failed[1], "resources"))
	assert.Equal(t, []any{}, testutil.Field(t, failed[2], "resources"), "a Medium control lists no workload")

	assert.Equal(t, map[string]any{"finishedAt": "2026-11-07T03:17:00Z", "exitStatus": float64(0), "output": "kube-bench: ran; kubescape: ran"}, run.summary(t, "last-run"))
}

func TestSecurityScan_KeepsAToolThatFailsAsAnErrorWithItsStderrRunsTheOtherAndExitsNonZero(t *testing.T) {
	run := runScan(t, map[string]string{"kube-bench": `echo 'unable to detect running programs for component "apiserver"' >&2; exit 1`})

	require.Error(t, run.err, "a failed tool fails the Job, so it runs again")
	assert.Equal(t, map[string]any{"tool": "kube-bench", "version": tools.Pin("KUBE_BENCH_VERSION"), "startedAt": "2026-11-07T03:17:00Z",
		"finishedAt": "2026-11-07T03:17:00Z", "profile": "cis-1.10",
		"error": "kube-bench exited 1: unable to detect running programs for component \"apiserver\"\n"}, run.summary(t, "kube-bench"))
	assert.NotContains(t, run.summary(t, "kubescape"), "error")
	assert.Equal(t, map[string]any{"finishedAt": "2026-11-07T03:17:00Z", "exitStatus": float64(1), "output": "kube-bench: failed; kubescape: ran"}, run.summary(t, "last-run"))
}

func TestSecurityScan_RunsNoKubeBenchAndKeepsWhyWhenTheReaderFindsAComponentsProcessMissing(t *testing.T) {
	run := runScan(t, map[string]string{"process-list": `echo '10.0.0.6 runs no etcd process, so no command line was written' >&2; exit 1`})

	require.Error(t, run.err, "a scan that judged no flag fails the Job, so it runs again")
	assert.Equal(t, map[string]any{"tool": "kube-bench", "version": tools.Pin("KUBE_BENCH_VERSION"), "startedAt": "2026-11-07T03:17:00Z",
		"finishedAt": "2026-11-07T03:17:00Z", "profile": "cis-1.10",
		"error": "kube-bench did not run, since process-list exited 1: 10.0.0.6 runs no etcd process, so no command line was written\n"},
		run.summary(t, "kube-bench"))
	assert.NotRegexp(t, `(?m)^kube-bench `, strings.Join(run.tools.Calls(t), "\n"), "kube-bench judges no default in place of a flag it could not read")
}

func TestSecurityScan_PointsEachAuditThatReadsAProcessAtItsComponentsCommandLineInTheReadersDirectory(t *testing.T) {
	readsProcess, readsFile := regexp.MustCompile(`\bps -`), regexp.MustCompile(`cat /processes/(\w+)`)
	given := filepath.Join(t.TempDir(), "cfg")
	run := runScan(t, map[string]string{"kube-bench": `cp -R "$3" ` + given + "\ncat testdata/scan/kube-bench.json"})
	require.NoError(t, run.err, run.out)

	read := map[string]int{}
	audits := testutil.KubeBenchAudits(t, given)
	for id, shipped := range testutil.KubeBenchAudits(t, run.config) {
		if !readsProcess.MatchString(shipped) {
			assert.Equal(t, shipped, audits[id], "check %s reads no process, so its audit stays as kube-bench ships it", id)
			continue
		}
		assert.NotRegexp(t, readsProcess, audits[id], "check %s", id)
		if component := readsFile.FindStringSubmatch(audits[id]); assert.NotNil(t, component, "check %s: %s", id, audits[id]) {
			read[component[1]]++
		}
	}
	assert.Equal(t, map[string]int{"apiserver": 30, "controllermanager": 7, "scheduler": 2, "etcd": 9, "kubelet": 17, "proxy": 1}, read,
		"each of the 66 cis-1.10 checks whose audit reads a process reads its own component's command line")
}

func TestSecurityScan_KeepsEachSummaryWithinTheReportsBoundAtAnySize(t *testing.T) {
	bench := `jq -n '{Totals: {total_pass: 0, total_fail: 2000, total_warn: 0, total_info: 0}, Controls: [{tests: [{results:
		[range(2000) | {test_number: "1.\(.)", test_desc: ("d" * 300), status: "FAIL", scored: true}]}]}]}'`
	scape := `while [ $# -gt 0 ]; do if [ "$1" = --output ]; then jq '.summaryDetails.controls |= with_entries(.value.severity = "High")
		| .results = [range(3000) as $i | {resourceID: "r\($i)", controls: [.summaryDetails.controls | keys[] | {controlID: ., status: {status: "failed"}}]}]
		| .resources = [range(3000) as $i | {resourceID: "r\($i)", object: {kind: "Deployment", metadata: {namespace: "app", name: ("w\($i)" * 10)}}}]' \
		testdata/scan/kubescape.json > "$2"; fi; shift; done`
	run := runScan(t, map[string]string{"kube-bench": bench, "kubescape": scape})
	require.NoError(t, run.err, run.out)

	for _, key := range []string{"kube-bench", "kubescape"} {
		assert.LessOrEqual(t, len(run.data[key]), 16384, "%s's summary fits what the report carries", key)
		assert.NotEmpty(t, run.summary(t, key)["failed"], "%s's summary keeps the failures that fit", key)
	}
	bench0 := testutil.Field(t, run.summary(t, "kube-bench"), "failed", "0", "text").(string)
	assert.Len(t, bench0, 160, "a check's text is cut at 160 characters")
	assert.Equal(t, float64(2000), testutil.Field(t, run.summary(t, "kube-bench"), "totals", "fail"),
		"the count stays whole, so the platform sees the list was cut")
}

func scanPod(t *testing.T) any {
	t.Helper()
	job, _, _ := cronJob(t, manifests(t, reportURL), "mitstack-security-scan")
	return testutil.Field(t, job, "spec", "jobTemplate", "spec", "template", "spec")
}

// mounts maps each of a container's mount paths to its readOnly, nil when writable.
func mounts(t *testing.T, container any) map[string]any {
	t.Helper()
	m := map[string]any{}
	for _, v := range testutil.Field(t, container, "volumeMounts").([]any) {
		m[testutil.Field(t, v, "mountPath").(string)] = v.(map[string]any)["readOnly"]
	}
	return m
}

func TestManifests_RunsKubeBenchAsRootOnTheHostsConfigWithNoTokenAndKubescapeAsNonRootWithNoHostPathDailyInKubeSystem(t *testing.T) {
	job, _, scan := cronJob(t, manifests(t, reportURL), "mitstack-security-scan")

	assert.Equal(t, "kube-system", testutil.Field(t, job, "metadata", "namespace"), "Talos and Kyverno leave kube-system out of pod security")
	assert.Regexp(t, regexp.MustCompile(`^\d+ \d+ \* \* \*$`), testutil.Field(t, job, "spec", "schedule"), "once a day")
	assert.Equal(t, "Replace", testutil.Field(t, job, "spec", "concurrencyPolicy"), "a run stuck on a lost node holds back no later run")
	pod := scanPod(t)
	assert.NotContains(t, pod, "hostPID", "no container shares the node's process table, since kube-bench reads the reader's command lines")
	assert.Subset(t, pod, map[string]any{"serviceAccountName": "mitstack-security-scan", "automountServiceAccountToken": false,
		"nodeSelector": map[string]any{"node-role.kubernetes.io/control-plane": ""}, "securityContext": map[string]any{"seccompProfile": map[string]any{"type": "RuntimeDefault"}}},
		"only the container that calls the API server holds a token, and each one, kube-bench as root among them, keeps the runtime's system call filter")
	bench := testutil.Item(t, pod, "kube-bench", "initContainers")
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/security-scan.sh", "bench"}, testutil.Field(t, bench, "command"))
	assert.Equal(t, "/processes", testutil.ContainerEnv(t, bench)["SCAN_PROCESSES"])
	assert.Equal(t, locked(0, false), testutil.Field(t, bench, "securityContext"), "kube-bench reads root-owned files on the host")
	assert.Equal(t, locked(65532, true), testutil.Field(t, scan, "securityContext"), "kubescape reads no host file")
	scheduler, controllerManager := constants.KubernetesSchedulerSecretsDir, constants.KubernetesControllerManagerSecretsDir
	assert.Equal(t, map[string]any{"/tmp": nil, "/results": nil, "/processes": true, "/etc/kubernetes": true, "/var/lib/kubelet": true,
		"/var/lib/etcd": true, scheduler: true, controllerManager: true},
		mounts(t, bench), "kube-bench alone mounts the host, read-only, and holds no token")
	assert.Equal(t, map[string]any{"/tmp": nil, "/results": nil, "/var/run/secrets/kubernetes.io/serviceaccount": true}, mounts(t, scan))
	typeChecks := map[any]any{}
	hostPaths := map[string]string{}
	for _, v := range testutil.Field(t, pod, "volumes").([]any) {
		if hostPath, ok := v.(map[string]any)["hostPath"].(map[string]any); ok {
			typeChecks[hostPath["path"]] = hostPath["type"]
			hostPaths[testutil.Field(t, v, "name").(string)] = hostPath["path"].(string)
		}
	}
	assert.Equal(t, map[any]any{"/etc/kubernetes": "Directory", "/var/lib/kubelet": "Directory", "/var/lib/etcd": nil,
		scheduler: nil, controllerManager: nil}, typeChecks,
		"nothing else of the host, and no type check on etcd's or the kubeconfigs' directories, since Talos's kubelet checks inside its own container, which holds none of them")
	for _, v := range testutil.Field(t, bench, "volumeMounts").([]any) {
		if path, ok := hostPaths[testutil.Field(t, v, "name").(string)]; ok {
			assert.Equal(t, path, testutil.Field(t, v, "mountPath"), "kube-bench reads each host directory where Talos keeps it, among the paths it looks in")
		}
	}
	for _, c := range []any{testutil.Item(t, pod, "processes", "initContainers"), bench, scan} {
		assert.Equal(t, testutil.ToolsImage, testutil.Field(t, c, "image"))
		assert.NotNil(t, testutil.Field(t, c, "resources", "limits", "memory"), "each step sets its memory limit")
	}
}

func locked(user int, nonRoot bool) map[string]any {
	return map[string]any{"runAsUser": user, "runAsNonRoot": nonRoot, "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true,
		"capabilities": map[string]any{"drop": []any{"ALL"}}}
}

func TestManifests_ReadsTheProcessListFirstAsNonRootWithTheTalosReaderRoleAloneAndNoHostPathOrToken(t *testing.T) {
	docs := testutil.Documents(t, manifests(t, reportURL))
	pod := scanPod(t)

	reader := testutil.Field(t, pod, "initContainers", "0").(map[string]any)
	assert.Equal(t, "processes", reader["name"], "the reader runs before kube-bench, which reads what it wrote")
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/security-scan.sh", "processes"}, reader["command"])
	assert.Equal(t, locked(65532, true), reader["securityContext"])
	assert.Equal(t, map[string]any{"/tmp": nil, "/results": nil, "/processes": nil, constants.ServiceAccountMountPath: true}, mounts(t, reader))
	assert.Equal(t, "status.hostIP", testutil.Field(t, testutil.Item(t, reader, "HOST_IP", "env"), "valueFrom", "fieldRef", "fieldPath"),
		"the reader reads its own node's process list")
	talos := testutil.Named(t, testutil.Kind(docs, "ServiceAccount"), "ServiceAccount", "mitstack-security-scan-processes")
	assert.Equal(t, []any{"talos.dev/v1alpha1", "kube-system", []any{"os:reader"}}, []any{talos["apiVersion"], testutil.Field(t, talos, "metadata", "namespace"),
		testutil.Field(t, talos, "spec", "roles")}, "a Talos identity in the scan's namespace alone, with os:reader, which Talos gives the process list")
	assert.Equal(t, "mitstack-security-scan-processes", testutil.Field(t, testutil.Item(t, pod, "talos-secrets", "volumes"), "secret", "secretName"),
		"the Secret Talos writes for that identity")
}

func TestManifests_LetsTheScanReadNoSecret(t *testing.T) {
	docs := testutil.Documents(t, manifests(t, reportURL))

	testutil.Named(t, inNamespace(t, testutil.Kind(docs, "ConfigMap"), "kube-system"), "ConfigMap", "mitstack-security-scans")
	cluster := testutil.Named(t, docs, "ClusterRole", "mitstack-security-scan")
	var resources []any
	for _, rule := range testutil.Field(t, cluster, "rules").([]any) {
		assert.Equal(t, []any{"get", "list"}, testutil.Field(t, rule, "verbs"), "the scan only reads: %v", rule)
		resources = append(resources, testutil.Field(t, rule, "resources").([]any)...)
	}
	assert.NotContains(t, resources, "secrets")
	assert.NotContains(t, resources, "*")
	for _, needed := range []any{"pods", "configmaps", "deployments", "clusterrolebindings", "networkpolicies", "serviceaccounts"} {
		assert.Contains(t, resources, needed, "kubescape's NSA controls read %s", needed)
	}
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-security-scan", "namespace": "kube-system"}},
		testutil.Field(t, testutil.Named(t, docs, "ClusterRoleBinding", "mitstack-security-scan"), "subjects"))
}
