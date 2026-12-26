// Tests of the run's check of the pod-security rules on the cluster it finds or builds.
package main

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

const (
	enforceLabel      = "pod-security.kubernetes.io/enforce"
	accountToken      = "app-account-token-value"
	earlierCommit     = "ce60e64bfc1954043cfbfef7ca948f9ed1cf9006"
	changedCommit     = "bb5dd48190a03ab21ee8e357951686313f2761e7"
	labelRuleRefusal  = `namespaces \"scratch-rules-app\" is forbidden: ValidatingAdmissionPolicy 'mitstack-pod-security-labels' with binding 'mitstack-pod-security-labels' denied request: only Argo CD's application controller and the cluster's admin add, change or remove a namespace's pod-security.kubernetes.io labels`
	podRuleRefusal    = `admission webhook \"vpol.validate.kyverno.svc-fail\" denied the request: Policy mitstack-disallow-privileged-pods failed: mitstack-disallow-privileged-pods: no container, init container or ephemeral container may run privileged`
	podLevelRefusal   = `pods \"pod-security-restricted\" is forbidden: violates PodSecurity \"restricted:latest\": allowPrivilegeEscalation != false (container \"app\" must set securityContext.allowPrivilegeEscalation=false)`
	probePath         = "/api/v1/namespaces/mitstack-admission-probe"
	appNamespacePath  = "/api/v1/namespaces/" + rulesAppNamespace
	appDeploymentPath = "/apis/apps/v1/namespaces/" + rulesAppNamespace + "/deployments/" + rulesAppName
)

type object = map[string]any

// rulesCluster stands in for the API of a cluster that holds one component, as far as the check uses it.
type rulesCluster struct {
	mu sync.Mutex
	// levels holds each namespace's enforce label, "" for none.
	levels  map[string]string
	pods    map[string][]object
	applied map[string]object
	started int
	// labelRefusal and podRefusal are what the cluster answers the app's account, "" admitting the request.
	labelRefusal, podRefusal, ordinaryRefusal string
	// fixtures are what the node report dry-runs in its probe namespace, by the rule each breaks.
	fixtures map[string]string
	// levelRefusal is what the cluster answers a pod in the probe namespace, "" admitting it, and probed what it was sent.
	levelRefusal string
	probed       []object
	// keepsPods refuses the admin's deletion of the app's pods.
	keepsPods bool
	// alsoFound is what the README's check prints beside what the cluster holds.
	alsoFound string
	checks    []string
}

func newRulesCluster() *rulesCluster {
	return &rulesCluster{levels: map[string]string{"kyverno": "privileged", "default": ""}, pods: map[string][]object{},
		applied: map[string]object{}, labelRefusal: labelRuleRefusal, podRefusal: podRuleRefusal, levelRefusal: podLevelRefusal,
		fixtures: map[string]string{"pod-security-restricted": `{"kind":"Pod","metadata":{"name":"pod-security-restricted"}}`,
			"mitstack-disallow-host-path": `{"kind":"Pod","metadata":{"name":"mitstack-disallow-host-path"}}`}}
}

func (c *rulesCluster) startAppPod() {
	c.started++
	c.pods[rulesAppNamespace] = append(c.pods[rulesAppNamespace], object{
		"metadata": object{"name": fmt.Sprintf("app-%d", c.started), "uid": fmt.Sprintf("uid-%d", c.started)},
		"spec":     object{"nodeName": fmt.Sprintf("worker-%d", c.started)},
		"status": object{"conditions": []object{{"type": "Ready", "status": "True"}},
			"containerStatuses": []object{{"restartCount": 0}}},
	})
}

func (c *rulesCluster) refuse(w http.ResponseWriter, message string) {
	w.WriteHeader(http.StatusForbidden)
	fmt.Fprintf(w, `{"kind":"Status","status":"Failure","message":"%s","reason":"Forbidden","code":403}`, message)
}

// lacksAccount refuses a pod whose account nobody made, since a new namespace gets its default account only later.
func (c *rulesCluster) lacksAccount(w http.ResponseWriter, namespace string, pod object) bool {
	account, _ := pod["spec"].(object)["serviceAccountName"].(string)
	if account == "" {
		account = "default"
	}
	if _, made := c.applied["/api/v1/namespaces/"+namespace+"/serviceaccounts/"+account]; made {
		return false
	}
	c.refuse(w, fmt.Sprintf(`pods is forbidden: error looking up service account %s/%s: serviceaccount \"%s\" not found`, namespace, account, account))
	return true
}

func (c *rulesCluster) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var body object
	_ = json.NewDecoder(req.Body).Decode(&body)
	answer := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	if req.Header.Get("Authorization") == "Bearer "+accountToken {
		c.answerApp(w, req, body)
		return
	}
	parts := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	name := parts[len(parts)-1]
	switch {
	case name == "applications":
		app := object{"metadata": object{"name": "component-kyverno"}, "status": object{
			"sync": object{"status": "Synced", "revision": "head"}, "health": object{"status": "Healthy"}}}
		answer(object{"items": []object{app}})
	case name == "validatingpolicies":
		answer(object{"object": object{"status": object{"conditionStatus": object{"ready": true}}}})
	case name == "deployments" && req.URL.Query().Get("watch") == "true":
		answer(object{"object": object{}})
	case name == "token":
		answer(object{"status": object{"token": accountToken}})
	case name == "namespaces" && req.Method == http.MethodGet:
		items := []object{}
		for _, ns := range slices.Sorted(maps.Keys(c.levels)) {
			labels := object{}
			if c.levels[ns] != "" {
				labels[enforceLabel] = c.levels[ns]
			}
			items = append(items, object{"metadata": object{"name": ns, "labels": labels}})
		}
		answer(object{"items": items})
	case len(parts) == 4 && parts[2] == "namespaces" && req.Method == http.MethodDelete:
		delete(c.levels, name)
		delete(c.pods, name)
	case len(parts) == 4 && parts[2] == "namespaces" && req.Method == http.MethodPatch:
		labels, _ := body["metadata"].(object)["labels"].(object)
		if req.Header.Get("Content-Type") == "application/apply-patch+yaml" {
			c.applied[req.URL.Path] = body
			c.levels[name] = ""
		}
		if level, named := labels[enforceLabel]; named {
			c.levels[name], _ = level.(string)
		}
	case req.URL.Path == probePath+"/configmaps/admission-fixtures" && req.Method == http.MethodGet:
		answer(object{"data": c.fixtures})
	case req.URL.Path == probePath+"/pods" && req.URL.Query().Get("dryRun") != "All":
		http.Error(w, "the probe namespace was sent "+req.Method+" "+req.URL.Path+" as no dry run", http.StatusBadRequest)
	case req.URL.Path == probePath+"/pods" && req.Method == http.MethodPost:
		c.probed = append(c.probed, body)
		if c.levelRefusal != "" {
			c.refuse(w, c.levelRefusal)
			return
		}
		answer(body)
	case name == "pods" && req.Method == http.MethodPost && c.lacksAccount(w, parts[3], body):
	case name == "pods" && req.Method == http.MethodPost:
		c.pods[parts[3]] = append(c.pods[parts[3]], body)
	case name == "pods":
		answer(object{"items": c.pods[parts[3]]})
	case req.Method == http.MethodDelete && c.keepsPods:
		c.refuse(w, "the cluster keeps its pods")
	case req.Method == http.MethodDelete:
		c.pods[parts[3]] = slices.DeleteFunc(c.pods[parts[3]], func(p object) bool { return p["metadata"].(object)["name"] == name })
		if parts[3] == rulesAppNamespace {
			c.startAppPod()
		}
	case req.Method == http.MethodPatch:
		c.applied[req.URL.Path] = body
		for req.URL.Path == appDeploymentPath && len(c.pods[rulesAppNamespace]) < int(body["spec"].(object)["replicas"].(float64)) {
			c.startAppPod()
		}
	default:
		http.Error(w, "the cluster answers no "+req.Method+" "+req.URL.Path, http.StatusNotFound)
	}
}

// answerApp answers the app's account, which may only ask for dry runs, as the API server judges them.
func (c *rulesCluster) answerApp(w http.ResponseWriter, req *http.Request, body object) {
	labels, _ := body["metadata"].(object)["labels"].(object)
	_, setsLevel := labels[enforceLabel]
	raw, _ := json.Marshal(body)
	switch {
	case req.URL.Query().Get("dryRun") != "All":
		http.Error(w, "the app's account sent "+req.Method+" "+req.URL.Path+" as no dry run", http.StatusBadRequest)
	case req.Method == http.MethodPatch && setsLevel && c.labelRefusal != "":
		c.refuse(w, c.labelRefusal)
	case req.Method == http.MethodPost && c.lacksAccount(w, rulesAppNamespace, body):
	case strings.Contains(string(raw), `"privileged":true`) && c.levels[rulesAppNamespace] != "privileged":
		c.refuse(w, `pods \"check\" is forbidden: violates PodSecurity \"baseline:latest\": privileged`)
	case strings.Contains(string(raw), `"privileged":true`) && c.podRefusal != "":
		c.refuse(w, c.podRefusal)
	case c.ordinaryRefusal != "" && !setsLevel && !strings.Contains(string(raw), `"privileged":true`):
		c.refuse(w, c.ordinaryRefusal)
	default:
		fmt.Fprint(w, "{}")
	}
}

// printCheck prints what the README's check does over the cluster, whose repository states Kyverno's level alone.
func (c *rulesCluster) printCheck(context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var lines []string
	for _, ns := range slices.Sorted(maps.Keys(c.levels)) {
		if c.levels[ns] != "" && ns != "kyverno" {
			lines = append(lines, fmt.Sprintf("Namespace %s: %s is %s, and the repository states nothing", ns, enforceLabel, c.levels[ns]))
		}
	}
	for _, ns := range slices.Sorted(maps.Keys(c.pods)) {
		for _, pod := range c.pods[ns] {
			if spec := pod["spec"].(object); spec["hostPID"] == true {
				lines = append(lines, fmt.Sprintf("Pod %s/%s", ns, pod["metadata"].(object)["name"]))
			}
		}
	}
	if c.alsoFound != "" {
		lines = append(lines, c.alsoFound)
	}
	printed := strings.Join(lines, "\n")
	c.checks = append(c.checks, printed)
	return printed, nil
}

func (c *rulesCluster) check(t *testing.T, commit string) podSecurityCheck {
	t.Helper()
	srv := httptest.NewServer(c)
	t.Cleanup(srv.Close)
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	require.NoError(t, os.MkdirAll(stateDir("mit7286"), 0o700))
	return podSecurityCheck{in: inputs{label: "mit7286", commit: commit, toolsImage: testToolsImage},
		api: &access{kube: srv.Client(), base: srv.URL}, findings: c.printCheck,
		head: func(context.Context) (string, error) { return "head", nil }}
}

// withRunningApp is the check on a cluster whose app an earlier run left running at earlierCommit.
func (c *rulesCluster) withRunningApp(t *testing.T, commit string) podSecurityCheck {
	t.Helper()
	check := c.check(t, commit)
	c.levels[rulesAppNamespace] = ""
	c.applied[appNamespacePath+"/serviceaccounts/"+rulesAppName] = object{}
	c.startAppPod()
	c.startAppPod()
	require.NoError(t, writeJSON(appRecordFile("mit7286"), appRecord{Commit: earlierCommit, Pods: []appPod{
		{Name: "app-1", UID: "uid-1", Node: "worker-1"}, {Name: "app-2", UID: "uid-2", Node: "worker-2"}}}))
	return check
}

func keptRecord(t *testing.T) appRecord {
	t.Helper()
	record, err := readJSON[appRecord](appRecordFile("mit7286"))
	require.NoError(t, err)
	return record
}

func TestBeforeUpdate_LeavesAnAppRunningAndSeesTheReadmesCheckNameTheTwoBreaksThenNothing(t *testing.T) {
	cluster := newRulesCluster()
	check := cluster.check(t, earlierCommit)

	err := check.beforeUpdate(context.Background())

	require.NoError(t, err)
	assert.Equal(t, []string{"Namespace scratch-rules-check: pod-security.kubernetes.io/enforce is privileged, and the repository states nothing\n" +
		"Pod scratch-rules-check/shares-process-ids", ""}, cluster.checks, "what the README's check printed each time")
	assert.NotContains(t, cluster.levels, rulesCheckNamespace, "the namespace that broke the rules, after the run")
	assert.Equal(t, appRecord{Commit: earlierCommit, Pods: []appPod{{Name: "app-1", UID: "uid-1", Node: "worker-1"},
		{Name: "app-2", UID: "uid-2", Node: "worker-2"}}}, keptRecord(t), "the pods the next run compares with")
	assert.Len(t, cluster.pods[rulesAppNamespace], 2, "the app's pods, left running")
}

func TestBeforeUpdate_PlantsAnAppThatMeetsTheRulesUnderAnAccountWithAnAppsRights(t *testing.T) {
	cluster := newRulesCluster()
	check := cluster.check(t, earlierCommit)

	require.NoError(t, check.beforeUpdate(context.Background()))

	deployment := asJSON[struct {
		Spec struct {
			Template struct {
				Metadata struct {
					Labels map[string]string `json:"labels"`
				} `json:"metadata"`
				Spec struct {
					ServiceAccountName string           `json:"serviceAccountName"`
					Containers         []probeContainer `json:"containers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}](t, cluster.applied[appDeploymentPath]).Spec.Template
	require.Len(t, deployment.Spec.Containers, 1)
	assertRestricted(t, deployment.Spec.Containers[0])
	assert.Subset(t, slices.Collect(maps.Keys(deployment.Spec.Containers[0].Resources.Limits)), []string{"cpu", "memory"}, "the app's limits")
	assert.NotEmpty(t, deployment.Metadata.Labels[appLabel], "the label every app pod carries")
	assert.Equal(t, rulesAppName, deployment.Spec.ServiceAccountName, "the app's account")
	assert.NotContains(t, fmt.Sprint(cluster.applied[appNamespacePath]), enforceLabel, "the app's namespace, as planted")
	role := asJSON[struct {
		Rules []struct {
			Resources []string `json:"resources"`
			Verbs     []string `json:"verbs"`
		} `json:"rules"`
	}](t, cluster.applied["/apis/rbac.authorization.k8s.io/v1/namespaces/"+rulesAppNamespace+"/roles/"+rulesAppName])
	rights := map[string][]string{}
	for _, rule := range role.Rules {
		for _, resource := range rule.Resources {
			rights[resource] = rule.Verbs
		}
	}
	assert.Subset(t, rights["namespaces"], []string{"get", "patch"}, "the app's rights on its own namespace")
	assert.Subset(t, rights["pods"], []string{"get", "create"}, "the app's rights on its pods")
}

func TestBeforeUpdate_FailsAndRemovesWhatItPlantedWhenTheReadmesCheckNamesAnythingElse(t *testing.T) {
	cluster := newRulesCluster()
	cluster.alsoFound = "Pod app-shop/host-tools"
	check := cluster.check(t, earlierCommit)

	err := check.beforeUpdate(context.Background())

	assert.ErrorContains(t, err, "Pod app-shop/host-tools")
	assert.NotContains(t, cluster.levels, rulesCheckNamespace, "the namespace that broke the rules, after a failed run")
}

func TestBeforeUpdate_FailsWhenTheReadmesCheckMissesABreakOrStillPrintsOnceBothAreGone(t *testing.T) {
	for name, printed := range map[string][]string{
		"the pod is missed": {"Namespace scratch-rules-check: pod-security.kubernetes.io/enforce is privileged, and the repository states nothing", ""},
		"a line stays": {"Namespace scratch-rules-check: pod-security.kubernetes.io/enforce is privileged, and the repository states nothing\n" +
			"Pod scratch-rules-check/shares-process-ids", "Pod scratch-rules-check/shares-process-ids"},
	} {
		t.Run(name, func(t *testing.T) {
			check := newRulesCluster().check(t, earlierCommit)
			check.findings = func(context.Context) (string, error) {
				next := printed[0]
				printed = printed[1:]
				return next, nil
			}

			err := check.beforeUpdate(context.Background())

			assert.ErrorContains(t, err, "README's check", "beforeUpdate where the check printed %q", printed)
		})
	}
}

func TestAfterUpdate_KeepsTheAppRunningSeesBothRefusalsAndStartsADeletedPodAgain(t *testing.T) {
	cluster := newRulesCluster()
	check := cluster.withRunningApp(t, changedCommit)

	err := check.afterUpdate(context.Background())

	require.NoError(t, err)
	assert.NotContains(t, cluster.applied, appDeploymentPath, "the app's Deployment, which a new apply would roll")
	assert.Empty(t, cluster.levels[rulesAppNamespace], "the app namespace's level after the run")
	assert.Equal(t, []string{""}, cluster.checks, "what the README's check printed")
	record := keptRecord(t)
	assert.Equal(t, changedCommit, record.Commit, "the commit the kept pods ran at")
	require.Len(t, record.Pods, 2)
	assert.Equal(t, "uid-3", record.Pods[1].UID, "the pod that replaced the deleted one")
}

func TestAfterUpdate_TriesTheNodeReportsPodSecurityFixtureInItsProbeNamespace(t *testing.T) {
	cluster := newRulesCluster()
	check := cluster.withRunningApp(t, changedCommit)

	err := check.afterUpdate(context.Background())

	require.NoError(t, err)
	assert.Equal(t, []object{{"kind": "Pod", "metadata": object{"name": "pod-security-restricted"}}}, cluster.probed, "the pods tried in the probe namespace")
}

func TestAfterUpdate_PlantsTheAppOnAClusterThatHoldsNone(t *testing.T) {
	cluster := newRulesCluster()
	check := cluster.check(t, changedCommit)

	err := check.afterUpdate(context.Background())

	require.NoError(t, err)
	assert.Contains(t, cluster.applied, appDeploymentPath, "the app on a fresh cluster")
	assert.Len(t, cluster.pods[rulesAppNamespace], 2, "the app's running pods")
}

func TestAfterUpdate_FailsNamingWhatWentOtherThanTheRulesSay(t *testing.T) {
	for name, c := range map[string]struct {
		breaks func(*rulesCluster)
		want   string
	}{
		"the label change is admitted": {func(c *rulesCluster) { c.labelRefusal = "" }, "admitted"},
		"the label change is refused for want of a right": {func(c *rulesCluster) {
			c.labelRefusal = `namespaces \"scratch-rules-app\" is forbidden: User cannot patch resource \"namespaces\"`
		}, "cannot patch"},
		"the privileged pod is admitted": {func(c *rulesCluster) { c.podRefusal = "" }, "admitted"},
		"the privileged pod's refusal is a webhook that failed": {func(c *rulesCluster) {
			c.podRefusal = `failed calling webhook \"vpol.validate.kyverno.svc-fail\": mitstack-disallow-privileged-pods: no container, init container or ephemeral container may run privileged`
		}, "failed calling webhook"},
		"what the rules admit is refused too":   {func(c *rulesCluster) { c.ordinaryRefusal = "quota exceeded" }, "quota exceeded"},
		"the node report's fixture is admitted": {func(c *rulesCluster) { c.levelRefusal = "" }, "pod-security-restricted: the cluster admitted it"},
		"the node report's fixture is refused by one of Kyverno's rules": {func(c *rulesCluster) {
			c.levelRefusal = `admission webhook \"vpol.validate.kyverno.svc-fail\" denied the request: Policy mitstack-require-app-label failed`
		}, "mitstack-require-app-label"},
		"the node report's fixture is refused by one of Kyverno's rules too": {func(c *rulesCluster) {
			c.levelRefusal = podLevelRefusal + `, admission webhook \"vpol.validate.kyverno.svc-fail\" denied the request`
		}, "vpol.validate.kyverno.svc-fail"},
		"the node report's fixture is refused at another level": {func(c *rulesCluster) {
			c.levelRefusal = strings.ReplaceAll(podLevelRefusal, "restricted:latest", "baseline:latest")
		}, "baseline:latest"},
		"the node report's fixture is refused for another reason": {func(c *rulesCluster) {
			c.levelRefusal = `pods \"pod-security-restricted\" is forbidden: violates PodSecurity \"restricted:latest\": runAsNonRoot != true`
		}, "runAsNonRoot"},
		"the node report has no such fixture": {func(c *rulesCluster) { delete(c.fixtures, "pod-security-restricted") }, "no fixture pod-security-restricted"},
		"the README's check prints a line":    {func(c *rulesCluster) { c.alsoFound = "Pod app-shop/host-tools" }, "Pod app-shop/host-tools"},
		"no namespace has a label":            {func(c *rulesCluster) { c.levels["kyverno"] = "" }, "no namespace"},
	} {
		t.Run(name, func(t *testing.T) {
			cluster := newRulesCluster()
			check := cluster.withRunningApp(t, changedCommit)
			c.breaks(cluster)

			err := check.afterUpdate(context.Background())

			require.ErrorContains(t, err, c.want, "afterUpdate where %s", name)
			assert.NotContains(t, err.Error(), accountToken, "the failure")
			assert.Empty(t, cluster.levels[rulesAppNamespace], "the app namespace's level after a failed run")
		})
	}
}

func TestAfterUpdate_KeepsTheRecordAndDeletesNoPodWhenTheUpdateReplacedOne(t *testing.T) {
	cluster := newRulesCluster()
	check := cluster.withRunningApp(t, changedCommit)
	cluster.pods[rulesAppNamespace][1]["metadata"].(object)["uid"] = "uid-other"

	err := check.afterUpdate(context.Background())

	assert.ErrorContains(t, err, "app-2")
	assert.Equal(t, earlierCommit, keptRecord(t).Commit, "the commit of the record a rerun compares with")
	assert.Equal(t, 2, cluster.started, "the pods started, none in place of a deleted one")
}

func TestAfterUpdate_LeavesARecordARerunReadsAsNoUpdateWhenItEndsWhileReplacingAPod(t *testing.T) {
	cluster := newRulesCluster()
	cluster.keepsPods = true
	check := cluster.withRunningApp(t, changedCommit)

	err := check.afterUpdate(context.Background())

	assert.ErrorContains(t, err, "app-1")
	assert.Equal(t, appRecord{Commit: changedCommit, Pods: []appPod{{Name: "app-2", UID: "uid-2", Node: "worker-2"}}}, keptRecord(t),
		"the record, without the pod the run was deleting")
}

func TestJudgeUpdate_PassesOnlyTheSamePodsStillRunningAndSaysWhenNoUpdateWasJudged(t *testing.T) {
	ran := []appPod{{Name: "app-1", UID: "uid-1", Node: "worker-1"}, {Name: "app-2", UID: "uid-2", Node: "worker-2"}}
	for name, c := range map[string]struct {
		before    appRecord
		now       []appPod
		line, err string
	}{
		"the same pods":            {before: appRecord{Commit: earlierCommit, Pods: ran}, now: ran, line: "kept running"},
		"no app before":            {now: ran, line: "judged no update"},
		"the same commit as ever":  {before: appRecord{Commit: changedCommit, Pods: ran}, now: ran, line: "judged no update"},
		"a pod of another UID":     {before: appRecord{Commit: earlierCommit, Pods: ran}, now: []appPod{ran[0], {Name: "app-2", UID: "uid-9", Node: "worker-2"}}, err: "app-2 on worker-2"},
		"a pod that went":          {before: appRecord{Commit: earlierCommit, Pods: ran}, now: ran[:1], err: "app-2 on worker-2"},
		"a container that started": {before: appRecord{Commit: earlierCommit, Pods: ran}, now: []appPod{{Name: "app-1", UID: "uid-1", Node: "worker-1", Restarts: 1}, ran[1]}, err: "app-1 on worker-1"},
	} {
		t.Run(name, func(t *testing.T) {
			line, err := judgeUpdate(c.before, c.now, changedCommit)

			if c.err != "" {
				assert.ErrorContains(t, err, c.err, "judgeUpdate(%+v, %+v)", c.before, c.now)
				return
			}
			require.NoError(t, err)
			assert.Contains(t, line, c.line, "judgeUpdate(%+v, %+v)", c.before, c.now)
		})
	}
}

func TestAwaitApplications_WaitsForEachApplicationThatIsNotYetOnTheRepositorysHead(t *testing.T) {
	const listed = `{"items":[{"metadata":{"name":"component-kyverno"},"status":{"sync":{"status":"Synced","revision":"new"},"health":{"status":"Healthy"}}},` +
		`{"metadata":{"name":"component-traefik"},"status":{"sync":{"status":"Synced","revision":%q},"health":{"status":"Healthy"}}}]}`
	for name, c := range map[string]struct {
		lists  []string
		events []string
		err    string
	}{
		"all on the head":            {lists: []string{fmt.Sprintf(listed, "new")}},
		"one that takes it later":    {lists: []string{fmt.Sprintf(listed, "old"), fmt.Sprintf(listed, "new")}, events: []string{traefikEvent("old", "Synced", "Healthy"), traefikEvent("new", "Synced", "Healthy")}},
		"one that never gets there":  {lists: []string{fmt.Sprintf(listed, "old")}, events: []string{traefikEvent("new", "OutOfSync", "Healthy")}, err: "component-traefik"},
		"no Application on Argo CD":  {lists: []string{`{"items":[]}`}, err: "no Application"},
		"an answer that is no list":  {lists: []string{`oops`}, err: "invalid character"},
		"one that turned unhealthy":  {lists: []string{strings.Replace(fmt.Sprintf(listed, "new"), "Healthy", "Degraded", 1)}, events: []string{traefikEvent("new", "Synced", "Degraded")}, err: "component-kyverno"},
		"one that is not yet synced": {lists: []string{strings.Replace(fmt.Sprintf(listed, "new"), "Synced", "OutOfSync", 1)}, events: []string{traefikEvent("new", "OutOfSync", "Healthy")}, err: "component-kyverno"},
	} {
		t.Run(name, func(t *testing.T) {
			lists := c.lists
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Query().Get("watch") == "true" {
					fmt.Fprint(w, strings.Join(c.events, "\n"))
					return
				}
				fmt.Fprint(w, lists[0])
				lists = lists[1:]
			}))
			t.Cleanup(srv.Close)

			err := awaitApplications(context.Background(), &access{kube: srv.Client(), base: srv.URL},
				func(context.Context) (string, error) { return "new", nil })

			if c.err == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, c.err)
		})
	}
}

func TestRulesRendered_TellsAKitWithBothRulesFromOneWithNeitherAndRefusesHalf(t *testing.T) {
	label, pod := components.Manifest{Name: labelRule}, components.Manifest{Name: podRule}
	for name, c := range map[string]struct {
		set      components.Set
		rendered bool
		err      string
	}{
		"the kit's own set":     {set: components.Default(), rendered: true},
		"both, one of each way": {set: components.Set{Served: []components.Manifest{label}, Inline: []components.Manifest{pod}}, rendered: true},
		"neither":               {set: components.Set{}},
		"the label rule alone":  {set: components.Set{Served: []components.Manifest{label}}, err: podRule},
		"the pod rule alone":    {set: components.Set{Inline: []components.Manifest{pod}}, err: labelRule},
	} {
		t.Run(name, func(t *testing.T) {
			rendered, err := rulesRendered(c.set)

			if c.err != "" {
				assert.ErrorContains(t, err, c.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, c.rendered, rendered)
		})
	}
}

func TestRun_ReadiesAClusterForAKitWithoutTheRulesAndChecksOneForAKitWithThem(t *testing.T) {
	for name, c := range map[string]struct {
		set     components.Set
		printed int
		uid     string
	}{
		"a kit without the rules": {set: components.Set{}, printed: 2, uid: "uid-1"},
		"a kit with them":         {set: components.Default(), printed: 1, uid: "uid-2"},
	} {
		t.Run(name, func(t *testing.T) {
			cluster := newRulesCluster()
			check := cluster.check(t, changedCommit)

			err := check.run(context.Background(), c.set)

			require.NoError(t, err)
			assert.Len(t, cluster.checks, c.printed, "how often the README's check ran: twice before the update, once after")
			assert.Equal(t, c.uid, keptRecord(t).Pods[0].UID, "the first kept pod, which only the check after the update replaces")
		})
	}
}

func TestRuleMessages_AreTheOnesTheKitsRulesGive(t *testing.T) {
	set := components.Default()
	carried := map[string]string{}
	for _, m := range slices.Concat(set.Served, set.Inline) {
		carried[m.Name] = string(m.Bytes)
	}

	assert.Contains(t, carried[labelRule], labelRuleMessage)
	assert.Contains(t, carried[podRule], podRuleMessage)
}

func TestUpdateCheck_IsTheFirstShellBlockOfTheReadmesSectionOnTheUpdate(t *testing.T) {
	own, err := os.ReadFile("../../README.md")
	require.NoError(t, err)
	for name, c := range map[string]struct{ readme, want, err string }{
		"a section with an earlier one before it": {readme: "\n```bash\nother\n```\n\n" + updateCheckHeading + "\n\ntext\n\n```bash\nkubectl get namespaces\necho two\n```\n\n```bash\nlater\n```\n",
			want: "kubectl get namespaces\necho two\n"},
		"no such section":           {readme: "\n```bash\nother\n```\n", err: updateCheckHeading},
		"a section with no block":   {readme: "\n" + updateCheckHeading + "\n\ntext\n", err: "shell block"},
		"a section before a block":  {readme: "\n" + updateCheckHeading + "\n\ntext\n\n### Another section\n\n```bash\nother\n```\n", err: "shell block"},
		"the kit's README names it": {readme: string(own), want: "kubectl get validatingpolicies.policies.kyverno.io"},
	} {
		t.Run(name, func(t *testing.T) {
			script, err := updateCheck([]byte(c.readme))

			if c.err != "" {
				assert.ErrorContains(t, err, c.err)
				return
			}
			require.NoError(t, err)
			assert.Contains(t, script, c.want)
			assert.NotContains(t, script, "```")
		})
	}
}

func TestKeepUpdateCheck_WritesTheReadmesCommandsOnlyForARunThatChecksTheRules(t *testing.T) {
	root := t.TempDir()
	readme := "\n" + updateCheckHeading + "\n\n```bash\nkubectl get namespaces\n```\n"
	require.NoError(t, os.WriteFile(filepath.Join(root, "README.md"), []byte(readme), 0o600))
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	without := keepUpdateCheck(root, inputs{label: "mit7286"})
	_, unkept := os.Stat(updateCheckFile("mit7286"))
	with := keepUpdateCheck(root, inputs{label: "mit7286", podSecurityRules: true})

	require.NoError(t, without)
	assert.ErrorIs(t, unkept, os.ErrNotExist, "the kept check of a run without the flag")
	require.NoError(t, with)
	kept, err := os.ReadFile(updateCheckFile("mit7286"))
	require.NoError(t, err)
	assert.Equal(t, "kubectl get namespaces\n", string(kept))
}

// stubCheckTools puts a git and a docker on PATH that note how they were called, docker ending with code.
func stubCheckTools(t *testing.T, code int) (record string) {
	t.Helper()
	dir, record := t.TempDir(), filepath.Join(t.TempDir(), "calls")
	for tool, script := range map[string]string{
		"git":    `echo "header $GIT_CONFIG_VALUE_0" >> "$CALLS"; mkdir -p "${@: -1}"`,
		"docker": fmt.Sprintf(`echo "Pod app-shop/host-tools"; echo "the container's own words" >&2; exit %d`, code),
	} {
		stub := "#!/bin/bash\nprintf '" + tool + " %s\\n' \"$*\" >> \"$CALLS\"\n" + script + "\n"
		require.NoError(t, os.WriteFile(filepath.Join(dir, tool), []byte(stub), 0o700))
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	t.Setenv("CALLS", record)
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	require.NoError(t, os.MkdirAll(stateDir("mit7286"), 0o700))
	return record
}

func TestRunUpdateCheck_ReadsAFreshCheckoutOfTheClusterRepositoryAndNamesTheTokenNowhere(t *testing.T) {
	record := stubCheckTools(t, 0)
	require.NoError(t, os.WriteFile(updateCheckFile("mit7286"), []byte("kubectl get namespaces\n"), 0o600))
	in := inputs{label: "mit7286", githubOwner: "Scratch-Owner", githubToken: "ghp-secret-value", toolsImage: testToolsImage}

	printed, err := runUpdateCheck(context.Background(), in)

	require.NoError(t, err)
	assert.Equal(t, "Pod app-shop/host-tools", printed, "the check's own lines alone")
	raw, err := os.ReadFile(record)
	require.NoError(t, err)
	calls := strings.Split(strings.TrimSpace(string(raw)), "\n")
	require.Len(t, calls, 3, "git's call, its header and docker's call")
	assert.Contains(t, calls[0], "https://github.com/Scratch-Owner/mit7286-cluster")
	assert.Equal(t, "header Authorization: Basic "+base64.StdEncoding.EncodeToString([]byte("x-access-token:ghp-secret-value")), calls[1])
	assert.Contains(t, calls[2], testToolsImage)
	var mounts int
	fields := strings.Fields(calls[2])
	for i, field := range fields {
		if field == "-v" {
			mounts++
			assert.True(t, strings.HasSuffix(fields[i+1], ":ro"), "the mount %s", fields[i+1])
		}
	}
	assert.Equal(t, 3, mounts, "the kubeconfig, the checkout and the check, in %s", calls[2])
	for _, call := range []string{calls[0], calls[2]} {
		assert.NotContains(t, call, "ghp-secret-value")
	}
	left, err := os.ReadDir(stateDir("mit7286"))
	require.NoError(t, err)
	assert.Len(t, left, 1, "what the run's directory holds after, the check alone")
}

func TestRunUpdateCheck_FailsWithTheContainersWordsOrWhenTheRunKeptNoCheck(t *testing.T) {
	in := inputs{label: "mit7286", githubOwner: "Scratch-Owner", githubToken: "ghp-secret-value", toolsImage: testToolsImage}
	stubCheckTools(t, 1)

	_, missing := runUpdateCheck(context.Background(), in)
	require.NoError(t, os.WriteFile(updateCheckFile("mit7286"), []byte("exit 1\n"), 0o600))
	_, failed := runUpdateCheck(context.Background(), in)

	assert.True(t, errors.Is(missing, os.ErrNotExist), "runUpdateCheck with no kept check = %v", missing)
	require.ErrorContains(t, failed, "the container's own words")
	assert.NotContains(t, failed.Error(), "ghp-secret-value")
}

func TestAccessAs_CarriesTheTokenAndNoClientCertificate(t *testing.T) {
	var authorization string
	var certificates int
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		authorization, certificates = req.Header.Get("Authorization"), len(req.TLS.PeerCertificates)
		fmt.Fprint(w, "{}")
	}))
	srv.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	admin := srv.Client()
	admin.Transport.(*http.Transport).TLSClientConfig.Certificates = srv.TLS.Certificates
	a := &access{kube: admin, base: srv.URL}
	require.NoError(t, a.get(context.Background(), "/version", nil))
	require.Equal(t, 1, certificates, "the certificates the admin shows")

	err := a.as(accountToken).get(context.Background(), "/version", nil)

	require.NoError(t, err)
	assert.Equal(t, "Bearer "+accountToken, authorization)
	assert.Zero(t, certificates, "the client certificates the account shows")
}

func TestCheckPodSecurityRules_AsksTheClusterNothingWithoutTheFlag(t *testing.T) {
	err := checkPodSecurityRules(context.Background(), inputs{label: "mit7286"}, nil)

	assert.NoError(t, err)
}
