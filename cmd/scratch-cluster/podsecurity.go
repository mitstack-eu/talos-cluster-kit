package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

const (
	labelRule        = "mitstack-pod-security-labels"
	labelRuleMessage = "only Argo CD's application controller and the cluster's admin add, change or remove a namespace's pod-security.kubernetes.io labels"
	podRule          = "mitstack-disallow-privileged-pods"
	podRuleMessage   = podRule + ": no container, init container or ephemeral container may run privileged"

	levelLabel          = "pod-security.kubernetes.io/enforce"
	rulesAppNamespace   = "scratch-rules-app"
	rulesAppName        = "app"
	rulesAppReplicas    = 2
	rulesCheckNamespace = "scratch-rules-check"
	rulesCheckPod       = "shares-process-ids"
	updateCheckHeading  = "### What to check before a running cluster takes the pod-security rules"
	mergePatch          = "application/merge-patch+json"

	probeNamespacePath = "/api/v1/namespaces/mitstack-admission-probe"
	levelFixture       = "pod-security-restricted"
	// levelRefusal is Pod Security's own wording inside the API server's JSON answer, hence the escaped quotes.
	levelRefusal = `violates PodSecurity \"restricted:latest\"`
)

// podSecurityCheck proves the pod-security rules on one cluster, whichever side of the update that brings them it is on.
type podSecurityCheck struct {
	in  inputs
	api *access
	// head reads the commit the cluster repository stands at.
	head func(context.Context) (string, error)
	// findings runs the README's check and returns what it prints.
	findings func(context.Context) (string, error)
}

type appPod struct {
	Name, UID, Node string
	Restarts        int
}

// appRecord is the app's pods as a run left them, which a run at a later commit compares with.
type appRecord struct {
	Commit string
	Pods   []appPod
}

func appRecordFile(label runLabel) string { return filepath.Join(stateDir(label), "rules-app.json") }

func updateCheckFile(label runLabel) string { return filepath.Join(stateDir(label), "update-check.sh") }

func checkPodSecurityRules(ctx context.Context, in inputs, a *access) error {
	if !in.podSecurityRules {
		return nil
	}
	return podSecurityCheck{in: in, api: a,
		head:     func(ctx context.Context) (string, error) { return repositoryHead(ctx, in) },
		findings: func(ctx context.Context) (string, error) { return runUpdateCheck(ctx, in) }}.run(ctx, components.Default())
}

func (c podSecurityCheck) run(ctx context.Context, set components.Set) error {
	rendered, err := rulesRendered(set)
	if err != nil {
		return err
	}
	if rendered {
		say("the commit %s carries the pod-security rules, so the run checks them on the cluster", c.in.commit)
		return c.afterUpdate(ctx)
	}
	say("the commit %s carries no pod-security rules, so the run readies the cluster for the update that brings them", c.in.commit)
	return c.beforeUpdate(ctx)
}

// rulesRendered reads the set of the commit the run builds, which may predate the rules.
func rulesRendered(set components.Set) (bool, error) {
	holds := func(name string) bool {
		return slices.ContainsFunc(slices.Concat(set.Served, set.Inline), func(m components.Manifest) bool { return m.Name == name })
	}
	label, pod := holds(labelRule), holds(podRule)
	if label != pod {
		return false, fmt.Errorf("the commit carries one of %s and %s without the other, and the check needs both or neither", labelRule, podRule)
	}
	return label, nil
}

// beforeUpdate leaves an app running for the update to meet, and proves the README's check names each thing that would
// break the rules and nothing else.
func (c podSecurityCheck) beforeUpdate(ctx context.Context) error {
	if err := awaitApplications(ctx, c.api, c.head); err != nil {
		return err
	}
	pods, err := c.plantApp(ctx)
	if err != nil {
		return err
	}
	if err := writeJSON(appRecordFile(c.in.label), appRecord{Commit: c.in.commit, Pods: pods}); err != nil {
		return err
	}
	return c.checkFindings(ctx)
}

func (c podSecurityCheck) checkFindings(ctx context.Context) error {
	path := "/api/v1/namespaces/" + rulesCheckNamespace
	defer reportDelete(context.WithoutCancel(ctx), c.api, path, "the namespace "+rulesCheckNamespace)
	if err := c.api.apply(ctx, path, c.namespace(rulesCheckNamespace)); err != nil {
		return fmt.Errorf("making the namespace %s: %w", rulesCheckNamespace, err)
	}
	if err := c.api.apply(ctx, path+"/serviceaccounts/"+rulesAppName, c.account(rulesCheckNamespace)); err != nil {
		return fmt.Errorf("making the account of the pod %s: %w", rulesCheckPod, err)
	}
	if err := c.setLevel(ctx, rulesCheckNamespace, "privileged"); err != nil {
		return err
	}
	pod := c.pod(rulesCheckPod)
	pod["spec"].(map[string]any)["hostPID"] = true
	if err := c.api.do(ctx, http.MethodPost, path+"/pods", pod, nil); err != nil {
		return fmt.Errorf("making the pod %s: %w", rulesCheckPod, err)
	}
	if err := c.requireFindings(ctx, "Namespace "+rulesCheckNamespace+": "+levelLabel+" is privileged, and the repository states nothing",
		"Pod "+rulesCheckNamespace+"/"+rulesCheckPod); err != nil {
		return err
	}
	if err := c.api.do(ctx, http.MethodDelete, path+"/pods/"+rulesCheckPod+"?gracePeriodSeconds=0", nil, nil); err != nil {
		return fmt.Errorf("deleting the pod %s: %w", rulesCheckPod, err)
	}
	if err := c.setLevel(ctx, rulesCheckNamespace, nil); err != nil {
		return err
	}
	return c.requireFindings(ctx)
}

func (c podSecurityCheck) requireFindings(ctx context.Context, want ...string) error {
	printed, err := c.findings(ctx)
	if err != nil {
		return fmt.Errorf("the README's check: %w", err)
	}
	if printed != strings.Join(want, "\n") {
		return fmt.Errorf("the README's check printed %q, and %q was due", printed, strings.Join(want, "\n"))
	}
	if len(want) == 0 {
		say("the README's check prints nothing")
		return nil
	}
	say("the README's check prints exactly these lines:\n%s", printed)
	return nil
}

// afterUpdate compares the app with the pods the earlier run recorded before it touches any of them.
func (c podSecurityCheck) afterUpdate(ctx context.Context) error {
	if err := awaitApplications(ctx, c.api, c.head); err != nil {
		return err
	}
	if err := awaitPodRule(ctx, c.api); err != nil {
		return err
	}
	record, err := readJSON[appRecord](appRecordFile(c.in.label))
	if err != nil {
		return err
	}
	var pods []appPod
	if len(record.Pods) == 0 {
		pods, err = c.plantApp(ctx)
	} else {
		pods, err = c.appPods(ctx)
	}
	if err != nil {
		return err
	}
	line, err := judgeUpdate(record, pods, c.in.commit)
	if err != nil {
		return err
	}
	say("%s", line)
	if err := c.checkRefusals(ctx); err != nil {
		return err
	}
	if err := c.checkLevelRefusal(ctx); err != nil {
		return err
	}
	if err := c.replaceAppPod(ctx, pods); err != nil {
		return err
	}
	if err := c.requireFindings(ctx); err != nil {
		return err
	}
	return c.sayLevels(ctx)
}

// judgeUpdate takes a pod as one that kept running only when its UID and its containers' restart count both stayed.
func judgeUpdate(before appRecord, now []appPod, commit string) (string, error) {
	if len(before.Pods) == 0 {
		return "the app was planted by this run, so the run judged no update", nil
	}
	for _, pod := range before.Pods {
		if !slices.Contains(now, pod) {
			return "", fmt.Errorf("the app's pod %s on %s did not run through the update from %s: it was %+v, and the app's pods are now %+v",
				pod.Name, pod.Node, before.Commit, pod, now)
		}
	}
	if before.Commit == commit {
		return "the app's pods were recorded at this same commit, so the run judged no update", nil
	}
	return fmt.Sprintf("the app's pods kept running through the update from %s, each with its UID and its restart count: %+v", before.Commit, now), nil
}

// checkRefusals asks as the app's account for what each rule refuses, in dry runs, on a namespace whose own level
// would admit the pod, so that a refusal is the rule's.
func (c podSecurityCheck) checkRefusals(ctx context.Context) (result error) {
	token, err := requestAccountToken(ctx, c.api, rulesAppNamespace, rulesAppName, nil)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, c.setLevel(context.WithoutCancel(ctx), rulesAppNamespace, nil)) }()
	if err := c.setLevel(ctx, rulesAppNamespace, "privileged"); err != nil {
		return err
	}
	app := c.api.as(token)
	namespace := func(key, value string) map[string]any {
		return map[string]any{"metadata": map[string]any{"labels": map[string]string{key: value}}}
	}
	privileged := c.pod("check")
	settings := privileged["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["securityContext"].(map[string]any)
	settings["privileged"] = true
	delete(settings, "allowPrivilegeEscalation")
	path := "/api/v1/namespaces/" + rulesAppNamespace
	for _, ask := range []struct {
		what, method, path, contentType string
		body                            any
		refusal                         string
	}{
		{"an ordinary label on its namespace", http.MethodPatch, path, mergePatch, namespace("scratch-cluster/check", "ordinary"), ""},
		{"another level on its namespace", http.MethodPatch, path, mergePatch, namespace(levelLabel, "baseline"), labelRuleMessage},
		{"a pod that meets the rules", http.MethodPost, path + "/pods", "application/json", c.pod("check"), ""},
		{"a privileged pod", http.MethodPost, path + "/pods", "application/json", privileged, podRuleMessage},
	} {
		err := app.send(ctx, ask.method, ask.path+"?dryRun=All", ask.contentType, ask.body, nil)
		if err := judgeAnswer(err, ask.refusal); err != nil {
			return fmt.Errorf("the app's account asked for %s: %w", ask.what, err)
		}
		if ask.refusal == "" {
			say("the app's account is admitted %s", ask.what)
			continue
		}
		say("the app's account is refused %s: %s", ask.what, ask.refusal)
	}
	return nil
}

// judgeAnswer takes a refusal only from the rule itself, since a failed webhook call or a missing right refuses too.
func judgeAnswer(answer error, refusal string) error {
	if refusal == "" {
		return answer
	}
	if answer == nil {
		return fmt.Errorf("the cluster admitted it, and the rule was due to refuse it with %q", refusal)
	}
	text := answer.Error()
	for _, denied := range []string{"denied request: ", "denied the request: "} {
		if _, said, found := strings.Cut(text, denied); found && strings.Contains(said, refusal) {
			return nil
		}
	}
	return fmt.Errorf("the refusal is not the rule's own %q: %w", refusal, answer)
}

// checkLevelRefusal tries the one fixture of the node report that breaks Pod Security and no rule of the kit's, so a
// refusal shows that Pod Security itself still judges pods.
func (c podSecurityCheck) checkLevelRefusal(ctx context.Context) error {
	var fixtures struct{ Data map[string]string }
	if err := c.api.get(ctx, probeNamespacePath+"/configmaps/admission-fixtures", &fixtures); err != nil {
		return fmt.Errorf("reading the node report's fixtures: %w", err)
	}
	fixture, held := fixtures.Data[levelFixture]
	if !held {
		return fmt.Errorf("the node report has no fixture %s", levelFixture)
	}
	answer := c.api.do(ctx, http.MethodPost, probeNamespacePath+"/pods?dryRun=All", json.RawMessage(fixture), nil)
	if answer == nil {
		return fmt.Errorf("%s: the cluster admitted it, and Pod Security was due to refuse it", levelFixture)
	}
	text := answer.Error()
	if !strings.Contains(text, levelRefusal) || !strings.Contains(text, "allowPrivilegeEscalation") || strings.Contains(strings.ToLower(text), "kyverno") {
		return fmt.Errorf("%s: the refusal is not Pod Security's own for allowPrivilegeEscalation: %w", levelFixture, answer)
	}
	say("Pod Security itself refuses the node report's pod %s at restricted:latest, for allowPrivilegeEscalation, and Kyverno has no part in it", levelFixture)
	return nil
}

// replaceAppPod drops the pod from the record first, so a rerun of a run that ends here takes its absence for no update.
func (c podSecurityCheck) replaceAppPod(ctx context.Context, pods []appPod) error {
	pod, record := pods[0], appRecordFile(c.in.label)
	if err := writeJSON(record, appRecord{Commit: c.in.commit, Pods: pods[1:]}); err != nil {
		return err
	}
	if err := c.api.do(ctx, http.MethodDelete, "/api/v1/namespaces/"+rulesAppNamespace+"/pods/"+pod.Name, nil, nil); err != nil {
		return fmt.Errorf("deleting the app's pod %s: %w", pod.Name, err)
	}
	pods, err := c.awaitApp(ctx, pod.UID)
	if err != nil {
		return fmt.Errorf("waiting for a pod in place of the app's %s: %w", pod.Name, err)
	}
	say("deleted the app's pod %s, and the app's pods all run again: %+v", pod.Name, pods)
	return writeJSON(record, appRecord{Commit: c.in.commit, Pods: pods})
}

func (c podSecurityCheck) sayLevels(ctx context.Context) error {
	var namespaces struct {
		Items []struct {
			Metadata struct {
				Name   string            `json:"name"`
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := c.api.get(ctx, "/api/v1/namespaces", &namespaces); err != nil {
		return err
	}
	labelled := false
	for _, ns := range namespaces.Items {
		level, held := ns.Metadata.Labels[levelLabel]
		labelled = labelled || held
		say("the namespace %s reads %s=%q", ns.Metadata.Name, levelLabel, level)
	}
	if !labelled {
		return fmt.Errorf("no namespace carries %s, so the README's check had no stated label to compare", levelLabel)
	}
	return nil
}

func (c podSecurityCheck) namespace(name string) map[string]any {
	return map[string]any{"apiVersion": "v1", "kind": "Namespace",
		"metadata": map[string]any{"name": name, "labels": map[string]string{loopLabel: string(c.in.label)}}}
}

// account is one the run makes itself, since a new namespace gets its default account only later.
func (c podSecurityCheck) account(namespace string) map[string]any {
	return map[string]any{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": map[string]any{"name": rulesAppName, "namespace": namespace}}
}

// setLevel sets a namespace's level as the cluster's admin, whom the label rule admits; nil removes it.
func (c podSecurityCheck) setLevel(ctx context.Context, namespace string, level any) error {
	patch := map[string]any{"metadata": map[string]any{"labels": map[string]any{levelLabel: level}}}
	if err := c.api.send(ctx, http.MethodPatch, "/api/v1/namespaces/"+namespace, mergePatch, patch, nil); err != nil {
		return fmt.Errorf("setting %s of %s to %v: %w", levelLabel, namespace, level, err)
	}
	return nil
}

// pod meets the rules, and every other rule the cluster holds an app's pods to.
func (c podSecurityCheck) pod(name string) map[string]any {
	container := map[string]any{"name": "app", "image": c.in.toolsImage, "command": []string{"tail", "-f", "/dev/null"},
		"securityContext": restrictedContext(),
		"resources": map[string]any{"limits": map[string]string{"cpu": "100m", "memory": "64Mi"},
			"requests": map[string]string{"cpu": "10m", "memory": "32Mi"}}}
	return map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": name,
		"labels": map[string]string{loopLabel: string(c.in.label), appLabel: rulesAppName}},
		"spec": map[string]any{"serviceAccountName": rulesAppName, "automountServiceAccountToken": false,
			"terminationGracePeriodSeconds": 1, "containers": []any{container}}}
}

// plantApp gives the app's account the rights over its own namespace and pods that an app's account may hold.
func (c podSecurityCheck) plantApp(ctx context.Context) ([]appPod, error) {
	const rbac = "rbac.authorization.k8s.io"
	metadata := map[string]any{"name": rulesAppName, "namespace": rulesAppNamespace}
	pod := c.pod(rulesAppName)
	delete(pod["metadata"].(map[string]any), "name")
	namespace := "/api/v1/namespaces/" + rulesAppNamespace
	roles := "/apis/" + rbac + "/v1/namespaces/" + rulesAppNamespace
	for _, planted := range []struct {
		path   string
		object map[string]any
	}{
		{namespace, c.namespace(rulesAppNamespace)},
		{namespace + "/serviceaccounts/" + rulesAppName, c.account(rulesAppNamespace)},
		{roles + "/roles/" + rulesAppName, map[string]any{"apiVersion": rbac + "/v1", "kind": "Role", "metadata": metadata, "rules": []any{
			map[string]any{"apiGroups": []string{""}, "resources": []string{"namespaces"}, "verbs": []string{"get", "patch", "update"}},
			map[string]any{"apiGroups": []string{""}, "resources": []string{"pods"}, "verbs": []string{"get", "create", "patch"}}}}},
		{roles + "/rolebindings/" + rulesAppName, map[string]any{"apiVersion": rbac + "/v1", "kind": "RoleBinding", "metadata": metadata,
			"roleRef":  map[string]string{"apiGroup": rbac, "kind": "Role", "name": rulesAppName},
			"subjects": []any{map[string]string{"kind": "ServiceAccount", "name": rulesAppName, "namespace": rulesAppNamespace}}}},
		{"/apis/apps/v1/namespaces/" + rulesAppNamespace + "/deployments/" + rulesAppName, map[string]any{"apiVersion": "apps/v1",
			"kind": "Deployment", "metadata": metadata, "spec": map[string]any{"replicas": rulesAppReplicas,
				"selector": map[string]any{"matchLabels": map[string]string{appLabel: rulesAppName}},
				"template": map[string]any{"metadata": pod["metadata"], "spec": pod["spec"]}}}},
	} {
		if err := c.api.apply(ctx, planted.path, planted.object); err != nil {
			return nil, fmt.Errorf("planting the app: %w", err)
		}
	}
	pods, err := c.awaitApp(ctx, "")
	if err != nil {
		return nil, err
	}
	say("planted an app in %s and left it running: %+v", rulesAppNamespace, pods)
	return pods, nil
}

// awaitApp waits until the app runs its full count of ready pods, none of them the one whose UID is gone.
func (c podSecurityCheck) awaitApp(ctx context.Context, gone string) (pods []appPod, err error) {
	err = c.api.watch(ctx, "/apis/apps/v1/namespaces/"+rulesAppNamespace+"/deployments", "Deployment "+rulesAppName, rulesAppName, checkJobWait,
		func(json.RawMessage) (bool, error) {
			pods, err = c.appPods(ctx)
			return len(pods) == rulesAppReplicas && !slices.ContainsFunc(pods, func(p appPod) bool { return p.UID == gone }), err
		})
	return pods, err
}

// appPods lists the app's ready pods that nothing is deleting.
func (c podSecurityCheck) appPods(ctx context.Context) ([]appPod, error) {
	var listed struct {
		Items []struct {
			Metadata struct {
				Name, UID         string
				DeletionTimestamp string
			}
			Spec   struct{ NodeName string }
			Status struct {
				Conditions        []struct{ Type, Status string }
				ContainerStatuses []struct{ RestartCount int }
			}
		}
	}
	path := "/api/v1/namespaces/" + rulesAppNamespace + "/pods?labelSelector=" + url.QueryEscape(appLabel+"="+rulesAppName)
	if err := c.api.get(ctx, path, &listed); err != nil {
		return nil, err
	}
	var pods []appPod
	for _, item := range listed.Items {
		ready := slices.Contains(item.Status.Conditions, struct{ Type, Status string }{"Ready", "True"})
		if !ready || item.Metadata.DeletionTimestamp != "" {
			continue
		}
		pod := appPod{Name: item.Metadata.Name, UID: item.Metadata.UID, Node: item.Spec.NodeName}
		for _, container := range item.Status.ContainerStatuses {
			pod.Restarts += container.RestartCount
		}
		pods = append(pods, pod)
	}
	return pods, nil
}

// awaitPodRule waits until Kyverno reads the pod rule ready, since it judges no pod by the rule before.
func awaitPodRule(ctx context.Context, a *access) error {
	return a.watch(ctx, "/apis/policies.kyverno.io/v1/validatingpolicies", "policy "+podRule, podRule, checkJobWait,
		func(object json.RawMessage) (bool, error) {
			var policy struct {
				Status struct{ ConditionStatus struct{ Ready bool } }
			}
			err := json.Unmarshal(object, &policy)
			return policy.Status.ConditionStatus.Ready, err
		})
}

// awaitApplications waits until one reading shows every Application Synced and Healthy on the repository's head.
func awaitApplications(ctx context.Context, a *access, head func(context.Context) (string, error)) error {
	ctx, cancel := context.WithTimeout(ctx, 2*checkJobWait)
	defer cancel()
	for {
		var apps applicationList
		if err := a.get(ctx, applicationsPath, &apps); err != nil {
			return err
		}
		if len(apps.Items) == 0 {
			return errors.New("no Application of Argo CD is on the cluster, so nothing on it was judged")
		}
		want, err := head(ctx)
		if err != nil {
			return fmt.Errorf("reading the head of the cluster repository: %w", err)
		}
		settled := true
		for _, app := range apps.Items {
			if app.Status.wellAndSynced() && app.Status.Sync.Revision == want {
				continue
			}
			settled = false
			if err := awaitApplication(ctx, a, app.Metadata.Name, head); err != nil {
				return err
			}
		}
		if settled {
			for _, app := range apps.Items {
				say("Argo CD reads %s Synced and Healthy at %s", app.Metadata.Name, want)
			}
			return nil
		}
	}
}

// as is the same API under the account that holds token, with none of the admin's credential.
func (a *access) as(token string) *access {
	transport := a.kube.Transport.(*http.Transport).Clone()
	if transport.TLSClientConfig != nil {
		transport.TLSClientConfig.Certificates = nil
	}
	return &access{kube: &http.Client{Timeout: a.kube.Timeout, Transport: bearer{transport, token}}, base: a.base}
}

type bearer struct {
	http.RoundTripper
	token string
}

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+b.token)
	return b.RoundTripper.RoundTrip(req)
}

// updateCheck is the check the README gives a reader, so the run proves those very commands.
func updateCheck(readme []byte) (string, error) {
	_, section, found := strings.Cut(string(readme), "\n"+updateCheckHeading+"\n")
	if !found {
		return "", fmt.Errorf("the README has no section %q", updateCheckHeading)
	}
	section, _, _ = strings.Cut(section, "\n### ")
	_, block, found := strings.Cut(section, "\n```bash\n")
	if !found {
		return "", fmt.Errorf("the README's section %q holds no shell block", updateCheckHeading)
	}
	script, _, _ := strings.Cut(block, "\n```\n")
	return script + "\n", nil
}

// keepUpdateCheck writes the check from the README beside the run's keys, since the commit the run builds may predate it.
func keepUpdateCheck(root string, in inputs) error {
	if !in.podSecurityRules {
		return nil
	}
	readme, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil {
		return err
	}
	script, err := updateCheck(readme)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(stateDir(in.label), 0o700); err != nil {
		return err
	}
	return os.WriteFile(updateCheckFile(in.label), []byte(script), 0o600)
}

// runUpdateCheck runs the kept check in the tools image, over a fresh checkout of the cluster repository and the run's
// own way into the cluster, all mounted read-only, and returns what it prints.
func runUpdateCheck(ctx context.Context, in inputs) (string, error) {
	script := updateCheckFile(in.label)
	if _, err := os.Stat(script); err != nil {
		return "", err
	}
	checkout, err := os.MkdirTemp(stateDir(in.label), "repository-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(checkout)
	login := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + in.githubToken))
	if _, err := outputWith(ctx, "", []string{"GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=http.https://github.com/.extraHeader",
		"GIT_CONFIG_VALUE_0=Authorization: Basic " + login}, "git", "clone", "--quiet", "--depth", "1",
		"https://github.com/"+in.githubOwner+"/"+string(in.label)+"-cluster", checkout); err != nil {
		return "", err
	}
	return outputWith(ctx, "", nil, "docker", "run", "--rm", "--network", "host", "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"--read-only", "--tmpfs", "/tmp", "-e", "HOME=/tmp", "-e", "KUBECONFIG=/kubeconfig",
		"-v", filepath.Join(stateDir(in.label), "kubeconfig")+":/kubeconfig:ro", "-v", checkout+":/repository:ro", "-v", script+":/update-check.sh:ro",
		"-w", "/repository", in.toolsImage, "bash", "/update-check.sh")
}
