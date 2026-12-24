//go:build apiserver

// An API server with the kit's admission rules lets only Argo CD and the cluster's admin write a namespace's
// pod-security labels, and keeps a pod that holds rights over its server out of an app's namespace at any label.
package talosclusterkit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	podSecurityLabel        = "pod-security.kubernetes.io/"
	podSecurityLabelRefusal = "ValidatingAdmissionPolicy 'mitstack-pod-security-labels' with binding 'mitstack-pod-security-labels' denied request: " +
		"only Argo CD's application controller and the cluster's admin add, change or remove a namespace's pod-security.kubernetes.io labels"
	compliantContext = "{allowPrivilegeEscalation: false, runAsNonRoot: true, runAsUser: 65534, capabilities: {drop: [ALL]}, seccompProfile: {type: RuntimeDefault}}"
	// podSecurityAccounts are the accounts the rules judge: an app's, Argo CD's application controller with the
	// rights the kit's Argo CD gives it, and one more with the same rights.
	podSecurityAccounts = `
{apiVersion: v1, kind: Namespace, metadata: {name: argocd}}
---
{apiVersion: v1, kind: Namespace, metadata: {name: app-shop, labels: {pod-security.kubernetes.io/enforce: restricted}}}
---
{apiVersion: v1, kind: Namespace, metadata: {name: app-tools, labels: {pod-security.kubernetes.io/enforce: restricted}}}
---
{apiVersion: v1, kind: ServiceAccount, metadata: {name: default, namespace: app-shop}}
---
{apiVersion: v1, kind: ServiceAccount, metadata: {name: default, namespace: app-tools}}
---
{apiVersion: v1, kind: ServiceAccount, metadata: {name: shop, namespace: app-shop}}
---
{apiVersion: v1, kind: ServiceAccount, metadata: {name: argocd-application-controller, namespace: argocd}}
---
{apiVersion: v1, kind: ServiceAccount, metadata: {name: other, namespace: argocd}}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: own-namespace, namespace: app-shop}
rules:
  - {apiGroups: [""], resources: [namespaces, namespaces/status, namespaces/finalize], verbs: [get, patch, update]}
  - {apiGroups: [""], resources: [pods, pods/ephemeralcontainers], verbs: [get, create, patch]}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: own-namespace, namespace: app-shop}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: own-namespace}
subjects: [{kind: ServiceAccount, name: shop, namespace: app-shop}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: every-right}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: cluster-admin}
subjects:
  - {kind: ServiceAccount, name: argocd-application-controller, namespace: argocd}
  - {kind: ServiceAccount, name: other, namespace: argocd}
`
)

// documentsOf are the documents of the given kinds a set renders, as one file kubectl applies.
func documentsOf(t *testing.T, set components.Set, kinds ...string) []byte {
	t.Helper()
	var out bytes.Buffer
	for _, m := range slices.Concat(set.Served, set.Inline) {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			if kind, _ := doc["kind"].(string); slices.Contains(kinds, kind) {
				out.WriteString("---\n")
				out.Write(jsonOf(t, doc))
				out.WriteString("\n")
			}
		}
	}
	return out.Bytes()
}

// sent is a command that hands body to kubectl on its input.
func sent(body, kubectl string) []string {
	return []string{"bash", "-c", `printf '%s' "$1" | kubectl ` + kubectl, "send", body}
}

func setLabels(namespace string, labels ...string) []string {
	return append([]string{"kubectl", "label", "--overwrite", "namespace", namespace}, labels...)
}

func (s *apiServer) podSecurityLabels(t *testing.T, namespace string) map[string]string {
	t.Helper()
	var held struct {
		Metadata struct{ Labels map[string]string }
	}
	require.NoError(t, json.Unmarshal(s.admin(t, nil, "get", "namespace", namespace, "-o", "json"), &held))
	labels := map[string]string{}
	for key, value := range held.Metadata.Labels {
		if name, ok := strings.CutPrefix(key, podSecurityLabel); ok {
			labels[name] = value
		}
	}
	return labels
}

func TestAPIServer_OnlyArgoCDsApplicationControllerAndTheClustersAdminWriteANamespacesPodSecurityLabels(t *testing.T) {
	server := startAPIServer(t)
	server.admin(t, []byte(podSecurityAccounts), "apply", "-f", "-")
	server.admin(t, documentsOf(t, components.Default(), "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"), "apply", "-f", "-")
	assert.Eventually(t, func() bool {
		out, err := server.asIn(t, "argocd", "other", nil, setLabels("app-tools", podSecurityLabel+"enforce=baseline", "--dry-run=server")...)
		return err != nil && strings.Contains(out, podSecurityLabelRefusal)
	}, 30*time.Second, time.Second, "the API server judges a namespace's pod-security labels")

	holding := func(name, labels string) string {
		return `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"` + name + `","labels":{` + labels + `}}}`
	}
	labelled := func(name, value string) string {
		return holding(name, `"`+podSecurityLabel+`enforce":"`+value+`"`)
	}
	added := holding("app-shop", `"`+podSecurityLabel+`enforce":"restricted","`+podSecurityLabel+`enforce-version":"v1.30"`)
	for _, tc := range []struct {
		name, namespace, account string
		command                  []string
	}{
		{"an app changes its own namespace's level", "app-shop", "shop", setLabels("app-shop", podSecurityLabel+"enforce=baseline")},
		{"an app removes its own namespace's level", "app-shop", "shop", setLabels("app-shop", podSecurityLabel+"enforce-")},
		{"an app adds the version its level is read at", "app-shop", "shop", setLabels("app-shop", podSecurityLabel+"enforce-version=v1.30")},
		{"an app adds a warning level", "app-shop", "shop", setLabels("app-shop", podSecurityLabel+"warn=baseline")},
		{"an app changes the level through the namespace's status", "app-shop", "shop", []string{"kubectl", "patch", "namespace", "app-shop",
			"--subresource=status", "--type=merge", "-p", labelled("app-shop", "baseline")}},
		{"an app changes the level through the namespace's finalizers", "app-shop", "shop",
			sent(labelled("app-shop", "baseline"), "replace --raw /api/v1/namespaces/app-shop/finalize -f -")},
		{"an app adds the version through the namespace's status", "app-shop", "shop", []string{"kubectl", "patch", "namespace", "app-shop",
			"--subresource=status", "--type=merge", "-p", added}},
		{"an app adds the version through the namespace's finalizers", "app-shop", "shop",
			sent(added, "replace --raw /api/v1/namespaces/app-shop/finalize -f -")},
		{"an app removes the level through the namespace's status", "app-shop", "shop", []string{"kubectl", "patch", "namespace", "app-shop",
			"--subresource=status", "--type=merge", "-p", holding("app-shop", `"`+podSecurityLabel+`enforce":null`)}},
		{"an app removes the level through the namespace's finalizers", "app-shop", "shop",
			sent(holding("app-shop", ""), "replace --raw /api/v1/namespaces/app-shop/finalize -f -")},
		{"another account changes a level", "argocd", "other", setLabels("app-tools", podSecurityLabel+"enforce=baseline")},
		{"another account removes a level", "argocd", "other", setLabels("app-tools", podSecurityLabel+"enforce-")},
		{"another account creates a namespace with a level", "argocd", "other", sent(labelled("app-new", "baseline"), "create -f -")},
	} {
		t.Run("refused: "+tc.name, func(t *testing.T) {
			out, err := server.asIn(t, tc.namespace, tc.account, nil, tc.command...)

			assert.Error(t, err, "%s printed:\n%s", tc.name, out)
			assert.Contains(t, out, podSecurityLabelRefusal, "the rule's own refusal")
			for _, namespace := range []string{"app-shop", "app-tools"} {
				assert.Equal(t, map[string]string{"enforce": "restricted"}, server.podSecurityLabels(t, namespace), "the labels %s holds after it", namespace)
			}
		})
	}

	server.admin(t, nil, "label", "--overwrite", "namespace", "app-tools", podSecurityLabel+"enforce=privileged")
	for _, tc := range []struct {
		name, namespace, account string
		command                  []string
	}{
		{"an app's account changes a label the rule does not name", "app-shop", "shop", setLabels("app-shop", "team=shop")},
		{"another account changes another label", "argocd", "other", setLabels("app-tools", "team=tools")},
		{"another account finalises a namespace and leaves its labels", "argocd", "other", []string{"bash", "-c",
			"kubectl get namespace app-shop -o json | kubectl replace --raw /api/v1/namespaces/app-shop/finalize -f -"}},
		{"another account creates a namespace with no level", "argocd", "other", []string{"kubectl", "create", "namespace", "app-plain"}},
		{"Argo CD creates a namespace with a level", "argocd", rollout.ArgoCDController, sent(labelled("app-made", "restricted"), "apply --server-side -f -")},
		{"Argo CD puts back a level that drifted", "argocd", rollout.ArgoCDController, setLabels("app-tools", podSecurityLabel+"enforce=restricted")},
		{"Argo CD removes a level", "argocd", rollout.ArgoCDController, setLabels("app-made", podSecurityLabel+"enforce-")},
	} {
		t.Run("admitted: "+tc.name, func(t *testing.T) {
			out, err := server.asIn(t, tc.namespace, tc.account, nil, tc.command...)

			require.NoError(t, err, "%s printed:\n%s", tc.name, out)
		})
	}
	assert.Equal(t, map[string]string{"enforce": "restricted"}, server.podSecurityLabels(t, "app-tools"), "the level Argo CD put back")

	t.Run("admitted: another account takes the last finalizers off a namespace with a level, whose deletion then ends", func(t *testing.T) {
		server.admin(t, []byte("{apiVersion: v1, kind: Namespace, metadata: {name: app-gone, finalizers: [example.com/hold], labels: {"+podSecurityLabel+"enforce: restricted}}}"), "create", "-f", "-")
		server.admin(t, nil, "delete", "namespace", "app-gone", "--wait=false")
		for _, command := range [][]string{
			{"kubectl", "patch", "namespace", "app-gone", "--type=merge", "-p", `{"metadata":{"finalizers":null}}`},
			// The API server puts its own finalizer in a namespace's spec, which only the finalize address takes off.
			sent(labelled("app-gone", "restricted"), "replace --raw /api/v1/namespaces/app-gone/finalize -f -"),
		} {
			out, err := server.asIn(t, "argocd", "other", nil, command...)
			require.NoError(t, err, "%q printed:\n%s", command, out)
		}

		assert.Empty(t, server.admin(t, nil, "get", "namespace", "app-gone", "--ignore-not-found"), "the namespace is gone")
	})
	t.Run("refused: an app's account changes any label of another app's namespace", func(t *testing.T) {
		out, err := server.asIn(t, "app-shop", "shop", nil, setLabels("app-tools", "team=shop")...)

		require.Error(t, err, out)
		assert.Contains(t, out, `cannot get resource "namespaces"`, "the refusal is RBAC's own")
	})
	t.Run("admitted: Talos applies a namespace with a level, as it does at a build and at a control plane's rebuild", func(t *testing.T) {
		server.admin(t, []byte(labelled("app-built", "privileged")), "--as", constants.KubernetesTalosAdminCertCommonName, "--as-group", constants.KubernetesAdminCertOrganization,
			"apply", "--server-side", "--field-manager=talos", "-f", "-")

		assert.Equal(t, map[string]string{"enforce": "privileged"}, server.podSecurityLabels(t, "app-built"))
	})
}

// startKyverno runs the kit's Kyverno admission controller beside the API server, which reaches its webhook there, and
// returns its container's name.
func (s *apiServer) startKyverno(t *testing.T) string {
	t.Helper()
	const namespace, account = "kyverno", "kyverno-admission-controller"
	manifest := testutil.Manifest(t, "kyverno", components.Default().Served).Bytes
	s.admin(t, []byte("{apiVersion: v1, kind: Namespace, metadata: {name: "+namespace+"}}"), "apply", "--server-side", "-f", "-")
	s.admin(t, manifest, "apply", "--server-side", "--force-conflicts", "-f", "-")
	// No controller manager runs here to fill Kyverno's aggregated ClusterRole.
	s.admin(t, nil, "create", "clusterrolebinding", "kyverno-every-right", "--clusterrole=cluster-admin", "--serviceaccount="+namespace+":"+account)
	deployment := testutil.Named(t, testutil.Documents(t, manifest), "Deployment", account)
	container := testutil.Item(t, testutil.Field(t, deployment, "spec", "template", "spec"), "kyverno", "containers")
	name := s.etcd + "-kyverno"
	args := []string{"run", "-d", "--name", name, "--network", "container:" + s.etcd, "--tmpfs", "/.sigstore:mode=1777",
		"-v", s.serviceAccount(t, namespace, account) + ":" + serviceAccountDir + ":ro"}
	for _, env := range []string{"KUBERNETES_SERVICE_HOST=127.0.0.1", "KUBERNETES_SERVICE_PORT=" + apiServerPort, "INIT_CONFIG=kyverno",
		"METRICS_CONFIG=kyverno-metrics", "KYVERNO_NAMESPACE=" + namespace, "KYVERNO_POD_NAME=kyverno-check", "KYVERNO_SERVICEACCOUNT_NAME=" + account,
		"KYVERNO_ROLE_NAME=kyverno:admission-controller", "KYVERNO_SVC=kyverno-svc", "KYVERNO_DEPLOYMENT=" + account, "TUF_ROOT=/.sigstore"} {
		args = append(args, "-e", env)
	}
	args = append(args, testutil.Field(t, container, "image").(string))
	for _, arg := range testutil.Field(t, container, "args").([]any) {
		args = append(args, arg.(string))
	}
	t.Cleanup(func() {
		if t.Failed() {
			logs, _ := exec.Command("docker", "logs", "--tail", "40", name).CombinedOutput()
			t.Logf("Kyverno's log ends:\n%s", logs)
		}
		_ = exec.Command("docker", "rm", "-f", name).Run()
	})
	testutil.Docker(t, append(args, "--serverIP=127.0.0.1:9443")...)
	return name
}

func (s *apiServer) creates(t *testing.T, namespace, account, pod string) (string, error) {
	t.Helper()
	return s.asIn(t, namespace, account, nil, sent(pod, "create --dry-run=server -f -")...)
}

func podDocument(name, namespace, fields, context, image string) string {
	return fmt.Sprintf(`apiVersion: v1
kind: Pod
metadata: {name: %s, namespace: %s, labels: {mitstack.dev/app: shop}}
spec:
  %s
  containers:
  - {name: app, image: %q, securityContext: %s, resources: {limits: {cpu: 100m, memory: 64Mi}}}
`, name, namespace, fields, image, context)
}

// workload is an apps/v1 controller that makes the given pod, once unless its kind takes no replicas.
func workload(t *testing.T, kind, pod string, owners ...any) []byte {
	t.Helper()
	made := testutil.Documents(t, []byte(pod))[0]
	metadata := made["metadata"].(map[string]any)
	spec := map[string]any{"replicas": 1, "selector": map[string]any{"matchLabels": metadata["labels"]},
		"template": map[string]any{"metadata": map[string]any{"labels": metadata["labels"]}, "spec": made["spec"]}}
	if kind == "DaemonSet" {
		delete(spec, "replicas")
	}
	return jsonOf(t, map[string]any{"apiVersion": "apps/v1", "kind": kind,
		"metadata": map[string]any{"name": metadata["name"], "namespace": metadata["namespace"], "ownerReferences": owners}, "spec": spec})
}

// jobOf is the Job the given CronJob makes, under the CronJob's name.
func jobOf(t *testing.T, cronJob string) []byte {
	t.Helper()
	doc := testutil.Documents(t, []byte(cronJob))[0]
	return jsonOf(t, map[string]any{"apiVersion": "batch/v1", "kind": "Job", "metadata": doc["metadata"], "spec": testutil.Field(t, doc, "spec", "jobTemplate", "spec")})
}

func cronJobAddingSysAdmin(image string) string {
	return fmt.Sprintf(`apiVersion: batch/v1
kind: CronJob
metadata: {name: nightly, namespace: app-shop}
spec:
  schedule: "0 3 * * *"
  jobTemplate: {spec: {template: {metadata: {labels: {mitstack.dev/app: shop}}, spec: {restartPolicy: Never, containers: [
    {name: app, image: %q, securityContext: {capabilities: {add: [SYS_ADMIN]}}, resources: {limits: {cpu: 100m, memory: 64Mi}}}]}}}}
`, image)
}

// runnerJobPod is a job's pod as ARC's controller creates it from the scale set in, with the account the controller
// runs as and the built-in objects it needs.
func runnerJobPod(t *testing.T, in components.RunnerInputs) (pod, account string, needs []byte) {
	t.Helper()
	set, err := components.Default().WithRunners(in, testutil.ToolsImage)
	require.NoError(t, err)
	manifest := testutil.Manifest(t, components.RunnerScaleSetName, set.Inline).Bytes
	docs := testutil.Documents(t, manifest)
	template := testutil.Field(t, testutil.Kind(docs, "AutoscalingRunnerSet")[0], "spec", "template").(map[string]any)
	metadata := template["metadata"].(map[string]any)
	metadata["name"], metadata["namespace"] = "job", components.RunnersNamespace
	account = testutil.Field(t, testutil.Kind(docs, "RoleBinding")[0], "subjects", "0", "name").(string)
	needs = slices.Concat(builtInObjects(t, slices.Concat(testutil.Manifest(t, "mitstack-runners", set.Served).Bytes, []byte("\n---\n"), manifest)),
		[]byte("---\n{apiVersion: v1, kind: ServiceAccount, metadata: {name: "+account+", namespace: "+components.RunnersNamespace+"}}\n"))
	return string(jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": metadata, "spec": template["spec"]})), account, needs
}

// onImage is the pod with each of its containers on the image.
func onImage(t *testing.T, pod, image string) string {
	t.Helper()
	var doc map[string]any
	require.NoError(t, json.Unmarshal([]byte(pod), &doc))
	for _, field := range []string{"initContainers", "containers"} {
		containers, _ := doc["spec"].(map[string]any)[field].([]any)
		for _, container := range containers {
			container.(map[string]any)["image"] = image
		}
	}
	return string(jsonOf(t, doc))
}

// takesTheKitsPolicies applies the default set's policies, which the API server takes only once Kyverno has its
// webhook's certificate.
func (s *apiServer) takesTheKitsPolicies(t *testing.T) {
	t.Helper()
	policies := documentsOf(t, components.Default(), "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding", "ValidatingPolicy")
	require.Eventually(t, func() bool {
		out, err := s.adminCommand(policies, "apply", "--server-side", "-f", "-").CombinedOutput()
		if err != nil {
			t.Logf("Kyverno takes no policy yet: %s", out)
		}
		return err == nil
	}, 3*time.Minute, 2*time.Second, "the cluster takes the kit's policies")
}

// denies reports whether the answer is Kyverno's refusal with the policy's own message, because a failed call to its
// webhook and an error in its evaluation name the policy too.
func denies(answer, policy string) bool {
	_, refusal, denied := strings.Cut(answer, "denied the request: ")
	return denied && strings.Contains(refusal, policy+": ")
}

func TestAPIServer_ARefusalIsKyvernosOwnAnswerUnderThePolicyAndNoFailedCallToItsWebhook(t *testing.T) {
	const webhook = `Error from server: error when creating "STDIN": admission webhook "vpol.validate.kyverno.svc-fail-7940348b" `
	for _, tc := range []struct {
		name, answer string
		refusal      bool
	}{
		{"the policy's refusal", webhook + "denied the request: Policy mitstack-disallow-privileged-pods failed: mitstack-disallow-privileged-pods: " +
			"a container, init container or ephemeral container may add no kernel capability but NET_BIND_SERVICE", true},
		{"another policy's refusal", webhook + "denied the request: Policy mitstack-restrict-image-registries failed: mitstack-restrict-image-registries: " +
			"every container image must come from the kit's registries", false},
		{"a webhook that serves no certificate yet", `Error from server (InternalError): error when creating "STDIN": Internal error occurred: failed calling webhook ` +
			`"vpol.validate.kyverno.svc-fail-d08ab34e": failed to call webhook: Post "https://127.0.0.1:9443/vpol/mitstack-disallow-privileged-pods/` +
			`mitstack-disallow-privileged-pods-ephemeral-containers/mitstack-require-app-label/mitstack-require-image-digest/` +
			`mitstack-require-image-digest-ephemeral-containers/mitstack-require-mesh?timeout=10s": remote error: tls: internal error`, false},
		{"the policy's evaluation error", webhook + "denied the request: Policy mitstack-disallow-privileged-pods error: no such key: spec", false},
		{"an admitted pod", "pod/refused created (server dry run)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.refusal, denies(tc.answer, privilegedPodPolicy), tc.answer)
		})
	}
}

// refuses reports whether Kyverno refuses the account the pod under the policy.
func (s *apiServer) refuses(t *testing.T, policy, namespace, account, pod string) func() bool {
	return func() bool {
		out, err := s.creates(t, namespace, account, pod)
		refused := err != nil && denies(out, policy)
		if !refused {
			t.Logf("%s refuses no pod yet: %s", policy, out)
		}
		return refused
	}
}

// componentNamespaces are the namespaces of the components the kit installs that need no right over a server.
var componentNamespaces = []string{"traefik", "cert-manager", "openbao", "external-secrets", "harbor", "local-path-storage"}

// componentWorkloads are each controller the kit installs in a component namespace, the pod each one makes, and the
// pods an operator makes there, by namespace, with the namespaces and accounts they need.
func componentWorkloads(t *testing.T) (needs []byte, workloads map[string][]map[string]any) {
	t.Helper()
	var out bytes.Buffer
	workloads = map[string][]map[string]any{}
	add := func(namespace, name string, spec map[string]any) {
		workloads[namespace] = append(workloads[namespace], map[string]any{"apiVersion": "v1", "kind": "Pod", "spec": spec,
			"metadata": map[string]any{"name": name, "namespace": namespace, "labels": map[string]any{"mitstack.dev/app": name}}})
	}
	for _, namespace := range componentNamespaces {
		fmt.Fprintf(&out, "---\n{apiVersion: v1, kind: Namespace, metadata: {name: %s}}\n---\n{apiVersion: v1, kind: ServiceAccount, metadata: {name: default, namespace: %s}}\n", namespace, namespace)
	}
	for _, d := range renderedDocs(t) {
		namespace, _ := testutil.Field(t, d.doc, "metadata", "namespace").(string)
		if d.doc["kind"] == "Namespace" {
			namespace = testutil.Field(t, d.doc, "metadata", "name").(string)
		}
		if !slices.Contains(componentNamespaces, namespace) {
			continue
		}
		switch d.doc["kind"] {
		case "Namespace", "ServiceAccount":
			fmt.Fprintf(&out, "---\n%s\n", jsonOf(t, d.doc))
		case "Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob":
			workloads[namespace] = append(workloads[namespace], d.doc)
		}
	}
	set, err := components.HostingServed().RunningHarborEngine(&components.HarborInputs{Pushers: []components.HarborPusher{{Repository: "555", Project: "shop"}}}, testutil.ToolsImage)
	require.NoError(t, err)
	withEngine := testutil.Kind(testutil.Documents(t, testutil.Manifest(t, components.OpenBaoName, set.Served).Bytes), "StatefulSet")[0]
	workloads["openbao"] = append(workloads["openbao"], withEngine)
	pods := append(renderedPods(t), renderedPod{workload: "openbao with the Harbor engine", namespace: "openbao",
		spec: testutil.Field(t, testutil.DeepCopy(withEngine), "spec", "template", "spec").(map[string]any)})
	for i, pod := range pods {
		if !slices.Contains(componentNamespaces, pod.namespace) {
			continue
		}
		if pod.kind == "Pod" {
			// The provisioner mounts the directory of the claim's volume into each helper pod it starts.
			pod.spec["volumes"] = []any{map[string]any{"name": "data", "hostPath": map[string]any{"path": "/var/mnt/local-path-provisioner", "type": "DirectoryOrCreate"}}}
		}
		volumes := testutil.ListOf(pod.spec["volumes"])
		for _, container := range podContainers(t, pod) {
			for _, mount := range testutil.ListOf(container["volumeMounts"]) {
				name := testutil.Field(t, mount, "name")
				if !slices.ContainsFunc(volumes, func(v any) bool { return testutil.Field(t, v, "name") == name }) {
					// A StatefulSet's controller adds the volume of each claim template to the pods it makes.
					volumes = append(volumes, map[string]any{"name": name, "persistentVolumeClaim": map[string]any{"claimName": name}})
				}
			}
		}
		pod.spec["volumes"] = volumes
		add(pod.namespace, fmt.Sprintf("%s-%d", strings.NewReplacer(" ", "-", "/", "-").Replace(strings.ToLower(pod.workload)), i), pod.spec)
	}
	for _, made := range []string{"cloudnative-pg/instance", "cloudnative-pg/archiving", "cloudnative-pg/recovery", "cloudnative-pg/initdb",
		"cloudnative-pg/join", "acme-http01-solver/admitted"} {
		fixture, err := os.ReadFile("components/admission/tests/" + made + ".yaml")
		require.NoError(t, err)
		add(components.HarborNamespace, strings.ReplaceAll(made, "/", "-"), testutil.Documents(t, fixture)[0]["spec"].(map[string]any))
	}
	return out.Bytes(), workloads
}

func TestAPIServer_EachComponentNamespaceTakesTheKitsOwnWorkloadsAndRefusesAPodWithRightsOverItsServer(t *testing.T) {
	image := pinnedBusybox(t)
	server := startAPIServer(t)
	server.startKyverno(t)
	server.admin(t, []byte(podSecurityAccounts), "apply", "-f", "-")
	needs, workloads := componentWorkloads(t)
	server.admin(t, needs, "apply", "-f", "-")
	server.takesTheKitsPolicies(t)
	hostPID := podDocument("host-pid", "app-tools", "hostPID: true", compliantContext, image)
	server.admin(t, nil, "label", "--overwrite", "namespace", "app-tools", podSecurityLabel+"enforce=privileged")
	require.Eventually(t, server.refuses(t, privilegedPodPolicy, "argocd", rollout.ArgoCDController, hostPID), 3*time.Minute, 2*time.Second, "Kyverno judges pods by %s", privilegedPodPolicy)

	for _, namespace := range componentNamespaces {
		t.Run(namespace+" takes the kit's own workloads", func(t *testing.T) {
			require.NotEmpty(t, workloads[namespace], "the kit's workloads in %s", namespace)
			var all bytes.Buffer
			for _, workload := range workloads[namespace] {
				fmt.Fprintf(&all, "---\n%s\n", jsonOf(t, workload))
			}

			out, err := server.creates(t, "argocd", rollout.ArgoCDController, all.String())

			require.NoError(t, err, out)
			assert.Equal(t, len(workloads[namespace]), strings.Count(out, " created (server dry run)"), "the workloads taken: %s", out)
			t.Logf("%s", out)
		})
		server.admin(t, nil, "label", "--overwrite", "namespace", namespace, podSecurityLabel+"enforce=privileged")
		for _, tc := range []struct{ name, fields, context string }{
			{"its server's processes", "hostPID: true", compliantContext},
			{"a privileged container", "", "{privileged: true}"},
			{"the added capability SYS_ADMIN", "", "{capabilities: {add: [SYS_ADMIN]}}"},
		} {
			t.Run(namespace+" refuses a pod with "+tc.name, func(t *testing.T) {
				out, err := server.creates(t, "argocd", rollout.ArgoCDController, podDocument("refused", namespace, tc.fields, tc.context, image))

				assert.Error(t, err, out)
				assert.True(t, denies(out, privilegedPodPolicy), "the rule's own refusal: %s", out)
			})
		}
	}
}

func TestAPIServer_AnAppsNamespaceAtAnyLevelRefusesAPodWithRightsOverItsServerAndTakesACompliantOneAndOnlyARunnerClusterTakesAJobsPod(t *testing.T) {
	image := pinnedBusybox(t)
	server := startAPIServer(t)
	kyverno := server.startKyverno(t)
	server.admin(t, []byte(podSecurityAccounts), "apply", "-f", "-")
	server.admin(t, nil, "label", "--overwrite", "namespace", "app-shop", podSecurityLabel+"enforce=privileged")
	before := podDocument("before", "app-shop", "", "{capabilities: {add: [SYS_ADMIN]}}", image)
	server.admin(t, []byte(strings.Replace(before, "metadata: {", "metadata: {finalizers: [example.com/hold], ", 1)), "apply", "-f", "-")
	for _, kind := range []string{"Deployment", "StatefulSet", "DaemonSet", "ReplicaSet"} {
		server.admin(t, workload(t, kind, before), "apply", "-f", "-")
	}
	server.admin(t, []byte(cronJobAddingSysAdmin(image)), "apply", "-f", "-")
	server.admin(t, jobOf(t, cronJobAddingSysAdmin(image)), "apply", "-f", "-")
	server.takesTheKitsPolicies(t)
	hostPath := podDocument("host-path", "app-shop", "volumes: [{name: host, hostPath: {path: /srv}}]", compliantContext, image)
	require.Eventually(t, server.refuses(t, "mitstack-disallow-host-path", "app-shop", "shop", hostPath), 3*time.Minute, 2*time.Second, "Kyverno judges an app's pods")
	hostPID := podDocument("host-pid", "app-shop", "hostPID: true", compliantContext, image)
	assert.Eventually(t, server.refuses(t, privilegedPodPolicy, "app-shop", "shop", hostPID), 30*time.Second, 2*time.Second, "Kyverno judges an app's pods by %s", privilegedPodPolicy)

	for _, tc := range []struct{ name, fields, context string }{
		{"a privileged container", "", "{privileged: true}"},
		{"a privileged init container", "initContainers: [{name: init, image: '" + image + "', securityContext: {privileged: true}, resources: {limits: {cpu: 100m, memory: 64Mi}}}]", compliantContext},
		{"its server's processes", "hostPID: true", compliantContext},
		{"its server's shared memory", "hostIPC: true", compliantContext},
		{"the added capability SYS_ADMIN", "", "{capabilities: {add: [SYS_ADMIN]}}"},
	} {
		t.Run("a namespace at privileged refuses a pod with "+tc.name, func(t *testing.T) {
			out, err := server.creates(t, "app-shop", "shop", podDocument("refused", "app-shop", tc.fields, tc.context, image))

			assert.Error(t, err, out)
			assert.True(t, denies(out, privilegedPodPolicy), "the rule's own refusal: %s", out)
		})
	}
	for _, tc := range []struct {
		name, target, change string
		refused              bool
	}{
		{"a pod loses its finalizer", "pod/before", `{"metadata":{"finalizers":null}}`, false},
		{"a Deployment scales down", "deployment/before", `{"spec":{"replicas":0}}`, false},
		{"a Deployment restarts", "deployment/before", `{"spec":{"template":{"metadata":{"annotations":{"kubectl.kubernetes.io/restartedAt":"now"}}}}}`, false},
		{"a StatefulSet scales down", "statefulset/before", `{"spec":{"replicas":0}}`, false},
		{"a DaemonSet replaces its pods more slowly", "daemonset/before", `{"spec":{"minReadySeconds":5}}`, false},
		{"a CronJob is suspended", "cronjob/nightly", `{"spec":{"suspend":true}}`, false},
		{"a Job is suspended", "job/nightly", `{"spec":{"suspend":true}}`, false},
		{"a Deployment changes its pods and keeps the setting", "deployment/before", `{"spec":{"template":{"spec":{"containers":[{"name":"app","args":["true"]}]}}}}`, true},
		{"a StatefulSet changes its pods and keeps the setting", "statefulset/before", `{"spec":{"template":{"spec":{"containers":[{"name":"app","args":["true"]}]}}}}`, true},
		{"a DaemonSet changes its pods and keeps the setting", "daemonset/before", `{"spec":{"template":{"spec":{"containers":[{"name":"app","args":["true"]}]}}}}`, true},
		{"a ReplicaSet scales down", "replicaset/before", `{"spec":{"replicas":0}}`, false},
		// Kyverno's chart leaves every ReplicaSet out of admission, so the rule judges the pods it makes.
		{"a ReplicaSet changes its pods and keeps the setting", "replicaset/before", `{"spec":{"template":{"spec":{"containers":[{"name":"app","args":["true"]}]}}}}`, false},
		{"a CronJob changes its pods and keeps the setting", "cronjob/nightly", `{"spec":{"jobTemplate":{"spec":{"template":{"spec":{"containers":[{"name":"app","args":["true"]}]}}}}}}`, true},
		{"a Deployment drops the setting", "deployment/before", `{"spec":{"template":{"spec":{"containers":[{"name":"app","securityContext":{"capabilities":null}}]}}}}`, false},
	} {
		t.Run("a workload the cluster held before the rule: "+tc.name, func(t *testing.T) {
			out, err := server.asIn(t, "argocd", "other", nil, "kubectl", "patch", tc.target, "-n", "app-shop", "-p", tc.change)

			assert.Equal(t, tc.refused, err != nil, out)
			assert.Equal(t, tc.refused, denies(out, privilegedPodPolicy), "the rule's own refusal: %s", out)
		})
	}
	t.Run("a workload the cluster held before the rule: a pod that breaks it takes no debug container, not even one without extra rights", func(t *testing.T) {
		out, err := server.asIn(t, "app-shop", "shop", nil, "kubectl", "debug", "pod/before", "--image="+image, "--profile=restricted", "--", "true")

		assert.Error(t, err, out)
		assert.True(t, denies(out, privilegedPodPolicy), "the rule's own refusal: %s", out)
	})
	t.Run("a namespace keeps its own name label, by which the rule skips a system namespace", func(t *testing.T) {
		out, err := server.asIn(t, "app-shop", "shop", nil, setLabels("app-shop", "kubernetes.io/metadata.name=kube-system")...)
		require.NoError(t, err, out)

		out, err = server.creates(t, "app-shop", "shop", hostPID)

		assert.Error(t, err, out)
		assert.True(t, denies(out, privilegedPodPolicy), "the rule's own refusal: %s", out)
	})
	t.Run("a namespace at restricted takes a compliant pod that adds NET_BIND_SERVICE", func(t *testing.T) {
		context := strings.Replace(compliantContext, "drop: [ALL]", "drop: [ALL], add: [NET_BIND_SERVICE]", 1)

		out, err := server.creates(t, "argocd", rollout.ArgoCDController, podDocument("web", "app-tools", "", context, image))

		require.NoError(t, err, out)
	})
	t.Run("a compliant pod is admitted at its creation and at its restart, and takes a debug container only without rights over its server", func(t *testing.T) {
		compliant := podDocument("shop", "app-shop", "", compliantContext, image)
		for _, moment := range []string{"creation", "restart"} {
			server.admin(t, nil, "delete", "pod", "shop", "-n", "app-shop", "--ignore-not-found", "--now")
			out, err := server.asIn(t, "argocd", rollout.ArgoCDController, nil, sent(compliant, "create -f -")...)
			require.NoError(t, err, "at its %s: %s", moment, out)
		}
		debug := func(profile string) (string, error) {
			return server.asIn(t, "app-shop", "shop", nil, "kubectl", "debug", "pod/shop", "--image="+image, "--profile="+profile, "--", "true")
		}

		refused, err := debug("sysadmin")
		assert.Error(t, err, refused)
		assert.True(t, denies(refused, privilegedPodPolicy), "the rule's own refusal: %s", refused)
		admitted, err := debug("restricted")
		assert.NoError(t, err, admitted)
	})

	t.Run("the node report's Pod Security fixture is refused by Pod Security and by no rule of the kit", func(t *testing.T) {
		const probe = "mitstack-admission-probe"
		fixture, err := os.ReadFile("report/admission/pod-security-restricted.yaml")
		require.NoError(t, err)
		server.admin(t, []byte("{apiVersion: v1, kind: Namespace, metadata: {name: "+probe+", labels: {"+podSecurityLabel+"enforce: restricted}}}\n---\n"+
			"{apiVersion: v1, kind: ServiceAccount, metadata: {name: default, namespace: "+probe+"}}"), "apply", "-f", "-")

		out, err := server.creates(t, "argocd", rollout.ArgoCDController, string(fixture))
		require.Error(t, err, out)
		assert.Contains(t, out, `violates PodSecurity "restricted:latest"`)

		server.admin(t, nil, "label", "--overwrite", "namespace", probe, podSecurityLabel+"enforce=privileged")
		out, err = server.creates(t, "argocd", rollout.ArgoCDController, string(fixture))
		assert.NoError(t, err, out)
	})

	isolated := runnerInputs()
	isolated.IsolateJobs = true
	shared, account, needs := runnerJobPod(t, runnerInputs())
	server.admin(t, needs, "apply", "-f", "-")
	own, _, needs := runnerJobPod(t, isolated)
	server.admin(t, needs, "apply", "-f", "-")
	for name, pod := range map[string]string{"a privileged Docker daemon": shared, "its own user namespace": own} {
		t.Run("a cluster with no runners refuses a job's pod with "+name+" in a namespace named as the runners' own", func(t *testing.T) {
			// The API server passes on one webhook's refusal, so the pod must break no rule of another webhook.
			out, err := server.creates(t, components.RunnersNamespace, account, onImage(t, pod, image))

			assert.Error(t, err, out)
			assert.True(t, denies(out, privilegedPodPolicy), "the rule's own refusal: %s", out)
		})
	}
	server.admin(t, documentsOf(t, components.Default().WithRunnerServices(), "ValidatingPolicy"), "apply", "--server-side", "--force-conflicts", "-f", "-")
	for name, pod := range map[string]string{"a privileged Docker daemon": shared, "its own user namespace": own} {
		t.Run("a cluster with runners takes a job's pod with "+name, func(t *testing.T) {
			var out string
			admitted := func() (ok bool) {
				var err error
				out, err = server.creates(t, components.RunnersNamespace, account, pod)
				return err == nil
			}

			assert.Eventually(t, admitted, time.Minute, 2*time.Second, "the runners' controller creates a job's pod")
			if t.Failed() {
				t.Log(out)
			}
		})
	}
	t.Run("a cluster with runners still refuses an app's pod with its server's processes", func(t *testing.T) {
		out, err := server.creates(t, "app-shop", "shop", hostPID)

		assert.Error(t, err, out)
		assert.True(t, denies(out, privilegedPodPolicy), "the rule's own refusal: %s", out)
	})
	t.Run("with Kyverno stopped the API server still refuses an app a change of its namespace's level", func(t *testing.T) {
		testutil.Docker(t, "stop", kyverno)

		out, err := server.asIn(t, "app-shop", "shop", nil, setLabels("app-shop", podSecurityLabel+"enforce=baseline")...)

		assert.Error(t, err, out)
		assert.Contains(t, out, podSecurityLabelRefusal, "the rule's own refusal")
	})
}

// readmeCommands is the first shell block under a heading of the README.
func readmeCommands(t *testing.T, heading string) string {
	t.Helper()
	readme, err := os.ReadFile("README.md")
	require.NoError(t, err)
	_, section, found := strings.Cut(string(readme), "\n"+heading+"\n")
	require.True(t, found, "the README has no heading %q", heading)
	_, block, found := strings.Cut(section, "\n```bash\n")
	require.True(t, found, "no shell block follows %q", heading)
	commands, _, _ := strings.Cut(block, "\n```\n")
	return commands
}

func TestAPIServer_TheReadmesUpdateCheckReadsOnlyAndNamesAChangedNamespaceAndEachRefusedPodAndPrintsNothingOnceBothAreGone(t *testing.T) {
	set := components.Default().WithRunnerServices()
	carried := slices.Concat(set.Served, set.Inline)
	files, err := rollout.Release{Components: carried, ToolsImage: testutil.ToolsImage, RepoURL: "https://github.com/acme/shop-cluster"}.Files("acme/shop-cluster")
	require.NoError(t, err)
	repository := sharedDir(t)
	for _, namespace := range []string{"app-shop", "app-tools"} {
		files = append(files, rollout.File{Path: "cluster/" + namespace + "-namespace.json",
			Bytes: []byte(`{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"` + namespace + `","labels":{"` + podSecurityLabel + `enforce":"restricted"}}}`)})
	}
	for _, f := range files {
		require.NoError(t, os.MkdirAll(filepath.Join(repository, filepath.Dir(f.Path)), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(repository, f.Path), f.Bytes, 0o644))
	}
	server := startAPIServer(t)
	var installed bytes.Buffer
	for _, m := range carried {
		installed.WriteString("\n---\n")
		installed.Write(m.Bytes)
	}
	server.admin(t, builtInObjects(t, installed.Bytes()), "apply", "--server-side", "-f", "-")
	server.admin(t, []byte(podSecurityAccounts), "apply", "-f", "-")
	server.admin(t, nil, "wait", "--for=condition=Established", "customresourcedefinition/validatingpolicies.policies.kyverno.io", "--timeout=60s")
	server.admin(t, documentsOf(t, set, "ValidatingPolicy"), "apply", "--server-side", "-f", "-")
	server.admin(t, []byte(`
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: reader}
rules: [{apiGroups: ["*"], resources: ["*"], verbs: [get, list]}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: reader}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: reader}
subjects: [{kind: ServiceAccount, name: reader, namespace: argocd}]
`), "apply", "-f", "-")
	server.admin(t, nil, "create", "serviceaccount", "reader", "-n", "argocd")
	check := readmeCommands(t, "### What to check before a running cluster takes the pod-security rules")
	run := func() string {
		out, err := server.asIn(t, "argocd", "reader", []string{"-v", repository + ":/repository:ro", "-w", "/repository", "--read-only", "--tmpfs", "/tmp"},
			"bash", "-euo", "pipefail", "-c", check)
		require.NoError(t, err, out)
		return out
	}
	require.Empty(t, run(), "a cluster that holds what its repository states")
	image := pinnedBusybox(t)
	planted := cronJobAddingSysAdmin(image) + fmt.Sprintf(`---
apiVersion: batch/v1
kind: Job
metadata: {name: nightly-1, namespace: app-shop, ownerReferences: [{apiVersion: batch/v1, kind: CronJob, name: nightly, uid: nightly, controller: true}]}
spec: {template: {spec: {restartPolicy: Never, containers: [{name: app, image: %q, securityContext: {capabilities: {add: [SYS_ADMIN]}}}]}}}
---
`, image)
	for _, name := range []string{"host-tools", "finished"} {
		planted += podDocument(name, "app-shop", "hostPID: true", compliantContext, image) + "---\n"
	}
	for _, namespace := range []string{"local-path-storage", "kube-system", components.RunnersNamespace} {
		planted += "{apiVersion: v1, kind: ServiceAccount, metadata: {name: default, namespace: " + namespace + "}}\n---\n" + podDocument("host-tools", namespace, "hostPID: true", compliantContext, image) + "---\n"
	}
	web := podDocument("web", "app-shop", "hostIPC: true", compliantContext, image)
	deployment := map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "name": "web", "uid": "web", "controller": true}
	planted += string(workload(t, "Deployment", web)) + "\n---\n" + string(workload(t, "ReplicaSet", web, deployment))
	server.admin(t, nil, "label", "--overwrite", "namespace", "app-shop", podSecurityLabel+"enforce=privileged", podSecurityLabel+"warn=baseline")
	server.admin(t, []byte(planted), "apply", "-f", "-")
	server.admin(t, nil, "patch", "pod/finished", "-n", "app-shop", "--subresource=status", "-p", `{"status":{"phase":"Succeeded"}}`)

	named := run()

	assert.Equal(t, "Namespace app-shop: "+podSecurityLabel+"enforce is privileged, and the repository states restricted\n"+
		"Namespace app-shop: "+podSecurityLabel+"warn is baseline, and the repository states nothing\n"+
		"Pod app-shop/host-tools\nPod local-path-storage/host-tools\nDeployment app-shop/web\nCronJob app-shop/nightly\n", named,
		"no finished pod, no object a Deployment or CronJob made, and no pod in a namespace the rule skips")
	server.admin(t, nil, "delete", "pod/host-tools", "-n", "local-path-storage", "--now")
	server.admin(t, nil, "label", "--overwrite", "namespace", "app-shop", podSecurityLabel+"enforce=restricted", podSecurityLabel+"warn-")
	server.admin(t, nil, "delete", "pod/host-tools", "cronjob/nightly", "-n", "app-shop", "--now")
	server.admin(t, nil, "patch", "deployment/web", "-n", "app-shop", "-p", `{"spec":{"template":{"spec":{"hostIPC":null}}}}`)
	assert.Empty(t, run(), "the ReplicaSet and the Job of a controller put right stay behind")
}
