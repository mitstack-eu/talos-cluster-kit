//go:build apiserver

// The kit's admission policies, enforced by the Kyverno the kit ships, let the garbage collector finish the deletion of
// an object they refuse, and still refuse every change that breaks a rule.
package talosclusterkit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	judgedNamespace = "app-shop"
	// holdingFinalizer keeps an object whose deletion was asked for, as a finalizer whose controller is still at work does.
	holdingFinalizer = "mitstack.dev/apiserver-check-hold"
	anyDigest        = "@sha256:bdf57e528e45e4433820e045b29b4597825a1c9e38353532d90a01445013f82e"
	// unsignedImage is the object that holds another image's signature, which nothing signed.
	unsignedImage = "ghcr.io/mitstack-eu/talos-cluster-kit-tools@sha256:a44ec3d0346ad35195e4d59c51c31ffe8831cf4be4fe372fe3250bf6c50575d4"
)

// brokenRules holds, for each policy that denies an update, a change that takes an object it admits to one it refuses.
var brokenRules = []struct {
	name, policy string
	kinds        []string
	newOnly      []string // whose existing objects Kubernetes itself keeps from this change
	breakIt      func(judged map[string]any)
}{
	{"a host path", "mitstack-disallow-host-path", []string{"Deployment"}, []string{"Pod"}, func(pod map[string]any) {
		pod["spec"].(map[string]any)["volumes"] = []any{map[string]any{"name": "node", "hostPath": map[string]any{"path": "/var"}}}
	}},
	{"no app label", "mitstack-require-app-label", []string{"Pod", "Deployment"}, nil, func(pod map[string]any) {
		pod["metadata"].(map[string]any)["labels"] = map[string]any{"app": "shop"}
	}},
	{"an image named by its tag", "mitstack-require-image-digest", []string{"Pod", "Deployment"}, nil, setContainer("image", "ghcr.io/mitstack-eu/shop:v1")},
	{"the host network", "mitstack-require-mesh", []string{"Deployment"}, []string{"Pod"}, func(pod map[string]any) {
		pod["spec"].(map[string]any)["hostNetwork"] = true
	}},
	{"the annotation of a pod the mesh leaves out", "mitstack-require-mesh", []string{"Pod", "Deployment"}, nil, func(pod map[string]any) {
		pod["metadata"].(map[string]any)["annotations"] = map[string]any{"sidecar.istio.io/status": "{}"}
	}},
	{"rights over its server", privilegedPodPolicy, []string{"Deployment"}, []string{"Pod"}, func(pod map[string]any) {
		pod["spec"].(map[string]any)["hostPID"] = true
		setContainer("securityContext", map[string]any{"privileged": true, "capabilities": map[string]any{"add": []any{"SYS_ADMIN"}}})(pod)
	}},
	{"no limits", "mitstack-require-resource-limits", []string{"Deployment"}, []string{"Pod"}, setContainer("resources", map[string]any{})},
	{"an image from another registry", "mitstack-restrict-image-registries", []string{"Pod", "Deployment"}, nil, setContainer("image", "docker.io/library/nginx"+anyDigest)},
	{"an unsigned image", components.SignaturePolicyName, []string{"Pod", "Deployment"}, nil, setContainer("image", unsignedImage)},
	{"a plain port", "mitstack-require-strict-mtls", []string{"PeerAuthentication"}, nil, func(policy map[string]any) {
		policy["spec"].(map[string]any)["portLevelMtls"] = map[string]any{"8080": map[string]any{"mode": "PERMISSIVE"}}
	}},
	{"an authority of another namespace", "mitstack-restrict-trust-issuers", []string{"Certificate", "CertificateRequest"}, nil, func(request map[string]any) {
		request["spec"].(map[string]any)["issuerRef"] = map[string]any{"kind": "ClusterIssuer", "name": "openbao-ca"}
	}},
}

func setContainer(field string, value any) func(map[string]any) {
	return func(pod map[string]any) {
		pod["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)[field] = value
	}
}

func TestAPIServer_AnObjectAPolicyRefusesFinishesItsDeletionAndNoOtherChangeThatBreaksARulePasses(t *testing.T) {
	c := startAdmission(t)
	brokenKinds := []string{"Pod", "Deployment", "CronJob", "PeerAuthentication", "Certificate", "CertificateRequest"}
	for _, kind := range brokenKinds {
		c.admin(t, jsonOf(t, brokenByEveryRule(kind, "broken")), "create", "-f", "-")
	}
	c.beingDeleted(t, brokenByEveryRule("PeerAuthentication", "open-and-deleting"))
	policies := denyingPolicies(t)
	c.enforce(t, policies)

	t.Run("every policy that denies an update has a rule here", func(t *testing.T) {
		var tested []string
		for _, rule := range brokenRules {
			tested = append(tested, rule.policy)
		}
		slices.Sort(tested)
		assert.Equal(t, slices.Sorted(maps.Keys(policies)), slices.Compact(tested))
	})

	for _, kind := range brokenKinds {
		t.Run("a "+kind+" that breaks every rule goes once it is deleted", func(t *testing.T) {
			c.admin(t, nil, "delete", kind, "broken", "-n", judgedNamespace, "--cascade=foreground", "--wait=false")

			c.awaitGone(t, kind, "broken")
		})
	}

	t.Run("a second plain port on a PeerAuthentication being deleted is refused", func(t *testing.T) {
		openPort := c.stored(t, "PeerAuthentication", "open-and-deleting")
		openPort["spec"].(map[string]any)["portLevelMtls"].(map[string]any)["9090"] = map[string]any{"mode": "PERMISSIVE"}

		out, err := c.dryRun(t, "replace", openPort)

		require.Error(t, err, "the API server took %v", openPort)
		assert.Contains(t, out, "mitstack-require-strict-mtls:")
	})

	policyNames := slices.Collect(maps.Keys(policies))
	kinds := map[string]bool{}
	for _, rule := range brokenRules {
		refused := func(name, verb string, object map[string]any) {
			t.Run(name+rule.name+" is refused", func(t *testing.T) {
				rule.breakIt(judgedPart(object))
				namesOnlyAnotherRule := func(out string) bool {
					return !denies(out, rule.policy) && slices.ContainsFunc(policyNames, func(policy string) bool { return denies(out, policy) })
				}

				out, err := c.dryRun(t, verb, object)
				// The API server passes on the refusal of one webhook, any of those whose rules the change breaks.
				for try := 0; try < 20 && err != nil && namesOnlyAnotherRule(out); try++ {
					out, err = c.dryRun(t, verb, object)
				}

				require.Error(t, err, "the API server took %v", object)
				assert.Contains(t, out, rule.policy+":")
			})
		}
		for _, kind := range slices.Concat(rule.kinds, rule.newOnly) {
			refused("a new "+kind+" with ", "create", conforming(kind, "new"))
		}
		for _, kind := range rule.kinds {
			if !kinds[kind] {
				kinds[kind] = true
				c.admin(t, jsonOf(t, conforming(kind, "live")), "create", "-f", "-")
				c.beingDeleted(t, conforming(kind, "deleting"))
			}
			refused("a "+kind+" changed to ", "replace", c.stored(t, kind, "live"))
			refused("a "+kind+" being deleted, changed to ", "replace", c.stored(t, kind, "deleting"))
		}
	}
}

// conforming is an object of kind that every policy admits.
func conforming(kind, name string) map[string]any {
	object := func(version string, spec map[string]any) map[string]any {
		return map[string]any{"apiVersion": version, "kind": kind, "metadata": map[string]any{"name": name, "namespace": judgedNamespace}, "spec": spec}
	}
	labels := map[string]any{"app": "shop", "mitstack.dev/app": "shop"}
	pod := map[string]any{"automountServiceAccountToken": false, "containers": []any{map[string]any{"name": "shop", "image": "ghcr.io/mitstack-eu/shop" + anyDigest,
		"resources": map[string]any{"limits": map[string]any{"cpu": "100m", "memory": "64Mi"}}}}}
	switch kind {
	case "Pod":
		o := object("v1", pod)
		o["metadata"].(map[string]any)["labels"] = labels
		return o
	case "Deployment":
		return object("apps/v1", map[string]any{"selector": map[string]any{"matchLabels": map[string]any{"app": "shop"}},
			"template": map[string]any{"metadata": map[string]any{"labels": labels}, "spec": pod}})
	case "CronJob":
		pod["restartPolicy"] = "Never"
		return object("batch/v1", map[string]any{"schedule": "0 3 * * *", "jobTemplate": map[string]any{"spec": map[string]any{
			"template": map[string]any{"metadata": map[string]any{"labels": labels}, "spec": pod}}}})
	case "PeerAuthentication":
		return object("security.istio.io/v1", map[string]any{"selector": map[string]any{"matchLabels": labels}, "mtls": map[string]any{"mode": "STRICT"}})
	case "Certificate":
		return object("cert-manager.io/v1", map[string]any{"secretName": name, "dnsNames": []any{"shop.example.com"}, "issuerRef": map[string]any{"name": "shop"}})
	case "CertificateRequest":
		return object("cert-manager.io/v1", map[string]any{"request": "c2hvcA==", "issuerRef": map[string]any{"name": "shop"}})
	}
	panic("no conforming " + kind)
}

// judgedPart is the part of object its policy judges: the pod a controller's template makes, and otherwise object itself.
func judgedPart(object map[string]any) map[string]any {
	spec := object["spec"].(map[string]any)
	if job, ok := spec["jobTemplate"].(map[string]any); ok {
		spec = job["spec"].(map[string]any)
	}
	if template, ok := spec["template"].(map[string]any); ok {
		return template
	}
	return object
}

func brokenByEveryRule(kind, name string) map[string]any {
	object := conforming(kind, name)
	judgedAs := kind
	if kind == "CronJob" {
		judgedAs = "Deployment"
	}
	for i, rule := range brokenRules {
		if !slices.Contains(slices.Concat(rule.kinds, rule.newOnly), judgedAs) {
			continue
		}
		judged := judgedPart(object)
		if containers, ok := judged["spec"].(map[string]any)["containers"].([]any); ok {
			// A rule breaks the first container, so each gets its own and none undoes another's change.
			added := maps.Clone(containers[len(containers)-1].(map[string]any))
			added["name"] = fmt.Sprintf("shop-%d", i)
			judged["spec"].(map[string]any)["containers"] = slices.Insert(containers, 0, any(added))
		}
		rule.breakIt(judged)
	}
	return object
}

// denyingPolicies are the Kyverno policies of a cluster that hosts the platform and has a signer list, by name, that can
// deny the update a deletion ends with, which leaves out one that judges a subresource alone.
func denyingPolicies(t *testing.T) map[string]map[string]any {
	t.Helper()
	signed, err := components.SignaturePolicy(testedSigners, "")
	require.NoError(t, err)
	hosting, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	set := components.Default()
	policies := map[string]map[string]any{}
	for _, m := range slices.Concat(set.Served, set.Inline, hosting.Served, hosting.Inline, signed) {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			if doc["kind"] != "ValidatingPolicy" && doc["kind"] != "ImageValidatingPolicy" {
				continue
			}
			for _, r := range testutil.Field(t, doc, "spec", "matchConstraints", "resourceRules").([]any) {
				whole := func(resource any) bool { return !strings.Contains(resource.(string), "/") }
				if slices.Contains(testutil.Field(t, r, "operations").([]any), "UPDATE") && slices.ContainsFunc(testutil.Field(t, r, "resources").([]any), whole) {
					policies[testutil.Field(t, doc, "metadata", "name").(string)] = doc
				}
			}
		}
	}
	return policies
}

// admission is an API server whose requests the Kyverno the kit ships judges, with the garbage collector that finishes
// a foreground deletion.
type admission struct {
	*apiServer
	kyverno, collector *followedContainer
}

func startAdmission(t *testing.T) *admission {
	t.Helper()
	c := &admission{apiServer: startAPIServer(t)}
	hosting, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	set := components.Default()
	kyverno := testutil.Manifest(t, "kyverno", set.Served, set.Inline).Bytes
	c.admin(t, kyverno, "apply", "--server-side", "-f", "-")
	for _, m := range []components.Manifest{testutil.Manifest(t, "istio-base", set.Served, set.Inline), testutil.Manifest(t, "cert-manager", hosting.Served)} {
		c.admin(t, listOf(t, testutil.Kind(testutil.Documents(t, m.Bytes), "CustomResourceDefinition")), "apply", "--server-side", "-f", "-")
	}
	c.admin(t, nil, "wait", "--for=condition=Established", "--timeout=2m", "crd", "--all")
	c.admin(t, nil, "create", "namespace", judgedNamespace)
	c.admin(t, nil, "create", "serviceaccount", "default", "-n", judgedNamespace)
	// The second controller fills Kyverno's aggregated ClusterRoles.
	c.collector = followLogs(t, c.run(t, "garbage-collector", talosImage(t, "registry.k8s.io/kube-controller-manager"),
		"--entrypoint", "/usr/local/bin/kube-controller-manager", "--",
		"--kubeconfig=/keys/admin.kubeconfig", "--leader-elect=false", "--controllers=garbage-collector-controller,clusterrole-aggregation-controller",
		"--use-service-account-credentials", "--service-account-private-key-file=/keys/serving.key"))
	c.kyverno = c.startKyverno(t, kyverno)
	return c
}

// startKyverno runs the admission controller's container as its Deployment runs it, reached at its address rather than
// through its Service, which the bare API server cannot route to.
func (c *admission) startKyverno(t *testing.T, rendered []byte) *followedContainer {
	t.Helper()
	deployment := testutil.Named(t, testutil.Documents(t, rendered), "Deployment", "kyverno-admission-controller")
	namespace := testutil.Field(t, deployment, "metadata", "namespace").(string)
	pod := testutil.Field(t, deployment, "spec", "template", "spec")
	container := testutil.Item(t, pod, "kyverno", "containers")
	args := []string{"--read-only", "--tmpfs", "/.sigstore:uid=65534",
		"-v", c.serviceAccount(t, namespace, testutil.Field(t, pod, "serviceAccountName").(string)) + ":" + serviceAccountDir + ":ro",
		"-e", "KUBERNETES_SERVICE_HOST=127.0.0.1", "-e", "KUBERNETES_SERVICE_PORT=" + apiServerPort}
	for _, env := range testutil.Field(t, container, "env").([]any) {
		if testutil.Field(t, env, "name") == "KYVERNO_POD_NAME" {
			args = append(args, "-e", "KYVERNO_POD_NAME=kyverno-admission-controller-0")
			continue
		}
		args = append(args, "-e", envVariable(t, env, namespace))
	}
	args = append(args, "--", "--serverIP=127.0.0.1:9443")
	for _, flag := range testutil.Field(t, container, "args").([]any) {
		args = append(args, flag.(string))
	}
	return followLogs(t, c.run(t, "kyverno", testutil.Field(t, container, "image").(string), args...))
}

// enforce applies policies and returns once each refuses a new object that breaks its rule alone.
func (c *admission) enforce(t *testing.T, policies map[string]map[string]any) {
	t.Helper()
	c.apply(t, listOf(t, slices.Collect(maps.Values(policies))))
	for _, rule := range brokenRules {
		probe := conforming(rule.kinds[0], "probe")
		rule.breakIt(judgedPart(probe))
		var out string
		refused := func() bool {
			var err error
			out, err = c.dryRun(t, "create", probe)
			return err != nil && strings.Contains(out, rule.policy+":")
		}
		if !assert.Eventually(t, refused, 2*time.Minute, time.Second) {
			require.FailNow(t, "Kyverno never enforced "+rule.policy, "a %s with %s got: %s\nKyverno printed:\n%s", rule.kinds[0], rule.name, out, c.kyverno.log())
		}
	}
}

// apply applies policies once Kyverno serves the webhook that checks them.
func (c *admission) apply(t *testing.T, policies []byte) {
	t.Helper()
	var out []byte
	applied := func() bool {
		var err error
		out, err = c.adminCommand(policies, "apply", "-f", "-").CombinedOutput()
		return err == nil
	}
	if !assert.Eventually(t, applied, time.Minute, time.Second) {
		require.FailNow(t, "Kyverno never took the policies", "%s", out)
	}
}

func (c *admission) dryRun(t *testing.T, verb string, object map[string]any) (string, error) {
	t.Helper()
	out, err := c.adminCommand(jsonOf(t, object), verb, "--dry-run=server", "-f", "-").CombinedOutput()
	return string(out), err
}

// beingDeleted creates object and asks for its deletion, which its finalizer holds until the test ends.
func (c *admission) beingDeleted(t *testing.T, object map[string]any) {
	t.Helper()
	metadata := object["metadata"].(map[string]any)
	metadata["finalizers"] = []any{holdingFinalizer}
	c.admin(t, jsonOf(t, object), "create", "-f", "-")
	c.admin(t, nil, "delete", object["kind"].(string), metadata["name"].(string), "-n", judgedNamespace, "--wait=false")
}

// stored is the object as the API server holds it, with every field it defaults.
func (c *admission) stored(t *testing.T, kind, name string) map[string]any {
	t.Helper()
	var object map[string]any
	require.NoError(t, json.Unmarshal(c.admin(t, nil, "get", kind, name, "-n", judgedNamespace, "-o", "json"), &object))
	return object
}

func (c *admission) awaitGone(t *testing.T, kind, name string) {
	t.Helper()
	gone := func() bool {
		return len(bytes.TrimSpace(c.admin(t, nil, "get", kind, name, "-n", judgedNamespace, "--ignore-not-found", "-o", "name"))) == 0
	}
	if !assert.Eventually(t, gone, 30*time.Second, time.Second) {
		held := c.admin(t, nil, "get", kind, name, "-n", judgedNamespace, "-o", "jsonpath={.metadata.deletionTimestamp} {.metadata.finalizers}")
		var refusal string
		for line := range strings.Lines(c.collector.log()) {
			if _, denied, found := strings.Cut(line, "admission webhook"); found && strings.Contains(line, `Kind:\"`+kind+`\"`) {
				refusal = denied
			}
		}
		require.FailNow(t, fmt.Sprintf("the %s is still being deleted", kind), "its deletion mark and finalizers: %s\nthe garbage collector's last refusal: %s", held, refusal)
	}
}

func listOf(t *testing.T, docs []map[string]any) []byte {
	t.Helper()
	data, err := yaml.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": docs})
	require.NoError(t, err)
	return data
}
