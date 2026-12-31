package talosclusterkit

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

type renderedDoc struct {
	doc    map[string]any
	source string
}

func (d renderedDoc) String() string {
	metadata, _ := d.doc["metadata"].(map[string]any)
	return fmt.Sprintf("%s: %v %v", d.source, d.doc["kind"], metadata["name"])
}

// sharedDocs is what renderedDocs parses once for the process and hands out only as copies.
var sharedDocs []renderedDoc

func renderedDocs(t *testing.T) []renderedDoc {
	t.Helper()
	if sharedDocs == nil {
		var docs []renderedDoc
		for source, manifest := range renderedManifests(t) {
			for _, doc := range testutil.Documents(t, manifest) {
				docs = append(docs, renderedDoc{doc, source})
			}
		}
		sharedDocs = docs
	}
	docs := make([]renderedDoc, len(sharedDocs))
	for i, d := range sharedDocs {
		docs[i] = renderedDoc{testutil.DeepCopy(d.doc), d.source}
	}
	return docs
}

// ruin empties every map and zeroes every list in v.
func ruin(v reflect.Value) {
	switch v.Kind() {
	case reflect.Interface:
		ruin(v.Elem())
	case reflect.Map:
		for entry := v.MapRange(); entry.Next(); {
			ruin(entry.Value())
		}
		v.Clear()
	case reflect.Slice:
		for i := range v.Len() {
			ruin(v.Index(i))
		}
		v.Clear()
	}
}

func TestRenderedDocs_AndManifestsShowNoCallerTheChangesAnotherMadeToItsOwn(t *testing.T) {
	seen := func() (docs []string) {
		for _, d := range renderedDocs(t) {
			docs = append(docs, fmt.Sprint(d.source, d.doc))
		}
		return docs
	}
	docs, manifests := seen(), fmt.Sprintf("%s", renderedManifests(t))
	require.NotEmpty(t, docs, "the documents the kit renders")

	for _, d := range renderedDocs(t) {
		ruin(reflect.ValueOf(d.doc))
	}
	ruin(reflect.ValueOf(renderedManifests(t)))

	assert.True(t, slices.Equal(docs, seen()), "every document as the first caller saw it")
	assert.True(t, manifests == fmt.Sprintf("%s", renderedManifests(t)), "every manifest as the first caller saw it")
}

func TestManifests_NoWebhookConfigurationFailsOpen(t *testing.T) {
	var open []string
	for _, d := range renderedDocs(t) {
		if d.doc["kind"] != "ValidatingWebhookConfiguration" && d.doc["kind"] != "MutatingWebhookConfiguration" {
			continue
		}
		for _, w := range d.doc["webhooks"].([]any) {
			if policy := w.(map[string]any)["failurePolicy"]; policy != "Fail" {
				open = append(open, fmt.Sprintf("%s webhook %v has failurePolicy %v", d, w.(map[string]any)["name"], policy))
			}
		}
	}

	slices.Sort(open)
	assert.Empty(t, open, "Argo CD compares the rendered policy, and a controller rewrites a policy of Ignore to Fail once it is ready")
}

func TestManifests_AnAutoscalerNeedsTheMetricsAPIItReadsAndIstiodRunsOneReplicaWithout(t *testing.T) {
	var autoscalers []string
	servesMetrics := false
	for _, d := range renderedDocs(t) {
		switch d.doc["kind"] {
		case "HorizontalPodAutoscaler":
			autoscalers = append(autoscalers, d.String())
		case "APIService":
			servesMetrics = servesMetrics || testutil.Field(t, d.doc, "spec", "group") == "metrics.k8s.io"
		}
	}
	istiod := testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "istiod", components.Default().Served).Bytes), "Deployment")[0]

	assert.True(t, servesMetrics || len(autoscalers) == 0, "the set renders %v and registers no APIService for metrics.k8s.io, so each reads Degraded", autoscalers)
	if !servesMetrics {
		assert.EqualValues(t, 1, istiod["spec"].(map[string]any)["replicas"], "without a replica count the Deployment is left to an autoscaler the cluster cannot serve")
	}
}

func TestManifests_IstiodSpreadsItsCopiesOneToANodeOverTheNodesThatMayTakeThem(t *testing.T) {
	for _, set := range []struct {
		name string
		set  components.Set
	}{{"the default set", components.Default()}, {"the hosting set", components.HostingServed()}} {
		t.Run(set.name, func(t *testing.T) {
			docs := testutil.Documents(t, testutil.Manifest(t, "istiod", set.set.Served).Bytes)
			istiod := testutil.Named(t, docs, "Deployment", "istiod")
			selector := testutil.Field(t, istiod, "spec", "selector")

			assert.Equal(t, []any{map[string]any{
				"maxSkew": 1, "topologyKey": "kubernetes.io/hostname", "whenUnsatisfiable": "DoNotSchedule", "labelSelector": selector,
				"matchLabelKeys": []any{"pod-template-hash"}, "nodeTaintsPolicy": "Honor",
			}}, testutil.Field(t, istiod, "spec", "template", "spec", "topologySpreadConstraints"),
				"one copy per node, counting no tainted, cordoned or unreachable node, so a copy whose node is lost may start beside the other")
			assert.Empty(t, testutil.Kind(docs, "PodDisruptionBudget"), "the build renders no budget, which the release adds where two nodes may take istiod")
			assert.Empty(t, testutil.Kind(docs, "HorizontalPodAutoscaler"), "a fixed count, which Argo CD reads Synced")
		})
	}
}

func TestManifests_NoCronJobLetsARunThatNeverEndsHoldBackItsLaterRunsOrCutsARunShortOfItsOwnDeadline(t *testing.T) {
	var held, cut, seen []string
	for _, d := range renderedDocs(t) {
		if d.doc["kind"] != "CronJob" {
			continue
		}
		seen = append(seen, d.String())
		policy, _ := testutil.Field(t, d.doc, "spec").(map[string]any)["concurrencyPolicy"].(string)
		deadline, bounded := testutil.Field(t, d.doc, "spec", "jobTemplate", "spec").(map[string]any)["activeDeadlineSeconds"]

		switch schedule := testutil.Field(t, d.doc, "spec", "schedule").(string); {
		case policy == "Forbid":
			held = append(held, d.String())
		case policy == "Replace" && bounded && time.Duration(deadline.(int))*time.Second >= shortestGap(t, schedule):
			cut = append(cut, fmt.Sprintf("%s: a %vs deadline on %q", d, deadline, schedule))
		}
	}
	require.NotEmpty(t, seen, "the CronJobs the kit renders")
	assert.Empty(t, held, "a run whose pod sits on a node with no kubelet never ends, and under Forbid it holds back every later run; of %d CronJobs", len(seen))
	assert.Empty(t, cut, "Replace ends a run still active at the next one, so a run within its deadline must end before then")
}

func TestManifests_EveryScheduledJobNamesItsSubscriptionAndEveryObjectThatNamesOneNamesItsResource(t *testing.T) {
	var scheduled, withoutSubscription, withoutResource []string
	for _, d := range renderedDocs(t) {
		parts, isScheduled := map[string]any{d.String(): d.doc}, d.doc["kind"] == "CronJob"
		if isScheduled {
			scheduled = append(scheduled, d.String())
			run := testutil.Field(t, d.doc, "spec", "jobTemplate")
			parts[d.String()+", its Jobs"], parts[d.String()+", its pods"] = run, testutil.Field(t, run, "spec", "template")
		}
		for name, part := range parts {
			labels := labelsOf(part)
			namesSubscription := labels["mitstack.dev/subscription"] != nil
			if isScheduled && !namesSubscription {
				withoutSubscription = append(withoutSubscription, name)
			}
			if (isScheduled || namesSubscription) && labels["mitstack.dev/resource"] == nil {
				withoutResource = append(withoutResource, name)
			}
		}
	}

	slices.Sort(withoutSubscription)
	slices.Sort(withoutResource)
	require.NotEmpty(t, scheduled, "the CronJobs the kit renders")
	assert.Empty(t, withoutSubscription, "of %d scheduled jobs, those without mitstack.dev/subscription", len(scheduled))
	assert.Empty(t, withoutResource, "scheduled jobs and labelled objects without mitstack.dev/resource")
}

// labelsOf is the labels object's metadata holds, and nil when it holds none.
func labelsOf(object any) map[string]any {
	doc, _ := object.(map[string]any)
	metadata, _ := doc["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	return labels
}

// shortestGap is the shortest time between two runs of a schedule that runs every day.
func shortestGap(t *testing.T, schedule string) time.Duration {
	t.Helper()
	fields := strings.Fields(cmp.Or(map[string]string{"@hourly": "0 * * * *", "@daily": "0 0 * * *"}[schedule], schedule))
	require.Equal(t, []string{"*", "*", "*"}, fields[2:], "the schedule %q runs every day", schedule)
	gap, last := 24*time.Hour, -24*60
	for minute := range 2 * 24 * 60 {
		if cronTakes(t, fields[0], minute%60) && cronTakes(t, fields[1], minute/60%24) {
			gap, last = min(gap, time.Duration(minute-last)*time.Minute), minute
		}
	}
	return gap
}

// cronTakes tells whether a cron field, a list of "*", "n" or "a-b" each with an optional step, takes value.
func cronTakes(t *testing.T, field string, value int) bool {
	t.Helper()
	for _, part := range strings.Split(field, ",") {
		span, step, _ := strings.Cut(part, "/")
		first, last, _ := strings.Cut(strings.Replace(span, "*", "0-59", 1), "-")
		var low, high, every int
		_, err := fmt.Sscan(first+" "+cmp.Or(last, first)+" "+cmp.Or(step, "1"), &low, &high, &every)
		require.NoError(t, err, "the cron field %q", field)
		if value >= low && value <= high && (value-low)%every == 0 {
			return true
		}
	}
	return false
}

func TestManifests_DeclareNoEmptyLabelsOrAnnotationsMap(t *testing.T) {
	var empty []string
	for _, d := range renderedDocs(t) {
		metadata, _ := d.doc["metadata"].(map[string]any)
		for _, key := range []string{"labels", "annotations"} {
			if m, ok := metadata[key].(map[string]any); ok && len(m) == 0 {
				empty = append(empty, fmt.Sprintf("%s declares empty %s", d, key))
			}
		}
	}

	slices.Sort(empty)
	assert.Empty(t, empty, "the API server stores no empty map, so the live object never matches the committed one")
}

func TestManifests_TraefiksOwnIngressTellsArgoCDToLeaveItOutOfItsApplicationsHealth(t *testing.T) {
	docs := testutil.Documents(t, testutil.Manifest(t, "traefik", components.HostingServed().Served).Bytes)

	ready := testutil.Named(t, docs, "Ingress", "ready")

	assert.Equal(t, "true", testutil.Field(t, ready, "metadata", "annotations", "argocd.argoproj.io/ignore-healthcheck"),
		"Argo CD counts an Ingress as Progressing until a running Traefik wrote its status")
}

func TestDropEmptyMetadataMaps(t *testing.T) {
	for _, tc := range []struct{ name, in, want string }{
		{"drops a map written on two lines", "metadata:\n  labels:\n    {}\n  annotations:\n    {}\n  name: a\n", "metadata:\n  name: a\n"},
		{"drops a map written inline in each document", "---\nmetadata:\n  labels: {}\n  name: a\n---\nmetadata:\n  name: b\n  annotations: {}\nspec: {}\n", "---\nmetadata:\n  name: a\n---\nmetadata:\n  name: b\nspec: {}\n"},
		{"keeps a filled map", "metadata:\n  labels:\n    app: a\n  annotations:\n    {}\n  name: a\n", "metadata:\n  labels:\n    app: a\n  name: a\n"},
		{"keeps an empty map below the top-level metadata", "metadata:\n  name: a\nspec:\n  labels: {}\n  template:\n    metadata:\n      labels:\n        {}\n      annotations: {}\n  properties:\n    labels: {}\ndata:\n  script: |\n    metadata:\n      labels: {}\n", ""},
		{"keeps a null map before the next document", "metadata:\n  name: a\n  labels:\n---\nkind: B\n", ""},
		{"keeps a null map at the end of the file", "metadata:\n  name: a\n  labels:\n", ""},
		{"keeps a null map before another key", "metadata:\n  annotations:\n  name: a\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "rendered.yaml")
			require.NoError(t, os.WriteFile(file, []byte(tc.in), 0o644))

			got, err := testutil.RunBash(t, `. "$1" && drop_empty_metadata_maps "$2" && cat "$2"`, os.Environ(), "scripts/lib/empty-maps.sh", file)

			require.NoError(t, err, got)
			if tc.want == "" {
				tc.want = tc.in
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestKeepOffBurstNodes(t *testing.T) {
	const placed = "affinity:\n  nodeAffinity:\n    requiredDuringSchedulingIgnoredDuringExecution:\n      nodeSelectorTerms:\n" +
		"        - matchExpressions:\n            - key: mitstack.dev/burst\n              operator: DoesNotExist\n"
	at := func(indent int) string {
		pad := strings.Repeat(" ", indent)
		return pad + strings.ReplaceAll(strings.TrimSuffix(placed, "\n"), "\n", "\n"+pad) + "\n"
	}
	for _, tc := range []struct{ name, in, want string }{
		{"places the pod of a Deployment with no affinity",
			"kind: Deployment\nspec:\n  template:\n    metadata:\n      labels:\n        app: a\n    spec:\n      containers:\n        - name: a\n",
			"kind: Deployment\nspec:\n  template:\n    metadata:\n      labels:\n        app: a\n    spec:\n" + at(6) + "      containers:\n        - name: a\n"},
		{"adds the node affinity beside a pod anti-affinity",
			"kind: StatefulSet\nspec:\n  template:\n    spec:\n      affinity:\n        podAntiAffinity:\n          preferredDuringSchedulingIgnoredDuringExecution: []\n      containers: []\n" +
				"  volumeClaimTemplates:\n    - metadata:\n        name: data\n      spec:\n        accessModes: [ReadWriteOnce]\n",
			"kind: StatefulSet\nspec:\n  template:\n    spec:\n      affinity:\n" + strings.TrimPrefix(at(6), "      affinity:\n") +
				"        podAntiAffinity:\n          preferredDuringSchedulingIgnoredDuringExecution: []\n      containers: []\n" +
				"  volumeClaimTemplates:\n    - metadata:\n        name: data\n      spec:\n        accessModes: [ReadWriteOnce]\n"},
		{"places the pod of a CronJob and of a Job in the next document",
			"---\nkind: CronJob\nspec:\n  jobTemplate:\n    spec:\n      template:\n        spec:\n          containers: []\n---\nkind: Job\nspec:\n  template:\n    spec:\n      containers: []\n",
			"---\nkind: CronJob\nspec:\n  jobTemplate:\n    spec:\n      template:\n        spec:\n" + at(10) + "          containers: []\n" +
				"---\nkind: Job\nspec:\n  template:\n    spec:\n" + at(6) + "      containers: []\n"},
		{"leaves a DaemonSet, which runs on every node, and a document holding no workload",
			"kind: DaemonSet\nspec:\n  template:\n    spec:\n      containers: []\n---\nkind: ConfigMap\ndata:\n  pod: |\n    spec:\n      template:\n        spec: {}\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "rendered.yaml")
			require.NoError(t, os.WriteFile(file, []byte(tc.in), 0o644))

			got, err := testutil.RunBash(t, `. "$1" && keep_off_burst_nodes "$2" && cat "$2"`, os.Environ(), "scripts/lib/burst-placement.sh", file)

			require.NoError(t, err, got)
			if tc.want == "" {
				tc.want = tc.in
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestKeepOffBurstNodes_FailsOnAPodWhoseNodeAffinityItWouldHaveToMerge(t *testing.T) {
	file := filepath.Join(t.TempDir(), "rendered.yaml")
	require.NoError(t, os.WriteFile(file, []byte("kind: Deployment\nmetadata:\n  name: placed\nspec:\n  template:\n    spec:\n      affinity:\n"+
		"        nodeAffinity:\n          preferredDuringSchedulingIgnoredDuringExecution: []\n      containers: []\n"), 0o644))

	got, err := testutil.RunBash(t, `. "$1" && keep_off_burst_nodes "$2"`, os.Environ(), "scripts/lib/burst-placement.sh", file)

	require.Error(t, err, got)
	assert.Contains(t, got, "Deployment placed")
}

// istiodChartRole is the chart's text of the rules narrow_istiod_role reads and edits, among comments and rules it keeps,
// followed by another ClusterRole holding the same wildcard.
const istiodChartRole = `---
kind: ClusterRole
metadata:
  name: istiod-clusterrole-istio-system
rules:
  # istio configuration
  - apiGroups: ["config.istio.io", "security.istio.io", "networking.istio.io", "extensions.istio.io"]
    verbs: ["get", "watch", "list"]
    resources: ["*"]
  - apiGroups: ["networking.istio.io"]
    verbs: [ "get", "watch", "list", "update", "patch", "create", "delete" ]
    resources: [ "workloadentries" ]

  # ingress controller
  - apiGroups: ["networking.k8s.io"]
    resources: ["ingresses/status"]
    verbs: ["*"]
  - apiGroups: ["gateway.networking.k8s.io", "gateway.networking.x-k8s.io"]
    resources: ["*"]
    verbs: ["get", "watch", "list"]
  - apiGroups: ["gateway.networking.x-k8s.io"]
    resources:
    - xbackendtrafficpolicies/status
    verbs: ["update", "patch"]
  - apiGroups: ["gateway.networking.k8s.io"]
    resources:
    - httproutes/status
    - gateways/status
    verbs: ["update", "patch"]
  - apiGroups: ["gateway.networking.k8s.io"]
    resources: ["gatewayclasses"]
    verbs: ["create", "update", "patch", "delete"]
---
kind: ClusterRole
metadata: {name: istiod-gateway-controller-istio-system}
rules:
  - apiGroups: ["config.istio.io", "security.istio.io", "networking.istio.io", "extensions.istio.io"]
    verbs: ["get", "watch", "list"]
    resources: ["*"]
`

// istioBaseCRDs is a base render whose CRDs of the role's Istio groups are four, beside a CRD of the telemetry group,
// which the role's rule does not name, and one outside Istio.
var istioBaseCRDs = "---\nkind: Namespace\n" + istioCRDs + crd("example.com", "widgets")

var istioCRDs = crd("extensions.istio.io", "wasmplugins") + `  versions:
  - schema:
      openAPIV3Schema:
        properties:
          group:
            type: string
          plural:
            type: string
` + crd("networking.istio.io", "virtualservices") + crd("networking.istio.io", "gateways") +
	crd("security.istio.io", "authorizationpolicies") + crd("telemetry.istio.io", "telemetries")

const (
	istioWildcard   = "\"extensions.istio.io\"]\n    verbs: [\"get\", \"watch\", \"list\"]\n    resources: [\"*\"]\n"
	ingressWildcard = "    resources: [\"ingresses/status\"]\n    verbs: [\"*\"]\n"
	gatewayWildcard = "\"gateway.networking.x-k8s.io\"]\n    resources: [\"*\"]\n"
	xStatusRule     = "  - apiGroups: [\"gateway.networking.x-k8s.io\"]\n    resources:\n    - xbackendtrafficpolicies/status\n    verbs: [\"update\", \"patch\"]\n"
	statusRule      = "  - apiGroups: [\"gateway.networking.k8s.io\"]\n    resources:\n    - httproutes/status\n    - gateways/status\n    verbs: [\"update\", \"patch\"]\n"
)

// crd is a CustomResourceDefinition of group whose plural is plural, as the base render writes one.
func crd(group, plural string) string {
	return "---\nkind: CustomResourceDefinition\nspec:\n  group: " + group + "\n  names:\n    plural: " + plural + "\n"
}

// changed is text with its first old replaced by new, failing the test when text holds no old.
func changed(t *testing.T, text, old, new string) string {
	t.Helper()
	require.Contains(t, text, old)
	return strings.Replace(text, old, new, 1)
}

// narrowIstiodRole runs narrow_istiod_role over role and base written to files, returning its output and the role after.
func narrowIstiodRole(t *testing.T, role, base string) (out, after string, err error) {
	t.Helper()
	dir := t.TempDir()
	roleFile, baseFile := filepath.Join(dir, "istiod.yaml"), filepath.Join(dir, "istio-base.yaml")
	require.NoError(t, os.WriteFile(roleFile, []byte(role), 0o644))
	require.NoError(t, os.WriteFile(baseFile, []byte(base), 0o644))

	out, err = testutil.RunBash(t, `. "$1" && narrow_istiod_role "$2" "$3"`, os.Environ(), "scripts/lib/istiod-role.sh", roleFile, baseFile)

	written, readErr := os.ReadFile(roleFile)
	require.NoError(t, readErr)
	return out, string(written), err
}

func TestNarrowIstiodRole(t *testing.T) {
	narrowed := changed(t, changed(t, istiodChartRole, istioWildcard, "\"extensions.istio.io\"]\n    verbs: [\"get\", \"watch\", \"list\"]\n"+
		"    resources: [\"authorizationpolicies\", \"gateways\", \"virtualservices\", \"wasmplugins\"]\n"),
		ingressWildcard, "    resources: [\"ingresses/status\"]\n    verbs: [\"update\"]\n")
	meshroutes := func(role string) string {
		return changed(t, role, "    - gateways/status\n", "    - gateways/status\n    - meshroutes/status\n")
	}
	for _, tc := range []struct{ name, role, want string }{
		{"names the Istio CRDs of the rule's groups, the Gateway API status rules' names and update on ingress status",
			istiodChartRole, changed(t, narrowed, gatewayWildcard,
				"\"gateway.networking.x-k8s.io\"]\n    resources: [\"gateways\", \"httproutes\", \"xbackendtrafficpolicies\"]\n")},
		{"passes through a name the chart adds to a status rule",
			meshroutes(istiodChartRole), changed(t, meshroutes(narrowed), gatewayWildcard,
				"\"gateway.networking.x-k8s.io\"]\n    resources: [\"gateways\", \"httproutes\", \"meshroutes\", \"xbackendtrafficpolicies\"]\n")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, after, err := narrowIstiodRole(t, tc.role, istioBaseCRDs)

			require.NoError(t, err, out)
			assert.Equal(t, tc.want, after)
		})
	}
}

func TestNarrowIstiodRole_FailsNamingTheTextOrRuleItDidNotFind(t *testing.T) {
	type failure struct {
		name, role, base string
		names            []string
	}
	cases := []failure{
		{"the chart lists Istio's resources itself",
			changed(t, istiodChartRole, istioWildcard, strings.Replace(istioWildcard, `"*"`, `"sidecars"`, 1)), istioBaseCRDs,
			[]string{`resources: ["*"]`, ".istio.io"}},
		{"the chart grants every Istio resource in two rules",
			changed(t, istiodChartRole, "  - apiGroups: [\"config.istio.io\"", "  - apiGroups: [\"config.istio.io\", \"extensions.istio.io\"]\n"+
				"    verbs: [\"get\"]\n    resources: [\"*\"]\n  - apiGroups: [\"config.istio.io\""), istioBaseCRDs,
			[]string{`resources: ["*"]`, ".istio.io"}},
		{"the chart narrows the verbs on ingress status itself",
			changed(t, istiodChartRole, ingressWildcard, strings.Replace(ingressWildcard, `"*"`, `"update", "patch"`, 1)), istioBaseCRDs,
			[]string{`verbs: ["*"]`, "ingresses/status"}},
		{"the chart lists the Gateway API resources itself",
			changed(t, istiodChartRole, gatewayWildcard, strings.Replace(gatewayWildcard, `"*"`, `"httproutes"`, 1)), istioBaseCRDs,
			[]string{`resources: ["*"]`, "gateway.networking.k8s.io", "gateway.networking.x-k8s.io"}},
		{"the render holds no istiod ClusterRole",
			changed(t, istiodChartRole, "name: istiod-clusterrole-istio-system", "name: istiod-clusterrole-mesh"), istioBaseCRDs,
			[]string{"istiod-clusterrole-istio-system"}},
		{"the base render defines no CRD of the rule's Istio groups",
			istiodChartRole, changed(t, istioBaseCRDs, istioCRDs, ""), []string{"CustomResourceDefinition", "networking.istio.io"}},
	}
	for _, rule := range []struct{ group, text, entry string }{
		{"gateway.networking.x-k8s.io", xStatusRule, "xbackendtrafficpolicies"},
		{"gateway.networking.k8s.io", statusRule, "httproutes"},
	} {
		prefix := "the status rule of " + rule.group
		cases = append(cases,
			failure{prefix + " is missing", changed(t, istiodChartRole, rule.text, ""), istioBaseCRDs, []string{"status rule", rule.group}},
			failure{prefix + " is doubled", changed(t, istiodChartRole, rule.text, rule.text+rule.text), istioBaseCRDs, []string{"status rule", rule.group}},
			failure{prefix + " holds a name without /status", changed(t, istiodChartRole, "    - "+rule.entry+"/status\n", "    - "+rule.entry+"\n"),
				istioBaseCRDs, []string{rule.entry, "/status"}})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, _, err := narrowIstiodRole(t, tc.role, tc.base)

			require.Error(t, err, out)
			for _, name := range tc.names {
				assert.Contains(t, out, name)
			}
		})
	}
}

func TestManifests_IstiodNamesEachIstioAndGatewayAPIResourceItReadsAndOnlyUpdatesIngressStatus(t *testing.T) {
	served := components.Default().Served
	role := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "istiod", served).Bytes), "ClusterRole", "istiod-clusterrole-istio-system")
	var istio, gateway []string
	for _, crd := range testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "istio-base", served).Bytes), "CustomResourceDefinition") {
		istio = append(istio, testutil.Field(t, crd, "spec", "names", "plural").(string))
	}
	granted := map[string][]string{}
	for _, raw := range testutil.ListOf(role["rules"]) {
		rule := raw.(map[string]any)
		assert.NotContains(t, fmt.Sprint(rule["resources"], rule["verbs"]), "*", "%v grants every resource or verb", rule)
		key := fmt.Sprint(rule["apiGroups"], rule["verbs"])
		for _, resource := range testutil.ListOf(rule["resources"]) {
			granted[key] = append(granted[key], resource.(string))
			if strings.HasPrefix(key, "[gateway.networking.") && strings.HasSuffix(key, " [update patch]") {
				gateway = append(gateway, strings.TrimSuffix(resource.(string), "/status"))
			}
		}
	}
	slices.Sort(istio)
	slices.Sort(gateway)

	assert.Equal(t, istio, granted["[config.istio.io security.istio.io networking.istio.io authentication.istio.io rbac.istio.io telemetry.istio.io extensions.istio.io] [get watch list]"],
		"istiod reads each Istio resource the base render defines, by name")
	assert.Equal(t, gateway, granted["[gateway.networking.k8s.io gateway.networking.x-k8s.io] [get watch list]"],
		"istiod reads each Gateway API resource whose status it writes, by name")
	assert.Equal(t, []string{"ingresses/status"}, granted["[networking.k8s.io] [update]"], "istiod only updates an Ingress's status")
}

// boundToItsVolumesNode is whether pod is the local path provisioner's helper, which the provisioner binds by name to
// the node holding the volume it makes or removes, a burst member's included.
func boundToItsVolumesNode(pod renderedPod) bool {
	return strings.HasSuffix(pod.source, "/local-path-provisioner") && pod.workload == pod.source+" helperPod.yaml"
}

// refusesBurstNodes is whether each required node selector term of spec holds a pod off a node with the burst label.
func refusesBurstNodes(spec map[string]any) bool {
	return refusesNodesLabelled(spec, components.BurstLabel)
}

// refusesNodesLabelled is whether each required node selector term of spec holds a pod off a node with label.
func refusesNodesLabelled(spec map[string]any, label string) bool {
	affinity, _ := spec["affinity"].(map[string]any)
	node, _ := affinity["nodeAffinity"].(map[string]any)
	required, _ := node["requiredDuringSchedulingIgnoredDuringExecution"].(map[string]any)
	terms, _ := required["nodeSelectorTerms"].([]any)
	for _, raw := range terms {
		term, _ := raw.(map[string]any)
		expressions, _ := term["matchExpressions"].([]any)
		if !slices.ContainsFunc(expressions, func(e any) bool {
			m, _ := e.(map[string]any)
			return m["key"] == label && m["operator"] == "DoesNotExist"
		}) {
			return false
		}
	}
	return len(terms) > 0
}

// runsAJob is whether pod is the runner pod of a scale set, which runs a job and may run on a burst member.
func runsAJob(pod renderedPod) bool {
	return pod.kind == "AutoscalingRunnerSet" && strings.HasSuffix(pod.where, ".spec.template.spec")
}

func TestManifests_EveryPodButADaemonSetsStaysOffBurstMembersUnlessItRunsOnTheControlPlane(t *testing.T) {
	var free []string

	for _, pod := range renderedPods(t) {
		selector, _ := pod.spec["nodeSelector"].(map[string]any)
		_, onControlPlane := selector[controlPlaneRole]
		if pod.kind != "DaemonSet" && !onControlPlane && !boundToItsVolumesNode(pod) && !runsAJob(pod) && !refusesBurstNodes(pod.spec) {
			free = append(free, pod.where)
		}
	}

	slices.Sort(free)
	assert.Equal(t, "mitstack.dev/burst", components.BurstLabel, "the label each burst member's node carries")
	assert.Empty(t, free, "a pod free to run on a burst member holds that member out of its idle window, and moves when it goes")
}

func TestManifests_TheControlPlanesCredentialsRenderThePodsTheirInputsCallForEachKeptOffBurstMembers(t *testing.T) {
	bySource := map[string][]renderedPod{}
	for _, pod := range renderedPods(t) {
		bySource[pod.source] = append(bySource[pod.source], pod)
	}

	for _, tc := range []struct {
		name, source string
		want         []string
	}{
		{"a cluster reading its repository with the platform's token and leasing telemetry runs the enrolment, the token renewal and the lease",
			tokenAndLeaseCredentials, []string{"mitstack-enrolment", "mitstack-repository-token", "mitstack-telemetry-lease"}},
		{"a cluster reading its repository with a deploy key and naming no lease resource runs the enrolment alone",
			deployKeyCredentials, []string{"mitstack-enrolment"}},
		{"a cluster that runs runners runs the runner token's lease alone", runnerCredentials, []string{"mitstack-runner-lease"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got, free []string
			for _, pod := range bySource[tc.source] {
				got = append(got, pod.workload)
				if !refusesBurstNodes(pod.spec) {
					free = append(free, pod.where)
				}
			}

			slices.Sort(got)
			assert.Equal(t, tc.want, got, "the pods %s renders", tc.source)
			assert.Empty(t, free, "the pods of %s with no required node affinity %s DoesNotExist", tc.source, components.BurstLabel)
		})
	}
}

func TestManifests_TheRunnerServicesKeepARCsControllerAndTheListenerOffBurstMembersWhileOnlyTheRunnerPodMayRunOnOne(t *testing.T) {
	var controller, listeners, runners []renderedPod
	for _, pod := range renderedPods(t) {
		switch {
		case pod.source == "runners/gha-runner-scale-set-controller":
			controller = append(controller, pod)
		case pod.source == "runners/mitstack-runner-scale-set" && strings.HasSuffix(pod.where, ".spec.listenerTemplate.spec"):
			listeners = append(listeners, pod)
		case pod.source == "runners/mitstack-runner-scale-set" && runsAJob(pod):
			runners = append(runners, pod)
		}
	}

	require.NotEmpty(t, controller, "the controller's pods")
	require.Len(t, listeners, len(components.RunnerSizes), "the listener's pod template of each size's scale set")
	require.Len(t, runners, len(components.RunnerSizes), "the runner's pod template of each size's scale set")
	for _, pod := range append(controller, listeners...) {
		assert.True(t, refusesBurstNodes(pod.spec), "%s has no required node affinity %s DoesNotExist, and a burst member goes with the idle window", pod.where, components.BurstLabel)
	}
}

// runsOnTheControlPlane is whether spec selects the control-plane nodes and tolerates the NoSchedule taint they keep
// when apps run on workers alone.
func runsOnTheControlPlane(spec map[string]any) bool {
	selector, _ := spec["nodeSelector"].(map[string]any)
	_, selects := selector[controlPlaneRole]
	return selects && testutil.ToleratesControlPlane(spec)
}

func TestManifests_TheRunnerServicesRunEveryPodThatHoldsTheRunnerTokenOnTheControlPlaneAndEachJobOffIt(t *testing.T) {
	var holders, jobs []renderedPod
	for _, pod := range renderedPods(t) {
		switch {
		case pod.source == "runners/gha-runner-scale-set-controller" && pod.kind == "Deployment",
			pod.source == "runners/mitstack-runner-scale-set" && strings.HasSuffix(pod.where, ".spec.listenerTemplate.spec"),
			pod.source == runnerCredentials && pod.workload == "mitstack-runner-lease":
			holders = append(holders, pod)
		case runsAJob(pod):
			jobs = append(jobs, pod)
		}
	}

	require.Len(t, holders, 2+len(components.RunnerSizes), "the pods of ARC's controller, the lease job and each size's listener")
	require.Len(t, jobs, len(components.RunnerSizes), "the runner's pod template of each size's scale set")
	for _, pod := range holders {
		assert.True(t, runsOnTheControlPlane(pod.spec), "%s holds the runner token, so it selects %s and tolerates its NoSchedule taint, where no job runs",
			pod.where, controlPlaneRole)
	}
	for _, job := range jobs {
		assert.True(t, refusesNodesLabelled(job.spec, controlPlaneRole), "%s has no required node affinity %s DoesNotExist, so a job may run beside the runner token",
			job.where, controlPlaneRole)
	}
}

func secretReaders(t *testing.T, namespace, secret string) []string {
	t.Helper()
	var docs []map[string]any
	for _, d := range renderedDocs(t) {
		docs = append(docs, d.doc)
	}
	return testutil.SecretReaders(t, docs, namespace, secret)
}

func TestManifests_OnlyTheComponentsThatServeEveryNamespacesSecretsReadThem(t *testing.T) {
	assert.Equal(t, []string{"argocd/argocd-application-controller", "cert-manager/cert-manager", "cert-manager/cert-manager-cainjector", "cnpg-system/cloudnative-pg", "cnpg-system/plugin-barman-cloud", "external-secrets/external-secrets", "istio-system/istiod", "kube-system/sealed-secrets-controller", "traefik/traefik"}, secretReaders(t, "app-shop", "shop-database"), "no manifest names app-shop, so only a right over every namespace's Secrets reads one there")
}

func TestManifests_KyvernosControllersReadOnlyTheKindsTheKitsPoliciesMatchOrGenerate(t *testing.T) {
	docs, read := testutil.Documents(t, testutil.Manifest(t, "kyverno", components.Default().Served).Bytes), []any{"get", "list", "watch"}
	reads := func(group string, kinds ...any) any {
		return map[string]any{"apiGroups": []any{group}, "resources": kinds, "verbs": read}
	}

	bindings := slices.Concat(testutil.Kind(docs, "ClusterRoleBinding"), testutil.Kind(docs, "RoleBinding"))
	require.NotEmpty(t, bindings)
	for _, binding := range bindings {
		assert.NotEqual(t, "view", testutil.Field(t, binding, "roleRef", "name"), "%v: view reads far more than the policies need, in every namespace", testutil.Field(t, binding, "metadata", "name"))
	}
	assert.Equal(t, []any{reads("", "pods"), reads("apps", "daemonsets", "deployments", "replicasets", "statefulsets"), reads("batch", "cronjobs", "jobs"), reads("cert-manager.io", "certificaterequests", "certificates"), reads("security.istio.io", "peerauthentications")}, testutil.Field(t, testutil.Named(t, docs, "ClusterRole", "kyverno:reports-controller:additional"), "rules"))
	assert.Equal(t, []any{reads("networking.k8s.io", "networkpolicies")}, testutil.Field(t, testutil.Named(t, docs, "ClusterRole", "kyverno:background-controller:additional"), "rules"))
}

func TestManifests_NoRoleBindingLetsARunnerJobsServiceAccountReadTheRunnerTokenOrTheSweepsCopyOfIt(t *testing.T) {
	var accounts []string
	for _, scaleSet := range slices.Sorted(maps.Keys(smallestServerOf)) {
		accounts = append(accounts, components.RunnersNamespace+"/"+testutil.Field(t, runnerPod(t, scaleSet).spec, "serviceAccountName").(string))
	}
	cases := map[string]struct{ namespace, secret, witness string }{
		"the token ARC registers the scale set with, which ARC's controller reads": {components.RunnersNamespace, components.RunnerTokenSecret,
			components.RunnersNamespace + "/arc-gha-rs-controller"},
		"the copy the report's sweep removes dead runners with, which the report's namespace holds": {nodeconfig.TalosAPINamespace,
			components.RunnerSweepTokenSecret, "argocd/argocd-application-controller"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			readers := secretReaders(t, tc.namespace, tc.secret)

			assert.Contains(t, readers, tc.witness, "a reader the cluster needs, which shows the search finds one")
			for _, account := range accounts {
				assert.NotContains(t, readers, account, "the account %s a size's jobs run as", account)
			}
			for _, group := range []string{"group:system:serviceaccounts", "group:system:serviceaccounts:" + components.RunnersNamespace, "group:system:authenticated"} {
				assert.NotContains(t, readers, group, "a group that holds the accounts %v the jobs run as", accounts)
			}
		})
	}
}

// mountsSecret is whether spec mounts the Secret named secret, as a volume of its own or as a projected source.
func mountsSecret(spec map[string]any, secret string) bool {
	for _, raw := range testutil.ListOf(spec["volumes"]) {
		volume, _ := raw.(map[string]any)
		if source, _ := volume["secret"].(map[string]any); source["secretName"] == secret {
			return true
		}
		projected, _ := volume["projected"].(map[string]any)
		for _, rawSource := range testutil.ListOf(projected["sources"]) {
			source, _ := rawSource.(map[string]any)
			if projectedSecret, _ := source["secret"].(map[string]any); projectedSecret["name"] == secret {
				return true
			}
		}
	}
	return false
}

func TestManifests_EveryPodThatMountsTheRunnerSweepsCopyOfTheRunnerTokenRunsOnTheControlPlane(t *testing.T) {
	plane := tokenAndLeasePlane(t, time.Date(2026, 11, 8, 9, 0, 0, 0, time.UTC))
	in := runnerInputs()
	plane.Runners = &in
	release, err := plane.Release(controlplane.State{})
	require.NoError(t, err)

	var mounts []string
	for _, m := range release.Components {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			found := map[string]map[string]any{}
			podSpecs(doc, "", found)
			for path, spec := range found {
				if !mountsSecret(spec, components.RunnerSweepTokenSecret) {
					continue
				}
				where := fmt.Sprintf("%s: %v %v%s", m.Name, doc["kind"], testutil.Field(t, doc, "metadata", "name"), path)
				mounts = append(mounts, where)
				assert.True(t, runsOnTheControlPlane(spec), "%s mounts the lease job's copy of the runner token, so it selects %s and tolerates its NoSchedule taint, where no job runs",
					where, controlPlaneRole)
			}
		}
	}
	assert.Len(t, mounts, 1, "the node report's pod alone mounts the copy, which shows the search finds a mount: %v", mounts)
}

func TestManifests_TheRunnerCachesRunAsDeploymentsKeptOffBurstMembersSoTheirEntriesOutliveTheBurstMembersThatCome(t *testing.T) {
	var caches []string
	for _, pod := range renderedPods(t) {
		if pod.source != "runners/"+components.RunnerCachesName {
			continue
		}
		caches = append(caches, pod.workload)
		assert.Equal(t, "Deployment", pod.kind, "%s runs one pod that the scheduler places again when its node goes", pod.where)
		assert.True(t, refusesBurstNodes(pod.spec), "%s has no required node affinity %s DoesNotExist, and a burst member takes the cache's disk when it goes", pod.where, components.BurstLabel)
	}

	assert.ElementsMatch(t, []string{"go-cache", "npm-cache", "image-cache"}, caches, "the caches the runner services render")
}

// podRequest is the CPU in millicores and the memory in bytes a pod or a container asks the scheduler for.
type podRequest struct{ milliCPU, memory int64 }

func (r podRequest) plus(o podRequest) podRequest {
	return podRequest{r.milliCPU + o.milliCPU, r.memory + o.memory}
}

func (r podRequest) atLeast(o podRequest) podRequest {
	return podRequest{max(r.milliCPU, o.milliCPU), max(r.memory, o.memory)}
}

func (r podRequest) String() string { return fmt.Sprintf("%dm CPU and %dMi", r.milliCPU, r.memory>>20) }

func quantity(t *testing.T, value any) resource.Quantity {
	t.Helper()
	if value == nil {
		return resource.Quantity{}
	}
	q, err := resource.ParseQuantity(fmt.Sprint(value))
	require.NoError(t, err, "the quantity %v", value)
	return q
}

func containerRequest(t *testing.T, container any) podRequest {
	t.Helper()
	resources, _ := container.(map[string]any)["resources"].(map[string]any)
	requests, _ := resources["requests"].(map[string]any)
	cpu, memory := quantity(t, requests["cpu"]), quantity(t, requests["memory"])
	return podRequest{cpu.MilliValue(), memory.Value()}
}

// scheduledRequest is what the scheduler reserves for spec: its containers with its sidecars, or its costliest init
// container with the sidecars started before it, whichever is larger.
func scheduledRequest(t *testing.T, spec map[string]any) podRequest {
	t.Helper()
	var sidecars, initPeak, running podRequest
	for _, container := range testutil.ListOf(spec["initContainers"]) {
		if container.(map[string]any)["restartPolicy"] == "Always" {
			sidecars = sidecars.plus(containerRequest(t, container))
			continue
		}
		initPeak = initPeak.atLeast(sidecars.plus(containerRequest(t, container)))
	}
	for _, container := range testutil.ListOf(spec["containers"]) {
		running = running.plus(containerRequest(t, container))
	}
	return running.plus(sidecars).atLeast(initPeak)
}

// serverSizes are the sizes Hetzner publishes for the types a pool may list, which its API reports only at run time.
var serverSizes = map[string]podRequest{
	"cx23": {2000, 4 << 30}, "cpx22": {2000, 4 << 30}, "cx33": {4000, 8 << 30}, "cpx32": {4000, 8 << 30},
	"cx43": {8000, 16 << 30}, "cpx42": {8000, 16 << 30}, "cpx52": {12000, 24 << 30}, "cx53": {16000, 32 << 30}, "cpx62": {16000, 32 << 30},
}

// workerAllocatable is what a Talos worker of the type server offers its pods: its published size less the system
// reservation and the hard eviction threshold, and a cpx32's memory as a node report reads it, which is less.
func workerAllocatable(server string) podRequest {
	cpu, memory := resource.MustParse(constants.KubeletSystemReservedCPU), resource.MustParse(constants.KubeletSystemReservedMemoryWorker)
	size := serverSizes[server]
	offered := podRequest{milliCPU: size.milliCPU - cpu.MilliValue(), memory: size.memory - memory.Value() - controlplane.KubeletHardEvictionMemory}
	if server == testutil.CPX32Room.Name {
		offered.memory = testutil.CPX32Memory
	}
	return offered
}

// runnerPod is the job pod template of the scale set named scaleSet.
func runnerPod(t *testing.T, scaleSet string) renderedPod {
	t.Helper()
	var runners []renderedPod
	for _, pod := range renderedPods(t) {
		if runsAJob(pod) && pod.workload == scaleSet {
			runners = append(runners, pod)
		}
	}
	require.Len(t, runners, 1, "the runner's pod template of %s", scaleSet)
	return runners[0]
}

// smallestServerOf is each scale set's smallest server type that holds one of its jobs.
var smallestServerOf = map[string]string{"mitstack-ci": "cpx32", "mitstack-ci-medium": "cpx32", "mitstack-ci-large": "cx43"}

func TestManifests_TheRunnerPodRequestsCPUAndMemoryOnItsRunnerAndItsDockerDaemonSoAQueuedJobWaitsForRoom(t *testing.T) {
	pod := runnerPod(t, "mitstack-ci")

	containers := podContainers(t, pod)

	for _, name := range []string{"runner", "dind"} {
		container, ok := containers[pod.workload+"/"+name]
		require.True(t, ok, "the runner pod's container %s, of %v", name, slices.Sorted(maps.Keys(containers)))
		got := containerRequest(t, container)
		assert.Positive(t, got.milliCPU, "%s requests %s; a container that reserves no CPU always fits, so a queued job never grows the pool", name, got)
		assert.Positive(t, got.memory, "%s requests %s; a container that reserves no memory always fits, so a queued job never grows the pool", name, got)
	}
}

func TestManifests_EachSizesRunnerAndItsDockerDaemonShareOneTmpWithTheJobsIsolatedOrNot(t *testing.T) {
	for _, isolated := range []bool{false, true} {
		in := runnerInputs()
		in.IsolateJobs = isolated
		set, err := components.Default().WithRunners(in, testutil.ToolsImage)
		require.NoError(t, err)

		scaleSets := testutil.Kind(testutil.Documents(t, testutil.Manifest(t, components.RunnerScaleSetName, set.Inline).Bytes), "AutoscalingRunnerSet")

		require.Len(t, scaleSets, len(components.RunnerSizes), "the scale sets with IsolateJobs %t", isolated)
		for _, scaleSet := range scaleSets {
			name, pod := testutil.Field(t, scaleSet, "metadata", "name"), testutil.Field(t, scaleSet, "spec", "template", "spec")
			runner := volumeAt(t, testutil.Item(t, pod, "runner", "containers"), "/tmp")
			daemon := volumeAt(t, testutil.Item(t, pod, "dind", "initContainers"), "/tmp")
			assert.NotEmpty(t, runner, "the volume at /tmp of %s's runner with IsolateJobs %t", name, isolated)
			assert.Equal(t, runner, daemon, "the volume at /tmp of %s's Docker daemon with IsolateJobs %t; the daemon looks up a folder a job mounts in its own files", name, isolated)
		}
	}
}

// volumeAt is the name of the volume container mounts at path, or "" when it mounts none there.
func volumeAt(t *testing.T, container any, path string) string {
	t.Helper()
	for _, mount := range testutil.Field(t, container, "volumeMounts").([]any) {
		if testutil.Field(t, mount, "mountPath") == path {
			return testutil.Field(t, mount, "name").(string)
		}
	}
	return ""
}

// burstDaemonSets is what every DaemonSet that runs on a burst member requests together, and each one's request.
func burstDaemonSets(t *testing.T) (sum podRequest, each []string) {
	t.Helper()
	daemons := map[string]podRequest{}
	for _, pod := range renderedPods(t) {
		selector, _ := pod.spec["nodeSelector"].(map[string]any)
		_, onControlPlane := selector[controlPlaneRole]
		if pod.kind == "DaemonSet" && !onControlPlane && !refusesBurstNodes(pod.spec) {
			// The default and hosting sets each render some DaemonSets, and a cluster runs one of them.
			key := pod.namespace + "/" + pod.workload
			daemons[key] = daemons[key].atLeast(scheduledRequest(t, pod.spec))
		}
	}
	require.Contains(t, daemons, "istio-system/ztunnel", "the per-node pods the fit sums, %v", slices.Sorted(maps.Keys(daemons)))
	for _, key := range slices.Sorted(maps.Keys(daemons)) {
		sum = sum.plus(daemons[key])
		each = append(each, fmt.Sprintf("%s %s", key, daemons[key]))
	}
	return sum, each
}

func TestManifests_EachSizesRunnerJobFitsOnItsSmallestServerTypeBesideEveryDaemonSetThatRunsOnABurstMember(t *testing.T) {
	sum, each := burstDaemonSets(t)

	for _, scaleSet := range slices.Sorted(maps.Keys(smallestServerOf)) {
		server := smallestServerOf[scaleSet]
		job := scheduledRequest(t, runnerPod(t, scaleSet).spec)
		require.Positive(t, job.milliCPU, "the %s runner pod requests %s, and a pod that reserves nothing fits anywhere", scaleSet, job)
		require.Positive(t, job.memory, "the %s runner pod requests %s, and a pod that reserves nothing fits anywhere", scaleSet, job)
		need := job.plus(sum)
		room := workerAllocatable(server)
		t.Logf("the %s runner pod asks %s, the DaemonSets %v ask %s, together %s, and a %s offers %s", scaleSet, job, each, sum, need, server, room)

		assert.LessOrEqual(t, need.milliCPU, room.milliCPU, "the %s runner pod's %s with the DaemonSets' %v needs %s, and a %s offers %s", scaleSet, job, each, need, server, room)
		assert.LessOrEqual(t, need.memory, room.memory, "the %s runner pod's %s with the DaemonSets' %v needs %s, and a %s offers %s", scaleSet, job, each, need, server, room)
	}
}

func TestManifests_EachServerTypeThePoolMayOrderHoldsASmallRunnerJobBesideItsDaemonSetsOrTheRunnerRoomNamesItShort(t *testing.T) {
	sum, each := burstDaemonSets(t)
	job := scheduledRequest(t, runnerPod(t, "mitstack-ci").spec)
	require.NotEmpty(t, controlplane.ServerTypes)

	for _, name := range controlplane.ServerTypes {
		require.Contains(t, serverSizes, name, "controlplane.ServerTypes lists a type whose size the fit test does not know")
		offered := workerAllocatable(name)
		need := job.plus(sum)
		if need.milliCPU <= offered.milliCPU && need.memory <= offered.memory {
			continue
		}
		room := components.ServerRoom{Name: name, MilliCPU: offered.milliCPU - sum.milliCPU, Memory: offered.memory - sum.memory, WholeCores: offered.milliCPU / components.MilliPerCore}
		short := strings.Join(components.RunnerRoom{CloudPoolMax: 1, CloudPoolTypes: []components.ServerRoom{room}}.Shortfalls(), "; ")

		assert.Contains(t, short, "the Cloud pool's type "+name, "a %s offers %s, short of the small runner pod's %s beside the DaemonSets' %v, so its room must read short", name, offered, job, each)
	}
}

func TestManifests_TheRolloutRendersAHandoverPerComponentAndOpenBaosMemberMoveOnlyWhereItCarriesOpenBaoEachKeptOffBurstMembers(t *testing.T) {
	manifests := renderedManifests(t)
	pods := renderedPods(t)

	for _, tc := range []struct {
		name, plane string
		// amongCarried are components the rollout must carry, each of which then gets a handover.
		amongCarried []string
		// besideHandovers are the Jobs the rollout renders that no carried component's handover accounts for.
		besideHandovers []string
	}{
		{"an unhosted plane with no OpenBao renders a handover for each component it carries and no member move",
			unhostedRollout, []string{"mitstack-node-topology"}, nil},
		{"a hosting plane carrying OpenBao renders the member move beside OpenBao's handover",
			hostingRollout, []string{"mitstack-node-topology", components.OpenBaoName}, []string{"mitstack-openbao-rollout"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var carried []string
			for source := range manifests {
				if dir, ok := strings.CutPrefix(source, tc.plane+"/"+rollout.ComponentsDir+"/"); ok {
					carried = append(carried, strings.TrimSuffix(dir, "/"+componentFile))
				}
			}
			want := slices.Clone(tc.besideHandovers)
			for _, name := range carried {
				want = append(want, rollout.ApplicationPrefix+name+"-handover")
			}

			var got, free []string
			for _, pod := range pods {
				if !strings.HasPrefix(pod.source, tc.plane+"/") {
					continue
				}
				got = append(got, pod.workload)
				if !refusesBurstNodes(pod.spec) {
					free = append(free, pod.where)
				}
			}

			assert.Subset(t, carried, tc.amongCarried, "the components %s carries", tc.plane)
			assert.ElementsMatch(t, want, got, "the pods %s renders", tc.plane)
			slices.Sort(free)
			assert.Empty(t, free, "the pods of %s with no required node affinity %s DoesNotExist", tc.plane, components.BurstLabel)
		})
	}
}

func TestFetch(t *testing.T) {
	const archive = "the chart archive's bytes"
	sum := sha256.Sum256([]byte(archive))
	pin := hex.EncodeToString(sum[:])
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/refused.tgz" {
			http.Error(w, "Access denied.", http.StatusForbidden)
			return
		}
		fmt.Fprint(w, archive)
	}))
	t.Cleanup(srv.Close)
	caBundle := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caBundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o644))

	for _, tc := range []struct{ name, path, pin, want string }{
		{"an archive matching its pin lands at its destination and passes the check there", "/chart.tgz", pin, "exit=0"},
		{"a URL that answers 403 stops with curl's exit status and names the URL", "/refused.tgz", pin, srv.URL + "/refused.tgz (curl exit 22)\nexit=22"},
		{"an archive whose sha256 differs from its pin stops at the check", "/chart.tgz", strings.Repeat("0", 64), "did NOT match\nexit=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), "chart.tgz")

			out, err := testutil.RunBash(t, `. "$1"; fetch "$2" "$3" "$4"; echo "exit=$?"`, append(os.Environ(), "CURL_CA_BUNDLE="+caBundle), "scripts/lib/fetch.sh", srv.URL+tc.path, tc.pin, dest)

			require.NoError(t, err, out)
			assert.Contains(t, out, tc.want, "fetch %s%s with pin %s", srv.URL, tc.path, tc.pin)
		})
	}
}

const privilegedPodPolicy = "mitstack-disallow-privileged-pods"

var podRefusingPolicies = []string{"mitstack-disallow-host-path", "mitstack-require-resource-limits", "mitstack-restrict-image-registries", privilegedPodPolicy}

// renderedPod is a pod spec the kit renders in a document, or in a pod template a ConfigMap of the kit holds, with the
// manifest and the object that hold it and the namespace it starts in.
type renderedPod struct {
	where     string
	source    string
	kind      any
	workload  string
	namespace string
	spec      map[string]any
}

func renderedPods(t *testing.T) []renderedPod {
	t.Helper()
	var pods []renderedPod
	add := func(source string, doc map[string]any, namespace string) {
		found := map[string]map[string]any{}
		podSpecs(doc, "", found)
		for path, spec := range found {
			if _, ok := spec["containers"].([]any); !ok {
				continue
			}
			name := fmt.Sprint(testutil.Field(t, doc, "metadata", "name"))
			pods = append(pods, renderedPod{where: fmt.Sprintf("%s: %v %s%s", source, doc["kind"], name, path), source: source, kind: doc["kind"],
				workload: name, namespace: namespace, spec: spec})
		}
	}
	for _, d := range renderedDocs(t) {
		if d.doc["kind"] == "CustomResourceDefinition" {
			continue
		}
		namespace, _ := testutil.Field(t, d.doc, "metadata", "namespace").(string)
		add(d.source, d.doc, namespace)
		if data, ok := d.doc["data"].(map[string]any); ok {
			for key, value := range data {
				if text, ok := value.(string); ok && strings.Contains(text, "containers:") {
					for _, embedded := range testutil.Documents(t, []byte(text)) {
						embedded["metadata"] = map[string]any{"name": d.source + " " + key}
						add(d.source, embedded, namespace)
					}
				}
			}
		}
	}
	return pods
}

func podPolicy(t *testing.T, name string) map[string]any {
	t.Helper()
	return testutil.Documents(t, testutil.Manifest(t, name, components.Default().Inline).Bytes)[0]
}

// runnerPodPolicy is a pod policy as a cluster that runs runners holds it, which also skips the runners' namespace.
func runnerPodPolicy(t *testing.T, name string) map[string]any {
	t.Helper()
	set := components.Default().WithRunnerServices()
	return testutil.Documents(t, testutil.Manifest(t, name, set.Served, set.Inline).Bytes)[0]
}

func policySkips(t *testing.T, policy map[string]any) []string {
	t.Helper()
	var skipped []string
	for _, v := range testutil.Field(t, policy, "spec", "matchConstraints", "namespaceSelector", "matchExpressions", "0", "values").([]any) {
		skipped = append(skipped, v.(string))
	}
	return skipped
}

func refusals(t *testing.T, pod renderedPod) []string {
	t.Helper()
	var refused []string
	for _, name := range podRefusingPolicies {
		if !testutil.Admits(t, podPolicy(t, name), map[string]any{"spec": pod.spec}, map[string]any{"metadata": map[string]any{"name": pod.namespace}}) {
			refused = append(refused, name)
		}
	}
	return refused
}

func TestManifests_NoPodOutsideTheSkippedNamespacesIsRefusedByTheHostPathLimitsRegistryOrPrivilegedPodPolicies(t *testing.T) {
	skipped := map[string][]string{}
	for _, policy := range podRefusingPolicies {
		skipped[policy] = policySkips(t, runnerPodPolicy(t, policy))
	}
	var refused []string

	for _, pod := range renderedPods(t) {
		for _, policy := range refusals(t, pod) {
			if !slices.Contains(skipped[policy], pod.namespace) {
				refused = append(refused, fmt.Sprintf("%s in %q is refused by %s", pod.where, pod.namespace, policy))
			}
		}
	}

	slices.Sort(refused)
	assert.Empty(t, refused, "a pod the kit renders would stop at its next restart")
}

// The pod policies skip these jobs' namespace, so no refusal would show a right one of them gained.
func TestManifests_TheSnapshotJobsMeetTheRestrictedLevelThoughThePodPoliciesSkipTheirNamespace(t *testing.T) {
	jobs := map[string]renderedPod{}
	for _, pod := range renderedPods(t) {
		if pod.kind == "CronJob" && (pod.workload == components.EtcdSnapshotJob || pod.workload == components.OpenBaoSnapshotJob) {
			jobs[pod.workload] = pod
		}
	}
	require.ElementsMatch(t, []string{components.EtcdSnapshotJob, components.OpenBaoSnapshotJob}, slices.Collect(maps.Keys(jobs)), "the snapshot jobs the kit renders")

	for name, job := range jobs {
		t.Run(name, func(t *testing.T) {
			require.Contains(t, policySkips(t, podPolicy(t, privilegedPodPolicy)), job.namespace)

			for _, shared := range []string{"hostNetwork", "hostPID", "hostIPC"} {
				assert.NotContains(t, job.spec, shared, "what it shares with its server")
			}
			ofPod := testutil.Field(t, job.spec, "securityContext").(map[string]any)
			assert.Equal(t, []any{true, 65532, map[string]any{"type": "RuntimeDefault"}}, []any{ofPod["runAsNonRoot"], ofPod["runAsUser"], ofPod["seccompProfile"]})
			assert.NotContains(t, fmt.Sprint(job.spec["volumes"]), "hostPath", "a volume the restricted level refuses")
			lease := testutil.Field(t, job.spec, "initContainers").([]any)
			require.NotEmpty(t, lease, "the step that leases the bucket's key")
			for _, container := range slices.Concat(lease, testutil.Field(t, job.spec, "containers").([]any)) {
				assert.Equal(t, map[string]any{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": map[string]any{"drop": []any{"ALL"}}},
					testutil.Field(t, container, "securityContext"), "the rights of its container %v", testutil.Field(t, container, "name"))
			}
		})
	}
}

const digestPolicy = "mitstack-require-image-digest"

func TestManifests_NoPodOutsideTheNamespacesTheLabelPolicySkipsNamesAnImageWithoutItsDigest(t *testing.T) {
	policy := podPolicy(t, digestPolicy)
	skipped := policySkips(t, policy)
	var refused []string

	for _, pod := range renderedPods(t) {
		if slices.Contains(skipped, pod.namespace) {
			continue
		}
		if !testutil.Admits(t, policy, map[string]any{"spec": pod.spec}, map[string]any{"metadata": map[string]any{"name": pod.namespace}}) {
			refused = append(refused, fmt.Sprintf("%s in %q", pod.where, pod.namespace))
		}
	}

	slices.Sort(refused)
	assert.Empty(t, refused, "a pod the kit renders would stop at its next restart")
	assert.Equal(t, policySkips(t, podPolicy(t, "mitstack-require-app-label")), skipped, "the digest policy skips other namespaces than the label policy and Kyverno's webhooks")
}

func TestManifests_EveryNamespaceTheNewPolicySkipsBeyondTheLabelPolicysHoldsAPodTheyWouldRefuse(t *testing.T) {
	label := policySkips(t, podPolicy(t, "mitstack-require-app-label"))
	refusedIn, withRights := map[string][]string{}, map[string][]string{}
	for _, pod := range renderedPods(t) {
		refused := refusals(t, pod)
		if len(refused) > 0 {
			refusedIn[pod.namespace] = append(refusedIn[pod.namespace], pod.where)
		}
		if slices.Contains(refused, privilegedPodPolicy) {
			withRights[pod.namespace] = append(withRights[pod.namespace], pod.where)
		}
	}

	for _, tc := range []struct {
		policy    string
		refusedIn map[string][]string
	}{
		{podRefusingPolicies[0], refusedIn},
		{privilegedPodPolicy, withRights},
	} {
		for _, namespace := range policySkips(t, runnerPodPolicy(t, tc.policy)) {
			if slices.Contains(label, namespace) {
				continue
			}
			assert.NotEmpty(t, tc.refusedIn[namespace], "%s skips %s, but no pod the kit renders there would be refused", tc.policy, namespace)
		}
	}
}

func TestManifests_TheSecurityScanRunsInKubeSystemWhichEveryPodPolicySkips(t *testing.T) {
	var scan []renderedPod
	for _, pod := range renderedPods(t) {
		if strings.HasPrefix(pod.where, "report: CronJob mitstack-security-scan.") {
			scan = append(scan, pod)
		}
	}
	require.Len(t, scan, 1, "the security scan's pod spec")

	for _, name := range podRefusingPolicies {
		assert.Contains(t, policySkips(t, podPolicy(t, name)), scan[0].namespace, "%s judges the security scan's pod in %s", name, scan[0].namespace)
	}
	assert.Equal(t, "kube-system", scan[0].namespace)
}

// quoted lists the single-quoted strings of a policy variable's CEL list, in order.
func quoted(t *testing.T, policy map[string]any, variable string) []string {
	t.Helper()
	for _, v := range testutil.Field(t, policy, "spec", "variables").([]any) {
		if testutil.Field(t, v, "name") != variable {
			continue
		}
		var found []string
		for _, m := range regexp.MustCompile(`'([^']+)'`).FindAllStringSubmatch(testutil.Field(t, v, "expression").(string), -1) {
			found = append(found, m[1])
		}
		return found
	}
	require.Failf(t, "no variable", "policy %v declares no variable %s", testutil.Field(t, policy, "metadata", "name"), variable)
	return nil
}

func TestManifests_ThePodPoliciesSkipTheSameNamespacesButThePrivilegedPodRuleOnlyTheSystemsAndTheRunnersAndNoneSkipsAnApp(t *testing.T) {
	for _, tc := range []struct {
		name    string
		policy  func(*testing.T, string) map[string]any
		runners []string
	}{
		{"a cluster that runs no runners", podPolicy, nil},
		{"a cluster that runs runners", runnerPodPolicy, []string{components.RunnersNamespace}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			label := policySkips(t, tc.policy(t, "mitstack-require-app-label"))
			first := policySkips(t, tc.policy(t, podRefusingPolicies[0]))
			for _, name := range podRefusingPolicies {
				skipped, want := policySkips(t, tc.policy(t, name)), first
				if name == privilegedPodPolicy {
					want = slices.Concat(label, tc.runners)
				}

				assert.Equal(t, want, skipped, "the namespaces %s skips", name)
				assert.Subset(t, skipped, label, "%s must leave alone every namespace the label policy does", name)
				for _, namespace := range skipped {
					assert.False(t, strings.HasPrefix(namespace, "app-"), "%s skips %s, which holds an app", name, namespace)
					assert.NotEqual(t, "mitstack-admission-probe", namespace, "%s skips the namespace its own fixtures are tried in", name)
				}
			}
		})
	}
}

func readmeTable(t *testing.T, header string) [][]string {
	t.Helper()
	readme, err := os.ReadFile("README.md")
	require.NoError(t, err)
	var rows [][]string
	inTable := false
	for _, line := range strings.Split(string(readme), "\n") {
		switch {
		case strings.HasPrefix(line, header):
			inTable = true
		case inTable && !strings.HasPrefix(line, "|"):
			return rows
		case inTable && !strings.HasPrefix(line, "|---"):
			rows = append(rows, strings.Split(strings.Trim(line, "| "), " | "))
		}
	}
	return rows
}

func TestManifests_TheReadmeNamesEachSkippedNamespaceWithWhatRunsThereAndWhy(t *testing.T) {
	rows := map[string][]string{}
	for _, cells := range readmeTable(t, "| Namespace | What runs there | Why the pod policies skip it | Whether the privileged pod rule skips it |") {
		rows[strings.Trim(cells[0], "`")] = cells[1:]
	}

	skipped := policySkips(t, runnerPodPolicy(t, podRefusingPolicies[0]))
	skippedByThePrivilegedPodRule := policySkips(t, runnerPodPolicy(t, privilegedPodPolicy))

	var documented []string
	for namespace, cells := range rows {
		documented = append(documented, namespace)
		require.Len(t, cells, 3, "the row for %s", namespace)
		assert.NotEmpty(t, strings.TrimSpace(cells[0]), "%s: what runs there", namespace)
		assert.NotEmpty(t, strings.TrimSpace(cells[1]), "%s: why the policies skip it", namespace)
		want := "No"
		if slices.Contains(skippedByThePrivilegedPodRule, namespace) {
			want = "Yes"
		}
		assert.Equal(t, want, strings.TrimSpace(cells[2]), "%s: whether the privileged pod rule skips it", namespace)
	}
	assert.ElementsMatch(t, skipped, documented, "the README's table of skipped namespaces differs from the policies' list")
}

func podContainers(t *testing.T, pod renderedPod) map[string]map[string]any {
	t.Helper()
	containers := map[string]map[string]any{}
	for _, list := range []string{"initContainers", "containers"} {
		for _, container := range testutil.ListOf(pod.spec[list]) {
			containers[fmt.Sprintf("%s/%v", pod.workload, testutil.Field(t, container, "name"))] = container.(map[string]any)
		}
	}
	return containers
}

func TestManifests_TheKubeletHandsEachContainerTheShellScriptTheKitRendersForIt(t *testing.T) {
	scripts := 0
	for _, pod := range renderedPods(t) {
		for name, container := range podContainers(t, pod) {
			command := slices.Concat(testutil.ListOf(container["command"]), testutil.ListOf(container["args"]))
			script := 1 + slices.IndexFunc(command, func(word any) bool { return word == "-c" || word == "-ec" })
			if script == 0 {
				continue
			}
			scripts++
			assert.Equal(t, command[script], testutil.KubeletCommand(t, container)[script], "%s: the script of %s", pod.where, name)
		}
	}
	assert.NotZero(t, scripts, "no container runs a shell script")
}

func containerFaults(name string, container map[string]any, want []string) []string {
	context, _ := container["securityContext"].(map[string]any)
	capabilities, _ := context["capabilities"].(map[string]any)
	var added, faults []string
	for _, capability := range testutil.ListOf(capabilities["add"]) {
		added = append(added, capability.(string))
	}
	slices.Sort(added)
	if context["privileged"] == true {
		faults = append(faults, name+" runs privileged")
	}
	if !slices.Contains(testutil.ListOf(capabilities["drop"]), any("ALL")) {
		faults = append(faults, name+" keeps the container runtime's default capabilities, since it does not drop ALL")
	}
	if !slices.Equal(added, want) {
		faults = append(faults, fmt.Sprintf("%s adds %v, and the README records %v", name, added, want))
	}
	return faults
}

// A component set that makes a Cilium container privileged fails this test, which names the container, and a cluster
// built from either set runs Cilium with only the capabilities the README records.
func TestManifests_NoCiliumContainerRunsPrivilegedOrAddsACapabilityBeyondTheReadmesList(t *testing.T) {
	documented := map[string][]string{}
	for _, cells := range readmeTable(t, "| Workload | Container | Capabilities it adds |") {
		var capabilities []string
		for _, m := range regexp.MustCompile("`([A-Z_]+)`").FindAllStringSubmatch(cells[2], -1) {
			capabilities = append(capabilities, m[1])
		}
		slices.Sort(capabilities)
		documented[strings.Trim(cells[0], "`")+"/"+strings.Trim(cells[1], "`")] = capabilities
	}
	rendered := map[string][]string{}
	var faults []string

	for _, pod := range renderedPods(t) {
		if !strings.HasSuffix(pod.source, "/cilium") {
			continue
		}
		for name, container := range podContainers(t, pod) {
			rendered[pod.source] = append(rendered[pod.source], name)
			for _, fault := range containerFaults(name, container, documented[name]) {
				faults = append(faults, pod.source+": "+fault)
			}
		}
	}

	slices.Sort(faults)
	assert.Empty(t, strings.Join(faults, "\n"), "Cilium holds more of the node than the README accounts for")
	for _, source := range []string{"default/cilium", "hosting/cilium"} {
		assert.ElementsMatch(t, slices.Collect(maps.Keys(documented)), rendered[source], "the README's table lists other Cilium containers than %s renders", source)
	}
}

// The scan's privileged-container control, C-0057, fails a container that adds SYS_ADMIN.
func TestManifests_CiliumEnvoyAddsNetAdminAndBPFInPlaceOfSysAdmin(t *testing.T) {
	added := map[string]any{}
	for _, pod := range renderedPods(t) {
		if envoy, ok := podContainers(t, pod)["cilium-envoy/cilium-envoy"]; ok {
			added[pod.source] = testutil.Field(t, envoy, "securityContext", "capabilities", "add")
		}
	}

	want := []any{"NET_ADMIN", "BPF"}
	assert.Equal(t, map[string]any{"default/cilium": want, "hosting/cilium": want}, added, "the capabilities each set's cilium-envoy container adds")
}

func TestManifests_EveryRefusalOpensWithTheNameOfTheRuleThePlatformLooksFor(t *testing.T) {
	for _, name := range append(slices.Clone(podRefusingPolicies), digestPolicy) {
		for _, v := range testutil.Field(t, podPolicy(t, name), "spec", "validations").([]any) {
			assert.True(t, strings.HasPrefix(testutil.Field(t, v, "message").(string), name+": "), "%s refuses with a message that does not open with its name", name)
		}
	}
}

// judgesAsItsTwin holds policy to the one pods rule Kyverno's CanAutoGen needs to extend it to the controllers that
// make pods, and twin to the same checks of the update of pods/ephemeralcontainers that kubectl debug sends.
func judgesAsItsTwin(t *testing.T, policy, twin map[string]any, checks ...string) {
	t.Helper()
	rule := func(resource string, operations ...any) []any {
		return []any{map[string]any{"apiGroups": []any{""}, "apiVersions": []any{"v1"}, "operations": operations, "resources": []any{resource}}}
	}
	assert.Equal(t, rule("pods", "CREATE", "UPDATE"), testutil.Field(t, policy, "spec", "matchConstraints", "resourceRules"), "the policy's resource rules")
	assert.Equal(t, rule("pods/ephemeralcontainers", "UPDATE"), testutil.Field(t, twin, "spec", "matchConstraints", "resourceRules"), "the twin's resource rules")
	assert.Equal(t, policy["kind"], twin["kind"])
	assert.Equal(t, false, testutil.Field(t, twin, "spec", "evaluation", "background", "enabled"), "a background scan leaves the twin not ready")
	assert.Equal(t, policySkips(t, policy), policySkips(t, twin), "the namespaces the twin skips")
	for _, field := range checks {
		assert.Equal(t, testutil.Field(t, policy, "spec", field), testutil.Field(t, twin, "spec", field), "the twin's %s", field)
	}
}

func TestManifests_APodPolicyThatReadsEphemeralContainersJudgesTheUpdateKubectlDebugAddsThemThrough(t *testing.T) {
	var judged []string
	for _, m := range components.Default().Inline {
		docs := testutil.Documents(t, m.Bytes)
		if len(docs) == 0 || docs[0]["kind"] != "ValidatingPolicy" || !strings.Contains(string(m.Bytes), "ephemeralContainers") {
			continue
		}
		judged = append(judged, m.Name)
		t.Run(m.Name, func(t *testing.T) {
			require.Len(t, docs, 2, "the policy and its twin")
			judgesAsItsTwin(t, docs[0], docs[1], "validationActions", "variables", "validations")
		})
	}

	assert.ElementsMatch(t, []string{digestPolicy, "mitstack-restrict-image-registries", "mitstack-disallow-privileged-pods"}, judged, "the pod policies that read ephemeral containers")
}

// pinnedBusybox is the one busybox reference the local path provisioner and the mesh probe both pin.
func pinnedBusybox(t *testing.T) string {
	t.Helper()
	set := components.Default()
	var refs []string
	for _, name := range []string{"local-path-provisioner", "mitstack-mesh-probe"} {
		found := regexp.MustCompile(`docker\.io/library/busybox[^"\s]*`).FindAllString(string(testutil.Manifest(t, name, set.Served, set.Inline).Bytes), -1)
		require.NotEmpty(t, found, "the %s manifest pins no busybox image", name)
		refs = append(refs, found...)
	}
	distinct := slices.Compact(slices.Sorted(slices.Values(refs)))
	require.Len(t, distinct, 1, "the kit's manifests pin more than one busybox reference")
	return distinct[0]
}

func TestManifests_RestrictImageRegistriesNamesExactlyTheImagesTheKitPinsForPodsInAnAppNamespace(t *testing.T) {
	cnpg := string(testutil.Manifest(t, "cloudnative-pg", components.Default().Served, components.Default().Inline).Bytes)
	hosting, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	certManager := string(testutil.Manifest(t, "cert-manager", hosting.Served, hosting.Inline).Bytes)
	var want []string
	for _, re := range []*regexp.Regexp{
		regexp.MustCompile(`(?m)^\s*POSTGRES_IMAGE_NAME: (\S+)$`),
		regexp.MustCompile(`(?m)^\s*PGBOUNCER_IMAGE_NAME: (\S+)$`),
		regexp.MustCompile(`(?m)^\s*- name: OPERATOR_IMAGE_NAME\n\s+value: "?([^"\s]+)"?$`),
	} {
		found := re.FindStringSubmatch(cnpg)
		require.NotNil(t, found, "the CloudNativePG manifest sets no image for %s", re)
		want = append(want, found[1])
	}
	solver := regexp.MustCompile(`--acme-http01-solver-image=(\S+)`).FindStringSubmatch(certManager)
	require.NotNil(t, solver, "cert-manager sets no solver image")
	sidecar := regexp.MustCompile(`(?m)^\s*SIDECAR_IMAGE: "?([^"\s]+)"?$`).FindStringSubmatch(string(testutil.Manifest(t, "plugin-barman-cloud", hosting.Served).Bytes))
	require.NotNil(t, sidecar, "the Barman Cloud plugin sets no sidecar image")
	telemetry, err := components.Default().TelemetryCollector(testutil.TelemetryExport(), "sub_0123456789ab")
	require.NoError(t, err)
	copyOfCluster := testutil.Named(t, testutil.Documents(t, telemetry[0].Bytes), "DaemonSet", "mitstack-telemetry-cluster")
	collector := testutil.Field(t, copyOfCluster, "spec", "template", "spec", "containers", "0", "image").(string)
	want = append(want, solver[1], sidecar[1], pinnedBusybox(t), collector)

	got := quoted(t, podPolicy(t, "mitstack-restrict-image-registries"), "pinnedImages")

	assert.ElementsMatch(t, want, got, "the images the kit pins for pods in a namespace the policy judges differ from its exact list")
}

func barmanCloudPlugin(t *testing.T) (operator, service, deployment map[string]any) {
	t.Helper()
	hosting, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	plugin := testutil.Documents(t, testutil.Manifest(t, "plugin-barman-cloud", hosting.Served).Bytes)
	operator = testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "cloudnative-pg", hosting.Served).Bytes), "Deployment")[0]
	return operator, testutil.Kind(plugin, "Service")[0], testutil.Kind(plugin, "Deployment")[0]
}

func TestManifests_TheBarmanCloudPluginServesInTheOperatorsNamespaceUnderTheNameAClusterAsksForItBy(t *testing.T) {
	operator, service, _ := barmanCloudPlugin(t)

	assert.Equal(t, testutil.Field(t, operator, "metadata", "namespace"), testutil.Field(t, service, "metadata", "namespace"), "CloudNativePG reads a plugin's Service only in the namespace its operator runs in")
	assert.Equal(t, "barman-cloud.cloudnative-pg.io", testutil.Field(t, service, "metadata", "labels", "cnpg.io/pluginName"), "the name a Cluster asks for the plugin by, which the node report lists")
}

func TestManifests_TheBarmanCloudPluginsPodSetsTheLimitsThePolicyAsksOfAnAppsPodThoughItsNamespaceIsSkipped(t *testing.T) {
	_, _, deployment := barmanCloudPlugin(t)

	pod := map[string]any{"spec": testutil.Field(t, deployment, "spec", "template", "spec")}

	assert.True(t, testutil.Admits(t, podPolicy(t, "mitstack-require-resource-limits"), pod, map[string]any{"metadata": map[string]any{"name": "app-shop"}}), "the plugin's container sets no CPU or no memory limit")
}

func TestManifests_PodPoliciesJudgeWhatAPodMountsSetsAndPulls(t *testing.T) {
	const (
		mitstack = "ghcr.io/mitstack-eu/app@sha256:0000000000000000000000000000000000000000000000000000000000000000"
		ecr      = "839001574838.dkr.ecr.eu-central-1.amazonaws.com/mitstack-plain@sha256:1602f9e6f55dc68469e142ae6069499a597e74d0ed5425adea9ab9400e9061ff"
		zero     = "@sha256:0000000000000000000000000000000000000000000000000000000000000000"
	)
	pinned := quoted(t, podPolicy(t, "mitstack-restrict-image-registries"), "pinnedImages")
	postgres := pinned[slices.IndexFunc(pinned, func(s string) bool { return strings.Contains(s, "postgresql:") })]
	sidecarAt := slices.IndexFunc(pinned, func(s string) bool { return strings.Contains(s, "plugin-barman-cloud-sidecar:") })
	require.GreaterOrEqual(t, sidecarAt, 0, "the policy pins no Barman Cloud sidecar image")
	sidecar := pinned[sidecarAt]
	sidecarTag, _, _ := strings.Cut(sidecar, "@")
	busybox := pinnedBusybox(t)
	busyboxTag, busyboxDigest, _ := strings.Cut(busybox, "@")
	limits := map[string]any{"limits": map[string]any{"cpu": "100m", "memory": "64Mi"}}
	container := func(image string, resources map[string]any) map[string]any {
		return map[string]any{"name": "c", "image": image, "resources": resources}
	}
	pod := func(containers ...any) map[string]any {
		return map[string]any{"spec": map[string]any{"containers": containers}}
	}
	with := func(p map[string]any, field string, value any) map[string]any {
		p["spec"].(map[string]any)[field] = value
		return p
	}
	secured := func(context map[string]any) map[string]any {
		c := container(mitstack, limits)
		c["securityContext"] = context
		return c
	}
	adds := func(capabilities ...any) map[string]any {
		return secured(map[string]any{"capabilities": map[string]any{"drop": []any{"ALL"}, "add": capabilities}})
	}
	const privilegedPods = "mitstack-disallow-privileged-pods"
	namespace := map[string]any{"metadata": map[string]any{"name": "app-shop"}}

	for _, tc := range []struct {
		name   string
		policy string
		pod    map[string]any
		want   bool
	}{
		{"a pod that mounts an emptyDir is admitted", "mitstack-disallow-host-path", with(pod(container(mitstack, limits)), "volumes", []any{map[string]any{"name": "v", "emptyDir": map[string]any{}}}), true},
		{"a pod that mounts a host path is refused", "mitstack-disallow-host-path", with(pod(container(mitstack, limits)), "volumes", []any{map[string]any{"name": "v", "hostPath": map[string]any{"path": "/var"}}}), false},
		{"a pod with no volumes is admitted by the host path rule", "mitstack-disallow-host-path", pod(container(mitstack, limits)), true},
		{"a container with a CPU and a memory limit is admitted", "mitstack-require-resource-limits", pod(container(mitstack, limits)), true},
		{"a container with no resources is refused", "mitstack-require-resource-limits", pod(container(mitstack, map[string]any{})), false},
		{"a container with a CPU limit and no memory limit is refused", "mitstack-require-resource-limits", pod(container(mitstack, map[string]any{"limits": map[string]any{"cpu": "1"}})), false},
		{"a container with requests alone is refused, since a LimitRange fills a Pod and not its Deployment", "mitstack-require-resource-limits", pod(container(mitstack, map[string]any{"requests": map[string]any{"cpu": "1", "memory": "1Gi"}})), false},
		{"an init container with no limits is refused", "mitstack-require-resource-limits", with(pod(container(mitstack, limits)), "initContainers", []any{container(mitstack, map[string]any{})}), false},
		{"an image of mitstack's ghcr.io organisation is admitted", "mitstack-restrict-image-registries", pod(container(mitstack, limits)), true},
		{"an image of mitstack's ECR registry is admitted", "mitstack-restrict-image-registries", pod(container(ecr, limits)), true},
		{"an image from Docker Hub is refused", "mitstack-restrict-image-registries", pod(container("docker.io/library/busybox"+zero, limits)), false},
		{"an image of a ghcr.io organisation that only begins with mitstack-eu is refused", "mitstack-restrict-image-registries", pod(container("ghcr.io/mitstack-eu-fork/app"+zero, limits)), false},
		{"an init container from another registry is refused", "mitstack-restrict-image-registries", with(pod(container(mitstack, limits)), "initContainers", []any{container("quay.io/x/y:1", limits)}), false},
		{"an ephemeral container from another registry is refused", "mitstack-restrict-image-registries", with(pod(container(mitstack, limits)), "ephemeralContainers", []any{container("quay.io/x/y:1", limits)}), false},
		{"the Postgres image CloudNativePG starts, by its pinned digest, is admitted", "mitstack-restrict-image-registries", pod(container(postgres, limits)), true},
		{"the same Postgres image by tag alone is refused", "mitstack-restrict-image-registries", pod(container("ghcr.io/cloudnative-pg/postgresql:16.15-system-trixie", limits)), false},
		{"the busybox image the kit pins, by its tag and digest, is admitted", "mitstack-restrict-image-registries", pod(container(busybox, limits)), true},
		{"the same busybox image by tag alone is refused", "mitstack-restrict-image-registries", pod(container(busyboxTag, limits)), false},
		{"the same busybox tag at another digest is refused", "mitstack-restrict-image-registries", pod(container(busyboxTag+zero, limits)), false},
		{"the same busybox digest under another tag is refused", "mitstack-restrict-image-registries", pod(container("docker.io/library/busybox:1.36.1@"+busyboxDigest, limits)), false},
		{"another Docker Hub image at the busybox digest is refused", "mitstack-restrict-image-registries", pod(container("docker.io/library/alpine:3.22.0@"+busyboxDigest, limits)), false},
		{"the pinned busybox image in an init container is admitted", "mitstack-restrict-image-registries", with(pod(container(mitstack, limits)), "initContainers", []any{container(busybox, limits)}), true},
		{"the same Postgres image at another digest is refused", "mitstack-restrict-image-registries", pod(container("ghcr.io/cloudnative-pg/postgresql:16.15-system-trixie"+zero, limits)), false},
		{"the Barman Cloud sidecar the plugin adds to a Postgres pod as an init container, by its pinned digest, is admitted", "mitstack-restrict-image-registries", with(pod(container(postgres, limits)), "initContainers", []any{container(sidecar, limits)}), true},
		{"the same sidecar by tag alone is refused", "mitstack-restrict-image-registries", with(pod(container(postgres, limits)), "initContainers", []any{container(sidecarTag, limits)}), false},
		{"the same sidecar at another digest is refused", "mitstack-restrict-image-registries", with(pod(container(postgres, limits)), "initContainers", []any{container(sidecarTag+zero, limits)}), false},
		{"the plugin's own image, which runs only in the operator's namespace, is refused in an app namespace", "mitstack-restrict-image-registries", pod(container(strings.Replace(sidecar, "-sidecar:", ":", 1), limits)), false},
		{"a Postgres pod whose sidecar sets no limits is refused", "mitstack-require-resource-limits", with(pod(container(postgres, limits)), "initContainers", []any{container(sidecar, map[string]any{})}), false},
		{"an image named by its digest alone is admitted by the digest rule", digestPolicy, pod(container(mitstack, limits)), true},
		{"an image named by its tag and its digest is admitted", digestPolicy, pod(container(busybox, limits)), true},
		{"the tools image this release pins is admitted", digestPolicy, pod(container(tools.Image, limits)), true},
		{"an image named by its tag alone is refused", digestPolicy, pod(container(busyboxTag, limits)), false},
		{"an image named with neither tag nor digest is refused", digestPolicy, pod(container("ghcr.io/mitstack-eu/app", limits)), false},
		{"an image whose digest is cut short is refused", digestPolicy, pod(container("ghcr.io/mitstack-eu/app@sha256:00000000", limits)), false},
		{"an image whose tag only reads like a digest is refused", digestPolicy, pod(container("ghcr.io/mitstack-eu/app:sha256-0000000000000000000000000000000000000000000000000000000000000000", limits)), false},
		{"an init container named by its tag is refused by the digest rule", digestPolicy, with(pod(container(mitstack, limits)), "initContainers", []any{container(busyboxTag, limits)}), false},
		{"an ephemeral container named by its tag is refused by the digest rule", digestPolicy, with(pod(container(mitstack, limits)), "ephemeralContainers", []any{container(busyboxTag, limits)}), false},
		{"a pod that states no security context is admitted by the privileged pod rule", privilegedPods, pod(container(mitstack, limits)), true},
		{"a pod that states false for each host namespace and for privileged is admitted", privilegedPods, with(with(with(pod(secured(map[string]any{"privileged": false})), "hostPID", false), "hostIPC", false), "hostNetwork", false), true},
		{"a container that adds NET_BIND_SERVICE, the one the restricted level admits, is admitted", privilegedPods, pod(adds("NET_BIND_SERVICE")), true},
		{"a privileged container is refused", privilegedPods, pod(secured(map[string]any{"privileged": true})), false},
		{"a privileged init container is refused", privilegedPods, with(pod(container(mitstack, limits)), "initContainers", []any{secured(map[string]any{"privileged": true})}), false},
		{"a privileged ephemeral container is refused", privilegedPods, with(pod(container(mitstack, limits)), "ephemeralContainers", []any{secured(map[string]any{"privileged": true})}), false},
		{"a pod on its server's process IDs is refused", privilegedPods, with(pod(container(mitstack, limits)), "hostPID", true), false},
		{"a pod on its server's shared memory is refused", privilegedPods, with(pod(container(mitstack, limits)), "hostIPC", true), false},
		{"a pod on its server's network is refused", privilegedPods, with(pod(container(mitstack, limits)), "hostNetwork", true), false},
		{"a container that adds SYS_ADMIN beside NET_BIND_SERVICE is refused", privilegedPods, pod(adds("NET_BIND_SERVICE", "SYS_ADMIN")), false},
		{"a second container that adds every capability is refused", privilegedPods, pod(container(mitstack, limits), adds("ALL")), false},
		{"an init container that adds SYS_PTRACE is refused", privilegedPods, with(pod(container(mitstack, limits)), "initContainers", []any{adds("SYS_PTRACE")}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, testutil.Admits(t, podPolicy(t, tc.policy), tc.pod, namespace))
		})
	}
}

func TestManifests_TheRunnerServicesRenderNoGitHubAppKeyAndNoTokenValueAndTheTokenSecretEmpty(t *testing.T) {
	key := regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----`)
	token := regexp.MustCompile(`\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})`)
	manifests := renderedManifests(t)
	require.Contains(t, manifests, "runners/mitstack-runner-scale-set", "the scale set")
	require.Contains(t, manifests, runnerCredentials, "the runner token's manifest")
	var credentialed []string

	for source, manifest := range manifests {
		if !strings.HasPrefix(source, "runners/") && source != runnerCredentials {
			continue
		}
		if key.Match(manifest) {
			credentialed = append(credentialed, source+" holds a private key")
		}
		if token.Match(manifest) {
			credentialed = append(credentialed, source+" holds a GitHub token")
		}
	}
	for _, doc := range testutil.Kind(testutil.Documents(t, manifests[runnerCredentials]), "Secret") {
		assert.Nil(t, doc["data"], "the Secret %v holds a value", testutil.Field(t, doc, "metadata", "name"))
		assert.Nil(t, doc["stringData"], "the Secret %v holds a value", testutil.Field(t, doc, "metadata", "name"))
	}

	slices.Sort(credentialed)
	assert.Empty(t, credentialed, "the lease Job fills the token at run time, and nothing the kit commits holds a credential")
}

const (
	clusterCopy         = "mitstack-telemetry-cluster"
	clusterCopyIdentity = "cluster.local/ns/mitstack-telemetry/sa/" + clusterCopy
)

func telemetryOf(t *testing.T, set components.Set, export components.TelemetryExport) components.Manifest {
	t.Helper()
	manifests, err := set.TelemetryCollector(export, "sub_0123456789ab")
	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests the telemetry Collector renders")
	return manifests[0]
}

// rightsOf are the resources and verbs the ClusterRoles docs bind to account, a namespace/name, let it use.
func rightsOf(t *testing.T, docs []map[string]any, account string) []string {
	t.Helper()
	var rights []string
	for _, binding := range testutil.Kind(docs, "ClusterRoleBinding") {
		if !slices.ContainsFunc(testutil.ListOf(binding["subjects"]), func(s any) bool {
			return fmt.Sprint(testutil.Field(t, s, "namespace"), "/", testutil.Field(t, s, "name")) == account
		}) {
			continue
		}
		role := testutil.Named(t, docs, "ClusterRole", testutil.Field(t, binding, "roleRef", "name").(string))
		for _, rule := range role["rules"].([]any) {
			for _, resource := range testutil.Field(t, rule, "resources").([]any) {
				rights = append(rights, fmt.Sprint(testutil.Field(t, rule, "apiGroups"), " ", resource, " ", testutil.Field(t, rule, "verbs")))
			}
		}
	}
	return rights
}

func TestTelemetryCollector_EachCopysAccountHoldsOnlyTheRightsItsReceiversUse(t *testing.T) {
	docs := testutil.Documents(t, telemetryOf(t, components.Default(), testutil.TelemetryExport()).Bytes)
	want := []string{"[events.k8s.io] events [list watch]", "[autoscaling] horizontalpodautoscalers [get list watch]",
		"[batch] cronjobs [get list watch]", "[batch] jobs [get list watch]"}
	for _, resource := range []string{"daemonsets", "deployments", "replicasets", "statefulsets"} {
		want = append(want, "[apps] "+resource+" [get list watch]")
	}
	for _, resource := range []string{"events", "namespaces", "nodes", "persistentvolumeclaims", "persistentvolumes", "pods", "replicationcontrollers", "resourcequotas", "services"} {
		want = append(want, "[] "+resource+" [get list watch]")
	}

	assert.ElementsMatch(t, []string{"[] namespaces [get list watch]", "[] pods [get list watch]", "[] nodes/pods [get]", "[] nodes/stats [get]"},
		rightsOf(t, docs, "kube-system/mitstack-telemetry"), "what the node copy's kubelet_stats and k8s_attributes read")
	assert.ElementsMatch(t, want, rightsOf(t, docs, "mitstack-telemetry/"+clusterCopy), "what the cluster copy's receivers read, and no node's kubelet")
}

// Kubernetes refuses a pod its namespace's Pod Security level does not admit, and Kyverno one outside the mesh or without the app label.
func TestManifests_TheClusterCopysPodMeetsEveryRuleItsNamespaceIsHeldTo(t *testing.T) {
	copyOfCluster := testutil.Named(t, testutil.Documents(t, telemetryOf(t, components.Default(), testutil.TelemetryExport()).Bytes), "DaemonSet", clusterCopy)
	pod := testutil.Field(t, copyOfCluster, "spec", "template", "spec").(map[string]any)
	security := testutil.Field(t, pod, "containers", "0", "securityContext").(map[string]any)
	namespace := testutil.Field(t, copyOfCluster, "metadata", "namespace")

	assert.NotContains(t, policySkips(t, podPolicy(t, "mitstack-require-mesh")), namespace, "Kyverno keeps the namespace in the mesh")
	assert.NotContains(t, pod, "hostNetwork", "a pod on the node's network joins no mesh")
	assert.NotEmpty(t, testutil.Labels(t, copyOfCluster, "spec", "template", "metadata", "labels")["mitstack.dev/app"], "the label mitstack-require-app-label asks of a pod")
	assert.Equal(t, "RuntimeDefault", testutil.Field(t, pod, "securityContext", "seccompProfile", "type"))
	assert.Equal(t, []any{true, false, map[string]any{"drop": []any{"ALL"}}},
		[]any{security["runAsNonRoot"], security["allowPrivilegeEscalation"], security["capabilities"]}, "what the restricted level asks of a container")
	assert.NotContains(t, fmt.Sprint(pod["volumes"]), "hostPath", "a volume the restricted level refuses")
}

func TestTelemetryCollector_TheClusterCopyGetsFreeRoomBeforeAnAppAndPushesNoPodOffAFullNode(t *testing.T) {
	docs := testutil.Documents(t, telemetryOf(t, components.Default(), testutil.TelemetryExport()).Bytes)
	named := testutil.Field(t, testutil.Named(t, docs, "DaemonSet", clusterCopy), "spec", "template", "spec", "priorityClassName").(string)

	class := testutil.Named(t, docs, "PriorityClass", named)

	assert.Equal(t, "Never", class["preemptionPolicy"], "whether the scheduler deletes another pod to make room")
	assert.Equal(t, 1000000000, class["value"], "the highest priority Kubernetes leaves to others than itself")
	assert.NotEqual(t, true, class["globalDefault"], "it would give every app's pod this priority")
	assert.Equal(t, "system-node-critical", testutil.Field(t, testutil.Named(t, docs, "DaemonSet", "mitstack-telemetry-node"), "spec", "template", "spec", "priorityClassName"),
		"the node copy runs on a full node too, since it alone reads that node's logs")
}

// Kubernetes' own two priorities let the scheduler delete an app's pod to make room for a part of the cluster.
func TestManifests_OnlyThePartsNoWorkerServesWithoutMayPushAnAppsPodOffAWorker(t *testing.T) {
	pushes := map[string]bool{}
	for _, pod := range renderedPods(t) {
		class, _ := pod.spec["priorityClassName"].(string)
		selector, _ := pod.spec["nodeSelector"].(map[string]any)
		if _, onControlPlane := selector[components.ControlPlaneLabel]; !onControlPlane && strings.HasPrefix(class, "system-") {
			pushes[pod.workload] = true
		}
	}

	assert.ElementsMatch(t, []string{"cilium", "cilium-envoy", "cilium-operator", "istio-cni-node", "ztunnel", "coredns", "coredns-workers", "mitstack-telemetry-node",
		"default/local-path-provisioner helperPod.yaml", "hosting/local-path-provisioner helperPod.yaml"}, slices.Collect(maps.Keys(pushes)),
		"the network, the names, the node's logs and the pod that makes a volume's directory")
}

func TestTelemetryCollector_TheClusterCopyReachesTheAPIServerItsScrapeTargetsAndItsBackendAlone(t *testing.T) {
	named := func(name string) map[string]string { return map[string]string{"app.kubernetes.io/name": name} }
	instance := map[string]string{"cnpg.io/cluster": "shared", "cnpg.io/podRole": "instance"}
	pods := map[string]testutil.CiliumEndpoint{
		"the node copy":                        testutil.Endpoint("kube-system", nil, named("mitstack-telemetry-node")),
		"Argo CD's application controller":     testutil.Endpoint("argocd", nil, named("argocd-application-controller")),
		"Argo CD's server":                     testutil.Endpoint("argocd", nil, named("argocd-server")),
		"OpenBao":                              testutil.Endpoint("openbao", nil, named("openbao")),
		"the guard":                            testutil.Endpoint(components.EgressGuardNamespace, nil, named(components.EgressGuardName)),
		"a database instance":                  testutil.Endpoint("app-pg", map[string]string{"mitstack.dev/database-slice": "true"}, instance),
		"an instance outside a database slice": testutil.Endpoint("app-b2", nil, instance),
		"an app pod":                           testutil.Endpoint("app-a1", nil, map[string]string{"mitstack.dev/app": "shop"}),
		"cluster DNS":                          testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
	}
	always := []string{
		"egress to entity kube-apiserver",
		"egress with Argo CD's application controller on 8082/TCP 15008/TCP",
		"egress with a database instance on 9187/TCP 15008/TCP",
		"egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy",
	}
	hosting := append(slices.Clone(always), "egress with OpenBao on 9101/TCP 15008/TCP", "egress with the guard on 4751/TCP 15008/TCP")
	for _, tc := range []struct {
		name          string
		set           components.Set
		metrics, logs string
		backends      []string
		want          []string
		ports         []int
	}{
		{"a cluster that hosts none", components.Default(), "https://metrics.example.com", "https://logs.example.com",
			[]string{"egress to metrics.example.com on 443/TCP", "egress to logs.example.com on 443/TCP"}, always, []int{8082, 9187}},
		{"a cluster that hosts the platform", components.HostingServed(), "https://metrics.example.com", "https://logs.example.com",
			[]string{"egress to metrics.example.com on 443/TCP", "egress to logs.example.com on 443/TCP"}, hosting, []int{4751, 8082, 9101, 9187}},
		{"one backend on a port of its own", components.Default(), "https://otlp.example.com:4318", "https://otlp.example.com:4318",
			[]string{"egress to otlp.example.com on 4318/TCP"}, always, []int{8082, 9187}},
		{"a backend at an address, which no name rule matches", components.Default(), "https://192.0.2.7", "https://192.0.2.7",
			[]string{"egress to CIDR 192.0.2.7/32 on 443/TCP"}, always, []int{8082, 9187}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			export := testutil.TelemetryExport()
			export.MetricsEndpoint, export.LogsEndpoint = tc.metrics+"/v1/metrics", tc.logs+"/v1/logs"
			docs := testutil.Documents(t, telemetryOf(t, tc.set, export).Bytes)
			copyOfCluster := testutil.Named(t, docs, "DaemonSet", clusterCopy)
			pods["the cluster copy"] = testutil.Endpoint(testutil.Field(t, copyOfCluster, "metadata", "namespace").(string), nil,
				testutil.Labels(t, copyOfCluster, "spec", "template", "metadata", "labels"))
			flows := testutil.Named(t, docs, "CiliumClusterwideNetworkPolicy", "mitstack-telemetry-flows")
			scrapes := testutil.Named(t, docs, "AuthorizationPolicy", "mitstack-telemetry-scrapes")

			assert.ElementsMatch(t, append(tc.backends, tc.want...), testutil.Grants(t, flows, pods, "the cluster copy"), "no rule admits a caller")
			assert.Empty(t, testutil.Grants(t, flows, pods, "the node copy"), "the node copy's flows stay the hosting set's")
			assert.Equal(t, "istio-system", testutil.Field(t, scrapes, "metadata", "namespace"), "a policy outside Istio's root namespace binds only its own")
			var opened []int
			for _, port := range []int{4750, 4751, 5432, 8000, 8080, 8082, 8200, 8201, 9101, 9187} {
				if !testutil.Denies(t, scrapes, clusterCopyIdentity, port) {
					opened = append(opened, port)
				}
				assert.False(t, testutil.Denies(t, scrapes, "cluster.local/ns/app-a1/sa/default", port), "another identity's call to %d is no matter of this policy", port)
			}
			assert.Equal(t, tc.ports, opened, "the ports the cluster copy's identity opens in the mesh, where Cilium sees 15008 alone")
		})
	}
}

// collectorOfV0257 is the part of v0.257.0's render an upgrade changes: the cluster copy and its configuration, by name
// alone, and the core rule of the role every copy shared.
const collectorOfV0257 = `
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: mitstack-telemetry}
rules:
  - apiGroups: [""]
    resources: [events, namespaces, nodes, persistentvolumeclaims, persistentvolumes, pods, replicationcontrollers, resourcequotas, services]
    verbs: [get, list, watch]
---
apiVersion: v1
kind: ConfigMap
metadata: {name: mitstack-telemetry-cluster, namespace: kube-system}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: mitstack-telemetry-cluster, namespace: kube-system}
`

// collectorOfV0269 is the workload of v0.269.0's cluster copy, by name alone.
const collectorOfV0269 = `
apiVersion: apps/v1
kind: Deployment
metadata: {name: mitstack-telemetry-cluster, namespace: mitstack-telemetry}
`

func TestRelease_GoingBackToAReleaseWithoutTheDNSServiceKeepsTheClustersOwnAndBothWaysReadBack(t *testing.T) {
	names, err := components.CoreDNS([]string{"fsn1", "nbg1", "hel1"}, []string{"fsn1", "nbg1", "hel1"})
	require.NoError(t, err)
	earlier := testutil.Manifest(t, "coredns", names)
	earlier.Bytes = testutil.Stream(t, testutil.Named(t, testutil.Documents(t, earlier.Bytes), "Deployment", "coredns"))
	service := testutil.ObjectRef{Kind: "Service", Namespace: "kube-system", Name: "kube-dns"}
	c := testutil.BuildCluster(t, []byte("{apiVersion: v1, kind: Service, metadata: {name: kube-dns, namespace: kube-system}}"))

	for _, step := range []struct {
		name string
		set  []components.Manifest
	}{{"forward", names}, {"back", []components.Manifest{earlier}}, {"forward again", names}} {
		release := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: "https://github.com/acme/shop-cluster", Components: step.set}
		files, err := release.Files("acme/shop-cluster")
		require.NoError(t, err)
		retired, err := release.Retired(c.Files())
		require.NoError(t, err)
		for _, path := range retired {
			c.Commit(map[string][]byte{path: nil})
		}
		for _, f := range files {
			c.Commit(map[string][]byte{f.Path: f.Bytes})
		}
		c.Sync()

		assert.NotNil(t, c.Object(service), "%s: the DNS Service, which Talos creates once", step.name)
		reading, err := release.ReadBack(c.Report())
		require.NoError(t, err)
		assert.Empty(t, reading.Problem, "%s: why the report does not read the release back", step.name)
	}
}

func TestRelease_AnUpgradeFromAnEarlierCollectorLeavesNoneOfItsClusterCopiesNorTheRightsOnlyTheyUsed(t *testing.T) {
	collector := telemetryOf(t, components.Default(), testutil.TelemetryExport())
	c := testutil.BuildCluster(t)
	copies := func() (found []string) {
		for _, namespace := range []string{"kube-system", "mitstack-telemetry"} {
			for _, ref := range []testutil.ObjectRef{{Group: "apps", Kind: "Deployment"}, {Group: "apps", Kind: "DaemonSet"}, {Kind: "ConfigMap"}} {
				ref.Namespace, ref.Name = namespace, clusterCopy
				if c.Object(ref) != nil {
					found = append(found, namespace+" "+ref.Kind)
				}
			}
		}
		return found
	}
	release := func(m components.Manifest) {
		files, err := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: "https://github.com/acme/shop-cluster", Components: []components.Manifest{m}}.Files("acme/shop-cluster")
		require.NoError(t, err)
		for _, f := range files {
			c.Commit(map[string][]byte{f.Path: f.Bytes})
		}
		c.Sync()
	}

	for _, earlier := range []struct {
		manifest string
		ran      []string
	}{
		{collectorOfV0257, []string{"kube-system Deployment", "kube-system ConfigMap"}},
		{collectorOfV0269, []string{"mitstack-telemetry Deployment"}},
	} {
		old := collector
		old.Bytes = []byte(earlier.manifest)
		release(old)
		require.Equal(t, earlier.ran, copies(), "what ran before the upgrade")
		release(collector)

		assert.Equal(t, []string{"mitstack-telemetry DaemonSet", "mitstack-telemetry ConfigMap"}, copies(), "an earlier copy would send each series once more")
	}
	role := c.Object(testutil.ObjectRef{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "mitstack-telemetry"})
	assert.False(t, strings.Contains(fmt.Sprint(role["rules"]), "replicationcontrollers"), "a right only the cluster copy used stays with the node copy")
}
