package components_test

// The telemetry Collector a cluster requiring an OTLP backend runs, in a copy on every node and one for the cluster.

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	telemetrySubscription = "sub_0123456789ab"
	controlPlaneRole      = "node-role.kubernetes.io/control-plane"
	pushTokenDir          = "/var/run/mitstack-telemetry"
)

var collectorCopies = []string{"node", "cluster"}

func telemetryDocs(t *testing.T, export components.TelemetryExport) []map[string]any {
	t.Helper()
	return collectorDocs(t, components.Default(), export)
}

func collectorDocs(t *testing.T, set components.Set, export components.TelemetryExport) []map[string]any {
	t.Helper()
	manifests, err := set.TelemetryCollector(export, telemetrySubscription)
	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests the telemetry Collector renders")
	assert.Equal(t, "mitstack-telemetry", manifests[0].Name)
	return testutil.Documents(t, manifests[0].Bytes)
}

func collectorConfig(t *testing.T, docs []map[string]any, which string) map[string]any {
	t.Helper()
	configMap := testutil.Named(t, docs, "ConfigMap", "mitstack-telemetry-"+which)
	var config map[string]any
	require.NoError(t, yaml.Unmarshal([]byte(testutil.Field(t, configMap, "data", "config.yaml").(string)), &config))
	return config
}

func podOf(t *testing.T, docs []map[string]any, which string) map[string]any {
	t.Helper()
	return testutil.Field(t, podTemplate(t, docs, which), "spec").(map[string]any)
}

func podTemplate(t *testing.T, docs []map[string]any, which string) map[string]any {
	t.Helper()
	kind := map[string]string{"node": "DaemonSet", "cluster": "Deployment"}[which]
	return testutil.Field(t, testutil.Named(t, docs, kind, "mitstack-telemetry-"+which), "spec", "template").(map[string]any)
}

func TestTelemetryCollector_RendersTheEventsLogsAndKubeletReceivers(t *testing.T) {
	docs := telemetryDocs(t, testutil.TelemetryExport())

	node, cluster := collectorConfig(t, docs, "node"), collectorConfig(t, docs, "cluster")

	logs := testutil.Field(t, node, "receivers", "file_log")
	assert.Equal(t, []any{"/var/log/pods/*/*/*.log"}, testutil.Field(t, logs, "include"), "the container logs the node copy reads")
	assert.Equal(t, []any{"/var/log/pods/kube-system_mitstack-telemetry-*/*/*.log"}, testutil.Field(t, logs, "exclude"), "the Collector's own logs, left out")
	assert.Equal(t, true, testutil.Field(t, logs, "include_file_path"), "the path the container operator reads the namespace and pod from")
	assert.Equal(t, "container", testutil.Field(t, logs, "operators", "0", "type"))
	assert.Equal(t, "https://${env:K8S_NODE_IP}:10250", testutil.Field(t, node, "receivers", "kubelet_stats", "endpoint"), "the node's own kubelet")
	assert.Equal(t, "serviceAccount", testutil.Field(t, node, "receivers", "kubelet_stats", "auth_type"))
	assert.Nil(t, testutil.Field(t, node, "receivers", "kubelet_stats", "insecure_skip_verify"), "the kubelet's certificate stays verified")
	assert.Equal(t, []any{map[string]any{"name": "events", "group": "events.k8s.io", "mode": "watch"}},
		testutil.Field(t, cluster, "receivers", "k8s_objects", "objects"), "the events the cluster copy watches")
	assert.Equal(t, []any{"file_log"}, testutil.Field(t, node, "service", "pipelines", "logs", "receivers"))
	assert.Equal(t, []any{"kubelet_stats"}, testutil.Field(t, node, "service", "pipelines", "metrics", "receivers"))
	assert.Equal(t, []any{"k8s_objects"}, testutil.Field(t, cluster, "service", "pipelines", "logs", "receivers"))
	pod := podOf(t, docs, "node")
	assert.Equal(t, []any{map[string]any{"operator": "Exists"}}, pod["tolerations"], "the node copy runs on every node, control plane included")
	assert.Contains(t, pod["volumes"], map[string]any{"name": "pods", "hostPath": map[string]any{"path": "/var/log/pods", "type": "Directory"}})
	assert.Contains(t, testutil.Field(t, pod, "containers", "0", "volumeMounts"), map[string]any{"name": "pods", "mountPath": "/var/log/pods", "readOnly": true})
	assert.Contains(t, testutil.Field(t, pod, "containers", "0", "env"), map[string]any{"name": "K8S_NODE_IP",
		"valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "status.hostIP"}}})
	assert.Contains(t, testutil.Field(t, pod, "containers", "0", "env"), map[string]any{"name": "K8S_NODE_NAME",
		"valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "spec.nodeName"}}})
}

func TestTelemetryCollector_TagsEveryPipelineWithTheNamespacesAppAndMasksBeforeEachExporter(t *testing.T) {
	docs := telemetryDocs(t, testutil.TelemetryExport())

	for _, which := range collectorCopies {
		config := collectorConfig(t, docs, which)

		assert.Equal(t, []any{map[string]any{"tag_name": "mitstack.app", "key": "mitstack.dev/app", "from": "namespace"}},
			testutil.Field(t, config, "processors", "k8s_attributes", "extract", "labels"), "the %s copy's app tag", which)
		assert.Equal(t, true, testutil.Field(t, config, "processors", "k8s_attributes", "wait_for_metadata"), "the %s copy tags from its first record", which)
		redaction := testutil.Field(t, config, "processors", "redaction").(map[string]any)
		assert.Equal(t, true, redaction["allow_all_keys"], "the %s copy keeps every attribute and masks its value", which)
		assert.Equal(t, true, redaction["redact_all_types"], "the %s copy masks a card number held as a number", which)
		assert.NotEmpty(t, redaction["blocked_values"], "the %s copy's masking patterns", which)
		assert.NotContains(t, redaction, "allowed_values", "the %s copy lets no value that matches a pattern pass unmasked", which)
		assert.Equal(t, []any{map[string]any{"key": "mitstack.subscription.id", "value": telemetrySubscription, "action": "upsert"}},
			testutil.Field(t, config, "processors", "resource/subscription", "attributes"), "the %s copy's subscription tag", which)
		var statements []any
		for _, name := range []string{"mitstack.app", "k8s.node.name", "k8s.namespace.name", "k8s.persistentvolumeclaim.name", "k8s.pod.name"} {
			statements = append(statements, fmt.Sprintf("set(datapoint.attributes[%q], resource.attributes[%q]) where resource.attributes[%q] != nil", name, name, name))
		}
		statements = append(statements, `set(datapoint.attributes["mitstack.subscription.id"], resource.attributes["mitstack.subscription.id"])`)
		assert.Equal(t, statements, testutil.Field(t, config, "processors", "transform/datapoints", "metric_statements"),
			"the %s copy's tags on each data point, by which the cluster's alert rules group and name what they report", which)
		for _, signal := range []string{"logs", "metrics"} {
			want := []any{"memory_limiter", "k8s_attributes", "redaction", "resource/subscription", "batch"}
			if signal == "metrics" {
				want = []any{"memory_limiter", "k8s_attributes", "redaction", "resource/subscription", "transform/datapoints", "batch"}
			}
			assert.Equal(t, want, testutil.Field(t, config, "service", "pipelines", signal, "processors"),
				"the %s copy's %s pipeline tags, then masks what the tag copied in, before its exporter", which, signal)
		}
	}
}

func TestTelemetryCollector_ExportsEachSignalToTheEndpointAndHeaderTheRequiredResourceNames(t *testing.T) {
	export := testutil.TelemetryExport()

	docs := telemetryDocs(t, export)

	for _, which := range collectorCopies {
		config := collectorConfig(t, docs, which)
		assert.Equal(t, map[string]any{"metrics_endpoint": export.MetricsEndpoint, "auth": map[string]any{"authenticator": "bearertokenauth"}},
			testutil.Field(t, config, "exporters", "otlp_http/metrics"), "the %s copy's metrics exporter, which appends no path to a full address", which)
		assert.Equal(t, map[string]any{"logs_endpoint": export.LogsEndpoint, "auth": map[string]any{"authenticator": "bearertokenauth"}},
			testutil.Field(t, config, "exporters", "otlp_http/logs"), "the %s copy's logs exporter", which)
		assert.Equal(t, map[string]any{"header": export.TokenHeader, "scheme": "", "filename": pushTokenDir + "/token"},
			testutil.Field(t, config, "extensions", "bearertokenauth"), "the %s copy sends the bare push token under the resource's header", which)
		assert.Equal(t, []any{"bearertokenauth"}, testutil.Field(t, config, "service", "extensions"))
		assert.Equal(t, []any{"otlp_http/logs"}, testutil.Field(t, config, "service", "pipelines", "logs", "exporters"))
		assert.Equal(t, []any{"otlp_http/metrics"}, testutil.Field(t, config, "service", "pipelines", "metrics", "exporters"))
		pod := podOf(t, docs, which)
		assert.Contains(t, pod["volumes"], map[string]any{"name": "token", "secret": map[string]any{"secretName": "mitstack-telemetry-token",
			"items": []any{map[string]any{"key": "token", "path": "token"}}}}, "the %s copy reads the push token the lease job writes", which)
		assert.Contains(t, testutil.Field(t, pod, "containers", "0", "volumeMounts"), map[string]any{"name": "token", "mountPath": pushTokenDir, "readOnly": true})
		assert.Equal(t, "mitstack-telemetry", pod["serviceAccountName"], "the %s copy's account, which holds no right on Secrets", which)
	}
}

func TestTelemetryCollector_ReadsTheVolumeAndNodeFilesystemMetrics(t *testing.T) {
	docs := telemetryDocs(t, testutil.TelemetryExport())

	kubelet := testutil.Field(t, collectorConfig(t, docs, "node"), "receivers", "kubelet_stats").(map[string]any)

	assert.Equal(t, []any{"node", "pod", "container", "volume"}, kubelet["metric_groups"], "the node group holds the filesystem metrics and the volume group each volume's")
	assert.Equal(t, []any{"k8s.volume.type"}, kubelet["extra_metadata_labels"], "each volume carries its type beside its claim name")
	assert.Equal(t, true, testutil.Field(t, kubelet, "metrics", "k8s.pod.volume.usage", "enabled"), "each volume's used bytes")
	assert.Contains(t, testutil.Field(t, testutil.Named(t, docs, "ClusterRole", "mitstack-telemetry"), "rules"),
		map[string]any{"apiGroups": []any{""}, "resources": []any{"nodes/stats", "nodes/pods"}, "verbs": []any{"get"}},
		"the kubelet answers the stats and, for the volume type, its pods")
}

func TestTelemetryCollector_TheClusterCopyReadsClusterMetricsFromOneReplicaOnAControlPlaneNode(t *testing.T) {
	docs := telemetryDocs(t, testutil.TelemetryExport())

	cluster := collectorConfig(t, docs, "cluster")
	deployment := testutil.Named(t, docs, "Deployment", "mitstack-telemetry-cluster")

	assert.Equal(t, "serviceAccount", testutil.Field(t, cluster, "receivers", "k8s_cluster", "auth_type"))
	assert.Equal(t, []any{"k8s_cluster", "prometheus"}, testutil.Field(t, cluster, "service", "pipelines", "metrics", "receivers"),
		"the node conditions and node list, and the metrics it scrapes")
	assert.EqualValues(t, 1, testutil.Field(t, deployment, "spec", "replicas"), "a second replica would send each event twice")
	assert.Equal(t, "Recreate", testutil.Field(t, deployment, "spec", "strategy", "type"), "a rollout never runs two replicas at once")
	pod := podOf(t, docs, "cluster")
	assert.Equal(t, map[string]any{controlPlaneRole: ""}, pod["nodeSelector"], "a stopped worker never takes the cluster copy down")
	assert.Equal(t, []any{map[string]any{"key": controlPlaneRole, "operator": "Exists", "effect": "NoSchedule"}}, pod["tolerations"])
}

func TestTelemetryCollector_TheClusterCopyScrapesArgoCDsApplicationControllerThroughItsMetricsServiceAndNoOpenBaoWhereNoneRuns(t *testing.T) {
	docs := telemetryDocs(t, testutil.TelemetryExport())
	service := namedDocument(t, testutil.Manifest(t, "argocd", components.Default().Served), "Service", "argocd-application-controller-metrics")

	jobs := testutil.ScrapeJobs(t, docs)

	assert.Equal(t, map[string]any{"app.kubernetes.io/name": "argocd-application-controller", "app.kubernetes.io/instance": "argocd"},
		testutil.Field(t, service, "spec", "selector"), "the Service the cluster copy scrapes selects the application controller")
	assert.Equal(t, "metrics", testutil.Field(t, service, "spec", "ports", "0", "targetPort"))
	target := fmt.Sprintf("argocd-application-controller-metrics.argocd.svc:%v", testutil.Field(t, service, "spec", "ports", "0", "port"))
	assert.Equal(t, []any{map[string]any{"targets": []any{target}}}, testutil.Field(t, jobs["argocd"], "static_configs"))
	assert.Equal(t, keepOnly("argocd_app_info"), testutil.Field(t, jobs["argocd"], "metric_relabel_configs"), "the one series an alert rule reads")
	assert.NotContains(t, jobs, "openbao", "a cluster that runs no OpenBao scrapes none")
	assert.NotContains(t, fmt.Sprint(podOf(t, docs, "cluster")["volumes"]), "openbao-ca")
}

func TestTelemetryCollector_OnAClusterThatHostsThePlatformTheClusterCopyScrapesEachOpenBaoMemberOnItsMetricsListenerAndNamesIt(t *testing.T) {
	set := components.HostingServed()
	docs := collectorDocs(t, set, testutil.TelemetryExport())

	openbao := testutil.ScrapeJobs(t, docs)["openbao"]

	var targets []any
	for i := range components.OpenBaoMembers {
		member := fmt.Sprintf("openbao-%d", i)
		targets = append(targets, map[string]any{"targets": []any{fmt.Sprintf("%s.openbao-internal.openbao.svc:%d", member, openBaoMetricsPort(t, set))},
			"labels": map[string]any{"k8s_pod_name": member}})
	}
	assert.Equal(t, targets, testutil.Field(t, openbao, "static_configs"), "one target for each member, so each sample names the member it came from")
	assert.Equal(t, []any{"https", "/v1/sys/metrics", []any{"prometheus"}},
		[]any{testutil.Field(t, openbao, "scheme"), testutil.Field(t, openbao, "metrics_path"), testutil.Field(t, openbao, "params", "format")})
	pod := podOf(t, docs, "cluster")
	assert.Contains(t, pod["volumes"], map[string]any{"name": "openbao-ca", "configMap": map[string]any{"name": "openbao-ca"}}, "the authority trust-manager publishes in every namespace")
	assert.Contains(t, testutil.Field(t, pod, "containers", "0", "volumeMounts"), map[string]any{"name": "openbao-ca", "mountPath": "/etc/mitstack-telemetry-openbao", "readOnly": true})
	assert.Equal(t, "/etc/mitstack-telemetry-openbao/ca.crt", testutil.Field(t, openbao, "tls_config", "ca_file"), "the members' certificate stays verified")
	assert.Equal(t, keepOnly("vault_core_unsealed"), testutil.Field(t, openbao, "metric_relabel_configs"), "the one series an alert rule reads")
	assert.NotContains(t, fmt.Sprint(podOf(t, docs, "node")["volumes"]), "openbao-ca")
}

func keepOnly(metric string) []any {
	return []any{map[string]any{"source_labels": []any{"__name__"}, "regex": metric, "action": "keep"}}
}

func TestTelemetryCollector_EachCopysPodChangesWithItsConfigurationAndOnlyThenSinceTheCollectorReadsItAtStart(t *testing.T) {
	export := testutil.TelemetryExport()
	moved := export
	moved.MetricsEndpoint = "https://4a5b6c7d.metrics.cockpit.fr-par.scw.cloud/otlp/v1/metrics"

	once, again, changed := telemetryDocs(t, export), telemetryDocs(t, export), telemetryDocs(t, moved)

	for _, which := range collectorCopies {
		assert.Equal(t, podTemplate(t, once, which), podTemplate(t, again, which), "the %s copy's pod for the same configuration", which)
		assert.NotEqual(t, podTemplate(t, once, which), podTemplate(t, changed, which), "the %s copy's pod for another configuration", which)
	}
}

func TestTelemetryCollector_RefusesAnExportWithoutAnHTTPSEndpointOrAHeaderName(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edit  func(*components.TelemetryExport)
		names string
	}{
		{"a metrics endpoint over plain http", func(e *components.TelemetryExport) {
			e.MetricsEndpoint = "http://0f1e2d3c.metrics.cockpit.fr-par.scw.cloud/otlp/v1/metrics"
		}, "http://0f1e2d3c.metrics.cockpit.fr-par.scw.cloud/otlp/v1/metrics"},
		{"a logs endpoint with no host", func(e *components.TelemetryExport) { e.LogsEndpoint = "https:///otlp/v1/logs" }, "https:///otlp/v1/logs"},
		{"a logs endpoint that is no address", func(e *components.TelemetryExport) { e.LogsEndpoint = "logs.cockpit" }, "logs.cockpit"},
		{"no header name", func(e *components.TelemetryExport) { e.TokenHeader = "" }, "header"},
		{"a header name holding a space", func(e *components.TelemetryExport) { e.TokenHeader = "X TOKEN" }, "X TOKEN"},
		{"no resource to lease the push token of", func(e *components.TelemetryExport) { e.Resource = "" }, "resource"},
		{"an export naming its header alone", func(e *components.TelemetryExport) { *e = components.TelemetryExport{TokenHeader: "X-TOKEN"} }, "endpoint"},
		{"a traces endpoint over plain http", func(e *components.TelemetryExport) {
			e.TracesEndpoint = "http://0f1e2d3c.traces.cockpit.fr-par.scw.cloud/otlp/v1/traces"
		}, "http://0f1e2d3c.traces.cockpit.fr-par.scw.cloud/otlp/v1/traces"},
		{"a traces endpoint with no host", func(e *components.TelemetryExport) { e.TracesEndpoint = "https:///otlp/v1/traces" }, "https:///otlp/v1/traces"},
		{"an export naming its traces endpoint alone", func(e *components.TelemetryExport) {
			*e = components.TelemetryExport{TracesEndpoint: tracesEndpoint}
		}, "metrics endpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			export := testutil.TelemetryExport()
			tc.edit(&export)

			manifests, err := components.Default().TelemetryCollector(export, telemetrySubscription)

			require.Error(t, err, "TelemetryCollector(%+v) rendered %d manifests", export, len(manifests))
			assert.ErrorContains(t, err, tc.names, "the refusal names what is wrong")
			assert.Empty(t, manifests)
		})
	}
}

func TestTelemetryCollector_RendersNothingWithoutAnExport(t *testing.T) {
	manifests, err := components.Default().TelemetryCollector(components.TelemetryExport{}, telemetrySubscription)

	require.NoError(t, err)
	assert.Empty(t, manifests, "a cluster that requires no OTLP backend runs no Collector, OTLP receiver or receiver Service, since one with no exporter cannot start")
}

func TestTelemetryCollector_TheNodeCopyReceivesOTLPBehindANodeLocalServiceAndTagsEachPushByItsConnectionInPipelinesOfItsOwn(t *testing.T) {
	docs := telemetryDocs(t, testutil.TelemetryExport())

	node, cluster := collectorConfig(t, docs, "node"), collectorConfig(t, docs, "cluster")
	service := testutil.Named(t, docs, "Service", "mitstack-telemetry-otlp")

	assert.Equal(t, map[string]any{"protocols": map[string]any{"http": map[string]any{"endpoint": "${env:K8S_POD_IP}:4318"}}},
		testutil.Field(t, node, "receivers", "otlp"), "the node copy takes OTLP over HTTP on its pod's own address")
	assert.Contains(t, testutil.Field(t, podOf(t, docs, "node"), "containers", "0", "env"), map[string]any{"name": "K8S_POD_IP",
		"valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "status.podIP"}}})
	assert.NotContains(t, testutil.Field(t, cluster, "receivers"), "otlp", "the cluster copy receives no push")
	assert.Equal(t, "kube-system", testutil.Field(t, service, "metadata", "namespace"))
	assert.Equal(t, map[string]any{"selector": testutil.Field(t, podTemplate(t, docs, "node"), "metadata", "labels"), "internalTrafficPolicy": "Local",
		"ports": []any{map[string]any{"name": "otlp-http", "port": 4318, "targetPort": 4318, "protocol": "TCP"}}},
		testutil.Field(t, service, "spec"), "the Service sends a pod's push to the node copy on the pod's own node")
	assert.Equal(t, "http://mitstack-telemetry-otlp.kube-system.svc.cluster.local:4318", components.TelemetryOTLPEndpoint,
		"the base URL the block outputs names the Service, to which a sender appends /v1/metrics and /v1/logs")
	assert.Equal(t, []any{map[string]any{"sources": []any{map[string]any{"from": "connection"}}}},
		testutil.Field(t, node, "processors", "k8s_attributes/otlp", "pod_association"), "the push's pod is the one its connection comes from")
	for signal, last := range map[string][]any{"logs": {"batch"}, "metrics": {"transform/datapoints", "batch"}} {
		assert.Equal(t, map[string]any{"receivers": []any{"otlp"}, "exporters": []any{"otlp_http/" + signal}, "processors": append([]any{"memory_limiter",
			"transform/sender", "k8s_attributes/otlp", "filter/unattributed", "redaction", "resource/subscription"}, last...)},
			testutil.Field(t, node, "service", "pipelines", signal+"/otlp"), "pushed %s lose their claims, are tagged or dropped, then masked", signal)
	}
}

func TestTelemetryCollector_APushedRecordLosesEachKeyTheNodeCopyStampsUnderAnySeparatorAndKeepsEveryOtherMitstackAttribute(t *testing.T) {
	node := collectorConfig(t, telemetryDocs(t, withTraces(testutil.TelemetryExport())), "node")
	stamped := stampedMitstackKeys(t, node)
	require.NotEmpty(t, stamped, "the mitstack keys the node copy's tagger, subscription tag and data point copy set")

	claim := senderClaimPattern(t, node)

	for _, key := range append(stamped, "k8s.namespace.name", "k8s.pod.name", "k8s.pod.uid", "k8s.node.name", "k8s.deployment.name") {
		for _, spelling := range separatorSpellings(key) {
			assert.True(t, claim.MatchString(spelling), "transform/sender keeps %q, a claim on the stamped key %q that a backend may store under the same label", spelling, key)
		}
	}
	for _, key := range []string{"mitstack.lifecycle.operation", "mitstack.lifecycle.outcome", "mitstack.lifecycle.step", "mitstack.block",
		"mitstack.application", "mitstack.app.version", "mitstack.subscription", "mitstack.subscription.ids", "mitstack_lifecycle_operation",
		"service.name", "outcome", "k8saas.region"} {
		assert.False(t, claim.MatchString(key), "transform/sender deletes %q, an attribute no processor of the node copy stamps", key)
	}
}

// separatorSpellings returns names a sender may claim key under: those a backend folding each run of separators into one
// underscore stores under key's own label, and those that only add separators after key.
func separatorSpellings(key string) []string {
	return []string{key, strings.ReplaceAll(key, ".", "_"), strings.ReplaceAll(key, ".", "-"), strings.Replace(key, ".", "_", 1),
		strings.ReplaceAll(key, ".", ".."), strings.ReplaceAll(key, ".", "\n"), key + ".", key + "\n", key + "_"}
}

// stampedMitstackKeys returns the mitstack keys the node copy stamps onto a record, which transform/sender must delete
// from a pushed one.
func stampedMitstackKeys(t *testing.T, node map[string]any) []string {
	t.Helper()
	keys := map[string]bool{}
	for _, label := range testutil.Field(t, node, "processors", "k8s_attributes/otlp", "extract", "labels").([]any) {
		keys[testutil.Field(t, label, "tag_name").(string)] = true
	}
	for _, attribute := range testutil.Field(t, node, "processors", "resource/subscription", "attributes").([]any) {
		keys[testutil.Field(t, attribute, "key").(string)] = true
	}
	target := regexp.MustCompile(`^set\(datapoint\.attributes\["([^"]+)"\]`)
	for _, statement := range testutil.Field(t, node, "processors", "transform/datapoints", "metric_statements").([]any) {
		match := target.FindStringSubmatch(statement.(string))
		require.NotNil(t, match, "a data point statement that sets no attribute: %s", statement)
		keys[match[1]] = true
	}
	var mitstack []string
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		if strings.HasPrefix(key, "mitstack.") {
			mitstack = append(mitstack, key)
		}
	}
	return mitstack
}

// claimTargets are the attributes transform/sender clears of every claimed key, in the order its statements for each
// signal name them, ahead of any other statement.
var claimTargets = map[string][]string{
	"log_statements":    {"resource", "scope", "log"},
	"metric_statements": {"resource", "scope", "datapoint"},
	"trace_statements":  {"resource", "scope", "span", "spanevent"},
}

var deleteByPattern = regexp.MustCompile(`^delete_matching_keys\(([a-z]+)\.attributes, "([^"]+)"\)$`)

// senderClaimPattern is the one pattern transform/sender deletes keys by, on the resource, the instrumentation scope and
// each log record, data point, span and span event, compiled with Go's regexp as the Collector's OTTL compiles it.
func senderClaimPattern(t *testing.T, node map[string]any) *regexp.Regexp {
	t.Helper()
	sender := testutil.Field(t, node, "processors", "transform/sender").(map[string]any)
	patterns := map[string]bool{}
	for signal, want := range claimTargets {
		statements, _ := sender[signal].([]any)
		require.GreaterOrEqual(t, len(statements), len(want), "transform/sender's %s: %v", signal, statements)
		var targets []string
		for _, s := range statements[:len(want)] {
			match := deleteByPattern.FindStringSubmatch(s.(string))
			require.NotNil(t, match, "a %s statement of transform/sender that deletes no keys by pattern: %s", signal, s)
			targets = append(targets, match[1])
			patterns[match[2]] = true
		}
		require.Equal(t, want, targets, "transform/sender's %s clear the resource, the instrumentation scope and each record first", signal)
	}
	require.Len(t, patterns, 1, "transform/sender deletes by one pattern everywhere: %v", patterns)
	return regexp.MustCompile(slices.Collect(maps.Keys(patterns))[0])
}

const tracesEndpoint = "https://0f1e2d3c.traces.cockpit.fr-par.scw.cloud/otlp/v1/traces"

// withTraces is export with the traces address a Cockpit that keeps traces outputs.
func withTraces(export components.TelemetryExport) components.TelemetryExport {
	export.TracesEndpoint = tracesEndpoint
	return export
}

func TestTelemetryCollector_WithATracesEndpointTheNodeCopySendsPushedSpansThroughThePushedLogsProcessorsToTheTracesExporter(t *testing.T) {
	export := withTraces(testutil.TelemetryExport())

	docs := telemetryDocs(t, export)

	node, cluster := collectorConfig(t, docs, "node"), collectorConfig(t, docs, "cluster")
	assert.Equal(t, map[string]any{"receivers": []any{"otlp"}, "exporters": []any{"otlp_http/traces"},
		"processors": testutil.Field(t, node, "service", "pipelines", "logs/otlp", "processors")},
		testutil.Field(t, node, "service", "pipelines", "traces"), "pushed spans lose their claims, are tagged or dropped, then masked, as pushed logs are")
	assert.Equal(t, map[string]any{"traces_endpoint": export.TracesEndpoint, "auth": map[string]any{"authenticator": "bearertokenauth"}},
		testutil.Field(t, node, "exporters", "otlp_http/traces"), "the traces exporter sends the push token the other exporters send")
	assert.Equal(t, []any{`resource.attributes["k8s.pod.name"] == nil`}, testutil.Field(t, node, "processors", "filter/unattributed", "trace_conditions"),
		"a span no pod on the node pushed is dropped, as a log record is")
	assert.NotContains(t, testutil.Field(t, cluster, "exporters"), "otlp_http/traces", "the cluster copy receives no push, so it has no span to send")
	assert.NotContains(t, testutil.Field(t, cluster, "service", "pipelines"), "traces")
}

func TestTelemetryCollector_WithoutATracesEndpointRendersTheGoldenCollectorWithNoTracesPipeline(t *testing.T) {
	manifests, err := components.Default().TelemetryCollector(testutil.TelemetryExport(), telemetrySubscription)
	require.NoError(t, err)
	require.Len(t, manifests, 1)

	docs := testutil.Documents(t, manifests[0].Bytes)

	testutil.Golden(t, "testdata/golden/telemetry-collector.yaml", manifests[0].Bytes)
	node := collectorConfig(t, docs, "node")
	assert.NotContains(t, testutil.Field(t, node, "exporters"), "otlp_http/traces", "a Cockpit with no traces store gets no span")
	assert.NotContains(t, testutil.Field(t, node, "service", "pipelines"), "traces")
	assert.NotContains(t, testutil.Field(t, node, "processors", "transform/sender"), "trace_statements")
	assert.NotContains(t, testutil.Field(t, node, "processors", "filter/unattributed"), "trace_conditions")
}

func TestTelemetryCollector_APushedSpanLosesItsRequestBodyQueryAndCredentialHeaderAttributes(t *testing.T) {
	node := collectorConfig(t, telemetryDocs(t, withTraces(testutil.TelemetryExport())), "node")
	claim := senderClaimPattern(t, node).String()

	var unsafe []*regexp.Regexp
	for _, s := range testutil.Field(t, node, "processors", "transform/sender", "trace_statements").([]any) {
		if match := deleteByPattern.FindStringSubmatch(s.(string)); match != nil && match[1] == "span" && match[2] != claim {
			unsafe = append(unsafe, regexp.MustCompile(match[2]))
		}
	}

	require.Len(t, unsafe, 1, "the one statement deleting a span's unsafe request attributes")
	for _, key := range []string{"http.request.body", "http.request.header.authorization", "http.request.header.cookie", "url.query",
		"http.request.header.proxy-authorization", "http.response.header.set-cookie"} {
		assert.True(t, unsafe[0].MatchString(key), "a span keeps %q, which carries a credential or personal data", key)
	}
	for _, key := range []string{"http.request.method", "http.request.body.size", "http.response.status_code", "url.path", "url.scheme",
		"http.request.header.content-type", "server.address"} {
		assert.False(t, unsafe[0].MatchString(key), "a span loses %q, which a trace needs to show the failed request", key)
	}
}

func TestTelemetryCollector_TheOTLPReceiverListensOnTheNodeCopysPodAddressAloneAndNoExporterSkipsItsTLSCheck(t *testing.T) {
	docs := telemetryDocs(t, withTraces(testutil.TelemetryExport()))

	node := collectorConfig(t, docs, "node")
	pod := podOf(t, docs, "node")

	assert.Equal(t, map[string]any{"http": map[string]any{"endpoint": "${env:K8S_POD_IP}:4318"}}, testutil.Field(t, node, "receivers", "otlp", "protocols"),
		"one protocol, on the pod's own address")
	assert.Nil(t, pod["hostNetwork"], "the node copy listens in its pod's network, never on the node's")
	for _, container := range pod["containers"].([]any) {
		assert.NotContains(t, fmt.Sprint(container), "hostPort", "a container port bound on the node")
	}
	for _, doc := range docs {
		assert.NotContains(t, []string{"Ingress", "Gateway", "HTTPRoute", "GRPCRoute"}, doc["kind"], "an object that routes outside traffic in")
		if doc["kind"] != "Service" {
			continue
		}
		spec := testutil.Field(t, doc, "spec").(map[string]any)
		assert.Contains(t, []any{nil, "ClusterIP"}, spec["type"], "the Service %v reaches only the pod network", doc["metadata"])
		for _, outside := range []string{"externalIPs", "loadBalancerIP", "externalName"} {
			assert.NotContains(t, spec, outside, "the Service %v", doc["metadata"])
		}
		for _, port := range spec["ports"].([]any) {
			assert.NotContains(t, port, "nodePort", "the Service %v opens a port on every node", doc["metadata"])
		}
	}
	for _, which := range collectorCopies {
		config := collectorConfig(t, docs, which)
		for name, exporter := range testutil.Field(t, config, "exporters").(map[string]any) {
			for key, endpoint := range exporter.(map[string]any) {
				if strings.HasSuffix(key, "endpoint") {
					assert.True(t, strings.HasPrefix(endpoint.(string), "https://"), "the %s copy's %s sends to %v", which, name, endpoint)
				}
			}
			assert.NotContains(t, exporter, "tls", "the %s copy's %s keeps the system's TLS check", which, name)
		}
		assert.NotContains(t, fmt.Sprint(config), "insecure", "the %s copy turns a TLS check off", which)
	}
}
