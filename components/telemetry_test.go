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
	kind := map[string]string{"node": "DaemonSet", "cluster": "Deployment", "host": "DaemonSet"}[which]
	return testutil.Field(t, testutil.Named(t, docs, kind, "mitstack-telemetry-"+which), "spec", "template").(map[string]any)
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

// The guard's replicas share no stable name, so the cluster copy finds each pod and reads it on its own.
func TestTelemetryCollector_OnAClusterThatRunsTheGuardTheClusterCopyScrapesEachReplicaOnItsMetricsPortAndNamesIt(t *testing.T) {
	docs := collectorDocs(t, components.HostingServed(), testutil.TelemetryExport())

	guard := testutil.ScrapeJobs(t, docs)["egress-guard"]

	assert.Equal(t, []any{map[string]any{"role": "pod", "namespaces": map[string]any{"names": []any{components.EgressGuardNamespace}},
		"selectors": []any{map[string]any{"role": "pod", "label": "app.kubernetes.io/name=" + components.EgressGuardName}}}},
		testutil.Field(t, guard, "kubernetes_sd_configs"))
	assert.Equal(t, []any{
		map[string]any{"source_labels": []any{"__meta_kubernetes_pod_container_port_name"}, "regex": "metrics", "action": "keep"},
		map[string]any{"source_labels": []any{"__meta_kubernetes_pod_name"}, "target_label": "k8s_pod_name"},
	}, testutil.Field(t, guard, "relabel_configs"), "the metrics port alone, each sample naming its replica")
	assert.NotContains(t, guard, "metric_relabel_configs", "the guard serves its refusal counter alone")
	assert.NotContains(t, testutil.ScrapeJobs(t, telemetryDocs(t, testutil.TelemetryExport())), "egress-guard", "a cluster that runs no guard scrapes none")
}

func TestTelemetryCollector_ANewClusterBoundToACockpitReadsItsKubeletsAndItsStateOnceAMinute(t *testing.T) {
	docs := telemetryDocs(t, testutil.TelemetryExport())

	node, cluster := collectorConfig(t, docs, "node"), collectorConfig(t, docs, "cluster")

	assert.Equal(t, "60s", testutil.Field(t, node, "receivers", "kubelet_stats", "collection_interval"), "the node copy's kubelet read, whose default is 10s")
	assert.Equal(t, "60s", testutil.Field(t, cluster, "receivers", "k8s_cluster", "collection_interval"), "the cluster copy's state read, whose default is 10s")
}

// keptOTLPNames is the OTLP name each receiver of opentelemetry-collector-contrib 0.163 emits for each kept name.
var keptOTLPNames = map[string]string{
	"argocd_app_info":                       "argocd_app_info",
	"egress_guard_refused_tunnels_total":    "egress_guard_refused_tunnels_total",
	"k8s_container_restarts":                "k8s.container.restarts",
	"k8s_deployment_available":              "k8s.deployment.available",
	"k8s_deployment_desired":                "k8s.deployment.desired",
	"k8s_node_condition_ready":              "k8s.node.condition_ready",
	"k8s_node_cpu_usage":                    "k8s.node.cpu.usage",
	"k8s_node_filesystem_available":         "k8s.node.filesystem.available",
	"k8s_node_filesystem_capacity":          "k8s.node.filesystem.capacity",
	"k8s_node_filesystem_usage":             "k8s.node.filesystem.usage",
	"k8s_node_memory_working_set":           "k8s.node.memory.working_set",
	"k8s_pod_cpu_usage":                     "k8s.pod.cpu.usage",
	"k8s_pod_memory_working_set":            "k8s.pod.memory.working_set",
	"k8s_pod_phase":                         "k8s.pod.phase",
	"k8s_statefulset_desired_pods":          "k8s.statefulset.desired_pods",
	"k8s_statefulset_ready_pods":            "k8s.statefulset.ready_pods",
	"k8s_volume_available":                  "k8s.volume.available",
	"k8s_volume_capacity":                   "k8s.volume.capacity",
	"up":                                    "up",
	"vault_core_unsealed":                   "vault_core_unsealed",
	"container_memory_working_set":          "container.memory.working_set",
	"k8s_container_memory_limit":            "k8s.container.memory_limit",
	"k8s_container_ready":                   "k8s.container.ready",
	"k8s_daemonset_desired_scheduled_nodes": "k8s.daemonset.desired_scheduled_nodes",
	"k8s_daemonset_ready_nodes":             "k8s.daemonset.ready_nodes",
	"k8s_job_failed_pods":                   "k8s.job.failed_pods",
	"k8s_node_memory_available":             "k8s.node.memory.available",
}

// unreadOTLPNames are names those receivers emit by default that no dashboard or rule reads, and near misses of kept ones.
var unreadOTLPNames = []string{"k8s.node.memory.rss", "k8s.node.network.io", "k8s.node.cpu.time", "container.cpu.time", "k8s.pod.volume.usage",
	"k8s.pod.network.io", "k8s.replicaset.desired", "k8s.container.cpu_request", "k8s.volume.inodes", "scrape_duration_seconds",
	"scrape_samples_scraped", "scrape_samples_post_metric_relabeling", "scrape_series_added", "k8s.node.condition_ready_total", "xup", "up.time"}

func TestTelemetryCollector_ANewClusterBoundToACockpitSendsItsOwnMetricsUnderAKeptNameAloneFromEachCopy(t *testing.T) {
	require.ElementsMatch(t, components.TelemetryKeptMetrics, slices.Collect(maps.Keys(keptOTLPNames)), "a kept name whose OTLP spelling this test checks")
	docs := collectorDocs(t, components.HostingServed(), testutil.TelemetryExport())

	for _, which := range collectorCopies {
		kept := keptMetricsFilter(t, collectorConfig(t, docs, which))

		for stored, emitted := range keptOTLPNames {
			assert.True(t, kept.MatchString(emitted), "the %s copy drops %q, which the backend stores as the kept %q", which, emitted, stored)
			assert.True(t, kept.MatchString(stored), "the %s copy drops %q", which, stored)
		}
		for _, emitted := range unreadOTLPNames {
			assert.False(t, kept.MatchString(emitted), "the %s copy sends %q, which no dashboard or rule reads", which, emitted)
		}
	}
}

func TestTelemetryCollector_AMetricAnAppPushesReachesTheCockpitThroughNoNameFilter(t *testing.T) {
	node := collectorConfig(t, telemetryDocs(t, withTraces(testutil.TelemetryExport())), "node")

	pushed := testutil.Field(t, node, "service", "pipelines", "metrics/otlp", "processors")

	assert.Equal(t, []any{"memory_limiter", "transform/sender", "k8s_attributes/otlp", "filter/unattributed", "redaction", "resource/subscription",
		"transform/datapoints", "batch"}, pushed, "an app's own metrics lose their claims and an unattributed sender, and no name")
	assert.NotContains(t, fmt.Sprint(testutil.Field(t, node, "processors", "filter/unattributed")), "metric.name", "the pushed pipeline's one filter drops by sender alone")
}

var keepByName = regexp.MustCompile(`^not IsMatch\(metric\.name, "([^"]+)"\)$`)

// keptMetricsFilter is the one pattern a name must match to leave the copy's metrics pipeline, compiled with Go's regexp
// as the Collector's OTTL compiles it.
func keptMetricsFilter(t *testing.T, config map[string]any) *regexp.Regexp {
	t.Helper()
	var patterns []string
	for _, name := range testutil.Field(t, config, "service", "pipelines", "metrics", "processors").([]any) {
		processor, _ := testutil.Field(t, config, "processors", name.(string)).(map[string]any)
		conditions, _ := processor["metric_conditions"].([]any)
		for _, condition := range conditions {
			if match := keepByName.FindStringSubmatch(fmt.Sprint(condition)); match != nil {
				patterns = append(patterns, match[1])
			}
		}
	}
	require.Len(t, patterns, 1, "the metrics pipeline drops each metric whose name matches no kept name, in one condition")
	return regexp.MustCompile(patterns[0])
}

func keepOnly(metric string) []any {
	return []any{map[string]any{"source_labels": []any{"__name__"}, "regex": metric, "action": "keep"}}
}

func TestTelemetryCollector_EachCopysPodChangesWithItsConfigurationAndOnlyThenSinceTheCollectorReadsItAtStart(t *testing.T) {
	export := testutil.TelemetryExport()
	moved := export
	moved.MetricsEndpoint = "https://4a5b6c7d.metrics.cockpit.fr-par.scw.cloud/otlp/v1/metrics"

	once, again, changed := telemetryDocs(t, export), telemetryDocs(t, export), telemetryDocs(t, moved)

	for _, which := range append(collectorCopies, "host") {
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
		{"a traces endpoint over plain http", func(e *components.TelemetryExport) { e.TracesEndpoint = "http://traces.cockpit" }, "http://traces.cockpit"},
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

func TestTelemetryCollector_TheOTLPEndpointTheBlockOutputsNamesTheServiceThatSendsAPushToTheNodeCopyOnThePodsOwnNode(t *testing.T) {
	docs := telemetryDocs(t, testutil.TelemetryExport())

	service := testutil.Named(t, docs, "Service", "mitstack-telemetry-otlp")

	assert.Equal(t, fmt.Sprintf("http://mitstack-telemetry-otlp.%s.svc.cluster.local:%v", testutil.Field(t, service, "metadata", "namespace"),
		testutil.Field(t, service, "spec", "ports", "0", "port")), components.TelemetryOTLPEndpoint, "the base URL a sender appends /v1/metrics and /v1/logs to")
	assert.Equal(t, testutil.Field(t, podTemplate(t, docs, "node"), "metadata", "labels"), testutil.Field(t, service, "spec", "selector"))
	assert.Equal(t, "Local", testutil.Field(t, service, "spec", "internalTrafficPolicy"), "a pod's push reaches the node copy on its own node, which tags it")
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

	node := collectorConfig(t, docs, "node")
	assert.Equal(t, map[string]any{"receivers": []any{"otlp"}, "exporters": []any{"otlp_http/traces"},
		"processors": testutil.Field(t, node, "service", "pipelines", "logs/otlp", "processors")},
		testutil.Field(t, node, "service", "pipelines", "traces"), "pushed spans lose their claims, are tagged or dropped, then masked, as pushed logs are")
	assert.Equal(t, map[string]any{"traces_endpoint": export.TracesEndpoint, "auth": map[string]any{"authenticator": "bearertokenauth"}},
		testutil.Field(t, node, "exporters", "otlp_http/traces"), "the traces exporter sends the push token the other exporters send")
	assert.Equal(t, []any{`resource.attributes["k8s.pod.name"] == nil`}, testutil.Field(t, node, "processors", "filter/unattributed", "trace_conditions"),
		"a span no pod on the node pushed is dropped, as a log record is")
	assert.NotContains(t, fmt.Sprint(collectorConfig(t, docs, "cluster")), "traces", "the cluster copy receives no push, so it has no span to send")
}

func TestTelemetryCollector_WithoutATracesEndpointRendersTheGoldenCollectorWithNoTracesPipeline(t *testing.T) {
	manifests, err := components.Default().TelemetryCollector(testutil.TelemetryExport(), telemetrySubscription)
	require.NoError(t, err)
	require.Len(t, manifests, 1)

	testutil.Golden(t, "testdata/golden/telemetry-collector.yaml", manifests[0].Bytes)
}

func TestTelemetryCollector_TheOTLPReceiverListensOnTheNodeCopysPodAddressAloneAndNoExporterSkipsItsTLSCheck(t *testing.T) {
	docs := telemetryDocs(t, withTraces(testutil.TelemetryExport()))

	pod := podOf(t, docs, "node")

	assert.NotRegexp(t, "hostNetwork|hostPort", fmt.Sprint(pod), "the node copy listens in its pod's network, never on the node's")
	for _, doc := range docs {
		assert.NotContains(t, []string{"Ingress", "Gateway", "HTTPRoute", "GRPCRoute"}, doc["kind"], "an object that routes outside traffic in")
		if doc["kind"] == "Service" {
			assert.NotRegexp(t, `\b(type|externalIPs|loadBalancerIP|externalName|nodePort):`, fmt.Sprint(doc["spec"]), "the Service %v reaches past the pod network", doc["metadata"])
		}
	}
	for _, which := range append(collectorCopies, "host") {
		for name, exporter := range testutil.Field(t, collectorConfig(t, docs, which), "exporters").(map[string]any) {
			assert.Regexp(t, `^map\[auth:map\[authenticator:bearertokenauth\] [a-z]+_endpoint:https://[^ \]]+\]$`, fmt.Sprint(exporter),
				"the %s copy's %s sends over https under the push token, with no TLS setting of its own", which, name)
		}
	}
}
