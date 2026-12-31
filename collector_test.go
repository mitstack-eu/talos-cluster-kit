//go:build apiserver && collector

// The pinned Collector, run on its rendered configuration, masks and tags a container's log line, a Talos line and what
// a pod pushes, sends it under the push token and reports each target it cannot scrape, and an OpenBao member answers
// its scrape.
package talosclusterkit

import (
	"bytes"
	"compress/gzip"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.yaml.in/yaml/v4"
	"google.golang.org/protobuf/proto"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	collectorSubscription = "sub_0123456789ab"
	shopPodLogs           = "app-shop_shop-web-7d9f4b6c8-x2kqp_8f2b1c4e-0d6a-4f7e-9b3c-2a1d5e6f7a8b/web"
	backendCADir          = "/etc/mitstack-collector-check"
	appShopNamespace      = "{apiVersion: v1, kind: Namespace, metadata: {name: app-shop, labels: {mitstack.dev/app: shop}}}"
	appOtherNamespace     = "{apiVersion: v1, kind: Namespace, metadata: {name: app-other, labels: {mitstack.dev/app: other}}}"
	// shopNode is the node each copy a check runs serves.
	shopNode = "shop-node-fsn1"
	// shopPod is bound to the node the node copy serves, where no kubelet runs, so the check patches its address in.
	shopPod = `{apiVersion: v1, kind: Pod, metadata: {name: shop-web, namespace: app-shop}, spec: {nodeName: shop-node-fsn1,
  automountServiceAccountToken: false, containers: [{name: web, image: registry.example/shop:1}]}}`
	pushedMetric = "shop.orders.paid"
	pushedEmail  = "jane.doe@example.com"
)

// scraped is one gauge sample of a scrape the backend received, with its job and data point attributes.
type scraped struct {
	name, job  string
	attributes map[string]string
	value      float64
}

type shipped struct {
	at               time.Time
	body             string
	severity         logspb.SeverityNumber
	severityText     string
	attributes       map[string]string
	scope            map[string]string
	recordAttributes map[string]string
	header           http.Header
	pushToken        string
}

// pushedPoint is one data point of pushedMetric the backend received, with its resource, its scope's and its own attributes.
type pushedPoint struct {
	resource, scope, attributes map[string]string
}

// shippedSpan is one span the backend received, with its resource's, its scope's, its own and each event's attributes,
// each attribute's value as the backend would print it.
type shippedSpan struct {
	name                        string
	resource, scope, attributes map[string]string
	events                      []map[string]string
	header                      http.Header
}

// otherApp is what a sender writes to pass its records off as another app's, on the resource and on each record.
var otherApp = map[string]string{"mitstack.app": "other", "mitstack_app": "other", "mitstack-app": "other", "k8s.namespace.name": "app-other",
	"k8s.pod.name": "other-web"}

func TestCollector_TagsAMetricAndALogRecordAPodPushesWithItsOwnNamespacesAppWhateverAppTheyClaimAndMasksThem(t *testing.T) {
	rig := startPushRig(t, true)
	marker := rand.Text()

	push(t, rig.receiver+"/v1/logs", pushedLogRecord(marker))
	push(t, rig.receiver+"/v1/metrics", pushedDataPoint())
	record, point := awaitRecord(t, rig.backend, rig.collector, marker), awaitPoint(t, rig.backend, rig.collector)

	for _, got := range []map[string]string{record.attributes, point.resource} {
		assert.Equal(t, "shop", got["mitstack.app"], "the app of the namespace the pushing pod runs in")
		assert.Equal(t, "app-shop", got["k8s.namespace.name"])
		assert.Equal(t, "shop-web", got["k8s.pod.name"])
		assert.Equal(t, collectorSubscription, got["mitstack.subscription.id"])
	}
	for _, got := range []map[string]string{record.attributes, record.recordAttributes, point.resource, point.attributes} {
		for _, claimed := range []string{"mitstack_app", "mitstack-app"} {
			assert.NotContains(t, got, claimed, "an app claimed under a name a backend stores as the label mitstack.app becomes")
		}
	}
	assert.NotContains(t, record.recordAttributes, "mitstack.app", "the log record keeps no app it claimed")
	assert.NotContains(t, record.recordAttributes, "k8s.namespace.name")
	assert.NotContains(t, record.body, pushedEmail, "a pushed record is masked like a container's log line")
	assert.Equal(t, "shop", point.attributes["mitstack.app"], "the data point carries the app its resource was tagged with")
	assert.Equal(t, "app-shop", point.attributes["k8s.namespace.name"])
	assert.Equal(t, "paid", point.attributes["outcome"], "an attribute the sender owns")
	for _, got := range []map[string]string{record.scope, point.scope} {
		assert.Equal(t, map[string]string{"library.owner": "shop-web"}, got, "the scope keeps what the sender owns and none of the identity it claimed")
	}
	t.Logf("the Collector's debug output:\n%s", rig.collector.log())
}

func TestCollector_DropsWhatAnAddressNoPodOnTheNodeHoldsPushesSoNoRecordLeavesWithoutAnApp(t *testing.T) {
	rig := startPushRig(t, false)
	marker := rand.Text()

	push(t, rig.receiver+"/v1/logs", pushedLogRecord(rand.Text()))
	push(t, rig.receiver+"/v1/metrics", pushedDataPoint())
	push(t, rig.receiver+"/v1/traces", pushedSpan(rand.Text()))
	rig.pushFromTheNode(t, "/v1/logs", pushedLogRecord(marker))
	rig.pushFromTheNode(t, "/v1/metrics", pushedDataPoint())
	rig.pushFromTheNode(t, "/v1/traces", pushedSpan(marker))
	records := receivedUntil(t, rig.backend.records, rig.collector, func(got shipped) bool { return strings.Contains(got.body, marker) })
	points := receivedUntil(t, rig.backend.points, rig.collector, func(got pushedPoint) bool { return got.resource["mitstack.app"] == "shop" })
	spans := receivedUntil(t, rig.backend.spans, rig.collector, func(got shippedSpan) bool { return got.name == spanName(marker) })

	for _, got := range records {
		assert.Equal(t, "shop", got.attributes["mitstack.app"], "every log record the backend received, of %q", got.body)
	}
	for _, got := range points {
		assert.Equal(t, "shop", got.resource["mitstack.app"], "every point the backend received")
	}
	for _, got := range spans {
		assert.Equal(t, "shop", got.resource["mitstack.app"], "every span the backend received, of %q", got.name)
	}
}

func TestCollector_TagsASpanAPodPushesWithItsOwnNamespacesAppWhateverAppItClaimsAndSendsItUnderThePushToken(t *testing.T) {
	rig := startPushRig(t, true)
	marker := rand.Text()

	push(t, rig.receiver+"/v1/traces", pushedSpan(marker))
	span := awaitSpan(t, rig, marker)

	assert.Equal(t, "shop", span.resource["mitstack.app"], "the app of the namespace the pushing pod runs in")
	assert.Equal(t, "app-shop", span.resource["k8s.namespace.name"])
	assert.Equal(t, "shop-web", span.resource["k8s.pod.name"])
	assert.Equal(t, collectorSubscription, span.resource["mitstack.subscription.id"])
	assert.Equal(t, "shop-web", span.resource["service.name"], "an attribute the sender owns")
	assert.Equal(t, map[string]string{"library.owner": "shop-web"}, span.scope, "the scope keeps what the sender owns and none of the identity it claimed")
	for _, got := range append([]map[string]string{span.resource, span.attributes}, span.events...) {
		for _, claimed := range []string{"mitstack_app", "mitstack-app"} {
			assert.NotContains(t, got, claimed, "an app claimed under a name a backend stores as the label mitstack.app becomes")
		}
	}
	for _, got := range append([]map[string]string{span.attributes}, span.events...) {
		assert.NotContains(t, got, "mitstack.app", "a span or its event keeps an app it claimed")
		assert.NotContains(t, got, "k8s.namespace.name")
	}
	assert.Equal(t, rig.pushToken, span.header.Get(testutil.TelemetryExport().TokenHeader), "the push token, bare, under the resource's header")
	assert.Empty(t, span.header.Get("Authorization"))
	t.Logf("the Collector's debug output:\n%s", rig.collector.log())
}

func TestCollector_MasksAFixtureTokenPasswordAndEmailInASpanAndItsEventAndDropsItsRequestBodyQueryAndCredentialHeaders(t *testing.T) {
	rig := startPushRig(t, true)
	marker := rand.Text()
	token, password := "ghp_"+rand.Text(), rand.Text()
	span := pushedSpan(marker)
	unsafe := span.ResourceSpans[0].ScopeSpans[0].Spans[0]
	unsafe.Attributes = append(unsafe.Attributes, stringAttribute("enduser.note", "paid by "+pushedEmail),
		stringAttribute("db.statement", "UPDATE users SET password="+password),
		stringAttribute("rpc.message", "Bearer "+token),
		stringAttribute("shop.api_key", password), stringAttribute("shop.passwd", password), stringAttribute("shop.privateKey", password),
		stringAttribute("http.request.body", `{"card":"4111111111111111"}`),
		stringAttribute("url.query", "session="+marker),
		stringAttribute("http.request.header.authorization", "Bearer "+token),
		stringAttribute("http.request.header.cookie", "session="+marker),
		stringAttribute("http.request.method", "POST"))
	unsafe.Events = append(unsafe.Events, &tracepb.Span_Event{TimeUnixNano: unsafe.StartTimeUnixNano, Name: "login failed", Attributes: []*commonpb.KeyValue{
		stringAttribute("detail", "user "+pushedEmail+" sent password="+password+" with Bearer "+token)}})

	push(t, rig.receiver+"/v1/traces", span)
	got := awaitSpan(t, rig, marker)

	for _, attributes := range append([]map[string]string{got.attributes}, got.events...) {
		for _, secret := range []string{token, password, pushedEmail} {
			assert.NotContains(t, fmt.Sprint(attributes), secret, "the exporter sent a value the redaction masks")
		}
	}
	assert.Contains(t, got.events[len(got.events)-1]["detail"], "****", "the mask in the event")
	for _, key := range []string{"http.request.body", "http.request.header.authorization", "http.request.header.cookie", "url.query"} {
		assert.NotContains(t, got.attributes, key, "a span keeps an attribute that carries a credential or personal data")
	}
	assert.Equal(t, "POST", got.attributes["http.request.method"], "the rest of the span")
	t.Logf("the Collector's debug output:\n%s", rig.collector.log())
}

// claimingScope is an instrumentation scope that claims another app's identity beside an attribute of its own.
func claimingScope() *commonpb.InstrumentationScope {
	return &commonpb.InstrumentationScope{Name: "shop/checkout", Attributes: claims(map[string]string{"library.owner": "shop-web"})}
}

func awaitSpan(t *testing.T, rig pushRig, marker string) shippedSpan {
	t.Helper()
	spans := receivedUntil(t, rig.backend.spans, rig.collector, func(got shippedSpan) bool { return got.name == spanName(marker) })
	return spans[len(spans)-1]
}

type pushRig struct {
	server    *apiServer
	backend   otlpBackend
	collector *followedContainer
	receiver  string
	pushToken string
}

// startPushRig starts a node copy exporting traces and its backend, with shop-web at this host's address when
// shopIsTheHost, and otherwise at the node copy's own address, which only a push from inside its network comes from.
// The node copy also prints each pushed record it exports through the Collector's debug exporter.
func startPushRig(t *testing.T, shopIsTheHost bool) pushRig {
	t.Helper()
	server := startAPIServer(t)
	rig := pushRig{server: server, pushToken: rand.Text()}
	host, node := networkAddress(t, server.etcd, "Gateway"), networkAddress(t, server.etcd, "IPAddress")
	rig.backend = startOTLPBackend(t, host)
	export := testutil.TelemetryExport()
	export.MetricsEndpoint, export.LogsEndpoint = rig.backend.url+"/otlp/v1/metrics", rig.backend.url+"/otlp/v1/logs"
	export.TracesEndpoint = rig.backend.url + "/otlp/v1/traces"
	rendered := renderedCollector(t, components.Default(), export)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	server.admin(t, []byte(appShopNamespace+"\n---\n"+appOtherNamespace), "apply", "-f", "-")
	server.admin(t, nil, "create", "serviceaccount", "default", "-n", "app-shop")
	server.admin(t, []byte(shopPod), "apply", "-f", "-")
	shop := node
	if shopIsTheHost {
		shop = host
	}
	server.admin(t, nil, "patch", "pod", "shop-web", "-n", "app-shop", "--subresource=status", "--type=merge",
		"-p", `{"status":{"phase":"Running","podIP":"`+shop.String()+`","podIPs":[{"ip":"`+shop.String()+`"}]}}`)
	docs := withDebugExporter(t, testutil.Documents(t, rendered))
	rig.collector = startCollector(t, server, docs, "node", map[string]string{"logs": sharedDir(t)}, rig.backend.caDir, rig.pushToken)
	rig.collector.await(t, time.Minute, "Everything is ready")
	rig.receiver = "http://" + node.String() + ":4318"
	return rig
}

// withDebugExporter has every pipeline of the node copy that receives a push also print what it exports, in detail.
func withDebugExporter(t *testing.T, docs []map[string]any) []map[string]any {
	t.Helper()
	configMap := testutil.Named(t, docs, "ConfigMap", "mitstack-telemetry-node")
	var config map[string]any
	require.NoError(t, yaml.Unmarshal([]byte(collectorConfig(t, docs, "node")), &config))
	testutil.Field(t, config, "exporters").(map[string]any)["debug"] = map[string]any{"verbosity": "detailed"}
	for _, pipeline := range testutil.Field(t, config, "service", "pipelines").(map[string]any) {
		pipeline := pipeline.(map[string]any)
		if slices.Contains(pipeline["receivers"].([]any), any("otlp")) {
			pipeline["exporters"] = append(pipeline["exporters"].([]any), "debug")
		}
	}
	text, err := yaml.Marshal(config)
	require.NoError(t, err)
	configMap["data"].(map[string]any)["config.yaml"] = string(text)
	return docs
}

// pushFromTheNode pushes message to the receiver from a container sharing the node copy's network, so from its address.
func (r pushRig) pushFromTheNode(t *testing.T, path string, message proto.Message) {
	t.Helper()
	body, err := proto.Marshal(message)
	require.NoError(t, err)
	cmd := exec.Command("docker", "run", "-i", "--rm", "--network", "container:"+r.server.etcd, r.server.toolsImage,
		"curl", "-fsS", "-H", "Content-Type: application/x-protobuf", "--data-binary", "@-", r.receiver+path)
	cmd.Stdin = bytes.NewReader(body)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "the push to %s from the node copy's network: %s", path, out)
}

// receivedUntil returns what from delivers up to and including the first item last accepts.
func receivedUntil[T any](t *testing.T, from <-chan T, collector *followedContainer, last func(T) bool) []T {
	t.Helper()
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	var got []T
	for {
		select {
		case item := <-from:
			if got = append(got, item); last(item) {
				return got
			}
		case <-deadline.C:
			require.FailNow(t, "the backend received no push from shop-web in a minute", "it received %d before; the Collector printed:\n%s", len(got), collector.log())
		}
	}
}

// networkAddress is field of container's network: IPAddress, its own address, which a pod sharing its network listens on,
// or Gateway, the address at which a container on that network reaches this host.
func networkAddress(t *testing.T, container, field string) netip.Addr {
	t.Helper()
	out, err := exec.Command("docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{."+field+"}}{{end}}", container).CombinedOutput()
	require.NoError(t, err, "%s", out)
	address, err := netip.ParseAddr(strings.TrimSpace(string(out)))
	require.NoError(t, err, "the %s of %s's network", field, container)
	return address
}

func claims(extra map[string]string) []*commonpb.KeyValue {
	var attributes []*commonpb.KeyValue
	for _, key := range slices.Sorted(maps.Keys(otherApp)) {
		attributes = append(attributes, stringAttribute(key, otherApp[key]))
	}
	for _, key := range slices.Sorted(maps.Keys(extra)) {
		attributes = append(attributes, stringAttribute(key, extra[key]))
	}
	return attributes
}

func stringAttribute(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}}}
}

func pushedLogRecord(marker string) proto.Message {
	return &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: claims(map[string]string{"service.name": "shop-web"})},
		ScopeLogs: []*logspb.ScopeLogs{{Scope: claimingScope(), LogRecords: []*logspb.LogRecord{{
			TimeUnixNano: uint64(time.Now().UnixNano()),
			Body:         &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "order paid by " + pushedEmail + " line=" + marker}},
			Attributes:   claims(nil),
		}}}},
	}}}
}

func pushedDataPoint() proto.Message {
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource: &resourcepb.Resource{Attributes: claims(map[string]string{"service.name": "shop-web"})},
		ScopeMetrics: []*metricspb.ScopeMetrics{{Scope: claimingScope(), Metrics: []*metricspb.Metric{{
			Name: pushedMetric,
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{
				TimeUnixNano: uint64(time.Now().UnixNano()),
				Value:        &metricspb.NumberDataPoint_AsInt{AsInt: 1},
				Attributes:   claims(map[string]string{"outcome": "paid"}),
			}}}},
		}}}},
	}}}
}

// pushedSpan is a span named for marker whose resource, scope, attributes and one event claim another app.
func pushedSpan(marker string) *coltracepb.ExportTraceServiceRequest {
	start := uint64(time.Now().UnixNano())
	return &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource: &resourcepb.Resource{Attributes: claims(map[string]string{"service.name": "shop-web"})},
		ScopeSpans: []*tracepb.ScopeSpans{{Scope: claimingScope(), Spans: []*tracepb.Span{{
			TraceId: []byte(rand.Text()[:16]), SpanId: []byte(rand.Text()[:8]), Name: spanName(marker), Kind: tracepb.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: start, EndTimeUnixNano: start + uint64(time.Millisecond),
			Attributes: claims(nil),
			Events:     []*tracepb.Span_Event{{TimeUnixNano: start, Name: "order checked", Attributes: claims(nil)}},
		}}}},
	}}}
}

func spanName(marker string) string {
	return "POST /orders " + marker
}

func push(t *testing.T, address string, message proto.Message) {
	t.Helper()
	body, err := proto.Marshal(message)
	require.NoError(t, err)
	response, err := http.Post(address, "application/x-protobuf", bytes.NewReader(body))
	require.NoError(t, err, "the push to %s", address)
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode, "the push to %s answered %s", address, answer)
}

func awaitRecord(t *testing.T, backend otlpBackend, collector *followedContainer, marker string) shipped {
	t.Helper()
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	for {
		select {
		case got := <-backend.records:
			if strings.Contains(got.body, marker) {
				return got
			}
		case <-deadline.C:
			require.FailNow(t, "the backend received no record of the pushed line in a minute", "the Collector printed:\n%s", collector.log())
		}
	}
}

func awaitPoint(t *testing.T, backend otlpBackend, collector *followedContainer) pushedPoint {
	t.Helper()
	select {
	case got := <-backend.points:
		return got
	case <-time.After(time.Minute):
		require.FailNow(t, "the backend received no point of the pushed metric in a minute", "the Collector printed:\n%s", collector.log())
		return pushedPoint{}
	}
}

func TestCollector_MasksAFixtureTokenInAContainerLogLineBeforeTheExporterSendsIt(t *testing.T) {
	token, password, email := "ghp_"+rand.Text(), rand.Text(), "jane.doe@example.com"

	got := shipContainerLogLine(t, "paid order 4711 for "+email+" with "+token+" password="+password)

	for _, secret := range []string{token, password, email} {
		assert.NotContains(t, got.body, secret, "the exporter sent a value the redaction masks")
	}
	assert.Contains(t, got.body, "****", "the mask")
	assert.Contains(t, got.body, "paid order 4711 for", "the rest of the line")
}

func TestCollector_TagsAContainerLogLineWithItsNamespacesAppAndSendsThePushTokenUnderTheHeader(t *testing.T) {
	got := shipContainerLogLine(t, "GET /basket 200")

	assert.Equal(t, "shop", got.attributes["mitstack.app"], "the app its namespace's mitstack.dev/app label names")
	assert.Equal(t, "app-shop", got.attributes["k8s.namespace.name"])
	assert.Equal(t, collectorSubscription, got.attributes["mitstack.subscription.id"])
	assert.Equal(t, got.pushToken, got.header.Get(testutil.TelemetryExport().TokenHeader), "the push token, bare, under the resource's header")
	assert.Empty(t, got.header.Get("Authorization"))
}

func TestCollector_ReadsTheLevelAKlogLineOpensWithAndLeavesEachLineWholeAndEveryOtherLineAsItWasWritten(t *testing.T) {
	lines := []string{
		"E1201 17:12:49.842123       1 status.go:71] \"Unhandled Error\" err=\"apiserver received an error that is not an metav1.Status\"",
		"W1201 17:12:49.842456       1 dispatcher.go:217] Failed calling webhook, failing open validate.kyverno.svc-fail",
		"I1201 17:12:49.842789       1 controller.go:667] quota admission added evaluator for: leases.coordination.k8s.io",
		"F1201 17:12:49.843012       1 server.go:212] the API server could not start",
		"GET /healthz 200 with E1201 17:12:49.843345 later in the line",
	}
	want := []logspb.SeverityNumber{logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, logspb.SeverityNumber_SEVERITY_NUMBER_WARN,
		logspb.SeverityNumber_SEVERITY_NUMBER_INFO, logspb.SeverityNumber_SEVERITY_NUMBER_FATAL, logspb.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED}

	got := shipContainerLogLines(t, kubeAPIServerPodLogs, lines...)

	for i, line := range lines {
		assert.Equal(t, want[i], got[i].severity, "the level of %q", line)
		assert.True(t, strings.HasPrefix(got[i].body, line+" line="), "the line, whole: %q", got[i].body)
		assert.Equal(t, slices.Sorted(maps.Keys(got[len(lines)-1].recordAttributes)), slices.Sorted(maps.Keys(got[i].recordAttributes)),
			"the record attributes of %q, the same as a line no level opens", line)
		assert.Equal(t, "kube-apiserver-shop-node-fsn1", got[i].attributes["k8s.pod.name"], "the pod its log path names")
		assert.Equal(t, "kube-apiserver", got[i].attributes["k8s.container.name"])
	}
}

// eventsRig is two nodes' cluster copies on one API server, of which first read the events before second started.
type eventsRig struct {
	server                   *apiServer
	backend                  otlpBackend
	docs                     []map[string]any
	apiServer, first, second *followedContainer
}

// openedEventsWatch is what the API server's audit line of an opened watch of the events holds.
var openedEventsWatch = []string{`"stage":"ResponseStarted"`, `"requestURI":"/apis/events.k8s.io/v1/events?`, `"code":200`}

func startEventsRig(t *testing.T) eventsRig {
	t.Helper()
	server := startAPIServer(t, auditedWatches...)
	backend := startOTLPBackend(t, networkAddress(t, server.etcd, "Gateway"))
	export := testutil.TelemetryExport()
	export.MetricsEndpoint, export.LogsEndpoint = backend.url+"/otlp/v1/metrics", backend.url+"/otlp/v1/logs"
	rendered := renderedCollector(t, components.Default(), export)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	server.admin(t, []byte(appShopNamespace), "apply", "-f", "-")
	docs := testutil.Documents(t, rendered)
	// The copies share one address here, so neither serves its metrics page and the first moves its health page.
	start := func(args ...string) *followedContainer {
		collector := startCollector(t, server, docs, "cluster", map[string]string{}, backend.caDir, rand.Text(),
			append(args, "--set=service.telemetry.metrics.level=none")...)
		collector.await(t, time.Minute, "Everything is ready")
		return collector
	}
	rig := eventsRig{server: server, backend: backend, docs: docs, apiServer: followLogs(t, server.etcd+"-apiserver"),
		first: start("--set=extensions.health_check.endpoint=127.0.0.1:0")}
	rig.awaitAnEvent(t, rig.first, 1)
	rig.second = start()
	return rig
}

// awaitAnEvent makes an event once the API server opened watches watches of them, since a watch misses what came before
// it, and returns once reader ships that event.
func (r eventsRig) awaitAnEvent(t *testing.T, reader *followedContainer, watches int) {
	t.Helper()
	r.apiServer.awaitLines(t, time.Minute, watches, openedEventsWatch...)
	marker := rand.Text()
	r.server.admin(t, []byte(shopEvent("Normal", marker)), "create", "-f", "-")
	awaitRecord(t, r.backend, reader, marker)
}

func TestCollector_AnotherNodesClusterCopyReadsTheEventsOnceTheCopyThatReadThemIsLost(t *testing.T) {
	rig := startEventsRig(t)

	testutil.Docker(t, "kill", rig.first.name)
	<-rig.first.stopped
	opened := rig.apiServer.printedLines(openedEventsWatch)

	rig.awaitAnEvent(t, rig.second, opened+1)
}

func TestCollector_AClusterCopyThatWaitsWhileAnotherReadsTheEventsAnswersItsStartupProbeWith200(t *testing.T) {
	rig := startEventsRig(t)

	waiting, _ := get(t, http.DefaultClient, startupProbePage(t, rig.server, rig.docs, "cluster"))

	assert.Equal(t, http.StatusOK, waiting, "the second copy's page, while the first holds the Lease")
}

// startupProbePage is the address the startup probe of the which copy asks, for a copy on server's network.
func startupProbePage(t *testing.T, server *apiServer, docs []map[string]any, which string) string {
	t.Helper()
	probe := testutil.Field(t, collectorPod(t, docs, which), "containers", "0", "startupProbe", "httpGet")
	return fmt.Sprintf("http://%s:%d%s", networkAddress(t, server.etcd, "IPAddress"), testutil.Field(t, probe, "port"), testutil.Field(t, probe, "path"))
}

func TestCollector_OfTwoClusterCopiesOneShipsEachEventOnceUnderTheEventsServiceNameAtTheLevelItsTypeNames(t *testing.T) {
	rig := startEventsRig(t)
	collector := rig.first
	markers := map[string]string{"Warning": rand.Text(), "Normal": rand.Text()}

	for kind, marker := range markers {
		rig.server.admin(t, []byte(shopEvent(kind, marker)), "create", "-f", "-")
	}

	got := map[string]shipped{}
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	// A copy sends its batch after 200 milliseconds, so this long shows whether the other one ships the events too.
	quiet := time.NewTimer(10 * time.Second)
	defer quiet.Stop()
	for settled := false; len(got) < len(markers) || !settled; {
		select {
		case <-quiet.C:
			settled = true
		case record := <-rig.backend.records:
			for kind, marker := range markers {
				if strings.Contains(record.body, marker) {
					_, again := got[kind]
					require.False(t, again, "a second record of the %s event: %+v", kind, record)
					got[kind] = record
				}
			}
		case <-deadline.C:
			require.FailNow(t, "the backend received no record of each event in a minute", "it received %+v, and the Collector printed:\n%s", got, collector.log())
		}
	}
	for kind, level := range map[string]struct {
		number logspb.SeverityNumber
		text   string
	}{"Warning": {logspb.SeverityNumber_SEVERITY_NUMBER_WARN, "WARN"}, "Normal": {logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "INFO"}} {
		record := got[kind]
		assert.Equal(t, "kubernetes-events", record.attributes["service.name"], "the service name of the %s event", kind)
		assert.Equal(t, level.number, record.severity, "the level of the %s event", kind)
		assert.Equal(t, level.text, record.severityText, "the level of the %s event, as text", kind)
		assert.Equal(t, collectorSubscription, record.attributes["mitstack.subscription.id"])
		for _, field := range []string{"BackOff", "managedFields", "shop-web"} {
			assert.Contains(t, record.body, field, "the %s event, whole", kind)
		}
	}
}

// kubeAPIServerPodLogs is the log directory of the API server's static pod on the node the node copy serves.
const kubeAPIServerPodLogs = "kube-system_kube-apiserver-shop-node-fsn1_5c1e0b7a2f3d4e6a8b9c0d1e2f3a4b5c/kube-apiserver"

// shopEvent is an Event of type kind about the pod shop-web in app-shop, its note holding marker.
func shopEvent(kind, marker string) string {
	return fmt.Sprintf(`{apiVersion: events.k8s.io/v1, kind: Event, metadata: {name: shop-web.%s, namespace: app-shop},
  eventTime: %q, reportingController: mitstack.dev/collector-check, reportingInstance: check, action: Check,
  reason: BackOff, type: %s, note: "Back-off restarting failed container web %s", regarding: {kind: Pod, namespace: app-shop, name: shop-web}}`,
		strings.ToLower(marker), time.Now().UTC().Format("2006-01-02T15:04:05.000000Z"), kind, marker)
}

func TestCollector_ThePinnedCollectorAcceptsEachCopysRenderedConfiguration(t *testing.T) {
	ca, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{netip.MustParseAddr("10.0.0.4")})
	require.NoError(t, err)
	account := sharedDir(t)
	writeFiles(t, account, map[string][]byte{"ca.crt": ca.Cert, "token": []byte(rand.Text()), "namespace": []byte("kube-system")})
	withTraces := testutil.TelemetryExport()
	withTraces.TracesEndpoint = "https://0f1e2d3c.traces.cockpit.fr-par.scw.cloud/otlp/v1/traces"
	for name, rendered := range map[string][]byte{
		"default":             renderedCollector(t, components.Default(), testutil.TelemetryExport()),
		"default with traces": renderedCollector(t, components.Default(), withTraces),
		"hosting":             renderedCollector(t, components.HostingServed(), testutil.TelemetryExport()),
	} {
		docs := testutil.Documents(t, rendered)
		image := testutil.Pull(t, testutil.Field(t, collectorPod(t, docs, "node"), "containers", "0", "image").(string))
		for _, which := range []string{"node", "cluster"} {
			t.Run(name+"/"+which, func(t *testing.T) {
				dir := sharedDir(t)
				writeFiles(t, dir, map[string][]byte{"config.yaml": []byte(collectorConfig(t, docs, which))})

				out, err := exec.Command("docker", "run", "--rm", "-e", "K8S_NODE_IP=10.0.0.4", "-e", "K8S_NODE_NAME=shop-node-fsn1", "-e", "K8S_POD_IP=10.244.0.7",
					"-v", account+":"+serviceAccountDir+":ro", "-v", dir+":/conf:ro", image, "validate", "--config=/conf/config.yaml").CombinedOutput()

				require.NoError(t, err, "the %s set's %s copy's configuration:\n%s", name, which, out)
			})
		}
	}
}

// A copy that starts while the API server is away can hang for good, and still renew the Lease of the events.
func TestCollector_EachCopyAnswersItsStartupProbeWith200OnceItRunsAndWith503WhenItStartsWithoutAnAPIServer(t *testing.T) {
	for which, standIns := range map[string]map[string]string{"cluster": {}, "node": {"logs": sharedDir(t)}} {
		t.Run(which, func(t *testing.T) {
			server := startAPIServer(t)
			export := testutil.TelemetryExport()
			export.MetricsEndpoint, export.LogsEndpoint = "https://127.0.0.1:9/otlp/v1/metrics", "https://127.0.0.1:9/otlp/v1/logs"
			rendered := renderedCollector(t, components.Default(), export)
			server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
			docs := testutil.Documents(t, rendered)
			page := startupProbePage(t, server, docs, which)

			collector := startCollector(t, server, docs, which, standIns, sharedDir(t), rand.Text())
			collector.await(t, time.Minute, "Everything is ready")
			running, _ := get(t, http.DefaultClient, page)
			testutil.Docker(t, "kill", server.etcd+"-apiserver")
			testutil.Docker(t, "kill", collector.name)
			<-collector.stopped
			testutil.Docker(t, "start", collector.name)
			again := followLogs(t, collector.name)
			again.awaitLines(t, time.Minute, 2, "Extension started.", `"health_check"`)
			require.Never(t, func() bool { return again.printedLines([]string{"Everything is ready"}) > 1 }, 15*time.Second, time.Second, "it runs without an API server")
			starting, _ := get(t, http.DefaultClient, page)

			assert.Equal(t, []int{http.StatusOK, http.StatusServiceUnavailable}, []int{running, starting}, "with the API server, and without it")
		})
	}
}

func TestCollector_AnOpenBaoMemberAnswersTheClusterCopysScrapeWithItsSealStateWithoutATokenAndServesNothingElseThere(t *testing.T) {
	job := testutil.ScrapeJobs(t, testutil.Documents(t, renderedCollector(t, components.HostingServed(), testutil.TelemetryExport())))["openbao"]
	require.NotNil(t, job, "the cluster copy's openbao scrape job")
	_, port, err := net.SplitHostPort(testutil.ScrapedAddress(t, job, "openbao-0"))
	require.NoError(t, err)
	address, client := startOpenBaoMember(t, port)
	query := url.Values{}
	for key, values := range testutil.Field(t, job, "params").(map[string]any) {
		for _, value := range values.([]any) {
			query.Add(key, value.(string))
		}
	}
	scrape := url.URL{Scheme: testutil.Field(t, job, "scheme").(string), Host: address, Path: testutil.Field(t, job, "metrics_path").(string), RawQuery: query.Encode()}
	health := url.URL{Scheme: scrape.Scheme, Host: address, Path: "/v1/sys/health"}

	scraped, metrics := get(t, client, scrape.String())
	other, _ := get(t, client, health.String())

	assert.Equal(t, http.StatusOK, scraped, "the scrape, sent without a token:\n%s", metrics)
	assert.Regexp(t, `(?m)^vault_core_unsealed(\{[^}]*\})? 0$`, metrics, "the seal state of a member not yet initialised, which is sealed")
	assert.Equal(t, http.StatusNotFound, other, "the API, asked on the metrics listener")
}

func TestCollector_TheClusterCopySendsUpAtZeroForEachTargetOfItsOwnNodeItCannotScrapeAndNoErrorOrSeriesForDatabasesWhereNoneRuns(t *testing.T) {
	rig := startClusterRig(t)
	backend, collector := rig.backend, rig.collector
	rig.createNamespace(t, "argocd")
	rig.createNamespace(t, "openbao")
	rig.runPod(t, shopNode, "argocd", "argocd-application-controller-0", map[string]any{"app.kubernetes.io/name": "argocd-application-controller"},
		map[string]any{"name": "controller", "image": "registry.example/argocd:1", "ports": []any{map[string]any{"name": "metrics", "containerPort": 8082}}})
	for member, node := range map[string]string{"openbao-0": shopNode, "openbao-1": "shop-node-nbg1"} {
		rig.runPod(t, node, "openbao", member, map[string]any{"app.kubernetes.io/name": "openbao", "component": "server"},
			map[string]any{"name": "openbao", "image": "registry.example/openbao:1", "ports": []any{map[string]any{"name": "https", "containerPort": 8200}}})
	}

	down, sent := map[string]scraped{}, map[string]int{}
	deadline := time.NewTimer(4 * time.Minute)
	defer deadline.Stop()
	// Each target has its own moment in the minute, so one of another node would have had its turn once these came twice.
	for sent["argocd argocd-application-controller-0"] < 2 || sent["openbao openbao-0"] < 2 {
		select {
		case up := <-backend.ups:
			target := up.job + " " + up.attributes["k8s.pod.name"]
			sent[target]++
			if up.value == 0 {
				down[target] = up
			}
		case <-deadline.C:
			require.FailNow(t, "the backend did not receive up twice for every target", "it received %v, and the Collector printed:\n%s", sent, collector.log())
		}
	}

	assert.ElementsMatch(t, []string{"argocd argocd-application-controller-0", "openbao openbao-0"}, slices.Collect(maps.Keys(sent)),
		"the copy on openbao-1's node reads that one")
	assert.Len(t, down, len(sent), "no stand-in serves the targets, so each reads up at 0 with the pod it names")
	for target, up := range down {
		assert.Equal(t, collectorSubscription, up.attributes["mitstack.subscription.id"], "the up series of %s", target)
	}
	assert.Empty(t, backend.databases, "the series of a cluster that runs no database")
	assert.Regexp(t, `"jobName": "`+databaseJob+`"`, collector.log(), "the Collector runs the database job")
	assert.NotRegexp(t, `\t(warn|error)\t.*`+databaseJob, collector.log(), "a job that finds no database reports nothing")
}

func TestCollector_TheClusterCopySendsTheEgressGuardsRefusalCounterThroughTheKeepListUnderTheNameItsPageGivesIt(t *testing.T) {
	rig := startClusterRig(t)

	rig.startEgressGuard(t)

	deadline := time.NewTimer(3 * time.Minute)
	defer deadline.Stop()
	for {
		select {
		case got := <-rig.backend.counters:
			if got.job != egressGuardJob {
				continue
			}
			assert.Equal(t, "egress_guard_refused_tunnels_total", got.name, "the name the EgressGuardRefusingTunnels rule reads, suffix and all")
			assert.True(t, got.monotonic, "a counter arrives as a monotonic sum")
			assert.Equal(t, "address_refused", got.attributes["reason"])
			assert.Equal(t, 3.0, got.value, "the count the guard's page reports")
			return
		case <-deadline.C:
			require.FailNow(t, "the backend received no counter from the egress-guard job", "the Collector printed:\n%s", rig.collector.log())
		}
	}
}

func TestCollector_TheClusterCopySendsADatabasesQueryFiguresAloneEachAsACounterNamingItsServerDatabaseAndQuery(t *testing.T) {
	rig := startClusterRig(t)
	rig.server.admin(t, []byte(appShopNamespace), "apply", "-f", "-")
	rig.startDatabase(t, "app-shop", "postgres", "postgres-1")

	received := map[string]float64{}
	deadline := time.NewTimer(3 * time.Minute)
	defer deadline.Stop()
	for len(received) < 6 {
		select {
		case got := <-rig.backend.counters:
			if got.job != databaseJob {
				continue
			}
			received[got.name] = got.value
			assert.True(t, got.monotonic, "%s arrives as a monotonic sum", got.name)
			labels := map[string]string{"cnpg_cluster": "postgres", "k8s.pod.name": "postgres-1", "k8s.node.name": shopNode, "k8s.namespace.name": "app-shop",
				"mitstack.app": "shop", "mitstack.subscription.id": collectorSubscription, "datname": "shop"}
			if strings.HasPrefix(got.name, "postgres_query_") {
				labels["queryid"], labels["query"] = "0a1b-2c3d-4e5f-6071", "SELECT id FROM orders WHERE customer = $1"
			}
			assert.Equal(t, labels, got.attributes, "the labels of %s", got.name)
		case <-deadline.C:
			require.FailNow(t, "the backend did not receive the four query figures and the two totals", "it received %v, and the Collector printed:\n%s", received, rig.collector.log())
		}
	}

	assert.Equal(t, map[string]float64{"postgres_query_calls_total": 12, "postgres_query_seconds_total": 3.5, "postgres_query_rows_total": 48,
		"postgres_query_blocks_total": 960, "postgres_database_active_seconds_total": 7, "postgres_database_blocks_total": 1200}, received, "each arrives without the exporter's cnpg_, and the page's other counters stay in the cluster")
}

func TestCollector_TheClusterCopySendsEachDatabasesFourBackupTimesAloneNamingItsServerNamespaceAndPod(t *testing.T) {
	rig := startClusterRig(t)
	rig.server.admin(t, []byte(appShopNamespace+"\n---\n"+appOtherNamespace), "apply", "-f", "-")
	rig.startDatabase(t, "app-shop", "postgres", "postgres-1", "postgres-2", "postgres-3")
	rig.startDatabase(t, "app-other", "orders", "orders-1")

	received := map[string]map[string]float64{}
	deadline := time.NewTimer(3 * time.Minute)
	defer deadline.Stop()
	for len(received["postgres-1"]) < 4 || len(received["postgres-2"]) < 4 || len(received["postgres-3"]) < 4 || len(received["orders-1"]) < 4 {
		select {
		case got := <-rig.backend.databases:
			pod := got.attributes["k8s.pod.name"]
			if received[pod] == nil {
				received[pod] = map[string]float64{}
			}
			received[pod][got.name] = got.value
			server, _, _ := strings.Cut(pod, "-")
			assert.Equal(t, map[string]string{"cnpg_cluster": server, "k8s.pod.name": pod, "k8s.node.name": shopNode, "mitstack.subscription.id": collectorSubscription,
				"k8s.namespace.name": map[string]string{"postgres": "app-shop", "orders": "app-other"}[server],
				"mitstack.app":       map[string]string{"postgres": "shop", "orders": "other"}[server]}, got.attributes, "the labels of %s", got.name)
		case <-deadline.C:
			require.FailNow(t, "the backend did not receive every instance's backup times", "it received %v, and the Collector printed:\n%s", received, rig.collector.log())
		}
	}

	backupTimes := map[string]float64{"cnpg_pg_stat_archiver_last_archived_time": 1.7645472e+09, "cnpg_pg_stat_archiver_last_failed_time": -1,
		"barman_cloud_cloudnative_pg_io_last_available_backup_timestamp": 1.76454e+09, "barman_cloud_cloudnative_pg_io_last_failed_backup_timestamp": 0}
	assert.Equal(t, map[string]map[string]float64{"postgres-1": backupTimes, "postgres-2": backupTimes, "postgres-3": backupTimes, "orders-1": backupTimes},
		received, "the page's other series stay in the cluster")
}

// databaseJob is the cluster copy's scrape job for the CloudNativePG instances.
const databaseJob = "cloudnative-pg"

// databasePage is part of what the metrics handler of a primary that counts its queries answers when its last archive
// and last base backup went well, in the Prometheus text format its handler writes.
const databasePage = `# TYPE cnpg_backends_total gauge
cnpg_backends_total{application_name="shop",datname="shop",state="active",usename="shop"} 4
# TYPE cnpg_collector_up gauge
cnpg_collector_up{cluster="postgres"} 1
# TYPE cnpg_pg_database_size_bytes gauge
cnpg_pg_database_size_bytes{datname="shop"} 7.8e+06
# TYPE cnpg_pg_stat_archiver_archived_count counter
cnpg_pg_stat_archiver_archived_count 12
# TYPE cnpg_pg_stat_archiver_last_archived_time gauge
cnpg_pg_stat_archiver_last_archived_time 1.7645472e+09
# TYPE cnpg_pg_stat_archiver_last_failed_time gauge
cnpg_pg_stat_archiver_last_failed_time -1
# TYPE cnpg_postgres_database_active_seconds_total counter
cnpg_postgres_database_active_seconds_total{datname="shop"} 7
# TYPE cnpg_postgres_database_blocks_total counter
cnpg_postgres_database_blocks_total{datname="shop"} 1200
# TYPE cnpg_postgres_query_blocks_total counter
cnpg_postgres_query_blocks_total{datname="shop",query="SELECT id FROM orders WHERE customer = $1",queryid="0a1b-2c3d-4e5f-6071"} 960
# TYPE cnpg_postgres_query_calls_total counter
cnpg_postgres_query_calls_total{datname="shop",query="SELECT id FROM orders WHERE customer = $1",queryid="0a1b-2c3d-4e5f-6071"} 12
# TYPE cnpg_postgres_query_rows_total counter
cnpg_postgres_query_rows_total{datname="shop",query="SELECT id FROM orders WHERE customer = $1",queryid="0a1b-2c3d-4e5f-6071"} 48
# TYPE cnpg_postgres_query_seconds_total counter
cnpg_postgres_query_seconds_total{datname="shop",query="SELECT id FROM orders WHERE customer = $1",queryid="0a1b-2c3d-4e5f-6071"} 3.5
# TYPE cnpg_postgres_query_wal_bytes_total counter
cnpg_postgres_query_wal_bytes_total{datname="shop",query="SELECT id FROM orders WHERE customer = $1",queryid="0a1b-2c3d-4e5f-6071"} 128
# TYPE barman_cloud_cloudnative_pg_io_first_recoverability_point gauge
barman_cloud_cloudnative_pg_io_first_recoverability_point 1.76e+09
# TYPE barman_cloud_cloudnative_pg_io_last_available_backup_timestamp gauge
barman_cloud_cloudnative_pg_io_last_available_backup_timestamp 1.76454e+09
# TYPE barman_cloud_cloudnative_pg_io_last_failed_backup_timestamp gauge
barman_cloud_cloudnative_pg_io_last_failed_backup_timestamp 0
`

// startDatabase serves databasePage on the metrics port of each instance pod of the CloudNativePG Cluster named server.
func (r clusterRig) startDatabase(t *testing.T, namespace, server string, instances ...string) {
	t.Helper()
	r.server.admin(t, nil, "create", "serviceaccount", "default", "-n", namespace)
	for _, instance := range instances {
		r.runPod(t, shopNode, namespace, instance, map[string]any{"cnpg.io/cluster": server, "cnpg.io/podRole": "instance"}, map[string]any{
			"name": "postgres", "image": "registry.example/postgres:18",
			"ports": []any{map[string]any{"name": "postgresql", "containerPort": 5432}, map[string]any{"name": "metrics", "containerPort": r.servePage(t, 0, databasePage)}}})
	}
}

// egressGuardJob is the cluster copy's scrape job for the egress guard, which names the series it sends.
const egressGuardJob = "egress-guard"

// egressGuardPage is what the guard's metrics handler answers after refusing three tunnels to a denied address, in
// the Prometheus text format its handler writes.
const egressGuardPage = `# HELP egress_guard_refused_tunnels_total Tunnels the egress guard refused, by the reason it refused them.
# TYPE egress_guard_refused_tunnels_total counter
egress_guard_refused_tunnels_total{reason="address_refused"} 3
`

type clusterRig struct {
	server    *apiServer
	backend   otlpBackend
	collector *followedContainer
}

// startClusterRig runs the hosting set's cluster copy as its DaemonSet runs it on shopNode, sending to a stand-in backend.
func startClusterRig(t *testing.T) clusterRig {
	t.Helper()
	server := startAPIServer(t)
	backend := startOTLPBackend(t, networkAddress(t, server.etcd, "Gateway"))
	export := testutil.TelemetryExport()
	export.MetricsEndpoint, export.LogsEndpoint = backend.url+"/otlp/v1/metrics", backend.url+"/otlp/v1/logs"
	rendered := renderedCollector(t, components.HostingServed(), export)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	authority, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{netip.MustParseAddr("127.0.0.1")})
	require.NoError(t, err)
	openBaoCA := sharedDir(t)
	writeFiles(t, openBaoCA, map[string][]byte{"ca.crt": authority.Cert})
	collector := startCollector(t, server, testutil.Documents(t, rendered), "cluster", map[string]string{"openbao-ca": openBaoCA}, backend.caDir, rand.Text())
	return clusterRig{server: server, backend: backend, collector: collector}
}

// startEgressGuard serves egressGuardPage on the metrics port of the hosting set's guard, from a pod of the guard's
// labels and ports whose address is the one the test listens on.
func (r clusterRig) startEgressGuard(t *testing.T) {
	t.Helper()
	guard := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, components.EgressGuardName, components.HostingServed().Served).Bytes),
		"Deployment", components.EgressGuardName)
	template := testutil.Field(t, guard, "spec", "template")
	container := testutil.Field(t, template, "spec", "containers", "0")
	r.servePage(t, metricsPort(t, container), egressGuardPage)
	r.createNamespace(t, components.EgressGuardNamespace)
	r.runPod(t, shopNode, components.EgressGuardNamespace, components.EgressGuardName+"-0", testutil.Field(t, template, "metadata", "labels"), map[string]any{
		"name": testutil.Field(t, container, "name"), "image": testutil.Field(t, container, "image"), "ports": testutil.Field(t, container, "ports")})
}

// servePage serves text as a metrics page on port of the test's own address, or on a free port for 0, and returns the port.
func (r clusterRig) servePage(t *testing.T, port uint16, text string) uint16 {
	t.Helper()
	listener, err := net.Listen("tcp", netip.AddrPortFrom(networkAddress(t, r.server.etcd, "Gateway"), port).String())
	require.NoError(t, err)
	page := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, text)
	}))
	page.Listener = listener
	page.Start()
	t.Cleanup(page.Close)
	return listener.Addr().(*net.TCPAddr).AddrPort().Port()
}

// createNamespace makes the namespace name with the account its pods run as.
func (r clusterRig) createNamespace(t *testing.T, name string) {
	t.Helper()
	r.server.admin(t, nil, "create", "namespace", name)
	r.server.admin(t, nil, "create", "serviceaccount", "default", "-n", name)
}

// runPod records a pod running on node whose address is the one the test listens on.
func (r clusterRig) runPod(t *testing.T, node, namespace, name string, labels any, container map[string]any) {
	t.Helper()
	address := networkAddress(t, r.server.etcd, "Gateway").String()
	r.server.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": name, "namespace": namespace, "labels": labels},
		"spec":     map[string]any{"nodeName": node, "containers": []any{container}}}), "apply", "-f", "-")
	r.server.admin(t, nil, "patch", "pod", name, "-n", namespace, "--subresource=status",
		"--type=merge", "-p", `{"status":{"phase":"Running","podIP":"`+address+`","podIPs":[{"ip":"`+address+`"}]}}`)
}

// metricsPort is the port container names metrics, where the cluster copy's scrape job reaches it.
func metricsPort(t *testing.T, container any) uint16 {
	t.Helper()
	for _, port := range testutil.Field(t, container, "ports").([]any) {
		if testutil.Field(t, port, "name") == "metrics" {
			return uint16(testutil.Field(t, port, "containerPort").(int))
		}
	}
	require.FailNow(t, "the guard's container names no metrics port")
	return 0
}

func TestCollector_RefusesAKubeletServingTheCertificateItSignedItselfWithACertificateErrorAndSendsNoneOfItsMetrics(t *testing.T) {
	for _, tc := range []struct {
		name      string
		addresses []netip.Addr
		refusal   string
	}{
		{"the certificate names the host alone, as the kubelet writes it", nil, "x509: cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs"},
		{"the certificate also names the node's address, so only its authority is unknown", []netip.Addr{netip.MustParseAddr("127.0.0.1")}, "x509: certificate signed by unknown authority"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := startKubeletRig(t, func(*apiServer) kubeletCertificate { return selfSignedKubeletCertificate(t, tc.addresses) })

			rig.collector.awaitLines(t, 3*time.Minute, 2, "kubelet_stats", "call to /stats/summary endpoint failed", "tls: failed to verify certificate: "+tc.refusal)

			select {
			case got := <-rig.backend.kubelet:
				assert.Fail(t, "the backend received a kubelet metric after two refused scrapes", "%s from %v", got.name, got.resource)
			default:
			}
		})
	}
}

func TestCollector_SendsTheNodesKubeletMetricsFromAKubeletServingACertificateTheClustersAuthoritySigned(t *testing.T) {
	rig := startKubeletRig(t, func(server *apiServer) kubeletCertificate {
		serving, err := server.ca.Issue(netip.MustParseAddr("127.0.0.1"), time.Now(), time.Hour)
		require.NoError(t, err)
		return kubeletCertificate{leaf: serving.Cert, key: serving.Key}
	})

	deadline := time.NewTimer(2 * time.Minute)
	defer deadline.Stop()
	for {
		select {
		case got := <-rig.backend.kubelet:
			if got.name != "k8s.node.filesystem.capacity" {
				continue
			}
			assert.Equal(t, "shop-node-fsn1", got.resource["k8s.node.name"], "the node the kubelet's summary names")
			assert.Equal(t, int64(kubeletFilesystemCapacity), got.value, "the capacity the kubelet's summary reports")
			assert.Equal(t, collectorSubscription, got.resource["mitstack.subscription.id"])
			return
		case <-deadline.C:
			require.FailNow(t, "the backend received no k8s.node.filesystem.capacity", "the Collector printed:\n%s", rig.collector.log())
		}
	}
}

func TestCollector_TheNodeCopySendsOfTheKubeletsNodeGaugesOnlyThoseTheKitKeeps(t *testing.T) {
	rig := startKubeletRig(t, func(server *apiServer) kubeletCertificate {
		serving, err := server.ca.Issue(netip.MustParseAddr("127.0.0.1"), time.Now(), time.Hour)
		require.NoError(t, err)
		return kubeletCertificate{leaf: serving.Cert, key: serving.Key}
	})

	// The receiver reads cpu.usage as the rise in cpu time between two reads, so the first read cannot carry it.
	receivedKubeletRead(t, rig)
	rig.serveSummary(t, 1)
	sent := receivedKubeletRead(t, rig)

	assert.ElementsMatch(t, []string{"k8s.node.cpu.usage", "k8s.node.filesystem.available", "k8s.node.filesystem.capacity", "k8s.node.filesystem.usage",
		"k8s.node.memory.available", "k8s.node.memory.working_set"}, slices.Collect(maps.Keys(sent)),
		"of the gauges the summary feeds, rss, usage and the page faults reach no dashboard or rule")
}

// kubeletFilesystemCapacity is the node's filesystem capacity in bytes the stand-in kubelet's summary reports.
const kubeletFilesystemCapacity = 107374182400

// kubeletPods is what the stand-in kubelet answers on /pods: no pod.
const kubeletPods = `{"kind": "PodList", "apiVersion": "v1", "items": []}`

// kubeletCPUNanoSecondsPerRead is how much cpu time the stand-in node spends between two reads a minute apart.
const kubeletCPUNanoSecondsPerRead = 60000000

// kubeletSummary is what the stand-in kubelet answers on /stats/summary at its read'th read, counted from 0: a node and
// no pod, whose cpu time and its sample time move on by a minute's worth with each read.
func kubeletSummary(read int) []byte {
	sampled := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(read) * time.Minute).Format(time.RFC3339)
	return fmt.Appendf(nil, `{"node": {"nodeName": "shop-node-fsn1", "startTime": "2026-12-01T00:00:00Z",
  "cpu": {"time": %q, "usageNanoCores": 1000000, "usageCoreNanoSeconds": %d},
  "memory": {"time": "2026-12-01T00:00:00Z", "availableBytes": 1073741824, "usageBytes": 536870912, "workingSetBytes": 536870912,
    "rssBytes": 268435456, "pageFaults": 0, "majorPageFaults": 0},
  "fs": {"time": "2026-12-01T00:00:00Z", "availableBytes": 53687091200, "capacityBytes": %d, "usedBytes": 53687091200}},
  "pods": []}`, sampled, 5000000000+read*kubeletCPUNanoSecondsPerRead, kubeletFilesystemCapacity)
}

type kubeletRig struct {
	collector  *followedContainer
	backend    otlpBackend
	kubeletDir string
}

// serveSummary has the stand-in kubelet answer its read'th summary from its next read on.
func (r kubeletRig) serveSummary(t *testing.T, read int) {
	t.Helper()
	writeFiles(t, r.kubeletDir, map[string][]byte{"stats/summary": kubeletSummary(read)})
}

// receivedKubeletRead returns the names of the node gauges in the next read of the kubelet the backend receives.
func receivedKubeletRead(t *testing.T, rig kubeletRig) map[string]bool {
	t.Helper()
	sent := map[string]bool{}
	select {
	case got := <-rig.backend.kubelet:
		sent[got.name] = true
	case <-time.After(2 * time.Minute):
		require.FailNow(t, "the backend received no kubelet metric", "it received %v, and the Collector printed:\n%s", slices.Collect(maps.Keys(sent)), rig.collector.log())
	}
	// One read of the kubelet leaves in one batch, which the batch processor flushes within a second.
	drained := time.After(5 * time.Second)
	for draining := true; draining; {
		select {
		case got := <-rig.backend.kubelet:
			sent[got.name] = true
		case <-drained:
			draining = false
		}
	}
	return sent
}

// startKubeletRig runs a stand-in kubelet serving the certificate certificate returns where the node copy reaches the
// node's own kubelet, and the node copy as its DaemonSet runs it.
func startKubeletRig(t *testing.T, certificate func(*apiServer) kubeletCertificate) kubeletRig {
	t.Helper()
	server := startAPIServer(t)
	backend := startOTLPBackend(t, networkAddress(t, server.etcd, "Gateway"))
	export := testutil.TelemetryExport()
	export.MetricsEndpoint, export.LogsEndpoint = backend.url+"/otlp/v1/metrics", backend.url+"/otlp/v1/logs"
	rendered := renderedCollector(t, components.Default(), export)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	kubeletDir := server.startKubelet(t, certificate(server), "10250", map[string][]byte{"stats/summary": kubeletSummary(0), "pods": []byte(kubeletPods)})
	collector := startCollector(t, server, testutil.Documents(t, rendered), "node", map[string]string{"logs": sharedDir(t)}, backend.caDir, rand.Text())
	return kubeletRig{collector: collector, backend: backend, kubeletDir: kubeletDir}
}

// selfSignedKubeletCertificate is the certificate a kubelet signs itself when nothing signs its serving certificate: an
// authority of its own named for the host, and a certificate for the host's name and addresses signed by it.
func selfSignedKubeletCertificate(t *testing.T, addresses []netip.Addr) kubeletCertificate {
	t.Helper()
	now := time.Now()
	authorityKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	authorityTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: fmt.Sprintf("shop-node-fsn1-ca@%d", now.Unix())},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true, IsCA: true}
	authorityDER, err := x509.CreateCertificate(rand.Reader, authorityTemplate, authorityTemplate, &authorityKey.PublicKey, authorityKey)
	require.NoError(t, err)
	authority, err := x509.ParseCertificate(authorityDER)
	require.NoError(t, err)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: fmt.Sprintf("shop-node-fsn1@%d", now.Unix())},
		DNSNames: []string{"shop-node-fsn1"}, IPAddresses: ipAddresses(addresses), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid: true}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, authority, &key.PublicKey, authorityKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return kubeletCertificate{leaf: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		authority: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: authorityDER}), key: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})}
}

func ipAddresses(addresses []netip.Addr) []net.IP {
	var ips []net.IP
	for _, address := range addresses {
		ips = append(ips, address.AsSlice())
	}
	return ips
}

// shipContainerLogLine runs the node copy as its DaemonSet runs it, writes message as a containerd log line of a pod in
// app-shop, and returns the record the stand-in backend received for it.
func shipContainerLogLine(t *testing.T, message string) shipped {
	t.Helper()
	return shipContainerLogLines(t, shopPodLogs, message)[0]
}

// shipContainerLogLines writes each of messages as a containerd log line under the pod log directory podLogsDir, behind
// the node copy as shipContainerLogLine runs it, and returns the record the backend received for each, in their order.
func shipContainerLogLines(t *testing.T, podLogsDir string, messages ...string) []shipped {
	t.Helper()
	logFile := filepath.Join("pods", podLogsDir, "0.log")
	node := startNodeCopy(t, map[string]string{logFile: containerdLine("a line the Collector finds when it starts")})
	node.collector.await(t, time.Minute, "Started watching file", "/var/log/"+logFile)

	markers := make([]string, len(messages))
	var lines strings.Builder
	for i, message := range messages {
		markers[i] = rand.Text()
		lines.WriteString(containerdLine(message + " line=" + markers[i]))
	}
	node.append(t, logFile, lines.String())
	got, _ := node.awaitEach(t, markers)
	return got
}

// nodeCopy is the node copy running as its DaemonSet runs it, over a directory that stands in for the node's /var/log.
type nodeCopy struct {
	backend         otlpBackend
	collector       *followedContainer
	logs, pushToken string
}

// startNodeCopy starts the node copy on a node whose /var/log holds files, each by its path there.
func startNodeCopy(t *testing.T, files map[string]string) nodeCopy {
	t.Helper()
	server := startAPIServer(t)
	node := nodeCopy{backend: startOTLPBackend(t, networkAddress(t, server.etcd, "Gateway")), logs: sharedDir(t), pushToken: rand.Text()}
	export := testutil.TelemetryExport()
	export.MetricsEndpoint, export.LogsEndpoint = node.backend.url+"/otlp/v1/metrics", node.backend.url+"/otlp/v1/logs"
	rendered := renderedCollector(t, components.Default(), export)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	server.admin(t, []byte(appShopNamespace), "apply", "-f", "-")
	for name, text := range files {
		path := filepath.Join(node.logs, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(text), 0o644))
	}
	node.collector = startCollector(t, server, testutil.Documents(t, rendered), "node", map[string]string{"logs": node.logs}, node.backend.caDir, node.pushToken)
	return node
}

func (n nodeCopy) append(t *testing.T, name, text string) {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(n.logs, name), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	require.NoError(t, err)
	_, err = file.WriteString(text)
	require.NoError(t, errors.Join(err, file.Close()))
}

// awaitEach waits until the backend holds one record of each marker, and returns those in the markers' order beside the
// body of every other record it received.
func (n nodeCopy) awaitEach(t *testing.T, markers []string) ([]shipped, []string) {
	t.Helper()
	got, others := make([]shipped, len(markers)), []string(nil)
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	for left := len(markers); left > 0; {
		select {
		case record := <-n.backend.records:
			text := record.body + record.recordAttributes["content"]
			i := slices.IndexFunc(markers, func(marker string) bool { return strings.Contains(text, marker) })
			if i < 0 {
				others = append(others, record.body)
				continue
			}
			require.Nil(t, got[i].attributes, "a second record of the line %q", text)
			record.pushToken = n.pushToken
			got[i] = record
			left--
		case <-deadline.C:
			require.FailNow(t, "the backend received no record of each line in a minute", "it received %+v, and the Collector printed:\n%s", got, n.collector.log())
		}
	}
	return got, others
}

func containerdLine(text string) string {
	return time.Now().UTC().Format(time.RFC3339Nano) + " stdout F " + text + "\n"
}

func renderedCollector(t *testing.T, set components.Set, export components.TelemetryExport) []byte {
	t.Helper()
	manifests, err := set.TelemetryCollector(export, collectorSubscription)
	require.NoError(t, err)
	require.Len(t, manifests, 1)
	return manifests[0].Bytes
}

func collectorWorkload(t *testing.T, docs []map[string]any, which string) map[string]any {
	t.Helper()
	return testutil.Named(t, docs, "DaemonSet", "mitstack-telemetry-"+which)
}

func collectorPod(t *testing.T, docs []map[string]any, which string) map[string]any {
	t.Helper()
	return testutil.Field(t, collectorWorkload(t, docs, which), "spec", "template", "spec").(map[string]any)
}

// talosLines are a line of each format the files Talos keeps under /var/log hold, as the source of the program that writes
// it has it, with the service it comes from, the level and the fields its record carries, and the body that record has
// where that is not the line itself.
var talosLines = []struct {
	format, file, service string
	level                 logspb.SeverityNumber
	line                  func(at time.Time, text string) string
	fields                []string
	body                  func(at time.Time, text string) string
}{
	{"etcd's zap JSON", "etcd.log", "etcd", logspb.SeverityNumber_SEVERITY_NUMBER_WARN, func(at time.Time, text string) string {
		return fmt.Sprintf(`{"level":"warn","ts":"%s","caller":"etcdserver/raft.go:416","msg":"%s"}`, at.Format("2006-01-02T15:04:05.000000Z07:00"), text)
	}, []string{"caller"}, textAlone},
	{"the kubelet's JSON", "kubelet.log", "kubelet", logspb.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED, func(at time.Time, text string) string {
		return fmt.Sprintf(`{"ts":%d.4567,"caller":"kubelet/kubelet.go:2405","msg":" %s","err":"not found\n","v":0}`, at.UnixMilli(), text)
	}, []string{"caller", "v"}, func(_ time.Time, text string) string { return text + ": not found" }},
	{"the kubelet's klog text", "kubelet.log.1", "kubelet", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, func(at time.Time, text string) string {
		return fmt.Sprintf(`E%s %7d server.go:310] "%s" err="not found"`, at.Format("0102 15:04:05.000000"), 1, text)
	}, nil, nil},
	{"Go's log package, as machined uses it", "machined.log", "machined", logspb.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED, func(at time.Time, text string) string {
		return at.Format("2006/01/02 15:04:05.000000") + " [talos] " + text
	}, nil, nil},
	{"machined's zap console", "machined.log.1", "machined", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, func(at time.Time, text string) string {
		return at.Format("2006/01/02 15:04:05.000000 2006-01-02T15:04:05.000Z0700") + " \x1b[34mINFO\x1b[0m " + text
	}, nil, nil},
	{"controller-runtime's zap console with fields", "controller-runtime.log", "controller-runtime", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, func(at time.Time, text string) string {
		return at.Format("2006-01-02T15:04:05.000Z0700") + " INFO " + text + ` {"component": "controller-runtime"}`
	}, []string{"component"}, func(at time.Time, text string) string {
		return at.Format("2006-01-02T15:04:05.000Z0700") + " INFO " + text
	}},
	{"registryd's zap console", "registryd.log", "registryd", logspb.SeverityNumber_SEVERITY_NUMBER_WARN, func(at time.Time, text string) string {
		return at.Format("2006-01-02T15:04:05.000Z0700") + " \x1b[33mWARN\x1b[0m " + text
	}, nil, nil},
	{"containerd's logrus text", "cri.log.1", "cri", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, func(at time.Time, text string) string {
		return fmt.Sprintf(`time="%s" level=error msg="%s"`, at.Format("2006-01-02T15:04:05.000000000Z07:00"), text)
	}, nil, nil},
	{"a kernel message", "kernel.log", "kernel", logspb.SeverityNumber_SEVERITY_NUMBER_WARN, func(at time.Time, text string) string {
		return "kern: warning: [" + at.Format(time.RFC3339Nano) + "]: " + text
	}, nil, nil},
	{"a kernel audit record", "auditd.log", "auditd", logspb.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED, func(at time.Time, text string) string {
		return fmt.Sprintf("type=AVC msg=audit(%d.%03d:45): %s", at.Unix(), at.Nanosecond()/int(time.Millisecond), text)
	}, nil, nil},
	{"syslogd's JSON", "syslogd.log", "syslogd", logspb.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED, func(at time.Time, text string) string {
		return fmt.Sprintf(`{"content":"%s","facility":0,"severity":6,"tag":"iscsid","timestamp":"%s"}`, text, at.Format(time.RFC3339Nano))
	}, []string{"content", "facility", "severity", "tag", "timestamp"}, func(time.Time, string) string { return "" }},
}

func textAlone(_ time.Time, text string) string { return text }

// talosFields are the names of the fields record carries beside its body, less the counts the masking adds.
func talosFields(record shipped) []string {
	names := slices.Sorted(maps.Keys(record.recordAttributes))
	return slices.DeleteFunc(names, func(name string) bool { return strings.HasPrefix(name, "redaction.") })
}

func TestCollector_TheNodeCopyShipsTheLastHoursLinesOfEachTalosServiceAndTheKernelUnderTheirNodeServiceTimeAndLevelMasked(t *testing.T) {
	now, token := time.Now().UTC().Truncate(time.Millisecond), "ghp_"+rand.Text()
	files, markers := map[string]string{"udevd.log": "starting with no time on its line\n"}, make([]string, len(talosLines))
	for i, talos := range talosLines {
		markers[i] = rand.Text()
		files[talos.file] = talos.line(now.Add(-2*time.Hour), "already shipped") + "\n\tbelow the old line\n" +
			talos.line(now, "auth "+token+" line="+markers[i]) + "\n"
	}

	node := startNodeCopy(t, files)

	got, others := node.awaitEach(t, append(markers, "no time on its line"))
	for i, talos := range talosLines {
		t.Run(talos.format, func(t *testing.T) {
			record, body := got[i], talos.line
			if talos.body != nil {
				body = talos.body
			}
			assert.Equal(t, talos.service, record.attributes["service.name"], "the service the line came from")
			assert.Equal(t, "shop-node-fsn1", record.attributes["k8s.node.name"], "the node the line came from")
			assert.Equal(t, collectorSubscription, record.attributes["mitstack.subscription.id"])
			assert.Equal(t, body(now, "auth **** line="+markers[i]), record.body, "the line's message, masked")
			assert.ElementsMatch(t, talos.fields, talosFields(record), "the fields beside the line's message, time and level")
			assert.Equal(t, talos.level, record.severity, "the level the line names")
			assert.Equal(t, now, record.at.UTC(), "the time the line names")
		})
	}
	assert.Equal(t, "udevd", got[len(talosLines)].attributes["service.name"], "a service that writes no time on its lines")
	assert.Empty(t, others, "the records of the lines older than an hour, which an earlier copy shipped")
}

func TestCollector_TheNodeCopyFollowsATalosLogThroughItsRotationLosingAndRepeatingNoLine(t *testing.T) {
	etcd := func(marker string) string { return talosLines[0].line(time.Now().UTC(), marker) + "\n" }
	markers := []string{rand.Text(), rand.Text(), rand.Text(), rand.Text()}
	node := startNodeCopy(t, map[string]string{"etcd.log": etcd(markers[0])})
	node.collector.await(t, time.Minute, "Started watching file", "/var/log/etcd.log")

	// Talos renames a full file and creates the next one, over the one it renamed before.
	node.append(t, "etcd.log", etcd(markers[1]))
	require.NoError(t, os.Rename(filepath.Join(node.logs, "etcd.log"), filepath.Join(node.logs, "etcd.log.1")))
	node.append(t, "etcd.log", etcd(markers[2]))
	node.append(t, "etcd.log", etcd(markers[3]))

	got, others := node.awaitEach(t, markers)
	for _, record := range got {
		assert.Equal(t, "etcd", record.attributes["service.name"], "the service of the line %q", record.body)
	}
	last := rand.Text()
	node.append(t, "etcd.log", etcd(last))
	_, later := node.awaitEach(t, []string{last})
	assert.Empty(t, append(others, later...), "the lines sent a second time")
}

// Talos writes a file out each time its buffer fills, wherever in a line that falls, and every 15 seconds.
func TestCollector_TheNodeCopyShipsALineTalosWritesInTwoPartsAsOneRecordWithItsTokenMasked(t *testing.T) {
	token, markers := "ghp_"+rand.Text(), []string{rand.Text(), rand.Text()}
	line := talosLines[0].line(time.Now().UTC(), "auth "+token+" line="+markers[0]) + "\n"
	half := strings.Index(line, token) + len(token)/2
	node := startNodeCopy(t, map[string]string{"etcd.log": line[:half]})
	node.collector.await(t, time.Minute, "Started watching file", "/var/log/etcd.log")

	written := time.Now()
	node.append(t, "kernel.log", "kern: info: ["+written.UTC().Format(time.RFC3339Nano)+"]: "+markers[1]+"\n")
	_, others := node.awaitEach(t, markers[1:])
	assert.Greater(t, time.Since(written), 15*time.Second, "how long the copy holds a file's last line for one below it")
	assert.Empty(t, others, "the first part of the etcd line sent on its own")

	node.append(t, "etcd.log", line[half:])
	got, others := node.awaitEach(t, markers[:1])
	assert.Equal(t, "auth **** line="+markers[0], got[0].body, "the etcd line's whole message, masked")
	assert.Empty(t, others, "the parts of the etcd line sent as records of their own")
}

func TestCollector_TheNodeCopyShipsEachLineBelowATalosLineWithATimeAtThatTimeAndMasksAKeyPrintedThere(t *testing.T) {
	keyLine := func() string { return (rand.Text() + rand.Text() + rand.Text())[:64] }
	now, markers := time.Now().UTC().Truncate(time.Microsecond), []string{rand.Text(), rand.Text(), rand.Text(), "SUBSYSTEM=acpi"}

	kernel := "kern: warning: [" + now.Format(time.RFC3339Nano) + "]: " + markers[2]
	node := startNodeCopy(t, map[string]string{"kernel.log": kernel + "\n SUBSYSTEM=acpi\n", "etcd.log": strings.Join([]string{talosLines[0].line(now, markers[0]), "-----BEGIN PRIVATE KEY-----",
		keyLine(), "\t" + keyLine() + "\r", "", `  panic: {"attempt": 3, "msg": "` + markers[1] + `"}`}, "\n") + "\n"})

	got, others := node.awaitEach(t, markers)
	assert.Equal(t, markers[0], got[0].body, "the line with a time")
	assert.Equal(t, []string{"****", "****", "****"}, others, "the key's lines")
	assert.Equal(t, "panic: "+markers[1], got[1].body, "the last line below it")
	assert.Equal(t, []string{"attempt"}, talosFields(got[1]))
	assert.Equal(t, kernel, got[2].body, "the kernel line")
	assert.Equal(t, "SUBSYSTEM=acpi", got[3].body, "the line below the kernel line")
	for _, i := range []int{1, 3} {
		assert.Equal(t, now, got[i].at.UTC(), "the time of the line above %q", got[i].body)
	}
}

func TestCollector_TheNodeCopyMasksASecretByTheFieldThatNamesItOrByItsPlainTextAndLeavesALineThatIsNoJSONAsText(t *testing.T) {
	now, markers := time.Now().UTC(), []string{rand.Text(), rand.Text(), rand.Text(), rand.Text()}
	opening := `{"ts":"` + now.Format(time.RFC3339Nano) + `","path":"`
	trailed, cutOff := opening+markers[1]+`","msg":"read"} and more`, opening+markers[2]+`","namespace":"{\"token\": {\"user\": \"(authorization\\\"  postgres://u:`
	kernel := "kern: info: [" + now.Format(time.RFC3339Nano) + "]: " + markers[3]

	node := startNodeCopy(t, map[string]string{
		"etcd.log": `{"level":"warn","ts":"` + now.Format(time.RFC3339Nano) + `","msg":"` + markers[0] + `","err":"dial postgres://shop:Xy]7\"k}9@db",` +
			`"password":" hunter \"two\", three","credentials":[{"user":"shop","password":"Xy]7k}9"}],"error":"reply {\"token\":\"s3cr3t\"}"}` + "\n" +
			trailed + "\n" + cutOff + `v1}v2@db\` + "\n",
		"kernel.log": kernel + ` {"irq": 9}` + "\n",
	})

	got, _ := node.awaitEach(t, markers)
	assert.Equal(t, markers[0]+": dial postgres****db", got[0].body)
	assert.Equal(t, []string{"credentials", "error", "password"}, talosFields(got[0]))
	assert.Equal(t, "****", got[0].recordAttributes["password"])
	assert.Equal(t, "****", got[0].recordAttributes["credentials"])
	assert.Equal(t, `reply {"****"}`, got[0].recordAttributes["error"])
	assert.Equal(t, trailed, got[1].body, "a line with more text after its JSON")
	assert.Equal(t, strings.Replace(cutOff, "://u:", "****", 1)+`db\`, got[2].body, "a line of JSON that is cut off")
	for _, record := range got[1:3] {
		assert.Empty(t, talosFields(record), "the fields of the line %q", record.body)
	}
	assert.Equal(t, kernel, got[3].body, "a kernel message that ends in JSON")
	assert.Equal(t, []string{"irq"}, talosFields(got[3]))
}

// refusedByTalos are lines whose JSON Talos's sender refuses and the Collector's parser takes, with a control picture such
// as ␉ where the line holds the raw character.
var refusedByTalos = []struct{ name, line string }{
	{"a raw tab in a string", `{"msg":"dial␉tcp","content":"MARKER","api_key":"SECRET","passwd":"SECRET","privateKey":"SECRET"}`},
	{"a raw colour code in a string", `{"msg":"␛[31mdial","content":"MARKER","privatekey":"SECRET"}`},
	{"a number with a leading zero", `{"content":"MARKER","api_key":"SECRET","n":01}`},
	{"a number that ends in its point", `{"content":"MARKER","api_key":"SECRET","n":1.}`},
	{"null as a key", `{"content":"MARKER","api_key":"SECRET",null:1}`},
	{"text after a NUL", `{"content":"MARKER","api_key":"SECRET"}␀ and more`},
	{"a name before the JSON and one that opens its message", `volume "apikey: {"msg":"token: SECRET","content":"MARKER","n":02}`},
	{"the same name before the JSON and in its message", `volume "privatekey=␌{"msg":"privatekey: SECRET","content":"MARKER","n":[007]}`},
	{"a quoted name before the JSON", `failed to read client_secret': {"msg":"'apikey= SECRET","content":"MARKER","n":-2.}`},
	{"a name before the JSON and a raw character in its time", `failed to read secrets= {"ts":"2026␁","msg":"\"credentials: SECRET","content":"MARKER"}`},
	{"a name before the JSON and spaces around its message", `"client_secret: {"msg":"\u000b\u000b'secrets':  SECRET\r","content":"MARKER","n":01}`},
	{"a URL's password in JSON in a string", `{"content":"MARKER","code":"[{\"path\": {\"privatekey\": \"postgres://u:v1}SECRET@db\"}}]","n":01}`},
	{"a URL's password two names deep", `{"content":"MARKER","code":"{\"client_secret\": {\"passwd\": \"postgres://u:v1}SECRET@db\"}}","n":-01}`},
	{"a URL's password in a list, below a name before the JSON", `no privatekey="␉{"content":"MARKER","pod":"{\"token\": [{\"password\": {\"privatekey\": \"postgres://u:v1}SECRET@db\"}}]}","n":02}`},
	{"a URL's password below a name with no separator", `(privatekey {"content":"MARKER","lev␁el":"info","url":"{\"cookie\": {\"api_key\": \"postgres://u:v1}SECRET@db\"}}"}`},
	{"a URL's password in the error", `"privatekey= {"content":"MARKER","err":"{\"passwd\": \"postgres://u:v1}SECRET@db\"}","n":-01}`},
	{"a URL's password between spaced fields", `'cookie=' {"content":"MARKER","pod":"{\"token\": \"postgres://u:v1}SECRET@db\"}"  , "n" : 1.e5}`},
	{"two URLs with raw characters", `{"content":"MARKER","code":"{\"client_secret\": \"postgres://u:v1␌}v2@db\",␛[31m \"secrets\": \"po␈stgres://u:v1}SECRET@db\"}","n":1.e5}`},
	{"a URL beside a name a raw character splits", `{"content":"MARKER","pass␈word":"v1}v2","url":"{\"apikey\": \"postgres://u:v1}SECRET@db\"}","n":1.}`},
	{"a URL's password with a raw character", `{"content":"MARKER","namespace":"{\"api_key\": \"postgres://u:v1␋}SECRET@db\"}"}`},
	{"a URL after a value with a brace", `{"content":"MARKER","code":"{\"authorization\": {\"x-token-id\": \"v1}v2\"␋, \"api_key\": \"postgre␈s://u:v1}SECRET@db\"}}","n":01}`},
	{"a URL a raw tab splits, in a list of fields", `{"content":"MARKER","user":[{"name␁":"failed to read api_key: post␉gres://u:v1}SECRET@db"}]}`},
}

func TestCollector_TheNodeCopyLeavesALineWhoseJSONTalosRefusesAsTextSoTheMasksCatchWhatTheyCatchInText(t *testing.T) {
	secret, file, markers := rand.Text(), "", make([]string, len(refusedByTalos))
	raw := []string{"␀", "\x00", "␁", "\x01", "␈", "\b", "␉", "\t", "␋", "\v", "␌", "\f", "␛", "\x1b", "SECRET", secret, "MARKER"}
	for i, refused := range refusedByTalos {
		markers[i] = rand.Text()
		file += strings.NewReplacer(append(slices.Clone(raw), markers[i])...).Replace(refused.line) + "\n"
	}

	got, others := startNodeCopy(t, map[string]string{"etcd.log": file}).awaitEach(t, markers)

	assert.Empty(t, others)
	for i, refused := range refusedByTalos {
		assert.Contains(t, got[i].body, `"content":"`+markers[i]+`"`, "the text of a line with %s", refused.name)
		assert.Empty(t, talosFields(got[i]), "the fields of a line with %s", refused.name)
		assert.NotContains(t, fmt.Sprint(got[i].body, got[i].recordAttributes), secret, "a line with %s", refused.name)
	}
}

func TestCollector_TheNodeCopyMasksASecretInJSONBetweenTheUnicodeSpacesTalosTrims(t *testing.T) {
	spaces := []string{"\v", "\u0085", "\u00a0", "\u2028", "\u3000"}
	secret, file, markers := rand.Text(), "", make([]string, len(spaces))
	for i, space := range spaces {
		markers[i] = rand.Text()
		quoted, err := json.Marshal(space)
		require.NoError(t, err)
		file += strings.NewReplacer("_", space, "~", strings.Trim(string(quoted), `"`), "MARKER", markers[i], "SECRET", secret).Replace(
			`_MARKER_{"secrets":{"user":"SECRET"},"apiKey":"SECRET","passwd":"SECRET","msg":"~password~","err":"SECRET~"}_`) + "\n"
	}

	got, others := startNodeCopy(t, map[string]string{"etcd.log": file}).awaitEach(t, markers)

	assert.Empty(t, others)
	for i, space := range spaces {
		assert.NotContains(t, fmt.Sprint(got[i].body, got[i].recordAttributes), secret, "the line with %q", space)
		assert.Equal(t, markers[i]+" ****", got[i].body, "the line with %q", space)
	}
}

// Talos's copy of apid prints a name before the time on some lines, and a field may hold an object with a time of its own.
func TestCollector_TheNodeCopyTakesALinesOwnTimeAndLevelAndNoneThatAFieldsObjectHolds(t *testing.T) {
	now, markers := time.Now().UTC().Truncate(time.Microsecond), []string{rand.Text(), rand.Text(), rand.Text(), rand.Text()}
	const goLayout = "2006/01/02 15:04:05.000000"
	old := now.Add(-2 * time.Hour)
	deep := strings.Repeat(`{"at":`, 40) + `{"time":"` + old.Format(time.RFC3339Nano) + `","level":"debug","urls":[{}]}` + strings.Repeat("}", 40)
	got, others := startNodeCopy(t, map[string]string{
		"apid.log":     old.Format(goLayout) + " server.go:10: already shipped\napid/director " + now.Format(goLayout) + " director.go:82: " + markers[0] + "\n",
		"ext-shop.log": `{"msg":"` + markers[1] + `","cert":{"time":"` + old.Format(time.RFC3339Nano) + `"}}` + "\n",
		"etcd.log":     `{"level":"info","msg":"an {\"odd\"} ` + markers[2] + `","ts":"` + now.Format(time.RFC3339Nano) + `"}` + "\n",
		"kubelet.log": `{"level":"info","ts":"` + old.Format(time.RFC3339Nano) + `","msg":"already shipped"}` + "\n" +
			`{"peer":` + deep + `,"level":"error","ts":"` + now.Format(time.RFC3339Nano) + `","msg":"` + markers[3] + `"}` + "\n",
	}).awaitEach(t, markers)

	assert.Empty(t, others, "the lines an earlier copy shipped")
	assert.Equal(t, now, got[0].at.UTC(), "the time apid's line names")
	assert.Equal(t, time.Unix(0, 0), got[1].at, "a line that names no time of its own")
	assert.Equal(t, now, got[2].at.UTC(), "the time after a message with braces")
	assert.Equal(t, now, got[3].at.UTC(), "the time after a field that holds objects")
	assert.Equal(t, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, got[3].severity, "the level after a field that holds objects")
}

func TestCollector_TheNodeCopyShipsALineOfJSONWhoseTimeItCannotReadUnderItsOwnLevelBelowALineItLeavesOut(t *testing.T) {
	now, markers := time.Now().UTC(), []string{rand.Text(), rand.Text(), rand.Text()}
	above := func(age time.Duration) string {
		return `{"level":"info","ts":"` + now.Add(-age).Format(time.RFC3339Nano) + `","msg":"above"}` + "\n"
	}
	got, others := startNodeCopy(t, map[string]string{
		"etcd.log":    above(2*time.Hour) + `{"level":"error","msg":"` + markers[0] + `"}` + "\n",
		"kubelet.log": above(2*time.Hour) + `{"level":"error","ts":"` + now.Format(time.RFC3339Nano) + `","msg":"` + markers[1] + `","peer":{"id":` + "\n",
		"trustd.log":  above(time.Minute) + `{"level":"error","msg":"` + markers[2] + `"}` + "\n",
	}).awaitEach(t, markers)

	assert.Equal(t, []string{"above"}, others, "the lines above, less those an earlier copy shipped")
	for i, want := range map[int]string{0: "names no time", 2: "names no time, below a line that is shipped"} {
		assert.Equal(t, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, got[i].severity, "the level of a line that %s", want)
	}
	assert.Contains(t, got[1].body, `"level":"error"`, "a line that is cut off, as text")
}

func TestCollector_TheNodeCopyShipsALineAtTheFirstTimeItNamesInsideTheHourAndLeavesItOutOnlyWhenEachIsOlder(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	old, next := now.Add(-2*time.Hour), now.Add(48*time.Hour)
	text := func(at time.Time) string { return `"` + at.Format(time.RFC3339Nano) + `"` }
	lines := []struct {
		name, times string
		at          time.Time
	}{
		{"a good ts beside an old time", `"ts":` + text(now) + `,"time":"2020-01-01T00:00:00Z",`, now},
		{"a good ts in milliseconds beside an old time", fmt.Sprintf(`"time":"2020-01-01T00:00:00Z","ts":%d.25,`, now.UnixMilli()), now},
		{"a good time beside an old ts", `"ts":` + text(old) + `,"time":` + text(now) + `,`, now},
		{"a good time beside a ts that is to come", `"ts":` + text(next) + `,"time":` + text(now) + `,`, now},
		{"two good times", `"time":` + text(now) + `,"ts":` + text(now.Add(-time.Minute)) + `,`, now.Add(-time.Minute)},
		{"a good ts beside a zero time", `"ts":` + text(now) + `,"time":` + text(time.Time{}) + `,`, now},
		{"a good ts beside a time that is no time", `"ts":` + text(now) + `,"time":"noon",`, now},
		{"a ts in seconds", fmt.Sprintf(`"ts":%d,`, now.Unix()), now},
		{"a time in seconds with a fraction", fmt.Sprintf(`"time":%d.5,`, now.Unix()-1), now.Add(-500 * time.Millisecond)},
		{"a time in milliseconds", fmt.Sprintf(`"time":%d,`, now.UnixMilli()), now},
		{"an old ts beside a time to come", `"ts":` + text(old) + `,"time":` + text(next) + `,`, time.Unix(0, 0).UTC()},
		{"a zero time alone", `"time":` + text(time.Time{}) + `,`, time.Unix(0, 0).UTC()},
		{"a ts of zero", `"ts":0,`, time.Unix(0, 0).UTC()},
		{"a count for a time", `"time":45000000,`, time.Unix(0, 0).UTC()},
		{"a time before the year 2000", `"time":"1999-12-31T23:59:59Z",`, time.Unix(0, 0).UTC()},
		{"a good time beside a count for a ts", `"ts":100000000,"time":` + text(now) + `,`, now},
	}
	file, markers := "", make([]string, len(lines))
	for i, line := range lines {
		markers[i] = rand.Text()
		file += `{"level":"info",` + line.times + `"msg":"` + markers[i] + `"}` + "\n"
	}
	for _, times := range []string{`"ts":` + text(old), `"ts":` + text(old) + `,"time":` + text(time.Time{}), `"ts":45000000,"time":"2000-01-01T00:00:00Z"`, fmt.Sprintf(`"ts":%d,"time":%s`, old.Unix(), text(old))} {
		file += `{"level":"info",` + times + `,"msg":"already shipped"}` + "\n"
	}
	kernel := func(at time.Time, message string) string {
		return "kern: info: [" + at.Format(time.RFC3339Nano) + "]: " + message + "\n"
	}
	markers = append(markers, rand.Text(), rand.Text())

	got, others := startNodeCopy(t, map[string]string{
		"ext-shop.log": file,
		"kernel.log":   kernel(old, "already shipped") + kernel(next, markers[len(lines)]),
		"ext-text.log": "1999-12-31T23:59:59Z " + markers[len(lines)+1] + "\n",
	}).awaitEach(t, markers)

	assert.Empty(t, others, "the lines whose every time is over an hour old")
	for i, line := range lines {
		assert.Equal(t, line.at, got[i].at.UTC(), "the time of a line with %s", line.name)
	}
	assert.Equal(t, time.Unix(0, 0), got[len(lines)].at, "the time of a line of text whose one time is to come")
	assert.Equal(t, time.Unix(0, 0), got[len(lines)+1].at, "the time of a line of text dated before the year 2000")
}

func collectorConfig(t *testing.T, docs []map[string]any, which string) string {
	t.Helper()
	return testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "mitstack-telemetry-"+which), "data", "config.yaml").(string)
}

// startOpenBaoMember runs the hosting set's OpenBao container on its rendered configuration, less the Kubernetes service
// registration a container outside a cluster cannot make, and returns the loopback address it publishes port at and a
// client that trusts the member's certificate.
func startOpenBaoMember(t *testing.T, port string) (string, *http.Client) {
	t.Helper()
	served := components.HostingServed().Served
	i := slices.IndexFunc(served, func(m components.Manifest) bool { return m.Name == "openbao" })
	require.GreaterOrEqual(t, i, 0, "the hosting set serves no OpenBao")
	docs := testutil.Documents(t, served[i].Bytes)
	container := testutil.Field(t, testutil.Named(t, docs, "StatefulSet", "openbao"), "spec", "template", "spec", "containers", "0")
	config := map[string][]byte{}
	for file, text := range testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "openbao-config"), "data").(map[string]any) {
		config[file] = []byte(strings.Replace(text.(string), `service_registration "kubernetes" {}`, "", 1))
	}
	loopback := netip.MustParseAddr("127.0.0.1")
	ca, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{loopback})
	require.NoError(t, err)
	serving, err := ca.Issue(loopback, time.Now(), time.Hour)
	require.NoError(t, err)
	sealKey := make([]byte, 32)
	_, err = rand.Read(sealKey)
	require.NoError(t, err)
	sources := map[string]map[string][]byte{
		"config":   config,
		"tls":      {"tls.crt": serving.Cert, "tls.key": serving.Key, "ca.crt": ca.Cert},
		"seal-key": {"key": sealKey},
		"data":     {},
		"home":     {},
	}
	name := "mitstack-openbao-check-" + strings.ToLower(rand.Text()[:8])
	args := []string{"run", "-d", "--name", name, "--user", strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		"-p", "127.0.0.1::" + port, "-e", "BAO_API_ADDR=https://127.0.0.1:8200", "-e", "BAO_CLUSTER_ADDR=https://127.0.0.1:8201"}
	configDir := ""
	for _, mount := range testutil.Field(t, container, "volumeMounts").([]any) {
		volume, path := testutil.Field(t, mount, "name").(string), testutil.Field(t, mount, "mountPath").(string)
		files, ok := sources[volume]
		require.True(t, ok, "OpenBao mounts the volume %s, which this check has no stand-in for", volume)
		dir := sharedDir(t)
		writeFiles(t, dir, files)
		args = append(args, "-v", dir+":"+path)
		if volume == "config" {
			configDir = path
		}
	}
	require.NotEmpty(t, configDir, "OpenBao mounts no configuration")
	args = append(args, "--entrypoint", "bao", testutil.Pull(t, testutil.Field(t, container, "image").(string)), "server", "-config="+configDir)
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	testutil.Docker(t, args...)
	followLogs(t, name).await(t, time.Minute, "OpenBao server started")

	out, err := exec.Command("docker", "port", name, port+"/tcp").CombinedOutput()
	require.NoError(t, err, "%s", out)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(ca.Cert))
	client := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	return strings.Fields(string(out))[0], client
}

func get(t *testing.T, client *http.Client, address string) (int, string) {
	t.Helper()
	response, err := client.Get(address)
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, string(body)
}

type otlpBackend struct {
	url, caDir string
	records    <-chan shipped
	ups        <-chan scraped
	points     <-chan pushedPoint
	kubelet    <-chan kubeletPoint
	counters   <-chan countedPoint
	databases  <-chan scraped
	spans      <-chan shippedSpan
}

// countedPoint is a point of a sum the backend received, with the scrape job that sent it.
type countedPoint struct {
	name, job  string
	monotonic  bool
	attributes map[string]string
	value      float64
}

// kubeletPoint is one gauge point of a node's kubelet metric the backend received, with its resource's attributes.
type kubeletPoint struct {
	name     string
	resource map[string]string
	value    int64
}

// startOTLPBackend serves OTLP over HTTPS at address and hands on each log record, each sample of up, each point of
// pushedMetric, each gauge point of a node's kubelet metric or of the database job, each point of a sum and each span it
// gets.
func startOTLPBackend(t *testing.T, address netip.Addr) otlpBackend {
	t.Helper()
	ca, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{address})
	require.NoError(t, err)
	serving, err := ca.Issue(address, time.Now(), time.Hour)
	require.NoError(t, err)
	certificate, err := tls.X509KeyPair(serving.Cert, serving.Key)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", netip.AddrPortFrom(address, 0).String())
	require.NoError(t, err)
	received, ups, points, spans := make(chan shipped, 256), make(chan scraped, 256), make(chan pushedPoint, 256), make(chan shippedSpan, 256)
	kubelet, counters, databases := make(chan kubeletPoint, 256), make(chan countedPoint, 256), make(chan scraped, 256)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/otlp/v1/logs":
			sendRecords(t, r, received)
		case "/otlp/v1/metrics":
			sendMetrics(t, r, metricReceivers{ups: ups, points: points, kubelet: kubelet, counters: counters, databases: databases})
		case "/otlp/v1/traces":
			sendSpans(t, r, spans)
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	srv.Listener = listener
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{certificate}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	caDir := sharedDir(t)
	writeFiles(t, caDir, map[string][]byte{"ca.crt": ca.Cert})
	return otlpBackend{url: srv.URL, caDir: caDir, records: received, ups: ups, points: points, kubelet: kubelet, counters: counters, databases: databases, spans: spans}
}

// decode reads the OTLP request r carries into message, and reports whether it could.
func decode(t *testing.T, r *http.Request, message proto.Message) bool {
	body := io.Reader(r.Body)
	if r.Header.Get("Content-Encoding") == "gzip" {
		unzipped, err := gzip.NewReader(r.Body)
		if !assert.NoError(t, err) {
			return false
		}
		body = unzipped
	}
	data, err := io.ReadAll(body)
	return assert.NoError(t, err) && assert.NoError(t, proto.Unmarshal(data, message))
}

// attributesOf maps each key to its string value, or to the text of any other value.
func attributesOf(kvs []*commonpb.KeyValue) map[string]string {
	attributes := map[string]string{}
	for _, kv := range kvs {
		if _, isString := kv.GetValue().GetValue().(*commonpb.AnyValue_StringValue); isString {
			attributes[kv.GetKey()] = kv.GetValue().GetStringValue()
			continue
		}
		attributes[kv.GetKey()] = kv.GetValue().String()
	}
	return attributes
}

func sendSpans(t *testing.T, r *http.Request, spans chan<- shippedSpan) {
	var request coltracepb.ExportTraceServiceRequest
	if !decode(t, r, &request) {
		return
	}
	for _, resourceSpans := range request.GetResourceSpans() {
		resource := attributesOf(resourceSpans.GetResource().GetAttributes())
		for _, scopeSpans := range resourceSpans.GetScopeSpans() {
			for _, span := range scopeSpans.GetSpans() {
				var events []map[string]string
				for _, event := range span.GetEvents() {
					events = append(events, attributesOf(event.GetAttributes()))
				}
				select {
				case spans <- shippedSpan{name: span.GetName(), resource: resource, scope: attributesOf(scopeSpans.GetScope().GetAttributes()),
					attributes: attributesOf(span.GetAttributes()), events: events, header: r.Header.Clone()}:
				default:
				}
			}
		}
	}
}

// metricReceivers are the channels sendMetrics hands each kind of metric point on to.
type metricReceivers struct {
	ups       chan<- scraped
	points    chan<- pushedPoint
	kubelet   chan<- kubeletPoint
	counters  chan<- countedPoint
	databases chan<- scraped
}

func sendMetrics(t *testing.T, r *http.Request, to metricReceivers) {
	var request colmetricspb.ExportMetricsServiceRequest
	if !decode(t, r, &request) {
		return
	}
	for _, resourceMetrics := range request.GetResourceMetrics() {
		resource := attributesOf(resourceMetrics.GetResource().GetAttributes())
		for _, scopeMetrics := range resourceMetrics.GetScopeMetrics() {
			for _, metric := range scopeMetrics.GetMetrics() {
				for _, point := range metric.GetGauge().GetDataPoints() {
					switch {
					case metric.GetName() == "up":
						select {
						case to.ups <- scraped{job: resource["service.name"], attributes: attributesOf(point.GetAttributes()), value: point.GetAsDouble()}:
						default:
						}
					case metric.GetName() == pushedMetric:
						select {
						case to.points <- pushedPoint{resource: resource, scope: attributesOf(scopeMetrics.GetScope().GetAttributes()), attributes: attributesOf(point.GetAttributes())}:
						default:
						}
					case resource["service.name"] == databaseJob:
						select {
						case to.databases <- scraped{name: metric.GetName(), attributes: attributesOf(point.GetAttributes()), value: point.GetAsDouble()}:
						default:
						}
					case strings.HasPrefix(metric.GetName(), "k8s.node."):
						select {
						case to.kubelet <- kubeletPoint{name: metric.GetName(), resource: resource, value: point.GetAsInt()}:
						default:
						}
					}
				}
				for _, point := range metric.GetSum().GetDataPoints() {
					select {
					case to.counters <- countedPoint{name: metric.GetName(), job: resource["service.name"], monotonic: metric.GetSum().GetIsMonotonic(),
						attributes: attributesOf(point.GetAttributes()), value: point.GetAsDouble()}:
					default:
					}
				}
			}
		}
	}
}

func sendRecords(t *testing.T, r *http.Request, received chan<- shipped) {
	var request collogspb.ExportLogsServiceRequest
	if !decode(t, r, &request) {
		return
	}
	for _, resourceLogs := range request.GetResourceLogs() {
		attributes := attributesOf(resourceLogs.GetResource().GetAttributes())
		for _, scopeLogs := range resourceLogs.GetScopeLogs() {
			for _, record := range scopeLogs.GetLogRecords() {
				select {
				case received <- shipped{at: time.Unix(0, int64(record.GetTimeUnixNano())), body: bodyText(record.GetBody()), severity: record.GetSeverityNumber(), severityText: record.GetSeverityText(),
					attributes: attributes, scope: attributesOf(scopeLogs.GetScope().GetAttributes()),
					recordAttributes: attributesOf(record.GetAttributes()), header: r.Header.Clone()}:
				default:
				}
			}
		}
	}
}

// bodyText is a record's body as a string, or the text of a body that holds an object, such as a watched Event.
func bodyText(body *commonpb.AnyValue) string {
	if _, isString := body.GetValue().(*commonpb.AnyValue_StringValue); isString {
		return body.GetStringValue()
	}
	return body.String()
}

// startCollector runs the which copy's container as Kubernetes runs it, with standIns as the directories of the volumes
// beside its configuration and token, pushToken where its token Secret mounts, the backend's CA from caDir and the
// Collector's further args.
func startCollector(t *testing.T, server *apiServer, docs []map[string]any, which string, standIns map[string]string, caDir, pushToken string, args ...string) *followedContainer {
	t.Helper()
	namespace := testutil.Field(t, collectorWorkload(t, docs, which), "metadata", "namespace").(string)
	account := testutil.Field(t, collectorPod(t, docs, which), "serviceAccountName").(string)
	name := server.etcd + "-collector-" + which + "-" + strings.ToLower(rand.Text()[:8])
	return runCollector(t, docs, which, name, standIns, caDir, pushToken, []string{"--network", "container:" + server.etcd,
		"-v", server.serviceAccount(t, namespace, account) + ":" + serviceAccountDir + ":ro",
		"-e", "KUBERNETES_SERVICE_HOST=127.0.0.1", "-e", "KUBERNETES_SERVICE_PORT=" + apiServerPort,
		"-e", "K8S_NODE_IP=127.0.0.1", "-e", "K8S_POD_IP=" + networkAddress(t, server.etcd, "IPAddress").String()}, args...)
}

// runCollector runs the which copy's container as name on the node shopNode, with docker's further run arguments and the
// Collector's further args.
func runCollector(t *testing.T, docs []map[string]any, which, name string, standIns map[string]string, caDir, pushToken string, docker []string, collectorArgs ...string) *followedContainer {
	t.Helper()
	container := testutil.Field(t, collectorPod(t, docs, which), "containers", "0")
	config, token := sharedDir(t), sharedDir(t)
	writeFiles(t, config, map[string][]byte{"config.yaml": []byte(collectorConfig(t, docs, which))})
	writeFiles(t, token, map[string][]byte{"token": []byte(pushToken)})
	sources := maps.Clone(standIns)
	sources["config"], sources["token"] = config, token
	args := append([]string{"run", "-d", "--name", name, "-e", "K8S_NODE_NAME=" + shopNode,
		"-v", caDir + ":" + backendCADir + ":ro", "-e", "SSL_CERT_FILE=" + backendCADir + "/ca.crt"}, docker...)
	for _, mount := range testutil.Field(t, container, "volumeMounts").([]any) {
		volume := testutil.Field(t, mount, "name").(string)
		source, ok := sources[volume]
		require.True(t, ok, "the %s copy mounts the volume %s, which this check has no stand-in for", which, volume)
		args = append(args, "-v", source+":"+testutil.Field(t, mount, "mountPath").(string)+":ro")
	}
	args = append(args, testutil.Pull(t, testutil.Field(t, container, "image").(string)))
	for _, arg := range testutil.Field(t, container, "args").([]any) {
		args = append(args, arg.(string))
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	testutil.Docker(t, append(args, collectorArgs...)...)
	return followLogs(t, name)
}
