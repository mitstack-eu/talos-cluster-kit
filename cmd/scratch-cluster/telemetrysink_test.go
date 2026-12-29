// The stand-in leases the cluster's Collector a push token and counts what each push brings, keeping no line of it.
package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

const (
	pushTokenForTest = "kept-push-token"
	collectorAgent   = "OpenTelemetry Collector Contrib/0.163.1 (linux/amd64)"
	secretLine       = "a line that names a customer"
	leaseCall        = `{"resource":"scaleway.cockpit","want":{"signals":"metrics,logs"}}`
)

var sinkNow = time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)

// telemetryStandIn is a stand-in that takes pushes under pushTokenForTest at sinkNow.
func telemetryStandIn(kept ...arrival) *loggedStandIn {
	s := newLoggedStandIn()
	s.now = func() time.Time { return sinkNow }
	s.serveTelemetry(pushTokenForTest, nil, nil)
	s.addArrivals(kept)
	return s
}

func attributes(pairs ...string) *resourcev1.Resource {
	r := &resourcev1.Resource{}
	for i := 0; i < len(pairs); i += 2 {
		r.Attributes = append(r.Attributes, &commonv1.KeyValue{Key: pairs[i],
			Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: pairs[i+1]}}})
	}
	return r
}

func logsOf(resource *resourcev1.Resource, records ...*logsv1.LogRecord) *logsv1.ResourceLogs {
	return &logsv1.ResourceLogs{Resource: resource, ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: records}}}
}

func lineAt(own, observed time.Time) *logsv1.LogRecord {
	r := &logsv1.LogRecord{Body: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: secretLine}}}
	if !own.IsZero() {
		r.TimeUnixNano = uint64(own.UnixNano())
	}
	if !observed.IsZero() {
		r.ObservedTimeUnixNano = uint64(observed.UnixNano())
	}
	return r
}

// push sends message as a Collector named agent does, gzipped, under token.
func (l *loggedStandIn) push(t *testing.T, path, token, agent string, message proto.Message) *httptest.ResponseRecorder {
	t.Helper()
	body, err := proto.Marshal(message)
	require.NoError(t, err)
	var zipped bytes.Buffer
	w := gzip.NewWriter(&zipped)
	_, err = w.Write(body)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return l.pushBody(path, token, agent, "gzip", zipped.Bytes())
}

func (l *loggedStandIn) pushBody(path, token, agent, encoding string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.RemoteAddr = netip.AddrPortFrom(otherAddress, 41000).String()
	req.Header.Set(pushTokenHeader, token)
	req.Header.Set("User-Agent", agent)
	req.Header.Set("Content-Encoding", encoding)
	rec := httptest.NewRecorder()
	l.ServeHTTP(rec, req)
	return rec
}

// arrivalsShown is what the stand-in tells the run's own address it took.
func (l *loggedStandIn) arrivalsShown(t *testing.T) []arrival {
	t.Helper()
	rec := l.call(http.MethodGet, arrivalsPath, "", runAddress)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.NotContains(t, rec.Body.String(), secretLine, "the counts hold no line's text")
	var shown []arrival
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &shown))
	return shown
}

func TestStandIn_LeasesThePushTokenItKeptForUnderADayToAnEnrolledClusterAlone(t *testing.T) {
	s := telemetryStandIn()
	minted := s.enrolled(t)

	unenrolled := s.call(http.MethodPost, "/v1/cluster-leases", leaseCall, otherAddress)
	leased := s.callWith(minted, http.MethodPost, "/v1/cluster-leases", leaseCall, otherAddress)

	assert.Equal(t, http.StatusUnauthorized, unenrolled.Code, "a token the stand-in never minted")
	require.Equal(t, http.StatusOK, leased.Code, leased.Body.String())
	var answer struct {
		Credential struct {
			Token string `json:"token"`
		} `json:"credential"`
		ExpiresAt string `json:"expiresAt"`
	}
	require.NoError(t, json.Unmarshal(leased.Body.Bytes(), &answer))
	assert.Equal(t, pushTokenForTest, answer.Credential.Token)
	assert.Equal(t, "2026-12-24T08:00:00Z", answer.ExpiresAt,
		"the lease job takes an expiry with no fraction, after now and under a day away, and leases again below 11 hours")
}

func TestStandIn_LeasesNoPushTokenUntilItHoldsOne(t *testing.T) {
	s := newLoggedStandIn()

	rec := s.callWith(s.enrolled(t), http.MethodPost, "/v1/cluster-leases", leaseCall, otherAddress)

	assert.Equal(t, http.StatusForbidden, rec.Code)
}

func TestStandIn_CountsTalosLinesByTheirSenderNodeAndServiceWithTheirTimesAndLevels(t *testing.T) {
	s := telemetryStandIn()
	levelled := lineAt(sinkNow.Add(-time.Minute), sinkNow)
	levelled.SeverityNumber = logsv1.SeverityNumber_SEVERITY_NUMBER_INFO
	resource := attributes("service.name", "etcd", "k8s.node.name", "cp-1")
	pushed := &logsv1.LogsData{ResourceLogs: []*logsv1.ResourceLogs{logsOf(resource,
		levelled,
		lineAt(time.Time{}, sinkNow),
		lineAt(time.Time{}, time.Time{}),
		lineAt(sinkNow.Add(-3*time.Hour), sinkNow),
		lineAt(sinkNow.Add(time.Hour), sinkNow),
	)}}

	first := s.push(t, logsPushPath, pushTokenForTest, collectorAgent, pushed)
	second := s.push(t, logsPushPath, pushTokenForTest, "another/1.0", pushed)

	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	require.Equal(t, http.StatusOK, second.Code, second.Body.String())
	want := arrival{arrivalSource: arrivalSource{Sender: collectorAgent, Kind: talosLines, Node: "cp-1", Name: "etcd"},
		Records: 5, OwnTime: 3, NoTime: 3, Levelled: 1, Last: sinkNow}
	other := want
	other.Sender = "another/1.0"
	assert.ElementsMatch(t, []arrival{want, other}, s.arrivalsShown(t),
		"a line timed hours away from its arrival, or not at all, has no usable time")
}

// metricsOf is three points the receiver named scope read of resource.
func metricsOf(scope string, resource *resourcev1.Resource) *metricsv1.ResourceMetrics {
	points := []*metricsv1.NumberDataPoint{{}, {}}
	return &metricsv1.ResourceMetrics{Resource: resource, ScopeMetrics: []*metricsv1.ScopeMetrics{{
		Scope: &commonv1.InstrumentationScope{Name: scope},
		Metrics: []*metricsv1.Metric{
			{Name: "k8s.node.cpu.usage", Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: points}}},
			{Name: "k8s.node.network.io", Data: &metricsv1.Metric_Sum{Sum: &metricsv1.Sum{DataPoints: points[:1]}}},
		}}}}
}

func TestStandIn_CountsContainerLinesByTheirPodAndNodeMetricsOfTheKubeletByTheirNode(t *testing.T) {
	s := telemetryStandIn()

	s.push(t, logsPushPath, pushTokenForTest, collectorAgent, &logsv1.LogsData{ResourceLogs: []*logsv1.ResourceLogs{
		logsOf(attributes("k8s.namespace.name", "argocd", "k8s.pod.name", "server-0"), lineAt(sinkNow, sinkNow)),
		logsOf(attributes("service.name", "kernel"), lineAt(sinkNow, sinkNow)),
	}})
	s.push(t, metricsPushPath, pushTokenForTest, collectorAgent, &metricsv1.MetricsData{ResourceMetrics: []*metricsv1.ResourceMetrics{
		metricsOf(kubeletScope, attributes("k8s.node.name", "cp-1")),
		metricsOf(kubeletScope, attributes("k8s.pod.name", "server-0")),
		metricsOf("some/other/receiver", attributes("k8s.node.name", "cp-1")),
	}})

	assert.ElementsMatch(t, []arrival{
		{arrivalSource: arrivalSource{Sender: collectorAgent, Kind: containerLines, Name: "argocd/server-0"}, Records: 1, OwnTime: 1, Last: sinkNow},
		{arrivalSource: arrivalSource{Sender: collectorAgent, Kind: kubeletMetrics, Node: "cp-1"}, Records: 3, Last: sinkNow},
	}, s.arrivalsShown(t), "a service of no node, a pod's metrics and another receiver's name no node the run judges")
}

func TestStandIn_CountsTheEventsAndClusterMetricsTheClusterCopyAloneSends(t *testing.T) {
	const clusterReceiver = "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver"
	s := telemetryStandIn()

	s.push(t, logsPushPath, pushTokenForTest, collectorAgent, &logsv1.LogsData{ResourceLogs: []*logsv1.ResourceLogs{
		logsOf(attributes("k8s.namespace.name", "argocd", "service.name", "kubernetes-events"), lineAt(time.Time{}, sinkNow), lineAt(time.Time{}, sinkNow)),
		logsOf(attributes("k8s.namespace.name", "shop", "k8s.pod.name", "web-0", "service.name", "kubernetes-events"), lineAt(sinkNow, sinkNow)),
	}})
	s.push(t, metricsPushPath, pushTokenForTest, collectorAgent, &metricsv1.MetricsData{ResourceMetrics: []*metricsv1.ResourceMetrics{
		metricsOf(clusterReceiver, attributes("k8s.deployment.name", "argocd-server")),
		metricsOf(clusterReceiver, attributes("k8s.node.name", "cp-1")),
	}})

	assert.ElementsMatch(t, []arrival{
		{arrivalSource: arrivalSource{Sender: collectorAgent, Kind: clusterEvents}, Records: 2, Last: sinkNow},
		{arrivalSource: arrivalSource{Sender: collectorAgent, Kind: containerLines, Name: "shop/web-0"}, Records: 1, OwnTime: 1, Last: sinkNow},
		{arrivalSource: arrivalSource{Sender: collectorAgent, Kind: clusterMetrics}, Records: 6, Last: sinkNow},
	}, s.arrivalsShown(t), "a pod's own line is the pod's, whatever service it names")
}

func TestStandIn_RefusesAPushItCannotTrustOrReadAndCountsNoneOfIt(t *testing.T) {
	line := &logsv1.LogsData{ResourceLogs: []*logsv1.ResourceLogs{
		logsOf(attributes("service.name", "etcd", "k8s.node.name", "cp-1"), lineAt(sinkNow, sinkNow))}}
	plain, err := proto.Marshal(line)
	require.NoError(t, err)
	var bomb bytes.Buffer
	w := gzip.NewWriter(&bomb)
	_, err = w.Write(make([]byte, maxPushBody+1))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	for name, c := range map[string]struct {
		token, encoding string
		body            []byte
		want            int
	}{
		"no push token":                    {body: plain, want: http.StatusUnauthorized},
		"another push token":               {token: pushTokenForTest + "x", body: plain, want: http.StatusUnauthorized},
		"a body that is no gzip":           {token: pushTokenForTest, encoding: "gzip", body: plain, want: http.StatusBadRequest},
		"a body that is no protobuf":       {token: pushTokenForTest, body: []byte("not protobuf"), want: http.StatusBadRequest},
		"a body that unpacks past the cap": {token: pushTokenForTest, encoding: "gzip", body: bomb.Bytes(), want: http.StatusRequestEntityTooLarge},
		"an encoding it does not read":     {token: pushTokenForTest, encoding: "zstd", body: plain, want: http.StatusUnsupportedMediaType},
	} {
		t.Run(name, func(t *testing.T) {
			s := telemetryStandIn()

			rec := s.pushBody(logsPushPath, c.token, collectorAgent, c.encoding, c.body)

			assert.Equal(t, c.want, rec.Code)
			require.Len(t, s.lines, 1, "a refused push is logged")
			assert.Empty(t, s.arrivalsShown(t), "nothing is counted")
		})
	}
}

func TestStandIn_ShowsWhatArrivedToTheRunsOwnAddressAlone(t *testing.T) {
	s := telemetryStandIn(arrival{arrivalSource: arrivalSource{Kind: talosLines, Node: "cp-1", Name: "etcd"}, Records: 1})

	refused := s.call(http.MethodGet, arrivalsPath, "", otherAddress)

	assert.Equal(t, http.StatusForbidden, refused.Code)
	assert.NotContains(t, refused.Body.String(), "cp-1")
}

func TestStandIn_LogsNoPushItTookSinceTheRunReadsTheWholeLogAgainOnEachLine(t *testing.T) {
	s := telemetryStandIn()

	rec := s.push(t, logsPushPath, pushTokenForTest, collectorAgent, &logsv1.LogsData{})

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Empty(t, s.lines)
}

func TestStandIn_CountsOnFromWhatItKeptAfterARestartEvenWhereAWriteWasCutShort(t *testing.T) {
	file := filepath.Join(t.TempDir(), "arrivals.json")
	source := arrivalSource{Sender: collectorAgent, Kind: talosLines, Node: "cp-1", Name: "etcd"}
	line := &logsv1.LogsData{ResourceLogs: []*logsv1.ResourceLogs{
		logsOf(attributes("service.name", "etcd", "k8s.node.name", "cp-1"), lineAt(sinkNow, sinkNow))}}
	for start := 1; start <= 3; start++ {
		kept, keep, err := openArrivals(file)
		require.NoError(t, err)
		s := newLoggedStandIn()
		s.now = func() time.Time { return sinkNow }
		s.serveTelemetry(pushTokenForTest, kept, keep)

		require.Equal(t, http.StatusOK, s.push(t, logsPushPath, pushTokenForTest, collectorAgent, line).Code)

		assert.Equal(t, []arrival{{arrivalSource: source, Records: start, OwnTime: start, Last: sinkNow}}, s.arrivalsShown(t))
		cut, err := os.OpenFile(file, os.O_APPEND|os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = cut.WriteString(`[{"sender":"` + strings.Repeat("longer than the next push ", 100))
		require.NoError(t, errors.Join(err, cut.Close()))
	}
}

func TestStandIn_HoldsTheCountsItKeptInLittleMemorySinceAClusterSendsForDaysBetweenTwoStarts(t *testing.T) {
	const seconds, sources, mostBytesEach = 10_000, 20, 100
	file := filepath.Join(t.TempDir(), "arrivals.json")
	_, keep, err := openArrivals(file)
	require.NoError(t, err)
	for second := range seconds {
		pushed := make([]arrival, sources)
		for i := range pushed {
			pushed[i] = arrival{Records: 1, Last: sinkNow.Add(time.Duration(second) * time.Second),
				arrivalSource: arrivalSource{Sender: collectorAgent, Kind: containerLines, Name: fmt.Sprintf("kube-system/pod-%d", i)}}
		}
		require.NoError(t, keep(pushed))
	}
	before := heapInUse()

	kept, _, err := openArrivals(file)
	require.NoError(t, err)
	s := newLoggedStandIn()
	s.serveTelemetry(pushTokenForTest, kept, nil)

	each := (heapInUse() - before) / (seconds * sources)
	shown := s.arrivalsShown(t)
	require.Len(t, shown, sources)
	assert.Equal(t, seconds, shown[0].Records)
	assert.LessOrEqual(t, each, int64(mostBytesEach), "bytes held for one source's count of one second")
	runtime.KeepAlive(kept)
}

// heapInUse is the bytes still held once the garbage collector ran.
func heapInUse() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

func TestStandIn_AsksForAPushItCannotKeepAgainAndCountsNoneOfIt(t *testing.T) {
	full := newLoggedStandIn()
	full.serveTelemetry(pushTokenForTest, nil, func([]arrival) error { return errors.New("disk full") })

	lost := full.push(t, logsPushPath, pushTokenForTest, collectorAgent, &logsv1.LogsData{ResourceLogs: []*logsv1.ResourceLogs{
		logsOf(attributes("service.name", "etcd", "k8s.node.name", "cp-1"), lineAt(sinkNow, sinkNow))}})

	assert.Equal(t, http.StatusServiceUnavailable, lost.Code, "the Collector drops a push answered with any other server error but a gateway's")
	assert.Empty(t, full.arrivalsShown(t))
}

func TestStandIn_ShowsOnlyWhatArrivedSinceTheTimeItIsAsked(t *testing.T) {
	source := arrivalSource{Sender: collectorAgent, Kind: talosLines, Node: "cp-1", Name: "etcd"}
	at := func(when time.Time, records int) arrival {
		return arrival{arrivalSource: source, Records: records, NoTime: records, Last: when}
	}
	s := telemetryStandIn(at(sinkNow.Add(-time.Second), 7), at(sinkNow.Add(300*time.Millisecond), 1), at(sinkNow.Add(time.Minute), 2))

	since := s.call(http.MethodGet, arrivalsSince(sinkNow), "", runAddress)
	unread := s.call(http.MethodGet, arrivalsPath+"?since=yesterday", "", runAddress)

	var shown []arrival
	require.NoError(t, json.Unmarshal(since.Body.Bytes(), &shown), since.Body.String())
	assert.Equal(t, []arrival{at(sinkNow.Add(time.Minute), 3)}, shown, "a push of an earlier copy a second before is not the new copy's")
	assert.Equal(t, http.StatusBadRequest, unread.Code)
}

func TestStandIn_PrintsASendersNameWithNoControlCharacterAndOfBoundedLength(t *testing.T) {
	s := telemetryStandIn()
	line := &logsv1.LogsData{ResourceLogs: []*logsv1.ResourceLogs{
		logsOf(attributes("service.name", "etcd\x1b[2J", "k8s.node.name", "cp-1"), lineAt(sinkNow, sinkNow))}}

	s.push(t, logsPushPath, pushTokenForTest, "agent\x1b[2J"+strings.Repeat("a", 500), line)

	shown := s.arrivalsShown(t)
	require.Len(t, shown, 1)
	assert.LessOrEqual(t, len(shown[0].Sender), maxNameShown)
	assert.NotContains(t, shown[0].Sender+shown[0].Name, "\x1b", "a name reaches the run's terminal as plain text")
}
