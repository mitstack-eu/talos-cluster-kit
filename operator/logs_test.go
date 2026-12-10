package operator_test

// A cluster's logs request is answered from the Cockpit it is bound to, through the read token leased for it.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/operator"
)

const (
	fixtureReadToken = "cockpit-read-token-5f0c2a9e71d84b36"
	ownOrg           = "org_own"
	secondOrg        = "org_second"
	clusterSub       = "sub_9"
	queryPath        = "/loki/api/v1/query_range"
)

var logsNow = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

// storeStream is one stream the fake store answers with, labelled as the Collector labels a line: a pod's line with its
// namespace and pod, a node's own line with its service and no namespace, and either with its node when set.
type storeStream struct {
	namespace, pod, subscription string
	node, service                string
	lines                        []storeLine
}

func (st storeStream) labels() map[string]string {
	labels := map[string]string{"mitstack_subscription_id": st.subscription}
	for name, value := range map[string]string{"k8s_namespace_name": st.namespace, "k8s_pod_name": st.pod, "k8s_node_name": st.node, "service_name": st.service} {
		if value != "" {
			labels[name] = value
		}
	}
	return labels
}

type storeLine struct {
	at   time.Time
	text string
}

// fakeStore is a logs store on TLS that answers every query with all it holds, whatever the query asks.
type fakeStore struct {
	*httptest.Server
	mu       sync.Mutex
	queries  []url.Values
	headers  []http.Header
	streams  []storeStream
	status   int
	body     string
	hangs    bool
	stalls   bool
	redirect string
	raw      string
	released chan struct{}
}

func newFakeStore(t *testing.T, streams ...storeStream) *fakeStore {
	t.Helper()
	s := &fakeStore{streams: streams, status: http.StatusOK, released: make(chan struct{})}
	s.Server = httptest.NewTLSServer(http.HandlerFunc(s.serve))
	t.Cleanup(func() {
		close(s.released)
		s.Close()
	})
	return s
}

func (s *fakeStore) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.queries = append(s.queries, r.URL.Query())
	s.headers = append(s.headers, r.Header.Clone())
	status, body, hangs, stalls, redirect, raw := s.status, s.body, s.hangs, s.stalls, s.redirect, s.raw
	s.mu.Unlock()

	if r.Method != http.MethodGet || r.URL.Path != queryPath {
		http.Error(w, "not the query_range API", http.StatusNotFound)
		return
	}
	if redirect != "" {
		http.Redirect(w, r, redirect+queryPath, http.StatusTemporaryRedirect)
		return
	}
	if hangs || stalls {
		if stalls {
			_, _ = fmt.Fprint(w, `{"data":{"resultType":"streams","result":[`)
			w.(http.Flusher).Flush()
		}
		select {
		case <-r.Context().Done():
		case <-s.released:
		}
		return
	}
	if status != http.StatusOK {
		w.Header().Set("X-Echoed-Token", fixtureReadToken)
		http.Error(w, body, status)
		return
	}
	if raw != "" {
		_, _ = fmt.Fprint(w, raw)
		return
	}
	if by := metricGrouping.FindStringSubmatch(r.URL.Query().Get("query")); by != nil {
		_ = json.NewEncoder(w).Encode(s.counts(strings.Split(by[1], ", "), r.URL.Query().Get("end")))
		return
	}
	_ = json.NewEncoder(w).Encode(s.answer())
}

func (s *fakeStore) answer() map[string]any {
	result := make([]map[string]any, 0, len(s.streams))
	for _, st := range s.streams {
		values := make([][2]string, 0, len(st.lines))
		for _, l := range st.lines {
			values = append(values, [2]string{strconv.FormatInt(l.at.UnixNano(), 10), l.text})
		}
		result = append(result, map[string]any{"stream": st.labels(), "values": values})
	}
	return map[string]any{"status": "success", "data": map[string]any{"resultType": "streams", "result": result}}
}

var metricGrouping = regexp.MustCompile(`^sum by \(([a-z0-9_, ]+)\) `)

// counts answers a metric query as Loki does, one series per distinct value of the labels it groups by, over every
// line the store holds, whatever else the query asks.
func (s *fakeStore) counts(by []string, end string) map[string]any {
	series := map[string]map[string]string{}
	lines := map[string]int{}
	for _, st := range s.streams {
		metric := map[string]string{}
		for _, name := range by {
			if value := st.labels()[name]; value != "" {
				metric[name] = value
			}
		}
		key := fmt.Sprint(metric)
		series[key] = metric
		lines[key] += len(st.lines)
	}
	result := []map[string]any{}
	for key, metric := range series {
		result = append(result, map[string]any{"metric": metric, "values": [][2]any{{json.Number(end), strconv.Itoa(lines[key])}}})
	}
	return map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": result}}
}

func (s *fakeStore) received() []url.Values {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]url.Values(nil), s.queries...)
}

func (s *fakeStore) onlyQuery(t *testing.T) url.Values {
	t.Helper()
	got := s.received()
	require.Len(t, got, 1, "the store received %d queries; want one", len(got))
	return got[0]
}

func logsRequest(store *fakeStore, filters contract.LogsFilters) contract.Desired {
	return contract.Desired{
		Identity: contract.Identity{SubscriptionID: clusterSub, OrgID: ownOrg, AppID: "app_cluster"},
		Bindings: map[string]map[string]string{
			operator.LogStoreRequirement: {"otlpLogsEndpoint": store.URL + "/otlp/v1/logs"},
		},
		Secrets: map[string]map[string]string{
			"lease:" + operator.LogStoreRequirement: {
				"queryUrl":    store.URL + queryPath,
				"tokenHeader": "X-TOKEN",
				"token":       fixtureReadToken,
			},
		},
		LogsFilters: filters,
	}
}

func hosting(apps ...operator.HostedApp) func(context.Context, contract.Desired) ([]operator.HostedApp, error) {
	return func(context.Context, contract.Desired) ([]operator.HostedApp, error) { return apps, nil }
}

func readerFor(store *fakeStore, apps ...operator.HostedApp) operator.LogsReader {
	return operator.LogsReader{
		Client:     store.Client(),
		Now:        func() time.Time { return logsNow },
		HostedApps: hosting(apps...),
	}
}

var (
	ownShop    = operator.HostedApp{Namespace: "app-shop", OrgID: ownOrg}
	secondShop = operator.HostedApp{Namespace: "app-rival", OrgID: secondOrg}
)

// parsedQuery is a LogQL query read back: the stream selector's matchers, each as its operator and unquoted value, the
// namespaces its namespace matcher admits, "" standing for a node's own lines, its label filters and its line filter.
type parsedQuery struct {
	selector   map[string]string
	namespaces []string
	labels     map[string]string
	contains   *string
}

// parsedCount is a values query read back: the labels it groups by, the range it counts over and the lines it counts.
type parsedCount struct {
	by    []string
	span  string
	lines parsedQuery
}

const quoted = `"(?:[^"\\]|\\.)*"`

var (
	queryForm   = regexp.MustCompile(`^\{((?:[a-z0-9_]+=~?` + quoted + `)(?:, [a-z0-9_]+=~?` + quoted + `)*)\}((?: \| [a-z0-9_]+=` + quoted + `)*)(?: \|= (` + quoted + `))?$`)
	matcher     = regexp.MustCompile(`([a-z0-9_]+)(=~?)(` + quoted + `)`)
	labelFilter = regexp.MustCompile(` \| ([a-z0-9_]+)=(` + quoted + `)`)
	countForm   = regexp.MustCompile(`^sum by \(([a-z0-9_, ]+)\) \(count_over_time\((.+) \[([0-9]+ms)\]\)\)$`)
)

func parseQuery(t *testing.T, query string) parsedQuery {
	t.Helper()
	m := queryForm.FindStringSubmatch(query)
	require.NotNil(t, m, "the query %q is not a stream selector, label filters and one line filter", query)
	p := parsedQuery{selector: map[string]string{}, labels: map[string]string{}}
	for _, s := range matcher.FindAllStringSubmatch(m[1], -1) {
		value, err := strconv.Unquote(s[3])
		require.NoError(t, err, "the matcher %q of %q", s[0], query)
		p.selector[s[1]] = s[2] + value
		if s[1] == "k8s_namespace_name" {
			p.namespaces = strings.Split(value, "|")
		}
	}
	for _, f := range labelFilter.FindAllStringSubmatch(m[2], -1) {
		value, err := strconv.Unquote(f[2])
		require.NoError(t, err, "the label filter %q of %q", f[0], query)
		p.labels[f[1]] = value
	}
	if m[3] != "" {
		text, err := strconv.Unquote(m[3])
		require.NoError(t, err, "the line filter of %q", query)
		p.contains = &text
	}
	return p
}

func parseCount(t *testing.T, query string) parsedCount {
	t.Helper()
	m := countForm.FindStringSubmatch(query)
	require.NotNil(t, m, "the query %q is not a count of lines grouped by labels", query)
	return parsedCount{by: strings.Split(m[1], ", "), span: m[3], lines: parseQuery(t, m[2])}
}

func nanos(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }

func ptr(s string) *string { return &s }

func TestLogsReader_ACockpitBoundClusterAnswersThatPodsLinesNewestFirstWithinTheLimit(t *testing.T) {
	store := newFakeStore(t,
		storeStream{namespace: "app-shop", pod: "web-7d9", subscription: clusterSub, lines: []storeLine{
			{logsNow.Add(-4 * time.Minute), "GET /cart 200"},
			{logsNow.Add(-2 * time.Minute), "GET /cart 500"},
		}},
		storeStream{namespace: "app-shop", pod: "web-7d9", subscription: clusterSub, lines: []storeLine{
			{logsNow.Add(-3 * time.Minute), "db timeout"},
			{logsNow.Add(-1 * time.Minute), "retrying db"},
		}},
	)
	filters := contract.LogsFilters{Pod: "web-7d9", Limit: 3}

	lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, filters))

	require.NoError(t, err)
	assert.Equal(t, []string{
		"2026-11-30T11:59:00Z app-shop/web-7d9 retrying db",
		"2026-11-30T11:58:00Z app-shop/web-7d9 GET /cart 500",
		"2026-11-30T11:57:00Z app-shop/web-7d9 db timeout",
	}, lines, "the three newest lines across both streams, newest first")
	got := store.onlyQuery(t)
	assert.Equal(t, "3", got.Get("limit"), "the limit the request names")
	assert.Equal(t, "backward", got.Get("direction"), "the store returns the newest lines first")
	assert.Equal(t, "web-7d9", parseQuery(t, got.Get("query")).labels["k8s_pod_name"], "the pod filter in %q", got.Get("query"))
	assert.Equal(t, fixtureReadToken, store.headers[0].Get("X-TOKEN"), "the read token goes in the header the lease names")
}

func TestLogsReader_EachFilterBecomesPartOfTheQuery(t *testing.T) {
	since := logsNow.Add(-6 * time.Hour)
	until := logsNow.Add(-5 * time.Hour)
	lastQuarterHour := logsNow.Add(-15 * time.Minute)
	cases := []struct {
		name           string
		filters        contract.LogsFilters
		wantNamespaces []string
		wantPod        string
		wantNode       string
		wantNodeLines  bool
		wantContains   *string
		wantStart      time.Time
		wantEnd        time.Time
		wantLimit      string
	}{
		{name: "a request naming no filter reads the last 15 minutes, up to 1,000 lines, of every namespace it may see and of the nodes", wantNodeLines: true},
		{name: "a namespace of the org's own app narrows the selector to that namespace", filters: contract.LogsFilters{Namespace: "app-shop"}, wantNamespaces: []string{"app-shop"}},
		{name: "a pod becomes an exact match on the pod label and reads no node line", filters: contract.LogsFilters{Pod: "web-7d9.part"}, wantPod: "web-7d9.part"},
		{name: "a node becomes an exact match on the node label, keeping its pods' lines and its own", filters: contract.LogsFilters{Node: "cp-1.fsn1"}, wantNode: "cp-1.fsn1", wantNodeLines: true},
		{name: "a node beside a namespace keeps that namespace's pods on the node", filters: contract.LogsFilters{Node: "cp-1", Namespace: "app-shop"}, wantNode: "cp-1", wantNamespaces: []string{"app-shop"}},
		{name: "contains becomes a line filter", filters: contract.LogsFilters{Contains: `timeout "db"`}, wantContains: ptr(`timeout "db"`), wantNodeLines: true},
		{name: "since and until become the window's start and end", filters: contract.LogsFilters{Since: since, Until: until}, wantStart: since, wantEnd: until, wantNodeLines: true},
		{name: "a limit becomes the query's limit", filters: contract.LogsFilters{Limit: 25}, wantLimit: "25", wantNodeLines: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.wantStart, tc.wantEnd, tc.wantLimit = cmp.Or(tc.wantStart, lastQuarterHour), cmp.Or(tc.wantEnd, logsNow), cmp.Or(tc.wantLimit, "1000")
			store := newFakeStore(t)

			_, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, tc.filters))

			require.NoError(t, err)
			got := store.onlyQuery(t)
			q := parseQuery(t, got.Get("query"))
			assert.Equal(t, clusterSub, q.labels["mitstack_subscription_id"], "the query keys on the cluster subscription in %q", got.Get("query"))
			if tc.wantNamespaces != nil {
				assert.Equal(t, tc.wantNamespaces, q.namespaces, "the namespaces of %q", got.Get("query"))
			} else {
				assert.Subset(t, q.namespaces, []string{"kube-system", "mitstack-node", "app-shop"}, "the namespaces of %q", got.Get("query"))
			}
			assert.Equal(t, tc.wantPod, q.labels["k8s_pod_name"], "the pod of %q", got.Get("query"))
			assert.Equal(t, tc.wantNode, q.labels["k8s_node_name"], "the node of %q", got.Get("query"))
			assert.Equal(t, tc.wantNodeLines, slices.Contains(q.namespaces, ""), "whether %q admits a node's own lines, which carry no namespace", got.Get("query"))
			assert.Equal(t, tc.wantContains, q.contains, "the line filter of %q", got.Get("query"))
			assert.Equal(t, nanos(tc.wantStart), got.Get("start"), "the window's start")
			assert.Equal(t, nanos(tc.wantEnd), got.Get("end"), "the window's end")
			assert.Equal(t, tc.wantLimit, got.Get("limit"))
		})
	}
}

func TestLogsReader_AClusterBoundToNoCockpitAnswersNamingTheMissingBinding(t *testing.T) {
	store := newFakeStore(t)
	d := logsRequest(store, contract.LogsFilters{})
	d.Bindings = nil
	d.Secrets = nil

	lines, err := readerFor(store, ownShop).Read(context.Background(), d)

	assert.Nil(t, lines)
	assert.Equal(t, "logs-store-unbound", refusalClass(t, err))
	assert.Contains(t, err.Error(), operator.LogStoreRequirement, "the refusal names the binding the cluster lacks")
	assert.Empty(t, store.received(), "nothing is asked of a store the cluster is not bound to")
}

func TestLogsReader_RefusesALeaseItCannotReadWith(t *testing.T) {
	cases := []struct {
		name   string
		change func(lease map[string]string)
	}{
		{"a bound cluster whose request carries no read token", func(lease map[string]string) { clear(lease) }},
		{"a query address that is not https", func(lease map[string]string) {
			lease["queryUrl"] = strings.Replace(lease["queryUrl"], "https://", "http://", 1)
		}},
		{"a token header that is no header name", func(lease map[string]string) { lease["tokenHeader"] = "X-TOKEN: injected" }},
		{"an empty token", func(lease map[string]string) { lease["token"] = "" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeStore(t)
			d := logsRequest(store, contract.LogsFilters{})
			tc.change(d.Secrets["lease:"+operator.LogStoreRequirement])

			_, err := readerFor(store, ownShop).Read(context.Background(), d)

			assert.Equal(t, "logs-read-lease-unusable", refusalClass(t, err))
			assert.NotContains(t, err.Error(), fixtureReadToken)
			assert.Empty(t, store.received(), "nothing is asked with a lease the reader cannot use")
		})
	}
}

func TestLogsReader_ACockpitThatAnswersSlowlyAnswersNamingTheTimeoutBeforeTheEnginesDeadline(t *testing.T) {
	store := newFakeStore(t)
	store.hangs = true
	reader := readerFor(store, ownShop)
	reader.Timeout = 50 * time.Millisecond

	_, err := reader.Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "did not answer within 50ms")
	assert.ErrorIs(t, err, context.DeadlineExceeded, "the caller can tell a timeout from a refusal")
	assert.Less(t, operator.DefaultLogsQueryTimeout, 10*time.Second, "a reader given no timeout answers before the engine's 10-second deadline")
}

func TestLogsReader_BlockRecordsThatAnswerSlowlyCountAgainstTheSameTimeout(t *testing.T) {
	store := newFakeStore(t)
	reader := readerFor(store)
	reader.Timeout = 50 * time.Millisecond
	reader.HostedApps = func(ctx context.Context, _ contract.Desired) ([]operator.HostedApp, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	done := make(chan error, 1)

	go func() {
		_, err := reader.Read(context.Background(), logsRequest(store, contract.LogsFilters{}))
		done <- err
	}()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(5 * time.Second):
		t.Fatal("Read waited on the block's records past its 50ms timeout")
	}
	assert.Empty(t, store.received(), "no query is sent once the time is spent")
}

func TestLogsReader_ARequestEndingBeforeTheStoreAnswersIsNotBlamedOnTheStore(t *testing.T) {
	store := newFakeStore(t)
	store.hangs = true
	reader := readerFor(store, ownShop)
	reader.Timeout = 5 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := reader.Read(ctx, logsRequest(store, contract.LogsFilters{}))

	require.Error(t, err)
	assert.NotContains(t, err.Error(), "did not answer within 5s", "the request's own deadline ended the read")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestLogsReader_AStoreStallingMidAnswerNamesTheTimeoutAndOnlyTheReadersOwnIsTheStores(t *testing.T) {
	for name, tc := range map[string]struct {
		readerTimeout, callerTimeout time.Duration
		wantStore                    bool
	}{
		"the reader's own timeout": {50 * time.Millisecond, time.Minute, true},
		"the caller's deadline":    {5 * time.Second, 50 * time.Millisecond, false},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore(t)
			store.stalls = true
			reader := readerFor(store, ownShop)
			reader.Timeout = tc.readerTimeout
			ctx, cancel := context.WithTimeout(context.Background(), tc.callerTimeout)
			defer cancel()

			_, err := reader.Read(ctx, logsRequest(store, contract.LogsFilters{}))

			require.Error(t, err)
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			var marked *handler.StoreFailure
			assert.Equal(t, tc.wantStore, errors.As(err, &marked), "whether %q is marked as the store's failure", err)
			if tc.wantStore {
				assert.Contains(t, err.Error(), "did not answer within 50ms; narrow the window or the filters and retry")
			}
		})
	}
}

func TestLogsReader_AStoreAnswerTheReaderCannotUseIsAnErrorNamingWhatIsWrong(t *testing.T) {
	answer := func(resultType, labels, row string) string {
		return `{"data":{"resultType":"` + resultType + `","result":[{"stream":{` + labels + `},"values":[` + row + `]}]}}`
	}
	const labels, row = `"k8s_namespace_name":"app-shop","mitstack_subscription_id":"sub_9"`, `["1700000000000000000","a line"]`
	cases := []struct{ name, raw, want string }{
		{"a stream with no subscription label", answer("streams", `"k8s_namespace_name":"app-shop"`, row), "mitstack_subscription_id"},
		{"a line with no text", answer("streams", labels, `["1700000000000000000"]`), "values"},
		{"a result type of ten thousand bytes", answer(strings.Repeat("m", 10000), labels, row), "streams"},
		{"a timestamp of ten thousand bytes", answer("streams", labels, `["`+strings.Repeat("9", 10000)+`","a line"]`), "nanoseconds"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeStore(t)
			store.raw = tc.raw

			lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

			assert.Nil(t, lines, "an answer the reader cannot use is no empty answer")
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
			assert.Less(t, len(err.Error()), 1000, "the store's own text is cut before it reaches an error")
		})
	}
}

func TestLogsReader_ALineCarryingStructuredMetadataAnswersItsText(t *testing.T) {
	store := newFakeStore(t)
	store.raw = `{"data":{"resultType":"streams","result":[{"stream":{"k8s_namespace_name":"app-shop","k8s_pod_name":"web-1","mitstack_subscription_id":"sub_9"},"values":[["` +
		nanos(logsNow.Add(-time.Minute)) + `","order placed",{"trace_id":"4bf92f35"}]]}]}}`

	lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.NoError(t, err)
	assert.Equal(t, []string{"2026-11-30T11:59:00Z app-shop/web-1 order placed"}, lines)
}

func TestLogsReader_ACockpitThatRefusesTheReadTokenAnswersNamingTheRefusalWithNoTokenInIt(t *testing.T) {
	var logged bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(previous) })
	straddlingTheCut := strings.Repeat("x", 190) + fixtureReadToken + " echoed back"
	cases := []struct {
		status int
		body   string
	}{{http.StatusUnauthorized, "invalid token " + fixtureReadToken}, {http.StatusUnauthorized, straddlingTheCut}, {http.StatusInternalServerError, straddlingTheCut}}
	for _, tc := range cases {
		store := newFakeStore(t)
		store.status, store.body = tc.status, tc.body

		lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

		assert.Nil(t, lines)
		require.Error(t, err)
		assert.Contains(t, err.Error(), strconv.Itoa(tc.status))
		assert.NotContains(t, err.Error(), fixtureReadToken[:10], "the refusal carries no part of the token, even one its cut splits, given %q", tc.body)
		if tc.status == http.StatusUnauthorized {
			assert.Equal(t, "logs-read-refused", refusalClass(t, err))
		}
	}
	assert.NotContains(t, logged.String(), fixtureReadToken[:10], "no log line carries the token")
}

func TestLogsReader_ALineHoldingTheReadTokenAnswersWithTheTokenMasked(t *testing.T) {
	const otherSecret = "hcloud-api-token-81c3e0d2"
	for name, secret := range map[string]string{"the read token": fixtureReadToken, "another request secret": otherSecret} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore(t, storeStream{namespace: "app-shop", pod: "web-7d9", subscription: clusterSub, lines: []storeLine{
				{logsNow.Add(-time.Minute), "auth header token=" + secret},
			}})
			request := logsRequest(store, contract.LogsFilters{})
			request.Secrets["hetzner"] = map[string]string{"token": otherSecret}

			lines, err := readerFor(store, ownShop).Read(context.Background(), request)

			require.NoError(t, err)
			require.Len(t, lines, 1)
			assert.NotContains(t, lines[0], secret, "the reader masks every request secret before it measures the answer")
			assert.Contains(t, lines[0], "auth header token=", "the rest of the line stays")
		})
	}
}

func TestLogsReader_ASharedClusterAnswersNoLineOfASecondOrgsApp(t *testing.T) {
	everyLine := []storeStream{
		{namespace: "kube-system", pod: "coredns-1", subscription: clusterSub, lines: []storeLine{{logsNow.Add(-4 * time.Minute), "coredns ready"}}},
		{namespace: "app-shop", pod: "web-1", subscription: clusterSub, lines: []storeLine{{logsNow.Add(-3 * time.Minute), "own app line"}}},
		{namespace: "app-rival", pod: "web-2", subscription: clusterSub, lines: []storeLine{{logsNow.Add(-2 * time.Minute), "second org's line"}}},
		{namespace: "app-shop", pod: "web-1", subscription: "sub_other_cluster", lines: []storeLine{{logsNow.Add(-1 * time.Minute), "another cluster's line"}}},
	}

	t.Run("a request naming the second org's namespace returns no line and asks the store nothing", func(t *testing.T) {
		store := newFakeStore(t, everyLine...)
		filters := contract.LogsFilters{Namespace: "app-rival"}

		lines, err := readerFor(store, ownShop, secondShop).Read(context.Background(), logsRequest(store, filters))

		require.NoError(t, err)
		assert.Empty(t, lines)
		assert.Empty(t, store.received())
	})

	t.Run("a request naming no namespace selects the system and own namespaces alone, and drops any other line the store returns", func(t *testing.T) {
		store := newFakeStore(t, everyLine...)

		lines, err := readerFor(store, ownShop, secondShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

		require.NoError(t, err)
		assert.Equal(t, []string{
			"2026-11-30T11:57:00Z app-shop/web-1 own app line",
			"2026-11-30T11:56:00Z kube-system/coredns-1 coredns ready",
		}, lines)
		q := parseQuery(t, store.onlyQuery(t).Get("query"))
		assert.Contains(t, q.namespaces, "app-shop")
		assert.NotContains(t, q.namespaces, "app-rival")
	})

	t.Run("a cluster whose block keeps no hosted-app records answers the system namespaces and the node lines alone", func(t *testing.T) {
		store := newFakeStore(t, everyLine...)
		reader := readerFor(store)
		reader.HostedApps = nil

		lines, err := reader.Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

		require.NoError(t, err)
		assert.Equal(t, []string{"2026-11-30T11:56:00Z kube-system/coredns-1 coredns ready"}, lines)
		q := parseQuery(t, store.onlyQuery(t).Get("query"))
		assert.ElementsMatch(t, append(slices.Clone(operator.SystemNamespaces), ""), q.namespaces)
	})
}

func TestLogsReader_AHostileContainsValueMatchesAsTextAndWidensNothing(t *testing.T) {
	hostile := []string{
		`"} or {namespace=~".+`,
		`\" |~ ".*`,
		`ends in a backslash \`,
		"`raw` and | pipes {}",
	}
	for _, text := range hostile {
		t.Run(text, func(t *testing.T) {
			store := newFakeStore(t)

			_, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{Contains: text}))

			require.NoError(t, err)
			q := parseQuery(t, store.onlyQuery(t).Get("query"))
			require.NotNil(t, q.contains)
			assert.Equal(t, text, *q.contains, "the line filter unquotes to the text as written")
			assert.Equal(t, map[string]string{"mitstack_subscription_id": clusterSub}, q.labels, "no label filter was added")
			assert.NotContains(t, q.namespaces, "app-rival")
		})
	}
}

func TestLogsReader_RefusesAFilterOutsideItsBound(t *testing.T) {
	store := newFakeStore(t)

	_, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{Namespace: "App_Shop"}))

	assert.Equal(t, "invalid-filter", refusalClass(t, err))
	assert.Contains(t, err.Error(), "filters.namespace")
	assert.Empty(t, store.received())
}

func TestLogsReader_AStoreWithAnUntrustedCertificateIsRefused(t *testing.T) {
	store := newFakeStore(t)
	reader := readerFor(store, ownShop)
	reader.Client = nil

	_, err := reader.Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "certificate", "the default client verifies the store's certificate")
	assert.Empty(t, store.received(), "no query reaches a store whose certificate is not trusted")
}

func TestLogsReader_AStoreRedirectingTheReadIsNotFollowedSoTheTokenReachesNoOtherHost(t *testing.T) {
	elsewhere := newFakeStore(t)
	store := newFakeStore(t)
	store.redirect = elsewhere.URL

	_, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "307")
	assert.Empty(t, elsewhere.received(), "the redirect target got no request, so no token")
}

func TestLogsReader_AnAnswerLargerThanTheEngineReadsKeepsTheNewestLinesThatFit(t *testing.T) {
	big := strings.Repeat("x", 400<<10)
	store := newFakeStore(t, storeStream{namespace: "app-shop", pod: "web-1", subscription: clusterSub, lines: []storeLine{
		{logsNow.Add(-3 * time.Minute), "oldest " + big},
		{logsNow.Add(-2 * time.Minute), "middle " + big},
		{logsNow.Add(-1 * time.Minute), "newest " + big},
	}})

	lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.NoError(t, err)
	require.Len(t, lines, 2, "two lines of 400 KiB fit in the 1 MiB the engine reads, and a third does not")
	assert.True(t, strings.HasPrefix(lines[0], "2026-11-30T11:59:00Z app-shop/web-1 newest"), "got %.60q", lines[0])
	assert.True(t, strings.HasPrefix(lines[1], "2026-11-30T11:58:00Z app-shop/web-1 middle"), "got %.60q", lines[1])
	encoded, err := json.Marshal(map[string][]string{"lines": lines})
	require.NoError(t, err)
	assert.LessOrEqual(t, len(encoded), 1<<20, fmt.Sprintf("the answer is %d bytes", len(encoded)))
}

func TestLogsReader_ANewestLineLargerThanTheEngineReadsAnswersCutAndMarked(t *testing.T) {
	store := newFakeStore(t, storeStream{namespace: "app-shop", pod: "web-1", subscription: clusterSub, lines: []storeLine{
		{logsNow.Add(-2 * time.Minute), "older line"},
		{logsNow.Add(-1 * time.Minute), "huge " + strings.Repeat("é", 1<<20)},
	}})

	lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.NoError(t, err)
	require.Len(t, lines, 1, "the newest line fills the answer once cut")
	assert.True(t, strings.HasPrefix(lines[0], "2026-11-30T11:59:00Z app-shop/web-1 huge "), "got %.60q", lines[0])
	assert.True(t, strings.HasSuffix(lines[0], operator.CutLineMark), "got %q at the end", lines[0][len(lines[0])-40:])
	assert.True(t, utf8.ValidString(lines[0]), "the cut falls between characters")
	encoded, err := json.Marshal(map[string][]string{"lines": lines})
	require.NoError(t, err)
	assert.LessOrEqual(t, len(encoded)+1, 1<<20, fmt.Sprintf("the answer is %d bytes", len(encoded)+1))
}

func nodeLine(node, service, subscription string, at time.Duration, text string) storeStream {
	return storeStream{node: node, service: service, subscription: subscription, lines: []storeLine{{logsNow.Add(-at), text}}}
}

func TestLogsReader_AServiceAndNodeFilterAnswerOnlyThatNodesServiceLinesNewestFirst(t *testing.T) {
	store := newFakeStore(t,
		nodeLine("cp-1", "etcd", clusterSub, 3*time.Minute, "slow fdatasync"),
		nodeLine("cp-1", "etcd", clusterSub, 1*time.Minute, "elected leader"),
		nodeLine("cp-2", "etcd", clusterSub, 2*time.Minute, "cp-2 joined"),
		nodeLine("cp-3", "etcd", clusterSub, 2*time.Minute, "cp-3 joined"),
		nodeLine("cp-1", "kubelet", clusterSub, 2*time.Minute, "pod sandbox ready"),
		storeStream{namespace: "app-shop", pod: "web-1", node: "cp-1", subscription: clusterSub, lines: []storeLine{{logsNow.Add(-time.Minute), "GET / 200"}}},
	)

	lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{Service: "etcd", Node: "cp-1"}))

	require.NoError(t, err)
	assert.Equal(t, []string{
		"2026-11-30T11:59:00Z node/cp-1/etcd elected leader",
		"2026-11-30T11:57:00Z node/cp-1/etcd slow fdatasync",
	}, lines)
	q := parseQuery(t, store.onlyQuery(t).Get("query"))
	assert.Equal(t, map[string]string{"service_name": "=etcd", "k8s_namespace_name": "="}, q.selector, "the selector keeps the service's node lines alone")
	assert.Equal(t, map[string]string{"mitstack_subscription_id": clusterSub, "k8s_node_name": "cp-1"}, q.labels)
}

func TestLogsReader_ARequestNamingNoFilterAnswersTheNodesOwnLinesBesideThePods(t *testing.T) {
	store := newFakeStore(t,
		storeStream{namespace: "kube-system", pod: "coredns-1", node: "cp-1", subscription: clusterSub, lines: []storeLine{{logsNow.Add(-3 * time.Minute), "coredns ready"}}},
		nodeLine("cp-1", "etcd", clusterSub, 2*time.Minute, "elected leader"),
		nodeLine("cp-2", "kernel", clusterSub, 1*time.Minute, "kern: warning: [12.5]: eth0 link down"),
	)

	lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.NoError(t, err)
	assert.Equal(t, []string{
		"2026-11-30T11:59:00Z node/cp-2/kernel kern: warning: [12.5]: eth0 link down",
		"2026-11-30T11:58:00Z node/cp-1/etcd elected leader",
		"2026-11-30T11:57:00Z kube-system/coredns-1 coredns ready",
	}, lines)
}

func TestLogsReader_ALineWithNeitherANamespaceNorAServiceIsDropped(t *testing.T) {
	store := newFakeStore(t,
		nodeLine("cp-1", "", clusterSub, 2*time.Minute, "a line no one can place"),
		nodeLine("cp-1", "etcd", clusterSub, 1*time.Minute, "elected leader"),
	)

	lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.NoError(t, err)
	assert.Equal(t, []string{"2026-11-30T11:59:00Z node/cp-1/etcd elected leader"}, lines)
}

func TestLogsReader_ACockpitHoldingTwoSubscriptionsLinesAnswersOnlyTheRequestedSubscriptions(t *testing.T) {
	store := newFakeStore(t,
		nodeLine("cp-1", "etcd", clusterSub, 2*time.Minute, "own cluster's etcd"),
		nodeLine("cp-1", "etcd", "sub_other_cluster", 1*time.Minute, "another cluster's etcd"),
		storeStream{namespace: "kube-system", pod: "coredns-1", subscription: "sub_other_cluster", lines: []storeLine{{logsNow.Add(-time.Minute), "another cluster's coredns"}}},
	)

	lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.NoError(t, err)
	assert.Equal(t, []string{"2026-11-30T11:58:00Z node/cp-1/etcd own cluster's etcd"}, lines)
	assert.Equal(t, clusterSub, parseQuery(t, store.onlyQuery(t).Get("query")).labels["mitstack_subscription_id"])
}

func TestLogsReader_AServiceBesideANamespaceOrPodAnswersNoLineAndAsksTheStoreNothing(t *testing.T) {
	for name, filters := range map[string]contract.LogsFilters{
		"a namespace": {Service: "etcd", Namespace: "kube-system"},
		"a pod":       {Service: "etcd", Pod: "coredns-1"},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore(t, nodeLine("cp-1", "etcd", clusterSub, time.Minute, "elected leader"))

			lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, filters))

			require.NoError(t, err)
			assert.Equal(t, []string{}, lines, "a node service runs in no pod or namespace")
			assert.Empty(t, store.received())
		})
	}
}

func TestLogsReader_AWindowInWhichTheClusterWroteNothingAnswersZeroLines(t *testing.T) {
	store := newFakeStore(t)

	lines, err := readerFor(store, ownShop).Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

	require.NoError(t, err)
	assert.Equal(t, []string{}, lines, "an empty window is an answer of no lines, not a failure")
}

func TestLogsReader_AFailureOfTheStoreIsMarkedAsTheStoresAndAFailureBeforeItIsNot(t *testing.T) {
	cases := []struct {
		name      string
		values    bool
		arrange   func(store *fakeStore, reader *operator.LogsReader, d *contract.Desired)
		wantStore bool
	}{
		{"a store that does not answer in time", false, func(s *fakeStore, r *operator.LogsReader, _ *contract.Desired) {
			s.hangs, r.Timeout = true, 50*time.Millisecond
		}, true},
		{"a store refusing the read token", false, func(s *fakeStore, _ *operator.LogsReader, _ *contract.Desired) {
			s.status, s.body = http.StatusUnauthorized, "no"
		}, true},
		{"a store failing the query", false, func(s *fakeStore, _ *operator.LogsReader, _ *contract.Desired) {
			s.status, s.body = http.StatusInternalServerError, "busy"
		}, true},
		{"a store answering what is no query answer", false, func(s *fakeStore, _ *operator.LogsReader, _ *contract.Desired) { s.raw = "not json" }, true},
		{"a store whose certificate is not trusted", false, func(_ *fakeStore, r *operator.LogsReader, _ *contract.Desired) { r.Client = nil }, true},
		{"a values read whose store fails the query", true, func(s *fakeStore, _ *operator.LogsReader, _ *contract.Desired) {
			s.status, s.body = http.StatusInternalServerError, "busy"
		}, true},
		{"a lease the reader cannot use", false, func(_ *fakeStore, _ *operator.LogsReader, d *contract.Desired) { d.Secrets = nil }, false},
		{"block records that cannot be read", false, func(_ *fakeStore, r *operator.LogsReader, _ *contract.Desired) {
			r.HostedApps = func(context.Context, contract.Desired) ([]operator.HostedApp, error) {
				return nil, errors.New("records down")
			}
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeStore(t)
			reader, d := readerFor(store, ownShop), logsRequest(store, contract.LogsFilters{})
			tc.arrange(store, &reader, &d)
			read := reader.Read
			if tc.values {
				d.LogValues = contract.LogValuesNode
				read = reader.Values
			}

			_, err := read(context.Background(), d)

			require.Error(t, err)
			var marked *handler.StoreFailure
			assert.Equal(t, tc.wantStore, errors.As(err, &marked), "whether %q is marked as the store's failure", err)
		})
	}
}

func valuesRequest(store *fakeStore, of string, filters contract.LogsFilters) contract.Desired {
	d := logsRequest(store, filters)
	d.LogValues = of
	return d
}

func TestLogsReader_ValuesAnswerTheNodesOrServicesTheSubscriptionsVisibleLinesNameInTheWindow(t *testing.T) {
	held := []storeStream{
		{namespace: "app-shop", pod: "web-1", node: "cp-1", service: "shop-web", subscription: clusterSub, lines: []storeLine{{logsNow.Add(-time.Minute), "GET / 200"}}},
		nodeLine("cp-1", "etcd", clusterSub, time.Minute, "elected leader"),
		nodeLine("cp-2", "etcd", clusterSub, time.Minute, "joined"),
		nodeLine("cp-3", "kernel", clusterSub, time.Minute, "kern: info: [1.0]: booted"),
		{namespace: "app-rival", pod: "web-2", node: "wk-4", subscription: clusterSub, lines: []storeLine{{logsNow.Add(-time.Minute), "second org's line"}}},
		nodeLine("cp-9", "machined", "sub_other_cluster", time.Minute, "another cluster's line"),
	}
	cases := []struct {
		of             string
		want           []string
		wantNamespaces []string
	}{
		{contract.LogValuesNode, []string{"cp-1", "cp-2", "cp-3"}, []string{"kube-system", "app-shop", ""}},
		{contract.LogValuesService, []string{"etcd", "kernel"}, []string{""}},
	}
	for _, tc := range cases {
		t.Run(tc.of, func(t *testing.T) {
			store := newFakeStore(t, held...)

			values, err := readerFor(store, ownShop, secondShop).Values(context.Background(), valuesRequest(store, tc.of, contract.LogsFilters{}))

			require.NoError(t, err)
			assert.ElementsMatch(t, tc.want, values)
			got := store.onlyQuery(t)
			count := parseCount(t, got.Get("query"))
			assert.Subset(t, count.by, []string{"mitstack_subscription_id", "k8s_namespace_name", "k8s_node_name", "service_name"}, "the count keeps what the reader checks each value against")
			assert.Subset(t, count.lines.namespaces, tc.wantNamespaces)
			assert.NotContains(t, count.lines.namespaces, "app-rival")
			assert.Equal(t, clusterSub, count.lines.labels["mitstack_subscription_id"])
			assert.Equal(t, "900000ms", count.span, "the count spans the default 15-minute window")
			assert.Equal(t, nanos(logsNow), got.Get("start"), "one count at the window's end")
			assert.Equal(t, nanos(logsNow), got.Get("end"))
			assert.Equal(t, "900000ms", got.Get("step"))
		})
	}
}

func TestLogsReader_ValuesRefuseAnyFilterButTheWindow(t *testing.T) {
	for name, filters := range map[string]contract.LogsFilters{
		"a namespace": {Namespace: "app-shop"},
		"a node":      {Node: "cp-1"},
		"contains":    {Contains: "timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore(t)

			_, err := readerFor(store, ownShop).Values(context.Background(), valuesRequest(store, contract.LogValuesService, filters))

			assert.Equal(t, "invalid-filter", refusalClass(t, err))
			assert.Empty(t, store.received())
		})
	}
}

func TestLogsReader_AValuesAnswerTheReaderCannotUseIsAnErrorNamingWhatIsWrong(t *testing.T) {
	store := newFakeStore(t)
	store.raw = `{"data":{"resultType":"streams","result":[]}}`

	values, err := readerFor(store, ownShop).Values(context.Background(), valuesRequest(store, contract.LogValuesNode, contract.LogsFilters{}))

	assert.Nil(t, values)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "matrix")
}

type fakeReports map[string][]observe.NodeReport

func (f fakeReports) NewestNodeReports(_ context.Context, _ contract.Desired, subscriptionID string, _ int) ([]observe.NodeReport, error) {
	return f[subscriptionID], nil
}

var clusterRequest = contract.Desired{Identity: contract.Identity{SubscriptionID: clusterSub, OrgID: ownOrg}}

func TestReportedHostedApps_AreTheNamespacesTheClustersNewestReportLabelsWithASubscriptionAndNoneBeforeItReports(t *testing.T) {
	labelled := `{"subscriptionResources":[{"kind":"namespace","name":"app-shop","subscription":"sub_slice"},{"kind":"namespace","name":"app-bare","subscription":null},` +
		`{"kind":"namespace","name":"app-blank","subscription":""},{"namespace":"app-shop","kind":"serviceaccount","name":"app-worker","subscription":"sub_slice"}]}`
	retired := receivedAt(1, `{"subscriptionResources":[{"kind":"namespace","name":"app-retired","subscription":"sub_gone"}]}`)

	apps, err := operator.ReportedHostedApps(fakeReports{clusterSub: {retired, receivedAt(2, labelled)}})(context.Background(), clusterRequest)
	require.NoError(t, err)
	assert.Equal(t, []operator.HostedApp{ownShop}, apps, "the requesting org's, from the newest report alone")
	none, err := operator.ReportedHostedApps(fakeReports{"sub_other": {receivedAt(3, labelled)}})(context.Background(), clusterRequest)
	require.NoError(t, err)
	assert.Nil(t, none, "a cluster that sent no report hosts no app, whatever another cluster reports")
}

func TestReportedHostedApps_AReportItCannotReadIsAnErrorWithNoTokenInIt(t *testing.T) {
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, fixtureReadToken, http.StatusInternalServerError)
	}))
	t.Cleanup(platform.Close)
	ctx := events.WithEnvelope(context.Background(), events.Envelope{Callback: &events.Callback{URL: platform.URL + "/v1/webhooks/operator-events", Token: fixtureReadToken}})
	for _, reports := range []observe.NewestNodeReportsAPI{observe.NodeReportsClient{HTTPClient: platform.Client()}, fakeReports{clusterSub: {receivedAt(1, "not json")}}} {
		_, err := operator.ReportedHostedApps(reports)(ctx, clusterRequest)
		require.Error(t, err, "%T", reports)
		assert.NotContains(t, err.Error(), fixtureReadToken)
	}
}
