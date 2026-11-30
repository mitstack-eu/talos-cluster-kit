package operator_test

// A cluster's logs request is answered from the Cockpit it is bound to, through the read token leased for it.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/mitstack-eu/block-kit/contract"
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

// storeStream is one stream the fake store answers with, labelled as the Collector labels a line.
type storeStream struct {
	namespace, pod, subscription string
	lines                        []storeLine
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
	status, body, hangs, redirect, raw := s.status, s.body, s.hangs, s.redirect, s.raw
	s.mu.Unlock()

	if r.Method != http.MethodGet || r.URL.Path != queryPath {
		http.Error(w, "not the query_range API", http.StatusNotFound)
		return
	}
	if redirect != "" {
		http.Redirect(w, r, redirect+queryPath, http.StatusTemporaryRedirect)
		return
	}
	if hangs {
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
	_ = json.NewEncoder(w).Encode(s.answer())
}

func (s *fakeStore) answer() map[string]any {
	result := make([]map[string]any, 0, len(s.streams))
	for _, st := range s.streams {
		values := make([][2]string, 0, len(st.lines))
		for _, l := range st.lines {
			values = append(values, [2]string{strconv.FormatInt(l.at.UnixNano(), 10), l.text})
		}
		labels := map[string]string{"k8s_namespace_name": st.namespace, "k8s_pod_name": st.pod, "mitstack_subscription_id": st.subscription}
		result = append(result, map[string]any{"stream": labels, "values": values})
	}
	return map[string]any{"status": "success", "data": map[string]any{"resultType": "streams", "result": result}}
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

type parsedQuery struct {
	namespaces []string
	labels     map[string]string
	contains   *string
}

const quoted = `"(?:[^"\\]|\\.)*"`

var (
	queryForm   = regexp.MustCompile(`^\{k8s_namespace_name(?:=~|=)(` + quoted + `)\}((?: \| [a-z0-9_]+=` + quoted + `)*)(?: \|= (` + quoted + `))?$`)
	labelFilter = regexp.MustCompile(` \| ([a-z0-9_]+)=(` + quoted + `)`)
)

func parseQuery(t *testing.T, query string) parsedQuery {
	t.Helper()
	m := queryForm.FindStringSubmatch(query)
	require.NotNil(t, m, "the query %q is not a namespace selector, label filters and one line filter", query)
	namespaces, err := strconv.Unquote(m[1])
	require.NoError(t, err, "the namespace matcher of %q", query)
	p := parsedQuery{namespaces: strings.Split(namespaces, "|"), labels: map[string]string{}}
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
		wantContains   *string
		wantStart      time.Time
		wantEnd        time.Time
		wantLimit      string
	}{
		{name: "a request naming no filter reads the last 15 minutes, up to 1,000 lines, of every namespace it may see"},
		{name: "a namespace of the org's own app narrows the selector to that namespace", filters: contract.LogsFilters{Namespace: "app-shop"}, wantNamespaces: []string{"app-shop"}},
		{name: "a pod becomes an exact match on the pod label", filters: contract.LogsFilters{Pod: "web-7d9.part"}, wantPod: "web-7d9.part"},
		{name: "contains becomes a line filter", filters: contract.LogsFilters{Contains: `timeout "db"`}, wantContains: ptr(`timeout "db"`)},
		{name: "since and until become the window's start and end", filters: contract.LogsFilters{Since: since, Until: until}, wantStart: since, wantEnd: until},
		{name: "a limit becomes the query's limit", filters: contract.LogsFilters{Limit: 25}, wantLimit: "25"},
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

func TestLogsReader_AStoreAnswerTheReaderCannotUseIsAnErrorNamingWhatIsWrong(t *testing.T) {
	answer := func(resultType, labels, row string) string {
		return `{"data":{"resultType":"` + resultType + `","result":[{"stream":{` + labels + `},"values":[` + row + `]}]}}`
	}
	const labels, row = `"k8s_namespace_name":"app-shop","mitstack_subscription_id":"sub_9"`, `["1700000000000000000","a line"]`
	cases := []struct{ name, raw, want string }{
		{"a stream with no subscription label", answer("streams", `"k8s_namespace_name":"app-shop"`, row), "mitstack_subscription_id"},
		{"a stream with no namespace label", answer("streams", `"mitstack_subscription_id":"sub_9"`, row), "k8s_namespace_name"},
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

	t.Run("a cluster whose block keeps no hosted-app records answers the system namespaces alone", func(t *testing.T) {
		store := newFakeStore(t, everyLine...)
		reader := readerFor(store)
		reader.HostedApps = nil

		lines, err := reader.Read(context.Background(), logsRequest(store, contract.LogsFilters{}))

		require.NoError(t, err)
		assert.Equal(t, []string{"2026-11-30T11:56:00Z kube-system/coredns-1 coredns ready"}, lines)
		q := parseQuery(t, store.onlyQuery(t).Get("query"))
		assert.ElementsMatch(t, operator.SystemNamespaces, q.namespaces)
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

type fakeReports map[string][]observe.NodeReport

func (f fakeReports) NewestNodeReports(_ context.Context, _ contract.Desired, subscriptionID string, _ int) ([]observe.NodeReport, error) {
	return f[subscriptionID], nil
}

var clusterRequest = contract.Desired{Identity: contract.Identity{SubscriptionID: clusterSub, OrgID: ownOrg}}

func TestReportedHostedApps_AreTheNamespacesTheClustersNewestReportLabelsWithASubscriptionAndNoneBeforeItReports(t *testing.T) {
	labelled := `{"subscriptionResources":[{"kind":"namespace","name":"app-shop","subscription":"sub_slice"},{"kind":"namespace","name":"app-bare","subscription":null},` +
		`{"kind":"namespace","name":"app-blank","subscription":""},{"namespace":"app-shop","kind":"serviceaccount","name":"app-worker","subscription":"sub_slice"}]}`
	retired := receivedAt(1, `{"subscriptionResources":[{"kind":"namespace","name":"app-retired","subscription":"sub_gone"}]}`)

	apps, err := operator.ReportedHostedApps(fakeReports{clusterSub: {receivedAt(2, labelled), retired}})(context.Background(), clusterRequest)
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
