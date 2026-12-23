package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/bounded"
	"github.com/mitstack-eu/block-kit/helpers/safe"
	"github.com/mitstack-eu/block-kit/webhook"
)

// LogStoreRequirement is the requirement a cluster binds the Cockpit it ships its logs to through, and "lease:" plus it
// names the read token's credential in a logs request.
const LogStoreRequirement = "scaleway.cockpit"

// DefaultLogsQueryTimeout leaves the reader time to answer inside the engine's 10-second deadline for a logs request.
const DefaultLogsQueryTimeout = 8 * time.Second

// CutLineMark ends a line cut to fit what the engine reads of an answer.
const CutLineMark = " [cut to fit the answer]"

var errReadTimedOut = errors.New("the logs read's own timeout passed")

const (
	// maxLogsAnswerBytes is what the engine reads of a block's logs answer.
	maxLogsAnswerBytes = 1 << 20
	// answerEnvelopeBytes is the handler's {"lines":[]} around the lines, with its closing newline.
	answerEnvelopeBytes = len(`{"lines":[]}`) + 1
	// maxStoreAnswerBytes bounds the memory one read takes, so a store answering more is refused, naming the bound.
	maxStoreAnswerBytes = 16 << 20
	maxRefusalTextBytes = 200
	maxStoreValueBytes  = 64
	maxNamespaceName    = 63
	maxPodName          = 253
	leaseSecretPrefix   = "lease:"

	namespaceLabel    = "k8s_namespace_name"
	podLabel          = "k8s_pod_name"
	nodeLabel         = "k8s_node_name"
	serviceLabel      = "service_name"
	subscriptionLabel = "mitstack_subscription_id"
)

// SystemNamespaces are the namespaces the kit installs its components in, whose lines every reader of the cluster's
// logs sees; an app's namespace is read only by the org a block's records tie it to.
var SystemNamespaces = []string{
	"argocd",
	"cert-manager",
	"cnpg-system",
	"external-secrets",
	"harbor",
	"istio-system",
	"kube-system",
	"kyverno",
	"local-path-storage",
	"mitstack-admission-probe",
	"mitstack-egress",
	"mitstack-mesh-probe",
	"mitstack-node",
	"mitstack-runners",
	"mitstack-service-probe",
	"mitstack-steady",
	"mitstack-telemetry",
	"mitstack-trust",
	"openbao",
	"traefik",
}

// kubernetesLabel is Kubernetes's shape for a namespace's name and for each part between the dots of a pod's.
const kubernetesLabel = `[a-z0-9]([-a-z0-9]*[a-z0-9])?`

var (
	headerName    = regexp.MustCompile(`^[A-Za-z0-9-]+$`)
	namespaceName = regexp.MustCompile(`^` + kubernetesLabel + `$`)
)

// ownFilters are the filters the reader applies beside the common ones, held to Kubernetes's rules for each name.
var ownFilters = []contract.ManifestLogFilter{
	{Name: "namespace", Pattern: kubernetesLabel, MaxLength: maxNamespaceName},
	{Name: "pod", Pattern: kubernetesLabel + `([.]` + kubernetesLabel + `)*`, MaxLength: maxPodName},
}

// HostedApp is one app a cluster hosts, as the cluster block's records tie its namespace to the org that owns it.
type HostedApp struct {
	Namespace string
	OrgID     string
}

// LogsReader answers a cluster's logs request from the Cockpit the cluster is bound to, with the read token the
// engine leased for that request; its Read is a handler.Config's SubscriptionLogs and its Values the SubscriptionLogValues.
type LogsReader struct {
	// HostedApps lists the apps the cluster hosts from the block's own records; nil answers the system namespaces alone.
	HostedApps func(ctx context.Context, d contract.Desired) ([]HostedApp, error)
	// Client is nil for one that verifies the store's certificate against the system's roots.
	Client *http.Client
	// Now is nil for the system clock, and Timeout zero for DefaultLogsQueryTimeout.
	Now     func() time.Time
	Timeout time.Duration
}

type storeLease struct {
	queryURL *url.URL
	header   string
	token    string
}

type logEntry struct {
	at                           time.Time
	subscription, namespace, pod string
	node, service                string
	text                         string
}

// Read answers the lines of d's cluster subscription that its filters ask for, newest first, from the namespaces the
// requesting org may see and, on a read naming no namespace or pod, from the cluster's nodes.
func (r LogsReader) Read(ctx context.Context, d contract.Desired) ([]string, error) {
	now := r.now()
	f, err := filtersOf(d, now)
	if err != nil {
		return nil, err
	}
	lease, err := leaseFor(d)
	if err != nil {
		return nil, err
	}
	secrets := d.SecretValues().All()

	ctx, cancel := context.WithTimeoutCause(ctx, r.timeout(), errReadTimedOut)
	defer cancel()
	visible, err := r.visibleNamespaces(ctx, d)
	if err != nil {
		return nil, err
	}
	namespaces, readable := narrowTo(visible, f.namespace)
	if !readable {
		// The answer matches an empty namespace's, so it reveals nothing of another org's namespaces.
		return []string{}, nil
	}
	if f.Service != "" && !readsNodeLines(f) {
		// A node runs a service outside any namespace or pod, so no line meets both filters.
		return []string{}, nil
	}

	since, until := f.Window(now)
	raw, err := r.fetch(ctx, lease, url.Values{
		"query":     {logQuery(namespaces, d.SubscriptionID, f)},
		"start":     {unixNanos(since)},
		"end":       {unixNanos(until)},
		"limit":     {strconv.Itoa(f.Lines())},
		"direction": {"backward"},
	}, secrets)
	if err != nil {
		return nil, err
	}
	entries, err := parseStoreAnswer(raw)
	if err != nil {
		return nil, handler.StoreFailed(err)
	}
	kept := keepVisible(entries, namespaces, d.SubscriptionID, f)
	slices.SortStableFunc(kept, func(a, b logEntry) int { return b.at.Compare(a.at) })
	return answerLines(kept, f.Lines(), secrets), nil
}

// Values answers the nodes or services, as d.LogValues names, that the lines Read could answer for d's cluster
// subscription name in the window, so a person picks a filter value that has lines.
func (r LogsReader) Values(ctx context.Context, d contract.Desired) ([]string, error) {
	now := r.now()
	f, err := filtersOf(d, now)
	if err != nil {
		return nil, err
	}
	label, err := valuesLabel(d.LogValues, f)
	if err != nil {
		return nil, err
	}
	lease, err := leaseFor(d)
	if err != nil {
		return nil, err
	}
	secrets := d.SecretValues().All()

	ctx, cancel := context.WithTimeoutCause(ctx, r.timeout(), errReadTimedOut)
	defer cancel()
	visible, err := r.visibleNamespaces(ctx, d)
	if err != nil {
		return nil, err
	}

	since, until := f.Window(now)
	// Loki refuses a step of zero, which a window shorter than a millisecond would give.
	span := max(until.Sub(since).Milliseconds(), 1)
	raw, err := r.fetch(ctx, lease, url.Values{
		"query": {valuesQuery(d.LogValues, visible, d.SubscriptionID, span)},
		"start": {unixNanos(until)},
		"end":   {unixNanos(until)},
		"step":  {fmt.Sprintf("%dms", span)},
	}, secrets)
	if err != nil {
		return nil, err
	}
	series, err := parseValuesAnswer(raw)
	if err != nil {
		return nil, handler.StoreFailed(err)
	}
	return valuesOf(series, d.LogValues, label, visible, d.SubscriptionID), nil
}

// readFilters are a request's common filters with the two of a cluster block's own that the reader applies.
type readFilters struct {
	contract.LogsFilters
	namespace, pod string
}

// filtersOf refuses a filter of the block's own the reader does not apply, since ignoring it would answer lines the
// person asked to leave out.
func filtersOf(d contract.Desired, now time.Time) (readFilters, error) {
	if err := d.LogsFilters.Check(now, webhook.ReplaySkew); err != nil {
		return readFilters{}, handler.Refuse("invalid-filter", "%v", err)
	}
	f := readFilters{LogsFilters: d.LogsFilters}
	own := d.LogsFilters.Own()
	for _, name := range slices.Sorted(maps.Keys(own)) {
		switch name {
		case "namespace":
			f.namespace = own[name]
		case "pod":
			f.pod = own[name]
		default:
			return readFilters{}, handler.Refuse("invalid-filter", "the cluster's logs cannot be narrowed by %q", "filters."+name)
		}
	}
	// Own leaves out a filter that is not text, and block-kit's handler refuses one only for a block that declares filters.
	if err := d.LogsFilters.CheckOwn(ownFilters); err != nil {
		return readFilters{}, handler.Refuse("invalid-filter", "%v", err)
	}
	return f, nil
}

func valuesLabel(of string, f readFilters) (string, error) {
	if f.namespace != "" || f.pod != "" || f.Node != "" || f.Service != "" || f.Contains != "" || f.Limit != 0 {
		return "", handler.Refuse("invalid-filter", "a log-values request takes no filter but since and until")
	}
	switch of {
	case contract.LogValuesNode:
		return nodeLabel, nil
	case contract.LogValuesService:
		return serviceLabel, nil
	}
	return "", handler.Refuse("invalid-filter", "a log-values request names %s or %s as the filter whose values it lists",
		contract.LogValuesNode, contract.LogValuesService)
}

func leaseFor(d contract.Desired) (storeLease, error) {
	if _, bound := d.Bindings[LogStoreRequirement]; !bound {
		return storeLease{}, handler.Refuse("logs-store-unbound",
			"the cluster keeps no logs mitstack can read: it is bound to no %s, so its lines stay on its nodes; bind the app to a Cockpit to read them here",
			LogStoreRequirement)
	}
	return readLease(d.Secrets[leaseSecretPrefix+LogStoreRequirement])
}

// readsNodeLines is whether a read admits a node's own lines, which carry no namespace or pod.
func readsNodeLines(f readFilters) bool {
	return f.namespace == "" && f.pod == ""
}

func unixNanos(t time.Time) string {
	return strconv.FormatInt(t.UnixNano(), 10)
}

func (r LogsReader) now() time.Time {
	if r.Now == nil {
		return time.Now()
	}
	return r.Now()
}

func (r LogsReader) timeout() time.Duration {
	if r.Timeout == 0 {
		return DefaultLogsQueryTimeout
	}
	return r.Timeout
}

// client never follows a redirect, since it would carry the token's header to whatever host the store names.
func (r LogsReader) client() *http.Client {
	c := http.Client{}
	if r.Client != nil {
		c = *r.Client
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &c
}

func readLease(credential map[string]string) (storeLease, error) {
	if len(credential) == 0 {
		return storeLease{}, unusableLease("the logs request carries no read token leased from the bound %s, so mitstack could not lease one; retry the read", LogStoreRequirement)
	}
	queryURL, err := url.Parse(credential["queryUrl"])
	if err != nil || queryURL.Scheme != "https" || queryURL.Host == "" || queryURL.User != nil {
		return storeLease{}, unusableLease("the read lease's queryUrl is not an https address with no credentials in it")
	}
	if !headerName.MatchString(credential["tokenHeader"]) {
		return storeLease{}, unusableLease("the read lease's tokenHeader is not an HTTP header name")
	}
	if credential["token"] == "" {
		return storeLease{}, unusableLease("the read lease's token is empty")
	}
	return storeLease{queryURL: queryURL, header: credential["tokenHeader"], token: credential["token"]}, nil
}

func unusableLease(format string, args ...any) error {
	return handler.Refuse("logs-read-lease-unusable", format, args...)
}

// visibleNamespaces skips a record with no org or a malformed namespace, so a bad record hides an app rather than
// showing it to every org.
func (r LogsReader) visibleNamespaces(ctx context.Context, d contract.Desired) ([]string, error) {
	namespaces := slices.Clone(SystemNamespaces)
	if r.HostedApps == nil {
		return namespaces, nil
	}
	apps, err := r.HostedApps(ctx, d)
	if err != nil {
		return nil, fmt.Errorf("reading the apps the cluster hosts: %w", err)
	}
	for _, app := range apps {
		if app.OrgID == "" || app.OrgID != d.OrgID || !isNamespaceName(app.Namespace) || slices.Contains(namespaces, app.Namespace) {
			continue
		}
		namespaces = append(namespaces, app.Namespace)
	}
	return namespaces, nil
}

func narrowTo(visible []string, asked string) ([]string, bool) {
	if asked == "" {
		return visible, true
	}
	return []string{asked}, slices.Contains(visible, asked)
}

// isNamespaceName holds a record's namespace to Kubernetes's shape for one, so it enters a query's pattern as itself.
func isNamespaceName(name string) bool {
	return len(name) <= maxNamespaceName && namespaceName.MatchString(name)
}

// logQuery is a LogQL query built from checked values alone: names enter as exact matches, and contains enters only
// as a quoted line filter, never as a pattern.
func logQuery(namespaces []string, subscriptionID string, f readFilters) string {
	var q strings.Builder
	switch {
	case f.Service != "":
		fmt.Fprintf(&q, "{%s=%s, %s=%s}", serviceLabel, strconv.Quote(f.Service), namespaceLabel, strconv.Quote(""))
	case readsNodeLines(f):
		q.WriteString(nodeLinesSelector(namespaces))
	case len(namespaces) == 1:
		fmt.Fprintf(&q, "{%s=%s}", namespaceLabel, strconv.Quote(namespaces[0]))
	default:
		fmt.Fprintf(&q, "{%s=~%s}", namespaceLabel, strconv.Quote(strings.Join(namespaces, "|")))
	}
	fmt.Fprintf(&q, " | %s=%s", subscriptionLabel, strconv.Quote(subscriptionID))
	if f.pod != "" {
		fmt.Fprintf(&q, " | %s=%s", podLabel, strconv.Quote(f.pod))
	}
	if f.Node != "" {
		fmt.Fprintf(&q, " | %s=%s", nodeLabel, strconv.Quote(f.Node))
	}
	if f.Contains != "" {
		fmt.Fprintf(&q, " |= %s", strconv.Quote(f.Contains))
	}
	return q.String()
}

// nodeLinesSelector admits the namespaces' lines and a node's own, which carry no namespace; the service matcher, which
// every stream meets, is there because Loki refuses a selector whose every matcher matches an empty value.
func nodeLinesSelector(namespaces []string) string {
	admitted := strings.Join(append(slices.Clone(namespaces), ""), "|")
	return fmt.Sprintf("{%s=~%s, %s=~%s}", serviceLabel, strconv.Quote(".+"), namespaceLabel, strconv.Quote(admitted))
}

// valuesQuery counts the subscription's lines over the span by every label valuesOf checks a value against, so one
// count at the window's end lists each value with the lines behind it; service values come from node lines alone.
func valuesQuery(of string, visible []string, subscriptionID string, spanMillis int64) string {
	namespaces := visible
	if of == contract.LogValuesService {
		namespaces = nil
	}
	lines := fmt.Sprintf("%s | %s=%s", nodeLinesSelector(namespaces), subscriptionLabel, strconv.Quote(subscriptionID))
	return fmt.Sprintf("sum by (%s, %s, %s, %s) (count_over_time(%s [%dms]))",
		nodeLabel, serviceLabel, subscriptionLabel, namespaceLabel, lines, spanMillis)
}

// fetch runs one query_range query against the leased store and answers its body, marking each failure the store
// caused as the store's.
func (r LogsReader) fetch(ctx context.Context, lease storeLease, params url.Values, secrets []string) ([]byte, error) {
	target := *lease.queryURL
	target.RawQuery = params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("building the Cockpit logs query: %w", err)
	}
	req.Header.Set(lease.header, lease.token)

	resp, err := r.client().Do(req)
	if err != nil {
		if ended := r.ended(ctx); ended != nil {
			return nil, ended
		}
		return nil, handler.StoreFailed(fmt.Errorf("querying the Cockpit logs store: %w", withoutURL(err)))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := bounded.Read(resp, "the Cockpit logs query", maxStoreAnswerBytes)
	if err != nil {
		if ended := r.ended(ctx); ended != nil {
			return nil, ended
		}
		return nil, handler.StoreFailed(err)
	}
	if err := storeRefusal(resp.StatusCode, raw, secrets); err != nil {
		return nil, handler.StoreFailed(err)
	}
	return raw, nil
}

// ended answers why the read stopped once its context is done, blaming the store only when the reader's own timeout
// passed, and nil while the context is live.
func (r LogsReader) ended(ctx context.Context) error {
	ctxErr := ctx.Err()
	if ctxErr == nil {
		return nil
	}
	if errors.Is(context.Cause(ctx), errReadTimedOut) {
		return handler.StoreFailed(fmt.Errorf("the Cockpit logs store did not answer within %s; narrow the window or the filters and retry: %w", r.timeout(), ctxErr))
	}
	return fmt.Errorf("the logs request ended before the Cockpit logs store answered: %w", ctxErr)
}

// withoutURL drops the address a client error names, which holds the query and adds nothing to the cause.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

func storeRefusal(status int, body []byte, secrets []string) error {
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		return nil
	}
	// Scrubbing before the cut, since a secret the cut splits leaves a part Scrub no longer recognises.
	text := cutText(safe.LogSafe(strings.TrimSpace(string(body)), secrets...), maxRefusalTextBytes)
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return handler.Refuse("logs-read-refused", "the Cockpit logs store refused the read token with status %d: %s", status, text)
	}
	return fmt.Errorf("the Cockpit logs store answered status %d: %s", status, text)
}

// storeAnswer is the part of a Loki query_range answer the reader uses: each stream's labels and its lines.
type storeAnswer struct {
	Data struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Stream map[string]string `json:"stream"`
			// Values rows are a timestamp and a line, and a third element of structured metadata the reader skips.
			Values [][]json.RawMessage `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

func parseStoreAnswer(raw []byte) ([]logEntry, error) {
	var answer storeAnswer
	if err := json.Unmarshal(raw, &answer); err != nil {
		return nil, fmt.Errorf("the Cockpit logs store's answer is not a query_range answer: %w", err)
	}
	if answer.Data.ResultType != "streams" {
		return nil, fmt.Errorf("the Cockpit logs store answered a %s result, want streams", storeValue(answer.Data.ResultType))
	}
	var entries []logEntry
	for _, stream := range answer.Data.Result {
		if len(stream.Values) == 0 {
			continue
		}
		if stream.Stream[subscriptionLabel] == "" {
			return nil, fmt.Errorf("the Cockpit logs store answered lines without their %s label, so mitstack cannot tell whose lines they are", subscriptionLabel)
		}
		if stream.Stream[namespaceLabel] == "" && stream.Stream[serviceLabel] == "" {
			// Neither a pod's line nor a node's own, so no reader can be told where it came from.
			continue
		}
		for _, row := range stream.Values {
			at, text, err := parseStoreRow(row)
			if err != nil {
				return nil, err
			}
			entries = append(entries, logEntry{
				at:           at,
				subscription: stream.Stream[subscriptionLabel],
				namespace:    stream.Stream[namespaceLabel],
				pod:          stream.Stream[podLabel],
				node:         stream.Stream[nodeLabel],
				service:      stream.Stream[serviceLabel],
				text:         text,
			})
		}
	}
	return entries, nil
}

func parseStoreRow(row []json.RawMessage) (time.Time, string, error) {
	var stamp, text string
	if len(row) < 2 || json.Unmarshal(row[0], &stamp) != nil || json.Unmarshal(row[1], &text) != nil {
		return time.Time{}, "", errors.New("the Cockpit logs store answered a row of values that is not a timestamp and a line")
	}
	nanos, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil {
		return time.Time{}, "", fmt.Errorf("the Cockpit logs store answered the timestamp %s, want nanoseconds since the epoch: %w", storeValue(stamp), errors.Unwrap(err))
	}
	return time.Unix(0, nanos).UTC(), text, nil
}

// storeValue quotes a value the store chose, cut so a broken store cannot fill an error with it.
func storeValue(s string) string {
	return strconv.Quote(cutText(s, maxStoreValueBytes))
}

// cutText cuts s to at most n bytes, between characters.
func cutText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// storeValuesAnswer is the part of a Loki query_range answer to a count of lines the reader uses: each series' labels.
type storeValuesAnswer struct {
	Data struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
		} `json:"result"`
	} `json:"data"`
}

func parseValuesAnswer(raw []byte) ([]map[string]string, error) {
	var answer storeValuesAnswer
	if err := json.Unmarshal(raw, &answer); err != nil {
		return nil, fmt.Errorf("the Cockpit logs store's answer is not a query_range answer: %w", err)
	}
	if answer.Data.ResultType != "matrix" {
		return nil, fmt.Errorf("the Cockpit logs store answered a count of lines with a %s result, want matrix", storeValue(answer.Data.ResultType))
	}
	series := make([]map[string]string, 0, len(answer.Data.Result))
	for _, s := range answer.Data.Result {
		series = append(series, s.Metric)
	}
	return series, nil
}

// valuesOf keeps a series' value only when Read could answer its lines to this org, and only when its filter would
// take it, so every value listed is one a person can read lines by.
func valuesOf(series []map[string]string, of, label string, visible []string, subscriptionID string) []string {
	values := []string{}
	for _, labels := range series {
		if labels[subscriptionLabel] != subscriptionID {
			continue
		}
		nodeLine := labels[namespaceLabel] == "" && labels[serviceLabel] != ""
		if !nodeLine && (of == contract.LogValuesService || !slices.Contains(visible, labels[namespaceLabel])) {
			continue
		}
		if value := labels[label]; value != "" && filterTakes(of, value) {
			values = append(values, value)
		}
	}
	slices.Sort(values)
	return slices.Compact(values)
}

func filterTakes(of, value string) bool {
	f := contract.LogsFilters{Node: value}
	if of == contract.LogValuesService {
		f = contract.LogsFilters{Service: value}
	}
	return f.Check(time.Time{}, 0) == nil
}

// keepVisible drops a line of another subscription, of a namespace the org may not see, or outside the node and service
// filters, should the store answer one the query did not ask for; a node's own line joins only a read naming no
// namespace or pod.
func keepVisible(entries []logEntry, namespaces []string, subscriptionID string, f readFilters) []logEntry {
	var kept []logEntry
	for _, e := range entries {
		if e.subscription != subscriptionID || (f.Node != "" && e.node != f.Node) {
			continue
		}
		if e.namespace == "" {
			if !readsNodeLines(f) || (f.Service != "" && e.service != f.Service) {
				continue
			}
		} else if f.Service != "" || !slices.Contains(namespaces, e.namespace) {
			continue
		}
		kept = append(kept, e)
	}
	return kept
}

func (e logEntry) source() string {
	if e.namespace == "" {
		return "node/" + e.node + "/" + e.service
	}
	return e.namespace + "/" + e.pod
}

// answerLines writes the newest lines up to limit that fit in what the engine reads, each with every request secret
// masked before it is measured, since masking changes a line's size.
func answerLines(entries []logEntry, limit int, secrets []string) []string {
	lines := []string{}
	used := answerEnvelopeBytes
	for _, e := range entries {
		if len(lines) == limit {
			break
		}
		line := fmt.Sprintf("%s %s %s", e.at.Format(time.RFC3339Nano), e.source(), safe.Scrub(e.text, secrets...))
		size := encodedLen(line)
		if len(lines) > 0 {
			size++
		}
		if used+size > maxLogsAnswerBytes {
			// Only the newest line is cut to fit, so the answer stays a run of the newest lines with no gap.
			if cut, fits := cutToFit(line, maxLogsAnswerBytes-used); len(lines) == 0 && fits {
				lines = append(lines, cut)
			}
			break
		}
		lines = append(lines, line)
		used += size
	}
	return lines
}

// cutToFit cuts line between characters until it, ending in CutLineMark, encodes within room bytes.
func cutToFit(line string, room int) (string, bool) {
	kept := len(line)
	for kept > 0 {
		candidate := line[:kept] + CutLineMark
		over := encodedLen(candidate) - room
		if over <= 0 {
			return candidate, true
		}
		if kept <= over {
			break
		}
		kept = len(cutText(line, kept-over))
	}
	return "", false
}

func encodedLen(s string) int {
	// A string always encodes, so Marshal returns no error here.
	encoded, _ := json.Marshal(s)
	return len(encoded)
}
