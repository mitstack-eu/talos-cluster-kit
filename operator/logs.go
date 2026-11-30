package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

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

const (
	// maxLogsAnswerBytes is what the engine reads of a block's logs answer.
	maxLogsAnswerBytes = 1 << 20
	// answerEnvelopeBytes is the handler's {"lines":[]} around the lines, with its closing newline.
	answerEnvelopeBytes = len(`{"lines":[]}`) + 1
	// maxStoreAnswerBytes bounds the memory one read takes, so a store answering more is refused, naming the bound.
	maxStoreAnswerBytes = 16 << 20
	maxRefusalTextBytes = 200
	leaseSecretPrefix   = "lease:"

	namespaceLabel    = "k8s_namespace_name"
	podLabel          = "k8s_pod_name"
	subscriptionLabel = "mitstack_subscription_id"
)

// SystemNamespaces are the namespaces the kit installs its components in, whose lines every reader of the cluster's
// logs sees; an app's namespace is read only by the org a block's records tie it to.
var SystemNamespaces = []string{
	"argocd",
	"cert-manager",
	"cnpg-system",
	"external-secrets",
	"istio-system",
	"kube-system",
	"kyverno",
	"local-path-storage",
	"mitstack-admission-probe",
	"mitstack-mesh-probe",
	"mitstack-node",
	"mitstack-runners",
	"mitstack-trust",
	"openbao",
	"traefik",
}

var headerName = regexp.MustCompile(`^[A-Za-z0-9-]+$`)

// HostedApp is one app a cluster hosts, as the cluster block's records tie its namespace to the org that owns it.
type HostedApp struct {
	Namespace string
	OrgID     string
}

// LogsReader answers a cluster's logs request from the Cockpit the cluster is bound to, with the read token the
// engine leased for that request; its Read is a handler.Config's SubscriptionLogs.
type LogsReader struct {
	// HostedApps lists the apps the cluster hosts from the block's own records; nil answers the system namespaces alone.
	HostedApps func(ctx context.Context, d contract.Desired) ([]HostedApp, error)
	// Client is nil for one that verifies the store's certificate against the system's roots.
	Client *http.Client
	// Now is nil for the system clock, and Timeout zero for DefaultLogsQueryTimeout.
	Now     func() time.Time
	Timeout time.Duration
}

// storeLease is the read token's credential: the store's query address, and the header its token goes in.
type storeLease struct {
	queryURL *url.URL
	header   string
	token    string
}

type logEntry struct {
	at                           time.Time
	subscription, namespace, pod string
	text                         string
}

// Read answers the lines of d's cluster subscription that its filters ask for, newest first, from the namespaces the
// requesting org may see.
func (r LogsReader) Read(ctx context.Context, d contract.Desired) ([]string, error) {
	now := r.now()
	if err := d.LogsFilters.Check(now, webhook.ReplaySkew); err != nil {
		return nil, handler.Refuse("invalid-filter", "%v", err)
	}
	if _, bound := d.Bindings[LogStoreRequirement]; !bound {
		return nil, handler.Refuse("logs-store-unbound",
			"the cluster keeps no logs mitstack can read: it is bound to no %s, so its lines stay on its nodes; bind the app to a Cockpit to read them here",
			LogStoreRequirement)
	}
	lease, err := readLease(d.Secrets[leaseSecretPrefix+LogStoreRequirement])
	if err != nil {
		return nil, err
	}
	visible, err := r.visibleNamespaces(ctx, d)
	if err != nil {
		return nil, err
	}
	namespaces, readable := narrowTo(visible, d.LogsFilters.Namespace)
	if !readable {
		return []string{}, nil
	}

	entries, err := r.query(ctx, lease, d, namespaces, now)
	if err != nil {
		return nil, err
	}
	kept := keepVisible(entries, namespaces, d.SubscriptionID)
	slices.SortStableFunc(kept, func(a, b logEntry) int { return b.at.Compare(a.at) })
	return answerLines(kept, d.LogsFilters.Lines(), lease.token), nil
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

// visibleNamespaces are the system namespaces and those the block's records tie to the org the request names.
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

// narrowTo is the one namespace a request asks for, and false when the requesting org may not read it.
func narrowTo(visible []string, asked string) ([]string, bool) {
	if asked == "" {
		return visible, true
	}
	return []string{asked}, slices.Contains(visible, asked)
}

// isNamespaceName holds a record's namespace to the shape block-kit checks a namespace filter against.
func isNamespaceName(name string) bool {
	return name != "" && contract.LogsFilters{Namespace: name}.Check(time.Time{}, 0) == nil
}

// logQuery is a LogQL query built from checked values alone: names enter as exact matches, and contains enters only
// as a quoted line filter, never as a pattern.
func logQuery(namespaces []string, subscriptionID string, f contract.LogsFilters) string {
	var q strings.Builder
	if len(namespaces) == 1 {
		fmt.Fprintf(&q, "{%s=%s}", namespaceLabel, strconv.Quote(namespaces[0]))
	} else {
		fmt.Fprintf(&q, "{%s=~%s}", namespaceLabel, strconv.Quote(strings.Join(namespaces, "|")))
	}
	fmt.Fprintf(&q, " | %s=%s", subscriptionLabel, strconv.Quote(subscriptionID))
	if f.Pod != "" {
		fmt.Fprintf(&q, " | %s=%s", podLabel, strconv.Quote(f.Pod))
	}
	if f.Contains != "" {
		fmt.Fprintf(&q, " |= %s", strconv.Quote(f.Contains))
	}
	return q.String()
}

func (r LogsReader) query(ctx context.Context, lease storeLease, d contract.Desired, namespaces []string, now time.Time) ([]logEntry, error) {
	timeout := r.timeout()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	since, until := d.LogsFilters.Window(now)
	target := *lease.queryURL
	target.RawQuery = url.Values{
		"query":     {logQuery(namespaces, d.SubscriptionID, d.LogsFilters)},
		"start":     {strconv.FormatInt(since.UnixNano(), 10)},
		"end":       {strconv.FormatInt(until.UnixNano(), 10)},
		"limit":     {strconv.Itoa(d.LogsFilters.Lines())},
		"direction": {"backward"},
	}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("building the Cockpit logs query: %w", err)
	}
	req.Header.Set(lease.header, lease.token)

	resp, err := r.client().Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("the Cockpit logs store did not answer within %s; narrow the window or the filters and retry", timeout)
		}
		return nil, fmt.Errorf("querying the Cockpit logs store: %w", withoutURL(err))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := bounded.Read(resp, "the Cockpit logs query", maxStoreAnswerBytes)
	if err != nil {
		return nil, err
	}
	if err := storeRefusal(resp.StatusCode, raw, lease.token); err != nil {
		return nil, err
	}
	return parseStoreAnswer(raw)
}

// withoutURL drops the address a client error names, which holds the query and adds nothing to the cause.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

func storeRefusal(status int, body []byte, token string) error {
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		return nil
	}
	text := string(body)
	if len(text) > maxRefusalTextBytes {
		text = text[:maxRefusalTextBytes]
	}
	text = safe.LogValue(safe.Scrub(strings.TrimSpace(text), token))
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
			Values [][2]string       `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

func parseStoreAnswer(raw []byte) ([]logEntry, error) {
	var answer storeAnswer
	if err := json.Unmarshal(raw, &answer); err != nil {
		return nil, fmt.Errorf("the Cockpit logs store's answer is not a query_range answer: %w", err)
	}
	if answer.Data.ResultType != "streams" {
		return nil, fmt.Errorf("the Cockpit logs store answered a %q result, want streams", answer.Data.ResultType)
	}
	var entries []logEntry
	for _, stream := range answer.Data.Result {
		for _, value := range stream.Values {
			nanos, err := strconv.ParseInt(value[0], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("the Cockpit logs store answered the timestamp %q, want nanoseconds since the epoch", value[0])
			}
			entries = append(entries, logEntry{
				at:           time.Unix(0, nanos).UTC(),
				subscription: stream.Stream[subscriptionLabel],
				namespace:    stream.Stream[namespaceLabel],
				pod:          stream.Stream[podLabel],
				text:         value[1],
			})
		}
	}
	return entries, nil
}

// keepVisible drops a line of another subscription or namespace, should the store answer one the query did not ask for.
func keepVisible(entries []logEntry, namespaces []string, subscriptionID string) []logEntry {
	var kept []logEntry
	for _, e := range entries {
		if e.subscription == subscriptionID && slices.Contains(namespaces, e.namespace) {
			kept = append(kept, e)
		}
	}
	return kept
}

// answerLines writes the newest lines up to limit that fit in what the engine reads, each with the token masked.
func answerLines(entries []logEntry, limit int, token string) []string {
	lines := []string{}
	used := answerEnvelopeBytes
	for _, e := range entries {
		if len(lines) == limit {
			break
		}
		line := fmt.Sprintf("%s %s/%s %s", e.at.Format(time.RFC3339Nano), e.namespace, e.pod, safe.Scrub(e.text, token))
		encoded, _ := json.Marshal(line)
		size := len(encoded)
		if len(lines) > 0 {
			size++
		}
		if used+size > maxLogsAnswerBytes {
			break
		}
		lines = append(lines, line)
		used += size
	}
	return lines
}
