package main

import (
	"cmp"
	"compress/gzip"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/mitstack-eu/talos-cluster-kit/operator"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"
)

const (
	pushPath        = "/otlp/v1/"
	logsPushPath    = pushPath + "logs"
	metricsPushPath = pushPath + "metrics"
	// arrivalsPath is where the run reads the stand-in's counts, a route the platform does not have.
	arrivalsPath    = "/v1/scratch-telemetry-arrivals"
	pushTokenHeader = "X-Push-Token"
	pushTokenName   = "push-token"
	arrivalsName    = "arrivals.json"
	// pushLease ends inside the day the lease job lets a push token live.
	pushLease = 23 * time.Hour
	// maxPushBody bounds one push as sent and as unpacked.
	maxPushBody = 32 << 20
	// maxNameShown holds a namespace and a pod's name at their longest.
	maxNameShown = 320
	// A node copy ships the last hour as it starts, so an older time, like one ahead of the stand-in's clock, was misread.
	oldestLine, clockLead = 2 * time.Hour, 5 * time.Minute

	kubeletScope = "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kubeletstatsreceiver"
	clusterScope = "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver"
	// eventService is the service name the kit's cluster copy gives the cluster's events.
	eventService = "kubernetes-events"
)

const (
	talosLines     = "talos"
	containerLines = "container"
	kubeletMetrics = "kubelet"
	clusterEvents  = "event"
	clusterMetrics = "cluster"
)

// arrivalSource is what the stand-in counts apart: a node's Talos service, a pod's containers, a node's kubelet, or the
// cluster's events or metrics, as one sender names it.
type arrivalSource struct {
	// Sender is the push's User-Agent.
	Sender string `json:"sender"`
	Kind   string `json:"kind"`
	// Node is empty for container lines, whose records name their pod alone, and for what the cluster copy sends.
	Node string `json:"node,omitempty"`
	// Name is the Talos service, or the pod as namespace/name.
	Name string `json:"name,omitempty"`
}

// arrival is the stand-in's count of what one source sent, and never a line's text.
type arrival struct {
	arrivalSource
	Records int `json:"records"`
	OwnTime int `json:"ownTime"`
	// NoTime counts the records whose time, their own or else the time they were read, is not near their arrival.
	NoTime   int       `json:"noTime"`
	Levelled int       `json:"levelled"`
	Last     time.Time `json:"last"`
}

// arrivalCount is an arrival without its source, which a cluster that sends for days would repeat millions of times.
type arrivalCount struct {
	records, ownTime, noTime, levelled int
	last                               time.Time
}

// arrivalCounts counts each source apart by the second a push came in, the unit Kubernetes gives a container's start in,
// so the run can leave out what came before a copy started.
type arrivalCounts map[arrivalSource][]arrivalCount

func (c arrivalCounts) add(pushed []arrival) {
	for _, a := range pushed {
		counts := c[a.arrivalSource]
		if newest := len(counts) - 1; newest >= 0 && counts[newest].last.Unix() == a.Last.Unix() {
			a = counts[newest].of(a.arrivalSource).plus(a)
			counts = counts[:newest]
		}
		c[a.arrivalSource] = append(counts, arrivalCount{records: a.Records, ownTime: a.OwnTime, noTime: a.NoTime, levelled: a.Levelled, last: a.Last})
	}
}

func (n arrivalCount) of(source arrivalSource) arrival {
	return arrival{arrivalSource: source, Records: n.records, OwnTime: n.ownTime, NoTime: n.noTime, Levelled: n.levelled, Last: n.last}
}

func (a arrival) plus(b arrival) arrival {
	a.arrivalSource = b.arrivalSource
	a.Records += b.Records
	a.OwnTime += b.OwnTime
	a.NoTime += b.NoTime
	a.Levelled += b.Levelled
	if b.Last.After(a.Last) {
		a.Last = b.Last
	}
	return a
}

// serveTelemetry leases token to the enrolled cluster and counts each push under it, on from kept, handing each push's
// counts to keep; a nil keep keeps none.
func (s *standIn) serveTelemetry(token string, kept arrivalCounts, keep func([]arrival) error) {
	s.pushToken, s.keepArrivals, s.arrivals = token, keep, kept
	if kept == nil {
		s.arrivals = arrivalCounts{}
	}
	s.mux.HandleFunc("POST "+logsPushPath, func(w http.ResponseWriter, r *http.Request) {
		takePush(s, w, r, &logsv1.LogsData{}, countLines)
	})
	s.mux.HandleFunc("POST "+metricsPushPath, func(w http.ResponseWriter, r *http.Request) {
		takePush(s, w, r, &metricsv1.MetricsData{}, countPoints)
	})
	s.mux.HandleFunc("GET "+arrivalsPath, s.showArrivals)
}

func (s *standIn) addArrivals(pushed []arrival) { s.arrivals.add(pushed) }

// openArrivals reads the counts kept in file, up to a write a stop cut short, and returns what adds each push's counts
// after them, readable by the stand-in alone.
func openArrivals(file string) (kept arrivalCounts, keep func([]arrival) error, err error) {
	f, err := os.OpenFile(file, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, nil, err
	}
	kept = arrivalCounts{}
	pushes, whole := json.NewDecoder(f), int64(0)
	for {
		var pushed []arrival
		err := pushes.Decode(&pushed)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			return nil, nil, errors.Join(fmt.Errorf("%s after byte %d: %w", file, whole, err), f.Close())
		}
		kept.add(pushed)
		whole = pushes.InputOffset()
	}
	return kept, func(pushed []arrival) error {
		data, err := json.Marshal(pushed)
		if err != nil {
			return err
		}
		if err := f.Truncate(whole); err != nil {
			return err
		}
		if _, err := f.WriteAt(data, whole); err != nil {
			return err
		}
		whole += int64(len(data))
		return nil
	}, nil
}

func (s *standIn) lease(w http.ResponseWriter, r *http.Request) {
	var asked struct {
		Resource string `json:"resource"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, maxReportBody)).Decode(&asked)
	if s.pushToken == "" || asked.Resource != operator.LogStoreRequirement {
		answer(w, http.StatusForbidden, map[string]string{"error": "a stand-in for the platform answered, and it leases nothing but the telemetry push token"})
		return
	}
	if !s.minted(r) {
		answer(w, http.StatusUnauthorized, map[string]string{"error": "a lease needs the report token the enrolment answered"})
		return
	}
	answer(w, http.StatusOK, map[string]any{"credential": map[string]string{"token": s.pushToken},
		"expiresAt": s.now().UTC().Add(pushLease).Format(time.RFC3339)})
}

// takePush counts one push's message by count, and answers a push it cannot keep with 503, since the Collector sends a
// push again after 429, 502, 503 and 504 alone.
func takePush[M proto.Message](s *standIn, w http.ResponseWriter, r *http.Request, message M, count func(M, time.Time) map[arrivalSource]arrival) {
	if subtle.ConstantTimeCompare([]byte(r.Header.Get(pushTokenHeader)), []byte(s.pushToken)) != 1 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	body, status := readPush(w, r)
	if status != http.StatusOK {
		w.WriteHeader(status)
		return
	}
	if err := proto.Unmarshal(body, message); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	now := s.now().UTC()
	var pushed []arrival
	for source, a := range count(message, now) {
		source.Sender = plainName(r.UserAgent())
		a.arrivalSource, a.Last = source, now
		pushed = append(pushed, a)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.keepArrivals != nil && len(pushed) > 0 {
		if err := s.keepArrivals(pushed); err != nil {
			s.logf("keeping the telemetry counts: %v", err)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
	}
	s.addArrivals(pushed)
	w.Header().Set("Content-Type", "application/x-protobuf")
}

// readPush is a push's body, unpacked, with the status that refuses it when it is too large or cannot be read.
func readPush(w http.ResponseWriter, r *http.Request) ([]byte, int) {
	var body io.Reader = http.MaxBytesReader(w, r.Body, maxPushBody)
	switch r.Header.Get("Content-Encoding") {
	case "", "identity":
	case "gzip":
		unzipped, err := gzip.NewReader(body)
		if err != nil {
			return nil, http.StatusBadRequest
		}
		body = unzipped
	default:
		return nil, http.StatusUnsupportedMediaType
	}
	read, err := io.ReadAll(io.LimitReader(body, maxPushBody+1))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge), len(read) > maxPushBody:
		return nil, http.StatusRequestEntityTooLarge
	case err != nil:
		return nil, http.StatusBadRequest
	}
	return read, http.StatusOK
}

// countLines counts Talos's lines by their node and service, container lines by their pod and the cluster's events
// together, and leaves out what is none of these.
func countLines(pushed *logsv1.LogsData, now time.Time) map[arrivalSource]arrival {
	counts := map[arrivalSource]arrival{}
	for _, from := range pushed.GetResourceLogs() {
		named := from.GetResource().GetAttributes()
		node, service, pod := attribute(named, "k8s.node.name"), attribute(named, "service.name"), attribute(named, "k8s.pod.name")
		var source arrivalSource
		switch {
		case pod != "":
			source = arrivalSource{Kind: containerLines, Name: attribute(named, "k8s.namespace.name") + "/" + pod}
		case node != "" && service != "":
			source = arrivalSource{Kind: talosLines, Node: node, Name: service}
		case service == eventService:
			source = arrivalSource{Kind: clusterEvents}
		default:
			continue
		}
		sum := counts[source]
		for _, scope := range from.GetScopeLogs() {
			for _, line := range scope.GetLogRecords() {
				sum.Records++
				at := line.GetTimeUnixNano()
				if at != 0 {
					sum.OwnTime++
				} else {
					at = line.GetObservedTimeUnixNano()
				}
				if when := time.Unix(0, int64(at)); when.Before(now.Add(-oldestLine)) || when.After(now.Add(clockLead)) {
					sum.NoTime++
				}
				if line.GetSeverityNumber() != logsv1.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED || line.GetSeverityText() != "" {
					sum.Levelled++
				}
			}
		}
		if sum.Records > 0 {
			counts[source] = sum
		}
	}
	return counts
}

// countPoints counts the points read from a kubelet whose resource names its node, and those of the cluster's own state
// together.
func countPoints(pushed *metricsv1.MetricsData, _ time.Time) map[arrivalSource]arrival {
	counts := map[arrivalSource]arrival{}
	for _, from := range pushed.GetResourceMetrics() {
		node := attribute(from.GetResource().GetAttributes(), "k8s.node.name")
		for _, scope := range from.GetScopeMetrics() {
			var source arrivalSource
			switch name := scope.GetScope().GetName(); {
			case name == kubeletScope && node != "":
				source = arrivalSource{Kind: kubeletMetrics, Node: node}
			case name == clusterScope:
				source = arrivalSource{Kind: clusterMetrics}
			default:
				continue
			}
			sum := counts[source]
			for _, m := range scope.GetMetrics() {
				sum.Records += len(m.GetGauge().GetDataPoints()) + len(m.GetSum().GetDataPoints())
			}
			if sum.Records > 0 {
				counts[source] = sum
			}
		}
	}
	return counts
}

func attribute(named []*commonv1.KeyValue, key string) string {
	for _, a := range named {
		if a.GetKey() == key {
			return plainName(a.GetValue().GetStringValue())
		}
	}
	return ""
}

// plainName is a name the cluster sent without the control characters a terminal obeys, cut to maxNameShown.
func plainName(name string) string {
	plain := strings.Map(func(r rune) rune {
		if !unicode.IsPrint(r) {
			return -1
		}
		return r
	}, name)
	return plain[:min(len(plain), maxNameShown)]
}

func listArrivals(counted map[arrivalSource]arrival) []arrival {
	return slices.SortedFunc(maps.Values(counted), func(a, b arrival) int {
		return cmp.Or(cmp.Compare(a.Sender, b.Sender), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Node, b.Node), cmp.Compare(a.Name, b.Name))
	})
}

func (s *standIn) showArrivals(w http.ResponseWriter, r *http.Request) {
	if source(r) != s.run {
		answer(w, http.StatusForbidden, map[string]string{"error": "only the run's own address reads the telemetry counts"})
		return
	}
	var since time.Time
	if asked := r.URL.Query().Get("since"); asked != "" {
		var err error
		if since, err = time.Parse(time.RFC3339, asked); err != nil {
			answer(w, http.StatusBadRequest, map[string]string{"error": "since is no RFC 3339 time"})
			return
		}
	}
	counted := map[arrivalSource]arrival{}
	s.mu.Lock()
	for from, counts := range s.arrivals {
		for _, n := range counts {
			if n.last.Unix() >= since.Unix() {
				counted[from] = counted[from].plus(n.of(from))
			}
		}
	}
	s.mu.Unlock()
	answer(w, http.StatusOK, append([]arrival{}, listArrivals(counted)...))
}

// arrivalsSince is the path of the counts of what came in from since's second on, and of all of them for a zero since.
func arrivalsSince(since time.Time) string {
	if since.IsZero() {
		return arrivalsPath
	}
	return arrivalsPath + "?since=" + since.UTC().Format(time.RFC3339)
}
