package report

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
)

const (
	// PushListener names the push listener's Deployment, its service account and each object that limits the account.
	PushListener = "mitstack-push-listener"
	// SignalsAudience is the audience, beside the platform's origin, of each token that opens the signal stream.
	SignalsAudience = "cluster-signals"
	// SignalSilence is how long an open stream may carry nothing, three of the platform's 15-second keepalives.
	SignalSilence = 45 * time.Second
	// The platform keeps a signal for a day, so an id from a stream last heard before that may have missed one.
	signalsKept = 24 * time.Hour
	// A token the platform takes lives ten minutes at most, and the stream ends with it.
	signalTokenLifetime = 10 * time.Minute
	clusterCallLimit    = time.Minute
	// A refresh the cluster always refuses must not hold back every later signal.
	refreshTries = 3
	// Argo CD's own timed read finds a commit within this time, so refreshing every Application more often gains little.
	fullRefreshGap    = 3 * time.Minute
	signalLineLimit   = 1 << 20
	refusalLimit      = 512
	eventStream       = "text/event-stream"
	refreshAnnotation = "argocd.argoproj.io/refresh"
)

var errSilent = errors.New("the signal stream fell silent")

// PushCluster is what the push listener does in the cluster.
type PushCluster interface {
	Token(ctx context.Context, namespace, account string, audiences []string, lifetime time.Duration) (string, error)
	// Applications is the repository URLs each Application reads by its name, without those already asked for a refresh.
	Applications(ctx context.Context) (map[string][]string, error)
	Refresh(ctx context.Context, names []string) error
}

// PushFollow follows the platform's stream of commits, and has Argo CD read each repository a commit landed on.
type PushFollow struct {
	Origin       *url.URL
	Subscription string
	Cluster      PushCluster
	// Client holds no timeout of its own, since a stream stays open until its token expires.
	Client  *http.Client
	Silence time.Duration
	Log     io.Writer
	Now     func() time.Time

	// lastID is the last signal applied or passed over, which the platform replays from.
	lastID string
	// failedFirst is a signal that failed with no lastID, which the refresh of every Application makes up for.
	failedFirst         string
	lastHeard, lastFull time.Time
	// failing is the refresh that failed last, and failedTries how many streams in a row it failed on.
	failing     string
	failedTries int
}

type commitSignal struct {
	id, event, data string
}

// Step applies the signals of one stream, and first refreshes every Application when no id says what to replay, unless it
// did within fullRefreshGap and no signal has failed since.
func (f *PushFollow) Step(ctx context.Context) error {
	if f.Now().Sub(f.lastHeard) > signalsKept {
		f.lastID = ""
	}
	streamCtx, end := context.WithCancelCause(ctx)
	defer end(nil)
	silence := time.AfterFunc(f.Silence, func() { end(errSilent) })
	defer silence.Stop()
	err := f.follow(ctx, streamCtx, silence)
	if err != nil && errors.Is(context.Cause(streamCtx), errSilent) {
		return fmt.Errorf("%w for %s: %w", errSilent, f.Silence, err)
	}
	return err
}

// Run opens a stream after each that ends, at most one in every retry, until ctx ends.
func (f *PushFollow) Run(ctx context.Context, retry time.Duration) error {
	for ctx.Err() == nil {
		next := time.After(retry)
		if err := f.Step(ctx); err != nil && ctx.Err() == nil {
			f.logf("%v", err)
		}
		select {
		case <-ctx.Done():
		case <-next:
		}
	}
	return ctx.Err()
}

func (f *PushFollow) follow(ctx, streamCtx context.Context, silence *time.Timer) error {
	stream, err := f.open(streamCtx)
	if err != nil {
		return err
	}
	defer func() { _ = stream.Close() }()
	// No line is read while a refresh runs, so the cluster's own time must not count as silence.
	apply := func(what, repository string) error {
		silence.Stop()
		defer silence.Reset(f.Silence)
		return f.apply(ctx, what, repository)
	}
	if f.lastID == "" && f.Now().Sub(f.lastFull) >= fullRefreshGap {
		if err := apply("the refresh of every Application", ""); err != nil {
			return err
		}
		f.lastFull = f.Now()
		f.lastID, f.failedFirst = f.failedFirst, ""
	}
	lines := bufio.NewScanner(stream)
	lines.Buffer(nil, signalLineLimit)
	var next commitSignal
	carried := false
	for lines.Scan() {
		carried = true
		silence.Reset(f.Silence)
		f.lastHeard = f.Now()
		if line := lines.Text(); line != "" {
			next.read(line)
			continue
		}
		if next.id != "" {
			repository, err := next.repository()
			if err != nil {
				f.logf("passed over signal %s: %v", next.id, err)
			} else if err := apply("signal "+next.id+" for "+repository, repository); err != nil {
				if f.lastID == "" {
					// The platform replays nothing to a stream that names no id.
					f.lastFull, f.failedFirst = time.Time{}, next.id
				}
				return err
			}
			f.lastID = next.id
		}
		next = commitSignal{}
	}
	if err := lines.Err(); err != nil {
		return fmt.Errorf("reading the signal stream: %w", err)
	}
	if !carried {
		return errors.New("the signal stream ended having carried nothing")
	}
	return nil
}

func (f *PushFollow) open(ctx context.Context) (io.ReadCloser, error) {
	token, err := f.Cluster.Token(ctx, nodeconfig.TalosAPINamespace, PushListener, []string{f.Origin.String(), SignalsAudience}, signalTokenLifetime)
	if err != nil {
		return nil, fmt.Errorf("minting the signal stream's token: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.Origin.JoinPath("v1", "cluster-signals", f.Subscription).String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", eventStream)
	if f.lastID != "" {
		req.Header.Set("Last-Event-ID", f.lastID)
	}
	resp, err := f.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("opening the signal stream: %w", err)
	}
	contentType := resp.Header.Get("Content-Type")
	if resp.StatusCode == http.StatusOK && strings.HasPrefix(contentType, eventStream) {
		return resp.Body, nil
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusOK {
		return nil, fmt.Errorf("the signal stream answered with content type %q, which is no event stream", contentType)
	}
	if resp.StatusCode == http.StatusBadRequest {
		f.lastID, f.lastFull = "", time.Time{}
	}
	return nil, fmt.Errorf("the signal stream answered %d: %s", resp.StatusCode, oneLine(refusal(resp.Body, token)))
}

// refusal is the start of an answer that opened no stream, withheld when it repeats the token, as a proxy's error page can.
func refusal(answer io.Reader, token string) string {
	// A token that begins before the limit is whole within its own length after it.
	body, _ := io.ReadAll(io.LimitReader(answer, int64(refusalLimit+len(token))))
	if strings.Contains(string(body), token) {
		return "its text repeats the listener's token"
	}
	return string(body[:min(len(body), refusalLimit)])
}

func (f *PushFollow) apply(ctx context.Context, what, repository string) error {
	err := f.refresh(ctx, repository)
	if err == nil {
		f.failedTries = 0
		return nil
	}
	if what != f.failing {
		f.failing, f.failedTries = what, 0
	}
	if f.failedTries++; f.failedTries < refreshTries {
		return fmt.Errorf("%s: %w", what, err)
	}
	f.failedTries = 0
	f.logf("passed over %s after %d tries: %v", what, refreshTries, err)
	return nil
}

func (f *PushFollow) refresh(ctx context.Context, repository string) error {
	listing, cancel := context.WithTimeout(ctx, clusterCallLimit)
	defer cancel()
	applications, err := f.Cluster.Applications(listing)
	if err != nil {
		return fmt.Errorf("listing the Applications: %w", err)
	}
	reads := func(string) bool { return true }
	if repository != "" {
		reads = repositoryURL(repository).MatchString
	}
	names := slices.DeleteFunc(slices.Sorted(maps.Keys(applications)), func(name string) bool { return !slices.ContainsFunc(applications[name], reads) })
	if len(names) == 0 {
		if repository != "" {
			f.logf("no Application reads %s, or each that does already awaits a refresh", repository)
		}
		return nil
	}
	if err := f.Cluster.Refresh(ctx, names); err != nil {
		return err
	}
	f.logf("asked Argo CD to refresh %s", strings.Join(names, ", "))
	return nil
}

// repositoryURL matches the URL forms Argo CD's own GitHub webhook matches, for the repository named owner/name.
func repositoryURL(repository string) *regexp.Regexp {
	return regexp.MustCompile(`(?i)^((https?|ssh)://)?([\w.][\w.-]{0,30}[\w.$-]?@)?((alt)?ssh\.)?github\.com(:\d+)?[:/]` +
		regexp.QuoteMeta(repository) + `(\.git)?$`)
}

func (s *commitSignal) read(line string) {
	name, value, _ := strings.Cut(line, ":")
	value = strings.TrimPrefix(value, " ")
	switch name {
	case "id":
		s.id = value
	case "event":
		s.event = value
	case "data":
		s.data += value
	}
}

func (s commitSignal) repository() (string, error) {
	if s.event != "commit" {
		return "", fmt.Errorf("its event %q is no commit", s.event)
	}
	var landed struct{ Repository string }
	if err := json.Unmarshal([]byte(s.data), &landed); err != nil {
		return "", fmt.Errorf("its data is no commit: %w", err)
	}
	if landed.Repository == "" {
		return "", errors.New("its commit names no repository")
	}
	return landed.Repository, nil
}

// logf writes one line for each entry, so nothing a signal or an answer holds can pass for an entry of its own.
func (f *PushFollow) logf(format string, args ...any) {
	_, _ = fmt.Fprintln(f.Log, "push listener:", oneLine(fmt.Sprintf(format, args...)))
}

func oneLine(text string) string { return strings.Join(strings.Fields(text), " ") }
