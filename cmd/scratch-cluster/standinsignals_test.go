// The stand-in streams each commit the run's kit reports to the cluster's push listener, as the platform does.
package main

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	commitsPath = "/v1/gitops-commits"
	signalsPath = "/v1/cluster-signals/sub_mit7286"
)

var (
	listenerSubject = "system:serviceaccount:" + nodeconfig.TalosAPINamespace + ":" + report.PushListener
	streamAudience  = []string{"https://203.0.113.7", report.SignalsAudience}
	landedCommit    = strings.Repeat("a", 40)
)

// listenedCluster is the cluster the push listener runs in, whose API server signs the listener's token with key.
type listenedCluster struct {
	t            *testing.T
	key          clusterKey
	repositories map[string][]string
	refreshed    chan []string
}

func (c *listenedCluster) Token(_ context.Context, namespace, account string, audiences []string, _ time.Duration) (string, error) {
	return c.key.token(c.t, "system:serviceaccount:"+namespace+":"+account, audiences, time.Now()), nil
}

func (c *listenedCluster) Applications(context.Context) (map[string][]string, error) {
	return c.repositories, nil
}

func (c *listenedCluster) Refresh(_ context.Context, names []string) error {
	c.refreshed <- names
	return nil
}

func (l *loggedStandIn) reportCommit(t *testing.T, repository string) int64 {
	t.Helper()
	rec := l.call(http.MethodPost, commitsPath, `{"repository":"`+repository+`","commit":"`+landedCommit+`"}`, l.run)
	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	var taken map[string]int64
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &taken))
	return taken["id"]
}

func TestStandInSignals_TheKitsListenerRefreshesTheApplicationThatReadsTheRepositoryOfACommitTheKitReports(t *testing.T) {
	s, key, _ := reachingStandIn(t, nil)
	ctx, in := testLimit(t), s.served(t)
	origin, err := url.Parse(in.platform)
	require.NoError(t, err)
	cluster := &listenedCluster{t: t, key: key, refreshed: make(chan []string, 2), repositories: map[string][]string{
		"release": {"https://github.com/scratch-owner/mit7286-cluster"}, "other": {"https://github.com/scratch-owner/another"}}}
	listener := &report.PushFollow{Origin: origin, Subscription: "sub_mit7286", Cluster: cluster, Client: &http.Client{},
		Silence: time.Minute, Log: io.Discard, Now: time.Now}
	go func() {
		defer close(cluster.refreshed)
		_ = listener.Step(ctx)
	}()
	require.Equal(t, []string{"other", "release"}, <-cluster.refreshed, "a listener that knows no signal refreshes every Application")

	require.NoError(t, events.ReportCommit(scratchContext(ctx, in), "scratch-owner/mit7286-cluster", landedCommit))

	assert.Equal(t, []string{"release"}, <-cluster.refreshed)
}

func TestStandInSignals_ReplaysOnlyTheCommitsAfterTheLastSignalAStreamNamesAndEachOnce(t *testing.T) {
	s, key, _ := reachingStandIn(t, nil)
	s.keepalive = time.Millisecond
	in := s.served(t)
	applied := strconv.FormatInt(s.reportCommit(t, "scratch-owner/first"), 10)
	later := strconv.FormatInt(s.reportCommit(t, "scratch-owner/second"), 10)
	keepalives := []string{": keepalive", "", ": keepalive", ""}
	for name, c := range map[string]struct {
		header http.Header
		want   []string
	}{
		"a stream that names the first commit": {header: http.Header{"Last-Event-Id": {applied}}, want: append([]string{"id: " + later,
			"event: commit", `data: {"repository":"scratch-owner/second","commit":"` + landedCommit + `"}`, ""}, keepalives...)},
		"a stream that names none": {header: http.Header{}, want: keepalives},
	} {
		t.Run(name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(testLimit(t), http.MethodGet, in.platform+signalsPath, nil)
			require.NoError(t, err)
			req.Header = c.header
			req.Header.Set("Authorization", "Bearer "+key.token(t, listenerSubject, streamAudience, s.now()))

			resp, err := http.DefaultClient.Do(req)

			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
			lines := bufio.NewScanner(resp.Body)
			var read []string
			for len(read) < len(c.want) && lines.Scan() {
				read = append(read, lines.Text())
			}
			assert.Equal(t, c.want, read)
		})
	}
}

func TestStandInSignals_ARestartedStandInNumbersACommitAfterEachOneBeforeIt(t *testing.T) {
	before, after := newLoggedStandIn(), newLoggedStandIn()
	before.now = func() time.Time { return firstReceived }
	after.now = func() time.Time { return firstReceived.Add(time.Minute) }

	first, second := before.reportCommit(t, "scratch-owner/one"), before.reportCommit(t, "scratch-owner/two")
	third := after.reportCommit(t, "scratch-owner/three")

	assert.Greater(t, second, first, "two commits in one instant")
	assert.Greater(t, third, second, "a listener that names an earlier signal still hears the later commit")
}

func TestStandInSignals_StreamsToTheListenersOwnTokenAlone(t *testing.T) {
	s, key, _ := reachingStandIn(t, nil)
	now := s.now()
	// Ended, so a token or an id accepted by mistake fails at once and streams nothing.
	ended, end := context.WithCancel(t.Context())
	end()
	for name, c := range map[string]struct {
		token, path, lastID string
		want                int
	}{
		"no token":                            {want: http.StatusUnauthorized},
		"the guard's account":                 {token: key.token(t, guardSubject, streamAudience, now), want: http.StatusUnauthorized},
		"a token for the reach route":         {token: key.token(t, listenerSubject, reachAudience, now), want: http.StatusUnauthorized},
		"another cluster's listener":          {token: newClusterKey(t, "cluster-key-1").token(t, listenerSubject, streamAudience, now), want: http.StatusUnauthorized},
		"another cluster's route":             {token: key.token(t, listenerSubject, streamAudience, now), path: "/v1/cluster-signals/sub_other", want: http.StatusNotFound},
		"a last signal id which is no number": {token: key.token(t, listenerSubject, streamAudience, now), lastID: "latest", want: http.StatusBadRequest},
		"a negative last signal id":           {token: key.token(t, listenerSubject, streamAudience, now), lastID: "-1", want: http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(ended, http.MethodGet, cmp.Or(c.path, signalsPath), nil)
			req.RemoteAddr = "203.0.113.9:41000"
			req.Header.Set("Authorization", "Bearer "+c.token)
			req.Header.Set("Last-Event-ID", c.lastID)
			rec := httptest.NewRecorder()

			s.ServeHTTP(rec, req)

			assert.Equal(t, c.want, rec.Code, rec.Body.String())
		})
	}
}

func TestStandInSignals_TakesACommitFromTheRunAlone(t *testing.T) {
	s := newLoggedStandIn()

	refused := s.call(http.MethodPost, commitsPath, `{"repository":"scratch-owner/one","commit":"`+landedCommit+`"}`, otherAddress)
	unnamed := s.call(http.MethodPost, commitsPath, `{"commit":"`+landedCommit+`"}`, runAddress)
	ownerless := s.call(http.MethodPost, commitsPath, `{"repository":"one","commit":"`+landedCommit+`"}`, runAddress)
	shortened := s.call(http.MethodPost, commitsPath, `{"repository":"scratch-owner/one","commit":"`+landedCommit[:7]+`"}`, runAddress)

	assert.Equal(t, http.StatusForbidden, refused.Code)
	assert.Equal(t, http.StatusBadRequest, unnamed.Code, "a commit that names no repository")
	assert.Equal(t, http.StatusBadRequest, ownerless.Code, "a repository without its owner")
	assert.Equal(t, http.StatusBadRequest, shortened.Code, "a commit id cut short")
}
