package report_test

// The push listener asks Argo CD to read the repository each signal on the platform's stream names, and a reconnect
// takes up after the last signal it applied.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const pushListener = "mitstack-push-listener"

// fakeArgo holds each Application's repositories by its name, runs listing at each read of them, and refuses the next
// refusals refreshes.
type fakeArgo struct {
	fakeEgressCluster
	repositories map[string][]string
	listing      func()
	refreshed    [][]string
	refusals     int
}

func (a *fakeArgo) Applications(context.Context) (map[string][]string, error) {
	if a.listing != nil {
		a.listing()
	}
	return a.repositories, nil
}

func (a *fakeArgo) Refresh(_ context.Context, names []string) error {
	if a.refusals > 0 {
		a.refusals--
		return errors.New("the API server refused the refresh")
	}
	a.refreshed = append(a.refreshed, names)
	return nil
}

func argoReading(repositories map[string]string) *fakeArgo {
	argo := &fakeArgo{repositories: map[string][]string{}}
	for name, repository := range repositories {
		argo.repositories[name] = []string{repository}
	}
	return argo
}

// signalRoute fakes the platform's stream, serving each request the next of its answers and then the last again.
type signalRoute struct {
	answers []http.HandlerFunc
	opened  []*http.Request
}

func (r *signalRoute) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	answer := r.answers[0]
	if len(r.answers) > 1 {
		r.answers = r.answers[1:]
	}
	r.opened = append(r.opened, req)
	answer(w, req)
}

func (r *signalRoute) lastIDs() (ids []string) {
	for _, req := range r.opened {
		ids = append(ids, req.Header.Get("Last-Event-ID"))
	}
	return ids
}

// streaming sends events and ends the stream, as the platform does once the token it opened under expires.
func streaming(events ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, ": keepalive\n\n"+strings.Join(events, ""))
	}
}

func refused(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, "{\"error\":\n\"the reason\"}")
	}
}

func signal(id int, repository string) string {
	return fmt.Sprintf("id: %d\nevent: commit\ndata: {\"repository\":%q,\"commit\":%q}\n\n", id, repository, strings.Repeat("a", 40))
}

// pushFollower is a listener whose origin is the exact name the test server's certificate holds.
func pushFollower(t *testing.T, argo *fakeArgo, answers ...http.HandlerFunc) (*report.PushFollow, *signalRoute, *bytes.Buffer) {
	t.Helper()
	route := &signalRoute{answers: answers}
	server := httptest.NewTLSServer(route)
	t.Cleanup(server.Close)
	transport := server.Client().Transport.(*http.Transport).Clone()
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	var log bytes.Buffer
	return &report.PushFollow{Origin: &url.URL{Scheme: "https", Host: "example.com"}, Subscription: "sub_0123456789ab", Cluster: argo,
		Client: &http.Client{Transport: transport}, Silence: time.Minute, Log: &log, Now: time.Now}, route, &log
}

func TestPushFollow_ASignalRefreshesEachApplicationThatReadsItsRepositoryInAnyURLFormAndNoOther(t *testing.T) {
	argo := argoReading(map[string]string{
		"a-https":          "https://github.com/acme/cluster",
		"b-https-git":      "https://github.com/acme/cluster.git",
		"c-https-user":     "https://git@github.com/acme/cluster.git",
		"d-other-case":     "https://GitHub.com/Acme/Cluster",
		"e-scp":            "git@github.com:acme/cluster.git",
		"f-ssh":            "ssh://git@github.com/acme/cluster.git",
		"g-ssh-on-443":     "ssh://git@ssh.github.com:443/acme/cluster.git",
		"longer-name":      "https://github.com/acme/cluster-two.git",
		"another-owner":    "https://github.com/other/cluster",
		"another-host":     "https://git.example.com/acme/cluster",
		"names-it-in-path": "https://git.example.com/github.com/acme/cluster",
	})
	argo.repositories["h-one-of-many"] = []string{"https://charts.example.com", "https://github.com/acme/cluster"}
	f, _, _ := pushFollower(t, argo, streaming(signal(7, "acme/cluster")))

	require.NoError(t, f.Step(t.Context()))

	require.Len(t, argo.refreshed, 2, "the refresh of a stream opened with no id, then the signal's")
	assert.Equal(t, []string{"a-https", "b-https-git", "c-https-user", "d-other-case", "e-scp", "f-ssh", "g-ssh-on-443", "h-one-of-many"}, argo.refreshed[1])
}

func TestPushFollow_AReconnectNamesTheLastSignalItAppliedAndAppliesTheMissedOnesInOrder(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster", "shop": "https://github.com/acme/shop"})
	f, route, _ := pushFollower(t, argo, streaming(signal(7, "acme/cluster")), streaming(signal(8, "acme/shop"), signal(9, "acme/cluster")), streaming())

	for range 3 {
		require.NoError(t, f.Step(t.Context()))
	}

	assert.Equal(t, []string{"", "7", "9"}, route.lastIDs())
	assert.Equal(t, [][]string{{"cluster", "shop"}, {"cluster"}, {"shop"}, {"cluster"}}, argo.refreshed,
		"every Application once on the first stream, then one refresh a signal")
}

func TestPushFollow_RefreshesEveryApplicationOnceOnAStreamOpenedWithNoIDOrOneOverADayOld(t *testing.T) {
	every := []string{"cluster", "shop"}
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster", "shop": "https://github.com/acme/shop"})
	f, route, _ := pushFollower(t, argo, streaming(signal(7, "acme/none")), streaming())
	now := time.Now()
	f.Now = func() time.Time { return now }

	require.NoError(t, f.Step(t.Context()))
	assert.Equal(t, [][]string{every}, argo.refreshed, "the first stream, whose one signal names a repository no Application reads")
	now = now.Add(23 * time.Hour)
	require.NoError(t, f.Step(t.Context()))
	assert.Len(t, argo.refreshed, 1, "an id under a day old")
	now = now.Add(24*time.Hour + time.Second)
	require.NoError(t, f.Step(t.Context()))

	assert.Equal(t, [][]string{every, every}, argo.refreshed, "an id over a day old")
	assert.Equal(t, []string{"", "7", ""}, route.lastIDs())
}

func TestPushFollow_ARefreshThatFailedIsAskedForAgainOnTheNextStream(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster"})
	f, route, _ := pushFollower(t, argo, streaming(), streaming(signal(7, "acme/cluster")), streaming(signal(8, "acme/cluster"), signal(9, "acme/cluster")))
	argo.refusals = 1
	assert.ErrorContains(t, f.Step(t.Context()), "the API server refused the refresh", "the refresh of every Application")
	require.NoError(t, f.Step(t.Context()))
	require.Len(t, argo.refreshed, 2, "every Application, then signal 7's")
	argo.refusals = 1

	assert.ErrorContains(t, f.Step(t.Context()), "the API server refused the refresh", "signal 8's")
	require.NoError(t, f.Step(t.Context()))

	assert.Equal(t, []string{"", "", "7", "7"}, route.lastIDs())
	assert.Len(t, argo.refreshed, 4, "signals 8 and 9 once each")
}

func TestPushFollow_AFirstSignalWhoseRefreshFailedHasEveryApplicationRefreshedOnTheNextStream(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster", "shop": "https://github.com/acme/shop"})
	f, route, _ := pushFollower(t, argo, streaming(), streaming(signal(7, "acme/cluster")), streaming())
	require.NoError(t, f.Step(t.Context()))
	argo.refusals = 1
	require.ErrorContains(t, f.Step(t.Context()), "the API server refused the refresh", "signal 7's")

	require.NoError(t, f.Step(t.Context()))

	assert.Equal(t, []string{"", "", ""}, route.lastIDs(), "the platform replays nothing to a stream that names no id")
	assert.Equal(t, [][]string{{"cluster", "shop"}, {"cluster", "shop"}}, argo.refreshed)
}

func TestPushFollow_AFirstSignalWhoseRefreshAlwaysFailsIsPassedOverWithTheRefreshOfEveryApplicationThatMakesUpForIt(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster"})
	f, route, log := pushFollower(t, argo, streaming(), streaming(signal(7, "acme/cluster")), streaming())
	require.NoError(t, f.Step(t.Context()))
	argo.refusals = 4
	for _, failed := range []string{"signal 7", "every Application", "every Application"} {
		require.ErrorContains(t, f.Step(t.Context()), failed)
	}
	require.NoError(t, f.Step(t.Context()))
	require.Contains(t, log.String(), "passed over the refresh of every Application")

	require.NoError(t, f.Step(t.Context()))

	assert.Equal(t, []string{"", "", "", "", "", "7"}, route.lastIDs(), "the signal is behind the listener, so the next one is replayed")
}

func TestPushFollow_ARefreshHasThreeTriesOfItsOwnAfterAnotherFailedTwice(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster"})
	f, _, log := pushFollower(t, argo, streaming(signal(7, "acme/cluster")), streaming(signal(8, "acme/cluster")), streaming(signal(8, "acme/cluster")),
		refused(http.StatusBadRequest), streaming())
	require.NoError(t, f.Step(t.Context()))
	argo.refusals = 4
	for range 2 {
		require.ErrorContains(t, f.Step(t.Context()), "signal 8")
	}
	require.ErrorContains(t, f.Step(t.Context()), "400")

	for range 2 {
		assert.ErrorContains(t, f.Step(t.Context()), "every Application")
	}
	require.NoError(t, f.Step(t.Context()))

	assert.NotContains(t, log.String(), "passed over")
	assert.Equal(t, [][]string{{"cluster"}, {"cluster"}, {"cluster"}}, argo.refreshed, "every Application, signal 7's, then every Application again")
}

func TestPushFollow_PassesOverARefreshThatFailedOnThreeStreamsAndAppliesTheNextSignal(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster", "shop": "https://github.com/acme/shop"})
	first, later := streaming(signal(7, "acme/cluster")), streaming(signal(8, "acme/shop"), signal(9, "acme/cluster"))
	f, route, log := pushFollower(t, argo, first, first, first, later)

	for _, passed := range []string{"every Application", "signal 8"} {
		argo.refusals = 3
		assert.ErrorContains(t, f.Step(t.Context()), "the API server refused the refresh", "%s on the first stream", passed)
		assert.ErrorContains(t, f.Step(t.Context()), "the API server refused the refresh", "%s on the second", passed)
		assert.NotContains(t, log.String(), passed)
		require.NoError(t, f.Step(t.Context()), "%s on the third", passed)
		assert.Contains(t, log.String(), passed)
	}

	assert.Equal(t, [][]string{{"cluster"}, {"cluster"}}, argo.refreshed, "signals 7 and 9")
	assert.Equal(t, []string{"", "", "", "7", "7", "7"}, route.lastIDs())
}

func TestPushFollow_RefreshesEveryApplicationAtMostOnceInThreeMinutesWhileNoSignalGaveAnID(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster"})
	f, _, _ := pushFollower(t, argo, streaming())
	now := time.Now()
	f.Now = func() time.Time { return now }

	for _, stream := range []struct {
		after     time.Duration
		refreshes int
	}{{0, 1}, {10 * time.Second, 1}, {2*time.Minute + 49*time.Second, 1}, {time.Second, 2}} {
		now = now.Add(stream.after)
		require.NoError(t, f.Step(t.Context()))
		assert.Len(t, argo.refreshed, stream.refreshes, "a stream %s after the one before", stream.after)
	}
}

func TestPushFollow_ARefusedApplicationKeepsNoOtherBackAndEachRefreshHasATimeLimitOfItsOwn(t *testing.T) {
	f, _, _ := pushFollower(t, nil, streaming())
	var asked []string
	var limits []time.Time
	f.Cluster = report.KubectlCluster{Run: func(ctx context.Context, _ []byte, _ string, args ...string) ([]byte, error) {
		switch args[0] {
		case "get":
			return []byte(`{"items":[{"metadata":{"name":"a"},"spec":{"source":{"repoURL":"https://github.com/acme/a"}}},
				{"metadata":{"name":"b"},"spec":{"source":{"repoURL":"https://github.com/acme/b"}}}]}`), nil
		case "annotate":
			asked = append(asked, args[2])
			limit, _ := ctx.Deadline()
			limits = append(limits, limit)
			if args[2] == "a" {
				return nil, errors.New("another policy refused it")
			}
		}
		return []byte("a-token"), nil
	}}

	assert.ErrorContains(t, f.Step(t.Context()), "another policy refused it")

	require.Equal(t, []string{"a", "b"}, asked)
	assert.True(t, limits[1].After(limits[0]) && !limits[0].IsZero(), "the limits of the two refreshes: %v", limits)
}

func TestPushFollow_LogsASignalItCannotReadAndAppliesTheNext(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster"})
	f, route, log := pushFollower(t, argo, streaming("id: 7\nevent: commit\ndata: {\"repository\":\n\n", "id: 8\nevent: later\ndata: {}\n\n",
		signal(9, "acme/cluster")), streaming())

	require.NoError(t, f.Step(t.Context()))
	require.NoError(t, f.Step(t.Context()))

	assert.Len(t, argo.refreshed, 2, "every Application, then signal 9's")
	assert.Equal(t, []string{"", "9"}, route.lastIDs())
	assert.Contains(t, log.String(), "signal 7")
}

func TestPushFollow_LogsWhatTheStreamSentOnOneLine(t *testing.T) {
	const forged = "acme/cluster\npush listener: asked Argo CD to refresh shop"
	argo := argoReading(map[string]string{"cluster": "https://github.com/" + forged})
	f, _, log := pushFollower(t, argo, streaming(signal(6, "acme/none")), streaming(signal(7, forged)))
	require.NoError(t, f.Step(t.Context()))
	log.Reset()
	argo.refusals = 3
	for range 2 {
		require.ErrorContains(t, f.Step(t.Context()), "signal 7")
	}

	require.NoError(t, f.Step(t.Context()))

	assert.Contains(t, log.String(), "passed over signal 7")
	assert.Equal(t, 1, strings.Count(log.String(), "\n"), "lines logged for one signal: %q", log.String())
}

func TestPushFollow_OpensTheStreamUnderATenMinuteTokenOfItsOwnAccountForTheSignalsAlone(t *testing.T) {
	argo := &fakeArgo{}
	f, route, _ := pushFollower(t, argo, streaming())

	require.NoError(t, f.Step(t.Context()))

	assert.Equal(t, []mintedToken{{"mitstack-node", pushListener, []string{"https://example.com", "cluster-signals"}, 10 * time.Minute}}, argo.minted)
	opened := route.opened[0]
	assert.Equal(t, "GET /v1/cluster-signals/sub_0123456789ab", opened.Method+" "+opened.URL.Path)
	assert.Equal(t, "Bearer token-of-"+pushListener, opened.Header.Get("Authorization"))
	assert.Empty(t, argo.refreshed, "a cluster with no Application")
}

func TestPushFollow_ARefusedStreamFailsNamingTheStatusAndForgetsAnIDThePlatformCannotRead(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster"})
	f, route, _ := pushFollower(t, argo, streaming(signal(7, "acme/cluster")), refused(http.StatusServiceUnavailable), refused(http.StatusBadRequest), streaming())
	require.NoError(t, f.Step(t.Context()))

	assert.ErrorContains(t, f.Step(t.Context()), `503: {"error": "the reason"}`, "the platform's own words, on one line")
	assert.ErrorContains(t, f.Step(t.Context()), "400")
	require.NoError(t, f.Step(t.Context()))

	assert.Equal(t, []string{"", "7", "7", ""}, route.lastIDs())
	assert.Len(t, argo.refreshed, 3, "every Application again once the id is gone")
}

func TestPushFollow_KeepsItsTokenOutOfARefusalThatRepeatsIt(t *testing.T) {
	f, _, _ := pushFollower(t, &fakeArgo{}, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, strings.Repeat("x", 490)+r.Header.Get("Authorization"))
	})

	err := f.Step(t.Context())

	require.ErrorContains(t, err, "502")
	assert.NotContains(t, err.Error(), "token-of", "a token that the refusal's length limit cuts in two")
}

func TestPushFollow_FailsOnAStreamThatEndsHavingCarriedNothing(t *testing.T) {
	f, _, _ := pushFollower(t, &fakeArgo{}, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
	})

	assert.ErrorContains(t, f.Step(t.Context()), "carried nothing")
}

func TestPushFollow_LogsASignalWhoseRepositoryNoApplicationReads(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster"})
	f, _, log := pushFollower(t, argo, streaming(signal(7, "acme/none")))

	require.NoError(t, f.Step(t.Context()))

	assert.Contains(t, log.String(), "acme/none")
}

func TestPushFollow_FailsOnAnAnswerThatIsNoEventStreamAndRefreshesNothing(t *testing.T) {
	argo := argoReading(map[string]string{"cluster": "https://github.com/acme/cluster"})
	f, _, _ := pushFollower(t, argo, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, "<p>Hello</p>\n\n")
	})

	assert.ErrorContains(t, f.Step(t.Context()), "text/html")
	assert.Empty(t, argo.refreshed)
}

func TestPushFollow_EndsAStreamThatFallsSilentNamingWhatItWaitedFor(t *testing.T) {
	argo := &fakeArgo{}
	f, _, _ := pushFollower(t, argo, func(w http.ResponseWriter, r *http.Request) {
		streaming()(w, r)
		w.(http.Flusher).Flush()
		<-t.Context().Done()
	})
	// The Applications are listed once the stream is open, and the next line it carries starts the limit anew.
	argo.listing = func() { f.Silence = 20 * time.Millisecond }

	err := f.Step(t.Context())

	assert.ErrorContains(t, err, "silent")
	assert.ErrorContains(t, err, "reading the signal stream")
}

func TestPushFollow_EndsAStreamThatNeverCarriesALine(t *testing.T) {
	f, _, _ := pushFollower(t, &fakeArgo{}, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush()
		<-t.Context().Done()
	})
	// The limit covers opening the stream too, which takes a busy machine longer than milliseconds.
	f.Silence = 5 * time.Second

	err := f.Step(t.Context())

	assert.ErrorContains(t, err, "silent")
	assert.ErrorContains(t, err, "reading the signal stream")
}

func TestPushFollow_RunOpensAStreamAfterEachThatEndsAndAtMostOneInEveryRetry(t *testing.T) {
	const retry = 50 * time.Millisecond
	ctx, stop := context.WithCancel(t.Context())
	var opened []time.Time
	opening := func(answer http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			opened = append(opened, time.Now())
			answer(w, r)
		}
	}
	f, _, log := pushFollower(t, &fakeArgo{}, opening(streaming()), opening(refused(http.StatusServiceUnavailable)),
		opening(func(http.ResponseWriter, *http.Request) { stop() }))

	started := time.Now()
	assert.ErrorIs(t, f.Run(ctx, retry), context.Canceled)

	require.Len(t, opened, 3)
	assert.GreaterOrEqual(t, opened[2].Sub(started), 2*retry, "three streams, one of them refused")
	assert.Contains(t, log.String(), "503")
}

func TestKubectlCluster_ReadsWhatEachApplicationReadsAPageAtATimeAndAsksForANormalRefreshAlone(t *testing.T) {
	var ran []string
	cluster := report.KubectlCluster{Run: func(_ context.Context, _ []byte, name string, args ...string) ([]byte, error) {
		ran = append(ran, strings.Join(append([]string{name}, args...), " "))
		if !strings.Contains(args[len(args)-1], "continue=") {
			return []byte(`{"metadata":{"continue":"page/2"},"items":[
				{"metadata":{"name":"one"},"spec":{"source":{"repoURL":"https://github.com/acme/cluster"}}}]}`), nil
		}
		return []byte(`{"metadata":{},"items":[
			{"metadata":{"name":"many"},"spec":{"sources":[{"repoURL":"https://charts.example.com"},{"repoURL":"https://github.com/acme/shop"}]}},
			{"metadata":{"name":"asked","annotations":{"argocd.argoproj.io/refresh":"hard"}},"spec":{"source":{"repoURL":"https://github.com/acme/cluster"}}}]}`), nil
	}}

	repositories, err := cluster.Applications(t.Context())
	require.NoError(t, err)
	require.NoError(t, cluster.Refresh(t.Context(), []string{"many", "one"}))

	assert.Equal(t, map[string][]string{"one": {"https://github.com/acme/cluster"}, "many": {"https://charts.example.com", "https://github.com/acme/shop"}},
		repositories, "an Application already asked for a refresh is left out")
	assert.Equal(t, []string{
		"kubectl get --raw /apis/argoproj.io/v1alpha1/namespaces/argocd/applications?limit=100",
		"kubectl get --raw /apis/argoproj.io/v1alpha1/namespaces/argocd/applications?continue=page%2F2&limit=100",
		"kubectl annotate applications.argoproj.io many argocd.argoproj.io/refresh=normal --namespace argocd --field-manager mitstack-push-listener",
		"kubectl annotate applications.argoproj.io one argocd.argoproj.io/refresh=normal --namespace argocd --field-manager mitstack-push-listener",
	}, ran)
}

func TestManifests_ThePushListenerAndTheStateWatcherReachTheAPIServerDNSAndThePlatformOnItsURLsPortAndNothingReachesThem(t *testing.T) {
	for program, render := range map[string]func(report.Inputs) ([]byte, error){pushListener: report.PushListenerManifests, stateWatcher: report.StateWatcherManifests} {
		for url, platform := range map[string]string{
			"https://api.example.com/v1/cluster-reports":   "egress to api.example.com on 443/TCP",
			"https://203.0.113.80/v1/cluster-reports":      "egress to CIDR 203.0.113.80/32 on 443/TCP",
			"https://203.0.113.80:8443/v1/cluster-reports": "egress to CIDR 203.0.113.80/32 on 8443/TCP",
		} {
			rendered, err := render(inputs(url))
			require.NoError(t, err)
			docs := testutil.Documents(t, rendered)
			endpoints := map[string]testutil.CiliumEndpoint{
				program:  testutil.Endpoint("mitstack-node", nil, testutil.Labels(t, testutil.Named(t, docs, "Deployment", program), "spec", "template", "metadata", "labels")),
				"dns":    testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
				"report": testutil.Endpoint("mitstack-node", nil, map[string]string{"app.kubernetes.io/name": "mitstack-node-report"}),
			}
			policy := testutil.Named(t, docs, "CiliumNetworkPolicy", program)

			assert.ElementsMatch(t, []string{"egress with dns on 53/UDP 53/TCP through the DNS proxy", "egress to entity kube-apiserver on 6443/TCP", platform},
				testutil.Grants(t, policy, endpoints, program), "%s and a platform at %s", program, url)
			assert.Empty(t, testutil.Grants(t, policy, endpoints, "report"))
			assert.NotEmpty(t, testutil.Field(t, policy, "spec", "ingress"), "a policy that names no ingress lets every caller in")
		}
	}
}
