// The watcher tells mitstack each change of state once, and falls silent while it cannot read the cluster.
package watcher_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/mitstack-eu/block-kit/helpers/statesender"
	"github.com/mitstack-eu/block-kit/verify/platformstandin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	clienttesting "k8s.io/client-go/testing"

	"github.com/mitstack-eu/talos-cluster-kit/cmd/state-watcher/watcher"
)

const (
	origin         = "https://api.example.com"
	readerToken    = "reader-token-of-this-test"
	enrolmentToken = "enrolment-token-of-this-test"
	kid            = "cluster"
	// settled is longer than the sender's two seconds between requests and shorter than its sign of life.
	settled = 4 * time.Second
)

// TestMain drops client-go's error handlers, one of which sleeps from the machine's time to a test's own time, years away.
func TestMain(m *testing.M) {
	utilruntime.ErrorHandlers = nil
	os.Exit(m.Run())
}

// request is one state request the stand-in took.
type request struct {
	Complete    bool                    `json:"complete"`
	Messages    []contract.StateMessage `json:"messages"`
	Facts       []contract.Fact         `json:"facts"`
	FactsHoldAt time.Time               `json:"factsHoldAt"`
	KeySet      json.RawMessage         `json:"keySet"`
}

// ofFactsAlone is whether the request says nothing of how a resource does.
func (r request) ofFactsAlone() bool { return !r.Complete && len(r.Messages) == 0 && len(r.Facts) > 0 }

// rig runs the watcher against a made-up API server and block-kit's stand-in of the platform, all in the test's own time.
type rig struct {
	kube        *fake.Clientset
	dynamic     *dynamicfake.FakeDynamicClient
	cfg         watcher.Config
	platform    *platformstandin.Platform
	reportToken string
	key         ed25519.PrivateKey

	mu       sync.Mutex
	taken    []request
	stating  []request
	seen     int
	busy     time.Time
	away     int
	log      []string
	unready  error
	watching watch.Interface
	events   chan watch.Event
	refusing map[string]error
	opened   map[string][]watch.Interface
}

func newRig(t *testing.T, objects ...runtime.Object) *rig {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	r := &rig{kube: fake.NewClientset(objects...), platform: platformstandin.New(origin, readerToken), key: key,
		refusing: map[string]error{}, opened: map[string][]watch.Interface{}}
	lists := map[schema.GroupVersionResource]string{}
	for kind, resource := range served {
		lists[resource] = kind + "List"
	}
	r.dynamic = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), lists)
	r.cfg = watcher.Config{Cluster: cluster, Kube: r.kube, Dynamic: r.dynamic, Readings: readingsAt, Sender: statesender.Config{
		Origin: origin, Token: func() (string, error) { return r.reportToken, nil }, Client: &http.Client{Transport: r}, Logf: r.logf,
		Prove: func(_ context.Context, body []byte) (string, error) {
			return reportproof.Sign(key, kid, body, origin, time.Now()), nil
		},
	}}
	r.enrol(t)
	r.dynamic.PrependReactor("list", "*", r.refuseList)
	r.dynamic.PrependWatchReactor("*", r.watchDynamic)
	r.kube.PrependWatchReactor("deployments", r.watchDeployments)
	r.kube.PrependReactor("list", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.unready != nil, nil, r.unready
	})
	return r
}

func (r *rig) enrol(t *testing.T) {
	t.Helper()
	digest := sha256.Sum256([]byte(enrolmentToken))
	encoded := strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:]))
	r.call(t, http.MethodPut, platformstandin.PublishPath(cluster.Subscription), readerToken, `{"enrolmentTokenSha256":"`+encoded+`"}`)
	r.call(t, http.MethodPut, platformstandin.BindPath(cluster.Subscription, "sub_app"), readerToken, "")
	var enrolled struct {
		ReportToken string `json:"reportToken"`
	}
	answer := r.call(t, http.MethodPost, "/v1/cluster-enrolments", enrolmentToken, `{"subscriptionId":"`+cluster.Subscription+`"}`)
	require.NoError(t, json.Unmarshal(answer, &enrolled))
	r.reportToken = enrolled.ReportToken
}

// reportNodes sends the cluster's first node report, which records the key set each state request is checked against.
func (r *rig) reportNodes(t *testing.T) {
	t.Helper()
	r.call(t, http.MethodPost, "/v1/cluster-reports", r.reportToken, `{"checks":{"contract":"node-report/v1","names":[]},"jwks":`+
		string(reportproof.KeySet(kid, r.key.Public().(ed25519.PublicKey)))+`,"madeAt":"`+time.Now().UTC().Format(time.RFC3339)+`","state":{"ready":true}}`)
}

func (r *rig) call(t *testing.T, method, path, bearer, body string) []byte {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set(reportproof.Header, reportproof.Sign(r.key, kid, []byte(body), origin, time.Now()))
	rec := httptest.NewRecorder()
	r.platform.ServeHTTP(rec, req)
	require.Less(t, rec.Code, 300, "%s %s answered %s", method, path, rec.Body)
	return rec.Body.Bytes()
}

// RoundTrip hands a request of the watcher to the stand-in, and fails one whose messages the stand-in refuses.
func (r *rig) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	req.Body = io.NopCloser(strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	if wait := r.turnAway(); wait > 0 {
		rec.Header().Set("Retry-After", fmt.Sprintf("%.0f", wait.Seconds()))
		rec.WriteHeader(http.StatusTooManyRequests)
		return rec.Result(), nil
	}
	r.platform.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		return rec.Result(), nil
	}
	var answer struct {
		Refused            []any  `json:"refused"`
		RefusedFacts       []any  `json:"refusedFacts"`
		FactsHoldAtRefused string `json:"factsHoldAtRefused"`
		KeySetRefused      string `json:"keySetRefused"`
	}
	var taken request
	if json.Unmarshal(rec.Body.Bytes(), &answer) != nil || len(answer.Refused)+len(answer.RefusedFacts) > 0 ||
		answer.FactsHoldAtRefused+answer.KeySetRefused != "" || json.Unmarshal(body, &taken) != nil {
		return nil, fmt.Errorf("the stand-in refused a part: %s", rec.Body)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stating = append(r.stating, taken)
	if !taken.ofFactsAlone() {
		r.taken = append(r.taken, taken)
	}
	return rec.Result(), nil
}

// busyUntil has the platform answer each request with 429 and the wait until then.
func (r *rig) busyUntil(until time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.busy = until
}

// turnAway counts a request that comes while the platform is busy, and returns how long it is to wait.
func (r *rig) turnAway() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	wait := time.Until(r.busy)
	if wait > 0 {
		r.away++
	}
	return wait
}

func (r *rig) turnedAway() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.away
}

func (r *rig) logf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log = append(r.log, fmt.Sprintf(format, args...))
}

func (r *rig) logged() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.log, "\n")
}

// after lets passed go by and returns the requests taken since the last call, without those of facts alone.
func (r *rig) after(passed time.Duration) []request {
	time.Sleep(passed)
	synctest.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	since := r.taken[r.seen:]
	r.seen = len(r.taken)
	return since
}

// watchDeployments relays the made-up API server's watch, so a test can end it or have it carry an error.
func (r *rig) watchDeployments(clienttesting.Action) (bool, watch.Interface, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.unready != nil {
		return true, nil, r.unready
	}
	source, err := r.kube.Tracker().Watch(appsv1.SchemeGroupVersion.WithResource("deployments"), "")
	if err != nil {
		return true, nil, err
	}
	events := make(chan watch.Event, 10)
	r.watching, r.events = source, events
	go func() {
		defer close(events)
		for event := range source.ResultChan() {
			events <- event
		}
	}()
	return true, relay{source, events}, nil
}

// relay carries the events of a watch, and ends that watch when the reader stops.
type relay struct {
	watch.Interface
	events chan watch.Event
}

func (r relay) ResultChan() <-chan watch.Event { return r.events }

// endWatch ends the watch of the Deployments after it carried the events last.
func (r *rig) endWatch(t *testing.T, last ...watch.Event) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotNil(t, r.watching, "the watcher watches the Deployments")
	for _, event := range last {
		r.events <- event
	}
	r.watching.Stop()
}

// answerWith has the API server answer each list and watch of the Deployments with err, or normally when it is nil.
func (r *rig) answerWith(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unready = err
}

func (r *rig) set(t *testing.T, object *appsv1.Deployment) {
	t.Helper()
	_, err := r.kube.AppsV1().Deployments(object.Namespace).Update(t.Context(), object, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// start runs the watcher until the test ends and returns the requests it opened with.
func (r *rig) start(t *testing.T) []request {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- watcher.Run(ctx, r.cfg) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-ended)
	})
	return r.after(settled)
}

func states(messages []contract.StateMessage) map[string]contract.MessageState {
	by := map[string]contract.MessageState{}
	for _, message := range messages {
		by[message.Resource] = message.State
	}
	return by
}

func TestRun_OpensWithACompleteListAndThenTellsEachChangeAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1), node("node-a", corev1.ConditionTrue, noon.Add(time.Hour)))
		r.reportNodes(t)

		opening := r.start(t)
		r.set(t, deployment("web", 0, 1))
		lost := r.after(settled)
		r.set(t, deployment("web", 1, 1))
		back := r.after(settled)

		require.Len(t, opening, 1)
		assert.True(t, opening[0].Complete)
		assert.Equal(t, map[string]contract.MessageState{"web": "ok", "example.cluster": "ok"}, states(opening[0].Messages))
		for name, change := range map[string]struct {
			sent          []request
			state, reason string
		}{
			"its last pod is lost": {lost, "down", "No pod of web is ready"},
			"its pod is back":      {back, "ok", ""},
		} {
			require.Len(t, change.sent, 1, name)
			require.Len(t, change.sent[0].Messages, 1, name)
			got := change.sent[0].Messages[0]
			assert.False(t, change.sent[0].Complete, name)
			assert.Equal(t, contract.StateMessage{Subscription: "sub_app", Resource: "web", State: contract.MessageState(change.state),
				Reason: change.reason, JudgedAgainst: digestA, At: got.At}, got, name)
		}
	})
}

func TestRun_NewProbeTimesResourceVersionsAndAPodsNewNameSendNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pods := func(i int) *corev1.Pod {
			return podOf(fmt.Sprintf("web-%d", i), true, running(), corev1.ContainerState{})
		}
		r := newRig(t, deployment("web", 1, 1), pods(0), node("node-a", corev1.ConditionTrue, noon.Add(time.Hour)))
		r.reportNodes(t)
		require.Len(t, r.start(t), 1)

		for i := range 20 {
			web := deployment("web", 1, 1)
			web.ResourceVersion, web.Status.Conditions[0].LastUpdateTime = fmt.Sprint(100+i), metav1.Now()
			// A new annotation raises a Deployment's generation, which its controller notes a moment later.
			web.Generation, web.Status.ObservedGeneration = int64(i+2), int64(i+1)
			r.set(t, web.DeepCopy())
			time.Sleep(time.Second)
			web.Status.ObservedGeneration = web.Generation
			r.set(t, web)
			beating := node("node-a", corev1.ConditionTrue, noon.Add(time.Hour))
			beating.Status.Conditions[0].LastHeartbeatTime = metav1.Now()
			_, err := r.kube.CoreV1().Nodes().Update(t.Context(), beating, metav1.UpdateOptions{})
			require.NoError(t, err)
			next := pods(i + 1)
			next.Status.Conditions[0].LastProbeTime = metav1.Now()
			_, err = r.kube.CoreV1().Pods(next.Namespace).Create(t.Context(), next, metav1.CreateOptions{})
			require.NoError(t, err)
			require.NoError(t, r.kube.CoreV1().Pods(next.Namespace).Delete(t.Context(), pods(i).Name, metav1.DeleteOptions{}))
			time.Sleep(10 * time.Second)
		}

		assert.Empty(t, r.after(settled))
	})
}

func TestRun_SendsSignsOfLifeAndOneCompleteListInAnHourWithoutAChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.reportNodes(t)
		require.Len(t, r.start(t), 1)

		hour := r.after(time.Hour)

		complete := 0
		for _, sent := range hour {
			if sent.Complete {
				complete++
				continue
			}
			assert.Empty(t, sent.Messages, "a sign of life")
		}
		assert.Equal(t, 1, complete, "the complete lists of an hour")
		assert.GreaterOrEqual(t, len(hour), 12, "a request at least every five minutes")
	})
}

func TestRun_TakesUpAWatchThatEndedAndTellsTheNextChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.reportNodes(t)
		r.start(t)

		r.endWatch(t)
		quiet := r.after(settled)
		r.set(t, deployment("web", 0, 1))
		sent := r.after(settled)

		assert.Empty(t, quiet)
		require.Len(t, sent, 1)
		assert.Equal(t, map[string]contract.MessageState{"web": "down"}, states(sent[0].Messages))
	})
}

func TestRun_SendsACompleteListWithTheMissedChangeAfterTheAPIServerBrokeAWatchOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.reportNodes(t)
		r.start(t)

		r.endWatch(t, watch.Event{Type: watch.Error, Object: &apierrors.NewResourceExpired("too old resource version").ErrStatus})
		r.set(t, deployment("web", 0, 1))
		sent := r.after(time.Minute)

		require.Len(t, sent, 1)
		assert.True(t, sent[0].Complete)
		assert.Equal(t, map[string]contract.MessageState{"web": "down", "example.cluster": "ok"}, states(sent[0].Messages))
	})
}

// A sign of life says the states still hold, so none may leave while the watcher cannot know whether they do.
func TestRun_FallsSilentWhileItCannotReadTheClusterAndOpensWithACompleteListOnceItCan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.reportNodes(t)
		r.start(t)

		r.answerWith(errors.New("connection refused"))
		r.endWatch(t)
		r.set(t, deployment("web", 0, 1))
		silent := r.after(2 * time.Hour)
		r.answerWith(nil)
		sent := r.after(2 * time.Minute)

		assert.Empty(t, silent)
		assert.Contains(t, r.logged(), "deployments cannot be read")
		assert.Contains(t, r.logged(), "deployments can be read again")
		require.Len(t, sent, 1)
		assert.True(t, sent[0].Complete)
		assert.Equal(t, map[string]contract.MessageState{"web": "down", "example.cluster": "ok"}, states(sent[0].Messages))
	})
}

// newest is the last message of each resource in requests.
func newest(requests []request) map[string]contract.StateMessage {
	by := map[string]contract.StateMessage{}
	for _, sent := range requests {
		for _, message := range sent.Messages {
			by[message.Resource] = message
		}
	}
	return by
}

func rollingSet(updated int32) *appsv1.StatefulSet {
	want := int32(3)
	return &appsv1.StatefulSet{ObjectMeta: meta("db", "web"), Spec: appsv1.StatefulSetSpec{Replicas: &want, Template: template(digestB)},
		Status: appsv1.StatefulSetStatus{ObservedGeneration: 1, CurrentRevision: "db-1", UpdateRevision: "db-2", UpdatedReplicas: updated}}
}

func rollingAgents(updated int32) *appsv1.DaemonSet {
	return &appsv1.DaemonSet{ObjectMeta: meta("agent", "web"), Spec: appsv1.DaemonSetSpec{Template: template(digestB)},
		Status: appsv1.DaemonSetStatus{ObservedGeneration: 1, DesiredNumberScheduled: 9, UpdatedNumberScheduled: updated, NumberReady: 8}}
}

// scheduledAt is a CronJob whose newest run was due at noon and minutes, and whose last good one ended at noon.
func scheduledAt(minutes int) *batchv1.CronJob {
	schedule := cronJob("nightly", meta("", "web"))
	due, ended := metav1.NewTime(noon.Add(time.Duration(minutes)*time.Minute)), metav1.NewTime(noon)
	schedule.Status = batchv1.CronJobStatus{LastScheduleTime: &due, LastSuccessfulTime: &ended}
	return schedule
}

func begunRun(ready int32) *batchv1.Job {
	return &batchv1.Job{ObjectMeta: ownedBy(meta("nightly-2", "web"), "CronJob", "nightly"), Status: batchv1.JobStatus{Active: 1, Ready: &ready}}
}

func comparedAt(minutes int) *unstructured.Unstructured {
	compared := health("Healthy")
	compared["reconciledAt"] = noon.Add(time.Duration(minutes) * time.Minute).Format(time.RFC3339)
	return application("component-cilium", "", compared)
}

func (r *rig) apply(t *testing.T, objects ...runtime.Object) {
	t.Helper()
	for _, object := range objects {
		resource, tracker := served[object.GetObjectKind().GroupVersionKind().Kind], r.dynamic.Tracker()
		if _, custom := object.(*unstructured.Unstructured); !custom {
			kinds, _, err := scheme.Scheme.ObjectKinds(object)
			require.NoError(t, err)
			resource, _ = apimeta.UnsafeGuessKindToResource(kinds[0])
			tracker = r.kube.Tracker()
		}
		named, err := apimeta.Accessor(object)
		require.NoError(t, err)
		if err := tracker.Update(resource, object, named.GetNamespace()); apierrors.IsNotFound(err) {
			require.NoError(t, tracker.Create(resource, object, named.GetNamespace()))
		} else {
			require.NoError(t, err)
		}
	}
}

// No event tells of a thing that never happens, so only the time that went by can.
func TestRun_SaysWhatHasStoodStillForTooLongWithoutAnyEvent(t *testing.T) {
	for name, tc := range map[string]struct {
		limit         time.Duration
		objects       []runtime.Object
		resource      string
		first, state  contract.MessageState
		reason, image string
	}{
		"a StatefulSet's new pod is refused": {10 * time.Minute, []runtime.Object{rollingSet(1)}, "web", "changing", "down",
			"The new version of db did not become ready in time", digestB},
		"a DaemonSet's new pod never starts": {10 * time.Minute, []runtime.Object{rollingAgents(3)}, "web", "changing", "degraded",
			"The new version of agent did not become ready in time", digestB},
		"no run of a schedule can start": {10 * time.Minute, []runtime.Object{scheduledAt(5), begunRun(0)}, "web", "ok", "degraded",
			"No run of nightly has started for over 10 minutes", ""},
		"a part of the cluster stays unready": {30 * time.Minute, []runtime.Object{application("component-cilium", "", health("Progressing"))},
			cluster.Resource, "ok", "degraded", "The Argo CD application component-cilium has been rolling out for over 30 minutes", ""},
		"an app's application stays unready": {30 * time.Minute, []runtime.Object{application("shop", "web", health("Progressing"))},
			"web", "changing", "degraded", "The Argo CD application shop has been rolling out for over 30 minutes", ""},
		"Argo CD itself does not run": {10 * time.Minute, []runtime.Object{comparedAt(0)}, cluster.Resource, "ok", "degraded",
			"Argo CD has compared no application with Git for over 10 minutes", ""},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t)
				r.reportNodes(t)
				r.apply(t, tc.objects...)

				opening := newest(r.start(t))[tc.resource]
				early := newest(r.after(tc.limit - time.Minute))
				late := newest(r.after(2 * time.Minute))[tc.resource]

				assert.Equal(t, tc.first, opening.State)
				assert.Empty(t, early, "the changes before its time is over")
				assert.Equal(t, tc.state, late.State)
				assert.Contains(t, late.Reason, tc.reason)
				assert.Equal(t, tc.image, late.JudgedAgainst)
			})
		})
	}
}

func TestRun_SaysNothingOfWhatIsSlowAndStillMoves(t *testing.T) {
	for name, at := range map[string]func(int) []runtime.Object{
		"a DaemonSet that rolls node by node":   func(i int) []runtime.Object { return []runtime.Object{rollingAgents(int32(i))} },
		"a scheduled run that works for hours":  func(int) []runtime.Object { return []runtime.Object{scheduledAt(5), begunRun(1)} },
		"applications Argo CD goes on to check": func(i int) []runtime.Object { return []runtime.Object{comparedAt(6 * i)} },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t)
				r.reportNodes(t)
				r.apply(t, at(0)...)
				require.Len(t, r.start(t), 1)

				for i := range 8 {
					r.apply(t, at(i+1)...)
					assert.Empty(t, newest(r.after(6*time.Minute)))
				}
			})
		})
	}
}

func TestRun_SendsNothingBeforeItHasReadEveryKindOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.reportNodes(t)
		r.answerWith(errors.New("forbidden"))

		opening := r.start(t)
		later := r.after(time.Hour)

		assert.Empty(t, opening)
		assert.Empty(t, later)
		assert.Contains(t, r.logged(), "deployments cannot be read")
	})
}

func TestRun_SendsACompleteListOnceAResourceIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.reportNodes(t)
		r.start(t)

		require.NoError(t, r.kube.AppsV1().Deployments("app-shop").Delete(t.Context(), "web", metav1.DeleteOptions{}))
		sent := r.after(settled)

		require.Len(t, sent, 1)
		assert.True(t, sent[0].Complete)
		assert.Equal(t, map[string]contract.MessageState{"example.cluster": "ok"}, states(sent[0].Messages))
	})
}

func TestRun_WaitsAsLongAsThePlatformAskedAlthoughResourcesAreGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1), deployment("api", 1, 1), deployment("shop", 1, 1))
		r.reportNodes(t)
		r.start(t)

		r.busyUntil(time.Now().Add(10 * time.Minute))
		r.set(t, deployment("web", 0, 1))
		r.after(settled)
		require.Equal(t, 1, r.turnedAway(), "the request the platform answers with a wait")
		for _, name := range []string{"web", "api", "shop"} {
			require.NoError(t, r.kube.AppsV1().Deployments("app-shop").Delete(t.Context(), name, metav1.DeleteOptions{}))
			assert.Empty(t, r.after(time.Minute))
		}
		assert.Equal(t, 1, r.turnedAway(), "the requests before the wait was over")
		sent := r.after(10 * time.Minute)

		require.NotEmpty(t, sent)
		assert.True(t, sent[0].Complete)
		assert.Equal(t, map[string]contract.MessageState{"example.cluster": "ok"}, states(sent[0].Messages))
	})
}

func TestRun_WaitsAsLongAsThePlatformAskedAlthoughTheClusterWasUnreadableMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.reportNodes(t)
		r.start(t)

		r.busyUntil(time.Now().Add(10 * time.Minute))
		r.set(t, deployment("web", 0, 1))
		r.after(settled)
		require.Equal(t, 1, r.turnedAway(), "the request the platform answers with a wait")
		for range 2 {
			r.answerWith(errors.New("connection refused"))
			r.endWatch(t)
			assert.Empty(t, r.after(time.Minute))
			r.answerWith(nil)
			assert.Empty(t, r.after(2*time.Minute))
		}
		assert.Equal(t, 1, r.turnedAway(), "the requests before the wait was over")
		sent := r.after(10 * time.Minute)

		require.NotEmpty(t, sent)
		assert.True(t, sent[0].Complete)
		assert.Equal(t, map[string]contract.MessageState{"web": "down", "example.cluster": "ok"}, states(sent[0].Messages))
	})
}

func TestRun_LogsThePlatformsRefusalWithItsStatusAndSendsOnceTheFirstNodeReportIsIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))

		opening := r.start(t)
		r.reportNodes(t)
		sent := r.after(2 * time.Minute)

		assert.Empty(t, opening)
		assert.Contains(t, r.logged(), "mitstack answered 503")
		require.Len(t, sent, 1)
		assert.True(t, sent[0].Complete)
	})
}

func TestRun_StartsWithoutTheKeptTimesWhenTheirFileCannotBeRead(t *testing.T) {
	file := filepath.Join(t.TempDir(), "times.json")
	require.NoError(t, os.WriteFile(file, []byte("{half"), 0o600))
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.cfg.Sender.TimeFile = file
		r.reportNodes(t)

		opening := r.start(t)

		assert.Len(t, opening, 1)
		assert.Contains(t, r.logged(), "starts without the times it kept")
	})
}

func TestRun_CutsALongReasonAt256CharactersWithoutSplittingOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		long := application("shop", "web", withCondition("SyncError", strings.Repeat("é", 300)))
		_, err := r.dynamic.Resource(schema.GroupVersionResource{Group: "argoproj.io", Version: "v1alpha1", Resource: "applications"}).
			Namespace("argocd").Create(t.Context(), long, metav1.CreateOptions{})
		require.NoError(t, err)

		opening := r.start(t)

		require.Len(t, opening, 1)
		require.Len(t, opening[0].Messages, 2)
		for _, message := range opening[0].Messages {
			if message.Resource == "web" {
				assert.Equal(t, 256, utf8.RuneCountInString(message.Reason))
				assert.Regexp(t, "é…$", message.Reason)
			}
		}
	})
}

func TestRun_ListsAndWatchesLabelledObjectsAndOnlyTheKindsTheClusterHolds(t *testing.T) {
	const labelled = "mitstack.dev/resource,mitstack.dev/subscription"
	ofFacts := []string{"/applications", "/appprojects", "/clusters", "/databaseroles", "/databases", "mitstack-node/configmaps", "/deployments",
		"/externalsecrets", "/ingresses", "/limitranges", "/namespaces", "/networkpolicies", "/nodes", "/objectstores", "/persistentvolumeclaims",
		"/pods", "/resourcequotas", "/rolebindings", "/roles", "/serviceaccounts", "/services"}
	for name, tc := range map[string]struct {
		argoCD, runners string
		want            []string
	}{
		"a cluster with Argo CD and runners": {"argocd", "mitstack-runners", []string{"argocd/applications", "mitstack-runners/ephemeralrunners"}},
		"a cluster with neither":             {"", "", nil},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t)
				r.cfg.ArgoCDNamespace, r.cfg.RunnersNamespace = tc.argoCD, tc.runners
				r.reportNodes(t)
				r.start(t)

				selectors := map[string]string{}
				for _, action := range r.kube.Actions() {
					require.Contains(t, []string{"list", "watch"}, action.GetVerb(), "what the watcher asks of the API server")
					if list, ok := action.(clienttesting.ListAction); ok {
						selectors[action.GetResource().Resource] = list.GetListRestrictions().Labels.String()
					}
				}
				want := map[string]string{}
				for _, name := range append(tc.want, ofFacts...) {
					want[name] = ""
				}
				for _, name := range []string{"appprojects", "deployments", "externalsecrets", "limitranges", "namespaces", "networkpolicies",
					"resourcequotas", "rolebindings", "roles", "serviceaccounts", "services"} {
					want["/"+name] = "mitstack.dev/subscription"
				}
				read := map[string]string{}
				for _, action := range r.dynamic.Actions() {
					require.Contains(t, []string{"list", "watch"}, action.GetVerb(), "what the watcher asks of the API server")
					if list, ok := action.(clienttesting.ListAction); ok {
						read[action.GetNamespace()+"/"+action.GetResource().Resource] = list.GetListRestrictions().Labels.String()
					}
				}

				assert.Equal(t, map[string]string{"deployments": labelled, "statefulsets": labelled, "daemonsets": labelled,
					"cronjobs": labelled, "jobs": labelled, "pods": labelled, "nodes": ""}, selectors)
				assert.Equal(t, want, read, "what the watcher reads by its generic client, of which none is a Secret or an event")
			})
		})
	}
}

func TestTokenProof_MintsATenMinuteTokenOfItsOwnAccountForThePlatformAndTheBodyAlone(t *testing.T) {
	kube := fake.NewClientset()
	var asked clienttesting.CreateActionImpl
	kube.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		asked = action.(clienttesting.CreateActionImpl)
		return true, &authenticationv1.TokenRequest{Status: authenticationv1.TokenRequestStatus{Token: "a.b.c"}}, nil
	})
	body := []byte(`{"messages":[]}`)

	proof, err := watcher.TokenProof(kube, "mitstack-node", "watcher", origin)(t.Context(), body)

	require.NoError(t, err)
	require.Equal(t, "a.b.c", proof)
	assert.Equal(t, "mitstack-node/watcher/token", asked.Namespace+"/"+asked.Name+"/"+asked.Subresource)
	spec := asked.Object.(*authenticationv1.TokenRequest).Spec
	assert.Equal(t, []string{origin, reportproof.Audience(body)}, spec.Audiences)
	assert.Equal(t, int64(600), *spec.ExpirationSeconds)
}
