package robotclustertest

import (
	"bytes"
	"context"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// WorkerClaim is the role of the firewall that holds the dedicated server for one call.
const WorkerClaim controlplane.Role = "worker-claim"

// ClaimedAt is the label with the time of that claim.
const ClaimedAt = "mitstack.dev/claimed-at"

// LoginFailed is the answer of a helper the rescue system let in at no try.
const LoginFailed = "exit 255\nssh: connect to host 203.0.113.50 port 22: Connection timed out\n"

// ClaimAt stands a claim another call made at the time at, with its labels changed by edit when edit is not nil.
func (e *Env) ClaimAt(at time.Time, edit func(labels map[string]string)) int64 {
	e.T.Helper()
	labels := e.Plane().Labels(WorkerClaim)
	labels[controlplane.KeyMadeBy], labels[ClaimedAt] = "another-call", strconv.FormatInt(at.Unix(), 10)
	if edit != nil {
		edit(labels)
	}
	fw, err := e.Cloud.CreateFirewall(context.Background(), controlplane.FirewallSpec{Name: e.Plane().Name(WorkerClaim), Labels: labels})
	require.NoError(e.T, err, "the claim of another call")
	return fw.ID
}

// Claims are the firewalls that stand under the claim's name, whatever their labels.
func (e *Env) Claims() []int64 {
	var ids []int64
	for id, fw := range e.Cloud.Firewalls {
		if fw.Name == e.Plane().Name(WorkerClaim) {
			ids = append(ids, id)
		}
	}
	return ids
}

// SubscribeUntil sends a subscribe a minute as the fakes progress, until done reads true, failing on a refusal.
func (e *Env) SubscribeUntil(what string, done func() bool) {
	e.T.Helper()
	for range rounds {
		e.EnsureOrWait(what)
		if done() {
			return
		}
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
	}
	e.T.Fatalf("%s: not done after %d subscribes: %v", what, rounds, e.EventsSoFar())
}

// UntilWriteIsNext subscribes until the next call begins the write of the dedicated server.
func (e *Env) UntilWriteIsNext() {
	e.T.Helper()
	for range rounds {
		if len(e.ByRole(robotcluster.RoleImageServer)) > 0 {
			return
		}
		e.EnsureOrWait("a subscribe before the image server stands")
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
	}
	e.T.Fatalf("no image server stands after %d subscribes: %v", rounds, e.EventsSoFar())
}

// WriteBegun is whether the write waits on its one helper with the network recording it running.
func (e *Env) WriteBegun() bool { return e.helperAt(robotcluster.WorkerRunning) }

func (e *Env) helperAt(progress string) bool {
	return len(e.Helpers()) == 1 && e.Network().Labels[robotcluster.KeyWorkerInstall] == progress
}

// UntilWrite drives a subscribe through the hooks the platform sends until WriteBegun.
func (e *Env) UntilWrite() {
	e.T.Helper()
	e.UntilHelper(robotcluster.WorkerRunning)
}

// UntilHelper drives a subscribe through the hooks the platform sends until one helper stands with the network recording progress.
func (e *Env) UntilHelper(progress string) {
	e.T.Helper()
	first, last := e.DrivenUntil("subscribe", func() bool { return e.helperAt(progress) })
	require.NoError(e.T, first.Err(), "the subscribe")
	require.True(e.T, e.helperAt(progress), "the drive ended before a helper stood with the worker's progress %q: %s", progress, last.Detail)
}

// RecordWorker sets the network's worker labels to labels, dropping each key labels maps to "".
func (e *Env) RecordWorker(labels map[string]string) {
	e.T.Helper()
	network := e.Network()
	next := maps.Clone(network.Labels)
	for k, v := range labels {
		if v == "" {
			delete(next, k)
			continue
		}
		next[k] = v
	}
	require.NoError(e.T, e.Cloud.SetNetworkLabels(context.Background(), network.ID, next))
}

// UnrecordHelper takes the running step's helper out of the network's labels, as a call cut off before it recorded one leaves them.
func (e *Env) UnrecordHelper(progress string) controlplane.Server {
	e.T.Helper()
	e.RecordWorker(map[string]string{robotcluster.KeyWorkerHelper: "", robotcluster.KeyWorkerMailbox: "",
		robotcluster.KeyWorkerPrepared: "", robotcluster.KeyWorkerBooted: "", robotcluster.KeyWorkerInstall: progress})
	return e.Helpers()[0]
}

// AnswerStep deposits answer as the helper of the step the network records.
func (e *Env) AnswerStep(answer string) {
	e.T.Helper()
	require.NoError(e.T, e.Mail.Deposit(e.Network().Labels[robotcluster.KeyWorkerMailbox], []byte(answer)), "the helper's deposit")
}

// HeldReset carries out the first reset its instance sends only once LetGo runs, however long ago that instance stopped waiting.
type HeldReset struct {
	// LetGo has Robot carry the reset out, and CarriedOut is closed once it has.
	LetGo         func()
	CarriedOut    chan struct{}
	reached, goOn chan struct{}
	first         sync.Once
	sent          atomic.Int64
}

func (h *HeldReset) RoundTrip(r *http.Request) (*http.Response, error) {
	// net/http sends no request of a call that has ended.
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	h.sent.Add(1)
	held := false
	if strings.HasPrefix(r.URL.Path, "/reset/") {
		h.first.Do(func() { held = true })
	}
	if !held {
		return Providers.RoundTrip(r)
	}
	defer close(h.CarriedOut)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	late := r.Clone(context.WithoutCancel(r.Context()))
	late.Body = io.NopCloser(bytes.NewReader(body))
	close(h.reached)
	<-h.goOn
	return Providers.RoundTrip(late)
}

// OwnerStopsAtItsReset begins a write whose owner's call ends while Robot still holds its reset, and has a second
// instance go on with it once the owner's claim is old; no helper logs in while HelperSilent stands.
func (e *Env) OwnerStopsAtItsReset() *HeldReset {
	e.T.Helper()
	e.UntilWriteIsNext()
	slow := &HeldReset{reached: make(chan struct{}), goOn: make(chan struct{}), CarriedOut: make(chan struct{})}
	owner, d := e.InstanceSending(Changes(slow)), e.Desired()
	slow.LetGo = sync.OnceFunc(func() { close(slow.goOn) })
	e.T.Cleanup(slow.LetGo)
	ctx, end := context.WithCancel(context.Background())
	defer end()
	ended := make(chan error, 1)
	go func() {
		_, _, err := owner.EnsureResourcesOwning(ctx, d)
		ended <- err
	}()
	select {
	case <-slow.reached:
	case err := <-ended:
		e.T.Fatalf("the owner's call ended before it reset the server: %v", err)
	}
	sent := slow.sent.Load()

	e.Now = e.Now.Add(contract.VerbTimeout)
	end()
	assert.ErrorIs(e.T, <-ended, context.Canceled, "the owner's call")
	// The owner's helper reaches no rescue system, since its reset has not come.
	e.HelperSilent = true
	owned, begun := e.Helpers(), e.Now
	require.Len(e.T, owned, 1, "the owner's helper")
	e.SubscribeUntil("the subscribes of a second instance until the write is recorded", e.WriteBegun)
	assert.GreaterOrEqual(e.T, e.Now.Sub(begun), controlplane.InstallWait-contract.VerbTimeout, "the wait for the owner's claim")
	assert.Equal(e.T, owned[0].ID, e.Helpers()[0].ID, "the helper the second instance records")
	assert.Equal(e.T, sent, slow.sent.Load(), "the changes the owner sent, none of them after its call ended")
	return slow
}

// Watched is the Hetzner client of an instance whose claim, helper and network label calls a test interferes with.
type Watched struct {
	controlplane.API
	BeforeClaim  func()
	AfterClaim   func() error
	AfterLabels  func()
	BeforeHelper func(ctx context.Context)
	BeforeDelete func()
}

// Watch restarts the operator on a Hetzner client that w watches.
func (e *Env) Watch(w Watched) {
	cloudAPI := e.Config.CloudAPI
	e.Config.CloudAPI = func(token string) controlplane.API {
		w := w
		w.API = cloudAPI(token)
		return w
	}
	e.Restart()
}

func (w Watched) DeleteServer(ctx context.Context, id int64) error {
	if w.BeforeDelete != nil {
		w.BeforeDelete()
	}
	return w.API.DeleteServer(ctx, id)
}

func (w Watched) CreateFirewall(ctx context.Context, spec controlplane.FirewallSpec) (controlplane.Firewall, error) {
	claiming := spec.Labels[controlplane.KeyRole] == string(WorkerClaim)
	if claiming && w.BeforeClaim != nil {
		w.BeforeClaim()
	}
	fw, err := w.API.CreateFirewall(ctx, spec)
	if claiming && w.AfterClaim != nil && err == nil {
		if err := w.AfterClaim(); err != nil {
			return controlplane.Firewall{}, err
		}
	}
	return fw, err
}

func (w Watched) SetNetworkLabels(ctx context.Context, id int64, labels map[string]string) error {
	err := w.API.SetNetworkLabels(ctx, id, labels)
	if w.AfterLabels != nil && err == nil {
		w.AfterLabels()
	}
	return err
}

func (w Watched) CreateServers(ctx context.Context, specs ...controlplane.ServerSpec) ([]controlplane.Server, error) {
	if w.BeforeHelper != nil && specs[0].Labels[controlplane.KeyRole] == string(robotcluster.RoleHelper) {
		w.BeforeHelper(ctx)
	}
	return w.API.CreateServers(ctx, specs...)
}
