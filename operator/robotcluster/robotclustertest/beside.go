package robotclustertest

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// heldFromClaim holds an instance before one of the changes it sends from its claim of the dedicated server on, and
// counts none at GitHub, which no step on that server waits for.
type heldFromClaim struct {
	// at numbers the change it holds, the claim being 1, and sent is how many of them the instance sent.
	at, sent   int
	held, goOn chan struct{}
}

func (h *heldFromClaim) change() {
	if h.sent++; h.sent == h.at {
		close(h.held)
		<-h.goOn
	}
}

func (h *heldFromClaim) RoundTrip(r *http.Request) (*http.Response, error) {
	if h.sent > 0 && !strings.HasPrefix(r.URL.Path, "/repos/") {
		h.change()
	}
	return Providers.RoundTrip(r)
}

// SubscribeHeld sends the subscribes of another instance until one is held before change at of those it sends from its
// claim of the dedicated server on, 1 being the claim, and reports false once that server's helper is recorded before.
// The instance goes on when goOn runs, which returns once its call has ended.
func (e *Env) SubscribeHeld(at int) (goOn func(), held bool) {
	e.T.Helper()
	h := &heldFromClaim{at: at, held: make(chan struct{}), goOn: make(chan struct{})}
	cloudAPI := e.Config.CloudAPI
	e.Config.CloudAPI = func(token string) controlplane.API {
		return Watched{API: cloudAPI(token), BeforeClaim: func() {
			if h.sent == 0 {
				h.change()
			}
		}}
	}
	instance, d := e.InstanceSending(Changes(h)), e.Desired()
	e.Config.CloudAPI = cloudAPI
	for range rounds {
		ended := make(chan error, 1)
		go func() {
			_, _, err := instance.EnsureResourcesOwning(context.Background(), d)
			ended <- err
		}()
		select {
		case <-h.held:
			goOn = sync.OnceFunc(func() {
				close(h.goOn)
				// GitHub turns a commit down once an unsubscribe has deleted the repository.
				if err := <-ended; err != nil && e.GitHub.Exists(e.Repo()) {
					assert.True(e.T, Waiting(err), "the held subscribe's answer: %v", err)
				}
			})
			e.T.Cleanup(goOn)
			return goOn, true
		case err := <-ended:
			require.True(e.T, err == nil || Waiting(err), "a subscribe before the held one: %v", err)
		}
		if len(e.Helpers()) == 1 {
			return nil, false
		}
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
	}
	e.T.Fatalf("no helper of the dedicated server after %d subscribes: %v", rounds, e.EventsSoFar())
	return nil, false
}

// RemembersRobot restarts the operator as an instance that read path of Robot now and answers from it for
// robot.ReadWindow. It reads until a repeat reaches no Robot, since any other test's write in the process drops a read.
func (e *Env) RemembersRobot(path string, read func(*robot.Client) error) {
	e.T.Helper()
	client := func(string, string) *robot.Client {
		c := e.Robot.Client()
		c.ReadWindow = robot.ReadWindow
		return c
	}
	for range 1000 {
		require.NoError(e.T, read(client("", "")), "reading %s", path)
		calls := e.Robot.Calls(http.MethodGet, path)
		require.NoError(e.T, read(client("", "")), "reading %s again", path)
		if e.Robot.Calls(http.MethodGet, path) == calls {
			e.Config.RobotClient = client
			e.Restart()
			return
		}
	}
	e.T.Fatalf("the operator never remembered its read of %s", path)
}

// before runs do before the request numbered at of those sent through it, unless over reports true by then. It counts
// Hetzner Cloud lists that follow one another as one request, since the caller changes nothing between them.
type before struct {
	mu          sync.Mutex
	at, sent    int
	listed, ran bool
	over        func() bool
	do          func()
}

func (b *before) RoundTrip(r *http.Request) (*http.Response, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	again := b.listed && r.URL.Path == cloudLists
	if b.listed = r.URL.Path == cloudLists; again {
		return Providers.RoundTrip(r)
	}
	if b.sent++; b.sent == b.at && !b.over() {
		b.ran = true
		b.do()
	}
	return Providers.RoundTrip(r)
}

// UnsubscribeRunning sends an unsubscribe until it waits on Robot no more, and runs meanwhile before the provider call
// numbered at of all it sends. It reports false when the unsubscribe ended, met another call's claim or began to delete
// the Cloud resources before that call, and fails the test when an unsubscribe that waits has deleted a node.
func (e *Env) UnsubscribeRunning(at int, meanwhile func()) (ran bool, err error) {
	e.T.Helper()
	calls := &before{at: at, do: meanwhile, over: func() bool {
		return slices.Contains(e.EventsSoFar(), "deleting the cluster's Hetzner Cloud resources")
	}}
	instance, nodes := e.InstanceSending(calls), len(e.ByRole(controlplane.RoleNode))
	for range rounds {
		_, err = instance.Delete(context.Background(), e.Desired())
		if !Waiting(err) {
			return calls.ran, err
		}
		assert.Len(e.T, e.ByRole(controlplane.RoleNode), nodes, "the nodes left while the unsubscribe waits: %v", err)
		if !calls.ran && len(e.Claims()) > 0 {
			return false, err
		}
		e.Now = e.Now.Add(time.Minute)
	}
	e.T.Fatalf("the unsubscribe still waited after %d calls: %v", rounds, err)
	return calls.ran, err
}
