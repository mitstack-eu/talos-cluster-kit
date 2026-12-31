package watcher

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/mitstack-eu/block-kit/helpers/statesender"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

// proofSeconds is the shortest life the API server gives a token.
const proofSeconds = 600

// Config is what the watcher reads the cluster with and tells mitstack by.
type Config struct {
	Cluster
	Kube kubernetes.Interface
	// Dynamic reads the Argo CD applications and the runners.
	Dynamic dynamic.Interface
	Sender  statesender.Config
}

// TokenProof proves a request with a token of the watcher's own account for origin and for this one body.
func TokenProof(kube kubernetes.Interface, namespace, account, origin string) func(context.Context, []byte) (string, error) {
	return func(ctx context.Context, body []byte) (string, error) {
		life := int64(proofSeconds)
		minted, err := kube.CoreV1().ServiceAccounts(namespace).CreateToken(ctx, account, &authenticationv1.TokenRequest{
			Spec: authenticationv1.TokenRequestSpec{Audiences: []string{origin, reportproof.Audience(body)}, ExpirationSeconds: &life},
		}, metav1.CreateOptions{})
		if err != nil {
			return "", err
		}
		return minted.Status.Token, nil
	}
}

// Run tells mitstack how each resource of the cluster does until ctx ends, and nothing while part of the cluster cannot be read.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Sender.Logf == nil {
		cfg.Sender.Logf = log.Printf
	}
	logf := func(format string, args ...any) { cfg.Sender.Logf("state-watcher: "+format, args...) }
	ctx, stop := context.WithCancel(ctx)
	cluster := newMirror(cfg, logf)
	var following sync.WaitGroup
	following.Go(func() { cluster.follow(ctx) })
	telling := newSession(cfg.Sender, logf)
	defer func() {
		stop()
		telling.end()
		following.Wait()
	}()
	waiting := newPatience()
	var due <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-cluster.changed:
		case <-due:
		}
		objects, lists, readable := cluster.objects()
		if !readable {
			telling.end()
			// Nothing can be seen to move meanwhile, so what stood still before counts anew.
			waiting, due = newPatience(), nil
			continue
		}
		objects.patience = waiting
		states := cfg.States(objects)
		due = waiting.next()
		if err := telling.tell(ctx, states, lists); err != nil {
			return err
		}
	}
}

// session has a sender send while the cluster can be read, and starts each stretch with a complete list.
type session struct {
	cfg  statesender.Config
	logf func(format string, args ...any)

	sender *statesender.Sender
	// stop ends the sender's run, and is nil while it does not run.
	stop func()
	// lists and told are the count of full lists and the states the session last told.
	lists int
	told  []contract.StateMessage
	// owed is whether the last request failed, after which the same sender sends a complete list by itself once it may.
	owed atomic.Bool
}

func newSession(cfg statesender.Config, logf func(format string, args ...any)) *session {
	s := &session{cfg: cfg, logf: logf}
	client := http.Client{}
	if cfg.Client != nil {
		client = *cfg.Client
	}
	client.Transport = noting{client.Transport, &s.owed}
	s.cfg.Client = &client
	s.cfg.Token = func() (string, error) {
		// The sender reads the token once it made a request, which may still name a resource that goes now.
		s.owed.Store(false)
		return cfg.Token()
	}
	return s
}

// noting notes in failed whether the request it carried was not taken.
type noting struct {
	next   http.RoundTripper
	failed *atomic.Bool
}

func (n noting) RoundTrip(req *http.Request) (*http.Response, error) {
	next := n.next
	if next == nil {
		next = http.DefaultTransport
	}
	resp, err := next.RoundTrip(req)
	n.failed.Store(err != nil || resp.StatusCode != http.StatusOK)
	return resp, err
}

// tell hands states to the sender, and takes a new one when a complete list is due before the hour: after a full list
// of a kind and once a resource is gone. A sender that owes one goes on, since a new one would not keep to the wait
// mitstack asked for.
func (s *session) tell(ctx context.Context, states []contract.StateMessage, lists int) error {
	gone := slices.ContainsFunc(s.told, func(told contract.StateMessage) bool { return !names(states, told) })
	if s.sender == nil || (lists != s.lists || gone) && !s.owed.Load() {
		s.end()
		if err := s.renew(); err != nil {
			return err
		}
	}
	s.lists, s.told = lists, states
	// A sender that runs again must not send the states from before it stopped.
	s.sender.Report(states)
	if s.stop == nil {
		s.run(ctx)
	}
	return nil
}

func names(states []contract.StateMessage, resource contract.StateMessage) bool {
	return slices.ContainsFunc(states, func(state contract.StateMessage) bool {
		return state.Subscription == resource.Subscription && state.Resource == resource.Resource
	})
}

func (s *session) renew() error {
	sender, err := statesender.New(s.cfg)
	if err != nil && s.cfg.TimeFile != "" {
		s.logf("starts without the times it kept, since their file cannot be used (%v)", err)
		if err := os.Remove(s.cfg.TimeFile); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("removing the file of the times: %w", err)
		}
		sender, err = statesender.New(s.cfg)
	}
	s.sender = sender
	return err
}

func (s *session) run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		s.sender.Run(ctx)
	}()
	s.stop = func() {
		cancel()
		<-ended
	}
}

// end returns once nothing more is sent, since two senders must not write one file of times.
func (s *session) end() {
	if s.stop != nil {
		s.stop()
		s.stop = nil
	}
}
