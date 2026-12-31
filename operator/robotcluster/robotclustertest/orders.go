package robotclustertest

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/verify/kittest"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

// Instance is one running instance of an operator, as the platform calls it.
type Instance interface {
	EnsureResourcesOwning(ctx context.Context, d contract.Desired) ([]contract.CreatedResource, map[string]string, error)
	Delete(ctx context.Context, d contract.Desired) (map[string]string, error)
}

// Order is an operation that two instances of an operator take, on a cluster New makes ready for it for each run.
type Order struct {
	Operation string
	// Then is the operation TakenOverAtAnyChange sends the second instance once the first is stopped; empty is Operation again.
	Then string
	// GoesOnInTime lets a stopped instance go on after one call of the second, as GitHub ends a request after ten seconds.
	GoesOnInTime bool
	New          func(t *testing.T) *Env
	// Instance is an instance whose provider calls go through rt; nil takes the Env's own InstanceSending.
	Instance func(e *Env, rt http.RoundTripper) Instance
	// Beside are the resources an instance holds beside the kit's own, which the order must leave right too.
	Beside func(e *Env) []string
	// Kinds narrows the calls sent twice to those that make or remove a resource Beside or of these kinds; empty narrows nothing.
	Kinds []string
}

// The kinds of resource a dedicated server adds to a cluster, and the one that hosting the platform adds.
const (
	VSwitchKind   = "vSwitch"
	DiskWriteKind = "disk write"
	DeployKeyKind = "deploy key"
)

func (o Order) instance(e *Env, rt http.RoundTripper) Instance {
	if o.Instance != nil {
		return o.Instance(e, rt)
	}
	return e.InstanceSending(rt)
}

func (o Order) beside(e *Env) []string {
	if o.Beside == nil {
		return e.OwnersKeys()
	}
	return append(e.OwnersKeys(), o.Beside(e)...)
}

func (o Order) left(e *Env) []string { return append(e.Left(), o.beside(e)...) }

func (o Order) resources(e *Env) []string { return append(e.resources(o.Kinds), o.beside(e)...) }

// TakenOverAtAnyChange sends each call that makes or removes a resource to one instance, stops that instance at each
// change it sends, and requires a second instance to finish the order as one alone does. The changes of a call are dealt
// over shares that run beside each other, since the stops of one share run in turn.
func (o Order) TakenOverAtAnyChange(t *testing.T) {
	calls, changes, want := o.alone(t)
	require.NotEmpty(t, calls, "the calls of one instance's %s that make or remove a resource", o.Operation)
	for _, call := range calls {
		t.Run(fmt.Sprintf("call %d", call+1), func(t *testing.T) {
			t.Parallel()
			shares := min(4, max(1, changes[call]))
			for share := range shares {
				t.Run(fmt.Sprintf("share %d of %d", share+1, shares), func(t *testing.T) {
					t.Parallel()
					for stop := range kittest.StopAtEachCall(Providers) {
						ran := false
						t.Run(stop.String(), func(t *testing.T) {
							ran = true
							o.takenOver(t, &dealt{stop: stop, share: share, of: shares}, call, want)
						})
						require.True(t, ran, "the stop %s, which -run left out; name no more than the share, since each stop follows from the runs before it", stop)
					}
				})
			}
		})
	}
}

// dealt is the transport of an instance that can stop only at the changes dealt to its share, and sends no other change once cut off.
type dealt struct {
	stop      *kittest.Stop
	share, of int64
	sent      atomic.Int64
	cutOff    atomic.Bool
	// underWay counts the changes not carried out yet, which can outlast the call that sent them.
	underWay sync.WaitGroup
}

func (d *dealt) RoundTrip(r *http.Request) (*http.Response, error) {
	d.underWay.Add(1)
	defer d.underWay.Done()
	if (d.sent.Add(1)-1)%d.of != d.share && !d.cutOff.Load() {
		return Providers.RoundTrip(r)
	}
	return d.stop.RoundTrip(r)
}

// alone is which calls of the order make or remove a resource when one instance takes it, how many changes each call
// that changes a provider sends, and what the order leaves.
func (o Order) alone(t *testing.T) (calls []int, changes map[int]int64, left []string) {
	t.Helper()
	changes = map[int]int64{}
	e := o.New(t)
	var sent counted
	own := o.instance(e, Changes(&sent))
	operation, resources := o.Operation, o.resources(e)
	settled := false
	for call := 0; !settled; call++ {
		require.Less(t, call, rounds, "the calls of one instance's %s", o.Operation)
		var err error
		before := sent.Load()
		operation, settled, err = e.drive(own, operation)
		require.NotErrorAs(t, err, new(*handler.Refused), "call %d of one instance's %s", call+1, o.Operation)
		if n := sent.Load() - before; n > 0 {
			changes[call] = n
		}
		if now := o.resources(e); !slices.Equal(now, resources) {
			calls, resources = append(calls, call), now
		}
	}
	if o.Then != "" {
		require.NoError(t, e.finish(own, o.Then), "the %s after one instance's %s", o.Then, o.Operation)
	}
	return calls, changes, o.left(e)
}

type counted struct{ atomic.Int64 }

func (c *counted) RoundTrip(r *http.Request) (*http.Response, error) {
	c.Add(1)
	return Providers.RoundTrip(r)
}

func (o Order) upTo(t *testing.T, calls int) (e *Env, own Instance, operation string) {
	t.Helper()
	e = o.New(t)
	own, operation = o.instance(e, Providers), o.Operation
	for range calls {
		operation, _, _ = e.drive(own, operation)
	}
	return e, own, operation
}

func (o Order) takenOver(t *testing.T, through *dealt, call int, want []string) {
	e, second, operation := o.upTo(t, call)
	stopped := o.instance(e, Changes(through))
	inTime := o.GoesOnInTime && !through.stop.CutOff()
	var lost, finished error
	overtaken := false
	d, began, before := e.Desired(), e.Now, e.Changes()
	ctx, end := context.WithCancel(context.Background())
	defer end()
	through.stop.Between(func() {
		answered, err := e.sending(ctx, stopped, operation, d)
		if lost = err; !overtaken || inTime {
			answered()
		}
	}, func() {
		overtaken = true
		through.cutOff.Store(through.stop.CutOff())
		if inTime {
			var answered func()
			answered, finished = e.send(second, operation)
			answered()
			return
		}
		finished = e.finish(second, cmp.Or(o.Then, operation))
		// The handler ends a call at its limit: a provider can still carry out the change the call waits on, but it sends no other.
		if e.Now.Sub(began) >= (contract.Request{Operation: operation}).CallLimit() {
			end()
		}
	})
	through.underWay.Wait()
	if inTime {
		assert.NotErrorAs(t, finished, new(*handler.Refused), "the call the second instance took beside it")
		next, _ := e.after(operation, errors.Join(lost, finished), before)
		finished = e.finish(second, cmp.Or(o.Then, next))
	}

	assert.NoError(t, finished, "the order sent again to a second instance")
	assert.NotErrorAs(t, lost, new(*handler.Refused), "the call the stopped instance took")
	o.requireLeft(t, e, second, want)
}

// SentToTwoAtOnce sends each call of the order that changes a provider to two instances that change one only together,
// and requires a second instance to finish the order as one alone does; Kinds narrows it to the calls that make or
// remove a resource.
func (o Order) SentToTwoAtOnce(t *testing.T) {
	calls, changes, want := o.alone(t)
	if len(o.Kinds) == 0 {
		calls = slices.Sorted(maps.Keys(changes))
	}
	require.NotEmpty(t, calls, "the calls of one instance's %s sent to two", o.Operation)
	for _, call := range calls {
		t.Run(fmt.Sprintf("call %d", call+1), func(t *testing.T) {
			t.Parallel()
			o.atOnce(t, call, want)
		})
	}
}

func (o Order) atOnce(t *testing.T, call int, want []string) {
	e, second, operation := o.upTo(t, call)
	pace := inStep()
	d, before := e.Desired(), e.Changes()
	var answers [2]func()
	var errs [2]error
	var both sync.WaitGroup
	for i := range errs {
		instance := o.instance(e, Changes(pace[i]))
		both.Go(func() {
			defer close(pace[i].ended)
			answers[i], errs[i] = e.sending(context.Background(), instance, operation, d)
		})
	}
	both.Wait()
	assert.Positive(t, pace[0].met, "the changes the two instances sent together")
	for i, answered := range answers {
		assert.NotErrorAs(t, errs[i], new(*handler.Refused), "instance %d's answer", i+1)
		answered()
	}
	next, _ := e.after(operation, errors.Join(errs[:]...), before)

	assert.NoError(t, e.finish(second, next), "the order sent again to a second instance")
	o.requireLeft(t, e, second, want)
}

// requireLeft reads what the order left once the platform has sent it once more, which must then change nothing.
func (o Order) requireLeft(t *testing.T, e *Env, c Instance, want []string) {
	t.Helper()
	again := "subscribe"
	if cmp.Or(o.Then, o.Operation) == "unsubscribe" {
		again = "unsubscribe"
	}
	assert.NoError(t, e.finish(c, again), "the finished order sent once more")
	assert.Equal(t, want, o.left(e), "what the two orders leave")
	var sent counted
	_, err := e.send(o.instance(e, Changes(&sent)), again)
	assert.NoError(t, err, "a last repeat of the order")
	assert.Zero(t, sent.Load(), "the changes a last repeat of the order sends")
}

// finish sends c the operation as the platform does, until the cluster has settled or c refuses it.
func (e *Env) finish(c Instance, operation string) (err error) {
	for range rounds {
		var settled bool
		if operation, settled, err = e.drive(c, operation); settled || errors.As(err, new(*handler.Refused)) {
			return err
		}
	}
	return fmt.Errorf("the %s never settled: %s, %w", operation, e.Observe().StatusDetail, err)
}

// drive sends c one call, and plays a minute of what goes on outside it.
func (e *Env) drive(c Instance, operation string) (next string, settled bool, err error) {
	before := e.Changes()
	answered, err := e.send(c, operation)
	answered()
	next, settled = e.after(operation, err, before)
	return next, settled, err
}

// after plays the minute after a call of operation answered err, and names the operation the platform sends next.
func (e *Env) after(operation string, err error, before int) (next string, settled bool) {
	e.Now = e.Now.Add(time.Minute)
	e.Mail.Advance(time.Minute)
	if operation == "unsubscribe" {
		e.Robot.Settle()
		if err == nil {
			e.Own = nil
		}
		return operation, err == nil
	}
	e.Progress()
	if operation == "upgrade" && err != nil && !Waiting(err) {
		return operation, false
	}
	return "subscribe", err == nil && e.Changes() == before && e.Observe().State == contract.Present
}

// send sends c one call; answered keeps what its answer carries, as the platform does once the answer reaches it.
func (e *Env) send(c Instance, operation string) (answered func(), err error) {
	return e.sending(context.Background(), c, operation, e.Desired())
}

func (e *Env) sending(ctx context.Context, c Instance, operation string, d contract.Desired) (answered func(), err error) {
	ctx = events.WithEnvelope(ctx, events.Envelope{SubscriptionID: e.Sub, Operation: operation,
		IdempotencyKey: e.Sub + ":" + operation + ":job_0a1b2c3d:1"})
	if operation == "unsubscribe" {
		_, err := c.Delete(ctx, d)
		return func() {}, err
	}
	created, own, err := c.EnsureResourcesOwning(ctx, d)
	return func() {
		if err != nil && !Waiting(err) {
			return
		}
		if e.Own == nil {
			e.Own = map[string]string{}
		}
		maps.Copy(e.Own, own)
		e.Created = created
	}, err
}

// Left is every resource the subscription holds, with what its cluster needs of it and without its id.
func (e *Env) Left() []string {
	left := []string{fmt.Sprintf("own secrets %v", slices.Sorted(maps.Keys(e.Own)))}
	add := func(format string, args ...any) { left = append(left, fmt.Sprintf(format, args...)) }
	if server, err := strconv.ParseInt(e.Params[robotcluster.ParamRobotServer], 10, 64); err == nil {
		state := e.Robot.State(server)
		add("dedicated server on %s, rescue %t, %d inbound rules, %d writes of its disk, %d hardware reads since", state.Booted,
			state.RescueActive, len(e.Robot.Firewall(server).Input), e.Installed(), e.readsSinceInstall)
	}
	for id, s := range e.Cloud.Snapshots {
		add("snapshot %s %s, %s", s.Description, s.Status, e.keysIn(id))
	}
	for _, s := range e.Cloud.Servers {
		add("server %s %s %s, %d networks, %d firewalls, public %t", s.Name, s.Location, s.Status, len(s.PrivateIPs), len(s.FirewallIDs), s.PublicIPv4 != "")
	}
	for _, n := range e.Cloud.Networks {
		add("network with %d routes, %d vSwitches, labels %v", len(n.Routes), len(n.VSwitchSubnets), slices.Sorted(maps.Keys(n.Labels)))
	}
	for _, gw := range e.ByRole(controlplane.RoleGateway) {
		add("gateway in %s trusted %t", gw.Location, e.VerifiesUnderTheKeptCA(gw) == nil)
	}
	for _, f := range e.Cloud.Firewalls {
		add("firewall %s", f.Name)
	}
	for _, lb := range e.Cloud.LoadBalancers {
		add("load balancer %s, %d networks, public %t, %d services, targets %v %v", lb.Name, len(lb.PrivateIPs), lb.PublicInterface, len(lb.Services), lb.TargetSelectors, lb.TargetIPs)
	}
	for _, v := range e.VSwitches() {
		add("vSwitch with %d networks and the servers %v", len(v.CloudNetworks), v.Servers)
	}
	if e.GitHub.Exists(e.Repo()) {
		add("repository marked %v with %d files and %d deploy keys", e.GitHub.Topics(e.Repo()), len(e.GitHub.RepoFiles(e.Repo())), len(e.GitHub.DeployKeys(e.Repo())))
	}
	slices.Sort(left)
	return left
}

var enrolmentTokenRe = regexp.MustCompile(`token: \\?"([0-9a-f]{64})\\?"`)

// keysIn is whether the image snapshot holds carries the cluster keys the control plane runs, and the enrolment token
// the network's label is the digest of when it carries one.
func (e *Env) keysIn(snapshot int64) string {
	e.T.Helper()
	config := e.builderConfiguration(e.Cloud.UserData[e.Cloud.ImagedFrom[snapshot].ID])
	keys := "the cluster's keys"
	if clusterCA(e.T, config) != clusterCA(e.T, e.controlPlaneConfiguration()) {
		keys = "other keys"
	}
	token := enrolmentTokenRe.FindSubmatch(config)
	if token == nil {
		return keys
	}
	sum := sha256.Sum256(token[1])
	digest := strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(sum[:]))
	for _, n := range e.Cloud.Networks {
		if n.Labels[controlplane.KeyEnrolmentSHA256] == digest {
			return keys + " and the network's enrolment token"
		}
	}
	return keys + " and a token no network is labelled with"
}

// clusterCA is the certificate of the authority the nodes of a machine configuration trust, in the first of its documents.
func clusterCA(t *testing.T, config []byte) string {
	t.Helper()
	var node struct {
		Machine struct {
			CA struct {
				Crt string `yaml:"crt"`
			} `yaml:"ca"`
		} `yaml:"machine"`
	}
	require.NoError(t, yaml.NewDecoder(bytes.NewReader(config)).Decode(&node), "the machine configuration of an image")
	require.NotEmpty(t, node.Machine.CA.Crt, "the cluster CA of an image's machine configuration")
	return node.Machine.CA.Crt
}

// resources is the id of every resource of kinds the subscription holds, and of every kind while kinds is empty.
func (e *Env) resources(kinds []string) []string {
	var ids []string
	add := func(kind string, held []int64) {
		if len(kinds) > 0 && !slices.Contains(kinds, kind) {
			return
		}
		for _, id := range held {
			ids = append(ids, fmt.Sprintf("%s %d", kind, id))
		}
	}
	add("server", slices.Collect(maps.Keys(e.Cloud.Servers)))
	add("network", slices.Collect(maps.Keys(e.Cloud.Networks)))
	add("firewall", slices.Collect(maps.Keys(e.Cloud.Firewalls)))
	add("load balancer", slices.Collect(maps.Keys(e.Cloud.LoadBalancers)))
	add("snapshot", slices.Collect(maps.Keys(e.Cloud.Snapshots)))
	for _, v := range e.VSwitches() {
		add(VSwitchKind, []int64{v.ID})
	}
	add(DiskWriteKind, make([]int64, e.Installed()))
	if e.GitHub.Exists(e.Repo()) {
		add("repository", []int64{1})
		for _, k := range e.GitHub.DeployKeys(e.Repo()) {
			add(DeployKeyKind, []int64{k.ID})
		}
	}
	slices.Sort(ids)
	return ids
}

// together holds each change of its instance until the other sends one too or has ended its call, and then until both
// are carried out, the first instance's before the second's, so neither reads a provider between the two.
type together struct {
	first bool
	// met counts the changes the first instance sent together with the second.
	met int
	// meet hands the first instance the turns of the change the second holds.
	meet               chan chan struct{}
	ended, othersEnded chan struct{}
}

func inStep() [2]*together {
	meet, one, two := make(chan chan struct{}), make(chan struct{}), make(chan struct{})
	return [2]*together{{first: true, meet: meet, ended: one, othersEnded: two}, {meet: meet, ended: two, othersEnded: one}}
}

func (p *together) RoundTrip(r *http.Request) (*http.Response, error) {
	turns := make(chan struct{})
	if p.first {
		select {
		case turns = <-p.meet:
			p.met++
		case <-p.othersEnded:
			return Providers.RoundTrip(r)
		}
		resp, err := Providers.RoundTrip(r)
		turns <- struct{}{}
		<-turns
		return resp, err
	}
	select {
	case p.meet <- turns:
	case <-p.othersEnded:
		return Providers.RoundTrip(r)
	}
	<-turns
	resp, err := Providers.RoundTrip(r)
	turns <- struct{}{}
	return resp, err
}
