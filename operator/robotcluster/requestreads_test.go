package robotcluster_test

// Within one request the cluster lists each kind of Cloud resource once, and the server types once however many pods
// wait or for its runners' room, pods arriving together send one decision's calls and a quiet pool none, and its worker
// install reads the Cloud afresh.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/reqcache"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	onceSub    = "sub_0a1b2c3d4e5f"
	onceServer = 3041840
)

func onDedicatedServer(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, onceSub, append([]robotclustertest.Option{robotclustertest.WithParams(map[string]string{
		robotcluster.ParamRobotServer: fmt.Sprint(onceServer),
	})}, opts...)...)
	e.Robot.AddServer(robottest.Server{Number: onceServer, IP: "203.0.113.51", DC: "FSN1-DC14"})
	return e
}

func TestValidate_ReadsEachCloudKindOnce(t *testing.T) {
	t.Parallel()
	e := onDedicatedServer(t)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)

	t.Run("a validate", func(t *testing.T) {
		made := listsOfOneRequest(e, func(ctx context.Context) { validate(t, ctx, e, e.Desired()) })
		assertEachKindListedOnce(t, "one validate", made)
	})
	t.Run("an upgrade's dry run naming a node and a Cloud worker", func(t *testing.T) {
		d := e.Desired()
		d.Replace = []string{robotcluster.Located(robotcluster.ResourceNode, controlplane.Locations[0]), robotcluster.MemberName("w1")}
		made := listsOfOneRequest(e, func(ctx context.Context) { validate(t, ctx, e, d) })
		assertEachKindListedOnce(t, "one dry run of an upgrade", made)
	})
	t.Run("a subscribe that changes nothing", func(t *testing.T) {
		writes := e.Cloud.Writes()
		made := listsOfOneRequest(e, func(ctx context.Context) {
			_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
			assert.NoError(t, err, "the subscribe of a cluster that is already present")
			observeEach(t, ctx, e, e.Desired())
		})
		assert.Equal(t, writes, e.Cloud.Writes(), "the Cloud writes of a subscribe that changes nothing")
		assertEachKindListedOnce(t, "one subscribe that changes nothing", made)
	})
}

// listsOfOneRequest is the Cloud reads call makes within one request's reqcache scope, as the handler opens for each call.
func listsOfOneRequest(e *robotclustertest.Env, call func(ctx context.Context)) cloudtest.Reads {
	before := e.Cloud.Reads()
	call(reqcache.With(context.Background()))
	return e.Cloud.Reads().Since(before)
}

// validate plans the replacements d names and then reads every resource, in the order the handler's validate takes.
func validate(t *testing.T, ctx context.Context, e *robotclustertest.Env, d contract.Desired) {
	t.Helper()
	_, err := e.Cluster.PlanReplacements(ctx, d)
	require.NoError(t, err, "the replacement plan")
	observeEach(t, ctx, e, d)
}

// observeEach reads every resource through its observer, as the handler does after a subscribe's ensure and in a validate.
func observeEach(t *testing.T, ctx context.Context, e *robotclustertest.Env, d contract.Desired) {
	t.Helper()
	for name, o := range e.Cluster.Observers() {
		_, err := o.ObserveResource(ctx, contract.ResourceRef{Name: name, Type: name, Desired: d})
		require.NoError(t, err, "the observe of %s", name)
	}
}

func assertEachKindListedOnce(t *testing.T, call string, made cloudtest.Reads) {
	t.Helper()
	for _, list := range []string{"ListServers", "ListLoadBalancers", "ListNetworks", "ListFirewalls", "ListSnapshots"} {
		assert.Equal(t, 1, made[list], "the %s calls of %s, among its reads %v", list, call, made)
	}
}

func TestPool_ARunnerClusterListsTheServerTypesOnceInASubscribeThatChangesNothingAndOnceInAnObserveForItsRoom(t *testing.T) {
	t.Parallel()
	e := settledRunners(t)
	for _, tc := range []struct {
		name string
		call func(t *testing.T, ctx context.Context)
	}{
		{"a subscribe that changes nothing", func(t *testing.T, ctx context.Context) {
			_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
			require.NoError(t, err, "the subscribe of a cluster that is already present")
		}},
		{"an observe of every resource", func(t *testing.T, ctx context.Context) { observeEach(t, ctx, e, e.Desired()) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writes := e.Cloud.Writes()

			made := listsOfOneRequest(e, func(ctx context.Context) { tc.call(t, ctx) })

			assert.Equal(t, writes, e.Cloud.Writes(), "the Cloud writes of %s", tc.name)
			assert.Equal(t, 1, made["AvailableServerTypes"], "the server-type listings of %s in the pool's one location, among its reads %v", tc.name, made)
		})
	}
}

func TestPool_ListsTheServerTypesOnceASubscribeWithOneWaitingPodAndWithThree(t *testing.T) {
	t.Parallel()
	listed, created := map[int]int{}, map[int]int{}
	for _, waiting := range []int{1, 3} {
		e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
		settleWith(e, "1", "4")
		members := len(e.ByRole(controlplane.RoleCloudWorker))
		for i := range waiting {
			e.WaitingPods = append(e.WaitingPods, runnerAsking(fmt.Sprintf("runner-%d", i), "250m", "512Mi"))
		}
		e.Now = e.Now.Add(time.Minute)
		e.Progress()

		made := listsOfOneRequest(e, func(ctx context.Context) {
			_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
			require.NoError(t, err, "the subscribe while %d pods wait", waiting)
			observeEach(t, ctx, e, e.Desired())
		})

		listed[waiting] = made["AvailableServerTypes"]
		created[waiting] = len(e.ByRole(controlplane.RoleCloudWorker)) - members
	}
	assert.Equal(t, map[int]int{1: 1, 3: 1}, listed, "the server-type listings of a subscribe and its observe, by the pods waiting")
	assert.Equal(t, map[int]int{1: 1, 3: 3}, created, "the members each subscribe created, by the pods waiting")
}

func TestStartWorkerInstall_ReadsThePlaneAfterItsRequestEnded(t *testing.T) {
	t.Parallel()
	var probed, afresh bool
	var probeErr error
	e := onDedicatedServer(t, func(env *robotclustertest.Env) {
		install := env.Config.InstallWorker
		env.Config.InstallWorker = func(ctx context.Context, in robotcluster.WorkerInstall) error {
			probed = true
			afresh, probeErr = readsAfresh(ctx, env)
			return install(ctx, in)
		}
	})

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	require.True(t, probed, "the dedicated server's install ran")
	require.NoError(t, probeErr, "the install's reads")
	assert.True(t, afresh, "the install's second read shows the label the Cloud took after its first")
}

// readsAfresh reads the plane twice in ctx through a request's reads, labelling the network on the Cloud in between.
func readsAfresh(ctx context.Context, e *robotclustertest.Env) (bool, error) {
	reads := controlplane.NewRequestReads()
	p := e.Plane()
	p.API = controlplane.ReadOncePerRequest(e.Cloud, func(context.Context) *controlplane.RequestReads { return reads })
	first, err := p.Read(ctx)
	if err != nil {
		return false, err
	}
	network, ok := first.Network()
	if !ok {
		return false, errors.New("the install's first read holds no cluster network")
	}
	labels := maps.Clone(network.Labels)
	labels["probe"] = "taken"
	if err := e.Cloud.SetNetworkLabels(context.Background(), network.ID, labels); err != nil {
		return false, err
	}
	second, err := p.Read(ctx)
	if err != nil {
		return false, err
	}
	relabelled, _ := second.Network()
	return relabelled.Labels["probe"] == "taken", e.Cloud.SetNetworkLabels(context.Background(), network.ID, network.Labels)
}

// twentyWaiting is twenty runner pods that each began waiting at since.
func twentyWaiting(since time.Time) []map[string]any {
	pods := make([]map[string]any, 0, 20)
	for i := range 20 {
		pod := runnerAsking(fmt.Sprintf("runner-%d", i), "250m", "512Mi")
		pod["waitingSince"] = since.UTC().Format(time.RFC3339)
		pods = append(pods, pod)
	}
	return pods
}

// reportWatched sends the report now with the watcher member watcher, or with none when watcher is nil.
func reportWatched(e *robotclustertest.Env, watcher map[string]any) {
	r := e.Report()
	if watcher != nil {
		r["watcher"] = watcher
	}
	e.SendReport(r)
}

// twentyArrive brings e's settled pool a minute on to a report made in the second twenty runner pods began waiting.
func twentyArrive(e *robotclustertest.Env, watcher map[string]any) {
	settleWith(e, "1", "24")
	e.Now = e.Now.Add(time.Minute)
	e.Progress()
	e.WaitingPods = twentyWaiting(e.Now)
	reportWatched(e, watcher)
}

// subscribeCalls is the Cloud reads and writes of one subscribe and its observe, and the members it created.
func subscribeCalls(t *testing.T, e *robotclustertest.Env) (reads cloudtest.Reads, writes, created int) {
	t.Helper()
	members, before := len(e.ByRole(controlplane.RoleCloudWorker)), e.Cloud.Writes()
	reads = listsOfOneRequest(e, func(ctx context.Context) {
		_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
		require.True(t, err == nil || robotclustertest.Waiting(err), "the subscribe: %v", err)
		observeEach(t, ctx, e, e.Desired())
	})
	return reads, e.Cloud.Writes() - before, len(e.ByRole(controlplane.RoleCloudWorker)) - members
}

func TestPool_TwentyPodsArrivingTogetherHoldUntilAQuietSecondAndThenSendTheCloudCallsOfTheOneDecisionTheySentBefore(t *testing.T) {
	t.Parallel()
	ready := map[string]any{"ready": true}
	before := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	twentyArrive(before, nil)
	wantReads, wantWrites, wantCreated := subscribeCalls(t, before)
	require.Equal(t, 20, wantCreated, "a report from a cluster with no watcher grows the pool for all twenty in one decision, as before")

	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	twentyArrive(e, ready)
	reads, writes, created := subscribeCalls(t, e)

	assert.Zero(t, created, "a report made in the second the twentieth pod began waiting, while the watcher runs, creates no member")
	assert.Zero(t, writes, "and sends Hetzner no write")
	assert.Zero(t, reads["AvailableServerTypes"], "and lists no server type")

	e.Now = e.Now.Add(2 * time.Second)
	reportWatched(e, ready)
	reads, writes, created = subscribeCalls(t, e)

	assert.Equal(t, wantCreated, created, "the report a quiet second later grows the pool for all twenty")
	assert.Equal(t, wantWrites, writes, "with the Hetzner writes of the one decision before")
	assert.Equal(t, wantReads, reads, "and its Hetzner reads")
}

func TestPool_AQuietPoolSendsHetznerNoWriteAndListsNoServerTypeInAnHourOfReports(t *testing.T) {
	t.Parallel()
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	settleWith(e, "1", "4")

	for i := range 12 {
		e.Now = e.Now.Add(5 * time.Minute)
		e.Progress()
		reads, writes, created := subscribeCalls(t, e)

		assert.Zero(t, writes, "the Hetzner writes of the subscribe after report %d", i)
		assert.Zero(t, created, "the members the subscribe after report %d created", i)
		assert.Zero(t, reads["AvailableServerTypes"], "the server-type listings of the subscribe after report %d", i)
	}
}
