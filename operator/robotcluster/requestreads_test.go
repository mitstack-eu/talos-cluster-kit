package robotcluster_test

// Within one request the cluster lists each kind of Cloud resource once, and the server types once however many pods
// wait or for its runners' room, a quiet pool writes nothing, and its worker install reads the Cloud afresh.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/events"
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
	e := settledOnDedicatedServer(t)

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
		assertEachKindListedOnce(t, "one subscribe that changes nothing", listsOfASubscribeThatChangesNothing(t, e))
	})
}

func listsOfASubscribeThatChangesNothing(t *testing.T, e *robotclustertest.Env) cloudtest.Reads {
	t.Helper()
	return listsOfOneRequest(e, func(ctx context.Context) { subscribeChangingNothing(t, ctx, e) })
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

// subscribeChangingNothing subscribes a cluster that is already present and then reads every resource.
func subscribeChangingNothing(t *testing.T, ctx context.Context, e *robotclustertest.Env) {
	t.Helper()
	writes := e.Cloud.Writes()
	_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
	assert.NoError(t, err, "the subscribe of a cluster that is already present")
	observeEach(t, ctx, e, e.Desired())
	assert.Equal(t, writes, e.Cloud.Writes(), "the Cloud writes of a subscribe that changes nothing")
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
	for name, call := range map[string]func(t *testing.T, ctx context.Context){
		"a subscribe that changes nothing": func(t *testing.T, ctx context.Context) {
			_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
			require.NoError(t, err, "the subscribe of a cluster that is already present")
		},
		"an observe of every resource": func(t *testing.T, ctx context.Context) { observeEach(t, ctx, e, e.Desired()) },
	} {
		t.Run(name, func(t *testing.T) {
			writes := e.Cloud.Writes()

			made := listsOfOneRequest(e, func(ctx context.Context) { call(t, ctx) })

			assert.Equal(t, writes, e.Cloud.Writes(), "the Cloud writes of %s", name)
			assert.Equal(t, 1, made["AvailableServerTypes"], "the server-type listings of %s in the pool's one location, among its reads %v", name, made)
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
		passAMinute(e)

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

const (
	firstCheck = "chk_0123456789abcdef"
	nextCheck  = "chk_fedcba9876543210"
)

// verdict is what the engine reads of one resource's validate: its state and the cause it reads down or degraded for.
type verdict struct {
	State               contract.State
	Unhealthy, Degraded string
}

func verdictOf(obs contract.Observation) verdict {
	v := verdict{State: obs.State}
	if obs.Unhealthy != nil {
		v.Unhealthy = obs.Unhealthy.Cause
	}
	if obs.Degraded != nil {
		v.Degraded = obs.Degraded.Cause
	}
	return v
}

// requestOf is the context block-kit's handler gives one request of operation for resource, carrying checkID, which
// only a health check's validate sets.
func requestOf(e *robotclustertest.Env, operation, resource, checkID string) context.Context {
	ctx := reqcache.With(context.Background())
	if operation == robotcluster.OperationValidate {
		ctx = contract.WithReadOnly(ctx)
	}
	return events.WithEnvelope(ctx, events.Envelope{
		SubscriptionID: e.Desired().SubscriptionID, Resource: resource, CheckID: checkID, Operation: operation,
	})
}

func validateOne(t *testing.T, e *robotclustertest.Env, name, checkID string) verdict {
	t.Helper()
	d := e.Desired()
	obs, err := e.Cluster.Observers()[name].ObserveResource(requestOf(e, robotcluster.OperationValidate, name, checkID),
		contract.ResourceRef{Name: name, Type: name, Desired: d})
	require.NoError(t, err, "the validate of %s", name)
	return verdictOf(obs)
}

// checkEvery sends each resource's validate in a request of its own, as the engine's health check does.
func checkEvery(t *testing.T, e *robotclustertest.Env, checkID string) (map[string]verdict, cloudtest.Reads) {
	t.Helper()
	before := e.Cloud.Reads()
	verdicts := map[string]verdict{}
	for _, name := range slices.Sorted(maps.Keys(e.Cluster.Observers())) {
		verdicts[name] = validateOne(t, e, name, checkID)
	}
	return verdicts, e.Cloud.Reads().Since(before)
}

func settledOnDedicatedServer(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := onDedicatedServer(t)
	e.SettlePresent()
	return e
}

func TestValidate_AHealthCheckOfEveryResourceListsEachCloudKindOnceAndReadsTheVerdictsOfRequestsOfTheirOwn(t *testing.T) {
	t.Parallel()
	for name, settled := range map[string]func(t *testing.T) *robotclustertest.Env{
		"a settled cluster beside a dedicated server": settledOnDedicatedServer,
		"a settled runner cluster":                    func(t *testing.T) *robotclustertest.Env { return settledRunners(t) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := settled(t)
			want, _ := checkEvery(t, e, "")

			got, made := checkEvery(t, e, firstCheck)

			assertEachKindListedOnce(t, "one health check of every resource", made)
			assert.Equal(t, want, got, "each resource's verdict in the check, against its verdict with no check id")
		})
	}
}

func TestValidate_TheNextHealthCheckListsAfreshAndReadsALoadBalancerDeletedSinceTheLastCheckAbsent(t *testing.T) {
	t.Parallel()
	e := settledOnDedicatedServer(t)
	ingress := robotcluster.Located(robotcluster.ResourceIngressLoadBalancer, controlplane.GatewayLocation)
	first, _ := checkEvery(t, e, firstCheck)
	require.Equal(t, contract.Present, first[ingress].State, "the ingress load balancer in the first check")
	deleteIngressLoadBalancer(t, e)

	got, made := checkEvery(t, e, nextCheck)

	want, _ := checkEvery(t, e, "")
	assertEachKindListedOnce(t, "the next health check", made)
	assert.Equal(t, contract.Absent, got[ingress].State, "the ingress load balancer deleted outside mitstack between the checks")
	assert.Equal(t, want, got, "each resource's verdict in the next check, against its verdict with no check id")
}

func deleteIngressLoadBalancer(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	require.NoError(t, e.Cloud.DeleteLoadBalancer(context.Background(), ingressLoadBalancer(e).ID), "deleting the ingress load balancer")
}

func TestValidate_ADedicatedServerNodeThatReadsUnhealthyInAHealthCheckHidesNoOtherResourcesVerdict(t *testing.T) {
	t.Parallel()
	e := settledOnDedicatedServer(t)
	recordInstallFailed(t, e)
	want, _ := checkEvery(t, e, "")

	got, made := checkEvery(t, e, firstCheck)

	assertEachKindListedOnce(t, "one health check with an unhealthy dedicated server", made)
	assert.Equal(t, contract.Present, got[robotcluster.ResourceDedicatedServer].State, "the dedicated server's state")
	assert.NotEmpty(t, got[robotcluster.ResourceDedicatedServer].Unhealthy, "the dedicated server's health after its install failed")
	assert.Equal(t, want, got, "each resource's verdict in the check, against its verdict with no check id")
}

// recordInstallFailed labels the cluster's network with the dedicated server's install failed, as the install records it.
func recordInstallFailed(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	_, st := planeAndState(e)
	network, ok := st.Network()
	require.True(t, ok, "the cluster's network")
	labels := maps.Clone(network.Labels)
	labels[robotcluster.KeyWorkerInstall] = robotcluster.WorkerFailed
	require.NoError(t, e.Cloud.SetNetworkLabels(context.Background(), network.ID, labels), "recording the failed install")
}

func TestValidate_ValidatesWithNoCheckIDEachListTheCloudInTheirOwnRequest(t *testing.T) {
	t.Parallel()
	e := settledOnDedicatedServer(t)
	before := e.Cloud.Reads()

	validateOne(t, e, robotcluster.ResourceNetwork, "")
	validateOne(t, e, robotcluster.ResourceNetwork, "")

	made := e.Cloud.Reads().Since(before)
	for _, list := range []string{"ListServers", "ListLoadBalancers", "ListNetworks", "ListFirewalls", "ListSnapshots"} {
		assert.Equal(t, 2, made[list], "the %s calls of two validates with no check id, among their reads %v", list, made)
	}
}

func TestValidate_AHealthCheckRequestAfterAWriteOutsideTheCheckListsTheServerTheWriteCreated(t *testing.T) {
	t.Parallel()
	for name, write := range map[string]func(e *robotclustertest.Env) context.Context{
		"an Update's write": func(e *robotclustertest.Env) context.Context {
			return requestOf(e, robotcluster.OperationUpgrade, "", "")
		},
		"a background job's write outside any request": func(*robotclustertest.Env) context.Context { return context.Background() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := settledOnDedicatedServer(t)
			d := e.Desired()
			p := e.Cluster.NewPlane(e.Cloud, d.SubscriptionID, d.Params["appName"])
			_, err := p.Read(requestOf(e, robotcluster.OperationValidate, robotcluster.ResourceNetwork, firstCheck))
			require.NoError(t, err, "the check's first read")

			created, err := p.API.CreateServers(write(e), controlplane.ServerSpec{
				Name: "cloud-worker-new", ServerType: controlplane.DefaultServerType, Location: controlplane.Locations[0],
				Labels: p.Labels(controlplane.RoleCloudWorker),
			})
			require.NoError(t, err, "the create")
			st, err := p.Read(requestOf(e, robotcluster.OperationValidate, robotcluster.ResourceNetwork, firstCheck))
			require.NoError(t, err, "the check's read after the create")

			assert.Subset(t, controlplane.IDs(st.Servers[controlplane.RoleCloudWorker], controlplane.ServerID),
				controlplane.IDs(created, controlplane.ServerID), "the Cloud workers the check's read after the create lists")
		})
	}
}

func TestValidate_AHealthCheckWhoseServerListFailsReadsEachRobotResourceAsWithoutTheFailureFromOneNetworkList(t *testing.T) {
	t.Parallel()
	e := settledRunners(t)
	robot := []string{robotcluster.ResourceDedicatedServer, robotcluster.ResourceVSwitch, robotcluster.ResourceRobotFirewall}
	want := map[string]verdict{}
	for _, name := range robot {
		want[name] = validateOne(t, e, name, "")
	}
	e.Cloud.FailNext = errors.New("hetzner answers 503")
	before := e.Cloud.Reads()

	got := map[string]verdict{}
	for _, name := range robot {
		got[name] = validateOne(t, e, name, firstCheck)
	}

	made := e.Cloud.Reads().Since(before)
	assert.Equal(t, want, got, "each Robot resource's verdict while the check's server list fails, against its verdict without the failure")
	assert.Equal(t, 1, made["ListNetworks"], "the network lists of the check, among its reads %v", made)
}

func TestDelete_AnUnsubscribeEndsItsSubscriptionsHealthCheckSoAValidateAfterItListsAfresh(t *testing.T) {
	t.Parallel()
	e := settledOnDedicatedServer(t)
	validateOne(t, e, robotcluster.ResourceNetwork, firstCheck)
	var err error
	for range 10 {
		if _, err = e.Cluster.Delete(requestOf(e, "unsubscribe", "", ""), e.Desired()); !robotclustertest.Waiting(err) {
			break
		}
	}
	require.NoError(t, err, "the unsubscribes, sent again while Robot applies the release")
	before := e.Cloud.Reads()

	got := validateOne(t, e, robotcluster.ResourceNetwork, firstCheck)

	made := e.Cloud.Reads().Since(before)
	assert.Equal(t, contract.Absent, got.State, "the network the unsubscribe deleted")
	assert.Equal(t, 1, made["ListNetworks"], "the network lists of the validate after the unsubscribe, among its reads %v", made)
}
