package robotcluster_test

// A subscribe through the platform's hooks builds the Cloud control plane, installs the dedicated server as its worker
// and refuses before any change what it cannot build.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/block-kit/verify/kittest"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func instantBuild(e *robotclustertest.Env) { e.Cloud.InstantBuild = true }

func withParam(key, value string) robotclustertest.Option {
	return robotclustertest.WithParams(map[string]string{key: value})
}

func TestSubscribe_BuildsTheCloudControlPlaneAndInstallsTheRobotServerAsItsWorker(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	plane := e.Plane()

	assert.Len(t, e.ByRole(controlplane.RoleNode), 3, "Cloud nodes")
	assert.Len(t, e.ByRole(controlplane.RoleGateway), len(controlplane.Locations), "gateways")
	installs := e.Installs()
	require.Len(t, installs, 1, "installs")
	name := robotcluster.RobotName(hel1Sub)
	assert.Equal(t, "mitstack-sub-0123456789ab", name)
	args := installs[0].Args
	assert.Equal(t, []string{"write", "10.0.1.2/24", "10.0.1.1"}, []string{args[0], args[2], args[3]}, "the worker's vSwitch address and gateway in the write's arguments")
	assert.Equal(t, robotclustertest.WorkerCardDefault, args[7], "the card the write expects")
	assert.True(t, e.RenderedWorker().AppsOnWorkers, "the cluster keeps app pods off its control plane")
	assert.NotNil(t, e.RenderedWorker().Secrets, "the cluster the worker is rendered from carries its keys")
	assert.Equal(t, name, e.Robot.State(hel1Server).Name, "the Robot server's name")
	assertNothingLeft(t, e, hel1Server)
	vswitches := e.VSwitches()
	require.Len(t, vswitches, 1, "vSwitches")
	assert.Equal(t, []robot.VSwitchServer{{Number: hel1Server, Status: "ready"}}, vswitches[0].Servers)
	network := e.Network()
	assert.Equal(t, map[int64]string{vswitches[0].ID: "10.0.1.0/24"}, network.VSwitchSubnets, "the network's vSwitch subnets")
	assert.True(t, network.ExposeRoutesToVSwitch, "the network's routes reach the vSwitch")
	assert.Equal(t, robotcluster.WorkerWritten, network.Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
	assert.Empty(t, e.ByRole(robotcluster.RoleImageServer), "an image server outlived the install")
	imageLabels := e.Cloud.SpecFor(t, robotcluster.RoleImageServer).Labels
	pin, pinned := workerimage.PinOf(imageLabels)
	require.True(t, pinned, "the image server's labels carry the pin of the key it serves under: %v", imageLabels)
	wantLabels, err := workerimage.PinLabels(pin)
	require.NoError(t, err)
	maps.Copy(wantLabels, plane.Labels(robotcluster.RoleImageServer))
	assert.Equal(t, wantLabels, imageLabels, "the image server's labels")
	assert.Equal(t, []int64{network.ID}, e.Cloud.SpecFor(t, robotcluster.RoleImageServer).NetworkIDs, "the image server's networks")
}

func TestSubscribe_TheGatewayMirrorsPostgres16AndTheKitsRebuiltBackgroundControllerOfTheKyvernoItServesFromChart3_10_0(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)

	kyverno := testutil.Manifest(t, "kyverno", components.Default().Served)
	controller := testutil.Named(t, testutil.Documents(t, kyverno.Bytes), "Deployment", "kyverno-background-controller")
	image := testutil.Field(t, controller, "spec", "template", "spec", "containers", "0", "image").(string)
	gateway := robotclustertest.GatewayCloudConfig(t, e.Cloud.SpecFor(t, controlplane.RoleGateway).UserData)

	assert.Equal(t, "kyverno-3.10.0", testutil.Field(t, controller, "metadata", "labels", "helm.sh/chart"), "the chart Kyverno's background controller is rendered from")
	assert.Regexp(t, `^ghcr\.io/mitstack-eu/talos-cluster-kit-kyverno-background-controller:\S+@sha256:[0-9a-f]{64}$`, image, "the background controller's image")
	assert.Contains(t, gateway, kyverno.TalosName()+".yaml "+kyverno.SHA256()+" ", "the Kyverno the gateway serves")
	assert.Contains(t, gateway, image+"\n", "the gateway's mirror list")
	assert.Contains(t, gateway, "ghcr.io/cloudnative-pg/postgresql:16.15-system-trixie@sha256:8ca5699981c25db72e549e9fa69561bac233df15b9b1e3a6282847b0629bb5ea\n",
		"the gateway's mirror list lacks the Postgres 16.15 image")
	assert.NotContains(t, gateway, "postgresql:18.6", "the gateway's mirror list holds a Postgres 18.6 image")
}

func TestSubscribe_TheImageServerWaitsForTheGatewayToHoldItsAddress(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t, instantBuild)

	runs := e.ImageServerRuns()
	require.Len(t, runs, 1, "image server Job runs")
	assert.True(t, runs[0].GatewayHeld, "the image server Job ordered its server before the gateway held %s", controlplane.GatewayAddress)
	installs := e.Installs()
	require.Len(t, installs, 1, "installs")
	assert.NotEqual(t, controlplane.GatewayAddress, installs[0].ImageServer, "the image server's address")
}

func TestSubscribe_EachIngressLoadBalancerTargetsTheRobotWorkerAndNoControlPlaneNode(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	plane := e.Plane()

	for _, loc := range controlplane.Locations {
		ingress := ingressIn(e, loc)
		assert.Equal(t, []string{"10.0.1.2"}, ingress.TargetIPs, "the address targets of the ingress load balancer in %s", loc)
		assert.Empty(t, ingress.TargetSelectors, "the label targets of the ingress load balancer in %s", loc)
	}
	assert.Equal(t, []string{plane.RoleSelector(controlplane.RoleNode)}, e.Cloud.LoadBalancerIn(t, plane.RoleSelector(controlplane.RoleAPI), controlplane.GatewayLocation).TargetSelectors,
		"the API load balancer's label targets")
}

func TestSubscribe_RefusesBeforeAnyChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opts   []robotclustertest.Option
		setup  func(t *testing.T, e *robotclustertest.Env)
		want   string
		naming string
	}{
		{name: "a server type the image cannot run on is refused", opts: []robotclustertest.Option{withParam("serverType", "cax21")}, want: `params["serverType"] is "cax21"`},
		{name: "a cluster that hosts the platform without a recipient key is refused", opts: []robotclustertest.Option{withParam(robotcluster.ParamHostsPlatform, "true")}, want: robotcluster.ParamRecipient},
		{name: "two control-plane servers are refused", opts: []robotclustertest.Option{withParam("controlPlaneSize", "2")}, want: "a control plane runs 1 or 3 servers"},
		{
			name: "one control-plane server for a cluster that hosts the platform is refused naming the restore drill",
			opts: []robotclustertest.Option{withParam("controlPlaneSize", "1"), withParam(robotcluster.ParamHostsPlatform, "true")},
			want: "ADR 0125 restore drill",
		},
		{
			name: "a build against a kit whose tools image is unreleased is refused",
			opts: []robotclustertest.Option{func(e *robotclustertest.Env) {
				e.Config.ToolsImage = func() string {
					return "ghcr.io/mitstack-eu/talos-cluster-kit-tools:unreleased@sha256:0000000000000000000000000000000000000000000000000000000000000000"
				}
			}},
			want: "tools-image-unreleased",
		},
		{name: "a subscribe naming no Robot server is refused", opts: []robotclustertest.Option{withParam(robotcluster.ParamRobotServer, "")}, want: "refused:missing-param"},
		{name: "a subscribe naming no app is refused", opts: []robotclustertest.Option{withParam("appName", "")}, want: "refused:missing-param", naming: `params["appName"]`},
		{name: "a Robot server number that is no number is refused", opts: []robotclustertest.Option{withParam(robotcluster.ParamRobotServer, "ax42")}, want: "refused:invalid-param"},
		{name: "a connection without the Robot login is refused", setup: func(_ *testing.T, e *robotclustertest.Env) { e.NoRobotLogin = true }, want: "refused:missing-robot-access"},
		{name: "a server Robot does not hold is refused", opts: []robotclustertest.Option{withParam(robotcluster.ParamRobotServer, "2100999")}, want: "refused:server-not-found"},
		{
			name: "a cancelled server is refused",
			setup: func(_ *testing.T, e *robotclustertest.Env) {
				e.Robot.EditServer(hel1Server, func(s *robottest.Server, _ *robottest.State) { s.Cancelled = true })
			},
			want: "refused:server-cancelled",
		},
		{
			name: "a server outside the cluster's locations is refused",
			setup: func(_ *testing.T, e *robotclustertest.Env) {
				e.Robot.EditServer(hel1Server, func(s *robottest.Server, _ *robottest.State) { s.DC = "ASH-DC1" })
			},
			want: "refused:location-unsupported",
		},
		{
			name: "a server another subscription adopted is refused",
			setup: func(_ *testing.T, e *robotclustertest.Env) {
				e.Robot.EditServer(hel1Server, func(_ *robottest.Server, st *robottest.State) { st.Name = "mitstack-sub-another" })
			},
			want: "refused:server-taken",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := onHel1Server(t, tc.opts...)
			if tc.setup != nil {
				tc.setup(t, e)
			}

			err := e.Ensure()

			assert.ErrorContains(t, err, tc.want)
			assert.ErrorContains(t, err, tc.naming, "the param the refusal names")
			assert.Zero(t, e.Count(hel1Server), "Hetzner resources after the refusal")
			assert.Empty(t, e.Robot.Writes(), "Robot writes before the refusal")
			assert.False(t, e.GitHub.Exists(e.Repo()), "the repository after the refusal")
		})
	}
}

func TestSubscribe_RefusesAServerTypeTheBlockDoesNotListAsAnInvalidParam(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, serverType, named string }{
		{name: "an x86 dedicated-vCPU type Hetzner sells that the block does not list is refused", serverType: "ccx13", named: `"ccx13"`},
		{name: "an Arm type the amd64 image cannot boot is refused", serverType: "cax21", named: `"cax21"`},
		{name: "a list naming a type outside the block's list is refused naming that type", serverType: "cx23,cx11", named: `"cx11"`},
		{name: "a list with an empty entry is refused naming the empty entry", serverType: "cx23,,cpx22", named: `""`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, withParam("serverType", tc.serverType))

			err := e.Ensure()

			refused := refusedAs(t, err, "invalid-param")
			assert.Contains(t, refused.Error(), tc.named, "the refusal of serverType %q names the type", tc.serverType)
			assert.Zero(t, e.Count(hel1Server), "Hetzner resources after the refusal")
		})
	}
}

func TestSubscribe_TakesTheServerTypeAsOneTypeOrAnOrderedList(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, serverType string
		soldOutIn        map[string][]string
		want             map[string]string
	}{
		{
			name: "the list cx23,cpx22 with cx23 sold out in nbg1 runs cpx22 there and cx23 in fsn1 and hel1", serverType: "cx23,cpx22",
			soldOutIn: map[string][]string{"nbg1": {"cx23"}}, want: map[string]string{"fsn1": "cx23", "nbg1": "cpx22", "hel1": "cx23"},
		},
		{name: "cx23 alone runs every node on cx23", serverType: "cx23", want: map[string]string{"fsn1": "cx23", "nbg1": "cx23", "hel1": "cx23"}},
		{name: "the list cpx42,cx23 with spaces around its types is read trimmed and runs every node on cpx42", serverType: " cpx42 , cx23 ", want: map[string]string{"fsn1": "cpx42", "nbg1": "cpx42", "hel1": "cpx42"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := subscribedOnHel1(t, withParam("serverType", tc.serverType), func(e *robotclustertest.Env) { e.Cloud.SoldOutIn = tc.soldOutIn })

			typeByLocation := map[string]string{}
			for _, node := range e.ByRole(controlplane.RoleNode) {
				typeByLocation[node.Location] = node.ServerType
			}
			assert.Equal(t, tc.want, typeByLocation, "each location's node server type for serverType %q", tc.serverType)
		})
	}
}

func TestSubscribe_CreatesAndMarksTheClusterRepository(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)

	assert.ElementsMatch(t, []string{"mitstack-" + robotclustertest.Block, clusterrepo.SubscriptionTopic(hel1Sub)}, e.GitHub.Topics(e.Repo()))
	assert.Contains(t, e.GitHub.RepoFiles(e.Repo()), clusterrepo.SeedMarkerFile, "the seed")
}

func TestSubscribe_RefusesARepositoryWithoutTheSubscriptionsMark(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	e.GitHub.Mark(e.Repo(), "someone-elses")

	err := e.Ensure()

	assert.ErrorContains(t, err, "repository-not-marked")
	assert.Zero(t, e.Count(hel1Server), "Hetzner resources after the refusal")
}

func TestUnsubscribe_KeepsARepositoryThatCarriesAnotherSubscriptionsMarkAndSaysSoWhileItDeletesTheHetznerResources(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	e.GitHub.Mark(e.Repo(), clusterrepo.Mark(robotclustertest.Block, "sub_other")...)
	held, before := e.GitHub.RepoFiles(e.Repo()), len(e.EventsSoFar())

	require.NoError(t, e.Delete())

	assert.True(t, e.GitHub.Exists(e.Repo()), "another subscription's repository after the unsubscribe")
	assert.True(t, maps.Equal(held, e.GitHub.RepoFiles(e.Repo())), "the kept repository holds the files it held before")
	assert.Zero(t, e.Count(hel1Server), "Hetzner resources after the unsubscribe")
	said := e.EventsSoFar()[before:]
	assert.Contains(t, said, "keeping the repository "+e.Repo()+", which does not carry this subscription's mark")
	assert.NotContains(t, said, "deleting the cluster repository")
}

func TestSubscribe_AnInstallThatFailedIsRefusedNamingAnUpdateOfTheSameServerOrAnUnsubscribeAndObservedSo(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.UntilWrite()
	e.InstallFails = errors.New("the rescue system never answered")
	e.PlayHelpers()
	require.NoError(t, e.Ensure(), "the subscribe that takes the failed write's answer")
	require.NoError(t, e.Ensure(), "the subscribe that deletes the failed write's image server")

	err := e.Ensure()
	obs := e.Observe()

	require.Equal(t, robotcluster.WorkerFailed, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
	refused := refusedAs(t, err, "worker-install-failed")
	assert.Contains(t, refused.Detail, "send an Update that names the server to install it again")
	assert.Contains(t, refused.Detail, "or unsubscribe to release it")
	assert.NotContains(t, refused.Detail, robotcluster.ParamRobotServer, "a cluster that needs its dedicated server takes no Update that gives it up")
	assert.Equal(t, contract.Unknown, obs.State)
	assert.Contains(t, obs.StatusDetail, "failed at")
	assert.True(t, obs.Redrive, "an observe that a subscribe would refuse asks for the subscribe that names the refusal")
}

func TestSubscribe_AWriteWhoseHelperNeverAnsweredIsRecordedLostAndWrittenFromTheStandingImageServerOnceNoNodeReportListsTheWorker(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.UntilWrite()
	e.HelperSilent = true
	e.PlayHelpers()
	e.HelperSilent = false
	e.Mail.Advance(16 * time.Minute)
	lostAt := e.Now

	recorded := e.Post("subscribe")
	require.NoError(t, recorded.Err(), "the subscribe once the helper's mailbox expired")
	require.Equal(t, robotcluster.WorkerLost, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress once its mailbox expired empty")
	assert.Empty(t, e.Helpers(), "helpers standing once the write was recorded lost")
	assert.NotEmpty(t, e.ByRole(robotcluster.RoleImageServer), "the image server a lost write keeps for the next")
	e.Settled("subscribe")

	assert.Equal(t, robotcluster.WorkerWritten, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
	assert.Equal(t, 1, e.Installed(), "the writes, the silent one having deposited nothing")
	assert.Equal(t, 1, e.Reads(), "the hardware reads, which a lost write takes no second of")
	assert.Len(t, e.ImageServerRuns(), 1, "the image server Job runs, the lost write's image server serving the next")
	assert.False(t, e.Now.Before(lostAt.Add(15*time.Minute)), "the write waited out 15 minutes of node reports, at %s after it was lost", e.Now.Sub(lostAt))
}

// finishDuringRead answers the cluster's network as Hetzner holds it, then lets the helper's write deposit its answer
// before the caller goes on, as a write that ends while a call reads the cluster does, once finish is set.
type finishDuringRead struct {
	controlplane.API
	finish func()
}

// ListNetworks clears finish before it runs, so the write deposits once.
func (f *finishDuringRead) ListNetworks(ctx context.Context, labelSelector string) ([]controlplane.Network, error) {
	networks, err := f.API.ListNetworks(ctx, labelSelector)
	if finish := f.finish; finish != nil {
		f.finish = nil
		finish()
	}
	return networks, err
}

func TestSubscribe_AnInstallThatFinishesWhileTheCallReadsTheClusterIsNotRefusedAsLost(t *testing.T) {
	t.Parallel()
	read := &finishDuringRead{}
	e := onHel1Server(t, instantBuild, func(e *robotclustertest.Env) {
		read.API = e.Cloud
		e.Config.CloudAPI = func(string) controlplane.API { return read }
	})
	e.UntilWrite()
	read.finish = e.PlayHelpers

	err := e.Ensure()

	require.NoError(t, err)
	assert.Equal(t, robotcluster.WorkerWritten, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress after the call")
}

func TestSubscribe_PutsBackTheRobotResourceAWrittenWorkerLostAfterAnObserveNamingTheStep(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, step string
		lose       func(e *robotclustertest.Env)
	}{
		{name: "the server's name", step: fmt.Sprintf("name dedicated server %d %s again", hel1Server, robotcluster.RobotName(hel1Sub)), lose: func(e *robotclustertest.Env) {
			e.Robot.EditServer(hel1Server, func(_ *robottest.Server, st *robottest.State) { st.Name = "" })
		}},
		{name: "the server's place on the vSwitch", step: fmt.Sprintf("put dedicated server %d back on vSwitch ", hel1Server), lose: func(e *robotclustertest.Env) {
			uncoupled(e, e.VSwitches()[0].ID)
		}},
		{name: "the server's firewall", step: fmt.Sprintf("write the worker firewall of dedicated server %d again", hel1Server), lose: func(e *robotclustertest.Env) {
			e.Robot.SetFirewall(hel1Server, robot.Firewall{Status: "active", Input: []robot.Rule{{Name: "allow all", Action: "accept"}}})
		}},
		{name: "a vSwitch no other shares its name with", step: "cancel each unused vSwitch named " + robotcluster.RobotName(hel1Sub) + " beside vSwitch ", lose: func(e *robotclustertest.Env) {
			e.Robot.AddVSwitch(robotcluster.RobotName(e.Sub), 4001, false)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := subscribedOnHel1(t)
			tc.lose(e)

			lost := e.Observe()
			require.NoError(t, e.Converge())

			assert.Equal(t, contract.Unknown, lost.State, "the cluster after the loss")
			assert.True(t, lost.Redrive, "the observe after the loss asks for a subscribe")
			assert.Contains(t, lost.StatusDetail, "the next subscribe takes the step to "+tc.step, "the observe after the loss")
			assert.Equal(t, contract.Present, e.Observe().State, "the cluster after the subscribe: %s", e.Observe().StatusDetail)
			assert.Equal(t, 1, e.Installed(), "installs: the repair installed the worker again")
		})
	}
}

// uncoupled takes hel1Server off vSwitch id as an outside change would, once Robot applied it.
func uncoupled(e *robotclustertest.Env, id int64) {
	e.T.Helper()
	require.ErrorAs(e.T, e.Robot.Client().Uncouple(context.Background(), id, hel1Server), new(*robot.Settling), "taking the server off its vSwitch")
	e.Robot.Settle()
	require.NoError(e.T, e.Robot.Client().Uncouple(context.Background(), id, hel1Server), "the server off its vSwitch once Robot applied it")
}

func TestSubscribe_RefusesAWrittenWorkerWhoseVSwitchIsCancelledAfterAnObserveNamingTheRefusal(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	id := e.VSwitches()[0].ID
	uncoupled(e, id)
	require.NoError(t, e.Robot.Client().CancelVSwitch(context.Background(), id))

	lost := e.Observe()
	err := e.Ensure()

	refused := refusedAs(t, err, "vswitch-lost")
	assert.Contains(t, lost.StatusDetail, "the next subscribe refuses with vswitch-lost: "+refused.Detail, "the observe after the loss")
	assert.Empty(t, e.VSwitches(), "a vSwitch the refusal made")
}

func TestSubscribe_TwoInstancesTakingOneFirstOrderWhoEachCreateAVSwitchEndOnTheOldestAlone(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	e.BeforeVSwitchOrder(func() { e.DrivenUntil("subscribe", func() bool { return len(e.VSwitches()) > 0 }) })

	e.Settled("subscribe")

	require.Equal(t, 2, e.Robot.Calls(http.MethodPost, "/vswitch"), "precondition: each instance created a vSwitch")
	oldest, network := e.Robot.VSwitches()[0].ID, e.Network()
	assert.Equal(t, []robot.VSwitch{{ID: oldest, Name: robotcluster.RobotName(e.Sub), VLAN: robot.FirstVLAN, CloudNetworks: []int64{network.ID},
		Servers: []robot.VSwitchServer{{Number: hel1Server, Status: "ready"}}}}, e.VSwitches(), "the vSwitches left")
	assert.Equal(t, map[int64]string{oldest: "10.0.1.0/24"}, network.VSwitchSubnets, "the network's vSwitch subnets")
	before := e.Changes()
	require.NoError(t, e.Ensure(), "the subscribe sent again")
	assert.Equal(t, before, e.Changes(), "the changes of the subscribe sent again")
	e.ObservePresent("after both instances")
}

func TestSubscribe_ARepairOfASecondVSwitchStoppedAtAnyCallIsFinishedByTheNextSubscribe(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	want := e.VSwitches()
	for stop := range kittest.StopAtEachCall(http.DefaultTransport) {
		e.Robot.AddVSwitch(robotcluster.RobotName(e.Sub), 4001, false)
		notRefused := func(instance *robotcluster.Cluster) func() {
			return func() {
				_, _, err := instance.EnsureResourcesOwning(context.Background(), e.Desired())
				assert.False(t, errors.As(err, new(*handler.Refused)), "%s: a stopped repair ends in the refusal %v", stop, err)
			}
		}

		stop.Between(notRefused(e.InstanceThrough(stop)), notRefused(e.Cluster))

		require.NoError(t, e.Ensure(), "%s: the subscribe sent again", stop)
		require.Equal(t, want, e.VSwitches(), "%s: the vSwitches left", stop)
		e.ObservePresent(stop.String())
	}
}

func TestSubscribe_KeepsASecondVSwitchWhileRobotListsNoNetworkOnTheOldestOrTheSecondIsInUse(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	e.Robot.ForgetVSwitch(e.VSwitches()[0].ID)
	name := robotcluster.RobotName(e.Sub)
	oldest, second := e.Robot.AddVSwitch(name, 4000, false), e.Robot.AddVSwitch(name, 4001, false)
	e.Robot.PutVSwitchServer(oldest, hel1Server, "ready")

	read, elsewhere := e.RobotReadings()[robotcluster.ResourceVSwitch], e.Ensure()
	for _, lb := range e.Cloud.LoadBalancers {
		if slices.Contains(lb.TargetIPs, "10.0.1.2") {
			require.NoError(t, e.Cloud.RemoveLoadBalancerIPTarget(t.Context(), lb.ID, "10.0.1.2"), "the refusal's first step by hand")
		}
	}
	require.NoError(t, e.Cloud.DeleteSubnet(t.Context(), e.Network().ID, "10.0.1.0/24"), "the refusal's second step by hand")
	require.NoError(t, e.Ensure(), "the subscribe while the network has no vSwitch subnet")
	created := e.Created
	require.NoError(t, e.Ensure(), "the subscribe that targets the worker again")
	unlisted := e.Ensure()
	e.Robot.CoupleVSwitch(oldest, e.Network().ID)
	e.Robot.BookVSwitchSubnet(second, "203.0.113.64")
	inUse := e.Ensure()

	assert.Equal(t, contract.Unknown, read.State, "the vSwitch while two of its name stand")
	assert.Contains(t, read.StatusDetail, fmt.Sprintf("2 vSwitches are named %s, and a later subscribe keeps vSwitch %d and cancels each unused one beside it, or refuses while another is in use or holds the cluster network's subnet", name, oldest))
	assert.Contains(t, refusedAs(t, elsewhere, "ambiguous-vswitch").Detail, fmt.Sprintf("otherwise take target 10.0.1.2 out of each ingress load balancer in Hetzner Cloud and then that subnet off network %d, and the next subscribe gives it to vSwitch %d", e.Network().ID, oldest))
	assert.Equal(t, map[int64]string{oldest: "10.0.1.0/24"}, e.Network().VSwitchSubnets, "the network's vSwitch subnets")
	assert.Contains(t, created, contract.CreatedResource{Name: robotcluster.ResourceVSwitch, Type: robotcluster.TypeVSwitch,
		Identity: map[string]string{"vswitchId": strconv.FormatInt(oldest, 10)}}, "the resources reported while two vSwitches stand")
	var waiting *handler.Waiting
	require.ErrorAs(t, unlisted, &waiting, "the subscribe while Robot lists no network on the oldest")
	assert.True(t, waiting.Redrive, "the subscribe asks the platform to call again: %s", waiting.Detail)
	assertRefused(t, inUse, "ambiguous-vswitch")
	assert.Len(t, e.VSwitches(), 2, "the vSwitches left")
}

// reportAt adds the node report Report gives, its nodes as nodes makes them of Report's, received at.
func reportAt(e *robotclustertest.Env, at time.Time, nodes func([]map[string]any) []map[string]any) {
	e.T.Helper()
	r := e.Report()
	r["nodes"] = nodes(r["nodes"].([]map[string]any))
	body, err := json.Marshal(r)
	require.NoError(e.T, err)
	e.Reports = append(e.Reports, observe.NodeReport{ReceivedAt: at, Body: body})
}

func TestSubscribe_IsUnknownUntilTheNewestNodeReportReadsEveryNodeAndTheWorkerReady(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SettleHooks(func() bool { return e.Installed() == 1 })
	require.Equal(t, 1, e.Installed(), "the settle ended before the worker was written")
	nodes := e.ByRole(controlplane.RoleNode)
	require.Len(t, nodes, 3, "nodes")
	newest := slices.MaxFunc(nodes, func(a, b controlplane.Server) int { return a.Created.Compare(b.Created) }).Created
	worker := e.Plane().Name("worker")
	every := func(n []map[string]any) []map[string]any { return n }
	cloudOnly := func(n []map[string]any) []map[string]any {
		return slices.DeleteFunc(n, func(node map[string]any) bool { return node["name"] == worker })
	}
	e.Reports = nil
	reportAt(e, newest.Add(-time.Minute), every)

	silent := e.Observe()
	e.Now = e.Now.Add(time.Minute)
	notReady := e.Plane().LocatedName(controlplane.RoleNode, controlplane.Locations[1])
	reportAt(e, e.Now, func(n []map[string]any) []map[string]any {
		for _, node := range n {
			node["ready"] = node["name"] != notReady
		}
		return n
	})
	reportNotReady := e.Observe()
	reportAt(e, e.Now.Add(time.Second), cloudOnly)
	threeNodes := e.Observe()
	reportAt(e, e.Now.Add(2*time.Second), func(n []map[string]any) []map[string]any {
		return append(cloudOnly(n), map[string]any{"name": "a-stranger", "ready": true})
	})
	stranger := e.Observe()
	reportAt(e, e.Now.Add(3*time.Second), every)
	require.NoError(t, e.Ensure(), "the subscribe that carries the release once every gateway serves")
	require.NoError(t, e.Ensure(), "the subscribe that deletes the written worker's image server")
	e.SyncArgo()
	e.ObservePresent("once each node reads Ready")

	assert.Equal(t, contract.Unknown, silent.State)
	assert.Contains(t, silent.StatusDetail, "no node report since the last node's creation")
	assert.Equal(t, contract.Unknown, reportNotReady.State)
	assert.Contains(t, reportNotReady.StatusDetail, "not Ready")
	assert.Equal(t, contract.Unknown, threeNodes.State)
	assert.Contains(t, threeNodes.StatusDetail, "names 3 nodes, and the cluster has 4 with its Robot worker")
	assert.Equal(t, contract.Unknown, stranger.State)
	assert.Contains(t, stranger.StatusDetail, "does not name the Robot worker "+worker)
}

func TestSubscribe_TheClusterCarriesTheEnrolmentDigestAndTheClusterRepositoryWhileItWaitsOnItsNodeReport(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	e.Unenrolled = true

	first := e.Post("subscribe")
	// The worker's image server waits on a node report carrying the Sealed Secrets certificate, which a silent node never sends.
	e.SettleHooks(func() bool {
		return e.Network().Labels[robotcluster.KeyWorkerInstall] == robotcluster.WorkerRead && len(e.ByRole(controlplane.RoleNode)) == 3
	})
	waiting := e.Post("subscribe")
	nodesWhileWaiting := len(e.ByRole(controlplane.RoleNode))
	e.Unenrolled = false
	final := e.SettleHooks(nil)

	network := e.Network()
	require.NotEmpty(t, network.Labels[controlplane.KeyEnrolmentSHA256], "the network's enrolment digest label")
	want := map[string]string{
		"enrolmentTokenSha256": network.Labels[controlplane.KeyEnrolmentSHA256],
		"clusterRepoUrl":       "https://github.com/" + e.Repo(),
	}
	assert.Nil(t, first.Observed(robotcluster.ResourceCluster), "the first subscribe, before the node exists, observed the cluster")
	require.True(t, waiting.Pending, "a subscribe before the node reports: %s", waiting.Detail)
	assert.Equal(t, 3, nodesWhileWaiting, "nodes while the cluster waits on their report")
	cluster := waiting.Observed(robotcluster.ResourceCluster)
	require.NotNil(t, cluster, "the subscribe after the node exists did not observe the cluster")
	assert.Equal(t, contract.Unknown, cluster.State, "the cluster's state")
	assert.Contains(t, cluster.StatusDetail, "its image server is being ordered", "the cluster's detail")
	assert.Equal(t, want, cluster.Outputs, "the cluster's outputs while it waits on its node report")
	require.False(t, final.Pending, "the last answer: %s", final.Detail)
	for name, value := range want {
		assert.Equal(t, value, final.Observed(robotcluster.ResourceCluster).Outputs[name], "the cluster's output %s once it is present", name)
		assert.Equal(t, value, final.Outputs[name], "the cluster's provided output %s", name)
	}
}

func TestObserve_TheClusterOutputsTheIssuerItsNodesSignTokensForInItsOwnBucketAndNoneOnceItsNetworkNamesNoBucket(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	obs := e.Observe()

	bucket := obs.Outputs["issuerBucket"]
	assert.Regexp(t, `^mitstack-oidc-[a-z2-7]{26}$`, bucket, "issuerBucket")
	assert.Equal(t, "https://"+bucket+".s3.eu-central-1.amazonaws.com/"+hel1Sub, obs.Outputs["issuerUrl"], "issuerUrl")
	assert.Equal(t, obs.Outputs["issuerUrl"], e.RenderedWorker().ServiceAccountIssuer.String(), "the issuer the worker signs tokens for")

	delete(e.Cloud.Networks[e.Network().ID].Labels, controlplane.KeyIssuerBucket)
	obs = e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "detail: %s", obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, "no "+controlplane.KeyIssuerBucket+" label")
	assert.NotContains(t, obs.Outputs, "issuerUrl", "the outputs of a cluster whose network names no issuer bucket")
}

func waitingCluster(t *testing.T, change func(e *robotclustertest.Env, d contract.Desired)) contract.Observation {
	t.Helper()
	e := onHel1Server(t)
	e.SubscribeUntil("the gateways", func() bool { return len(e.ByRole(controlplane.RoleGateway)) == len(controlplane.Locations) })
	d := e.Desired()
	change(e, d)
	obs, err := e.Cluster.Observers()[robotcluster.ResourceCluster].ObserveResource(context.Background(), contract.ResourceRef{Name: robotcluster.ResourceCluster, Desired: d})
	require.NoError(t, err)
	assert.Equal(t, contract.Unknown, obs.State, "detail: %s", obs.StatusDetail)
	assert.Empty(t, obs.Outputs, "the cluster's outputs")
	return obs
}

func TestObserve_AWaitingClusterMissingWhatNamesItsOutputsCarriesNeitherAndSaysWhy(t *testing.T) {
	t.Parallel()
	for says, change := range map[string]func(e *robotclustertest.Env, d contract.Desired){
		"secrets.github.token is empty": func(_ *robotclustertest.Env, d contract.Desired) { delete(d.Secrets, "github") },
		"no " + controlplane.KeyEnrolmentSHA256 + " label": func(e *robotclustertest.Env, _ contract.Desired) {
			delete(e.Cloud.Networks[e.Network().ID].Labels, controlplane.KeyEnrolmentSHA256)
		},
		"shop-cluster does not exist": func(e *robotclustertest.Env, _ contract.Desired) { e.GitHub.Remove(e.Repo()) },
	} {
		t.Run(says, func(t *testing.T) {
			t.Parallel()
			assert.Contains(t, waitingCluster(t, change).StatusDetail, says)
		})
	}
}

func TestObserve_TheRobotResourcesAreReadFromRobotByTheSubscriptionsName(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	before := e.RobotReadings()
	presentThroughHooks(t, e)

	present := e.RobotReadings()
	require.NoError(t, e.Delete())
	released := e.RobotReadings()

	for _, name := range []string{robotcluster.ResourceDedicatedServer, robotcluster.ResourceVSwitch, robotcluster.ResourceRobotFirewall} {
		assert.Equal(t, contract.Absent, before[name].State, "%s before the subscribe: %s", name, before[name].StatusDetail)
		assert.Equal(t, contract.Present, present[name].State, "%s once subscribed: %s", name, present[name].StatusDetail)
		assert.Equal(t, contract.Absent, released[name].State, "%s after the unsubscribe: %s", name, released[name].StatusDetail)
	}
}
