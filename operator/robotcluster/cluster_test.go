package robotcluster_test

// A cluster takes its operator's Config, and its dry run names and refuses what its upgrade replaces and refuses.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testBlock = "test-robot-cluster"

func TestNew_PanicsOnAConfigWithoutItsBlockOrItsBoundaryAlone(t *testing.T) {
	full := robotcluster.Config{Block: testBlock, Boundary: "test-boundary"}
	assert.NotPanics(t, func() { robotcluster.New(full) })

	noBlock, noBoundary := full, full
	noBlock.Block, noBoundary.Boundary = "", ""
	for name, cfg := range map[string]robotcluster.Config{"block": noBlock, "boundary": noBoundary} {
		assert.Panics(t, func() { robotcluster.New(cfg) }, "a Config without its %s", name)
	}
}

func TestNewPlane_MintsWithTheConfigsMinterAndLeavesMintingToTheControlPlaneWhenTheConfigSetsNone(t *testing.T) {
	cfg := robotcluster.Config{Block: "test-block", Boundary: "test-boundary"}
	assert.Nil(t, robotcluster.New(cfg).NewPlane(nil, "sub_0a1b2c3d4e5f", "app").MintSecrets, "a Config without a minter leaves the plane minting new keys")

	keys := &nodeconfig.Secrets{}
	cfg.MintSecrets = func(time.Time) (*nodeconfig.Secrets, error) { return keys, nil }
	mint := robotcluster.New(cfg).NewPlane(nil, "sub_0a1b2c3d4e5f", "app").MintSecrets
	require.NotNil(t, mint, "the plane takes the Config's minter")
	got, err := mint(time.Time{})
	require.NoError(t, err)
	assert.Same(t, keys, got)
}

func TestRobotName_KeepsTheWholeSubscriptionIdSoNoOtherSubscriptionsNameMatches(t *testing.T) {
	assert.Equal(t, "mitstack-sub-0123456789ab", robotcluster.RobotName("sub_0123456789ab"))
	assert.NotEqual(t, robotcluster.RobotName("sub_0123456789ab"), robotcluster.RobotName("sub_0123456789ac"))
}

func TestPlanReplacements_NamesOnlyTheNodesAndCloudWorkersTheRequestNamesThatTheClusterRuns(t *testing.T) {
	ctx := context.Background()
	cloud := cloudtest.New(time.Now)
	k := robotcluster.New(robotcluster.Config{
		Block: testBlock, Boundary: "test-boundary",
		CloudAPI: func(string) controlplane.API { return cloud },
	})
	plane := k.NewPlane(cloud, "sub_0123456789ab", "shop")
	worker := plane.Labels(pools.RoleCloudWorker)
	worker[pools.KeyMember] = "w1"
	_, err := cloud.CreateServers(ctx,
		controlplane.ServerSpec{Name: "node-fsn1", Location: "fsn1", Labels: plane.Labels(controlplane.RoleNode)},
		controlplane.ServerSpec{Name: "node-nbg1", Location: "nbg1", Labels: plane.Labels(controlplane.RoleNode)},
		controlplane.ServerSpec{Name: "worker-w1", Location: "fsn1", Labels: worker},
	)
	require.NoError(t, err)

	d := contract.Desired{
		Identity: contract.Identity{SubscriptionID: "sub_0123456789ab"},
		Params:   map[string]string{"appName": "shop"},
		Secrets:  map[string]map[string]string{"hetzner": {"api_token": "test-token"}},
		Replace: []string{
			robotcluster.Located(robotcluster.ResourceNode, "fsn1"), robotcluster.Located(robotcluster.ResourceNode, "hel1"),
			robotcluster.MemberName("w1"), robotcluster.MemberName("w2"), "gateway-fsn1",
		},
	}
	names, err := k.PlanReplacements(ctx, d)
	require.NoError(t, err)
	assert.Equal(t, []string{"node-fsn1", "cloud-worker/w1"}, names, "the node in hel1 and the worker w2 are not the cluster's, and a gateway is no node or Cloud worker")

	d.Secrets = nil
	names, err = k.PlanReplacements(ctx, d)
	require.NoError(t, err)
	assert.Empty(t, names, "a request without a Hetzner token names nothing, since the upgrade refuses it before it reads the cluster")
}

// dedicatedServerManifest declares a gateway and a node in each location, so a validate may name any of them.
const dedicatedServerManifest = "robotclustertest/testdata/dedicated-server-manifest.yaml"

// gatewayIDs is the id of the gateway in each location the cluster runs one in.
func gatewayIDs(e *robotclustertest.Env) map[string]int64 {
	ids := map[string]int64{}
	for _, gw := range e.ByRole(controlplane.RoleGateway) {
		ids[gw.Location] = gw.ID
	}
	return ids
}

// replacedSince names each gateway whose id differs from the one built held in its location.
func replacedSince(e *robotclustertest.Env, built map[string]int64) []string {
	after := gatewayIDs(e)
	var replaced []string
	for _, loc := range controlplane.Locations {
		if after[loc] != built[loc] {
			replaced = append(replaced, loc)
		}
	}
	return gatewayNames(replaced)
}

// gatewayNames is the resource name of the gateway in each of locations.
func gatewayNames(locations []string) []string {
	var names []string
	for _, loc := range locations {
		names = append(names, robotcluster.Located(robotcluster.ResourceGateway, loc))
	}
	return names
}

// withEgressPorts stands in for a release whose gateway list differs from the one the cluster's gateways were built
// from, since the egress ports a Config names change the list's mark.
func withEgressPorts(e *robotclustertest.Env) {
	e.Config.GatewayEgressPorts = []int{80, 443}
	e.Cluster = robotcluster.New(e.Config)
}

func TestPlanReplacements_NamesNoGatewayWhileEachServesTheReleasesListAndEachTheUpgradeReplacesOnceTheListDiffers(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	built := gatewayIDs(e)
	require.Len(t, built, len(controlplane.Locations), "a gateway in each location")

	current, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())
	require.NoError(t, err, "the plan while every gateway serves the release's list")
	withEgressPorts(e)
	planned, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())
	require.NoError(t, err, "the plan once the release's list differs")
	obs, err := e.Upgrade()
	require.NoError(t, err, "the upgrade: %s", obs.StatusDetail)

	assert.Empty(t, current, "no gateway is planned while each serves the release's list")
	assert.Equal(t, gatewayNames(controlplane.Locations), planned, "the plan names each gateway built from the earlier list")
	assert.Equal(t, replacedSince(e, built), planned, "the gateways the upgrade deleted and created again, which the plan named")
}

func TestPlanReplacements_NamesOnlyTheGatewaysAnUpgradeStoppedPartWayHasYetToReplace(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	built := gatewayIDs(e)
	first := controlplane.Locations[0]
	withEgressPorts(e)
	_, err := e.UpgradeUntil("the gateway in "+first+" replaced", func() bool {
		id, runs := gatewayIDs(e)[first]
		return runs && id != built[first]
	})
	require.NoError(t, err, "the upgrade until the gateway in %s is replaced", first)
	require.Equal(t, built[controlplane.Locations[1]], gatewayIDs(e)[controlplane.Locations[1]], "the upgrade stopped before the next gateway")

	planned, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())

	require.NoError(t, err, "the plan of the Update again")
	assert.Equal(t, gatewayNames(controlplane.Locations[1:]), planned, "the gateways still built from the earlier list")
}

func TestPlanReplacements_NamesTheGatewaysTheUpgradeReplacesOfAClusterThatLostEveryControlPlaneNode(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	ctx := context.Background()
	for _, node := range e.ByRole(controlplane.RoleNode) {
		require.NoError(t, e.Cloud.DeleteServer(ctx, node.ID), "the node in %s, lost outside mitstack", node.Location)
	}
	built := gatewayIDs(e)
	withEgressPorts(e)

	planned, err := e.Cluster.PlanReplacements(ctx, e.Desired())
	obs, upgradeErr := e.Upgrade()

	require.NoError(t, err, "the plan of a cluster with no control-plane node")
	require.NoError(t, upgradeErr, "the upgrade: %s", obs.StatusDetail)
	assert.Equal(t, replacedSince(e, built), planned, "the gateways the upgrade deleted and created again, which the plan named")
}

func TestValidate_ReplacesTheGatewayOfARunnerClusterBuiltFromAnEarlierList(t *testing.T) {
	t.Parallel()
	e, _ := settledGateway(t, asRunnerCluster)
	withEgressPorts(e)

	status, resp := e.Validate(runnerClusterManifest)

	require.Equal(t, http.StatusOK, status, "the validate: %s%s", resp.Error, resp.StatusDetail)
	assert.Equal(t, gatewayNames(controlplane.Locations[:1]), resp.Replaces, "the runner cluster's one gateway")
}

func TestPlanReplacements_NamesNoGatewayOfAClusterWithRunnersWhileItServesTheReleasesListAndTheOneTheUpgradeReplacesOnceTheListDiffers(t *testing.T) {
	t.Parallel()
	e := settledRunners(t, withRunners(roomless))
	built := gatewayIDs(e)

	current, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())
	require.NoError(t, err, "the plan while the gateway serves the release's list")
	withEgressPorts(e)
	planned, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())
	require.NoError(t, err, "the plan once the release's list differs")
	_, err = e.UpgradeUntil("the gateway replaced", func() bool {
		after := gatewayIDs(e)
		return len(after) == len(built) && !maps.Equal(after, built)
	})
	require.NoError(t, err, "the upgrade until the gateway is replaced")

	assert.Empty(t, current, "no gateway is planned while it serves the list with the runner images the pool's room calls for")
	assert.Equal(t, gatewayNames(controlplane.Locations[:1]), planned, "the plan names the cluster's one gateway, built from the earlier list")
	assert.Equal(t, replacedSince(e, built), planned, "the gateway the upgrade deleted and created again, which the plan named")
}

type typesUnread struct {
	controlplane.API
	err error
}

func (a typesUnread) AvailableServerTypes(context.Context, string) ([]controlplane.ServerType, error) {
	return nil, a.err
}

func TestPlanReplacements_AnswersAnErrorNamingTheFailedReadWhenTheRoomOfAClusterWithRunnersCannotBeRead(t *testing.T) {
	t.Parallel()
	failed := errors.New("answered 503")
	for name, fail := range map[string]func(e *robotclustertest.Env){
		"the server types Hetzner sells": func(e *robotclustertest.Env) {
			e.Config.CloudAPI = func(string) controlplane.API { return typesUnread{e.Cloud, failed} }
		},
		"the node reports": func(e *robotclustertest.Env) {
			e.Config.NodeReports = func(context.Context, contract.Desired, string) ([]observe.NodeReport, error) { return nil, failed }
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := settledRunners(t)
			fail(e)
			e.Cluster = robotcluster.New(e.Config)

			planned, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())

			require.ErrorIs(t, err, failed, "the plan while %s cannot be read, which named %v", name, planned)
			assert.ErrorContains(t, err, "the runners' room", "the plan's error names what it could not judge")
			assert.Nil(t, planned)
		})
	}
}

func TestPlanReplacements_NamesNothingOfAClusterWithRunnersNotYetBuiltWhileTheNodeReportsCannotBeRead(t *testing.T) {
	t.Parallel()
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly, withRunners(roomless))
	e.Config.NodeReports = func(context.Context, contract.Desired, string) ([]observe.NodeReport, error) {
		return nil, errors.New("answered 503")
	}
	e.Cluster = robotcluster.New(e.Config)

	planned, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())

	require.NoError(t, err, "the plan of a cluster that runs no gateway to judge")
	assert.Empty(t, planned)
}

func TestPlanReplacements_RefusesACloudPoolThatBreaksARuleBesideADedicatedServerAsTheUpgradeDoes(t *testing.T) {
	t.Parallel()
	e := settledDedicatedRunners(t)
	e.Params["cloudPoolMin"] = "7"

	planned, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())
	_, upgradeErr := e.Upgrade()

	refused := refusedAs(t, err, "invalid-param")
	assert.Nil(t, planned)
	assert.Equal(t, refusedAs(t, upgradeErr, "invalid-param").Detail, refused.Detail, "the plan names the refusal the upgrade meets")
}

func TestPlanReplacements_RefusesAClusterOnOneSharedGatewayAsItsUpgradeDoes(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	ctx := context.Background()
	for _, gw := range e.ByRole(controlplane.RoleGateway) {
		if gw.Location != controlplane.GatewayLocation {
			require.NoError(t, e.Cloud.DeleteServer(ctx, gw.ID), "the gateway in %s, which a cluster built on one gateway lacks", gw.Location)
			continue
		}
		labels := maps.Clone(gw.Labels)
		delete(labels, controlplane.KeyGatewayList)
		require.NoError(t, e.Cloud.SetServerLabels(ctx, gw.ID, labels), "the shared gateway as an earlier release labelled it")
	}

	planned, err := e.Cluster.PlanReplacements(ctx, e.Desired())
	upgradeErr := e.Ensure()

	refused := refusedAs(t, err, "gateway-predates-zones")
	assert.Nil(t, planned)
	upgradeRefused := refusedAs(t, upgradeErr, "gateway-predates-zones")
	assert.Equal(t, upgradeRefused.Detail, refused.Detail, "the plan names the refusal the upgrade meets")
}

func TestPlanReplacements_RefusesAsTheUpgradeDoesWhileTheNewestNodeReportListsNoImageAReplacementGatewayKeeps(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	withEgressPorts(e)
	report := e.Report()
	report["images"] = map[string]any{"read": "pods", "exitStatus": 1, "stderr": "pods is forbidden"}
	sendAMinuteOn(e, report)

	planned, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())
	_, upgradeErr := e.Upgrade()

	refused := refusedAs(t, err, controlplane.ClassGatewayImagesUnread)
	assert.Nil(t, planned)
	upgradeRefused := refusedAs(t, upgradeErr, controlplane.ClassGatewayImagesUnread)
	assert.Equal(t, upgradeRefused.Detail, refused.Detail, "the plan names the refusal the upgrade meets")
}

func TestPlanReplacements_AnswersAnErrorNeverAnEmptyPlanWhenTheClustersServersCannotBeRead(t *testing.T) {
	t.Parallel()
	e, _ := settledGateway(t)
	withEgressPorts(e)
	e.Cloud.FailNext = errors.New("hetzner answered 503 to the server list")

	planned, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())

	require.Error(t, err, "the plan of a cluster whose servers cannot be read")
	assert.ErrorContains(t, err, "hetzner answered 503 to the server list")
	assert.Nil(t, planned)
}

func TestValidate_ReplacesEachGatewayBuiltFromAnEarlierListThroughBlockKitsHandler(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	withEgressPorts(e)

	status, resp := e.Validate(dedicatedServerManifest)

	require.Equal(t, http.StatusOK, status, "the validate: %s%s", resp.Error, resp.StatusDetail)
	assert.Equal(t, gatewayNames(controlplane.Locations), resp.Replaces, "the gateways the validate names")
	assert.True(t, resp.PlannedReplacements, "the validate says the block planned its replacements")
}

func sizeRequest(params map[string]string) contract.Desired {
	params["appName"] = "shop"
	return contract.Desired{
		Identity: contract.Identity{SubscriptionID: "sub_0123456789ab"},
		Params:   params,
		Secrets:  map[string]map[string]string{"hetzner": {"api_token": "test-token"}},
	}
}

func sizedCluster(declared int) *robotcluster.Cluster {
	cloud := cloudtest.New(time.Now)
	return robotcluster.New(robotcluster.Config{
		Block: testBlock, Boundary: "test-boundary", DeclaredSize: declared,
		CloudAPI: func(string) controlplane.API { return cloud },
	})
}

func TestPlanReplacements_RefusesAControlPlaneSizeTheBlockDeclaresNoServersForNamingTheSizeItKeeps(t *testing.T) {
	k := sizedCluster(3)
	for _, tc := range []struct {
		name, class, text string
		params            map[string]string
	}{
		{"one server", "control-plane-size-undeclared", "this block lists a control-plane server in each of 3 locations, and mitstack waits for each one",
			map[string]string{"controlPlaneSize": "1"}},
		{"two servers", "invalid-param", "a control plane runs 1 or 3 servers", map[string]string{"controlPlaneSize": "2"}},
		{"one server for a cluster that hosts the platform", "restore-drill-missing", "ADR 0125 restore drill",
			map[string]string{"controlPlaneSize": "1", "hostsPlatform": "true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := k.PlanReplacements(context.Background(), sizeRequest(tc.params))

			var refused *handler.Refused
			require.ErrorAs(t, err, &refused, "an upgrade asking for %v", tc.params)
			assert.Equal(t, tc.class, refused.Class)
			assert.ErrorContains(t, err, tc.text)
		})
	}
	for _, size := range []string{"3", ""} {
		_, err := k.PlanReplacements(context.Background(), sizeRequest(map[string]string{"controlPlaneSize": size}))
		assert.NoError(t, err, "an upgrade asking for controlPlaneSize %q", size)
	}
}

func TestEnsure_RefusesAControlPlaneSizeTheBlockDeclaresNoServersForBeforeAnyChange(t *testing.T) {
	cloud := cloudtest.New(time.Now)
	k := robotcluster.New(robotcluster.Config{
		Block: testBlock, Boundary: "test-boundary", DeclaredSize: 3,
		CloudAPI: func(string) controlplane.API { return cloud },
	})

	err := k.Ensure(context.Background(), sizeRequest(map[string]string{"controlPlaneSize": "1", robotcluster.ParamRobotServer: "1234567"}))

	var refused *handler.Refused
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "control-plane-size-undeclared", refused.Class, "the size is refused before the Robot login: %v", err)
	assert.Zero(t, cloud.Writes(), "a refused subscribe changes nothing in Hetzner Cloud")
}

func TestPlanReplacements_TakesOneOrThreeServersForABlockThatDeclaresNoSize(t *testing.T) {
	k := sizedCluster(0)
	for _, size := range []string{"1", "3"} {
		_, err := k.PlanReplacements(context.Background(), sizeRequest(map[string]string{"controlPlaneSize": size}))
		assert.NoError(t, err, "an upgrade asking for controlPlaneSize %q", size)
	}
}

func TestPlanReplacements_RefusesASignerListThePolicyCannotHoldNamingTheEntry(t *testing.T) {
	const entry = "ghcr.io/acme/shop|https://token.actions.githubusercontent.com"

	_, err := sizedCluster(3).PlanReplacements(context.Background(), sizeRequest(map[string]string{robotcluster.ParamSigners: entry}))

	var refused *handler.Refused
	require.ErrorAs(t, err, &refused, "the dry run of an upgrade shows the refusal the upgrade would meet")
	assert.Equal(t, "invalid-param", refused.Class)
	assert.ErrorContains(t, err, "holds 2 fields", "the refusal says what the entry lacks")
}

func TestPlanReplacements_RefusesAControlPlaneSizeOtherThanTheOneTheRunningClusterWasSubscribedWith(t *testing.T) {
	ctx := context.Background()
	cloud := cloudtest.New(time.Now)
	k := robotcluster.New(robotcluster.Config{
		Block: testBlock, Boundary: "test-boundary",
		CloudAPI: func(string) controlplane.API { return cloud },
	})
	plane, err := k.PlaneFor(cloud, sizeRequest(map[string]string{}))
	require.NoError(t, err)
	labels := plane.Labels("network")
	labels[controlplane.KeySize] = "3"
	_, err = cloud.CreateNetwork(ctx, controlplane.NetworkSpec{Name: "subscribed", IPRange: controlplane.NetworkIPRange, Labels: labels})
	require.NoError(t, err)
	writes := cloud.Writes()

	_, err = k.PlanReplacements(ctx, sizeRequest(map[string]string{"controlPlaneSize": "1"}))

	var refused *handler.Refused
	require.ErrorAs(t, err, &refused, "an upgrade of a three-server cluster asking for one server")
	assert.Equal(t, "control-plane-size-fixed", refused.Class)
	assert.ErrorContains(t, err, "subscribed with controlPlaneSize 3, and a control plane keeps its size after subscribe")
	_, err = k.PlanReplacements(ctx, sizeRequest(map[string]string{"controlPlaneSize": "3"}))
	assert.NoError(t, err, "an upgrade asking for the size the cluster was subscribed with")
	assert.Equal(t, writes, cloud.Writes(), "Hetzner Cloud writes the dry runs made")
}

type networksFail struct {
	*cloudtest.Fake
	err error
}

func (n networksFail) ListNetworks(context.Context, string) ([]controlplane.Network, error) {
	return nil, n.err
}

func TestPlanReplacements_ReturnsAFailedNetworkReadRatherThanPassingTheSize(t *testing.T) {
	failed := errors.New("hetzner answered 503")
	k := robotcluster.New(robotcluster.Config{
		Block: testBlock, Boundary: "test-boundary",
		CloudAPI: func(string) controlplane.API { return networksFail{cloudtest.New(time.Now), failed} },
	})

	_, err := k.PlanReplacements(context.Background(), sizeRequest(map[string]string{"controlPlaneSize": "1"}))

	assert.ErrorIs(t, err, failed, "an upgrade whose network read fails")
}

func TestPlaneFor_RunsTheSizeTheRequestNamesAndThreeForARequestThatNamesNone(t *testing.T) {
	k := sizedCluster(0)

	one, oneErr := k.PlaneFor(nil, sizeRequest(map[string]string{"controlPlaneSize": "1"}))
	unnamed, unnamedErr := k.PlaneFor(nil, sizeRequest(map[string]string{}))

	require.NoError(t, oneErr)
	require.NoError(t, unnamedErr)
	assert.Equal(t, []string{"fsn1"}, one.NodeLocations(), "the locations of a cluster asked for one server")
	assert.Equal(t, controlplane.Locations, unnamed.NodeLocations(), "the locations of a cluster that names no size")
	assert.Equal(t, "shop", one.AppName)
}

const (
	runnerImage = "ghcr.io/actions/actions-runner:2.338.2@sha256:6d0b2d80d80f143f77dcb676e50920100bbb547e39e883454d57f45ab8c31300"
	dindImage   = "docker.io/library/docker:29.10.0-dind@sha256:4bbc7223f81db790097c6dea42fb93e05b8fead4f0431fbe6ccaba6e8473201c"
)

// sharedPool is the runners of a block that sets a room of its own, which the module replaces with its servers' room.
func sharedPool(contract.Desired) (*components.RunnerInputs, error) {
	return &components.RunnerInputs{Organization: robotclustertest.Owner, Group: "mitstack-shared", ScaleSet: "mitstack-ci",
		RunnerImage: runnerImage, DindImage: dindImage, Room: testutil.RunnerRoom(4), LeaseResource: "github.runner-cluster"}, nil
}

// isolatingPool is sharedPool's runners with each CI job isolated in its own user namespace.
func isolatingPool(d contract.Desired) (*components.RunnerInputs, error) {
	in, err := sharedPool(d)
	in.IsolateJobs = true
	return in, err
}

func withRunners(runners func(contract.Desired) (*components.RunnerInputs, error)) robotclustertest.Option {
	return func(e *robotclustertest.Env) { e.Config.Runners, e.Config.Autoscaler = runners, true }
}

func TestNew_RefusesAConfigWithRunnerInputsWhoseAutoscalerIsOff(t *testing.T) {
	cfg := robotcluster.Config{Block: testBlock, Boundary: "test-boundary", Runners: sharedPool}

	assert.PanicsWithValue(t, "robotcluster: a Config with Runners needs Autoscaler, since a runner pool grows only through the cluster autoscaler",
		func() { robotcluster.New(cfg) })
	cfg.Autoscaler = true
	assert.NotPanics(t, func() { robotcluster.New(cfg) }, "a runner cluster whose autoscaler is on")
}

// settleWithRelease subscribes until e's cluster settles, then once more, so its repository holds the whole release.
func settleWithRelease(e *robotclustertest.Env) *robotclustertest.Env {
	e.T.Helper()
	obs, err := e.Settle()
	require.NoError(e.T, err, "the subscribe: %s", obs.StatusDetail)
	e.EnsureOrWait("the subscribe that carries the release")
	return e
}

func heldPaths(e *robotclustertest.Env, keep func(path string) bool) []string {
	var paths []string
	for path := range e.GitHub.RepoFiles(e.Repo()) {
		if keep(path) {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	return paths
}

// heldObjects is each object the cluster repository holds for Argo CD to apply.
func heldObjects(e *robotclustertest.Env) []map[string]any {
	e.T.Helper()
	var objects []map[string]any
	for _, path := range heldPaths(e, func(path string) bool { return strings.HasSuffix(path, ".yaml") }) {
		objects = append(objects, testutil.Documents(e.T, []byte(e.GitHub.RepoFiles(e.Repo())[path]))...)
	}
	require.NotEmpty(e.T, objects, "the objects the cluster repository holds")
	return objects
}

func rolledOutObjects(e *robotclustertest.Env) []string {
	var objects []string
	for _, doc := range heldObjects(e) {
		objects = append(objects, fmt.Sprintf("%v %v", doc["kind"], testutil.Field(e.T, doc, "metadata", "name")))
	}
	return objects
}

func TestConfig_RunnersPutsTheRunnerServicesInTheReleaseTheClusterRollsOutAndAConfigWithoutRunnersPutsNone(t *testing.T) {
	t.Parallel()
	runnerObjects := []string{"AutoscalingRunnerSet mitstack-ci", "CronJob mitstack-runner-lease", "Secret mitstack-runner-token"}
	for _, tc := range []struct {
		name    string
		runners func(contract.Desired) (*components.RunnerInputs, error)
		carried bool
	}{
		{"a Config with Runners rolls out the scale set and its lease job", sharedPool, true},
		{"a Config without Runners rolls out no runner object", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := robotclustertest.New(t, cloudOnlySub, cloudOnly, withRunners(tc.runners))

			rolledOut := rolledOutObjects(settleWithRelease(e))

			for _, object := range runnerObjects {
				assert.Equal(t, tc.carried, slices.Contains(rolledOut, object), "whether the cluster repository holds %s", object)
			}
		})
	}
}

func cloudPoolOf(types string, most int) robotclustertest.Option {
	return func(e *robotclustertest.Env) {
		e.Params["cloudPoolServerTypes"], e.Params["cloudPoolMax"] = types, fmt.Sprint(most)
	}
}

func scaleSetMaxima(t *testing.T, e *robotclustertest.Env) map[string]int {
	t.Helper()
	maxima := map[string]int{}
	for _, set := range testutil.Kind(heldObjects(e), "AutoscalingRunnerSet") {
		name := fmt.Sprint(testutil.Field(t, set, "metadata", "name"))
		most, ok := testutil.Field(t, set, "spec", "maxRunners").(int)
		require.True(t, ok, "the scale set %s's maxRunners is a whole number", name)
		maxima[name] = most
	}
	return maxima
}

func settledRunners(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	return settleWithRelease(robotclustertest.New(t, cloudOnlySub, append([]robotclustertest.Option{cloudOnly, withRunners(sharedPool)}, opts...)...))
}

// withSteadyMember is settledRunners holding one steady Cloud worker of serverType, which the autoscaler ordered.
func withSteadyMember(e *robotclustertest.Env, serverType string) *robotclustertest.Env {
	e.T.Helper()
	s := orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), workerImage(e))
	e.Cloud.Servers[s.ID].ServerType = serverType
	e.Now = e.Now.Add(time.Minute)
	e.EnsureOrWait("the subscribe once the steady member runs")
	return e
}

func TestConfig_RunnersScaleSetsTakeTheirMaximaFromThePublishedRoomOfThePoolsTypes(t *testing.T) {
	t.Parallel()
	twentyCX43s := map[string]int{"mitstack-ci": 40, "mitstack-ci-medium": 40, "mitstack-ci-large": 20}
	for _, tc := range []struct {
		name string
		pool robotclustertest.Option
		want map[string]int
	}{
		{"a pool of at most 20 cx43s, each holding two small jobs, two medium or one large", cloudPoolOf("cx43", 20), twentyCX43s},
		{"a pool of at most 20 cpx42s, each holding as many jobs as a cx43", cloudPoolOf("cpx42", 20), twentyCX43s},
		{"a pool of at most 6 cpx32s, each holding one small job or one medium and no large", cloudPoolOf("cpx32", 6),
			map[string]int{"mitstack-ci": 6, "mitstack-ci-medium": 6}},
		{"a pool of at most 20 listing cx43, cpx32, cx53 and cpx42, whose first type, a cx43, the autoscaler orders", cloudPoolOf("cx43,cpx32,cx53,cpx42", 20), twentyCX43s},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := settledRunners(t, tc.pool)

			maxima := scaleSetMaxima(t, e)
			e.ReportNodes()
			obs := e.Observe()

			assert.Equal(t, tc.want, maxima, "the most runners each scale set runs, with %s", tc.name)
			require.Equal(t, contract.Present, obs.State, "the observe: %s", obs.StatusDetail)
			if obs.Unhealthy != nil {
				assert.NotEqual(t, controlplane.CauseRunnerRoomShort, obs.Unhealthy.Cause, "the health with %s: %s", tc.name, obs.Unhealthy.Detail)
			}
		})
	}
}

func TestConfig_RunnersObserveLeadsItsDetailWithEachScaleSetsMaximumAndTheServersThatHoldIt(t *testing.T) {
	t.Parallel()
	e := settledRunners(t, cloudPoolOf("cx43", 20))

	e.ReportNodes()
	obs := e.Observe()

	require.Equal(t, contract.Present, obs.State, "the observe: %s", obs.StatusDetail)
	assert.True(t, strings.HasPrefix(obs.StatusDetail, "runners at once: small 40, medium 40 and large 20, on 20 cx43 holding 2, 2 and 1 each; nodes "),
		"the detail leads with the scale sets' maxima, so the platform's short status line keeps them: %s", obs.StatusDetail)
}

// roomless is the shared pool's runners of a block that sets no room of its own.
func roomless(d contract.Desired) (*components.RunnerInputs, error) {
	in, err := sharedPool(d)
	if err != nil {
		return nil, err
	}
	in.Room = components.RunnerRoom{}
	return in, nil
}

func TestConfig_RunnersThatSetNoRoomRenderTheSmallScaleSetFromTheCloudPoolsRoomWhileNoNodeReportHasArrived(t *testing.T) {
	t.Parallel()
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly, cloudPoolOf("cx43", 20), withRunners(roomless))
	settled(e)
	e.Reports = nil

	e.EnsureOrWait("the subscribe while no node report has arrived")
	maxima := scaleSetMaxima(t, e)

	assert.Equal(t, 40, maxima["mitstack-ci"], "the small scale set's maximum, 20 cx43s of two small jobs each, among %v", maxima)
}

func TestConfig_RunnersABlockReturnsAsOneSharedValueKeepTheRoomTheBlockSetWhileTheClusterRendersItsServersRoom(t *testing.T) {
	t.Parallel()
	shared, err := sharedPool(contract.Desired{})
	require.NoError(t, err)

	e := settledRunners(t, cloudPoolOf("cx43", 20), withRunners(func(contract.Desired) (*components.RunnerInputs, error) { return shared, nil }))

	assert.Equal(t, testutil.RunnerRoom(4), shared.Room, "a block's shared runners carry no request's room into the next")
	assert.Equal(t, 40, scaleSetMaxima(t, e)["mitstack-ci"], "the small scale set's maximum from the cluster's 20 cx43s")
}

func TestConfig_RunnersKeepEachMaximumWhileHetznerSellsAListedTypeNowhereAndTheObserveFailsOnlyForASizeNoTypeOnSaleHolds(t *testing.T) {
	t.Parallel()
	e := withSteadyMember(settledRunners(t, cloudPoolOf("cpx32,cx43,cx53", 20)), "cpx32")
	members := e.ByRole(pools.RoleCloudWorker)
	require.Len(t, members, 1, "the Cloud pool's one steady member")
	sold := scaleSetMaxima(t, e)

	e.Cloud.SoldOut = []string{"cx53"}
	e.ReportNodes()
	oneOff := e.Observe()

	e.Cloud.SoldOut = []string{"cx43", "cx53"}
	e.EnsureOrWait("the subscribe while Hetzner sells only the cpx32")
	e.ReportNodes()
	bothOff := e.Observe()

	assert.Equal(t, map[string]int{"mitstack-ci": 20, "mitstack-ci-medium": 20, "mitstack-ci-large": 20}, sold, "the maxima while Hetzner sells every type, a cpx32 ordered for a small or medium job and a cx43 for a large one")
	assert.Equal(t, sold, scaleSetMaxima(t, e), "a stock blip lowers no scale set's maximum below its busy runners")
	require.Equal(t, contract.Present, oneOff.State, "the observe while Hetzner sells no cx53: %s", oneOff.StatusDetail)
	assert.Nil(t, oneOff.Unhealthy, "the health while a cx43 on sale holds a large job")
	assert.Contains(t, oneOff.StatusDetail, "cx53 is on sale in none of the pool's locations", "the observe notes the type off sale")
	require.Equal(t, contract.Present, bothOff.State, "the observe while Hetzner sells only the cpx32: %s", bothOff.StatusDetail)
	require.NotNil(t, bothOff.Unhealthy, "the health while no type on sale holds a large job: %s", bothOff.StatusDetail)
	assert.Equal(t, controlplane.CauseRunnerRoomShort, bothOff.Unhealthy.Cause, "the health's cause: %s", bothOff.Unhealthy.Detail)
	assert.True(t, strings.HasPrefix(bothOff.Unhealthy.Detail, "large jobs wait"), "the detail leads with the large size: %s", bothOff.Unhealthy.Detail)
	assert.NotContains(t, bothOff.Unhealthy.Detail, "small jobs wait", "a cpx32 on sale holds a small job")
	assert.NotContains(t, bothOff.Unhealthy.Detail, "medium jobs wait", "a cpx32 on sale holds a medium job")
}

func reportMeasuring(e *robotclustertest.Env, member string, allocatable map[string]any) {
	e.T.Helper()
	report := e.Report()
	for _, node := range report["nodes"].([]map[string]any) {
		if node["name"] == member {
			node["allocatable"] = allocatable
		}
	}
	sendAMinuteOn(e, report)
}

func TestConfig_RunnersScaleSetsTakeTheRoomANodeReportMeasuresOfAPoolMemberAndTheObserveReadsThatRoomRolledOut(t *testing.T) {
	t.Parallel()
	e := withSteadyMember(settledRunners(t, cloudPoolOf("cx43", 20)), "cx43")
	members := e.ByRole(pools.RoleCloudWorker)
	require.Len(t, members, 1, "the Cloud pool's one steady member")
	cpx32Offers := map[string]any{"cpu": "3950m", "memory": "7712Mi", "pods": "110"}
	reportMeasuring(e, members[0].Name, cpx32Offers)

	e.EnsureOrWait("the subscribe after the report measures the cx43")
	e.Progress()
	reportMeasuring(e, members[0].Name, cpx32Offers)
	obs := e.Observe()

	assert.Equal(t, map[string]int{"mitstack-ci": 20, "mitstack-ci-medium": 20}, scaleSetMaxima(t, e),
		"20 servers, each a cx43 the report measures offering a cpx32's 3950m and 7712Mi")
	assert.Equal(t, contract.Present, obs.State, "the observe reads the room the subscribe rolled out: %s", obs.StatusDetail)
}

func withGatewayEgressPorts(ports []int) robotclustertest.Option {
	return func(e *robotclustertest.Env) { e.Config.GatewayEgressPorts = ports }
}

// The rule forwarding port 80 to the ingress load balancer names an ip daddr, so only the rule for every outside address matches.
var forwardedToEveryAddress = regexp.MustCompile(`(?m)^ +ip saddr 10\.0\.0\.0/16 tcp dport \{ ([^}]*) \} accept$`)

func TestConfig_GatewayEgressPortsForwardsPort80ToEveryOutsideAddressBesideHTTPSAndAConfigWithoutThemForwardsHTTPSAlone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		ports []int
		want  []string
	}{
		{"a Config naming 80 and 443 forwards 443 and 80", []int{80, 443}, []string{"443", "80"}},
		{"a Config naming no ports forwards 443 alone", nil, []string{"443"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, gw := settledGateway(t, withGatewayEgressPorts(tc.ports))

			rules := forwardedToEveryAddress.FindAllStringSubmatch(robotclustertest.GatewayCloudConfig(t, e.Cloud.UserData[gw.ID]), -1)

			require.Len(t, rules, 1, "the forward rules naming no destination address")
			assert.Equal(t, tc.want, strings.Split(rules[0][1], ", "), "the ports forwarded to every outside address for a Config naming %v", tc.ports)
		})
	}
}

func awaitsRelease(t *testing.T, e *robotclustertest.Env) bool {
	t.Helper()
	p, st := planeAndState(e)
	awaits, err := p.GatewaysAwaitRelease(st)
	require.NoError(t, err, "whether a gateway awaits the release")
	return awaits
}

func TestConfig_GatewayEgressPortsBeyondHTTPSChangeTheGatewayListLabelTheSubscribeWritesAndTheObserveReads(t *testing.T) {
	t.Parallel()
	_, unsetGateway := settledGateway(t)
	opened, openedGateway := settledGateway(t, withGatewayEgressPorts([]int{80, 443}))

	opened.EnsureOrWait("a further subscribe with the same ports")

	mark := openedGateway.Labels[controlplane.KeyGatewayList]
	assert.NotEqual(t, unsetGateway.Labels[controlplane.KeyGatewayList], mark, "the gateway-list label of a gateway forwarding 80 beside 443")
	assert.False(t, awaitsRelease(t, opened), "the observe reads the gateway the subscribe built with 80 and 443 as current")
	after := opened.ByRole(controlplane.RoleGateway)
	require.Len(t, after, 1, "the gateways after a further subscribe with the same ports")
	assert.Equal(t, openedGateway.ID, after[0].ID, "the gateway after a further subscribe with the same ports")
	assert.Equal(t, mark, after[0].Labels[controlplane.KeyGatewayList], "the gateway-list label after a further subscribe with the same ports")
}

func TestConfig_GatewayEgressPortsBeyondHTTPSNamedAfterTheSubscribeMakeTheObserveReadItsGatewayAsStale(t *testing.T) {
	t.Parallel()
	e, _ := settledGateway(t)
	require.False(t, awaitsRelease(t, e), "the observe reads the gateway built with no ports as current")

	e.Config.GatewayEgressPorts = []int{80, 443}
	e.Cluster = robotcluster.New(e.Config)

	assert.True(t, awaitsRelease(t, e), "the observe reads a gateway built with no ports as stale once its operator names 80 and 443")
}

var errRunnersUnnamed = handler.Refuse("runner-organization-unset", "the request names no GitHub organisation for the runners to register in")

// settledThenRunnersUnnamed is a cluster settled with the shared pool whose Config's Runners then refuses every request.
func settledThenRunnersUnnamed(t *testing.T) *robotclustertest.Env {
	t.Helper()
	unnamed := false
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly, withRunners(func(d contract.Desired) (*components.RunnerInputs, error) {
		if unnamed {
			return nil, errRunnersUnnamed
		}
		return sharedPool(d)
	}))
	settleWithRelease(e)
	unnamed = true
	return e
}

func TestConfig_RunnersThatFailsRefusesTheUpgradeBeforeAnyChangeAndTheObserveReadsUnknownNamingWhy(t *testing.T) {
	t.Parallel()
	e := settledThenRunnersUnnamed(t)
	writes := e.Cloud.Writes()

	err := e.Ensure()
	obs := e.Observe()

	assert.ErrorIs(t, err, errRunnersUnnamed, "the upgrade answers the Config's refusal")
	assert.Equal(t, writes, e.Cloud.Writes(), "a refused upgrade changes nothing in Hetzner Cloud")
	assert.Equal(t, contract.Unknown, obs.State, "the observe of a cluster whose runners cannot be named: %s", obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, "names no GitHub organisation for the runners to register in")
}

func TestDelete_ACloudOnlyClusterWhoseRunnersCannotBeNamedIsDeletedAndReadsAbsent(t *testing.T) {
	t.Parallel()
	e := settledThenRunnersUnnamed(t)

	err := e.Delete()

	require.NoError(t, err, "the unsubscribe, which needs no runner to delete the cluster")
	assert.Zero(t, e.Cloud.Count(), "the Cloud resources left after the unsubscribe")
	obs := e.Observe()
	assert.Equal(t, contract.Absent, obs.State, "the observe after the unsubscribe: %s", obs.StatusDetail)
}

const kitToolsSigner = "ghcr.io/mitstack-eu/talos-cluster-kit-tools|https://token.actions.githubusercontent.com|https://github.com/mitstack-eu/talos-cluster-kit/.github/workflows/ci.yml@refs/heads/main"

var signaturePolicyObjects = []string{"ImageValidatingPolicy mitstack-verify-image-signatures", "CiliumClusterwideNetworkPolicy mitstack-kyverno-egress"}

func TestEnsure_AnUpgradeNamingASignerListRollsOutItsSignaturePolicyAndOneEmptyingItTakesThePolicyOut(t *testing.T) {
	t.Parallel()
	e := settledCloudOnly(t)

	for _, tc := range []struct {
		signers string
		carried bool
	}{{kitToolsSigner, true}, {"", false}} {
		e.Params[robotcluster.ParamSigners] = tc.signers
		obs, err := e.Settle()

		require.NoErrorf(t, err, "the upgrade to signers %q: %s", tc.signers, obs.StatusDetail)
		rolledOut := rolledOutObjects(e)
		for _, object := range signaturePolicyObjects {
			assert.Equalf(t, tc.carried, slices.Contains(rolledOut, object), "signers %q: whether the cluster repository holds %s", tc.signers, object)
		}
	}
}

func TestEnsure_RefusesASignerListThePolicyCannotHoldBeforeAnyChangeAndTheObserveReadsUnknownNamingIt(t *testing.T) {
	t.Parallel()
	const ecr = "123456789012.dkr.ecr.eu-central-1.amazonaws.com/shop-api|https://token.actions.githubusercontent.com|https://github.com/acme/shop/.github/workflows/build.yml@refs/heads/main"
	tests := []struct{ name, signers, names string }{
		{"an entry with no subject", "ghcr.io/acme/shop|https://token.actions.githubusercontent.com", "holds 2 fields"},
		{"an entry with a fifth field", ecr + "|app-shop/ecr-pull|extra", "holds 5 fields"},
		{"a pull Secret with no namespace", ecr + "|ecr-pull", `the pull Secret "ecr-pull", which is not namespace/name`},
		{"a repository in a registry the kit holds no hosts for", "docker.io/acme/shop|https://token.actions.githubusercontent.com|main", "a registry the kit holds no hosts for"},
		{"a private registry's entry with no pull Secret", ecr, "names no pull Secret that holds one"},
		{"a pull Secret on a cluster that hosts no platform", ecr + "|app-shop/ecr-pull", "only a cluster that hosts the platform"},
		{"one repository named twice", kitToolsSigner + "," + kitToolsSigner, "is named twice"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := settledCloudOnly(t)
			writes := e.Cloud.Writes()
			e.Params[robotcluster.ParamSigners] = tc.signers

			err := e.Ensure()
			obs := e.Observe()

			var refused *handler.Refused
			require.ErrorAsf(t, err, &refused, "the upgrade to signers %q", tc.signers)
			assert.Equal(t, "invalid-param", refused.Class, "the class of the refusal: %v", err)
			assert.Contains(t, err.Error(), tc.names, "the refusal says why the policy cannot hold the list")
			assert.Equal(t, writes, e.Cloud.Writes(), "a refused upgrade changes nothing in Hetzner Cloud")
			assert.Equal(t, contract.Unknown, obs.State, "the observe of a cluster whose signer list cannot be read: %s", obs.StatusDetail)
			assert.Contains(t, obs.StatusDetail, tc.names, "the observe says why the policy cannot hold the list")
		})
	}
}

const (
	hel1Sub    = "sub_0123456789ab"
	hel1Server = 2100001
)

// onHel1Server is a cluster whose worker runs on hel1Server in hel1, before its first subscribe.
func onHel1Server(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, hel1Sub, append([]robotclustertest.Option{robotclustertest.WithParams(map[string]string{
		robotcluster.ParamRobotServer: fmt.Sprint(hel1Server),
	})}, opts...)...)
	e.Robot.AddServer(robottest.Server{Number: hel1Server, IP: "203.0.113.50", DC: "HEL1-DC2"})
	return e
}

// subscribedOnHel1 is onHel1Server settled through the hooks the platform sends and read present.
func subscribedOnHel1(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := onHel1Server(t, opts...)
	presentThroughHooks(t, e)
	return e
}

// presentThroughHooks settles e through the hooks the platform sends and requires it to read present.
func presentThroughHooks(t *testing.T, e *robotclustertest.Env) contract.Observation {
	t.Helper()
	final := e.SettleHooks(nil)
	require.Equal(t, http.StatusOK, final.Status, "the settle's last answer: %s", final.Detail)
	obs := e.Observe()
	require.Equal(t, contract.Present, obs.State, "detail: %s", obs.StatusDetail)
	return obs
}

// settled settles e, failing the test when a subscribe is refused.
func settled(e *robotclustertest.Env) contract.Observation {
	e.T.Helper()
	obs, err := e.Settle()
	require.NoError(e.T, err, "the subscribe: %s", obs.StatusDetail)
	return obs
}
