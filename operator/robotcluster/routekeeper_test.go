package robotcluster_test

// A request that sets routeKeeper runs the route keeper without the autoscaler, on the connection's token sealed to the
// certificate its own cluster reports, and one that clears it takes both out again.

import (
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

const saysRouteKeeper = "carries a route keeper"

var routeKeeperFile = rollout.ComponentFile(components.RouteKeeperName)

func routeKeeping(e *robotclustertest.Env) { e.Params[robotcluster.ParamRouteKeeper] = "true" }

// addProjectServer puts a server that is not the cluster's in its Hetzner project.
func addProjectServer(e *robotclustertest.Env, name string) {
	id := e.Cloud.NextID()
	e.Cloud.Servers[id] = &controlplane.Server{ID: id, Name: name, Location: "fsn1", Status: controlplane.ServerRunning}
}

func TestRouteKeeper_RunsWhereTheRequestSetsItWithTheTokenSealedToTheClustersOwnCertificate(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]robotclustertest.Option{"a cluster that hosts the platform": {hostsPlatform(t)}, "a cluster that does not": nil} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := subscribedOnHel1(t, append(opts, routeKeeping)...)

			assertHoldsTheConnectionsToken(t, e)
			assert.True(t, holds(e, routeKeeperFile), "the cluster repository carries the keeper")
			assert.False(t, holds(e, autoscalerFile), "the cluster repository carries no autoscaler")
			for path, content := range e.GitHub.RepoFiles(e.Repo()) {
				assert.NotContains(t, content, e.HetznerToken, "%s carries the token in the clear", path)
				assert.NotContains(t, content, base64.StdEncoding.EncodeToString([]byte(e.HetznerToken)), "%s carries the token as a Secret's data", path)
			}
			said := e.Observe().StatusDetail
			assert.Contains(t, said, saysRouteKeeper, "the status")
			assert.NotContains(t, said, "other server", "the status of a cluster alone in its project")
		})
	}
}

func TestRouteKeeper_RunsOnNoClusterWhoseRequestLeavesItOutOrClearsIt(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"", "false"} {
		t.Run("routeKeeper "+value, func(t *testing.T) {
			t.Parallel()
			e := subscribedOnHel1(t, hostsPlatform(t), robotclustertest.WithParams(map[string]string{robotcluster.ParamRouteKeeper: value}))

			assert.False(t, holds(e, routeKeeperFile), "the cluster repository carries a keeper")
			assert.False(t, holds(e, tokenFile), "the cluster repository holds a token")
			assert.NotContains(t, e.Observe().StatusDetail, saysRouteKeeper, "the status")
		})
	}
}

func TestPlanReplacements_RefusesARouteKeeperItCannotReadOrThatHasNoSecondGateway(t *testing.T) {
	k := sizedCluster(0)
	for _, tc := range []struct{ name, value, size, says string }{
		{"a value that is neither true nor false", "yes", "3", `routeKeeper is "yes"`},
		{"one location", "true", "1", "a second gateway"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := k.PlanReplacements(t.Context(), sizeRequest(map[string]string{robotcluster.ParamRouteKeeper: tc.value, "controlPlaneSize": tc.size}))

			assert.Contains(t, refusedAs(t, err, "invalid-param").Detail, tc.says)
		})
	}
}

// beforeTheKeeper is a hosting cluster as an earlier release left it: gateways on an earlier list, and reports that
// carry no certificate.
func beforeTheKeeper(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := hostingOnHel1(t)
	e.RelabelGateways("an-earlier-list")
	e.NoSealingCert = true
	for range robotclustertest.ReportsKept {
		sendAMinuteOn(e, e.Report())
	}
	return e
}

func TestUpgrade_ThatBringsTheReleaseAndTheRouteKeeperTogetherEndsOnlyOnceItsTokenIsSealedAndClaimsNoKeeperBefore(t *testing.T) {
	t.Parallel()
	e := beforeTheKeeper(t)
	e.ObservePresent("before its Update")
	old := controlplane.IDs(e.ByRole(controlplane.RoleGateway), controlplane.ServerID)
	routeKeeping(e)
	keptWaiting := 0

	e.SettledWatching("upgrade", func() {
		if !holds(e, routeKeeperFile) || holds(e, tokenFile) {
			return
		}
		obs := e.Observe()
		require.NotEqual(t, contract.Present, obs.State, "the cluster whose keeper has no token: %s", obs.StatusDetail)
		require.NotContains(t, obs.StatusDetail, saysRouteKeeper, "the status while the keeper has no token")
		keptWaiting++
		// The cluster then reads the certificate of the controller its reports ask.
		e.NoSealingCert = keptWaiting < 5
		if keptWaiting == 4 {
			assert.Contains(t, obs.StatusDetail, "Sealed Secrets certificate", "what the Update waits for")
		}
	})

	assert.GreaterOrEqual(t, keptWaiting, 5, "the answers read while the keeper had no token")
	assertHoldsTheConnectionsToken(t, e)
	for _, id := range controlplane.IDs(e.ByRole(controlplane.RoleGateway), controlplane.ServerID) {
		assert.NotContains(t, old, id, "a gateway of the earlier release")
	}
	assert.Contains(t, e.ObservePresent("after its Update").StatusDetail, saysRouteKeeper, "the status after the Update")
}

func TestUpgrade_AsksTheRunningRouteKeepersOffEachGatewayTheRouteGoesViaInOneCommitAndGivesItBackInAnother(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t, hostsPlatform(t), routeKeeping, robotclustertest.RunRouteKeepers)
	e.RelabelGateways("an-earlier-list")
	e.SettledUpgrade()
	assert.Equal(t, []string{"cluster/route-keeper-leaves-10-0-0-2.yaml", "cluster/route-keeper-leaves-10-0-0-248.yaml"}, e.RouteLeft, "what the keepers moved the route by")
	assert.Equal(t, e.RouteLeft, e.GitHub.Titled(e.Repo(), "Keep the route keepers off a gateway to be replaced").Written, "the files the plane wrote")
	assert.Equal(t, e.RouteLeft, e.GitHub.Titled(e.Repo(), "Let the route keepers use a gateway's address again").TakenOut, "the files the plane took out")
}

func TestRouteKeeper_SwitchingItOnLaterReplacesNoServer(t *testing.T) {
	t.Parallel()
	e := hostingOnHel1(t)
	specs := len(e.Cloud.ServerSpecs)
	routeKeeping(e)

	e.SettledUpgrade()

	assert.True(t, holds(e, routeKeeperFile) && holds(e, tokenFile), "the cluster repository carries the keeper and its token")
	assert.Len(t, e.Cloud.ServerSpecs, specs, "the servers created")
}

func TestRouteKeeper_ARotatedTokenReadsAsTheHetznerKeyChangedAndReachesTheSecretOnTheNextSubscribe(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t, hostsPlatform(t), routeKeeping)
	e.HetznerToken = "hetzner-token-rotated-for-tests"

	obs := e.Observe()
	e.EnsureOrWait("a subscribe with the rotated token")

	assert.NotEqual(t, contract.Present, obs.State, "the cluster whose keeper reads the replaced token")
	assert.True(t, obs.Redrive, "the reading asks for the subscribe that seals the token")
	assert.Contains(t, obs.StatusDetail, "the Hetzner key changed", "why the cluster is not present")
	assert.Contains(t, obs.StatusDetail, tokenFile, "the file the next subscribe writes")
	assert.NotContains(t, obs.StatusDetail, "restarts the autoscaler", "a cluster without the autoscaler has none to restart")
	token, _ := sealedToken(e)
	assert.Equal(t, "hetzner-token-rotated-for-tests", token)
}

func TestRouteKeeper_InAProjectOtherServersShareIsAcceptedAndTheStatusSaysHowManyItsTokenReaches(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t, hostsPlatform(t), routeKeeping)
	addProjectServer(e, "ci-box")

	require.NoError(t, e.Ensure(), "a subscribe beside another's server")
	one := e.ObservePresent("beside another's server")
	addProjectServer(e, "shop-box")
	two := e.Observe()

	assert.True(t, holds(e, routeKeeperFile) && holds(e, tokenFile), "the cluster repository carries the keeper and its token")
	assert.Contains(t, one.StatusDetail[:min(300, len(one.StatusDetail))], "its route keeper's token also reaches 1 other server in its Hetzner project",
		"the start of the status, which is all the platform keeps")
	assert.Contains(t, two.StatusDetail, "reaches 2 other servers in its Hetzner project")
}

func TestRouteKeeper_ClearingItTakesTheKeeperAndItsTokenOutOfTheCluster(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t, hostsPlatform(t), routeKeeping)
	require.True(t, holds(e, routeKeeperFile) && holds(e, tokenFile), "the cluster repository carries the keeper and its token")
	e.Params[robotcluster.ParamRouteKeeper] = "false"

	e.SettledUpgrade()

	assert.False(t, holds(e, routeKeeperFile), "the cluster repository still carries the keeper")
	assert.False(t, holds(e, tokenFile), "the cluster repository still holds the token")
	assert.NotContains(t, e.ObservePresent("without a keeper").StatusDetail, saysRouteKeeper, "the status")
}
