package robotcluster_test

// Each step that reads the cluster takes a fact newer than the last node report over it, and the report over an older fact.

import (
	"context"
	"encoding/json"
	"maps"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// applicationOf is the Application name as the newest node report gives it, with changes.
func applicationOf(t *testing.T, e *robotclustertest.Env, name string, changes map[string]any) map[string]any {
	t.Helper()
	reports, err := e.Config.NodeReports(context.Background(), e.Desired(), e.Sub)
	require.NoError(t, err)
	var body struct {
		ArgoCD struct {
			Applications []map[string]any `json:"applications"`
		} `json:"argocd"`
	}
	require.NoError(t, json.Unmarshal(reports[len(reports)-1].Body, &body))
	for _, app := range body.ArgoCD.Applications {
		if app["name"] == name {
			maps.Copy(app, changes)
			return app
		}
	}
	require.Fail(t, "the newest node report lists no Application "+name)
	return nil
}

// stateApplication has the cluster state app and the index that names it, read a minute from now.
func stateApplication(e *robotclustertest.Env, app map[string]any) {
	e.T.Helper()
	e.Now = e.Now.Add(time.Minute)
	e.State(contract.FactAppliedObjects, contract.FactIndex{Names: []string{app["name"].(string)}})
	e.State(contract.AppliedObjectsFact(app["name"].(string)), app)
}

// The cases run in order on one cluster, each leaving it present.
func TestObserve_TakesTheNodesAndTheApplicationsOfTheFactsNewerThanTheLastReport(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	notReady := e.Plane().LocatedName(controlplane.RoleNode, controlplane.Locations[1])

	t.Run("ANodeThatWentAwaySinceTheLastReport", func(t *testing.T) {
		nodes := e.Report()["nodes"].([]map[string]any)
		for _, node := range nodes {
			node["ready"] = node["name"] != notReady
		}
		e.Now = e.Now.Add(time.Minute)
		e.State(contract.FactNodes, nodes)

		obs := e.Observe()

		assert.NotEqual(t, contract.Present, obs.State)
		assert.Contains(t, obs.StatusDetail, `"`+notReady+`" not Ready`)
		reportAMinuteOn(e)
		e.ObservePresent("once a newer report reads the node Ready")
	})

	t.Run("AnApplicationThatFailedSinceTheLastReport", func(t *testing.T) {
		stateApplication(e, applicationOf(t, e, "component-istiod", map[string]any{"health": "Degraded"}))

		obs := e.Observe()

		assert.NotEqual(t, contract.Present, obs.State)
		assert.Contains(t, obs.StatusDetail, "component-istiod")
		stateApplication(e, applicationOf(t, e, "component-istiod", nil))
		e.ObservePresent("once a newer fact reads the Application healthy")
	})

	t.Run("AnApplicationThatIsGoneSinceTheLastReport", func(t *testing.T) {
		e.Now = e.Now.Add(time.Minute)
		e.State(contract.FactAppliedObjects, contract.FactIndex{Names: []string{}, Complete: true})

		obs := e.Observe()

		assert.NotEqual(t, contract.Present, obs.State, "an index that read every Application and names none")
		reportAMinuteOn(e)
		e.ObservePresent("once a newer report lists the Applications")
	})
}

func TestValidate_MovesTheDefaultRouteOffAGatewayThatAFactReadsNotServingSinceTheLastReport(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	require.Equal(t, controlplane.GatewayAddress, e.Network().Routes[0].Gateway, "the route before")
	e.Now = e.Now.Add(5 * time.Minute)
	e.Failing = []string{controlplane.GatewayAddress}
	e.State(contract.FactGateways, e.Report()["gateways"])

	validate := e.Post("validate")
	subscribe := e.Post("subscribe")

	assert.True(t, validate.Redrive, "the validate asked for no subscribe: %s", validate.Detail)
	require.NoError(t, subscribe.Err())
	assert.Equal(t, controlplane.GatewayAddresses["nbg1"], e.Network().Routes[0].Gateway, "the route after the subscribe")
}

func TestUpdate_CommitsTheNodeAgentsOnceAFactReadsIstiodHealthySinceTheReportThatListsItsImage(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	pinned, earlier, images := runningEarlierIstio(t, e, -1)
	e.EnsureOrWait("the subscribe that commits istiod")
	e.Images = istioListing(images, pinned, oneOn("pilot", pinned, earlier))
	e.AppHealth = map[string]string{"component-istiod": "Progressing"}
	passAMinute(e)
	waitsCommittingNothing(t, e, earlier, "while istiod reads Progressing")

	stateApplication(e, applicationOf(t, e, "component-istiod", map[string]any{"health": "Healthy"}))
	e.EnsureOrWait("the subscribe once a fact reads istiod healthy")

	for _, name := range components.IstioRunners[1:] {
		assert.True(t, runsOn(e, rollout.ComponentFile(name), pinned), "main holds %s on the release's Istio", name)
	}
}
