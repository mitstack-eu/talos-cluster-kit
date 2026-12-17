package robotcluster_test

// An Update gives each control-plane node's API server the cluster's authority to verify kubelets only once the node
// report reads every kubelet verified, and the cluster's health names each kubelet that reads unverified.

import (
	"slices"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	selfSigned     = "curl: (60) SSL certificate problem: self-signed certificate"
	otherAuthority = "curl: (60) SSL certificate problem: unable to get local issuer certificate"
)

// kubelets is what the cluster's reports read of each node's kubelet and API server, and each zone's run with the
// VERIFY_KUBELETS its rollout Job ran with.
type kubelets struct {
	ran       []string
	verifying map[string]bool
}

// readKubelets has each report read which nodes run the control plane and whose API server verifies kubelets, a kubelet
// self-signed while its node runs an earlier release's configuration and verified once it runs the release's, but
// stuck's, which another authority signed, and has a control-plane node's API server verify kubelets once its zone's Job
// runs with VERIFY_KUBELETS true.
func readKubelets(t *testing.T, e *robotclustertest.Env, stuck string) *kubelets {
	t.Helper()
	k := &kubelets{verifying: map[string]bool{}}
	var control []string
	for _, s := range e.ByRole(controlplane.RoleNode) {
		control = append(control, s.Name)
	}
	unverified := func(message string) map[string]any {
		return map[string]any{"verified": false, "error": map[string]any{"exitStatus": 60, "message": message}}
	}
	e.EditReport = func(body map[string]any) {
		for _, node := range body["nodes"].([]map[string]any) {
			name := node["name"].(string)
			node["controlPlane"], node["verifiesKubelets"] = slices.Contains(control, name), k.verifying[name]
			_, earlier := e.Earlier[name]
			switch {
			case name == stuck:
				node["kubeletServing"] = unverified(otherAuthority)
			case earlier:
				node["kubeletServing"] = unverified(selfSigned)
			default:
				node["kubeletServing"] = map[string]any{"verified": true}
			}
		}
	}
	e.OnZoneRan = func(zone string) {
		jobs := testutil.Kind(testutil.Documents(t, []byte(e.GitHub.RepoFiles(e.Repo())[noderollout.Path(e.Release(), zone)])), "Job")
		require.Len(t, jobs, 1, "the rollout of %s", zone)
		verify := testutil.ContainerEnv(t, testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0"))["VERIFY_KUBELETS"]
		k.ran = append(k.ran, zone+" "+verify)
		if verify == "true" {
			for _, s := range controlplane.ServersIn(e.ByRole(controlplane.RoleNode), zone) {
				k.verifying[s.Name] = true
			}
		}
	}
	return k
}

// firstPass is each zone's run, in rollout order, with a Job that keeps the API server from verifying kubelets.
func firstPass() []string {
	var ran []string
	for _, zone := range controlplane.Locations {
		ran = append(ran, zone+" false")
	}
	return ran
}

func TestUpdate_GivesAClusterWhoseKubeletsAreSelfSignedTheReleaseThenEachAPIServerTheKubeletAuthorityInASecondPassOnceEveryKubeletReadsVerified(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	k := readKubelets(t, e, "")
	behind(e)
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs, err := e.Settle()

	require.NoError(t, err)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	require.Greater(t, len(k.ran), len(controlplane.Locations), "the zones run: %q", k.ran)
	assert.Equal(t, firstPass(), k.ran[:len(controlplane.Locations)], "each zone takes the release before every kubelet reads verified")
	var second []string
	for _, zone := range controlplane.Locations {
		if len(controlplane.ServersIn(e.ByRole(controlplane.RoleNode), zone)) > 0 {
			second = append(second, zone+" true")
		}
	}
	assert.ElementsMatch(t, second, k.ran[len(controlplane.Locations):], "each zone holding a control-plane node runs again once every kubelet reads verified")
	for _, s := range e.ByRole(controlplane.RoleNode) {
		assert.True(t, k.verifying[s.Name], "%s's API server verifies kubelets", s.Name)
	}
	assert.Empty(t, rollouts(e), "main holds no rollout once every API server verifies kubelets")
	assert.Nil(t, obs.Unhealthy, "the health of a cluster whose every kubelet reads verified")
}

func TestUpdate_GivesNoAPIServerTheKubeletAuthorityWhileANodeStaysUnverifiedAndNamesThatNodeAndWhyInTheClustersHealth(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	stuck := e.Plane().Name("worker")
	k := readKubelets(t, e, stuck)
	behind(e)
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs, err := e.Settle()

	require.NoError(t, err)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, firstPass(), k.ran, "each zone takes the release once, without the kubelet authority")
	assert.Empty(t, k.verifying, "an API server verifying kubelets while one reads unverified")
	require.NotNil(t, obs.Unhealthy, "the cluster's health")
	assert.Equal(t, controlplane.CauseKubeletUnverified, obs.Unhealthy.Cause)
	assert.Contains(t, obs.Unhealthy.Detail, stuck, "the health names the node")
	assert.Contains(t, obs.Unhealthy.Detail, otherAuthority, "the health says why its kubelet reads unverified")
}
