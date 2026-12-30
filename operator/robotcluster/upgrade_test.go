package robotcluster_test

// An upgrade carries the release to a running cluster through the hooks, replacing only what the release changes.

import (
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/talossecrets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var toolsImagePattern = regexp.MustCompile(`ghcr\.io/mitstack-eu/talos-cluster-kit-tools:[^@\s"]+@sha256:[0-9a-f]{64}`)

const earlierTools = "ghcr.io/mitstack-eu/talos-cluster-kit-tools:v0.163.0@sha256:8a5bbc64fca4d153d69076d83068d0a379b00e4b96a92766de67350df4528f20"

// builtEarlier turns e into the cluster an earlier release left: its files name that release's tools image, its repository
// holds neither the Talos secrets CronJobs nor their file, its gateways were built from another list, and each node runs
// that release's machine configuration.
func builtEarlier(t *testing.T, e *robotclustertest.Env) *robotclustertest.Env {
	t.Helper()
	for path, content := range e.GitHub.RepoFiles(e.Repo()) {
		switch {
		case strings.Contains(path, talossecrets.Name):
			e.GitHub.RemoveFile(e.Repo(), path)
		case toolsImagePattern.MatchString(content):
			e.GitHub.Plant(e.Repo(), path, toolsImagePattern.ReplaceAllString(content, earlierTools))
		}
	}
	e.GitHub.RemoveFile(e.Repo(), robotclustertest.TalosSecretsFile)
	e.RelabelGateways("an-earlier-list")
	e.Progress()
	earlier, err := noderollout.Release(earlierTools)
	require.NoError(t, err)
	e.Earlier = map[string]string{}
	for _, nodes := range reportedZones(e) {
		for _, node := range nodes {
			e.Earlier[node] = earlier
		}
	}
	return e
}

func gatewayIn(e *robotclustertest.Env, loc string) controlplane.Server {
	e.T.Helper()
	gateways := controlplane.ServersIn(e.ByRole(controlplane.RoleGateway), loc)
	require.Len(e.T, gateways, 1, "gateways in %s", loc)
	return gateways[0]
}

func withoutResources(resources map[int64]string, ids []int64) map[int64]string {
	maps.DeleteFunc(resources, func(id int64, _ string) bool { return slices.Contains(ids, id) })
	return resources
}

func gatewayServerIDs(e *robotclustertest.Env) []int64 {
	return controlplane.IDs(e.ByRole(controlplane.RoleGateway), controlplane.ServerID)
}

// assertOnlyGatewaysReplaced checks an upgrade replaced each of the gateways old and left the rest of cloud as it was.
func assertOnlyGatewaysReplaced(t *testing.T, e *robotclustertest.Env, cloud map[int64]string, old []int64) {
	t.Helper()
	assert.Equal(t, withoutResources(cloud, old), withoutResources(e.Cloud.Resources(), gatewayServerIDs(e)), "every Cloud resource but the gateways after the upgrade")
	for _, loc := range controlplane.Locations {
		assert.NotContains(t, old, gatewayIn(e, loc).ID, "the gateway in %s after the upgrade", loc)
	}
}

type made struct{ servers, robotWrites, installs int }

// madeSoFar counts the Cloud servers created, the Robot writes and the worker installs run or begun on a helper.
func madeSoFar(e *robotclustertest.Env) made {
	return made{len(e.Cloud.ServerSpecs), len(e.Robot.Writes()), e.Installed() + len(e.Helpers())}
}

func assertCreatedOnly(t *testing.T, e *robotclustertest.Env, before made, servers int) {
	t.Helper()
	before.servers += servers
	assert.Equal(t, before, madeSoFar(e), "the servers created, the Robot writes made and the worker installs run or begun")
}
