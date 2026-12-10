package robotcluster_test

// A cluster that hosts the platform names each recovery file its repository lacks as the gap that keeps it from reading
// present, and returns the file as an output once it lands.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestObserve_OfAClusterThatHostsThePlatformNamesTheMissingTalosSecretsFileAsItsGapAndReadsPresentWithItOnceItLands(t *testing.T) {
	t.Parallel()
	e, waiting := waitingOnTheTalosSecretsFile(t)

	e.NoTalosSecrets = false
	landed, err := e.Settle()

	assert.NotEqual(t, contract.Present, waiting.State, "the cluster read present without the file")
	require.NoError(t, err, "the subscribe: %s", landed.StatusDetail)
	assert.Equal(t, contract.Present, landed.State, landed.StatusDetail)
	assert.Equal(t, robotclustertest.TalosSecretsMessage, landed.Outputs["talosSecrets"], "the output the platform reads the sealed bundle from")
}

func TestObserve_OfAClusterThatHostsThePlatformNamesWhyTheReleaseDoesNotReadBackBesideTheMissingTalosSecretsFile(t *testing.T) {
	t.Parallel()
	e, _ := waitingOnTheTalosSecretsFile(t)
	e.Argo.Drift("component-mitstack-talos-secrets")
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, talosSecretsGap, "the observe names the missing file")
	assert.Contains(t, obs.StatusDetail, "Argo CD's Application component-mitstack-talos-secrets reads sync \"OutOfSync\"",
		"the observe names why the CronJobs that commit the file have not run")
}

var talosSecretsGap = "holds no " + robotclustertest.TalosSecretsFile + " yet"

// waitingOnTheTalosSecretsFile subscribes a cluster that hosts the platform whose CronJobs commit no Talos secrets file,
// until its observe names the missing file and leaves the subscribe no step.
func waitingOnTheTalosSecretsFile(t *testing.T) (*robotclustertest.Env, contract.Observation) {
	t.Helper()
	_, recipient := testutil.Recipient(t)
	e := robotclustertest.New(t, rolloutSub, robotclustertest.WithParams(map[string]string{
		robotcluster.ParamRobotServer: fmt.Sprint(productionServer), "serverType": "cx23,cpx22,cpx32",
		robotcluster.ParamHostsPlatform: "true", robotcluster.ParamRecipient: string(recipient),
	}))
	e.Robot.AddServer(robottest.Server{Number: productionServer, IP: "203.0.113.50", DC: "FSN1-DC14"})
	e.NoTalosSecrets = true
	var waiting contract.Observation
	for range 240 {
		_ = e.Ensure()
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
		if waiting = e.Observe(); strings.Contains(waiting.StatusDetail, talosSecretsGap) && !waiting.Redrive {
			break
		}
	}
	require.Contains(t, waiting.StatusDetail, talosSecretsGap, "the observe never named the missing file")
	require.False(t, waiting.Redrive, "the observe still names a step the subscribe has left: %s", waiting.StatusDetail)
	return e, waiting
}
