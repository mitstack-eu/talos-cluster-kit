// scratch-rollout writes a scratch cluster's rollout Job from a report and a guard built with the kit's own types.
package main

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

func TestRun_WritesTheRolloutJobOfTheToolsImageForTheZone(t *testing.T) {
	var out bytes.Buffer

	err := run([]string{"-etcd-member", "loop-cp-1", "-zone", "nbg1"}, &out)

	require.NoError(t, err)
	release, err := noderollout.Release(tools.Image)
	require.NoError(t, err)
	job := testutil.Named(t, testutil.Documents(t, out.Bytes()), "Job", noderollout.JobName(release, "nbg1"))
	container := testutil.Field(t, job, "spec", "template", "spec", "containers", "0")
	assert.Equal(t, tools.Image, testutil.Field(t, container, "image"))
	assert.Equal(t, "nbg1", testutil.ContainerEnv(t, container)["ZONE"])
}

func TestRun_RecordsTheEtcdMemberAndArgoCDServingAsTheZoneStarts(t *testing.T) {
	var out bytes.Buffer

	err := run([]string{"-etcd-member", "loop-cp-1"}, &out)

	require.NoError(t, err)
	baseline, err := noderollout.RecordedBaseline(out.Bytes())
	require.NoError(t, err)
	assert.Equal(t, []string{"loop-cp-1"}, baseline.Etcd, "the etcd members the Job recorded serving")
	assert.Equal(t, []string{"component-argocd"}, baseline.Healthy, "the Applications the Job recorded Healthy")
	assert.Empty(t, baseline.Unsealed, "the OpenBao members the Job recorded unsealed on a cluster without OpenBao")
}

func TestScratchReport_ReadsBackThroughTheKitsReportAsOneServingMemberAndAHealthyArgoCD(t *testing.T) {
	at := time.Date(2026, 11, 30, 12, 41, 34, 0, time.UTC)

	read, err := scratchReport("loop-cp-1", at)

	require.NoError(t, err)
	members, err := read.EtcdMembers()
	require.NoError(t, err)
	assert.Equal(t, []report.Member{{Name: "loop-cp-1", Reading: &redundant.Reading{At: at, Serving: true}}}, members)
	apps, err := read.Applications()
	require.NoError(t, err)
	assert.Equal(t, []report.Application{{Name: "component-argocd", Health: "Healthy", Sync: "Synced"}}, apps)
}

func TestScratchGuard_AllowsTheOnlyMemberOfAPlaneWithoutRedundancy(t *testing.T) {
	only := redundant.Set{
		Name: "etcd members", Members: []redundant.Member{{Name: "loop-cp-1"}}, Minimum: redundant.NoRedundancy,
	}

	err := scratchGuard.Allow(only, "loop-cp-1", time.Time{})

	assert.NoError(t, err)
}

func TestScratchGuard_HoldsAMemberOfASetThatKeepsRedundancy(t *testing.T) {
	set := redundant.Set{
		Name:    "etcd members",
		Members: []redundant.Member{{Name: "loop-cp-1"}, {Name: "loop-cp-2"}},
		Minimum: redundant.AllButOne,
	}

	err := scratchGuard.Allow(set, "loop-cp-1", time.Time{})

	assert.True(t, redundant.Held(err), "scratchGuard.Allow on a set kept at all but one = %v; want a held refusal", err)
}

func TestRun_RefusesWithoutTheEtcdMemberAndWritesNothing(t *testing.T) {
	var out bytes.Buffer

	err := run(nil, &out)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "-etcd-member")
	assert.Zero(t, out.Len(), "run wrote %q before refusing", out.String())
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestRun_ReportsAJobItCouldNotWrite(t *testing.T) {
	err := run([]string{"-etcd-member", "loop-cp-1"}, failingWriter{})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "disk full")
}
