package robotcluster_test

// A cluster whose next subscribe would be refused reads that refusal first in its observe, ahead of the drift it also has.

import (
	"context"
	"maps"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var poolOfTwo = map[string]string{"cloudPoolServerTypes": "cpx32", "cloudPoolLocations": "fsn1,nbg1", "cloudPoolMin": "2", "cloudPoolMax": "2"}

func TestObserve_AClusterTheNextSubscribeWouldRefuseReadsTheRefusalAheadOfItsDrift(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		settledWith map[string]string
		change      func(*robotclustertest.Env)
		class       string
		drift       string
	}{
		"a pool of two whose inputs are all left out": {
			settledWith: poolOfTwo,
			change: func(e *robotclustertest.Env) {
				maps.DeleteFunc(e.Params, func(name, _ string) bool { return poolOfTwo[name] != "" })
			},
			class: "cloud-pool-drain-missing",
			drift: "still targets the servers",
		},
		"a pool raised from none on a cluster that kept no worker image": {
			change: func(e *robotclustertest.Env) {
				for id := range e.Cloud.Snapshots {
					require.NoError(e.T, e.Cloud.DeleteSnapshot(context.Background(), id))
				}
				maps.Copy(e.Params, poolOfTwo)
			},
			class: "worker-image-missing",
			drift: "does not target the subscription's nodes by label",
		},
		"a repository renamed between its create and its mark": {
			change: func(e *robotclustertest.Env) { e.GitHub.RenameUnfinished(e.Repo(), e.Sub) },
			class:  "repository-renamed", drift: "was created for this subscription and goes by another name now"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := standingCluster(t, robotclustertest.WithParams(tc.settledWith))
			tc.change(e)

			obs := e.Observe()

			assert.Equal(t, contract.Unknown, obs.State, "the cluster: %s", obs.StatusDetail)
			assert.Regexp(t, "^the next subscribe refuses with "+tc.class+": ", obs.StatusDetail, "what the observe reads first")
			assert.Contains(t, obs.StatusDetail, tc.drift, "the drift the observe still names")
			assertRefused(t, e.Ensure(), tc.class)
		})
	}
}
