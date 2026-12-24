package robotcluster_test

// A cluster whose next subscribe would be refused reads that refusal first in its observe, ahead of the drift it also has.

import (
	"context"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var poolOfTwo = map[string]string{"cloudPoolServerTypes": "cpx32", "cloudPoolLocations": "fsn1,nbg1", "cloudPoolMin": "2", "cloudPoolMax": "2"}

func TestObserve_AClusterTheNextSubscribeWouldRefuseReadsTheRefusalAheadOfItsLoadBalancerDrift(t *testing.T) {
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
				for k := range poolOfTwo {
					delete(e.Params, k)
				}
			},
			class: "cloud-pool-drain-missing",
			drift: "still targets the servers",
		},
		"a pool raised from none on a cluster that kept no worker image": {
			change: func(e *robotclustertest.Env) {
				for id := range e.Cloud.Snapshots {
					require.NoError(e.T, e.Cloud.DeleteSnapshot(context.Background(), id))
				}
				for k, v := range poolOfTwo {
					e.Params[k] = v
				}
			},
			class: "worker-image-missing",
			drift: "does not target the subscription's nodes by label",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := standingCluster(t, robotclustertest.WithParams(tc.settledWith))
			tc.change(e)

			obs := e.Observe()

			assert.Equal(t, contract.Unknown, obs.State, "the cluster: %s", obs.StatusDetail)
			assert.Regexp(t, "^the next subscribe refuses with "+tc.class+": ", obs.StatusDetail, "what the observe reads first")
			assert.Contains(t, obs.StatusDetail, tc.drift, "the load balancer drift the observe still names")
			assertRefused(t, e.Ensure(), tc.class)
		})
	}
}
