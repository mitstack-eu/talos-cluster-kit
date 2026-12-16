package robotcluster

import (
	"context"
	"net/http"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

// PendingLabels, PendingStep and LeftPending are how the network's labels record a helper's step and read it back.
var (
	PendingLabels = pendingLabels
	PendingStep   = pendingStep
	LeftPending   = leftPending
)

// SwapNodeReportsHTTP has PlatformReports call through client until the test ends.
func SwapNodeReportsHTTP(t testing.TB, client *http.Client) {
	old := nodeReportsHTTP
	nodeReportsHTTP = client
	t.Cleanup(func() { nodeReportsHTTP = old })
}

// ReadsEnrolment is whether the plane k converges for d reads the cluster's enrolment.
func ReadsEnrolment(k *Cluster, d contract.Desired) bool {
	return k.withReports(context.Background(), controlplane.Plane{}, d, &GatewayReports{}).ReadEnrolment != nil
}

// ReleaseRenders is how many releases k has rendered, and RenderingKeys how many times it has hashed one to find its
// rendering.
func ReleaseRenders(k *Cluster) int64 { return k.renders.releases.Load() }

func RenderingKeys(k *Cluster) int64 { return k.renders.keys.Load() }

// ReleaseOf is the release releaseOf holds for p, st, hosting and repo in ctx's request.
func ReleaseOf(ctx context.Context, k *Cluster, p controlplane.Plane, st controlplane.State, hosting bool, repo clusterrepo.Repo) (rollout.Release, error) {
	held, err := k.releaseOf(ctx, p, st, hosting, repo)
	if err != nil {
		return rollout.Release{}, err
	}
	return held.release, nil
}

// ReadFileAt is path's content at ref in the repository a reads, as every reader of a cluster file reads it.
func ReadFileAt(ctx context.Context, a *clusterrepo.Access, path, ref string) (string, bool, error) {
	return (&githubAccess{Access: a}).readFileAt(ctx, path, ref)
}
