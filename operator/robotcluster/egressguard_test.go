package robotcluster_test

// A cluster that hosts the platform runs the egress guard, whose signer takes one place in the signer list.

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func signerEntries(n int) string {
	var entries []string
	for i := range n {
		entries = append(entries, fmt.Sprintf("ghcr.io/acme/block-%d|https://token.actions.githubusercontent.com|https://github.com/acme/block-%d/.github/workflows/release.yml@refs/heads/main", i, i))
	}
	return strings.Join(entries, ",")
}

func TestPlanReplacements_CountsTheEgressGuardsSignerInTheListOfAClusterThatHostsThePlatform(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	hosting := func(signers int) map[string]string {
		return map[string]string{robotcluster.ParamSigners: signerEntries(signers), robotcluster.ParamHostsPlatform: "true", robotcluster.ParamRecipient: string(recipient)}
	}

	_, full := sizedCluster(3).PlanReplacements(context.Background(), sizeRequest(hosting(components.SignerLimit)))
	_, room := sizedCluster(3).PlanReplacements(context.Background(), sizeRequest(hosting(components.SignerLimit-1)))
	_, plain := sizedCluster(3).PlanReplacements(context.Background(), sizeRequest(map[string]string{robotcluster.ParamSigners: signerEntries(components.SignerLimit)}))

	assert.ErrorContains(t, full, fmt.Sprintf("it names %d signers", components.SignerLimit+1), "a full list beside the guard's signer")
	assert.NoError(t, room, "a list one short of full beside the guard's signer")
	assert.NoError(t, plain, "a full list on a cluster that runs no guard")
}
