package robotcluster_test

// Each change the operator makes to a cluster repository after seeding it is reported to the platform, which tells the cluster to read it.

import (
	"net/http"
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
	"github.com/stretchr/testify/assert"
)

func TestHooks_ReportEachCommitTheyLandOnTheClusterRepositoryToThePlatformOnce(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, trackMembers, withAutoscaledPool)
	reports := e.ReportCommits(http.StatusAccepted)
	presentThroughHooks(t, e)
	for path, content := range e.GitHub.RepoFiles(e.Repo()) {
		if earlier := toolsImagePattern.ReplaceAllString(content, carriedTools); earlier != content {
			e.GitHub.Plant(e.Repo(), path, earlier)
		}
	}
	behindNodes(e)
	builtBy(e, renderedElsewhere)
	e.Replace = []string{robotcluster.Located(robotcluster.ResourceNode, "fsn1")}

	e.SettledUpgrade()

	for step, isPath := range map[string]func(string) bool{
		"a node's removal": etcd.IsRemovalPath, "a machine configuration rollout": noderollout.IsPath,
		"a worker image": workerimage.IsPath, "an image server": workerimage.IsDedicatedPath,
	} {
		assert.GreaterOrEqual(t, len(commitsOf(e, isPath)), 2, "the commits that write and take out the Job of %s", step)
	}
	assert.Equal(t, e.LandedReports(), reports())
}

func TestUpgrade_KeepsTheCommitAndSettlesWhenThePlatformRefusesItsReport(t *testing.T) {
	t.Parallel()
	e, _ := builtOnCarriedTools(t)
	reports, from := e.ReportCommits(http.StatusNotFound), commitCount(e)

	e.SettledUpgrade()

	assert.Len(t, commitsSince(e, from), 1, "the commits the upgrade landed")
	assert.Len(t, reports(), 1, "the reports it sent")
}
