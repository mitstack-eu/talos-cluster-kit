package robotcluster_test

// The operator reports each release and Job change it commits to a cluster repository, and a refused report keeps the commit.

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
	reports, from, landed := e.ReportCommits(http.StatusNotFound), commitCount(e), len(e.LandedReports())

	e.SettledUpgrade()

	assert.Len(t, commitsSince(e, from), 1, "the commits of the release the upgrade landed")
	assert.Equal(t, e.LandedReports()[landed:], reports(), "the reports it sent, one for each commit it landed")
}
