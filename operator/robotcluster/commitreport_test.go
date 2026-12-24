package robotcluster_test

// Each commit the operator lands on a cluster repository is reported to the platform, which tells the cluster to read it.

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type commitReport struct{ Repository, Commit string }

// reportingTo has e's hooks carry the callback of a platform that answers each commit report with status, and returns
// the reports it was sent.
func reportingTo(t *testing.T, e *robotclustertest.Env, status int) func() []commitReport {
	t.Helper()
	var mu sync.Mutex
	var reports []commitReport
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method+" "+r.URL.Path != "POST /v1/gitops-commits" || r.Header.Get("Authorization") != "Bearer callback-token" {
			return
		}
		var sent commitReport
		_ = json.NewDecoder(r.Body).Decode(&sent)
		mu.Lock()
		defer mu.Unlock()
		reports = append(reports, sent)
		w.WriteHeader(status)
	}))
	t.Cleanup(platform.Close)
	e.EventsCallback = map[string]string{"url": platform.URL + "/v1/webhooks/operator-events", "token": "callback-token"}
	return func() []commitReport {
		mu.Lock()
		defer mu.Unlock()
		return reports
	}
}

// landedReports is a report of each commit that moved the cluster repository's main, oldest first.
func landedReports(e *robotclustertest.Env) (landed []commitReport) {
	for _, c := range e.GitHub.Commits(e.Repo()) {
		if c.SHA != "" {
			landed = append(landed, commitReport{Repository: e.Repo(), Commit: c.SHA})
		}
	}
	return landed
}

func TestHooks_ReportEachCommitTheyLandOnTheClusterRepositoryToThePlatformOnce(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, trackMembers, withAutoscaledPool)
	reports := reportingTo(t, e, http.StatusAccepted)
	presentThroughHooks(t, e)
	for path, content := range e.GitHub.RepoFiles(e.Repo()) {
		if earlier := toolsImagePattern.ReplaceAllString(content, carriedTools); earlier != content {
			e.GitHub.Plant(e.Repo(), path, earlier)
		}
	}
	behindNodes(e)
	builtBy(e, renderedElsewhere)
	e.Replace = []string{robotcluster.Located(robotcluster.ResourceNode, "fsn1")}

	_, settled := e.Driven("upgrade")

	require.False(t, settled.Pending || settled.Err() != nil, "the upgrade did not settle: %s", settled.Detail)
	for step, isPath := range map[string]func(string) bool{
		"a node's removal": etcd.IsRemovalPath, "a machine configuration rollout": noderollout.IsPath,
		"a worker image": workerimage.IsPath, "an image server": workerimage.IsDedicatedPath,
	} {
		assert.GreaterOrEqual(t, len(commitsOf(e, isPath)), 2, "the commits that write and take out the Job of %s", step)
	}
	assert.Equal(t, landedReports(e), reports())
}

func TestUpgrade_KeepsTheCommitAndSettlesWhenThePlatformRefusesItsReport(t *testing.T) {
	t.Parallel()
	e, _ := builtOnCarriedTools(t)
	reports, from := reportingTo(t, e, http.StatusNotFound), commitCount(e)

	_, settled := e.Driven("upgrade")

	require.False(t, settled.Pending || settled.Err() != nil, "the upgrade did not settle: %s", settled.Detail)
	assert.Len(t, commitsSince(e, from), 1, "the commits the upgrade landed")
	assert.Len(t, reports(), 1, "the reports it sent")
}
