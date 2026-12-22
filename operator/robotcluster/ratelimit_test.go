package robotcluster_test

// Once Hetzner refuses a Cloud call for its rate limit, the cluster sends no other call with that token until block-kit's hold ends, at its own pause or at Hetzner's reset when that comes sooner.

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/reqcache"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCluster_HoldsCloudCallsAfterARateLimitRefusal(t *testing.T) {
	e := onDedicatedServer(t)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	// The reset comes sooner than block-kit's one-minute first pause, so the hold ends at the reset.
	reset := time.Now().Add(30 * time.Second).Truncate(time.Second)
	e.Cloud.FailNext = &cloudtest.Refused{Status: http.StatusTooManyRequests, Code: "rate_limit_exceeded",
		Message: "limit of 3600 requests per hour reached", Reset: reset}
	cfg := e.Config
	cfg.CloudAPI = robotcluster.CloudAPIAt(e.Cloud.Serve(t), cfg.Block)
	k := robotcluster.New(cfg)
	d := e.Desired()
	// block-kit keeps a refused token's hold for the whole process until the hold ends, so each run refuses a token of its own.
	d.Secrets["hetzner"]["api_token"] = fmt.Sprintf("hetzner-token-refused-at-%d", time.Now().UnixNano())
	before := e.Cloud.Reads()

	_, err = k.PlanReplacements(reqcache.With(t.Context()), d)
	assertHeldUntil(t, "the validate's replacement plan", err, reset)
	_, _, err = k.EnsureResourcesOwning(reqcache.With(t.Context()), d)
	assertHeldUntil(t, "the subscribe", err, reset)
	assert.Equal(t, cloudtest.Reads{"ListServers": 1}, e.Cloud.Reads().Since(before), "the Cloud calls the validate and the subscribe sent")
}

// assertHeldUntil checks that err asks the platform to call again at reset, which block-kit's handler answers unknown on a
// validate and waiting on a subscribe, and that it names reset in UTC.
func assertHeldUntil(t *testing.T, call string, err error, reset time.Time) {
	t.Helper()
	var w *handler.Waiting
	require.ErrorAs(t, err, &w, "%s returned %v", call, err)
	assert.True(t, w.LookAgainAt.Equal(reset), "%s looks again at %s, not at the reset %s", call, w.LookAgainAt, reset)
	assert.Contains(t, w.Detail, reset.UTC().Format(time.RFC3339), call)
}

func TestSubscribe_ARateLimitedRobotReadAnswersProgressAndWritesNothingToRobot(t *testing.T) {
	t.Parallel()
	for name, before := range map[string]func(e *robotclustertest.Env){
		"before the worker's install": func(*robotclustertest.Env) {},
		"after the worker is written and has lost its name": func(e *robotclustertest.Env) {
			presentThroughHooks(e.T, e)
			e.Robot.EditServer(hel1Server, func(_ *robottest.Server, st *robottest.State) { st.Name = "" })
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := onHel1Server(t)
			before(e)
			writes := len(e.Robot.Writes())
			e.Robot.SetRateLimited(true)

			sub, val := e.Post("subscribe"), e.Post("validate")

			assert.Equal(t, http.StatusOK, sub.Status, "the subscribe: %s", sub.Detail)
			assert.True(t, sub.Pending, "the subscribe answered settled: %s", sub.Detail)
			assert.Contains(t, sub.Detail, "request limit", "the subscribe's detail")
			assert.Equal(t, http.StatusOK, val.Status, "the validate: %s", val.Detail)
			assert.False(t, val.Redrive, "the validate asked for a subscribe while Robot's limit holds")
			for _, resource := range []string{robotcluster.ResourceDedicatedServer, robotcluster.ResourceVSwitch, robotcluster.ResourceRobotFirewall} {
				obs := robotReading(t, e, resource)
				assert.Equal(t, contract.Unknown, obs.State, "the %s observe", resource)
				assert.Contains(t, obs.StatusDetail, "request limit", "the %s observe's detail", resource)
			}
			assert.Len(t, e.Robot.Writes(), writes, "Robot writes while its limit holds")
		})
	}
}

func TestSubscribe_ARateLimitedReadAfterTheStepAnswersProgressAndWritesNothingToRobot(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	limited := robottest.New(t)
	limited.SetRateLimited(true)
	logins := 0
	e.Config.RobotClient = func(string, string) *robot.Client {
		if logins++; logins == 1 {
			return e.Robot.Client()
		}
		return limited.Client()
	}
	e.Restart()

	sub := e.Post("subscribe")

	require.Equal(t, 2, logins, "the Robot logins the subscribe made: the step's, then the read of what it converged")
	assert.Equal(t, http.StatusOK, sub.Status, "the subscribe: %s", sub.Detail)
	assert.True(t, sub.Pending, "the subscribe answered settled: %s", sub.Detail)
	assert.Contains(t, sub.Detail, "request limit", "the subscribe's detail")
	assert.Empty(t, e.Robot.Writes(), "Robot writes")
	assert.Empty(t, limited.Writes(), "Robot writes while its limit holds")
}

func TestObserve_TheClusterIsUnknownNamingRobotsRequestLimitWhileItHolds(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	e.Robot.SetRateLimited(true)

	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "the cluster: %s", obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, "request limit")
	assert.False(t, obs.Redrive, "the observe asked for a subscribe while Robot's limit holds")
}

func TestSubscribe_AComponentSetPastGitHubsMinuteOfRequestsAnswersPendingUntilTheNextMinuteThenLandsWhole(t *testing.T) {
	t.Parallel()
	e := onDedicatedServer(t, hostsPlatform(t))
	// A call's deadline runs on the real clock, so a clock an hour ahead of it puts GitHub's next minute past every deadline.
	e.Now = time.Now().Add(time.Hour).UTC().Truncate(time.Second)

	held := e.SettleHooks(func() bool {
		answers := e.Answers()
		return strings.Contains(answers[len(answers)-1].Detail, "content-creating requests a minute")
	})

	require.Equal(t, http.StatusOK, held.Status, "the subscribe past the limit: %s", held.Detail)
	assert.True(t, held.Pending, "the subscribe answered settled: %s", held.Detail)
	assert.True(t, held.Redrive, "the subscribe asks to be sent again: %s", held.Detail)
	require.NotNil(t, held.LookAgainAt, "when the subscribe asks to be sent again: %s", held.Detail)
	assert.Equal(t, e.Now.Add(time.Minute), held.LookAgainAt.UTC(), "when the subscribe asks to be sent again")
	assert.NotContains(t, e.GitHub.RepoFiles(e.Repo()), "cluster/component-kyverno.yaml", "main while part of the component set waits")

	e.Now = *held.LookAgainAt
	sent := e.Post("subscribe")

	require.Equal(t, http.StatusOK, sent.Status, "the subscribe in the next minute: %s", sent.Detail)
	landed := e.GitHub.Landed(e.Repo())
	assert.Greater(t, len(landed[len(landed)-1]), 80, "the files of the one commit that lands the component set")
	assert.Subset(t, landed[len(landed)-1], []string{"cluster/component-argocd.yaml", "cluster/component-kyverno.yaml", "cluster/component-ztunnel.yaml"}, "the commit that lands the component set")
}
