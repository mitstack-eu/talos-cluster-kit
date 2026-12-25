package robotclustertest_test

// The fakes play what a test asks of GitHub, Argo CD and the node report.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"
	"weak"

	"github.com/mitstack-eu/block-kit/capabilities/github/ghapi"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sub = "sub_0b10c4d1e2f3"

func github(e *robotclustertest.Env) *ghapi.Client {
	return e.Config.GitHubClient("", robotclustertest.GitHubToken)
}

func text(s string) *string { return &s }

// settled is a cluster of one with no dedicated server, settled on the fakes.
func settled(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, sub, append([]robotclustertest.Option{cloudOnly}, opts...)...)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	return e
}

func TestWithOperator_PlaysTheHelpersOfTheOperatorsOwnBlockSoItsDedicatedServerInstalls(t *testing.T) {
	installDedicatedServer(t)
}

// installDedicatedServer settles a cluster whose dedicated server is read once and written once.
func installDedicatedServer(t *testing.T) {
	t.Helper()
	const server = 2345678
	e := robotclustertest.New(t, sub, robotclustertest.WithOperator(robotcluster.Config{Block: "other-robot-cluster", Boundary: "other-boundary"}),
		robotclustertest.WithParams(map[string]string{robotcluster.ParamRobotServer: fmt.Sprint(server), "controlPlaneSize": "1"}))
	e.Robot.AddServer(robottest.Server{Number: server, IP: "203.0.113.50", DC: "HEL1-DC2"})

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, 1, e.Reads(), "the hardware reads of the dedicated server")
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
}

func TestGitHub_RecordsEachCommitWithWhatItWroteTheContentItWroteWhatItTookOutAndWhatOnCommitNoted(t *testing.T) {
	e := robotclustertest.New(t, sub, cloudOnly)
	e.GitHub.Plant(e.Repo(), "a.yaml", "a: 1\n")
	e.GitHub.Plant(e.Repo(), "b.yaml", "b: 1\n")
	notes := 0
	e.GitHub.OnCommit = func() []string { notes++; return []string{"note", string(rune('0' + notes))} }

	_, err := github(e).CommitChanges(t.Context(), e.Repo(), e.GitHub.Head(e.Repo()), "the change",
		map[string]*string{"a.yaml": text("a: 2\n"), "b.yaml": nil, "c.yaml": text("c: 1\n")})

	require.NoError(t, err, "the commit")
	assert.Equal(t, []robotclustertest.Commit{{Message: "the change", Written: []string{"a.yaml", "c.yaml"}, TakenOut: []string{"b.yaml"},
		Content: map[string]string{"a.yaml": "a: 2\n", "c.yaml": "c: 1\n"}, Noted: []string{"note", "1"}}}, e.GitHub.Commits(e.Repo()))
	assert.Equal(t, [][]string{{"a.yaml", "b.yaml", "c.yaml"}}, e.GitHub.Landed(e.Repo()), "the paths the commit changed")
	assert.Equal(t, map[string]string{"a.yaml": "a: 2\n", "c.yaml": "c: 1\n"}, e.GitHub.RepoFiles(e.Repo()), "main after the commit")
}

func TestGitHub_RefusesTheMoveOfMainRefuseRefUpdatesCountsLandingTheMeanwhileCommitFirst(t *testing.T) {
	e := robotclustertest.New(t, sub, cloudOnly)
	e.GitHub.Plant(e.Repo(), "a.yaml", "a: 1\n")
	e.GitHub.RefuseRefUpdates = 1
	change := map[string]*string{"a.yaml": text("a: 2\n")}

	_, refused := github(e).CommitChanges(t.Context(), e.Repo(), e.GitHub.Head(e.Repo()), "first", change)
	held := e.GitHub.RepoFiles(e.Repo())
	_, again := github(e).CommitChanges(t.Context(), e.Repo(), e.GitHub.Head(e.Repo()), "again", change)

	assert.True(t, errors.Is(refused, ghapi.ErrNotFastForward), "the first move of main: %v", refused)
	assert.Equal(t, map[string]string{"a.yaml": "a: 1\n", robotclustertest.MeanwhileFile: robotclustertest.MeanwhileContent}, held, "main after the refused move")
	require.NoError(t, again, "the move after the count is spent")
	commits := e.GitHub.Commits(e.Repo())
	require.Len(t, commits, 1, "the commits main took")
	assert.Equal(t, "again", commits[0].Message)
	assert.Equal(t, []string{"a.yaml"}, commits[0].Written, "what the commit after the meanwhile one wrote")
}

func TestGitHub_AnswersEveryTreeListingWithTreeListingWhileItIsSet(t *testing.T) {
	e := robotclustertest.New(t, sub, cloudOnly)
	e.GitHub.Plant(e.Repo(), "a.yaml", "a: 1\n")
	tree, err := github(e).CommitTree(t.Context(), e.Repo(), e.GitHub.Head(e.Repo()))
	require.NoError(t, err)
	path := "/repos/" + e.Repo() + "/git/trees/" + tree + "?recursive=1"
	var fake, set map[string]any
	require.NoError(t, github(e).ReadJSON(t.Context(), path, 1<<20, &fake))

	e.GitHub.TreeListing = `{"truncated":true,"tree":[]}`
	require.NoError(t, github(e).ReadJSON(t.Context(), path, 1<<20, &set))

	assert.Len(t, fake["tree"], 1, "the git fake's listing of main")
	assert.Equal(t, map[string]any{"truncated": true, "tree": []any{}}, set, "the listing while TreeListing is set")
}

func TestGitHub_AnswersAFileLargerThanTheContentsLimitWithoutItsContent(t *testing.T) {
	e := robotclustertest.New(t, sub, cloudOnly)
	large, small := strings.Repeat("x", robotclustertest.ContentsLimit+1), strings.Repeat("x", robotclustertest.ContentsLimit)
	e.GitHub.Plant(e.Repo(), "large.yaml", large)
	e.GitHub.Plant(e.Repo(), "small.yaml", small)

	read := func(path string) map[string]string {
		var answer map[string]string
		require.NoError(t, github(e).ReadJSON(t.Context(), "/repos/"+e.Repo()+"/contents/"+path, 4<<20, &answer))
		return answer
	}

	assert.Equal(t, []string{"none", ""}, []string{read("large.yaml")["encoding"], read("large.yaml")["content"]}, "the answer for a file past the limit")
	assert.Equal(t, "base64", read("small.yaml")["encoding"], "the answer for a file at the limit")
	assert.NotEmpty(t, read("small.yaml")["content"], "the content of a file at the limit")
}

func TestGitHub_AnswersTheRawMediaTypeWithTheFilesBytesOnMainAndAtACommit(t *testing.T) {
	e := robotclustertest.New(t, sub, cloudOnly)
	e.GitHub.Plant(e.Repo(), "cluster/a.yaml", "a: 1\n")
	head := e.GitHub.Head(e.Repo())
	client := github(e)
	read := func(query string) (int, string) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, client.Base+"/repos/"+e.Repo()+"/contents/cluster/a.yaml"+query, nil)
		require.NoError(t, err)
		req.Header.Set("Accept", "application/vnd.github.raw+json")
		resp, err := client.HTTP.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(body)
	}

	onMain, mainBody := read("")
	atHead, headBody := read("?ref=" + head)

	assert.Equal(t, []any{http.StatusOK, "a: 1\n"}, []any{onMain, mainBody}, "the raw answer on main")
	assert.Equal(t, []any{http.StatusOK, "a: 1\n"}, []any{atHead, headBody}, "the raw answer at main's head %s", head)
}

func TestGitHub_FilesIsEveryFileOfEveryRepositoryTheFakeStillHolds(t *testing.T) {
	e := robotclustertest.New(t, sub, cloudOnly)
	e.GitHub.Plant(e.Repo(), "cluster/a.yaml", "a")
	e.GitHub.Plant(robotclustertest.Owner+"/another", "b.yaml", "b")
	e.GitHub.Plant(robotclustertest.Owner+"/removed", "c.yaml", "c")
	e.GitHub.Remove(robotclustertest.Owner + "/removed")

	assert.Equal(t, map[string]string{e.Repo() + "/cluster/a.yaml": "a", robotclustertest.Owner + "/another/b.yaml": "b"}, e.GitHub.Files(),
		"the files keyed by repository and path")
}

func TestEnv_ArgoBehindHoldsArgoCDOnWhatItLastSynced(t *testing.T) {
	e := settled(t)
	cronJob := testutil.ObjectRef{Group: "batch", Kind: "CronJob", Namespace: "mitstack-node", Name: "mitstack-node-report"}
	require.NotNil(t, e.Argo.Object(cronJob), "the node report Argo CD applied")
	for path := range e.GitHub.RepoFiles(e.Repo()) {
		if strings.Contains(path, "mitstack-node-report") {
			e.GitHub.RemoveFile(e.Repo(), path)
		}
	}

	e.ArgoBehind = true
	e.SyncArgo()
	behind := e.Argo.Object(cronJob)
	e.ArgoBehind = false
	e.SyncArgo()

	assert.NotNil(t, behind, "the node report while Argo CD is behind main")
	assert.Nil(t, e.Argo.Object(cronJob), "the node report once Argo CD synced main")
}

func TestEnv_TheClusterReadsOnlyTheNewestReportsThePlatformKeepsOldestFirst(t *testing.T) {
	e := robotclustertest.New(t, sub, cloudOnly)
	for i := range robotclustertest.ReportsKept + 10 {
		e.SendReport(map[string]any{"sent": i})
	}

	reports, err := e.Config.NodeReports(t.Context(), e.Desired(), sub)

	require.NoError(t, err)
	require.Len(t, reports, robotclustertest.ReportsKept, "the reports the cluster reads")
	for i, r := range reports {
		var body struct{ Sent int }
		require.NoError(t, json.Unmarshal(r.Body, &body))
		assert.Equal(t, i+10, body.Sent, "report %d the cluster reads", i)
	}
}

func TestEnv_TheClusterReadsEachReportAsItIsNowWithTheArgoCDStateOfTheMoment(t *testing.T) {
	e := robotclustertest.New(t, sub, cloudOnly)
	e.Apps = map[string]robotclustertest.AppState{"cluster": {Health: "Healthy", Sync: "Synced"}}
	e.SendReport(map[string]any{"sent": 1, "argocd": "what the report itself read"})
	e.SendReport(map[string]any{"sent": 2})
	read := func() []observe.NodeReport {
		reports, err := e.Config.NodeReports(t.Context(), e.Desired(), sub)
		require.NoError(t, err)
		require.Len(t, reports, 2, "the reports the cluster reads")
		return reports
	}
	want := func(sent int, health string) string {
		return fmt.Sprintf(`{"argocd":{"applications":[{"health":%q,"name":"cluster","operation":{"message":null,"phase":"Succeeded"},"resources":[],"revision":"","sync":"Synced"}]},"sent":%d}`, health, sent)
	}

	first := read()
	assert.Equal(t, []string{want(1, "Healthy"), want(2, "Healthy")}, []string{string(first[0].Body), string(first[1].Body)}, "the first read")

	copy(first[0].Body, "changed by the caller")
	again := read()
	assert.Equal(t, []string{want(1, "Healthy"), want(2, "Healthy")}, []string{string(again[0].Body), string(again[1].Body)}, "a read after a caller changed what it read")

	e.Apps["cluster"] = robotclustertest.AppState{Health: "Degraded", Sync: "Synced"}
	degraded := read()
	assert.Equal(t, []string{want(1, "Degraded"), want(2, "Degraded")}, []string{string(degraded[0].Body), string(degraded[1].Body)}, "a read after Argo CD's state changed")

	e.Reports[0].Body = json.RawMessage(`{"sent":3}`)
	replaced := read()
	assert.Equal(t, []string{want(3, "Degraded"), want(2, "Degraded")}, []string{string(replaced[0].Body), string(replaced[1].Body)}, "a read after a report's body changed")
}

func TestEnv_ReadingAnUnchangedReportAgainDecodesNone(t *testing.T) {
	const fields = 5000
	e := robotclustertest.New(t, sub, cloudOnly)
	report := map[string]any{}
	for i := range fields {
		report[fmt.Sprint("field-", i)] = i
	}
	e.SendReport(report)

	perRead := testing.AllocsPerRun(10, func() { _, _ = e.Config.NodeReports(t.Context(), e.Desired(), sub) })

	assert.Less(t, perRead, float64(fields), "allocations of a read of one unchanged report of %d fields, where decoding it makes one or more for each", fields)
}

// Go keeps a parallel test until its parent ends, with every cleanup it registered, so a fake a cleanup reaches would
// stay in memory for the rest of the package's run.
func TestEnv_AParallelTestThatEndedLeavesItsArgoCDAndGitHubFakesToTheCollector(t *testing.T) {
	var argo weak.Pointer[testutil.Cluster]
	var gitHub weak.Pointer[robotclustertest.GitHub]
	t.Cleanup(func() {
		runtime.GC()

		assert.True(t, argo.Value() == nil, "the Argo CD fake of a parallel test that ended is still held")
		assert.True(t, gitHub.Value() == nil, "the GitHub fake of a parallel test that ended is still held")
	})

	t.Run("a settled cluster", func(t *testing.T) {
		t.Parallel()
		e := settled(t)
		argo, gitHub = weak.Make(e.Argo), weak.Make(e.GitHub)
	})
}

func nodeNames(report map[string]any) []string {
	var names []string
	for _, n := range report["nodes"].([]map[string]any) {
		names = append(names, n["name"].(string))
	}
	return names
}

func TestEnv_ReportReadsTheNodesNotReadyTheGatewaysFailingAndWhatEditReportChanges(t *testing.T) {
	e := settled(t)
	node := e.ByRole(controlplane.RoleNode)[0].Name
	e.NotReady, e.Failing = []string{node}, []string{controlplane.GatewayAddresses["fsn1"]}
	e.EditReport = func(body map[string]any) { body["edited"] = true }

	body := e.Report()

	ready := map[string]any{}
	for _, n := range body["nodes"].([]map[string]any) {
		ready[n["name"].(string)] = n["ready"]
	}
	assert.Equal(t, false, ready[node], "the node NotReady names")
	assert.Equal(t, []map[string]any{{"address": controlplane.GatewayAddresses["fsn1"], "passed": false, "reason": "no answer within 5s"}}, body["gateways"], "the gateways")
	assert.Equal(t, true, body["edited"], "what EditReport set")
}

func TestEnv_TrackMembersKeepsTheMemberAndNodeObjectOfAStoppedNodeUntilAnEtcdRemovalJobArgoCDHoldsNamesIt(t *testing.T) {
	e := settled(t, func(e *robotclustertest.Env) { e.TrackMembers = true })
	node := e.ByRole(controlplane.RoleNode)[0]
	e.Cloud.StopServer(node.ID)
	before := e.Report()

	e.GitHub.Plant(e.Repo(), etcd.RemovalPath(node.Name), "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: "+etcd.JobName(node.Name)+
		"\n  namespace: "+nodeconfig.TalosAPINamespace+"\n")
	e.SyncArgo()
	after := e.Report()

	assert.Equal(t, []map[string]any{{"hostname": node.Name, "healthy": false}}, before["etcd"].(map[string]any)["members"], "the members of the stopped node before the removal")
	assert.Empty(t, after["etcd"].(map[string]any)["members"], "the members once the removal Job ran")
	assert.Contains(t, nodeNames(before), node.Name, "the Node objects before the removal")
	assert.NotContains(t, nodeNames(after), node.Name, "the Node objects once the removal Job ran")
	assert.Equal(t, []int64{node.ID}, e.RemovedStanding(), "the servers that stood while a Job removed their member")
	assert.Equal(t, 0, e.FewestServing(), "the fewest members a report read serving")
	assert.False(t, e.RemovedWhileRunning(), "a Cloud worker's Node object removed while its server ran")
}

const drainJob = `apiVersion: batch/v1
kind: Job
metadata:
  name: mitstack-drain-pool-1
  namespace: ` + nodeconfig.TalosAPINamespace + `
spec:
  backoffLimit: 2
  template:
    spec:
      containers:
      - name: drain
        env:
        - name: DRAIN_TIMEOUT
          value: 5m
`

func TestEnv_HeldDrainsFailsAnAttemptOfTheDrainJobEachTimeoutAndTheJobOnceItsLastAttemptFailed(t *testing.T) {
	e := settled(t, func(e *robotclustertest.Env) { e.HeldDrains = []string{"pool-1"} })
	attempts, timeout := robotclustertest.DrainLimits(t, []byte(drainJob))
	require.Equal(t, []any{3, 5 * time.Minute}, []any{attempts, timeout}, "the drain Job's limits")

	e.GitHub.Plant(e.Repo(), etcd.RemovalDir+"mitstack-drain-pool-1.yaml", drainJob)
	e.SyncArgo()
	var failures []int
	for range 4 {
		failures = append(failures, e.DrainFailures("mitstack-drain-pool-1"))
		e.Now = e.Now.Add(timeout)
	}
	pods := e.Report()["pods"].([]map[string]any)

	assert.Equal(t, []int{0, 1, 2, 3}, failures, "the failed attempts as each timeout passes")
	require.Len(t, pods, 1, "the failed pods the report reads")
	assert.Equal(t, "Failed", pods[0]["phase"])
	assert.Contains(t, pods[0]["containers"], map[string]any{"name": "drain", "message": robotclustertest.DrainHeldLine}, "why the attempt failed")
	assert.Zero(t, e.DrainFailures("mitstack-drain-other"), "the failures of a drain no test holds")
}
