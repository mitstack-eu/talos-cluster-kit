// The run judges the setup Jobs its Harbor renders and its check Job, and reads Scaleway's answer to the bucket a run binds.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var syncStart = time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC)

func allInRepository() map[string]bool {
	return map[string]bool{harborKeySyncJob: true, harborLibraryJob: true, harborPullAccountJob: true}
}

func TestJudgeSetupJobs_PassesTheThreeJobsInTheirSyncOrder(t *testing.T) {
	started := map[string]time.Time{
		harborKeySyncJob:     syncStart,
		harborLibraryJob:     syncStart.Add(4 * time.Minute),
		harborPullAccountJob: syncStart.Add(4 * time.Minute),
	}

	lines, err := judgeSetupJobs(setupJobs, allInRepository(), started)

	require.NoError(t, err, "three Jobs in their sync order")
	require.Len(t, lines, 3, "one line per Job")
	assert.Contains(t, lines[0], harborKeySyncJob, "the key Job comes first")
	assert.Contains(t, lines[0], "2026-12-08T03:00:00Z", "each line names the Job's start time")
}

func TestJudgeSetupJobs_ReportsEachJobMissingFromTheRepositoryAndTheCluster(t *testing.T) {
	lines, err := judgeSetupJobs(setupJobs, map[string]bool{}, map[string]time.Time{})

	require.Error(t, err, "no setup Job reached the repository or the cluster")
	for _, job := range []string{harborKeySyncJob, harborLibraryJob, harborPullAccountJob} {
		assert.Contains(t, err.Error(), job+" is missing from the cluster repository and from the cluster", "the report names %s", job)
	}
	assert.Empty(t, lines, "no Job started")
}

func TestJudgeSetupJobs_RefusesAPostSyncJobThatStartedBeforeTheKeyJob(t *testing.T) {
	started := map[string]time.Time{
		harborKeySyncJob:     syncStart.Add(5 * time.Minute),
		harborLibraryJob:     syncStart,
		harborPullAccountJob: syncStart.Add(6 * time.Minute),
	}

	_, err := judgeSetupJobs(setupJobs, allInRepository(), started)

	require.Error(t, err, "a PostSync Job before the key Job")
	assert.Contains(t, err.Error(), harborLibraryJob, "the report names the Job out of order")
}

func TestJudgeSetupJobs_ReportsAJobInTheRepositoryThatNeverStarted(t *testing.T) {
	started := map[string]time.Time{harborKeySyncJob: syncStart}

	_, err := judgeSetupJobs(setupJobs, allInRepository(), started)

	require.Error(t, err, "two PostSync Jobs never started")
	assert.Contains(t, err.Error(), harborLibraryJob+" is in the cluster repository and left no Job or Event on the cluster", "the library Job")
	assert.Contains(t, err.Error(), harborPullAccountJob+" is in the cluster repository and left no Job or Event on the cluster",
		"the pull account Job")
	assert.Contains(t, err.Error(), "Events for about an hour", "the reason a sync older than that reads the same")
}

func TestEngineJobs_AreTheKitsOwn(t *testing.T) {
	assert.Equal(t, components.HarborEngineRegisterJob, engineRegisterJob)
	assert.Equal(t, components.HarborEngineSettleJob, engineSettleJob)
}

// harborCalls records what checkHarbor asked of GitHub, the cluster and Scaleway.
type harborCalls struct {
	judged       []string
	bucketsAsked int
	checks       int
	engineRuns   int
	settles      int
}

// engineSync is a sync of OpenBao that finished at syncStart, whose register and settle Jobs ended as named.
func engineSync(registered, settled string) lastSync {
	return lastSync{application: "component-openbao", finished: syncStart, hooks: []hookEnd{{"mitstack-openbao-engine-register", registered},
		{"mitstack-openbao-rollout", "Succeeded"}, {"mitstack-openbao-engine-settle", settled}}}
}

// setupSync is a sync of Harbor that finished at syncStart, whose hooks ended as named.
func setupSync(hooks ...hookEnd) lastSync {
	return lastSync{application: "component-harbor", finished: syncStart, hooks: hooks}
}

// syncOf answers with synced for component, and with what run answered before for any other.
func (run harborRun) syncOf(component string, synced lastSync, err error) harborRun {
	before := run.lastSync
	run.lastSync = func(ctx context.Context, asked string) (lastSync, error) {
		if asked == component {
			return synced, err
		}
		return before(ctx, asked)
	}
	return run
}

// engineHash is the SHA-256 of the engine file the release's tools image carries.
const engineHash = "c683ecb3be84a586b7b5e8b9d72f23c6d807e2c1ff2aea7610a0c156a9ee29cd"

// settledOn is the settle Job's log once each of members runs the engine the release carries.
func settledOn(members ...string) string {
	var log strings.Builder
	for _, m := range members {
		fmt.Fprintf(&log, "openbao-engine: https://%s.openbao-internal.openbao.svc:8200 runs the Harbor engine of SHA-256 %s\n", m, engineHash)
	}
	return log.String()
}

const (
	accountMade  = "mitstack-harbor-engine-account: OpenBao's engine holds the account robot$mitstack-engine-1f2e for the listed projects"
	accountTaken = "mitstack-harbor-engine-account: OpenBao's engine holds the account robot$mitstack-engine-1f2e made for the listed projects, and Harbor takes it"
)

// fakeHarborRun answers checkHarbor with each of jobs in the repository and started in sync order, the key Job first.
func fakeHarborRun(jobs []string, calls *harborCalls) harborRun {
	return harborRun{
		inRepository: func(_ context.Context, judged []string) (map[string]bool, error) {
			calls.judged = judged
			found := map[string]bool{}
			for _, job := range jobs {
				found[job] = true
			}
			return found, nil
		},
		started: func(context.Context) (map[string]time.Time, error) {
			started := map[string]time.Time{}
			for i, job := range jobs {
				started[job] = syncStart.Add(time.Duration(i) * time.Minute)
			}
			return started, nil
		},
		askForBucket: func(context.Context) (bool, string, error) {
			calls.bucketsAsked++
			return true, "", nil
		},
		runCheck: func(context.Context) (string, error) {
			calls.checks++
			return "pushed and pulled back by its digest", nil
		},
		setupSucceeded: func(context.Context) (time.Time, error) { return syncStart, nil },
		lastSync: func(_ context.Context, component string) (lastSync, error) {
			if component != "openbao" {
				return lastSync{}, fmt.Errorf("the run read the last sync of %s", component)
			}
			return engineSync("Succeeded", "Succeeded"), nil
		},
		manifest: func(_ context.Context, component string) (string, error) {
			return "", fmt.Errorf("the run read the manifest of %s", component)
		},
		settleEngine: func(context.Context) (string, error) {
			calls.settles++
			return settledOn("openbao-0", "openbao-1", "openbao-2"), nil
		},
		runEngineAccount: func(context.Context) (string, error) {
			calls.engineRuns++
			return accountTaken, nil
		},
	}
}

func TestCheckHarbor_FailsUnlessTheEnginesAccountJobEndsWithHarborTakingTheAccountAndStillRunsHarborsCheck(t *testing.T) {
	for _, tc := range []struct {
		name     string
		logs     []string
		jobErr   error
		setupErr error
		runs     int
		says     string
	}{
		{name: "Harbor takes the account the engine holds", logs: []string{accountTaken}, runs: 1},
		{name: "the first run made the account", logs: []string{accountMade, accountTaken}, runs: 2},
		{name: "no run reads Harbor taking the account", logs: []string{accountMade, accountMade}, runs: 2, says: "never read Harbor taking the account"},
		{name: "the Job fails", logs: []string{"OpenBao answered 404"}, jobErr: errors.New("the Job failed: BackoffLimitExceeded"), runs: 1, says: "BackoffLimitExceeded"},
		{name: "OpenBao's setup Job never succeeded", setupErr: errors.New("no run of the setup Job succeeded"), says: "no run of the setup Job succeeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls harborCalls
			run := fakeHarborRun(setupJobs, &calls)
			run.setupSucceeded = func(context.Context) (time.Time, error) { return syncStart, tc.setupErr }
			run.runEngineAccount = func(context.Context) (string, error) {
				calls.engineRuns++
				return tc.logs[calls.engineRuns-1], tc.jobErr
			}

			err := checkHarborWith(context.Background(), scratchInputs(true), run)

			if tc.says == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.says)
			}
			assert.Equal(t, tc.runs, calls.engineRuns, "the engine's account Jobs the run started")
			assert.Equal(t, 1, calls.checks, "the Harbor check the run starts")
		})
	}
}

func TestCheckHarbor_AnUpgradeThatLeftOpenBaosObjectsAsTheyWereTakesTheirEarlierSync(t *testing.T) {
	const before = "kind: ConfigMap\ndata: {listener: \"8200\"}\n---\nkind: Job\nmetadata: {name: mitstack-openbao-engine-settle}\n"
	const older = "the last sync of component-openbao finished at 2026-12-08T03:00:00Z, before this run's upgrade began at 2026-12-08T03:00:01Z"
	for _, tc := range []struct {
		name    string
		after   string
		readErr error
		synced  lastSync
		says    string
		settles int
	}{
		{name: "the same objects under another comment", after: "# Generated again\n" + before, synced: engineSync("Succeeded", "Succeeded"), settles: 1},
		{name: "one object differs", after: strings.Replace(before, "8200", "8201", 1), synced: engineSync("Succeeded", "Succeeded"), says: older, settles: 1},
		{name: "one object is gone", after: "kind: ConfigMap\ndata: {listener: \"8200\"}\n", synced: engineSync("Succeeded", "Succeeded"), says: older, settles: 1},
		{name: "the same objects, whose settle Job failed", after: before, synced: engineSync("Succeeded", "Failed"),
			says: "mitstack-openbao-engine-settle did not succeed"},
		{name: "a cluster repository that does not answer", readErr: errors.New("HTTP 502"), synced: engineSync("Succeeded", "Succeeded"), says: "HTTP 502", settles: 1},
		{name: "a manifest that is no YAML", after: "kind: [", synced: engineSync("Succeeded", "Succeeded"), says: "reading the cluster repository's openbao manifest", settles: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls harborCalls
			run := fakeHarborRun(setupJobs, &calls).syncOf("openbao", tc.synced, nil)
			run.upgrade = engineUpgrade{began: syncStart.Add(time.Second), before: map[string]string{"openbao": before}}
			run.manifest = func(context.Context, string) (string, error) { return tc.after, tc.readErr }

			err := checkHarborWith(context.Background(), scratchInputs(true), run)

			if tc.says == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.says)
			}
			assert.Equal(t, tc.settles, calls.settles, "the settle Jobs the run started to read every member")
		})
	}
}

func TestCheckHarbor_AnUpgradeWithNoNewSyncStillReportsAMemberWithoutTheEngine(t *testing.T) {
	var calls harborCalls
	run := fakeHarborRun(setupJobs, &calls)
	run.upgrade = engineUpgrade{began: syncStart.Add(time.Second), before: map[string]string{"openbao": "kind: ConfigMap\n"}}
	run.manifest = func(context.Context, string) (string, error) { return "kind: Secret\n", nil }
	run.settleEngine = func(context.Context) (string, error) { return settledOn("openbao-0", "openbao-2"), nil }

	err := checkHarborWith(context.Background(), scratchInputs(true), run)

	assert.ErrorContains(t, err, "before this run's upgrade began", "the sync that never came")
	assert.ErrorContains(t, err, "on openbao-1", "the member the settle Job named no engine on")
}

func TestCheckHarbor_AnUpgradeFailsUnlessASyncSinceItBeganRanBothEngineJobsToTheirEnd(t *testing.T) {
	began := syncStart.Add(-time.Minute)
	for _, tc := range []struct {
		name    string
		upgrade engineUpgrade
		synced  lastSync
		says    string
	}{
		{name: "both Jobs succeeded", upgrade: engineUpgrade{began: began}, synced: engineSync("Succeeded", "Succeeded")},
		{name: "a new cluster, whatever its sync ran", synced: lastSync{finished: syncStart}},
		{name: "the settle Job failed", upgrade: engineUpgrade{began: began}, synced: engineSync("Succeeded", "Failed"),
			says: "mitstack-openbao-engine-settle did not succeed"},
		{name: "the sync ran no hook", upgrade: engineUpgrade{began: began}, synced: lastSync{finished: syncStart},
			says: "mitstack-openbao-engine-register did not succeed"},
		{name: "the run could not read the cluster before the upgrade", upgrade: engineUpgrade{unread: errors.New("no tunnel")}, synced: engineSync("Succeeded", "Succeeded"),
			says: "no tunnel"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls harborCalls
			run := fakeHarborRun(setupJobs, &calls).syncOf("openbao", tc.synced, nil)
			run.upgrade = tc.upgrade

			err := checkHarborWith(context.Background(), scratchInputs(true), run)

			if tc.says == "" {
				require.NoError(t, err)
				assert.Equal(t, 1, calls.settles, "the settle Jobs the run started")
			} else {
				require.ErrorContains(t, err, tc.says)
				assert.Zero(t, calls.settles, "a settle Job of the run's own would reload the engine and hide what the sync left")
			}
			assert.Equal(t, 1, calls.checks, "the Harbor check the run starts")
		})
	}
}

func TestCheckHarbor_FailsUnlessEachOpenBaoMemberRunsTheOneEngineWithNoReload(t *testing.T) {
	const reloading = "openbao-engine: reloading the Harbor engine on every member, since it is stopped on https://openbao-1.openbao-internal.openbao.svc:8200\n"
	const refused = "openbao-engine: OpenBao refused this Job's login\n"
	everywhere := settledOn("openbao-0", "openbao-1", "openbao-2")
	noLogin := errors.New("the Job failed: BackoffLimitExceeded")
	for _, tc := range []struct {
		name string
		logs []string
		errs []error
		says string
	}{
		{name: "each member runs it", logs: []string{everywhere}, errs: []error{nil}},
		{name: "the second Job reaches every member", logs: []string{refused, everywhere}, errs: []error{noLogin, nil}},
		{name: "no Job reaches them", logs: []string{refused, refused}, errs: []error{noLogin, noLogin}, says: "BackoffLimitExceeded"},
		{name: "a Job failed with no log to say whether it reloaded", logs: []string{"", everywhere}, errs: []error{noLogin, nil}, says: "BackoffLimitExceeded"},
		{name: "one member has no line", logs: []string{settledOn("openbao-0", "openbao-2")}, errs: []error{nil}, says: "openbao-1"},
		{name: "one member runs another engine", logs: []string{strings.Replace(everywhere, engineHash, strings.Repeat("0", 64), 1)},
			errs: []error{nil}, says: "more than one Harbor engine"},
		{name: "a member's line holds no hash", logs: []string{strings.Replace(everywhere, engineHash, "null", 1)}, errs: []error{nil}, says: "openbao-0"},
		{name: "the engine was stopped on one", logs: []string{reloading + everywhere}, errs: []error{nil}, says: "had to reload the engine"},
		{name: "the mount was at another version", logs: []string{"openbao-engine: moved the Harbor engine from v1.4.1 to v2.0.0\n" + everywhere},
			errs: []error{nil}, says: "had to reload the engine"},
		{name: "a Job that failed had begun to move the mount", logs: []string{"openbao-engine: moving the Harbor engine to v2.0.0 failed, so this run ends and the next one tries again\n", everywhere},
			errs: []error{noLogin, nil}, says: "had to reload the engine"},
		{name: "a Job that failed had reloaded it", logs: []string{reloading, everywhere}, errs: []error{noLogin, nil}, says: "had to reload the engine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls harborCalls
			run := fakeHarborRun(setupJobs, &calls)
			run.settleEngine = func(context.Context) (string, error) {
				calls.settles++
				return tc.logs[calls.settles-1], tc.errs[calls.settles-1]
			}

			err := checkHarborWith(context.Background(), scratchInputs(true), run)

			if tc.says == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.says)
			}
			assert.Equal(t, 1, calls.engineRuns, "the engine's account Job runs whatever the members read")
		})
	}
}

func TestCheckHarbor_SetupJobsThatLeftNoJobOrEventPassOnlyAsHarborsLastSyncRanThemToTheirEnd(t *testing.T) {
	key, library := hookEnd{"mitstack-harbor-bucket-key-sync", "Succeeded"}, hookEnd{"mitstack-harbor-library", "Succeeded"}
	account := hookEnd{"mitstack-harbor-pull-account-sync", "Succeeded"}
	const manifest = "kind: ConfigMap\ndata: {host: harbor.example.com}\n"
	// The upgrades began before or after the sync, over a repository that held manifest for both components.
	earlier := engineUpgrade{began: syncStart.Add(-time.Minute), before: map[string]string{"openbao": manifest, "harbor": manifest}}
	later := engineUpgrade{began: syncStart.Add(time.Minute), before: earlier.before}
	for _, tc := range []struct {
		name     string
		bucket   bool
		upgrade  engineUpgrade
		synced   lastSync
		unsynced error
		after    string
		says     string
		settles  int
	}{
		{name: "an upgrade that left Harbor as it was, both succeeded", upgrade: later, synced: setupSync(library, account), after: manifest, settles: 1},
		{name: "a sync since the upgrade, both succeeded", upgrade: earlier, synced: setupSync(library, account), settles: 1},
		{name: "a new cluster, both succeeded", synced: setupSync(library, account), settles: 1},
		{name: "a bucket, all three succeeded", bucket: true, synced: setupSync(key, library, account), settles: 1},
		{name: "a bucket, whose key Job is missing from the sync", bucket: true, synced: setupSync(library, account),
			says: "mitstack-harbor-bucket-key-sync did not succeed"},
		{name: "one failed", upgrade: later, synced: setupSync(library, hookEnd{account.name, "Failed"}), after: manifest,
			says: "mitstack-harbor-pull-account-sync did not succeed", settles: 1},
		{name: "one is missing from the sync", upgrade: later, synced: setupSync(account), after: manifest,
			says: "mitstack-harbor-library did not succeed", settles: 1},
		{name: "a sync nobody can read", upgrade: later, unsynced: errors.New("HTTP 503"), after: manifest, says: "HTTP 503", settles: 1},
		{name: "an upgrade that changed Harbor, with no sync since", upgrade: later, synced: setupSync(library, account), after: "kind: Secret\n",
			says: "the last sync of component-harbor finished at 2026-12-08T03:00:00Z, before this run's upgrade began at 2026-12-08T03:01:00Z", settles: 1},
		{name: "an upgrade of a cluster the run could not read", upgrade: engineUpgrade{unread: errors.New("no tunnel")}, synced: setupSync(library, account),
			says: "the setup Jobs of Harbor: the run cannot tell what this upgrade changed: no tunnel"},
		{name: "a new cluster, one failed", synced: setupSync(library, hookEnd{account.name, "Failed"}),
			says: "mitstack-harbor-pull-account-sync did not succeed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := scratchInputs(true)
			in.harborOnDisk = !tc.bucket
			var calls harborCalls
			run := fakeHarborRun(harborSetupJobs(in), &calls).syncOf("harbor", tc.synced, tc.unsynced)
			run.started = func(context.Context) (map[string]time.Time, error) { return map[string]time.Time{}, nil }
			run.upgrade = tc.upgrade
			run.manifest = func(context.Context, string) (string, error) { return tc.after, nil }

			err := checkHarborWith(context.Background(), in, run)

			if tc.says == "" {
				require.NoError(t, err)
				assert.Equal(t, 1, calls.checks, "the Harbor check the run starts")
			} else {
				require.ErrorContains(t, err, "the setup Jobs of Harbor")
				require.ErrorContains(t, err, tc.says)
				assert.Zero(t, calls.bucketsAsked, "the buckets the run asks Scaleway for")
			}
			assert.Equal(t, tc.settles, calls.settles, "the settle Jobs the run started to read every member")
		})
	}
}

func TestCheckHarbor_AJobMissingFromTheRepositoryFailsWhateverHarborsLastSyncRan(t *testing.T) {
	in := scratchInputs(true)
	in.harborOnDisk = true
	var calls harborCalls
	run := fakeHarborRun([]string{harborLibraryJob}, &calls).syncOf("harbor",
		setupSync(hookEnd{harborLibraryJob, "Succeeded"}, hookEnd{harborPullAccountJob, "Succeeded"}), nil)
	run.started = func(context.Context) (map[string]time.Time, error) { return map[string]time.Time{}, nil }

	err := checkHarborWith(context.Background(), in, run)

	require.ErrorContains(t, err, harborPullAccountJob+" is missing from the cluster repository and from the cluster")
	assert.NotContains(t, err.Error(), harborLibraryJob, "the Job the repository holds and the sync ran")
}

func TestBeforeEngineUpgrade_WaitsForTheEngineOfAClusterThatHasItsAccountJob(t *testing.T) {
	setup := func(t *testing.T, status int) *access {
		a, _ := scratchAPI(t, func(w http.ResponseWriter, r *http.Request, _ []string) {
			if r.URL.Query().Has("watch") {
				answerJSON(w, http.StatusOK, map[string]any{"object": map[string]any{"status": map[string]any{"lastSuccessfulTime": syncStart.Add(time.Hour)}}})
				return
			}
			answerJSON(w, status, map[string]any{"metadata": map[string]any{"creationTimestamp": syncStart}})
		})
		return a
	}
	for _, tc := range []struct {
		name          string
		status        int
		tunnel        error
		readErr       error
		judged        bool
		unreadBecause string
	}{
		{name: "the setup Job mounted the engine", status: http.StatusOK, judged: true},
		{name: "a cluster with no Harbor yet", status: http.StatusNotFound},
		{name: "an API that refuses", status: http.StatusForbidden, unreadBecause: "403"},
		{name: "no way in", status: http.StatusOK, tunnel: errors.New("no tunnel"), unreadBecause: "no tunnel"},
		{name: "a cluster repository that does not answer", status: http.StatusOK, readErr: errors.New("HTTP 502"), unreadBecause: "HTTP 502"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()

			upgrade := beforeEngineUpgrade(context.Background(), func(context.Context) (*access, error) { return setup(t, tc.status), tc.tunnel },
				func(_ context.Context, component string) (string, error) { return "of " + component, tc.readErr })

			assert.Equal(t, tc.judged, !upgrade.began.Before(start), "whether the run judges the upgrade's sync from now on")
			if tc.judged {
				assert.Equal(t, map[string]string{"openbao": "of openbao", "harbor": "of harbor"}, upgrade.before, "the manifests the upgrade found")
			}
			if tc.unreadBecause == "" {
				assert.NoError(t, upgrade.unread)
			} else {
				assert.ErrorContains(t, upgrade.unread, tc.unreadBecause)
			}
		})
	}
}

// scratchAPI is the access to an API server that answers each call with what answer writes, and records the calls.
func scratchAPI(t *testing.T, answer func(w http.ResponseWriter, r *http.Request, asked []string)) (*access, *[]string) {
	t.Helper()
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.Method+" "+r.URL.Path)
		answer(w, r, asked)
	}))
	t.Cleanup(srv.Close)
	return &access{kube: srv.Client(), base: srv.URL}, &asked
}

func TestSetupSucceeded_WatchesTheHourlySetupUntilARunSucceededSinceTheEnginesAccountJobCameAndStartsNone(t *testing.T) {
	success := func(at time.Time) map[string]any {
		return map[string]any{"type": "MODIFIED", "object": map[string]any{"status": map[string]any{"lastSuccessfulTime": at}}}
	}
	a, asked := scratchAPI(t, func(w http.ResponseWriter, _ *http.Request, asked []string) {
		switch len(asked) {
		case 1:
			answerJSON(w, http.StatusOK, map[string]any{"metadata": map[string]any{"creationTimestamp": syncStart}})
		case 2: // a watch the API server ends at its time limit, before any run succeeded
			answerJSON(w, http.StatusOK, map[string]any{"type": "ADDED", "object": map[string]any{}})
		case 3: // a watch whose connection is lost inside an event
			_, _ = w.Write([]byte(`{"type": "ADD`))
		default:
			answerJSON(w, http.StatusOK, success(syncStart.Add(-time.Hour)))
			answerJSON(w, http.StatusOK, success(syncStart.Add(time.Hour)))
		}
	})

	at, err := setupSucceeded(context.Background(), a)

	require.NoError(t, err)
	assert.True(t, syncStart.Add(time.Hour).Equal(at), "the first success since the account Job's CronJob came, read as %s", at)
	watch := "GET /apis/batch/v1/namespaces/mitstack-node/cronjobs"
	assert.Equal(t, []string{"GET /apis/batch/v1/namespaces/harbor/cronjobs/mitstack-harbor-engine-account", watch, watch, watch}, *asked, "the calls the wait sent")
}

func TestLastSyncOf_SaysHowEachHookEndedOrThatTheSyncRanNone(t *testing.T) {
	applied := map[string]any{"kind": "StatefulSet", "name": "openbao", "status": "Synced"}
	settled := map[string]any{"kind": "Job", "name": "mitstack-openbao-engine-settle", "hookType": "PostSync", "hookPhase": "Succeeded"}
	for _, tc := range []struct {
		name      string
		resources []any
		says      string
	}{
		{"a whole sync", []any{applied, settled}, ": mitstack-openbao-engine-settle Succeeded"},
		{"a sync that only healed an object", []any{applied}, " and ran no hook, so it says how no Job ended"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, asked := scratchAPI(t, func(w http.ResponseWriter, _ *http.Request, _ []string) {
				answerJSON(w, http.StatusOK, map[string]any{"status": map[string]any{"operationState": map[string]any{
					"finishedAt": syncStart, "syncResult": map[string]any{"resources": tc.resources}}}})
			})

			last, err := lastSyncOf(context.Background(), a, "openbao")

			require.NoError(t, err)
			assert.Equal(t, "Argo CD's last sync of component-openbao finished at 2026-12-08T03:00:00Z"+tc.says, last.String())
			assert.Equal(t, []string{"GET /apis/argoproj.io/v1alpha1/namespaces/argocd/applications/component-openbao"}, *asked)
		})
	}
}

func TestRunSettleJob_RunsTheSettleJobOfTheClusterRepositoryAsAJobOfItsOwn(t *testing.T) {
	set, err := components.HostingServed().RunningHarborEngine(&components.HarborInputs{Host: "harbor.example.com",
		Pushers: []components.HarborPusher{{Repository: noRepositoryID, Project: "mit7286"}}}, testToolsImage)
	require.NoError(t, err)
	files, err := rollout.Release{ToolsImage: testToolsImage, RepoURL: "https://github.com/acme/cluster",
		Components: []components.Manifest{testutil.Manifest(t, "openbao", set.Served)}}.Files("acme/cluster")
	require.NoError(t, err)
	committed := string(files[0].Bytes)
	var started map[string]any
	a, asked := scratchAPI(t, func(w http.ResponseWriter, r *http.Request, _ []string) {
		switch {
		case r.Method == http.MethodPost:
			_ = json.NewDecoder(r.Body).Decode(&started)
			answerJSON(w, http.StatusCreated, map[string]any{})
		case r.URL.Query().Has("watch"):
			answerJSON(w, http.StatusOK, map[string]any{"object": map[string]any{"status": map[string]any{
				"conditions": []any{map[string]any{"type": "Complete", "status": "True"}}}}})
		case strings.HasSuffix(r.URL.Path, "/log"):
			_, _ = w.Write([]byte(settledOn("openbao-0")))
		default:
			answerJSON(w, http.StatusOK, map[string]any{"items": []any{map[string]any{"metadata": map[string]any{"name": "pod"}}}})
		}
	})

	log, err := runSettleJob(context.Background(), a, scratchInputs(true), committed)
	_, missing := runSettleJob(context.Background(), a, scratchInputs(true), "kind: Job\n")

	require.NoError(t, err)
	assert.Equal(t, settledOn("openbao-0"), log, "the Job's log")
	assert.Equal(t, "POST /apis/batch/v1/namespaces/mitstack-node/jobs", (*asked)[0], "where the Job runs")
	assert.Regexp(t, `^mitstack-openbao-engine-settle-`, testutil.Field(t, started, "metadata", "name"), "a name apart from the hook's")
	assert.NotContains(t, started["metadata"], "annotations", "an annotation by which Argo CD would take the Job for a hook")
	assert.EqualValues(t, 0, testutil.Field(t, started, "spec", "backoffLimit"), "the pods after the first, whose logs alone the run would read")
	container := testutil.Item(t, started, "engine", "spec", "template", "spec", "containers")
	assert.Equal(t, "settle", testutil.Item(t, container, "MITSTACK_ENGINE_STEP", "env")["value"])
	assert.Equal(t, testToolsImage, container["image"])
	script := container["command"].([]any)[2]
	assert.Contains(t, script, `say "$member runs the Harbor engine of SHA-256 $hash"`, "the line the run reads each member by")
	assert.Contains(t, script, `say "reloading the Harbor engine on every member`, "the line the run reads a reload by")
	assert.Contains(t, script, `say "moved the Harbor engine from `, "the line the run reads a moved mount by")
	assert.ErrorContains(t, missing, "mitstack-openbao-engine-settle", "a repository without the Job")
}

func TestRunFromCronJob_StartsAJobWhoseNameKubernetesTakesUnderTheLongestLabel(t *testing.T) {
	in := scratchInputs(true)
	in.label = "a23456789-123456789-1234567890"
	require.True(t, labelPattern.MatchString(string(in.label)), "the longest label a run takes")
	var started struct {
		Metadata struct {
			Name   string
			Labels map[string]string
		}
	}
	a, _ := scratchAPI(t, func(w http.ResponseWriter, r *http.Request, _ []string) {
		switch {
		case r.Method == http.MethodPost:
			_ = json.NewDecoder(r.Body).Decode(&started)
			answerJSON(w, http.StatusCreated, map[string]any{})
		case r.URL.Query().Has("watch"):
			answerJSON(w, http.StatusOK, map[string]any{"object": map[string]any{"status": map[string]any{
				"conditions": []any{map[string]any{"type": "Complete", "status": "True"}}}}})
		default:
			answerJSON(w, http.StatusOK, map[string]any{"items": []any{map[string]any{"metadata": map[string]any{"name": "pod"}}}})
		}
	})

	_, err := runFromCronJob(context.Background(), a, in, "mitstack-harbor-engine-account")

	require.NoError(t, err)
	assert.LessOrEqual(t, len(started.Metadata.Name), 63, "the name %s", started.Metadata.Name)
	assert.Equal(t, string(in.label), started.Metadata.Labels[loopLabel], "the label that marks what the run made")
}

func TestCheckHarbor_ARunWithNoBucketJudgesOnlyThePostSyncJobsAndAsksScalewayForNoBucket(t *testing.T) {
	in := scratchInputs(true)
	in.harborOnDisk = true
	var calls harborCalls

	err := checkHarborWith(context.Background(), in, fakeHarborRun([]string{harborLibraryJob, harborPullAccountJob}, &calls))

	require.NoError(t, err, "a Harbor on its disks whose two PostSync Jobs ran")
	assert.Equal(t, []string{harborLibraryJob, harborPullAccountJob}, calls.judged, "the setup Jobs a Harbor with no bucket renders")
	assert.Zero(t, calls.bucketsAsked, "the buckets the run asks Scaleway for")
	assert.Equal(t, 1, calls.checks, "the Harbor check the run starts")
}

func TestCheckHarbor_ARunWithABucketJudgesTheKeyJobFirstAndAsksScalewayForTheBucket(t *testing.T) {
	var calls harborCalls

	err := checkHarborWith(context.Background(), scratchInputs(true), fakeHarborRun(setupJobs, &calls))

	require.NoError(t, err, "a Harbor on its bucket whose three setup Jobs ran in their sync order")
	assert.Equal(t, setupJobs, calls.judged, "the setup Jobs a Harbor with a bucket renders")
	assert.Equal(t, 1, calls.bucketsAsked, "the buckets the run asks Scaleway for")
	assert.Equal(t, 1, calls.checks, "the Harbor check the run starts")
}

func TestReadBucketAnswer_QuotesScalewaysRefusal(t *testing.T) {
	body := []byte(`<Error><Code>TooManyBuckets</Code><Message>You have attempted to create more buckets than are allowed for an account.</Message></Error>`)

	created, refusal := readBucketAnswer(400, body)

	assert.False(t, created, "a refused bucket")
	assert.Equal(t, "HTTP 400 TooManyBuckets: You have attempted to create more buckets than are allowed for an account.", refusal, "the quoted refusal")
}

func TestReadBucketAnswer_TakesABucketScalewayMadeOrTheRunHoldsAlready(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"a new bucket", 200, ""},
		{"the run's bucket from an earlier run", 409, `<Error><Code>BucketAlreadyOwnedByYou</Code><Message>owned</Message></Error>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			created, refusal := readBucketAnswer(tc.status, []byte(tc.body))

			assert.True(t, created, "readBucketAnswer(%d, %s)", tc.status, tc.body)
			assert.Empty(t, refusal, "no refusal")
		})
	}
}

func TestReadBucketAnswer_RefusesAnAnswerWithNoErrorDocument(t *testing.T) {
	created, refusal := readBucketAnswer(503, []byte("upstream timeout"))

	assert.False(t, created, "a failed bucket")
	assert.Equal(t, "HTTP 503: upstream timeout", refusal, "the quoted answer")
}

func TestBucketObjects_ReadsTheKeysAndTheNextPage(t *testing.T) {
	body := `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult><Name>mit7286-harbor</Name><IsTruncated>true</IsTruncated>
<Contents><Key>docker/registry/v2/blobs/sha256/1f/data</Key></Contents>
<Contents><Key>docker/registry/v2/repositories/check/_layers/link</Key></Contents>
<NextContinuationToken>1ueGcxLPRx1Tr</NextContinuationToken></ListBucketResult>`

	keys, next, err := bucketObjects([]byte(body))

	require.NoError(t, err, "reading the object list")
	assert.Equal(t, []string{"docker/registry/v2/blobs/sha256/1f/data", "docker/registry/v2/repositories/check/_layers/link"}, keys,
		"the objects on this page")
	assert.Equal(t, "1ueGcxLPRx1Tr", next, "the token of the next page")
}

func TestBucketObjects_EndsOnTheLastPage(t *testing.T) {
	keys, next, err := bucketObjects([]byte(`<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))

	require.NoError(t, err, "reading an empty object list")
	assert.Empty(t, keys, "an empty bucket")
	assert.Empty(t, next, "no next page")
}

func TestBucketDeleteAnswer_TakesADeletedOrAbsentBucket(t *testing.T) {
	for _, status := range []int{200, 204, 404} {
		assert.NoError(t, bucketDeleteAnswer(status, nil), "HTTP %d", status)
	}
}

func TestBucketDeleteAnswer_RefusesABucketScalewayKept(t *testing.T) {
	err := bucketDeleteAnswer(409, []byte(`<Error><Code>BucketNotEmpty</Code><Message>The bucket you tried to delete is not empty</Message></Error>`))

	require.Error(t, err, "a bucket Scaleway kept")
	assert.Contains(t, err.Error(), "BucketNotEmpty", "Scaleway's own code")
}

func TestScalewaySend_SendsAPayloadWithTheContentMD5S3AsksFor(t *testing.T) {
	tools := testutil.NewTools(t, map[string]string{"curl": "printf 200"})
	t.Setenv("PATH", tools.Dir+":"+os.Getenv("PATH"))

	status, _, err := scalewaySend(context.Background(), inputs{}, http.MethodPut, "https://bucket.example/?tagging", []byte("<Tagging/>"))

	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	calls := tools.Calls(t)
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0], " -H Content-MD5: 5MKq9Afjj8VFAV5vB64atA== ", "the header is the base64 of the payload's MD5, as openssl prints it")
}

func TestBucketToDelete_TakesOnlyABucketTaggedWithTheRunsLabel(t *testing.T) {
	ours, err := bucketToDelete(label, 200, bucketTagging(label))

	require.NoError(t, err, "the bucket the run tagged")
	assert.True(t, ours, "teardown deletes the bucket the run tagged")
}

func TestBucketToDelete_LeavesABucketThatIsGone(t *testing.T) {
	ours, err := bucketToDelete(label, 404, []byte(`<Error><Code>NoSuchBucket</Code><Message>gone</Message></Error>`))

	require.NoError(t, err, "no bucket is nothing to delete")
	assert.False(t, ours, "nothing to delete")
}

func TestBucketToDelete_RefusesABucketOfTheRunsNameThatCarriesNoTagOfTheRun(t *testing.T) {
	for name, c := range map[string]struct {
		status int
		body   []byte
	}{
		"a bucket another run tagged":        {200, bucketTagging("someone-else")},
		"an untagged bucket":                 {404, []byte(`<Error><Code>NoSuchTagSet</Code><Message>no tags</Message></Error>`)},
		"a tagging Scaleway refused to read": {403, []byte(`<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`)},
	} {
		t.Run(name, func(t *testing.T) {
			ours, err := bucketToDelete(label, c.status, c.body)

			require.Error(t, err, "teardown keeps a bucket it cannot prove the run's")
			assert.False(t, ours, "the bucket is kept")
			assert.Contains(t, err.Error(), label.harborBucket(), "the error names the bucket")
		})
	}
}

func jobStatusFrom(t *testing.T, raw string) jobStatus {
	t.Helper()
	var status jobStatus
	require.NoError(t, json.Unmarshal([]byte(raw), &status), "decoding a Job status")
	return status
}

// A failed pod with retries left and a condition that is not true both leave the Job running.
func TestJobEnded_EndsWithNoErrorOnlyOnATrueCompleteCondition(t *testing.T) {
	for status, ended := range map[string]bool{
		`{"failed":1,"conditions":[]}`:                                                  false,
		`{"conditions":[{"type":"Failed","status":"False"}]}`:                           false,
		`{"succeeded":1,"failed":1,"conditions":[{"type":"Complete","status":"True"}]}`: true,
	} {
		got, err := jobEnded(jobStatusFrom(t, status))

		assert.Equal(t, ended, got, "whether the Job with status %s ended", status)
		assert.NoError(t, err, "the Job with status %s", status)
	}
}

func TestJobEnded_FailsOnTheFailedConditionQuotingItsReason(t *testing.T) {
	ended, err := jobEnded(jobStatusFrom(t,
		`{"failed":2,"conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","message":"Job has reached the specified backoff limit"}]}`))

	assert.True(t, ended, "a failed Job")
	require.Error(t, err, "a failed Job")
	assert.Contains(t, err.Error(), "BackoffLimitExceeded: Job has reached the specified backoff limit", "the Job's own reason")
}
