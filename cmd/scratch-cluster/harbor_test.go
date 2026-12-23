// The run judges the setup Jobs its Harbor renders and its check Job, and reads Scaleway's answer to the bucket a run binds.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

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

// harborCalls records what checkHarbor asked of GitHub, the cluster and Scaleway.
type harborCalls struct {
	judged       []string
	bucketsAsked int
	checks       int
	engineRuns   int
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
		openBaoSync:    func(context.Context) (string, error) { return "the settle Job Succeeded", nil },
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

func TestOpenBaoSync_SaysHowEachHookEndedOrThatTheSyncRanNone(t *testing.T) {
	applied := map[string]any{"kind": "StatefulSet", "name": "openbao", "status": "Synced"}
	settled := map[string]any{"kind": "Job", "name": "mitstack-openbao-engine-settle", "hookType": "PostSync", "hookPhase": "Succeeded"}
	for _, tc := range []struct {
		name      string
		resources []any
		says      string
	}{
		{"a whole sync", []any{applied, settled}, ": mitstack-openbao-engine-settle Succeeded"},
		{"a sync that only healed an object", []any{applied}, " and ran no hook, so it says nothing of the engine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, asked := scratchAPI(t, func(w http.ResponseWriter, _ *http.Request, _ []string) {
				answerJSON(w, http.StatusOK, map[string]any{"status": map[string]any{"operationState": map[string]any{
					"finishedAt": syncStart, "syncResult": map[string]any{"resources": tc.resources}}}})
			})

			line, err := openBaoSync(context.Background(), a)

			require.NoError(t, err)
			assert.Equal(t, "Argo CD's last sync of component-openbao finished at 2026-12-08T03:00:00Z"+tc.says, line)
			assert.Equal(t, []string{"GET /apis/argoproj.io/v1alpha1/namespaces/argocd/applications/component-openbao"}, *asked)
		})
	}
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
