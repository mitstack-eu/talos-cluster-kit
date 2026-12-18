// The run judges the setup Jobs its Harbor renders and its check Job, and reads Scaleway's answer to the bucket a run binds.
package main

import (
	"context"
	"encoding/json"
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
}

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
	}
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
