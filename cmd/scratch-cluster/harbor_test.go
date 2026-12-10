// The run judges Harbor's three setup Jobs and its check Job, and reads Scaleway's answer to its bucket.
package main

import (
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

	lines, err := judgeSetupJobs(allInRepository(), started)

	require.NoError(t, err, "three Jobs in their sync order")
	require.Len(t, lines, 3, "one line per Job")
	assert.Contains(t, lines[0], harborKeySyncJob, "the key Job comes first")
	assert.Contains(t, lines[0], "2026-12-08T03:00:00Z", "each line names the Job's start time")
}

func TestJudgeSetupJobs_ReportsEachJobMissingFromTheRepositoryAndTheCluster(t *testing.T) {
	lines, err := judgeSetupJobs(map[string]bool{}, map[string]time.Time{})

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

	_, err := judgeSetupJobs(allInRepository(), started)

	require.Error(t, err, "a PostSync Job before the key Job")
	assert.Contains(t, err.Error(), harborLibraryJob, "the report names the Job out of order")
}

func TestJudgeSetupJobs_ReportsAJobInTheRepositoryThatNeverStarted(t *testing.T) {
	started := map[string]time.Time{harborKeySyncJob: syncStart}

	_, err := judgeSetupJobs(allInRepository(), started)

	require.Error(t, err, "two PostSync Jobs never started")
	assert.Contains(t, err.Error(), harborLibraryJob+" is in the cluster repository and left no Job or Event on the cluster", "the library Job")
	assert.Contains(t, err.Error(), harborPullAccountJob+" is in the cluster repository and left no Job or Event on the cluster",
		"the pull account Job")
	assert.Contains(t, err.Error(), "Events for about an hour", "the reason a sync older than that reads the same")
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

func TestJobEnded_WaitsWhileAFailedPodLeavesRetriesLeft(t *testing.T) {
	ended, err := jobEnded(jobStatusFrom(t, `{"failed":1,"conditions":[]}`))

	assert.False(t, ended, "a Job with one failed pod and no end condition")
	assert.NoError(t, err, "a Job still running")
}

func TestJobEnded_EndsOnTheCompleteCondition(t *testing.T) {
	ended, err := jobEnded(jobStatusFrom(t, `{"succeeded":1,"failed":1,"conditions":[{"type":"Complete","status":"True"}]}`))

	assert.True(t, ended, "a complete Job")
	assert.NoError(t, err, "a Job that succeeded after a retry")
}

func TestJobEnded_FailsOnTheFailedConditionQuotingItsReason(t *testing.T) {
	ended, err := jobEnded(jobStatusFrom(t,
		`{"failed":2,"conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","message":"Job has reached the specified backoff limit"}]}`))

	assert.True(t, ended, "a failed Job")
	require.Error(t, err, "a failed Job")
	assert.Contains(t, err.Error(), "BackoffLimitExceeded: Job has reached the specified backoff limit", "the Job's own reason")
}

func TestJobEnded_IgnoresAConditionThatIsNotTrue(t *testing.T) {
	ended, err := jobEnded(jobStatusFrom(t, `{"conditions":[{"type":"Failed","status":"False"}]}`))

	assert.False(t, ended, "a Failed condition reading False")
	assert.NoError(t, err, "a Job still running")
}
