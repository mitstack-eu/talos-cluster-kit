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
	assert.Contains(t, err.Error(), harborLibraryJob+" is in the cluster repository and never started on the cluster", "the library Job")
	assert.Contains(t, err.Error(), harborPullAccountJob+" is in the cluster repository and never started on the cluster", "the pull account Job")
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
