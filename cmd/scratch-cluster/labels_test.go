// A run finds and removes only what carries its own label, at Hetzner, at Scaleway and in the test organisation.
package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const label = runLabel("mit7286")

func TestRunLabel_OwnsOnlyTheHetznerResourcesThatCarryItsLabel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		labels map[string]string
		owned  bool
	}{
		{"the kit's server of the run's subscription is the run's", map[string]string{
			"mitstack.dev/block": scratchBlock, "mitstack.dev/subscription": "sub_mit7286", "mitstack.dev/role": "node"}, true},
		{"the access server under the run's loop label is the run's", map[string]string{"mitstack.dev/loop": "mit7286"}, true},
		{"another session's loop label is not the run's", map[string]string{"mitstack.dev/loop": "mit-7094"}, false},
		{"a label that only begins with the run's is not the run's", map[string]string{"mitstack.dev/loop": "mit72860"}, false},
		{"another subscription that only begins with the run's is not the run's", map[string]string{
			"mitstack.dev/block": scratchBlock, "mitstack.dev/subscription": "sub_mit7286x"}, false},
		{"the run's subscription under another block is not the run's", map[string]string{
			"mitstack.dev/block": "another-block", "mitstack.dev/subscription": "sub_mit7286"}, false},
		{"the kit's helper of the run's subscription is the run's", map[string]string{
			"mitstack.dev/block": scratchBlock, "mitstack.dev/helper-of": "sub_mit7286", "mitstack.dev/role": "robot-helper"}, true},
		{"another subscription's helper is not the run's", map[string]string{
			"mitstack.dev/block": scratchBlock, "mitstack.dev/helper-of": "sub_mit7286x"}, false},
		{"a helper of the run's subscription under another block is not the run's", map[string]string{
			"mitstack.dev/block": "another-block", "mitstack.dev/helper-of": "sub_mit7286"}, false},
		{"an unlabelled primary IP is not the run's", map[string]string{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := label.ownsHetznerResource(tc.labels)

			assert.Equal(t, tc.owned, got, "ownsHetznerResource(%v)", tc.labels)
		})
	}
}

func TestRunSelectors_FindTheKitsClusterTheRunsOwnResourcesAndTheKitsHelpersOfTheRunsSubscription(t *testing.T) {
	in := inputs{label: label}

	assert.Equal(t, []string{
		"mitstack.dev/block=scratch-cluster,mitstack.dev/subscription=sub_mit7286",
		"mitstack.dev/loop=mit7286",
		"mitstack.dev/block=scratch-cluster,mitstack.dev/helper-of=sub_mit7286",
	}, runSelectors(in), "a helper carries no subscription label, so a teardown that missed its own selector would leave it")
}

func TestRunLabel_OwnsOnlyTheRepositoryMarkedWithItsSubscription(t *testing.T) {
	for _, tc := range []struct {
		name   string
		topics []string
		owned  bool
	}{
		{"the run's repository carries the scratch mark and its subscription", []string{"mitstack-scratch-cluster", "mitstack-sub-mit7286"}, true},
		{"another run's repository carries another subscription", []string{"mitstack-scratch-cluster", "mitstack-sub-mit7347"}, false},
		{"a repository with the subscription topic alone lacks the scratch mark", []string{"mitstack-sub-mit7286"}, false},
		{"a repository with no topics", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := label.ownsRepository(tc.topics)

			assert.Equal(t, tc.owned, got, "ownsRepository(%v)", tc.topics)
		})
	}
}

func TestRunLabel_OwnsOnlyTheToolsImageTagsItPushed(t *testing.T) {
	commit := "bb5dd48190a03ab21ee8e357951686313f2761e7"

	tag := label.toolsTag(commit)

	assert.Equal(t, "mit7286.bb5dd48190a0", tag, "the tag the run pushes its tools image under")
	assert.True(t, label.ownsToolsTag(tag), "the run owns its own tag")
	assert.False(t, runLabel("mit72860").ownsToolsTag(tag), "a longer label owns no tag of the run")
	assert.False(t, label.ownsToolsTag("mit-7347.bb5dd48190a0"), "the run owns no other run's tag")
	assert.False(t, label.ownsToolsTag("v0.208.0"), "the run owns no release tag")
}

func versionTagged(id int64, tags ...string) packageVersion {
	var v packageVersion
	v.ID = id
	v.Metadata.Container.Tags = tags
	return v
}

func TestOwnedVersions_AreTheRunsAloneWhileAnotherRunHoldsOne(t *testing.T) {
	versions := []packageVersion{versionTagged(1, "mit7286.bb5dd48190a0"), versionTagged(2, "mit-7347.bb5dd48190a0"),
		versionTagged(3, "mit7286.0123456789ab")}

	owned, shared := ownedVersions(label, versions)

	assert.Equal(t, []packageVersion{versions[0], versions[2]}, owned, "the run's own versions")
	assert.Empty(t, shared)
}

func TestOwnedVersions_LeaveOutOneThatAlsoCarriesAReleaseTag(t *testing.T) {
	versions := []packageVersion{versionTagged(1, "mit7286.bb5dd48190a0", "v0.208.0"), versionTagged(2, "mit7286.0123456789ab")}

	owned, shared := ownedVersions(label, versions)

	assert.Equal(t, []packageVersion{versions[1]}, owned, "only a version whose every tag is the run's")
	assert.Equal(t, []packageVersion{versions[0]}, shared, "the version the run names and leaves alone")
}

func TestOwnedVersions_LeaveOutEveryReleaseAndEveryUntaggedOne(t *testing.T) {
	versions := []packageVersion{versionTagged(1, "v0.208.0"), versionTagged(2, "v0.207.0", "latest"), versionTagged(3),
		versionTagged(4, "mit7286.bb5dd48190a0")}

	owned, shared := ownedVersions(label, versions)

	assert.Equal(t, []packageVersion{versions[3]}, owned)
	assert.Empty(t, shared)
}

func TestSweepGitHub_NeverDeletesTheKitsPackageEvenWhenEveryVersionIsTheRuns(t *testing.T) {
	const versions = "/orgs/mitstack-eu/packages/container/talos-cluster-kit-tools/versions"

	deleted, err := sweptGitHub(t, map[string]string{
		"/orgs/scratch-owner/repos": `[]`,
		versions:                    `[{"id": 2, "metadata": {"container": {"tags": ["mit7286.bb5dd48190a0"]}}}]`,
	})

	require.NoError(t, err, "sweeping GitHub")
	assert.Equal(t, []string{versions + "/2"}, deleted, "what the teardown deletes")
}

func TestSweepGitHub_DeletesTheRepositoryInItsOrganisationAndTheRunsImageInTheKits(t *testing.T) {
	deleted, err := sweptGitHub(t, map[string]string{
		"/orgs/scratch-owner/repos":                   `[{"name": "mit7286-cluster"}, {"name": "docs"}]`,
		"/repos/scratch-owner/mit7286-cluster/topics": `{"names": ["mitstack-scratch-cluster", "mitstack-sub-mit7286"]}`,
		"/repos/scratch-owner/docs/topics":            `{"names": []}`,
		"/orgs/mitstack-eu/packages/container/talos-cluster-kit-tools/versions": `[
			{"id": 1, "metadata": {"container": {"tags": ["v0.208.0"]}}},
			{"id": 2, "metadata": {"container": {"tags": ["mit7286.bb5dd48190a0"]}}}]`,
	})

	require.NoError(t, err, "sweeping GitHub")
	assert.Equal(t, []string{
		"/repos/scratch-owner/mit7286-cluster",
		"/orgs/mitstack-eu/packages/container/talos-cluster-kit-tools/versions/2",
	}, deleted, "what the teardown deletes")
}

func TestSweepGitHub_FailsNamingTheKitsPackageWhenTheTokenCannotSeeIt(t *testing.T) {
	_, err := sweptGitHub(t, map[string]string{"/orgs/scratch-owner/repos": `[]`})

	assert.ErrorContains(t, err, "/orgs/mitstack-eu/packages/container/talos-cluster-kit-tools/versions", "the image left behind")
}

// sweptGitHub is what the run's teardown deletes at a GitHub that holds answers by path, and 404s every other read.
func sweptGitHub(t *testing.T, answers map[string]string) (deleted []string, err error) {
	t.Helper()
	in := inputs{label: label, githubOwner: "scratch-owner"}
	gh := newGitHub(in)
	gh.http.Transport = roundTrip(func(req *http.Request) (*http.Response, error) {
		answer := httptest.NewRecorder()
		body, known := answers[req.URL.Path]
		switch {
		case req.Method == http.MethodDelete:
			deleted = append(deleted, req.URL.Path)
			answer.WriteHeader(http.StatusNoContent)
		case known:
			_, _ = answer.WriteString(body)
		default:
			answer.WriteHeader(http.StatusNotFound)
		}
		return answer.Result(), nil
	})
	err = sweepGitHub(t.Context(), in, gh)
	return deleted, err
}

func TestRunLabel_NamesHarborsBucketAfterTheRun(t *testing.T) {
	assert.Equal(t, "mit7286-harbor", label.harborBucket(), "the bucket the run asks Scaleway for")
	assert.True(t, label.ownsBucket("mit7286-harbor"), "the run owns its bucket")
	assert.False(t, label.ownsBucket("mit-7347-harbor"), "the run owns no other run's bucket")
	assert.False(t, label.ownsBucket("mitstack-backups"), "the run owns no bucket outside its name")
}

func TestRefuseTakenRepository_RefusesAnOwnerWhoseRepositoryOfTheRunsNameLacksTheRunsMark(t *testing.T) {
	for _, topics := range [][]string{nil, {"go"}, {"mitstack-scratch-cluster", "mitstack-sub-mit7347"}} {
		repos := []repository{{Name: "platform"}, {Name: "mit7286-cluster", Topics: topics}}

		err := refuseTakenRepository(label, repos)

		require.Error(t, err, "a repository named mit7286-cluster with the topics %v", topics)
		assert.Contains(t, err.Error(), "mit7286-cluster", "the refusal names the repository")
		assert.Contains(t, err.Error(), keyGitHubOwner, "the refusal names the key that chose the owner")
	}
}

func TestRefuseTakenRepository_TakesAnOwnerHoldingOtherRepositoriesOrTheRunsOwn(t *testing.T) {
	for _, tc := range []struct {
		name  string
		repos []repository
	}{
		{"an empty organisation", nil},
		{"an organisation's own repositories", []repository{{Name: "platform", Topics: []string{"go"}}, {Name: "docs"}}},
		{"another run's repository", []repository{{Name: "mit7347-cluster", Topics: []string{"mitstack-scratch-cluster", "mitstack-sub-mit7347"}}}},
		{"the run's own repository from an earlier run", []repository{{Name: "mit7286-cluster", Topics: []string{"mitstack-scratch-cluster", "mitstack-sub-mit7286"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := refuseTakenRepository(label, tc.repos)

			assert.NoError(t, err, "refuseTakenRepository(%v)", tc.repos)
		})
	}
}
