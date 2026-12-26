package clusterrepo_test

// An observe reads the cluster repository and its seed from GitHub alone.

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
)

func TestObserve_ReadsTheClusterRepositoryAndItsSeedAndSaysWhy(t *testing.T) {
	const exists = "the cluster repository acme/shop-cluster exists"
	cases := []struct {
		name     string
		desired  []desiredOption
		hold     func(gh *fakeGitHub)
		state    clusterrepo.State
		repoName string
		detail   string
		observed contract.State
	}{
		{"a request that names no app", []desiredOption{withParam("appName", "")}, func(*fakeGitHub) {},
			clusterrepo.Unknown, "(unnamed)", `the cluster repository cannot be named: params["appName"] is empty`, contract.Unknown},
		{"a request without a GitHub token", []desiredOption{withGitHubSecret("token", "")}, func(*fakeGitHub) {},
			clusterrepo.Unknown, testRepo, "the cluster repository cannot be read: the GitHub connection is missing: secrets.github.token is empty, " +
				"so the cluster repository cannot be read, created or deleted; reconnect GitHub for this app and retry", contract.Unknown},
		{"a request without a GitHub owner", []desiredOption{withGitHubSecret("owner", "")}, func(*fakeGitHub) {},
			clusterrepo.Unknown, "/shop-cluster", "the cluster repository cannot be read: the GitHub connection names no owner: " +
				"secrets.github.owner is empty, so the cluster repository has no account to live in; reconnect GitHub for this app and retry", contract.Unknown},
		{"no repository", nil, func(*fakeGitHub) {},
			clusterrepo.Gone, testRepo, "the cluster repository acme/shop-cluster does not exist", contract.Absent},
		{"a repository without the mark", nil, func(gh *fakeGitHub) { gh.holdRepo("team") },
			clusterrepo.Unmarked, testRepo, "the repository acme/shop-cluster does not carry this subscription's mark, so it is not the cluster's", contract.Absent},
		{"a repository with the mark", nil, func(gh *fakeGitHub) { gh.holdRepo(clusterrepo.Mark(testBlock, testSub)...) },
			clusterrepo.Present, testRepo, exists, contract.Present},
		{"one created for the subscription and stopped before its mark", nil, func(gh *fakeGitHub) { gh.holdCreatedFor(testSub) },
			clusterrepo.Present, testRepo, exists, contract.Present},
		{"one created for the subscription and renamed before its mark", nil, func(gh *fakeGitHub) { gh.holdRenamed(testSub) },
			clusterrepo.Unknown, testRepo, "the cluster repository cannot be read: the repository acme/shop-cluster was created for this subscription and " +
				"goes by another name now, so nothing was changed; give it the name acme/shop-cluster again and retry", contract.Unknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gh := newFakeGitHub(t)
			tc.hold(gh)
			ref := contract.ResourceRef{Desired: desired(tc.desired...)}
			observe := func(read func(context.Context, contract.ResourceRef) (contract.Observation, error)) contract.Observation {
				obs, err := read(ctx(), ref)
				require.NoError(t, err)
				return obs
			}

			obs, err := clusterrepo.Observe(ctx(), ref.Desired, gh.dial)
			require.NoError(t, err)
			repository := observe(clusterrepo.RepositoryObserver{Dial: gh.dial}.ObserveResource)
			withoutSeed := observe(clusterrepo.SeedObserver{Dial: gh.dial}.ObserveResource)
			gh.holdFile(clusterrepo.SeedMarkerFile, "seed")
			withSeed := observe(clusterrepo.SeedObserver{Dial: gh.dial}.ObserveResource)

			assert.Equal(t, tc.state, obs.State, "the repository's state")
			assert.Equal(t, tc.repoName, obs.Name, "the repository's name")
			assert.Equal(t, tc.detail, obs.Describe())
			assert.Equal(t, tc.observed == contract.Absent, obs.Absent(), "whether the repository reads absent")
			if tc.desired != nil {
				assert.Nil(t, obs.Access, "the access of a request that cannot be dialled")
				assert.Empty(t, gh.madeCalls(), "calls for a request that cannot be dialled")
			} else {
				assert.Equal(t, "https://github.com/acme/shop-cluster", obs.URL)
				assert.Equal(t, testRepo, obs.Access.Repo.FullName(), "the repository of the access the observe read with")
			}
			want := contract.Observation{State: tc.observed, StatusDetail: tc.detail}
			wantWithoutSeed, wantWithSeed := want, want
			if tc.observed == contract.Present {
				want.Outputs = map[string]string{"repo": testRepo}
				wantWithoutSeed = contract.Observation{State: contract.Absent, StatusDetail: "the cluster repository acme/shop-cluster holds no cluster/README.md"}
				wantWithSeed.StatusDetail = "the cluster repository acme/shop-cluster holds the seed"
			}
			assert.Equal(t, want, repository, "the repository's observer")
			assert.Equal(t, wantWithoutSeed, withoutSeed, "the seed's observer before the seed")
			assert.Equal(t, wantWithSeed, withSeed, "the seed's observer once a file of the seed is there")
		})
	}
}

func TestObserve_AFailedGitHubReadIsAnError(t *testing.T) {
	gh := newFakeGitHub(t)
	gh.answerWith("GET /repos/"+testRepo, http.StatusInternalServerError, "")

	_, err := clusterrepo.Observe(ctx(), desired(), gh.dial)

	assert.EqualError(t, err, "reading acme/shop-cluster: github returned 500")
}

func TestRepositoryObserver_AMarkedRepositoryItsCheckFaultsReadsAbsentNamingEachProblem(t *testing.T) {
	gh := newFakeGitHub(t)
	gh.holdRepo(clusterrepo.Mark(testBlock, testSub)...)
	check := func(_ context.Context, _ contract.Desired, a *clusterrepo.Access) ([]string, error) {
		return []string{a.Repo.FullName() + " lacks a key", "another key is read-only"}, nil
	}

	obs, err := clusterrepo.RepositoryObserver{Dial: gh.dial, Check: check}.ObserveResource(ctx(), contract.ResourceRef{Desired: desired()})

	require.NoError(t, err)
	assert.Equal(t, contract.Observation{State: contract.Absent, StatusDetail: "acme/shop-cluster lacks a key; another key is read-only"}, obs)
}

func TestRepositoryObserver_ACheckThatFailsIsAnErrorAndOneOnlyAMarkedRepositoryRuns(t *testing.T) {
	gh := newFakeGitHub(t)
	checked := 0
	check := func(context.Context, contract.Desired, *clusterrepo.Access) ([]string, error) {
		checked++
		return nil, errors.New("listing the deploy keys: github returned 502")
	}
	observer := clusterrepo.RepositoryObserver{Dial: gh.dial, Check: check}

	_, goneErr := observer.ObserveResource(ctx(), contract.ResourceRef{Desired: desired()})
	gh.holdRepo(clusterrepo.Mark(testBlock, testSub)...)
	_, err := observer.ObserveResource(ctx(), contract.ResourceRef{Desired: desired()})

	require.NoError(t, goneErr)
	assert.EqualError(t, err, "listing the deploy keys: github returned 502")
	assert.Equal(t, 1, checked, "the check runs for the marked repository alone")
}
