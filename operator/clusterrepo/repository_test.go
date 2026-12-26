package clusterrepo_test

// A Talos cluster's repository is dialled, read, created, marked, seeded and deleted.

import (
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/capabilities/github/landing"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/block-kit/verify/kittest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
)

func refusal(t *testing.T, err error) *handler.Refused {
	t.Helper()
	var refused *handler.Refused
	require.ErrorAs(t, err, &refused, "the error is a block-kit refusal: %v", err)
	return refused
}

func TestDial_RefusesARequestWhoseGitHubConnectionCannotBeActedOnBeforeAnyCall(t *testing.T) {
	cases := []struct {
		name                   string
		desired                []desiredOption
		appName, class, detail string
	}{
		{"a request with no GitHub token", []desiredOption{withGitHubSecret("token", "")}, testApp,
			"missing-github-access", "secrets.github.token is empty"},
		{"a request naming no GitHub owner", []desiredOption{withGitHubSecret("owner", "")}, testApp,
			"missing-github-access", "secrets.github.owner is empty"},
		{"an app name GitHub takes as no repository name", nil, "shop/x",
			"invalid-param", "the cluster repository name is not usable"},
		{"a subscription id longer than a GitHub topic", []desiredOption{withSubscription("sub_" + strings.Repeat("a", 50))}, testApp,
			"invalid-subscription", "at most 50 lowercase letters, digits and hyphens"},
		{"a GitHub endpoint the operator's allowlist does not name", []desiredOption{withGitHubEndpoint("https://github.attacker.example")}, testApp,
			"untrusted-api-base", "github api base rejected"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gh := newFakeGitHub(t)

			_, err := gh.dial(desired(tc.desired...), tc.appName)

			r := refusal(t, err)
			assert.Equal(t, tc.class, r.Class, "the refusal's class")
			assert.Contains(t, r.Detail, tc.detail, "the refusal's detail")
			assert.Empty(t, gh.bases, "no GitHub client is built for a refused request")
			assert.Empty(t, gh.madeCalls(), "no call reaches GitHub")
		})
	}
}

func TestDial_TakesGitHubsOwnAPIWhenTheRequestNamesNoEndpoint(t *testing.T) {
	gh := newFakeGitHub(t)

	a, err := gh.dial(desired(), testApp)

	require.NoError(t, err)
	assert.Equal(t, []string{"https://api.github.com"}, gh.bases, "the base the client is built on")
	assert.Equal(t, testToken, gh.clientOf, "the client carries the request's token")
	assert.Equal(t, clusterrepo.Repo{Owner: testOwner, Name: "shop-cluster"}, a.Repo)
	assert.Equal(t, testSub, a.SubscriptionID())
}

func TestDialApp_DialsTheRepositoryOfTheAppTheRequestNamesAndRefusesARequestThatNamesNone(t *testing.T) {
	gh := newFakeGitHub(t)

	a, err := clusterrepo.DialApp(desired(), testBlock, gh.client)
	require.NoError(t, err)
	_, missing := clusterrepo.DialApp(desired(withParam("appName", "")), testBlock, gh.client)

	assert.Equal(t, clusterrepo.Repo{Owner: testOwner, Name: "shop-cluster"}, a.Repo)
	assert.Equal(t, "missing-param", refusal(t, missing).Class)
	assert.Equal(t, `the app name is required to name the cluster repository: params["appName"] is empty`, refusal(t, missing).Detail)
}

func TestFor_NamesTheAppsClusterRepositoryAndItsAddress(t *testing.T) {
	repo := clusterrepo.For("acme", "shop")

	assert.Equal(t, "acme/shop-cluster", repo.FullName())
	assert.Equal(t, "https://github.com/acme/shop-cluster", repo.URL())
}

func TestMark_IsTheBlocksTopicAndTheSubscriptionsTopicInLowercase(t *testing.T) {
	assert.Equal(t, []string{"mitstack-hcloud-talos-cluster", "mitstack-sub-ab12"}, clusterrepo.Mark(testBlock, testSub))
	assert.Equal(t, "mitstack-sub-ab12", clusterrepo.SubscriptionTopic(testSub))
}

func TestCarriesMark_RequiresBothTopicsOfTheMark(t *testing.T) {
	carries := func(topics ...string) bool { return clusterrepo.CarriesMark(topics, testBlock, testSub) }

	assert.True(t, carries("team", "mitstack-"+testBlock, "mitstack-sub-ab12"), "both topics among others")
	assert.False(t, carries("mitstack-"+testBlock), "the block's topic alone")
	assert.False(t, carries("mitstack-sub-ab12"), "the subscription's topic alone")
	assert.False(t, carries("mitstack-another-"+testBlock, "mitstack-sub-ab12"), "another block's topic")
}

func TestRead_ReadsWhetherTheRepositoryExistsAndCarriesTheSubscriptionsMark(t *testing.T) {
	cases := []struct {
		name string
		hold func(gh *fakeGitHub)
		want clusterrepo.Read
	}{
		{"no repository", func(*fakeGitHub) {}, clusterrepo.Read{}},
		{"a person's repository with half the mark and no description", func(gh *fakeGitHub) { gh.holdRepo("mitstack-" + testBlock) }, clusterrepo.Read{Exists: true}},
		{"a repository with the mark and no description, as an earlier release made it", func(gh *fakeGitHub) {
			gh.holdRepo("team", "mitstack-hcloud-talos-cluster", "mitstack-sub-ab12")
		}, clusterrepo.Read{Exists: true, Marked: true}},
		{"one created for the subscription and stopped before its mark", func(gh *fakeGitHub) { gh.holdCreatedFor(testSub) },
			clusterrepo.Read{Exists: true, Marked: true, Unfinished: true}},
		{"one created for another subscription", func(gh *fakeGitHub) { gh.holdCreatedFor("sub_other") }, clusterrepo.Read{Exists: true}},
		{"one created for another subscription and renamed", func(gh *fakeGitHub) { gh.holdRenamed("sub_other") }, clusterrepo.Read{Exists: true}},
		{"one created for the subscription that a person committed to since", func(gh *fakeGitHub) {
			gh.holdCreatedFor(testSub)
			gh.commits = append(gh.commits, "My own work")
		}, clusterrepo.Read{Exists: true}},
		{"one another call marks and seeds during the read, renamed since", func(gh *fakeGitHub) {
			gh.holdRenamed(testSub)
			gh.beforeCall = func(call string) {
				if strings.HasSuffix(call, "/commits") {
					gh.repos[testRepo] = clusterrepo.Mark(testBlock, testSub)
					gh.commits = append(gh.commits, "Seed "+clusterrepo.SeedMarkerFile)
				}
			}
		}, clusterrepo.Read{Exists: true, Marked: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gh := newFakeGitHub(t)
			tc.hold(gh)

			got, err := gh.access(t).Read(ctx())

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestEnsure_CreatesAPrivateRepositoryMarksItBesideGitHubsOwnTopicsAndSeedsBothDirectories(t *testing.T) {
	gh := newFakeGitHub(t)
	gh.createdTopics = []string{"team-infra"}

	err := gh.access(t).Ensure(ctx(), clusterrepo.Read{})

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"name": "shop-cluster", "private": true, "auto_init": true,
		"description": "Created by mitstack for subscription " + testSub}, gh.bodies["POST /orgs/acme/repos"])
	assert.Equal(t, []string{"team-infra", "mitstack-hcloud-talos-cluster", "mitstack-sub-ab12"}, gh.topics())
	for path, content := range map[string]string{
		clusterrepo.SeedMarkerFile: "# cluster\n\nArgo CD applies every manifest in this directory to the cluster.\n",
		"repository-credentials/README.md": "# repository-credentials\n\n" +
			"Each app slice commits its repository Secret and Role here, and the cluster's token renewal writes the Secret's password.\n",
	} {
		file, ok := gh.file(path)
		require.True(t, ok, "the seed writes %s", path)
		assert.Equal(t, content, file.content, "the content of %s", path)
		assert.Equal(t, "Seed "+path+"\n\n"+observe.GitHubSubscriptionTrailer(testSub), file.message, "the commit message of %s", path)
	}
}

func TestEnsure_ChangesOnlyWhatTheRepositoryLacksAndLeavesNoSnykPolicyInIt(t *testing.T) {
	const credentials, contents, earlier = "repository-credentials/README.md", "PUT /repos/acme/shop-cluster/contents/", "version: v1.25.1\n"
	const deletes = "DELETE /repos/acme/shop-cluster/contents/.snyk"
	marked := clusterrepo.Read{Exists: true, Marked: true}
	for _, tc := range []struct {
		name    string
		held    []string
		read    clusterrepo.Read
		changes []string
		deleted map[string]any
	}{
		{"a new cluster's repository is created, marked and seeded with no .snyk", nil, clusterrepo.Read{},
			[]string{"POST /orgs/acme/repos", "PUT /repos/acme/shop-cluster/topics", contents + clusterrepo.SeedMarkerFile, contents + credentials}, nil},
		{"a marked repository lacking one file of the seed has only that one written", []string{clusterrepo.SeedMarkerFile}, marked, []string{contents + credentials}, nil},
		{"a seeded repository holding no .snyk has nothing written or deleted", []string{clusterrepo.SeedMarkerFile, credentials}, marked, nil, nil},
		{"a seeded repository holding an earlier release's .snyk has only that file deleted, by its blob, in a commit naming the subscription",
			[]string{clusterrepo.SeedMarkerFile, credentials, ".snyk"}, marked, []string{deletes},
			map[string]any{"message": "Delete .snyk\n\n" + observe.GitHubSubscriptionTrailer(testSub), "sha": landing.BlobHash([]byte(earlier))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gh := newFakeGitHub(t)
			for _, path := range tc.held {
				gh.holdFile(path, earlier)
			}

			err := gh.access(t).Ensure(ctx(), tc.read)

			require.NoError(t, err)
			assert.ElementsMatch(t, tc.changes, slices.Collect(maps.Keys(gh.bodies)), "the calls that change the repository, each sending a body")
			assert.Equal(t, tc.deleted, gh.bodies[deletes], "the body of the delete")
		})
	}
}

func TestEnsure_ASnykPolicyDeleteGitHubRefusesNamesTheFileAndKeepsTheTokenOutOfTheError(t *testing.T) {
	gh := newFakeGitHub(t)
	gh.holdFile(".snyk", "version: v1.25.1\n")
	gh.answerWith("DELETE /repos/acme/shop-cluster/contents/.snyk", http.StatusConflict, `{"message":"sha does not match","token":"`+testToken+`"}`)

	err := gh.access(t).Ensure(ctx(), clusterrepo.Read{Exists: true, Marked: true})

	require.ErrorContains(t, err, "deleting .snyk in the cluster repository acme/shop-cluster: github returned 409")
	assert.NotContains(t, err.Error(), testToken, "the error carries no token")
}

func TestEnsure_ACreateGitHubRefusesNamesTheRepositoryAndKeepsTheTokenOutOfTheError(t *testing.T) {
	gh := newFakeGitHub(t)
	gh.answerWith("POST /orgs/acme/repos", http.StatusUnprocessableEntity, `{"message":"name already exists","token":"`+testToken+`"}`)

	err := gh.access(t).Ensure(ctx(), clusterrepo.Read{})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "creating the cluster repository acme/shop-cluster: ")
	assert.Contains(t, err.Error(), "returned 422")
	assert.NotContains(t, err.Error(), testToken, "the error carries no token")
}

// subscribe is what an operator does with its cluster repository in one call.
func subscribe(a *clusterrepo.Access) error {
	read, err := a.Read(ctx())
	if err != nil {
		return err
	}
	if err := a.RefuseUnmarked(read); err != nil {
		return err
	}
	return a.Ensure(ctx(), read)
}

func TestEnsure_ACreateStoppedAtAnyCallIsFinishedByAnotherInstance(t *testing.T) {
	runs := 0
	for stop := range kittest.StopAtEachCall(http.DefaultTransport) {
		runs++
		gh := newFakeGitHub(t)
		first, second := gh.instance(t, stop), gh.instance(t, http.DefaultTransport)
		notRefused := func(a *clusterrepo.Access) func() {
			return func() {
				var refused *handler.Refused
				if err := subscribe(a); errors.As(err, &refused) {
					t.Errorf("%s: a stopped create ends in the refusal %s: %s", stop, refused.Class, refused.Detail)
				}
			}
		}

		stop.Between(notRefused(first), notRefused(second))

		require.NoError(t, subscribe(second), "%s: the subscribe sent again", stop)
		assert.Equal(t, clusterrepo.Mark(testBlock, testSub), gh.topics(), "%s: the mark", stop)
		assert.Len(t, gh.files, 2, "%s: the seed's files", stop)
		assert.Equal(t, []string{firstCommit, seedCommit(clusterrepo.SeedMarkerFile), seedCommit("repository-credentials/README.md")}, gh.commits, "%s: each commit once", stop)
	}
	t.Logf("%d runs of a create, each stopped at another place but the first", runs)
}

func seedCommit(path string) string {
	return "Seed " + path + "\n\n" + observe.GitHubSubscriptionTrailer(testSub)
}

func TestEnsure_ARepositoryThatIsNotTheSubscriptionsOrWasRenamedStaysUnchanged(t *testing.T) {
	for name, tc := range map[string]struct {
		hold  func(gh *fakeGitHub)
		class string
	}{
		"a person's own of the right name":            {func(gh *fakeGitHub) { gh.holdRepo() }, "repository-not-marked"},
		"another subscription's":                      {func(gh *fakeGitHub) { gh.holdCreatedFor("sub_other") }, "repository-not-marked"},
		"the subscription's, renamed before its mark": {func(gh *fakeGitHub) { gh.holdRenamed(testSub) }, "repository-renamed"},
	} {
		t.Run(name, func(t *testing.T) {
			gh := newFakeGitHub(t)
			tc.hold(gh)

			err := subscribe(gh.access(t))

			assert.Equal(t, tc.class, refusal(t, err).Class)
			assert.Empty(t, gh.bodies, "no call that changes anything is sent")
		})
	}
}

func TestEnsure_ARepositoryAPersonTookOverAndRenamedLeavesItsNameFree(t *testing.T) {
	gh := newFakeGitHub(t)
	gh.holdRenamed(testSub)
	gh.commits = append(gh.commits, "My own work")

	err := subscribe(gh.access(t))

	require.NoError(t, err)
	assert.Contains(t, gh.madeCalls(), "POST /orgs/acme/repos")
	assert.ElementsMatch(t, clusterrepo.Mark(testBlock, testSub), gh.topics())
}

func TestEnsure_ARepositoryAnotherCallCreatedFirstIsAWaitThatIsAskedAgain(t *testing.T) {
	gh := newFakeGitHub(t)
	gh.holdCreatedFor(testSub)

	err := gh.access(t).Ensure(ctx(), clusterrepo.Read{})

	var waiting *handler.Waiting
	require.ErrorAs(t, err, &waiting)
	assert.True(t, waiting.Redrive, "the platform sends the subscribe again")
	assert.Empty(t, gh.topics(), "a repository this call did not create is not marked before it is read")
}

func TestRefuseUnmarked_RefusesOnlyARepositoryThatExistsWithoutTheMark(t *testing.T) {
	gh := newFakeGitHub(t)
	a := gh.access(t)

	err := a.RefuseUnmarked(clusterrepo.Read{Exists: true})

	r := refusal(t, err)
	assert.Equal(t, "repository-not-marked", r.Class)
	assert.Equal(t, "the repository acme/shop-cluster exists but does not carry this subscription's mark, the topics "+
		"mitstack-hcloud-talos-cluster and mitstack-sub-ab12, so nothing was changed. Add both topics if it is this cluster's "+
		"repository, or move it out of the way, and retry", r.Detail)
	assert.NoError(t, a.RefuseUnmarked(clusterrepo.Read{Exists: true, Marked: true}), "a marked repository")
	assert.NoError(t, a.RefuseUnmarked(clusterrepo.Read{}), "no repository")
}

func TestDeleteOwn_DeletesTheSubscriptionsOwnRepositoryAloneAndSaysWhichItDid(t *testing.T) {
	const (
		deleting = "deleting the cluster repository"
		keeping  = "keeping the repository acme/shop-cluster, which does not carry this subscription's mark"
	)
	for name, tc := range map[string]struct {
		hold func(gh *fakeGitHub)
		said []string
	}{
		"its own":                          {func(gh *fakeGitHub) { gh.holdRepo(clusterrepo.Mark(testBlock, testSub)...) }, []string{deleting}},
		"its own, cut off before its mark": {func(gh *fakeGitHub) { gh.holdCreatedFor(testSub) }, []string{deleting}},
		"another subscription's":           {func(gh *fakeGitHub) { gh.holdCreatedFor("sub_other") }, []string{keeping}},
		"none":                             {func(*fakeGitHub) {}, nil},
		"its own, renamed before its mark": {func(gh *fakeGitHub) { gh.holdRenamed(testSub) }, []string{keeping}},
	} {
		t.Run(name, func(t *testing.T) {
			gh := newFakeGitHub(t)
			tc.hold(gh)
			var said []string

			err := gh.access(t).DeleteOwn(ctx(), func(step string) { said = append(said, step) })

			require.NoError(t, err)
			assert.Equal(t, tc.said, said)
			assert.Equal(t, slices.Contains(said, deleting), slices.Contains(gh.madeCalls(), "DELETE /repos/acme/shop-cluster"), "a delete is sent")
		})
	}
}

func TestCall_SendsTheTokenAndGitHubsAPIVersionAndAJSONBody(t *testing.T) {
	gh := newFakeGitHub(t)

	status, _, err := gh.access(t).Call(ctx(), http.MethodPost, "/anything", map[string]any{"k": "v"})

	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, status)
	h := gh.headers["POST /anything"]
	assert.Equal(t, "Bearer "+testToken, h.Get("Authorization"))
	assert.Equal(t, "application/vnd.github+json", h.Get("Accept"))
	assert.Equal(t, "2022-11-28", h.Get("X-GitHub-Api-Version"))
	assert.Equal(t, "application/json", h.Get("Content-Type"))
	assert.Equal(t, map[string]any{"k": "v"}, gh.bodies["POST /anything"])
}

func TestCall_ReadsAtMostItsLimitOfAnAnswer(t *testing.T) {
	gh := newFakeGitHub(t)
	gh.answerWith("GET /big", http.StatusOK, strings.Repeat("x", 70<<10))
	a := gh.access(t)

	_, whole, err := a.Call(ctx(), http.MethodGet, "/big", nil)
	require.NoError(t, err)
	_, limited, err := a.CallLimited(ctx(), http.MethodGet, "/big", nil, 100)
	require.NoError(t, err)

	assert.Len(t, whole, 64<<10, "Call reads at most 64 KiB")
	assert.Len(t, limited, 100, "CallLimited reads at most its limit")
}
