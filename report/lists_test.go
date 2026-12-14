package report_test

// The node report names each Application's applied objects by a digest and sends the lists the platform wants apart.

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	clusterRootList           = "sha256:62dcee5ef135fa2701256bdd6f11dc17c992a25260a42fd34d344089a8781e98"
	repositoryCredentialsList = "sha256:e7d0b570618d6e7a64829b4b258c59384f9f2be2d218685b08415dd5652dc3f7"
	shopList                  = "sha256:4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"
)

// namedDigests is the digest each Application of a posted report names by its name, nil for none, failing on an
// Application that carries its list inline.
func namedDigests(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var body map[string]any
	require.NoError(t, json.Unmarshal(raw, &body))
	out := map[string]any{}
	for _, app := range applicationsOf(body) {
		assert.NotContains(t, app, "resources", "%s carries its list inside the report", app["name"])
		out[app["name"].(string)] = app["resourcesDigest"]
	}
	return out
}

// sentDigests is the digest of each list every list post carried, in the order it was sent.
func sentDigests(t *testing.T, posted *postedReport) []string {
	t.Helper()
	out := []string{}
	for _, post := range posted.listPosts {
		var sent struct {
			Lists []json.RawMessage `json:"lists"`
		}
		require.NoError(t, json.Unmarshal(post.raw, &sent))
		for _, list := range sent.Lists {
			out = append(out, fmt.Sprintf("sha256:%x", sha256.Sum256(list)))
		}
	}
	return out
}

func TestReport_SendsEachListThePlatformWantsOnceUnderTheReportTokenAndNoListItHolds(t *testing.T) {
	server, posted := fakePlatform(t, 0)
	posted.lists[clusterRootList] = json.RawMessage(`[]`)

	_, _, out, err := runScriptOn(t, server, posted, kubectlWith(applicationsRead,
		`jq '.items += [.items[-1] | .metadata.name = "shop-copy"]' testdata/applications.json`), nil)

	require.NoError(t, err, out)
	assert.Equal(t, map[string]any{"cluster-root": clusterRootList, "repository-credentials": repositoryCredentialsList,
		"shop": shopList, "shop-copy": shopList}, namedDigests(t, posted.raw), "each list is named by the digest of its exact bytes")
	require.Len(t, posted.listPosts, 1)
	assert.Equal(t, "Bearer "+reportToken, posted.listPosts[0].authorization)
	assert.ElementsMatch(t, []string{repositoryCredentialsList, shopList}, sentDigests(t, posted),
		"a list two Applications share goes once, and the list the platform holds stays home")

	_, _, out, err = runScriptOn(t, server, posted, nil, nil)
	require.NoError(t, err, "a report the platform answers 204, holding each list it names, failed:\n%s", out)
	assert.Len(t, posted.listPosts, 1, "a report whose lists the platform holds sends none")
}

func TestReport_ThatCannotSendItsListsStillSetsTheDayLongTTLAndExitsNonZeroNamingWhy(t *testing.T) {
	for name, tc := range map[string]struct {
		status                        int
		answer, refusal, reportAnswer string
		says                          string
	}{
		"the platform answers 503": {status: http.StatusServiceUnavailable,
			says: "report: the platform did not take the lists: HTTP 503"},
		"the platform answers 400 naming why": {status: http.StatusBadRequest, answer: "no lists\n",
			says: "report: the platform did not take the lists: HTTP 400: no lists"},
		"the platform answers 202": {status: http.StatusAccepted,
			says: "report: the platform did not take the lists: HTTP 202"},
		"the platform answers 200 naming neither what it stored nor what it refused": {status: http.StatusOK, answer: `{}`,
			says: "report: the platform's answer to the lists does not name what it stored and refused as JSON arrays"},
		"the platform answers 200 leaving a list it was sent unnamed": {status: http.StatusOK, answer: `{"stored":[],"refused":[]}`,
			says: "report: the platform's answer to the lists neither stores nor refuses the list " + clusterRootList},
		"the platform refuses each list": {refusal: "the cluster's lists pass 64 MiB",
			says: "report: the platform refused the list " + clusterRootList + ": the cluster's lists pass 64 MiB"},
		"the platform answers the report 200 naming no lists it wants": {reportAnswer: `{}`,
			says: "report: the platform's answer to the report does not name the lists it wants as JSON"},
	} {
		t.Run(name, func(t *testing.T) {
			server, posted := fakePlatform(t, 0)
			posted.listsStatus, posted.listsAnswer, posted.refusal, posted.reportAnswer = tc.status, tc.answer, tc.refusal, tc.reportAnswer
			failed := "[" + reportJob("mitstack-node", "mitstack-node-report-old-failed", "mitstack-node-report", failedRun, noTTL) + "]"

			tools, _, out, err := runScriptOn(t, server, posted, map[string]string{"kubectl": kubectlAnswering(map[string]string{
				workloadsRead: withJobs(failed), "patch jobs.batch": "echo patched"})}, nil)

			require.Error(t, err, "a run whose lists the platform did not store passed:\n%s", out)
			assert.Contains(t, out, tc.says)
			assert.Equal(t, 1, posted.posts, "the report the platform took")
			assert.Equal(t, tc.reportAnswer == "", len(posted.listPosts) > 0, "a list goes only where the report's answer names it")
			assert.Equal(t, []string{"kubectl " + selfCheck, ttlPatch + " mitstack-node-report-old-failed"}, ttlStepCalls(t, tools),
				"the run still gives its finished Jobs the one-day TTL")
		})
	}
}
