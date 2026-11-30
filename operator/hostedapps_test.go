package operator_test

// A cluster's hosted apps are the namespaces its newest node report lists labelled with a subscription, each the requesting org's.

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/operator"
)

const fixtureCallbackToken = "events-callback-token-3d7e91b0c2"

// hostingReport lists objects as the node report's subscriptionResources member does.
const hostingReport = `{"subscriptionResources":[
	{"namespace":null,"kind":"namespace","name":"app-mitstack-home","subscription":"sub_slice"},
	{"namespace":null,"kind":"namespace","name":"app-blank","subscription":""},
	{"namespace":null,"kind":"namespace","name":"app-unlabelled","subscription":null},
	{"namespace":"app-worker","kind":"serviceaccount","name":"app-worker","subscription":"sub_worker"}]}`

type fakeReports struct {
	reports []observe.NodeReport
	asked   []string
}

func (f *fakeReports) NewestNodeReports(_ context.Context, _ contract.Desired, subscriptionID string, limit int) ([]observe.NodeReport, error) {
	f.asked = append(f.asked, fmt.Sprintf("%s newest %d", subscriptionID, limit))
	return f.reports, nil
}

func TestReportedHostedApps_AreTheNamespacesTheNewestReportLabelsWithASubscriptionEachTheRequestingOrgs(t *testing.T) {
	older := `{"subscriptionResources":[{"namespace":null,"kind":"namespace","name":"app-retired","subscription":"sub_gone"}]}`
	reports := &fakeReports{reports: []observe.NodeReport{receivedAt(2, hostingReport), receivedAt(1, older)}}

	apps, err := operator.ReportedHostedApps(reports)(context.Background(), logsRequest(newFakeStore(t), contract.LogsFilters{}))

	require.NoError(t, err)
	assert.Equal(t, []operator.HostedApp{{Namespace: "app-mitstack-home", OrgID: ownOrg}}, apps)
	assert.Equal(t, []string{clusterSub + " newest 1"}, reports.asked, "the cluster's newest report alone is asked for")
}

func TestReportedHostedApps_AClusterThatSentNoReportHostsNoApp(t *testing.T) {
	apps, err := operator.ReportedHostedApps(&fakeReports{})(context.Background(), logsRequest(newFakeStore(t), contract.LogsFilters{}))

	require.NoError(t, err)
	assert.Empty(t, apps, "the logs answer then holds the system namespaces alone")
}

func TestReportedHostedApps_AReportTheReaderCannotReadFailsTheLogsReadWithNoTokenInTheError(t *testing.T) {
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "refused "+fixtureCallbackToken, http.StatusInternalServerError)
	}))
	t.Cleanup(platform.Close)
	ctx := events.WithEnvelope(context.Background(), events.Envelope{SubscriptionID: clusterSub,
		Callback: &events.Callback{URL: platform.URL + "/v1/webhooks/operator-events", Token: fixtureCallbackToken}})
	cases := map[string]observe.NewestNodeReportsAPI{
		"a platform that cannot answer":    observe.NodeReportsClient{HTTPClient: platform.Client()},
		"a newest report that is not JSON": &fakeReports{reports: []observe.NodeReport{receivedAt(1, "not json")}},
	}
	for name, reports := range cases {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore(t)
			reader := readerFor(store)
			reader.HostedApps = operator.ReportedHostedApps(reports)

			lines, err := reader.Read(ctx, logsRequest(store, contract.LogsFilters{}))

			assert.Nil(t, lines)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), fixtureCallbackToken)
			assert.Empty(t, store.received(), "no line is read while the cluster's apps are unknown")
		})
	}
}
