package robotcluster_test

// The platform's answer for a subscription's node reports is read whole, and one missing a field fails the read.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPlatformReports_ReadsTheAnswerWholeAndFailsOneMissingAField(t *testing.T) {
	for _, tc := range []struct {
		name, body                 string
		reports                    int
		enrolled                   bool
		reportsFail, enrolmentFail string
	}{
		{name: "an enrolled cluster with one report", reports: 1, enrolled: true,
			body: `{"reports":[{"receivedAt":"2026-12-08T10:00:00Z","body":{}}],"enrolledAt":"2026-12-08T09:00:00Z"}`},
		{name: "a cluster that never enrolled", body: `{"reports":[],"enrolledAt":null}`},
		{name: "an answer without its reports", body: `{"enrolledAt":null}`, reportsFail: "reports", enrolmentFail: "reports"},
		{name: "an answer without its enrolment", body: `{"reports":[]}`, enrolmentFail: "enrolledAt"},
		{name: "a report without the time it was received", body: `{"reports":[{"body":{}}],"enrolledAt":null}`,
			reportsFail: "receivedAt", enrolmentFail: "receivedAt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			platform := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/v1/subscriptions/sub-1/node-reports", r.URL.Path, "the path read")
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(platform.Close)
			robotcluster.SwapNodeReportsHTTP(t, platform.Client())
			ctx := events.WithEnvelope(context.Background(), events.Envelope{
				Callback: &events.Callback{URL: platform.URL + robotcluster.OperatorEventsPath, Token: "callback-token"},
			})

			reports, reportsErr := robotcluster.PlatformReports{}.NodeReports(ctx, contract.Desired{}, "sub-1")
			enrolledAt, enrolmentErr := robotcluster.PlatformReports{}.EnrolledAt(ctx, contract.Desired{}, "sub-1")

			if tc.reportsFail == "" {
				require.NoError(t, reportsErr, "the reports read")
				assert.Len(t, reports, tc.reports, "the reports")
			} else {
				assert.ErrorContains(t, reportsErr, tc.reportsFail, "the reports read")
			}
			if tc.enrolmentFail == "" {
				require.NoError(t, enrolmentErr, "the enrolment read")
				assert.Equal(t, tc.enrolled, enrolledAt != nil, "whether the cluster enrolled: %v", enrolledAt)
			} else {
				assert.ErrorContains(t, enrolmentErr, tc.enrolmentFail, "the enrolment read")
			}
		})
	}
}
