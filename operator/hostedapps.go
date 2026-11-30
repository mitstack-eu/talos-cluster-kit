package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/observe"
)

// reportedNamespaceKind is the kind the node report gives a Namespace among its subscriptionResources.
const reportedNamespaceKind = "namespace"

// ReportedHostedApps is a LogsReader's HostedApps that reads the cluster's newest node report and lists each
// namespace it labels mitstack.dev/subscription as the requesting org's, since the platform binds a cluster only to
// its own org's apps.
func ReportedHostedApps(reports observe.NewestNodeReportsAPI) func(context.Context, contract.Desired) ([]HostedApp, error) {
	return func(ctx context.Context, d contract.Desired) ([]HostedApp, error) {
		listed, err := reports.NewestNodeReports(ctx, d, d.SubscriptionID, 1)
		if err != nil {
			return nil, fmt.Errorf("reading the cluster's newest node report: %w", err)
		}
		newest := NewestReport(listed, time.Time{})
		if newest == nil {
			return nil, nil
		}
		var body struct {
			SubscriptionResources []struct {
				Kind         string `json:"kind"`
				Name         string `json:"name"`
				Subscription string `json:"subscription"`
			} `json:"subscriptionResources"`
		}
		if err := json.Unmarshal(newest.Body, &body); err != nil {
			return nil, errors.New("the newest node report is not the node report's JSON")
		}
		var apps []HostedApp
		for _, object := range body.SubscriptionResources {
			if object.Kind == reportedNamespaceKind && object.Subscription != "" {
				apps = append(apps, HostedApp{Namespace: object.Name, OrgID: d.OrgID})
			}
		}
		return apps, nil
	}
}
