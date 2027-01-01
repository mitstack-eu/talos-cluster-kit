package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/observe"
)

const reportedNamespaceKind = "namespace"

// StatedHostedApps is ReportedHostedApps reading the cluster's subscription facts, and its newest node report only while
// the cluster has never stated them.
func StatedHostedApps(facts observe.FactsAPI, reports observe.NewestNodeReportsAPI) func(context.Context, contract.Desired) ([]HostedApp, error) {
	reported := ReportedHostedApps(reports)
	return func(ctx context.Context, d contract.Desired) ([]HostedApp, error) {
		index, _, err := observe.ReadFact[contract.FactIndex](ctx, facts, observe.FactAsk{Source: d.SubscriptionID, Name: contract.FactSubscriptionObjects})
		if unread := new(observe.FactNotReadError); errors.As(err, &unread) && unread.Reason == observe.FactNeverStated {
			return reported(ctx, d)
		}
		if err != nil {
			return nil, fmt.Errorf("reading the subscriptions the cluster states: %w", err)
		}
		if !index.Complete && !slices.Contains(index.Kinds, reportedNamespaceKind) {
			return nil, fmt.Errorf("the cluster's fact %s does not cover its namespaces", contract.FactSubscriptionObjects)
		}
		var apps []HostedApp
		for _, subscription := range index.Names {
			name := contract.SubscriptionObjectsFact(subscription)
			stated, _, err := observe.ReadFact[subscriptionObjects](ctx, facts, observe.FactAsk{Source: d.SubscriptionID, Name: name})
			if err != nil {
				return nil, fmt.Errorf("reading the objects of a subscription the cluster states: %w", err)
			}
			apps = append(apps, stated.hostedApps(d.OrgID)...)
		}
		return apps, nil
	}
}

// subscriptionObjects are the objects that carry a subscription's label, as a node report and a subscription's fact list them.
type subscriptionObjects struct {
	SubscriptionResources []struct {
		Kind         string `json:"kind"`
		Name         string `json:"name"`
		Subscription string `json:"subscription"`
	} `json:"subscriptionResources"`
}

func (o subscriptionObjects) hostedApps(orgID string) []HostedApp {
	var apps []HostedApp
	for _, object := range o.SubscriptionResources {
		if object.Kind == reportedNamespaceKind && object.Subscription != "" {
			apps = append(apps, HostedApp{Namespace: object.Name, OrgID: orgID})
		}
	}
	return apps
}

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
		var body subscriptionObjects
		if err := json.Unmarshal(newest.Body, &body); err != nil {
			return nil, errors.New("the newest node report is not the node report's JSON")
		}
		return body.hostedApps(d.OrgID), nil
	}
}
