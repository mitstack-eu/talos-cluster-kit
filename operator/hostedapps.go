package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/statesender"
	"github.com/mitstack-eu/block-kit/observe"
)

const reportedNamespaceKind = "namespace"

// StatedHostedApps is ReportedHostedApps reading the cluster's subscription facts, and its newest node report while those
// facts are missing, too old or unreadable.
func StatedHostedApps(facts observe.FactsAPI, reports observe.NewestNodeReportsAPI) func(context.Context, contract.Desired) ([]HostedApp, error) {
	return func(ctx context.Context, d contract.Desired) ([]HostedApp, error) {
		apps, err := statedHostedApps(ctx, facts, d)
		unread := new(observe.FactNotReadError)
		if !errors.As(err, &unread) {
			return apps, err
		}
		apps, told, reportErr := reportedHostedApps(ctx, reports, d)
		if reportErr != nil {
			return nil, errors.Join(err, reportErr)
		}
		statesNone := unread.Reason == observe.FactNeverStated && unread.Name == contract.FactSubscriptionObjects
		if !told && !statesNone {
			return nil, err
		}
		return apps, nil
	}
}

func statedHostedApps(ctx context.Context, facts observe.FactsAPI, d contract.Desired) ([]HostedApp, error) {
	ask := observe.FactAsk{Source: d.SubscriptionID, Name: contract.FactSubscriptionObjects, NotBefore: time.Now().Add(-statesender.FactsFreshFor)}
	index, _, err := observe.ReadFact[contract.FactIndex](ctx, facts, ask)
	if err != nil {
		return nil, fmt.Errorf("reading the subscriptions the cluster states: %w", err)
	}
	if !index.Complete && !slices.Contains(index.Kinds, reportedNamespaceKind) {
		return nil, &observe.FactNotReadError{Source: ask.Source, Name: ask.Name, Reason: observe.FactUnreadable, Err: errors.New("it does not cover the cluster's namespaces")}
	}
	var apps []HostedApp
	for _, subscription := range index.Names {
		ask.Name = contract.SubscriptionObjectsFact(subscription)
		stated, _, err := observe.ReadFact[subscriptionObjects](ctx, facts, ask)
		if err != nil {
			return nil, fmt.Errorf("reading the objects of a subscription the cluster states: %w", err)
		}
		apps = append(apps, stated.hostedApps(d.OrgID)...)
	}
	return apps, nil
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
		apps, _, err := reportedHostedApps(ctx, reports, d)
		return apps, err
	}
}

// reportedHostedApps are the apps the newest node report lists, and told is whether that report read the namespaces.
func reportedHostedApps(ctx context.Context, reports observe.NewestNodeReportsAPI, d contract.Desired) (apps []HostedApp, told bool, err error) {
	listed, err := reports.NewestNodeReports(ctx, d, d.SubscriptionID, 1)
	if err != nil {
		return nil, false, fmt.Errorf("reading the cluster's newest node report: %w", err)
	}
	newest := NewestReport(listed, time.Time{})
	if newest == nil {
		return nil, false, nil
	}
	var body struct {
		subscriptionObjects
		Error json.RawMessage `json:"error"`
		Kinds []string        `json:"subscriptionResourceKinds"`
	}
	if err := json.Unmarshal(newest.Body, &body); err != nil {
		return nil, false, errors.New("the newest node report is not the node report's JSON")
	}
	told = body.Error == nil && (body.Kinds == nil || slices.Contains(body.Kinds, reportedNamespaceKind))
	return body.hostedApps(d.OrgID), told, nil
}
