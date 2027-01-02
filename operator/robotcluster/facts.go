package robotcluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

// newerFact is the cluster's fact called name when the cluster read it after since, and nil when it states none it could read.
func (k *Cluster) newerFact(ctx context.Context, d contract.Desired, name string, since time.Time) (*contract.Fact, error) {
	ask := observe.FactAsk{Source: d.SubscriptionID, Name: name}
	fact, err := k.cfg.Facts.Fact(ctx, ask)
	if err == nil {
		_, _, err = observe.ReadFact[json.RawMessage](ctx, answered(fact), ask)
	}
	var unread *observe.FactNotReadError
	switch {
	case errors.As(err, &unread):
		return nil, nil
	case err != nil:
		return nil, err
	case !fact.At.After(since):
		return nil, nil
	}
	return &fact, nil
}

// answered is a fact already read, for the check that its value says something.
type answered contract.Fact

func (f answered) Fact(context.Context, observe.FactAsk) (contract.Fact, error) {
	return contract.Fact(f), nil
}

// withFact adds a fact read after the newest report was made as one more report of member alone, so each reader judges
// the newest reading beside the ones before it.
func (k *Cluster) withFact(ctx context.Context, d contract.Desired, reports []observe.NodeReport, name, member string) ([]observe.NodeReport, error) {
	var made, received time.Time
	if newest := operator.NewestReport(reports, time.Time{}); newest != nil {
		made, received = readOf(*newest).At, newest.ReceivedAt
	}
	fact, err := k.newerFact(ctx, d, name, made)
	if err != nil || fact == nil {
		return reports, err
	}
	body, err := json.Marshal(map[string]any{"madeAt": fact.At, member: fact.Value})
	if err != nil {
		return nil, fmt.Errorf("writing the fact %s as a report: %w", name, err)
	}
	at := fact.LastReadAt()
	if !at.After(received) {
		// The report was made before the fact and arrived after it.
		at = received.Add(time.Nanosecond)
	}
	return append(slices.Clone(reports), observe.NodeReport{ReceivedAt: at, Body: body}), nil
}

// withApplications is read with each named component's Application as a newer fact reads it, and without one that a newer whole reading of the Applications no longer names.
func (k *Cluster) withApplications(ctx context.Context, d contract.Desired, read report.Read, names []string) (report.Read, error) {
	listed, err := k.cfg.Facts.Fact(ctx, observe.FactAsk{Source: d.SubscriptionID, Name: contract.FactAppliedObjects})
	if unread := new(observe.FactNotReadError); errors.As(err, &unread) {
		return read, nil
	} else if err != nil {
		return report.Read{}, err
	}
	var index contract.FactIndex
	if json.Unmarshal(listed.Value, &index) != nil {
		return read, nil
	}
	newer, errs := make([]*contract.Fact, len(names)), make([]error, len(names))
	var reading sync.WaitGroup
	for i, name := range names {
		reading.Go(func() { newer[i], errs[i] = k.newerFact(ctx, d, contract.AppliedObjectsFact(name), read.At) })
	}
	reading.Wait()
	if err := errors.Join(errs...); err != nil {
		return report.Read{}, err
	}
	changed := map[string]json.RawMessage{}
	for i, name := range names {
		switch gone := index.Complete && !slices.Contains(index.Names, name); {
		case gone && listed.At.After(read.At) && (newer[i] == nil || listed.At.After(newer[i].LastReadAt())):
			changed[name] = nil
		case newer[i] != nil:
			changed[name] = newer[i].Value
		}
	}
	return withEntries(read, changed)
}

// withEntries is read with the Applications of changed in place of its own, a nil one taken out.
func withEntries(read report.Read, changed map[string]json.RawMessage) (report.Read, error) {
	if len(changed) == 0 {
		return read, nil
	}
	var body, argoCD map[string]json.RawMessage
	var applications []json.RawMessage
	if json.Unmarshal(read.Body, &body) != nil || json.Unmarshal(body["argocd"], &argoCD) != nil || json.Unmarshal(argoCD["applications"], &applications) != nil {
		// The reader of the report says what is wrong with it.
		return read, nil
	}
	applications = slices.DeleteFunc(applications, func(application json.RawMessage) bool {
		var entry struct{ Name string }
		if json.Unmarshal(application, &entry) != nil {
			return false
		}
		_, replaced := changed[entry.Name]
		return replaced
	})
	for _, name := range slices.Sorted(maps.Keys(changed)) {
		if changed[name] != nil {
			applications = append(applications, changed[name])
		}
	}
	var err error
	if argoCD["applications"], err = json.Marshal(applications); err != nil {
		return report.Read{}, err
	}
	if body["argocd"], err = json.Marshal(argoCD); err != nil {
		return report.Read{}, err
	}
	read.Body, err = json.Marshal(body)
	return read, err
}

func applicationsOf(release []components.Manifest) []string {
	names := make([]string, len(release))
	for i, m := range release {
		names[i] = rollout.ApplicationPrefix + m.Name
	}
	return names
}
