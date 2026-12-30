package robotcluster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// staleReportBound is how old the newest full report may be before the block reads the reports as stopped, three report
// runs, so one late or failed run alone reads no problem.
const staleReportBound = 3 * report.Interval

// stuckRunnerBound is how long a runner may read busy with no pod before the check names it, since the sweep removes no
// busy runner and GitHub documents no time within which it fails the job of a runner that went away.
const stuckRunnerBound = 30 * time.Minute

// runnerSweep is the part of one scale set's entry in the node report's runners member that the check reads.
type runnerSweep struct {
	ScaleSet string   `json:"scaleSet"`
	Listed   *int     `json:"listed"`
	Unread   string   `json:"unread"`
	Skipped  string   `json:"skipped"`
	Removed  []string `json:"removed"`
	Busy     []string `json:"busy"`
	Unlisted int      `json:"unlisted"`
}

// RunnersProblem names each way the newest node report that read everything shows the runner sweep of any scale set
// failed, stopped or blocked, and is "" when it shows none or the cluster runs no scale set, so a backlog the sweep
// still works through reads "", as does a removal GitHub refused, which the next run asks again.
func (k *Cluster) RunnersProblem(ctx context.Context, d contract.Desired) string {
	runners, err := k.runnersFor(d)
	switch {
	case err != nil:
		return fmt.Sprintf("the cluster's runner services cannot be read, so whether the runner sweep removes dead runners is unknown: %v", err)
	case runners == nil:
		return ""
	}
	newest, full, unread := k.freshFullReport(ctx, d)
	if unread != "" {
		return unread + ", so whether the runner sweep removed every dead runner is unknown"
	}
	sweeps, err := sweepsOf(*newest)
	if err != nil {
		return "the newest node report's runners member is not the runner sweep's JSON"
	}
	if len(sweeps) == 0 {
		return "the newest node report carries no runner sweep, though the cluster runs the scale sets " + strings.Join(runners.ScaleSetNames(), ", ")
	}
	var problems []string
	for _, sweep := range sweeps {
		for _, problem := range sweepProblems(sweep, *runners, full, newest.ReceivedAt) {
			if !slices.Contains(problems, problem) {
				problems = append(problems, problem)
			}
		}
	}
	return strings.Join(problems, "; ")
}

// sweepProblems names each way one scale set's entry in the sweep of the report received at shows the sweep failed,
// stopped or blocked, naming no scale set for a reading the sweep writes into every entry.
func sweepProblems(sweep runnerSweep, runners components.RunnerInputs, full []observe.NodeReport, at time.Time) []string {
	switch names := runners.ScaleSetNames(); {
	case sweep.Unread != "":
		return []string{"the runner sweep removed no runner: " + sweep.Unread}
	case sweep.Skipped != "":
		return []string{"the runner sweep has not run: " + sweep.Skipped}
	case !slices.Contains(names, sweep.ScaleSet):
		quoted := make([]string, len(names))
		for i, name := range names {
			quoted[i] = strconv.Quote(name)
		}
		return []string{fmt.Sprintf("the newest runner sweep read the scale set %q, though the cluster runs the scale sets %s", sweep.ScaleSet, strings.Join(quoted, ", "))}
	case sweep.Listed == nil:
		return []string{"the newest runner sweep of the scale set " + sweep.ScaleSet +
			" says neither how many runners it listed nor why it listed none, so whether it removed every dead runner is unknown"}
	}
	var problems []string
	if sweep.Unlisted > 0 {
		problems = append(problems, fmt.Sprintf("GitHub lists %d more runners in the runner group %s than the sweep reads, so a dead runner among them stays listed",
			sweep.Unlisted, runners.Group))
	}
	// The sweep counts GitHub's 404 as removed, so a runner a later sweep counts removed again is one GitHub went on listing.
	if again := namedEarlier(sweep.Removed, full, at, 0, sweep.ScaleSet, func(s runnerSweep) []string { return s.Removed }); len(again) > 0 {
		problems = append(problems, fmt.Sprintf("GitHub still lists these offline runners of the scale set %s, though it answered an earlier sweep's removal of each with 204 or 404: %s",
			sweep.ScaleSet, strings.Join(again, ", ")))
	}
	if stuck := namedEarlier(sweep.Busy, full, at, stuckRunnerBound, sweep.ScaleSet, func(s runnerSweep) []string { return s.Busy }); len(stuck) > 0 {
		problems = append(problems, fmt.Sprintf("these offline runners of the scale set %s have read busy with no pod behind them for %d minutes or more, and the sweep removes no busy runner: %s",
			sweep.ScaleSet, int(stuckRunnerBound/time.Minute), strings.Join(stuck, ", ")))
	}
	return problems
}

// freshFullReport is the newest node report that read everything, beside every one that did, or why none is fresh
// enough to read.
func (k *Cluster) freshFullReport(ctx context.Context, d contract.Desired) (newest *observe.NodeReport, full []observe.NodeReport, unread string) {
	reports, err := k.cfg.NodeReports(ctx, d, d.SubscriptionID)
	if err != nil {
		return nil, nil, fmt.Sprintf("the node reports cannot be read: %v", err)
	}
	full = fullReports(reports)
	newest = operator.NewestReport(full, time.Time{})
	if newest == nil {
		return nil, nil, "no node report that read everything has reached the platform"
	}
	if k.cfg.Now().Sub(newest.ReceivedAt) > staleReportBound {
		return nil, nil, fmt.Sprintf("the newest node report that read everything was received at %s, more than %d minutes ago",
			newest.ReceivedAt.UTC().Format(time.RFC3339), int(staleReportBound/time.Minute))
	}
	return newest, full, ""
}

// fullReports drops each report that names a failed read, since such a report carries no runner sweep and would hide
// the sweep of the report before it.
func fullReports(reports []observe.NodeReport) []observe.NodeReport {
	return slices.DeleteFunc(slices.Clone(reports), func(r observe.NodeReport) bool {
		var body struct {
			Error json.RawMessage `json:"error"`
		}
		return json.Unmarshal(r.Body, &body) == nil && body.Error != nil
	})
}

// sweepsOf is each scale set's entry in r's runners member, which a kit that swept one scale set wrote as that one
// entry, and none when r carries no runners member.
func sweepsOf(r observe.NodeReport) ([]runnerSweep, error) {
	var body struct {
		Runners json.RawMessage `json:"runners"`
	}
	if err := json.Unmarshal(r.Body, &body); err != nil {
		return nil, err
	}
	member := bytes.TrimSpace(body.Runners)
	switch {
	case len(member) == 0 || bytes.Equal(member, []byte("null")):
		return nil, nil
	case member[0] == '{':
		var one runnerSweep
		err := json.Unmarshal(member, &one)
		return []runnerSweep{one}, err
	}
	var sweeps []runnerSweep
	err := json.Unmarshal(member, &sweeps)
	return sweeps, err
}

// namedEarlier is each of names that list also finds in scaleSet's entry of the sweep of a full report received before
// at, at least apart earlier.
func namedEarlier(names []string, full []observe.NodeReport, at time.Time, apart time.Duration, scaleSet string, list func(runnerSweep) []string) []string {
	var named []string
	for _, r := range full {
		sweeps, err := sweepsOf(r)
		if err != nil || !r.ReceivedAt.Before(at) || at.Sub(r.ReceivedAt) < apart {
			continue
		}
		for _, older := range sweeps {
			if older.ScaleSet != scaleSet {
				continue
			}
			for _, name := range names {
				if slices.Contains(list(older), name) && !slices.Contains(named, name) {
					named = append(named, name)
				}
			}
		}
	}
	return named
}
