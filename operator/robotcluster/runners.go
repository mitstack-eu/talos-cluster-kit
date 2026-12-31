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

// CauseRunnersLeft is what needs attention on the runners of a cluster whose newest sweep left a dead runner listed.
const CauseRunnersLeft = "GitHub lists offline runners that the runner sweep could not remove"

// CauseSweepUnproven is what needs attention on the runners of a cluster no fresh sweep proves free of dead runners.
const CauseSweepUnproven = "whether the runner sweep removed every offline runner is unknown"

// runnerSweep is the part of one scale set's entry in the node report's runners member that the check reads.
type runnerSweep struct {
	ScaleSet  string          `json:"scaleSet"`
	Listed    *int            `json:"listed"`
	Unread    string          `json:"unread"`
	Skipped   string          `json:"skipped"`
	Removed   []string        `json:"removed"`
	Unremoved []refusedRunner `json:"unremoved"`
	Busy      []string        `json:"busy"`
	Unlisted  int             `json:"unlisted"`
}

// refusedRunner is a runner whose removal GitHub refused, with what GitHub answered.
type refusedRunner struct {
	Name    string `json:"name"`
	Status  int    `json:"status"`
	Message string `json:"message"`
}

// RunnersDegraded names each offline runner the newest node report that read everything shows the runner sweep of any
// scale set could not remove, and each reason that is unknown. It is nil when the report shows neither or the cluster
// runs no scale set, so a backlog the sweep still works through reads nil. No subscribe changes the answer, since the
// sweep runs with the node report.
func (k *Cluster) RunnersDegraded(ctx context.Context, d contract.Desired) *contract.Degraded {
	left, unproven := k.sweepGaps(ctx, d)
	var found []condition
	if len(left) > 0 {
		found = append(found, condition{cause: CauseRunnersLeft, detail: strings.Join(left, "; ")})
	}
	if len(unproven) > 0 {
		found = append(found, condition{cause: CauseSweepUnproven, detail: strings.Join(unproven, "; ")})
	}
	var obs contract.Observation
	nameConditions(&obs, found)
	return obs.Degraded
}

// sweepGaps names the runners the newest sweep of each scale set left, and why a sweep proves nothing of the rest.
func (k *Cluster) sweepGaps(ctx context.Context, d contract.Desired) (left, unproven []string) {
	runners, err := k.runnersFor(d)
	switch {
	case err != nil:
		return nil, []string{fmt.Sprintf("the cluster's runner services cannot be read: %v", err)}
	case runners == nil:
		return nil, nil
	}
	newest, full, unread := k.freshFullReport(ctx, d)
	if unread != "" {
		return nil, []string{unread}
	}
	sweeps, err := sweepsOf(*newest)
	if err != nil {
		return nil, []string{"the newest node report's runners member is not the runner sweep's JSON"}
	}
	if len(sweeps) == 0 {
		return nil, []string{"the newest node report carries no runner sweep, though the cluster runs the scale sets " + strings.Join(runners.ScaleSetNames(), ", ")}
	}
	for _, sweep := range sweeps {
		gap := unprovenSweep(sweep, *runners)
		if gap != "" && !slices.Contains(unproven, gap) {
			unproven = append(unproven, gap)
		}
		left = append(left, runnersLeft(sweep, full, newest.ReceivedAt)...)
	}
	return left, unproven
}

// unprovenSweep is why one scale set's entry in a sweep does not prove every dead runner removed, or "" when it does,
// naming no scale set for a reading the sweep writes into every entry.
func unprovenSweep(sweep runnerSweep, runners components.RunnerInputs) string {
	switch names := runners.ScaleSetNames(); {
	case sweep.Unread != "":
		return "the runner sweep removed no runner: " + sweep.Unread
	case sweep.Skipped != "":
		return "the runner sweep has not run: " + sweep.Skipped
	case !slices.Contains(names, sweep.ScaleSet):
		quoted := make([]string, len(names))
		for i, name := range names {
			quoted[i] = strconv.Quote(name)
		}
		return fmt.Sprintf("the newest runner sweep read the scale set %q, though the cluster runs the scale sets %s", sweep.ScaleSet, strings.Join(quoted, ", "))
	case sweep.Listed == nil:
		return "the newest runner sweep of the scale set " + sweep.ScaleSet + " says neither how many runners it listed nor why it listed none"
	case sweep.Unlisted > 0:
		return fmt.Sprintf("GitHub lists %d more runners in the runner group %s than the sweep reads", sweep.Unlisted, runners.Group)
	}
	return ""
}

// runnersLeft names the dead runners of one scale set that the sweep of the report received at left listed.
func runnersLeft(sweep runnerSweep, full []observe.NodeReport, at time.Time) []string {
	var left []string
	if len(sweep.Unremoved) > 0 {
		// The names go ahead of every answer, since the platform keeps a status line's first 300 bytes alone.
		var names, answers []string
		for _, r := range sweep.Unremoved {
			names = append(names, r.Name)
			if answer := strings.TrimSpace(fmt.Sprintf("%d %s", r.Status, r.Message)); !slices.Contains(answers, answer) {
				answers = append(answers, answer)
			}
		}
		left = append(left, fmt.Sprintf("GitHub refused to remove these of the scale set %s: %s (%s)", sweep.ScaleSet, strings.Join(names, ", "), strings.Join(answers, ", ")))
	}
	// The sweep counts GitHub's 404 as removed, so a runner a later sweep counts removed again is one GitHub went on listing.
	if again := namedEarlier(sweep.Removed, full, at, 0, sweep.ScaleSet, func(s runnerSweep) []string { return s.Removed }); len(again) > 0 {
		left = append(left, fmt.Sprintf("GitHub still lists these offline runners of the scale set %s, though it answered an earlier sweep's removal of each with 204 or 404: %s",
			sweep.ScaleSet, strings.Join(again, ", ")))
	}
	if stuck := namedEarlier(sweep.Busy, full, at, stuckRunnerBound, sweep.ScaleSet, func(s runnerSweep) []string { return s.Busy }); len(stuck) > 0 {
		left = append(left, fmt.Sprintf("these offline runners of the scale set %s have read busy with no pod behind them for %d minutes or more, and the sweep removes no busy runner: %s",
			sweep.ScaleSet, int(stuckRunnerBound/time.Minute), strings.Join(stuck, ", ")))
	}
	return left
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
