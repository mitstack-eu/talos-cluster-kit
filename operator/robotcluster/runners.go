package robotcluster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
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

// staleReportBound is three report runs, so one late or failed run alone reads no problem.
const staleReportBound = 3 * report.Interval

// stuckRunnerBound is a chosen bound, since GitHub documents no time within which it fails the job of a runner that went away.
const stuckRunnerBound = 30 * time.Minute

const (
	CauseRunnersLeft   = "GitHub lists offline runners that the runner sweep could not remove"
	CauseSweepUnproven = "whether the runner sweep removed every offline runner is unknown"
)

// runnerSweep is what the check reads of one scale set's entry in the node report's runners member.
type runnerSweep struct {
	ScaleSet  string          `json:"scaleSet"`
	Listed    *int            `json:"listed"`
	Unread    string          `json:"unread"`
	Skipped   string          `json:"skipped"`
	Removed   []string        `json:"removed"`
	Unremoved []refusedRunner `json:"unremoved"`
	Busy      []string        `json:"busy"`
	Deferred  int             `json:"deferred"`
	Unlisted  int             `json:"unlisted"`
}

type refusedRunner struct {
	Name    string `json:"name"`
	Status  int    `json:"status"`
	Message string `json:"message"`
}

// rateLimited reads GitHub's message too, since GitHub also answers a rate limit with 403.
func (r refusedRunner) rateLimited() bool {
	return r.Status == http.StatusTooManyRequests || strings.Contains(strings.ToLower(r.Message), "rate limit")
}

// RunnersDegraded names each offline runner the sweeps could not remove, or why that is unknown, and is nil for a
// backlog the sweep still works through. No subscribe changes the answer, since the sweep runs with the node report.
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

func (k *Cluster) sweepGaps(ctx context.Context, d contract.Desired) (left, unproven []string) {
	runners, err := k.runnersFor(d)
	switch {
	case err != nil:
		return nil, []string{fmt.Sprintf("the cluster's runner services cannot be read: %v", err)}
	case runners == nil:
		return nil, nil
	}
	full, unread := k.readFull(ctx, d)
	if unread != "" {
		return nil, []string{unread}
	}
	if full, err = k.withStatedSweeps(ctx, d, full); err != nil {
		return nil, []string{fmt.Sprintf("the runners the cluster states cannot be read: %v", err)}
	}
	newest, unread := k.freshReport(full, "")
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

// unprovenSweep names no scale set for a reading the sweep writes into every entry, so the caller can drop repeats.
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

func runnersLeft(sweep runnerSweep, full []observe.NodeReport, at time.Time) []string {
	var left []string
	if refusals := standingRefusals(sweep.ScaleSet, full); len(refusals) > 0 {
		// The names go ahead of every answer, since the platform keeps a status line's first 300 bytes alone.
		var names, answers []string
		for _, r := range refusals {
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

// standingRefusals keeps a refusal until a later sweep removes the runner or asks for every idle one without meeting it,
// since a sweep asks for ten runners at most and so may pass over a refused one.
func standingRefusals(scaleSet string, full []observe.NodeReport) []refusedRunner {
	var standing []refusedRunner
	for _, r := range slices.SortedStableFunc(slices.Values(full), func(a, b observe.NodeReport) int { return a.ReceivedAt.Compare(b.ReceivedAt) }) {
		sweeps, err := sweepsOf(r)
		if err != nil {
			continue
		}
		for _, sweep := range sweeps {
			if sweep.ScaleSet != scaleSet || sweep.Listed == nil {
				continue
			}
			askedAll := sweep.Deferred == len(sweep.Busy)
			standing = slices.DeleteFunc(standing, func(old refusedRunner) bool {
				i := slices.IndexFunc(sweep.Unremoved, func(r refusedRunner) bool { return r.Name == old.Name })
				if i >= 0 {
					return !sweep.Unremoved[i].rateLimited()
				}
				return askedAll || slices.Contains(sweep.Removed, old.Name)
			})
			standing = append(standing, slices.DeleteFunc(slices.Clone(sweep.Unremoved), refusedRunner.rateLimited)...)
		}
	}
	return standing
}

func (k *Cluster) readFull(ctx context.Context, d contract.Desired) (full []observe.NodeReport, unread string) {
	reports, err := k.cfg.NodeReports(ctx, d, d.SubscriptionID)
	if err != nil {
		return nil, fmt.Sprintf("the node reports cannot be read: %v", err)
	}
	return fullReports(reports), ""
}

// fullReports drops each report of a failed read, which carries no runner sweep and would hide the one before it.
func fullReports(reports []observe.NodeReport) []observe.NodeReport {
	return slices.DeleteFunc(slices.Clone(reports), func(r observe.NodeReport) bool {
		var body struct {
			Error json.RawMessage `json:"error"`
		}
		return json.Unmarshal(r.Body, &body) == nil && body.Error != nil
	})
}

// freshReport is the newest of what readFull answers, or why the cluster's state is unknown.
func (k *Cluster) freshReport(full []observe.NodeReport, unread string) (*observe.NodeReport, string) {
	if unread != "" {
		return nil, unread
	}
	newest := operator.NewestReport(full, time.Time{})
	if newest == nil {
		return nil, "no node report that read everything has reached the platform"
	}
	if k.cfg.Now().Sub(newest.ReceivedAt) > staleReportBound {
		return nil, fmt.Sprintf("the newest node report that read everything was received at %s, more than %d minutes ago",
			newest.ReceivedAt.UTC().Format(time.RFC3339), int(staleReportBound/time.Minute))
	}
	return newest, ""
}

// withStatedSweeps puts the sweeps of a newer fact beside those of the reports, and in place of the newest report's when
// both are the same sweeps, since a removal counted twice reads as a runner GitHub still lists.
func (k *Cluster) withStatedSweeps(ctx context.Context, d contract.Desired, full []observe.NodeReport) ([]observe.NodeReport, error) {
	stated, err := k.withFact(ctx, d, full, contract.FactRunners, "runners")
	last := operator.NewestReport(full, time.Time{})
	if err != nil || last == nil || len(stated) == len(full) {
		return stated, err
	}
	reported, reportedErr := sweepsOf(*last)
	sweeps, statedErr := sweepsOf(stated[len(full)])
	if reportedErr != nil || statedErr != nil || !reflect.DeepEqual(reported, sweeps) {
		return stated, nil
	}
	return slices.DeleteFunc(stated, func(r observe.NodeReport) bool { return r.ReceivedAt.Equal(last.ReceivedAt) }), nil
}

// sweepsOf also reads the single entry an earlier kit, which swept one scale set, wrote in place of a list.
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

// namedEarlier is each of names that list also finds in scaleSet's sweep of a report at least apart before at.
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
