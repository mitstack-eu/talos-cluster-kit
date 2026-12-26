package robotcluster

import (
	"context"
	"fmt"
	"log"
	"maps"
	"slices"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

const (
	nodeReportComponent = "mitstack-node-report"
	// askTimeout keeps a slow GitHub from using up the time the call has left to answer in.
	askTimeout = 20 * time.Second
)

// awaitReport records the report a step of this call waits on: one made after since, or, for a gateway, one that reads
// it serving, which the cluster stops checking for once the gateway runs past its deadline.
func (req ensureRequest) awaitReport(since time.Time, address string) {
	since = since.UTC()
	if address == "" {
		req.awaited.At = since
		return
	}
	if req.awaited.Gateways == nil {
		req.awaited.Gateways = map[string]report.Window{}
	}
	req.awaited.Gateways[address] = report.Window{From: since, Until: since.Add(gateway.Deadline)}
}

// askForReports only logs a request that failed, since the five-minute report is the backstop.
func (req ensureRequest) askForReports(ctx context.Context) {
	if req.awaited.At.IsZero() && len(req.awaited.Gateways) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()
	if err := req.gh.commitAsk(ctx, *req.awaited); err != nil {
		log.Printf("%s: subscription %s: the step waits on the next five-minute node report, since it could not ask for one: %v", req.k.cfg.Block, req.subID, err)
	}
}

// heldAsk is the ask main holds at head, and an empty one when main holds none or none that can be read back.
func (g *githubAccess) heldAsk(ctx context.Context, head string) (report.Ask, error) {
	file, asked, err := g.readFileAt(ctx, report.AskFile, head)
	if err != nil || !asked {
		return report.Ask{}, err
	}
	held, err := report.ReadAsk([]byte(file))
	if err != nil {
		g.logAskAnew(err)
	}
	return held, nil
}

func (g *githubAccess) logAskAnew(err error) {
	log.Printf("%s: subscription %s: the request for a node report starts anew: %v", g.k.cfg.Block, g.SubscriptionID(), err)
}

// releaseAsk renders the request for the report that reads c's release back, for the release's own commit, and nothing,
// without an error, where main at c.head or the release itself holds no node report the request's Jobs could copy.
func (g *githubAccess) releaseAsk(ctx context.Context, c carriage, files []rollout.File) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()
	runs, err := g.heldBlobs(ctx, c.head)
	if err != nil {
		return nil, err
	}
	component := rollout.ComponentFile(nodeReportComponent)
	i := slices.IndexFunc(files, func(f rollout.File) bool { return f.Path == component })
	if _, ok := runs[component]; !ok || i < 0 {
		return nil, nil
	}
	markers, err := c.release.Markers()
	if err != nil {
		return nil, err
	}
	if len(c.held) > 0 {
		// The next commit of the release waits on istiod alone, and asks for the others itself.
		maps.DeleteFunc(markers, func(app, _ string) bool { return app != rollout.ApplicationPrefix+istiod })
	}
	now := g.k.cfg.Now().UTC()
	held, err := g.heldAsk(ctx, c.head)
	if err != nil {
		g.logAskAnew(err)
	}
	// Each gateway reads serving before a release is committed, and its Jobs rendered anew from this release would report again.
	held.Gateways = nil
	ask := report.Ask{Release: &report.ReleaseWait{Window: report.Window{From: now, Until: now.Add(report.ReleaseLimit)}, Markers: markers}}
	return ask.Beside(held, now).Manifests(files[i].Bytes)
}

// commitAsk writes ask beside what the ask main holds still waits on.
func (g *githubAccess) commitAsk(ctx context.Context, ask report.Ask) error {
	repository := g.Repo.FullName()
	head, err := g.Client.HeadCommit(ctx, repository)
	if err != nil {
		return err
	}
	if head == "" {
		return fmt.Errorf("%s has no main yet", repository)
	}
	component, found, err := g.readFileAt(ctx, rollout.ComponentFile(nodeReportComponent), head)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("main of %s holds no %s", repository, rollout.ComponentFile(nodeReportComponent))
	}
	held, err := g.heldAsk(ctx, head)
	if err != nil {
		return err
	}
	manifests, err := ask.Beside(held, g.k.cfg.Now()).Manifests([]byte(component))
	if err != nil {
		return err
	}
	if manifests == nil {
		return fmt.Errorf("%s of %s runs no node report beside its outside probe", rollout.ComponentFile(nodeReportComponent), repository)
	}
	written := string(manifests)
	if err := g.commit(ctx, head, "Ask for the node report the next step waits on", map[string]*string{report.AskFile: &written}); err != nil {
		return fmt.Errorf("committing %s to %s: %w", report.AskFile, repository, err)
	}
	return nil
}
