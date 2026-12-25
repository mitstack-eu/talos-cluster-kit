package robotcluster

import (
	"context"
	"fmt"
	"log"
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
	file, asked, err := g.readFileAt(ctx, report.AskFile, head)
	if err != nil {
		return err
	}
	if asked {
		held, err := report.ReadAsk([]byte(file))
		if err != nil {
			log.Printf("%s: subscription %s: the request for a node report starts anew: %v", g.k.cfg.Block, g.SubscriptionID(), err)
		}
		ask = ask.Beside(held, g.k.cfg.Now())
	}
	manifests, err := ask.Manifests([]byte(component))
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
