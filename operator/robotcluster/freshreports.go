package robotcluster

// A subscribe whose step waits on a node report ends by asking the cluster for one through its repository.

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

const nodeReportComponent = "mitstack-node-report"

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

// askForReports commits one request for every report the call's steps wait on. A request that fails is only logged,
// since the five-minute report is the backstop.
func (req ensureRequest) askForReports(ctx context.Context) {
	if req.awaited.At.IsZero() && len(req.awaited.Gateways) == 0 {
		return
	}
	if err := req.gh.commitAsk(ctx, *req.awaited); err != nil {
		log.Printf("%s: subscription %s: the step waits on the next five-minute node report, since asking for one failed: %v", req.k.cfg.Block, req.subID, err)
	}
}

// commitAsk writes ask beside what the ask main holds still waits on, and nothing while main holds no node report to run.
func (g *githubAccess) commitAsk(ctx context.Context, ask report.Ask) error {
	repository := g.Repo.FullName()
	head, err := g.Client.HeadCommit(ctx, repository)
	if err != nil || head == "" {
		return err
	}
	component, found, err := g.readFileAt(ctx, rollout.ComponentFile(nodeReportComponent), head)
	if err != nil || !found {
		return err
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
	if err != nil || manifests == nil {
		return err
	}
	written := string(manifests)
	if err := g.commit(ctx, head, "Ask for the node report the next step waits on", map[string]*string{report.AskFile: &written}); err != nil {
		return fmt.Errorf("committing %s to %s: %w", report.AskFile, repository, err)
	}
	return nil
}
