// Command scratch-rollout writes the rollout Job for one zone of a scratch cluster, whose single etcd member is the
// person's to risk.
//
// Usage: scratch-rollout -etcd-member <node> [-zone fsn1] [-nodes 1] >job.yaml
//
// It exists because the Job needs a node report and the redundancy guard a block passes, and a scratch cluster runs
// neither Argo CD nor the node report, so the command builds both from the kit's own types. The Job it writes runs the
// tools image the kit pins. It exits 1 on a missing flag or a Job the rollout refuses.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const (
	usage         = "usage: scratch-rollout -etcd-member <node> [-zone fsn1] [-nodes 1] >job.yaml"
	argoCDHealthy = "Healthy"
	argoCDSynced  = "Synced"
	// readBeforeStep places the report's read inside the step, which the rollout refuses a read from before.
	readBeforeStep = time.Minute
)

// scratchGuard stands in for block-kit's redundancy guard on a plane of one member, and holds any set that keeps
// redundancy, which a scratch cluster's report never names.
var scratchGuard redundant.Guard = func(set redundant.Set, member string, _ time.Time) error {
	if set.Minimum != redundant.NoRedundancy {
		return fmt.Errorf("refused:%s: the scratch guard judges only a plane of one member, not %s of the %s",
			redundant.ClassBelowMinimum, member, set.Name)
	}
	return nil
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "scratch-rollout:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("scratch-rollout", flag.ContinueOnError)
	zone := flags.String("zone", "fsn1", "the zone whose nodes the Job changes")
	member := flags.String("etcd-member", "", "the hostname of the cluster's one etcd member")
	nodes := flags.Int("nodes", 1, "how many of the zone's nodes are behind")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *member == "" {
		return errors.New("-etcd-member is required; " + usage)
	}
	now := time.Now()
	read, err := scratchReport(*member, now)
	if err != nil {
		return err
	}
	job, err := noderollout.Job(noderollout.Rollout{
		ToolsImage: tools.Image, Zone: *zone, Nodes: *nodes, Report: read,
		StepStart: now.Add(-readBeforeStep), Guard: scratchGuard, WithoutOpenBao: true,
	})
	if err != nil {
		return err
	}
	_, err = out.Write(job)
	return err
}

// etcdMember is one etcd member as the node report lists it.
type etcdMember struct {
	Hostname string `json:"hostname"`
	Healthy  bool   `json:"healthy"`
}

// scratchReport is a node report read at at, listing member as the one healthy etcd member and Argo CD's own
// Application Healthy and Synced, which is all the rollout reads of a cluster without OpenBao.
func scratchReport(member string, at time.Time) (report.Read, error) {
	var body struct {
		Etcd struct {
			Members []etcdMember `json:"members"`
		} `json:"etcd"`
		ArgoCD struct {
			Applications []report.Application `json:"applications"`
		} `json:"argocd"`
	}
	body.Etcd.Members = []etcdMember{{Hostname: member, Healthy: true}}
	body.ArgoCD.Applications = []report.Application{
		{Name: rollout.ApplicationPrefix + "argocd", Health: argoCDHealthy, Sync: argoCDSynced},
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return report.Read{}, fmt.Errorf("encoding the scratch report of %s: %w", member, err)
	}
	return report.Read{Body: encoded, At: at}, nil
}
