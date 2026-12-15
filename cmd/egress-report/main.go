// Command egress-report serves the node report's two parts of the egress guard: the copySubjects member the signed
// report carries, and the policy writer that keeps the guard's Cilium policy, deny list and token current.
//
// Usage: egress-report copy-subjects
//
//	egress-report follow
//
// copy-subjects prints the JSON object of each block id and its copies' subject on standard output and each account it
// leaves out on standard error. follow reads MITSTACK_PLATFORM_ORIGIN, SUBSCRIPTION_ID and EGRESS_DENY_FIXED, a comma
// list of ranges, and runs until it is stopped. It exists because a guard passes a copy's tunnel only to a host the
// platform's reach route names, and only the cluster can tell the platform which account each block's copies run as.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/egressnames"

	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// rules are block-kit's names and rules for a block's copies, which a block labels its copies and checks their reach by.
var rules = report.EgressRules{
	CopyLabel: egressnames.CopyBlockLabel, GuardOnlyLabel: egressnames.GuardOnlyNamespaceLabel, GuardOnlyValue: egressnames.GuardOnlyNamespaceValue,
	CheckBlockID: egressnames.CheckBlockID, IsReachHost: contract.IsReachHost, ReachHold: egressnames.ReachHoldLimit,
}

const (
	exitFailed = 1
	exitUsage  = 2
	retry      = 10 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Getenv, report.RunCommand, os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, env func(string) string, cmd report.Runner, stdout, stderr io.Writer) int {
	if len(args) != 1 {
		_, _ = fmt.Fprintf(stderr, "egress-report: takes copy-subjects or follow, got %q\n", args)
		return exitUsage
	}
	switch args[0] {
	case "copy-subjects":
		subjects, err := report.ReadCopySubjects(ctx, cmd, rules, stderr)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "egress-report: %v\n", err)
			return exitFailed
		}
		if err := json.NewEncoder(stdout).Encode(subjects); err != nil {
			_, _ = fmt.Fprintf(stderr, "egress-report: %v\n", err)
			return exitFailed
		}
		return 0
	case "follow":
		f, err := follower(env, cmd, stderr)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "egress-report: %v\n", err)
			return exitUsage
		}
		if err := f.Run(ctx, retry); err != nil && ctx.Err() == nil {
			_, _ = fmt.Fprintf(stderr, "egress-report: %v\n", err)
			return exitFailed
		}
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "egress-report: takes copy-subjects or follow, got %q\n", args[0])
		return exitUsage
	}
}

func follower(env func(string) string, cmd report.Runner, log io.Writer) (*report.EgressFollow, error) {
	origin, err := url.Parse(env("MITSTACK_PLATFORM_ORIGIN"))
	if err != nil || origin.Scheme != "https" || origin.Host == "" || origin.Path != "" {
		return nil, fmt.Errorf("MITSTACK_PLATFORM_ORIGIN %q is no https origin", env("MITSTACK_PLATFORM_ORIGIN"))
	}
	subscription := env("SUBSCRIPTION_ID")
	if subscription == "" {
		return nil, fmt.Errorf("SUBSCRIPTION_ID is empty")
	}
	var fixed []netip.Prefix
	for _, raw := range strings.Split(env("EGRESS_DENY_FIXED"), ",") {
		p, err := netip.ParsePrefix(strings.TrimSpace(raw))
		if err != nil {
			return nil, fmt.Errorf("EGRESS_DENY_FIXED holds %q: %w", raw, err)
		}
		fixed = append(fixed, p)
	}
	return &report.EgressFollow{
		Rules: rules, Origin: origin, Subscription: subscription, Fixed: fixed,
		Cluster: report.KubectlCluster{Run: cmd}, Client: report.NewReachClient(rules.ReachHold), Log: log, Now: time.Now,
	}, nil
}
