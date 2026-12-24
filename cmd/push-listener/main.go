// Command push-listener has the cluster's Argo CD read a repository as soon as the platform tells of a commit to it.
//
// Usage: push-listener
//
// It reads MITSTACK_PLATFORM_ORIGIN and SUBSCRIPTION_ID, holds the cluster's one stream to the platform open, and runs
// until it is stopped. It exists because Argo CD's timed read finds a commit only minutes after it landed, and the
// platform opens no connection into a cluster to tell it sooner.
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/report"
)

const (
	exitFailed = 1
	exitUsage  = 2
	retry      = 10 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Getenv, report.RunCommand, os.Stderr))
}

func run(ctx context.Context, args []string, env func(string) string, cmd report.Runner, stderr io.Writer) int {
	if len(args) > 0 {
		_, _ = fmt.Fprintf(stderr, "push-listener: takes no argument, got %q\n", args)
		return exitUsage
	}
	f, err := follower(env, cmd, stderr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "push-listener: %v\n", err)
		return exitUsage
	}
	if err := f.Run(ctx, retry); err != nil && ctx.Err() == nil {
		_, _ = fmt.Fprintf(stderr, "push-listener: %v\n", err)
		return exitFailed
	}
	return 0
}

func follower(env func(string) string, cmd report.Runner, log io.Writer) (*report.PushFollow, error) {
	origin, err := url.Parse(env("MITSTACK_PLATFORM_ORIGIN"))
	if err != nil || origin.Scheme != "https" || origin.Host == "" || origin.Path != "" {
		return nil, fmt.Errorf("MITSTACK_PLATFORM_ORIGIN %q is no https origin", env("MITSTACK_PLATFORM_ORIGIN"))
	}
	subscription := env("SUBSCRIPTION_ID")
	if subscription == "" {
		return nil, fmt.Errorf("SUBSCRIPTION_ID is empty")
	}
	return &report.PushFollow{
		Origin: origin, Subscription: subscription, Cluster: report.KubectlCluster{Run: cmd}, Client: &http.Client{},
		Silence: report.SignalSilence, Log: log, Now: time.Now,
	}, nil
}
