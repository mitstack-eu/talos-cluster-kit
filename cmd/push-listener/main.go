// Command push-listener has the cluster's Argo CD read a repository as soon as the platform names a commit to it, which
// Argo CD's timed read finds only minutes later. The platform opens no connection into a cluster, so it opens one out.
//
// Usage: MITSTACK_PLATFORM_ORIGIN=<https origin> SUBSCRIPTION_ID=<subscription> push-listener
package main

import (
	"context"
	"errors"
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
	exitUsage = 2
	retry     = 10 * time.Second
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
	_ = f.Run(ctx, retry)
	return 0
}

func follower(env func(string) string, cmd report.Runner, log io.Writer) (*report.PushFollow, error) {
	origin, err := url.Parse(env("MITSTACK_PLATFORM_ORIGIN"))
	if err != nil || origin.Scheme != "https" || origin.Host == "" || origin.Path != "" {
		return nil, fmt.Errorf("MITSTACK_PLATFORM_ORIGIN %q is no https origin", env("MITSTACK_PLATFORM_ORIGIN"))
	}
	subscription := env("SUBSCRIPTION_ID")
	if subscription == "" {
		return nil, errors.New("SUBSCRIPTION_ID is empty")
	}
	return &report.PushFollow{
		Origin: origin, Subscription: subscription, Cluster: report.KubectlCluster{Run: cmd}, Client: streamClient(),
		Silence: report.SignalSilence, Log: log, Now: time.Now,
	}, nil
}

// streamClient opens a connection for each stream, since HTTP/2 would open the next one on a connection that went dead.
func streamClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true
	return &http.Client{Transport: transport, CheckRedirect: refuseRedirect}
}

// refuseRedirect keeps the token at the platform's origin, since Go sends it on to another port or scheme of the same host.
func refuseRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
