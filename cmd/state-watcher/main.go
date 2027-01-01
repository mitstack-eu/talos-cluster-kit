// Command state-watcher tells mitstack how each resource a cluster runs does and the facts its blocks read, as soon as the
// API server says they changed. It is a program of its own since the node report runs on a timer.
//
// Usage: MITSTACK_PLATFORM_ORIGIN=<https origin> SUBSCRIPTION_ID=<subscription> RESOURCE=<resource>
// POD_NAMESPACE=<namespace> SERVICE_ACCOUNT=<account> REPORT_TOKEN_FILE=<file> READINGS_CONFIGMAP=<name>
// [ARGOCD_NAMESPACE=<namespace>] [CLUSTER_APPLICATIONS=<pattern,...>] [RUNNERS_NAMESPACE=<namespace>] [TIME_FILE=<file>]
// state-watcher
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mitstack-eu/block-kit/helpers/statesender"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/mitstack-eu/talos-cluster-kit/cmd/state-watcher/watcher"
)

const (
	exitFailure = 1
	exitUsage   = 2
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Getenv, os.Stderr))
}

func run(ctx context.Context, args []string, env func(string) string, stderr io.Writer) int {
	if len(args) > 0 {
		_, _ = fmt.Fprintf(stderr, "state-watcher: takes no argument, got %q\n", args)
		return exitUsage
	}
	cfg, err := configured(env, log.New(stderr, "", log.LstdFlags|log.LUTC).Printf)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "state-watcher: %v\n", err)
		return exitUsage
	}
	if err := watcher.Run(ctx, cfg); err != nil {
		_, _ = fmt.Fprintf(stderr, "state-watcher: %v\n", err)
		return exitFailure
	}
	return 0
}

func configured(env func(string) string, logf func(string, ...any)) (watcher.Config, error) {
	origin, err := url.Parse(env("MITSTACK_PLATFORM_ORIGIN"))
	if err != nil || origin.Host == "" || env("MITSTACK_PLATFORM_ORIGIN") != "https://"+origin.Host {
		return watcher.Config{}, fmt.Errorf("MITSTACK_PLATFORM_ORIGIN %q is no https origin", env("MITSTACK_PLATFORM_ORIGIN"))
	}
	for _, key := range []string{"SUBSCRIPTION_ID", "RESOURCE", "POD_NAMESPACE", "SERVICE_ACCOUNT", "REPORT_TOKEN_FILE", "READINGS_CONFIGMAP"} {
		if env(key) == "" {
			return watcher.Config{}, errors.New(key + " is empty")
		}
	}
	access, err := rest.InClusterConfig()
	if err != nil {
		return watcher.Config{}, fmt.Errorf("it runs in no cluster: %w", err)
	}
	kube, err := kubernetes.NewForConfig(access)
	if err != nil {
		return watcher.Config{}, err
	}
	custom, err := dynamic.NewForConfig(access)
	if err != nil {
		return watcher.Config{}, err
	}
	return watcher.Config{
		Cluster: watcher.Cluster{
			Subscription: env("SUBSCRIPTION_ID"), Resource: env("RESOURCE"), ArgoCDNamespace: env("ARGOCD_NAMESPACE"),
			Applications: strings.Split(env("CLUSTER_APPLICATIONS"), ","), RunnersNamespace: env("RUNNERS_NAMESPACE"),
		},
		Readings: types.NamespacedName{Namespace: env("POD_NAMESPACE"), Name: env("READINGS_CONFIGMAP")},
		KeySet: func(ctx context.Context) ([]byte, error) {
			return kube.Discovery().RESTClient().Get().AbsPath("/openid/v1/jwks").DoRaw(ctx)
		},
		Kube: kube, Dynamic: custom,
		Sender: statesender.Config{
			Origin: origin.String(), Token: tokenIn(env("REPORT_TOKEN_FILE")), TimeFile: env("TIME_FILE"), Client: eachOnItsOwn(), Logf: logf,
			Prove:       watcher.TokenProof(kube, env("POD_NAMESPACE"), env("SERVICE_ACCOUNT"), origin.String()),
			ProveKeySet: watcher.KeySetProof(kube, env("POD_NAMESPACE"), env("SERVICE_ACCOUNT"), origin.String()),
		},
	}, nil
}

// tokenIn reads the report token for each request, since the kubelet replaces the file when the token changes.
func tokenIn(file string) func() (string, error) {
	return func() (string, error) {
		raw, err := os.ReadFile(file)
		if err != nil {
			return "", err
		}
		token := strings.TrimSpace(string(raw))
		if token == "" {
			return "", errors.New("the file of the report token is empty")
		}
		return token, nil
	}
}

// eachOnItsOwn opens a connection for each request, since one kept open can have gone dead in the minutes between two.
func eachOnItsOwn() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true
	return &http.Client{Transport: transport}
}
