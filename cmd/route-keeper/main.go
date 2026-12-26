// Command route-keeper keeps the default route of a cluster's network on a gateway that passes calls on to Hetzner's
// Cloud API, from a pod on each control-plane node.
//
// Usage: route-keeper --selector <labels> --gateways <address>[,<address>...]
//
// It runs until it is told to stop, logging each change it makes and each new failure it meets, and exits 2 on a wrong
// argument and 1 outside a cluster. It moves the route once three passes in a row find the route's gateway failing, and
// adds a missing one, through a gateway that answers, holding the Lease the cluster's keepers share. It exists because a
// cluster that lost the gateway its default route names cannot reach Hetzner over that route to move it.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/routekeeper"
)

const (
	exitFailed = 1
	exitUsage  = 2
)

const (
	accountDir = "/var/run/secrets/kubernetes.io/serviceaccount/"
	// kubernetesTimeout stays well under the lock's length, so a try at an API server that is gone leaves time for another.
	kubernetesTimeout = 5 * time.Second
	longestRetry      = 10 * time.Second
)

// pod is what one keeper is given by the node and cluster it runs on.
type pod struct {
	kubernetes routekeeper.Kubernetes
	name       string
	gateways   routekeeper.Passthrough
	limit      *routekeeper.Pause
	// retry is the wait before the next pass, or the next look at a running change, after so many in a row.
	retry func(count int) time.Duration
	log   io.Writer
}

// cluster names the one network whose default route is kept, and the gateways it may name.
type cluster struct {
	selector string
	gateways []netip.Addr
}

func main() {
	os.Exit(start())
}

func start() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	p, err := inCluster(os.Stderr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "route-keeper: %v\n", err)
		return exitFailed
	}
	return run(ctx, os.Args[1:], p)
}

func inCluster(log io.Writer) (pod, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return pod{}, errors.New("KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT name no Kubernetes API")
	}
	ca, err := os.ReadFile(accountDir + "ca.crt")
	if err != nil {
		return pod{}, fmt.Errorf("reading the cluster's certificate authority: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return pod{}, errors.New("the account's ca.crt holds no certificate")
	}
	name, err := os.Hostname()
	if err != nil {
		return pod{}, fmt.Errorf("reading the pod's name: %w", err)
	}
	return pod{
		kubernetes: routekeeper.Kubernetes{
			URL: "https://" + net.JoinHostPort(host, port),
			HTTP: &http.Client{Timeout: kubernetesTimeout, Transport: &http.Transport{
				TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
				// Each call opens its own connection, so none is stuck on an API server that is gone.
				DisableKeepAlives: true,
			}},
			Token: readAccountToken,
		},
		name:     name,
		gateways: routekeeper.Passthrough{Port: components.CloudAPIPort},
		limit:    &routekeeper.Pause{Now: time.Now},
		retry:    func(count int) time.Duration { return min(time.Duration(count+1)*time.Second, longestRetry) },
		log:      log,
	}, nil
}

// readAccountToken reads the mounted token anew, since the kubelet replaces it before it expires.
func readAccountToken() (string, error) {
	token, err := os.ReadFile(accountDir + "token")
	return strings.TrimSpace(string(token)), err
}

func run(ctx context.Context, args []string, p pod) int {
	c, err := parse(args, p.log)
	if err != nil {
		fmt.Fprintf(p.log, "route-keeper: %v\n", err)
		return exitUsage
	}
	lease := &routekeeper.Lease{Kubernetes: p.kubernetes, Namespace: components.AutoscalerNamespace,
		Name: components.RouteKeeperName, Holder: p.name, Now: time.Now}
	p.keep(ctx, &routekeeper.Keeper{
		Selector: c.selector, Gateways: c.gateways,
		Answers: p.gateways.Answers, Through: p.cloudThrough, Hold: lease.Hold,
		Now: time.Now, Log: prefixed{p.log},
	})
	return 0
}

func parse(args []string, stderr io.Writer) (cluster, error) {
	flags := flag.NewFlagSet("route-keeper", flag.ContinueOnError)
	flags.SetOutput(stderr)
	selector := flags.String("selector", "", "the labels that select the cluster's network")
	named := flags.String("gateways", "", "the gateways' addresses on that network, comma-separated")
	if err := flags.Parse(args); err != nil {
		return cluster{}, err
	}
	if *selector == "" || *named == "" || flags.NArg() > 0 {
		return cluster{}, errors.New("takes --selector and --gateways alone")
	}
	c := cluster{selector: *selector}
	for _, address := range strings.Split(*named, ",") {
		gateway, err := netip.ParseAddr(address)
		if err != nil {
			return cluster{}, fmt.Errorf("--gateways: %w", err)
		}
		c.gateways = append(c.gateways, gateway)
	}
	return c, nil
}

// cloudThrough reads the token anew for each use, so a rotated one needs no restart.
func (p pod) cloudThrough(ctx context.Context, gateway netip.Addr) (routekeeper.Cloud, error) {
	token, err := p.kubernetes.SecretItem(ctx, components.AutoscalerNamespace, components.AutoscalerSecret, components.AutoscalerTokenItem)
	if err != nil {
		return nil, fmt.Errorf("reading the Hetzner token: %w", err)
	}
	return controlplane.NewAPI(token, components.RouteKeeperName, controlplane.Calls{
		HTTP:        p.limit.Client(p.gateways.Client(gateway)),
		PollBackoff: p.retry,
	}), nil
}

// keep holds a connection through the route's gateway between passes, so its loss is seen without waiting out a minute.
func (p pod) keep(ctx context.Context, keeper *routekeeper.Keeper) {
	failed, said := 0, ""
	for ctx.Err() == nil {
		gateway, err := keeper.Pass(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			failed++
			if err.Error() != said {
				said = err.Error()
				fmt.Fprintf(p.log, "route-keeper: %s\n", said)
			}
		default:
			if said != "" {
				fmt.Fprintf(p.log, "route-keeper: the default route's gateway %s answers\n", gateway)
			}
			failed, said = 0, ""
			p.gateways.Watch(ctx, gateway)
		}
		p.pause(ctx, failed)
	}
}

func (p pod) pause(ctx context.Context, failed int) {
	select {
	case <-ctx.Done():
	case <-time.After(p.retry(failed)):
	}
}

// prefixed names the command at the start of each line, each of which arrives in one write.
type prefixed struct{ io.Writer }

func (p prefixed) Write(line []byte) (int, error) {
	if _, err := io.WriteString(p.Writer, "route-keeper: "); err != nil {
		return 0, err
	}
	return p.Writer.Write(line)
}
