package robotcluster

// The proof an ingress load balancer opens on: a node report reading every Traefik on a manifest that trusts it.

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

const (
	traefik       = "traefik"
	traefikSettle = "every Traefik runs its manifest"
)

// ingressTrust names why the newest node report does not yet prove that every Traefik trusts each ingress load
// balancer, and is empty once it does.
func (c convergence) ingressTrust(ctx context.Context) (string, error) {
	if c.plane.ReadReport == nil {
		return "no node report is read", nil
	}
	read, err := c.plane.ReadReport(ctx, time.Time{})
	if err != nil {
		return "", err
	}
	if read == nil {
		return "no node report has arrived yet", nil
	}
	app, unknown := reportedApplication(*read, traefik, traefikSettle)
	if unknown != "" {
		return unknown, nil
	}
	// Argo CD reads a DaemonSet Healthy only once each node runs its current pod, so a settled Traefik covers every one.
	if reason := unsettledApplication(app, traefikSettle); reason != "" {
		return reason, nil
	}
	if app.Revision == "" {
		return "the newest node report gives no revision of the Application " + app.Name, nil
	}
	return c.revisionTrust(ctx, *read, app)
}

// revisionTrust names why the revision Traefik's Application synced is no proof, such as a report no newer than its
// commit or a Traefik that leaves an ingress load balancer's address untrusted.
func (c convergence) revisionTrust(ctx context.Context, read report.Read, app report.Application) (string, error) {
	gh := c.req.gh
	committed, err := gh.Client.CommittedAt(ctx, gh.Repo.FullName(), app.Revision)
	if err != nil {
		return "", fmt.Errorf("reading when revision %s of %s was committed: %w", app.Revision, gh.Repo.FullName(), err)
	}
	if !read.At.After(committed) {
		return fmt.Sprintf("the newest node report was made at %s, at or before the time revision %s was committed, %s",
			read.At.UTC().Format(time.RFC3339), app.Revision, committed.UTC().Format(time.RFC3339)), nil
	}
	synced := fmt.Sprintf("the Application %s last synced revision %s, ", app.Name, app.Revision)
	manifest, found, err := gh.readFileAt(ctx, rollout.ComponentFile(traefik), app.Revision)
	if err != nil {
		return "", err
	}
	if !found {
		return synced + "which holds no Traefik", nil
	}
	trusted, err := components.TrustedProxySenders([]byte(manifest))
	if err != nil {
		return synced + "whose trust cannot be read: " + err.Error(), nil
	}
	if slices.ContainsFunc(components.IngressLoadBalancerAddresses, func(a netip.Addr) bool { return !slices.Contains(trusted, a) }) {
		return synced + "whose Traefik trusts " + joined(trusted) + " alone", nil
	}
	return "", nil
}

func joined(addresses []netip.Addr) string {
	out := make([]string, len(addresses))
	for i, a := range addresses {
		out[i] = a.String()
	}
	return strings.Join(out, ", ")
}

// ingressOutputs gives a port scan the address of loc's ingress load balancer, which should answer from its first port
// on, whether or not a target stands behind it.
func ingressOutputs(loc string) func(controlplane.State) map[string]string {
	return func(st controlplane.State) map[string]string {
		exposure := exposurePrivate
		if lb, _ := st.LoadBalancerIn(controlplane.RoleIngress, loc); loc == controlplane.GatewayLocation || len(lb.Services) > 0 {
			exposure = exposurePublic
		}
		return loadBalancerOutputs(controlplane.RoleIngress, loc, exposure)(st)
	}
}
