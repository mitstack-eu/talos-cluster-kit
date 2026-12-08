package controlplane

// A cluster that never enrolled sends no node report, and both the rollout and the node replacement wait on one, so it
// can take no new release through its nodes. Its keys live only in its snapshot, so a new release needs a new install:
// once its nodes had time to enrol, the plane deletes every server of a cluster built from another release and installs
// again, keeping the network, the firewall and the load balancers.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

const (
	// KeyImageRelease on the builder, the cluster's snapshot and each node names the release the image was built from,
	// as releaseMark encodes it.
	KeyImageRelease = "mitstack.dev/image-release"
	// KeyReinstall on the network names the release a reinstall builds, from its first write until no server of the
	// earlier cluster is left, so an interrupted one carries on instead of booting a node from the earlier image.
	KeyReinstall = "mitstack.dev/reinstall"
)

// EnrolmentGrace is how long after its newest node's creation a cluster that sent no node report is judged never to
// enrol: the etcd bootstrap's admin credentials have lapsed by then, and three report intervals cover a late report.
const EnrolmentGrace = adminTalosconfigTTL + 3*report.Interval

// inFlightRecords are the network records of work on the earlier cluster's servers, which a reinstall ends.
var inFlightRecords = []string{KeyNodeReplace, KeyGatewayFailed, KeyGatewayGone, KeyGatewayUpgrade}

// reinstallOrder deletes the pool's workers and the nodes before the gateways they pull their images through.
var reinstallOrder = []Role{RoleCloudWorker, RoleNode, RoleGateway}

// releaseMark encodes release as a Hetzner label value, which holds no colon and 63 characters at most.
func releaseMark(release string) string {
	return labelDigest(release)
}

// reinstallStep carries on a recorded reinstall, or starts one on a plane that never enrolled on another release.
func (p Plane) reinstallStep(ctx context.Context, st State, network Network) (Step, bool, error) {
	if _, recorded := network.Labels[KeyReinstall]; recorded {
		return p.reinstallDeleteStep(st, network), true, nil
	}
	release, err := renderedReleaseMark()
	if err != nil {
		return Step{}, false, err
	}
	why, err := p.neverEnrolledOnAnotherRelease(ctx, st, release)
	if err != nil || why == "" {
		return Step{}, false, err
	}
	return p.recordReinstall(network, release, why), true, nil
}

// renderedReleaseMark is the mark of the release this kit renders a cluster from.
func renderedReleaseMark() (string, error) {
	release, err := noderollout.Release(toolsImage())
	if err != nil {
		return "", err
	}
	return releaseMark(release), nil
}

// neverEnrolledOnAnotherRelease names why the plane builds its cluster again, or "" when it does not. Only a plane with
// no worker outside Hetzner Cloud qualifies, whose newest node is older than the grace, one of whose nodes was built from
// another release, and that never sent a node report. The reports are read last, since that read is a request.
func (p Plane) neverEnrolledOnAnotherRelease(ctx context.Context, st State, release string) (string, error) {
	nodes := st.Servers[RoleNode]
	if p.ReadReport == nil || len(p.WorkerAddresses) > 0 || len(nodes) == 0 {
		return "", nil
	}
	newest := slices.MaxFunc(nodes, func(a, b Server) int { return a.Created.Compare(b.Created) })
	if p.now().Sub(newest.Created) < EnrolmentGrace {
		return "", nil
	}
	stale := slices.IndexFunc(nodes, func(n Server) bool { return n.Labels[KeyImageRelease] != release })
	if stale < 0 {
		return "", nil
	}
	read, err := p.ReadReport(ctx, time.Time{})
	if err != nil {
		return "", fmt.Errorf("reading whether the cluster ever sent a node report: %w", err)
	}
	if read != nil {
		return "", nil
	}
	return fmt.Sprintf("the cluster has sent no node report since its newest node was created at %s, and node %s was built "+
		"from an earlier release, so the plane builds its servers again from this release, keeping its network, firewall "+
		"and load balancers", stampOf(newest.Created), nodes[stale].Name), nil
}

// recordReinstall records the reinstall on the network and ends the records of work on the earlier cluster's servers.
func (p Plane) recordReinstall(network Network, release, why string) Step {
	return Step{"record that the plane builds its servers again from this release", func(ctx context.Context) error {
		labels := map[string]string{}
		for key, value := range network.Labels {
			if !slices.ContainsFunc(inFlightRecords, func(record string) bool { return strings.HasPrefix(key, record) }) {
				labels[key] = value
			}
		}
		labels[KeyReinstall] = release
		if err := p.API.SetNetworkLabels(ctx, network.ID, labels); err != nil {
			return fmt.Errorf("recording on network %d that the plane builds its servers again: %w", network.ID, err)
		}
		p.notify(ctx, "%s", why)
		return nil
	}}
}

// reinstallDeleteStep deletes the next server of the earlier cluster, one a call, and takes the record off once none is
// left, so installStep deletes the earlier images and installs from this release.
func (p Plane) reinstallDeleteStep(st State, network Network) Step {
	for _, r := range reinstallOrder {
		if servers := st.Servers[r]; len(servers) > 0 {
			s := servers[0]
			return Step{fmt.Sprintf("delete the %s %s of the cluster the plane builds again", r, s.Name), func(ctx context.Context) error {
				if err := p.API.DeleteServer(ctx, s.ID); err != nil {
					return fmt.Errorf("deleting the %s %d of the cluster the plane builds again: %w", r, s.ID, err)
				}
				return nil
			}}
		}
	}
	return Step{"take the reinstall's record off the network, since no server of the earlier cluster is left", func(ctx context.Context) error {
		labels := maps.Clone(network.Labels)
		delete(labels, KeyReinstall)
		if err := p.API.SetNetworkLabels(ctx, network.ID, labels); err != nil {
			return fmt.Errorf("taking the reinstall's record off network %d: %w", network.ID, err)
		}
		return nil
	}}
}
