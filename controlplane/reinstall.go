package controlplane

// A cluster that never enrolled sends no node report, and both the rollout and the node replacement wait on one, so it
// can take no new release through its nodes. Its keys live only in its snapshot, so a new release needs a new install.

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
	// KeyReinstall on the network names the release a reinstall builds, from its first write until no Cloud worker,
	// node or gateway of the earlier cluster is left, so an interrupted one carries on instead of booting a node from
	// the earlier image.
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

// A recorded reinstall reads the platform again on each call, so a cluster that enrols late keeps the servers left.
func (p Plane) reinstallStep(ctx context.Context, st State, network Network) (Step, bool, error) {
	if _, recorded := network.Labels[KeyReinstall]; recorded {
		if p.ReadReport != nil && p.ReadEnrolment != nil {
			heard, err := p.everHeardFrom(ctx)
			if err != nil {
				return Step{}, false, err
			}
			if heard {
				return p.endReinstall(network, "stop building its servers again, since the cluster sent a node report or enrolled", true), true, nil
			}
		}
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

func renderedReleaseMark() (string, error) {
	release, err := noderollout.Release(toolsImage())
	if err != nil {
		return "", err
	}
	return releaseMark(release), nil
}

// neverEnrolledOnAnotherRelease names why the plane builds its cluster again, or "" when it does not. The platform is
// read last, since each read is a request.
func (p Plane) neverEnrolledOnAnotherRelease(ctx context.Context, st State, release string) (string, error) {
	nodes := st.Servers[RoleNode]
	if p.ReadReport == nil || p.ReadEnrolment == nil || len(p.WorkerAddresses) > 0 || len(nodes) == 0 {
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
	heard, err := p.everHeardFrom(ctx)
	if err != nil || heard {
		return "", err
	}
	return fmt.Sprintf("the cluster has never sent a node report or enrolled, though its newest node was created at %s, "+
		"and node %s was built from an earlier release, so the plane builds its servers again from this release, keeping "+
		"its network, firewall and load balancers", stampOf(newest.Created), nodes[stale].Name), nil
}

// everHeardFrom reads whether the cluster ever sent a node report or spent its enrolment token, two records the
// platform keeps apart, so one lost record alone never reads as a cluster that never enrolled.
func (p Plane) everHeardFrom(ctx context.Context) (bool, error) {
	read, err := p.ReadReport(ctx, time.Time{})
	if err != nil {
		return false, fmt.Errorf("reading whether the cluster ever sent a node report: %w", err)
	}
	if read != nil {
		return true, nil
	}
	enrolled, err := p.ReadEnrolment(ctx)
	if err != nil {
		return false, fmt.Errorf("reading whether the cluster ever enrolled: %w", err)
	}
	return enrolled, nil
}

func (p Plane) recordReinstall(network Network, release, why string) Step {
	labels, ended := map[string]string{}, []string{}
	for key, value := range network.Labels {
		if slices.ContainsFunc(inFlightRecords, func(record string) bool { return strings.HasPrefix(key, record) }) {
			ended = append(ended, key)
		} else {
			labels[key] = value
		}
	}
	labels[KeyReinstall] = release
	if len(ended) > 0 {
		slices.Sort(ended)
		why += ", and ends the records of work on the earlier servers: " + strings.Join(ended, ", ")
	}
	return Step{"record that the plane builds its servers again from this release", func(ctx context.Context) error {
		if err := p.API.SetNetworkLabels(ctx, network.ID, labels); err != nil {
			return fmt.Errorf("recording on network %d that the plane builds its servers again: %w", network.ID, err)
		}
		p.notify(ctx, "%s", why)
		return nil
	}}
}

// The record comes off once no server is left, so installStep deletes the earlier images and installs this release.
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
	return p.endReinstall(network, "take the reinstall's record off the network, since no server of the earlier cluster is left", false)
}

// endReinstall takes the record off the network, and with told says why in the cluster's events.
func (p Plane) endReinstall(network Network, what string, told bool) Step {
	return Step{what, func(ctx context.Context) error {
		labels := maps.Clone(network.Labels)
		delete(labels, KeyReinstall)
		if err := p.API.SetNetworkLabels(ctx, network.ID, labels); err != nil {
			return fmt.Errorf("taking the reinstall's record off network %d: %w", network.ID, err)
		}
		if told {
			p.notify(ctx, "the plane stops building its servers again and keeps those left, since the cluster sent a node report or enrolled")
		}
		return nil
	}}
}
