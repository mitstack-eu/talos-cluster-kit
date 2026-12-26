package controlplane

// A cluster that never enrolled sends no node report, which the rollout and the node replacement both wait on, so
// only a new install brings it a new release.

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
	// KeyReinstall on the network names the release a reinstall builds, from its first write until no server or etcd
	// removal file of the earlier cluster is left, so an interrupted one carries on instead of booting the earlier image.
	KeyReinstall = "mitstack.dev/reinstall"
	// KeyWorkerReplace on the network, followed by a member key, records the Cloud worker an upgrade asked to replace,
	// so each later call carries the replacement on and reads another server of that key as its successor.
	KeyWorkerReplace = "mitstack.dev/worker-replace-"
	// ReplacedBurst ends the record of a burst member's replacement, so its successor is one before Hetzner lists it.
	ReplacedBurst = "-burst"
	// KeyWorkerRemove on the network, followed by a member key, records the Cloud worker a scaling pool removes, which
	// goes the way a replaced worker goes but leaves no successor.
	KeyWorkerRemove = "mitstack.dev/worker-remove-"
)

// EnrolmentGrace is how long after its newest node's creation a cluster that sent no node report is judged never to
// enrol: the etcd bootstrap's admin credentials have lapsed by then, and three report intervals cover a late report.
const EnrolmentGrace = adminTalosconfigTTL + 3*report.Interval

// inFlightRecords name in words each network record of work on the earlier cluster's servers, which a reinstall ends.
var inFlightRecords = map[string]string{
	KeyNodeReplace:    "the replacement of the node in ",
	KeyGatewayFailed:  "the replacement of the failed gateway in ",
	KeyGatewayGone:    "the wait for the gateway gone from ",
	KeyGatewayUpgrade: "the upgrade of the gateways",
	KeyWorkerReplace:  "the replacement of the Cloud worker ",
	KeyWorkerRemove:   "the removal of the Cloud worker ",
}

// reinstallOrder deletes the pool's workers and the nodes before the gateways they pull their images through.
var reinstallOrder = []Role{RoleCloudWorker, RoleNode, RoleGateway}

// releaseMark encodes release as a Hetzner label value, which holds no colon and 63 characters at most.
func releaseMark(release string) string {
	return labelDigest(release)
}

// NodeImageOn reports whether the cluster image, which a replaced control-plane node boots from, was built from
// release; known is false while the cluster keeps no one image labelled with the release it was built from.
func (st State) NodeImageOn(release string) (on, known bool) {
	snap, ok := st.Snapshot()
	return builtFrom(snap, ok, release)
}

// WorkerImageOn reports whether the worker image, which a replaced Cloud worker boots from, was built from release;
// known is false while that image names no release it was built from.
func (st State) WorkerImageOn(release string) (on, known bool) {
	snap, ok := st.WorkerSnapshot()
	return builtFrom(snap, ok, release)
}

func builtFrom(snap Snapshot, ok bool, release string) (on, known bool) {
	mark := snap.Labels[KeyImageRelease]
	if !ok || mark == "" {
		return false, false
	}
	return mark == releaseMark(release), true
}

// A recorded reinstall reads the platform again on each call, so a cluster that enrols late keeps the servers left.
func (p Plane) reinstallStep(ctx context.Context, st State, network Network) (Step, bool, error) {
	if _, recorded := network.Labels[KeyReinstall]; recorded {
		if p.ReadReport == nil || p.ReadEnrolment == nil {
			return p.endReinstall(network, "the block reads no node report or no enrolment to judge the cluster by"), true, nil
		}
		heard, err := p.everHeardFrom(ctx)
		if err != nil {
			return Step{}, false, err
		}
		if heard {
			return p.endReinstall(network, "the cluster sent a node report or enrolled"), true, nil
		}
		return p.reinstallDeleteStep(ctx, st, network)
	}
	release, why, err := p.neverEnrolledOnAnotherRelease(ctx, st)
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

// neverEnrolledOnAnotherRelease returns the release mark the plane builds its cluster again from and why, or "" when
// it does not, reading the platform last since each read is a request.
func (p Plane) neverEnrolledOnAnotherRelease(ctx context.Context, st State) (string, string, error) {
	nodes := st.Servers[RoleNode]
	if p.ReadReport == nil || p.ReadEnrolment == nil || len(p.WorkerAddresses) > 0 || len(nodes) == 0 {
		return "", "", nil
	}
	newest := slices.MaxFunc(nodes, func(a, b Server) int { return a.Created.Compare(b.Created) })
	if p.now().Sub(newest.Created) < EnrolmentGrace {
		return "", "", nil
	}
	release, err := renderedReleaseMark()
	if err != nil {
		return "", "", err
	}
	stale := slices.IndexFunc(nodes, func(n Server) bool { return n.Labels[KeyImageRelease] != release })
	if stale < 0 {
		return "", "", nil
	}
	heard, err := p.everHeardFrom(ctx)
	if err != nil || heard {
		return "", "", err
	}
	return release, fmt.Sprintf("the cluster has never sent a node report or enrolled, though its newest node was created at %s, "+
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
		labels[key] = value
		for record, words := range inFlightRecords {
			if suffix, ok := strings.CutPrefix(key, record); ok {
				ended = append(ended, words+suffix)
				delete(labels, key)
			}
		}
	}
	labels[KeyReinstall] = release
	if len(ended) > 0 {
		slices.Sort(ended)
		why += ", and ends the work begun on the earlier servers: " + strings.Join(ended, ", ")
	}
	return Step{"record that the plane builds its servers again from this release", func(ctx context.Context) error {
		if err := p.API.SetNetworkLabels(ctx, network.ID, labels); err != nil {
			return fmt.Errorf("recording on network %d that the plane builds its servers again: %w", network.ID, err)
		}
		p.notify(ctx, "%s", why)
		return nil
	}}
}

// The deletes bypass Guard, which judges a removal by node reports this cluster never sent.
func (p Plane) reinstallDeleteStep(ctx context.Context, st State, network Network) (Step, bool, error) {
	for _, r := range reinstallOrder {
		if servers := st.Servers[r]; len(servers) > 0 {
			s := servers[0]
			return Step{fmt.Sprintf("delete the %s %s of the cluster the plane builds again", r, s.Name), func(ctx context.Context) error {
				if err := p.API.DeleteServer(ctx, s.ID); err != nil {
					return fmt.Errorf("deleting the %s %d of the cluster the plane builds again: %w", r, s.ID, err)
				}
				return nil
			}}, true, nil
		}
	}
	// A new node takes the name of the earlier one an etcd removal file names, so the file would remove it.
	if p.Removals.writable() {
		held, err := p.Removals.held(ctx)
		if err != nil {
			return Step{}, false, err
		}
		if len(held) > 0 {
			g, err := p.takeOut(held[0], "since the plane builds the cluster again and a new node takes the name it removes")
			return g.step, true, err
		}
	}
	return p.reinstallRecordOff(network, "take the reinstall's record off the network, since no server of the earlier cluster is left", nil), true, nil
}

// endReinstall stops a reinstall for why, keeping the servers left.
func (p Plane) endReinstall(network Network, why string) Step {
	return p.reinstallRecordOff(network, "stop building its servers again, since "+why, func(ctx context.Context) {
		p.notify(ctx, "the plane stops building its servers again and keeps those left, since %s", why)
	})
}

func (p Plane) reinstallRecordOff(network Network, what string, done func(context.Context)) Step {
	return Step{what, func(ctx context.Context) error {
		labels := maps.Clone(network.Labels)
		delete(labels, KeyReinstall)
		if err := p.API.SetNetworkLabels(ctx, network.ID, labels); err != nil {
			return fmt.Errorf("taking the reinstall's record off network %d: %w", network.ID, err)
		}
		if done != nil {
			done(ctx)
		}
		return nil
	}}
}
