package robotcluster

import (
	"context"
	"errors"
	"fmt"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
)

// Delete removes the cluster's labelled Cloud resources, the snapshot holding its keys among them, and its repository, and
// for a cluster with a dedicated server also stops its install and releases the server without cancelling it before the
// Cloud delete, then cancels its vSwitch; a missing Robot login or GitHub connection leaves that part in place and
// refuses, naming it. A request that names no server deletes nothing while the cluster holds one it cannot release.
func (k *Cluster) Delete(ctx context.Context, d contract.Desired) (map[string]string, error) {
	token, err := operator.HetznerToken(d)
	if err != nil {
		return nil, err
	}
	subID, err := subscriptionID(d)
	if err != nil {
		return nil, err
	}
	p := k.NewPlane(k.cfg.CloudAPI(token), subID, d.Params["appName"])
	p.Autoscaler = k.autoscalerPool(d)
	// A call that still works on the dedicated server can change every reading taken before it ends.
	if err := awaitClaim(ctx, p); err != nil {
		return nil, err
	}
	networks, err := p.API.ListNetworks(ctx, p.Selector())
	if err != nil {
		return nil, fmt.Errorf("reading the cluster network: %w", err)
	}
	var server robotTarget
	var released []robotTarget
	reading, readable := contract.Observation{State: contract.Absent}, false
	if k.cloudOnly(d) {
		if released, err = k.releaseRecorded(ctx, d, p, networks); err != nil {
			return nil, err
		}
	} else {
		server, reading, readable = k.robotReader(ctx, d)
	}
	var own []robot.VSwitch
	if reading.State != contract.Absent && readable {
		server = server.afresh()
		k.narrate(ctx, d, "deleting the dedicated server's helper, if one runs")
		if err := k.abandonHelper(ctx, d, p, server); err != nil {
			return nil, err
		}
		k.narrate(ctx, d, "releasing the dedicated server")
		if own, err = server.ownVSwitches(ctx); err != nil {
			return nil, err
		}
		k.narrateNotInAccount(ctx, d, server, own)
		if err := server.releaseServer(ctx, own); err != nil {
			return nil, settlingWait(err, false)
		}
		released = []robotTarget{server}
	}
	if err := noStepBegunSince(ctx, p, networks, released); err != nil {
		return nil, err
	}
	k.narrate(ctx, d, "deleting the cluster's Hetzner Cloud resources")
	if k.cloudOnly(d) {
		if err := forgetReleased(ctx, p, networks); err != nil {
			return nil, err
		}
	}
	gh, ghErr := clusterrepo.DialApp(d, k.cfg.Block, k.cfg.GitHubClient)
	// The helpers carry no subscription label, so the plane's delete leaves them, and Hetzner deletes no firewall they use.
	if _, err := k.helperCloud(p).sweep(ctx); err != nil {
		return nil, err
	}
	if err := p.Delete(ctx); err != nil {
		return nil, err
	}
	deleted := "the cluster's Hetzner Cloud resources are deleted"
	if reading.State != contract.Absent {
		if err := k.cancelDedicatedVSwitch(ctx, d, server, own, reading, readable); err != nil {
			return nil, err
		}
		deleted = "the cluster's Hetzner resources are deleted and the dedicated server is released"
	}
	if ghErr != nil {
		return nil, handler.Refuse("repository-left-in-place", "%s, but the cluster repository was left in place: %s", deleted, operator.RefusalDetail(ghErr))
	}
	return nil, gh.DeleteOwn(ctx, func(step string) { k.narrate(ctx, d, step) })
}

// abandonHelper ends the step the cluster network records a helper running, leaving the server's firewall to the release
// that follows and resetting none its owner took back or renamed.
func (k *Cluster) abandonHelper(ctx context.Context, d contract.Desired, p controlplane.Plane, t robotTarget) error {
	networks, err := p.API.ListNetworks(ctx, p.Selector())
	if err != nil {
		return fmt.Errorf("reading the cluster network: %w", err)
	}
	for _, n := range networks {
		if n.Labels[KeyWorkerHelper] == "" && n.Labels[KeyWorkerMailbox] == "" {
			if unwrittenServer(n.Labels) == "" || !adopted(n.Labels) {
				continue
			}
			if _, err := t.takenBack(ctx); err != nil {
				return err
			}
			if releaseAsked(n) {
				continue
			}
			// A subscribe planned before this would read the released server as taken back.
			err := convergence{plane: p}.claimed(n, controlplane.Step{Run: func(ctx context.Context) error {
				return setNetworkLabels(ctx, p, n.ID, func(l map[string]string) { l[KeyWorkerRelease] = "true" })
			}}).Run(ctx)
			if err != nil {
				return err
			}
			continue
		}
		h, err := k.Helper(ctx, p, t.robot)
		if err != nil {
			return err
		}
		left, err := leftPending(n.Labels)
		if err != nil {
			return err
		}
		takenBack, err := t.takenBack(ctx)
		if takenBack || err != nil {
			err = convergence{plane: p, req: ensureRequest{k: k, d: d}}.abandonTaken(ctx, h, n, t, left, err)
		} else {
			left.Prepared = false
			err = h.Abandon(ctx, t.target(), left)
		}
		if err != nil {
			return errors.Join(fmt.Errorf("deleting the helper of dedicated server %d: %w", t.server, err), recordLeft(ctx, p, n.ID, err))
		}
		// The release can wait on Robot over several calls, and each would otherwise reset the server again.
		if err := setNetworkLabels(ctx, p, n.ID, clearStep); err != nil {
			return err
		}
	}
	return nil
}

// cancelDedicatedVSwitch cancels the vSwitch of the server released before the Cloud delete, or refuses when the reading
// taken before the Cloud delete could not read the Robot resources.
func (k *Cluster) cancelDedicatedVSwitch(ctx context.Context, d contract.Desired, t robotTarget, own []robot.VSwitch, refused contract.Observation, ok bool) error {
	if !ok {
		return handler.Refuse("robot-left-in-place",
			"the cluster's Hetzner Cloud resources are deleted, but the dedicated server and its vSwitch were left in place: %s", refused.StatusDetail)
	}
	k.narrate(ctx, d, "cancelling the dedicated server's vSwitch")
	return settlingWait(t.cancelVSwitches(ctx, own), false)
}
