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
// refuses, naming it.
func (k *Cluster) Delete(ctx context.Context, d contract.Desired) (map[string]string, error) {
	token, err := operator.HetznerToken(d)
	if err != nil {
		return nil, err
	}
	subID, err := subscriptionID(d)
	if err != nil {
		return nil, err
	}
	// The reading comes before the Cloud delete, since a dropped server is told by the network the delete removes.
	server, reading, readable := k.robotReader(ctx, d)
	p := k.NewPlane(k.cfg.CloudAPI(token), subID, d.Params["appName"])
	p.Autoscaler = k.autoscalerPool(d)
	var own []robot.VSwitch
	if reading.State != contract.Absent && readable {
		k.narrate(ctx, d, "deleting the dedicated server's helper, if one runs")
		if err := k.abandonHelper(ctx, p, server); err != nil {
			return nil, err
		}
		// The server is released while the network that records it stands, since a later call finds it there alone.
		k.narrate(ctx, d, "releasing the dedicated server")
		if own, err = server.ownVSwitches(ctx); err != nil {
			return nil, err
		}
		if err := server.releaseServer(ctx, own); err != nil {
			return nil, settlingWait(err, false)
		}
	}
	k.narrate(ctx, d, "deleting the cluster's Hetzner Cloud resources")
	gh, ghErr := clusterrepo.DialApp(d, k.cfg.Block, k.cfg.GitHubClient)
	if err := p.Delete(ctx); err != nil {
		return nil, err
	}
	// The helpers carry no subscription label, so the plane's delete leaves them.
	if _, err := k.helperCloud(p).sweep(ctx); err != nil {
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
	return nil, k.deleteMarkedRepository(ctx, gh, d)
}

// abandonHelper ends the step the cluster network records a helper running, returning the server's boot, closing its
// mailbox and clearing the record, before the network that records it is deleted. It leaves the firewall to the release
// that follows, which writes the released server's own.
func (k *Cluster) abandonHelper(ctx context.Context, p controlplane.Plane, t robotTarget) error {
	networks, err := p.API.ListNetworks(ctx, p.Selector())
	if err != nil {
		return fmt.Errorf("reading the cluster network: %w", err)
	}
	for _, n := range networks {
		if n.Labels[KeyWorkerHelper] == "" && n.Labels[KeyWorkerMailbox] == "" {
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
		left.Prepared = false
		if err := h.Abandon(ctx, t.target(), left); err != nil {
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
	return t.cancelVSwitches(ctx, own)
}

// deleteMarkedRepository reads the mark just before the delete, and keeps a repository without it untouched.
func (k *Cluster) deleteMarkedRepository(ctx context.Context, gh *clusterrepo.Access, d contract.Desired) error {
	repo, err := gh.Read(ctx)
	if err != nil {
		return err
	}
	switch {
	case !repo.Exists:
		return nil
	case !repo.Marked:
		k.narrate(ctx, d, fmt.Sprintf("keeping the repository %s, which does not carry this subscription's mark", gh.Repo.FullName()))
		return nil
	}
	k.narrate(ctx, d, "deleting the cluster repository")
	return gh.Delete(ctx)
}
