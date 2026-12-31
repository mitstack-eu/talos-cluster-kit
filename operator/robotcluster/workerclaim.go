package robotcluster

// Robot and GitHub name no two calls apart, so a call that works on the dedicated server, or installs a cluster that hosts
// the platform, first claims it with a Hetzner Cloud firewall, whose name the project holds once.

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/claim"
	"github.com/mitstack-eu/block-kit/helpers/safe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

const (
	KeyClaimedAt = "mitstack.dev/claimed-at"
	// helperRule is the name block-kit's robot.Helper gives the Robot rule that lets its helper log in.
	helperRule = "rescue ssh"
	// claimDeleteTime ends the delete of a call's own claim well before the claim is old enough for another call to delete.
	claimDeleteTime = 10 * time.Second
)

// withinVerb is ctx with an end, which a clean-up of block-kit's keeps to as well, so a claim outlasts every call.
func withinVerb(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, end := context.WithTimeout(ctx, contract.VerbTimeout)
	return claim.With(ctx), end
}

// claimed is step run by one call at a time, and only while the network still carries the labels step was planned from.
func (c convergence) claimed(network controlplane.Network, step controlplane.Step) controlplane.Step {
	run := step.Run
	step.Run = func(ctx context.Context) error {
		ctx, end := withinVerb(ctx)
		defer end()
		id, err := claimServer(ctx, c.plane)
		if err != nil {
			return err
		}
		if err = c.stillPlanned(ctx, network); err == nil {
			err = run(ctx)
			if err != nil && (ctx.Err() != nil || errors.As(err, new(*url.Error))) {
				// The provider can still carry out a request that got no answer, so the claim stands until it is old.
				return err
			}
		}
		// The call's time can have ended with the step.
		ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), claimDeleteTime)
		defer stop()
		if kept := c.plane.API.DeleteFirewall(ctx, id); kept != nil {
			return errors.Join(err, fmt.Errorf("deleting firewall %d, this call's claim on the cluster's servers: %w", id, kept))
		}
		return err
	}
	return step
}

// claimedInstall is install claimed and run while no server of one stands, as can be before it labels the network.
func (c convergence) claimedInstall(network controlplane.Network, install controlplane.Step) controlplane.Step {
	run := install.Run
	install.Run = func(ctx context.Context) error {
		servers, err := c.plane.API.ListServers(ctx, c.plane.Selector())
		if err != nil {
			return fmt.Errorf("reading the cluster's servers again: %w", err)
		}
		if slices.ContainsFunc(servers, func(s controlplane.Server) bool {
			return slices.Contains(controlplane.InstallRoles, controlplane.Role(s.Labels[controlplane.KeyRole]))
		}) {
			return &handler.Waiting{Detail: "another call made the cluster's servers while this one claimed them, so this one changed nothing", Redrive: true}
		}
		return run(ctx)
	}
	return c.claimed(network, install)
}

func claimServer(ctx context.Context, p controlplane.Plane) (int64, error) {
	mark, labels := rand.Text(), p.Labels(controlplane.RoleWorkerClaim)
	labels[controlplane.KeyMadeBy], labels[KeyClaimedAt] = mark, strconv.FormatInt(p.Now().Unix(), 10)
	made, err := p.API.CreateFirewall(ctx, controlplane.FirewallSpec{Name: p.Name(controlplane.RoleWorkerClaim), Labels: labels})
	if err == nil {
		return made.ID, nil
	}
	standing, stands, listErr := standingClaim(ctx, p)
	switch {
	case listErr != nil || !stands:
		return 0, errors.Join(err, listErr)
	case standing.Labels[controlplane.KeyMadeBy] == mark:
		return standing.ID, nil
	}
	if err := clearOldClaim(ctx, p, standing); err != nil {
		return 0, err
	}
	return 0, &handler.Waiting{Detail: "the claim an earlier call left on the cluster's servers is deleted, so the next call takes it", Redrive: true}
}

// standingClaim finds the claim by its name, since a selector finds none whose labels were changed.
func standingClaim(ctx context.Context, p controlplane.Plane) (controlplane.Firewall, bool, error) {
	firewalls, err := p.API.ListFirewalls(ctx, "")
	if err != nil {
		return controlplane.Firewall{}, false, fmt.Errorf("looking for the claim on the cluster's servers: %w", err)
	}
	i := slices.IndexFunc(firewalls, func(fw controlplane.Firewall) bool { return fw.Name == p.Name(controlplane.RoleWorkerClaim) })
	if i < 0 {
		return controlplane.Firewall{}, false, nil
	}
	return firewalls[i], true, nil
}

func claimTime(p controlplane.Plane, fw controlplane.Firewall) (time.Time, bool) {
	for key, value := range p.Labels(controlplane.RoleWorkerClaim) {
		if fw.Labels[key] != value {
			return time.Time{}, false
		}
	}
	unix, err := strconv.ParseInt(fw.Labels[KeyClaimedAt], 10, 64)
	at := time.Unix(unix, 0)
	return at, err == nil && fw.Labels[controlplane.KeyMadeBy] != "" && at.Sub(p.Now()) <= controlplane.InstallWait
}

func clearOldClaim(ctx context.Context, p controlplane.Plane, fw controlplane.Firewall) error {
	at, readable := claimTime(p, fw)
	if !readable {
		return handler.Refuse("worker-claim-unreadable",
			"firewall %d, named %s in the Hetzner project, claims the cluster's servers for one call, but its labels do not say which call made it and when, so nothing was changed; delete that firewall in Hetzner Cloud and retry",
			fw.ID, fw.Name)
	}
	if p.Now().Sub(at) < controlplane.InstallWait {
		return &handler.Waiting{Detail: fmt.Sprintf("a call that claimed the cluster's servers at %s works on them or was cut off; its claim, firewall %d, ends at %s",
			at.UTC().Format(time.RFC3339), fw.ID, at.Add(controlplane.InstallWait).UTC().Format(time.RFC3339)), Redrive: true}
	}
	if err := p.API.DeleteFirewall(ctx, fw.ID); err != nil {
		return fmt.Errorf("deleting firewall %d, an earlier call's claim on the cluster's servers: %w", fw.ID, err)
	}
	return nil
}

func awaitClaim(ctx context.Context, p controlplane.Plane) error {
	standing, stands, err := standingClaim(ctx, p)
	if err != nil || !stands {
		return err
	}
	return clearOldClaim(ctx, p, standing)
}

// noStepBegunSince makes an unsubscribe wait when a call works on the dedicated server, or began a step on it after
// before was read or after released were released, since what that call did is not released yet.
func noStepBegunSince(ctx context.Context, p controlplane.Plane, before []controlplane.Network, released []robotTarget) error {
	if err := awaitClaim(ctx, p); err != nil {
		return err
	}
	networks, err := p.API.ListNetworks(ctx, p.Selector())
	if err != nil {
		return fmt.Errorf("reading the cluster network again: %w", err)
	}
	was, begun := map[int64]map[string]string{}, false
	for _, n := range before {
		was[n.ID] = n.Labels
	}
	for _, n := range networks {
		for _, key := range []string{KeyWorkerServer, KeyWorkerInstall, KeyWorkerInstallAt, KeyWorkerHelper, KeyWorkerMailbox} {
			now := n.Labels[key]
			begun = begun || now != "" && now != was[n.ID][key]
		}
	}
	// A step that ends early can leave the network's labels as they were, and a name one gives after them is seen only here.
	for _, t := range released {
		again, err := t.begunAgain(ctx)
		if err != nil {
			return err
		}
		begun = begun || again
	}
	if begun {
		return &handler.Waiting{Detail: "another call began a step on the dedicated server during this unsubscribe, so the next one releases the server again", Redrive: true}
	}
	return nil
}

func (c convergence) stillPlanned(ctx context.Context, network controlplane.Network) error {
	networks, err := c.plane.API.ListNetworks(ctx, c.plane.Selector())
	if err != nil {
		return fmt.Errorf("reading the cluster network again: %w", err)
	}
	if slices.ContainsFunc(networks, func(n controlplane.Network) bool { return n.ID == network.ID && maps.Equal(n.Labels, network.Labels) }) {
		return nil
	}
	return &handler.Waiting{Detail: "another call went on with the cluster's servers while this one claimed them, so this one changed nothing", Redrive: true}
}

// leftFirewallStep deletes the claim and the helper firewall that a request carried out late left beside a settled
// server, and neither while the claim's call can still run, since both are then in use.
func (c convergence) leftFirewallStep() (controlplane.Step, bool) {
	if slices.ContainsFunc(c.state.WorkerFirewalls, func(fw controlplane.Firewall) bool {
		at, readable := claimTime(c.plane, fw)
		return readable && c.plane.Now().Sub(at) < controlplane.InstallWait
	}) {
		return controlplane.Step{}, false
	}
	for _, fw := range c.state.WorkerFirewalls {
		if controlplane.Role(fw.Labels[controlplane.KeyRole]) == RoleHelper {
			return controlplane.Step{What: fmt.Sprintf("delete firewall %d, which a helper left", fw.ID), Run: func(ctx context.Context) error {
				_, err := c.req.k.helperCloud(c.plane).sweep(ctx)
				return err
			}}, true
		}
		if _, readable := claimTime(c.plane, fw); readable {
			return controlplane.Step{What: fmt.Sprintf("delete firewall %d, a claim left on the cluster's servers", fw.ID), Run: func(ctx context.Context) error {
				return c.plane.API.DeleteFirewall(ctx, fw.ID)
			}}, true
		}
		log.Print(safe.LogSafe(fmt.Sprintf("%s: subscription %s: firewall %d is named as the claim on the cluster's servers, but its labels do not say which call made it, so it stays",
			c.req.k.cfg.Block, c.req.subID, fw.ID), c.req.secrets...))
	}
	return controlplane.Step{}, false
}
