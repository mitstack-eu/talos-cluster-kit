// Package routekeeper moves a cluster's default route off a lost gateway from inside that cluster, whose own way out
// that route is: it reaches Hetzner's Cloud API through whichever gateway still passes its port on to it.
package routekeeper

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"slices"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

const (
	// failuresBeforeMove is how many passes in a row must fail before a change, so that one dropped connection moves no
	// route and an operator may stand between its own delete and add.
	failuresBeforeMove = 3
	// networkReadEvery is how old the network's last reading grows before the next, out of the project's hourly allowance.
	networkReadEvery = 2 * time.Minute
)

// Cloud is all of Hetzner's Cloud API a keeper calls.
type Cloud interface {
	ListNetworks(ctx context.Context, labelSelector string) ([]controlplane.Network, error)
	AddRoute(ctx context.Context, networkID int64, r controlplane.Route) error
	DeleteRoute(ctx context.Context, networkID int64, r controlplane.Route) error
}

// Keeper moves the default route of the one network Selector finds only once its gateway stops answering, and then only
// to one of Gateways.
type Keeper struct {
	Selector string
	Gateways []netip.Addr
	// Answers returns nil when the gateway passes a call on to Hetzner's Cloud API.
	Answers func(ctx context.Context, gateway netip.Addr) error
	// Through is that API as called through the gateway.
	Through func(ctx context.Context, gateway netip.Addr) (Cloud, error)
	// Hold takes the lock the cluster's keepers share and returns until when it holds, the zero time while another has it.
	Hold func(ctx context.Context) (time.Time, error)
	Now  func() time.Time
	Log  io.Writer

	networkID int64
	// route is the default route as last read or added, zero when the network had none.
	route    controlplane.Route
	readAt   time.Time
	failures int
}

var errNoRoute = errors.New("the network has no default route")

// Pass checks the default route once, moves it on each failing pass from the third in a row, and returns the gateway it
// goes via.
func (k *Keeper) Pass(ctx context.Context) (netip.Addr, error) {
	if err := k.refresh(ctx); err != nil {
		return netip.Addr{}, err
	}
	via, fault := k.judge(ctx)
	if fault == nil {
		k.failures = 0
		return via, nil
	}
	k.failures++
	if k.failures < failuresBeforeMove {
		return netip.Addr{}, fault
	}
	others := slices.DeleteFunc(slices.Clone(k.Gateways), func(gateway netip.Addr) bool { return gateway == via })
	target, err := k.firstAnswering(ctx, others)
	if err != nil {
		return netip.Addr{}, fmt.Errorf("%w, and %w", fault, err)
	}
	if err := k.moveTo(ctx, target, fault); err != nil {
		return netip.Addr{}, fmt.Errorf("%w, and moving it to %s: %w", fault, target, err)
	}
	return netip.ParseAddr(k.route.Gateway)
}

// judge names the gateway the default route goes via, and why the route fails when it does.
func (k *Keeper) judge(ctx context.Context) (netip.Addr, error) {
	if k.route == (controlplane.Route{}) {
		return netip.Addr{}, errNoRoute
	}
	via, err := netip.ParseAddr(k.route.Gateway)
	if err != nil {
		return netip.Addr{}, fmt.Errorf("the default route names no address: %w", err)
	}
	if err := k.Answers(ctx, via); err != nil {
		return via, fmt.Errorf("the default route's gateway %s passes no call on to %s: %w", via, components.CloudAPIHost, err)
	}
	return via, nil
}

func (k *Keeper) firstAnswering(ctx context.Context, gateways []netip.Addr) (netip.Addr, error) {
	var errs error
	for _, gateway := range gateways {
		err := k.Answers(ctx, gateway)
		if err == nil {
			return gateway, nil
		}
		if errs == nil {
			errs = fmt.Errorf("%s: %w", gateway, err)
			continue
		}
		errs = fmt.Errorf("%w; %s: %w", errs, gateway, err)
	}
	return netip.Addr{}, fmt.Errorf("no gateway of %v passes a call on: %w", gateways, errs)
}

func (k *Keeper) refresh(ctx context.Context) error {
	if !k.readAt.IsZero() && k.Now().Sub(k.readAt) < networkReadEvery {
		return nil
	}
	gateway, err := k.firstAnswering(ctx, k.Gateways)
	if err != nil {
		return err
	}
	cloud, err := k.Through(ctx, gateway)
	if err != nil {
		return err
	}
	return k.read(ctx, cloud)
}

func (k *Keeper) read(ctx context.Context, cloud Cloud) error {
	networks, err := cloud.ListNetworks(ctx, k.Selector)
	if err != nil {
		return err
	}
	if len(networks) != 1 {
		return fmt.Errorf("the labels %s select %d networks, and the cluster has one", k.Selector, len(networks))
	}
	k.networkID, k.readAt = networks[0].ID, k.Now()
	k.route, _ = controlplane.DefaultRouteOf(networks[0])
	return nil
}

// moveTo reads the network again once it holds the lock, so it changes only the route it judged and leaves one an
// operator or another keeper set meanwhile to the next pass.
func (k *Keeper) moveTo(ctx context.Context, target netip.Addr, fault error) error {
	until, err := k.Hold(ctx)
	if err != nil {
		return fmt.Errorf("taking the keepers' lock: %w", err)
	}
	if until.IsZero() {
		return errors.New("another keeper holds the lock")
	}
	// The pod's end may not fall between the delete and the add, which would leave the network without a way out.
	ctx, cancel := context.WithDeadline(context.WithoutCancel(ctx), until)
	defer cancel()
	cloud, err := k.Through(ctx, target)
	if err != nil {
		return err
	}
	judged := k.route
	if err := k.read(ctx, cloud); err != nil {
		return err
	}
	if k.route != judged {
		return k.adopt()
	}
	if err := k.replace(ctx, cloud, target); err != nil {
		return err
	}
	fmt.Fprintf(k.Log, "moved the default route to %s, since %v\n", target, fault)
	return nil
}

// adopt fails the pass, since no pass has asked the gateway of the route it leaves in place.
func (k *Keeper) adopt() error {
	k.failures = 0
	if k.route == (controlplane.Route{}) {
		return errNoRoute
	}
	return fmt.Errorf("the default route was set to %s meanwhile, which the next pass checks", k.route.Gateway)
}

// replace deletes the old route first, since Hetzner refuses a second one to the same destination; when it fails, the
// next pass reads what the network holds and adds the route at once if it holds none.
func (k *Keeper) replace(ctx context.Context, cloud Cloud, target netip.Addr) error {
	k.readAt = time.Time{}
	if k.route != (controlplane.Route{}) {
		if err := cloud.DeleteRoute(ctx, k.networkID, k.route); err != nil {
			return fmt.Errorf("deleting the default route via %s: %w", k.route.Gateway, err)
		}
	}
	added := controlplane.Route{Destination: controlplane.DefaultRoute, Gateway: target.String()}
	if err := cloud.AddRoute(ctx, k.networkID, added); err != nil {
		return fmt.Errorf("adding the default route via %s: %w", target, err)
	}
	k.route, k.readAt, k.failures = added, k.Now(), 0
	return nil
}
