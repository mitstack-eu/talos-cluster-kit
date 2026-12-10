package controlplane

// The only gateway of a plane in one location is replaced make-before-break: its successor joins the network at a
// standby address and serves there while the gateway keeps the address the default route names, and the address moves
// to the successor as an alias only once a node report reads it serving at the standby, so nodes lose egress only for
// the few seconds Hetzner takes to move the address.

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/gateway"
)

// succession is a successor's build: the gateway it succeeds and the standby address it joins the network at.
type succession struct {
	of      Server
	standby string
}

// standbyFor is the standby address a successor to old joins at, the one old's own address is not.
func standbyFor(old Server, network Network) string {
	if old.PrivateIPs[network.ID] == GatewayStandbys[0] {
		return GatewayStandbys[1]
	}
	return GatewayStandbys[0]
}

// beginSuccession builds the successor of old once a node report reads the standby address it would join at, so the
// report will read it serving there, and waits while a successor to old stands; succeeds is false when old is replaced
// as before, by its deletion.
func (p Plane) beginSuccession(ctx context.Context, st State, s site, old Server) (step Step, ok, succeeds bool, err error) {
	if _, _, inFlight := st.SuccessionIn(old.Location); inFlight {
		return Step{}, false, true, nil
	}
	standby := standbyFor(old, s.network)
	read, err := p.readingAt(ctx, standby, time.Time{})
	if err != nil || !read.Read {
		return Step{}, false, false, err
	}
	k, why, err := p.newestImages(ctx, time.Time{})
	switch {
	case err != nil:
		return Step{}, false, true, err
	case why != "":
		return Step{}, false, true, refuse(ClassGatewayImagesUnread, "%s keeps its address, since its successor keeps each image the cluster still runs and %s",
			gatewayName(old), why)
	}
	what := fmt.Sprintf("build the successor of %s at %s from this release's list and the images the node report read at %s names, while %s keeps serving at %s",
		gatewayName(old), standby, stampOf(k.report.At), gatewayName(old), gatewayAddressOf(old))
	return Step{what, func(ctx context.Context) error {
		return p.createGatewayAs(ctx, st, s, old.Location, &k, &succession{of: old, standby: standby})
	}}, true, true, nil
}

// successionStep carries each location's succession on by its next step.
func (p Plane) successionStep(ctx context.Context, st State, s site) (Step, bool, error) {
	for _, loc := range p.NodeLocations() {
		old, successor, ok := st.SuccessionIn(loc)
		if !ok {
			continue
		}
		if step, ok, err := p.succeed(ctx, s.network, old, successor); err != nil || ok {
			return step, ok, err
		}
	}
	return Step{}, false, nil
}

// succeed attaches the successor at its standby address and starts it, moves the gateway address to it once a node
// report reads it serving there, and then deletes the gateway it succeeds. A successor no report reads serving by its
// deadline is deleted instead, and the next call builds another while the gateway keeps serving.
func (p Plane) succeed(ctx context.Context, network Network, old, successor Server) (Step, bool, error) {
	address := gatewayAddressOf(successor)
	standby := successor.PrivateIPs[network.ID]
	switch {
	case successor.Holds(network.ID, address):
		return p.onceIdle(ctx, old, p.retireStep(old, successor, address))
	case standby == "":
		at := standbyFor(old, network)
		return p.onceIdle(ctx, successor, Step{fmt.Sprintf("attach %s to the network at %s before its first boot", gatewayName(successor), at),
			func(ctx context.Context) error { return p.API.AttachServerToNetwork(ctx, successor.ID, network.ID, at) }})
	case successor.Status == ServerOff:
		started, err := p.API.ServerStarted(ctx, successor.ID)
		if err != nil {
			return Step{}, false, err
		}
		if !started {
			return p.onceIdle(ctx, successor, Step{"power on " + gatewayName(successor),
				func(ctx context.Context) error { return p.API.PowerOnServer(ctx, successor.ID) }})
		}
	}
	r, err := p.readingAt(ctx, standby, successor.Created)
	switch {
	case err != nil:
		return Step{}, false, err
	case successor.Status == ServerRunning && r.Read && r.Serving:
		return p.onceIdle(ctx, successor, p.moveAddressStep(network, old, successor, standby, r))
	case p.pastDeadline(successor):
		return p.onceIdle(ctx, successor, p.missedStep(old, successor, standby, r))
	}
	return Step{}, false, nil
}

// moveAddressStep takes the gateway address off the gateway that holds it and gives it to the successor as an alias,
// the few seconds between the two being the only time the default route names no running gateway.
func (p Plane) moveAddressStep(network Network, old, successor Server, standby string, r GatewayReading) Step {
	address := gatewayAddressOf(successor)
	what := fmt.Sprintf("move %s to %s, which a node report reads serving at %s", address, gatewayName(successor), standby)
	return Step{what, func(ctx context.Context) error {
		if old.ID != 0 && old.Holds(network.ID, address) {
			if err := p.release(ctx, network, old, address); err != nil {
				return err
			}
		}
		if err := p.API.SetAliasIPs(ctx, successor.ID, network.ID, []string{address}); err != nil {
			return fmt.Errorf("no gateway holds %s until the next call gives it to %s: %w", address, gatewayName(successor), err)
		}
		p.notify(ctx, "moved %s from gateway %d to gateway %d in %s, which a node report read serving at %s (%s); the nodes reached nothing outside the network only while Hetzner moved the address, a few seconds",
			address, old.ID, successor.ID, successor.Location, standby, r.Detail)
		return nil
	}}
}

// release takes address off gw: as its own address only by detaching it, as an alias by setting the rest.
func (p Plane) release(ctx context.Context, network Network, gw Server, address string) error {
	if gw.PrivateIPs[network.ID] == address {
		if err := p.API.DetachServerFromNetwork(ctx, gw.ID, network.ID); err != nil {
			return fmt.Errorf("detaching %s from network %d to free %s: %w", gatewayName(gw), network.ID, address, err)
		}
		return nil
	}
	rest := slices.DeleteFunc(slices.Clone(gw.AliasIPs[network.ID]), func(a string) bool { return a == address })
	if err := p.API.SetAliasIPs(ctx, gw.ID, network.ID, rest); err != nil {
		return fmt.Errorf("taking %s off the alias addresses of %s: %w", address, gatewayName(gw), err)
	}
	return nil
}

func (p Plane) retireStep(old, successor Server, address string) Step {
	return Step{fmt.Sprintf("delete %s, whose successor gateway %d holds %s", gatewayName(old), successor.ID, address), func(ctx context.Context) error {
		if err := p.API.DeleteServer(ctx, old.ID); err != nil {
			return fmt.Errorf("deleting the gateway %d in %s: %w", old.ID, old.Location, err)
		}
		p.notify(ctx, "deleted gateway %d in %s, succeeded by gateway %d, which holds %s and a node report read serving", old.ID, old.Location, successor.ID, address)
		return nil
	}}
}

// missedStep deletes a successor no node report read serving by its deadline, leaving the gateway it would succeed.
func (p Plane) missedStep(old, successor Server, standby string, r GatewayReading) Step {
	address := gatewayAddressOf(successor)
	return Step{fmt.Sprintf("delete %s, the successor %s", gatewayName(successor), missedDeadline(successor)), func(ctx context.Context) error {
		if err := p.API.DeleteServer(ctx, successor.ID); err != nil {
			return fmt.Errorf("deleting the gateway %d in %s: %w", successor.ID, successor.Location, err)
		}
		after := fmt.Sprintf("gateway %d keeps serving at %s, and the next call builds another successor", old.ID, address)
		if old.ID == 0 {
			after = fmt.Sprintf("%s has no gateway at %s until the next call builds one", successor.Location, address)
		}
		p.notify(ctx, "deleted gateway %d in %s, which no node report read serving at %s by its deadline at %s, %s after its creation (%s); %s",
			successor.ID, successor.Location, standby, stampOf(gatewayDeadline(successor)), gateway.Deadline, r.Detail, after)
		return nil
	}}
}

// successionProblem names where a location's succession stands, "" when none is under way.
func (st State) successionProblem(loc string, network Network) string {
	old, successor, ok := st.SuccessionIn(loc)
	if !ok {
		return ""
	}
	if old.ID == 0 {
		return fmt.Sprintf("gateway %d in %s was built to succeed a gateway that is gone, and does not hold %s yet", successor.ID, loc, GatewayAddresses[loc])
	}
	if successor.Holds(network.ID, GatewayAddresses[loc]) {
		return fmt.Sprintf("gateway %d in %s holds %s, and %s it succeeds is still to be deleted", successor.ID, loc, GatewayAddresses[loc], gatewayName(old))
	}
	return fmt.Sprintf("gateway %d in %s is built to succeed %s, and takes %s once a node report reads it serving at its standby address",
		successor.ID, loc, gatewayName(old), GatewayAddresses[loc])
}
