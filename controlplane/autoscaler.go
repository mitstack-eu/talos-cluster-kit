package controlplane

import (
	"errors"
	"strconv"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// AutoscalerPrefix is the start of every autoscaler group's name, and so of every server the autoscaler orders: Name's
// app part and subscription part, with the app part cut so the longest group leaves the server name Hetzner's room.
func (p Plane) AutoscalerPrefix() string {
	suffix := hostnamePart(p.Subscription)
	if len(suffix) > nameSuffixLength {
		suffix = strings.Trim(suffix[:nameSuffixLength], "-")
	}
	tail := "-" + suffix
	prefix := hostnamePart(p.AppName)
	if room := components.AutoscalerGroupPrefixRoom(*p.Autoscaler) - len(tail); len(prefix) > room {
		prefix = strings.Trim(prefix[:max(room, 0)], "-")
	}
	if prefix == "" {
		prefix = "talos"
	}
	return prefix + tail
}

// SealsCloudToken is whether the plane's cluster holds the Hetzner token, sealed to its Sealed Secrets controller: while
// its autoscaler or its route keeper runs, and while a worker outside Hetzner Cloud waits on the image server a Job
// orders with the token.
func (p Plane) SealsCloudToken() bool { return p.holdsProjectToken() || p.AwaitsWorker }

// holdsProjectToken is whether the cluster keeps the token of its Hetzner project for as long as it runs, so the plane
// reads which other servers that token reaches.
func (p Plane) holdsProjectToken() bool { return p.Autoscaler != nil || p.keepsRoute() }

// autoscaler renders the autoscaler into set for the network, the firewall and the worker snapshot st holds; a plane
// without one returns set, beside the Sealed Secrets controller while it seals the token.
func (p Plane) autoscaler(set components.Set, st State) (components.Set, []components.Manifest, error) {
	if p.Autoscaler == nil && p.SealsCloudToken() {
		return set.SealedSecretsOnControlPlane()
	}
	if p.Autoscaler == nil {
		return set, nil, nil
	}
	network, hasNetwork := st.Network()
	firewall, hasFirewall := st.Firewall()
	if !hasNetwork || !hasFirewall {
		return components.Set{}, nil, errors.New("the autoscaler joins each server it orders to the cluster's network and firewall, and the state holds no single one of each")
	}
	var image int64
	if snap, ok := st.WorkerSnapshot(); ok && snap.Status == SnapshotAvailable {
		image = snap.ID
	}
	return set.Autoscaler(&components.AutoscalerInputs{
		Pool:           *p.Autoscaler,
		NamePrefix:     p.AutoscalerPrefix(),
		SnapshotLabels: p.RoleSelector(RoleWorkerImage),
		Network:        strconv.FormatInt(network.ID, 10),
		Firewall:       strconv.FormatInt(firewall.ID, 10),
		ServerLabels:   p.Labels(RoleCloudWorker),
		OtherNodes:     len(p.NodeLocations()) + len(p.WorkerAddresses),
		Region:         NetworkZone,
		WorkerImage:    image,
	}, toolsImage())
}

// steadyMembers stands for the autoscaler's steady members spread evenly over the locations, as balancing spreads
// them while the first type has stock, so a release spreads the kit's pods over the pool the autoscaler keeps at least.
func (p Plane) steadyMembers() []Server {
	pool := p.Autoscaler
	members := make([]Server, pool.Min)
	for i := range members {
		members[i] = Server{Location: pool.Locations[i%len(pool.Locations)], Status: ServerRunning}
	}
	return members
}
