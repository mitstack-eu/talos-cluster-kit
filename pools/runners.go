package pools

import (
	"context"
	"slices"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/image"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// RunnerRoom is the room the plane's runner scale sets take their maxima from. Each type the Cloud pool lists offers
// what a serving node of it among members reports, or else its published size, and each dedicated server offers what
// read reports of its node, which adds nothing until read names it. Each is less what the release's DaemonSets
// reserve on it; a nil read measures no type and reads no dedicated node.
func RunnerRoom(ctx context.Context, plane controlplane.Plane, p Pools, members []controlplane.Server, read *report.Read) (components.RunnerRoom, error) {
	room := components.RunnerRoom{CloudPoolMax: p.Cloud.Max}
	measured, offers, err := reportedRoom(members, read)
	if err != nil {
		return components.RunnerRoom{}, err
	}
	// The disk figure only narrows the choice of a type to order, which the room never makes.
	sizer := newSizing(plane, 0)
	for _, name := range p.Cloud.ServerTypes {
		t, loc, ok, err := sizer.offeredType(ctx, p.Cloud.Locations, name)
		if err != nil {
			return components.RunnerRoom{}, err
		}
		if !ok {
			continue
		}
		offered, ok := measured[name]
		if !ok {
			offered = t.Offers()
		}
		server, err := sizer.serverRoom(name, offered, BurstNodeLabels(loc))
		if err != nil {
			return components.RunnerRoom{}, err
		}
		room.CloudPoolTypes = append(room.CloudPoolTypes, server)
	}
	for _, d := range p.Dedicated {
		offered, ok := offers[d.Hostname()]
		if !ok {
			continue
		}
		server, err := sizer.serverRoom(d.Hostname(), offered, dedicatedNodeLabels())
		if err != nil {
			return components.RunnerRoom{}, err
		}
		room.DedicatedNodes = append(room.DedicatedNodes, server)
	}
	return room, nil
}

// reportedRoom is what each type of members offers by read, and what each node read names offers, both empty for a
// nil read.
func reportedRoom(members []controlplane.Server, read *report.Read) (Measured, map[string]report.Request, error) {
	if read == nil {
		return nil, nil, nil
	}
	measured, err := MeasuredBy(members, *read)
	if err != nil {
		return nil, nil, err
	}
	offers, err := read.Allocatable()
	return measured, offers, err
}

// offeredType is the type named name as the first of locations that sells it lists it, and false when none does.
func (s *sizing) offeredType(ctx context.Context, locations []string, name string) (controlplane.ServerType, string, bool, error) {
	for _, loc := range locations {
		offered, err := s.orderable.Offered(ctx, loc)
		if err != nil {
			return controlplane.ServerType{}, "", false, err
		}
		if i := slices.IndexFunc(offered, func(t controlplane.ServerType) bool { return t.Name == name }); i >= 0 {
			return offered[i], loc, true, nil
		}
	}
	return controlplane.ServerType{}, "", false, nil
}

// serverRoom is what a node offering offered keeps for job pods beside the DaemonSets that admit a node of labels.
func (s *sizing) serverRoom(name string, offered report.Request, labels map[string]string) (components.ServerRoom, error) {
	taken, err := s.daemonsOn(labels)
	if err != nil {
		return components.ServerRoom{}, err
	}
	left := offered.Minus(taken)
	return components.ServerRoom{Name: name, MilliCPU: left.MilliCPU, Memory: left.Memory, WholeCores: offered.MilliCPU / components.MilliPerCore}, nil
}

// dedicatedNodeLabels are the labels a DaemonSet's placement reads of a dedicated node, which is in no Cloud location.
func dedicatedNodeLabels() map[string]string {
	return map[string]string{"kubernetes.io/os": "linux", "kubernetes.io/arch": image.Arch}
}
