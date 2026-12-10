// Package robotworker writes talos-cluster-kit's metal image onto an adopted Robot server from its rescue system.
package robotworker

import (
	"context"
	_ "embed"
	"fmt"
	"net/netip"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/rescuessh"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
)

//go:embed scripts/rescue.sh
var rescueScript []byte

const ImageServerImage = "docker-ce"

type Worker = robotcluster.Worker

type Installer struct {
	Robot   *robot.Client
	Cloud   robot.Cloud
	Cluster nodeconfig.Cluster
	// From is the public IPv4 address the rescue session leaves from, the one address the firewall admits SSH from.
	From          netip.Addr
	RescueAddress func(ip string) string
	DialInterval  time.Duration
	// Port is the image server's TLS port, serve.DefaultPort when zero.
	Port int
}

// Install runs block-kit's Robot install with the image server, which holds every key of the cluster, as its hand-off.
func (i Installer) Install(ctx context.Context, w Worker) error {
	install := robot.Installer{Robot: i.Robot, Cloud: i.Cloud, Dial: i.dial, From: i.From, RescueAddress: i.RescueAddress}
	target := robot.Target{Server: w.Server, Name: w.Name, VSwitch: w.VSwitch, Address: w.Address, Firewall: robotcluster.WorkerFirewall(i.Cluster.Network, w)}
	return install.Install(ctx, target, func(hw robot.Hardware, vlan int, location string) (robot.HandOff, error) {
		return i.imageServer(w, hw, vlan, location)
	})
}

func (i Installer) dial(ctx context.Context, addr string, key robot.RescueKey, s robot.RescueSession) (robot.RescueShell, error) {
	session, err := rescuessh.Config{Script: rescueScript, Interval: i.DialInterval}.Dial(ctx, addr, key.PrivateKey(), s.Server, s.HostKeys)
	if err != nil {
		return nil, err
	}
	return session, nil
}

// imageServer refuses a server that did not boot by UEFI, since Talos's unified kernel image boots only by UEFI.
func (i Installer) imageServer(w Worker, hw robot.Hardware, vlan int, location string) (robot.HandOff, error) {
	if !hw.EFI {
		return robot.HandOff{}, handler.Refuse("firmware-not-uefi", "the server's firmware did not boot the rescue system by UEFI, and Talos's unified kernel image is written only for a UEFI boot")
	}
	vswitch := &nodeconfig.VSwitch{MAC: hw.MAC, VLAN: uint16(vlan), Address: w.Address}
	cluster := i.Cluster
	cluster.Profile = nodeconfig.Metal
	config, err := nodeconfig.RenderWorker(cluster, nodeconfig.Node{Hostname: w.Hostname, VSwitch: vswitch, Labels: controlplane.TopologyLabels(location)})
	if err != nil {
		return robot.HandOff{}, fmt.Errorf("rendering the worker configuration of server %d: %w", w.Server, err)
	}
	key, err := newServeKey()
	if err != nil {
		return robot.HandOff{}, err
	}
	port := i.port()
	userData, err := imageServerUserData(config, key, i.Cluster.Network, w.Address.Addr(), port)
	if err != nil {
		return robot.HandOff{}, err
	}
	server := robot.ShortLivedServer{Name: w.Name + "-image", Location: location, Image: ImageServerImage, UserData: userData}
	return robot.HandOff{Server: server, Port: port, Pin: key.Pin}, nil
}

func (i Installer) port() int {
	if i.Port == 0 {
		return serve.DefaultPort
	}
	return i.Port
}
