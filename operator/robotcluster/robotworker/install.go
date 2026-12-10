// Package robotworker reads an adopted Robot server's hardware and writes talos-cluster-kit's metal image onto it from
// its rescue system.
package robotworker

import (
	"bytes"
	"context"
	_ "embed"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/rescuessh"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
)

//go:embed scripts/rescue.sh
var rescueScript []byte

type Worker = robotcluster.Worker

// Installer reaches the rescue system at RescueAddress's answer, nil taking the server's own address, and redials it
// every DialInterval while it boots, zero taking rescuessh's.
type Installer struct {
	RescueAddress func(ip string) string
	DialInterval  time.Duration
}

// Read reads the worker's hardware and leaves it booting its disk, refusing a server that did not boot by UEFI, since
// Talos's unified kernel image boots only by UEFI.
func (i Installer) Read(ctx context.Context, in robotcluster.WorkerInstall) (robot.Reading, error) {
	read, err := i.installer(in).Read(ctx, target(in))
	if err != nil {
		return robot.Reading{}, err
	}
	if !read.Hardware.EFI {
		return robot.Reading{}, handler.Refuse("firmware-not-uefi", "the server's firmware did not boot the rescue system by UEFI, and Talos's unified kernel image is written only for a UEFI boot")
	}
	return read, nil
}

// Install writes the worker from the image server that stands, whose configuration names the card the read found, so
// it refuses a server whose card is another one now, before any write.
func (i Installer) Install(ctx context.Context, in robotcluster.WorkerInstall) error {
	return i.installer(in).Install(ctx, target(in), func(hw robot.Hardware, _ int, _ string) (robot.HandOff, error) {
		handOff := robot.HandOff{Standing: in.ImageServer, Port: in.Port, Pin: in.Pin}
		if !bytes.Equal(hw.MAC, in.MAC) {
			return handOff, handler.Refuse("worker-card-changed",
				"the server's card reads %s now and %s when the image was built for it, so its image would bring up no vSwitch link and nothing was written", hw.MAC, in.MAC)
		}
		return handOff, nil
	})
}

func (i Installer) installer(in robotcluster.WorkerInstall) robot.Installer {
	return robot.Installer{Robot: in.Robot, Cloud: in.Cloud, Dial: i.dial, From: in.From, RescueAddress: i.RescueAddress}
}

func target(in robotcluster.WorkerInstall) robot.Target {
	w := in.Worker
	return robot.Target{Server: w.Server, Name: w.Name, VSwitch: w.VSwitch, Address: w.Address, Firewall: robotcluster.WorkerFirewall(in.Network, w)}
}

func (i Installer) dial(ctx context.Context, addr string, key robot.RescueKey, s robot.RescueSession) (robot.RescueShell, error) {
	session, err := rescuessh.Config{Script: rescueScript, Interval: i.DialInterval}.Dial(ctx, addr, key.PrivateKey(), s.Server, s.HostKeys)
	if err != nil {
		return nil, err
	}
	return session, nil
}
