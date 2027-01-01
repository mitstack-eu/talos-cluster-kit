package controlplane

import (
	"context"
	_ "embed"
	"fmt"
	"strings"
	"text/template"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

//go:embed manifests/runner-token.yaml
var runnerTokenTemplate string

var runnerToken = template.Must(template.New("runner-token").Parse(runnerTokenTemplate))

// CauseRunnerCacheDown is the cause a plane with runners reads unhealthy with while Argo CD reads a package cache as
// other than healthy, word for word as the catalogue type lists it under failures.
const CauseRunnerCacheDown = "a runner package cache does not serve, so its jobs fetch past it from the internet, and each npm install fails while it is the npm cache; the detail names the cache, so read its pod's log"

// CauseRunnerRoomShort is the cause a plane with runners reads unhealthy with while a size its scale sets run has no
// server on sale that holds it, a type its Cloud pool lists holds no runner job, or its servers' room adds up to none,
// word for word as the catalogue type lists it under failures.
const CauseRunnerRoomShort = "a server type the Cloud pool lists has no room for one runner job, or the room of the Cloud pool and the reported dedicated servers adds up to none, so jobs wait for a runner that never starts; the detail names each type and its figures, so list a larger type or raise cloudPoolMax"

// runnerRoomShort names each shortfall of the runners' room with its figures, and nothing for a plane without runners.
func (p Plane) runnerRoomShort() (cause, detail string) {
	if p.Runners == nil {
		return "", ""
	}
	short := p.Runners.Room.Shortfalls()
	if len(short) == 0 {
		return "", ""
	}
	return CauseRunnerRoomShort, strings.Join(short, "; ")
}

// RunnerCapacity names each scale set's maximum with the servers that hold its jobs, and each dedicated server no node
// report has read, and nothing for a plane without runners.
func (p Plane) RunnerCapacity() string {
	if p.Runners == nil {
		return ""
	}
	return strings.Join(p.Runners.Room.Capacity(), "; ")
}

// RunnerRoomNotes names each stock gap of the runners' Cloud pool that fails no health, and nothing for a plane without
// runners.
func (p Plane) RunnerRoomNotes() string {
	if p.Runners == nil {
		return ""
	}
	return strings.Join(p.Runners.Room.Notes(), "; ")
}

// withRunners adds the runner services, the scale set and its package caches to the set of a plane that asks for
// runners, so the build and every release render the same runner manifests.
func (p Plane) withRunners(set components.Set) (components.Set, error) {
	if p.Runners == nil {
		return set, nil
	}
	return set.WithRunners(*p.Runners, toolsImage())
}

// runnerCacheDown names each package cache the newest node report reads Argo CD's health of as other than healthy,
// and nothing for a plane without runners or a report that cannot judge the caches.
func (p Plane) runnerCacheDown(ctx context.Context) (cause, detail string, err error) {
	if p.Runners == nil || p.ReadReport == nil {
		return "", "", nil
	}
	read, err := p.ReadReport(ctx, time.Time{})
	if err != nil || read == nil {
		return "", "", err
	}
	deployments, readable, err := read.AppliedResources(rollout.ApplicationPrefix+components.RunnerCachesName, "Deployment")
	if err != nil || !readable {
		return "", "", err
	}
	var down []string
	for _, cache := range components.RunnerCaches {
		applied, ok := deployments[cache]
		switch {
		case !ok:
			down = append(down, fmt.Sprintf("the caches' Application lists no Deployment %s", cache))
		case applied.Health == "":
			// Argo CD has not judged the Deployment yet.
		case applied.Health != "Healthy":
			reading := fmt.Sprintf("Argo CD reads %s %s", cache, applied.Health)
			if applied.Message != "" {
				reading += ": " + applied.Message
			}
			down = append(down, reading)
		}
	}
	if len(down) == 0 {
		return "", "", nil
	}
	return CauseRunnerCacheDown, fmt.Sprintf("the node report read at %s: %s", stampOf(read.At), strings.Join(down, "; ")), nil
}

// servedSet is the default set, or a hosting cluster's without its keys, which a plane that asks for runners serves
// with the runner services and one that leases its push token with the lease job's right over its finished Jobs.
func (p Plane) servedSet() components.Set {
	set := components.Default()
	if p.Hosting != nil {
		set = components.HostingServed()
	}
	set = p.withLeaseFinishedJobs(set)
	if p.Runners != nil {
		set = set.WithRunnerServices()
	}
	return set
}

// withLeaseFinishedJobs adds the lease job's right over its finished Jobs to set when the plane runs the lease job, as
// cluster-tokens.yaml renders it.
func (p Plane) withLeaseFinishedJobs(set components.Set) components.Set {
	if p.Telemetry.Resource == "" {
		return set
	}
	return set.WithLeaseFinishedJobs()
}

func (p Plane) runnerTokenManifests() ([]components.Manifest, error) {
	if p.Runners == nil {
		return nil, nil
	}
	out, err := execute(runnerToken, map[string]any{
		"Namespace":         nodeconfig.TalosAPINamespace,
		"RunnersNamespace":  components.RunnersNamespace,
		"TokenSecret":       components.RunnerTokenSecret,
		"SweepTokenSecret":  components.RunnerSweepTokenSecret,
		"Image":             toolsImage(),
		"Script":            clusterTokensScript,
		"PlatformURL":       p.PlatformURL,
		"SubscriptionID":    p.Subscription,
		"Resource":          p.Resource,
		"LeaseResource":     p.Runners.LeaseResource,
		"BurstLabel":        components.BurstLabel,
		"ControlPlaneLabel": components.ControlPlaneLabel,
	})
	if err != nil {
		return nil, err
	}
	return []components.Manifest{{Name: components.RunnerTokenName, Path: manifestDir + "runner-token.yaml", Bytes: out}}, nil
}
