package controlplane

// A release that renders a Cloud worker differently rebuilds the worker image inside the cluster, from the keys a
// control-plane node runs with, since the install's copy of them is gone with its builder.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/image"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// BuilderConfigPath is where a builder's user data puts the machine configuration its image embeds.
const BuilderConfigPath = builderConfigPath

// fingerprintLength is how many hex digits of the digest a fingerprint keeps, within a Hetzner label value.
const fingerprintLength = 32

// WorkerBuild is everything the worker image is built from beside the cluster's keys and identity.
type WorkerBuild struct {
	Profile    nodeconfig.WorkerProfile
	Extensions []string
	Imager     string
}

// NewWorkerBuild is this release's build of a worker of profile: the pinned imager, with crun when jobs are isolated.
func NewWorkerBuild(profile nodeconfig.WorkerProfile) WorkerBuild {
	b := WorkerBuild{Profile: profile, Imager: image.PinnedImager}
	if profile.IsolatesJobs {
		b.Extensions = []string{tools.Pin("TALOS_CRUN_EXTENSION")}
	}
	return b
}

// Fingerprint names the worker configuration and image b builds, the same under any keys, rendered under keys.
func (b WorkerBuild) Fingerprint(keys *nodeconfig.Secrets) (string, error) {
	template, err := nodeconfig.WorkerTemplate(b.Profile, keys)
	if err != nil {
		return "", err
	}
	profile, err := json.Marshal(b.Profile)
	if err != nil {
		return "", err
	}
	sum := sha256.New()
	for _, part := range [][]byte{template, profile, []byte(strings.Join(b.Extensions, "\n")), []byte(b.Imager)} {
		fmt.Fprintf(sum, "%d:", len(part))
		sum.Write(part)
	}
	return hex.EncodeToString(sum.Sum(nil))[:fingerprintLength], nil
}

// UserData is the worker builder's user data, its configuration read from a Cloud control-plane node's own and
// annotated with name.
func (b WorkerBuild) UserData(controlPlane []byte, name string) (string, error) {
	cluster, err := nodeconfig.WorkerCluster(controlPlane, b.Profile, name)
	if err != nil {
		return "", err
	}
	return b.userData(cluster)
}

func (b WorkerBuild) userData(cluster nodeconfig.Cluster) (string, error) {
	if err := CheckCrun("the Cloud pool's worker", b.Profile, b.Extensions); err != nil {
		return "", err
	}
	config, err := nodeconfig.RenderWorker(cluster, nodeconfig.Node{})
	if err != nil {
		return "", err
	}
	return imagerUserData("worker builder", b.Imager, config, cluster.GatewayCA, nil, b.Extensions...)
}

// WorkerBuild is the build of the plane's Cloud workers.
func (p Plane) WorkerBuild() WorkerBuild {
	return NewWorkerBuild(nodeconfig.WorkerProfile{
		RunsCIJobs:    p.Runners != nil,
		IsolatesJobs:  p.Runners != nil && p.Runners.IsolateJobs,
		Autoscaled:    p.Autoscaler != nil,
		AppsOnWorkers: p.AppsOnWorkers,
		ForwardsLogs:  p.ForwardsLogs(),
	})
}

// throwawayKeys stand in for a cluster's keys in a fingerprint, which masks every key.
var throwawayKeys = sync.OnceValues(func() (*nodeconfig.Secrets, error) {
	return nodeconfig.NewSecrets(time.Unix(0, 0).UTC())
})

// WorkerFingerprint names the worker configuration and image this release builds for the plane's Cloud workers.
func (p Plane) WorkerFingerprint() (string, error) {
	keys, err := throwawayKeys()
	if err != nil {
		return "", err
	}
	return p.WorkerBuild().Fingerprint(keys)
}

// WorkerConfigName is what a Cloud worker booted from the image this release builds names its configuration by.
func (p Plane) WorkerConfigName() (string, error) {
	fingerprint, err := p.WorkerFingerprint()
	if err != nil {
		return "", err
	}
	return nodeconfig.WorkerConfigName(fingerprint), nil
}

// WithWorkersOnRelease is read with each Cloud worker fresh from the image this release builds naming release.
func (p Plane) WithWorkersOnRelease(read report.Read, release string) (report.Read, error) {
	workerConfig, err := p.WorkerConfigName()
	if err != nil {
		return report.Read{}, err
	}
	return read.WithWorkersOnRelease(release, workerConfig)
}

// WorkerBuilderOrder is the worker builder a cluster creates itself, with the user data it renders, unless a server
// Selector selects stands, on one of Types in one of Locations that Hetzner sells when the builder is created.
type WorkerBuilderOrder struct {
	Spec      ServerSpec
	Selector  string
	Types     []string
	Locations []string
}

// WorkerBuilderOrder is the order of the plane's worker builder of the configuration fingerprint names, in the firewall
// an install gives it, on the control plane's types in GatewayLocation, or under the autoscaler on the pool's shared
// types in its locations.
func (p Plane) WorkerBuilderOrder(_ context.Context, st State, fingerprint string) (WorkerBuilderOrder, error) {
	firewall, ok := st.Firewall()
	if !ok {
		return WorkerBuilderOrder{}, fmt.Errorf("the worker builder joins the cluster's firewall, and %d firewalls carry this subscription's labels", len(st.Firewalls))
	}
	labels := p.Labels(RoleWorkerBuilder)
	labels[KeyWorkerConfig] = fingerprint
	order := WorkerBuilderOrder{
		Spec:     ServerSpec{Name: p.Name(RoleWorkerBuilder), Image: builderImage, Labels: labels, FirewallIDs: []int64{firewall.ID}, Stopped: true},
		Selector: p.RoleSelector(RoleWorkerBuilder), Types: p.ServerTypes, Locations: []string{GatewayLocation},
	}
	if p.Autoscaler != nil {
		order.Types, order.Locations = SharedTypes(p.Autoscaler.ServerTypes), p.Autoscaler.Locations
	}
	return order, nil
}

// CreateWorkerBuilder creates order's builder with userData on the type and in the location builderSite picks now, and
// reports false when a server its selector selects stands.
func CreateWorkerBuilder(ctx context.Context, api API, order WorkerBuilderOrder, userData string) (bool, error) {
	standing, err := api.ListServers(ctx, order.Selector)
	if err != nil {
		return false, fmt.Errorf("listing the worker builders: %w", err)
	}
	if len(standing) > 0 {
		return false, nil
	}
	spec := order.Spec
	if spec.ServerType, spec.Location, err = builderSite(ctx, api, order.Types, order.Locations); err != nil {
		return false, err
	}
	spec.UserData = userData
	if _, err := api.CreateServers(ctx, spec); err != nil {
		return false, fmt.Errorf("creating the worker builder: %w", err)
	}
	return true, nil
}

// ErrWorkerWithoutCrun refuses the image of a worker whose runners isolate each job but that lacks the crun extension,
// since the runtime class each job pod names would find no runtime on it.
var ErrWorkerWithoutCrun = errors.New("its runners isolate each job, and its image lacks the crun extension the jobs' runtime class needs")

// CheckCrun refuses, naming worker, the build of a worker of profile whose extensions lack the pinned crun extension
// while its runners isolate each job.
func CheckCrun(worker string, profile nodeconfig.WorkerProfile, extensions []string) error {
	if profile.IsolatesJobs && !slices.Contains(extensions, tools.Pin("TALOS_CRUN_EXTENSION")) {
		return fmt.Errorf("%s: %w", worker, ErrWorkerWithoutCrun)
	}
	return nil
}

// RefusesWorkerBuild is whether err refuses a worker build alike on a retry, as a control plane the render refuses, a
// worker lacking crun or an order Hetzner refuses does.
func RefusesWorkerBuild(err error) bool {
	return nodeconfig.RefusesWorker(err) || errors.Is(err, ErrWorkerWithoutCrun) || RefusedByHetzner(err)
}

// builderSite is the first of types, smallest disk first since Hetzner boots a snapshot only on a disk that holds it,
// that Hetzner sells now in one of locations, with that location.
func builderSite(ctx context.Context, api API, types, locations []string) (string, string, error) {
	listed, err := api.ServerTypes(ctx)
	if err != nil {
		return "", "", fmt.Errorf("reading Hetzner's server types: %w", err)
	}
	orderable := &OrderableTypes{API: api}
	for _, t := range smallestDiskFirst(listed, types) {
		for _, loc := range locations {
			offered, err := orderable.Offered(ctx, loc)
			if err != nil {
				return "", "", err
			}
			if _, ok := TypeNamed(offered, t); ok {
				return t, loc, nil
			}
		}
	}
	return "", "", refuse("server-unavailable", "Hetzner can order none of the worker builder's server types %s in %s now",
		strings.Join(types, ", "), strings.Join(locations, ", "))
}
