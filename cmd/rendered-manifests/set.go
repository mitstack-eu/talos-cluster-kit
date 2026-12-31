package main

import (
	"bytes"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path"
	"slices"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/armor"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

// Every value below stands in for one a cluster brings itself, so no cluster's own name or address is rendered.
const (
	repository   = "example/cluster"
	platformURL  = "https://platform.example.com"
	subscription = "sub_0123456789ab"
	resource     = "example.cluster"
	hostname     = "example-node"
	fingerprint  = "0123456789abcdef0123456789abcdef"
	location     = "fsn1"
	digest       = "@sha256:" + fingerprint + fingerprint
	// healthyReport is a node report whose members all serve, which the one-shot Jobs render from.
	healthyReport = `{"etcd":{"members":[{"id":"0123456789abcdef","hostname":"` + hostname + `","healthy":true}]},` +
		`"openbao":{"members":[{"name":"openbao-0","initialized":true,"sealed":false}]},` +
		`"argocd":{"applications":[{"name":"component-argocd","health":"Healthy","sync":"Synced"}]}}`
)

// rolloutPath names what a rollout adds to a release's components: the handover Jobs, OpenBao's rollout, each
// component's marker and its Application.
const rolloutPath = "rollout/rollout.yaml"

// documents holds each rendered document once, by the path in the kit of the file it is rendered from.
type documents map[string][][]byte

// add keeps each document of manifest under name, less those in written and those name holds already.
func (d documents) add(name string, manifest []byte, written [][]byte) {
	for _, doc := range rollout.SplitDocuments(manifest) {
		held := func(other []byte) bool { return bytes.Equal(bytes.TrimSpace(other), bytes.TrimSpace(doc)) }
		if !slices.ContainsFunc(written, held) && !slices.ContainsFunc(d[name], held) {
			d[name] = append(d[name], doc)
		}
	}
}

// renderedDocuments renders what a cluster the kit builds applies.
func renderedDocuments() (documents, error) {
	out := documents{}
	planes, state, err := examplePlanes()
	if err != nil {
		return nil, err
	}
	for _, plane := range planes {
		release, err := plane.Release(state)
		if err != nil {
			return nil, err
		}
		if err := out.addRelease(release); err != nil {
			return nil, err
		}
	}
	jobs, err := oneShotJobs()
	if err != nil {
		return nil, err
	}
	for name, job := range jobs {
		out.add(name, job, nil)
	}
	return out, nil
}

// addRelease adds each component under its own path, and under rolloutPath only what the files a cluster's repository
// receives hold beyond the components.
func (d documents) addRelease(release rollout.Release) error {
	written := map[string][][]byte{}
	for _, m := range release.Components {
		name := m.Path
		// A cluster's repository holds the control plane's own manifests beside the components, not under its package.
		if own := path.Join("controlplane", name); fileExists(own) {
			name = own
		}
		d.add(name, m.Bytes, nil)
		written[rollout.ComponentFile(m.Name)] = rollout.SplitDocuments(m.Bytes)
	}
	files, err := release.Files(repository)
	if err != nil {
		return err
	}
	for _, f := range files {
		d.add(rolloutPath, f.Bytes, written[f.Path])
	}
	return nil
}

func fileExists(name string) bool {
	_, err := os.Stat(name)
	return err == nil
}

// examplePlanes are a plane that hosts the platform, whose Harbor keeps its layers in a bucket and takes a repository's
// pushes, the same plane with a Harbor that keeps them on the cluster's disks, a plane that hosts none and so runs no
// Harbor, and the state they render from.
func examplePlanes() ([]controlplane.Plane, controlplane.State, error) {
	ca, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{netip.MustParseAddr("10.0.0.2")})
	if err != nil {
		return nil, controlplane.State{}, err
	}
	tenant := controlplane.Plane{
		Subscription: subscription, Resource: resource, PlatformURL: platformURL, RepoURL: "https://github.com/" + repository,
		ReportProofScript: "true\n", GatewayCA: &ca,
		Telemetry: components.TelemetryExport{Resource: "example.telemetry", MetricsEndpoint: "https://metrics.example.com/otlp/v1/metrics",
			LogsEndpoint: "https://logs.example.com/otlp/v1/logs", TracesEndpoint: "https://traces.example.com/otlp/v1/traces", TokenHeader: "X-TOKEN"},
		Runners: &components.RunnerInputs{Organization: "example", Group: "example", ScaleSet: "example-ci",
			RunnerImage: "registry.example.com/runner:1" + digest, DindImage: "registry.example.com/dind:1" + digest, LeaseResource: "example.runner-token",
			Room: components.RunnerRoom{CloudPoolMax: 2, CloudPoolTypes: []components.ServerRoom{{Name: "cx53", MilliCPU: 15550, Memory: 30 << 30, WholeCores: 15}}}},
		Autoscaler: &components.AutoscalerPool{Min: 2, Max: 4, ServerTypes: []string{"cx53"}, Locations: []string{location}, IdleMinutes: 15},
	}
	hosting, isolated := tenant, *tenant.Runners
	isolated.IsolateJobs = true
	hosting.Runners = &isolated
	hosting.Hosting = &controlplane.Hosting{Repository: repository, GuardOnlyLabel: "example.com/guard-only", GuardOnlyValue: "yes"}
	hosting.Harbor = &components.HarborInputs{Host: "registry.example.com", Bucket: "example-layers", Region: "nl-ams",
		Endpoint: "https://s3.example.com", LeaseResource: "example.registry-bucket",
		Pushers: []components.HarborPusher{{Repository: "123456789", Project: "example"}}}
	hosting.Snapshots = components.SnapshotTarget{Bucket: "example-backups", Region: "nl-ams", Endpoint: "https://s3.example.com",
		LeaseResource: "example.backup-bucket"}
	onDisk := hosting
	onDisk.Harbor = &components.HarborInputs{Host: hosting.Harbor.Host}
	return []controlplane.Plane{hosting, onDisk, tenant}, controlplane.State{
		Networks: []controlplane.Network{{ID: 1}}, Firewalls: []controlplane.Firewall{{ID: 1}},
		LoadBalancers: map[controlplane.Role][]controlplane.LoadBalancer{
			controlplane.RoleIngress: {{Location: controlplane.GatewayLocation, AssignedPublicIPv4: "203.0.113.10"}}},
	}, nil
}

// oneShotJobs are the Jobs a cluster runs once at an install, an upgrade or a node's removal, which no release carries,
// by the template of each.
func oneShotJobs() (map[string][]byte, error) {
	now := time.Now()
	read := report.Read{Body: []byte(healthyReport), At: now}
	allowed := func(redundant.Set, string, time.Time) error { return nil }
	order := controlplane.WorkerBuilderOrder{Spec: controlplane.ServerSpec{Name: "example-builder", ServerType: "cx23", Location: location}}
	profile := nodeconfig.WorkerProfile{RunsCIJobs: true, IsolatesJobs: true}
	recipient, err := exampleRecipient()
	if err != nil {
		return nil, err
	}
	jobs := map[string][]byte{}
	for name, render := range map[string]func() ([]byte, error){
		"openbaoinit/openbao-init.yaml": func() ([]byte, error) {
			return openbaoinit.Manifests(openbaoinit.Inputs{ToolsImage: tools.Image, Repository: repository, Recipient: recipient, KnownHosts: "example\n"})
		},
		"etcd/remove-member-job.yaml": func() ([]byte, error) {
			return etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: hostname, ToolsImage: tools.Image, Report: read, StepStart: now, Guard: allowed})
		},
		"noderollout/job.yaml": func() ([]byte, error) {
			return noderollout.Job(noderollout.Rollout{ToolsImage: tools.Image, Zone: location, Nodes: 1, Report: read, StepStart: now, Guard: allowed,
				APINodes: []netip.Addr{netip.MustParseAddr(controlplane.NodeAddresses[location])}})
		},
		"workerimage/job.yaml": func() ([]byte, error) {
			return workerimage.Job(workerimage.Build{ToolsImage: tools.Image, Fingerprint: fingerprint, Profile: profile, Order: order})
		},
		"pools/worker-job.yaml": func() ([]byte, error) { return pools.RemovalJobs(fingerprint, hostname) },
	} {
		if jobs[name], err = render(); err != nil {
			return nil, fmt.Errorf("%s: %w", path.Dir(name), err)
		}
	}
	return jobs, nil
}

// exampleRecipient is the public half of a throwaway OpenPGP key, since OpenBao's init Job takes only a key it can
// encrypt to.
func exampleRecipient() ([]byte, error) {
	entity, err := openpgp.NewEntity("Example", "", "owner@example.com", nil)
	if err != nil {
		return nil, err
	}
	var armored bytes.Buffer
	w, err := armor.Encode(&armored, openpgp.PublicKeyType, nil)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(entity.Serialize(w), w.Close()); err != nil {
		return nil, err
	}
	return armored.Bytes(), nil
}
