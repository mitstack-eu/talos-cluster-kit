package nodeconfig

// A Cloud pool's worker image is rebuilt inside its cluster, where the cluster's keys live, from the configuration a
// control-plane node runs, since no copy of the keys exists outside the cluster after the install.

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"strings"

	machineryconfig "github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/configloader"
	"github.com/siderolabs/talos/pkg/machinery/config/machine"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// workerConfigPrefix sets a worker configuration's name apart from a release's, which opens with sha256.
const workerConfigPrefix = "worker-config:"

// WorkerConfigName is what the node annotation of a worker booted from the image fingerprint labels names, so the worker
// reads on every release that renders the configuration its image holds.
func WorkerConfigName(fingerprint string) string { return workerConfigPrefix + fingerprint }

// WorkerProfile is what a worker's configuration and image depend on beyond the cluster's keys and identity.
type WorkerProfile struct {
	RunsCIJobs    bool `json:"runsCIJobs"`
	IsolatesJobs  bool `json:"isolatesJobs"`
	Autoscaled    bool `json:"autoscaled"`
	AppsOnWorkers bool `json:"appsOnWorkers"`
	// ForwardsLogs is left out of the JSON when false, so a pool forwarding nothing keeps the fingerprint of the image it
	// boots and is not rebuilt for it.
	ForwardsLogs bool `json:"forwardsLogs,omitempty"`
}

// WorkerProfile is the cluster's choices a worker's configuration and image depend on.
func (c Cluster) WorkerProfile() WorkerProfile {
	return WorkerProfile{RunsCIJobs: c.RunsCIJobs, IsolatesJobs: c.IsolatesJobs, Autoscaled: c.Autoscaled, AppsOnWorkers: c.AppsOnWorkers,
		ForwardsLogs: c.ForwardsLogs}
}

func (c *Cluster) takeProfile(p WorkerProfile) {
	c.RunsCIJobs, c.IsolatesJobs, c.Autoscaled, c.AppsOnWorkers, c.ForwardsLogs = p.RunsCIJobs, p.IsolatesJobs, p.Autoscaled, p.AppsOnWorkers, p.ForwardsLogs
}

// ErrIncompleteControlPlane refuses a control plane's configuration that lacks a key, an identity field or a document a
// worker is rendered from, which no default may stand in for.
var ErrIncompleteControlPlane = errors.New("the control plane's configuration is incomplete")

// RefusesWorker is whether err is WorkerCluster refusing the control plane's configuration, which a retry renders the same.
func RefusesWorker(err error) bool {
	return errors.Is(err, ErrIncompleteControlPlane) || errors.Is(err, ErrKubernetesMinorJump)
}

// WorkerCluster is the cluster a Cloud worker of profile is rendered for, read from the configuration a Cloud
// control-plane node runs, on the Kubernetes patch release the kit pins, with name as the node's annotation, and
// refuses a control plane whose kubelet runs another minor release.
func WorkerCluster(controlPlane []byte, profile WorkerProfile, name string) (Cluster, error) {
	if name == "" {
		return Cluster{}, errors.New("the worker's configuration names neither a release nor a worker configuration for its annotation")
	}
	cfg, err := configloader.NewFromBytes(controlPlane)
	if err != nil {
		return Cluster{}, fmt.Errorf("read the control plane's configuration: %w", err)
	}
	raw := cfg.RawV1Alpha1()
	if raw == nil || raw.MachineConfig == nil {
		return Cluster{}, errors.New("read the control plane's configuration: it holds no v1alpha1 document with its machine")
	}
	role, err := machine.ParseType(raw.MachineConfig.MachineType)
	if err != nil {
		return Cluster{}, fmt.Errorf("read the control plane's configuration: its machine type: %w", err)
	}
	if role != machine.TypeControlPlane && role != machine.TypeInit {
		return Cluster{}, fmt.Errorf("the configuration is a %s node's, and a worker is rendered from a control-plane node's", role)
	}
	if missing := missingKeys(cfg); missing != "" {
		return Cluster{}, fmt.Errorf("%w: it holds no %s", ErrIncompleteControlPlane, missing)
	}
	cluster, _, _, err := readRunning(cfg)
	var lacks incomplete
	if errors.As(err, &lacks) {
		return Cluster{}, fmt.Errorf("%w: %w", ErrIncompleteControlPlane, err)
	}
	if err != nil {
		return Cluster{}, fmt.Errorf("read the control plane's configuration: %w", err)
	}
	// A worker's kubelet may not run a newer minor release than the API server it joins.
	pinned := components.PinnedVersions.Kubernetes
	if running := cluster.Components.Versions.Kubernetes; kubernetesMinor(running) != kubernetesMinor(pinned) {
		return Cluster{}, fmt.Errorf("the control plane's kubelet runs Kubernetes v%s and the kit pins v%s: %w", running, pinned, ErrKubernetesMinorJump)
	}
	if cluster.Profile != HCloud {
		return Cluster{}, errors.New("the configuration is a dedicated node's, and a worker image is built only for a Cloud pool")
	}
	if missing := missingIdentity(cluster); missing != "" {
		return Cluster{}, fmt.Errorf("%w: it holds no %s", ErrIncompleteControlPlane, missing)
	}
	cluster.takeProfile(profile)
	cluster.Components.Versions.Kubernetes = pinned
	cluster.Release = name
	return cluster, nil
}

// missingKeys names the first key a worker joins with that cfg lacks.
func missingKeys(cfg machineryconfig.Provider) string {
	security := cfg.Machine().Security()
	apiServerCA := cfg.K8sAPIServerCAConfig()
	identity := cfg.DiscoveryIdentityConfig()
	switch {
	case security.Token() == "":
		return "machine token"
	case security.IssuingCA() == nil || len(security.IssuingCA().Crt) == 0:
		return "Talos API CA"
	case cfg.Cluster() == nil || cfg.Cluster().Token().ID() == "" || cfg.Cluster().Token().Secret() == "":
		return "bootstrap token"
	case apiServerCA == nil || apiServerCA.IssuingCA() == nil || len(apiServerCA.IssuingCA().Crt) == 0:
		return "Kubernetes API server CA"
	case identity == nil || identity.ClusterID() == "" || identity.ClusterSecret() == "":
		return "discovery identity"
	}
	return ""
}

// missingIdentity names the first field of the cluster's identity a worker joins with that c lacks.
func missingIdentity(c Cluster) string {
	switch {
	case c.Name == "":
		return "cluster name"
	case c.SubscriptionID == "":
		return "subscription label"
	case !c.Network.IsValid():
		return "private network"
	}
	return ""
}

// WorkerTemplate is the configuration this kit release renders for a Cloud worker of profile, with a placeholder
// identity, several API addresses and gateways, and every value of keys masked, so it differs between two releases only
// where their workers differ, one location or several.
func WorkerTemplate(profile WorkerProfile, keys *Secrets) ([]byte, error) {
	c := Cluster{
		Name:           "worker-template",
		SubscriptionID: "worker-template",
		Profile:        HCloud,
		Components:     components.Default(),
		Secrets:        keys,
		Network:        netip.MustParsePrefix("10.0.0.0/16"),
		APIAddresses:   []netip.Addr{netip.MustParseAddr("10.0.0.10"), netip.MustParseAddr("10.0.0.11"), netip.MustParseAddr("10.0.0.12")},
		Gateways:       []netip.Addr{netip.MustParseAddr("10.0.0.2"), netip.MustParseAddr("10.0.0.3"), netip.MustParseAddr("10.0.0.4")},
		// The keys' own Talos CA stands in for the gateways' CA, which the mask then takes out with every other key.
		GatewayCA: keys.bundle.Certs.OS.Crt,
		// The fingerprint is a digest of this template, so the template cannot hold it.
		Release: WorkerConfigName(""),
	}
	c.takeProfile(profile)
	rendered, err := RenderWorker(c, Node{})
	if err != nil {
		return nil, err
	}
	values, err := keys.values()
	if err != nil {
		return nil, err
	}
	return masked(rendered, values)
}

// values are every key and token of s, each as its bundle holds it and, when that is base64, decoded.
func (s *Secrets) values() ([]string, error) {
	data, err := s.Bytes()
	if err != nil {
		return nil, err
	}
	var bundle any
	if err := yaml.Unmarshal(data, &bundle); err != nil {
		return nil, fmt.Errorf("read the cluster secrets: %w", err)
	}
	var values []string
	var walk func(node any)
	walk = func(node any) {
		switch v := node.(type) {
		case map[string]any:
			for _, child := range v {
				walk(child)
			}
		case string:
			if v == "" {
				return
			}
			values = append(values, v)
			if decoded, err := base64.StdEncoding.DecodeString(v); err == nil && len(decoded) > 0 {
				values = append(values, string(decoded))
			}
		}
	}
	walk(bundle)
	return values, nil
}

const maskedValue = "masked"

// masked is config with every scalar that holds one of values, ignoring white space, replaced by maskedValue.
func masked(config []byte, values []string) ([]byte, error) {
	flat := make([]string, len(values))
	for i, v := range values {
		flat[i] = strings.Join(strings.Fields(v), "")
	}
	var mask func(n *yaml.Node)
	mask = func(n *yaml.Node) {
		if n.Kind == yaml.ScalarNode {
			value := strings.Join(strings.Fields(n.Value), "")
			for _, v := range flat {
				if v != "" && strings.Contains(value, v) {
					n.Value, n.Style = maskedValue, 0
					return
				}
			}
		}
		for _, child := range n.Content {
			mask(child)
		}
	}
	var out bytes.Buffer
	encoder := yaml.NewEncoder(&out)
	decoder := yaml.NewDecoder(bytes.NewReader(config))
	for {
		var doc yaml.Node
		if err := decoder.Decode(&doc); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("read the worker's configuration: %w", err)
		}
		mask(&doc)
		if err := encoder.Encode(&doc); err != nil {
			return nil, fmt.Errorf("write the worker's template: %w", err)
		}
	}
	if err := encoder.Close(); err != nil {
		return nil, fmt.Errorf("write the worker's template: %w", err)
	}
	return out.Bytes(), nil
}
