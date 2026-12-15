package workerimage

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"regexp"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
)

// Box is the dedicated server whose image server a Job makes, none of it secret: the node's name, its card and address
// on the vSwitch, the location it runs in and the port its image is served on.
type Box struct {
	Hostname string       `json:"hostname"`
	MAC      string       `json:"mac"`
	VLAN     uint16       `json:"vlan"`
	Address  netip.Prefix `json:"address"`
	Location string       `json:"location"`
	Port     int          `json:"port"`
}

// DedicatedBuild is the Job that makes a dedicated server's image server, the order placing it, under a key that
// changes with each hardware read, with the Talos system extensions the worker's image carries.
type DedicatedBuild struct {
	ToolsImage string
	Key        string
	Profile    nodeconfig.WorkerProfile
	Extensions []string
	Box        Box
	Order      controlplane.WorkerBuilderOrder
}

// DedicatedImage is what an image server's user data is rendered from: the release, the worker profile and the
// dedicated server, each encoded as the Job hands them, and the system extensions its image carries.
type DedicatedImage struct {
	Release    string
	Profile    string
	Box        string
	Extensions []string
}

const (
	// KeyPinHead and KeyPinTail hold the image server's TLS key hash in hex, in two halves, since a label value holds
	// 63 characters and no slash.
	KeyPinHead = "mitstack.dev/serve-pin-head"
	KeyPinTail = "mitstack.dev/serve-pin-tail"

	dedicatedJobPrefix = "mitstack-robot-image-"
	pinPrefix          = "sha256//"
)

var dedicatedNameRe = regexp.MustCompile(`^` + dedicatedJobPrefix + `[0-9a-f]{12}$`)

// DedicatedJobName names the image server Job of the read key names.
func DedicatedJobName(key string) string {
	return dedicatedJobPrefix + key[:min(shortFingerprint, len(key))]
}

// DedicatedPath is where the cluster repository holds the image server Job of the read key names.
func DedicatedPath(key string) string { return etcd.RemovalDir + DedicatedJobName(key) + ".yaml" }

// IsDedicatedPath is whether path holds an image server Job.
func IsDedicatedPath(path string) bool {
	name, inDir := strings.CutPrefix(path, etcd.RemovalDir)
	short, isYAML := strings.CutSuffix(name, ".yaml")
	return inDir && isYAML && dedicatedNameRe.MatchString(short)
}

// DedicatedJob renders the objects that make b's image server.
func DedicatedJob(b DedicatedBuild) ([]byte, error) {
	if b.Key == "" {
		return nil, errors.New("the image server Job names no key")
	}
	if err := controlplane.CheckCrun("the dedicated worker "+b.Box.Hostname, b.Profile, b.Extensions); err != nil {
		return nil, err
	}
	box, err := json.Marshal(b.Box)
	if err != nil {
		return nil, err
	}
	return job(jobSpec{toolsImage: b.ToolsImage, name: DedicatedJobName(b.Key), fingerprint: b.Key, profile: b.Profile, order: b.Order,
		box: string(box), extensions: b.Extensions})
}

// readDedicated decodes the worker profile and the dedicated server d holds, and refuses a server whose card it cannot
// read or a worker lacking an extension its profile needs.
func readDedicated(d DedicatedImage) (nodeconfig.WorkerProfile, Box, net.HardwareAddr, error) {
	var p nodeconfig.WorkerProfile
	if err := json.Unmarshal([]byte(d.Profile), &p); err != nil {
		return p, Box{}, nil, fmt.Errorf("reading the worker profile: %w", err)
	}
	var b Box
	if err := json.Unmarshal([]byte(d.Box), &b); err != nil {
		return p, b, nil, fmt.Errorf("reading the dedicated server: %w", err)
	}
	mac, err := net.ParseMAC(b.MAC)
	if err != nil {
		return p, b, nil, fmt.Errorf("reading the dedicated server's card: %w", err)
	}
	if err := controlplane.CheckCrun("the dedicated worker "+b.Hostname, p, d.Extensions); err != nil {
		return p, b, nil, err
	}
	return p, b, mac, nil
}

// RenderDedicated is the user data of the image server of d's dedicated server, which builds the worker's image with
// d's extensions from its configuration read from a control-plane node's running one, with the pin of the TLS key it
// serves under.
func RenderDedicated(controlPlane []byte, d DedicatedImage, now time.Time) (userData, pin string, err error) {
	p, b, mac, err := readDedicated(d)
	if err != nil {
		return "", "", err
	}
	cluster, err := nodeconfig.WorkerCluster(controlPlane, p, d.Release)
	if err != nil {
		return "", "", err
	}
	cluster.Profile = nodeconfig.Metal
	config, err := nodeconfig.RenderWorker(cluster, nodeconfig.Node{
		Hostname: b.Hostname, VSwitch: &nodeconfig.VSwitch{MAC: mac, VLAN: b.VLAN, Address: b.Address}, Labels: controlplane.TopologyLabels(b.Location),
	})
	if err != nil {
		return "", "", fmt.Errorf("rendering the dedicated worker's configuration: %w", err)
	}
	key, err := newServeKey(now)
	if err != nil {
		return "", "", err
	}
	port := b.Port
	if port == 0 {
		port = serve.DefaultPort
	}
	userData, err = imageServerUserData(imageServer{config: config, key: key, network: cluster.Network, worker: b.Address.Addr(), port: port,
		extensions: d.Extensions})
	return userData, key.Pin, err
}

// CreateImageServer orders the image server order encodes as JSON with userData, labelled with pin, and reports false
// when one stands already.
func CreateImageServer(ctx context.Context, api controlplane.API, order, userData, pin string) (bool, error) {
	var o controlplane.WorkerBuilderOrder
	if err := json.Unmarshal([]byte(order), &o); err != nil {
		return false, fmt.Errorf("reading the image server's order: %w", err)
	}
	labels, err := PinLabels(pin)
	if err != nil {
		return false, err
	}
	o.Spec.Labels = maps.Clone(o.Spec.Labels)
	if o.Spec.Labels == nil {
		o.Spec.Labels = map[string]string{}
	}
	maps.Copy(o.Spec.Labels, labels)
	return controlplane.CreateWorkerBuilder(ctx, api, o, userData)
}

// PinLabels are the labels that carry pin on the image server.
func PinLabels(pin string) (map[string]string, error) {
	sum, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(pin, pinPrefix))
	if !strings.HasPrefix(pin, pinPrefix) || err != nil || len(sum) != 32 {
		return nil, fmt.Errorf("%q is no sha256// hash of a TLS key", pin)
	}
	hexed := hex.EncodeToString(sum)
	return map[string]string{KeyPinHead: hexed[:32], KeyPinTail: hexed[32:]}, nil
}

// PinOf is the pin PinLabels wrote into labels, false when they hold none.
func PinOf(labels map[string]string) (string, bool) {
	sum, err := hex.DecodeString(labels[KeyPinHead] + labels[KeyPinTail])
	if err != nil || len(sum) != 32 {
		return "", false
	}
	return pinPrefix + base64.StdEncoding.EncodeToString(sum), true
}
