package report

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/mitstack-eu/talos-cluster-kit/redundant"
)

// Member is one member of a redundant set with what a node report read of it, as the redundancy guard judges it.
type Member = redundant.Member

// Read is a node report: its body, and when its node began the read, which is the body's madeAt, else when the platform
// received it.
type Read struct {
	Body []byte
	At   time.Time
}

// GatewayReadAt is when a report's reading of the gateway at address was taken: its probedAt, when the outside probe
// read it, else the body's madeAt, else received, when the platform received the report.
func GatewayReadAt(body []byte, address netip.Addr, received time.Time) time.Time {
	var b struct {
		MadeAt   *time.Time `json:"madeAt"`
		Gateways []struct {
			Address  string     `json:"address"`
			ProbedAt *time.Time `json:"probedAt"`
		} `json:"gateways"`
	}
	if json.Unmarshal(body, &b) != nil {
		return received
	}
	for _, g := range b.Gateways {
		if g.Address == address.String() && g.ProbedAt != nil {
			return g.ProbedAt.UTC()
		}
	}
	if b.MadeAt != nil {
		return b.MadeAt.UTC()
	}
	return received
}

// GatewayProbedAt is when the outside probe took a report's reading of the gateway at address, zero when the report
// holds none the probe took.
func GatewayProbedAt(body []byte, address netip.Addr) time.Time {
	var b struct {
		Gateways []struct {
			Address  string     `json:"address"`
			ProbedAt *time.Time `json:"probedAt"`
		} `json:"gateways"`
	}
	if json.Unmarshal(body, &b) != nil {
		return time.Time{}
	}
	for _, g := range b.Gateways {
		if g.Address == address.String() && g.ProbedAt != nil {
			return g.ProbedAt.UTC()
		}
	}
	return time.Time{}
}

// openBaoNamespace is where the OpenBao members' pods run, each named for its member.
const openBaoNamespace = "openbao"

// diskPressureTaint is the taint the kubelet sets on a node whose disk crossed an eviction threshold.
const diskPressureTaint = "node.kubernetes.io/disk-pressure"

type node struct {
	Name           string            `json:"name"`
	Ready          bool              `json:"ready"`
	MachineConfig  string            `json:"machineConfig"`
	TalosVersion   string            `json:"talosVersion"`
	KubeletVersion string            `json:"kubeletVersion"`
	Zone           string            `json:"zone"`
	Taints         []taint           `json:"taints"`
	Allocatable    map[string]string `json:"allocatable"`
	Unschedulable  bool              `json:"unschedulable"`
	// ControlPlane and VerifiesKubelets are whether the node runs the control plane and its API server verifies kubelets.
	ControlPlane     bool            `json:"controlPlane"`
	VerifiesKubelets bool            `json:"verifiesKubelets"`
	KubeletServing   *kubeletServing `json:"kubeletServing"`
	APIServer        *APIServer      `json:"apiServer"`
	Extensions       []string        `json:"extensions"`
}

// APIServer is what a node's kube-apiserver mirror pod runs with: the value of service-account-extend-token-expiration,
// nil when unset, which the API server reads as true, and whether kubelet-certificate-authority is set.
type APIServer struct {
	ServiceAccountExtendTokenExpiration *string `json:"serviceAccountExtendTokenExpiration"`
	KubeletCertificateAuthority         bool    `json:"kubeletCertificateAuthority"`
}

// kubeletServing is whether a node's kubelet served a certificate the cluster's authority signs for the node's address,
// and why not; a report from before the kit read it carries none.
type kubeletServing struct {
	Verified bool `json:"verified"`
	Error    struct {
		Message string `json:"message"`
	} `json:"error"`
}

type taint struct {
	Key string `json:"key"`
}

// serving is a node Ready and free of disk pressure, since a node under it evicts the pods it runs.
func (n node) serving() bool {
	return n.Ready && !slices.ContainsFunc(n.Taints, func(t taint) bool { return t.Key == diskPressureTaint })
}

type members struct {
	Nodes []node `json:"nodes"`
	Etcd  struct {
		Members []struct {
			ID       string `json:"id"`
			Hostname string `json:"hostname"`
			Healthy  bool   `json:"healthy"`
		} `json:"members"`
	} `json:"etcd"`
	Pods    []reportedPod `json:"pods"`
	OpenBao struct {
		Members []struct {
			Name        string `json:"name"`
			Initialized *bool  `json:"initialized"`
			Sealed      *bool  `json:"sealed"`
		} `json:"members"`
	} `json:"openbao"`
}

type reportedPod struct {
	Namespace     string  `json:"namespace"`
	Name          string  `json:"name"`
	Node          *string `json:"node"`
	Phase         string  `json:"phase"`
	OwnerKind     *string `json:"ownerKind"`
	Ready         *bool   `json:"ready"`
	Terminating   bool    `json:"terminating"`
	Unschedulable bool    `json:"unschedulable"`
	// SchedulingMessage is the scheduler's reason, empty when its condition carried none.
	SchedulingMessage string `json:"schedulingMessage"`
	Containers        []struct {
		Message string `json:"message"`
	} `json:"containers"`
	Placement *placement  `json:"placement"`
	Requests  podRequests `json:"requests"`
}

func (p reportedPod) qualifiedName() string { return p.Namespace + "/" + p.Name }

// clustersOwn is whether a pod keeps no node busy: a DaemonSet's or a static pod, whose controller is the Node itself,
// which every node runs, or any pod in kube-system, the cluster's own namespace, which a drain moves under its budgets.
func (p reportedPod) clustersOwn() bool {
	return p.Namespace == "kube-system" || p.OwnerKind != nil && (*p.OwnerKind == "DaemonSet" || *p.OwnerKind == "Node")
}

func (p reportedPod) finished() bool { return p.Phase == "Succeeded" || p.Phase == "Failed" }

var (
	replicaSuffix = regexp.MustCompile(`^[a-z0-9]+-[a-z0-9]{5}$`)
	podSuffix     = regexp.MustCompile(`^[a-z0-9]+$`)
)

// WorkloadPod is a pod of a workload: the zone of its node, or of the one node a DaemonSet's may run on, empty when none
// is known, whether it reads Ready, and whether it waits for a node, on which none of its containers ever started, with
// the scheduler's reason, empty when the report gives none.
type WorkloadPod struct {
	Zone                string
	Ready, WaitsForNode bool
	SchedulingMessage   string
}

// PodsOf reads each pod of the kind named that has neither finished nor leaves a node that is not Ready, which
// Kubernetes lists until that node answers or its object goes, and false when r gives any without its readiness.
func (r Read) PodsOf(kind, namespace, name string) ([]WorkloadPod, bool, error) {
	m, err := r.members()
	if err != nil {
		return nil, false, err
	}
	owner, suffixes := kind, podSuffix
	if kind == "Deployment" {
		owner, suffixes = "ReplicaSet", replicaSuffix
	}
	zones, ready := map[string]string{}, map[string]bool{}
	for _, n := range m.Nodes {
		zones[n.Name], ready[n.Name] = n.Zone, n.Ready
	}
	var out []WorkloadPod
	readable := true
	for _, p := range m.Pods {
		suffix, ok := strings.CutPrefix(p.Name, name+"-")
		if !ok || p.finished() || p.Namespace != namespace || p.OwnerKind == nil || *p.OwnerKind != owner || !suffixes.MatchString(suffix) {
			continue
		}
		if p.Terminating && p.Node != nil && !ready[*p.Node] {
			continue
		}
		readable = readable && p.Ready != nil
		pod := WorkloadPod{Zone: zones[p.Placement.nodeName()], Ready: p.Ready != nil && *p.Ready,
			WaitsForNode: p.Phase == "Pending" && p.Unschedulable && p.Node == nil && len(p.Containers) == 0, SchedulingMessage: p.SchedulingMessage}
		if p.Node != nil {
			pod.Zone = zones[*p.Node]
		}
		out = append(out, pod)
	}
	return out, readable, nil
}

// WorkloadPods names, by node, each pod as namespace/name that has not finished and is not the cluster's own.
func (r Read) WorkloadPods() (map[string][]string, error) {
	m, err := r.members()
	if err != nil {
		return nil, err
	}
	out := map[string][]string{}
	for _, p := range m.Pods {
		if p.Node != nil && !p.finished() && !p.clustersOwn() {
			out[*p.Node] = append(out[*p.Node], p.qualifiedName())
		}
	}
	return out, nil
}

// Unschedulable lists each pod the scheduler found no node for, with the placement it asks of a node and what the
// scheduler reserves for it.
func (r Read) Unschedulable() ([]WaitingPod, error) {
	m, err := r.members()
	if err != nil {
		return nil, err
	}
	var out []WaitingPod
	for _, p := range m.Pods {
		if p.Unschedulable && !p.finished() {
			out = append(out, WaitingPod{Name: p.qualifiedName(), placement: p.Placement, request: p.Requests.reserved()})
		}
	}
	return out, nil
}

// Allocatable is what each serving, uncordoned node offers pods by its name, of the nodes that report both CPU and
// memory, failing on a figure that is no quantity.
func (r Read) Allocatable() (map[string]Request, error) {
	m, err := r.members()
	if err != nil {
		return nil, err
	}
	out := map[string]Request{}
	for _, n := range m.Nodes {
		cpu, hasCPU := n.Allocatable["cpu"]
		memory, hasMemory := n.Allocatable["memory"]
		if !n.serving() || n.Unschedulable || !hasCPU || !hasMemory {
			continue
		}
		cpuOffered, err := resource.ParseQuantity(cpu)
		if err != nil {
			return nil, fmt.Errorf("the node report read at %s gives node %s %q CPU to offer: %w", r.At.UTC().Format(time.RFC3339), n.Name, cpu, err)
		}
		memoryOffered, err := resource.ParseQuantity(memory)
		if err != nil {
			return nil, fmt.Errorf("the node report read at %s gives node %s %q memory to offer: %w", r.At.UTC().Format(time.RFC3339), n.Name, memory, err)
		}
		out[n.Name] = Request{MilliCPU: cpuOffered.MilliValue(), Memory: memoryOffered.Value()}
	}
	return out, nil
}

func (r Read) members() (members, error) {
	var m members
	if err := json.Unmarshal(r.Body, &m); err != nil {
		return members{}, fmt.Errorf("the node report read at %s cannot be read: %w", r.At.UTC().Format(time.RFC3339), err)
	}
	return m, nil
}

func (r Read) reading(serving bool) *redundant.Reading {
	return &redundant.Reading{At: r.At, Serving: serving}
}

// EtcdMembers reads each etcd member by its node's hostname, serving when that node answered its status with no error.
func (r Read) EtcdMembers() ([]Member, error) {
	m, err := r.members()
	if err != nil {
		return nil, err
	}
	out := make([]Member, 0, len(m.Etcd.Members))
	for _, e := range m.Etcd.Members {
		out = append(out, Member{Name: e.Hostname, Reading: r.reading(e.Healthy)})
	}
	return out, nil
}

// EtcdMemberID is the id of the etcd member hostname holds, empty when the report lists no member of it, and fails on a
// member listed without one.
func (r Read) EtcdMemberID(hostname string) (string, error) {
	m, err := r.members()
	if err != nil {
		return "", err
	}
	for _, e := range m.Etcd.Members {
		if e.Hostname != hostname {
			continue
		}
		if e.ID == "" {
			return "", fmt.Errorf("the node report read at %s lists the etcd member of %s without its id", r.At.UTC().Format(time.RFC3339), hostname)
		}
		return e.ID, nil
	}
	return "", nil
}

// Nodes reads each named node, serving when the report reads it Ready and under no disk pressure; a node the report
// does not list has no reading.
func (r Read) Nodes(names []string) ([]Member, error) {
	m, err := r.members()
	if err != nil {
		return nil, err
	}
	ready := map[string]bool{}
	for _, n := range m.Nodes {
		ready[n.Name] = n.serving()
	}
	out := make([]Member, 0, len(names))
	for _, name := range names {
		member := Member{Name: name}
		if isReady, listed := ready[name]; listed {
			member.Reading = r.reading(isReady)
		}
		out = append(out, member)
	}
	return out, nil
}

// NodeVersion is what a node report read of one node: its zone, the Talos and kubelet versions it runs, the release its
// machine configuration names, whether it serves, the keys of its taints, whether it runs the control plane, whether
// its API server verifies kubelets, what its API server pod runs with, nil when the node runs none or the report read
// no pods, and the Talos extensions its labels name, nil when the report's kit read none; a field the report leaves out
// reads empty.
type NodeVersion struct {
	Name, Zone, TalosVersion, KubeletVersion, MachineConfig string
	Serving, ControlPlane, VerifiesKubelets                 bool
	Taints, Extensions                                      []string
	APIServer                                               *APIServer
}

// NodeVersions reads each node the report lists, in the report's order.
func (r Read) NodeVersions() ([]NodeVersion, error) {
	m, err := r.members()
	if err != nil {
		return nil, err
	}
	out := make([]NodeVersion, 0, len(m.Nodes))
	for _, n := range m.Nodes {
		var taints []string
		for _, t := range n.Taints {
			taints = append(taints, t.Key)
		}
		out = append(out, NodeVersion{Name: n.Name, Zone: n.Zone, TalosVersion: n.TalosVersion, KubeletVersion: n.KubeletVersion,
			MachineConfig: n.MachineConfig, Serving: n.serving(), Taints: taints, ControlPlane: n.ControlPlane, VerifiesKubelets: n.VerifiesKubelets,
			APIServer: n.APIServer, Extensions: n.Extensions})
	}
	return out, nil
}

// EveryKubeletVerified is whether the report lists a node and read each one's kubelet serving a certificate the
// cluster's authority signs, which an API server must hold before it verifies kubelets or it loses their logs and exec.
func (r Read) EveryKubeletVerified() (bool, error) {
	m, err := r.members()
	if err != nil {
		return false, err
	}
	every := len(m.Nodes) > 0
	for _, n := range m.Nodes {
		every = every && n.KubeletServing != nil && n.KubeletServing.Verified
	}
	return every, nil
}

// UnverifiedKubelet is a node whose kubelet the report read serving a certificate the cluster's authority does not
// verify, and why.
type UnverifiedKubelet struct {
	Name, Reason string
}

// UnverifiedKubelets names each node the report read serving a kubelet certificate the cluster's authority does not
// verify, in the report's order, leaving out a node whose kubelet the report did not read.
func (r Read) UnverifiedKubelets() ([]UnverifiedKubelet, error) {
	m, err := r.members()
	if err != nil {
		return nil, err
	}
	var out []UnverifiedKubelet
	for _, n := range m.Nodes {
		if n.KubeletServing != nil && !n.KubeletServing.Verified {
			out = append(out, UnverifiedKubelet{Name: n.Name, Reason: n.KubeletServing.Error.Message})
		}
	}
	return out, nil
}

// NodesBehind names each node the report lists whose annotation does not name release, a node with none included; it
// refuses an empty release and a report that lists no node, since either would read as none behind.
func (r Read) NodesBehind(release string) ([]string, error) {
	if release == "" {
		return nil, errors.New("NodesBehind names no release to judge the nodes by")
	}
	m, err := r.members()
	if err != nil {
		return nil, err
	}
	if len(m.Nodes) == 0 {
		return nil, fmt.Errorf("the node report read at %s lists no node, so which nodes are behind is unknown", r.At.UTC().Format(time.RFC3339))
	}
	var behind []string
	for _, n := range m.Nodes {
		if n.MachineConfig != release {
			behind = append(behind, n.Name)
		}
	}
	return behind, nil
}

// OpenBaoMembers reads each OpenBao member, serving when it is initialized and unsealed, with the node its pod runs on.
func (r Read) OpenBaoMembers() ([]Member, map[string]string, error) {
	m, err := r.members()
	if err != nil {
		return nil, nil, err
	}
	out := make([]Member, 0, len(m.OpenBao.Members))
	for _, b := range m.OpenBao.Members {
		unsealed := b.Initialized != nil && *b.Initialized && b.Sealed != nil && !*b.Sealed
		out = append(out, Member{Name: b.Name, Reading: r.reading(unsealed)})
	}
	nodes := map[string]string{}
	for _, p := range m.Pods {
		if p.Namespace == openBaoNamespace && p.Node != nil {
			nodes[p.Name] = *p.Node
		}
	}
	return out, nodes, nil
}

// Removal is a redundant set with the member of it that a node's removal takes away.
type Removal struct {
	redundant.Set
	Removed string
}

// OpenBaoRemovals are OpenBao's members, a majority of which must stay unsealed, once for each member whose pod runs
// on node.
func (r Read) OpenBaoRemovals(node string) ([]Removal, error) {
	openBao, nodes, err := r.OpenBaoMembers()
	if err != nil {
		return nil, err
	}
	var removals []Removal
	for _, m := range openBao {
		if nodes[m.Name] == node {
			removals = append(removals, Removal{Set: redundant.Set{Name: "OpenBao members", Members: openBao, Minimum: redundant.Majority}, Removed: m.Name})
		}
	}
	return removals, nil
}
