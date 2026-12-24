package components

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const (
	AutoscalerName      = "cluster-autoscaler"
	AutoscalerNamespace = "kube-system"
	// AutoscalerSecret holds the Hetzner token the autoscaler orders and deletes servers with, under AutoscalerTokenItem.
	AutoscalerSecret    = "cluster-autoscaler-hcloud"
	AutoscalerTokenItem = "token"
	// AutoscalerTokenComponent is the release component that carries the token, sealed to the cluster's own key.
	AutoscalerTokenComponent = "cluster-autoscaler-token"
	// AutoscalerStartupTaint keeps every pod that does not tolerate it off a node until it and the nodes beside it
	// carry their zones: off a worker the autoscaler ordered until the joined-node labeller has given it its zone and
	// kind, and off a control-plane node or a node carrying its own zone until the topology labeller has given every
	// node it names its zone. The autoscaler counts a node carrying it as one still starting.
	AutoscalerStartupTaint = "mitstack.dev/unlabelled"
	// TopologyFieldManager is the manager each labelled Node's managedFields names for its zone, region and kind labels.
	TopologyFieldManager = "mitstack-node-topology"
	// SealedForAnnotation marks a sealed token with SealedForOf, so a call tells whether it still matches the token and
	// the certificate without opening it.
	SealedForAnnotation = "mitstack.dev/sealed-for"
	// AutoscalerTokenWait is the Argo CD hook, and its account, that holds back the autoscaler's Deployment until the
	// Secret carries the mark of the token its pod template names, since the token's own Application syncs apart.
	AutoscalerTokenWait = AutoscalerName + "-token-wait"

	// AutoscalerImage is the kit's build of the release matching the cluster's Kubernetes minor, as the autoscaler
	// supports no other.
	AutoscalerImage = "ghcr.io/mitstack-eu/talos-cluster-kit-cluster-autoscaler:v1.37.0-0102b62f3801@sha256:1fb82c1aecfc00852ba2b16580660c81ce8ae343138cca0d74e5bcb390e29fe8"

	// AutoscalerDrainTimeout bounds the retirer's drain of a worker no job runs on, which a disruption budget may hold.
	AutoscalerDrainTimeout = "15m"

	// WorkerReadyWithin is how long a Cloud worker may go without being Ready before the cluster removes it: the
	// autoscaler deletes a server that never registered and counts a registered worker as starting until then, and the
	// retirer deletes the server and the Node object of a worker not Ready for longer, since no cloud controller runs.
	WorkerReadyWithin = 15 * time.Minute

	// AutoscalerScanInterval is how often the autoscaler looks for pods with no room, and so how long a job waits for
	// each server group Hetzner refuses before the autoscaler orders from the next.
	AutoscalerScanInterval = 3 * time.Second

	// StockReadEvery is how often the ranker reads which server types Hetzner sells where, one sixtieth of the 3,600
	// reads an hour Hetzner allows the project whose token the autoscaler and its other containers share.
	StockReadEvery = time.Minute

	// SteadyLabel carries the server type of each worker of a steady group: an anchor takes only a worker carrying it,
	// and the autoscaler balances the steady groups of one type over their locations by it.
	SteadyLabel = "mitstack.dev/steady"
	// SteadyAnchorName is the Deployment that holds one anchor, a pod doing nothing, on each of the pool's minimum of
	// steady workers, so a missing one leaves an anchor waiting and the autoscaler orders a steady worker for it.
	SteadyAnchorName = "steady-anchor"
	// SteadyAnchorNamespace holds the anchors, and the retirer may relabel a pod there alone.
	SteadyAnchorNamespace = "mitstack-steady"
	// SteadyAnchorLabel marks each anchor; the retirer gives the anchor on a worker it retires another value, so the
	// Deployment starts a replacement that only another steady worker takes.
	SteadyAnchorLabel = "mitstack.dev/steady-anchor"

	anchorHeld          = "held"
	anchorRole          = AutoscalerName + "-anchors"
	anchorSleepSeconds  = "2147483647"
	steadyGroupInfix    = "-steady-"
	burstGroupInfix     = "-burst-"
	priorityStep        = 10
	nonRootUser         = 65532
	podSecurityEnforced = "pod-security.kubernetes.io/enforce"

	autoscalerConfig     = AutoscalerName + "-config"
	autoscalerPriorities = AutoscalerName + "-priority-expander"
	autoscalerConfigDir  = "/etc/cluster-autoscaler"
	autoscalerConfigFile = "cluster-config.json"
	controlPlaneRole     = "node-role.kubernetes.io/control-plane"
	// autoscalerGroupRoom is the longest group name a server name holds, since the provider names each server after
	// its group, a hyphen and up to 16 hexadecimal digits, and Hetzner takes 63 characters.
	autoscalerGroupRoom = 63 - 17
	// ciliumConfig is the Cilium ConfigMap whose ciliumNotReadyTaintKey names the taint Cilium sets on a node.
	ciliumConfig           = "cilium-config"
	ciliumNotReadyTaintKey = "agent-not-ready-taint-key"
	// tokenWaitTimeout bounds each of the token wait's two watches, past the three minutes between two refreshes of
	// the token's Application; a failed wait is retried by the autoscaler's Application with the newest commit.
	tokenWaitTimeout = 5 * time.Minute
)

// tokenWaitScript's non-zero exit fails the Sync hook, which stops Argo CD before the Deployment's wave.
const tokenWaitScript = `set -uo pipefail
[ -n "$EXPECTED_MARK" ] || exit 0
echo "token-wait: waiting for the Secret $NAMESPACE/$SECRET to carry the mark $EXPECTED_MARK"
if kubectl wait --namespace "$NAMESPACE" --for=create "secret/$SECRET" --timeout="$TIMEOUT" >/dev/null &&
  kubectl wait --namespace "$NAMESPACE" --for="jsonpath=$MARK_PATH=$EXPECTED_MARK" "secret/$SECRET" --timeout="$TIMEOUT" >/dev/null; then
  echo "token-wait: the Secret $NAMESPACE/$SECRET carries the mark $EXPECTED_MARK"
  exit 0
fi
echo "token-wait: the Secret $NAMESPACE/$SECRET did not carry the mark $EXPECTED_MARK within $TIMEOUT, so the autoscaler keeps its running pod" >&2
exit 1
`

// AutoscalerPool is the Cloud pool the autoscaler keeps: Min steady members of any of ServerTypes in any of Locations,
// and up to Max members in all, each above Min a burst member of any type in any location, both in that order of
// preference, and a member no anchor holds goes after IdleMinutes without a pod but the cluster's own.
type AutoscalerPool struct {
	Min, Max    int
	ServerTypes []string
	Locations   []string
	IdleMinutes int
	// MaxProcessors is the most processors the pool's servers have together, 0 for no such ceiling, and OtherProcessors
	// those of the nodes beside the pool, which the autoscaler counts toward the same limit.
	MaxProcessors, OtherProcessors int
	// TypeProcessors is how many processors a server of each type Hetzner publishes has, read only under a ceiling.
	TypeProcessors map[string]int
}

// AutoscalerInputs switch the autoscaler on: its pool, the prefix every group name starts with, the label selector of
// the worker snapshot each server boots, the network and firewall each joins, the labels each carries, how many nodes
// the cluster runs beside the pool, the region each node's labels name, and the ID of the worker snapshot standing now,
// 0 while none stands.
type AutoscalerInputs struct {
	Pool           AutoscalerPool
	NamePrefix     string
	SnapshotLabels string
	Network        string
	Firewall       string
	ServerLabels   map[string]string
	OtherNodes     int
	Region         string
	WorkerImage    int64
}

// autoscalerGroup is one node group of Type in Location, steady or burst, which the autoscaler keeps between MinSize
// and MaxSize members.
type autoscalerGroup struct {
	Name, Type, Location string
	MinSize, MaxSize     int
	Burst                bool
}

// AutoscalerGroupPrefixRoom is the longest name prefix pool's group names leave room for.
func AutoscalerGroupPrefixRoom(pool AutoscalerPool) int {
	longestType, longestLoc := 0, 0
	for _, t := range pool.ServerTypes {
		longestType = max(longestType, len(t))
	}
	for _, loc := range pool.Locations {
		longestLoc = max(longestLoc, len(loc))
	}
	return autoscalerGroupRoom - max(len(steadyGroupInfix), len(burstGroupInfix)) - longestType - len("-") - longestLoc
}

// groups are a steady group of each type in each location, which the anchors grow and none holds at a size, so a type
// Hetzner cannot sell leaves its group empty while the next grows, then a burst group of each above Min, each kind in
// the pool's order of preference.
func (in AutoscalerInputs) groups() []autoscalerGroup {
	pool := in.Pool
	var groups []autoscalerGroup
	for _, t := range pool.ServerTypes {
		for _, loc := range pool.Locations {
			groups = append(groups, autoscalerGroup{Name: in.NamePrefix + steadyGroupInfix + t + "-" + loc, Type: t, Location: loc,
				MaxSize: pool.Max})
		}
	}
	for _, t := range pool.ServerTypes {
		most := pool.burstServers(t)
		if most <= 0 {
			continue
		}
		for _, loc := range pool.Locations {
			groups = append(groups, autoscalerGroup{Name: in.NamePrefix + burstGroupInfix + t + "-" + loc, Type: t, Location: loc,
				MaxSize: most, Burst: true})
		}
	}
	return groups
}

// burstServers is the most members one burst group of server type t grows to, which alone leaves room for Min steady
// members of the largest type under the pool's maximum and its processor ceiling.
func (p AutoscalerPool) burstServers(t string) int {
	most, processors := p.Max-p.Min, p.TypeProcessors[t]
	if p.MaxProcessors == 0 || processors == 0 {
		return most
	}
	largest := 0
	for _, name := range p.ServerTypes {
		largest = max(largest, p.TypeProcessors[name])
	}
	return min(most, (p.MaxProcessors-p.Min*largest)/processors)
}

// priorities rank every burst group above every steady one, so a job takes a burst member first, and each kind in the
// pool's order of preference, so the autoscaler takes the next group when it backs off one Hetzner cannot fill.
func priorities(groups []autoscalerGroup) map[int][]string {
	ranked := slices.Concat(
		slices.DeleteFunc(slices.Clone(groups), func(g autoscalerGroup) bool { return !g.Burst }),
		slices.DeleteFunc(slices.Clone(groups), func(g autoscalerGroup) bool { return g.Burst }))
	out := map[int][]string{}
	for i, g := range ranked {
		out[priorityStep*(len(ranked)-i)] = []string{"^" + g.Name + "$"}
	}
	return out
}

func (in AutoscalerInputs) validate(toolsImage string) error {
	pool := in.Pool
	var errs []error
	if pool.Max < 1 {
		errs = append(errs, fmt.Errorf("the autoscaler's pool holds at most %d members, and it keeps at least one", pool.Max))
	}
	if pool.Min < 0 || pool.Min > pool.Max {
		errs = append(errs, fmt.Errorf("the autoscaler's minimum %d is outside 0 to its maximum %d", pool.Min, pool.Max))
	}
	if pool.MaxProcessors < 0 {
		errs = append(errs, fmt.Errorf("the autoscaler's pool has at most %d processors, and a ceiling is 1 or more", pool.MaxProcessors))
	}
	if pool.MaxProcessors > 0 && pool.OtherProcessors < 1 {
		errs = append(errs, errors.New("the autoscaler's pool has a processor ceiling and names no processors of the nodes beside the pool, which would come off the pool's own"))
	}
	if len(pool.ServerTypes) == 0 {
		errs = append(errs, errors.New("the autoscaler's pool names no server type"))
	}
	if len(pool.Locations) == 0 {
		errs = append(errs, errors.New("the autoscaler's pool names no location"))
	}
	if pool.IdleMinutes < 1 {
		errs = append(errs, fmt.Errorf("the autoscaler's pool keeps an idle member %d minutes, and it keeps one at least a minute", pool.IdleMinutes))
	}
	if in.SnapshotLabels == "" {
		errs = append(errs, errors.New("the autoscaler names no snapshot selector, so its servers have no image to boot"))
	}
	if in.Network == "" || in.Firewall == "" {
		errs = append(errs, errors.New("the autoscaler names no network or no firewall for its servers"))
	}
	if err := check.LabelValue(in.Region); err != nil {
		errs = append(errs, fmt.Errorf("the autoscaler's region: %w", err))
	}
	if err := check.DigestRef(toolsImage); err != nil {
		errs = append(errs, fmt.Errorf("the autoscaler's labeller image: %w", err))
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	for _, g := range in.groups() {
		if err := check.DNS1123Label(g.Name); err != nil || len(g.Name) > autoscalerGroupRoom {
			return fmt.Errorf("the autoscaler's group name %s leaves no room for the server name Hetzner takes, which adds 17 characters to it within 63", g.Name)
		}
	}
	return nil
}

// Autoscaler renders beside s, on the control plane, the cluster autoscaler with the Hetzner provider, its labeller and
// retirer, and the Sealed Secrets controller that opens its token, with the steady anchors on the workers, or returns s
// unchanged and no manifest for a nil in.
func (s Set) Autoscaler(in *AutoscalerInputs, toolsImage string) (Set, []Manifest, error) {
	if in == nil {
		return s, nil, nil
	}
	if err := in.validate(toolsImage); err != nil {
		return Set{}, nil, err
	}
	ciliumTaint, err := s.ciliumAgentNotReadyTaint()
	if err != nil {
		return Set{}, nil, err
	}
	docs, err := in.documents(toolsImage, ciliumTaint)
	if err != nil {
		return Set{}, nil, err
	}
	autoscaler := Manifest{Name: AutoscalerName, Path: "components/cluster-autoscaler/cluster-autoscaler.yaml", Bytes: docs,
		LiveFields: []LiveField{{Kind: "ConfigMap", Namespace: AutoscalerNamespace, Name: autoscalerPriorities, JSONPointer: "/data/priorities"}}}
	s, controller, err := s.SealedSecretsOnControlPlane()
	if err != nil {
		return Set{}, nil, err
	}
	return s, append(controller, autoscaler), nil
}

// SealedSecretsOnControlPlane places on the control plane the Sealed Secrets controller that opens the Hetzner token,
// moving the one s serves, or else returning it beside s.
func (s Set) SealedSecretsOnControlPlane() (Set, []Manifest, error) {
	controller, err := sealedSecretsOnControlPlane()
	if err != nil {
		return Set{}, nil, err
	}
	moved := false
	place := func(manifests []Manifest) []Manifest {
		manifests = slices.Clone(manifests)
		for i, m := range manifests {
			if m.Name == controller.Name {
				manifests[i].Bytes, moved = controller.Bytes, true
			}
		}
		return manifests
	}
	s.Served, s.Inline = place(s.Served), place(s.Inline)
	if moved {
		return s, nil, nil
	}
	return s, []Manifest{controller}, nil
}

// AutoscalerImages are the images the autoscaler and the Sealed Secrets controller beside it start.
func AutoscalerImages() []string {
	images, err := Manifest{Name: "sealed-secrets", Bytes: sealedSecretsManifest}.Images()
	if err != nil || len(images) != 1 {
		panic(fmt.Sprintf("the Sealed Secrets manifest names no single image the kit reads: %v", err))
	}
	return []string{AutoscalerImage, images[0].Ref()}
}

// sealedSecretsBurstAffinity is how the controller's chart keeps it off a burst member, which the control plane's
// placement replaces.
const sealedSecretsBurstAffinity = `      affinity:
        nodeAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            nodeSelectorTerms:
              - matchExpressions:
                  - key: mitstack.dev/burst
                    operator: DoesNotExist
`

const controlPlanePlacement = `      nodeSelector:
        node-role.kubernetes.io/control-plane: ""
      tolerations:
        - key: node-role.kubernetes.io/control-plane
          operator: Exists
          effect: NoSchedule
`

func sealedSecretsOnControlPlane() (Manifest, error) {
	if bytes.Count(sealedSecretsManifest, []byte(sealedSecretsBurstAffinity)) != 1 {
		return Manifest{}, errors.New("the Sealed Secrets manifest no longer holds the one placement the autoscaler moves to the control plane")
	}
	return Manifest{Name: "sealed-secrets", Path: "components/sealed-secrets/sealed-secrets.yaml",
		Bytes: bytes.Replace(sealedSecretsManifest, []byte(sealedSecretsBurstAffinity), []byte(controlPlanePlacement), 1)}, nil
}

// clusterConfig is the Hetzner provider's configuration: the snapshot each server boots and each group's
// labels, with no user data, since the snapshot holds the worker's whole machine configuration.
type clusterConfig struct {
	ImagesForArch struct {
		Amd64 string `json:"amd64"`
	} `json:"imagesForArch"`
	NodeConfigs map[string]nodeConfig `json:"nodeConfigs"`
}

type nodeConfig struct {
	CloudInit    string            `json:"cloudInit"`
	Labels       map[string]string `json:"labels"`
	ServerLabels map[string]string `json:"serverLabels"`
	Taints       []any             `json:"taints"`
}

// AutoscalerWorkerImage is the image the autoscaler's manifest boots each worker from: an image's ID, or the labels
// that select one.
func AutoscalerWorkerImage(manifest []byte) (string, error) {
	data, err := configMapData(manifest, autoscalerConfig)
	if err != nil {
		return "", fmt.Errorf("the autoscaler's manifest: %w", err)
	}
	var config clusterConfig
	if err := json.Unmarshal([]byte(data[autoscalerConfigFile]), &config); err != nil {
		return "", fmt.Errorf("reading %s of the autoscaler's ConfigMap %s: %w", autoscalerConfigFile, autoscalerConfig, err)
	}
	return config.ImagesForArch.Amd64, nil
}

// ciliumAgentNotReadyTaint is the taint the Cilium that s serves keeps on a node while its agent there is not running.
func (s Set) ciliumAgentNotReadyTaint() (string, error) {
	i := slices.IndexFunc(s.Served, func(m Manifest) bool { return m.Name == ciliumManifestName })
	if i < 0 {
		return "", fmt.Errorf("the set serves no Cilium manifest %q, whose taint the autoscaler counts as a node still starting", ciliumManifestName)
	}
	data, err := configMapData(s.Served[i].Bytes, ciliumConfig)
	if err != nil {
		return "", fmt.Errorf("the Cilium manifest: %w", err)
	}
	taint := data[ciliumNotReadyTaintKey]
	if taint == "" {
		return "", fmt.Errorf("the Cilium ConfigMap %s names no %s", ciliumConfig, ciliumNotReadyTaintKey)
	}
	return taint, nil
}

// configMapData is the data of the ConfigMap named name in manifest.
func configMapData(manifest []byte, name string) (map[string]string, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(manifest))
	for {
		var doc struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Data map[string]string `yaml:"data"`
		}
		err := decoder.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("no ConfigMap %s", name)
		}
		if err != nil {
			return nil, fmt.Errorf("reading the documents for ConfigMap %s: %w", name, err)
		}
		if doc.Kind == "ConfigMap" && doc.Metadata.Name == name {
			return doc.Data, nil
		}
	}
}

func (in AutoscalerInputs) documents(toolsImage, ciliumTaint string) ([]byte, error) {
	groups := in.groups()
	config := clusterConfig{NodeConfigs: map[string]nodeConfig{}}
	// A standing image is named by its ID, so the autoscaler boots the image the retirer keeps even while a rebuild's
	// newer snapshot carries the same labels.
	config.ImagesForArch.Amd64 = in.SnapshotLabels
	if in.WorkerImage > 0 {
		config.ImagesForArch.Amd64 = strconv.FormatInt(in.WorkerImage, 10)
	}
	var nodes, pairs []string
	for _, g := range groups {
		node := nodeConfig{Labels: map[string]string{SteadyLabel: g.Type}, ServerLabels: maps.Clone(in.ServerLabels), Taints: []any{}}
		kind := "steady"
		if g.Burst {
			node.Labels = map[string]string{BurstLabel: BurstValue}
			node.ServerLabels[BurstLabel], kind = BurstValue, "burst"
		}
		config.NodeConfigs[g.Name] = node
		nodes = append(nodes, fmt.Sprintf("--nodes=%d:%d:%s:%s:%s", g.MinSize, g.MaxSize, g.Type, g.Location, g.Name))
		pairs = append(pairs, g.Name+"="+g.Location+"="+kind+"="+g.Type)
	}
	configJSON, err := json.Marshal(config)
	if err != nil {
		return nil, err
	}
	prioritiesYAML, err := yaml.Marshal(priorities(groups))
	if err != nil {
		return nil, err
	}
	args := append(nodes,
		"--cloud-provider=hetzner",
		"--expander=priority",
		"--balance-similar-node-groups=true",
		"--balancing-label="+SteadyLabel,
		"--max-nodes-total="+strconv.Itoa(in.Pool.Max+in.OtherNodes),
		"--scale-down-unneeded-time="+strconv.Itoa(in.Pool.IdleMinutes)+"m",
		"--startup-taint="+AutoscalerStartupTaint,
		// A Ready node still carrying Cilium's taint takes no pod yet, so the autoscaler counts it as starting rather
		// than ordering another server for the pod it is about to take.
		"--startup-taint="+ciliumTaint,
		"--scan-interval="+AutoscalerScanInterval.String(),
		"--max-node-provision-time="+WorkerReadyWithin.String(),
		"--max-node-startup-time="+WorkerReadyWithin.String(),
	)
	if in.Pool.MaxProcessors > 0 {
		args = append(args, "--cores-total=0:"+strconv.Itoa(in.Pool.MaxProcessors+in.Pool.OtherProcessors))
	}
	workerImage := ""
	if in.WorkerImage > 0 {
		workerImage = strconv.FormatInt(in.WorkerImage, 10)
	}
	selector := make([]string, 0, len(in.ServerLabels))
	for _, k := range slices.Sorted(maps.Keys(in.ServerLabels)) {
		selector = append(selector, k+"="+in.ServerLabels[k])
	}
	token := map[string]any{"name": "HCLOUD_TOKEN", "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": AutoscalerSecret, "key": AutoscalerTokenItem}}}
	env := []map[string]any{
		token,
		{"name": "HCLOUD_CLUSTER_CONFIG_FILE", "value": autoscalerConfigDir + "/" + autoscalerConfigFile},
		{"name": "HCLOUD_NETWORK", "value": in.Network},
		{"name": "HCLOUD_FIREWALL", "value": in.Firewall},
		{"name": "HCLOUD_PUBLIC_IPV4", "value": "false"},
		{"name": "HCLOUD_PUBLIC_IPV6", "value": "false"},
	}
	docs := []map[string]any{
		autoscalerAccount(AutoscalerName),
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": autoscalerMeta(AutoscalerName, ""), "rules": autoscalerClusterRules},
		autoscalerBinding("ClusterRoleBinding", AutoscalerName, ""),
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": autoscalerMeta(AutoscalerName, AutoscalerNamespace), "rules": []map[string]any{
			{"apiGroups": []string{""}, "resources": []string{"configmaps"}, "verbs": []string{"create", "list", "watch"}},
			{"apiGroups": []string{""}, "resources": []string{"configmaps"}, "resourceNames": []string{AutoscalerName + "-status", autoscalerPriorities},
				"verbs": []string{"delete", "get", "update", "watch"}},
			{"apiGroups": []string{""}, "resources": []string{"configmaps"}, "resourceNames": []string{autoscalerPriorities}, "verbs": []string{"patch"}},
			{"apiGroups": []string{""}, "resources": []string{"secrets"}, "resourceNames": []string{AutoscalerSecret}, "verbs": []string{"get"}},
		}},
		autoscalerBinding("RoleBinding", AutoscalerName, AutoscalerNamespace),
		{"apiVersion": "v1", "kind": "ConfigMap", "metadata": autoscalerMeta(autoscalerConfig, AutoscalerNamespace),
			"data": map[string]string{autoscalerConfigFile: string(configJSON)}},
		{"apiVersion": "v1", "kind": "ConfigMap", "metadata": autoscalerMeta(autoscalerPriorities, AutoscalerNamespace),
			"data": map[string]string{"priorities": string(prioritiesYAML)}},
		// The labeller, the retirer and the ranker share the autoscaler's pod and service account, since they read and
		// delete its servers and read Hetzner's stock with the same token, which no second account may hold.
		onControlPlane(AutoscalerName, []map[string]any{{
			"name": AutoscalerName, "image": AutoscalerImage, "command": []string{"/cluster-autoscaler"}, "args": args, "env": env,
			"volumeMounts": []map[string]any{{"name": "config", "mountPath": autoscalerConfigDir, "readOnly": true}},
			"resources":    autoscalerResources("100m", "300Mi", "600Mi"),
		}, {
			"name": "labeller", "image": toolsImage, "command": []string{"bash", tools.ScriptDir + "/label-joined.sh"},
			"env": []map[string]any{
				token,
				{"name": "STARTUP_TAINT", "value": AutoscalerStartupTaint},
				{"name": "TOPOLOGY_REGION", "value": in.Region},
				{"name": "TOPOLOGY_FIELD_MANAGER", "value": TopologyFieldManager},
				{"name": "NODE_GROUPS", "value": strings.Join(pairs, " ")},
			},
			"resources": autoscalerResources("10m", "32Mi", "64Mi"),
		}, {
			"name": "retirer", "image": toolsImage, "command": []string{"bash", tools.ScriptDir + "/retire-workers.sh"},
			"env": []map[string]any{
				token,
				{"name": "WORKER_IMAGE", "value": workerImage},
				{"name": "SERVER_SELECTOR", "value": strings.Join(selector, ",")},
				{"name": "NODE_GROUPS", "value": strings.Join(pairs, " ")},
				{"name": "DRAIN_TIMEOUT", "value": AutoscalerDrainTimeout},
				{"name": "STEADY_MIN", "value": strconv.Itoa(in.Pool.Min)},
				{"name": "READY_WITHIN_SECONDS", "value": strconv.Itoa(int(WorkerReadyWithin / time.Second))},
				{"name": "ANCHOR_NAMESPACE", "value": SteadyAnchorNamespace},
				{"name": "ANCHOR_LABEL", "value": SteadyAnchorLabel},
			},
			"resources": autoscalerResources("10m", "48Mi", "128Mi"),
		}, {
			"name": "ranker", "image": toolsImage, "command": []string{"bash", tools.ScriptDir + "/rank-groups.sh"},
			"env": []map[string]any{
				token,
				{"name": "NODE_GROUPS", "value": strings.Join(pairs, " ")},
				{"name": "PRIORITY_CONFIGMAP", "value": autoscalerPriorities},
				{"name": "PRIORITY_NAMESPACE", "value": AutoscalerNamespace},
				{"name": "PRIORITY_STEP", "value": strconv.Itoa(priorityStep)},
				{"name": "READ_EVERY_SECONDS", "value": strconv.Itoa(int(StockReadEvery / time.Second))},
			},
			"resources": autoscalerResources("10m", "48Mi", "128Mi"),
		}}, []map[string]any{{"name": "config", "configMap": map[string]any{"name": autoscalerConfig}}}),
	}
	docs = append(docs, tokenWait(toolsImage)...)
	docs = append(docs, steadyAnchors(in.Pool.Min, toolsImage)...)
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	for _, doc := range docs {
		if err := enc.Encode(doc); err != nil {
			return nil, fmt.Errorf("encoding the autoscaler's manifest: %w", err)
		}
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("encoding the autoscaler's manifest: %w", err)
	}
	return out.Bytes(), nil
}

// autoscalerClusterRules are the upstream Hetzner example's, which grant no Secret, with the patch the labeller sets a
// node's provider ID and labels with, and the delete the retirer removes the Node object of a deleted server with.
var autoscalerClusterRules = []map[string]any{
	{"apiGroups": []string{""}, "resources": []string{"events", "endpoints"}, "verbs": []string{"create", "patch"}},
	{"apiGroups": []string{""}, "resources": []string{"pods/eviction"}, "verbs": []string{"create"}},
	{"apiGroups": []string{""}, "resources": []string{"pods/status"}, "verbs": []string{"update"}},
	{"apiGroups": []string{""}, "resources": []string{"endpoints"}, "resourceNames": []string{AutoscalerName}, "verbs": []string{"get", "update"}},
	{"apiGroups": []string{""}, "resources": []string{"nodes"}, "verbs": []string{"watch", "list", "get", "update", "patch", "delete"}},
	{"apiGroups": []string{""}, "resources": []string{"namespaces", "pods", "services", "replicationcontrollers", "persistentvolumeclaims", "persistentvolumes"},
		"verbs": []string{"watch", "list", "get"}},
	{"apiGroups": []string{"apps"}, "resources": []string{"statefulsets", "replicasets", "daemonsets"}, "verbs": []string{"watch", "list", "get"}},
	{"apiGroups": []string{"policy"}, "resources": []string{"poddisruptionbudgets"}, "verbs": []string{"watch", "list"}},
	{"apiGroups": []string{"storage.k8s.io"}, "resources": []string{"storageclasses", "csinodes", "csidrivers", "csistoragecapacities", "volumeattachments"},
		"verbs": []string{"watch", "list", "get"}},
	{"apiGroups": []string{"batch"}, "resources": []string{"jobs", "cronjobs"}, "verbs": []string{"watch", "list", "get"}},
	{"apiGroups": []string{"coordination.k8s.io"}, "resources": []string{"leases"}, "verbs": []string{"create"}},
	{"apiGroups": []string{"coordination.k8s.io"}, "resources": []string{"leases"}, "resourceNames": []string{AutoscalerName}, "verbs": []string{"get", "update"}},
	{"apiGroups": []string{"resource.k8s.io"}, "resources": []string{"resourceclaims", "resourceslices", "deviceclasses"}, "verbs": []string{"watch", "list", "get"}},
}

func autoscalerMeta(name, namespace string) map[string]any {
	m := map[string]any{"name": name, "labels": map[string]string{"app.kubernetes.io/name": name, "app.kubernetes.io/part-of": AutoscalerName}}
	if namespace != "" {
		m["namespace"] = namespace
	}
	return m
}

func autoscalerAccount(name string) map[string]any {
	return map[string]any{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": autoscalerMeta(name, AutoscalerNamespace)}
}

func autoscalerBinding(kind, name, namespace string) map[string]any {
	role := "ClusterRole"
	if kind == "RoleBinding" {
		role = "Role"
	}
	return map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": kind, "metadata": autoscalerMeta(name, namespace),
		"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": role, "name": name},
		"subjects": []map[string]any{{"kind": "ServiceAccount", "name": name, "namespace": AutoscalerNamespace}}}
}

func autoscalerResources(cpu, memory, memoryLimit string) map[string]any {
	return map[string]any{"requests": map[string]string{"cpu": cpu, "memory": memory}, "limits": map[string]string{"memory": memoryLimit}}
}

// tempLimit caps the volume in memory at the pod's /tmp, which every container's memory limit holds beside its request, since
// the kubelet never evicts a critical pod for a full volume on disk.
const tempLimit = "32Mi"

// onControlPlane runs containers as one replica on a control-plane node, as name's service account, each with a read-only
// root and the pod's one writable /tmp, where bash writes a here-string longer than a pipe holds and kubectl keeps its cache.
func onControlPlane(name string, containers []map[string]any, volumes []map[string]any) map[string]any {
	pod := controlPlanePod(name, containers, volumes)
	pod["priorityClassName"] = "system-cluster-critical"
	selector := map[string]string{"app.kubernetes.io/name": name}
	return map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": autoscalerMeta(name, AutoscalerNamespace), "spec": map[string]any{
		"replicas": 1,
		"selector": map[string]any{"matchLabels": selector},
		"template": map[string]any{"metadata": map[string]any{"labels": selector}, "spec": pod},
	}}
}

// controlPlanePod is the pod spec the Deployment and the token wait's Job share.
func controlPlanePod(name string, containers []map[string]any, volumes []map[string]any) map[string]any {
	for _, container := range containers {
		container["securityContext"] = map[string]any{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "runAsNonRoot": true,
			"runAsUser": nonRootUser, "capabilities": map[string]any{"drop": []string{"ALL"}}}
		mounts, _ := container["volumeMounts"].([]map[string]any)
		container["volumeMounts"] = append(mounts, map[string]any{"name": "tmp", "mountPath": "/tmp"})
	}
	return map[string]any{
		"serviceAccountName": name,
		"nodeSelector":       map[string]string{controlPlaneRole: ""},
		"tolerations":        []map[string]any{{"key": controlPlaneRole, "operator": "Exists", "effect": "NoSchedule"}},
		"securityContext":    map[string]any{"seccompProfile": map[string]string{"type": "RuntimeDefault"}},
		"containers":         containers,
		"volumes":            append(volumes, map[string]any{"name": "tmp", "emptyDir": map[string]any{"medium": "Memory", "sizeLimit": tempLimit}}),
	}
}

// tokenWait's Job names no mark in its pod template until AutoscalerStartedFor gives it one.
func tokenWait(toolsImage string) []map[string]any {
	waved := func(doc map[string]any, wave string) map[string]any {
		doc["metadata"].(map[string]any)["annotations"] = map[string]string{"argocd.argoproj.io/sync-wave": wave}
		return doc
	}
	meta := autoscalerMeta(AutoscalerTokenWait, AutoscalerNamespace)
	meta["labels"].(map[string]string)["mitstack.dev/rendered-by"] = "talos-cluster-kit"
	meta["annotations"] = map[string]string{
		"argocd.argoproj.io/hook": "Sync", "argocd.argoproj.io/sync-wave": "-1",
		"argocd.argoproj.io/hook-delete-policy": "BeforeHookCreation,HookSucceeded",
	}
	selector := map[string]string{"app.kubernetes.io/name": AutoscalerTokenWait}
	wait := map[string]any{
		"name": "wait", "image": toolsImage, "command": []string{"bash", "-c", tokenWaitScript},
		"env": []map[string]any{
			{"name": "EXPECTED_MARK", "valueFrom": map[string]any{"fieldRef": map[string]any{
				"fieldPath": "metadata.annotations['" + SealedForAnnotation + "']"}}},
			{"name": "MARK_PATH", "value": "{.metadata.annotations." + strings.ReplaceAll(SealedForAnnotation, ".", `\.`) + "}"},
			{"name": "NAMESPACE", "value": AutoscalerNamespace},
			{"name": "SECRET", "value": AutoscalerSecret},
			{"name": "TIMEOUT", "value": tokenWaitTimeout.String()},
			{"name": "HOME", "value": "/tmp"},
		},
		"terminationMessagePolicy": "FallbackToLogsOnError",
		"resources":                autoscalerResources("10m", "32Mi", "64Mi"),
	}
	pod := controlPlanePod(AutoscalerTokenWait, []map[string]any{wait}, nil)
	pod["restartPolicy"] = "Never"
	return []map[string]any{
		waved(autoscalerAccount(AutoscalerTokenWait), "-2"),
		waved(map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": autoscalerMeta(AutoscalerTokenWait, AutoscalerNamespace),
			"rules": []map[string]any{{"apiGroups": []string{""}, "resources": []string{"secrets"}, "resourceNames": []string{AutoscalerSecret},
				"verbs": []string{"get", "watch"}}}}, "-2"),
		waved(autoscalerBinding("RoleBinding", AutoscalerTokenWait, AutoscalerNamespace), "-2"),
		{"apiVersion": "batch/v1", "kind": "Job", "metadata": meta, "spec": map[string]any{
			"backoffLimit":          0,
			"activeDeadlineSeconds": int(2*tokenWaitTimeout/time.Second) + 60,
			"template": map[string]any{
				"metadata": map[string]any{"labels": selector, "annotations": map[string]string{SealedForAnnotation: ""}},
				"spec":     pod,
			},
		}},
	}
}

// steadyAnchors are the anchors' namespace, the grant that lets the retirer release and delete an anchor, and the
// Deployment of one anchor for each of minimum steady members, at the default priority since the autoscaler orders
// nothing for a pod below its cut-off, and rolling without a surge so a new image orders no worker.
func steadyAnchors(minimum int, toolsImage string) []map[string]any {
	selector := map[string]string{SteadyAnchorLabel: anchorHeld}
	labels := map[string]string{SteadyAnchorLabel: anchorHeld, "mitstack.dev/app": SteadyAnchorName}
	steadyOnly := []map[string]any{{"matchExpressions": []map[string]any{
		{"key": SteadyLabel, "operator": "Exists"},
		{"key": BurstLabel, "operator": "DoesNotExist"},
	}}}
	apart := []map[string]any{{
		"labelSelector": map[string]any{"matchExpressions": []map[string]any{{"key": SteadyAnchorLabel, "operator": "Exists"}}},
		"topologyKey":   "kubernetes.io/hostname",
	}}
	anchor := map[string]any{
		"name": "anchor", "image": toolsImage, "command": []string{"sleep", anchorSleepSeconds},
		"resources": map[string]any{"requests": map[string]string{"cpu": "1m", "memory": "4Mi"}, "limits": map[string]string{"cpu": "10m", "memory": "16Mi"}},
		"securityContext": map[string]any{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "runAsNonRoot": true,
			"runAsUser": nonRootUser, "capabilities": map[string]any{"drop": []string{"ALL"}}},
	}
	pod := map[string]any{
		"automountServiceAccountToken":  false,
		"terminationGracePeriodSeconds": 1,
		"securityContext":               map[string]any{"seccompProfile": map[string]string{"type": "RuntimeDefault"}},
		"affinity": map[string]any{
			"nodeAffinity":    map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{"nodeSelectorTerms": steadyOnly}},
			"podAntiAffinity": map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": apart},
		},
		"containers": []map[string]any{anchor},
	}
	namespace := autoscalerMeta(SteadyAnchorNamespace, "")
	namespace["labels"].(map[string]string)[podSecurityEnforced] = "restricted"
	return []map[string]any{
		{"apiVersion": "v1", "kind": "Namespace", "metadata": namespace},
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": autoscalerMeta(anchorRole, SteadyAnchorNamespace), "rules": []map[string]any{
			{"apiGroups": []string{""}, "resources": []string{"pods"}, "verbs": []string{"patch", "delete"}},
		}},
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": autoscalerMeta(anchorRole, SteadyAnchorNamespace),
			"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": anchorRole},
			"subjects": []map[string]any{{"kind": "ServiceAccount", "name": AutoscalerName, "namespace": AutoscalerNamespace}}},
		{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": autoscalerMeta(SteadyAnchorName, SteadyAnchorNamespace), "spec": map[string]any{
			"replicas": minimum,
			"selector": map[string]any{"matchLabels": selector},
			"strategy": map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": 0, "maxUnavailable": 1}},
			"template": map[string]any{
				"metadata": map[string]any{"labels": labels, "annotations": map[string]string{"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"}},
				"spec":     pod,
			},
		}},
	}
}

// SealAutoscalerToken seals token to the Sealed Secrets certificate certPEM for the autoscaler's one Secret, marked
// with SealedForOf, and returns the SealedSecret manifest.
func SealAutoscalerToken(certPEM []byte, token string) ([]byte, error) {
	if token == "" {
		return nil, errors.New("the autoscaler's token is empty")
	}
	mark := SealedForOf(certPEM, token)
	if mark == "" {
		return nil, errors.New("the Sealed Secrets certificate is not PEM")
	}
	marked := map[string]string{SealedForAnnotation: mark}
	return sealAnnotated(certPEM, AutoscalerNamespace, AutoscalerSecret, AutoscalerTokenItem, []byte(token), marked, maps.Clone(marked))
}

// MarksItsSecret is whether the sealed token's manifest gives the Secret it opens to the mark it carries itself, which
// the token wait reads before the autoscaler's pod starts.
func MarksItsSecret(manifest []byte) bool {
	var s sealedSecret
	if err := yaml.Unmarshal(manifest, &s); err != nil || s.Spec.Template == nil {
		return false
	}
	mark := s.Metadata.Annotations[SealedForAnnotation]
	return mark != "" && s.Spec.Template.Metadata.Annotations[SealedForAnnotation] == mark
}

// SealedForOf is the mark of token sealed to certPEM, an HMAC keyed by the token, so the mark names neither, and empty
// for a certificate that is no PEM.
func SealedForOf(certPEM []byte, token string) string {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return ""
	}
	mac := hmac.New(sha256.New, []byte(token))
	mac.Write(block.Bytes)
	return hex.EncodeToString(mac.Sum(nil))
}

// HeldAutoscalerToken is the autoscaler's SealedSecret among the documents of stream, as a component file carries it
// beside other documents, and nil when stream holds none.
func HeldAutoscalerToken(stream []byte) []byte {
	var doc []byte
	for line := range bytes.Lines(stream) {
		if !bytes.Equal(bytes.TrimRight(line, " \t\r\n"), []byte("---")) {
			doc = append(doc, line...)
			continue
		}
		if isAutoscalerToken(doc) {
			return doc
		}
		doc = nil
	}
	if isAutoscalerToken(doc) {
		return doc
	}
	return nil
}

func isAutoscalerToken(doc []byte) bool {
	var s sealedSecret
	return yaml.Unmarshal(doc, &s) == nil && s.Kind == "SealedSecret" &&
		s.Metadata.Namespace == AutoscalerNamespace && s.Metadata.Name == AutoscalerSecret
}

// SealedFor is the mark a sealed token's manifest carries, empty when it carries none.
func SealedFor(manifest []byte) string {
	var s sealedSecret
	if err := yaml.Unmarshal(manifest, &s); err != nil {
		return ""
	}
	return s.Metadata.Annotations[SealedForAnnotation]
}

// AutoscalerStartedFor is the autoscaler's manifest with mark, the SealedFor of the token its Secret holds, on the pod
// templates of its Deployment and of its token wait, so a new token rolls the pod, whose containers read the token only
// as they start, and Argo CD rolls it only once the Secret carries the mark.
func AutoscalerStartedFor(manifest []byte, mark string) ([]byte, error) {
	dec := yaml.NewDecoder(bytes.NewReader(manifest))
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	unmarked := map[string]string{"Deployment": AutoscalerName, "Job": AutoscalerTokenWait}
	for {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decoding the autoscaler's manifest: %w", err)
		}
		if kind, ok := startedWithToken(&doc); ok {
			if err := annotateTemplate(doc.Content[0], kind, SealedForAnnotation, mark); err != nil {
				return nil, err
			}
			delete(unmarked, kind)
		}
		if err := enc.Encode(&doc); err != nil {
			return nil, fmt.Errorf("encoding the autoscaler's manifest: %w", err)
		}
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("encoding the autoscaler's manifest: %w", err)
	}
	if len(unmarked) > 0 {
		kind := slices.Sorted(maps.Keys(unmarked))[0]
		return nil, fmt.Errorf("the autoscaler's manifest holds no %s %s", kind, unmarked[kind])
	}
	return out.Bytes(), nil
}

// startedWithToken is the kind of doc when it is the autoscaler's Deployment or its token wait, whose pods start on the
// token's mark.
func startedWithToken(doc *yaml.Node) (string, bool) {
	if len(doc.Content) == 0 {
		return "", false
	}
	kind, name := mappingValue(doc.Content[0], "kind"), mappingValue(mappingValue(doc.Content[0], "metadata"), "name")
	switch {
	case kind == nil || name == nil:
		return "", false
	case kind.Value == "Deployment" && name.Value == AutoscalerName, kind.Value == "Job" && name.Value == AutoscalerTokenWait:
		return kind.Value, true
	}
	return "", false
}

func annotateTemplate(workload *yaml.Node, kind, key, value string) error {
	meta := mappingValue(mappingValue(mappingValue(workload, "spec"), "template"), "metadata")
	if meta == nil {
		return fmt.Errorf("the autoscaler's %s holds no pod template metadata", kind)
	}
	annotations := mappingValue(meta, "annotations")
	if annotations == nil {
		annotations = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		meta.Content = append(meta.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "annotations"}, annotations)
	}
	if v := mappingValue(annotations, key); v != nil {
		v.Value, v.Tag = value, "!!str"
		return nil
	}
	annotations.Content = append(annotations.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value})
	return nil
}
