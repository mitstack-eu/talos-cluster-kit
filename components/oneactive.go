package components

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"go.yaml.in/yaml/v4"
)

const (
	leaseName    = "run-with-lease"
	leaseCommand = "/usr/local/bin/" + leaseName
	// leaseDir holds the lease command in a pod whose image does not carry it.
	leaseDir = "/" + leaseName
	// leaseHealthPort is where the lease command answers a pod's probes, which no leased program listens on.
	leaseHealthPort = 8099
	// lostNodeSeconds is how long a pod that moves by itself stays on a node that stopped answering.
	lostNodeSeconds = 30

	argoCDManifest      = "argocd"
	argoCDNamespace     = "argocd"
	argoCDController    = "argocd-application-controller"
	argoCDNotifications = "argocd-notifications-controller"
)

// leasedProgram is a container whose program acts only while its pod holds lease, since it has no election of its own.
type leasedProgram struct {
	container, lease string
	// entrypoint is what the image starts, for a container that names no command.
	entrypoint []string
	// asks is where the program answers its own probes, and is empty for one that has none.
	asks string
	// forwards are the ports of which a waiting instance passes each call on to the active one.
	forwards []string
	// replaces is a pod that runs the program without the Lease and must be gone first.
	replaces string
	// carriesCommand is whether the container's image holds the lease command already.
	carriesCommand bool
}

// oneActiveManifest is a manifest whose Deployment runs an instance in each zone, of which one at a time runs its programs.
type oneActiveManifest struct {
	name, deployment string
	programs         []leasedProgram
	// onSomeClusters is whether the manifest renders its Deployment, the only one it holds, on some clusters alone.
	onSomeClusters bool
}

var oneActiveManifests = []oneActiveManifest{
	{name: "local-path-provisioner", deployment: "local-path-provisioner", programs: []leasedProgram{
		{container: "local-path-provisioner", lease: "local-path-provisioner", asks: "http://127.0.0.1:8080"}}},
	{name: "sealed-secrets", deployment: "sealed-secrets-controller", programs: []leasedProgram{
		{container: "controller", lease: "sealed-secrets-controller", asks: "http://127.0.0.1:8080", forwards: []string{"8080", "8081"}}}},
	{name: AutoscalerName, deployment: AutoscalerName, programs: []leasedProgram{
		{container: "labeller", lease: AutoscalerName + "-labeller", carriesCommand: true},
		{container: "retirer", lease: AutoscalerName + "-retirer", carriesCommand: true},
		{container: "ranker", lease: AutoscalerName + "-ranker", carriesCommand: true}}},
	{name: "mitstack-node-report", deployment: EgressPolicyWriter, onSomeClusters: true, programs: []leasedProgram{
		{container: "egress-policy", lease: EgressPolicyWriter, carriesCommand: true}}},
	{name: "mitstack-push-listener", deployment: "mitstack-push-listener", programs: []leasedProgram{
		{container: "push-listener", lease: "mitstack-push-listener", carriesCommand: true}}},
}

// argoCDProgram names the pod of the chart's StatefulSet, which an earlier release of the kit runs without the Lease.
var argoCDProgram = leasedProgram{container: "application-controller", lease: argoCDController, entrypoint: []string{"/usr/bin/tini", "--"},
	asks: "http://127.0.0.1:8082", replaces: argoCDController + "-0"}

// OneActiveAcrossZones is the set and the manifests beside it with each part of which one instance alone may act run so
// that another zone takes over by itself, under the lease command toolsImage carries.
func (s Set) OneActiveAcrossZones(podZones, controlPlaneZones []string, beside []Manifest, toolsImage string) (Set, []Manifest, error) {
	s.Served, s.Inline, beside = slices.Clone(s.Served), slices.Clone(s.Inline), slices.Clone(beside)
	movedArgoCD := false
	for _, manifests := range [][]Manifest{s.Served, s.Inline, beside} {
		for i, m := range manifests {
			if m.Name == argoCDManifest {
				moving, err := argoCDMovingOnce(m.Bytes, toolsImage)
				if err != nil {
					return Set{}, nil, fmt.Errorf("the %s manifest: %w", m.Name, err)
				}
				manifests[i].Bytes, movedArgoCD = moving, true
			}
			for _, part := range oneActiveManifests {
				if m.Name != part.name {
					continue
				}
				spread, err := part.spread(m, podZones, controlPlaneZones, toolsImage)
				if err != nil {
					return Set{}, nil, fmt.Errorf("the %s manifest: %w", m.Name, err)
				}
				manifests[i] = spread
			}
		}
	}
	if !movedArgoCD {
		return Set{}, nil, fmt.Errorf("the set serves no %s manifest whose controller can move to another zone", argoCDManifest)
	}
	return s, beside, nil
}

// spread is manifest with an instance of p in each zone of the nodes its pod runs on, and as it is over fewer than two and
// where the cluster runs no p.
func (p oneActiveManifest) spread(manifest Manifest, podZones, controlPlaneZones []string, toolsImage string) (Manifest, error) {
	docs := splitDocuments(string(manifest.Bytes))
	places := placesOf(docs, declaresDeployment)
	if p.onSomeClusters && len(places) == 0 {
		return manifest, nil
	}
	i, root, err := documentIn(docs, places, "Deployment", p.deployment)
	if err != nil {
		return Manifest{}, err
	}
	pod := podTemplateSpec(root)
	if pod == nil {
		return Manifest{}, fmt.Errorf("the Deployment %s holds no pod template", p.deployment)
	}
	nodes := appNodes
	if mappingValue(mappingValue(pod, "nodeSelector"), ControlPlaneLabel) != nil {
		nodes = controlPlaneNodes
	}
	zones := nodes.zones(podZones, controlPlaneZones)
	if len(zones) < fewestSpreadZones {
		return manifest, nil
	}
	namespace := mappingValue(mappingValue(root, "metadata"), "namespace")
	account := mappingValue(pod, "serviceAccountName")
	if namespace == nil || account == nil {
		return Manifest{}, fmt.Errorf("the Deployment %s names no namespace or no service account to hold a Lease with", p.deployment)
	}
	if err := runUnderLeases(pod, namespace.Value, toolsImage, p.programs...); err != nil {
		return Manifest{}, fmt.Errorf("the Deployment %s: %w", p.deployment, err)
	}
	leased, err := marshal(root)
	if err != nil {
		return Manifest{}, err
	}
	docs[i] = string(leased)
	m := spreadManifest{name: p.name, deployments: onePerZone(p.deployment)}
	out, perZone, err := m.spread([]byte(strings.Join(docs, "---\n")), zones)
	if err != nil {
		return Manifest{}, fmt.Errorf("spreading it over the zones %v: %w", zones, err)
	}
	for _, right := range p.leaseRights(namespace.Value, account.Value) {
		doc, err := marshal(right)
		if err != nil {
			return Manifest{}, err
		}
		out = append(append(out, "---\n"...), doc...)
	}
	manifest.Bytes = out
	if nodes == appNodes {
		manifest.Spread = perZone
	}
	return manifest, nil
}

// leaseRights let account take the Leases of p's programs and no other, but for creating one, which Kubernetes cannot
// bind to a name.
func (p oneActiveManifest) leaseRights(namespace, account string) []map[string]any {
	var leases []string
	for _, program := range p.programs {
		leases = append(leases, program.lease)
	}
	name := p.deployment + "-lease"
	metadata := map[string]any{"name": name, "namespace": namespace}
	return []map[string]any{
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": metadata, "rules": leaseRules(leases...)},
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": metadata,
			"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": name},
			"subjects": []map[string]any{{"kind": "ServiceAccount", "name": account, "namespace": namespace}}},
	}
}

func leaseRules(names ...string) []map[string]any {
	return []map[string]any{
		{"apiGroups": []string{"coordination.k8s.io"}, "resources": []string{"leases"}, "verbs": []string{"create"}},
		{"apiGroups": []string{"coordination.k8s.io"}, "resources": []string{"leases"}, "resourceNames": names, "verbs": []string{"get", "update"}},
	}
}

// runUnderLeases has each of programs in pod start under its Lease of namespace, and copies the lease command into the
// pod from toolsImage for those whose own image does not carry it.
func runUnderLeases(pod *yaml.Node, namespace, toolsImage string, programs ...leasedProgram) error {
	containers := mappingValue(pod, "containers")
	copies := false
	for _, program := range programs {
		container := namedItem(containers, program.container)
		if container == nil {
			return fmt.Errorf("it holds no container %s", program.container)
		}
		if err := program.wrap(container, namespace); err != nil {
			return fmt.Errorf("the container %s: %w", program.container, err)
		}
		copies = copies || !program.carriesCommand
	}
	if !copies {
		return nil
	}
	if err := appendValue(pod, "initContainers", map[string]any{
		"name": leaseName, "image": toolsImage, "command": []string{"cp", leaseCommand, leaseDir + "/" + leaseName},
		"resources": map[string]any{"requests": map[string]string{"cpu": "10m", "memory": "16Mi"}, "limits": map[string]string{"memory": "64Mi"}},
		"securityContext": map[string]any{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "runAsNonRoot": true,
			"runAsUser": nonRootUser, "capabilities": map[string]any{"drop": []string{"ALL"}}, "seccompProfile": map[string]string{"type": "RuntimeDefault"}},
		"volumeMounts": []map[string]any{{"name": leaseName, "mountPath": leaseDir}},
	}); err != nil {
		return err
	}
	return appendValue(pod, "volumes", map[string]any{"name": leaseName, "emptyDir": map[string]any{}})
}

// namedItem is the mapping in the list items whose name is name, or nil where none is.
func namedItem(items *yaml.Node, name string) *yaml.Node {
	if items == nil {
		return nil
	}
	for _, item := range items.Content {
		if held := mappingValue(item, "name"); held != nil && held.Value == name {
			return item
		}
	}
	return nil
}

// wrap has container run its program under the Lease of namespace, and its probes ask the lease command, which answers
// for a waiting instance too.
func (p leasedProgram) wrap(container *yaml.Node, namespace string) error {
	program := p.entrypoint
	if command := mappingValue(container, "command"); command != nil {
		program = nil
		if err := command.Decode(&program); err != nil {
			return fmt.Errorf("decoding its command: %w", err)
		}
	}
	if len(program) == 0 {
		return errors.New("it names no program to run under the Lease")
	}
	command := leaseCommand
	if !p.carriesCommand {
		command = leaseDir + "/" + leaseName
		if err := appendValue(container, "volumeMounts", map[string]any{"name": leaseName, "mountPath": leaseDir, "readOnly": true}); err != nil {
			return err
		}
	}
	line := []string{command, "--lease", namespace + "/" + p.lease}
	if p.asks != "" {
		line = append(line, "--health", strconv.Itoa(leaseHealthPort), "--program", p.asks)
	}
	if len(p.forwards) > 0 {
		line = append(line, "--forward", strings.Join(p.forwards, ","))
	}
	if p.replaces != "" {
		line = append(line, "--replaces", p.replaces)
	}
	if err := setValue(container, "command", append(append(line, "--"), program...)); err != nil {
		return err
	}
	for _, field := range []struct{ variable, path string }{{"POD_NAME", "metadata.name"}, {"POD_IP", "status.podIP"}} {
		if err := appendValue(container, "env", map[string]any{"name": field.variable,
			"valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": field.path}}}); err != nil {
			return err
		}
	}
	for _, name := range []string{"startupProbe", "livenessProbe", "readinessProbe"} {
		probe := mappingValue(container, name)
		if probe == nil {
			continue
		}
		get := mappingValue(probe, "httpGet")
		if get == nil || p.asks == "" {
			return fmt.Errorf("its %s asks no address the lease command can answer for", name)
		}
		if err := setValue(get, "port", leaseHealthPort); err != nil {
			return err
		}
	}
	return nil
}

// argoCDMoving holds the edited manifest by the digest of the one it was edited from and the image it copies from, since
// a cluster renders its release on every reconcile and decoding the Argo CD manifest each time would dominate it.
var argoCDMoving sync.Map

type argoCDEdit struct {
	digest [sha256.Size]byte
	image  string
}

func argoCDMovingOnce(manifest []byte, toolsImage string) ([]byte, error) {
	return editedOnce(&argoCDMoving, argoCDEdit{digest: sha256.Sum256(manifest), image: toolsImage}, func() ([]byte, error) {
		return argoCDMovesZones(manifest, toolsImage)
	})
}

// argoCDMovesZones is Argo CD's manifest with its application controller as a Deployment and the chart's StatefulSet
// empty, since Kubernetes never replaces a StatefulSet's pod while its node does not answer.
func argoCDMovesZones(manifest []byte, toolsImage string) ([]byte, error) {
	docs := splitDocuments(string(manifest))
	at, stopped, err := documentIn(docs, placesOf(docs, declaresStatefulSet), "StatefulSet", argoCDController)
	if err != nil {
		return nil, err
	}
	moving, err := movingController(docs[at], toolsImage)
	if err != nil {
		return nil, fmt.Errorf("the StatefulSet %s: %w", argoCDController, err)
	}
	if err := setValue(mappingValue(stopped, "spec"), "replicas", 0); err != nil {
		return nil, err
	}
	notifierAt, notifier, err := documentIn(docs, placesOf(docs, declaresDeployment), "Deployment", argoCDNotifications)
	if err != nil {
		return nil, err
	}
	if err := leaveLostNodeSoon(podTemplateSpec(notifier)); err != nil {
		return nil, fmt.Errorf("the Deployment %s: %w", argoCDNotifications, err)
	}
	for place, doc := range map[int]*yaml.Node{at: stopped, notifierAt: notifier} {
		out, err := marshal(doc)
		if err != nil {
			return nil, err
		}
		docs[place] = string(out)
	}
	return []byte(strings.Join(slices.Insert(docs, at+1, string(moving)), "---\n")), nil
}

// movingController is the StatefulSet chart as a Deployment of the same name that runs its pod under the Lease.
func movingController(chart, toolsImage string) ([]byte, error) {
	var decoded yaml.Node
	if err := yaml.Unmarshal([]byte(chart), &decoded); err != nil {
		return nil, fmt.Errorf("decoding: %w", err)
	}
	root := decoded.Content[0]
	pod := podTemplateSpec(root)
	if pod == nil {
		return nil, errors.New("it holds no pod template")
	}
	if err := setValue(root, "kind", "Deployment"); err != nil {
		return nil, err
	}
	spec := mappingValue(root, "spec")
	var kept []*yaml.Node
	for i := 0; i+1 < len(spec.Content); i += 2 {
		switch field := spec.Content[i].Value; field {
		case "replicas", "revisionHistoryLimit", "selector", "template":
			kept = append(kept, spec.Content[i], spec.Content[i+1])
		case "serviceName":
		default:
			return nil, fmt.Errorf("its %s has no counterpart in a Deployment", field)
		}
	}
	spec.Content = kept
	if err := setValue(spec, "replicas", 1); err != nil {
		return nil, err
	}
	if err := runUnderLeases(pod, argoCDNamespace, toolsImage, argoCDProgram); err != nil {
		return nil, err
	}
	if err := leaveLostNodeSoon(pod); err != nil {
		return nil, err
	}
	return marshal(root)
}

// leaveLostNodeSoon has pod removed from a node lostNodeSeconds after the node reads lost, where the API server's
// default is five minutes.
func leaveLostNodeSoon(pod *yaml.Node) error {
	if pod == nil {
		return errors.New("it holds no pod template")
	}
	for _, taint := range []string{"node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable"} {
		if err := appendValue(pod, "tolerations", map[string]any{"key": taint, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": lostNodeSeconds}); err != nil {
			return err
		}
	}
	return nil
}
