package components

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"go.yaml.in/yaml/v4"
)

// distinctZones are the zones of locations, each once in sorted order, so a cluster spreads by how many zones it spans,
// and leaves out the empty location of a node whose zone is unknown.
func distinctZones(locations []string) []string {
	zones := slices.Compact(slices.Sorted(slices.Values(locations)))
	return slices.DeleteFunc(zones, func(zone string) bool { return zone == "" })
}

// ZoneLabel is the label naming the zone a node runs in, which every zone spread counts by.
const ZoneLabel = "topology.kubernetes.io/zone"

const yamlIndent = 2

// fewestSpreadZones is how many zones a cluster needs for a second copy to outlive one of them.
const fewestSpreadZones = 2

const (
	// mostCopies is the fewest of which one still serves while a zone is lost and a node in another drains.
	mostCopies = 3
	// admissionCopies is the least Kyverno's high-availability guide supports for its admission controller, whose copies
	// all answer.
	admissionCopies = 3
)

// spreadManifest is a manifest whose Deployments the release runs as copies in distinct zones.
type spreadManifest struct {
	name string
	// servedWith is the manifest a set must serve for it to carry this one, and an empty one means every set does.
	servedWith  string
	runsOn      runsOn
	deployments []spreadDeployment
}

// runsOn is which nodes take the pods of a manifest, whose zones its spread counts.
type runsOn int

const (
	appNodes runsOn = iota
	controlPlaneNodes
	everyNode
)

func (r runsOn) zones(podZones, controlPlaneZones []string) []string {
	switch r {
	case controlPlaneNodes:
		return distinctZones(controlPlaneZones)
	case everyNode:
		return distinctZones(slices.Concat(podZones, controlPlaneZones))
	default:
		return distinctZones(podZones)
	}
}

type spreadDeployment struct {
	name string
	// fewestCopies is a count the Deployment never runs below, placed as evenly as the zones allow where they are fewer.
	fewestCopies int
	// keepsRollout keeps the chart's update strategy, which any other Deployment loses for one that stops a copy before
	// it starts the next, since a new copy finds no free zone beside two old ones.
	keepsRollout bool
	// beforeZones prefers a node with a zone label where any other Deployment requires one, since the labeller reaches
	// the API server over a pod network that starts with this one.
	beforeZones bool
}

func onePerZone(names ...string) []spreadDeployment {
	var deployments []spreadDeployment
	for _, name := range names {
		deployments = append(deployments, spreadDeployment{name: name})
	}
	return deployments
}

var spreadManifests = []spreadManifest{
	{name: ciliumManifestName, runsOn: everyNode,
		deployments: []spreadDeployment{{name: "cilium-operator", beforeZones: true}}},
	{name: "argocd", deployments: onePerZone("argocd-server", "argocd-repo-server", "argocd-applicationset-controller")},
	{name: "kyverno", deployments: append(
		onePerZone("kyverno-background-controller", "kyverno-cleanup-controller", "kyverno-reports-controller"),
		spreadDeployment{name: "kyverno-admission-controller", fewestCopies: admissionCopies, keepsRollout: true})},
	{name: "cloudnative-pg", deployments: onePerZone("cloudnative-pg")},
	{name: kubeletServingCertApproverName, runsOn: controlPlaneNodes, deployments: onePerZone("kubelet-serving-cert-approver")},
	{name: "cert-manager", servedWith: "trust-manager", deployments: onePerZone("cert-manager", "cert-manager-cainjector", "cert-manager-webhook")},
	{name: "trust-manager", servedWith: "cert-manager", deployments: onePerZone("trust-manager")},
	{name: "external-secrets", servedWith: "cert-manager", deployments: onePerZone("external-secrets", "external-secrets-webhook")},
	// The plugin's manifest keeps Recreate, since the operator does not support its rolling update.
	{name: "plugin-barman-cloud", servedWith: "cert-manager",
		deployments: []spreadDeployment{{name: "plugin-barman-cloud", keepsRollout: true}}},
	{name: egressGuardManifestName, servedWith: "cert-manager", deployments: onePerZone(EgressGuardName)},
	{name: "mitstack-mesh-probe", deployments: onePerZone("mitstack-mesh-probe")},
}

// ControllersAcrossZones runs one copy of each controller of which another can take over in each zone of the nodes its
// pods run on, up to three, under a disruption budget that keeps one serving, and leaves it as it is for fewer than two
// zones, since a second copy could never schedule.
func (s Set) ControllersAcrossZones(podZones, controlPlaneZones []string) (Set, error) {
	served := slices.Clone(s.Served)
	for _, m := range spreadManifests {
		zones := s.nodesFor(m).zones(podZones, controlPlaneZones)
		if len(zones) < fewestSpreadZones || m.servedWith != "" && !servesManifest(served, m.servedWith) {
			continue
		}
		i := slices.IndexFunc(served, func(held Manifest) bool { return held.Name == m.name })
		if i < 0 {
			return Set{}, fmt.Errorf("the set serves no %s manifest to spread over the zones %v", m.name, zones)
		}
		spread, err := m.spread(served[i].Bytes, len(zones))
		if err != nil {
			return Set{}, fmt.Errorf("spreading %s over the zones %v: %w", m.name, zones, err)
		}
		served[i].Bytes = spread
	}
	s.Served = served
	return s, nil
}

// nodesFor is the nodes the pods of m run on in s: the control plane for a manifest whose Deployment s runs there as a
// reader of every namespace's Secrets, which no spread manifest holds beside a Deployment s leaves elsewhere.
func (s Set) nodesFor(m spreadManifest) runsOn {
	if slices.ContainsFunc(m.deployments, func(d spreadDeployment) bool { return s.runsSecretReader(m.name, d.name) }) {
		return controlPlaneNodes
	}
	return m.runsOn
}

func servesManifest(served []Manifest, name string) bool {
	return slices.ContainsFunc(served, func(m Manifest) bool { return m.Name == name })
}

// deploymentKind is the top-level line that makes a document a Deployment, which only blanks may follow.
const deploymentKind = "kind: Deployment"

// declaresDeployment reports whether doc holds the kind line of a Deployment, found without decoding the document, since
// the custom resource definitions beside a Deployment are large and a cluster renders its release on every reconcile.
func declaresDeployment(doc string) bool {
	for from := 0; ; {
		at := strings.Index(doc[from:], deploymentKind)
		if at < 0 {
			return false
		}
		start, end := from+at, from+at+len(deploymentKind)
		rest, _, _ := strings.Cut(doc[end:], "\n")
		if (start == 0 || doc[start-1] == '\n') && onlyBlanks(rest) {
			return true
		}
		from = end
	}
}

// deploymentPlaces are the places in docs of the documents that declare a Deployment.
func deploymentPlaces(docs []string) []int {
	var places []int
	for i, doc := range docs {
		if declaresDeployment(doc) {
			places = append(places, i)
		}
	}
	return places
}

// spread is manifest with each Deployment of m rewritten for a cluster of zones zones, every other document as it was,
// and a disruption budget for each at the end.
func (m spreadManifest) spread(manifest []byte, zones int) ([]byte, error) {
	docs := splitDocuments(string(manifest))
	places := deploymentPlaces(docs)
	var budgets []string
	for _, d := range m.deployments {
		i, root, err := deploymentIn(docs, places, d.name)
		if err != nil {
			return nil, err
		}
		budget, err := d.spread(root, zones)
		if err != nil {
			return nil, fmt.Errorf("the Deployment %s: %w", d.name, err)
		}
		spread, err := marshal(root)
		if err != nil {
			return nil, err
		}
		docs[i] = string(spread)
		budgets = append(budgets, string(budget))
	}
	last := len(docs) - 1
	docs[last] = strings.TrimRight(docs[last], "\n") + "\n"
	return []byte(strings.Join(append(docs, budgets...), "---\n")), nil
}

// deploymentIn is the place in docs of the Deployment name, looked for at the places that declare a Deployment, and the
// Deployment decoded.
func deploymentIn(docs []string, places []int, name string) (int, *yaml.Node, error) {
	for _, i := range places {
		var root yaml.Node
		if err := yaml.Unmarshal([]byte(docs[i]), &root); err != nil {
			return 0, nil, fmt.Errorf("decoding the manifest for the Deployment %s: %w", name, err)
		}
		if named := mappingValue(mappingValue(root.Content[0], "metadata"), "name"); named != nil && named.Value == name {
			return i, root.Content[0], nil
		}
	}
	return 0, nil, fmt.Errorf("the manifest holds no Deployment %s", name)
}

// spread sets the copies, the rollout and the placement of the decoded Deployment root over zones zones, and returns its
// disruption budget.
func (d spreadDeployment) spread(root *yaml.Node, zones int) ([]byte, error) {
	var built deployment
	if err := root.Decode(&built); err != nil {
		return nil, fmt.Errorf("decoding: %w", err)
	}
	if len(built.Spec.Selector) == 0 {
		return nil, errors.New("it selects no pods")
	}
	spec, pod := mappingValue(root, "spec"), podTemplateSpec(root)
	if pod == nil {
		return nil, errors.New("it holds no pod template")
	}
	// Of one copy a zone all but one may be away, since the copy of a lost zone waits there and would otherwise use up the
	// room a rollout or a drain in another zone needs.
	copies := min(zones, mostCopies)
	away := copies - 1
	if copies < d.fewestCopies {
		copies, away = d.fewestCopies, 1
	}
	if err := setValue(spec, "replicas", copies); err != nil {
		return nil, err
	}
	if !d.keepsRollout {
		if err := stopBeforeStart(spec, away); err != nil {
			return nil, err
		}
	}
	affinity, err := mappingUnder(pod, "affinity")
	if err != nil {
		return nil, err
	}
	askForZone := requireZoneLabel
	if d.beforeZones {
		askForZone = preferZoneLabel
	}
	if err := askForZone(affinity); err != nil {
		return nil, err
	}
	if err := d.keepApart(pod, affinity, built.Spec.Selector, zones); err != nil {
		return nil, err
	}
	return disruptionBudget(built, away)
}

// stopBeforeStart rolls the Deployment spec out by stopping a copy before it starts the next, with at most away copies
// not serving, since a new copy finds no free zone beside an old one kept apart by zone.
func stopBeforeStart(spec *yaml.Node, away int) error {
	return setValue(spec, "strategy", map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": 0, "maxUnavailable": away}})
}

// stopsBeforeItStarts answers from the spread list alone, so a Deployment the spread skips for too few zones still rolls out
// as the spread would.
func stopsBeforeItStarts(manifest, name string) bool {
	return slices.ContainsFunc(spreadManifests, func(m spreadManifest) bool {
		return m.name == manifest && slices.ContainsFunc(m.deployments, func(d spreadDeployment) bool { return d.name == name && !d.keepsRollout })
	})
}

const requiredToSchedule = "requiredDuringSchedulingIgnoredDuringExecution"

// keepApart places no two copies in one zone, so the copy of a lost zone waits and returns there by itself, or, for
// a Deployment with a fewest count, places those of one release so, sharing zones evenly only where these are fewer.
func (d spreadDeployment) keepApart(pod, affinity *yaml.Node, selector map[string]any, zones int) error {
	if d.fewestCopies == 0 {
		antiAffinity, err := mappingUnder(affinity, "podAntiAffinity")
		if err != nil {
			return err
		}
		return setValue(antiAffinity, requiredToSchedule, []map[string]any{{"labelSelector": selector, "topologyKey": ZoneLabel}})
	}
	// Honor leaves out the zone of a lost or tainted node, whose empty count would otherwise keep a third copy Pending on
	// two zones, and the template hash leaves out the copies a rollout is about to stop.
	constraint := map[string]any{
		"maxSkew": 1, "topologyKey": ZoneLabel, "whenUnsatisfiable": "DoNotSchedule", "nodeTaintsPolicy": "Honor",
		"labelSelector": selector, "matchLabelKeys": []string{"pod-template-hash"},
	}
	if zones >= d.fewestCopies {
		// With fewer zones left than this the scheduler lets no zone take a second copy.
		constraint["minDomains"] = d.fewestCopies
	}
	return setValue(pod, "topologySpreadConstraints", []map[string]any{constraint})
}

// requireZoneLabel adds the zone label to the node rule of affinity, since the scheduler skips a zone rule on a node
// without the label, which the topology labeller gives a Cloud node only on its next run.
func requireZoneLabel(affinity *yaml.Node) error {
	zoneLabel := hasZoneLabel()
	nodeAffinity, err := mappingUnder(affinity, "nodeAffinity")
	if err != nil {
		return err
	}
	rule := mappingValue(nodeAffinity, requiredToSchedule)
	if rule == nil {
		return setValue(nodeAffinity, requiredToSchedule, map[string]any{
			"nodeSelectorTerms": []map[string]any{{"matchExpressions": []map[string]any{zoneLabel}}}})
	}
	terms := mappingValue(rule, "nodeSelectorTerms")
	if terms == nil || len(terms.Content) != 1 {
		return errors.New("its node rule holds no single term the zone label can join")
	}
	expressions := mappingValue(terms.Content[0], "matchExpressions")
	if expressions == nil {
		return errors.New("its node rule's term matches no label")
	}
	var node yaml.Node
	if err := node.Encode(zoneLabel); err != nil {
		return fmt.Errorf("encoding %v: %w", zoneLabel, err)
	}
	expressions.Content = append(expressions.Content, &node)
	return nil
}

func hasZoneLabel() map[string]any { return map[string]any{"key": ZoneLabel, "operator": "Exists"} }

// preferZoneLabel has the scheduler take a node with the zone label first, and one without it where no other is free.
func preferZoneLabel(affinity *yaml.Node) error {
	nodeAffinity, err := mappingUnder(affinity, "nodeAffinity")
	if err != nil {
		return err
	}
	return setValue(nodeAffinity, "preferredDuringSchedulingIgnoredDuringExecution", []map[string]any{{
		"weight": 100, "preference": map[string]any{"matchExpressions": []map[string]any{hasZoneLabel()}}}})
}

// mappingUnder is the mapping under key in the mapping n, added empty where n holds none.
func mappingUnder(n *yaml.Node, key string) (*yaml.Node, error) {
	under := mappingValue(n, key)
	if under == nil {
		under = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		n.Content = append(n.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, under)
	}
	if under.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("its %s is no mapping", key)
	}
	return under, nil
}

// setValue sets key in the mapping n to v, in the place of the value it holds or at the end.
func setValue(n *yaml.Node, key string, v any) error {
	var value yaml.Node
	if err := value.Encode(v); err != nil {
		return fmt.Errorf("encoding %s: %w", key, err)
	}
	if held := mappingValue(n, key); held != nil {
		*held = value
		return nil
	}
	n.Content = append(n.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, &value)
	return nil
}

// deployment holds the parts of a rendered Deployment the spread selects its pods by.
type deployment struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name      string `yaml:"name"`
		Namespace string `yaml:"namespace"`
	} `yaml:"metadata"`
	Spec struct {
		Selector map[string]any `yaml:"selector"`
	} `yaml:"spec"`
}

// deploymentNamed is the Deployment name in manifest, which must select its pods.
func deploymentNamed(manifest []byte, name string) (deployment, error) {
	dec := yaml.NewDecoder(bytes.NewReader(manifest))
	for {
		var d deployment
		err := dec.Decode(&d)
		if errors.Is(err, io.EOF) {
			return deployment{}, fmt.Errorf("the manifest holds no Deployment %s", name)
		}
		if err != nil {
			return deployment{}, fmt.Errorf("decoding the manifest for the Deployment %s: %w", name, err)
		}
		if d.Kind == "Deployment" && d.Metadata.Name == name {
			if len(d.Spec.Selector) == 0 {
				return deployment{}, fmt.Errorf("the Deployment %s selects no pods", name)
			}
			return d, nil
		}
	}
}

// disruptionBudget lets an eviction take one of the Deployment's pods while fewer than away of them are not serving.
func disruptionBudget(d deployment, away int) ([]byte, error) {
	return marshal(map[string]any{
		"apiVersion": "policy/v1",
		"kind":       "PodDisruptionBudget",
		"metadata":   map[string]any{"name": d.Metadata.Name, "namespace": d.Metadata.Namespace},
		"spec":       map[string]any{"maxUnavailable": away, "selector": d.Spec.Selector},
	})
}

func marshal(v any) ([]byte, error) {
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(yamlIndent)
	if err := enc.Encode(v); err != nil {
		return nil, fmt.Errorf("encoding %v: %w", v, err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("encoding %v: %w", v, err)
	}
	return out.Bytes(), nil
}
