package components

import (
	"fmt"
	"slices"
	"strings"

	"go.yaml.in/yaml/v4"
)

// HarborAcrossZones is manifests with Harbor's Redis placed one server in each of three zones of podZones, or as evenly
// as two allow, and with each other part that runs three instances keeping the one of a lost zone for that zone where
// there are three. It leaves Harbor as it is for fewer than two.
func HarborAcrossZones(manifests []Manifest, podZones []string) ([]Manifest, error) {
	zones := distinctZones(podZones)
	i := slices.IndexFunc(manifests, func(m Manifest) bool { return m.Name == HarborName })
	if i < 0 || len(zones) < fewestSpreadZones {
		return manifests, nil
	}
	docs := splitDocuments(string(manifests[i].Bytes))
	for at, doc := range docs {
		if len(zones) < mostCopies {
			break
		}
		edited, err := waitingForItsZone(doc)
		if err != nil {
			return nil, fmt.Errorf("keeping Harbor's instances one in each zone: %w", err)
		}
		docs[at] = edited
	}
	spread, onePerZone, err := harborRedis.spread([]byte(strings.Join(docs, "---\n")), zones)
	if err != nil {
		return nil, fmt.Errorf("spreading Harbor's Redis over the zones %v: %w", zones, err)
	}
	placed := slices.Clone(manifests)
	placed[i].Bytes, placed[i].Spread = spread, onePerZone
	return placed, nil
}

// waitingForItsZone is doc with the third instance of the workload or database it declares held for a lost zone, and doc
// itself when it declares neither, asks for another count, or counts its instances by no zone.
func waitingForItsZone(doc string) (string, error) {
	deployment, database := declaresDeployment(doc), declaresKind(doc, "Cluster")
	if !deployment && !database && !declaresKind(doc, "StatefulSet") {
		return doc, nil
	}
	var root yaml.Node
	if err := yaml.Unmarshal([]byte(doc), &root); err != nil {
		return "", fmt.Errorf("decoding a part: %w", err)
	}
	spec := mappingValue(root.Content[0], "spec")
	count, pod := mappingValue(spec, "replicas"), podTemplateSpec(root.Content[0])
	tolerating := pod
	if database {
		// CloudNativePG gives each instance's pod, and the Job that fills its volume, the cluster's own rules.
		count, pod, tolerating = mappingValue(spec, "instances"), spec, mappingValue(spec, "affinity")
	}
	rule := zoneConstraint(pod)
	if count == nil || count.Value != fmt.Sprint(mostCopies) || rule == nil {
		return doc, nil
	}
	if err := setValue(rule, "minDomains", mostCopies); err != nil {
		return "", err
	}
	if err := tolerateHold(tolerating); err != nil {
		return "", err
	}
	if deployment {
		// Two of three keep serving, and the one a lost zone keeps waiting is the first a rollout replaces.
		if err := stopBeforeStart(spec, 1); err != nil {
			return "", err
		}
	}
	return encodeYAML(&root)
}

// zoneConstraint is the spread constraint of pod that counts by zone, or nil.
func zoneConstraint(pod *yaml.Node) *yaml.Node {
	constraints := mappingValue(pod, "topologySpreadConstraints")
	if constraints == nil {
		return nil
	}
	i := slices.IndexFunc(constraints.Content, func(c *yaml.Node) bool {
		key := mappingValue(c, "topologyKey")
		return key != nil && key.Value == ZoneLabel
	})
	if i < 0 {
		return nil
	}
	return constraints.Content[i]
}
