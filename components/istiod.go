package components

import (
	"bytes"
	"fmt"
	"slices"
)

// istiodNodeCopies is one copy for each of two nodes that span no two known zones, so losing either leaves one to answer
// the mesh's node proxies, which a third would add only to the memory every node must keep free.
const istiodNodeCopies = 2

// IstiodAcrossNodes runs istiod over the nodes that may take it, each named in locations by its zone or as empty where
// that is unknown: one copy in each zone up to three where they span two or more, two copies on two nodes of fewer
// zones, and the set's one copy with no budget on one node, since a second copy there outlives no loss of it and a
// budget would hold that node's drain.
func (s Set) IstiodAcrossNodes(locations []string) (Set, error) {
	served := slices.Clone(s.Served)
	i := slices.IndexFunc(served, func(m Manifest) bool { return m.Name == "istiod" })
	if i < 0 {
		return Set{}, fmt.Errorf("the set serves no istiod manifest to run over %d nodes", len(locations))
	}
	if zones := distinctZones(locations); len(zones) >= fewestSpreadZones {
		m := spreadManifest{name: "istiod", deployments: onePerZone("istiod")}
		spread, perZone, err := m.spread(served[i].Bytes, zones)
		if err != nil {
			return Set{}, fmt.Errorf("spreading istiod over the zones %v: %w", zones, err)
		}
		served[i].Bytes, s.Served = spread, served
		if s.nodesFor(m) == appNodes {
			served[i].Spread = perZone
		}
		return s, nil
	}
	if len(locations) < istiodNodeCopies {
		return s, nil
	}
	d, err := deploymentNamed(served[i].Bytes, "istiod")
	if err != nil {
		return Set{}, err
	}
	out := served[i].Bytes
	// The chart's surge of 100% would start each new copy beside an old one, so a rollout replaces one copy at a time
	// and a node needs room for one copy alone.
	for _, edit := range []struct{ field, anchor, replacement string }{
		{"replicas", "\n  replicas: 1\n", fmt.Sprintf("\n  replicas: %d\n", istiodNodeCopies)},
		{"rollout", "\n      maxSurge: 100%\n      maxUnavailable: 25%\n", "\n      maxSurge: 0\n      maxUnavailable: 1\n"},
	} {
		if n := bytes.Count(out, []byte(edit.anchor)); n != 1 {
			return Set{}, fmt.Errorf("the istiod manifest holds a Deployment's %s %d times, want once", edit.field, n)
		}
		out = bytes.Replace(out, []byte(edit.anchor), []byte(edit.replacement), 1)
	}
	budget, err := disruptionBudget(d, istiodNodeCopies-1)
	if err != nil {
		return Set{}, err
	}
	if !bytes.HasSuffix(out, []byte("\n")) {
		out = append(out, '\n')
	}
	served[i].Bytes = append(append(out, "---\n"...), budget...)
	s.Served = served
	return s, nil
}
