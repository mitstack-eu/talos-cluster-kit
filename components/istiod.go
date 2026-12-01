package components

import (
	"bytes"
	"fmt"
	"slices"
)

// istiodCopies is one copy for each of two nodes, so losing either leaves one to answer the mesh's node proxies, which a
// third would add only to the memory every node must keep free.
const istiodCopies = 2

// IstiodAcrossNodes runs istiod as two copies under a disruption budget of one where nodes may take istiod on two or
// more nodes, and leaves the set's one copy and no budget where fewer may, since a second copy on the one node outlives
// no loss of it and a budget would hold that node's drain.
func (s Set) IstiodAcrossNodes(nodes int) (Set, error) {
	served := slices.Clone(s.Served)
	i := slices.IndexFunc(served, func(m Manifest) bool { return m.Name == "istiod" })
	if i < 0 {
		return Set{}, fmt.Errorf("the set serves no istiod manifest to run over %d nodes", nodes)
	}
	if nodes < istiodCopies {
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
		{"replicas", "\n  replicas: 1\n", fmt.Sprintf("\n  replicas: %d\n", istiodCopies)},
		{"rollout", "\n      maxSurge: 100%\n      maxUnavailable: 25%\n", "\n      maxSurge: 0\n      maxUnavailable: 1\n"},
	} {
		if n := bytes.Count(out, []byte(edit.anchor)); n != 1 {
			return Set{}, fmt.Errorf("the istiod manifest holds a Deployment's %s %d times, want once", edit.field, n)
		}
		out = bytes.Replace(out, []byte(edit.anchor), []byte(edit.replacement), 1)
	}
	budget, err := disruptionBudget(d)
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
