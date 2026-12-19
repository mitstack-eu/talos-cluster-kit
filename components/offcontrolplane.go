package components

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"go.yaml.in/yaml/v4"
)

// untilFirstWorker are the manifests whose pods keep the control-plane toleration only while the autoscaler alone
// orders the workers, since Argo CD applies the release that brings the autoscaler, and that sync waits on istiod's
// validation webhook.
var untilFirstWorker = []string{"argocd", "istiod"}

// KeepOffControlPlane takes the control-plane toleration out of every pod of Argo CD and istiod, for a cluster with
// nodes to run them besides its control plane.
func (s Set) KeepOffControlPlane() (Set, error) {
	served := slices.Clone(s.Served)
	for _, name := range untilFirstWorker {
		i := slices.IndexFunc(served, func(m Manifest) bool { return m.Name == name })
		if i < 0 {
			return Set{}, fmt.Errorf("the set serves no %s manifest to keep off the control plane", name)
		}
		out, removed, err := keptOffOnce(served[i].Bytes)
		if err != nil {
			return Set{}, fmt.Errorf("the %s manifest: %w", name, err)
		}
		if removed == 0 {
			return Set{}, fmt.Errorf("no pod of the %s manifest tolerates the control-plane taint", name)
		}
		served[i].Bytes = out
	}
	s.Served = served
	return s, nil
}

// keptOff holds each edited manifest by the digest of the manifest it was edited from, since a cluster renders its
// release on every reconcile and re-encoding the Argo CD manifest each time would dominate it.
var keptOff sync.Map

type keptManifest struct {
	bytes   []byte
	removed int
}

// keptOffOnce returns bytes every later release of the same manifest shares, so nothing may write into them in place.
func keptOffOnce(manifest []byte) ([]byte, int, error) {
	key := sha256.Sum256(manifest)
	if held, ok := keptOff.Load(key); ok {
		kept := held.(keptManifest)
		return kept.bytes, kept.removed, nil
	}
	out, removed, err := withoutControlPlaneToleration(manifest)
	if err != nil {
		return nil, 0, err
	}
	held, _ := keptOff.LoadOrStore(key, keptManifest{bytes: out, removed: removed})
	kept := held.(keptManifest)
	return kept.bytes, kept.removed, nil
}

// withoutControlPlaneToleration is manifest with no pod template tolerating the control-plane taint, and how many did.
func withoutControlPlaneToleration(manifest []byte) ([]byte, int, error) {
	dec := yaml.NewDecoder(bytes.NewReader(manifest))
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(yamlIndent)
	removed := 0
	for {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, 0, fmt.Errorf("decoding: %w", err)
		}
		if len(doc.Content) == 0 {
			continue
		}
		if pod := podTemplateSpec(doc.Content[0]); pod != nil {
			removed += dropControlPlaneToleration(pod)
		}
		if err := enc.Encode(&doc); err != nil {
			return nil, 0, fmt.Errorf("encoding: %w", err)
		}
	}
	if err := enc.Close(); err != nil {
		return nil, 0, fmt.Errorf("encoding: %w", err)
	}
	return out.Bytes(), removed, nil
}

// podTemplateSpec is the pod spec of a Deployment, StatefulSet, Job or CronJob, or nil for any other document.
func podTemplateSpec(doc *yaml.Node) *yaml.Node {
	path := []string{"spec", "template", "spec"}
	switch kind := mappingValue(doc, "kind"); {
	case kind == nil:
		return nil
	case slices.Contains([]string{"Deployment", "StatefulSet", "Job"}, kind.Value):
	case kind.Value == "CronJob":
		path = []string{"spec", "jobTemplate", "spec", "template", "spec"}
	default:
		return nil
	}
	for _, key := range path {
		doc = mappingValue(doc, key)
	}
	return doc
}

// dropControlPlaneToleration removes pod's tolerations of the control-plane taint, and the list once it is empty, and
// says how many it removed.
func dropControlPlaneToleration(pod *yaml.Node) int {
	tolerations := mappingValue(pod, "tolerations")
	if tolerations == nil || tolerations.Kind != yaml.SequenceNode {
		return 0
	}
	before := len(tolerations.Content)
	tolerations.Content = slices.DeleteFunc(tolerations.Content, toleratesControlPlaneTaint)
	if len(tolerations.Content) == 0 {
		i := slices.IndexFunc(pod.Content, func(n *yaml.Node) bool { return n == tolerations })
		pod.Content = slices.Delete(pod.Content, i-1, i+1)
	}
	return before - len(tolerations.Content)
}

// toleratesControlPlaneTaint is whether the toleration t names the control-plane label's NoSchedule taint.
func toleratesControlPlaneTaint(t *yaml.Node) bool {
	key, effect := mappingValue(t, "key"), mappingValue(t, "effect")
	return key != nil && key.Value == ControlPlaneLabel && effect != nil && effect.Value == "NoSchedule"
}

// mappingValue is the value under key in the mapping n, or nil when n is no mapping or holds no such key.
func mappingValue(n *yaml.Node, key string) *yaml.Node {
	if n == nil || n.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i+1]
		}
	}
	return nil
}
