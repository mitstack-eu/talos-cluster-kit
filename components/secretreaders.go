package components

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"

	"go.yaml.in/yaml/v4"
)

// secretReader is a workload whose service account may read the Secrets of every namespace, named with the manifest
// that serves it.
type secretReader struct{ manifest, kind, name string }

// everySecretReader are the workloads of the default set whose service account may read the Secrets of every
// namespace, as their ClusterRoles grant it.
var everySecretReader = []secretReader{
	{manifest: "argocd", kind: "StatefulSet", name: "argocd-application-controller"},
	{manifest: "cloudnative-pg", kind: "Deployment", name: "cloudnative-pg"},
	{manifest: "istiod", kind: "Deployment", name: "istiod"},
}

// SecretReadersOnControlPlane runs every pod of the default set whose service account may read the Secrets of every
// namespace on the control plane, for a cluster that isolates jobs, since the control plane is the one node no job's pod
// runs on and a job that escaped its pod could take such an account's token from its node.
func (s Set) SecretReadersOnControlPlane() (Set, error) {
	served := slices.Clone(s.Served)
	for _, reader := range everySecretReader {
		i := slices.IndexFunc(served, func(m Manifest) bool { return m.Name == reader.manifest })
		if i < 0 {
			return Set{}, fmt.Errorf("the set serves no %s manifest to run the %s %s on the control plane", reader.manifest, reader.kind, reader.name)
		}
		out, err := onControlPlaneOnce(served[i].Bytes, reader)
		if err != nil {
			return Set{}, fmt.Errorf("the %s manifest: %w", reader.manifest, err)
		}
		served[i].Bytes = out
	}
	s.Served, s.secretReadersOnControlPlane = served, true
	return s, nil
}

func (s Set) runsSecretReader(manifest, name string) bool {
	return s.secretReadersOnControlPlane && slices.Contains(everySecretReader, secretReader{manifest: manifest, kind: "Deployment", name: name})
}

// placedOnControlPlane holds each edited manifest by the digest of the manifest it was edited from and the reader it
// placed, since a cluster renders its release on every reconcile and re-encoding the Argo CD manifest each time would
// dominate it.
var placedOnControlPlane sync.Map

type placement struct {
	digest [sha256.Size]byte
	reader secretReader
}

func onControlPlaneOnce(manifest []byte, reader secretReader) ([]byte, error) {
	return editedOnce(&placedOnControlPlane, placement{digest: sha256.Sum256(manifest), reader: reader}, func() ([]byte, error) {
		placed := false
		out, err := editEachDocument(manifest, func(doc *yaml.Node) error {
			if !declares(doc, reader) {
				return nil
			}
			placed = true
			if err := placeOnControlPlane(podTemplateSpec(doc)); err != nil {
				return fmt.Errorf("the %s %s: %w", reader.kind, reader.name, err)
			}
			// With fewer than two zones the spread is skipped, but an old pod still carrying the zone anti-affinity bars the
			// new pod from every node of that zone until it stops.
			if reader.kind == "Deployment" && rollsOneAtATime(reader.manifest, reader.name) {
				return stopBeforeStart(mappingValue(doc, "spec"))
			}
			return nil
		})
		if err == nil && !placed {
			err = fmt.Errorf("it holds no %s %s", reader.kind, reader.name)
		}
		return out, err
	})
}

func declares(doc *yaml.Node, reader secretReader) bool {
	kind, name := mappingValue(doc, "kind"), mappingValue(mappingValue(doc, "metadata"), "name")
	return kind != nil && kind.Value == reader.kind && name != nil && name.Value == reader.name
}

// placeOnControlPlane leaves a toleration of the taint the pod already holds, so the edit adds no second one.
func placeOnControlPlane(pod *yaml.Node) error {
	if pod == nil {
		return errors.New("it holds no pod template")
	}
	selector, err := mappingUnder(pod, "nodeSelector")
	if err != nil {
		return err
	}
	if err := setValue(selector, ControlPlaneLabel, ""); err != nil {
		return err
	}
	toleration := map[string]any{"key": ControlPlaneLabel, "operator": "Exists", "effect": "NoSchedule"}
	tolerations := mappingValue(pod, "tolerations")
	if tolerations == nil {
		return setValue(pod, "tolerations", []map[string]any{toleration})
	}
	if tolerations.Kind != yaml.SequenceNode {
		return errors.New("its tolerations are no list")
	}
	if slices.ContainsFunc(tolerations.Content, toleratesControlPlaneTaint) {
		return nil
	}
	var node yaml.Node
	if err := node.Encode(toleration); err != nil {
		return fmt.Errorf("encoding %v: %w", toleration, err)
	}
	tolerations.Content = append(tolerations.Content, &node)
	return nil
}
