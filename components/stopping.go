package components

import (
	"fmt"
	"slices"
	"strings"

	"go.yaml.in/yaml/v4"
)

const (
	// stopPauseSeconds is how long a pod keeps serving once it is told to stop, since the gateway and the mesh learn that
	// it left its Service a moment after it does, and send it requests until then.
	stopPauseSeconds = 10
	// defaultGraceSeconds is what Kubernetes gives a pod to stop when its workload names no time.
	defaultGraceSeconds = 30
)

type service struct {
	Metadata struct {
		Namespace string `yaml:"namespace"`
	} `yaml:"metadata"`
	Spec struct {
		Selector map[string]string `yaml:"selector"`
	} `yaml:"spec"`
}

// selects is whether s sends requests to the pods of a workload in namespace that carry labels.
func (s service) selects(namespace string, labels map[string]string) bool {
	if s.Metadata.Namespace != namespace || len(s.Spec.Selector) == 0 {
		return false
	}
	for key, value := range s.Spec.Selector {
		if held, ok := labels[key]; !ok || held != value {
			return false
		}
	}
	return true
}

// servedWorkload holds the parts of a Deployment or StatefulSet that say which Services select its pods.
type servedWorkload struct {
	Metadata struct {
		Name      string `yaml:"name"`
		Namespace string `yaml:"namespace"`
	} `yaml:"metadata"`
	Spec struct {
		Template struct {
			Metadata struct {
				Labels map[string]string `yaml:"labels"`
			} `yaml:"metadata"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

// ServingWhileStopping is manifests with every pod of a Deployment or StatefulSet that a Service among them selects
// serving on for stopPauseSeconds once it is told to stop, except a pod that already runs a step of its own before it
// stops.
func ServingWhileStopping(manifests []Manifest) ([]Manifest, error) {
	var services []service
	for _, m := range manifests {
		for _, doc := range splitDocuments(string(m.Bytes)) {
			if !declaresKind(doc, "Service") {
				continue
			}
			var s service
			if err := yaml.Unmarshal([]byte(doc), &s); err != nil {
				return nil, fmt.Errorf("decoding a Service of %s: %w", m.Name, err)
			}
			services = append(services, s)
		}
	}
	pausing := slices.Clone(manifests)
	for i, m := range pausing {
		edited, err := servingWhileStopping(m.Bytes, services)
		if err != nil {
			return nil, fmt.Errorf("the pause before a pod of %s stops: %w", m.Name, err)
		}
		pausing[i].Bytes = edited
	}
	return pausing, nil
}

func servingWhileStopping(manifest []byte, services []service) ([]byte, error) {
	docs := splitDocuments(string(manifest))
	for i, doc := range docs {
		if !declaresDeployment(doc) && !declaresKind(doc, "StatefulSet") {
			continue
		}
		var root yaml.Node
		if err := yaml.Unmarshal([]byte(doc), &root); err != nil {
			return nil, fmt.Errorf("decoding a workload: %w", err)
		}
		var w servedWorkload
		if err := root.Decode(&w); err != nil {
			return nil, fmt.Errorf("decoding a workload: %w", err)
		}
		if !slices.ContainsFunc(services, func(s service) bool {
			return s.selects(w.Metadata.Namespace, w.Spec.Template.Metadata.Labels)
		}) {
			continue
		}
		paused, err := pauseBeforeStop(podTemplateSpec(root.Content[0]))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", w.Metadata.Name, err)
		}
		if !paused {
			continue
		}
		edited, err := encodeYAML(&root)
		if err != nil {
			return nil, fmt.Errorf("encoding %s: %w", w.Metadata.Name, err)
		}
		docs[i] = edited
	}
	return []byte(strings.Join(docs, "---\n")), nil
}

// pauseBeforeStop has every container of pod wait before it is told to stop, and gives the pod that much longer to stop.
// It is false for a pod with a container that has a step of its own, which it leaves as it is.
func pauseBeforeStop(pod *yaml.Node) (bool, error) {
	containers := mappingValue(pod, "containers")
	if containers == nil || containers.Kind != yaml.SequenceNode {
		return false, fmt.Errorf("its pods name no containers")
	}
	for _, c := range containers.Content {
		if mappingValue(mappingValue(c, "lifecycle"), "preStop") != nil {
			return false, nil
		}
	}
	for _, c := range containers.Content {
		lifecycle, err := mappingUnder(c, "lifecycle")
		if err != nil {
			return false, err
		}
		if err := setValue(lifecycle, "preStop", map[string]any{"sleep": map[string]any{"seconds": stopPauseSeconds}}); err != nil {
			return false, err
		}
	}
	// The pause counts toward the time a pod gets to stop, so the maker's own time comes on top of it.
	grace := defaultGraceSeconds
	if held := mappingValue(pod, "terminationGracePeriodSeconds"); held != nil {
		if err := held.Decode(&grace); err != nil {
			return false, fmt.Errorf("its time to stop: %w", err)
		}
	}
	return true, setValue(pod, "terminationGracePeriodSeconds", grace+stopPauseSeconds)
}
