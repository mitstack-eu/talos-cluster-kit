package testutil

import (
	"fmt"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/constants"
)

// Workload is the pod template of a Deployment, StatefulSet, DaemonSet, Job or CronJob, with the workload that holds it.
type Workload struct {
	Kind, Namespace, Name string
	// Account is the service account its pods run as, as namespace/name.
	Account string
	// Copies is how many pods the workload asks for, one when it names no replicas.
	Copies   int
	Template map[string]any
}

// Spec is the workload's pod spec.
func (w Workload) Spec() map[string]any {
	spec, _ := w.Template["spec"].(map[string]any)
	return spec
}

// PodLabels are the labels the workload's pods carry.
func (w Workload) PodLabels() map[string]any {
	metadata, _ := w.Template["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	return labels
}

func (w Workload) String() string { return fmt.Sprintf("%s %s/%s", w.Kind, w.Namespace, w.Name) }

// Workloads are the workloads of docs, in their order.
func Workloads(t *testing.T, docs []map[string]any) []Workload {
	t.Helper()
	var found []Workload
	for _, doc := range docs {
		path := []string{"spec", "template"}
		switch doc["kind"] {
		case "Deployment", "StatefulSet", "DaemonSet", "Job":
		case "CronJob":
			path = []string{"spec", "jobTemplate", "spec", "template"}
		default:
			continue
		}
		template, _ := Field(t, doc, path...).(map[string]any)
		namespace, _ := Field(t, doc, "metadata", "namespace").(string)
		name, _ := Field(t, doc, "metadata", "name").(string)
		w := Workload{Kind: doc["kind"].(string), Namespace: namespace, Name: name, Copies: 1, Template: template}
		account, _ := w.Spec()["serviceAccountName"].(string)
		if account == "" {
			account = "default"
		}
		w.Account = namespace + "/" + account
		if replicas, ok := Field(t, doc, "spec", "replicas").(int); ok {
			w.Copies = replicas
		}
		found = append(found, w)
	}
	return found
}

// RunsOnControlPlane is whether the pod spec selects the control-plane nodes and tolerates their NoSchedule taint.
func RunsOnControlPlane(spec map[string]any) bool {
	selector, _ := spec["nodeSelector"].(map[string]any)
	_, selects := selector[constants.LabelNodeRoleControlPlane]
	return selects && ToleratesControlPlane(spec)
}
