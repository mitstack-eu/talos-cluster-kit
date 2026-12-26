package robotclustertest

import (
	"fmt"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// NoFit is what the scheduler says of each instance that waits for a node.
const NoFit = "0/6 nodes are available: 1 Insufficient memory, 5 node(s) didn't match pod topology spread constraints."

// playInstances adds to report each instance of e.Instances' Deployments that take one location each, Ready where the
// report reads a Ready worker with room and waiting for a node elsewhere, and keeps the ones that wait for argoCD to read.
func (e *Env) playInstances(report map[string]any) {
	e.waiting = map[string]bool{}
	if len(e.Instances) == 0 {
		return
	}
	workers := []string{e.Plane().Name("worker")}
	for _, s := range e.ByRole(controlplane.RoleCloudWorker) {
		workers = append(workers, s.Name)
	}
	worker := map[string]string{}
	for _, node := range report["nodes"].([]map[string]any) {
		if name := node["name"].(string); !slices.Contains(workers, name) {
			node["taints"] = []map[string]any{{"key": components.ControlPlaneLabel, "effect": "NoSchedule"}}
		} else if node["ready"] == true && name != e.Full {
			worker[node["zone"].(string)] = name
		}
	}
	pods, _ := report["pods"].([]map[string]any)
	pods = pods[:len(pods):len(pods)]
	for _, deployment := range e.oneInEachLocation() {
		for _, loc := range controlplane.Locations {
			pod := map[string]any{"namespace": testutil.Field(e.T, deployment, "metadata", "namespace"), "containers": []any{},
				"name": fmt.Sprintf("%s-7d9f8c6b5-%s0", testutil.Field(e.T, deployment, "metadata", "name"), loc), "ownerKind": "ReplicaSet"}
			if node, runs := worker[loc]; runs {
				pod["node"], pod["phase"], pod["ready"] = node, "Running", true
				pod["containers"] = []any{map[string]any{"name": "main", "state": "running"}}
			} else {
				pod["node"], pod["phase"], pod["ready"], pod["unschedulable"], pod["schedulingMessage"] = nil, "Pending", false, true, NoFit
				e.waiting[objectKey(deployment)] = true
			}
			pods = append(pods, pod)
		}
	}
	report["pods"] = pods
}

// oneInEachLocation is each Deployment of e.Instances' manifests on main whose zone rule lets no location take two.
func (e *Env) oneInEachLocation() []map[string]any {
	var deployments []map[string]any
	for _, name := range e.Instances {
		for doc := range strings.SplitSeq(e.GitHub.RepoFiles(e.Repo())[rollout.ComponentFile(name)], "\n---\n") {
			// The definitions beside a Deployment are too large to decode at each report.
			if strings.Contains(doc, "kind: Deployment\n") && strings.Contains(doc, fmt.Sprintf("minDomains: %d\n", len(controlplane.Locations))) {
				deployments = append(deployments, testutil.Documents(e.T, []byte(doc))...)
			}
		}
	}
	return deployments
}

func objectKey(object map[string]any) string {
	metadata, _ := object["metadata"].(map[string]any)
	return fmt.Sprintf("%v/%v", metadata["namespace"], metadata["name"])
}

// readWaiting gives app the health Argo CD reads of it while a Deployment it applied waits for an instance: Progressing,
// or Degraded once PastDeadline says the wait outlasted the Deployment's progress deadline.
func (e *Env) readWaiting(app, object map[string]any) {
	if object["kind"] != "Deployment" || !e.waiting[fmt.Sprintf("%v/%v", object["namespace"], object["name"])] {
		return
	}
	object["health"], object["message"] = "Progressing", "Waiting for rollout to finish: 2 of 3 updated replicas are available..."
	if e.PastDeadline {
		object["health"], object["message"] = "Degraded", fmt.Sprintf("Deployment %q exceeded its progress deadline", object["name"])
	}
	app["health"] = object["health"]
}
