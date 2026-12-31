package watcher

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	corev1 "k8s.io/api/core/v1"
)

const (
	// leavingTaint is what the cluster autoscaler puts on a node it is about to remove.
	leavingTaint = "ToBeDeletedByClusterAutoscaler"
	// joinWindow is how soon after a node's creation its first not-ready condition is written.
	joinWindow = time.Minute
)

var pressures = map[corev1.NodeConditionType]string{
	corev1.NodeDiskPressure:       "short of disk space",
	corev1.NodeMemoryPressure:     "short of memory",
	corev1.NodePIDPressure:        "short of process ids",
	corev1.NodeNetworkUnavailable: "without a network",
}

func readiness(node *corev1.Node) corev1.NodeCondition {
	at := slices.IndexFunc(node.Status.Conditions, func(c corev1.NodeCondition) bool { return c.Type == corev1.NodeReady })
	if at < 0 {
		return corev1.NodeCondition{Status: corev1.ConditionUnknown, LastTransitionTime: node.CreationTimestamp}
	}
	return node.Status.Conditions[at]
}

func isReady(node *corev1.Node) bool { return readiness(node).Status == corev1.ConditionTrue }

func lostNodes(nodes []*corev1.Node) map[string]bool {
	lost := map[string]bool{}
	for _, node := range nodes {
		lost[node.Name] = !isReady(node)
	}
	return lost
}

// counts is whether the cluster relies on node, which it does not before the node was ready once and while the autoscaler removes it.
func counts(node *corev1.Node) bool {
	leaving := slices.ContainsFunc(node.Spec.Taints, func(taint corev1.Taint) bool { return taint.Key == leavingTaint })
	neverReady := !isReady(node) && !readiness(node).LastTransitionTime.After(node.CreationTimestamp.Add(joinWindow))
	return !leaving && !neverReady && node.DeletionTimestamp == nil
}

func judgeNodes(nodes []*corev1.Node) []verdict {
	var counted, lost []string
	short := map[string][]string{}
	for _, node := range nodes {
		if !counts(node) {
			continue
		}
		counted = append(counted, node.Name)
		if !isReady(node) {
			lost = append(lost, node.Name)
			continue
		}
		for _, condition := range node.Status.Conditions {
			if of := pressures[condition.Type]; of != "" && condition.Status == corev1.ConditionTrue {
				short[of] = append(short[of], node.Name)
			}
		}
	}
	if len(lost) > 0 && len(lost) == len(counted) {
		reason := fmt.Sprintf("None of the %d nodes is ready", len(lost))
		if len(lost) == 1 {
			reason = "The only node is not ready"
		}
		return []verdict{{state: contract.StateDown, reason: reason}}
	}
	var verdicts []verdict
	degraded := func(names []string, what string) {
		if len(names) > 0 {
			verdicts = append(verdicts, verdict{state: contract.StateDegraded,
				reason: share(len(names), len(counted), "nodes") + " " + what + ": " + strings.Join(names, ", ")})
		}
	}
	degraded(lost, "not ready")
	for _, pressure := range []corev1.NodeConditionType{corev1.NodeDiskPressure, corev1.NodeMemoryPressure, corev1.NodePIDPressure, corev1.NodeNetworkUnavailable} {
		degraded(short[pressures[pressure]], pressures[pressure])
	}
	return verdicts
}
