package watcher

import (
	"encoding/json"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// entry is the little of one object that the facts need, which the watcher keeps in the object's place.
type entry struct {
	namespace, name string
	// subscription is the one the object's label names.
	subscription string
	// value is what the fact of the object's kind says of it, and is nil for a kind no fact but its subscription's lists.
	value map[string]any
	// node is the node whose API server the pod is, and apiServer what its command says.
	node      string
	apiServer map[string]any
	// readings is what the node report last left, of the one ConfigMap that holds it.
	readings *reportReadings
}

// reportReadings is what only the node report can read, since a pod of its own reaches the parts that answer.
type reportReadings struct {
	MadeAt         time.Time       `json:"madeAt"`
	Etcd           json.RawMessage `json:"etcd"`
	IngressAnswers json.RawMessage `json:"ingressAnswers"`
	Gateways       json.RawMessage `json:"gateways"`
	Runners        json.RawMessage `json:"runners"`
	Nodes          []struct {
		Name           string          `json:"name"`
		BootID         string          `json:"bootID"`
		KubeletServing json.RawMessage `json:"kubeletServing"`
	} `json:"nodes"`
	CloudNativePG []struct {
		Namespace      string          `json:"namespace"`
		Kind           string          `json:"kind"`
		Name           string          `json:"name"`
		InstanceStatus json.RawMessage `json:"instanceStatus"`
	} `json:"cloudNativePG"`
}

// field is the value at path, and nil where a part of it is missing.
func field(object any, path ...string) any {
	for _, name := range path {
		members, _ := object.(map[string]any)
		object = members[name]
	}
	return object
}

func text(object any, path ...string) string {
	value, _ := field(object, path...).(string)
	return value
}

func list(object any, path ...string) []any {
	values, _ := field(object, path...).([]any)
	return values
}

// textOr is the text at path, and other where it is missing or empty.
func textOr(other, object any, path ...string) any {
	if value := text(object, path...); value != "" {
		return value
	}
	return other
}

// short is a controller's message without the logins it repeats, cut to 256 characters so a fact's size has a bound.
func short(message any) any {
	written, isText := message.(string)
	if !isText {
		return message
	}
	runes := []rune(without(credentials, written))
	return string(runes[:min(len(runes), 256)])
}

// condition is the first condition of a type, and nil while the object holds none.
func condition(object any, kind string) map[string]any {
	for _, held := range list(object, "status", "conditions") {
		if text(held, "type") == kind {
			return map[string]any{"status": field(held, "status"), "reason": field(held, "reason"), "message": short(field(held, "message"))}
		}
	}
	return nil
}

func ready(object any) bool {
	return slices.ContainsFunc(list(object, "status", "conditions"), func(held any) bool {
		return text(held, "type") == "Ready" && text(held, "status") == "True"
	})
}

func named(object *unstructured.Unstructured) map[string]any {
	return map[string]any{"namespace": object.GetNamespace(), "name": object.GetName()}
}

func ownedNamed(object *unstructured.Unstructured) map[string]any {
	value := named(object)
	value["kind"] = object.GetKind()
	value["subscription"] = textOr(nil, object.Object, "metadata", "labels", subscriptionLabel)
	return value
}

var talosRelease = regexp.MustCompile(`^Talos \(([^)]+)\)`)

// nodeValue leaves kubeletServing and apiServer null, which other objects say.
func nodeValue(object *unstructured.Unstructured) map[string]any {
	node, labels := object.Object, object.GetLabels()
	value := map[string]any{
		"name": object.GetName(), "ready": ready(node), "talosVersion": nil,
		"kubeletVersion": field(node, "status", "nodeInfo", "kubeletVersion"),
		"bootID":         textOr(nil, node, "status", "nodeInfo", "bootID"),
		"internalIP":     nil,
		"allocatable":    field(node, "status", "allocatable"),
		"zone":           field(node, "metadata", "labels", "topology.kubernetes.io/zone"),
		"region":         field(node, "metadata", "labels", "topology.kubernetes.io/region"),
		"unschedulable":  field(node, "spec", "unschedulable") == true,
		"machineConfig":  field(node, "metadata", "annotations", "mitstack.dev/machine-config"),

		"serverCreatedAt":  field(node, "metadata", "annotations", "mitstack.dev/server-created"),
		"verifiesKubelets": text(node, "metadata", "annotations", "mitstack.dev/verifies-kubelets") == "true",
		"kubeletServing":   nil, "apiServer": nil,
	}
	if release := talosRelease.FindStringSubmatch(text(node, "status", "nodeInfo", "osImage")); release != nil {
		value["talosVersion"] = release[1]
	}
	_, value["controlPlane"] = labels["node-role.kubernetes.io/control-plane"]
	addresses, taints, managers, extensions := []any{}, []any{}, []any{}, []any{}
	for _, held := range list(node, "status", "addresses") {
		addresses = append(addresses, map[string]any{"type": field(held, "type"), "address": field(held, "address")})
		if value["internalIP"] == nil && text(held, "type") == "InternalIP" {
			value["internalIP"] = field(held, "address")
		}
	}
	for _, taint := range list(node, "spec", "taints") {
		taints = append(taints, map[string]any{"key": field(taint, "key"), "value": field(taint, "value"), "effect": field(taint, "effect")})
	}
	for _, held := range list(node, "metadata", "managedFields") {
		if field(held, "fieldsV1", "f:metadata", "f:labels", "f:topology.kubernetes.io/zone") != nil {
			managers = append(managers, map[string]any{"manager": field(held, "manager"), "operation": field(held, "operation"), "time": field(held, "time")})
		}
	}
	for _, label := range slices.Sorted(maps.Keys(labels)) {
		if extension, is := strings.CutPrefix(label, "extensions.talos.dev/"); is {
			extensions = append(extensions, extension)
		}
	}
	value["addresses"], value["taints"], value["zoneLabelManagers"], value["extensions"] = addresses, taints, managers, extensions
	return value
}

// apiServerOf is the node whose API server the pod is, which the kubelet shows by a mirror pod, with the two arguments a
// reader judges that server's tokens and its calls to kubelets by.
func apiServerOf(pod *unstructured.Unstructured) (string, map[string]any) {
	node := text(pod.Object, "spec", "nodeName")
	if _, mirrored := pod.GetAnnotations()["kubernetes.io/config.mirror"]; !mirrored || pod.GetNamespace() != "kube-system" || node == "" {
		return "", nil
	}
	for _, container := range list(pod.Object, "spec", "containers") {
		if text(container, "name") != "kube-apiserver" {
			continue
		}
		arguments := slices.Concat(list(container, "command"), list(container, "args"))
		return node, map[string]any{
			"serviceAccountExtendTokenExpiration": flag(arguments, "--service-account-extend-token-expiration"),
			"kubeletCertificateAuthority":         flag(arguments, "--kubelet-certificate-authority") != nil,
		}
	}
	return "", nil
}

// flag is the last value the arguments give a flag, "true" for one without a value, and nil for none.
func flag(arguments []any, name string) any {
	var last any
	for _, held := range arguments {
		argument, _ := held.(string)
		given, value, valued := strings.Cut(argument, "=")
		if given != name {
			continue
		}
		if last = value; !valued {
			last = "true"
		}
	}
	return last
}

// restartsWatched are the DaemonSets whose containers carry their restarts, the ones the node report lists them for.
var restartsWatched = []string{"traefik/traefik", "istio-system/istio-cni-node", "istio-system/ztunnel"}

// podValue says nothing of what a container printed, which a terminated one's message can repeat.
func podValue(object *unstructured.Unstructured, runnersNamespace string) map[string]any {
	pod, value := object.Object, named(object)
	value["node"] = field(pod, "spec", "nodeName")
	value["phase"] = field(pod, "status", "phase")
	value["startedAt"] = field(pod, "status", "startTime")
	value["meshRedirection"] = field(pod, "metadata", "annotations", "ambient.istio.io/redirection")
	value["ownerKind"] = nil
	restarts, runner := false, false
	for _, owner := range list(pod, "metadata", "ownerReferences") {
		if field(owner, "controller") != true {
			continue
		}
		kind := text(owner, "kind")
		if value["ownerKind"] == nil {
			value["ownerKind"] = kind
		}
		switch kind {
		case "ReplicaSet", "StatefulSet":
			value["ready"] = ready(pod)
			if object.GetDeletionTimestamp() != nil {
				value["terminating"] = true
			}
		case "DaemonSet":
			restarts = slices.Contains(restartsWatched, object.GetNamespace()+"/"+text(owner, "name"))
		case "EphemeralRunner":
			runner = object.GetNamespace() == runnersNamespace
		}
	}
	containers := []any{}
	for _, held := range slices.Concat(list(pod, "status", "initContainerStatuses"), list(pod, "status", "containerStatuses")) {
		containers = append(containers, containerValue(held, restarts, runner))
	}
	value["containers"] = containers
	unscheduled := slices.IndexFunc(list(pod, "status", "conditions"), func(held any) bool {
		return text(held, "type") == "PodScheduled" && text(held, "status") == "False" && text(held, "reason") == "Unschedulable"
	})
	value["unschedulable"] = unscheduled >= 0
	if unscheduled >= 0 {
		value["schedulingMessage"] = short(field(list(pod, "status", "conditions")[unscheduled], "message"))
		value["placement"] = map[string]any{"nodeSelector": field(pod, "spec", "nodeSelector"), "tolerations": field(pod, "spec", "tolerations"),
			"nodeSelectorTerms": field(pod, "spec", "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms")}
		value["requests"] = map[string]any{"initContainers": requests(list(pod, "spec", "initContainers"), true), "containers": requests(list(pod, "spec", "containers"), false)}
	}
	return value
}

func containerValue(held any, restarts, runner bool) map[string]any {
	value := map[string]any{"name": field(held, "name"), "state": nil}
	waiting, terminated, running := field(held, "state", "waiting"), field(held, "state", "terminated"), field(held, "state", "running")
	switch {
	case waiting != nil:
		value["state"], value["reason"], value["message"] = "waiting", field(waiting, "reason"), short(field(waiting, "message"))
	case terminated != nil:
		value["state"], value["reason"] = "terminated", field(terminated, "reason")
	case running != nil:
		value["state"] = "running"
	}
	if restarts {
		value["restartCount"] = field(held, "restartCount")
		value["startedAt"] = textOr(field(terminated, "startedAt"), running, "startedAt")
	}
	if terminated == nil {
		terminated = field(held, "lastState", "terminated")
	}
	if code := field(terminated, "exitCode"); runner && code != nil && code != int64(0) && code != float64(0) {
		value["lastFailure"] = map[string]any{"exitCode": code, "reason": field(terminated, "reason"), "finishedAt": field(terminated, "finishedAt")}
	}
	return value
}

// requests is the CPU and memory each container asks, which the operator sums for a waiting pod as the scheduler does.
func requests(containers []any, init bool) []any {
	asked := []any{}
	for _, container := range containers {
		asks := map[string]any{}
		for _, resource := range []string{"cpu", "memory"} {
			if amount := field(container, "resources", "requests", resource); amount != nil {
				asks[resource] = amount
			}
		}
		value := map[string]any{"resources": map[string]any{"requests": asks}}
		if init {
			value["restartPolicy"] = field(container, "restartPolicy")
		}
		asked = append(asked, value)
	}
	return asked
}

// ingressValue cuts the class and no host, since Kubernetes bounds a host's length and no annotation's.
func ingressValue(object *unstructured.Unstructured) map[string]any {
	value := named(object)
	value["class"] = short(textOr(field(object.Object, "metadata", "annotations", "kubernetes.io/ingress.class"), object.Object, "spec", "ingressClassName"))
	hosts, addresses := []string{}, []any{}
	for _, rule := range list(object.Object, "spec", "rules") {
		if host := text(rule, "host"); host != "" {
			hosts = append(hosts, host)
		}
	}
	slices.Sort(hosts)
	value["hosts"] = slices.Compact(hosts)
	for _, held := range list(object.Object, "status", "loadBalancer", "ingress") {
		address := map[string]any{}
		for _, form := range []string{"ip", "hostname"} {
			if given := field(held, form); given != nil {
				address[form] = given
			}
		}
		addresses = append(addresses, address)
	}
	value["status"] = map[string]any{"loadBalancer": map[string]any{"ingress": addresses}}
	return value
}

func claimValue(object *unstructured.Unstructured) map[string]any {
	value := named(object)
	value["storageClass"] = field(object.Object, "spec", "storageClassName")
	value["phase"] = field(object.Object, "status", "phase")
	value["requestedSize"] = field(object.Object, "spec", "resources", "requests", "storage")
	value["capacity"] = field(object.Object, "status", "capacity", "storage")
	return value
}

// databaseClusterValue leaves instanceStatus null, which the node report reads from the instances themselves.
func databaseClusterValue(object *unstructured.Unstructured) map[string]any {
	value := ownedNamed(object)
	for _, member := range []string{"phase", "instances", "readyInstances", "currentPrimary"} {
		value[member] = field(object.Object, "status", member)
	}
	value["continuousArchiving"] = condition(object.Object, "ContinuousArchiving")
	value["lastBackup"] = condition(object.Object, "LastBackupSucceeded")
	value["instanceStatus"] = nil
	return value
}

func databaseObjectValue(object *unstructured.Unstructured) map[string]any {
	value := ownedNamed(object)
	value["applied"] = field(object.Object, "status", "applied")
	value["message"] = short(field(object.Object, "status", "message"))
	return value
}

// objectStoreValue is where a database's backup times are, since a Cluster that backs up through a plugin carries none.
func objectStoreValue(object *unstructured.Unstructured) map[string]any {
	value := ownedNamed(object)
	windows := map[string]any{}
	servers, _ := field(object.Object, "status", "serverRecoveryWindow").(map[string]any)
	for server, window := range servers {
		times := map[string]any{}
		for _, member := range []string{"firstRecoverabilityPoint", "lastSuccessfulBackupTime", "lastFailedBackupTime"} {
			times[member] = field(window, member)
		}
		windows[server] = times
	}
	value["recoveryWindows"] = windows
	return value
}

// applicationValue copies no manifest and takes the logins out of each message, so no Secret's contents leave the cluster.
func applicationValue(object *unstructured.Unstructured) map[string]any {
	status := field(object.Object, "status")
	value := map[string]any{
		"name": object.GetName(), "health": textOr("Unknown", status, "health", "status"), "sync": textOr("Unknown", status, "sync", "status"),
		"revision": field(status, "sync", "revision"), "operation": nil,
	}
	if sync := field(status, "operationState"); sync != nil {
		operation := map[string]any{"phase": field(sync, "phase"), "message": nil}
		if operation["phase"] != "Succeeded" {
			operation["message"] = short(field(sync, "message"))
		}
		value["operation"] = operation
	}
	// Argo CD can keep the health off the Application, and a reader must never take an unread health for none.
	healthRead := text(status, "resourceHealthSource") == ""
	applied := []any{}
	for _, held := range list(status, "resources") {
		part := map[string]any{"group": textOr("", held, "group"), "kind": field(held, "kind"), "namespace": field(held, "namespace"),
			"name": field(held, "name"), "sync": textOr("Unknown", held, "status")}
		if healthRead {
			health, message := field(held, "health", "status"), field(held, "health", "message")
			part["health"] = health
			// The kit's Argo CD reads a CronJob as Healthy after a failed run and says so in its message alone.
			failedRun := text(held, "kind") == "CronJob" && text(held, "health", "message") != ""
			if health != nil && (health != "Healthy" || failedRun) {
				part["message"] = short(message)
			}
		}
		applied = append(applied, part)
	}
	value["resources"] = applied
	return value
}
