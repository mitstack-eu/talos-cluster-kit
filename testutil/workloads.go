package testutil

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// Workload is the pod template of a Deployment, StatefulSet, DaemonSet, Job or CronJob, with the workload that holds it.
type Workload struct {
	Kind, Namespace, Name string
	// Account is the service account its pods run as, as namespace/name.
	Account string
	// Copies is how many pods the workload asks for, one when it names no replicas.
	Copies   int
	Template map[string]any
	// declared is the workload's own spec, which holds Template.
	declared map[string]any
}

func (w Workload) Spec() map[string]any {
	spec, _ := w.Template["spec"].(map[string]any)
	return spec
}

func (w Workload) PodLabels() map[string]any {
	metadata, _ := w.Template["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	return labels
}

func (w Workload) String() string { return fmt.Sprintf("%s %s/%s", w.Kind, w.Namespace, w.Name) }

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
		w.declared, _ = doc["spec"].(map[string]any)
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

// AssertRollsOutApart fails for each part of manifests that asks for three pods or more and may hold two of them in one
// zone once it has rolled out.
func AssertRollsOutApart(t *testing.T, manifests []components.Manifest) {
	t.Helper()
	judged := 0
	for _, m := range manifests {
		for _, w := range Workloads(t, Documents(t, m.Bytes)) {
			if w.Copies < 3 {
				continue
			}
			judged++
			t.Run(w.String(), func(t *testing.T) { assert.Empty(t, w.sharesAZone()) })
		}
	}
	assert.NotZero(t, judged, "the parts that ask for three pods")
}

// sharesAZone is why a rollout of the Deployment or StatefulSet w may end with two of its pods in one zone, and is empty
// for one that keeps them apart.
func (w Workload) sharesAZone() string {
	affinity, _ := w.Spec()["affinity"].(map[string]any)
	antiAffinity, _ := affinity["podAntiAffinity"].(map[string]any)
	if zoneRule(antiAffinity["requiredDuringSchedulingIgnoredDuringExecution"]) != nil {
		return ""
	}
	// A pod with a claim of its own returns to the node that holds its data, whatever the scheduler would choose.
	if claims, _ := w.declared["volumeClaimTemplates"].([]any); len(claims) > 0 {
		return ""
	}
	spread := zoneRule(w.Spec()["topologySpreadConstraints"])
	if spread["whenUnsatisfiable"] != "DoNotSchedule" || spread["maxSkew"] != 1 {
		return "no rule keeps its pods apart by zone"
	}
	selector, _ := spread["labelSelector"].(map[string]any)
	counted, _ := selector["matchLabels"].(map[string]any)
	for label, value := range counted {
		if w.PodLabels()[label] != value {
			return fmt.Sprintf("its zone rule counts pods labelled %s: %v, which its own are not", label, value)
		}
	}
	if len(counted) == 0 {
		return "its zone rule counts no label of its own pods"
	}
	// No surge is no help, since a Deployment may start a pod in the second before the one it replaces is told to stop.
	strategy, _ := w.declared["strategy"].(map[string]any)
	stopsFirst := w.Kind == "StatefulSet" || strategy["type"] == "Recreate"
	if keys, _ := spread["matchLabelKeys"].([]any); stopsFirst || slices.Contains(keys, any("pod-template-hash")) {
		return ""
	}
	return "its rollout starts a pod while the old ones it replaces still count toward their zones"
}

// AssertWaitsForALostZone fails for each part of manifests that asks for three instances or more, a database cluster among
// them, and lets the instance of a zone that has lost its nodes start beside another, where it would stay.
func AssertWaitsForALostZone(t *testing.T, manifests []components.Manifest) {
	t.Helper()
	provisioned := map[any]bool{nil: true}
	for _, m := range manifests {
		for _, class := range Kind(Documents(t, m.Bytes), "StorageClass") {
			provisioned[Field(t, class, "metadata", "name")] = class["provisioner"] != "kubernetes.io/no-provisioner"
		}
	}
	judged := 0
	for _, m := range manifests {
		docs := Documents(t, m.Bytes)
		pods := map[string]map[string]any{}
		for _, w := range Workloads(t, docs) {
			claims, _ := w.declared["volumeClaimTemplates"].([]any)
			// A claim whose class none of manifests provisions binds only a volume made beforehand, which stays on its node.
			keepsNode := slices.ContainsFunc(claims, func(claim any) bool {
				return !provisioned[Field(t, claim, "spec").(map[string]any)["storageClassName"]]
			})
			if w.Copies >= 3 && !keepsNode {
				pods[w.String()] = w.Spec()
			}
		}
		for _, doc := range Kind(docs, "Cluster") {
			spec, _ := doc["spec"].(map[string]any)
			if instances, _ := spec["instances"].(int); instances >= 3 {
				pods[RefOf(t, doc).String()] = spec
			}
		}
		for name, spec := range pods {
			judged++
			t.Run(name, func(t *testing.T) {
				affinity, _ := spec["affinity"].(map[string]any)
				antiAffinity, _ := affinity["podAntiAffinity"].(map[string]any)
				if zoneRule(antiAffinity["requiredDuringSchedulingIgnoredDuringExecution"]) != nil {
					return
				}
				assert.Equal(t, 3, zoneRule(spec["topologySpreadConstraints"])["minDomains"], "the zones its rule counts, whether or not each has a node")
			})
		}
	}
	assert.NotZero(t, judged, "the parts that ask for three instances")
}

// AssertPausesBehindAService fails for each Deployment and StatefulSet of manifests whose pods a Service selects and that
// stops the moment it is told to or loses time to stop by its pause, and for each no Service selects that waits for
// requests it never gets. It reads the time a part is made with from the manifest's file under kit, the kit's root.
func AssertPausesBehindAService(t *testing.T, kit string, manifests []components.Manifest) {
	t.Helper()
	var docs []map[string]any
	for _, m := range manifests {
		docs = append(docs, Documents(t, m.Bytes)...)
	}
	behind := 0
	for _, m := range manifests {
		for _, w := range Workloads(t, Documents(t, m.Bytes)) {
			if w.Kind != "Deployment" && w.Kind != "StatefulSet" {
				continue
			}
			if !slices.ContainsFunc(docs, w.takesRequestsOf) {
				t.Run(w.String(), func(t *testing.T) { assert.False(t, w.pauses(t, 30), "it pauses, and no Service selects its pods") })
				continue
			}
			behind++
			t.Run(w.String(), func(t *testing.T) {
				made, err := os.ReadFile(filepath.Join(kit, m.Path))
				require.NoError(t, err)
				assert.True(t, w.pauses(t, w.graceIn(t, string(made))), "a Service selects its pods, and they pause")
			})
		}
	}
	assert.NotZero(t, behind, "the parts behind a Service")
}

var graceLine = regexp.MustCompile(`(?m)^ {6}terminationGracePeriodSeconds: (\d+)$`)

// graceIn is the seconds the pods of w get to stop in manifest, a file that may be a template, which are Kubernetes' 30
// where it names none.
func (w Workload) graceIn(t *testing.T, manifest string) int {
	t.Helper()
	declares := regexp.MustCompile(`(?m)^  name: "?` + regexp.QuoteMeta(w.Name) + `"?$`)
	for _, doc := range strings.Split(manifest, "\n---") {
		if !strings.Contains(doc, "\nkind: "+w.Kind+"\n") || !declares.MatchString(doc) {
			continue
		}
		if line := graceLine.FindStringSubmatch(doc); line != nil {
			seconds, err := strconv.Atoi(line[1])
			require.NoError(t, err)
			return seconds
		}
	}
	return 30
}

// takesRequestsOf is whether doc is a Service that selects the pods of w.
func (w Workload) takesRequestsOf(doc map[string]any) bool {
	metadata, _ := doc["metadata"].(map[string]any)
	spec, _ := doc["spec"].(map[string]any)
	selector, _ := spec["selector"].(map[string]any)
	if doc["kind"] != "Service" || metadata["namespace"] != w.Namespace || len(selector) == 0 {
		return false
	}
	labels := w.PodLabels()
	for key, value := range selector {
		if labels[key] != value {
			return false
		}
	}
	return true
}

// pauses is whether the pods of w keep serving for ten seconds once told to stop, on top of the grace seconds they are
// made with, or run a command of their own before they stop.
func (w Workload) pauses(t *testing.T, grace int) bool {
	t.Helper()
	containers, _ := w.Spec()["containers"].([]any)
	sleeping := 0
	for _, raw := range containers {
		container, _ := raw.(map[string]any)
		lifecycle, _ := container["lifecycle"].(map[string]any)
		preStop, _ := lifecycle["preStop"].(map[string]any)
		if preStop["exec"] != nil {
			return true
		}
		if sleep, _ := preStop["sleep"].(map[string]any); sleep["seconds"] == 10 {
			sleeping++
		}
	}
	if sleeping == 0 {
		return false
	}
	assert.Len(t, containers, sleeping, "the containers that pause")
	assert.Equal(t, grace+10, w.Spec()["terminationGracePeriodSeconds"], "the seconds a pod gets to stop, its own and the pause's")
	return true
}

// zoneRule is the one of rules, spread constraints or anti-affinity terms, that keeps pods apart by zone, or nil.
func zoneRule(rules any) map[string]any {
	listed, _ := rules.([]any)
	for _, raw := range listed {
		if rule, _ := raw.(map[string]any); rule["topologyKey"] == "topology.kubernetes.io/zone" {
			return rule
		}
	}
	return nil
}

// RunsOnControlPlane needs both the selector and the toleration, since the selector alone leaves the pod refused by
// the control plane's NoSchedule taint.
func RunsOnControlPlane(spec map[string]any) bool {
	selector, _ := spec["nodeSelector"].(map[string]any)
	_, selects := selector[constants.LabelNodeRoleControlPlane]
	return selects && ToleratesControlPlane(spec)
}
