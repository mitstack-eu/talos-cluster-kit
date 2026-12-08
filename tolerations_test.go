package talosclusterkit

// Each pod the kit puts on control-plane nodes tolerates their NoSchedule taint, and each Job and CronJob the cordon too.

import (
	"bytes"
	"fmt"
	"net/netip"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/internal/redundanttest"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/talossecrets"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// controlPlaneRole is Talos's own label, so a chart value that types it out fails these tests once Talos changes it.
const controlPlaneRole = constants.LabelNodeRoleControlPlane

// cordonTaint is the taint Kubernetes puts on a cordoned node.
const cordonTaint = "node.kubernetes.io/unschedulable"

// runnerReportSource names what a runner cluster's node report adds to any other's, its watcher among it.
const runnerReportSource = "report with runners"

// sharedManifests is what renderedManifests renders once for the process and hands out only as copies.
var sharedManifests map[string][]byte

// renderedManifests is every manifest the kit renders, by the name of what renders it.
func renderedManifests(t *testing.T) map[string][]byte {
	t.Helper()
	if sharedManifests == nil {
		sharedManifests = renderManifests(t)
	}
	out := make(map[string][]byte, len(sharedManifests))
	for source, manifest := range sharedManifests {
		out[source] = bytes.Clone(manifest)
	}
	return out
}

func renderManifests(t *testing.T) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	addSet := func(prefix string, set components.Set) {
		for _, m := range slices.Concat(set.Served, set.Inline) {
			out[prefix+"/"+m.Name] = m.Bytes
		}
	}
	addSet("default", components.Default())
	runnerSet, err := components.Default().WithRunners(runnerInputs(), testutil.ToolsImage)
	require.NoError(t, err)
	addChanged("runners", components.Default(), runnerSet, out)
	hosting, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	addSet("hosting", hosting)
	harbor, err := components.HostingServed().Harbor(&components.HarborInputs{Host: "registry.example.com", Bucket: "registry-layers",
		Region: "nl-ams", Endpoint: "https://s3.storage.example.com", LeaseResource: "storage.registry-bucket"},
		"cluster-0a1b2c", testutil.ToolsImage, "https://platform.example.com")
	require.NoError(t, err)
	out["harbor"] = harbor[0].Bytes
	collector, err := components.LogCollector(testutil.LogExport(t))
	require.NoError(t, err)
	out["logs/"+collector.Name] = collector.Bytes
	telemetry, err := components.Default().TelemetryCollector(testutil.TelemetryExport(), "sub_0123456789ab")
	require.NoError(t, err)
	for _, m := range telemetry {
		out["telemetry/"+m.Name] = m.Bytes
	}
	coreDNS, err := components.CoreDNS([]string{"fsn1", "nbg1", "hel1"})
	require.NoError(t, err)
	out["coredns"] = coreDNS[0].Bytes
	reportManifests, err := report.Manifests(report.Inputs{URL: "https://api.mitstack.dev/v1/cluster-reports", SubscriptionID: "sub_0123456789ab",
		ToolsImage: testutil.ToolsImage, ProofScript: "echo report-proof\n"})
	require.NoError(t, err)
	out["report"] = reportManifests
	reportRunners := runnerInputs()
	runnerReport, err := report.Manifests(report.Inputs{URL: "https://api.mitstack.dev/v1/cluster-reports", SubscriptionID: "sub_0123456789ab",
		ToolsImage: testutil.ToolsImage, ProofScript: "echo report-proof\n", Runners: &reportRunners})
	require.NoError(t, err)
	out[runnerReportSource] = documentsBeyond(t, testutil.Documents(t, reportManifests), runnerReport)
	began := time.Date(2026, 11, 8, 9, 0, 0, 0, time.UTC)
	healthy := report.Read{At: began, Body: []byte(`{"etcd":{"members":[{"hostname":"shop-node-fsn1","healthy":true},{"hostname":"shop-node-nbg1","healthy":false},{"hostname":"shop-node-hel1","healthy":true}]}}`)}
	removeMember, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: "shop-node-nbg1", ToolsImage: testutil.ToolsImage, Report: healthy, StepStart: began, Guard: redundanttest.Guard})
	require.NoError(t, err)
	out["etcd remove-member"] = removeMember
	initJob, err := openbaoinit.Manifests(testutil.InitInputs(t))
	require.NoError(t, err)
	out["openbao init"] = initJob
	addControlPlane(t, out, began)
	return out
}

func runnerInputs() components.RunnerInputs {
	return components.RunnerInputs{Organization: "acme-org", Group: "mitstack-shared", ScaleSet: "mitstack-ci",
		RunnerImage: "ghcr.io/actions/actions-runner:2.338.2@sha256:6d0b2d80d80f143f77dcb676e50920100bbb547e39e883454d57f45ab8c31300",
		DindImage:   "docker.io/library/docker:29.10.0-dind@sha256:4bbc7223f81db790097c6dea42fb93e05b8fead4f0431fbe6ccaba6e8473201c",
		Room:        testutil.RunnerRoom(4, testutil.CPX32Room, testutil.CX43Room), LeaseResource: "github-runner-token"}
}

// addChanged adds each manifest of set that base does not hold byte for byte, which is what the runner services add or change.
func addChanged(prefix string, base, set components.Set, out map[string][]byte) {
	held := map[string]string{}
	for _, m := range slices.Concat(base.Served, base.Inline) {
		held[m.Name] = m.SHA256()
	}
	for _, m := range slices.Concat(set.Served, set.Inline) {
		if held[m.Name] != m.SHA256() {
			out[prefix+"/"+m.Name] = m.Bytes
		}
	}
}

// The shared set's two renderings of the control plane's credentials, named by the repository credential and telemetry each takes.
const (
	tokenAndLeaseCredentials = "control plane with the platform's token and a lease/mitstack-cluster-tokens"
	deployKeyCredentials     = "control plane with a deploy key and no lease/mitstack-cluster-tokens"
	runnerCredentials        = "control plane that runs runners/mitstack-runner-token"
)

// tokenAndLeasePlane is a plane that reads its repository with the platform's token and leases telemetry, under a
// gateway CA minted at now.
func tokenAndLeasePlane(t *testing.T, now time.Time) controlplane.Plane {
	t.Helper()
	ca, err := gateway.NewCA(now, time.Hour, []netip.Addr{netip.MustParseAddr("10.0.0.2")})
	require.NoError(t, err)
	return controlplane.Plane{Subscription: "sub_0123456789ab", PlatformURL: "https://api.mitstack.dev", RepoURL: "https://github.com/acme/cluster",
		ReportProofScript: "echo report-proof\n", GatewayCA: &ca, Telemetry: testutil.TelemetryExport()}
}

// The shared set's two renderings of the component rollout, named by the plane whose release it carries.
const (
	unhostedRollout = "rollout of the unhosted plane"
	hostingRollout  = "rollout of the hosting plane"
	// componentFile is the file the rollout commits in each component's directory.
	componentFile = "manifest.yaml"
)

// hostingPlaneSource names what only a plane that hosts OpenBao and saves snapshots to a bucket renders.
const hostingPlaneSource = "control plane that hosts OpenBao and saves snapshots"

// addControlPlane adds what the control plane renders beside its node report: the topology labeller, its credentials
// twice, since the template renders the token renewal only for the platform's token and the lease only for a lease
// resource, what only the hosting plane with a backup bucket renders, and the rollout of both releases, since only the
// hosting plane's carries OpenBao.
func addControlPlane(t *testing.T, out map[string][]byte, now time.Time) {
	t.Helper()
	unhosted := tokenAndLeasePlane(t, now)
	release, err := unhosted.Release(controlplane.State{})
	require.NoError(t, err)
	out["control plane/mitstack-node-topology"] = testutil.Manifest(t, "mitstack-node-topology", release.Components).Bytes
	out[tokenAndLeaseCredentials] = testutil.Manifest(t, "mitstack-cluster-tokens", release.Components).Bytes
	addRollout(t, out, unhostedRollout, release)
	runners := unhosted
	in := runnerInputs()
	runners.Runners = &in
	withRunners, err := runners.Release(controlplane.State{})
	require.NoError(t, err)
	out[runnerCredentials] = testutil.Manifest(t, "mitstack-runner-token", withRunners.Components).Bytes

	hosting := unhosted
	hosting.Hosting = &controlplane.Hosting{Repository: testutil.InitRepository}
	hosting.Telemetry = components.TelemetryExport{}
	hosting.Snapshots = components.SnapshotTarget{Bucket: "cluster-backups", Region: "nl-ams", Endpoint: "https://s3.storage.example.com",
		LeaseResource: "storage.backup-bucket"}
	// A hosting plane's Traefik publishes the ingress load balancer's address, so its release needs one.
	ingress := controlplane.State{LoadBalancers: map[controlplane.Role][]controlplane.LoadBalancer{
		controlplane.RoleIngress: {{Location: controlplane.GatewayLocation, PublicIPv4: "203.0.113.10"}}}}
	release, err = hosting.Release(ingress)
	require.NoError(t, err)
	out[deployKeyCredentials] = testutil.Manifest(t, "mitstack-cluster-tokens", release.Components).Bytes
	for _, name := range []string{talossecrets.Name, components.OpenBaoSetupName, components.SnapshotsName} {
		out[hostingPlaneSource+"/"+name] = testutil.Manifest(t, name, release.Components).Bytes
	}
	addRollout(t, out, hostingRollout, release)
}

// addRollout adds each file the rollout of release commits to the cluster repository, by its path under name, holding
// only the documents the rollout adds to those the release's components state, which the set holds already.
func addRollout(t *testing.T, out map[string][]byte, name string, release rollout.Release) {
	t.Helper()
	stated := map[string][]map[string]any{}
	for _, m := range release.Components {
		stated[rollout.ComponentsDir+"/"+m.Name+"/"+componentFile] = testutil.Documents(t, m.Bytes)
	}
	files, err := release.Files(testutil.InitRepository)
	require.NoError(t, err)

	for _, f := range files {
		out[name+"/"+f.Path] = documentsBeyond(t, stated[f.Path], f.Bytes)
	}
}

// documentsBeyond is each document of manifest that stated does not hold, as one manifest stream.
func documentsBeyond(t *testing.T, stated []map[string]any, manifest []byte) []byte {
	t.Helper()
	var added bytes.Buffer
	for _, doc := range testutil.Documents(t, manifest) {
		if slices.ContainsFunc(stated, func(own map[string]any) bool { return reflect.DeepEqual(own, doc) }) {
			continue
		}
		data, err := yaml.Marshal(doc)
		require.NoError(t, err)
		added.WriteString("---\n")
		added.Write(data)
	}
	return added.Bytes()
}

// podSpecs finds every pod spec in a document, as the map that holds its containers, by its path.
func podSpecs(node any, path string, found map[string]map[string]any) {
	switch n := node.(type) {
	case map[string]any:
		if _, ok := n["containers"]; ok {
			found[path] = n
		}
		for k, v := range n {
			podSpecs(v, path+"."+k, found)
		}
	case []any:
		for i, v := range n {
			podSpecs(v, fmt.Sprintf("%s[%d]", path, i), found)
		}
	}
}

func toleratesControlPlane(spec map[string]any) bool {
	tolerations, _ := spec["tolerations"].([]any)
	for _, raw := range tolerations {
		tol, _ := raw.(map[string]any)
		key, _ := tol["key"].(string)
		operator, _ := tol["operator"].(string)
		effect, _ := tol["effect"].(string)
		value, _ := tol["value"].(string)
		keyMatches := key == controlPlaneRole || (key == "" && operator == "Exists")
		valueMatches := operator == "Exists" || value == ""
		if keyMatches && valueMatches && (effect == "" || effect == "NoSchedule") {
			return true
		}
	}
	return false
}

func TestManifests_EveryPodThatSelectsControlPlaneNodesToleratesTheirNoScheduleTaint(t *testing.T) {
	var selecting []string

	for _, d := range renderedDocs(t) {
		found := map[string]map[string]any{}
		podSpecs(d.doc, "", found)
		for path, spec := range found {
			selector, _ := spec["nodeSelector"].(map[string]any)
			if _, ok := selector[controlPlaneRole]; !ok {
				continue
			}
			where := fmt.Sprintf("%s: %v %v%s", d.source, d.doc["kind"], testutil.Field(t, d.doc, "metadata", "name"), path)
			selecting = append(selecting, where)
			assert.True(t, toleratesControlPlane(spec),
				"%s selects control-plane nodes but tolerates no %s:NoSchedule, so it never schedules on a cluster that keeps apps on its workers", where, controlPlaneRole)
		}
	}

	assert.Contains(t, selecting, "report: CronJob mitstack-node-report.spec.jobTemplate.spec.template.spec", "the pods that select control-plane nodes")
	assert.Contains(t, selecting, "etcd remove-member: Job mitstack-etcd-remove-shop-node-nbg1.spec.template.spec", "the pods that select control-plane nodes")
	assert.Contains(t, selecting, "telemetry/mitstack-telemetry: Deployment mitstack-telemetry-cluster.spec.template.spec", "the pods that select control-plane nodes")
}

// neededBeforeTheFirstWorker are the workloads that lead to the first worker of a cluster whose autoscaler alone orders
// its workers: the enrolment and renewal of Argo CD's repository credential, the outside probe, whose reading of each
// gateway the release waits on, istiod, which ztunnel needs, and Argo CD, which applies the release that brings the autoscaler.
var neededBeforeTheFirstWorker = []string{"Job mitstack-enrolment", "CronJob mitstack-repository-token", "CronJob mitstack-mesh-probe", "Deployment istiod",
	"StatefulSet argocd-application-controller", "Deployment argocd-repo-server", "Deployment argocd-redis", "Job argocd-redis-secret-init",
	"Deployment argocd-server", "Deployment argocd-applicationset-controller", "Deployment argocd-notifications-controller"}

// prefersWorkers is whether spec's preferred node affinity favours a node without the control-plane label.
func prefersWorkers(spec map[string]any) bool {
	affinity, _ := spec["affinity"].(map[string]any)
	nodeAffinity, _ := affinity["nodeAffinity"].(map[string]any)
	preferred, _ := nodeAffinity["preferredDuringSchedulingIgnoredDuringExecution"].([]any)
	return slices.ContainsFunc(preferred, func(term any) bool {
		preference, _ := term.(map[string]any)["preference"].(map[string]any)
		expressions, _ := preference["matchExpressions"].([]any)
		return slices.ContainsFunc(expressions, func(e any) bool {
			return reflect.DeepEqual(e, map[string]any{"key": controlPlaneRole, "operator": "DoesNotExist"})
		})
	})
}

func TestManifests_EveryPodNeededBeforeTheFirstWorkerToleratesTheControlPlaneTaintAndPrefersAWorker(t *testing.T) {
	seen := map[string]bool{}

	for _, pod := range renderedPods(t) {
		if !slices.Contains(neededBeforeTheFirstWorker, workloadOf(pod)) {
			continue
		}
		seen[workloadOf(pod)] = true
		assert.True(t, toleratesControlPlane(pod.spec), "%s runs before a worker joins, so it must tolerate %s:NoSchedule", pod.where, controlPlaneRole)
		assert.True(t, prefersWorkers(pod.spec), "%s must prefer a node without %s, so it leaves the control plane once a worker joins", pod.where, controlPlaneRole)
	}

	for _, workload := range neededBeforeTheFirstWorker {
		assert.True(t, seen[workload], "%s is rendered", workload)
	}
}

func TestRelease_KeepsIstiodAndArgoCDOffTheControlPlaneUnlessTheAutoscalerAloneOrdersThePlanesWorkers(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	steady := tokenAndLeasePlane(t, now)
	steady.AppsOnWorkers, steady.WorkerAddresses = true, []string{"10.0.1.10"}
	autoscaled := tokenAndLeasePlane(t, now)
	autoscaled.AppsOnWorkers, autoscaled.IngressTargetsCloudPool = true, true
	autoscaled.Autoscaler = &components.AutoscalerPool{Min: 2, Max: 6, ServerTypes: []string{"cpx32"}, Locations: []string{"fsn1"}, IdleMinutes: 15}

	for name, tc := range map[string]struct {
		plane     controlplane.Plane
		tolerates bool
	}{
		"a plane with workers of its own": {steady, false},
		"a plane whose autoscaler alone orders its workers, which has no node but its control plane until Argo CD applies the release": {autoscaled, true},
	} {
		t.Run(name, func(t *testing.T) {
			release, err := tc.plane.Release(controlplane.State{Networks: []controlplane.Network{{ID: 1}}, Firewalls: []controlplane.Firewall{{ID: 2}}})
			require.NoError(t, err)
			var checked int
			for _, name := range []string{"istiod", "argocd"} {
				for _, doc := range testutil.Documents(t, testutil.Manifest(t, name, release.Components).Bytes) {
					found := map[string]map[string]any{}
					podSpecs(doc, "", found)
					for path, spec := range found {
						checked++
						assert.Equal(t, tc.tolerates, toleratesControlPlane(spec), "%v %v%s tolerates %s", doc["kind"], testutil.Field(t, doc, "metadata", "name"), path, controlPlaneRole)
					}
				}
			}
			assert.Equal(t, 8, checked, "istiod and Argo CD's seven workloads")
		})
	}
}

// toleratesCordon is whether spec lets the scheduler place its pod on a cordoned node.
func toleratesCordon(spec map[string]any) bool {
	tolerations, _ := spec["tolerations"].([]any)
	for _, raw := range tolerations {
		tol, _ := raw.(map[string]any)
		key, _ := tol["key"].(string)
		operator, _ := tol["operator"].(string)
		effect, _ := tol["effect"].(string)
		if (key == cordonTaint || key == "") && operator == "Exists" && (effect == "" || effect == "NoSchedule") {
			return true
		}
	}
	return false
}

// controlPlanePods is each rendered pod that selects control-plane nodes, by where it is rendered.
func controlPlanePods(t *testing.T) map[string]renderedPod {
	t.Helper()
	pods := map[string]renderedPod{}
	for _, pod := range renderedPods(t) {
		selector, _ := pod.spec["nodeSelector"].(map[string]any)
		if _, ok := selector[controlPlaneRole]; ok {
			pods[pod.where] = pod
		}
	}
	return pods
}

func TestManifests_EveryJobThatSelectsControlPlaneNodesRunsOnACordonedOneSoASoleControlPlaneNodeARolloutLeftCordonedStillReports(t *testing.T) {
	var batch []string

	for where, pod := range controlPlanePods(t) {
		if pod.kind != "Job" && pod.kind != "CronJob" {
			continue
		}
		batch = append(batch, where)
		assert.True(t, toleratesCordon(pod.spec),
			"%s selects control-plane nodes but tolerates no %s:NoSchedule, so nothing runs it while a sole control-plane node stays cordoned, as one does until a rollout that waits on the node report uncordons it", where, cordonTaint)
	}

	for _, want := range []string{
		"report: CronJob mitstack-node-report.spec.jobTemplate.spec.template.spec",
		"report: CronJob mitstack-security-scan.spec.jobTemplate.spec.template.spec",
		"control plane/mitstack-node-topology: CronJob mitstack-node-topology.spec.jobTemplate.spec.template.spec",
		"etcd remove-member: Job mitstack-etcd-remove-shop-node-nbg1.spec.template.spec",
		runnerCredentials + ": CronJob mitstack-runner-lease.spec.jobTemplate.spec.template.spec",
	} {
		assert.Contains(t, batch, want, "the Jobs and CronJobs that select control-plane nodes")
	}
}

func TestManifests_ALongRunningPodThatSelectsControlPlaneNodesWaitsForTheCordonToLiftSoADrainMovesItOffTheNodeTalosReboots(t *testing.T) {
	var longRunning []string

	for where, pod := range controlPlanePods(t) {
		if pod.kind == "Job" || pod.kind == "CronJob" || pod.kind == "DaemonSet" {
			continue
		}
		longRunning = append(longRunning, where)
		assert.False(t, toleratesCordon(pod.spec),
			"%s tolerates %s:NoSchedule, so the pod a drain evicts may be placed back on the node it empties, which Talos then reboots", where, cordonTaint)
	}

	assert.Contains(t, longRunning, runnerReportSource+": Deployment mitstack-node-report-watch.spec.template.spec", "the long-running pods that select control-plane nodes")
	assert.Contains(t, longRunning, "telemetry/mitstack-telemetry: Deployment mitstack-telemetry-cluster.spec.template.spec", "the long-running pods that select control-plane nodes")
}
