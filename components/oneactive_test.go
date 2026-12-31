package components_test

// The programs of which one instance alone may act: three instances take turns under a Lease, and Argo CD's application
// controller moves to another zone by itself.

import (
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	copiedLeaseCommand    = "/run-with-lease/run-with-lease"
	installedLeaseCommand = "/usr/local/bin/run-with-lease"
	leaseHealthPort       = 8099
)

// leased is a container that runs its program under a Lease of its pod's namespace.
type leased struct{ container, lease, command string }

type standby struct {
	manifest, namespace, deployment string
	containers                      []leased
}

var (
	provisionerStandby = standby{"local-path-provisioner", "local-path-storage", "local-path-provisioner", []leased{{"local-path-provisioner", "local-path-provisioner",
		copiedLeaseCommand + " --lease local-path-storage/local-path-provisioner --health 8099 --program http://127.0.0.1:8080 -- local-path-provisioner start"}}}
	sealedSecretsStandby = standby{"sealed-secrets", "kube-system", "sealed-secrets-controller", []leased{{"controller", "sealed-secrets-controller",
		copiedLeaseCommand + " --lease kube-system/sealed-secrets-controller --health 8099 --program http://127.0.0.1:8080 --forward 8080,8081 -- controller"}}}
	autoscalerStandby = standby{components.AutoscalerName, components.AutoscalerNamespace, components.AutoscalerName, []leased{
		{"labeller", "cluster-autoscaler-labeller", installedLeaseCommand + " --lease kube-system/cluster-autoscaler-labeller -- bash "},
		{"retirer", "cluster-autoscaler-retirer", installedLeaseCommand + " --lease kube-system/cluster-autoscaler-retirer -- bash "},
		{"ranker", "cluster-autoscaler-ranker", installedLeaseCommand + " --lease kube-system/cluster-autoscaler-ranker -- bash "},
	}}
	policyWriterStandby = standby{nodeReportName, "mitstack-node", components.EgressPolicyWriter, []leased{{"egress-policy", "mitstack-egress-policy",
		installedLeaseCommand + " --lease mitstack-node/mitstack-egress-policy -- egress-report follow"}}}
	pushListenerStandby = standby{report.PushListener, "mitstack-node", report.PushListener, []leased{{"push-listener", report.PushListener,
		installedLeaseCommand + " --lease mitstack-node/mitstack-push-listener -- push-listener"}}}
)

const nodeReportName = "mitstack-node-report"

func reportInputs(guard *report.EgressGuardInputs) report.Inputs {
	return report.Inputs{URL: "https://platform.example.com/reports", ListsURL: "https://platform.example.com/lists",
		SubscriptionID: "sub_0123456789ab", Resource: "example.cluster", ToolsImage: testutil.ToolsImage, ProofScript: "exit 1", EgressGuard: guard}
}

// nodeReport is the manifest of the node report, beside the egress guard's policy writer where guard is given.
func nodeReport(t *testing.T, guard *report.EgressGuardInputs) components.Manifest {
	t.Helper()
	rendered, err := report.Manifests(reportInputs(guard))
	require.NoError(t, err)
	return components.Manifest{Name: nodeReportName, Path: "report/report.yaml", Bytes: rendered}
}

func pushListener(t *testing.T) components.Manifest {
	t.Helper()
	rendered, err := report.PushListenerManifests(reportInputs(nil))
	require.NoError(t, err)
	return components.Manifest{Name: report.PushListener, Path: "report/push-listener.yaml", Bytes: rendered}
}

var guardInputs = report.EgressGuardInputs{Origin: "https://platform.example.com", Fixed: []netip.Prefix{netip.MustParsePrefix("10.244.0.0/16")}}

func oneActive(t *testing.T, set components.Set, pods, controlPlane []string, beside ...components.Manifest) []components.Manifest {
	t.Helper()
	set, beside, err := set.OneActiveAcrossZones(pods, controlPlane, beside, testutil.ToolsImage)
	require.NoError(t, err)
	return slices.Concat(set.Served, set.Inline, beside)
}

func TestOneActiveAcrossZones_RunsAnInstanceInEachOfThreeZonesOfWhichTheLeaseHolderAloneRunsItsProgram(t *testing.T) {
	hosted := components.HostingServed()
	scaled, scaler := autoscalerManifests(t, components.Default(), autoscalerInputs())
	scaler = append(scaler, nodeReport(t, &guardInputs), pushListener(t))
	for _, tc := range []struct {
		name           string
		built, got     []components.Manifest
		standbys       []standby
		onControlPlane bool
	}{
		{"the parts on the workers of a cluster whose control plane sits in one zone", hosted.Served, oneActive(t, hosted, threeZones, threeZones[:1]),
			[]standby{provisionerStandby, sealedSecretsStandby}, false},
		{"the parts on the control plane of a cluster whose workers sit in one zone", scaler, oneActive(t, scaled, threeZones[:1], threeZones, scaler...),
			[]standby{autoscalerStandby, sealedSecretsStandby, policyWriterStandby, pushListenerStandby}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, s := range tc.standbys {
				manifest := testutil.Manifest(t, s.manifest, tc.got)
				before := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, s.manifest, tc.built).Bytes), "Deployment", s.deployment)
				docs := testutil.Documents(t, manifest.Bytes)
				after := testutil.Named(t, docs, "Deployment", s.deployment)
				selector := testutil.Field(t, before, "spec", "selector")

				assert.Equal(t, 3, testutil.Field(t, after, "spec", "replicas"), "the instances of %s", s.deployment)
				assert.Equal(t, stoppingFirst(2), testutil.Field(t, after, "spec", "strategy"), "the rollout of %s", s.deployment)
				assert.Contains(t, testutil.Field(t, after, "spec", "template", "spec", "topologySpreadConstraints"), map[string]any{
					"maxSkew": 1, "minDomains": 3, "topologyKey": components.ZoneLabel, "whenUnsatisfiable": "DoNotSchedule", "nodeTaintsPolicy": "Honor", "labelSelector": selector,
					"matchLabelKeys": []any{"pod-template-hash"}},
					"the rule that keeps two instances of one release of %s out of one zone", s.deployment)
				assert.Equal(t, map[string]any{"maxUnavailable": 2, "selector": selector},
					testutil.Named(t, docs, "PodDisruptionBudget", s.deployment)["spec"], "the disruption budget of %s", s.deployment)
				recorded := []components.ZoneSpread{{Namespace: s.namespace, Deployment: s.deployment, Zones: threeZones}}
				if tc.onControlPlane {
					placedOnTheControlPlaneOnly(t, docs, s.deployment)
					recorded = nil
				}
				assert.Equal(t, recorded, manifest.Spread, "the zones the node rollout may find an instance of %s waiting for", s.deployment)
				assertLeased(t, s, before, after)
				assertOwnLeasesOnly(t, docs, s, after)
			}
		})
	}
}

// assertLeased checks that each container s names runs the program before ran under its Lease, and every other as before.
func assertLeased(t *testing.T, s standby, before, after map[string]any) {
	t.Helper()
	path := []string{"spec", "template", "spec", "containers"}
	for _, container := range testutil.Field(t, before, path...).([]any) {
		name := container.(map[string]any)["name"].(string)
		was, is := testutil.Item(t, before, name, path...), testutil.Item(t, after, name, path...)
		i := slices.IndexFunc(s.containers, func(l leased) bool { return l.container == name })
		if i < 0 {
			assert.Equal(t, was, is, "the container %s, which elects its own leader", name)
			continue
		}
		command := joined(t, is["command"])
		assert.True(t, strings.HasPrefix(command, s.containers[i].command), "%s runs %q, want it to start %q", name, command, s.containers[i].command)
		_, program, _ := strings.Cut(command, " -- ")
		assert.Equal(t, joined(t, was["command"]), program, "the program %s runs once it holds the Lease", name)
		for _, field := range []string{"args", "image", "ports", "resources", "securityContext"} {
			assert.Equal(t, was[field], is[field], "the %s of %s as built", field, name)
		}
		for variable, field := range map[string]string{"POD_NAME": "metadata.name", "POD_IP": "status.podIP"} {
			assert.Contains(t, is["env"], map[string]any{"name": variable, "valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": field}}},
				"%s tells its instances apart by the pod", name)
		}
		for _, probe := range []string{"startupProbe", "livenessProbe", "readinessProbe"} {
			if was[probe] == nil {
				assert.Nil(t, is[probe], "the %s of %s", probe, name)
				continue
			}
			assert.Equal(t, leaseHealthPort, testutil.Field(t, is, probe, "httpGet", "port"), "the %s of %s asks the lease command, so a waiting instance reads well", probe, name)
			assert.Equal(t, testutil.Field(t, was, probe, "httpGet", "path"), testutil.Field(t, is, probe, "httpGet", "path"), "the path the %s of %s asks", probe, name)
		}
		if strings.HasPrefix(command, copiedLeaseCommand) {
			assertCopiesTheLeaseCommand(t, after, is)
		}
	}
}

// assertCopiesTheLeaseCommand checks that the pod of workload copies the lease command from the tools image into the
// volume container runs it from.
func assertCopiesTheLeaseCommand(t *testing.T, workload, container map[string]any) {
	t.Helper()
	pod := testutil.Field(t, workload, "spec", "template", "spec")
	copier := testutil.Item(t, pod, "run-with-lease", "initContainers")
	assert.Equal(t, testutil.ToolsImage, copier["image"], "the image that carries the lease command")
	assert.Equal(t, "cp "+installedLeaseCommand+" "+copiedLeaseCommand, joined(t, copier["command"]))
	assert.Contains(t, copier["volumeMounts"], map[string]any{"name": "run-with-lease", "mountPath": "/run-with-lease"})
	assert.Contains(t, container["volumeMounts"], map[string]any{"name": "run-with-lease", "mountPath": "/run-with-lease", "readOnly": true})
	assert.NotNil(t, testutil.Item(t, pod, "run-with-lease", "volumes")["emptyDir"], "the volume the command is copied into")
	assert.NotEmpty(t, testutil.Field(t, copier, "resources", "limits", "memory"), "the memory limit the kit's admission policy asks of each container")
	security := testutil.Field(t, copier, "securityContext").(map[string]any)
	assert.Equal(t, []any{true, false, true}, []any{security["runAsNonRoot"], security["allowPrivilegeEscalation"], security["readOnlyRootFilesystem"]}, "the copier's rights")
}

func assertOwnLeasesOnly(t *testing.T, docs []map[string]any, s standby, workload map[string]any) {
	t.Helper()
	var leases []any
	for _, c := range s.containers {
		leases = append(leases, c.lease)
	}
	name := s.deployment + "-lease"
	role, binding := testutil.Named(t, docs, "Role", name), testutil.Named(t, docs, "RoleBinding", name)
	assert.Equal(t, []any{
		map[string]any{"apiGroups": []any{"coordination.k8s.io"}, "resources": []any{"leases"}, "verbs": []any{"create"}},
		map[string]any{"apiGroups": []any{"coordination.k8s.io"}, "resources": []any{"leases"}, "resourceNames": leases, "verbs": []any{"get", "update"}},
	}, role["rules"], "the rights over Leases of %s", s.deployment)
	assert.Equal(t, []any{s.namespace, s.namespace}, []any{testutil.Field(t, role, "metadata", "namespace"), testutil.Field(t, binding, "metadata", "namespace")})
	assert.Equal(t, map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": name}, binding["roleRef"])
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "namespace": s.namespace,
		"name": testutil.Field(t, workload, "spec", "template", "spec", "serviceAccountName")}}, binding["subjects"])
}

func joined(t *testing.T, list any) string {
	t.Helper()
	items, ok := list.([]any)
	require.True(t, ok, "%v is a list", list)
	words := make([]string, len(items))
	for i, item := range items {
		words[i] = item.(string)
	}
	return strings.Join(words, " ")
}

func TestOneActiveAcrossZones_LeavesAPartOfOneZoneAsBuilt(t *testing.T) {
	scaled, scaler := autoscalerManifests(t, components.HostingServed(), autoscalerInputs())
	scaler = append(scaler, nodeReport(t, &guardInputs), pushListener(t))
	one := []string{"fsn1"}

	got := oneActive(t, scaled, one, one, scaler...)

	for _, name := range []string{"local-path-provisioner", "sealed-secrets", components.AutoscalerName, nodeReportName, report.PushListener} {
		assert.Equal(t, testutil.Manifest(t, name, scaled.Served, scaler), testutil.Manifest(t, name, got), "the %s manifest", name)
	}
}

func TestOneActiveAcrossZones_LeavesTheNodeReportOfAClusterWithoutAnEgressGuardAsBuilt(t *testing.T) {
	built := nodeReport(t, nil)

	got := oneActive(t, components.Default(), threeZones, threeZones, built)

	assert.Equal(t, built, testutil.Manifest(t, nodeReportName, got))
}

func TestOneActiveAcrossZones_ArgoCDsControllerMovesToAnotherZoneAndNeverRunsBesideAnother(t *testing.T) {
	const controller = "argocd-application-controller"
	isolating, err := components.Default().SecretReadersOnControlPlane()
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		set   components.Set
		zones []string
	}{
		{"a cluster of three zones", components.Default(), threeZones},
		{"a cluster of one zone, so a zone added later swaps no controller", components.Default(), threeZones[:1]},
		{"a cluster that keeps each reader of Secrets on its control plane", isolating, threeZones},
	} {
		t.Run(tc.name, func(t *testing.T) {
			built := testutil.Documents(t, testutil.Manifest(t, "argocd", tc.set.Served).Bytes)
			docs := testutil.Documents(t, testutil.Manifest(t, "argocd", oneActive(t, tc.set, tc.zones, tc.zones)).Bytes)

			chart := testutil.Named(t, built, "StatefulSet", controller)
			stopped := testutil.DeepCopy(chart)
			stopped["spec"].(map[string]any)["replicas"] = 0
			assert.Equal(t, stopped, testutil.Named(t, docs, "StatefulSet", controller), "the chart's StatefulSet, whose pod is never replaced while its node does not answer")

			moving := testutil.Named(t, docs, "Deployment", controller)
			assert.Equal(t, chart["metadata"], moving["metadata"])
			assert.Equal(t, testutil.Field(t, chart, "spec", "selector"), testutil.Field(t, moving, "spec", "selector"), "the pods the chart's Service and network policies name")
			assert.Equal(t, testutil.Field(t, chart, "spec", "template", "metadata"), testutil.Field(t, moving, "spec", "template", "metadata"))
			assert.Equal(t, 1, testutil.Field(t, moving, "spec", "replicas"))
			assert.NotContains(t, moving["spec"], "strategy", "the default rollout starts the new pod first, which waits for the Lease")
			assert.NotContains(t, moving["spec"], "serviceName", "a field of a StatefulSet alone")
			pod, before := testutil.Field(t, moving, "spec", "template", "spec").(map[string]any), testutil.Field(t, chart, "spec", "template", "spec").(map[string]any)
			assert.Equal(t, slices.Concat(before["tolerations"].([]any), leavesALostNodeSoon), pod["tolerations"])
			assert.Equal(t, []any{before["affinity"], before["nodeSelector"], before["serviceAccountName"]},
				[]any{pod["affinity"], pod["nodeSelector"], pod["serviceAccountName"]}, "where the pod runs and as whom")

			was, is := testutil.Item(t, chart, "application-controller", "spec", "template", "spec", "containers"), testutil.Item(t, pod, "application-controller", "containers")
			assert.Equal(t, copiedLeaseCommand+" --lease argocd/"+controller+" --health 8099 --program http://127.0.0.1:8082 --replaces "+controller+"-0 -- /usr/bin/tini --",
				joined(t, is["command"]), "the image's own entrypoint under the Lease, once the pod of the StatefulSet, which takes no Lease, is gone")
			assert.Equal(t, was["args"], is["args"])
			assert.Equal(t, leaseHealthPort, testutil.Field(t, is, "readinessProbe", "httpGet", "port"))
			assert.Subset(t, is["env"], was["env"], "the settings of the chart")
			assertCopiesTheLeaseCommand(t, moving, is)

			notifier := testutil.Named(t, docs, "Deployment", "argocd-notifications-controller")
			assert.Subset(t, testutil.Field(t, notifier, "spec", "template", "spec", "tolerations"), leavesALostNodeSoon, "the notifications controller starts in another zone as soon")
			assert.Equal(t, 1, testutil.Field(t, notifier, "spec", "replicas"))
		})
	}
}

// leavesALostNodeSoon are the tolerations of a pod that leaves a silent node after 30 seconds, not the default 300.
var leavesALostNodeSoon = []any{
	map[string]any{"key": "node.kubernetes.io/not-ready", "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 30},
	map[string]any{"key": "node.kubernetes.io/unreachable", "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 30},
}

func TestOneActiveAcrossZones_RefusesASetWhosePartItCannotFindAndNamesIt(t *testing.T) {
	replaced := func(manifest, old, renamed string) components.Set {
		set := components.HostingServed()
		set.Served = slices.Clone(set.Served)
		i := slices.IndexFunc(set.Served, func(m components.Manifest) bool { return m.Name == manifest })
		require.GreaterOrEqual(t, i, 0)
		changed := strings.ReplaceAll(string(set.Served[i].Bytes), old, renamed)
		require.NotEqual(t, string(set.Served[i].Bytes), changed)
		set.Served[i].Bytes = []byte(changed)
		return set
	}
	without := components.HostingServed()
	without.Served = slices.DeleteFunc(slices.Clone(without.Served), func(m components.Manifest) bool { return m.Name == "argocd" })
	for name, tc := range map[string]struct {
		set  components.Set
		says string
	}{
		"no Argo CD":                             {without, "argocd"},
		"no StatefulSet":                         {replaced("argocd", "kind: StatefulSet", "kind: ReplicaSet"), "argocd-application-controller"},
		"no container of the name":               {replaced("local-path-provisioner", "        - name: local-path-provisioner\n", "        - name: another\n"), "local-path-provisioner"},
		"a container whose program is not named": {replaced("sealed-secrets", "          command:\n            - controller\n", ""), "controller"},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := tc.set.OneActiveAcrossZones([]string{"fsn1", "nbg1"}, []string{"fsn1"}, nil, testutil.ToolsImage)

			require.ErrorContains(t, err, tc.says)
		})
	}
}
