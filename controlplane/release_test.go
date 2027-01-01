package controlplane_test

// The release a running cluster takes through its repository is the set its build applied, but for what holds its keys, its controllers' spread over the zones and istiod's copies.

import (
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/internal/redundanttest"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// buildOnly are the manifests a build applies and no upgrade carries: the hosting set's keys, sealed keys, the volumes
// named for its nodes and OpenBao's init, which only an install's keys render, and the cluster's own Application,
// through which the carriage runs.
var buildOnly = []string{
	"mitstack-openbao-seal-key", "mitstack-sealed-secrets-key", "mitstack-openbao-deploy-key", "mitstack-cluster-repository",
	"mitstack-openbao-storage", "mitstack-openbao-init", "mitstack-cluster-application",
}

func manifestNames(manifests []components.Manifest) []string {
	out := make([]string, 0, len(manifests))
	for _, m := range manifests {
		out = append(out, m.Name)
	}
	return out
}

// withLoadBalancers takes the plane as far as its load balancers, the last of them serving.
func (h *harness) withLoadBalancers() {
	h.t.Helper()
	last := controlplane.Locations[len(controlplane.Locations)-1]
	for range 40 {
		if lb, ok := h.read().LoadBalancerIn(controlplane.RoleIngress, last); ok && len(lb.Services) == 2 {
			return
		}
		require.NoError(h.t, h.ensure())
	}
	h.t.Fatalf("the plane finished no ingress load balancer in %s", last)
}

func (h *harness) releaseOf(plane controlplane.Plane) rollout.Release {
	h.t.Helper()
	release, err := plane.Release(h.read())
	require.NoError(h.t, err)
	return release
}

// release is the release of the harness's plane under a gateway CA of its own.
func (h *harness) release() rollout.Release {
	h.t.Helper()
	return h.releaseOf(h.gatewayPlane(h.t))
}

func traefikArgs(t *testing.T, release rollout.Release) []string {
	t.Helper()
	daemonSets := testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "traefik", release.Components).Bytes), "DaemonSet")
	require.Len(t, daemonSets, 1, "Traefik's DaemonSets")
	var args []string
	for _, arg := range testutil.Field(t, daemonSets[0], "spec", "template", "spec", "containers", "0", "args").([]any) {
		args = append(args, arg.(string))
	}
	return args
}

func TestRelease_TraefikTrustsAProxyHeaderOnlyFromTheAddressesTheIngressLoadBalancersJoinedTheNetworkAt(t *testing.T) {
	h := balancedHarness(t, hosting)
	var joined []string
	for _, loc := range controlplane.Locations {
		address := h.ingressIn(loc).PrivateIPs[h.network().ID]
		require.NotEmpty(t, address, "the address on the cluster's network of the ingress load balancer in %s", loc)
		joined = append(joined, address+"/32")
	}

	release := h.release()

	assert.ElementsMatch(t, []string{
		"--entryPoints.web.proxyProtocol.trustedIPs=" + strings.Join(joined, ","),
		"--entryPoints.websecure.proxyProtocol.trustedIPs=" + strings.Join(joined, ","),
	}, testutil.TraefikArgs(t, testutil.Manifest(t, "traefik", release.Components), "proxyProtocol"),
		"the PROXY protocol arguments of the Traefik a block commits, with the ingress load balancers at %v", joined)
}

// A fresh cluster's first release and a replaced load balancer's next one name the address for an Ingress in any namespace.
func TestRelease_TraefikPublishesTheAddressThePlaneOutputsOnEveryIngressAndTheNewOneOnceTheLoadBalancerIsReplaced(t *testing.T) {
	const replacement = "192.0.2.77"
	h := balancedHarness(t, hosting)
	plane := h.gatewayPlane(t)
	built := h.loadBalancer(controlplane.RoleIngress)
	outputAddress := func() string {
		outputs, _ := plane.Outputs(h.read())
		return publicByLocation(t, outputs)[controlplane.GatewayLocation]
	}

	first, firstOutput := h.releaseOf(plane), outputAddress()
	h.cloud.LoadBalancers[built.ID].AssignedPublicIPv4 = replacement
	second, secondOutput := h.releaseOf(plane), outputAddress()

	require.NotEqual(t, replacement, built.AssignedPublicIPv4, "the address the load balancer was built with")
	assert.Equal(t, built.AssignedPublicIPv4, firstOutput, "the address the plane outputs for the load balancer it built")
	assert.Equal(t, []string{testutil.PublishedAddressArg + firstOutput}, testutil.IngressEndpointArgs(t, testutil.Manifest(t, "traefik", first.Components)),
		"what Traefik writes into an Ingress's status on the cluster's first release")
	assert.Equal(t, replacement, secondOutput, "the address the plane outputs once the load balancer is replaced")
	assert.Equal(t, []string{testutil.PublishedAddressArg + replacement}, testutil.IngressEndpointArgs(t, testutil.Manifest(t, "traefik", second.Components)),
		"what Traefik writes into an Ingress's status once the load balancer is replaced")
	for _, m := range second.Components {
		assert.NotContains(t, string(m.Bytes), built.AssignedPublicIPv4, "the replaced load balancer's address in %s", m.Name)
	}
	for _, arg := range traefikArgs(t, second) {
		assert.False(t, strings.HasPrefix(arg, "--providers.kubernetesingress.namespaces"), "Traefik serves the Ingresses of some namespaces alone: %s", arg)
	}
}

func TestRelease_CarriesNoTraefikWithoutAnAddressAndNamesTheIngressLoadBalancerThatHoldsNone(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state func(h *harness) controlplane.State
	}{
		{"a plane whose state holds no ingress load balancer yet", func(h *harness) controlplane.State { return h.read() }},
		{"an ingress load balancer that holds no public address", func(h *harness) controlplane.State {
			h.withLoadBalancers()
			h.cloud.LoadBalancers[h.loadBalancer(controlplane.RoleIngress).ID].AssignedPublicIPv4 = ""
			return h.read()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, hosting)
			plane := h.gatewayPlane(t)

			release, err := plane.Release(tc.state(h))

			require.ErrorIs(t, err, controlplane.ErrNoIngressAddress)
			assert.ErrorContains(t, err, `holds "" as the public address of the ingress load balancer in `+controlplane.GatewayLocation, "the load balancer and the value the refusal names")
			assert.Empty(t, release.Components, "the components a block could commit")
		})
	}
}

func TestRelease_AClusterThatHostsNoPlatformCarriesNoTraefikAndNeedsNoIngressAddress(t *testing.T) {
	h := newHarness(t)

	release := h.release()

	assert.NotContains(t, manifestNames(release.Components), "traefik")
}

func telemetry(h *harness) { h.plane.Telemetry = testutil.TelemetryExport() }

func TestRelease_TheTelemetryLeaseJobAsksForTracesOnlyWhenTheCollectorExportsThem(t *testing.T) {
	for _, tc := range []struct {
		name, tracesEndpoint string
		want                 map[string]string
	}{
		{"a Cockpit that outputs a traces address", "https://0f1e2d3c.traces.cockpit.fr-par.scw.cloud/otlp/v1/traces",
			map[string]string{"LEASE_SIGNALS": "metrics,logs,traces"}},
		{"a Cockpit with no traces address leaves the job's default of metrics and logs", "", map[string]string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, telemetry)
			h.plane.Telemetry.TracesEndpoint = tc.tracesEndpoint

			release := h.release()

			tokens := testutil.Documents(t, testutil.Manifest(t, "mitstack-cluster-tokens", release.Components).Bytes)
			lease := testutil.Named(t, tokens, "CronJob", "mitstack-telemetry-lease")
			env := testutil.ContainerEnv(t, testutil.Field(t, lease, "spec", "jobTemplate", "spec", "template", "spec", "containers", "0"))
			got := map[string]string{}
			if signals, ok := env["LEASE_SIGNALS"]; ok {
				got["LEASE_SIGNALS"] = signals
			}
			assert.Equal(t, tc.want, got, "the signals the lease job names")
		})
	}
}

func TestRelease_CarriesWhatTheBuildAppliedButTheHostingKeysTheEnrolmentTokenAndTheClustersOwnApplication(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
		// releaseOnly is what the build cannot apply, so the release alone carries it.
		releaseOnly []string
	}{
		{"a cluster that hosts no platform", nil, []string{"coredns", "kube-dns", "mitstack-push-listener", "mitstack-state-watcher"}},
		{"a cluster that hosts the platform", []func(*harness){hosting},
			[]string{"coredns", "kube-dns", "mitstack-talos-secrets", "mitstack-openbao-setup", "mitstack-service-probe", "mitstack-push-listener", "mitstack-state-watcher"}},
		{"a cluster that hosts the platform and ships its telemetry", []func(*harness){hosting, telemetry},
			[]string{"mitstack-telemetry", "coredns", "kube-dns", "mitstack-talos-secrets", "mitstack-openbao-setup", "mitstack-service-probe", "mitstack-push-listener", "mitstack-state-watcher"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, plane, built := builtSet(t, tc.opts...)
			built, err := built.PublishingIngress([]netip.Addr{netip.MustParseAddr(h.loadBalancer(controlplane.RoleIngress).AssignedPublicIPv4)})
			require.NoError(t, err)
			carriedAtBuild := slices.DeleteFunc(slices.Concat(built.Served, built.Inline), func(m components.Manifest) bool { return slices.Contains(buildOnly, m.Name) })
			offControlPlane, err := components.Set{Served: carriedAtBuild}.KeepOffControlPlane()
			require.NoError(t, err)
			carriedAtBuild = spreadOver(t, offControlPlane, controlplane.Locations...)

			release, err := plane.Release(h.read())

			require.NoError(t, err)
			for _, name := range tc.releaseOnly {
				carriedAtBuild = append(carriedAtBuild, testutil.Manifest(t, name, release.Components))
			}
			assert.ElementsMatch(t, manifestNames(carriedAtBuild), manifestNames(release.Components), "the manifests the release carries")
			assert.Subset(t, manifestNames(release.Components), []string{"mitstack-node-report", "mitstack-cluster-tokens", "mitstack-node-topology"}, "the plane's own manifests")
			assert.Equal(t, tools.Image, release.ToolsImage, "the tools image each component's handover Job runs, which this kit release published")
			atBuild := release
			atBuild.Components = carriedAtBuild
			want, err := atBuild.Files(testutil.InitRepository)
			require.NoError(t, err)
			got, err := release.Files(testutil.InitRepository)
			require.NoError(t, err)
			assert.ElementsMatch(t, want, got, "the files the release commits, against those of the manifests the build applied")
			for _, f := range got {
				for _, doc := range testutil.Documents(t, f.Bytes) {
					if doc["kind"] == "Secret" {
						assert.Nil(t, doc["data"], "the data of Secret %v in %s", doc["metadata"], f.Path)
						assert.Nil(t, doc["stringData"], "the string data of Secret %v in %s", doc["metadata"], f.Path)
					}
					if doc["kind"] == "Job" {
						hook, name := testutil.Field(t, doc, "metadata", "annotations", "argocd.argoproj.io/hook"), testutil.Field(t, doc, "metadata", "name")
						carried := hook == "Sync" || hook == "PostSync" && name == "mitstack-openbao-rollout" && f.Path == "components/openbao/manifest.yaml"
						assert.True(t, carried, "Job %v of %s is the carriage's handover, or OpenBao's rollout in OpenBao's file, and no Job of the build", name, f.Path)
					}
				}
			}
		})
	}
}

func TestRelease_RefusesAPlaneThatCannotRenderTheBuildsOwnManifests(t *testing.T) {
	for _, tc := range []struct {
		name  string
		opts  []func(*harness)
		plane func(h *harness) controlplane.Plane
		want  string
	}{
		{"a plane without the gateway CA", nil, func(h *harness) controlplane.Plane { return h.plane }, "gateway CA"},
		{"a plane that hosts no platform and names no address for the cluster repository", nil, func(h *harness) controlplane.Plane {
			p := h.gatewayPlane(h.t)
			p.RepoURL = ""
			return p
		}, "repository"},
		{"a hosting plane that names no cluster repository", []func(*harness){hosting}, func(h *harness) controlplane.Plane {
			p := h.gatewayPlane(h.t)
			hosted := *p.Hosting
			hosted.Repository = ""
			p.Hosting = &hosted
			return p
		}, "repository"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)

			_, err := tc.plane(h).Release(h.read())

			assert.ErrorContains(t, err, tc.want, "the refusal")
		})
	}
}

// kitJobLabel and kitJobValue are the label each Job the kit writes carries, by which the node report carries its message.
const kitJobLabel, kitJobValue = "mitstack.dev/rendered-by", "talos-cluster-kit"

// jobOf is the Job a Job or a CronJob's template describes, or false for any other kind.
func jobOf(doc map[string]any) (map[string]any, bool) {
	switch doc["kind"] {
	case "Job":
		return doc, true
	case "CronJob":
		spec, _ := doc["spec"].(map[string]any)
		job, ok := spec["jobTemplate"].(map[string]any)
		return job, ok
	}
	return nil, false
}

func labelsOf(object map[string]any) map[string]any {
	metadata, _ := object["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	return labels
}

func TestPlane_EveryJobAndCronJobTheKitWritesLabelsItsJobsAsTheKitsAndRunsEachContainerWithFallbackToLogsOnError(t *testing.T) {
	h, plane, built := builtSet(t, hosting, telemetry)
	builder := plane
	builder.Hosting = nil
	unhosted, err := builder.ClusterComponents("enrolment-token")
	require.NoError(t, err)
	files, err := h.releaseOf(plane).Files(testutil.InitRepository)
	require.NoError(t, err)
	removal, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: "shop-node-nbg1", ToolsImage: tools.Image, StepStart: testStart, Guard: redundanttest.Guard,
		Report: report.Read{At: testStart, Body: []byte(`{"etcd":{"members":[{"id":"a48f107742a8605c","hostname":"shop-node-fsn1","healthy":true},{"id":"25afe91c7e8956f1","hostname":"shop-node-nbg1","healthy":false},{"id":"9341865dff9e2b03","hostname":"shop-node-hel1","healthy":true}]}}`)}})
	require.NoError(t, err)
	rendered := [][]byte{removal}
	for _, m := range slices.Concat(built.Served, built.Inline, unhosted.Inline) {
		rendered = append(rendered, m.Bytes)
	}
	for _, f := range files {
		rendered = append(rendered, f.Bytes)
	}

	var written, wrong []string
	for _, manifest := range rendered {
		for _, doc := range testutil.Documents(t, manifest) {
			job, ok := jobOf(doc)
			// An upstream chart writes its own Job's pod spec, and the pinned argo-cd chart has no value for the policy.
			if !ok || labelsOf(doc)["helm.sh/chart"] != nil {
				continue
			}
			name := fmt.Sprint(testutil.Field(t, doc, "metadata", "name"))
			written = append(written, name)
			if labelsOf(job)[kitJobLabel] != kitJobValue {
				wrong = append(wrong, fmt.Sprintf("%s %s gives its Jobs no %s: %s label", doc["kind"], name, kitJobLabel, kitJobValue))
			}
			spec := testutil.Field(t, job, "spec", "template", "spec").(map[string]any)
			inits, _ := spec["initContainers"].([]any)
			containers, _ := spec["containers"].([]any)
			for _, c := range slices.Concat(inits, containers) {
				if policy := testutil.Field(t, c, "terminationMessagePolicy"); policy != "FallbackToLogsOnError" {
					wrong = append(wrong, fmt.Sprintf("%s %s runs container %v with terminationMessagePolicy %v", doc["kind"], name, testutil.Field(t, c, "name"), policy))
				}
			}
		}
	}

	assert.Subset(t, written, []string{"component-cilium-handover", etcd.JobName("shop-node-nbg1"), "mitstack-openbao-init", "mitstack-node-report",
		"mitstack-security-scan", "mitstack-mesh-probe", "mitstack-enrolment", "mitstack-repository-token", "mitstack-node-topology",
		"mitstack-telemetry-lease", "mitstack-openbao-rollout"}, "the walk reaches each renderer's Job")
	assert.Empty(t, wrong, "a failed container leaves the end of its output as its message only under FallbackToLogsOnError, and the report carries it only from a Job with the kit's label")
}

func TestRelease_AClusterRequiringAnOTLPBackendCarriesTheTelemetryCollectorItsLeaseJobAndItsEmptyTokenSecret(t *testing.T) {
	h := newHarness(t, telemetry)

	release := h.release()

	assert.Contains(t, manifestNames(release.Components), "mitstack-telemetry")
	tokens := testutil.Documents(t, testutil.Manifest(t, "mitstack-cluster-tokens", release.Components).Bytes)
	lease := testutil.Named(t, tokens, "CronJob", "mitstack-telemetry-lease")
	assert.Equal(t, "mitstack-node", testutil.Field(t, lease, "metadata", "namespace"), "the namespace that holds the report token")
	assert.Equal(t, "*/15 * * * *", testutil.Field(t, lease, "spec", "schedule"))
	assert.Equal(t, "Replace", testutil.Field(t, lease, "spec", "concurrencyPolicy"), "a run stuck on a lost node holds back no later run")
	assert.EqualValues(t, 0, testutil.Field(t, lease, "spec", "jobTemplate", "spec", "backoffLimit"), "a run retries its own calls, so no failed run starts another pod")
	assert.EqualValues(t, 86400, testutil.Field(t, lease, "spec", "jobTemplate", "spec", "ttlSecondsAfterFinished"),
		"a finished run's Job and its pod are removed a day later, so no failed pod lingers past the day it is read in")
	pod := testutil.Field(t, lease, "spec", "jobTemplate", "spec", "template", "spec")
	assert.Equal(t, "mitstack-telemetry-lease", testutil.Field(t, pod, "serviceAccountName"))
	container := testutil.Field(t, pod, "containers", "0")
	helper, err := components.Lease{Image: tools.Image, PlatformURL: platformURL, Resource: testutil.TelemetryExport().Resource, Mode: "lease"}.Container()
	require.NoError(t, err)
	assert.Equal(t, testutil.Documents(t, []byte(helper))[0], container, "the lease container the snapshot Jobs' lease is rendered by too")
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/cluster-tokens.sh", "lease"}, testutil.Field(t, container, "command"))
	env := testutil.ContainerEnv(t, container)
	assert.Equal(t, platformURL, env["PLATFORM_URL"])
	assert.Equal(t, testutil.TelemetryExport().Resource, env["LEASE_RESOURCE"], "the resource the block requires, whose push token the job leases")
	assert.Equal(t, "mitstack-report-token", testutil.Field(t, pod, "volumes", "0", "secret", "secretName"), "the job's bearer, the report token")
	assert.Contains(t, testutil.Field(t, container, "volumeMounts"), map[string]any{"name": "token", "mountPath": "/var/run/mitstack", "readOnly": true})
	assert.Contains(t, testutil.Field(t, pod, "volumes"), map[string]any{"name": "tmp", "emptyDir": map[string]any{"medium": "Memory"}}, "no token touches the node's disk")
	leaseJob := []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-telemetry-lease", "namespace": "mitstack-node"}}
	for namespace, verbs := range map[string][]any{"kube-system": {"get", "patch"}, "mitstack-telemetry": {"patch"}} {
		held := slices.DeleteFunc(slices.Clone(tokens), func(doc map[string]any) bool { return testutil.Field(t, doc, "metadata", "namespace") != namespace })
		secret := testutil.Named(t, held, "Secret", "mitstack-telemetry-token")
		assert.Equal(t, []any{nil, nil}, []any{secret["data"], secret["stringData"]}, "the kit commits the push token's Secret in %s empty, for the lease job to fill", namespace)
		assert.Equal(t, []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"}, "resourceNames": []any{"mitstack-telemetry-token"},
			"verbs": verbs}}, testutil.Named(t, held, "Role", "mitstack-telemetry-lease")["rules"], "the job's rights in %s, the one Secret alone and none to create", namespace)
		assert.Equal(t, leaseJob, testutil.Named(t, held, "RoleBinding", "mitstack-telemetry-lease")["subjects"])
	}
	assert.Equal(t, map[string]string{"pod-security.kubernetes.io/enforce": "restricted", "pod-security.kubernetes.io/enforce-version": "latest"},
		testutil.Labels(t, testutil.Named(t, tokens, "Namespace", "mitstack-telemetry"), "metadata", "labels"), "the cluster copy's namespace, which stays in the mesh")
	jobs := testutil.Documents(t, testutil.Manifest(t, "mitstack-lease-finished-jobs", release.Components).Bytes)
	jobsBinding := testutil.Named(t, jobs, "RoleBinding", "mitstack-telemetry-lease-finished-jobs")
	assert.Equal(t, leaseJob, jobsBinding["subjects"], "the right over its finished Jobs is the lease job's")
	files, err := release.Files(testutil.InitRepository)
	require.NoError(t, err)
	var carried []string
	for _, f := range files {
		for _, doc := range testutil.Documents(t, f.Bytes) {
			carried = append(carried, fmt.Sprintf("%v %v", doc["kind"], testutil.Field(t, doc, "metadata", "name")))
		}
	}
	assert.Subset(t, carried, []string{"Secret mitstack-telemetry-token", "CronJob mitstack-telemetry-lease", "DaemonSet mitstack-telemetry-node",
		"DaemonSet mitstack-telemetry-cluster"}, "what Argo CD applies from the cluster repository")
}

func TestRelease_TheCollectorOfAClusterThatHostsThePlatformAloneScrapesEachOpenBaoMemberAndGuardReplicaWhileEveryClustersScrapesArgoCDAndTheDatabases(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options []func(*harness)
		jobs    []string
	}{
		{"a cluster that hosts the platform", []func(*harness){hosting, telemetry}, []string{"argocd", "cloudnative-pg", "egress-guard", "openbao"}},
		{"a cluster that hosts none", []func(*harness){telemetry}, []string{"argocd", "cloudnative-pg"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := balancedHarness(t, tc.options...)

			release := h.release()

			jobs := testutil.ScrapeJobs(t, testutil.Documents(t, testutil.Manifest(t, "mitstack-telemetry", release.Components).Bytes))
			assert.Equal(t, tc.jobs, slices.Sorted(maps.Keys(jobs)), "the cluster copy's scrape jobs")
		})
	}
}

func TestRelease_RunsOpenBaoOnlyOnAClusterThatHostsThePlatformWhoseReportAloneReadsEachOpenBaoMember(t *testing.T) {
	for _, tc := range []struct {
		name        string
		options     []func(*harness)
		runsOpenBao bool
		members     int
	}{
		{"a cluster that hosts the platform", []func(*harness){hosting}, true, components.OpenBaoMembers},
		{"a cluster that hosts none", nil, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := balancedHarness(t, tc.options...)

			release := h.release()

			assert.Equal(t, tc.runsOpenBao, release.RunsOpenBao(), "whether the release runs OpenBao")
			cron := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "mitstack-node-report", release.Components).Bytes), "CronJob", "mitstack-node-report")
			env := testutil.ContainerEnv(t, testutil.Field(t, cron, "spec", "jobTemplate", "spec", "template", "spec", "containers", "0"))
			require.Contains(t, env, "OPENBAO_MEMBERS", "the report's container names the set its script reads")
			assert.Len(t, strings.Fields(env["OPENBAO_MEMBERS"]), tc.members, "the OpenBao members the report reads: %q", env["OPENBAO_MEMBERS"])
		})
	}
}

func TestRelease_AClusterRequiringNoOTLPBackendCarriesNoTelemetryCollectorAndNoExportEndpoint(t *testing.T) {
	h, plane, built := builtSet(t, hosting)

	release, err := plane.Release(h.read())

	require.NoError(t, err)
	for _, m := range slices.Concat(release.Components, built.Served, built.Inline) {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			name := fmt.Sprint(testutil.Field(t, doc, "metadata", "name"))
			assert.False(t, strings.HasPrefix(name, "mitstack-telemetry"), "%s renders %v %s", m.Name, doc["kind"], name)
		}
	}
}

func TestRelease_ANewAndARunningClusterCarryTheKubeletServingCertificateApproverWhetherOrNotTheyRequireAnOTLPBackend(t *testing.T) {
	for _, tc := range []struct {
		name      string
		options   []func(*harness)
		collector bool
	}{
		{"a cluster requiring an OTLP backend, whose Collector verifies each kubelet", []func(*harness){telemetry}, true},
		{"a cluster requiring none, which runs no Collector", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.options...)
			plane := h.gatewayPlane(t)

			built, buildErr := plane.BuildSet(context.Background(), testStart, "enrolment-token")
			release, releaseErr := plane.Release(h.read())

			require.NoError(t, buildErr)
			require.NoError(t, releaseErr)
			assert.Contains(t, manifestNames(built.Served), "kubelet-serving-cert-approver", "what a new cluster's nodes fetch from the gateway and apply")
			running := manifestNames(release.Components)
			assert.Contains(t, running, "kubelet-serving-cert-approver", "what Argo CD applies on a running cluster")
			assert.Equal(t, tc.collector, slices.Contains(running, "mitstack-telemetry"), "whether the release runs the Collector")
		})
	}
}

func TestPlane_DaemonSetPodsAreThePodsOfEachDaemonSetTheClusterRunsWithWhatEachAsksTheScheduler(t *testing.T) {
	everyCluster := []string{"istio-system/istio-cni-node", "istio-system/ztunnel", "kube-system/cilium", "kube-system/cilium-envoy"}
	for _, tc := range []struct {
		name    string
		options []func(*harness)
		want    []string
	}{
		{"a cluster requiring no OTLP backend", nil, everyCluster},
		{"a cluster requiring one", []func(*harness){telemetry}, slices.Concat(everyCluster, []string{"kube-system/mitstack-telemetry-node", "mitstack-telemetry/mitstack-telemetry-cluster"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.options...)

			pods, err := h.plane.DaemonSetPods()

			require.NoError(t, err)
			requests := map[string]string{}
			for _, pod := range pods {
				requests[pod.Name] = pod.Request().String()
			}
			assert.ElementsMatch(t, tc.want, slices.Collect(maps.Keys(requests)), "the DaemonSets' pods")
			assert.Equal(t, "200m CPU and 512Mi", requests["istio-system/ztunnel"], "what ztunnel's container requests")
			cilium := slices.IndexFunc(pods, func(p report.WaitingPod) bool { return p.Name == "kube-system/cilium" })
			require.GreaterOrEqual(t, cilium, 0, "cilium's pod")
			assert.False(t, pods[cilium].Admits(map[string]string{"kubernetes.io/os": "windows"}), "cilium's placement, which asks for a Linux node")
		})
	}
}

func TestPlane_OutputsTheCollectorsOTLPReceiverOnlyForAClusterRequiringAnOTLPBackend(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options []func(*harness)
		want    map[string]string
	}{
		{"a cluster requiring an OTLP backend", []func(*harness){telemetry}, map[string]string{"otlpEndpoint": components.TelemetryOTLPEndpoint}},
		{"a cluster requiring none", nil, map[string]string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, tc.options...)

			outputs, _ := h.plane.Outputs(h.read())

			got := map[string]string{}
			if endpoint, present := outputs["otlpEndpoint"]; present {
				got["otlpEndpoint"] = endpoint
			}
			assert.Equal(t, tc.want, got, "the otlpEndpoint output of %s", tc.name)
		})
	}
}

func TestRelease_RunsCoreDNSInEachLocationAndOnASecondServerWhereASteadyWorkerRuns(t *testing.T) {
	require.Equal(t, []string{"fsn1", "nbg1", "hel1"}, controlplane.Locations, "the locations a node of the cluster runs in")
	h := builtHarness(t)
	placedFor := func(why string, workers ...string) {
		t.Helper()
		want, err := components.CoreDNS(controlplane.Locations, workers)
		require.NoError(t, err)
		carried := h.release().Components
		assert.Equal(t, testutil.Pausing(t, want), []components.Manifest{testutil.Manifest(t, "coredns", carried), testutil.Manifest(t, "kube-dns", carried)}, why)
	}

	placedFor("a cluster of control-plane nodes alone")
	appsOnWorkers(h)
	workerIn("hel1")(h)
	placedFor("a cluster whose only worker is a dedicated server in hel1", "hel1")
	steadyAndBurst(h)
	placedFor("the same cluster with a steady pool member in fsn1 and a burst member in nbg1", "hel1", "fsn1")
}

// steadyAndBurst grows h's Cloud pool to one steady member and one burst member.
func steadyAndBurst(h *harness) []controlplane.Server {
	return h.grow(pools.CloudPool{ServerTypes: []string{controlplane.DefaultServerType}, Locations: []string{"fsn1", "nbg1"}, Min: 1, Max: 2})
}

// spreadOver is every manifest of set once its parts run over zones, and those on the control plane over its locations.
func spreadOver(t *testing.T, set components.Set, zones ...string) []components.Manifest {
	t.Helper()
	set, err := set.ControllersAcrossZones(zones, controlplane.Locations)
	require.NoError(t, err)
	set, err = set.IstiodAcrossNodes(controlplane.Locations)
	require.NoError(t, err)
	set, beside, err := set.OneActiveAcrossZones(zones, controlplane.Locations, nil, tools.Image)
	require.NoError(t, err)
	return testutil.Pausing(t, slices.Concat(set.Served, set.Inline, beside))
}

// workerIn places the plane's worker outside Hetzner Cloud in location.
func workerIn(location string) func(*harness) {
	return func(h *harness) { h.plane.WorkerLocations = map[string]string{workerAddress: location} }
}

func TestRelease_SpreadsEachControllerOverTheZonesOfTheNodesItsPodsRunOn(t *testing.T) {
	for _, tc := range []struct {
		name  string
		opts  []func(*harness)
		pool  func(h *harness) []controlplane.Server
		set   components.Set
		zones []string
	}{
		{"a hosting plane whose apps run on workers and whose Cloud pool sits in fsn1 and nbg1 runs each controller in those two",
			[]func(*harness){hosting, appsOnWorkers}, func(h *harness) []controlplane.Server { return h.poolWorkers(2, "fsn1", "nbg1") },
			components.HostingServed(), []string{"fsn1", "nbg1"}},
		{"a plane whose apps run on workers in fsn1 alone keeps one replica, since its control-plane nodes are tainted",
			[]func(*harness){appsOnWorkers}, func(h *harness) []controlplane.Server { return h.poolWorkers(1, "fsn1") },
			components.Default(), nil},
		{"a plane whose apps run on workers counts no zone that holds only a burst member of its Cloud pool",
			[]func(*harness){appsOnWorkers}, steadyAndBurst, components.Default(), nil},
		{"a plane whose apps run on two workers outside Hetzner Cloud that name no location and one Cloud pool worker in fsn1 keeps one replica",
			[]func(*harness){appsOnWorkers, func(h *harness) { h.plane.WorkerAddresses = []string{workerAddress, "10.0.1.3"} }},
			func(h *harness) []controlplane.Server { return h.poolWorkers(1, "fsn1") }, components.Default(), nil},
		{"a hosting plane whose Cloud pool sits in fsn1 and nbg1 and whose worker outside Hetzner Cloud runs in hel1 runs three instances, one per zone",
			[]func(*harness){hosting, appsOnWorkers, workerIn("hel1")}, func(h *harness) []controlplane.Server { return h.poolWorkers(2, "fsn1", "nbg1") },
			components.HostingServed(), controlplane.Locations},
		{"a plane whose worker outside Hetzner Cloud runs in the location of its one Cloud pool worker keeps one replica",
			[]func(*harness){appsOnWorkers, workerIn("fsn1")}, func(h *harness) []controlplane.Server { return h.poolWorkers(1, "fsn1") },
			components.Default(), nil},
		{"a plane whose apps run on its control-plane nodes spreads over their three locations",
			nil, func(*harness) []controlplane.Server { return nil }, components.Default(), controlplane.Locations},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, tc.opts...)
			plane := h.gatewayPlane(t)
			workers := tc.pool(h)
			locations := map[string]bool{}
			for _, w := range workers {
				locations[w.Location] = true
			}
			require.Len(t, locations, len(workers), "the Cloud pool's workers %v each sit in their own location", workers)

			set, err := tc.set.KeepOffControlPlane()
			require.NoError(t, err)

			release := h.releaseOf(plane)

			for _, m := range set.Served {
				if slices.Contains([]string{"cilium", "argocd", "kyverno", "cloudnative-pg", "kubelet-serving-cert-approver", "cert-manager", "trust-manager", "external-secrets", "plugin-barman-cloud", "mitstack-egress-guard", "mitstack-mesh-probe", "local-path-provisioner", "sealed-secrets"}, m.Name) {
					assert.Equal(t, testutil.Manifest(t, m.Name, spreadOver(t, set, tc.zones...)), testutil.Manifest(t, m.Name, release.Components),
						"the %s manifest of a cluster whose pods may run in %v", m.Name, tc.zones)
				}
			}
		})
	}
}

func TestRelease_KeepsArgoCDOnTheControlPlaneAndCarriesTheSealedSecretsControllerOnlyWhileTheWorkerOutsideHetznerCloudIsAwaited(t *testing.T) {
	h := builtHarness(t, appsOnWorkers)
	plane := h.gatewayPlane(t)
	kept, err := components.Default().KeepOffControlPlane()
	require.NoError(t, err)
	set, controller, err := components.Default().SealedSecretsOnControlPlane()
	require.NoError(t, err)
	_, controller, err = set.OneActiveAcrossZones(nil, controlplane.Locations, controller, tools.Image)
	require.NoError(t, err)

	plane.AwaitsWorker = true
	awaited := h.releaseOf(plane)
	plane.AwaitsWorker = false
	running := h.releaseOf(plane)

	assert.Equal(t, testutil.Manifest(t, "argocd", spreadOver(t, components.Default())), testutil.Manifest(t, "argocd", awaited.Components), "Argo CD keeps the control-plane toleration while the only worker is awaited")
	assert.Equal(t, testutil.Manifest(t, "argocd", spreadOver(t, kept)), testutil.Manifest(t, "argocd", running.Components), "Argo CD once the worker runs")
	assert.False(t, plane.SealsCloudToken(), "a plane with no autoscaler and its worker installed seals no token")
	assert.Equal(t, testutil.Pausing(t, controller), []components.Manifest{testutil.Manifest(t, "sealed-secrets", awaited.Components)}, "the controller on the control plane while the worker is awaited")
	assert.NotContains(t, manifestNames(running.Components), "sealed-secrets", "the controller once the worker is installed")
	nodeReport := func(r rollout.Release) string {
		return string(testutil.Manifest(t, "mitstack-node-report", r.Components).Bytes)
	}
	assert.Contains(t, nodeReport(awaited), "READ_SEALING_CERTIFICATE", "the node report reads the certificate the token is sealed to while the worker is awaited")
	assert.NotContains(t, nodeReport(running), "READ_SEALING_CERTIFICATE", "the node report reads no certificate once the worker is installed")
}

// istiodOver is the istiod manifest of set, kept off the control plane, once its copies follow nodes that may take them, each named by its location.
func istiodOver(t *testing.T, set components.Set, nodes ...string) components.Manifest {
	t.Helper()
	set, err := set.KeepOffControlPlane()
	require.NoError(t, err)
	spread, err := set.IstiodAcrossNodes(nodes)
	require.NoError(t, err)
	return testutil.Manifest(t, "istiod", testutil.Pausing(t, spread.Served))
}

func TestRelease_RunsIstiodOverTheLocationsOfTheNodesThatMayTakeIt(t *testing.T) {
	poolOf := func(size int, locations ...string) func(h *harness) []controlplane.Server {
		return func(h *harness) []controlplane.Server { return h.poolWorkers(size, locations...) }
	}
	noPool := func(*harness) []controlplane.Server { return nil }
	for _, tc := range []struct {
		name  string
		opts  []func(*harness)
		pool  func(h *harness) []controlplane.Server
		nodes []string
	}{
		{"apps on one Robot worker alone, the shape of a Robot cluster with no Cloud pool", []func(*harness){appsOnWorkers}, noPool, []string{""}},
		{"apps on a Robot worker and one steady Cloud pool worker", []func(*harness){appsOnWorkers}, poolOf(1, "fsn1"), []string{"", "fsn1"}},
		{"apps on a Robot worker and two steady Cloud pool workers, the worker of unknown location", []func(*harness){hosting, appsOnWorkers}, poolOf(2, "fsn1", "nbg1"), []string{"", "fsn1", "nbg1"}},
		{"apps on a Robot worker in hel1 and two steady Cloud pool workers", []func(*harness){hosting, appsOnWorkers, workerIn("hel1")}, poolOf(2, "fsn1", "nbg1"), controlplane.Locations},
		{"apps on a Robot worker, whose Cloud pool holds a steady member and a burst member that istiod may not take", []func(*harness){appsOnWorkers}, steadyAndBurst, []string{"", "fsn1"}},
		{"apps on the Cloud pool alone, which holds one worker", []func(*harness){appsOnCloudPool}, poolOf(1, "fsn1"), []string{"fsn1"}},
		{"apps on the Cloud pool alone, which holds two workers", []func(*harness){appsOnCloudPool}, poolOf(2, "fsn1", "nbg1"), []string{"fsn1", "nbg1"}},
		{"apps on the three control-plane nodes", nil, noPool, controlplane.Locations},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)
			if h.plane.IngressTargetsCloudPool {
				h.builtOnCloudPool()
			} else {
				h.built()
			}
			plane := h.gatewayPlane(t)
			tc.pool(h)
			set := components.Default()
			if h.plane.Hosting != nil {
				set = components.HostingServed()
			}

			release := h.releaseOf(plane)

			assert.Equal(t, istiodOver(t, set, tc.nodes...), testutil.Manifest(t, "istiod", release.Components),
				"the istiod manifest of a cluster where nodes in %q may take it", tc.nodes)
		})
	}
}

func TestRelease_RunsASecondCopyOfIstiodAndTheControllersOnceTheCloudPoolGainsAWorkerInASecondZone(t *testing.T) {
	h := newHarness(t, appsOnCloudPool)
	h.builtOnCloudPool()
	plane := h.gatewayPlane(t)
	withOne := h.releaseOf(plane)

	h.poolWorkers(2, "fsn1", "nbg1")
	withTwo := h.releaseOf(plane)

	assert.Equal(t, istiodOver(t, components.Default(), "fsn1"), testutil.Manifest(t, "istiod", withOne.Components),
		"istiod on a cluster whose one Cloud pool worker alone may take it")
	assert.Equal(t, istiodOver(t, components.Default(), "fsn1", "nbg1"), testutil.Manifest(t, "istiod", withTwo.Components),
		"istiod once a second Cloud pool worker joins")
	assert.Equal(t, testutil.Manifest(t, "cloudnative-pg", testutil.Pausing(t, components.Default().Served)), testutil.Manifest(t, "cloudnative-pg", withOne.Components),
		"the CloudNativePG operator of a cluster whose one worker sits in fsn1")
	assert.Equal(t, testutil.Manifest(t, "cloudnative-pg", spreadOver(t, components.Default(), "fsn1", "nbg1")), testutil.Manifest(t, "cloudnative-pg", withTwo.Components),
		"the CloudNativePG operator once a worker in nbg1 joins")
}

func TestRelease_CountsACloudWorkerThatIsOffAsItCountedItRunningAndCountsItNoMoreOnceItsServerIsGone(t *testing.T) {
	h := builtHarness(t, hosting, withHarbor, appsOnWorkers, workerIn("hel1"))
	plane := h.gatewayPlane(t)
	h.poolWorkers(1, "fsn1")
	alone := h.releaseOf(plane)
	workers := h.poolWorkers(2, "fsn1", "nbg1")
	running := h.releaseOf(plane)
	i := slices.IndexFunc(workers, func(s controlplane.Server) bool { return s.Location == "nbg1" })
	require.GreaterOrEqual(t, i, 0, "the Cloud pool's workers %v hold one in nbg1", workers)
	lost := workers[i]

	h.cloud.Servers[lost.ID].Status = controlplane.ServerOff
	off := h.releaseOf(plane)
	require.NoError(t, h.cloud.DeleteServer(t.Context(), lost.ID))
	gone := h.releaseOf(plane)
	network, _ := h.read().Network()
	h.cloud.Networks[network.ID].Labels[pools.KeyWorkerRemove+lost.Labels[pools.KeyMember]] = "1-1"
	removed := h.releaseOf(plane)

	assert.Subset(t, changedParts(alone, running), []string{"cert-manager", components.HarborName, "istiod"}, "the parts a worker in a third zone changes")
	assert.Empty(t, changedParts(running, off), "the parts the release changes while the worker in nbg1 is off")
	assert.Empty(t, changedParts(alone, gone), "the parts that differ from a pool of the worker in fsn1 alone once the other's server is gone")
	assert.Empty(t, changedParts(alone, removed), "the same parts while the network still records the other's removal")
}

// changedParts names each part that one release carries and the other does not carry with the same bytes.
func changedParts(one, other rollout.Release) []string {
	var changed []string
	for _, m := range slices.Concat(one.Components, other.Components) {
		same := func(n components.Manifest) bool { return assert.ObjectsAreEqual(m, n) }
		if !slices.ContainsFunc(one.Components, same) || !slices.ContainsFunc(other.Components, same) {
			changed = append(changed, m.Name)
		}
	}
	slices.Sort(changed)
	return slices.Compact(changed)
}

const (
	runnerImage = "ghcr.io/actions/actions-runner:2.338.2@sha256:6d0b2d80d80f143f77dcb676e50920100bbb547e39e883454d57f45ab8c31300"
	dindImage   = "docker.io/library/docker:29.10.0-dind@sha256:4bbc7223f81db790097c6dea42fb93e05b8fead4f0431fbe6ccaba6e8473201c"
	// otherRunnerImage is a later actions-runner release, which is another image to mirror.
	otherRunnerImage = "ghcr.io/actions/actions-runner:2.339.0@sha256:0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0"
)

func runnerInputs(options ...func(*components.RunnerInputs)) *components.RunnerInputs {
	in := components.RunnerInputs{Organization: "acme-org", Group: "mitstack-shared", ScaleSet: "mitstack-ci",
		RunnerImage: runnerImage, DindImage: dindImage, Room: testutil.RunnerRoom(4), LeaseResource: "github-runner-token"}
	for _, option := range options {
		option(&in)
	}
	return &in
}

func runners(h *harness) { h.plane.Runners = runnerInputs() }

func TestRelease_APlaneWithRunnersCarriesTheRunnerTokenSecretTheLeaseCronJobOffBurstMembersAndTheScaleSet(t *testing.T) {
	h := newHarness(t, runners)

	release := h.release()

	assert.Contains(t, manifestNames(release.Components), "mitstack-runner-scale-set", "the scale set")
	assert.Contains(t, manifestNames(release.Components), "gha-runner-scale-set-controller", "ARC's controller")
	docs := testutil.Documents(t, testutil.Manifest(t, "mitstack-runner-token", release.Components).Bytes)
	secret := testutil.Named(t, docs, "Secret", "mitstack-runner-token")
	assert.Equal(t, "mitstack-runners", testutil.Field(t, secret, "metadata", "namespace"), "the namespace ARC reads the Secret from")
	assert.Nil(t, secret["data"], "the kit commits the token's Secret empty, for the lease job to fill")
	assert.Nil(t, secret["stringData"])
	account := testutil.Named(t, docs, "ServiceAccount", "mitstack-runner-lease")
	assert.Equal(t, "mitstack-node", testutil.Field(t, account, "metadata", "namespace"), "the namespace that holds the report token")
	role := testutil.Named(t, docs, "Role", "mitstack-runner-lease")
	assert.Equal(t, "mitstack-runners", testutil.Field(t, role, "metadata", "namespace"))
	assert.Equal(t, []any{
		map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"}, "resourceNames": []any{"mitstack-runner-token"}, "verbs": []any{"patch"}},
		map[string]any{"apiGroups": []any{""}, "resources": []any{"pods"}, "verbs": []any{"deletecollection"}},
	}, role["rules"], "the job may patch the one Secret and delete pods by collection, and read, list or create none")
	binding := testutil.Named(t, docs, "RoleBinding", "mitstack-runner-lease")
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-runner-lease", "namespace": "mitstack-node"}}, binding["subjects"])
	sweepSecret := testutil.Named(t, docs, "Secret", components.RunnerSweepTokenSecret)
	assert.Equal(t, "mitstack-node", testutil.Field(t, sweepSecret, "metadata", "namespace"), "the namespace the report mounts the sweep's token from")
	assert.Nil(t, sweepSecret["data"], "the kit commits the sweep's Secret empty, for the lease job to fill")
	assert.Nil(t, sweepSecret["stringData"])
	sweepRole := testutil.Named(t, docs, "Role", components.RunnerSweepTokenSecret)
	assert.Equal(t, "mitstack-node", testutil.Field(t, sweepRole, "metadata", "namespace"))
	assert.Equal(t, []any{
		map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"}, "resourceNames": []any{components.RunnerSweepTokenSecret}, "verbs": []any{"patch"}},
	}, sweepRole["rules"], "the job may patch the sweep's one Secret in the report's namespace, and read none")
	sweepBinding := testutil.Named(t, docs, "RoleBinding", components.RunnerSweepTokenSecret)
	assert.Equal(t, components.RunnerSweepTokenSecret, testutil.Field(t, sweepBinding, "roleRef", "name"))
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-runner-lease", "namespace": "mitstack-node"}}, sweepBinding["subjects"])
	reportEnv := testutil.ContainerEnv(t, testutil.Field(t, testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "mitstack-node-report", release.Components).Bytes),
		"CronJob", "mitstack-node-report"), "spec", "jobTemplate", "spec", "template", "spec", "containers", "0"))
	assert.Equal(t, "acme-org", reportEnv["RUNNERS_ORGANIZATION"], "the report sweeps the runners of the plane's organisation")
	assert.Equal(t, "mitstack-ci mitstack-ci-medium mitstack-ci-large", reportEnv["RUNNER_SCALE_SETS"], "and of each size's scale set")
	lease := testutil.Named(t, docs, "CronJob", "mitstack-runner-lease")
	assert.Equal(t, "mitstack-node", testutil.Field(t, lease, "metadata", "namespace"))
	labels, _ := testutil.Field(t, lease, "metadata").(map[string]any)["labels"].(map[string]any)
	assert.Equal(t, testSub, labels["mitstack.dev/subscription"], "the cluster's own subscription")
	assert.Equal(t, testResource, labels["mitstack.dev/resource"], "the cluster, which the runners are part of")
	assert.Equal(t, "*/30 * * * *", testutil.Field(t, lease, "spec", "schedule"), "twice in the hour a token lives")
	assert.Equal(t, "Replace", testutil.Field(t, lease, "spec", "concurrencyPolicy"), "a run stuck on a lost node holds back no later run")
	pod := testutil.Field(t, lease, "spec", "jobTemplate", "spec", "template", "spec")
	assert.Equal(t, "mitstack-runner-lease", testutil.Field(t, pod, "serviceAccountName"))
	container := testutil.Field(t, pod, "containers", "0")
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/cluster-tokens.sh", "runner-lease"}, testutil.Field(t, container, "command"))
	env := testutil.ContainerEnv(t, container)
	assert.Equal(t, platformURL, env["PLATFORM_URL"])
	assert.Equal(t, "github-runner-token", env["LEASE_RESOURCE"], "the resource the block requires, whose token the job leases")
	assert.Equal(t, "mitstack-report-token", testutil.Field(t, pod, "volumes", "0", "secret", "secretName"), "the job's bearer, the report token")
	assert.Contains(t, testutil.Field(t, container, "volumeMounts"), map[string]any{"name": "token", "mountPath": "/var/run/mitstack", "readOnly": true})
	assert.Equal(t, true, testutil.Field(t, container, "securityContext", "readOnlyRootFilesystem"), "the job's root filesystem")
	assert.Equal(t, true, testutil.Field(t, pod, "securityContext", "runAsNonRoot"), "the job runs as a non-root user")
	terms := testutil.Field(t, pod, "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms").([]any)
	require.NotEmpty(t, terms, "the job's node selector terms")
	for _, term := range terms {
		assert.True(t, slices.ContainsFunc(testutil.Field(t, term, "matchExpressions").([]any), func(e any) bool {
			m, _ := e.(map[string]any)
			return m["key"] == components.BurstLabel && m["operator"] == "DoesNotExist"
		}), "term %v keeps the job off a burst member", term)
	}
	files, err := release.Files(testutil.InitRepository)
	require.NoError(t, err)
	var carried []string
	for _, f := range files {
		for _, doc := range testutil.Documents(t, f.Bytes) {
			carried = append(carried, fmt.Sprintf("%v %v", doc["kind"], testutil.Field(t, doc, "metadata", "name")))
		}
	}
	assert.Subset(t, carried, []string{"Secret mitstack-runner-token", "Secret " + components.RunnerSweepTokenSecret, "CronJob mitstack-runner-lease", "AutoscalingRunnerSet mitstack-ci"},
		"what Argo CD applies from the cluster repository")
}

func TestRelease_APlaneWithRunnersRendersTheRecordedLeaseCronJob(t *testing.T) {
	controlplane.SwapToolsImage(t, recordedToolsImage)
	h := newHarness(t, sequential, runners)

	release := h.release()

	testutil.Golden(t, "testdata/runner-token.golden", testutil.Manifest(t, "mitstack-runner-token", release.Components).Bytes)
}

func TestRelease_APlaneWithoutRunnersCarriesNoRunnerManifestAndTheSameClusterTokensAsWithThem(t *testing.T) {
	h := newHarness(t)
	without := h.gatewayPlane(t)
	with := without
	with.Runners = runnerInputs()

	bare, err := without.Release(h.read())
	require.NoError(t, err)
	equipped, err := with.Release(h.read())
	require.NoError(t, err)

	for _, name := range []string{"mitstack-runner-token", "mitstack-runner-scale-set", "gha-runner-scale-set-controller", "mitstack-runners", components.RunnerCachesName} {
		assert.NotContains(t, manifestNames(bare.Components), name, "a plane that asks for no runners")
	}
	assert.Equal(t, string(testutil.Manifest(t, "mitstack-cluster-tokens", bare.Components).Bytes),
		string(testutil.Manifest(t, "mitstack-cluster-tokens", equipped.Components).Bytes), "the telemetry and repository credentials render as they do without runners")
}

func TestPlane_TheGatewayListChangesWithTheRunnerImagesAndNotWithoutRunners(t *testing.T) {
	h := newHarness(t)
	plain := h.gatewayPlane(t)
	digest := func(p controlplane.Plane) string {
		t.Helper()
		d, err := p.GatewayListDigest()
		require.NoError(t, err)
		return d
	}
	with := func(options ...func(*components.RunnerInputs)) controlplane.Plane {
		p := plain
		p.Runners = runnerInputs(options...)
		return p
	}
	later := func(in *components.RunnerInputs) { in.RunnerImage = otherRunnerImage }

	assert.Equal(t, digest(plain), digest(plain), "a plane without runners lists the same images every time")
	assert.NotEqual(t, digest(plain), digest(with()), "the runner services add images to mirror")
	assert.Equal(t, digest(with()), digest(with()), "the same runner images list the same")
	assert.NotEqual(t, digest(with()), digest(with(later)), "a new runner image replaces the gateway")
	assert.Equal(t, digest(with()), digest(with(func(in *components.RunnerInputs) { in.Room.CloudPoolMax = 9 })), "a setting no image names leaves the list alone")
}

func TestPlane_AnUpgradeThatAddsRunnerServicesReplacesEachGatewayAndTheReplacementsMirrorTheControllerRunnerAndDindImages(t *testing.T) {
	h := builtHarness(t, withReports)
	old := controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)
	before := h.gatewayIn(controlplane.GatewayLocation).Labels[controlplane.KeyGatewayList]
	h.plane.Runners = runnerInputs()

	h.upgrade(func() {})

	for _, loc := range controlplane.Locations {
		gw := h.gatewayIn(loc)
		assert.NotContains(t, old, gw.ID, "the gateway in %s was not replaced", loc)
		assert.NotEqual(t, before, gw.Labels[controlplane.KeyGatewayList], "the replacement in %s's list label", loc)
		assert.Subset(t, h.mirrored(gw), []string{runnerImage, dindImage}, "the replacement in %s mirrors the runner and dind images", loc)
		assert.True(t, slices.ContainsFunc(h.mirrored(gw), func(ref string) bool {
			return strings.HasPrefix(ref, "ghcr.io/actions/gha-runner-scale-set-controller:")
		}), "the replacement in %s mirrors the controller image", loc)
		toolsEnv := decodeCloudConfig(t, gatewayParts(t, h.cloud.UserData[gw.ID])[0]).file(t, "/etc/mitstack-gateway/tools.env").Content
		assert.Contains(t, toolsEnv, "UNCOPIED_DIGESTS='"+dindImage[strings.Index(dindImage, "@")+1:]+"'\n", "the caller chose the dind image, so the kit's CI may hold no copy of it for the replacement in %s", loc)
	}
}

func (h *harness) forwardRules(gw controlplane.Server) string {
	h.t.Helper()
	return decodeCloudConfig(h.t, gatewayParts(h.t, h.cloud.UserData[gw.ID])[0]).file(h.t, "/etc/nftables.conf").Content
}

func TestPlane_AnUpgradeThatOpensPort80ReplacesEachGatewayWithOneForwardingItToEveryOutsideAddress(t *testing.T) {
	h := builtHarness(t, withReports)
	old := controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)
	before := h.gatewayIn(controlplane.GatewayLocation).Labels[controlplane.KeyGatewayList]
	require.Contains(t, h.forwardRules(h.gatewayIn(controlplane.GatewayLocation)), " tcp dport { 443 } accept\n")
	h.plane.GatewayEgressPorts = []int{80, 443}

	h.upgrade(func() {})

	for _, loc := range controlplane.Locations {
		gw := h.gatewayIn(loc)
		assert.NotContains(t, old, gw.ID, "the gateway in %s was not replaced", loc)
		assert.NotEqual(t, before, gw.Labels[controlplane.KeyGatewayList], "the replacement in %s's list label", loc)
		assert.Contains(t, h.forwardRules(gw), "ip saddr 10.0.0.0/16 tcp dport { 443, 80 } accept\n", "the replacement in %s's forward rules", loc)
	}
}

func TestPlane_AnUpgradeKeepsEachGatewayBuiltWithTheSameEgressPorts(t *testing.T) {
	h := builtHarness(t, withReports, func(h *harness) { h.plane.GatewayEgressPorts = []int{80, 443} })
	old := controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)
	h.plane.GatewayEgressPorts = []int{443, 80}

	h.upgrade(func() {})

	assert.ElementsMatch(t, old, controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID), "the gateways after an upgrade with the same ports")
}

func TestPlane_AnUpgradeWithNoEgressPortBeyondHTTPSKeepsEachGateway(t *testing.T) {
	for name, ports := range map[string][]int{"empty": {}, "443 alone": {443}} {
		t.Run(name, func(t *testing.T) {
			h := builtHarness(t, withReports)
			old := controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)
			h.plane.GatewayEgressPorts = ports

			h.upgrade(func() {})

			assert.ElementsMatch(t, old, controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID), "the gateways after an upgrade with %v", ports)
		})
	}
}

func TestPlane_AnUpgradeReplacesOnceEachGatewayBuiltBeforeItPassedCallsOnToHetznersCloudAPI(t *testing.T) {
	h := builtHarness(t, withReports)
	digest, err := h.plane.GatewayListDigest()
	require.NoError(t, err)
	h.relabelGateways(digest)
	old := controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)

	h.upgrade(func() {})
	replaced := controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)
	h.upgrade(func() {})

	for _, id := range replaced {
		assert.NotContains(t, old, id, "a gateway that passes no call on")
	}
	assert.Equal(t, replaced, controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID), "the gateways after a second upgrade")
}

// routeKeeping asks for the route keeper by its own setting.
func routeKeeping(h *harness) { h.plane.RouteKeeper = true }

func TestPlane_RunsARouteKeeperAndSaysSoOnlyWhereTheSettingOrTheAutoscalerAndASecondGatewayStand(t *testing.T) {
	autoscaled := func(h *harness) { h.plane.Autoscaler = autoscaledPool() }
	for _, tc := range []struct {
		name string
		opts []func(*harness)
		want bool
		says string
	}{
		{"three locations with the autoscaler", []func(*harness){autoscaled}, true, "its release carries a route keeper, nodes "},
		{"three locations with the setting alone", []func(*harness){routeKeeping}, true, "its release carries a route keeper, nodes "},
		{"three locations with both", []func(*harness){routeKeeping, autoscaled}, true, "its release carries a route keeper, nodes "},
		{"three locations with neither", nil, false, "health checks guard its way out, nodes "},
		{"three locations hosting the platform with neither", []func(*harness){hosting}, false, "health checks guard its way out, nodes "},
		{"three locations awaiting a worker, which hold the token for a while alone", []func(*harness){func(h *harness) { h.plane.AwaitsWorker = true }},
			false, "health checks guard its way out, nodes "},
		{"one location with the autoscaler", []func(*harness){oneLocation, autoscaled}, false, "nodes "},
		{"one location with the setting", []func(*harness){oneLocation, routeKeeping}, false, "nodes "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, append([]func(*harness){withReports}, tc.opts...)...)

			release := h.releaseOf(h.plane)
			_, detail := h.plane.Outputs(h.read())

			assert.Equal(t, tc.want, slices.Contains(manifestNames(release.Components), components.RouteKeeperName), "the release holds the keeper")
			assert.True(t, strings.HasPrefix(detail, tc.says), "the detail, which the platform cuts short, opens with %q: %s", tc.says, detail)
			h.relabelGateways("an-earlier-list")
			_, stale := h.plane.Outputs(h.read())
			assert.NotContains(t, stale, "route keeper", "the detail while the gateways lack the port a keeper calls through")
			h.relabelGateways("")
			_, single := h.plane.Outputs(h.read())
			assert.NotContains(t, single, "its way out", "the detail of a cluster built with one gateway, which no other stands in for")
		})
	}
}

func TestPlane_AnInstallRendersTheNodesForCIJobsOnlyForAPlaneWithRunners(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
		want bool
	}{
		{"a plane with runners renders its nodes' kubelet for CI jobs", []func(*harness){runners}, true},
		{"a plane without runners leaves the kubelet's settings alone", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)

			require.NoError(t, h.converge())

			require.NotEmpty(t, h.installed, "the clusters the plane installed")
			assert.Equal(t, tc.want, h.installed[0].RunsCIJobs, "the cluster the install rendered")
		})
	}
}

// Every gateway mirrors Harbor's images, since a node pulls from the mirrors alone, and switching Harbor off drops its
// component from the release.
func TestPlane_SwitchingHarborOnCommitsItAndMirrorsItsImagesAndSwitchingItOffDropsIt(t *testing.T) {
	h := balancedHarness(t, withReports, hosting, withHarbor)

	h.upgrade(func() {})
	plane := h.gatewayPlane(t)
	on := h.releaseOf(plane)
	plane.Harbor = nil
	off := h.releaseOf(plane)

	assert.Contains(t, manifestNames(on.Components), components.HarborName)
	assert.NotContains(t, manifestNames(off.Components), components.HarborName)
	for _, loc := range controlplane.Locations {
		assert.Subset(t, h.mirrored(h.gatewayIn(loc)), components.HarborImages(), "the replacement in %s", loc)
	}
}

func TestPlane_HarborOnAdmitsImagesUnderHarborsAddressAtBuildAndReleaseAndHarborOffKeepsEveryClustersRegistryPolicy(t *testing.T) {
	everyClusters := testutil.Manifest(t, "mitstack-restrict-image-registries", components.Default().Inline)
	for harbor, opts := range map[bool][]func(*harness){true: {withReports, hosting, withHarbor}, false: {withReports, hosting}} {
		t.Run(fmt.Sprint("Harbor on ", harbor), func(t *testing.T) {
			h := balancedHarness(t, opts...)
			plane := h.gatewayPlane(t)

			built, buildErr := plane.BuildSet(context.Background(), testStart, "enrolment-token")
			release, releaseErr := plane.Release(h.read())

			require.NoError(t, buildErr)
			require.NoError(t, releaseErr)
			for what, set := range map[string][]components.Manifest{"build": built.Inline, "release": release.Components} {
				policy := string(testutil.Manifest(t, everyClusters.Name, set).Bytes)
				assert.Equal(t, harbor, strings.Contains(policy, "'registry.example.com/'"), "the %s's policy admits Harbor's address", what)
				assert.Equal(t, harbor, policy != string(everyClusters.Bytes), "the %s's policy differs from every cluster's", what)
			}
		})
	}
}

func withHarbor(h *harness) {
	h.plane.Harbor = &components.HarborInputs{Host: "registry.example.com", Bucket: "registry-layers", Region: "nl-ams",
		Endpoint: "https://s3.storage.example.com", LeaseResource: "storage.registry-bucket"}
}

func TestRelease_EachScheduledJobNamesTheClusterAndHarborsNameTheRegistryWhereTheBlockDeclaresOne(t *testing.T) {
	for declared, harbors := range map[string]string{"example.registry": "example.registry", "": testResource} {
		t.Run(fmt.Sprintf("the block declares the registry %q", declared), func(t *testing.T) {
			release, _ := carriedRelease(t, slices.Concat(everyComponent, []func(*harness){func(h *harness) { h.plane.Harbor.Resource = declared }})...)

			for _, m := range release.Components {
				want := map[bool]string{true: harbors, false: testResource}[m.Name == components.HarborName]
				for _, job := range testutil.Kind(testutil.Documents(t, m.Bytes), "CronJob") {
					labels := testutil.Labels(t, job, "metadata", "labels")
					assert.Equal(t, []string{testSub, want}, []string{labels["mitstack.dev/subscription"], labels["mitstack.dev/resource"]},
						"the subscription and the resource of %s/%s", m.Name, testutil.Field(t, job, "metadata", "name"))
				}
			}
		})
	}
}

// carriedRelease is the release of a hosting plane built with opts, as the block commits it, and the files it commits
// by their path.
func carriedRelease(t *testing.T, opts ...func(*harness)) (rollout.Release, map[string][]byte) {
	t.Helper()
	h := balancedHarness(t, append([]func(*harness){withReports, hosting}, opts...)...)
	h.upgrade(func() {})
	release := h.release()
	files, err := release.Files(testutil.InitRepository)
	require.NoError(t, err)
	byPath := map[string][]byte{}
	for _, f := range files {
		byPath[f.Path] = f.Bytes
	}
	return release, byPath
}

// harborSyncJobs are the Jobs Argo CD runs at each sync of Harbor: the key Job before Harbor's parts start, and the
// pull account and library Jobs after.
var harborSyncJobs = []string{components.HarborBucketKeySyncJob, components.HarborPullAccountSyncJob, components.HarborLibraryJob}

func TestPlane_AReleaseWithHarborOnCarriesHarborsSyncJobsAsRenderedWithTheirHookWaveAndDeletePolicy(t *testing.T) {
	release, files := carriedRelease(t, withHarbor)

	carried := testutil.Documents(t, files[rollout.ComponentFile(components.HarborName)])

	rendered := testutil.Documents(t, testutil.Manifest(t, components.HarborName, release.Components).Bytes)
	for _, name := range harborSyncJobs {
		assert.Equal(t, testutil.Named(t, rendered, "Job", name), testutil.Named(t, carried, "Job", name), "the Job %s", name)
	}
	key := testutil.Named(t, carried, "Job", components.HarborBucketKeySyncJob)
	assert.Equal(t, map[string]any{
		"argocd.argoproj.io/hook": "Sync", "argocd.argoproj.io/sync-wave": "-1",
		"argocd.argoproj.io/hook-delete-policy": "BeforeHookCreation,HookSucceeded",
	}, testutil.Field(t, key, "metadata", "annotations"), "the key Job runs in the wave before the registry and is replaced at each sync")
}

func TestPlane_AReleaseWithHarborOnRunsTheBucketKeyJobBeforeTheRegistryAndThePullAccountAndLibraryJobsAfter(t *testing.T) {
	_, files := carriedRelease(t, withHarbor)
	cluster := testutil.BuildCluster(t)
	cluster.Commit(files)

	cluster.Sync()

	steps := cluster.Steps(rollout.ApplicationPrefix + components.HarborName)
	key := slices.Index(steps, "run Job "+components.SnapshotNamespace+"/"+components.HarborBucketKeySyncJob)
	registry := slices.Index(steps, "apply Deployment "+components.HarborNamespace+"/harbor-registry")
	pull := slices.Index(steps, "run Job "+components.HarborNamespace+"/"+components.HarborPullAccountSyncJob)
	library := slices.Index(steps, "run Job "+components.HarborNamespace+"/"+components.HarborLibraryJob)
	require.GreaterOrEqual(t, registry, 0, "Harbor's sync applies its registry: %v", steps)
	assert.True(t, key >= 0 && key < registry, "the key Job runs before the registry starts, at %d of %v", key, steps)
	assert.Greater(t, pull, registry, "the pull account Job runs after Harbor's parts")
	assert.Greater(t, library, registry, "the library Job runs after Harbor's parts")
}

// leftWithBuild is each document of release's components that the files carried leave out, as its component and its
// kind, namespace and name.
func leftWithBuild(t *testing.T, release rollout.Release, files map[string][]byte) []string {
	t.Helper()
	var left []string
	for _, m := range release.Components {
		carried := map[string]bool{}
		for _, doc := range testutil.Documents(t, files[rollout.ComponentFile(m.Name)]) {
			carried[testutil.RefOf(t, doc).String()] = true
		}
		for _, doc := range testutil.Documents(t, m.Bytes) {
			if name := testutil.RefOf(t, doc).String(); !carried[name] {
				left = append(left, m.Name+": "+name)
			}
		}
	}
	slices.Sort(left)
	return left
}

var everyComponent = []func(*harness){telemetry, runners, withHarbor, func(h *harness) {
	h.plane.Autoscaler, h.plane.Snapshots = autoscaledPool(), components.SnapshotTarget{Bucket: "cluster-snapshots", Region: "nl-ams",
		Endpoint: "https://s3.storage.example.com", LeaseResource: "storage.snapshot-bucket"}
}}

func TestRelease_ARolloutOfAnyPartThatRunsThreeInstancesLeavesNoTwoInOneZone(t *testing.T) {
	release, _ := carriedRelease(t, everyComponent...)

	testutil.AssertRollsOutApart(t, release.Components)
}

func TestRelease_TheThirdInstanceOfAnyPartWaitsForItsZoneWhileThatZoneIsLost(t *testing.T) {
	release, _ := carriedRelease(t, everyComponent...)

	testutil.AssertWaitsForALostZone(t, release.Components)
}

func TestRelease_EachPartBehindAServiceKeepsServingForTenSecondsOnceItIsToldToStop(t *testing.T) {
	release, _ := carriedRelease(t, everyComponent...)

	testutil.AssertPausesBehindAService(t, "..", release.Components)
}

func TestPlane_AReleaseOfEveryComponentLeavesWithTheBuildOnlyArgoCDsHelmHooksAndTheEnrolmentSecretAndJob(t *testing.T) {
	release, files := carriedRelease(t, everyComponent...)

	left := leftWithBuild(t, release, files)

	assert.Equal(t, []string{
		"argocd: Job argocd/argocd-redis-secret-init",
		"argocd: Role argocd/argocd-redis-secret-init",
		"argocd: RoleBinding argocd/argocd-redis-secret-init",
		"argocd: ServiceAccount argocd/argocd-redis-secret-init",
		"mitstack-cluster-tokens: Job mitstack-node/mitstack-enrolment",
		"mitstack-cluster-tokens: Secret mitstack-node/mitstack-enrolment",
	}, left, "the documents no file carries: Argo CD's chart's Helm hooks, and the Secret holding the enrolment token with the Job that spends it")
}

// oneNodeRunnersPlane is a one-node plane with runners, its apps and jobs on a dedicated worker and on a Cloud pool the
// autoscaler keeps in three zones.
func oneNodeRunnersPlane(h *harness) {
	appsOnWorkers(h)
	h.plane.Size, h.plane.Runners = 1, runnerInputs()
	h.plane.Autoscaler = &components.AutoscalerPool{Min: 2, Max: 20, ServerTypes: []string{controlplane.DefaultServerType},
		Locations: controlplane.Locations, IdleMinutes: 15}
}

// isolatingJobs needs the runners set first.
func isolatingJobs(h *harness) { h.plane.Runners.IsolateJobs = true }

func TestRelease_RunsEveryPodThatMayReadEachNamespacesSecretsOnTheControlPlaneOfAPlaneThatIsolatesJobs(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{"a one-node plane runs one copy of each reader on its node", 1},
		{"a three-node plane runs each reader's copies on its nodes, no more copies than nodes", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, oneNodeRunnersPlane, isolatingJobs, func(h *harness) { h.plane.Size = tc.size })

			release := h.release()

			docs := releaseDocs(t, release)
			readers := testutil.SecretReaders(t, docs, "app-shop", "shop-database")
			require.Subset(t, readers, []string{"argocd/argocd-application-controller", "cnpg-system/cloudnative-pg", "istio-system/istiod"},
				"readers the cluster needs, which show the search finds them")
			workloads := testutil.Workloads(t, docs)
			for _, name := range []string{components.AutoscalerName, "sealed-secrets-controller"} {
				assert.Equal(t, tc.size, testutil.Field(t, testutil.Named(t, docs, "Deployment", name), "spec", "replicas"), "the instances of %s", name)
			}
			for _, reader := range readers {
				running := slices.DeleteFunc(slices.Clone(workloads), func(w testutil.Workload) bool { return w.Account != reader })
				require.NotEmpty(t, running, "the workloads that run as %s, which may read every namespace's Secrets", reader)
				for _, w := range running {
					assert.True(t, testutil.RunsOnControlPlane(w.Spec()), "%s runs as %s, which may read every namespace's Secrets, so it selects %s and tolerates its NoSchedule taint, where no job runs",
						w, reader, components.ControlPlaneLabel)
					assert.LessOrEqual(t, w.Copies, tc.size, "%s asks for %d copies of a plane with %d control-plane nodes, so a copy stays Pending",
						w, w.Copies, tc.size)
				}
			}
		})
	}
}

// releaseRecord lists each file the release commits with the digest of its bytes, one per line, but the node report's,
// which carries the gateway CA each run mints anew.
func releaseRecord(t *testing.T, release rollout.Release) []byte {
	t.Helper()
	files, err := release.Files(testutil.InitRepository)
	require.NoError(t, err)
	var record strings.Builder
	for _, f := range files {
		digest := fmt.Sprintf("%x", sha256.Sum256(f.Bytes))
		if f.Path == rollout.ComponentFile("mitstack-node-report") {
			digest = "unrecorded"
		}
		fmt.Fprintf(&record, "%s %s\n", f.Path, digest)
	}
	return []byte(record.String())
}

func TestRelease_APlaneThatDoesNotIsolateJobsCommitsTheRecordedFiles(t *testing.T) {
	for _, tc := range []struct {
		name, golden string
		opts         []func(*harness)
	}{
		{"a one-node plane whose runners' jobs share their node's kernel", "testdata/release-one-node-runners.golden", []func(*harness){oneNodeRunnersPlane}},
		{"a three-node plane whose apps run on its own nodes", "testdata/release-default.golden", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			controlplane.SwapToolsImage(t, recordedToolsImage)
			h := builtHarness(t, append([]func(*harness){sequential}, tc.opts...)...)

			release := h.release()

			testutil.Golden(t, tc.golden, releaseRecord(t, release))
		})
	}
}
