package robotcluster_test

// An upgrade commits the release's component set once every gateway serves it, and settles once it reads back.

import (
	"encoding/base64"
	"maps"
	"net/http"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/talossecrets"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

const (
	traefikFile  = "components/traefik/manifest.yaml"
	carriedTools = "ghcr.io/mitstack-eu/talos-cluster-kit-tools:v0.52.1@sha256:165b4c7cd1f68c569ba3d7c30ffa844cb9ae64715f530de419b86d9aa24ec99e"
)

var (
	reportCronJob      = testutil.ObjectRef{Group: "batch", Kind: "CronJob", Namespace: "mitstack-node", Name: "mitstack-node-report"}
	reportRole         = testutil.ObjectRef{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "mitstack-node-report"}
	hostingFlows       = testutil.ObjectRef{Group: "cilium.io", Kind: "CiliumClusterwideNetworkPolicy", Name: "mitstack-hosting-flows"}
	argoCDParams       = testutil.ObjectRef{Kind: "ConfigMap", Namespace: rollout.ArgoCDNamespace, Name: "argocd-cmd-params-cm"}
	ciliumEnvoy        = testutil.ObjectRef{Group: "apps", Kind: "DaemonSet", Namespace: "kube-system", Name: "cilium-envoy"}
	approverDeployment = testutil.ObjectRef{Group: "apps", Kind: "Deployment", Namespace: "kube-system", Name: "kubelet-serving-cert-approver"}
	approverFiles      = []string{"components/kubelet-serving-cert-approver/manifest.yaml", "cluster/component-kubelet-serving-cert-approver.yaml"}
)

func commitCount(e *robotclustertest.Env) int { return len(commitsSince(e, 0)) }

// commitsSince is each commit to the cluster repository's main after the first from, leaving out the ones that only ask
// for a node report, which askCommits lists.
func commitsSince(e *robotclustertest.Env, from int) []robotclustertest.Commit {
	return slices.DeleteFunc(slices.Clone(e.GitHub.Commits(e.Repo())), asksForAReport)[from:]
}

// askCommits is each commit to the cluster repository's main that only asks for a node report.
func askCommits(e *robotclustertest.Env) []robotclustertest.Commit {
	return slices.DeleteFunc(slices.Clone(e.GitHub.Commits(e.Repo())), func(c robotclustertest.Commit) bool { return !asksForAReport(c) })
}

func asksForAReport(c robotclustertest.Commit) bool {
	return slices.Equal(c.Written, []string{report.AskFile}) && len(c.TakenOut) == 0
}

func writes(path string) func(robotclustertest.Commit) bool {
	return func(c robotclustertest.Commit) bool { return slices.Contains(c.Written, path) }
}

// carriedCommit drives an upgrade that lands one commit and settles, and returns that commit.
func carriedCommit(e *robotclustertest.Env) robotclustertest.Commit {
	e.T.Helper()
	from := commitCount(e)
	upgrade, settled := e.Driven("upgrade")
	require.Equal(e.T, http.StatusOK, upgrade.Status, "the upgrade: %s", upgrade.Detail)
	commits := commitsSince(e, from)
	require.Len(e.T, commits, 1, "the commits the upgrade landed")
	require.Equal(e.T, http.StatusOK, settled.Status, "the settle check: %s", settled.Detail)
	assert.False(e.T, settled.Pending, "the settle check once the node report read each component back: %s", settled.Detail)
	return commits[0]
}

func sortedReleasePaths(e *robotclustertest.Env) []string {
	return slices.Sorted(slices.Values(releasePaths(e)))
}

// builtHoldingLegacyFiles is a hosting cluster without the release's files, its gateways built from another list, and
// holding rollout's legacy hosting files.
func builtHoldingLegacyFiles(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := builtBefore(subscribedOnHel1(t, append([]robotclustertest.Option{hostsPlatform(t)}, opts...)...))
	for _, path := range rollout.LegacyFiles {
		e.GitHub.Plant(e.Repo(), path, string(testutil.ReadTestdata(t, filepath.Join("legacy-hosting", path))))
	}
	e.Progress()
	return e
}

// builtOnCarriedTools holds each release file that names the tools image naming carriedTools instead, and returns
// their paths.
func builtOnCarriedTools(t *testing.T) (*robotclustertest.Env, []string) {
	t.Helper()
	e := subscribedOnHel1(t)
	held := e.GitHub.RepoFiles(e.Repo())
	var changed []string
	for _, path := range releasePaths(e) {
		if before := toolsImagePattern.ReplaceAllString(held[path], carriedTools); before != held[path] {
			e.GitHub.Plant(e.Repo(), path, before)
			changed = append(changed, path)
		}
	}
	relabelGateways(e, "an-earlier-list")
	e.Progress()
	return e, slices.Sorted(slices.Values(changed))
}

func onEarlierRelease(e *robotclustertest.Env) {
	e.Earlier = map[string]string{}
	for _, name := range nodeNames(e) {
		e.Earlier[name] = earlierRelease
	}
}

func rolloutPaths(e *robotclustertest.Env) (paths []string) {
	for _, zone := range controlplane.Locations {
		paths = append(paths, noderollout.Path(e.Release(), zone))
	}
	return paths
}

func publishesIngressAddress(e *robotclustertest.Env) bool {
	held := e.GitHub.RepoFiles(e.Repo())[traefikFile]
	endpoint := testutil.IngressEndpointArgs(e.T, components.Manifest{Bytes: []byte(held)})
	return slices.Equal(endpoint, []string{testutil.PublishedAddressArg + ingressLoadBalancer(e).PublicIPv4})
}

func assertTraefikTrustsOnlyTheIngressLoadBalancer(e *robotclustertest.Env, when string) {
	e.T.Helper()
	joined := slices.Collect(maps.Values(ingressLoadBalancer(e).PrivateIPs))
	require.Len(e.T, joined, 1, "the networks the ingress load balancer joined %s", when)
	assert.ElementsMatch(e.T, []string{
		"--entryPoints.web.proxyProtocol.trustedIPs=" + joined[0] + "/32",
		"--entryPoints.websecure.proxyProtocol.trustedIPs=" + joined[0] + "/32",
	}, regexp.MustCompile(`--entryPoints\.\w+\.proxyProtocol\.trustedIPs=\S*`).FindAllString(e.GitHub.RepoFiles(e.Repo())[traefikFile], -1),
		"the PROXY trust of Traefik's manifest on main %s", when)
}

func gatewayRows(e *robotclustertest.Env) []string {
	var rows []string
	for _, gw := range e.ByRole(controlplane.RoleGateway) {
		rows = append(rows, gw.Location+" "+gw.Labels[controlplane.KeyGatewayList]+" "+string(gw.Status))
	}
	return slices.Sorted(slices.Values(rows))
}

// reportGateways sends the next report, which reads each of failing not serving.
func reportGateways(e *robotclustertest.Env, failing ...string) {
	e.T.Helper()
	e.Failing = failing
	e.Now = e.Now.Add(report.Interval)
	e.ReportNodes()
}

// clusterKeys is each private key and token of the cluster's secrets as Talos writes it, and each long body line of a
// PEM key, which appears verbatim however a document indents it; certificates and ids are public, so it leaves them out.
func clusterKeys(e *robotclustertest.Env) (keys []string) {
	e.T.Helper()
	data, err := e.RenderedWorker().Secrets.Bytes()
	require.NoError(e.T, err)
	var bundle map[string]any
	require.NoError(e.T, yaml.Unmarshal(data, &bundle))
	var walk func(field string, node any)
	walk = func(field string, node any) {
		switch v := node.(type) {
		case map[string]any:
			for k, child := range v {
				walk(k, child)
			}
		case string:
			if field == "crt" || field == "id" {
				return
			}
			keys = append(keys, v)
			if pem, err := base64.StdEncoding.DecodeString(v); err == nil && strings.HasPrefix(string(pem), "-----BEGIN") {
				keys = append(keys, slices.DeleteFunc(strings.Split(string(pem), "\n"), func(line string) bool { return len(line) < 16 || strings.HasPrefix(line, "-----") })...)
			}
		}
	}
	walk("", bundle)
	require.NotEmpty(e.T, keys, "the cluster's secrets hold no key")
	return keys
}

// builtByAnEarlierRelease moves the cluster's identity labels off its network onto every gateway, where a cluster built
// before its network held them carries them, and returns the values it moved.
func builtByAnEarlierRelease(e *robotclustertest.Env) map[string]string {
	e.T.Helper()
	network := e.Network()
	identity := map[string]string{}
	labels := maps.Clone(network.Labels)
	for _, key := range []string{controlplane.KeyEnrolmentSHA256, controlplane.KeyIssuerBucket} {
		require.NotEmpty(e.T, labels[key], "the network's %s label before the move", key)
		identity[key] = labels[key]
		delete(labels, key)
	}
	require.NoError(e.T, e.Cloud.SetNetworkLabels(e.T.Context(), network.ID, labels))
	for _, gw := range e.ByRole(controlplane.RoleGateway) {
		labels := maps.Clone(gw.Labels)
		maps.Copy(labels, identity)
		require.NoError(e.T, e.Cloud.SetServerLabels(e.T.Context(), gw.ID, labels))
	}
	return identity
}

func observedAskingForARedrive(e *robotclustertest.Env, identity map[string]string) {
	e.T.Helper()
	cluster := e.Observe()
	assert.Equal(e.T, contract.Unknown, cluster.State, "detail: %s", cluster.StatusDetail)
	for key := range identity {
		assert.Contains(e.T, cluster.StatusDetail, "no "+key+" label", "the cluster's detail")
	}
	assert.True(e.T, cluster.Redrive, "the cluster's observe asks for a redrive: %s", cluster.StatusDetail)
	assert.Empty(e.T, cluster.Outputs, "the cluster's outputs while its network holds no identity label")
}

func settledWithTheOutputsOf(e *robotclustertest.Env, before contract.Observation) {
	e.T.Helper()
	after := e.Observe()
	assert.Equal(e.T, contract.Present, after.State, "detail: %s", after.StatusDetail)
	for _, name := range []string{"enrolmentTokenSha256", "issuerBucket", "issuerUrl"} {
		assert.Equal(e.T, before.Outputs[name], after.Outputs[name], "the cluster's output %s after the upgrade", name)
	}
}

func TestUpgrade_CarriesTheWholeComponentSetArgoCDsOneHourSyncLimitAmongItToAClusterThatHostsNoPlatformInOneCommitAndSettlesOnceArgoCDAppliedIt(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))

	commit := carriedCommit(e)

	assert.Equal(t, sortedReleasePaths(e), commit.Written, "what the commit wrote")
	assert.Subset(t, commit.Written, []string{"components/mitstack-node-report/manifest.yaml", "cluster/component-mitstack-node-report.yaml",
		"components/mitstack-cluster-tokens/manifest.yaml"}, "the node report's and the credentials' manifests among them")
	assert.Contains(t, commit.Message, observe.GitHubSubscriptionTrailer(hel1Sub), "the commit's trailer")
	assert.NotNil(t, e.Argo.Object(reportCronJob), "the node report's CronJob the cluster's API serves")
	assert.NotNil(t, e.Argo.Object(reportRole), "the node report's ClusterRole the cluster's API serves")
	assert.Equal(t, "3600", testutil.Field(t, e.Argo.Object(argoCDParams), "data", "controller.sync.timeout.seconds"), "the seconds after which the cluster's Argo CD ends a sync operation")
	assert.Contains(t, e.Observe().StatusDetail, "component Applications", "what the cluster's observe read back")
}

func TestUpgrade_OfAClusterWhoseEnvoyAddsSysAdminGivesEnvoyNetAdminAndBPFInItsPlace(t *testing.T) {
	t.Parallel()
	e, path := subscribedOnHel1(t), "components/cilium/manifest.yaml"
	e.GitHub.Plant(e.Repo(), path, strings.Replace(e.GitHub.RepoFiles(e.Repo())[path], "- BPF\n", "- SYS_ADMIN\n", 1))
	relabelGateways(e, "an-earlier-list")
	e.Progress()
	envoy := func() any {
		return testutil.Field(t, e.Argo.Object(ciliumEnvoy), "spec", "template", "spec", "containers", "0", "securityContext", "capabilities", "add")
	}
	require.Equal(t, []any{"NET_ADMIN", "SYS_ADMIN"}, envoy(), "the capabilities Argo CD's cilium-envoy adds before the upgrade")

	e.SettledUpgrade()

	assert.Equal(t, []any{"NET_ADMIN", "BPF"}, envoy(), "the capabilities Argo CD's cilium-envoy adds once it applied the upgrade's commit")
}

func TestUpgrade_CommitsTheComponentSetOnlyOnceEveryZonesGatewayIsBuiltFromTheNewList(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	from := commitCount(e)
	e.GitHub.OnCommit = func() []string { return gatewayRows(e) }

	final := rebuiltGateways(e)

	require.False(t, final.Pending, "the upgrade's last validate: %s", final.Detail)
	rows := gatewayRows(e)
	require.Len(t, rows, len(controlplane.Locations), "the gateways after the upgrade")
	for _, row := range rows {
		require.True(t, strings.HasSuffix(row, " "+string(controlplane.ServerRunning)), "a gateway after the upgrade: %s", row)
	}
	commits := commitsSince(e, from)
	require.Len(t, commits, 1, "the commits the upgrade landed")
	assert.Equal(t, rows, commits[0].Noted, "each zone's gateway when the component set was committed")
	assert.Len(t, e.EventsWith("deleted gateway"), len(controlplane.Locations), "the gateways the upgrade replaced first")
}

func TestUpgrade_GivesAHostingClusterHoldingTheLegacyHostingFilesEachComponentsApplicationTheBarmanCloudPluginsAmongThemAndTakesOutItsHostingFilesInTheSameCommit(t *testing.T) {
	t.Parallel()
	e := builtHoldingLegacyFiles(t)
	from := commitCount(e)

	commit := carriedCommit(e)
	_, settled := e.Driven("upgrade")

	assert.True(t, publishesIngressAddress(e), "Traefik's manifest on main names the ingress load balancer's address")
	assert.False(t, settled.Pending || settled.Err() != nil, "the upgrade run again and its settle check: %s", settled.Detail)
	assert.Len(t, commitsSince(e, from), 1, "the commits both upgrades landed")
	assert.Equal(t, rollout.LegacyFiles, commit.TakenOut, "what the commit took out")
	assert.Subset(t, commit.Written, []string{"components/mitstack-hosting-flows/manifest.yaml", "components/plugin-barman-cloud/manifest.yaml", "cluster/component-plugin-barman-cloud.yaml"}, "what the commit wrote")
	assert.Empty(t, slices.DeleteFunc(slices.Clone(rollout.LegacyFiles), func(p string) bool { return !holds(e, p) }), "legacy files held")
	assert.Contains(t, e.Observe().StatusDetail, "component Applications", "what the cluster's observe read back")
	assert.NotNil(t, e.Argo.Object(hostingFlows), "the hosting flows the cluster's API serves")
}

func TestSubscribe_RebuildsALostIngressLoadBalancerBeforeItCommitsTraefikWithTheNewAddress(t *testing.T) {
	t.Parallel()
	e := hostingOnHel1(t)
	lost := ingressLoadBalancer(e)
	require.NoError(t, e.Cloud.DeleteLoadBalancer(t.Context(), lost.ID))

	without := e.Observe()
	presentThroughHooks(t, e)

	assert.Contains(t, without.StatusDetail, "no ingress load balancer in "+controlplane.GatewayLocation, "what the observe names without it")
	require.NotEqual(t, lost.PublicIPv4, ingressLoadBalancer(e).PublicIPv4, "the replacement load balancer's address")
	assert.True(t, publishesIngressAddress(e), "Traefik's manifest on main names the replacement's address")
}

func TestSubscribe_CommitsATraefikThatTrustsAProxyHeaderOnlyFromTheAddressTheIngressLoadBalancerJoinedTheNetworkAt(t *testing.T) {
	t.Parallel()
	assertTraefikTrustsOnlyTheIngressLoadBalancer(hostingOnHel1(t), "after the subscribe")
}

func TestSubscribe_KeepsTraefikTrustingTheIngressLoadBalancerOnceALostOneIsRebuilt(t *testing.T) {
	t.Parallel()
	e := hostingOnHel1(t)
	require.NoError(t, e.Cloud.DeleteLoadBalancer(t.Context(), ingressLoadBalancer(e).ID))

	presentThroughHooks(t, e)

	assertTraefikTrustsOnlyTheIngressLoadBalancer(e, "after the rebuild")
}

func TestSubscribe_FailsNamingAnIngressLoadBalancerThatStandsWithoutAPublicAddress(t *testing.T) {
	t.Parallel()
	e := hostingOnHel1(t)
	e.Cloud.LoadBalancers[ingressLoadBalancer(e).ID].PublicIPv4 = ""

	err := e.Post("subscribe").Err()

	assert.ErrorContains(t, err, "the ingress load balancer in "+controlplane.GatewayLocation, "what a subscribe that cannot carry the release answers")
}

func TestUpgrade_ReadsTheClusterUnknownUntilTheNodeReportReadsTheReleaseBack(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	e.ArgoBehind = true

	e.Driven("upgrade")
	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "detail: %s", obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, "lists no Argo CD Application "+rollout.ApplicationPrefix, "why the cluster is not present")
}

func TestUpgrade_WhoseCarriedFileChangesOnMainReadsUnknownAndAsksForARedriveUntilTheNodeReportReadsTheReleaseBack(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	from := commitCount(e)
	e.ArgoBehind = true
	e.Driven("upgrade")
	require.Len(t, commitsSince(e, from), 1, "the commits the upgrade landed")
	changed := releasePaths(e)[0]
	carried := e.GitHub.RepoFiles(e.Repo())[changed]
	e.GitHub.Plant(e.Repo(), changed, "pushed after the carriage\n")

	obs, changedMain := e.Observe(), e.Post("validate")
	redriven := e.Post("subscribe")
	held := e.GitHub.RepoFiles(e.Repo())[changed]
	e.ArgoBehind = false
	e.Progress()
	readBack := e.Post("validate")

	assert.Equal(t, contract.Unknown, obs.State, "the cluster once main changed %s: %s", changed, obs.StatusDetail)
	assert.True(t, changedMain.Pending, "the settle check once main changed %s: %s", changed, changedMain.Detail)
	assert.True(t, changedMain.Redrive, "the settle check's redrive once main changed %s: %s", changed, changedMain.Detail)
	assert.NoError(t, redriven.Err(), "the re-driven subscribe")
	assert.Equal(t, carried, held, "%s after the re-driven subscribe", changed)
	assert.False(t, readBack.Pending, "the settle check once the node report reads the release back: %s", readBack.Detail)
}

func TestUpgrade_WhoseCarriedFileChangesOnMainWhileAGatewayFailsItsProbeReadsUnknownUntilTheCarriageCommitsAgain(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	e.Driven("upgrade")
	changed := releasePaths(e)[0]
	carried := e.GitHub.RepoFiles(e.Repo())[changed]
	e.GitHub.Plant(e.Repo(), changed, "pushed after the carriage\n")
	reportGateways(e, controlplane.GatewayAddresses["hel1"])

	obs, failing := e.Observe(), e.Post("validate")
	before := e.Changes()
	require.NoError(t, e.Post("subscribe").Err(), "a subscribe while the hel1 gateway fails its probe")
	changedBySubscribe := e.Changes() != before
	reportGateways(e)
	serving := e.Post("validate")
	require.NoError(t, e.Post("subscribe").Err(), "the subscribe once every gateway serves")

	assert.Equal(t, contract.Unknown, obs.State, "the cluster once main changed %s and hel1 failed its probe: %s", changed, obs.StatusDetail)
	assert.True(t, failing.Pending, "the settle check while hel1 fails its probe: %s", failing.Detail)
	assert.Equal(t, changedBySubscribe, failing.Redrive, "the redrive asked while hel1 fails its probe, against what a subscribe changed: %s", failing.Detail)
	assert.True(t, serving.Redrive, "the settle check's redrive once every gateway serves: %s", serving.Detail)
	assert.Equal(t, carried, e.GitHub.RepoFiles(e.Repo())[changed], "%s after the subscribe once every gateway serves", changed)
}

func TestUpgrade_OfAClusterAlreadyOnTheReleaseMakesNoCommitThoughItsLargestFilesPassTheContentsAPIsLimit(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	e.Driven("upgrade")
	from := commitCount(e)
	held := e.GitHub.RepoFiles(e.Repo())
	largest := slices.MaxFunc(releasePaths(e), func(a, b string) int { return len(held[a]) - len(held[b]) })

	upgrade, _ := e.Driven("upgrade")

	require.Greater(t, len(held[largest]), robotclustertest.ContentsLimit, "the release's largest file, which the contents API answers without its content")
	assert.False(t, upgrade.Pending, "the upgrade of a cluster already on the release: %s", upgrade.Detail)
	assert.Empty(t, commitsSince(e, from), "the commits the upgrade landed")
}

func TestUpgrade_WhoseCommitMainRefusedCommitsTheSetOnTheNextCall(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	from := commitCount(e)
	e.GitHub.RefuseRefUpdates = 1

	first, _ := e.Driven("upgrade")
	again := e.Post("subscribe")

	assert.Equal(t, http.StatusOK, again.Status, "the re-driven subscribe: %s", again.Detail)
	commits := commitsSince(e, from)
	require.Len(t, commits, 1, "the commits landed after main refused the first: %s", first.Detail)
	assert.Equal(t, sortedReleasePaths(e), commits[0].Written, "what the commit wrote")
	assert.Contains(t, e.GitHub.RepoFiles(e.Repo()), robotclustertest.MeanwhileFile, "the app's commit that moved main first")
}

func TestUpgrade_CommitsNothingOverAFileListingItCannotReadWhole(t *testing.T) {
	t.Parallel()
	for _, listing := range []string{`{"truncated":true,"tree":[]}`, `{"tree":[` + strings.Repeat(" ", robotcluster.MaxTreeAnswerBytes) + `]}`} {
		e := builtBefore(subscribedOnHel1(t))
		from := commitCount(e)
		e.GitHub.TreeListing = listing

		_, failed := e.Driven("upgrade")

		assert.Contains(t, failed.Detail, "cannot all be compared", "the upgrade drive's first failing answer over %.30s", listing)
		assert.Empty(t, commitsSince(e, from), "the commits the upgrade landed")
	}
}

func TestUpgrade_OnlyReplacesTheGatewaysOfARunningClusterAndGivesEachZoneInTurnTheReleasesMachineConfigurationThroughItsOwnRolloutJob(t *testing.T) {
	t.Parallel()
	e := builtHoldingLegacyFiles(t, trackMembers)
	onEarlierRelease(e)
	cloud, robotWrites, installs := e.Cloud.Resources(), len(e.Robot.Writes()), e.Installed()
	reads, imageServerRuns := e.Reads(), len(e.ImageServerRuns())
	old := gatewayServerIDs(e)
	from := commitCount(e)

	_, settled := e.Driven("upgrade")

	commits := commitsSince(e, from)
	carried := slices.IndexFunc(commits, writes(sortedReleasePaths(e)[0]))
	assert.GreaterOrEqual(t, carried, 0, "an upgrade commit carries the release's component set")
	earliest := carried + 1
	for _, path := range rolloutPaths(e) {
		wrote := slices.IndexFunc(commits, writes(path))
		tookOut := slices.IndexFunc(commits, func(c robotclustertest.Commit) bool { return slices.Contains(c.TakenOut, path) })
		assert.Len(t, slices.DeleteFunc(slices.Clone(commits), func(c robotclustertest.Commit) bool { return !writes(path)(c) }), 1, "the upgrade's commits that write %s", path)
		assert.GreaterOrEqual(t, wrote, earliest, "%s is written after the component set and once the zone before it is taken out", path)
		assert.Greater(t, tookOut, wrote, "a later commit takes %s out", path)
		earliest = tookOut
	}
	assert.Empty(t, e.Earlier, "the nodes the newest report reads on an earlier machine configuration")
	assert.False(t, settled.Pending, "the settle check once every node runs the release's machine configuration: %s", settled.Detail)
	assert.Equal(t, withoutResources(cloud, old), withoutResources(e.Cloud.Resources(), gatewayServerIDs(e)), "every Cloud resource but the gateways after the upgrade")
	for _, loc := range controlplane.Locations {
		assert.NotContains(t, old, gatewayIn(e, loc).ID, "the gateway in %s after the upgrade", loc)
	}
	assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes the upgrade made")
	assert.Equal(t, installs, e.Installed(), "worker installs the upgrade started")
	assert.Equal(t, reads, e.Reads(), "hardware reads of the written worker the upgrade started")
	assert.Equal(t, imageServerRuns, len(e.ImageServerRuns()), "image server Job runs the upgrade started")
	for _, c := range commits {
		assert.False(t, slices.ContainsFunc(c.Written, workerimage.IsDedicatedPath), "an upgrade commit writes an image server Job: %v", c.Written)
	}
}

func TestUpgrade_AHostingClusterOfTheReleaseBeforeHoldingThreeRecoveryFilesTakesTheTalosSecretsCronJobsThatCommitTheFourthAndRebuildsNothingButItsGateways(t *testing.T) {
	t.Parallel()
	e := builtEarlier(t, subscribedOnHel1(t, hostsPlatform(t), trackMembers))
	require.False(t, holds(e, robotclustertest.TalosSecretsFile), "the cluster of the release before holds %s", robotclustertest.TalosSecretsFile)
	cloud, creates, robotWrites, installs := e.Cloud.Resources(), len(e.Cloud.ServerSpecs), len(e.Robot.Writes()), e.Installed()
	old := gatewayServerIDs(e)
	from := commitCount(e)

	e.SettledUpgrade()

	escrow := slices.DeleteFunc(releasePaths(e), func(path string) bool { return !strings.Contains(path, talossecrets.Name) })
	require.NotEmpty(t, escrow, "the release carries no Talos secrets CronJobs")
	commits := commitsSince(e, from)
	for _, path := range escrow {
		assert.True(t, slices.ContainsFunc(commits, writes(path)), "the upgrade's commits write %s", path)
	}
	file, held := e.GitHub.RepoFiles(e.Repo())[robotclustertest.TalosSecretsFile]
	require.True(t, held, "the Talos secrets CronJobs committed no %s", robotclustertest.TalosSecretsFile)
	obs := e.Observe()
	assert.Equal(t, contract.Present, obs.State, "the cluster once the upgrade settled: %s", obs.StatusDetail)
	assert.Equal(t, file, obs.Outputs["talosSecrets"], "the cluster's talosSecrets output")
	assert.Equal(t, withoutResources(cloud, old), withoutResources(e.Cloud.Resources(), gatewayServerIDs(e)), "every Cloud resource but the gateways after the upgrade")
	for _, loc := range controlplane.Locations {
		assert.NotContains(t, old, gatewayIn(e, loc).ID, "the gateway in %s after the upgrade", loc)
	}
	assert.Equal(t, creates+len(controlplane.Locations), len(e.Cloud.ServerSpecs), "servers the upgrade created, one gateway per location")
	assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes the upgrade made")
	assert.Equal(t, installs, e.Installed(), "worker installs the upgrade started")
	assert.Equal(t, controlplane.Locations, e.ZonesRun(), "the zones whose rollout Job gave its nodes the release's machine configuration, in turn")
	assert.Empty(t, e.Earlier, "the nodes the newest report reads on an earlier machine configuration")
}

func TestUpgrade_ARunningClusterOfTheReleaseBeforeTakesTheKubeletServingApproverBeforeTheFirstZonesRolloutJobAndEveryZoneThenTakesTheRelease(t *testing.T) {
	t.Parallel()
	e := builtEarlier(t, subscribedOnHel1(t, trackMembers))
	for _, path := range approverFiles {
		e.GitHub.RemoveFile(e.Repo(), path)
	}
	e.SyncArgo()
	e.Progress()
	require.Nil(t, e.Argo.Object(approverDeployment), "the approver the cluster of the release before serves")
	from := commitCount(e)

	_, settled := e.Driven("upgrade")

	commits := commitsSince(e, from)
	approverAt := slices.IndexFunc(commits, writes(approverFiles[0]))
	require.GreaterOrEqual(t, approverAt, 0, "the upgrade's commit writing %s", approverFiles[0])
	assert.Greater(t, slices.IndexFunc(commits, writes(rolloutPaths(e)[0])), approverAt, "the commit writing the first zone's rollout comes after the one writing the approver")
	assert.NotNil(t, e.Argo.Object(approverDeployment), "the approver the cluster's API serves after the upgrade")
	assert.False(t, settled.Pending, "the settle check once every node runs the release's machine configuration: %s", settled.Detail)
	assert.Equal(t, controlplane.Locations, e.ZonesRun(), "the zones whose rollout Job gave its nodes the release's machine configuration, in turn")
	assert.Empty(t, e.Earlier, "the nodes the newest report reads on an earlier machine configuration")
}

func TestUpgrade_CommitsNoKeyOfTheClustersSecretsToTheClusterRepositoryInAnyFileItWrites(t *testing.T) {
	t.Parallel()
	e := builtHoldingLegacyFiles(t, trackMembers)
	onEarlierRelease(e)
	from := commitCount(e)

	e.SettledUpgrade()

	commits := commitsSince(e, from)
	for _, path := range rolloutPaths(e) {
		require.True(t, slices.ContainsFunc(commits, writes(path)), "the upgrade commits the rollout %s among %d commits", path, len(commits))
	}
	keys := clusterKeys(e)
	for _, c := range commits {
		for path, content := range c.Content {
			for i, key := range keys {
				assert.False(t, strings.Contains(content, key), "the commit %q writes key %d of the cluster's secrets to %s", c.Message, i, path)
			}
		}
	}
}

func TestUpgrade_ARunningClusterAskedForOneControlPlaneServerIsRefusedNamingTheThreeItWasSubscribedWith(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t, func(e *robotclustertest.Env) { e.Config.DeclaredSize = 0 })
	resources, robotWrites := e.Cloud.Resources(), len(e.Robot.Writes())
	e.Params["controlPlaneSize"] = "1"

	upgrade := e.Post("upgrade")
	validate := e.Post("validate")

	for _, a := range []robotclustertest.Answer{upgrade, validate} {
		assert.Equal(t, http.StatusBadRequest, a.Status, "the %s answer: %s", a.Op, a.Detail)
		assert.Contains(t, a.Detail, "refused:control-plane-size-fixed", "the %s answer", a.Op)
		assert.Contains(t, a.Detail, "subscribed with controlPlaneSize 3, and a control plane keeps its size after subscribe", "the %s answer", a.Op)
	}
	assert.True(t, maps.Equal(resources, e.Cloud.Resources()), "the Cloud resources the refused upgrade left")
	assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes the refused upgrade made")
}

func TestUpgrade_ARunningCx23ClusterTakesTheListCx23Cpx22AndCreatesAndDeletesNoServer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		soldOut []string
	}{
		{name: "with cx23 orderable everywhere"},
		{name: "with cx23 sold out everywhere", soldOut: []string{"cx23"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := subscribedOnHel1(t, withParam("serverType", "cx23"))
			e.Cloud.SoldOut = tc.soldOut
			resources, creates := e.Cloud.Resources(), len(e.Cloud.ServerSpecs)
			e.Params["serverType"] = "cx23,cpx22"

			upgrade := e.Post("upgrade")
			e.Progress()
			settled := e.Post("validate")

			require.Equal(t, http.StatusOK, upgrade.Status, "the upgrade: %s", upgrade.Detail)
			require.Equal(t, http.StatusOK, settled.Status, "the settle check: %s", settled.Detail)
			assert.False(t, settled.Pending, "the settle check after the upgrade: %s", settled.Detail)
			assert.True(t, maps.Equal(resources, e.Cloud.Resources()), "the Cloud resources the upgrade left")
			assert.Equal(t, creates, len(e.Cloud.ServerSpecs), "servers the upgrade created")
			for _, node := range e.ByRole(controlplane.RoleNode) {
				assert.Equal(t, "cx23", node.ServerType, "the node in %s after the upgrade", node.Location)
			}
		})
	}
}

func TestObserve_OfAClusterWhoseMainLacksAComponentFileAndHoldsARetiredOneNamesTheFileTheNextSubscribeWritesAndTheOneItRemoves(t *testing.T) {
	t.Parallel()
	e := settledCloudOnly(t)
	e.EnsureOrWait("the subscribe that carries the release")
	lacking := sortedReleasePaths(e)[0]
	retired := rollout.ComponentsDir + "/retired-part/manifest.yaml"
	e.GitHub.RemoveFile(e.Repo(), lacking)
	e.GitHub.Plant(e.Repo(), retired, "kind: ConfigMap\n")

	obs := e.Observe()

	assert.Regexp(t, "writes [^;]*"+regexp.QuoteMeta(lacking), obs.StatusDetail, "the file main lacks")
	assert.Regexp(t, "removes [^;]*"+regexp.QuoteMeta(retired), obs.StatusDetail, "the file the release no longer carries")
	assert.NotContains(t, obs.StatusDetail, "the Hetzner key changed", "a carriage whose token is unchanged")
}

func TestValidate_AClusterWhoseRepositoryHoldsNoComponentSetReadsPresentAndAsksForNoRedrive(t *testing.T) {
	t.Parallel()
	e := builtHoldingLegacyFiles(t)
	from := commitCount(e)
	reportGateways(e)

	v := e.Post("validate")

	require.Equal(t, http.StatusOK, v.Status, "the validate: %s", v.Detail)
	assert.False(t, v.Pending, "the validate of a cluster whose repository holds no component set: %s", v.Detail)
	assert.False(t, v.Redrive, "a redrive would carry the component set without an upgrade")
	assert.Empty(t, commitsSince(e, from), "the commits a validate landed")
}

func TestValidate_AClusterHoldingAnEarlierReleasesComponentReadsPresentUntilItsUpgrade(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	e.Driven("upgrade")
	relabelGateways(e, "an-earlier-list")
	e.GitHub.Plant(e.Repo(), releasePaths(e)[0], string(components.HostingPolicies()[0].Bytes))
	e.Progress()

	v := e.Post("validate")

	assert.False(t, v.Pending, "the validate of a cluster Argo CD holds an earlier release on: %s", v.Detail)
	assert.False(t, v.Redrive, "a redrive would carry the release without an upgrade")
}

func TestRenderingOf_RendersAgainAReleaseWhoseHandoverJobsRunAnotherToolsImage(t *testing.T) {
	t.Parallel()
	k := onHel1Server(t).Cluster
	repo := clusterrepo.For(robotclustertest.Owner, robotclustertest.App)

	earlier, err := k.RenderingOf(rollout.Release{Components: components.HostingPolicies(), ToolsImage: carriedTools, RepoURL: repo.URL()}, repo.FullName())
	require.NoError(t, err)
	current, err := k.RenderingOf(rollout.Release{Components: components.HostingPolicies(), ToolsImage: tools.Image, RepoURL: repo.URL()}, repo.FullName())
	require.NoError(t, err)

	assert.NotEqual(t, earlier.Blobs(), current.Blobs(), "the files of one component set whose handover Jobs run %s and then %s", carriedTools, tools.Image)
}

func TestSubscribe_CommitsForAComponentThatStatesAResourceDefinitionAHandoverJobThatWaitsOnArgoCDsFieldManagerAndNamesNoAnnotation(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	jobs := testutil.Kind(testutil.Documents(t, []byte(e.GitHub.RepoFiles(e.Repo())["components/cilium-policy-crd/manifest.yaml"])), "Job")
	require.Len(t, jobs, 1, "the handover Job of a component that states a resource definition")
	env := testutil.ContainerEnv(t, testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0"))
	assert.Contains(t, env["HANDOVER_OBJECTS"], "CustomResourceDefinition", "the objects the Job hands over")
	assert.Equal(t, rollout.ArgoCDManager, env["HANDOVER_ARGOCD_MANAGER"], "the field manager whose apply the Job waits for")
	assert.NotContains(t, env, "HANDOVER_ARGOCD_ANNOTATION", "the annotation Argo CD gives no resource definition")
}

func TestUpgrade_OfAClusterTheReleaseBeforeUpgradedChangesNothingOnASubscribeAndCommitsOnlyTheFilesThisReleaseChangesOrAdds(t *testing.T) {
	t.Parallel()
	e, changed := builtOnCarriedTools(t)
	gateways := gatewayServerIDs(e)
	before, from := e.Changes(), commitCount(e)

	subscribe, observed, validated := e.Post("subscribe"), e.Observe(), e.Post("validate")

	require.NoError(t, subscribe.Err(), "a subscribe before the upgrade")
	assert.Equal(t, before, e.Changes(), "what a subscribe, an observe and a validate before the upgrade wrote")
	assert.Empty(t, commitsSince(e, from), "the commits a subscribe before the upgrade landed")
	assert.Equal(t, gateways, gatewayServerIDs(e), "the gateways after a subscribe before the upgrade")
	assert.Equal(t, contract.Present, observed.State, "the cluster before its upgrade while main holds the earlier release: %s", observed.StatusDetail)
	assert.NotContains(t, observed.StatusDetail, "component Applications", "the observe before the upgrade reads no component set back")
	assert.False(t, validated.Pending, "the validate before the upgrade: %s", validated.Detail)
	assert.False(t, validated.Redrive, "a redrive would carry the release without an upgrade")

	commit := carriedCommit(e)

	for _, loc := range controlplane.Locations {
		assert.NotContains(t, gateways, gatewayIn(e, loc).ID, "the gateway in %s after the upgrade", loc)
	}
	assert.Equal(t, changed, commit.Written, "what the commit wrote")
	assert.Empty(t, commit.TakenOut, "what the commit took out")
	assert.Equal(t, contract.Present, e.Observe().State, "the cluster once the upgrade settled")
	assert.Contains(t, e.Observe().StatusDetail, "component Applications", "what the cluster's observe read back once the upgrade settled")
}

func TestValidate_OfAnUpgradeNamingASignerListThePolicyCannotHoldIsRefusedNamingTheEntryAndChangesNothing(t *testing.T) {
	t.Parallel()
	const entry = "ghcr.io/example/shop-web|https://token.actions.githubusercontent.com"
	e := subscribedOnHel1(t)
	resources, files := e.Cloud.Resources(), e.GitHub.RepoFiles(e.Repo())
	e.Params[robotcluster.ParamSigners] = entry

	dryRun := e.Post("validate")

	require.Error(t, dryRun.Err(), "the validate of an upgrade naming signers %q", entry)
	assert.Contains(t, dryRun.Detail, entry, "the refusal names the entry the policy cannot hold")
	assert.Contains(t, dryRun.Detail, "holds 2 fields", "the refusal says why the policy cannot hold the entry")
	assert.True(t, maps.Equal(resources, e.Cloud.Resources()), "the Cloud resources the validate left")
	assert.Equal(t, files, e.GitHub.RepoFiles(e.Repo()), "the cluster repository after the validate")
}

func TestUpgrade_AClusterWhoseGatewaysAloneHoldItsIdentityLabelsReadsUnknownAsksForARedriveAndTheUpgradeCopiesThemOntoItsNetwork(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	before := e.Observe()
	identity := builtByAnEarlierRelease(e)
	resources, creates := e.Cloud.Resources(), len(e.Cloud.ServerSpecs)

	observedAskingForARedrive(e, identity)
	validate := e.Post("validate")
	networkAfterReads := e.Network()

	require.Equal(t, http.StatusOK, validate.Status, "the validate: %s", validate.Detail)
	assert.True(t, validate.Pending, "the validate: %s", validate.Detail)
	assert.True(t, validate.Redrive, "the validate asks the engine to re-drive: %s", validate.Detail)
	for key := range identity {
		assert.Empty(t, networkAfterReads.Labels[key], "the network's %s label after the observe and the validate", key)
	}

	upgrade := e.Post("upgrade")
	e.Progress()
	settled := e.Post("validate")

	require.Equal(t, http.StatusOK, upgrade.Status, "the upgrade: %s", upgrade.Detail)
	require.Equal(t, http.StatusOK, settled.Status, "the settle check: %s", settled.Detail)
	assert.False(t, settled.Pending, "the settle check after the upgrade: %s", settled.Detail)
	assert.False(t, settled.Redrive, "the settle check after the upgrade asks for no redrive: %s", settled.Detail)
	network := e.Network()
	for key, value := range identity {
		assert.Equal(t, value, network.Labels[key], "the network's %s label after the upgrade", key)
	}
	settledWithTheOutputsOf(e, before)
	left := e.Cloud.Resources()
	delete(resources, network.ID)
	delete(left, network.ID)
	assert.True(t, maps.Equal(resources, left), "the Cloud resources beside the network the upgrade left")
	assert.Equal(t, creates, len(e.Cloud.ServerSpecs), "servers the upgrade created")
}

func TestUpgrade_AClusterOfAnEarlierReleaseWhoseGatewaysAloneHoldItsIdentityLabelsTakesOnlyTheCopyOnARedrivenSubscribeAndTheUpgradeReplacesItsGatewaysAndSettles(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	before := e.Observe()
	builtBefore(e)
	from := commitCount(e)
	identity := builtByAnEarlierRelease(e)
	gateways, creates := gatewayRows(e), len(e.Cloud.ServerSpecs)

	observedAskingForARedrive(e, identity)
	redriven := e.Post("subscribe")

	require.Equal(t, http.StatusOK, redriven.Status, "the redriven subscribe: %s", redriven.Detail)
	for key, value := range identity {
		assert.Equal(t, value, e.Network().Labels[key], "the network's %s label after the redriven subscribe", key)
	}
	assert.Equal(t, gateways, gatewayRows(e), "the gateways after the redriven subscribe")
	assert.Equal(t, creates, len(e.Cloud.ServerSpecs), "servers the redriven subscribe created")
	assert.Empty(t, commitsSince(e, from), "the commits the redriven subscribe landed")

	final := rebuiltGateways(e)

	require.False(t, final.Pending, "the upgrade's last validate: %s", final.Detail)
	assert.Len(t, e.EventsWith("deleted gateway"), len(controlplane.Locations), "the gateways the upgrade replaced")
	assert.Len(t, commitsSince(e, from), 1, "the commits the upgrade landed")
	settledWithTheOutputsOf(e, before)
}
