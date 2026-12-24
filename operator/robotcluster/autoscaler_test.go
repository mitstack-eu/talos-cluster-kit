package robotcluster_test

// A Cloud pool whose autoscaler is on scales inside its cluster: the operator orders and records no Cloud worker, seals
// the connection's token to the certificate its own cluster reports, first proves the project holds the cluster alone,
// reads the pool's size from the node report, and on removal stops the autoscaler before it deletes the servers.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/scaling"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func autoscaled(e *robotclustertest.Env) {
	cloudOnly(e)
	e.Config.Autoscaler = true
	e.Params["cloudPoolMin"], e.Params["cloudPoolMax"] = "2", "6"
}

func settledAutoscaled(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	return settleWithRelease(robotclustertest.New(t, cloudOnlySub, append(opts, autoscaled)...))
}

var tokenFile = rollout.ComponentFile(components.AutoscalerTokenComponent)

// sealedToken opens the token the cluster repository holds for the autoscaler with the cluster's own key.
func sealedToken(e *robotclustertest.Env) (string, bool) {
	e.T.Helper()
	held, ok := e.GitHub.RepoFiles(e.Repo())[tokenFile]
	if !ok {
		return "", false
	}
	sealed := testutil.Kind(testutil.Documents(e.T, []byte(held)), "SealedSecret")
	require.Len(e.T, sealed, 1, "the file carries one SealedSecret beside its marker")
	opened := testutil.Unseal(e.T, e.SealingKeyPEM, sealed[0])
	assert.Equal(e.T, components.AutoscalerNamespace+"/"+components.AutoscalerSecret, opened.Namespace+"/"+opened.Name)
	return opened.Data[components.AutoscalerTokenItem], true
}

// workerImage is the snapshot the cluster's Cloud workers boot.
func workerImage(e *robotclustertest.Env) int64 {
	e.T.Helper()
	p := e.Plane()
	p.API = e.Cloud
	st, err := p.Read(context.Background())
	require.NoError(e.T, err)
	image, ok := st.WorkerSnapshot()
	require.True(e.T, ok, "the cluster holds its worker image")
	return image.ID
}

// orderAsTheAutoscaler adds a running Cloud worker the way the autoscaler orders one: the cluster's labels and its
// group's, booted from image, with no member key.
func orderAsTheAutoscaler(e *robotclustertest.Env, group string, image int64) controlplane.Server {
	e.T.Helper()
	labels := e.Plane().Labels(controlplane.RoleCloudWorker)
	labels["hcloud/node-group"] = group
	id := e.Cloud.NextID()
	s := controlplane.Server{ID: id, Name: group + "-" + strings.Repeat("a", 8) + string(rune('a'+id%26)), Location: "fsn1",
		Status: controlplane.ServerRunning, Labels: labels, ImageID: image, Created: e.Now}
	e.Cloud.Servers[id] = &s
	return s
}

func TestAutoscaler_AClusterWhoseAutoscalerIsOnOrdersAndRecordsNoCloudWorker(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)

	assert.Empty(t, e.ByRole(controlplane.RoleCloudWorker), "the autoscaler orders the pool's servers, the operator none")
	for _, spec := range e.Cloud.ServerSpecs {
		assert.NotEqual(t, string(controlplane.RoleCloudWorker), spec.Labels[controlplane.KeyRole], "the operator created Cloud worker %s", spec.Name)
	}
	for _, r := range e.Created {
		assert.False(t, strings.HasPrefix(r.Name, robotcluster.ResourceCloudWorker), "the operator records no Cloud worker, and recorded %s", r.Name)
	}
	_, held := e.GitHub.RepoFiles(e.Repo())[rollout.ComponentFile(components.AutoscalerName)]
	assert.True(t, held, "the cluster repository carries the autoscaler")
}

func TestAutoscaler_SealsTheConnectionsTokenToTheCertificateItsOwnClusterReports(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)

	token, held := sealedToken(e)

	require.True(t, held, "the cluster repository holds the sealed token")
	assert.Equal(t, e.HetznerToken, token, "the Hetzner connection's own token, its one source")
	assert.NotContains(t, e.GitHub.RepoFiles(e.Repo())[tokenFile], e.HetznerToken, "no file carries the token in the clear")
	for _, event := range e.EventsSoFar() {
		assert.NotContains(t, event, e.HetznerToken, "no event carries the token")
	}
}

func TestAutoscaler_TheSameTokenCommitsNothingAndARotatedTokenReachesTheSecretOnTheNextSubscribe(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	head := e.GitHub.Head(e.Repo())

	e.EnsureOrWait("a subscribe with the same token")

	assert.Equal(t, head, e.GitHub.Head(e.Repo()), "the token sealed to the same certificate is not sealed again")

	e.HetznerToken = "hetzner-token-rotated-for-tests"
	e.EnsureOrWait("a subscribe with the rotated token")

	token, _ := sealedToken(e)
	assert.Equal(t, "hetzner-token-rotated-for-tests", token)
}

func TestAutoscaler_ARotatedTokenReadsAsTheHetznerKeyChangedNamingItsFileAndTheAutoscalersAndAnUpdateAsTheRepair(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	e.HetznerToken = "hetzner-token-rotated-for-tests"

	obs := e.Observe()

	assert.Contains(t, obs.StatusDetail, "the Hetzner key changed", "why the cluster is not present")
	assert.Contains(t, obs.StatusDetail, tokenFile, "the file the next subscribe writes")
	assert.Contains(t, obs.StatusDetail, "restarts the autoscaler on it through "+autoscalerFile, "the autoscaler's file, written for the same key")
	assert.Contains(t, obs.StatusDetail, "an Update rolls it out", "the repair")
	assert.Equal(t, 2, strings.Count(obs.StatusDetail, ".yaml"), "the files named beside the token's and the autoscaler's: %s", obs.StatusDetail)
}

func TestAutoscaler_ARotatedTokenRollsTheAutoscalersPodInTheSameSubscribeAndTheSameTokenKeepsItsManifest(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	before := e.GitHub.RepoFiles(e.Repo())[autoscalerFile]

	e.EnsureOrWait("a subscribe with the same token")

	assert.Equal(t, before, e.GitHub.RepoFiles(e.Repo())[autoscalerFile], "the same token keeps the autoscaler's manifest")

	e.HetznerToken = "hetzner-token-rotated-for-tests"
	e.EnsureOrWait("a subscribe with the rotated token")

	files := e.GitHub.RepoFiles(e.Repo())
	rolled := autoscalerPodTemplate(t, files[autoscalerFile])
	assert.NotEqual(t, autoscalerPodTemplate(t, before), rolled, "the autoscaler reads its token only as its pod starts")
	mark := components.SealedFor(components.HeldAutoscalerToken([]byte(files[tokenFile])))
	require.NotEmpty(t, mark, "the sealed token carries its mark")
	annotations, _ := testutil.Field(t, rolled, "metadata", "annotations").(map[string]any)
	assert.Contains(t, slices.Collect(maps.Values(annotations)), any(mark), "the pod template names the token the Secret holds")
	wait := testutil.Named(t, testutil.Documents(t, []byte(files[autoscalerFile])), "Job", components.AutoscalerTokenWait)
	assert.Equal(t, mark, testutil.Field(t, wait, "spec", "template", "metadata", "annotations", components.SealedForAnnotation),
		"Argo CD rolls the pod only once the Secret carries the same mark")
	assert.True(t, components.MarksItsSecret(components.HeldAutoscalerToken([]byte(files[tokenFile]))), "the Secret the token opens to carries the mark")
}

func TestAutoscaler_ATokenSealedBeforeItsSecretCarriedTheMarkIsSealedAnewOnceWithoutSayingTheKeyChanged(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	e.GitHub.Plant(e.Repo(), tokenFile, withoutSecretMark(t, e.GitHub.RepoFiles(e.Repo())[tokenFile]))

	said := e.Observe().StatusDetail
	e.EnsureOrWait("a subscribe with the same token")

	files := e.GitHub.RepoFiles(e.Repo())
	assert.True(t, components.MarksItsSecret(components.HeldAutoscalerToken([]byte(files[tokenFile]))),
		"the token wait would otherwise hold the autoscaler back until its sync fails")
	token, _ := sealedToken(e)
	assert.Equal(t, e.HetznerToken, token)
	assert.Contains(t, said, tokenFile, "the reading names the file the next subscribe writes")
	assert.NotContains(t, said, "the Hetzner key changed", "the key is the same one")
	head := e.GitHub.Head(e.Repo())
	e.EnsureOrWait("a second subscribe with the same token")
	assert.Equal(t, head, e.GitHub.Head(e.Repo()), "a token that marks its Secret is not sealed again")
}

func TestAutoscaler_AClusterWhoseMainLacksTheTokenFileReadsAsHoldingNoSealedKeyAndTheNextSubscribeSealsIt(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	e.GitHub.RemoveFile(e.Repo(), tokenFile)

	said := e.Observe().StatusDetail
	e.EnsureOrWait("the subscribe that seals the token")

	assert.Contains(t, said, "main holds no sealed Hetzner key for the autoscaler yet", "why the cluster is not present")
	assert.Contains(t, said, tokenFile, "the file the next subscribe writes")
	assert.NotContains(t, said, "the Hetzner key changed", "no key was held to change")
	token, ok := sealedToken(e)
	require.True(t, ok, "the next subscribe commits the sealed token")
	assert.Equal(t, e.HetznerToken, token)
}

func TestAutoscaler_ATokenWhoseSecretCarriesNoMarkLeavesTheTokenWaitNothingToWaitForWhileNoReportCarriesTheCertificate(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	unmarked := withoutSecretMark(t, e.GitHub.RepoFiles(e.Repo())[tokenFile])
	e.GitHub.Plant(e.Repo(), tokenFile, unmarked)
	e.NoSealingCert = true
	for range robotclustertest.ReportsKept {
		sendAMinuteOn(e, e.Report())
	}

	e.EnsureOrWait("a subscribe while no kept report carries the certificate")

	files := e.GitHub.RepoFiles(e.Repo())
	assert.False(t, components.MarksItsSecret(components.HeldAutoscalerToken([]byte(files[tokenFile]))), "no certificate to seal the token anew to")
	wait := testutil.Named(t, testutil.Documents(t, []byte(files[autoscalerFile])), "Job", components.AutoscalerTokenWait)
	assert.Empty(t, testutil.Field(t, wait, "spec", "template", "metadata", "annotations", components.SealedForAnnotation),
		"a mark the Secret never carries would fail every sync of the autoscaler")
}

func withoutSecretMark(t *testing.T, file string) string {
	t.Helper()
	docs := testutil.Documents(t, []byte(file))
	for _, doc := range docs {
		if doc["kind"] == "SealedSecret" {
			delete(testutil.Field(t, doc, "spec").(map[string]any), "template")
		}
	}
	return string(testutil.Stream(t, docs...))
}

var autoscalerFile = rollout.ComponentFile(components.AutoscalerName)

// autoscalerPodTemplate is the pod template of the autoscaler's Deployment in manifest.
func autoscalerPodTemplate(t *testing.T, manifest string) map[string]any {
	t.Helper()
	deployment := testutil.Named(t, testutil.Documents(t, []byte(manifest)), "Deployment", components.AutoscalerName)
	return testutil.Field(t, deployment, "spec", "template").(map[string]any)
}

func TestAutoscaler_AReportNamingAnotherSubscriptionCannotChangeTheCertificateTheTokenIsSealedTo(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	before := e.GitHub.RepoFiles(e.Repo())[tokenFile]
	_, otherCert, err := components.NewSealedSecretsKeyPair(e.Now)
	require.NoError(t, err)
	foreign := e.Report()
	foreign["subscriptionId"] = "sub_ffffffffffff"
	foreign["sealingCertificate"] = string(otherCert)
	sendAMinuteOn(e, foreign)

	e.EnsureOrWait("a subscribe after the foreign report")

	assert.Equal(t, before, e.GitHub.RepoFiles(e.Repo())[tokenFile], "the token stays sealed to the cluster's own certificate")
	token, _ := sealedToken(e)
	assert.Equal(t, e.HetznerToken, token)
}

// waitingForCertificate is an autoscaled cluster whose reports have carried no certificate for 40 subscribe rounds.
func waitingForCertificate(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, cloudOnlySub, autoscaled)
	e.NoSealingCert = true
	for range 40 {
		if err := e.Ensure(); err != nil {
			require.True(t, robotclustertest.Waiting(err), "a subscribe while no certificate is reported: %v", err)
		}
		passAMinute(e)
	}
	return e
}

func statusSaid(e *robotclustertest.Env) string {
	obs := e.Observe()
	if obs.Unhealthy != nil {
		return obs.StatusDetail + " " + obs.Unhealthy.Cause
	}
	return obs.StatusDetail
}

func TestAutoscaler_WaitsWithNoTokenUntilItsClusterReportsTheCertificateAndSaysSo(t *testing.T) {
	t.Parallel()
	e := waitingForCertificate(t)

	said := statusSaid(e)

	_, held := sealedToken(e)
	assert.False(t, held, "no token is sealed before the cluster reports its own certificate")
	assert.Contains(t, said, "Sealed Secrets certificate", "the cluster says what the autoscaler waits for")
}

func TestAutoscaler_WaitsSayingWhyItsOwnClustersNewestReportCouldNotReadTheCertificate(t *testing.T) {
	t.Parallel()
	const why = `the read of the controller's certificate ended with exit status 1: no endpoints available for service "sealed-secrets-controller"`
	e := waitingForCertificate(t)
	foreign := e.Report()
	foreign["subscriptionId"] = "sub_ffffffffffff"
	foreign["sealingCertificateUnread"] = "another cluster's reason"
	own := e.Report()
	own["sealingCertificateUnread"] = why
	sendAMinuteOn(e, own)
	sendAMinuteOn(e, foreign)

	if err := e.Ensure(); err != nil {
		require.True(t, robotclustertest.Waiting(err), "a subscribe while the read fails: %v", err)
	}
	said := statusSaid(e)

	_, held := sealedToken(e)
	assert.False(t, held, "no token is sealed while the cluster cannot read its certificate")
	assert.Contains(t, said, why, "the cluster says why its report carries no certificate, so a read that cannot succeed is not taken for a wait")
	assert.NotContains(t, said, "another cluster's reason")
}

func TestAutoscaler_AProjectHoldingAnotherServerIsRefusedBeforeAnyChangeNamingItAndNoToken(t *testing.T) {
	t.Parallel()
	e := robotclustertest.New(t, cloudOnlySub, autoscaled)
	id := e.Cloud.NextID()
	e.Cloud.Servers[id] = &controlplane.Server{ID: id, Name: "ci-box", Location: "fsn1", Status: controlplane.ServerRunning,
		Labels: map[string]string{"team": "ops"}}

	err := e.Ensure()

	refused := refusedAs(t, err, controlplane.RefusalProjectShared)
	assert.Contains(t, refused.Detail, "ci-box team=ops", "the refusal names the server by its name and labels")
	assert.NotContains(t, err.Error(), e.HetznerToken, "the refusal never carries the token")
	assert.Empty(t, e.Cloud.ServerSpecs, "no server is created")
	assert.Empty(t, e.Cloud.NetworkSpecs, "no network is created")
}

func TestAutoscaler_AServerThatJoinsTheProjectLaterRefusesTheNextUpgradeAndLeavesThePoolAsItIs(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	kept := orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), image)
	head := e.GitHub.Head(e.Repo())
	id := e.Cloud.NextID()
	e.Cloud.Servers[id] = &controlplane.Server{ID: id, Name: "ci-box", Location: "fsn1", Status: controlplane.ServerRunning}

	err := e.Ensure()

	refused := refusedAs(t, err, controlplane.RefusalProjectShared)
	assert.Contains(t, refused.Detail, "ci-box (no labels)")
	_, still := e.Cloud.Servers[kept.ID]
	assert.True(t, still, "the pool's worker stays")
	assert.Equal(t, head, e.GitHub.Head(e.Repo()), "nothing is committed")
}

func TestAutoscaler_ARequestListsTheProjectsServersOnceForTheClusterAndItsProjectGuard(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), workerImage(e))

	t.Run("a validate", func(t *testing.T) {
		made := listsOfOneRequest(e, func(ctx context.Context) { validate(t, ctx, e, e.Desired()) })
		assert.Equal(t, 1, made["ListServers"], "the server listings of one validate, among its reads %v", made)
	})
	t.Run("a subscribe that changes nothing", func(t *testing.T) {
		writes := e.Cloud.Writes()
		made := listsOfOneRequest(e, func(ctx context.Context) {
			_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
			assert.NoError(t, err, "the subscribe of a cluster that is already present")
			observeEach(t, ctx, e, e.Desired())
		})
		assert.Equal(t, writes, e.Cloud.Writes(), "the Cloud writes of a subscribe that changes nothing")
		assert.Equal(t, 1, made["ListServers"], "the server listings of one subscribe that changes nothing, among its reads %v", made)
	})
}

func boundToACockpit(e *robotclustertest.Env) {
	e.Bindings = map[string]map[string]string{"scaleway.cockpit": cockpitOutputs}
}

var cockpitOutputs = map[string]string{"otlpTokenHeader": "X-TOKEN",
	"otlpMetricsEndpoint": "https://0f1e2d3c.metrics.cockpit.fr-par.scw.cloud/otlp/v1/metrics",
	"otlpLogsEndpoint":    "https://0f1e2d3c.logs.cockpit.fr-par.scw.cloud/otlp/v1/logs"}

// planeWithACockpit is e's plane with the telemetry of the Cockpit boundToACockpit binds.
func planeWithACockpit(e *robotclustertest.Env) controlplane.Plane {
	e.T.Helper()
	p := e.Plane()
	p.Telemetry = components.TelemetryExport{Resource: "scaleway.cockpit", MetricsEndpoint: cockpitOutputs["otlpMetricsEndpoint"],
		LogsEndpoint: cockpitOutputs["otlpLogsEndpoint"], TokenHeader: cockpitOutputs["otlpTokenHeader"]}
	return p
}

// freshRoom is what a fresh server of serverType offers a job beside every DaemonSet the kit renders for e's pool,
// with the Collector of the Cockpit it is bound to among them.
func freshRoom(e *robotclustertest.Env, serverType string) components.ServerRoom {
	e.T.Helper()
	p := planeWithACockpit(e)
	p.API = e.Cloud
	daemons, err := p.DaemonSetPods()
	require.NoError(e.T, err)
	var names []string
	for _, d := range daemons {
		names = append(names, d.Name)
	}
	require.Contains(e.T, strings.Join(names, " "), "mitstack-telemetry-node", "the DaemonSets the room leaves out hold the Collector's")
	room, err := pools.RunnerRoom(context.Background(), p, pools.Pools{Cloud: pools.CloudPool{ServerTypes: []string{serverType},
		Locations: []string{"fsn1"}, Max: 6}}, nil, nil)
	require.NoError(e.T, err)
	require.Len(e.T, room.CloudPoolTypes, 1)
	return room.CloudPoolTypes[0]
}

func TestAutoscaler_APoolTypeTheAutoscalerCannotUseIsRefusedBeforeAnyChangeNamingItWithItsFigures(t *testing.T) {
	t.Parallel()
	t.Run("a type whose disk cannot hold the worker image", func(t *testing.T) {
		t.Parallel()
		e := settledAutoscaled(t)
		head := e.GitHub.Head(e.Repo())
		e.Params["cloudPoolServerTypes"] = "cx23,cpx32"

		err := e.Ensure()

		refused := refusedAs(t, err, "server-type-too-small")
		assert.Contains(t, refused.Detail, "cx23 has a 40 GB disk", "the refusal names the type and its disk")
		assert.Contains(t, refused.Detail, "the worker image's 160 GB", "and the image it cannot boot")
		assert.NotContains(t, refused.Detail, "cpx32 has", "a type that holds the image is not named")
		assert.Equal(t, head, e.GitHub.Head(e.Repo()), "nothing is committed")
	})
	t.Run("a type that holds no small job beside the DaemonSets the pool runs, the Collector's included", func(t *testing.T) {
		t.Parallel()
		e := robotclustertest.New(t, cloudOnlySub, autoscaled, withRunners(sharedPool), boundToACockpit, cloudPoolOf("cx43,cpx22", 6))

		err := e.Ensure()

		refused := refusedAs(t, err, "runner-room-misfit")
		assert.Contains(t, refused.Detail, "the node groups' type "+freshRoom(e, "cpx22").String(),
			"the refusal names the type with what a fresh one offers beside the rendered DaemonSets")
		assert.Contains(t, refused.Detail, components.SmallRunner.String(), "and what a small job asks")
		assert.NotContains(t, refused.Detail, "cx43 offers", "a type that holds every size is not named")
		assert.Empty(t, e.Cloud.ServerSpecs, "no server is created")
		assert.Empty(t, e.Cloud.NetworkSpecs, "no network is created")
	})
	t.Run("a type whose servers do not fit the pool's minimum under its processor ceiling", func(t *testing.T) {
		t.Parallel()
		e := robotclustertest.New(t, cloudOnlySub, autoscaled, withRunners(sharedPool), cloudPoolOf("cx43,cx53", 6), withParam("cloudPoolMaxProcessors", "24"))

		err := e.Ensure()

		refused := refusedAs(t, err, "processor-ceiling-too-low")
		assert.Contains(t, refused.Detail, "2 cx53 have 32 processors", "the refusal names the type and what the pool's minimum of it has")
		assert.Contains(t, refused.Detail, "cloudPoolMaxProcessors is 24", "and the ceiling")
		assert.NotContains(t, refused.Detail, "cx43", "a type whose minimum fits is not named")
		assert.Empty(t, e.Cloud.ServerSpecs, "no server is created")
	})
	t.Run("a type a job size needs that never fits beside the pool's minimum of a type too small for it", func(t *testing.T) {
		t.Parallel()
		e := robotclustertest.New(t, cloudOnlySub, cloudOnly, withRunners(sharedPool), cloudPoolOf("cpx32,cx43", 4), withParam("cloudPoolMaxProcessors", "11"))

		err := e.Ensure()

		refused := refusedAs(t, err, "processor-ceiling-too-low")
		assert.Contains(t, refused.Detail, "1 cpx32 and the cx43 a large job needs have 12 processors")
		assert.NotContains(t, refused.Detail, "small job", "a size every type holds is not named")
		assert.Empty(t, e.Cloud.ServerSpecs, "no server is created")
	})
}

func TestPool_ACeilingOnProcessorsIsRefusedOnAClusterWhoseAutoscalerIsOffSinceNothingWouldKeepIt(t *testing.T) {
	t.Parallel()
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly, withParam("cloudPoolMaxProcessors", "80"))

	err := e.Ensure()

	refused := refusedAs(t, err, "invalid-param")
	assert.Contains(t, refused.Detail, "cloudPoolMaxProcessors")
	assert.Empty(t, e.Cloud.ServerSpecs, "no server is created")
}

// coresTotal is the limit the autoscaler the cluster repository holds keeps the whole cluster's processors within.
func coresTotal(e *robotclustertest.Env) string {
	e.T.Helper()
	deployment := testutil.Named(e.T, heldObjects(e), "Deployment", components.AutoscalerName)
	for _, c := range testutil.Field(e.T, deployment, "spec", "template", "spec", "containers").([]any) {
		args, _ := c.(map[string]any)["args"].([]any)
		for _, arg := range args {
			if limit, ok := strings.CutPrefix(fmt.Sprint(arg), "--cores-total="); ok {
				return limit
			}
		}
	}
	return ""
}

func TestConfig_RunnersUnderAProcessorCeilingRunAsManyJobsAsItHoldsAndTheAutoscalerKeepsItBesideTheControlPlane(t *testing.T) {
	t.Parallel()
	e := settledRunners(t, cloudPoolOf("cx43,cx53", 20), withParam("cloudPoolMaxProcessors", "80"))
	node := e.Cloud.Servers[nodeIn(e, "fsn1").ID]

	node.ServerType, node.Processors = "cx32", 4
	e.ReportNodes()
	obs := e.Observe()

	assert.Equal(t, "0:84", coresTotal(e), "the pool's 80 processors and the 4 of the one cx33 control-plane node")
	assert.Equal(t, map[string]int{"mitstack-ci": 20, "mitstack-ci-medium": 20, "mitstack-ci-large": 10}, scaleSetMaxima(t, e), "what ten cx43s hold")
	require.Equal(t, contract.Present, obs.State, "a node whose type Hetzner stopped publishing keeps the processors it has: %s", obs.StatusDetail)
	assert.True(t, strings.HasPrefix(obs.StatusDetail, "runners at once: small 20, medium 20 and large 10 within 80 Cloud processors, on 10 cx43 "), obs.StatusDetail)
}

func TestAutoscaler_OrdersNoServerWhilePodsWaitAndAsksForNoRedrive(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), image)
	orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), image)
	e.WaitingPods = []map[string]any{runnerAsking("runner-small", "1", "1Gi")}

	for range 5 {
		passAMinute(e)
		e.EnsureOrWait("a subscribe while a pod waits")
	}
	obs := e.Observe()

	assert.Len(t, e.ByRole(controlplane.RoleCloudWorker), 2, "the autoscaler grows the pool, the operator never")
	assert.False(t, obs.Redrive, "no engine call is asked for to grow the pool")
}

func TestAutoscaler_ThePoolsStatusCountsTheCloudWorkersTheNodeReportReads(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), image)
	orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), image)
	orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), image)
	reportAMinuteOn(e)

	obs := e.Observe()

	assert.Contains(t, obs.StatusDetail, "the autoscaler runs 3 Cloud workers, between 2 and 6", "the count the newest node report reads")
}

func TestAutoscaler_APoolAtItsMaximumWhilePodsWaitReadsUnhealthy(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	for range 6 {
		orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), image)
	}
	e.WaitingPods = []map[string]any{runnerAsking("runner-small", "1", "1Gi")}
	reportAMinuteOn(e)

	obs := e.Observe()

	require.NotNil(t, obs.Unhealthy, "a full pool while pods wait: %s", obs.StatusDetail)
	assert.Equal(t, scaling.CauseAtMaximum, obs.Unhealthy.Cause)
}

func TestAutoscaler_APoolAtItsProcessorCeilingWhilePodsWaitReadsUnhealthyAndOneWithRoomForAServerDoesNot(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t, withParam("cloudPoolMaxProcessors", "14"))
	unpublished := orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx41-fsn1"), workerImage(e))
	e.Cloud.Servers[unpublished.ID].ServerType, e.Cloud.Servers[unpublished.ID].Processors = "cpx41", 8
	e.WaitingPods = []map[string]any{runnerAsking("runner-small", "1", "1Gi")}
	reportAMinuteOn(e)
	roomy := e.Observe()

	published := orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), workerImage(e))
	e.Cloud.Servers[published.ID].ServerType = "cpx32"
	reportAMinuteOn(e)
	full := e.Observe()

	assert.Nil(t, roomy.Unhealthy, "6 of 14 processors are free, so a 4-processor cpx32 is on its way")
	assert.Contains(t, roomy.StatusDetail, "the autoscaler runs 1 Cloud workers, between 2 and 6 and within 14 processors")
	require.NotNil(t, full.Unhealthy, "a pool with 2 processors free while pods wait: %s", full.StatusDetail)
	assert.Equal(t, scaling.CauseAtProcessorCeiling, full.Unhealthy.Cause)
	assert.Contains(t, full.Unhealthy.Detail, "12 of the 14 processors", "the detail says how full the pool is")
	assert.Contains(t, full.Unhealthy.Detail, "runner-small", "and names the waiting pod")
}

// settleBudget is the time mitstack gives the block's subscription to finish before it marks the subscription failed.
const settleBudget = 90 * time.Minute

// retirerEnv is the environment of the retirer the autoscaler's pod in the cluster repository runs.
func retirerEnv(e *robotclustertest.Env) map[string]string {
	e.T.Helper()
	held, ok := e.GitHub.RepoFiles(e.Repo())[rollout.ComponentFile(components.AutoscalerName)]
	require.True(e.T, ok, "the cluster repository carries the autoscaler")
	deployment := testutil.Named(e.T, testutil.Documents(e.T, []byte(held)), "Deployment", components.AutoscalerName)
	for _, c := range testutil.Field(e.T, deployment, "spec", "template", "spec", "containers").([]any) {
		if c.(map[string]any)["name"] != "retirer" {
			continue
		}
		env := map[string]string{}
		for _, v := range testutil.Field(e.T, c, "env").([]any) {
			if value, ok := v.(map[string]any)["value"].(string); ok {
				env[v.(map[string]any)["name"].(string)] = value
			}
		}
		return env
	}
	require.FailNow(e.T, "the autoscaler's pod runs no retirer")
	return nil
}

func TestAutoscaler_AnUpdateOfAPoolAtItsMaximumIsDoneInsideTheSettleBudgetAndLeavesEachOldWorkerToTheRetirer(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	var old []controlplane.Server
	for range 6 {
		old = append(old, orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), image+1000))
	}
	reportAMinuteOn(e)
	start := e.Now

	done := false
	for !done && e.Now.Sub(start) < settleBudget {
		err := e.Ensure()
		if err != nil && !robotclustertest.Waiting(err) {
			require.NoError(t, err, "a subscribe of the Update")
		}
		done = err == nil && e.Observe().State == contract.Present
		if !done {
			progressAMinute(e)
		}
	}

	require.True(t, done, "the Update of a pool at its maximum of 6 workers is done before the settle budget of %s ends: %s",
		settleBudget, e.Observe().StatusDetail)
	for _, s := range old {
		_, kept := e.Cloud.Servers[s.ID]
		assert.True(t, kept, "the operator deletes no worker of the pool, so the Update waits on none, and %s is gone", s.Name)
	}
	assert.Equal(t, fmt.Sprint(image), retirerEnv(e)["WORKER_IMAGE"],
		"the retirer in the cluster empties and deletes each worker on an image other than the current one, after the Update is done")
}

// backingOff is the autoscaler's status while Hetzner refuses its orders for group with code.
func backingOff(group, code string) string {
	return fmt.Sprintf(`autoscalerStatus: Running
nodeGroups:
- name: %s
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: cloudProviderError
      errorMessage: 'failed to create all servers: could not create server type cpx32 in region fsn1: refused (%s, 5f2a9b0e77c14d3a)'
`, group, code)
}

func TestAutoscaler_AnOrderHetznerRefusesReadsUnhealthyNamingHetznersCodeAndTheNodeGroup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ code, cause string }{
		{"resource_limit_exceeded", "the project's server limit is reached"},
		{"resource_unavailable", "the location has no capacity for the server type"},
		{"placement_error", "the location has no capacity for the server type"},
		{"unauthorized", "the project's Hetzner Cloud API token is invalid or lacks write access"},
		{"rate_limit_exceeded", "the Hetzner Cloud API rate-limited the call or answered a server error"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			t.Parallel()
			e := settledAutoscaled(t)
			group := e.Plane().Name("burst-cpx32-fsn1")
			r := e.Report()
			r["autoscalerStatus"] = backingOff(group, tc.code)
			sendAMinuteOn(e, r)

			obs := e.Observe()

			require.NotNil(t, obs.Unhealthy, "a refused order: %s", obs.StatusDetail)
			assert.Equal(t, tc.cause, obs.Unhealthy.Cause, "the cause the catalogue type declares for Hetzner's code")
			assert.Contains(t, obs.Unhealthy.Detail, "Hetzner refused the autoscaler's order for the node group "+group+" with "+tc.code)
		})
	}
}

func TestAutoscaler_RefusedOrdersForTwoGroupsNameBothAndALongMessageIsCutBetweenCharacters(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	first, second := e.Plane().Name("burst-cpx32-fsn1"), e.Plane().Name("burst-cpx32-nbg1")
	r := e.Report()
	r["autoscalerStatus"] = strings.Replace(backingOff(first, "resource_limit_exceeded"), "refused (", strings.Repeat("€", 300)+" refused (", 1) +
		strings.TrimPrefix(backingOff(second, "resource_unavailable"), "autoscalerStatus: Running\nnodeGroups:\n")
	sendAMinuteOn(e, r)

	obs := e.Observe()

	require.NotNil(t, obs.Unhealthy, "two refused orders: %s", obs.StatusDetail)
	assert.Equal(t, "the project's server limit is reached", obs.Unhealthy.Cause, "the first refused group's code names the cause")
	assert.True(t, utf8.ValidString(obs.Unhealthy.Detail), "the detail holds no half of a character: %q", obs.Unhealthy.Detail)
	assert.Contains(t, obs.Unhealthy.Detail, "Hetzner refused the autoscaler's order for the node group "+first+" with resource_limit_exceeded")
	assert.Contains(t, obs.Unhealthy.Detail, second+" with resource_unavailable", "a second group in backoff is named too")
}

func TestAutoscaler_ANodeObjectWhoseServerIsGoneCountsNeitherInThePoolsSizeNorTowardItsMaximum(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	for range 5 {
		orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), image)
	}
	e.WaitingPods = []map[string]any{runnerAsking("runner-small", "1", "1Gi")}
	r := e.Report()
	nodes := r["nodes"].([]map[string]any)
	left := maps.Clone(nodes[len(nodes)-1])
	left["name"], left["ready"] = e.Plane().Name("burst-cpx32-fsn1")+"-0dead", false
	r["nodes"] = append(nodes, left)
	sendAMinuteOn(e, r)

	obs := e.Observe()

	assert.Contains(t, obs.StatusDetail, "the autoscaler runs 5 Cloud workers, between 2 and 6",
		"the Node object the autoscaler left behind when it deleted its server is no Cloud worker")
	if obs.Unhealthy != nil {
		assert.NotEqual(t, scaling.CauseAtMaximum, obs.Unhealthy.Cause, "5 servers of 6 hold no maximum: %s", obs.Unhealthy.Detail)
	}
}

func TestAutoscaler_RemovalDeletesEveryServerCarryingTheClustersLabelsAndNoOther(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), image)
	orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), image)
	id := e.Cloud.NextID()
	e.Cloud.Servers[id] = &controlplane.Server{ID: id, Name: "ci-box", Location: "fsn1", Status: controlplane.ServerRunning}

	var err error
	for range 30 {
		if err = e.Delete(); err == nil {
			break
		}
		require.True(t, robotclustertest.Waiting(err), "the unsubscribe: %v", err)
		e.Now = e.Now.Add(time.Minute)
		e.Cloud.Advance(10*time.Minute, 3*time.Minute)
	}

	require.NoError(t, err)
	assert.Empty(t, e.Cloud.Selected(t, e.Plane().Selector()), "no server carrying the cluster's labels is left")
	_, kept := e.Cloud.Servers[id]
	assert.True(t, kept, "a server without the cluster's labels stays")
}
