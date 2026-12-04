package robotcluster_test

// A Cloud pool whose autoscaler is on scales inside its cluster: the operator orders and records no Cloud worker, seals
// the connection's token to the certificate its own cluster reports, first proves the project holds the cluster alone,
// reads the pool's size from the node report, and on removal stops the autoscaler before it deletes the servers.

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/scaling"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func autoscaled(e *robotclustertest.Env) {
	cloudOnly(e)
	e.Config.Autoscaler = true
	e.Params["cloudPoolMin"], e.Params["cloudPoolMax"] = "2", "6"
}

func settledAutoscaled(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, cloudOnlySub, autoscaled)
	obs, err := e.Settle()
	require.NoError(t, err, "the install: %s", obs.StatusDetail)
	e.EnsureOrWait("the subscribe that carries the release")
	return e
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

func TestAutoscaler_AReportNamingAnotherSubscriptionCannotChangeTheCertificateTheTokenIsSealedTo(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	before := e.GitHub.RepoFiles(e.Repo())[tokenFile]
	_, otherCert, err := components.NewSealedSecretsKeyPair(e.Now)
	require.NoError(t, err)
	foreign := e.Report()
	foreign["subscriptionId"] = "sub_ffffffffffff"
	foreign["sealingCertificate"] = string(otherCert)
	e.Now = e.Now.Add(time.Minute)
	e.SendReport(foreign)

	e.EnsureOrWait("a subscribe after the foreign report")

	assert.Equal(t, before, e.GitHub.RepoFiles(e.Repo())[tokenFile], "the token stays sealed to the cluster's own certificate")
	token, _ := sealedToken(e)
	assert.Equal(t, e.HetznerToken, token)
}

func TestAutoscaler_WaitsWithNoTokenUntilItsClusterReportsTheCertificateAndSaysSo(t *testing.T) {
	t.Parallel()
	e := robotclustertest.New(t, cloudOnlySub, autoscaled)
	e.NoSealingCert = true
	for range 40 {
		if err := e.Ensure(); err != nil {
			require.True(t, robotclustertest.Waiting(err), "a subscribe while no certificate is reported: %v", err)
		}
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
	}

	obs := e.Observe()

	_, held := sealedToken(e)
	assert.False(t, held, "no token is sealed before the cluster reports its own certificate")
	said := obs.StatusDetail
	if obs.Unhealthy != nil {
		said += " " + obs.Unhealthy.Cause
	}
	assert.Contains(t, said, "Sealed Secrets certificate", "the cluster says what the autoscaler waits for")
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

func TestAutoscaler_APoolTypeWhoseDiskCannotHoldTheWorkerImageIsRefusedBeforeAnyChangeNamingIt(t *testing.T) {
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
}

func TestAutoscaler_OrdersNoServerWhilePodsWaitAndAsksForNoRedrive(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), image)
	orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), image)
	e.WaitingPods = []map[string]any{runnerAsking("runner-small", "1", "1Gi")}

	for range 5 {
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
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
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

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
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs := e.Observe()

	require.NotNil(t, obs.Unhealthy, "a full pool while pods wait: %s", obs.StatusDetail)
	assert.Equal(t, scaling.CauseAtMaximum, obs.Unhealthy.Cause)
}

func TestAutoscaler_AnUpdateEmptiesAndDeletesEachWorkerOnAnOldImageOneAtATime(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	oldImage := image + 1000
	old := []controlplane.Server{
		orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), oldImage),
		orderAsTheAutoscaler(e, e.Plane().Name("steady-fsn1"), oldImage),
	}
	current := orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), image)
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	left := len(old)
	for range 60 {
		e.EnsureOrWait("a subscribe of the Update")
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
		remaining := 0
		for _, s := range old {
			if _, ok := e.Cloud.Servers[s.ID]; ok {
				remaining++
			}
		}
		require.GreaterOrEqual(t, remaining, left-1, "no two old workers go in one step")
		left = remaining
		if left == 0 {
			break
		}
	}

	assert.Zero(t, left, "every worker on the old image is deleted")
	_, kept := e.Cloud.Servers[current.ID]
	assert.True(t, kept, "a worker on the current image stays")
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
