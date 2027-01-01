package robotcluster_test

// The cluster keeps its gateway CA as the block's own secret, replaces a gateway as its certificate nears its end or once it
// stops serving, and deletes one only while the others read serving.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/redundancy"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func renewalPoint(e *robotclustertest.Env, gw controlplane.Server) time.Time {
	lapses, err := strconv.ParseInt(gw.Labels[controlplane.KeyGatewayCertExpires], 10, 64)
	require.NoError(e.T, err, "the label of gateway %d naming when its certificate lapses", gw.ID)
	return time.Unix(lapses, 0).Add(-controlplane.GatewayCertRenewBefore)
}

func planeAndState(e *robotclustertest.Env) (controlplane.Plane, controlplane.State) {
	e.T.Helper()
	p, err := e.Cluster.PlaneFor(e.Cloud, e.Desired())
	require.NoError(e.T, err, "the subscription's plane")
	st, err := p.Read(context.Background())
	require.NoError(e.T, err, "the subscription's resources")
	return p, st
}

// releasePaths is each file of the release the cluster's plane renders.
func releasePaths(e *robotclustertest.Env) []string {
	e.T.Helper()
	p, st := planeAndState(e)
	if p.GatewayCA == nil {
		ca, err := gateway.NewCA(e.Now, time.Hour, []netip.Addr{netip.MustParseAddr(controlplane.GatewayAddress)})
		require.NoError(e.T, err, "a gateway CA")
		p.GatewayCA = &ca
	}
	repo := clusterrepo.For(robotclustertest.Owner, robotclustertest.App)
	release, err := robotcluster.ReleaseFor(p, st, e.Params[robotcluster.ParamHostsPlatform] == "true", repo)
	require.NoError(e.T, err, "the release")
	files, err := release.Files(e.Repo())
	require.NoError(e.T, err, "the release's files")
	var paths []string
	for _, f := range files {
		paths = append(paths, f.Path)
	}
	return paths
}

// builtBefore takes the release's files out of the cluster repository and Argo CD and labels the gateways as built from
// another list, as a cluster of an earlier release stands before its upgrade.
func builtBefore(e *robotclustertest.Env) *robotclustertest.Env {
	e.T.Helper()
	for _, path := range releasePaths(e) {
		e.GitHub.RemoveFile(e.Repo(), path)
	}
	e.SyncArgo()
	e.RelabelGateways("an-earlier-list")
	e.Progress()
	return e
}

// rebuiltGateways drives an upgrade with failing read not serving, and requires it to end on no re-driven subscribe.
func rebuiltGateways(e *robotclustertest.Env, failing ...string) robotclustertest.Answer {
	e.T.Helper()
	e.Failing = failing
	upgrade, last := e.Driven("upgrade")
	require.NoError(e.T, upgrade.Err(), "the upgrade")
	require.NotEqual(e.T, "subscribe", last.Op, "a re-driven subscribe: %s", last.Detail)
	return last
}

func TestSubscribe_KeepsTheGatewayCAAsTheBlocksOwnSecretAndRecordsEachCertificate(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)

	key := e.Own[robotcluster.OwnGatewayCAKey]
	require.Contains(t, key, "PRIVATE KEY", "the CA key the platform keeps")
	body := strings.Split(strings.TrimSpace(key), "\n")[1]
	for _, spec := range e.Cloud.ServerSpecs {
		assert.NotContains(t, robotclustertest.PlainUserData(t, spec.UserData), body, "the user data of %s", spec.Name)
	}
	for path, content := range e.GitHub.RepoFiles(e.Repo()) {
		assert.NotContains(t, content, body, "the repository's %s", path)
	}
	assert.NotContains(t, e.RenderedWorker().GatewayCA, body, "the cluster the worker is rendered from")
	for _, loc := range controlplane.Locations {
		assert.NoError(t, e.VerifiesUnderTheKeptCA(gatewayIn(e, loc)), "the certificate of the gateway in %s", loc)
	}
	issued := e.EventsWith("issued the certificate")
	require.Len(t, issued, len(controlplane.Locations), "certificate events")
	assert.Regexp(t, `^issued the certificate of the gateway in fsn1 at 10\.0\.0\.2: serial [0-9a-f]+, valid from \S+Z until \S+Z, renewed by replacing the gateway from \S+Z$`, issued[0])
}

func TestValidate_AsksForARedriveOnceAGatewaysCertificateReachesItsRenewalPointAndTheRedrivesReplaceEachGatewayUnderTheKeptCA(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	kept, gateways := maps.Clone(e.Own), e.ByRole(controlplane.RoleGateway)
	old := gatewayServerIDs(e)
	e.Now = renewalPoint(e, slices.MaxFunc(gateways, func(a, b controlplane.Server) int { return renewalPoint(e, a).Compare(renewalPoint(e, b)) }))
	e.ReportNodes()

	first, last := e.Driven("validate")
	for began := e.Now; last.Err() == nil && len(e.EventsWith("deleted gateway")) < len(gateways) && e.Now.Sub(began) < e.SettleBudget(); {
		_, last = e.Driven("validate")
	}

	require.NoError(t, last.Err(), "the validates and subscribes of the renewal")
	assert.True(t, first.Pending && first.Redrive, "the validate at the renewal point answered pending %t, redrive %t: %s", first.Pending, first.Redrive, first.Detail)
	assert.Equal(t, kept, e.Own, "the own secrets after the renewal")
	for _, loc := range controlplane.Locations {
		gw := gatewayIn(e, loc)
		assert.NotContains(t, old, gw.ID, "the gateway in %s after the renewal", loc)
		assert.NoError(t, e.VerifiesUnderTheKeptCA(gw), "the certificate of the replacement in %s", loc)
		assert.True(t, renewalPoint(e, gw).After(e.Now), "the replacement in %s reaches its renewal point at %s, by %s", loc, renewalPoint(e, gw), e.Now)
	}
}

func TestUpgrade_SignsEachReplacementGatewaysCertificateFromTheKeyALaterRequestCarriesAndNamesTheReadingsEachDeletionRestsOn(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	kept := maps.Clone(e.Own)
	old := gatewayServerIDs(e)
	issued := len(e.EventsWith("issued the certificate"))

	final := rebuiltGateways(e)

	require.False(t, final.Pending, "the upgrade's last validate: %s", final.Detail)
	assert.Equal(t, kept, e.Own, "the own secrets after the upgrade")
	for _, loc := range controlplane.Locations {
		gw := gatewayIn(e, loc)
		assert.NotContains(t, old, gw.ID, "the gateway in %s was not replaced", loc)
		assert.NoError(t, e.VerifiesUnderTheKeptCA(gw), "the certificate of the replacement in %s", loc)
	}
	deleted, others := strings.Join(e.EventsWith("deleted gateway"), "\n"), len(controlplane.Locations)*(len(controlplane.Locations)-1)
	assert.Equal(t, len(controlplane.Locations), strings.Count(deleted, "deleted gateway"), "deletion events")
	assert.Equal(t, []int{others, others}, []int{strings.Count(deleted, " read serving at "), strings.Count(deleted, "(the node report received at ")},
		"each deletion's readings of the other gateways, and their reports: %s", deleted)
	assert.Len(t, e.EventsWith("issued the certificate"), issued+len(controlplane.Locations), "certificate events")
}

func TestUpgrade_ThatNoReportReadsServingReplacesTheFirstReplacementOnceAndWaitsOnItsSuccessorNamingItTheNewestReportAndItsDeadline(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	others := []int64{gatewayIn(e, "nbg1").ID, gatewayIn(e, "hel1").ID}

	final := rebuiltGateways(e, controlplane.GatewayAddress)
	newest := e.Reports[len(e.Reports)-1].ReceivedAt.UTC().Format(time.RFC3339)
	successor := gatewayIn(e, controlplane.GatewayLocation)
	e.Now = successor.Created.Add(gateway.Deadline)
	e.ReportNodes()
	require.NoError(t, e.Converge(), "a subscribe once the successor runs past its deadline")
	overdue := e.Observe().StatusDetail

	require.True(t, final.Pending, "the upgrade settled on a gateway no report read serving: %s", final.Detail)
	require.NotNil(t, final.Observed(robotcluster.ResourceCluster), "the last validate's observe of the cluster")
	waiting, id := final.Observed(robotcluster.ResourceCluster).StatusDetail, strconv.FormatInt(successor.ID, 10)
	assert.Contains(t, waiting, "gateway "+id+" in fsn1, built from this release's list, has not been read serving since its creation")
	assert.Contains(t, waiting, "the node report received at "+newest+" reads its mirror not answering")
	assert.Contains(t, overdue, "gateway "+id+" in fsn1 runs past its deadline at ", "the wait past the successor's deadline")
	deleted := e.EventsWith("deleted gateway")
	require.Len(t, deleted, 2, "fsn1's gateway from the earlier list and its first replacement, and none after: %s", deleted)
	assert.True(t, strings.HasPrefix(deleted[1], "deleted gateway "+successor.Labels[controlplane.KeyGatewayReplaces]+" in fsn1, which runs past its deadline at "),
		"the deletion of the first replacement, which the successor names: %s", deleted[1])
	assert.Equal(t, 2, strings.Count(deleted[1], " read serving at "), "the other two gateways read serving, which that deletion rests on: %s", deleted[1])
	assert.Equal(t, others, []int64{gatewayIn(e, "nbg1").ID, gatewayIn(e, "hel1").ID}, "nbg1's and hel1's gateways, which the upgrade keeps while fsn1's does not serve")
}

func TestValidate_NamesThePlanesStepThatDeletesAGatewayPastItsDeadlineOnceTheOthersReadServingAndTheSubscribeTakesIt(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	failed := gatewayIn(e, "hel1")
	e.Now = failed.Created.Add(gateway.Deadline)
	e.Failing = []string{controlplane.GatewayAddresses["hel1"]}
	e.ReportNodes()
	require.NoError(t, e.Converge(), "a subscribe on the first reading not serving")
	assert.Contains(t, e.Observe().StatusDetail, fmt.Sprintf("gateway %d in hel1 is not read serving", failed.ID), "the status after the first reading not serving")
	e.Now = e.Now.Add(report.Interval)
	e.ReportNodes()
	require.NoError(t, e.Converge(), "the subscribe that begins the replacement")
	e.Now = e.Now.Add(report.Interval)
	e.ReportNodes()

	validate := e.Post("validate")
	subscribe := e.Post("subscribe")

	require.NoError(t, subscribe.Err())
	require.NotNil(t, validate.Observed(robotcluster.ResourceCluster), "the validate's observe of the cluster")
	assert.True(t, validate.Redrive, "the validate asked for no subscribe: %s", validate.Detail)
	assert.Contains(t, validate.Observed(robotcluster.ResourceCluster).StatusDetail, "the next subscribe takes the step to delete the gateway in hel1, which runs past its deadline at ")
	assert.Len(t, e.EventsWith(fmt.Sprintf("deleted gateway %d in hel1, which runs past its deadline", failed.ID)), 1, "deletion events")
}

func TestObserve_AClusterWithAGatewayASubscribeReplacesAndNoSnapshotBucketReadsDownNamingBothUntilTheGatewayIsReplacedAndThenDegraded(t *testing.T) {
	t.Parallel()
	e := hostingOnHel1(t)
	failed := gatewayIn(e, "hel1")
	e.Now = failed.Created.Add(gateway.Deadline)
	// The block deletes no gateway while another does not serve, so the cluster stays down on both.
	e.Failing = []string{controlplane.GatewayAddresses["nbg1"], controlplane.GatewayAddresses["hel1"]}
	for range 4 {
		e.Now = e.Now.Add(report.Interval)
		e.ReportNodes()
		e.EnsureOrWait("a subscribe while two gateways do not serve")
	}

	down := e.ObservePresent("while two gateways do not serve")
	e.Failing = []string{controlplane.GatewayAddresses["hel1"]}
	e.SubscribeUntil("the subscribes until hel1's gateway is gone", func() bool { return !slices.Contains(gatewayServerIDs(e), failed.ID) })
	e.Failing = nil
	repaired := e.SettlePresent()

	require.NotNil(t, down.Unhealthy, "a gateway a subscribe replaces reads down: %s", down.StatusDetail)
	assert.Equal(t, controlplane.CauseGatewayOverdue, down.Unhealthy.Cause)
	assert.True(t, strings.HasPrefix(down.Unhealthy.Detail, "gateway "+strconv.FormatInt(gatewayIn(e, "nbg1").ID, 10)+" in nbg1"),
		"the failed gateway leads the detail, which the platform cuts short after a long cause: %s", down.Unhealthy.Detail)
	assert.Contains(t, down.Unhealthy.Detail, "also "+noSnapshotBucket, "the cause no subscribe repairs")
	assert.Equal(t, noSnapshotBucket, requireDegraded(t, repaired).Cause, "the cause left once the gateways serve")
}

func heldReports(err error, reports ...observe.NodeReport) *robotcluster.GatewayReports {
	return robotcluster.NewGatewayReports(func(context.Context) ([]observe.NodeReport, error) { return reports, err })
}

func TestGatewayReports_ReadNoMirrorServingThatTheOutsideProbeReadBeforeTheGatewaysCreation(t *testing.T) {
	t.Parallel()
	created := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	g := heldReports(nil, observe.NodeReport{ReceivedAt: created.Add(5 * time.Minute),
		Body: []byte(`{"gateways":[{"address":"10.0.0.2","passed":true,"connection":"served","probedAt":"2026-11-08T09:59:00Z"}]}`)})

	reading, err := g.ReadGateway(context.Background(), "10.0.0.2", created)

	require.NoError(t, err)
	assert.False(t, reading.Serving, "the old gateway's reading counted for its replacement")
	assert.Contains(t, reading.Detail, "the outside probe last read the gateway at 10.0.0.2 at 2026-11-08T09:59:00Z, not after 2026-11-08T10:00:00Z")
}

func TestGatewayReports_NameTheProbesEarlierReadingNotServingOnlyWhenTwoInARowAtDifferentTimesFoundTheGatewayNotServing(t *testing.T) {
	t.Parallel()
	created := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	const (
		down      = `"passed":false,"connection":"refused","probedAt":"2026-11-08T%s:00Z","reason":"refused"`
		serving   = `"passed":true,"connection":"served","probedAt":"2026-11-08T%s:00Z"`
		noReading = `"passed":false,"reason":"the outside probe last wrote at %s, over 15 minutes before this report"`
	)
	// reports holds a report every five minutes from 10:05, each with its reading of the gateway probed at the time it names.
	reports := func(readings ...string) []observe.NodeReport {
		var sent []observe.NodeReport
		for i, reading := range readings {
			body := `{"gateways":[{"address":"10.0.0.3","passed":true,"probedAt":"2026-11-08T10:01:00Z"},{"address":"10.0.0.2",` + reading + `}]}`
			sent = append(sent, observe.NodeReport{ReceivedAt: created.Add(time.Duration(i+1) * 5 * time.Minute), Body: []byte(body)})
		}
		return sent
	}
	probed := func(reading, at string) string { return fmt.Sprintf(reading, at) }
	at := func(minute int) time.Time { return created.Add(time.Duration(minute) * time.Minute) }

	for name, tc := range map[string]struct {
		reports []observe.NodeReport
		want    time.Time
	}{
		"two readings in a row":                        {reports(probed(down, "10:03"), probed(down, "10:08")), at(3)},
		"three, of which the nearest counts":           {reports(probed(down, "10:03"), probed(down, "10:08"), probed(down, "10:13")), at(8)},
		"one reading":                                  {reports(probed(down, "10:03")), time.Time{}},
		"one reading three reports repeat":             {reports(probed(down, "10:03"), probed(down, "10:03"), probed(down, "10:03")), time.Time{}},
		"a second reading after a repeated one":        {reports(probed(down, "10:03"), probed(down, "10:03"), probed(down, "10:13")), at(3)},
		"a reading serving in between":                 {reports(probed(down, "10:03"), probed(serving, "10:08"), probed(down, "10:13")), time.Time{}},
		"the newest serving":                           {reports(probed(down, "10:03"), probed(down, "10:08"), probed(serving, "10:13")), time.Time{}},
		"a probe that stopped and left no reading":     {reports(probed(down, "10:03"), probed(down, "10:08"), probed(noReading, "10:08")), time.Time{}},
		"a report without a reading in between":        {reports(probed(down, "10:03"), probed(noReading, "10:03"), probed(down, "10:13")), at(3)},
		"an earlier reading from before the time read": {reports(probed(down, "09:58"), probed(down, "10:08")), time.Time{}},
		"two readings a minute apart":                  {reports(probed(down, "10:03"), probed(down, "10:04")), time.Time{}},
		"two readings three minutes apart":             {reports(probed(down, "10:03"), probed(down, "10:06")), time.Time{}},
		"a scheduled reading a minute early":           {reports(probed(down, "10:03"), probed(down, "10:07")), at(3)},
		"an older reading behind one too close":        {reports(probed(down, "10:03"), probed(down, "10:07"), probed(down, "10:08")), at(3)},
		"a reading serving a minute before":            {reports(probed(down, "10:03"), probed(serving, "10:07"), probed(down, "10:08")), time.Time{}},
		"a reading serving behind one too close":       {reports(probed(down, "10:03"), probed(serving, "10:08"), probed(down, "10:12"), probed(down, "10:13")), time.Time{}},
	} {
		t.Run(name, func(t *testing.T) {
			sent := slices.Clone(tc.reports)
			slices.Reverse(sent)
			for order, held := range map[string][]observe.NodeReport{"oldest first": tc.reports, "newest first": sent} {
				reading, err := heldReports(nil, held...).ReadGateway(context.Background(), "10.0.0.2", created)

				require.NoError(t, err)
				assert.Equal(t, tc.want, reading.FailedBefore, "the reading before, from reports held %s", order)
			}
		})
	}
}

func TestGatewayReports_SayWhetherAGatewayServedSinceATimeAndThatItMayHaveOnceNoKeptReportReachesBackToIt(t *testing.T) {
	t.Parallel()
	since := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	reading := func(minute int, passed bool) observe.NodeReport {
		at := since.Add(time.Duration(minute) * time.Minute)
		return observe.NodeReport{ReceivedAt: at, Body: fmt.Appendf(nil,
			`{"gateways":[{"address":"10.0.0.3","passed":true,"probedAt":%[1]q},{"address":"10.0.0.2","passed":%[2]t,"reason":"refused","probedAt":%[1]q}]}`,
			at.Add(-2*time.Minute).Format(time.RFC3339), passed)}
	}
	for name, tc := range map[string]struct {
		reports []observe.NodeReport
		want    bool
	}{
		"the newest reads it serving":                  {[]observe.NodeReport{reading(-5, true), reading(5, true)}, true},
		"one before the newest reads it serving":       {[]observe.NodeReport{reading(-5, true), reading(5, true), reading(10, false)}, true},
		"it served before then alone":                  {[]observe.NodeReport{reading(-5, true), reading(5, false), reading(10, false)}, false},
		"one since then repeats a reading from before": {[]observe.NodeReport{reading(-5, true), reading(1, true), reading(5, false)}, false},
		"every kept report was received since then":    {[]observe.NodeReport{reading(5, false), reading(10, false)}, true},
		"no report was received since then":            {[]observe.NodeReport{reading(-5, true)}, false},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := heldReports(nil, tc.reports...).ReadGateway(context.Background(), "10.0.0.2", since)

			require.NoError(t, err)
			assert.Equal(t, tc.want, got.ServedSince)
		})
	}
}

func TestGatewayReports_ReadReportGivesTheNewestReportSinceATimeAtItsMadeAtAndFailsWhenTheReportsCannotBeRead(t *testing.T) {
	t.Parallel()
	since := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	g := heldReports(nil, observe.NodeReport{ReceivedAt: since, Body: []byte(`{}`)},
		observe.NodeReport{ReceivedAt: since.Add(2 * time.Minute), Body: []byte(`{"madeAt":"2026-11-08T10:00:30Z"}`)},
		observe.NodeReport{ReceivedAt: since.Add(time.Minute), Body: []byte(`{}`)})

	read, err := g.ReadReport(context.Background(), since)
	none, _ := g.ReadReport(context.Background(), since.Add(2*time.Minute))
	_, failed := heldReports(errors.New("the platform answered 503 for the node reports")).ReadReport(context.Background(), since)

	require.NoError(t, err)
	assert.Equal(t, since.Add(30*time.Second), read.At, "the newest report since, read at its madeAt")
	assert.Nil(t, none, "a report received at since is not after it")
	assert.ErrorContains(t, failed, "the node reports cannot be read: the platform answered 503", "a failed read is not a cluster that sent none")
}

func TestUpgrade_DeletesNoGatewayWhileTwoReadNotServingAndNamesThemThroughBlockKitsGuard(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	old := gatewayServerIDs(e)

	final := rebuiltGateways(e, controlplane.GatewayAddresses["nbg1"], controlplane.GatewayAddresses["hel1"])

	require.True(t, final.Pending, "the upgrade settled with two gateways not serving: %s", final.Detail)
	assert.Equal(t, old, gatewayServerIDs(e), "the gateways, none deleted")
	held := strings.Join(e.EventsWith("the upgrade keeps gateway"), "\n")
	assert.Contains(t, held, "refused:"+redundancy.ClassBelowMinimum+":", "the guard's refusal in the events")
	assert.Contains(t, held, fmt.Sprintf("%q read not serving at", fmt.Sprintf("gateway %d in hel1", gatewayIn(e, "hel1").ID)), "the refusal names the second gateway down")
}

func TestGuardRemoval_JudgesTheKitsSetAsBlockKitsRedundancyGuardDoes(t *testing.T) {
	t.Parallel()
	began := time.Date(2026, 11, 8, 9, 0, 0, 0, time.UTC)
	down, serving := &redundant.Reading{At: began.Add(time.Minute)}, &redundant.Reading{At: began.Add(time.Minute), Serving: true}

	refused := robotcluster.GuardRemoval(redundant.Set{Name: "etcd members", Minimum: redundant.Majority,
		Members: []redundant.Member{{Name: "fsn1"}, {Name: "nbg1", Reading: down}, {Name: "hel1", Reading: serving}}}, "fsn1", began)

	assert.True(t, redundant.Held(refused), "a refusal the next call retries: %v", refused)
	assert.ErrorContains(t, refused, `removing "fsn1" from the etcd members would leave 1 serving, below their minimum of 2 (a majority of 3)`)
	assert.NoError(t, robotcluster.GuardRemoval(redundant.Set{Name: "gateways", Minimum: redundant.AllButOne,
		Members: []redundant.Member{{Name: "fsn1", Reading: down}, {Name: "nbg1", Reading: serving}, {Name: "hel1", Reading: serving}}}, "fsn1", began), "every other member serving")
	assert.NoError(t, robotcluster.GuardRemoval(redundant.Set{Name: "Cloud pool's workers", Minimum: redundant.NoRedundancy,
		Members: []redundant.Member{{Name: "fsn1"}}}, "fsn1", began), "the one member of a set of one")
}

func TestUpgrade_EachReplacementMirrorsTheImagesTheNewestNodeReportNames(t *testing.T) {
	t.Parallel()
	e := builtBefore(subscribedOnHel1(t))
	earlier := "ghcr.io/mitstack-eu/talos-tools:v0.36.0@sha256:f45478093f69bbc3641a597844fcca5908a6779996fd7d5f83a679cae16369ba"
	e.Images = []map[string]any{{"image": earlier, "digest": "sha256:f45478093f69bbc3641a597844fcca5908a6779996fd7d5f83a679cae16369ba"}}

	require.False(t, rebuiltGateways(e).Pending, "the upgrade did not settle")

	for _, loc := range controlplane.Locations {
		assert.Contains(t, robotclustertest.PlainUserData(t, e.Cloud.UserData[gatewayIn(e, loc).ID]), earlier+"\n", "the replacement in %s", loc)
		assert.Len(t, e.EventsWith("the gateway in "+loc+" keeps 1 images beyond this release's list"), 1, "the event naming what the replacement in %s keeps", loc)
	}
}

func TestValidate_AsksForTheCallThatMovesTheDefaultRouteOffAGatewayThatStoppedServing(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	require.Equal(t, controlplane.GatewayAddress, e.Network().Routes[0].Gateway, "the route before")
	e.Now = e.Now.Add(5 * time.Minute)
	e.Failing = []string{controlplane.GatewayAddress}
	e.ReportNodes()

	validate := e.Post("validate")
	subscribe := e.Post("subscribe")

	assert.True(t, validate.Redrive, "the validate asked for no subscribe: %s", validate.Detail)
	require.NoError(t, subscribe.Err())
	assert.Equal(t, controlplane.GatewayAddresses["nbg1"], e.Network().Routes[0].Gateway, "the route after the subscribe")
	assert.Len(t, e.EventsWith("routed the network's default route via gateway"), 1, "route events")
}

// builtWithOneGateway is a cluster as a release before zones built it: one gateway, carrying no list, and no own secrets.
func builtWithOneGateway(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := subscribedOnHel1(t)
	for _, gw := range e.ByRole(controlplane.RoleGateway) {
		if gw.Location != controlplane.GatewayLocation {
			require.NoError(t, e.Cloud.DeleteServer(context.Background(), gw.ID))
			continue
		}
		labels := maps.Clone(gw.Labels)
		delete(labels, controlplane.KeyGatewayList)
		require.NoError(t, e.Cloud.SetServerLabels(context.Background(), gw.ID, labels))
	}
	e.Own = nil
	return e
}

// recordedBeforeZones is the recorded resources the platform holds of a cluster built with one gateway.
func recordedBeforeZones(e *robotclustertest.Env) map[string]any {
	e.T.Helper()
	gw := gatewayIn(e, controlplane.GatewayLocation)
	recorded := map[string]any{robotcluster.ResourceGateway: contract.RecordedResource{Type: robotcluster.TypeServer,
		Identity: map[string]string{"serverId": strconv.FormatInt(gw.ID, 10)}}}
	for _, loc := range controlplane.Locations {
		node := controlplane.ServersIn(e.ByRole(controlplane.RoleNode), loc)[0]
		recorded[robotcluster.Located(robotcluster.ResourceNode, loc)] = contract.RecordedResource{Type: robotcluster.TypeServer,
			Identity: map[string]string{"serverId": strconv.FormatInt(node.ID, 10)}}
	}
	return map[string]any{"recordedResources": recorded}
}

func TestObserve_AClusterBuiltWithOneGatewayReadsPresentAndUnhealthyWithItsRemedy(t *testing.T) {
	t.Parallel()
	e := builtWithOneGateway(t)

	obs := e.ObservePresent("built with one gateway")

	require.NotNil(t, obs.Unhealthy, "the cluster's health")
	assert.Equal(t, controlplane.CauseSingleGateway, obs.Unhealthy.Cause)
	assert.Contains(t, obs.Unhealthy.Detail, "carries no "+controlplane.KeyGatewayList+" label")
}

func TestSubscribeAndUpgrade_OfAClusterBuiltWithOneGatewayRefuseNamingTheClassAndTheRemedy(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"subscribe", "upgrade"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			e := builtWithOneGateway(t)
			before := e.Changes()

			a := e.PostWith(op, recordedBeforeZones(e))

			assert.Equal(t, http.StatusBadRequest, a.Status, "the %s: %s", op, a.Detail)
			assert.Contains(t, a.Detail, "gateway-predates-zones")
			assert.Contains(t, a.Detail, "unsubscribe and subscribe again to rebuild the cluster")
			assert.Equal(t, before, e.Changes(), "what the refused %s changed", op)
		})
	}
}

// failingAfterInstall fails the first listing of the servers after the install created the gateways.
type failingAfterInstall struct {
	controlplane.API
	installed, failed *bool
}

func (f failingAfterInstall) CreateServers(ctx context.Context, specs ...controlplane.ServerSpec) ([]controlplane.Server, error) {
	created, err := f.API.CreateServers(ctx, specs...)
	*f.installed = *f.installed || err == nil && slices.ContainsFunc(specs, func(s controlplane.ServerSpec) bool {
		return s.Labels[controlplane.KeyRole] == string(controlplane.RoleGateway)
	})
	return created, err
}

func (f failingAfterInstall) ListServers(ctx context.Context, selector string) ([]controlplane.Server, error) {
	if *f.installed && !*f.failed {
		*f.failed = true
		return nil, errors.New("hetzner answered 503")
	}
	return f.API.ListServers(ctx, selector)
}

func TestSubscribe_ThatFailsAfterTheInstallKeepsTheGatewayCAInAPendingAnswer(t *testing.T) {
	t.Parallel()
	installed, failed := false, false
	e := onHel1Server(t, func(e *robotclustertest.Env) {
		cloud := e.Cloud
		e.Config.CloudAPI = func(string) controlplane.API {
			return failingAfterInstall{API: cloud, installed: &installed, failed: &failed}
		}
	})

	var answers []robotclustertest.Answer
	for range 20 {
		if answers = append(answers, e.Post("subscribe")); failed {
			break
		}
		e.Progress()
	}

	require.True(t, failed, "no listing failed after the install")
	last := answers[len(answers)-1]
	assert.Equal(t, http.StatusOK, last.Status, "the answer of the call that failed after the install: %s", last.Detail)
	assert.True(t, last.Pending, "that answer")
	assert.Contains(t, last.Detail, "the install minted the gateway CA")
	assert.Contains(t, e.Own[robotcluster.OwnGatewayCAKey], "PRIVATE KEY", "the CA key the platform keeps")
}
