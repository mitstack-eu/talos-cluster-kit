package noderollout_test

// The gate after a zone holds the next zone until what served as the zone started serves again.

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

var started = noderollout.Baseline{
	Healthy:  []string{"component-argocd", "component-cilium", "shop"},
	Unsealed: []string{"openbao-0", "openbao-1", "openbao-2"},
	Etcd:     []string{"poc-cp1", "poc-cp2", "poc-cp3"},
}

// afterZone is a node report read after a zone, everything in started back but what the overrides name: an etcd
// member's healthy, an OpenBao member's sealed, or an Application's "<health>/<sync>", with "gone" leaving it out.
func afterZone(overrides map[string]string) report.Read {
	var etcd, openBao, apps []string
	for _, name := range started.Etcd {
		if v := overrides[name]; v != "gone" {
			etcd = append(etcd, fmt.Sprintf(`{"hostname":%q,"healthy":%s}`, name, cmp.Or(v, "true")))
		}
	}
	for _, name := range started.Unsealed {
		if v := overrides[name]; v != "gone" {
			openBao = append(openBao, fmt.Sprintf(`{"name":%q,"initialized":true,"sealed":%s}`, name, cmp.Or(v, "false")))
		}
	}
	for _, name := range append([]string{"broken-app"}, started.Healthy...) {
		state := "Healthy/Synced"
		if name == "broken-app" {
			state = "Degraded/Synced"
		}
		if v := overrides[name]; v != "gone" {
			health, sync, _ := strings.Cut(cmp.Or(v, state), "/")
			apps = append(apps, fmt.Sprintf(`{"name":%q,"health":%q,"sync":%q}`, name, health, sync))
		}
	}
	return report.Read{At: time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC), Body: fmt.Appendf(nil,
		`{"etcd":{"members":[%s]},"openbao":{"members":[%s]},"argocd":{"applications":[%s]}}`,
		strings.Join(etcd, ","), strings.Join(openBao, ","), strings.Join(apps, ","))}
}

func TestGate_PassesOnceEverythingThatServedAsTheZoneStartedServesAgainAndAnAppAlreadyDegradedStaysSo(t *testing.T) {
	failed, err := started.Gate(afterZone(nil))

	require.NoError(t, err)
	assert.Empty(t, failed, "broken-app read Degraded before the zone started, so it holds no zone")
}

func TestGate_NamesTheCheckAReportAfterTheZoneFails(t *testing.T) {
	for _, tc := range []struct {
		name      string
		overrides map[string]string
		want      string
	}{
		{"an etcd member unhealthy", map[string]string{"poc-cp2": "false"}, "etcd reads poc-cp2 not healthy"},
		{"an etcd member gone", map[string]string{"poc-cp3": "gone"}, "etcd lists no member poc-cp3"},
		{"an OpenBao member sealed", map[string]string{"openbao-1": "true"}, "OpenBao reads openbao-1 not unsealed"},
		{"an OpenBao member gone", map[string]string{"openbao-2": "gone"}, "OpenBao lists no member openbao-2"},
		{"a kit component OutOfSync", map[string]string{"component-cilium": "Healthy/OutOfSync"}, "component-cilium (Healthy, OutOfSync) does not read Healthy and Synced"},
		{"an app Healthy before and Degraded after", map[string]string{"shop": "Degraded/Synced"}, "the Application shop (Degraded) read Healthy as the zone started"},
		{"an app Healthy before and gone after", map[string]string{"shop": "gone"}, "the Application shop (not listed)"},
		{"no kit component listed", map[string]string{"component-argocd": "gone", "component-cilium": "gone"}, "lists no kit component Application"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failed, err := started.Gate(afterZone(tc.overrides))

			require.NoError(t, err)
			assert.Contains(t, failed, tc.want)
		})
	}
}

func TestGate_FailsNamingTheCheckOnAReportListingNoneOfASetOrABaselineThatRecordedNone(t *testing.T) {
	recordedNone := func(edit func(*noderollout.Baseline)) noderollout.Baseline {
		b := noderollout.Baseline{Healthy: slices.Clone(started.Healthy), Unsealed: slices.Clone(started.Unsealed), Etcd: slices.Clone(started.Etcd)}
		edit(&b)
		return b
	}
	gone := func(names []string) map[string]string {
		overrides := map[string]string{}
		for _, name := range names {
			overrides[name] = "gone"
		}
		return overrides
	}
	for _, tc := range []struct {
		name     string
		baseline noderollout.Baseline
		read     report.Read
		want     string
	}{
		{"a baseline with no etcd member", recordedNone(func(b *noderollout.Baseline) { b.Etcd = []string{} }), afterZone(nil),
			"the zone's rollout recorded no etcd member healthy as it started"},
		{"a baseline with no OpenBao member", recordedNone(func(b *noderollout.Baseline) { b.Unsealed = []string{} }), afterZone(nil),
			"the zone's rollout recorded no OpenBao member unsealed as it started"},
		{"a baseline with no Application", recordedNone(func(b *noderollout.Baseline) { b.Healthy = []string{} }), afterZone(nil),
			"the zone's rollout recorded no Application Healthy as it started"},
		{"a report with no etcd member", started, afterZone(gone(started.Etcd)), "the node report lists no etcd member"},
		{"a report with no OpenBao member", started, afterZone(gone(started.Unsealed)), "the node report lists no OpenBao member"},
		{"a report with neither, after a baseline with neither", recordedNone(func(b *noderollout.Baseline) { b.Etcd, b.Unsealed = []string{}, []string{} }),
			afterZone(gone(slices.Concat(started.Etcd, started.Unsealed))), "the node report lists no etcd member"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failed, err := tc.baseline.Gate(tc.read)

			require.NoError(t, err)
			assert.Contains(t, failed, tc.want)
		})
	}
}

func TestGate_FailsOnAReportItCannotRead(t *testing.T) {
	_, err := started.Gate(report.Read{Body: []byte("not json")})

	require.Error(t, err)
}

func TestRecordedBaseline_RefusesARolloutWhoseJobRecordsNone(t *testing.T) {
	for _, tc := range []struct{ name, rendered string }{
		{"no Job", "apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: a\n"},
		{"a Job with no annotation", "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: a\n"},
		{"a Job missing one annotation", "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: a\n  annotations:\n    " +
			noderollout.HealthyAnnotation + ": a\n    " + noderollout.EtcdAnnotation + ": b\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := noderollout.RecordedBaseline([]byte(tc.rendered))

			require.Error(t, err)
		})
	}
}
