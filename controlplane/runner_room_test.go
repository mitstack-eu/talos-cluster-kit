package controlplane_test

// A plane with runners reads the cluster unhealthy, naming the figures, while its servers hold no runner job.

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func TestPlane_ReadsTheClusterUnhealthyNamingEachTypeThatHoldsNoRunnerJobAndARoomThatAddsUpToNone(t *testing.T) {
	for _, tc := range []struct {
		name string
		room components.RunnerRoom
		want []string
	}{
		{"a pool listing a type too small for one job beside one that holds them", testutil.RunnerRoom(20, testutil.CX23Room, testutil.CPX32Room), []string{"cx23", "1550m", "2700Mi"}},
		{"a pool listing only a type too small for one job", testutil.RunnerRoom(20, testutil.CX23Room), []string{"cx23", "no server has room"}},
		{"a pool of at most no servers and no dedicated node that has reported", testutil.RunnerRoom(0), []string{"no server has room", "at most 0 servers"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, runners)
			h.built()
			h.plane.Runners.Room = tc.room

			cause, detail, err := h.plane.Unhealthy(context.Background(), h.read())

			require.NoError(t, err)
			assert.Equal(t, "a server type the Cloud pool lists has no room for one runner job, or the room of the Cloud pool and the reported dedicated servers adds up to none, so jobs wait for a runner that never starts; the detail names each type and its figures, so list a larger type or raise cloudPoolMax", cause,
				"the platform's catalogue lists the cause word for word")
			for _, want := range tc.want {
				assert.Contains(t, detail, want, "the detail names the type and its figures")
			}
		})
	}
}

// listedPool is the Cloud pool of at most 20 servers of a measured cpx32, a published cx43 and a published cx53,
// less each type notOffered names, which no location of it sells now.
func listedPool(notOffered ...string) func(*harness) {
	return func(h *harness) {
		room := testutil.RunnerRoom(20, testutil.CX43Room, testutil.CX53Room, testutil.CPX32Room)
		room.NotOffered = notOffered
		h.plane.Runners = runnerInputs(func(in *components.RunnerInputs) { in.Room = room })
	}
}

// storedDetailBytes is the most of a cause and its detail the engine keeps of an unhealthy resource.
const storedDetailBytes = 300

func TestPlane_ReadsTheClusterUnhealthyLeadingWithTheSizeNoServerOnSaleHoldsSoTheEnginesCutCopyStillNamesIt(t *testing.T) {
	h := newHarness(t, listedPool("cx43", "cx53"))
	h.built()

	cause, detail, err := h.plane.Unhealthy(context.Background(), h.read())

	require.NoError(t, err)
	assert.Equal(t, controlplane.CauseRunnerRoomShort, cause, "the cause, with %s", detail)
	assert.True(t, strings.HasPrefix(detail, "large jobs wait"), "the detail leads with the size no server on sale holds: %s", detail)
	stored := cause + ": " + detail
	require.Greater(t, len(stored), storedDetailBytes, "the stored copy is cut")
	assert.Contains(t, stored[:storedDetailBytes], "large", "the engine's copy, cut at %d bytes, names the size", storedDetailBytes)
	assert.Contains(t, h.plane.RunnerRoomNotes(), "cx43 is on sale in none of the pool's locations", "the plane's notes name each type off sale")
}

func TestPlane_ReadsNoRoomCauseForAPlaneWhoseServersHoldItsJobsOrThatRunsNoRunners(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
	}{
		{"a pool of cpx32s, which hold no large job", []func(*harness){runners}},
		{"a pool of a measured cpx32 and a published cx43 beside a cx53 no location sells", []func(*harness){listedPool("cx53")}},
		{"a plane without runners", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)
			h.built()

			cause, detail, err := h.plane.Unhealthy(context.Background(), h.read())

			require.NoError(t, err)
			assert.Empty(t, cause, "the cause, with %s: %s", tc.name, detail)
		})
	}
}
