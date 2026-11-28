package controlplane_test

// A plane with runners reads the cluster unhealthy, naming the figures, while its servers hold no runner job.

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

var cx23Room = components.ServerRoom{Name: "cx23", MilliCPU: 1550, Memory: 2700 << 20, WholeCores: 1}

func TestPlane_ReadsTheClusterUnhealthyNamingEachTypeThatHoldsNoRunnerJobAndARoomThatAddsUpToNone(t *testing.T) {
	for _, tc := range []struct {
		name string
		room components.RunnerRoom
		want []string
	}{
		{"a pool listing a type too small for one job beside one that holds them", testutil.RunnerRoom(20, cx23Room, testutil.CPX32Room), []string{"cx23", "1550m", "2700Mi"}},
		{"a pool listing only a type too small for one job", testutil.RunnerRoom(20, cx23Room), []string{"cx23", "no server has room"}},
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

func TestPlane_ReadsNoRoomCauseForAPlaneWhoseServersHoldItsJobsOrThatRunsNoRunners(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
	}{
		{"a pool of cpx32s, which hold no large job", []func(*harness){runners}},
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
