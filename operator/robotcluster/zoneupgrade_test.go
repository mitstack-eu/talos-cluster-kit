package robotcluster

// The zone-by-zone rollout reads a cluster whose report it may judge none of its nodes by as unknown, never as current.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
)

func TestReadZones_NamesAClusterItIsGivenNoNodeOfAsUnknownRatherThanEveryNodeCurrent(t *testing.T) {
	read := report.Read{Body: []byte(`{"nodes":[]}`), At: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}

	zones, problem, err := readZones(read, nil, "sha256:"+"ab")

	require.NoError(t, err)
	assert.Contains(t, problem, "no node", "the reading of a cluster whose nodes were not named")
	assert.Empty(t, zones.next(), "no zone to roll out")
}
