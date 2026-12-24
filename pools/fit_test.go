package pools_test

// A server type offers a pod the least its members' serving, uncordoned nodes report, and must have a disk that holds the worker image.

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

func poolMember(name, serverType string) controlplane.Server {
	return controlplane.Server{Name: name, ServerType: serverType, Labels: map[string]string{pools.KeyMember: name}}
}

// reported is a node report of nodes, each a node's fields as the report carries them.
func reported(t *testing.T, nodes ...map[string]any) report.Read {
	t.Helper()
	body, err := json.Marshal(map[string]any{"nodes": nodes, "pods": []any{}})
	require.NoError(t, err)
	return report.Read{Body: body, At: time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)}
}

func offering(name, cpu, memory string) map[string]any {
	return map[string]any{"name": name, "ready": true, "unschedulable": false, "allocatable": map[string]string{"cpu": cpu, "memory": memory, "pods": "110"}}
}

func TestMeasuredBy_TakesEachTypesLeastRoomFromItsMembersServingNodesAndNoneFromANodeNotReadyCordonedPressedOrLeaving(t *testing.T) {
	leaving := poolMember("w5", "cx43")
	leaving.Labels = controlplane.BeginRemoval(leaving, time.Date(2026, 11, 23, 11, 0, 0, 0, time.UTC), "cloud-pool")
	members := []controlplane.Server{poolMember("w1", "cx23"), poolMember("w2", "cx23"), poolMember("w3", "cx33"), poolMember("w4", "cx33"),
		leaving, poolMember("w6", "cx53"), poolMember("w7", "cx53"), poolMember("w8", "cpx22")}
	notReady, cordoned, pressed := offering("w6", "15950m", "31Gi"), offering("w4", "3000m", "6000Mi"), offering("w7", "15950m", "31Gi")
	notReady["ready"], cordoned["unschedulable"] = false, true
	pressed["taints"] = []map[string]any{{"key": "node.kubernetes.io/disk-pressure", "effect": "NoSchedule"}}
	read := reported(t,
		offering("cp1", "1950m", "3615Mi"),
		offering("w1", "1950m", "3600Mi"), offering("w2", "1900m", "3500Mi"),
		offering("w3", "3950m", "7243Mi"), cordoned,
		offering("w5", "7950m", "15Gi"),
		notReady, pressed,
		map[string]any{"name": "w8", "ready": true})

	measured, err := pools.MeasuredBy(members, read)

	require.NoError(t, err)
	assert.Equal(t, pools.Measured{
		"cx23": {MilliCPU: 1900, Memory: 3500 << 20},
		"cx33": {MilliCPU: 3950, Memory: 7243 << 20},
	}, measured, "the room of cx23 by the least of two nodes, of cx33 by its uncordoned node, and of no type whose only nodes are leaving, not Ready, under disk pressure or silent")
}

func TestBelowImage_IsEachListedTypeWhoseDiskHoldsNeitherTheImageThatStandsNorTheLeastOneTheSharedTypesBuild(t *testing.T) {
	published := []controlplane.ServerType{{Name: "cx23", DiskGB: 40}, {Name: "cx43", DiskGB: 160}, {Name: "cpx42", DiskGB: 320}, {Name: "cx53", DiskGB: 320},
		{Name: "ccx13", DiskGB: 80}, {Name: "ccx23", DiskGB: 160}, {Name: "ccx33", DiskGB: 240}}
	cases := map[string]struct {
		listed     []string
		standingGB float64
		below      []string
		imageGB    float64
	}{
		"no image yet and a dedicated type below the least shared one":  {[]string{"cx53", "cx43", "ccx13"}, 0, []string{"ccx13"}, 160},
		"no image yet and a dedicated type equal to the least shared":   {[]string{"cx53", "cx43", "ccx23"}, 0, nil, 160},
		"a standing image smaller than any the shared types build":      {[]string{"cx53", "cpx42", "ccx33"}, 160, []string{"ccx33"}, 320},
		"a standing image larger than the least the shared types build": {[]string{"cx23", "cx43", "ccx13"}, 160, []string{"cx23", "ccx13"}, 160},
		"a type Hetzner no longer publishes":                            {[]string{"cx43", "ccx63"}, 0, nil, 160},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			below, imageGB := pools.BelowImage(published, tc.listed, tc.standingGB)

			var names []string
			for _, serverType := range below {
				names = append(names, serverType.Name)
			}
			assert.Equal(t, tc.below, names, "the types too small for the image")
			assert.InDelta(t, tc.imageGB, imageGB, 0, "the disk the image needs")
		})
	}
}

func TestMeasuredBy_FailsOnAFigureThatIsNoQuantityNamingTheNode(t *testing.T) {
	_, err := pools.MeasuredBy([]controlplane.Server{poolMember("w1", "cx23")}, reported(t, offering("w1", "lots", "3500Mi")))

	assert.ErrorContains(t, err, "w1", "the error names the node whose figure cannot be read")
}
