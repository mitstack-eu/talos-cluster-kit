package robotclustertest

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/stretchr/testify/require"
)

// WorkerImage is the snapshot the cluster's Cloud workers boot.
func (e *Env) WorkerImage() int64 {
	e.T.Helper()
	p := e.Plane()
	p.API = e.Cloud
	st, err := p.Read(context.Background())
	require.NoError(e.T, err)
	image, ok := st.WorkerSnapshot()
	require.True(e.T, ok, "the cluster holds its worker image")
	return image.ID
}

// OrderAsTheAutoscaler adds a running Cloud worker the way the autoscaler orders one: the cluster's labels and its
// group's, in the location that group of the cluster ends in, booted from image, with no member key.
func (e *Env) OrderAsTheAutoscaler(of controlplane.Role, image int64) controlplane.Server {
	e.T.Helper()
	group, labels := e.Plane().Name(of), e.Plane().Labels(controlplane.RoleCloudWorker)
	labels["hcloud/node-group"] = group
	id := e.Cloud.NextID()
	s := controlplane.Server{ID: id, Name: group + "-" + strings.Repeat("a", 8) + string(rune('a'+id%26)), Location: group[strings.LastIndex(group, "-")+1:],
		Status: controlplane.ServerRunning, Labels: labels, ImageID: image, Created: e.Now}
	e.Cloud.Servers[id] = &s
	return s
}

// GatewayRows is each gateway's location, the list it was built from and its status.
func (e *Env) GatewayRows() []string {
	e.T.Helper()
	var rows []string
	for _, gw := range e.ByRole(controlplane.RoleGateway) {
		rows = append(rows, gw.Location+" "+gw.Labels[controlplane.KeyGatewayList]+" "+string(gw.Status))
	}
	return slices.Sorted(slices.Values(rows))
}

// RelabelGateways labels each gateway as built from list, as a gateway an earlier release built.
func (e *Env) RelabelGateways(list string) {
	e.T.Helper()
	for _, gw := range e.ByRole(controlplane.RoleGateway) {
		labels := maps.Clone(gw.Labels)
		labels[controlplane.KeyGatewayList] = list
		require.NoError(e.T, e.Cloud.SetServerLabels(e.T.Context(), gw.ID, labels))
	}
}
