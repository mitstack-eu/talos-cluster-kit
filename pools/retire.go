package pools

import (
	"context"
	"fmt"
	"maps"
	"strconv"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

// serverKey is a Cloud worker's member key, or for a worker the autoscaler ordered, which carries none, its server id.
func serverKey(srv controlplane.Server) string {
	if key := srv.Labels[KeyMember]; key != "" {
		return key
	}
	return "s" + strconv.FormatInt(srv.ID, 10)
}

// RetireWorker is the step that records the retirement of worker, a Cloud worker the autoscaler does not keep, on an
// earlier worker image or outside its groups. ReplaceStep then drains it, removes its Node object and deletes its server
// as it does a replaced worker's, busy or idle, and creates no successor, since the autoscaler orders one.
func RetireWorker(plane controlplane.Plane, st controlplane.State, worker controlplane.Server, why string) (controlplane.Step, error) {
	key := serverKey(worker)
	network, ok := st.Network()
	if !ok {
		return controlplane.Step{}, refuse("cluster-network-missing", "the cluster has no single network to record the retirement of the Cloud worker %s on", worker.Name)
	}
	if class, what := lacks(plane); class != "" {
		return controlplane.Step{}, refuse(class, "the Cloud worker %s would be retired, since %s, and the block passes %s, so nothing was changed", worker.Name, why, what)
	}
	r := workerReplacement{key: key, old: worker.ID, asked: now(plane), retire: true}
	return controlplane.Step{What: "record the retirement of Cloud worker " + worker.Name + ", since " + why, Run: func(ctx context.Context) error {
		labels := maps.Clone(network.Labels)
		labels[r.label()] = r.record()
		if err := plane.API.SetNetworkLabels(ctx, network.ID, labels); err != nil {
			return fmt.Errorf("recording the retirement of Cloud worker %s on the network: %w", worker.Name, err)
		}
		if plane.Notify != nil {
			plane.Notify(ctx, fmt.Sprintf("recorded the retirement of Cloud worker %d (%s), since %s", worker.ID, worker.Name, why))
		}
		return nil
	}}, nil
}
