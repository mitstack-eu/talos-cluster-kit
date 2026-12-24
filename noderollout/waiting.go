package noderollout

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

const (
	progressing = "Progressing"
	degraded    = "Degraded"
	// instancesThatSpareTwo is the count of which two still serve while one waits, so one is left as the next node's leaves.
	instancesThatSpareTwo = 3
)

// awaitedLocations is, by component, the location with no worker that one of its three instances waits for, of each
// component of release that serves from its other two locations and is held up by nothing else read tells of.
func awaitedLocations(release []components.Manifest, read report.Read) (map[string]string, error) {
	nodes, err := read.NodeVersions()
	if err != nil {
		return nil, err
	}
	staffed := map[string]bool{}
	for _, node := range nodes {
		if node.Serving && !slices.Contains(node.Taints, components.ControlPlaneLabel) {
			staffed[node.Zone] = true
		}
	}
	// A worker that names no zone yet may stand in the one an instance waits for.
	if staffed[""] {
		return nil, nil
	}
	apps, err := read.Applications()
	if err != nil {
		return nil, err
	}
	awaited := map[string]string{}
	for _, m := range release {
		if m.Votes || !slices.ContainsFunc(apps, func(app report.Application) bool {
			return app.Name == rollout.ApplicationPrefix+m.Name && app.Sync == synced && (app.Health == progressing || app.Health == degraded)
		}) {
			continue
		}
		location, err := awaitedLocation(m, read)
		if err != nil {
			return nil, err
		}
		if location != "" && !staffed[location] {
			awaited[m.Name] = location
		}
	}
	return awaited, nil
}

// awaitedLocation is the one location every unhealthy object of m waits for, and is empty while any is unhealthy for
// another reason or read cannot tell.
func awaitedLocation(m components.Manifest, read report.Read) (string, error) {
	unhealthy, readable, err := read.UnhealthyResources(rollout.ApplicationPrefix + m.Name)
	if err != nil || !readable {
		return "", err
	}
	awaited := ""
	for _, object := range unhealthy {
		i := slices.IndexFunc(m.Spread, func(s components.ZoneSpread) bool {
			return object.Kind == "Deployment" && s.Namespace == object.Namespace && s.Deployment == object.Name
		})
		if i < 0 || !rollsOut(object) {
			return "", nil
		}
		pods, readable, err := read.DeploymentPods(object.Namespace, object.Name)
		if err != nil || !readable {
			return "", err
		}
		location := emptyLocation(m.Spread[i].Zones, pods)
		if location == "" || awaited != "" && awaited != location {
			return "", nil
		}
		awaited = location
	}
	return awaited, nil
}

// rollsOut is whether Argo CD reads the Deployment as still starting its instances, or as having passed the deadline
// for that, in Argo CD's own words.
func rollsOut(deployment report.Resource) bool {
	return deployment.Health == progressing ||
		deployment.Health == degraded && deployment.Message == fmt.Sprintf("Deployment %q exceeded its progress deadline", deployment.Name)
}

// emptyLocation is the one of three zones that holds no pod, once the others hold a Ready one each and the only pod
// left waits for a node, and is empty otherwise.
func emptyLocation(zones []string, pods []report.DeploymentPod) string {
	if len(zones) != instancesThatSpareTwo || len(pods) != len(zones) {
		return ""
	}
	empty := slices.Clone(zones)
	for _, pod := range pods {
		if pod.Ready {
			empty = slices.DeleteFunc(empty, func(zone string) bool { return zone == pod.Zone })
		} else if !pod.WaitsForNode {
			return ""
		}
	}
	if len(empty) != 1 {
		return ""
	}
	return empty[0]
}

// NamesWaiting says which locations have no worker and which components of release wait there with one of their three
// instances, and is empty while none does or while read holds the gate for them.
func NamesWaiting(release []components.Manifest, read report.Read) (string, error) {
	awaited, err := awaitedLocations(release, read)
	if err != nil {
		return "", err
	}
	waiting := map[string][]string{}
	for _, name := range slices.Sorted(maps.Keys(awaited)) {
		waiting[awaited[name]] = append(waiting[awaited[name]], name)
	}
	var sentences []string
	for _, location := range slices.Sorted(maps.Keys(waiting)) {
		names := listed(waiting[location])
		if len(waiting[location]) > 1 {
			names = "each of " + names
		}
		sentences = append(sentences, fmt.Sprintf("location %s has no Ready worker, so one of the three instances of %s waits for it; the instances in the other locations serve",
			location, names))
	}
	return strings.Join(sentences, "; "), nil
}

func listed(names []string) string {
	last := len(names) - 1
	if last < 1 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:last], ", ") + " and " + names[last]
}
