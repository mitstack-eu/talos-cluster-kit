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
// component of release that does not vote, serves from its other two locations and is held up by nothing else read
// tells of.
func awaitedLocations(release []components.Manifest, read report.Read) (map[string]string, error) {
	staffed, err := staffedLocations(read)
	if err != nil {
		return nil, err
	}
	empty := emptyLocations(release, staffed)
	if len(empty) == 0 {
		return nil, nil
	}
	apps, err := read.Applications()
	if err != nil {
		return nil, err
	}
	awaited := map[string]string{}
	for _, m := range release {
		i := slices.IndexFunc(apps, func(app report.Application) bool {
			return app.Name == rollout.ApplicationPrefix+m.Name && app.Sync == synced && (app.Health == progressing || app.Health == degraded)
		})
		if m.Votes || i < 0 {
			continue
		}
		location, err := awaitedLocation(m, apps[i], read)
		if err != nil {
			return nil, err
		}
		if slices.Contains(empty, location) {
			awaited[m.Name] = location
		}
	}
	return awaited, nil
}

// staffedLocations is the zone of each serving worker once, empty for a worker that names none.
func staffedLocations(read report.Read) ([]string, error) {
	nodes, err := read.NodeVersions()
	if err != nil {
		return nil, err
	}
	var staffed []string
	for _, node := range nodes {
		if node.Serving && !slices.Contains(node.Taints, components.ControlPlaneLabel) {
			staffed = append(staffed, node.Zone)
		}
	}
	slices.Sort(staffed)
	return slices.Compact(staffed), nil
}

// emptyLocations is each location release runs an instance in that staffed lacks, and none while a serving worker names
// no zone, since it may stand in any of them.
func emptyLocations(release []components.Manifest, staffed []string) []string {
	if slices.Contains(staffed, "") {
		return nil
	}
	var empty []string
	for _, m := range release {
		for _, s := range m.Spread {
			empty = append(empty, s.Zones...)
		}
	}
	slices.Sort(empty)
	return slices.DeleteFunc(slices.Compact(empty), func(location string) bool { return slices.Contains(staffed, location) })
}

// spreadOf is how m spreads the instances of the workload object, and false when it spreads none of it.
func spreadOf(m components.Manifest, object report.Resource) (components.ZoneSpread, bool) {
	i := slices.IndexFunc(m.Spread, func(s components.ZoneSpread) bool {
		return s.Namespace == object.Namespace && (object.Kind == "Deployment" && s.Deployment == object.Name || object.Kind == "StatefulSet" && s.StatefulSet == object.Name)
	})
	if i < 0 {
		return components.ZoneSpread{}, false
	}
	return m.Spread[i], true
}

// awaitedLocation is the one location every unhealthy object of m waits for, and is empty while any is unhealthy for
// another reason, none explains the health of app, m's Application, or read cannot tell.
func awaitedLocation(m components.Manifest, app report.Application, read report.Read) (string, error) {
	unhealthy, readable, err := read.UnhealthyResources(app.Name)
	if err != nil || !readable || !slices.ContainsFunc(unhealthy, func(object report.Resource) bool { return object.Health == app.Health }) {
		return "", err
	}
	awaited := ""
	for _, object := range unhealthy {
		spread, spreads := spreadOf(m, object)
		if !spreads || !rollsOut(object) {
			return "", nil
		}
		pods, readable, err := read.PodsOf(object.Kind, object.Namespace, object.Name)
		if err != nil || !readable {
			return "", err
		}
		location := emptyLocation(spread.Zones, pods)
		if location == "" || awaited != "" && awaited != location {
			return "", nil
		}
		awaited = location
	}
	return awaited, nil
}

// rollsOut is whether Argo CD reads the workload as still starting its instances, or a Deployment as having passed the
// deadline for that, in Argo CD's own words.
func rollsOut(workload report.Resource) bool {
	return workload.Health == progressing ||
		workload.Health == degraded && workload.Message == fmt.Sprintf("Deployment %q exceeded its progress deadline", workload.Name)
}

// emptyLocation is the one of three zones that holds no pod, once the others hold a Ready one each and the only pod
// left waits for a node, and is empty otherwise.
func emptyLocation(zones []string, pods []report.WorkloadPod) string {
	if len(zones) != instancesThatSpareTwo || len(pods) != len(zones) {
		return ""
	}
	empty := slices.Clone(zones)
	for _, pod := range pods {
		i := slices.Index(empty, pod.Zone)
		switch {
		case pod.Ready && i >= 0:
			empty = slices.Delete(empty, i, i+1)
		case pod.Ready || !pod.WaitsForNode:
			return ""
		}
	}
	if len(empty) != 1 {
		return ""
	}
	return empty[0]
}

// passWaiting has each of apps read Healthy that nothing holds up but an instance waiting for a location with no worker,
// and says why it leaves a component that votes, or one whose instance the zone's own rollout may have cost its worker.
func (b Baseline) passWaiting(apps []report.Application, read report.Read) (string, error) {
	awaited, err := awaitedLocations(b.Components, read)
	if err != nil {
		return "", err
	}
	var voting, lost []string
	passed := map[string]bool{}
	for i, app := range apps {
		m := slices.IndexFunc(b.Components, func(m components.Manifest) bool { return app.Name == rollout.ApplicationPrefix+m.Name })
		if m < 0 || app.Health == healthy {
			continue
		}
		name := b.Components[m].Name
		switch location := awaited[name]; {
		case b.Components[m].Votes:
			voting = append(voting, name)
		case location == "":
		case location == b.Zone && slices.Contains(b.Healthy, app.Name):
			lost = append(lost, name)
		default:
			apps[i].Health, passed[app.Name] = healthy, true
		}
	}
	// An Application takes the health of the ones it applies.
	for i, app := range apps {
		if len(passed) == 0 || app.Health == healthy || !slices.Contains(b.Healthy, app.Name) {
			continue
		}
		unhealthy, readable, err := read.UnhealthyResources(app.Name)
		if err != nil {
			return "", err
		}
		if readable && len(unhealthy) > 0 && !slices.ContainsFunc(unhealthy, func(object report.Resource) bool {
			return object.Kind != "Application" || !passed[object.Name]
		}) {
			apps[i].Health = healthy
		}
	}
	why := ""
	if len(voting) > 0 {
		why += fmt.Sprintf("; the instances of %s elect the one that writes, and one more away risks their majority or their data, so no node changes until each serves", components.Series(voting))
		held, err := b.whatHolds(voting, read)
		if err != nil {
			return "", err
		}
		why += held
	}
	if len(lost) > 0 {
		why += fmt.Sprintf("; %s served as the rollout of zone %s started, and that zone has no Ready worker since", components.Series(lost), b.Zone)
	}
	return why, nil
}

// whatHolds names each unhealthy object of the components voting names, then each location with no worker and what to do.
func (b Baseline) whatHolds(voting []string, read report.Read) (string, error) {
	held := ""
	for _, name := range voting {
		unhealthy, _, err := read.UnhealthyResources(rollout.ApplicationPrefix + name)
		if err != nil {
			return "", err
		}
		for _, object := range unhealthy {
			held += fmt.Sprintf("; %s %s/%s does not read Healthy", object.Kind, object.Namespace, object.Name)
		}
	}
	staffed, err := staffedLocations(read)
	if err != nil {
		return "", err
	}
	for _, location := range emptyLocations(b.Components, staffed) {
		held += fmt.Sprintf("; location %s has no Ready worker, so power its server on or add a worker there", location)
	}
	return held, nil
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
		names := components.Series(waiting[location])
		if len(waiting[location]) > 1 {
			names = "each of " + names
		}
		sentences = append(sentences, fmt.Sprintf("location %s has no Ready worker, so one of the three instances of %s waits for it; the instances in the other locations serve",
			location, names))
	}
	return strings.Join(sentences, "; "), nil
}

// unplaced is where no node takes an instance, empty when read cannot tell, and the scheduler's reason.
type unplaced struct{ location, reason string }

// NamesUnplaced says of which parts of release no node takes an instance, in which location, and the scheduler's reason,
// and is empty while none waits for a node but those NamesWaiting names.
func NamesUnplaced(release []components.Manifest, read report.Read) (string, error) {
	awaited, err := awaitedLocations(release, read)
	if err != nil {
		return "", err
	}
	staffed, err := staffedLocations(read)
	if err != nil {
		return "", err
	}
	parts := map[unplaced][]string{}
	for _, m := range release {
		if awaited[m.Name] != "" {
			continue
		}
		unhealthy, _, err := read.UnhealthyResources(rollout.ApplicationPrefix + m.Name)
		if err != nil {
			return "", err
		}
		for _, object := range unhealthy {
			pods, _, err := read.PodsOf(object.Kind, object.Namespace, object.Name)
			if err != nil {
				return "", err
			}
			spread, _ := spreadOf(m, object)
			for _, where := range unplacedOf(spread.Zones, staffed, pods) {
				parts[where] = append(parts[where], object.Namespace+"/"+object.Name)
			}
		}
	}
	var sentences []string
	for where, names := range parts {
		place, reason := "the cluster", ": the node report gives no reason of the scheduler's"
		if where.location != "" {
			place = "location " + where.location
		}
		if where.reason != "" {
			reason = fmt.Sprintf(": the scheduler says %q", where.reason)
		}
		sentences = append(sentences, place+" has no node for "+components.Series(names)+reason)
	}
	slices.Sort(sentences)
	return strings.Join(sentences, "; "), nil
}

// unplacedOf is where each of pods that waits for a node finds none, once each: every one of zones that holds none of
// pods, else the zone of the node the pod is tied to, else the only one of staffed.
func unplacedOf(zones, staffed []string, pods []report.WorkloadPod) []unplaced {
	free := slices.DeleteFunc(slices.Clone(zones), func(zone string) bool {
		return slices.ContainsFunc(pods, func(pod report.WorkloadPod) bool { return pod.Zone == zone })
	})
	var out []unplaced
	for _, pod := range pods {
		if !pod.WaitsForNode {
			continue
		}
		locations := free
		if len(free) == 0 {
			locations = []string{pod.Zone}
			if pod.Zone == "" && len(staffed) == 1 {
				locations = staffed
			}
		}
		for _, location := range locations {
			if where := (unplaced{location, pod.SchedulingMessage}); !slices.Contains(out, where) {
				out = append(out, where)
			}
		}
	}
	return out
}
