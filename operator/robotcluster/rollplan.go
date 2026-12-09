package robotcluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
)

// clusterWithRoll is the cluster's reading, which on a validate also names the machine-configuration roll the Update
// runs, so the platform's dry run shows each node it changes before the Update starts.
func (k *Cluster) clusterWithRoll(ctx context.Context, d contract.Desired) (contract.Observation, error) {
	obs, err := k.clusterReading(ctx, d)
	if env, _ := events.EnvelopeFrom(ctx); err != nil || obs.State == contract.Absent || env.Operation != OperationValidate {
		return obs, err
	}
	finding, planned, err := k.rollFinding(ctx, d)
	if err != nil {
		return contract.Observation{}, fmt.Errorf("planning the machine-configuration roll the Update runs: %w", err)
	}
	if planned {
		obs.Findings = append(slices.Clone(obs.Findings), finding)
	}
	return obs, nil
}

// rollFinding names the nodes the Update gives the release's machine configuration, judged as the rollout judges them.
// A replaced Cloud worker boots from the release's worker image and leaves the roll; a replaced control-plane node boots
// from the cluster image and leaves it only when that image was built from the release.
func (k *Cluster) rollFinding(ctx context.Context, d contract.Desired) (contract.Finding, bool, error) {
	p, _, ok := k.hetznerReader(d)
	if !ok {
		return contract.Finding{}, false, nil
	}
	p = k.withReports(ctx, p, d, k.reportsOf(d))
	if p.GatewayCA == nil {
		return contract.Finding{}, false, nil
	}
	st, err := p.Read(ctx)
	if err != nil || len(st.Servers[controlplane.RoleNode]) == 0 {
		return contract.Finding{}, false, err
	}
	release, err := noderollout.Release(k.cfg.ToolsImage())
	if err != nil {
		return contract.Finding{}, false, err
	}
	replaced := replacedNodes(st, d.Replace)
	worker := ""
	if !k.cloudOnly(d) {
		worker = p.Name("worker")
	}
	all := clusterNodes(st, worker)
	names := slices.DeleteFunc(slices.Clone(all), func(name string) bool { return replaced[name] })
	earlier, problem := earlierImageNodes(st, replaced, release)
	if problem != "" {
		return unknownRoll(problem), true, nil
	}
	zones := rolloutZones{behind: map[string][]string{}}
	talosBehind := map[string]bool{}
	if len(names) > 0 {
		var blocker *contract.Finding
		zones, talosBehind, blocker, problem, err = k.judgedZones(ctx, p, st, names, replaced, release)
		switch {
		case err != nil:
			return contract.Finding{}, false, err
		case blocker != nil:
			return *blocker, true, nil
		case problem != "":
			return unknownRoll(problem), true, nil
		}
	}
	controlPlane := map[string]bool{}
	for _, s := range st.Servers[controlplane.RoleNode] {
		controlPlane[s.Name] = true
	}
	var rolled, order, rebooting, judged []string
	for _, zone := range inLocationOrder(zones.order, slices.Collect(maps.Keys(earlier))) {
		behind := append(slices.Clone(zones.behind[zone]), earlier[zone]...)
		if len(behind) > 0 {
			rolled = append(rolled, zone)
		}
		for _, name := range inJobOrder(behind, controlPlane) {
			order = append(order, name)
			if !slices.Contains(earlier[zone], name) {
				judged = append(judged, name)
			}
			if talosBehind[name] {
				rebooting = append(rebooting, name)
			}
		}
	}
	if len(order) == 0 {
		return contract.Finding{}, false, nil
	}
	var clauses []string
	switch {
	case len(rebooting) > 0:
		clauses = append(clauses, "the upgrade to Talos "+zones.talos+" reboots "+strings.Join(rebooting, ", "))
	case len(judged) > 0 && len(earlier) > 0:
		clauses = append(clauses, "no other node reboots, since each runs Talos "+zones.talos)
	case len(judged) > 0:
		clauses = append(clauses, "no node reboots, since each runs Talos "+zones.talos)
	}
	if restarted := slices.DeleteFunc(slices.Clone(order), func(name string) bool { return slices.Contains(judged, name) }); len(restarted) == 1 {
		clauses = append(clauses, "the replaced node "+restarted[0]+" starts from the cluster image of an earlier release, so whether the upgrade reboots it is unknown")
	} else if len(restarted) > 1 {
		clauses = append(clauses, "the replaced nodes "+strings.Join(restarted, ", ")+" start from the cluster image of an earlier release, so whether the upgrade reboots them is unknown")
	}
	return contract.Finding{Kind: contract.FindingPlan, Text: fmt.Sprintf(
		"the Update gives %d of the cluster's %d nodes the release's machine configuration, one node at a time, zone by zone in the order %s and each zone's control-plane nodes first: %s; %s",
		len(order), len(all), strings.Join(rolled, ", "), strings.Join(order, ", "), strings.Join(clauses, "; "))}, true, nil
}

// judgedZones reads, as the rollout reads them, which of names are behind the release in each zone and which of them
// the Talos upgrade reboots, answering a blocker where the upgrade refuses and a problem where the roll is unknown.
func (k *Cluster) judgedZones(ctx context.Context, p controlplane.Plane, st controlplane.State, names []string, replaced map[string]bool, release string) (rolloutZones, map[string]bool, *contract.Finding, string, error) {
	read, problem, err := rolloutReport(ctx, p, newestServer(st), names)
	if err != nil || problem != "" {
		return rolloutZones{}, nil, nil, problem, err
	}
	kept, err := read.WithoutNodes(func(name string) bool { return replaced[name] || leftBehind(p, st, name) })
	if err != nil {
		return rolloutZones{}, nil, nil, "", err
	}
	zones, problem, err := readZones(kept, names, release)
	var refused *controlplane.Refusal
	switch {
	case errors.As(err, &refused):
		return rolloutZones{}, nil, &contract.Finding{Kind: contract.FindingBlocker, Text: refused.Class + ": " + refused.Message}, "", nil
	case err != nil || problem != "":
		return rolloutZones{}, nil, nil, problem, err
	}
	versions, err := kept.NodeVersions()
	if err != nil {
		return rolloutZones{}, nil, nil, "", err
	}
	talosBehind := map[string]bool{}
	for _, n := range versions {
		talosBehind[n.Name] = n.TalosVersion != zones.talos
	}
	return zones, talosBehind, nil, "", nil
}

// earlierImageNodes are, by zone, the replaced control-plane nodes the rollout gives the release after they boot from a
// cluster image built from an earlier release; problem says why it is unknown which release the image was built from.
func earlierImageNodes(st controlplane.State, replaced map[string]bool, release string) (map[string][]string, string) {
	byZone := map[string][]string{}
	for _, s := range st.Servers[controlplane.RoleNode] {
		if replaced[s.Name] {
			byZone[s.Location] = append(byZone[s.Location], s.Name)
		}
	}
	if len(byZone) == 0 {
		return nil, ""
	}
	switch on, known := st.NodeImageOn(release); {
	case !known:
		return nil, "the cluster keeps no one image labelled with the release it was built from, and a replaced control-plane node boots from that image"
	case on:
		return nil, ""
	}
	return byZone, ""
}

// inLocationOrder is the zones of judged, already in the rollout's order, and of more, in that same order: the
// locations' own order first, then the rest by name.
func inLocationOrder(judged, more []string) []string {
	zones := slices.Clone(judged)
	for _, zone := range more {
		if !slices.Contains(zones, zone) {
			zones = append(zones, zone)
		}
	}
	rank := func(zone string) int {
		if i := slices.Index(controlplane.Locations, zone); i >= 0 {
			return i
		}
		return len(controlplane.Locations)
	}
	slices.SortStableFunc(zones, func(a, b string) int {
		if c := rank(a) - rank(b); c != 0 {
			return c
		}
		return strings.Compare(a, b)
	})
	return zones
}

func unknownRoll(problem string) contract.Finding {
	return contract.Finding{Kind: contract.FindingPlan, Text: "which nodes the Update gives the release's machine configuration is unknown, since " + problem}
}

// replacedNodes are the servers of the control-plane nodes and Cloud workers replace names that the cluster runs.
func replacedNodes(st controlplane.State, replace []string) map[string]bool {
	replaced := map[string]bool{}
	for _, loc := range namedNodes(replace) {
		if node, runs := st.NodeIn(loc); runs {
			replaced[node.Name] = true
		}
	}
	keys := namedWorkers(replace)
	for _, w := range st.Servers[pools.RoleCloudWorker] {
		if slices.Contains(keys, w.Labels[pools.KeyMember]) {
			replaced[w.Name] = true
		}
	}
	return replaced
}

// inJobOrder is names in the order a zone's rollout Job takes them: the control-plane nodes first, each part by name.
func inJobOrder(names []string, controlPlane map[string]bool) []string {
	sorted := slices.Clone(names)
	slices.SortFunc(sorted, func(a, b string) int {
		if controlPlane[a] != controlPlane[b] {
			if controlPlane[a] {
				return -1
			}
			return 1
		}
		return strings.Compare(a, b)
	})
	return sorted
}
