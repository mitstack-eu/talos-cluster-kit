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

// rollPlan is the roll the Update runs: the zones it rolls and their nodes in the Job's order, the judged nodes whose
// Talos upgrade reboots them, and the replaced nodes booting from an image of an earlier release, whose reboot is unread.
type rollPlan struct {
	zones, order, rebooting, restarted []string
	judged                             bool
	talos                              string
}

// rollFinding names the nodes the Update gives the release's machine configuration, as rollOrder classifies them.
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
	worker := ""
	if !k.cloudOnly(d) {
		worker = p.Name("worker")
	}
	all := clusterNodes(st, worker)
	runners, err := k.runnersFor(d)
	if err != nil {
		return contract.Finding{}, false, err
	}
	isolates := runners != nil && runners.IsolateJobs
	// The runners and the telemetry decide the worker configuration the release renders, which the Update judges by.
	p = withTelemetry(p, d)
	p.Runners = runners
	plan, stop, err := k.rollOrder(ctx, p, st, all, replacedNodes(st, d.Replace), release, isolates)
	switch {
	case err != nil:
		return contract.Finding{}, false, err
	case stop != nil:
		return *stop, true, nil
	case len(plan.order) == 0:
		return contract.Finding{}, false, nil
	}
	return contract.Finding{Kind: contract.FindingPlan, Text: fmt.Sprintf(
		"the Update gives %d of the cluster's %d nodes the release's machine configuration, one node at a time, zone by zone in the order %s and each zone's control-plane nodes first: %s; %s",
		len(plan.order), len(all), strings.Join(plan.zones, ", "), strings.Join(plan.order, ", "), strings.Join(rollClauses(plan), "; "))}, true, nil
}

// rollOrder classifies the nodes of all the Update gives the release: each node it keeps as the rollout judges it, and
// each replaced node by the release of the image it boots from, which leaves the roll only when that is the release.
// stop is the finding that ends the plan instead, a blocker where the Update refuses or a roll that is unknown.
func (k *Cluster) rollOrder(ctx context.Context, p controlplane.Plane, st controlplane.State, all []string, replaced map[string]bool, release string, isolates bool) (rollPlan, *contract.Finding, error) {
	restarted, problem := earlierImageNodes(st, replaced, release)
	if problem != "" {
		stop := unknownRoll(problem)
		return rollPlan{}, &stop, nil
	}
	zones, talosBehind := rolloutZones{behind: map[string][]string{}}, map[string]bool{}
	if kept := slices.DeleteFunc(slices.Clone(all), func(name string) bool { return replaced[name] }); len(kept) > 0 {
		var stop *contract.Finding
		var err error
		if zones, talosBehind, stop, err = k.judgedZones(ctx, p, st, kept, replaced, release, isolates); err != nil || stop != nil {
			return rollPlan{}, stop, err
		}
	}
	controlPlane := map[string]bool{}
	for _, s := range st.Servers[controlplane.RoleNode] {
		controlPlane[s.Name] = true
	}
	plan := rollPlan{talos: zones.talos}
	for _, zone := range inLocationOrder(zones.order, slices.Collect(maps.Keys(restarted))) {
		behind := append(slices.Clone(zones.behind[zone]), restarted[zone]...)
		if len(behind) > 0 {
			plan.zones = append(plan.zones, zone)
		}
		for _, name := range inJobOrder(behind, controlPlane) {
			plan.order = append(plan.order, name)
			switch {
			case slices.Contains(restarted[zone], name):
				plan.restarted = append(plan.restarted, name)
			case talosBehind[name]:
				plan.judged, plan.rebooting = true, append(plan.rebooting, name)
			default:
				plan.judged = true
			}
		}
	}
	return plan, nil, nil
}

// rollClauses say which of plan's nodes the Talos upgrade reboots, and for which that is unknown.
func rollClauses(plan rollPlan) []string {
	var clauses []string
	switch {
	case len(plan.rebooting) > 0:
		clauses = append(clauses, "the upgrade to Talos "+plan.talos+" reboots "+strings.Join(plan.rebooting, ", "))
	case plan.judged && len(plan.restarted) > 0:
		clauses = append(clauses, "no other node reboots, since each runs Talos "+plan.talos)
	case plan.judged:
		clauses = append(clauses, "no node reboots, since each runs Talos "+plan.talos)
	}
	switch len(plan.restarted) {
	case 0:
	case 1:
		clauses = append(clauses, "the replaced node "+plan.restarted[0]+" starts from an image of an earlier release, so whether the upgrade reboots it is unknown")
	default:
		clauses = append(clauses, "the replaced nodes "+strings.Join(plan.restarted, ", ")+" start from an image of an earlier release, so whether the upgrade reboots them is unknown")
	}
	return clauses
}

// judgedZones reads, as the rollout reads them, which of names are behind the release in each zone and which of them
// the Talos upgrade reboots, a node held back from CI jobs rebooting only where the cluster isolates them; stop is a
// blocker where the upgrade refuses, or the finding that the roll is unknown.
func (k *Cluster) judgedZones(ctx context.Context, p controlplane.Plane, st controlplane.State, names []string, replaced map[string]bool, release string, isolates bool) (rolloutZones, map[string]bool, *contract.Finding, error) {
	unknown := func(problem string) *contract.Finding {
		stop := unknownRoll(problem)
		return &stop
	}
	read, problem, err := rolloutReport(ctx, p, newestServer(st), names)
	if err != nil {
		return rolloutZones{}, nil, nil, err
	}
	if problem != "" {
		return rolloutZones{}, nil, unknown(problem), nil
	}
	kept, err := read.WithoutNodes(func(name string) bool { return replaced[name] || leftBehind(p, st, name) })
	if err != nil {
		return rolloutZones{}, nil, nil, err
	}
	workerConfig, err := p.WorkerConfigName()
	if err != nil {
		return rolloutZones{}, nil, nil, err
	}
	if kept, err = kept.WithWorkersOnRelease(release, workerConfig); err != nil {
		return rolloutZones{}, nil, nil, err
	}
	zones, problem, err := readZones(kept, names, release)
	var refused *controlplane.Refusal
	switch {
	case errors.As(err, &refused):
		return rolloutZones{}, nil, &contract.Finding{Kind: contract.FindingBlocker, Text: refused.Class + ": " + refused.Message}, nil
	case err != nil:
		return rolloutZones{}, nil, nil, err
	case problem != "":
		return rolloutZones{}, nil, unknown(problem), nil
	}
	versions, err := kept.NodeVersions()
	if err != nil {
		return rolloutZones{}, nil, nil, err
	}
	talosBehind := map[string]bool{}
	for _, n := range versions {
		talosBehind[n.Name] = n.TalosVersion != zones.talos || isolates && slices.Contains(zones.heldBack, n.Name)
	}
	return zones, talosBehind, nil, nil
}

// earlierImageNodes are, by zone, the replaced nodes the rollout gives the release after they boot from an image built
// from an earlier release: the cluster image for a control-plane node, the worker image for a Cloud worker. problem says
// why it is unknown which release such an image was built from.
func earlierImageNodes(st controlplane.State, replaced map[string]bool, release string) (map[string][]string, string) {
	byZone := map[string][]string{}
	for _, image := range []struct {
		role   controlplane.Role
		on     func(string) (bool, bool)
		unread string
	}{
		{controlplane.RoleNode, st.NodeImageOn, "the cluster keeps no one image labelled with the release it was built from, and a replaced control-plane node boots from that image"},
		{pools.RoleCloudWorker, st.WorkerImageOn, "the worker image a replaced Cloud worker boots from names no release it was built from"},
	} {
		booting := slices.DeleteFunc(slices.Clone(st.Servers[image.role]), func(s controlplane.Server) bool { return !replaced[s.Name] })
		if len(booting) == 0 {
			continue
		}
		switch on, known := image.on(release); {
		case !known:
			return nil, image.unread
		case on:
			continue
		}
		for _, s := range booting {
			byZone[s.Location] = append(byZone[s.Location], s.Name)
		}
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
