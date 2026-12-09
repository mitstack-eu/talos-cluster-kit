package robotcluster

import (
	"context"
	"errors"
	"fmt"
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

// rollFinding names the nodes the Update gives the release's machine configuration, judged as the rollout judges them,
// leaving out each node and Cloud worker the request replaces, since those start on the release. It reports false while
// the Update rolls no node: every node runs the release, or the cluster has no node or no gateway CA yet.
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
	names := slices.DeleteFunc(clusterNodes(st, worker), func(name string) bool { return replaced[name] })
	read, problem, err := rolloutReport(ctx, p, newestServer(st), names)
	if err != nil {
		return contract.Finding{}, false, err
	}
	if problem != "" {
		return unknownRoll(problem), true, nil
	}
	kept, err := read.WithoutNodes(func(name string) bool { return replaced[name] || leftBehind(p, st, name) })
	if err != nil {
		return contract.Finding{}, false, err
	}
	zones, problem, err := readZones(kept, names, release)
	var refused *controlplane.Refusal
	switch {
	case errors.As(err, &refused):
		return contract.Finding{Kind: contract.FindingBlocker, Text: refused.Message}, true, nil
	case err != nil:
		return contract.Finding{}, false, err
	case problem != "":
		return unknownRoll(problem), true, nil
	}
	versions, err := kept.NodeVersions()
	if err != nil {
		return contract.Finding{}, false, err
	}
	talosBehind := map[string]bool{}
	for _, n := range versions {
		talosBehind[n.Name] = n.TalosVersion != zones.talos
	}
	controlPlane := map[string]bool{}
	for _, s := range st.Servers[controlplane.RoleNode] {
		controlPlane[s.Name] = true
	}
	var rolled, order, rebooting []string
	for _, zone := range zones.order {
		if len(zones.behind[zone]) > 0 {
			rolled = append(rolled, zone)
		}
		for _, name := range inJobOrder(zones.behind[zone], controlPlane) {
			order = append(order, name)
			if talosBehind[name] {
				rebooting = append(rebooting, name)
			}
		}
	}
	if len(order) == 0 {
		return contract.Finding{}, false, nil
	}
	reboots := "no node reboots, since each runs Talos " + zones.talos
	if len(rebooting) > 0 {
		reboots = "the upgrade to Talos " + zones.talos + " reboots " + strings.Join(rebooting, ", ")
	}
	return contract.Finding{Kind: contract.FindingPlan, Text: fmt.Sprintf(
		"the Update gives %d of the cluster's %d nodes the release's machine configuration, one node at a time, zone by zone in the order %s and each zone's control-plane nodes first: %s; %s",
		len(order), len(names), strings.Join(rolled, ", "), strings.Join(order, ", "), reboots)}, true, nil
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
