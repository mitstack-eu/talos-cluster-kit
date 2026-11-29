package robotcluster

// The rollout reads each node's zone, Talos and kubelet from the node report, and moves a zone only once the zone
// before it reads back what served as that zone started.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// ClassKubernetesMinorJump refuses a release whose pinned Kubernetes is another minor release than a node's kubelet
// runs, since the zone-by-zone upgrade moves a Kubernetes patch release only.
const ClassKubernetesMinorJump = "kubernetes-minor-jump"

// ClassTalosMinorJump refuses a release whose pinned Talos is another minor release than a node runs, since the
// configuration the zone-by-zone upgrade gives is written for the pinned minor release.
const ClassTalosMinorJump = "talos-minor-jump"

// rolloutZones is each zone the cluster's nodes run in, in the order the rollout takes them, with the nodes of each
// that are behind the release's machine configuration, the pinned Kubernetes patch release or the pinned Talos.
type rolloutZones struct {
	order      []string
	behind     map[string][]string
	talos      string
	kubernetes string
}

// readZones reads each node of names and every other node read lists in a zone, since a zone's Job changes each node
// of its zone, refusing a node on another Kubernetes or Talos minor release, and names such another node read not
// Ready, a node the report gives no zone, Talos or kubelet release, or names given none, since the rollout could not
// change, place or judge it.
func readZones(read report.Read, names []string, release string) (rolloutZones, string, error) {
	z := rolloutZones{behind: map[string][]string{}, talos: tools.Pin("TALOS_VERSION"), kubernetes: tools.Pin("KUBERNETES_VERSION")}
	kubernetes := z.kubernetes
	if z.talos == "" || kubernetes == "" {
		return z, "", errors.New("tools.env pins no TALOS_VERSION or KUBERNETES_VERSION, so no node's release can be judged")
	}
	pinnedMajor, pinnedMinor, ok := talosMinor(z.talos)
	if !ok {
		return z, "", fmt.Errorf("tools.env pins Talos %q, which names no release, so no node's release can be judged", z.talos)
	}
	if len(names) == 0 {
		return z, "the cluster lists no node to judge, so whether its nodes run the release is unknown", nil
	}
	versions, err := read.NodeVersions()
	if err != nil {
		return z, "", err
	}
	byName := map[string]report.NodeVersion{}
	for _, n := range versions {
		byName[n.Name] = n
	}
	judged := slices.Clone(names)
	for _, n := range versions {
		if n.Zone == "" || slices.Contains(judged, n.Name) {
			continue
		}
		if !n.Serving {
			return z, notReady(n.Name), nil
		}
		judged = append(judged, n.Name)
	}
	zones := map[string]bool{}
	for _, name := range judged {
		n := byName[name]
		var unread string
		switch {
		case n.Zone == "":
			unread = "zone"
		case n.TalosVersion == "":
			unread = "Talos release"
		case n.KubeletVersion == "":
			unread = "kubelet release"
		}
		if unread != "" {
			return z, fmt.Sprintf("the newest node report gives no %s of node %s, so whether it runs the release, and which zone's rollout gives it the release, is unknown", unread, name), nil
		}
		if minor(n.KubeletVersion) != minor(kubernetes) {
			return z, "", &controlplane.Refusal{Class: ClassKubernetesMinorJump, Message: fmt.Sprintf(
				"the release pins Kubernetes %s, and node %s runs Kubernetes %s, another minor release, which the zone-by-zone upgrade does not move, so no node changes",
				kubernetes, name, n.KubeletVersion)}
		}
		runMajor, runMinor, ok := talosMinor(n.TalosVersion)
		if !ok {
			return z, fmt.Sprintf("the newest node report gives node %s the Talos release %q, which names no release, so whether it runs the release is unknown", name, n.TalosVersion), nil
		}
		if runMajor != pinnedMajor || runMinor != pinnedMinor {
			return z, "", &controlplane.Refusal{Class: ClassTalosMinorJump, Message: fmt.Sprintf(
				"the release pins Talos %s, and node %s runs Talos %s, another minor release, which the zone-by-zone upgrade does not move, since the configuration it gives is written for the pinned minor release, so no node changes",
				z.talos, name, n.TalosVersion)}
		}
		zones[n.Zone] = true
		if n.MachineConfig != release || n.TalosVersion != z.talos || n.KubeletVersion != kubernetes {
			z.behind[n.Zone] = append(z.behind[n.Zone], name)
		}
	}
	for _, loc := range controlplane.Locations {
		if zones[loc] {
			z.order = append(z.order, loc)
			delete(zones, loc)
		}
	}
	z.order = append(z.order, slices.Sorted(maps.Keys(zones))...)
	return z, "", nil
}

// talosMinor is a Talos release's major and minor numbers, such as 1 and 14 of v1.14.7, and false for no release.
func talosMinor(version string) (major, minor int, ok bool) {
	_, err := fmt.Sscanf(version, "v%d.%d.", &major, &minor)
	return major, minor, err == nil
}

// minor is a Kubernetes release's major and minor version, such as v1.37 of v1.37.1.
func minor(version string) string {
	major, rest, _ := strings.Cut(version, ".")
	minor, _, _ := strings.Cut(rest, ".")
	return major + "." + minor
}

// held is the zone whose rollout of release main holds, the first in rollout order, and empty while main holds none.
func (z rolloutZones) held(release string, held map[string]string) string {
	for _, zone := range z.order {
		if _, ok := held[noderollout.Path(release, zone)]; ok {
			return zone
		}
	}
	return ""
}

// next is the first zone in rollout order with a node behind, and empty once none is.
func (z rolloutZones) next() string {
	for _, zone := range z.order {
		if len(z.behind[zone]) > 0 {
			return zone
		}
	}
	return ""
}

func (z rolloutZones) allBehind() []string {
	var names []string
	for _, zone := range z.order {
		names = append(names, z.behind[zone]...)
	}
	return names
}

// zoneGate names the check read fails against what the rollout at path recorded as serving when its zone started,
// judging OpenBao only on a cluster whose carried release runs it.
func (g *githubAccess) zoneGate(ctx context.Context, read report.Read, carried rollout.Release, path string) (string, error) {
	content, found, err := g.readFile(ctx, path)
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("%s in %s is listed on main and cannot be read", path, g.Repo.FullName())
	}
	baseline, err := noderollout.RecordedBaseline([]byte(content))
	if err != nil {
		return "", fmt.Errorf("%s in %s: %w", path, g.Repo.FullName(), err)
	}
	baseline.WithoutOpenBao = !carried.RunsOpenBao()
	return baseline.Gate(read)
}
