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
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// ClassKubernetesMinorJump refuses a release whose pinned Kubernetes is another minor release than a node's kubelet
// runs, since the zone-by-zone upgrade moves a Kubernetes patch release only.
const ClassKubernetesMinorJump = "kubernetes-minor-jump"

// rolloutZones is each zone the cluster's nodes run in, in the order the rollout takes them, with the nodes of each
// that are behind the release's machine configuration, the pinned Kubernetes patch release or the pinned Talos.
type rolloutZones struct {
	order      []string
	behind     map[string][]string
	talos      string
	kubernetes string
}

// readZones reads each node of names from read, refusing a Kubernetes minor jump, and names a node the report gives
// no zone, Talos or kubelet release, or names given none, since the rollout could not place or judge it.
func readZones(read report.Read, names []string, release string) (rolloutZones, string, error) {
	z := rolloutZones{behind: map[string][]string{}, talos: tools.Pin("TALOS_VERSION"), kubernetes: tools.Pin("KUBERNETES_VERSION")}
	kubernetes := z.kubernetes
	if z.talos == "" || kubernetes == "" {
		return z, "", errors.New("tools.env pins no TALOS_VERSION or KUBERNETES_VERSION, so no node's release can be judged")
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
	zones := map[string]bool{}
	for _, name := range names {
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

// zoneGate names the check read fails against what the rollout at path recorded as serving when its zone started.
func zoneGate(ctx context.Context, gh *githubAccess, read report.Read, path string) (string, error) {
	content, found, err := gh.readFile(ctx, path)
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("%s in %s is listed on main and cannot be read", path, gh.Repo.FullName())
	}
	baseline, err := noderollout.RecordedBaseline([]byte(content))
	if err != nil {
		return "", fmt.Errorf("%s in %s: %w", path, gh.Repo.FullName(), err)
	}
	return baseline.Gate(read)
}
