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

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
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

// ClassIstioMinorJump refuses a release whose Istio is more than one minor release from the oldest Istio the cluster
// runs, since Istio upgrades its control plane and data plane one minor release at a time.
const ClassIstioMinorJump = "istio-minor-jump"

// istioSteps names, by Istio minor release, the kit release a cluster takes to run it on the way to a later one.
var istioSteps = map[string]string{"1.31": "talos-cluster-kit v0.186.0, on Istio 1.31.5"}

// rolloutZones is each zone the cluster's nodes run in, in the order the rollout takes them, with the nodes of each
// that are behind the release's machine configuration, the pinned Kubernetes patch release or the pinned Talos, that
// carry the hold from CI jobs their zone's rollout lifts, or that run an API server not yet verifying kubelets once
// every kubelet reads verified.
type rolloutZones struct {
	order       []string
	behind      map[string][]string
	stale       []string
	heldBack    []string
	unverifying []string
	talos       string
	kubernetes  string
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
	everyKubeletVerified, err := read.EveryKubeletVerified()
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
		stale := n.MachineConfig != release || n.TalosVersion != z.talos || n.KubeletVersion != kubernetes
		heldBack := slices.Contains(n.Taints, nodeconfig.JobIsolationHold)
		// An API server already verifying keeps the setting while a kubelet reads unverified, until its node takes another
		// release, and the cluster's health names that kubelet meanwhile.
		unverifying := everyKubeletVerified && n.ControlPlane && !n.VerifiesKubelets
		if stale {
			z.stale = append(z.stale, name)
		}
		if heldBack {
			z.heldBack = append(z.heldBack, name)
		}
		if unverifying {
			z.unverifying = append(z.unverifying, name)
		}
		if stale || heldBack || unverifying {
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

// judgeIstio refuses a release whose Istio images, pinned, run more than one minor release from the oldest Istio
// running lists, and names why the carriage waits while running lists none of them or one whose tag names no release.
func judgeIstio(running []report.ImageRef, pinned []components.Image) (string, error) {
	release, err := istioRelease(pinned)
	if err != nil {
		return "", err
	}
	var names []string
	for _, image := range pinned {
		names = append(names, image.Name)
	}
	slices.Sort(names)
	names = slices.Compact(names)
	var farthest, farthestImage string
	distance := -1
	for _, ref := range running {
		name, tag, _ := controlplane.SplitReference(ref.Image)
		if !slices.Contains(names, name) {
			continue
		}
		version, _, _ := strings.Cut(tag, "-")
		apart, ok := istioMinorsApart(version, release)
		if !ok {
			return fmt.Sprintf("the newest node report lists %s, whose tag names no Istio release, so which Istio the cluster runs is unknown, and the release's component set, on Istio %s, is not committed",
				ref.Image, release), nil
		}
		if apart > distance {
			farthest, farthestImage, distance = version, name, apart
		}
	}
	if distance < 0 {
		return fmt.Sprintf("the newest node report lists none of the Istio images %s, so which Istio the cluster runs is unknown, and the component set of the release, on Istio %s, is not committed",
			strings.Join(names, ", "), release), nil
	}
	if distance <= 1 {
		return "", nil
	}
	step := "each kit release on an Istio minor release between them"
	major, minor, _ := istioMinor(farthest)
	releaseMajor, releaseMinor, _ := istioMinor(release)
	if s, found := istioSteps[fmt.Sprintf("%d.%d", major, minor+1)]; found && major == releaseMajor && minor < releaseMinor {
		step = s
	}
	return "", &controlplane.Refusal{Class: ClassIstioMinorJump, Message: fmt.Sprintf(
		"the release runs Istio %s, and the cluster runs Istio %s in %s, more than one minor release from it, which Istio does not upgrade in one step, so nothing is committed to the cluster repository; take %s first",
		release, farthest, farthestImage, step)}
}

// istioRelease is the one Istio release images run, the part of each tag before its first hyphen.
func istioRelease(images []components.Image) (string, error) {
	var release string
	for _, image := range images {
		version, _, _ := strings.Cut(image.Tag, "-")
		if release != "" && version != release {
			return "", fmt.Errorf("the release's Istio images run Istio %s and %s, so which Istio it carries is unknown", release, version)
		}
		release = version
	}
	if _, _, ok := istioMinor(release); !ok {
		return "", fmt.Errorf("the release's Istio images name Istio %q, which names no release", release)
	}
	return release, nil
}

// istioMinorsApart is how many minor releases version is from release, and false when version names no release.
func istioMinorsApart(version, release string) (int, bool) {
	major, minor, ok := istioMinor(version)
	releaseMajor, releaseMinor, releaseOK := istioMinor(release)
	if !ok || !releaseOK {
		return 0, false
	}
	if major != releaseMajor {
		return 2, true
	}
	return max(minor-releaseMinor, releaseMinor-minor), true
}

// istioMinor is an Istio release's major and minor numbers, such as 1 and 32 of 1.32.1, and false for no release.
func istioMinor(version string) (major, minor int, ok bool) {
	_, err := fmt.Sscanf(version, "%d.%d.", &major, &minor)
	return major, minor, err == nil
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

// waitsOn says which nodes the Job job gives the release, or lifts the hold from CI jobs from, before the next zone,
// each in rollout order, a hold lifting only after an isolated job pod completes where the cluster isolates its jobs.
func (z rolloutZones) waitsOn(job, zone string, isolates bool) string {
	var stale, heldBack, unverifying []string
	for _, in := range z.order {
		for _, name := range z.behind[in] {
			if slices.Contains(z.stale, name) {
				stale = append(stale, name)
			}
			if slices.Contains(z.heldBack, name) {
				heldBack = append(heldBack, name)
			}
			if slices.Contains(z.unverifying, name) {
				unverifying = append(unverifying, name)
			}
		}
	}
	var reads []string
	if len(stale) > 0 {
		reads = append(reads, fmt.Sprintf("%s on a machine configuration other than the release's, a Kubernetes release other than %s or a Talos release other than %s",
			strings.Join(stale, ", "), z.kubernetes, z.talos))
	}
	if len(unverifying) > 0 {
		reads = append(reads, fmt.Sprintf("every kubelet verified while the API server of %s does not verify kubelets", strings.Join(unverifying, ", ")))
	}
	switch {
	case len(heldBack) > 0 && isolates:
		reads = append(reads, fmt.Sprintf("that %s joined held back from CI jobs until its zone's Job upgrades its Talos and starts an isolated job pod on it",
			strings.Join(heldBack, ", ")))
	case len(heldBack) > 0:
		reads = append(reads, fmt.Sprintf("that %s carries the hold from CI jobs while the cluster's runners isolate no job, so its zone's Job lifts it",
			strings.Join(heldBack, ", ")))
	}
	return fmt.Sprintf("the newest node report reads %s, which %s gives each node of zone %s before the next zone", strings.Join(reads, ", and "), job, zone)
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
	baseline.WithoutOpenBao, baseline.Components = !carried.RunsOpenBao(), carried.Components
	return baseline.Gate(read)
}
