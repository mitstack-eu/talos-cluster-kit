package components

import (
	_ "embed"
	"fmt"
	"regexp"
	"strconv"
)

// The egress guard's names as its served manifest gives them, which the policy writer changes its objects by.
const (
	EgressGuardNamespace = "mitstack-egress"
	EgressGuardName      = "mitstack-egress-guard"
	EgressGuardPort      = 4750
	// EgressGuardTokenSecret holds the guard's token for the reach route under EgressGuardTokenKey, renewed in place.
	EgressGuardTokenSecret = "mitstack-egress-guard-token"
	EgressGuardTokenKey    = "token"
	// EgressPolicyWriter names the policy writer, as the Role it acts through and the field manager of its writes.
	EgressPolicyWriter = "mitstack-egress-policy"
)

// The keys of the guard's ConfigMap, named EgressGuardName, each of which the guard takes as a flag.
const (
	EgressGuardOriginKey       = "origin"
	EgressGuardSubscriptionKey = "subscription"
	EgressGuardDenyKey         = "deny"
)

// EgressGuardAddress is where a copy in a guard-only namespace opens its tunnels, which a hosting cluster outputs.
var EgressGuardAddress = EgressGuardName + "." + EgressGuardNamespace + ".svc.cluster.local:" + strconv.Itoa(EgressGuardPort)

const egressGuardManifestName = "mitstack-egress-guard"

//go:embed hosting/egress-guard.yaml
var egressGuardManifest []byte

var guardImageLine = regexp.MustCompile(`(?m)^\s+image: ((ghcr\.io/[a-z0-9/-]+):v[0-9.]+@sha256:[0-9a-f]{64})$`)

// EgressGuardImage is the guard image the served manifest pins by digest.
var EgressGuardImage, egressGuardRepository = mustGuardImage(egressGuardManifest)

func mustGuardImage(manifest []byte) (image, repository string) {
	found := guardImageLine.FindAllSubmatch(manifest, -1)
	if len(found) != 1 {
		panic(fmt.Sprintf("the egress guard's manifest pins %d images by tag and digest, want one", len(found)))
	}
	return string(found[0][1]), string(found[0][2])
}
