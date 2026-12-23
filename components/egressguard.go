package components

import (
	_ "embed"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
)

// The egress guard's names as its served manifest gives them, which the policy writer changes its objects by.
const (
	EgressGuardNamespace = "mitstack-egress"
	EgressGuardName      = "mitstack-egress-guard"
	EgressGuardPort      = 4750
	// EgressGuardMetricsPort serves the guard's count of refused tunnels to the telemetry Collector alone.
	EgressGuardMetricsPort = 4751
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

// EgressGuardFlowsName names the flows of the guard-only namespaces, which a hosting cluster renders from its block's label.
const EgressGuardFlowsName = "mitstack-egress-guard-flows"

//go:embed hosting/egress-guard-flows.yaml
var egressGuardFlowsTemplate string

var egressGuardFlows = tmpl.Must("the egress guard's flows", egressGuardFlowsTemplate)

// Kubernetes takes a label key as an optional DNS subdomain and a slash before a name, and a value as a name, which
// admits no quote, colon, space or line break, so each sits whole in the rendered selector.
var (
	labelPrefix = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
	labelName   = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`)
)

const (
	labelPrefixLimit = 253
	labelNameLimit   = 63
)

// EgressGuardFlows renders the flows of the namespaces whose label holds value: their pods look up the guard's name and
// reach the guard alone, and the guard takes tunnels from them alone. It refuses a missing or malformed label or value,
// which the block's framework names and the kit holds no default for.
func EgressGuardFlows(label, value string) (Manifest, error) {
	if err := checkGuardOnlyLabel(label, value); err != nil {
		return Manifest{}, fmt.Errorf("the egress guard's flows: %w", err)
	}
	host, _, _ := strings.Cut(EgressGuardAddress, ":")
	out, err := tmpl.Execute(egressGuardFlows, map[string]any{"Name": EgressGuardFlowsName, "Label": label, "Value": value,
		"Host": host, "Namespace": EgressGuardNamespace, "Guard": EgressGuardName, "Port": EgressGuardPort,
		"MetricsPort": EgressGuardMetricsPort, "CollectorNamespace": TelemetryNamespace, "Collector": telemetryClusterCopy})
	if err != nil {
		return Manifest{}, err
	}
	return Manifest{Name: EgressGuardFlowsName, Path: "components/hosting/" + EgressGuardFlowsName + ".yaml", Bytes: out}, nil
}

func checkGuardOnlyLabel(label, value string) error {
	if label == "" || value == "" {
		return fmt.Errorf("the block names the guard-only namespace label %q with the value %q, and both are required", label, value)
	}
	prefix, name, prefixed := strings.Cut(label, "/")
	if !prefixed {
		prefix, name = "", label
	}
	if prefixed && (len(prefix) > labelPrefixLimit || !labelPrefix.MatchString(prefix)) || len(name) > labelNameLimit || !labelName.MatchString(name) {
		return fmt.Errorf("the guard-only namespace label %q is no Kubernetes label key", label)
	}
	if len(value) > labelNameLimit || !labelName.MatchString(value) {
		return fmt.Errorf("the guard-only namespace label's value %q is no Kubernetes label value", value)
	}
	return nil
}
