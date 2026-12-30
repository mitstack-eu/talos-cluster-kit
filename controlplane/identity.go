package controlplane

// Every call finds a subscription's resources by their labels alone, since a name is only a readable handle.

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

const (
	KeyBlock           = "mitstack.dev/block"
	KeySubscription    = "mitstack.dev/subscription"
	KeyRole            = "mitstack.dev/role"
	KeyEnrolmentSHA256 = "mitstack.dev/enrolment-sha256"
	KeyIssuerBucket    = "mitstack.dev/issuer-bucket"
	// KeyGatewayList is the mark of the pinned list, egress ports and ingress load balancers a gateway was built from.
	KeyGatewayList = "mitstack.dev/gateway-list"
	// KeyGatewaySucceeds is the id of the gateway a successor is built to take the address of.
	KeyGatewaySucceeds = "mitstack.dev/gateway-succeeds"
	// KeyPoweredOnAt is when the plane last powered a gateway back on, in Unix seconds, so it does so once an outage.
	KeyPoweredOnAt = "mitstack.dev/powered-on-at"
	// KeyWorkerConfig is the fingerprint of the worker configuration a worker builder and its image were built with.
	KeyWorkerConfig = "mitstack.dev/worker-config"
	// KeyMadeBy names the call that made a server, and for an install's how many servers it makes, so a failed call
	// deletes its own servers alone and a later one sees an install cut off.
	KeyMadeBy = "mitstack.dev/made-by"

	// maxNameLength is the longest hostname label, which a Hetzner server name must be.
	maxNameLength           = 63
	nameSuffixLength        = 8
	enrolmentTokenBytes     = 32
	issuerBucketPrefix      = "mitstack-oidc-"
	issuerBucketRandomBytes = 16
	issuerRegion            = "eu-central-1"
)

// Role names what a labelled resource is to the cluster, since several share a Hetzner kind.
type Role string

const (
	RoleGateway Role = "gateway"
	RoleBuilder Role = "builder"
	RoleNode    Role = "node"
	RoleImage   Role = "image"
	RoleAPI     Role = "api"
	RoleIngress Role = "ingress"
	// RoleServing is the short-lived server that hands the builder a hosting set's keys and a signer list's policy.
	RoleServing Role = "serving"
	// RoleWorkerBuilder builds the worker image, which RoleWorkerImage labels once it is a snapshot.
	RoleWorkerBuilder Role = "worker-builder"
	RoleWorkerImage   Role = "worker-image"
	// RoleCloudWorker labels each server of the Cloud pool, which boots from the worker image.
	RoleCloudWorker Role = "cloud-worker"
	// RoleWorkerClaim labels the firewall by which one call at a time claims the dedicated server.
	RoleWorkerClaim Role = "worker-claim"
	// RoleHelper labels the short-lived server that works on the dedicated server, and that helper's firewall.
	RoleHelper Role = "robot-helper"
)

var labelValueRe = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?$`)

var lowerBase32 = base32.StdEncoding.WithPadding(base32.NoPadding)

// ValidLabelValue reports whether s may stand as a Hetzner label value, as a subscription id must.
func ValidLabelValue(s string) bool {
	return labelValueRe.MatchString(s)
}

// Selector finds every resource of the plane's subscription.
func (p Plane) Selector() string {
	return KeyBlock + "=" + p.Block + "," + KeySubscription + "=" + p.Subscription
}

// carries is whether s carries the labels Selector selects by.
func (p Plane) carries(s Server) bool {
	return s.Labels[KeyBlock] == p.Block && s.Labels[KeySubscription] == p.Subscription
}

// RoleSelector is the label selector a load balancer finds its targets by, so a replaced node needs no edit to it.
func (p Plane) RoleSelector(r Role) string {
	return p.Selector() + "," + KeyRole + "=" + string(r)
}

// Labels are the labels a resource of role r carries.
func (p Plane) Labels(r Role) map[string]string {
	return map[string]string{KeyBlock: p.Block, KeySubscription: p.Subscription, KeyRole: string(r)}
}

// Name is the app's name and the subscription's first characters, with the role after them.
func (p Plane) Name(r Role) string {
	suffix := hostnamePart(p.Subscription)
	if len(suffix) > nameSuffixLength {
		suffix = strings.Trim(suffix[:nameSuffixLength], "-")
	}
	tail := "-" + suffix + "-" + string(r)
	prefix := hostnamePart(p.AppName)
	if room := maxNameLength - len(tail); len(prefix) > room {
		prefix = strings.Trim(prefix[:room], "-")
	}
	if prefix == "" {
		prefix = "talos"
	}
	return prefix + tail
}

// LocatedName is Name with the location after the role, so the name says where the resource runs.
func (p Plane) LocatedName(r Role, loc string) string {
	return p.Name(Role(string(r) + "-" + loc))
}

func (p Plane) clusterName() string {
	if name := hostnamePart(p.AppName); name != "" {
		return name
	}
	return "talos"
}

func hostnamePart(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

// enrolmentTokenDigest is base32 rather than hex, since its 52 characters fit a Hetzner label value.
func enrolmentTokenDigest(token string) string {
	return labelDigest(token)
}

// labelDigest is the SHA-256 of s as a Hetzner label value, which holds 52 lowercase base32 characters.
func labelDigest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return strings.ToLower(lowerBase32.EncodeToString(sum[:]))
}

func mintEnrolmentToken() (string, error) {
	raw := make([]byte, enrolmentTokenBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("minting the enrolment token: %w", err)
	}
	return hex.EncodeToString(raw), nil
}

// mintIssuerBucket takes nothing from the subscription, org or app, so the bucket name cannot be guessed.
func mintIssuerBucket() (string, error) {
	raw := make([]byte, issuerBucketRandomBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("minting the issuer bucket name: %w", err)
	}
	return issuerBucketPrefix + strings.ToLower(lowerBase32.EncodeToString(raw)), nil
}

// issuerURL is where the platform publishes the cluster's discovery document and key set, in the bucket's own host.
func issuerURL(bucket, subscriptionID string) *url.URL {
	return &url.URL{Scheme: "https", Host: bucket + ".s3." + issuerRegion + ".amazonaws.com", Path: "/" + subscriptionID}
}

// ClassGatewayLabelsLost refuses to delete or rebuild the only gateway of a plane in one location while its network
// lacks the enrolment digest or the issuer bucket, since no other gateway remains to copy them from.
const ClassGatewayLabelsLost = "gateway-labels-lost"

// identityKeys are the cluster's enrolment digest and issuer bucket, which its network holds for the cluster's whole
// life, since a gateway rebuilt while no other stands has no sibling to copy them from.
var identityKeys = []string{KeyEnrolmentSHA256, KeyIssuerBucket}

func holdsIdentity(network Network) bool { return len(missingIdentity(network)) == 0 }

// missingIdentity names each identity label the network lacks, joined for a message.
func missingIdentity(network Network) []string {
	return slices.DeleteFunc(slices.Clone(identityKeys), func(key string) bool { return network.Labels[key] != "" })
}

// setIdentity adds values to the labels the network holds now, since another call may have written one meanwhile.
func (p Plane) setIdentity(ctx context.Context, network Network, values map[string]string) error {
	networks, err := p.API.ListNetworks(ctx, p.Selector())
	if err != nil {
		return err
	}
	i := slices.IndexFunc(networks, func(n Network) bool { return n.ID == network.ID })
	if i < 0 {
		return fmt.Errorf("network %d no longer carries the subscription's labels", network.ID)
	}
	labels := maps.Clone(networks[i].Labels)
	maps.Copy(labels, values)
	return p.API.SetNetworkLabels(ctx, network.ID, labels)
}

// identity is each identity label the network holds. One the shared gateway carries beside its install's name goes
// before it, since the network keeps an earlier install's until a later install ends.
func (st State) identity(network Network) map[string]string {
	gw, _ := st.SharedGateway()
	values := map[string]string{}
	for _, key := range identityKeys {
		values[key] = network.Labels[key]
		if values[key] != "" && gw.Labels[KeyMadeBy] != "" && gw.Labels[key] != "" {
			values[key] = gw.Labels[key]
		}
	}
	return values
}

// CopyIdentityStep copies onto the network each identity label only a gateway carries, since every reader reads them
// from the network, and a block takes it ahead of any refusal so a refused cluster still keeps its outputs. A gateway
// that names the install that made it also replaces what an install before it left there.
func (p Plane) CopyIdentityStep(st State, network Network) (Step, bool) {
	gw, ok := st.SharedGateway()
	if !ok {
		return Step{}, false
	}
	identity, values := st.identity(network), map[string]string{}
	var copied []string
	for _, key := range identityKeys {
		if value := cmp.Or(identity[key], gw.Labels[key]); value != network.Labels[key] {
			values[key] = value
			copied = append(copied, key)
		}
	}
	if len(copied) == 0 {
		return Step{}, false
	}
	return Step{fmt.Sprintf("copy %s from gateway %d onto the network, which holds them for the cluster's whole life", strings.Join(copied, " and "), gw.ID),
		func(ctx context.Context) error { return p.setIdentity(ctx, network, values) }}, true
}
