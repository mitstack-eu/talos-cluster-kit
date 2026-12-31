package controlplane

// A hosting install's keys exist only in this call's memory, the serving server's file, the builder's disk, the
// snapshot it becomes and whatever the block's DeployKeys hook makes from them.

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
)

// Hosting is what a platform-hosting install takes from its block.
type Hosting struct {
	// Repository is the cluster repository, owner/name, which Argo CD and OpenBao's init Job reach with deploy keys.
	Repository string
	// Recipient is the armored OpenPGP public key OpenBao's keys leave the cluster encrypted to.
	Recipient []byte
	// DeployKeys, called once with the keys the install mints, returns the deploy keys sealed to them; an error stops the install.
	DeployKeys func(ctx context.Context, keys HostingKeys) (SealedDeployKeys, error)
	// OneInstall, when set, is install run by one call at a time, since DeployKeys writes before a server's name is taken.
	OneInstall func(network Network, install Step) Step
	// GuardOnlyLabel and GuardOnlyValue are the label, and its value, of the namespaces whose pods reach out through the
	// egress guard alone, as the block's framework names them; a hosting plane renders nothing without both.
	GuardOnlyLabel, GuardOnlyValue string
}

// HostingKeys are the keys a hosting install mints.
type HostingKeys struct {
	SealKey []byte
	// SealedSecretsKeyPEM and SealedSecretsCertPEM are the pair the cluster's Sealed Secrets opens with.
	SealedSecretsKeyPEM, SealedSecretsCertPEM []byte
}

// SealedDeployKeys are SealedSecret manifests that open to the write key as components.DeployKeySecret and to the
// read-only key as components.RepositoryCredentialName.
type SealedDeployKeys struct {
	Write, Read []byte
}

const servingFile = serve.Dir + "/hosting.yaml"

func hostingURL() string {
	return "https://" + ServingAddress + ":" + strconv.Itoa(serve.DefaultPort) + "/hosting.yaml"
}

// hostingSet mints the hosting keys, has the block seal its deploy keys to them, and renders the hosting set.
func (p Plane) hostingSet(ctx context.Context, now time.Time) (components.Set, error) {
	flows, err := p.guardFlows()
	if err != nil {
		return components.Set{}, err
	}
	sealKey := make([]byte, components.SealKeyBytes)
	if _, err := rand.Read(sealKey); err != nil {
		return components.Set{}, fmt.Errorf("minting OpenBao's seal key: %w", err)
	}
	keyPEM, certPEM, err := components.NewSealedSecretsKeyPair(now)
	if err != nil {
		return components.Set{}, err
	}
	sealed, err := p.Hosting.DeployKeys(ctx, HostingKeys{SealKey: sealKey, SealedSecretsKeyPEM: keyPEM, SealedSecretsCertPEM: certPEM})
	if err != nil {
		return components.Set{}, err
	}
	locations := p.NodeLocations()
	nodes := make([]string, len(locations))
	for i, loc := range locations {
		nodes[i] = p.LocatedName(RoleNode, loc)
	}
	set, err := components.Hosting(components.HostingInputs{
		SealKey: sealKey, SealedSecretsKeyPEM: keyPEM, SealedSecretsCertPEM: certPEM,
		SealedWriteKey: sealed.Write, SealedReadKey: sealed.Read, Nodes: nodes,
		Init: openbaoinit.Inputs{ToolsImage: toolsImage(), Repository: p.Hosting.Repository, Recipient: p.Hosting.Recipient},
	})
	if err != nil {
		return components.Set{}, err
	}
	set.Inline = append(set.Inline, flows...)
	return set, nil
}

// guardFlows renders the flows of a hosting plane's guard-only namespaces from the label its block names.
func (p Plane) guardFlows() ([]components.Manifest, error) {
	if p.Hosting == nil {
		return nil, nil
	}
	flows, err := components.EgressGuardFlows(p.Hosting.GuardOnlyLabel, p.Hosting.GuardOnlyValue)
	if err != nil {
		return nil, fmt.Errorf("the hosting plane: %w", err)
	}
	return []components.Manifest{flows}, nil
}

// splitFetched takes out of set the signature policy, the runner services' scale set and package caches and the inline
// manifests base adds to the default set, a hosting set's keys, which the builder fetches rather than carries, since with
// them its user data is over Hetzner's limit.
func splitFetched(set, base components.Set) (carried, fetched []components.Manifest) {
	var defaults []string
	for _, m := range components.Default().Inline {
		defaults = append(defaults, m.Name)
	}
	fetchedNames := []string{components.SignaturePolicyName, components.RunnerScaleSetName, components.RunnerCachesName}
	for _, m := range base.Inline {
		if !slices.Contains(defaults, m.Name) {
			fetchedNames = append(fetchedNames, m.Name)
		}
	}
	for _, m := range set.Inline {
		if slices.Contains(fetchedNames, m.Name) {
			fetched = append(fetched, m)
		} else {
			carried = append(carried, m)
		}
	}
	return carried, fetched
}

// servingUserData serves the manifests the builder fetches, as configuration documents, to the builder alone.
func servingUserData(fetched []components.Manifest, now time.Time) (string, *servingFetch, error) {
	docs, err := nodeconfig.InlineManifests(fetched)
	if err != nil {
		return "", nil, err
	}
	content, err := serve.Gzipped(docs)
	if err != nil {
		return "", nil, err
	}
	key, err := serve.NewKey("mitstack hosting set", now)
	if err != nil {
		return "", nil, err
	}
	file := serve.File{Path: servingFile, Permissions: "0600", Content: content, Encoding: serve.GzipBase64}
	data, err := serve.UserData(append(key.Files(), file), serve.Command(netip.MustParseAddr(BuilderAddress), serve.DefaultPort, servingFile))
	if err != nil {
		return "", nil, err
	}
	return data, &servingFetch{url: hostingURL(), pin: key.Pin}, nil
}
