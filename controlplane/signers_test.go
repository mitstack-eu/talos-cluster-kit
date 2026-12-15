package controlplane_test

import (
	"fmt"
	mathrand "math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

var kitSigner = components.Signer{
	Repository: "ghcr.io/mitstack-eu/talos-cluster-kit-tools",
	Issuer:     "https://token.actions.githubusercontent.com",
	Subject:    "https://github.com/mitstack-eu/talos-cluster-kit/.github/workflows/ci.yml@refs/heads/main",
}

func signed(h *harness) { h.plane.Signers = []components.Signer{kitSigner} }

const privateRegistry = "123456789012.dkr.ecr.eu-central-1.amazonaws.com"

func privatelySigned(h *harness) {
	h.plane.Signers = []components.Signer{kitSigner, {Repository: privateRegistry + "/shop-api", Issuer: kitSigner.Issuer,
		Subject: kitSigner.Subject, PullSecret: components.SecretRef{Namespace: "app-shop", Name: "registry-login"}}}
}

// longestSignerList gives the plane the longest signer list the kit takes, which the user-data reserve is measured with.
func longestSignerList(h *harness) {
	random := mathrand.New(mathrand.NewChaCha8([32]byte{1}))
	text := func(prefix string, length int) string {
		const letters = "abcdefghijklmnopqrstuvwxyz0123456789"
		out := []byte(prefix)
		for len(out) < length {
			out = append(out, letters[random.IntN(len(letters))])
		}
		return string(out)
	}
	repository := func(int) (string, components.SecretRef) {
		return text("ghcr.io/", components.SignerRepositoryLimit), components.SecretRef{}
	}
	if h.plane.Hosting != nil {
		var logins []components.SecretRef
		for range components.SignerLoginLimit {
			logins = append(logins, components.SecretRef{Namespace: text("n", components.SignerSecretLimit), Name: text("s", components.SignerSecretLimit)})
		}
		repository = func(i int) (string, components.SecretRef) {
			registry := fmt.Sprintf("%012d.dkr.ecr.ap-southeast-%d.amazonaws.com/", random.Int64N(1e12), i+1)
			return text(registry, components.SignerRepositoryLimit), logins[i%len(logins)]
		}
	}
	h.plane.Signers = nil
	limit := components.SignerLimit
	if h.plane.Hosting != nil {
		limit-- // the egress guard's signer takes one place on a cluster that hosts the platform
	}
	for i := range limit {
		s := components.Signer{}
		s.Repository, s.PullSecret = repository(i)
		s.Issuer, s.Subject = text("https://", components.SignerIssuerLimit), text("https://", components.SignerSubjectLimit)
		h.plane.Signers = append(h.plane.Signers, s)
	}
}

func signaturePolicy(t *testing.T, signers []components.Signer) components.Manifest {
	t.Helper()
	manifests, err := components.SignaturePolicy(signers, "")
	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests the signer list renders")
	return manifests[0]
}

func TestSigners_ABuildAppliesTheListsPolicyWhichItsBuilderFetchesFromTheServingServer(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
		want []string
	}{
		{"a cluster that hosts the platform", []func(*harness){hosting, signed}, append(slices.Clone(hostingInline), components.SignaturePolicyName)},
		{"a cluster that hosts the platform under a list with a private registry", []func(*harness){hosting, privatelySigned},
			append(slices.Clone(hostingInline), components.SignaturePolicyName)},
		{"a cluster that hosts none", []func(*harness){signed}, []string{components.SignaturePolicyName}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)
			want := signaturePolicy(t, planeSigners(h))

			require.NoError(t, h.converge())

			served := servingFile(t, h)
			assert.ElementsMatch(t, tc.want, names(served), "the inline manifests the serving server holds")
			at := slices.Index(names(served), components.SignaturePolicyName)
			require.GreaterOrEqual(t, at, 0, "the serving server holds %v", names(served))
			assert.Empty(t, testutil.InlineFaults(t, want.Bytes, []byte(testutil.Kind(served, "KubeInlineManifestConfig")[at]["manifest"].(string))), "the policy the builder fetches")
			assert.NotContains(t, names(builderConfiguration(t, h)), components.SignaturePolicyName, "the builder's user data carries the policy, which it has no room for")
		})
	}
}

func TestSigners_ABuildWithNoListAndNoPlatformOrdersNoServingServer(t *testing.T) {
	h := newHarness(t)

	require.NoError(t, h.converge())

	for _, spec := range h.cloud.ServerSpecs {
		assert.NotEqual(t, h.plane.Name(controlplane.RoleServing), spec.Name, "a server that would serve the builder nothing")
	}
}

// planeSigners is the list a plane's policy holds: its own, with the egress guard's signer on a cluster that hosts the
// platform, since such a cluster runs the guard.
func planeSigners(h *harness) []components.Signer {
	if h.plane.Hosting != nil {
		return components.HostingSigners(h.plane.Signers)
	}
	return h.plane.Signers
}

func TestSigners_EveryReleaseCarriesThePolicyOfThePlanesListAndNoneWithoutAList(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opts   []func(*harness)
		signed bool
	}{
		{"a cluster that hosts the platform under a signer list", []func(*harness){hosting, signed}, true},
		{"a cluster that hosts the platform under a list with a private registry", []func(*harness){hosting, privatelySigned}, true},
		{"a cluster that hosts no platform under a signer list", []func(*harness){signed}, true},
		{"a cluster that hosts the platform under no list, which still checks the egress guard's signer", []func(*harness){hosting}, true},
		{"a cluster that hosts no platform under no list", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)
			h.withLoadBalancers()
			plane, err := h.plane.WithGatewayCA()
			require.NoError(t, err)

			release := h.releaseOf(plane)

			if !tc.signed {
				assert.NotContains(t, manifestNames(release.Components), components.SignaturePolicyName, "a cluster with no list refuses no image for its signature")
				return
			}
			assert.Equal(t, string(signaturePolicy(t, planeSigners(h)).Bytes), string(testutil.Manifest(t, components.SignaturePolicyName, release.Components).Bytes), "the policy the release carries")
		})
	}
}

func TestSigners_ASignerKyvernoCouldNotCheckStopsTheInstallBeforeAnyServerAndTheRelease(t *testing.T) {
	unchecked := func(h *harness) {
		h.plane.Signers = []components.Signer{{Repository: privateRegistry + "/shop-api", Issuer: kitSigner.Issuer, Subject: kitSigner.Subject}}
	}
	for _, tc := range []struct {
		name string
		opts []func(*harness)
		want string
	}{
		{"a cluster that hosts the platform, with no pull Secret for a private registry", []func(*harness){hosting, unchecked}, privateRegistry},
		{"a cluster that hosts none, with no pull Secret for a private registry", []func(*harness){unchecked}, privateRegistry},
		{"a cluster that hosts none, with no External Secrets to copy a pull Secret", []func(*harness){privatelySigned}, "External Secrets"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)
			plane, err := h.plane.WithGatewayCA()
			require.NoError(t, err)

			_, releaseErr := plane.Release(h.read())
			installErr := h.converge()

			assert.ErrorContains(t, releaseErr, tc.want, "the release's refusal")
			assert.ErrorContains(t, installErr, tc.want, "the install's refusal")
			assert.Empty(t, h.cloud.ServerSpecs, "servers the refused install created")
		})
	}
}
