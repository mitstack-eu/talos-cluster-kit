package controlplane

// The tests sit in controlplane_test, since they share the cloudtest fake a block uses, which imports this package.

import (
	"context"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
)

const (
	BuilderConfigPath        = builderConfigPath
	BuilderScriptPath        = builderScriptPath
	BootstrapTalosconfigPath = bootstrapTalosconfigPath
	BootstrapUnit            = bootstrapUnit
	SubnetPrefix             = subnetPrefix
	RouterAddress            = routerAddress
	AdminTalosconfigTTL      = adminTalosconfigTTL
)

var (
	BuildImageScript         = buildImageScript
	BootstrapFirstNodeScript = bootstrapFirstNodeScript
	ServingFile              = servingFile
	WithoutCommentLines      = withoutCommentLines
)

// GatewayAddrs are the gateway addresses of a plane given no size, one in each of Locations.
func GatewayAddrs() []netip.Addr { return Plane{}.gatewayAddrs() }

func SwapToolsImage(t testing.TB, image string) {
	t.Helper()
	old := toolsImage
	toolsImage = func() string { return image }
	t.Cleanup(func() { toolsImage = old })
}

func BuilderUserData(machineConfig []byte) (string, error) {
	return builderUserData("builder", machineConfig, nil, nil)
}

// WithGatewayCA is p holding a newly minted gateway CA, which a plane that installed nothing holds none of.
func (p Plane) WithGatewayCA() (Plane, error) {
	ca, err := gateway.NewCA(time.Now(), gatewayCAValidity, p.gatewayAddrs())
	if err != nil {
		return Plane{}, err
	}
	p.GatewayCA = &ca
	return p, nil
}

func (p Plane) ClusterComponents(enrolmentToken string) (components.Set, error) {
	if p.GatewayCA == nil {
		var err error
		if p, err = p.WithGatewayCA(); err != nil {
			return components.Set{}, err
		}
	}
	return p.clusterComponents(components.Default(), enrolmentToken)
}

// BuildSet is the component set an install applies, rendered under the plane's gateway CA.
func (p Plane) BuildSet(ctx context.Context, now time.Time, enrolmentToken string) (components.Set, error) {
	set, _, err := p.buildSet(ctx, now, enrolmentToken)
	return set, err
}

// SwapMintedSecrets makes every install mint s, so a test holds the cluster's keys at one draw.
func SwapMintedSecrets(t testing.TB, s *nodeconfig.Secrets) {
	t.Helper()
	old := mintSecrets
	mintSecrets = func(time.Time) (*nodeconfig.Secrets, error) { return s, nil }
	t.Cleanup(func() { mintSecrets = old })
}

// declaredMintSecrets is the minter the package declares, read before TestMain shares one bundle.
var declaredMintSecrets = mintSecrets

// MintDeclaredSecrets makes every install in t mint with the minter the package declares.
func MintDeclaredSecrets(t testing.TB) {
	t.Helper()
	old := mintSecrets
	mintSecrets = declaredMintSecrets
	t.Cleanup(func() { mintSecrets = old })
}

// ShareMintedSecrets makes every install in the test binary read one bundle per start time, minted on first use and
// never written, since minting a bundle's RSA keys dominates a render under the race detector.
func ShareMintedSecrets() {
	var mu sync.Mutex
	minted := map[time.Time]*nodeconfig.Secrets{}
	mintSecrets = func(now time.Time) (*nodeconfig.Secrets, error) {
		mu.Lock()
		defer mu.Unlock()
		if s, ok := minted[now]; ok {
			return s, nil
		}
		s, err := nodeconfig.NewSecrets(now)
		if err == nil {
			minted[now] = s
		}
		return s, err
	}
}

// GatewayListDigest is the digest of the list every gateway of the plane mirrors, which a gateway carries as its label.
func (p Plane) GatewayListDigest() (string, error) {
	list, err := p.gatewayList()
	if err != nil {
		return "", err
	}
	return list.Digest(), nil
}
