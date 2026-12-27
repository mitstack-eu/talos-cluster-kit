package controlplane_test

// The images a cluster pulls stand at one release each, and a second release stands beside one only while running pods still name it.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

func TestInstalledImages_NameEachOfTheseImagesAtTheseReleasesAlone(t *testing.T) {
	want := map[string][]string{
		"docker.io/istio/install-cni": {"1.32.2-distroless@sha256:b0bd3cd19a21eddb8c776d7a7f79d00eec00c71a78e4b996d7f6147f4e01e419"},
		"docker.io/istio/pilot":       {"1.32.2-distroless@sha256:7cb5829019fb2deca57842492375d535e8b1167a2885e9de56c63b061f7d1e5c"},
		"docker.io/istio/ztunnel":     {"1.32.2-distroless@sha256:11bcd50b992c7ef3b446d356b8b0b39259cd7e3c046e21eb3a63f204e2d6c538"},
		"docker.io/library/registry":  {"3.1.5@sha256:b16f50434f3fc0f545c4b340b166b0d80f229c027859729bff1407396d006586"},
		"quay.io/argoproj/argocd":     {"v3.5.7@sha256:16df57da6f223808d204cd94c67c929b931fa01670b91b0b3a2298c4647de0db"},
		"quay.io/openbao/openbao":     {"2.7.4@sha256:6e7c059d654591ae0bc342e9d86d7f8e8c63ecc3353d1b7ea9087da302969908"},
	}

	refs, err := controlplane.InstalledImages()

	require.NoError(t, err)
	got := map[string][]string{}
	for _, ref := range refs {
		name, release, _ := strings.Cut(ref, ":")
		if want[name] != nil {
			got[name] = append(got[name], release)
		}
	}
	assert.Equal(t, want, got)
}
