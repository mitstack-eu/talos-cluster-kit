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
		"factory.talos.dev/hcloud-installer/376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba": {"v1.14.9@sha256:451f510875d4e3207143cb7944677b6f460cd25534a277d425c42d620c0adadd"},
		"factory.talos.dev/metal-installer/376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba":  {"v1.14.9@sha256:8345454d2bc6b9973bc4d0fb816b2bb45e8fc263274f1baa2cbe8d8a562d0f2f"},
		"factory.talos.dev/hcloud-installer/d07e062102f6451f6e43caa6b4544e6b9286ca6f6eda27c0cfe270d9688103ff": {"v1.14.9@sha256:3f393c7c5f06add8aa4df22a867f068de53417722c52a05f00d627e7e85bd4d9"},
		"factory.talos.dev/metal-installer/d07e062102f6451f6e43caa6b4544e6b9286ca6f6eda27c0cfe270d9688103ff":  {"v1.14.9@sha256:5f26248bda1248a1382a34c59e0d4f31e16d9749ea3ed6638b56b713790586e2"},
		"registry.k8s.io/etcd": {
			"v3.7.4@sha256:47d217be8ec4ca943954b5f4bf8029ee9bc0ffb05fbe2a44d579a1f640e03ed4",
			"v3.7.5@sha256:330f243d2836a7d6af3d0468c64d308b7db17cc932e0836fabb0f2e28518c58b",
		},
		"docker.io/istio/install-cni":           {"1.32.2-distroless@sha256:b0bd3cd19a21eddb8c776d7a7f79d00eec00c71a78e4b996d7f6147f4e01e419"},
		"docker.io/istio/pilot":                 {"1.32.2-distroless@sha256:7cb5829019fb2deca57842492375d535e8b1167a2885e9de56c63b061f7d1e5c"},
		"docker.io/istio/ztunnel":               {"1.32.2-distroless@sha256:11bcd50b992c7ef3b446d356b8b0b39259cd7e3c046e21eb3a63f204e2d6c538"},
		"docker.io/library/registry":            {"3.1.5@sha256:b16f50434f3fc0f545c4b340b166b0d80f229c027859729bff1407396d006586"},
		"ghcr.io/cloudnative-pg/cloudnative-pg": {"1.30.3@sha256:9f17767e19b273220953f92a5554da7ed6b4aef8c99eae64340c3f8215136357"},
		"ghcr.io/cloudnative-pg/pgbouncer":      {"1.26.2@sha256:8de393efefa500815547af9008474a8af5ae7b1d50ef2197a027443c345d7b28"},
		"ghcr.io/cloudnative-pg/postgresql": {
			"16.15-system-trixie@sha256:8ca5699981c25db72e549e9fa69561bac233df15b9b1e3a6282847b0629bb5ea",
			"16.16-system-trixie@sha256:af46defa4f1a34d81e13b0791b41b29e8a556020a3f200bf9f9d2ca49378195d",
		},
		"ghcr.io/siderolabs/kubelet":              {"v1.37.4@sha256:fd044185da778d850533eb5b5c5ce0fde12c5265efea8b3f9857cc3c301cb87a"},
		"registry.k8s.io/kube-apiserver":          {"v1.37.4@sha256:f5047cb8d8f62ba5839d6bdff81857c87674f456f32137c98d7e76265b3ed62f"},
		"registry.k8s.io/kube-controller-manager": {"v1.37.4@sha256:4346f683d7ae1593d4a256cf6adb18acb80bacc99a147a10c1bab03d591c7c58"},
		"registry.k8s.io/kube-scheduler":          {"v1.37.4@sha256:30b53ba2fbd7bfc563614875be6d6f7c17816c4203f4fcee4ce6224e26d5566e"},
		"quay.io/argoproj/argocd":                 {"v3.5.7@sha256:16df57da6f223808d204cd94c67c929b931fa01670b91b0b3a2298c4647de0db"},
		"quay.io/openbao/openbao":                 {"2.7.4@sha256:6e7c059d654591ae0bc342e9d86d7f8e8c63ecc3353d1b7ea9087da302969908"},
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
