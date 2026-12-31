package nodeconfig_test

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/config/configloader"
	"github.com/siderolabs/talos/pkg/machinery/config/machine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/mirror"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func TestRender_MatchesTheGoldenConfiguration(t *testing.T) {
	cases := []struct {
		name      string
		profile   nodeconfig.Profile
		locations int
		hostnames []string
	}{
		{name: "a Cloud cluster of one control-plane node", profile: nodeconfig.HCloud, locations: 1, hostnames: []string{""}},
		{name: "a Cloud cluster of three control-plane nodes shares one image", profile: nodeconfig.HCloud, locations: 3, hostnames: []string{""}},
		{name: "a dedicated cluster of one control-plane node", profile: nodeconfig.Metal, locations: 1, hostnames: []string{"cp-fsn1"}},
		{name: "a dedicated cluster of three control-plane nodes has one image per node", profile: nodeconfig.Metal, locations: 3, hostnames: []string{"cp-fsn1", "cp-nbg1", "cp-hel1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t, testutil.WithProfile(tc.profile), testutil.WithLocations(tc.locations))

			for _, hostname := range tc.hostnames {
				got, err := nodeconfig.Render(cluster, nodeconfig.Node{Hostname: hostname})

				require.NoError(t, err)
				testutil.Golden(t, goldenPath(tc.profile, tc.locations, hostname), got)
			}
		})
	}
}

func goldenPath(profile nodeconfig.Profile, locations int, hostname string) string {
	name := fmt.Sprintf("%s-%d-control-plane", profile, locations)
	if hostname != "" {
		name += "-" + hostname
	}
	return filepath.Join("testdata", "golden", name+".yaml")
}

// robotWorker is a dedicated server joining a cluster whose control plane spans three locations.
func robotWorker(t *testing.T) (nodeconfig.Cluster, nodeconfig.Node) {
	t.Helper()
	return testutil.NewCluster(t, testutil.WithProfile(nodeconfig.Metal), testutil.WithLocations(3)), nodeconfig.Node{Hostname: "wk-fsn1"}
}

type diskImage struct{}

func (diskImage) String() string        { return "cloud" }
func (diskImage) RequiresInstall() bool { return false }
func (diskImage) InContainer() bool     { return false }

func TestRenderWorker_IsAWorkerTalosAcceptsThatJoinsThroughANameForEveryAPIAddressAndAppliesNoManifest(t *testing.T) {
	cluster, node := robotWorker(t)

	got, err := nodeconfig.RenderWorker(cluster, node)

	require.NoError(t, err)
	cfg, err := configloader.NewFromBytes(got)
	require.NoError(t, err)
	_, err = cfg.ValidateAsClient(diskImage{})
	require.NoError(t, err, "Talos's schema refuses the worker configuration")
	assert.Equal(t, machine.TypeWorker, cfg.Machine().Type())
	assert.Equal(t, "https://"+nodeconfig.APIHost+":6443", cfg.K8sClusterConfig().ClusterEndpoint().String(), "the endpoint, whose one name stands for several addresses")
	docs := testutil.Documents(t, got)
	assert.Equal(t, []string{"10.0.0.3", "10.0.1.3", "10.0.2.3"}, apiHosts(t, got), "the addresses the worker tries for the API")
	for _, kind := range []string{"KubeInlineManifestConfig", "KubeExternalManifestConfig", "KubeTalosAPIAccessConfig"} {
		assert.Empty(t, testutil.Kind(docs, kind), "only a control-plane node applies a %s", kind)
	}
	testutil.Golden(t, filepath.Join("testdata", "golden", "metal-3-worker-wk-fsn1.yaml"), got)
}

// apiHosts are the addresses a node's static hosts give the API's name, in document order.
func apiHosts(t *testing.T, config []byte) []string {
	t.Helper()
	var addresses []string
	for _, doc := range testutil.Kind(testutil.Documents(t, config), "StaticHostConfig") {
		require.Equal(t, []any{nodeconfig.APIHost}, testutil.Field(t, doc, "hostnames"), "the names of the host %s", doc["name"])
		addresses = append(addresses, doc["name"].(string))
	}
	return addresses
}

func TestRender_AControlPlaneNodeKeepsTheLoadBalancerAsItsEndpointAndNamesEveryAPIAddressInItsCertificates(t *testing.T) {
	got, err := nodeconfig.Render(testutil.NewCluster(t, testutil.WithLocations(3)), nodeconfig.Node{})

	require.NoError(t, err)
	cfg, err := configloader.NewFromBytes(got)
	require.NoError(t, err)
	assert.Equal(t, "https://10.0.0.3:6443", cfg.K8sClusterConfig().ClusterEndpoint().String())
	assert.Empty(t, apiHosts(t, got), "a control-plane node reaches the API on itself first")
	for _, addr := range []string{"10.0.0.3", "10.0.1.3", "10.0.2.3"} {
		assert.Contains(t, cfg.K8sAPIServerConfig().CertSANs(), addr, "the names the API server's certificate carries")
	}
}

func TestRenderWorker_HoldsTheGoldenListOfSecretsWithNeitherTheEtcdNorTheServiceAccountSigningKey(t *testing.T) {
	cluster, node := robotWorker(t)
	controlPlane, err := nodeconfig.Render(cluster, nodeconfig.Node{Hostname: "cp-fsn1"})
	require.NoError(t, err)
	require.Subset(t, heldSecrets(t, controlPlane), []string{"certs.etcd.key", "certs.k8sserviceaccount.key"}, "the search misses a key a control-plane node holds")

	got, err := nodeconfig.RenderWorker(cluster, node)

	require.NoError(t, err)
	held := heldSecrets(t, got)
	assert.NotContains(t, held, "certs.etcd.key", "the worker could issue etcd certificates")
	assert.NotContains(t, held, "certs.k8sserviceaccount.key", "the worker could sign service-account tokens")
	testutil.Golden(t, filepath.Join("testdata", "golden", "metal-3-worker-secrets.txt"), []byte(strings.Join(held, "\n")+"\n"))
}

// heldSecrets names each field of the fixture secrets whose value config holds, as is or decoded, at any indentation.
func heldSecrets(t *testing.T, config []byte) []string {
	t.Helper()
	var bundle map[string]any
	require.NoError(t, yaml.Unmarshal(testutil.ReadTestdata(t, "secrets.yaml"), &bundle))
	flat := strings.Join(strings.Fields(string(config)), "")
	var held []string
	var walk func(path string, node any)
	walk = func(path string, node any) {
		if fields, ok := node.(map[string]any); ok {
			for key, child := range fields {
				walk(strings.TrimPrefix(path+"."+key, "."), child)
			}
			return
		}
		decoded, err := base64.StdEncoding.DecodeString(node.(string))
		if strings.Contains(flat, node.(string)) || err == nil && strings.Contains(flat, strings.Join(strings.Fields(string(decoded)), "")) {
			held = append(held, path)
		}
	}
	walk("", bundle)
	slices.Sort(held)
	return held
}

const commentedManifest = `# The objects below are a fixture.
apiVersion: v1
kind: ConfigMap
metadata:
  name: script # the name a Job mounts
  annotations:
    link: https://example.com/docs#fragment
    colour: '#ff0000'
    quoted: "a # b"
    flow: ["--flag=#1", 'it''s # here'] # a flow sequence
data:
  run.sh: | # the script
    #!/bin/sh
    # shellcheck disable=SC2086
    echo $ARGS # not a YAML comment

  # A comment less indented than the script ends it.
  folded: >-
    one
    # two
---
# A document of comments alone.
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: last
data:
  config.yaml: |
    key: value
# Talos trims each document, so this line keeps the value above whole.
`

const uncommentedManifest = `apiVersion: v1
kind: ConfigMap
metadata:
  name: script
  annotations:
    link: https://example.com/docs#fragment
    colour: '#ff0000'
    quoted: "a # b"
    flow: ["--flag=#1", 'it''s # here']
data:
  run.sh: |
    #!/bin/sh
    # shellcheck disable=SC2086
    echo $ARGS # not a YAML comment

  folded: >-
    one
    # two
---
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: last
data:
  config.yaml: |
    key: value
...
`

func TestInlineManifests_CarriesAManifestWithoutItsYAMLCommentsAndKeepsEveryValueScriptLineAndSeparator(t *testing.T) {
	manifest := components.Manifest{Name: "mitstack-metadata-block", Path: "commented.yaml", Bytes: []byte(commentedManifest)}

	config, err := nodeconfig.InlineManifests([]components.Manifest{manifest})

	require.NoError(t, err)
	docs := testutil.Kind(testutil.Documents(t, config), "KubeInlineManifestConfig")
	require.Len(t, docs, 1, "the inline manifest documents")
	carried := docs[0]["manifest"].(string)
	assert.Equal(t, uncommentedManifest, carried, "the manifest a node carries")
	assert.Empty(t, testutil.InlineFaults(t, manifest.Bytes, []byte(carried)), "the manifest a node carries")
}

func TestInlineManifests_CarriesEachYAMLFormWithoutItsCommentsAndWithTheSameValues(t *testing.T) {
	for name, form := range map[string]string{
		"a block scalar on the line after its key":              "key:\n  |\n  # c\n  text\nz: 1\n",
		"a tag before a key":                                    "!!str t2: |+2 # header\n  # c\n  text\nz: 1\n",
		"a kept block scalar with a blank line after a comment": "a: |+\n  x\n# c\n\nb: 1\n",
		"CRLF line endings":                                     "a: 1 # c\r\nb: |\r\n  x\r\n# c\r\n",
		"a JSON-style flow mapping":                             "a: {\"k\":\"v # c\"}\nb: 1\n",
		"a plain scalar whose next line opens with a quote":     "a: foo\n  'til end\nb: 'x # y'\n",
		"a comment between a block scalar's key and its text":   "a:\n  b: |\n      x\n    # c\n  z: 1\n",
		"a kept block scalar with no text before a comment":     "a: |+\n# c\n\nb: 1\n",
		"a kept sequence entry with no text before a comment":   "b:\n  - |+2\n   # c\n\n  - m: 1\n",
	} {
		t.Run(name, func(t *testing.T) {
			manifest := components.Manifest{Name: "mitstack-metadata-block", Path: "form.yaml", Bytes: []byte(form)}
			config, err := nodeconfig.InlineManifests([]components.Manifest{manifest})
			require.NoError(t, err)
			carried := testutil.Kind(testutil.Documents(t, config), "KubeInlineManifestConfig")[0]["manifest"].(string)
			assert.Empty(t, testutil.InlineFaults(t, manifest.Bytes, []byte(carried)))
		})
	}
}

func TestCarried_CarriesTheManifestWholeWhenItsStrippedTextDecodesToAnythingElse(t *testing.T) {
	manifest, right := "a: 1 # c\n---\nb: |\n  # kept\n", "a: 1\n---\nb: |\n  # kept\n"
	for name, stripped := range map[string]string{"another value": "a: 1\n---\nb: |\n", "one document fewer": "a: 1\n", "text that is no YAML": "a: [1\n"} {
		assert.Equal(t, manifest, nodeconfig.Carried(manifest, func(string) string { return stripped }), name)
	}
	assert.Equal(t, right, nodeconfig.Carried(manifest, func(string) string { return right }), "a strip that keeps every value")
}

func TestRender_CarriesEachInlineManifestWithoutYAMLCommentsAsTalosReadsTheirFiles(t *testing.T) {
	cluster := testutil.NewCluster(t)
	original := map[string][]byte{}
	for _, m := range cluster.Components.Inline {
		original[m.TalosName()] = m.Bytes
	}

	config, err := nodeconfig.Render(cluster, nodeconfig.Node{})

	require.NoError(t, err)
	docs := testutil.Kind(testutil.Documents(t, config), "KubeInlineManifestConfig")
	require.Len(t, docs, len(original), "the inline manifest documents")
	for _, doc := range docs {
		name := doc["name"].(string)
		require.Contains(t, original, name, "the inline manifests the cluster names")
		assert.Empty(t, testutil.InlineFaults(t, original[name], []byte(doc["manifest"].(string))), "the inline manifest %s", name)
	}
}

func TestRender_PullsEveryImageOfTheComponentSetFromEveryGatewaysMirror(t *testing.T) {
	cluster := testutil.NewCluster(t, testutil.WithLocations(3))
	images, err := mirror.List(cluster.Components)
	require.NoError(t, err)

	got, err := nodeconfig.Render(cluster, nodeconfig.Node{})

	require.NoError(t, err)
	docs := testutil.Documents(t, got)
	mirrors := map[string]map[string]any{}
	for _, doc := range testutil.Kind(docs, "RegistryMirrorConfig") {
		mirrors[doc["name"].(string)] = doc
	}
	for _, image := range images {
		doc, ok := mirrors[image.Registry()]
		require.True(t, ok, "image %s comes from %s, which has no RegistryMirrorConfig", image.Ref(), image.Registry())
		assert.Equal(t, true, doc["skipFallback"], "registry %s falls back to the public registry", image.Registry())
		assert.Equal(t, gatewayEndpoints(cluster.Gateways, image.Registry()), doc["endpoints"], "registry %s endpoints", image.Registry())
	}
	for _, kind := range []string{"KubeletConfig", "KubeAPIServerConfig", "KubeControllerManagerConfig", "KubeSchedulerConfig"} {
		ref := testutil.Field(t, testutil.Kind(docs, kind)[0], "image").(string)
		assert.True(t, slices.ContainsFunc(images, func(i components.Image) bool { return i.Name+":"+i.Tag == ref }),
			"%s pulls %s, which the mirror list %v lacks", kind, ref, images)
	}
}

func gatewayEndpoints(gateways []netip.Addr, registry string) []any {
	var endpoints []any
	for _, gw := range gateways {
		endpoints = append(endpoints, map[string]any{"url": "https://" + gw.String() + "/v2/" + registry, "overridePath": true})
	}
	return endpoints
}

func TestRender_UsesHetznersResolversAndTimeServersInPlaceOfTalosDefaults(t *testing.T) {
	cluster := testutil.NewCluster(t)

	got, err := nodeconfig.Render(cluster, nodeconfig.Node{})

	require.NoError(t, err)
	docs := testutil.Documents(t, got)
	resolvers := testutil.Kind(docs, "ResolverConfig")
	require.Len(t, resolvers, 1)
	assert.Equal(t, []any{map[string]any{"address": "185.12.64.1"}, map[string]any{"address": "185.12.64.2"}}, resolvers[0]["nameservers"])
	timeSync := testutil.Kind(docs, "TimeSyncConfig")
	require.Len(t, timeSync, 1)
	assert.Equal(t, []any{"ntp1.hetzner.de", "ntp2.hetzner.com", "ntp3.hetzner.net"}, testutil.Field(t, timeSync[0], "ntp", "servers"))
	assert.Empty(t, testutil.Kind(docs, "DiscoveryServiceConfig"), "the configuration still reaches Sidero's discovery service")
}

func TestRender_GivesACloudNodeADefaultRouteThroughHetznersRouterAndKeepsDHCPOnItsLink(t *testing.T) {
	cases := []struct {
		name      string
		profile   nodeconfig.Profile
		hostname  string
		wantLinks []map[string]any
		wantDHCP  []map[string]any
	}{
		{
			name: "a Cloud node, whose only link is on the private network", profile: nodeconfig.HCloud,
			wantLinks: []map[string]any{{"apiVersion": "v1alpha1", "kind": "LinkConfig", "name": "eth0", "routes": []any{map[string]any{"gateway": "10.0.0.1"}}}},
			wantDHCP:  []map[string]any{{"apiVersion": "v1alpha1", "kind": "DHCPv4Config", "name": "eth0"}},
		},
		{name: "a dedicated node, whose addresses its own trial decides", profile: nodeconfig.Metal, hostname: "cp-fsn1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t, testutil.WithProfile(tc.profile))

			got, err := nodeconfig.Render(cluster, nodeconfig.Node{Hostname: tc.hostname})

			require.NoError(t, err)
			docs := testutil.Documents(t, got)
			assert.Equal(t, tc.wantLinks, testutil.Kind(docs, "LinkConfig"))
			assert.Equal(t, tc.wantDHCP, testutil.Kind(docs, "DHCPv4Config"))
		})
	}
}

func directoryVolume(name string) map[string]any {
	return map[string]any{"apiVersion": "v1alpha1", "kind": "UserVolumeConfig", "name": name, "volumeType": "directory"}
}

func TestRender_GivesAHostingClusterOpenBaosUserVolumeBesideTheLocalPathVolume(t *testing.T) {
	hosting, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	cluster := testutil.NewCluster(t, testutil.WithLocations(3))
	cluster.Components = hosting

	got, err := nodeconfig.Render(cluster, nodeconfig.Node{})

	require.NoError(t, err)
	docs := testutil.Documents(t, got)
	assert.Equal(t, []map[string]any{directoryVolume(components.LocalPathVolume), directoryVolume(components.OpenBaoVolume)},
		testutil.Kind(docs, "UserVolumeConfig"))
	assert.Subset(t, documentNames(testutil.Kind(docs, "KubeInlineManifestConfig")),
		[]any{"mitstack-openbao-seal-key", "mitstack-sealed-secrets-key", "mitstack-openbao-deploy-key", "mitstack-cluster-repository", "mitstack-openbao-storage"})
}

func TestRender_GivesEveryClusterADefaultStorageClassThatProvisionsOnItsNodesUserVolume(t *testing.T) {
	for name, nodes := range map[string]int{"one node": 1, "three nodes": 3} {
		t.Run(name, func(t *testing.T) {
			cluster := testutil.NewCluster(t, testutil.WithLocations(nodes))
			images, err := mirror.List(cluster.Components)
			require.NoError(t, err)

			got, err := nodeconfig.Render(cluster, nodeconfig.Node{})

			require.NoError(t, err)
			docs := testutil.Documents(t, got)
			assert.Equal(t, []map[string]any{directoryVolume(components.LocalPathVolume)}, testutil.Kind(docs, "UserVolumeConfig"))
			assert.Contains(t, documentNames(testutil.Kind(docs, "KubeExternalManifestConfig")), "local-path-provisioner", "no node fetches the provisioner")
			provisioner := testutil.Documents(t, testutil.Manifest(t, "local-path-provisioner", cluster.Components.Served).Bytes)
			deployment, config := testutil.Kind(provisioner, "Deployment")[0], testutil.Kind(provisioner, "ConfigMap")[0]
			helper := testutil.Documents(t, []byte(testutil.Field(t, config, "data", "helperPod.yaml").(string)))[0]
			classes := defaultStorageClasses(t, cluster.Components)
			require.Len(t, classes, 1, "the set's default storage classes")
			command := testutil.Field(t, deployment, "spec", "template", "spec", "containers", "0", "command").([]any)
			assert.Equal(t, command[slices.Index(command, any("--provisioner-name"))+1], classes[0]["provisioner"], "the default class names another provisioner")
			assert.Equal(t, "WaitForFirstConsumer", classes[0]["volumeBindingMode"])
			assert.Equal(t, "Delete", classes[0]["reclaimPolicy"], "a deleted claim's directory stays on the node")
			assert.Equal(t, map[string]any{
				"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []any{"ALL"}},
				"readOnlyRootFilesystem": true, "runAsGroup": 65534, "runAsUser": 65534,
			}, testutil.Field(t, deployment, "spec", "template", "spec", "containers", "0", "securityContext"), "the provisioner's container")
			assert.Equal(t, "local", testutil.Field(t, classes[0], "metadata", "annotations", "defaultVolumeType"), "a hostPath volume comes back empty on a node that lost its directory")
			var paths struct{ NodePathMap []struct{ Paths []string } }
			require.NoError(t, json.Unmarshal([]byte(testutil.Field(t, config, "data", "config.json").(string)), &paths))
			require.Len(t, paths.NodePathMap, 1, "the provisioner's node path map")
			assert.Equal(t, []string{components.UserVolumePath(components.LocalPathVolume)}, paths.NodePathMap[0].Paths)
			for _, pod := range []any{testutil.Field(t, deployment, "spec", "template"), helper} {
				image, err := components.ParseImage(testutil.Field(t, pod, "spec", "containers", "0", "image").(string))
				require.NoError(t, err)
				assert.Contains(t, images, image, "the mirror holds no %s", image.Ref())
			}
			assert.Empty(t, credentials(t, append(provisioner, helper)))
		})
	}
}

func TestRender_RunsTheMeshAndItsAdmissionPoliciesOnEveryProfileAndSize(t *testing.T) {
	for _, profile := range []nodeconfig.Profile{nodeconfig.HCloud, nodeconfig.Metal} {
		for _, nodes := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s with %d nodes", profile, nodes), func(t *testing.T) {
				cluster := testutil.NewCluster(t, testutil.WithProfile(profile), testutil.WithLocations(nodes))
				node := nodeconfig.Node{}
				if profile == nodeconfig.Metal {
					node.Hostname = "cp-fsn1"
				}

				got, err := nodeconfig.Render(cluster, node)

				require.NoError(t, err)
				docs := testutil.Documents(t, got)
				assert.Subset(t, documentNames(testutil.Kind(docs, "KubeExternalManifestConfig")),
					[]any{"istio-base", "istiod", "istio-cni", "ztunnel", "mitstack-mesh-probe", "mitstack-ambient-probes"},
					"no node fetches the mesh, its probe target or the probes' way in")
				assert.Subset(t, documentNames(testutil.Kind(docs, "KubeInlineManifestConfig")),
					[]any{"mitstack-strict-mtls", "mitstack-require-mesh", "mitstack-require-strict-mtls"},
					"the configuration carries no mesh-wide STRICT policy or no admission policy for it")
			})
		}
	}
}

func TestRender_EncryptsStateAndEphemeralWithLUKS2UnderTheNodeIDKeyWithEphemeralsKeyLockedToState(t *testing.T) {
	nodeIDKey := map[string]any{"slot": 0, "nodeID": map[string]any{}}
	want := map[string]map[string]any{
		"STATE": {"apiVersion": "v1alpha1", "kind": "VolumeConfig", "name": "STATE",
			"encryption": map[string]any{"provider": "luks2", "keys": []any{nodeIDKey}}},
		"EPHEMERAL": {"apiVersion": "v1alpha1", "kind": "VolumeConfig", "name": "EPHEMERAL", "mount": map[string]any{"secure": true},
			"encryption": map[string]any{"provider": "luks2", "keys": []any{map[string]any{"slot": 0, "nodeID": map[string]any{}, "lockToState": true}}}},
	}
	for _, profile := range []nodeconfig.Profile{nodeconfig.HCloud, nodeconfig.Metal} {
		for _, nodes := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s with %d nodes", profile, nodes), func(t *testing.T) {
				cluster := testutil.NewCluster(t, testutil.WithProfile(profile), testutil.WithLocations(nodes))
				node := nodeconfig.Node{}
				if profile == nodeconfig.Metal {
					node.Hostname = "cp-fsn1"
				}

				got, err := nodeconfig.Render(cluster, node)

				require.NoError(t, err)
				volumes := map[string]map[string]any{}
				for _, doc := range testutil.Kind(testutil.Documents(t, got), "VolumeConfig") {
					volumes[doc["name"].(string)] = doc
				}
				assert.Equal(t, want, volumes)
			})
		}
	}
}

// meshDocs returns the documents of the named manifests of set, in order.
func meshDocs(t *testing.T, set components.Set, names ...string) []map[string]any {
	t.Helper()
	var docs []map[string]any
	for _, name := range names {
		docs = append(docs, testutil.Documents(t, testutil.Manifest(t, name, set.Served, set.Inline).Bytes)...)
	}
	return docs
}

func TestRender_PutsEveryPodButKubeSystemsIstiosAndKyvernosInTheMeshFromTheMirror(t *testing.T) {
	set := components.Default()
	images, err := mirror.List(set)
	require.NoError(t, err)
	cni := testutil.Kind(meshDocs(t, set, "istio-cni"), "ConfigMap")[0]["data"].(map[string]any)
	istio := meshDocs(t, set, "istio-base", "istiod")
	cilium := testutil.Kind(meshDocs(t, set, "cilium"), "ConfigMap")[0]["data"].(map[string]any)
	exempt := testutil.Field(t, meshDocs(t, set, "mitstack-require-mesh")[0], "spec", "matchConstraints", "namespaceSelector", "matchExpressions", "0", "values")

	assert.Equal(t, "- namespaceSelector: {}\n  podSelector: {}", cni["AMBIENT_ENABLEMENT_SELECTOR"], "a label could take a pod out of the mesh")
	assert.Equal(t, "kube-system,istio-system,kyverno", cni["EXCLUDE_NAMESPACES"])
	assert.Subset(t, exempt, []any{"kube-system", "istio-system", "kyverno"}, "Kyverno checks a namespace the mesh skips")
	assert.Equal(t, "false", cni["AMBIENT_DNS_CAPTURE"], "ztunnel would answer lookups Cilium's DNS proxy must see")
	for _, name := range []string{"docker.io/istio/pilot", "docker.io/istio/install-cni", "docker.io/istio/ztunnel"} {
		assert.True(t, slices.ContainsFunc(images, func(i components.Image) bool { return i.Name == name }), "the mirror holds no %s", name)
	}
	assert.Equal(t, "privileged", testutil.Field(t, testutil.Kind(istio, "Namespace")[0], "metadata", "labels", "pod-security.kubernetes.io/enforce"))
	for _, cm := range testutil.Kind(istio, "ConfigMap") {
		assert.NotEqual(t, "istio-sidecar-injector", testutil.Field(t, cm, "metadata", "name"), "istiod could give a pod a sidecar, which takes it out of the mesh")
	}
	assert.Equal(t, "false", cilium["cni-exclusive"], "Cilium would delete the CNI configuration Istio chains")
	assert.Equal(t, "true", cilium["bpf-lb-sock-hostns-only"], "Cilium's socket load balancing would hide service calls from ztunnel")
}

func TestRender_RefusesACallWithoutAWorkloadIdentityButOnTheWebhookAndWebPorts(t *testing.T) {
	set, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	var peers []map[string]any
	for _, m := range slices.Concat(set.Served, set.Inline) {
		peers = append(peers, testutil.Kind(testutil.Documents(t, m.Bytes), "PeerAuthentication")...)
	}
	policy := meshDocs(t, set, "mitstack-require-strict-mtls")[0]
	admitted := testutil.Field(t, policy, "spec", "matchConditions", "0", "expression").(string)
	exempt := testutil.Field(t, policy, "spec", "matchConstraints", "namespaceSelector", "matchExpressions", "0", "values").([]any)

	got := map[string]string{}
	for _, peer := range peers {
		namespace := testutil.Field(t, peer, "metadata", "namespace")
		key := fmt.Sprintf("%v/%v", namespace, testutil.Field(t, peer, "metadata", "name"))
		assert.Equal(t, "STRICT", testutil.Field(t, peer, "spec", "mtls", "mode"), key)
		got[key] = ""
		if ports, ok := testutil.Field(t, peer, "spec").(map[string]any)["portLevelMtls"]; ok {
			got[key] = fmt.Sprint(ports)
			assert.True(t, slices.Contains(exempt, namespace) || strings.Contains(admitted, `"`+key+`"`), "Kyverno refuses %s", key)
		}
	}
	permissive := func(ports ...int) string {
		m := map[any]any{}
		for _, p := range ports {
			m[p] = map[string]any{"mode": "PERMISSIVE"}
		}
		return fmt.Sprint(m)
	}
	assert.Equal(t, map[string]string{
		"istio-system/default":                               "",
		"cnpg-system/mitstack-cloudnative-pg-webhook":        permissive(9443),
		"cert-manager/mitstack-cert-manager-webhook":         permissive(10250),
		"cert-manager/mitstack-trust-manager-webhook":        permissive(6443),
		"external-secrets/mitstack-external-secrets-webhook": permissive(10250),
		"traefik/mitstack-traefik-web":                       permissive(8000, 8443),
	}, got, "a port takes calls without a workload identity that neither the API server nor an outside web client makes")
}

func TestRender_AdmitsZtunnelsPortWhereverArgoCDsChartAdmitsACallBetweenItsPods(t *testing.T) {
	set := components.Default()
	mesh := testutil.Kind(meshDocs(t, set, "mitstack-mesh-argocd"), "NetworkPolicy")

	var want []string
	for _, policy := range testutil.Kind(meshDocs(t, set, "argocd"), "NetworkPolicy") {
		for _, rule := range testutil.Field(t, policy, "spec", "ingress").([]any) {
			if from, _ := rule.(map[string]any)["from"].([]any); len(from) > 0 && testutil.Field(t, from, "0", "podSelector") != nil {
				want = append(want, fmt.Sprint(testutil.Field(t, policy, "spec", "podSelector"), from, []any{map[string]any{"port": 15008, "protocol": "TCP"}}))
			}
		}
	}
	want = append(want, fmt.Sprint(
		map[string]any{"matchLabels": map[string]any{"app.kubernetes.io/instance": "argocd", "app.kubernetes.io/name": "argocd-application-controller"}},
		[]any{map[string]any{"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "mitstack-telemetry"}},
			"podSelector": map[string]any{"matchLabels": map[string]any{"app.kubernetes.io/name": "mitstack-telemetry-cluster"}}}},
		[]any{map[string]any{"port": 15008, "protocol": "TCP"}}))
	var got []string
	for _, policy := range mesh {
		got = append(got, fmt.Sprint(testutil.Field(t, policy, "spec", "podSelector"), testutil.Field(t, policy, "spec", "ingress", "0", "from"), testutil.Field(t, policy, "spec", "ingress", "0", "ports")))
	}
	assert.ElementsMatch(t, want, got, "a call between Argo CD's pods, or the Collector's scrape, arrives inside the mesh on 15008, which the chart's policies do not admit")
}

func documentNames(docs []map[string]any) []any {
	var names []any
	for _, doc := range docs {
		names = append(names, testutil.ManifestName(doc["name"].(string)))
	}
	return names
}

// defaultStorageClasses returns every StorageClass of the set that Kubernetes gives a claim naming no class.
func defaultStorageClasses(t *testing.T, set components.Set) []map[string]any {
	t.Helper()
	var classes []map[string]any
	for _, m := range slices.Concat(set.Served, set.Inline) {
		for _, class := range testutil.Kind(testutil.Documents(t, m.Bytes), "StorageClass") {
			if testutil.Field(t, class, "metadata", "annotations", "storageclass.kubernetes.io/is-default-class") == "true" {
				classes = append(classes, class)
			}
		}
	}
	return classes
}

var credentialName = regexp.MustCompile(`(?i)token|secret|password|key`)

// credentials names each Secret, reference to a Secret, variable named for a credential and RBAC rule on Secrets in docs.
func credentials(t *testing.T, docs []map[string]any) []string {
	t.Helper()
	var found []string
	var walk func(path string, node any)
	walk = func(path string, node any) {
		switch v := node.(type) {
		case map[string]any:
			for key, child := range v {
				if child != nil && slices.Contains([]string{"secret", "secretKeyRef", "secretRef", "imagePullSecrets"}, key) {
					found = append(found, path+"."+key)
				}
				walk(path+"."+key, child)
			}
		case []any:
			for i, child := range v {
				if strings.HasSuffix(path, ".env") && credentialName.MatchString(fmt.Sprint(testutil.Field(t, child, "name"))) {
					found = append(found, fmt.Sprintf("%s.%d", path, i))
				}
				walk(fmt.Sprintf("%s.%d", path, i), child)
			}
		}
	}
	for _, doc := range docs {
		name := fmt.Sprintf("%v %v", doc["kind"], testutil.Field(t, doc, "metadata", "name"))
		if doc["kind"] == "Secret" {
			found = append(found, name)
		}
		walk(name, doc)
		rules, _ := doc["rules"].([]any)
		for _, rule := range rules {
			resources, _ := testutil.Field(t, rule, "resources").([]any)
			if slices.Contains(resources, any("secrets")) || slices.Contains(resources, any("*")) {
				found = append(found, name+" grants access to Secrets")
			}
		}
	}
	return found
}

func TestRender_SignsServiceAccountTokensForTheIssuerItIsGiven(t *testing.T) {
	cluster := testutil.NewCluster(t)
	cluster.ServiceAccountIssuer = &url.URL{Scheme: "https", Host: "oidc.example.com", Path: "/clusters/shop"}

	got, err := nodeconfig.Render(cluster, nodeconfig.Node{})

	require.NoError(t, err)
	accounts := testutil.Kind(testutil.Documents(t, got), "KubeServiceAccountConfig")
	require.Len(t, accounts, 1)
	assert.Equal(t, "https://oidc.example.com/clusters/shop", testutil.Field(t, accounts[0], "issuer", "issuerURL"),
		"the issuerURL Talos passes the API server as --service-account-issuer")
}

func TestRender_RefusesAServiceAccountIssuerTheAPIServerServesNoDiscoveryFor(t *testing.T) {
	cases := []struct {
		name   string
		issuer *url.URL
		want   string
	}{
		{name: "no issuer", want: "no service-account issuer"},
		{name: "an http issuer", issuer: &url.URL{Scheme: "http", Host: "oidc.example.com", Path: "/shop"}, want: "http://oidc.example.com/shop is not an https URL"},
		{name: "an issuer with no host", issuer: &url.URL{Scheme: "https", Path: "/shop"}, want: "https:///shop is not an https URL"},
		{name: "an issuer with a query", issuer: &url.URL{Scheme: "https", Host: "oidc.example.com", Path: "/shop", RawQuery: "v=1"}, want: "https://oidc.example.com/shop?v=1 is not an https URL"},
		{name: "an issuer with a fragment", issuer: &url.URL{Scheme: "https", Host: "oidc.example.com", Path: "/shop", Fragment: "keys"}, want: "https://oidc.example.com/shop#keys is not an https URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t)
			cluster.ServiceAccountIssuer = tc.issuer

			_, err := nodeconfig.Render(cluster, nodeconfig.Node{})

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestRender_CarriesNoAdminClientCertificate(t *testing.T) {
	cluster := testutil.NewCluster(t)

	got, err := nodeconfig.Render(cluster, nodeconfig.Node{})

	require.NoError(t, err)
	var certs []*x509.Certificate
	collectCertificates(t, got, &certs)
	for _, doc := range testutil.Documents(t, got) {
		collectBase64Certificates(t, doc, &certs)
	}
	require.NotEmpty(t, certs, "the configuration holds no certificate at all")
	for _, cert := range certs {
		assert.True(t, cert.IsCA, "certificate %q in the configuration is not a CA", cert.Subject)
		assert.NotContains(t, cert.Subject.Organization, "os:admin", "certificate %q is an admin client certificate", cert.Subject)
	}
}

// collectCertificates parses every PEM certificate block in data.
func collectCertificates(t *testing.T, data []byte, certs *[]*x509.Certificate) {
	t.Helper()
	for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		require.NoError(t, err)
		*certs = append(*certs, cert)
	}
}

// collectBase64Certificates finds the base64-encoded PEM certificates the v1alpha1 document keeps under crt fields.
func collectBase64Certificates(t *testing.T, node any, certs *[]*x509.Certificate) {
	t.Helper()
	switch v := node.(type) {
	case map[string]any:
		for key, child := range v {
			if s, ok := child.(string); ok && key == "crt" {
				data, err := base64.StdEncoding.DecodeString(s)
				require.NoError(t, err, "crt field %q", s)
				collectCertificates(t, data, certs)
				continue
			}
			collectBase64Certificates(t, child, certs)
		}
	case []any:
		for _, child := range v {
			collectBase64Certificates(t, child, certs)
		}
	}
}

func TestRender_RefusesANodeItsProfileCannotName(t *testing.T) {
	cases := []struct {
		name    string
		profile nodeconfig.Profile
		node    nodeconfig.Node
		want    string
	}{
		{name: "a Cloud node with a hostname of its own", profile: nodeconfig.HCloud, node: nodeconfig.Node{Hostname: "cp-fsn1"}, want: `hostname "cp-fsn1" is refused`},
		{name: "a dedicated node with no hostname", profile: nodeconfig.Metal, node: nodeconfig.Node{}, want: "needs its own hostname"},
		{name: "a profile imager has no part in", profile: "aws", node: nodeconfig.Node{}, want: `profile "aws"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t, testutil.WithProfile(tc.profile))

			_, err := nodeconfig.Render(cluster, tc.node)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestAdminTalosconfig_HoldsTheAdminRoleForItsTTLAlone(t *testing.T) {
	now := time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)

	got, err := testutil.Secrets(t).AdminTalosconfig(netip.MustParseAddr("10.0.0.5"), 10*time.Minute, now)

	require.NoError(t, err)
	var cfg struct {
		Contexts map[string]struct {
			Endpoints []string `yaml:"endpoints"`
			Crt       string   `yaml:"crt"`
		} `yaml:"contexts"`
	}
	require.NoError(t, yaml.Unmarshal(got, &cfg))
	ctx := cfg.Contexts["admin"]
	assert.Equal(t, []string{"10.0.0.5"}, ctx.Endpoints)
	der, err := base64.StdEncoding.DecodeString(ctx.Crt)
	require.NoError(t, err)
	block, _ := pem.Decode(der)
	require.NotNil(t, block)
	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	assert.Equal(t, []string{"os:admin"}, cert.Subject.Organization)
	assert.Equal(t, now.Add(10*time.Minute), cert.NotAfter.UTC())
}

func TestAdminKubeconfig_HoldsAClusterAdminTheClustersOwnAuthoritySignedForItsTTLAlone(t *testing.T) {
	now := time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)

	got, err := testutil.Secrets(t).AdminKubeconfig("https://10.0.0.3:6443", 10*time.Minute, now)

	require.NoError(t, err)
	config := testutil.Documents(t, got)[0]
	decoded := func(path ...string) []byte {
		data, err := base64.StdEncoding.DecodeString(testutil.Field(t, config, path...).(string))
		require.NoError(t, err)
		return data
	}
	authority := x509.NewCertPool()
	require.True(t, authority.AppendCertsFromPEM(decoded("clusters", "0", "cluster", "certificate-authority-data")))
	pair, err := tls.X509KeyPair(decoded("users", "0", "user", "client-certificate-data"), decoded("users", "0", "user", "client-key-data"))
	require.NoError(t, err)
	_, err = pair.Leaf.Verify(x509.VerifyOptions{Roots: authority, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	assert.NoError(t, err, "the certificate as the API server checks it")
	assert.Equal(t, []string{"system:masters"}, pair.Leaf.Subject.Organization)
	assert.Equal(t, now.Add(10*time.Minute), pair.Leaf.NotAfter.UTC())
	assert.Equal(t, "https://10.0.0.3:6443", testutil.Field(t, config, "clusters", "0", "cluster", "server"))
	assert.Equal(t, testutil.Field(t, config, "contexts", "0", "name"), config["current-context"], "the context kubectl takes")
}

func vswitchNode(t *testing.T) nodeconfig.Node {
	t.Helper()
	mac, err := net.ParseMAC("9c:6b:00:55:d8:f5")
	require.NoError(t, err)
	return nodeconfig.Node{Hostname: "wk-hel1", VSwitch: &nodeconfig.VSwitch{MAC: mac, VLAN: 4000, Address: netip.MustParsePrefix("10.0.9.2/24")}}
}

func TestRenderWorker_PutsADedicatedNodeOnItsVSwitchThroughTheCardWithItsMAC(t *testing.T) {
	cluster, _ := robotWorker(t)

	got, err := nodeconfig.RenderWorker(cluster, vswitchNode(t))

	require.NoError(t, err)
	docs := testutil.Documents(t, got)
	assert.Equal(t, []map[string]any{{"apiVersion": "v1alpha1", "kind": "LinkAliasConfig", "name": "pub0",
		"selector": map[string]any{"match": `mac(link.permanent_addr) == "9c:6b:00:55:d8:f5"`}}}, testutil.Kind(docs, "LinkAliasConfig"))
	assert.Equal(t, []map[string]any{{"apiVersion": "v1alpha1", "kind": "LinkConfig", "name": "pub0", "up": true}}, testutil.Kind(docs, "LinkConfig"),
		"a LinkConfig with no address keeps Talos's default DHCP off the public card")
	assert.Equal(t, []map[string]any{{"apiVersion": "v1alpha1", "kind": "VLANConfig", "name": "vsw0", "vlanID": 4000, "parent": "pub0", "mtu": 1400,
		"addresses": []any{map[string]any{"address": "10.0.9.2/24"}}, "routes": []any{map[string]any{"gateway": "10.0.9.1"}}}}, testutil.Kind(docs, "VLANConfig"))
	assert.Empty(t, testutil.Kind(docs, "DHCPv4Config"))
}

func TestRender_RefusesAVSwitchItsProfileOrNetworkCannotCarry(t *testing.T) {
	cases := []struct {
		name    string
		profile nodeconfig.Profile
		edit    func(*nodeconfig.Node)
		want    string
	}{
		{"a Cloud node", nodeconfig.HCloud, func(n *nodeconfig.Node) { n.Hostname = "" }, "a Cloud node has no vSwitch"},
		{"an address outside the cluster network", nodeconfig.Metal, func(n *nodeconfig.Node) { n.VSwitch.Address = netip.MustParsePrefix("192.168.9.2/24") }, "outside the cluster network"},
		{"the vSwitch gateway's own address", nodeconfig.Metal, func(n *nodeconfig.Node) { n.VSwitch.Address = netip.MustParsePrefix("10.0.9.1/24") }, "the vSwitch gateway's"},
		{"VLAN 0", nodeconfig.Metal, func(n *nodeconfig.Node) { n.VSwitch.VLAN = 0 }, "VLAN 0"},
		{"a MAC of eight bytes", nodeconfig.Metal, func(n *nodeconfig.Node) { n.VSwitch.MAC = net.HardwareAddr{1, 2, 3, 4, 5, 6, 7, 8} }, "MAC"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t, testutil.WithProfile(tc.profile))
			node := vswitchNode(t)
			tc.edit(&node)

			_, err := nodeconfig.RenderWorker(cluster, node)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestRenderWorker_LabelsTheNodeWithItsOwnLabelsBesideTheSubscription(t *testing.T) {
	cluster, node := robotWorker(t)
	node.Labels = map[string]string{"topology.kubernetes.io/zone": "hel1", "topology.kubernetes.io/region": "eu-central"}

	got, err := nodeconfig.RenderWorker(cluster, node)

	require.NoError(t, err)
	nodeConfigs := testutil.Kind(testutil.Documents(t, got), "KubeNodeConfig")
	require.Len(t, nodeConfigs, 1)
	assert.Equal(t, map[string]any{
		nodeconfig.SubscriptionLabel:    cluster.SubscriptionID,
		"topology.kubernetes.io/zone":   "hel1",
		"topology.kubernetes.io/region": "eu-central",
	}, testutil.Field(t, nodeConfigs[0], "labels"))
}

func TestRender_RefusesNodeLabelsEveryCloudNodeWouldShareThatReplaceTheSubscriptionsOrThatKubernetesRefuses(t *testing.T) {
	cases := []struct {
		name    string
		profile nodeconfig.Profile
		node    nodeconfig.Node
		want    string
	}{
		{name: "a Cloud node, whose configuration every Cloud node boots", profile: nodeconfig.HCloud,
			node: nodeconfig.Node{Labels: map[string]string{"topology.kubernetes.io/zone": "fsn1"}}, want: "every Cloud node"},
		{name: "a label that replaces the subscription's", profile: nodeconfig.Metal,
			node: nodeconfig.Node{Hostname: "wk-hel1", Labels: map[string]string{nodeconfig.SubscriptionLabel: "sub_other"}}, want: nodeconfig.SubscriptionLabel},
		{name: "a value Kubernetes refuses", profile: nodeconfig.Metal,
			node: nodeconfig.Node{Hostname: "wk-hel1", Labels: map[string]string{"topology.kubernetes.io/zone": "hel1 dc1"}}, want: "hel1 dc1"},
		{name: "a key Kubernetes refuses", profile: nodeconfig.Metal,
			node: nodeconfig.Node{Hostname: "wk-hel1", Labels: map[string]string{"mitstack.dev/zone dc": "hel1"}}, want: `"zone dc" is invalid`},
		{name: "a label in Kubernetes's own namespace that NodeRestriction refuses a worker's kubelet", profile: nodeconfig.Metal,
			node: nodeconfig.Node{Hostname: "wk-hel1", Labels: map[string]string{"node-role.kubernetes.io/control-plane": "true"}}, want: "NodeRestriction"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t, testutil.WithProfile(tc.profile))

			_, err := nodeconfig.RenderWorker(cluster, tc.node)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

// release names the kit release a test renders, as its tools image's digest names it.
const release = "sha256:5f0c1b2a3d4e5f60718293a4b5c6d7e8f90123456789abcdef0123456789abcd"

func TestRender_AnnotatesTheNodeWithTheReleaseItsConfigurationWasRenderedFrom(t *testing.T) {
	cluster := testutil.NewCluster(t)
	cluster.Release = release

	got, err := nodeconfig.RenderWorker(cluster, nodeconfig.Node{})

	require.NoError(t, err)
	nodeConfigs := testutil.Kind(testutil.Documents(t, got), "KubeNodeConfig")
	require.Len(t, nodeConfigs, 1)
	assert.Equal(t, map[string]any{nodeconfig.MachineConfigAnnotation: release}, testutil.Field(t, nodeConfigs[0], "annotations"))
}

func TestRender_GivesAControlPlaneNodesAPIServerTheClusterAuthorityToVerifyEachKubeletOnlyWhenEveryNodeIsVerifiedAndAWorkerNothing(t *testing.T) {
	for _, tc := range []struct {
		name, golden     string
		render           func(nodeconfig.Cluster) ([]byte, error)
		verifiesKubelets bool
	}{
		{"a cluster with a node whose kubelet is not verified", "hcloud-1-control-plane-api-server.yaml", controlPlane(nodeconfig.Node{}), false},
		{"a cluster whose every node is verified", "hcloud-1-control-plane-api-server-verifying-kubelets.yaml", controlPlane(nodeconfig.Node{}), true},
		{"a worker of a cluster whose every node is verified", "hcloud-1-worker-verifying-kubelets.yaml", worker(nodeconfig.Node{}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t)
			cluster.VerifiesKubelets = tc.verifiesKubelets

			got, err := tc.render(cluster)

			require.NoError(t, err)
			testutil.Golden(t, filepath.Join("testdata", "golden", tc.golden), editDocuments(t, got, func(doc map[string]any) {
				if kind, _ := doc["kind"].(string); kind != "KubeNodeConfig" && kind != "KubeAPIServerConfig" {
					clear(doc)
				}
			}))
		})
	}
}

// renderedNode is one kind of node, the cluster it belongs to and how a release renders its configuration.
type renderedNode struct {
	name    string
	cluster func() nodeconfig.Cluster
	render  func(nodeconfig.Cluster) ([]byte, error)
}

func controlPlane(n nodeconfig.Node) func(nodeconfig.Cluster) ([]byte, error) {
	return func(c nodeconfig.Cluster) ([]byte, error) { return nodeconfig.Render(c, n) }
}

func worker(n nodeconfig.Node) func(nodeconfig.Cluster) ([]byte, error) {
	return func(c nodeconfig.Cluster) ([]byte, error) { return nodeconfig.RenderWorker(c, n) }
}

func renderedNodes(t *testing.T) []renderedNode {
	t.Helper()
	dedicated := vswitchNode(t)
	dedicated.Labels = map[string]string{"topology.kubernetes.io/zone": "hel1"}
	cloud := func() nodeconfig.Cluster { return testutil.NewCluster(t) }
	return []renderedNode{
		{name: "a Cloud control-plane node of one location", cluster: cloud, render: controlPlane(nodeconfig.Node{})},
		{name: "a Cloud control-plane node of three locations that keeps apps off it", render: controlPlane(nodeconfig.Node{}), cluster: func() nodeconfig.Cluster {
			c := testutil.NewCluster(t, testutil.WithLocations(3))
			c.AppsOnWorkers = true
			return c
		}},
		{name: "a dedicated control-plane node", render: controlPlane(nodeconfig.Node{Hostname: "cp-fsn1"}), cluster: func() nodeconfig.Cluster {
			return testutil.NewCluster(t, testutil.WithProfile(nodeconfig.Metal))
		}},
		{name: "a Cloud worker", cluster: cloud, render: worker(nodeconfig.Node{})},
		{name: "a Cloud control-plane node of a cluster that runs CI jobs", render: controlPlane(nodeconfig.Node{}), cluster: func() nodeconfig.Cluster {
			c := testutil.NewCluster(t)
			c.RunsCIJobs = true
			return c
		}},
		{name: "a Cloud worker of a cluster that runs CI jobs", render: worker(nodeconfig.Node{}), cluster: func() nodeconfig.Cluster {
			c := testutil.NewCluster(t)
			c.RunsCIJobs = true
			return c
		}},
		{name: "a Cloud worker of a cluster that runs each CI job in its own user namespace", render: worker(nodeconfig.Node{}), cluster: func() nodeconfig.Cluster {
			c := testutil.NewCluster(t)
			c.RunsCIJobs, c.IsolatesJobs = true, true
			return c
		}},
		{name: "a Cloud worker the cluster's autoscaler orders", render: worker(nodeconfig.Node{}), cluster: func() nodeconfig.Cluster {
			c := testutil.NewCluster(t)
			c.Autoscaled = true
			return c
		}},
		{name: "a dedicated worker on a vSwitch with its own labels", render: worker(dedicated), cluster: func() nodeconfig.Cluster {
			return testutil.NewCluster(t, testutil.WithProfile(nodeconfig.Metal), testutil.WithLocations(3))
		}},
	}
}

func TestRerender_GivesARunningNodeTheConfigurationThisReleaseRendersForItUnderItsOwnKeysAndSettings(t *testing.T) {
	for _, tc := range renderedNodes(t) {
		t.Run(tc.name, func(t *testing.T) {
			cluster := tc.cluster()
			running, err := tc.render(cluster)
			require.NoError(t, err)
			cluster.Release = release
			want, err := tc.render(cluster)
			require.NoError(t, err)

			got, err := nodeconfig.Rerender(running, release)

			require.NoError(t, err)
			assert.Equal(t, testutil.Documents(t, want), testutil.Documents(t, got))
		})
	}
}

func TestRerender_TakesTheLogDestinationAnEarlierReleaseGaveARunningNodeAwayWithoutAReboot(t *testing.T) {
	for _, render := range []struct {
		name   string
		render func(nodeconfig.Cluster, nodeconfig.Node) ([]byte, error)
	}{{"a control-plane node", nodeconfig.Render}, {"a worker", nodeconfig.RenderWorker}} {
		t.Run(render.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t)
			current, err := render.render(cluster, nodeconfig.Node{})
			require.NoError(t, err)
			running := editDocuments(t, current, func(doc map[string]any) {
				if machine, ok := doc["machine"].(map[string]any); ok {
					machine["logging"] = map[string]any{"destinations": []any{map[string]any{"endpoint": "tcp://127.0.0.1:5170", "format": "json_lines"}}}
				}
			})
			cluster.Release = release
			want, err := render.render(cluster, nodeconfig.Node{})
			require.NoError(t, err)

			got, err := nodeconfig.Rerender(running, release)

			require.NoError(t, err, "the log destination is a setting Talos takes while the node runs")
			assert.Equal(t, testutil.Documents(t, want), testutil.Documents(t, got))
		})
	}
}

// beforeTheAPIName is a worker's configuration as a release that named one address as its endpoint rendered it.
func beforeTheAPIName(t *testing.T, config []byte) []byte {
	t.Helper()
	return editDocuments(t, config, func(doc map[string]any) {
		switch doc["kind"] {
		case "StaticHostConfig":
			clear(doc)
		case "KubeClusterConfig":
			doc["endpoint"] = "https://10.0.0.3:6443"
		}
	})
}

func TestRerender_ReachingTheAPIAtItsNodesGivesARunningNodeTheirAddressesInPlaceOfThoseItHadWithoutAReboot(t *testing.T) {
	first, moved := netip.MustParseAddr("10.0.0.97"), netip.MustParseAddr("10.0.0.98")
	at := func(addrs ...netip.Addr) nodeconfig.Cluster {
		c := testutil.NewCluster(t)
		c.APIAddresses = append(c.APIAddresses, addrs...)
		return c
	}
	rendered := func(c nodeconfig.Cluster, render func(nodeconfig.Cluster, nodeconfig.Node) ([]byte, error)) []byte {
		config, err := render(c, nodeconfig.Node{})
		require.NoError(t, err)
		return config
	}
	cases := []struct {
		name    string
		running []byte
		render  func(nodeconfig.Cluster, nodeconfig.Node) ([]byte, error)
		nodes   []netip.Addr
		want    []netip.Addr
	}{
		{"a worker whose endpoint is the load balancer's address", beforeTheAPIName(t, rendered(at(), nodeconfig.RenderWorker)), nodeconfig.RenderWorker,
			[]netip.Addr{first, moved}, []netip.Addr{first, moved}},
		{"a worker that names a node since replaced at another address", rendered(at(first), nodeconfig.RenderWorker), nodeconfig.RenderWorker,
			[]netip.Addr{moved}, []netip.Addr{moved}},
		{"a control-plane node whose certificates name the load balancer alone", rendered(at(), nodeconfig.Render), nodeconfig.Render,
			[]netip.Addr{first, moved}, []netip.Addr{first, moved}},
		{"addresses given twice, the load balancer's among them", rendered(at(), nodeconfig.RenderWorker), nodeconfig.RenderWorker,
			[]netip.Addr{first, netip.MustParseAddr("10.0.0.3"), first}, []netip.Addr{first}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cluster := at(tc.want...)
			cluster.Release = release

			got, err := nodeconfig.Rerender(tc.running, release, nodeconfig.ReachingAPIAt(tc.nodes))

			require.NoError(t, err, "an address of the API is a setting Talos takes while the node runs")
			assert.Equal(t, testutil.Documents(t, rendered(cluster, tc.render)), testutil.Documents(t, got))
		})
	}
}

func TestRerender_GivesANodeAnEarlierReleaseConfiguredThisReleasesSettingsAndKeepsTheManifestsItApplied(t *testing.T) {
	cluster := testutil.NewCluster(t)
	current, err := nodeconfig.Render(cluster, nodeconfig.Node{})
	require.NoError(t, err)
	running := editDocuments(t, current, func(doc map[string]any) {
		switch doc["kind"] {
		case "TimeSyncConfig":
			doc["ntp"] = map[string]any{"servers": []any{"time.cloudflare.com"}}
		case "KubeInlineManifestConfig":
			doc["manifest"] = "kind: ConfigMap\napiVersion: v1\nmetadata:\n  name: applied-at-install\n"
		}
	})
	cluster.Release = release
	want, err := nodeconfig.Render(cluster, nodeconfig.Node{})
	require.NoError(t, err)

	got, err := nodeconfig.Rerender(running, release)

	require.NoError(t, err)
	gotDocs := testutil.Documents(t, got)
	assert.Equal(t, testutil.Kind(testutil.Documents(t, want), "TimeSyncConfig"), testutil.Kind(gotDocs, "TimeSyncConfig"))
	assert.Equal(t, testutil.Kind(testutil.Documents(t, running), "KubeInlineManifestConfig"), testutil.Kind(gotDocs, "KubeInlineManifestConfig"),
		"the components' manifests reach a running cluster through Argo CD, so the node keeps the ones it applied at install")
}

func TestRerender_RefusesARunningNodeWhoseSettingItTakesOnlyAtRebootTheReleaseChangesNamingTheSetting(t *testing.T) {
	cases := []struct {
		name string
		edit func(map[string]any)
		want string
	}{
		{"an etcd setting", func(doc map[string]any) {
			if doc["version"] == "v1alpha1" {
				etcd := doc["cluster"].(map[string]any)["etcd"].(map[string]any)
				etcd["extraArgs"] = map[string]any{"election-timeout": "5000"}
			}
		}, "cluster.etcd"},
		{"a kernel module", func(doc map[string]any) {
			if doc["version"] == "v1alpha1" {
				doc["machine"].(map[string]any)["kernel"] = map[string]any{"modules": []any{map[string]any{"name": "drbd"}}}
			}
		}, "machine.kernel"},
		{"a system volume's encryption", func(doc map[string]any) {
			if doc["kind"] == "VolumeConfig" && doc["name"] == "EPHEMERAL" {
				delete(doc, "encryption")
			}
		}, "VolumeConfig EPHEMERAL"},
		{"a user volume's kind of volume", func(doc map[string]any) {
			if doc["kind"] == "UserVolumeConfig" && doc["name"] == "local-path-provisioner" {
				doc["volumeType"] = "partition"
				doc["provisioning"] = map[string]any{"diskSelector": map[string]any{"match": "system_disk"}, "minSize": "1GiB"}
			}
		}, "UserVolumeConfig local-path-provisioner"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			current, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
			require.NoError(t, err)
			running := editDocuments(t, current, tc.edit)

			got, err := nodeconfig.Rerender(running, release)

			require.ErrorIs(t, err, nodeconfig.ErrRebootOnly)
			assert.Contains(t, err.Error(), tc.want)
			assert.Nil(t, got)
		})
	}
}

// pinnedKubernetesOn is the pinned Kubernetes release with its minor moved by minors and its patch set to patch.
func pinnedKubernetesOn(t *testing.T, minors, patch int) string {
	t.Helper()
	var major, minor, pinnedPatch int
	_, err := fmt.Sscanf(components.PinnedVersions.Kubernetes, "%d.%d.%d", &major, &minor, &pinnedPatch)
	require.NoError(t, err, "the pinned Kubernetes release %q", components.PinnedVersions.Kubernetes)
	return fmt.Sprintf("%d.%d.%d", major, minor+minors, patch)
}

func TestRerender_GivesANodeWhoseKubeletRunsAnotherPatchOfThePinnedMinorThePinnedKubernetes(t *testing.T) {
	for _, render := range []struct {
		name   string
		render func(nodeconfig.Cluster, nodeconfig.Node) ([]byte, error)
	}{{"a control-plane node", nodeconfig.Render}, {"a worker", nodeconfig.RenderWorker}} {
		t.Run(render.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t)
			cluster.Components.Versions.Kubernetes = pinnedKubernetesOn(t, 0, 0)
			require.NotEqual(t, components.PinnedVersions.Kubernetes, cluster.Components.Versions.Kubernetes, "the running node's patch release")
			running, err := render.render(cluster, nodeconfig.Node{})
			require.NoError(t, err)
			cluster.Components.Versions.Kubernetes = components.PinnedVersions.Kubernetes
			cluster.Release = release
			want, err := render.render(cluster, nodeconfig.Node{})
			require.NoError(t, err)

			got, err := nodeconfig.Rerender(running, release)

			require.NoError(t, err)
			assert.Equal(t, testutil.Documents(t, want), testutil.Documents(t, got),
				"the node runs the Kubernetes release whose images the cluster's mirror serves")
		})
	}
}

func TestRerender_RefusesANodeWhoseKubeletRunsAnotherMinorThanThePinnedKubernetesNamingBoth(t *testing.T) {
	for _, minors := range []int{-1, 1} {
		running := pinnedKubernetesOn(t, minors, 3)
		t.Run(running, func(t *testing.T) {
			cluster := testutil.NewCluster(t)
			config, err := nodeconfig.Render(cluster, nodeconfig.Node{})
			require.NoError(t, err)
			config = editDocuments(t, config, func(doc map[string]any) {
				if doc["kind"] == "KubeletConfig" {
					doc["image"] = "ghcr.io/siderolabs/kubelet:v" + running
				}
			})

			got, err := nodeconfig.Rerender(config, release)

			require.ErrorIs(t, err, nodeconfig.ErrKubernetesMinorJump, "a minor move Kubernetes takes one control-plane component at a time, which no node's configuration alone does")
			assert.Contains(t, err.Error(), running)
			assert.Contains(t, err.Error(), components.PinnedVersions.Kubernetes)
			assert.Nil(t, got)
		})
	}
}

func TestRerender_RefusesARunningConfigurationHoldingNoKubeletDocumentAsUnreadRatherThanAMinorJump(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	config = editDocuments(t, config, func(doc map[string]any) {
		if doc["kind"] == "KubeletConfig" {
			clear(doc)
		}
	})

	got, err := nodeconfig.Rerender(config, release)

	require.Error(t, err)
	assert.NotErrorIs(t, err, nodeconfig.ErrKubernetesMinorJump, "a node whose Kubernetes release is unread runs no other minor")
	assert.Contains(t, err.Error(), "kubelet")
	assert.Nil(t, got)
}

func TestRerender_RefusesWhatIsNoRunningNodesConfigurationOrNamesNoRelease(t *testing.T) {
	current, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	withoutV1Alpha1 := editDocuments(t, current, func(doc map[string]any) {
		if doc["version"] == "v1alpha1" {
			clear(doc)
		}
	})
	cases := []struct {
		name     string
		running  []byte
		release  string
		wantText string
	}{
		{"bytes that are no configuration", []byte("{not: yaml: at all"), release, "read the running configuration"},
		{"a configuration without its v1alpha1 document", withoutV1Alpha1, release, "v1alpha1"},
		{"no release", current, "", "release"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := nodeconfig.Rerender(tc.running, tc.release)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantText)
			assert.Nil(t, got)
		})
	}
}

func TestRerender_RefusesARunningConfigurationItCannotReadBackWholeNamingWhatItCannotRead(t *testing.T) {
	cluster := testutil.NewCluster(t)
	controlPlane, err := nodeconfig.Render(cluster, nodeconfig.Node{})
	require.NoError(t, err)
	worker, err := nodeconfig.RenderWorker(cluster, nodeconfig.Node{})
	require.NoError(t, err)
	edit := func(config []byte, kind string, change func(map[string]any)) []byte {
		return editDocuments(t, config, func(doc map[string]any) {
			if doc["kind"] == kind {
				change(doc)
			}
		})
	}
	drop := func(doc map[string]any) { clear(doc) }
	cases := []struct {
		name     string
		running  []byte
		wantText string
	}{
		{"a document this release does not render", append(slices.Clone(controlPlane),
			"---\napiVersion: v1alpha1\nkind: StaticHostConfig\nname: 10.0.0.9\nhostnames:\n    - added-by-hand\n"...), "StaticHostConfig"},
		{"no cluster document", edit(controlPlane, "KubeClusterConfig", drop), "KubeClusterConfig"},
		{"an API endpoint that names a host in place of an address", edit(controlPlane, "KubeClusterConfig", func(doc map[string]any) {
			doc["endpoint"] = "https://api.shop.example:6443"
		}), "api.shop.example"},
		{"no node document", edit(controlPlane, "KubeNodeConfig", drop), "KubeNodeConfig"},
		{"a kubelet image from another registry", edit(controlPlane, "KubeletConfig", func(doc map[string]any) {
			doc["image"] = "registry.example/kubelet:v1.37.1"
		}), "registry.example/kubelet:v1.37.1"},
		{"a worker that trusts no API server CA", edit(worker, "KubeAPIServerCAConfig", drop), "API server"},
		{"a worker that trusts a second API server CA", edit(worker, "KubeAPIServerCAConfig", func(doc map[string]any) {
			doc["acceptedCAs"] = append(doc["acceptedCAs"].([]any), string(testutil.ReadTestdata(t, "logs-ca.pem")))
		}), "2 API server CAs"},
		{"a kubelet image pinned by its digest", edit(controlPlane, "KubeletConfig", func(doc map[string]any) {
			doc["image"] = "ghcr.io/siderolabs/kubelet:v1.37.1@sha256:" + strings.Repeat("0", 64)
		}), "@sha256"},
		{"a taint beside the control plane's", edit(controlPlane, "KubeNodeConfig", func(doc map[string]any) {
			doc["taints"] = map[string]any{"example.com/dedicated": "apps:NoSchedule"}
		}), "example.com/dedicated"},
		{"a registry the node trusts beside its gateways", withDocument(t, controlPlane, map[string]any{
			"apiVersion": "v1alpha1", "kind": "RegistryTLSConfig", "name": "10.0.5.5", "ca": string(testutil.ReadTestdata(t, "logs-ca.pem")),
		}), "10.0.5.5"},
		{"a second set of trusted roots beside the gateways'", withDocument(t, controlPlane, map[string]any{
			"apiVersion": "v1alpha1", "kind": "TrustedRootsConfig", "name": "corp-proxy", "certificates": string(testutil.ReadTestdata(t, "logs-ca.pem")),
		}), "corp-proxy"},
		{"a worker running the control plane's taint", edit(worker, "KubeNodeConfig", func(doc map[string]any) {
			doc["taints"] = map[string]any{"node-role.kubernetes.io/control-plane": "NoSchedule"}
		}), "worker"},
		{"a containerd customization of a name this release does not render", withDocument(t, worker, map[string]any{
			"apiVersion": "v1alpha1", "kind": "CRICustomizationConfig", "name": "enable-metrics", "content": "[plugins.\"io.containerd.server.v1.metrics\"]\n  address = \"0.0.0.0:11234\"\n",
		}), "enable-metrics"},
		{"no gateway roots, with registries that trust no CA", editDocuments(t, controlPlane, func(doc map[string]any) {
			switch doc["kind"] {
			case "TrustedRootsConfig":
				clear(doc)
			case "RegistryTLSConfig":
				delete(doc, "ca")
			}
		}), "mitstack-gateway"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := nodeconfig.Rerender(tc.running, release)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantText)
			assert.Nil(t, got)
		})
	}
}

// fillsServers is the scheduler's profile of a cluster that runs CI jobs.
var fillsServers = map[string]any{"profiles": []any{map[string]any{
	"schedulerName": "default-scheduler",
	"pluginConfig": []any{map[string]any{"name": "NodeResourcesFit", "args": map[string]any{"scoringStrategy": map[string]any{
		"type":      "MostAllocated",
		"resources": []any{map[string]any{"name": "cpu", "weight": 1}, map[string]any{"name": "memory", "weight": 1}},
	}}}},
	"plugins": map[string]any{"score": map[string]any{"enabled": []any{
		map[string]any{"name": "NodeAffinity", "weight": 1000},
		map[string]any{"name": "InterPodAffinity", "weight": 100},
	}}},
}}}

func TestRenderAndRerender_GiveOnlyTheControlPlaneOfAClusterThatRunsCIJobsASchedulerThatFillsServers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ciJobs  bool
		cluster func(*testing.T) nodeconfig.Cluster
		render  func(nodeconfig.Cluster) ([]byte, error)
		want    []any
	}{
		{"a Cloud control-plane node of a cluster that runs CI jobs fills servers", true, cloudCluster, controlPlane(nodeconfig.Node{}), []any{fillsServers}},
		{"a dedicated control-plane node of a cluster that runs CI jobs fills servers", true, robotCluster, controlPlane(nodeconfig.Node{Hostname: "cp-fsn1"}), []any{fillsServers}},
		{"a control-plane node of a cluster that runs no CI job keeps Kubernetes's own spreading", false, cloudCluster, controlPlane(nodeconfig.Node{}), []any{map[string]any{}}},
		{"a worker of a cluster that runs CI jobs runs no scheduler", true, cloudCluster, worker(nodeconfig.Node{}), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := tc.cluster(t)
			cluster.RunsCIJobs = tc.ciJobs

			rendered, err := tc.render(cluster)
			require.NoError(t, err)
			running := editDocuments(t, rendered, func(doc map[string]any) {
				if doc["kind"] == "KubeSchedulerConfig" {
					doc["config"] = map[string]any{}
				}
			})
			rerendered, err := nodeconfig.Rerender(running, release)
			require.NoError(t, err)

			assert.Equal(t, tc.want, schedulerSettings(t, rendered), "a new node's scheduler")
			assert.Equal(t, tc.want, schedulerSettings(t, rerendered), "the scheduler of a node that ran on Kubernetes's own spreading")
		})
	}
}

func schedulerSettings(t *testing.T, config []byte) []any {
	t.Helper()
	var settings []any
	for _, doc := range testutil.Kind(testutil.Documents(t, config), "KubeSchedulerConfig") {
		settings = append(settings, doc["config"])
	}
	return settings
}

// withDocument adds doc to a multi-document configuration.
func withDocument(t *testing.T, config []byte, doc map[string]any) []byte {
	t.Helper()
	added, err := yaml.Marshal(doc)
	require.NoError(t, err)
	return slices.Concat(config, []byte("---\n"), added)
}

// editDocuments applies edit to each document of a multi-document configuration, dropping one the edit leaves empty.
func editDocuments(t *testing.T, config []byte, edit func(map[string]any)) []byte {
	t.Helper()
	var out bytes.Buffer
	encoder := yaml.NewEncoder(&out)
	for _, doc := range testutil.Documents(t, config) {
		edit(doc)
		if len(doc) == 0 {
			continue
		}
		require.NoError(t, encoder.Encode(doc))
	}
	require.NoError(t, encoder.Close())
	return out.Bytes()
}

func kubeletSettings(t *testing.T, config []byte) map[string]any {
	t.Helper()
	docs := testutil.Kind(testutil.Documents(t, config), "KubeletConfig")
	require.Len(t, docs, 1, "the KubeletConfig documents of the node's configuration")
	if settings, _ := docs[0]["config"].(map[string]any); len(settings) > 0 {
		return settings
	}
	return nil
}

var diskEvictionSettings = map[string]any{
	"imageGCHighThresholdPercent": 80,
	"imageGCLowThresholdPercent":  70,
	"evictionSoft":                map[string]any{"imagefs.available": "15%", "nodefs.available": "15%"},
	"evictionSoftGracePeriod":     map[string]any{"imagefs.available": "1m", "nodefs.available": "1m"},
}

// servingCertificateSettings ask the cluster to sign the kubelet's serving certificate, which the Collector verifies
// against the cluster's authority, in place of the certificate the kubelet signs itself.
var servingCertificateSettings = map[string]any{"serverTLSBootstrap": true}

// ciControlPlaneSettings are a CI cluster's control-plane kubelet settings: disk eviction beside the serving certificate.
func ciControlPlaneSettings() map[string]any {
	settings := maps.Clone(diskEvictionSettings)
	maps.Copy(settings, servingCertificateSettings)
	return settings
}

// ciWorkerSettings are a CI cluster's worker kubelet settings: disk eviction, the serving certificate, and the static
// CPU manager policy that gives a container its whole cores alone.
func ciWorkerSettings() map[string]any {
	settings := ciControlPlaneSettings()
	settings["cpuManagerPolicy"] = "static"
	return settings
}

// startupTaint is the taint a node joins with until the labeller has given every node its zone.
var startupTaint = []any{map[string]any{"key": components.AutoscalerStartupTaint, "effect": "NoSchedule"}}

// withStartupTaint is settings beside the startup taint a Cloud control-plane node joins with.
func withStartupTaint(settings map[string]any) map[string]any {
	settings = maps.Clone(settings)
	settings["registerWithTaints"] = startupTaint
	return settings
}

// withoutLaterKubeletSettings leaves a node's kubelet settings as a release before the static CPU manager policy, the
// signed serving certificate and the control plane's startup taint rendered them.
func withoutLaterKubeletSettings(doc map[string]any) {
	if settings, ok := doc["config"].(map[string]any); ok && doc["kind"] == "KubeletConfig" {
		delete(settings, "cpuManagerPolicy")
		delete(settings, "serverTLSBootstrap")
		delete(settings, "registerWithTaints")
	}
}

func cloudCluster(t *testing.T) nodeconfig.Cluster { return testutil.NewCluster(t) }

func robotCluster(t *testing.T) nodeconfig.Cluster {
	cluster, _ := robotWorker(t)
	return cluster
}

var kubeletNodes = []struct {
	name    string
	ciJobs  bool
	cluster func(*testing.T) nodeconfig.Cluster
	render  func(nodeconfig.Cluster) ([]byte, error)
	want    map[string]any
}{
	{"a control-plane node of a cluster that runs CI jobs, where no job runs, collects images, evicts, asks for a signed serving certificate and joins with the startup taint",
		true, cloudCluster, controlPlane(nodeconfig.Node{}), withStartupTaint(ciControlPlaneSettings())},
	{"a Cloud worker of a cluster that runs CI jobs also gives each job's whole cores to it alone", true, cloudCluster, worker(nodeconfig.Node{}), ciWorkerSettings()},
	{"a Robot worker of a cluster that runs CI jobs also gives each job's whole cores to it alone", true, robotCluster, worker(nodeconfig.Node{Hostname: "wk-fsn1"}), ciWorkerSettings()},
	{"a control-plane node of a cluster that runs no CI job asks for a signed serving certificate and joins with the startup taint", false, cloudCluster, controlPlane(nodeconfig.Node{}),
		withStartupTaint(servingCertificateSettings)},
	{"a Cloud worker of a cluster that runs no CI job asks only for a signed serving certificate", false, cloudCluster, worker(nodeconfig.Node{}), servingCertificateSettings},
	{"a Robot worker of a cluster that runs no CI job asks only for a signed serving certificate", false, robotCluster, worker(nodeconfig.Node{Hostname: "wk-fsn1"}), servingCertificateSettings},
}

func TestRender_GivesEachNodeTheKubeletSettingsForWhetherItsClusterRunsCIJobsAndItsRole(t *testing.T) {
	for _, tc := range kubeletNodes {
		t.Run(tc.name, func(t *testing.T) {
			cluster := tc.cluster(t)
			cluster.RunsCIJobs = tc.ciJobs

			got, err := tc.render(cluster)

			require.NoError(t, err)
			assert.Equal(t, tc.want, kubeletSettings(t, got), "the kubelet's settings")
		})
	}
}

func TestRerender_GivesARunningNodeRenderedBeforeTheStaticCPUManagerPolicyAndTheSignedServingCertificateThisReleasesKubeletSettings(t *testing.T) {
	for _, tc := range kubeletNodes {
		t.Run(tc.name, func(t *testing.T) {
			cluster := tc.cluster(t)
			cluster.RunsCIJobs = tc.ciJobs
			running, err := tc.render(cluster)
			require.NoError(t, err)
			running = editDocuments(t, running, withoutLaterKubeletSettings)

			got, err := nodeconfig.Rerender(running, release)

			require.NoError(t, err)
			assert.Equal(t, tc.want, kubeletSettings(t, got), "the kubelet's settings after the rerender")
		})
	}
}

func TestRender_GivesTheStartupTaintToEachNodeThatCouldTakeAPodBeforeEveryNodeCarriesItsZoneAndToNoOther(t *testing.T) {
	zoned := nodeconfig.Node{Hostname: "wk-hel1", Labels: map[string]string{"topology.kubernetes.io/zone": "hel1", "topology.kubernetes.io/region": "eu-central"}}
	for _, tc := range []struct {
		name       string
		autoscaled bool
		cluster    func(*testing.T) nodeconfig.Cluster
		render     func(nodeconfig.Cluster) ([]byte, error)
		want       any
	}{
		{"a Cloud worker of an autoscaled cluster joins tainted until the labeller names its zone and kind", true, cloudCluster, worker(nodeconfig.Node{}), startupTaint},
		{"a Cloud control-plane node of an autoscaled cluster joins tainted until every node carries its zone", true, cloudCluster, controlPlane(nodeconfig.Node{}), startupTaint},
		{"a Cloud control-plane node of a cluster that scales without the autoscaler joins tainted until every node carries its zone",
			false, cloudCluster, controlPlane(nodeconfig.Node{}), startupTaint},
		{"a dedicated worker that joins carrying its own zone joins tainted until every other node carries its own", false, robotCluster, worker(zoned), startupTaint},
		{"a Cloud worker of a cluster that scales without the autoscaler joins untainted by it, as it has no zone until the labeller gives every node its own",
			false, cloudCluster, worker(nodeconfig.Node{}), nil},
		{"a dedicated worker with no zone of its own joins untainted by it, as no spread counts it", false, robotCluster, worker(nodeconfig.Node{Hostname: "wk-fsn1"}), nil},
		{"a dedicated control-plane node, whose cluster runs no labeller, joins untainted by it", false, robotCluster, controlPlane(nodeconfig.Node{Hostname: "cp-fsn1"}), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := tc.cluster(t)
			cluster.Autoscaled = tc.autoscaled

			got, err := tc.render(cluster)

			require.NoError(t, err)
			assert.Equal(t, tc.want, kubeletSettings(t, got)["registerWithTaints"],
				"the kubelet registers the taint once, so the labeller's removal holds")
		})
	}
}

// jobIsolationHold is the taint a node joins with until its zone's rollout proves an isolated job pod starts on it.
var jobIsolationHold = map[string]any{"key": nodeconfig.JobIsolationHold, "effect": "NoSchedule"}

func TestRender_HoldsOnlyADedicatedWorkerOfAClusterThatIsolatesJobsBackFromCIJobsAndARerenderKeepsTheHold(t *testing.T) {
	zoned := nodeconfig.Node{Hostname: "wk-hel1", Labels: map[string]string{"topology.kubernetes.io/zone": "hel1", "topology.kubernetes.io/region": "eu-central"}}
	for _, tc := range []struct {
		name     string
		isolates bool
		cluster  func(*testing.T) nodeconfig.Cluster
		render   func(nodeconfig.Cluster) ([]byte, error)
		want     any
	}{
		{"a dedicated worker carrying its own zone in a cluster that isolates jobs joins held back beside the startup taint",
			true, robotCluster, worker(zoned), []any{startupTaint[0], jobIsolationHold}},
		{"a dedicated worker with no zone of its own in a cluster that isolates jobs joins held back",
			true, robotCluster, worker(nodeconfig.Node{Hostname: "wk-fsn1"}), []any{jobIsolationHold}},
		{"a dedicated worker in a cluster that does not isolate jobs joins with the startup taint alone", false, robotCluster, worker(zoned), startupTaint},
		{"a Cloud worker in a cluster that isolates jobs joins unheld, as its image carries crun from its build", true, cloudCluster, worker(nodeconfig.Node{}), nil},
		{"a dedicated control-plane node in a cluster that isolates jobs, where no job runs, joins unheld",
			true, robotCluster, controlPlane(nodeconfig.Node{Hostname: "cp-fsn1"}), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := tc.cluster(t)
			cluster.RunsCIJobs, cluster.IsolatesJobs = true, tc.isolates

			rendered, err := tc.render(cluster)
			require.NoError(t, err)
			rerendered, err := nodeconfig.Rerender(rendered, release)

			require.NoError(t, err)
			assert.Equal(t, tc.want, kubeletSettings(t, rendered)["registerWithTaints"], "the taints the kubelet registers the node with")
			assert.Equal(t, tc.want, kubeletSettings(t, rerendered)["registerWithTaints"], "the taints a rerender of the running configuration registers")
		})
	}
}

var isolationDocuments = []map[string]any{
	{"apiVersion": "v1alpha1", "kind": "SysctlConfig", "params": map[string]any{"user.max_user_namespaces": "11255"}},
	{"apiVersion": "v1alpha1", "kind": "CRICustomizationConfig", "name": "mitstack-job-isolation",
		"content": "[plugins.\"io.containerd.cri.v1.runtime\".containerd.runtimes.crun]\n  cgroup_writable = true\n"},
}

func isolationDocumentsIn(t *testing.T, config []byte) []map[string]any {
	t.Helper()
	docs := testutil.Documents(t, config)
	return slices.Concat(testutil.Kind(docs, "SysctlConfig"), testutil.Kind(docs, "CRICustomizationConfig"))
}

func TestRender_GivesEachWorkerOfAClusterThatIsolatesJobsTheUserNamespacesAndTheWritableCgroupsOfCrunItsJobsNeedAndNoOtherNode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		isolates bool
		render   func(nodeconfig.Cluster) ([]byte, error)
		want     []map[string]any
	}{
		{"a worker of a cluster that isolates jobs, whose configuration steady and burst members alike boot", true, worker(nodeconfig.Node{}), isolationDocuments},
		{"a control-plane node of a cluster that isolates jobs, where no job runs", true, controlPlane(nodeconfig.Node{}), nil},
		{"a worker of a cluster whose jobs share their node's users", false, worker(nodeconfig.Node{}), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testutil.NewCluster(t)
			cluster.RunsCIJobs = true
			cluster.IsolatesJobs = tc.isolates

			got, err := tc.render(cluster)

			require.NoError(t, err)
			assert.Equal(t, tc.want, isolationDocumentsIn(t, got), "the isolation documents of the node's configuration")
		})
	}
}

func TestWorkerCluster_GivesAWorkerOfEachProfileTheConfigurationAnInstallRendersFromTheControlPlanesRunningConfiguration(t *testing.T) {
	cases := []struct {
		name      string
		locations int
		profile   nodeconfig.WorkerProfile
	}{
		{"a worker of a cluster that runs no CI job", 1, nodeconfig.WorkerProfile{}},
		{"a worker of a cluster that runs CI jobs", 1, nodeconfig.WorkerProfile{RunsCIJobs: true}},
		{"a worker of a cluster that runs each CI job in its own user namespace", 1, nodeconfig.WorkerProfile{RunsCIJobs: true, IsolatesJobs: true}},
		{"a worker the cluster's autoscaler orders", 1, nodeconfig.WorkerProfile{Autoscaled: true}},
		{"an autoscaled worker of three locations that keep apps off the control plane", 3,
			nodeconfig.WorkerProfile{RunsCIJobs: true, Autoscaled: true, AppsOnWorkers: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			installed := testutil.NewCluster(t, testutil.WithLocations(tc.locations))
			installed.RunsCIJobs, installed.IsolatesJobs = tc.profile.RunsCIJobs, tc.profile.IsolatesJobs
			installed.Autoscaled, installed.AppsOnWorkers = tc.profile.Autoscaled, tc.profile.AppsOnWorkers
			controlPlane, err := nodeconfig.Render(installed, nodeconfig.Node{})
			require.NoError(t, err)
			installed.Release = release
			want, err := nodeconfig.RenderWorker(installed, nodeconfig.Node{})
			require.NoError(t, err)

			cluster, err := nodeconfig.WorkerCluster(controlPlane, tc.profile, release)
			require.NoError(t, err)
			got, err := nodeconfig.RenderWorker(cluster, nodeconfig.Node{})

			require.NoError(t, err)
			assert.Equal(t, testutil.Documents(t, want), testutil.Documents(t, got))
			assert.Equal(t, tc.profile, cluster.WorkerProfile(), "the profile of the cluster read back")
		})
	}
}

func TestWorkerCluster_RefusesAControlPlaneConfigurationLackingAKeyOrIdentityFieldNamingItAndFillsNoneIn(t *testing.T) {
	controlPlane, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	// without deletes the field at path of the document of kind, the v1alpha1 document when kind is empty.
	without := func(kind string, path ...string) []byte {
		return editDocuments(t, controlPlane, func(doc map[string]any) {
			if docKind, _ := doc["kind"].(string); docKind != kind || kind == "" && doc["version"] != "v1alpha1" {
				return
			}
			node := doc
			for _, field := range path[:len(path)-1] {
				node = node[field].(map[string]any)
			}
			delete(node, path[len(path)-1])
		})
	}
	dropped := func(kind string) []byte {
		return editDocuments(t, controlPlane, func(doc map[string]any) {
			if doc["kind"] == kind {
				clear(doc)
			}
		})
	}
	cases := []struct {
		name     string
		running  []byte
		wantText string
	}{
		{"no machine token", without("", "machine", "token"), "machine token"},
		{"no Talos API CA", without("", "machine", "ca"), "Talos API CA"},
		{"no bootstrap token", without("", "cluster", "token"), "bootstrap token"},
		{"no Kubernetes API server CA", dropped("KubeAPIServerCAConfig"), "Kubernetes API server CA"},
		{"no discovery identity", dropped("DiscoveryIdentityConfig"), "discovery identity"},
		{"no cluster name", without("KubeClusterConfig", "clusterName"), "cluster name"},
		{"no subscription label", without("KubeNodeConfig", "labels", nodeconfig.SubscriptionLabel), "subscription"},
		{"no private network", without("KubeNodeConfig", "nodeIP"), "private network"},
		{"no gateway CA", dropped("TrustedRootsConfig"), "gateways' CA"},
		{"no kubelet image", dropped("KubeletConfig"), "kubelet's image"},
		{"no cluster document", dropped("KubeClusterConfig"), "KubeClusterConfig"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := nodeconfig.WorkerCluster(tc.running, nodeconfig.WorkerProfile{Autoscaled: true}, release)

			require.ErrorIs(t, err, nodeconfig.ErrIncompleteControlPlane)
			assert.True(t, nodeconfig.RefusesWorker(err), "a retry renders the same refusal")
			assert.Contains(t, err.Error(), tc.wantText)
			assert.Zero(t, got, "the cluster a refused configuration gives")
		})
	}
}

func TestWorkerCluster_RefusesAControlPlaneWhoseKubeletRunsAnotherMinorThanThePinnedKubernetesNamingBoth(t *testing.T) {
	for _, minors := range []int{-1, 1} {
		running := pinnedKubernetesOn(t, minors, 3)
		t.Run(running, func(t *testing.T) {
			controlPlane, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
			require.NoError(t, err)
			controlPlane = editDocuments(t, controlPlane, func(doc map[string]any) {
				if doc["kind"] == "KubeletConfig" {
					doc["image"] = "ghcr.io/siderolabs/kubelet:v" + running
				}
			})

			got, err := nodeconfig.WorkerCluster(controlPlane, nodeconfig.WorkerProfile{Autoscaled: true}, release)

			require.ErrorIs(t, err, nodeconfig.ErrKubernetesMinorJump, "a worker's kubelet stays on the control plane's minor release")
			assert.True(t, nodeconfig.RefusesWorker(err), "a retry renders the same refusal")
			assert.Contains(t, err.Error(), running)
			assert.Contains(t, err.Error(), components.PinnedVersions.Kubernetes)
			assert.Zero(t, got, "the cluster a refused configuration gives")
		})
	}
}

func TestWorkerCluster_RefusesWhatIsNoCloudControlPlanesConfigurationOrNamesNoRelease(t *testing.T) {
	cloud := testutil.NewCluster(t)
	controlPlane, err := nodeconfig.Render(cloud, nodeconfig.Node{})
	require.NoError(t, err)
	worker, err := nodeconfig.RenderWorker(cloud, nodeconfig.Node{})
	require.NoError(t, err)
	dedicated, err := nodeconfig.Render(testutil.NewCluster(t, testutil.WithProfile(nodeconfig.Metal)), nodeconfig.Node{Hostname: "cp-fsn1"})
	require.NoError(t, err)
	cases := []struct {
		name     string
		running  []byte
		release  string
		wantText string
	}{
		{"bytes that are no configuration", []byte("{not: yaml: at all"), release, "read the control plane's configuration"},
		{"a worker's configuration", worker, release, "control-plane"},
		{"a dedicated control-plane node's configuration", dedicated, release, "Cloud"},
		{"no release", controlPlane, "", "release"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := nodeconfig.WorkerCluster(tc.running, nodeconfig.WorkerProfile{}, tc.release)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantText)
			assert.Zero(t, got, "the cluster a refused configuration gives")
		})
	}
}

func TestWorkerTemplate_IsTheSameUnderKeysMintedAtAnyTimeAndHoldsNoneOfThem(t *testing.T) {
	early, err := nodeconfig.NewSecrets(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	require.NoError(t, err)
	late, err := nodeconfig.NewSecrets(time.Date(2027, 6, 7, 8, 9, 10, 0, time.UTC))
	require.NoError(t, err)
	profile := nodeconfig.WorkerProfile{RunsCIJobs: true, IsolatesJobs: true, Autoscaled: true}

	first, err := nodeconfig.WorkerTemplate(profile, early)
	require.NoError(t, err)
	second, err := nodeconfig.WorkerTemplate(profile, late)
	require.NoError(t, err)
	fixture, err := nodeconfig.WorkerTemplate(profile, testutil.Secrets(t))
	require.NoError(t, err)

	assert.Equal(t, string(first), string(second), "the template of one profile under keys minted at two times")
	assert.Equal(t, string(first), string(fixture), "the template of one profile under the fixture keys")
	assert.Empty(t, heldSecrets(t, fixture), "the fields of the keys the template holds")
}

func TestWorkerTemplate_NamesNoFingerprintAndHoldsWhatAWorkerRendersForEachOfSeveralGatewaysAndAPIAddresses(t *testing.T) {
	template, err := nodeconfig.WorkerTemplate(nodeconfig.WorkerProfile{Autoscaled: true}, testutil.Secrets(t))
	require.NoError(t, err)

	docs := testutil.Documents(t, template)
	nodeConfigs := testutil.Kind(docs, "KubeNodeConfig")
	require.Len(t, nodeConfigs, 1)
	assert.Equal(t, map[string]any{nodeconfig.MachineConfigAnnotation: "worker-config:"}, testutil.Field(t, nodeConfigs[0], "annotations"),
		"the annotation, whose fingerprint a template cannot hold since it is the template's own digest")
	assert.Greater(t, len(testutil.Kind(docs, "RegistryTLSConfig")), 1, "the gateways the template names, so a change to how a worker reaches a second one changes it")
	assert.Greater(t, len(apiHosts(t, template)), 1, "the API addresses the template names")
}

func TestRerender_OfAWorkerBootedFromTheReleasesImageChangesItsAnnotationAloneAndKeepsItsKeysAndIdentity(t *testing.T) {
	const imageConfig = "worker-config:0123456789abcdef0123456789abcdef"
	for _, profile := range []nodeconfig.WorkerProfile{
		{},
		{Autoscaled: true},
		{AppsOnWorkers: true},
		{RunsCIJobs: true, IsolatesJobs: true, Autoscaled: true},
		{RunsCIJobs: true, IsolatesJobs: true, Autoscaled: true, AppsOnWorkers: true},
	} {
		t.Run(fmt.Sprintf("%+v", profile), func(t *testing.T) {
			controlPlane, err := nodeconfig.Render(testutil.NewCluster(t, testutil.WithLocations(3)), nodeconfig.Node{})
			require.NoError(t, err)
			cluster, err := nodeconfig.WorkerCluster(controlPlane, profile, imageConfig)
			require.NoError(t, err)
			booted, err := nodeconfig.RenderWorker(cluster, nodeconfig.Node{})
			require.NoError(t, err)

			given, err := nodeconfig.Rerender(booted, release)

			require.NoError(t, err)
			renamed := strings.Replace(string(booted), imageConfig, release, 1)
			assert.Equal(t, testutil.Documents(t, []byte(renamed)), testutil.Documents(t, given), "the configuration a rollout gives the worker")
		})
	}
}

func TestWorkerTemplate_ChangesWithEachProfileFieldAWorkersConfigurationReads(t *testing.T) {
	keys := testutil.Secrets(t)
	base, err := nodeconfig.WorkerTemplate(nodeconfig.WorkerProfile{}, keys)
	require.NoError(t, err)
	for name, profile := range map[string]nodeconfig.WorkerProfile{
		"runs CI jobs":         {RunsCIJobs: true},
		"isolates each CI job": {RunsCIJobs: true, IsolatesJobs: true},
		"is autoscaled":        {Autoscaled: true},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := nodeconfig.WorkerTemplate(profile, keys)

			require.NoError(t, err)
			assert.NotEqual(t, string(base), string(got), "the template of %+v against the empty profile's", profile)
		})
	}
}
