package components_test

// Harbor, the registry a cluster runs once its configuration switches it on, and the scripts its Jobs run.

import (
	"cmp"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	harborHost         = "registry.example.com"
	harborSubscription = "cluster-0a1b2c"
	harborLease        = "storage.registry-bucket"
	harborResource     = "example.registry"
	harborAdmin        = "AdminPassword0123456789"
	harborCheckRepo    = "mitstack-check/probe"
	harborKeyExpiry    = "2026-12-04T22:00:00Z"
	harborJWT          = "eyJhbGciOiJSUzI1NiJ9.engine-account.signature"
)

// harborPushers lists three repositories, two of them pushing to shop, so a project is created and granted once.
var harborPushers = []components.HarborPusher{{Repository: "123456789", Project: "shop"}, {Repository: "987654321", Project: "tools"},
	{Repository: "555", Project: "shop"}}

func harborInputs() components.HarborInputs {
	return components.HarborInputs{Host: harborHost, Bucket: "registry-layers", Region: "nl-ams",
		Endpoint: "https://s3.storage.example.com", LeaseResource: harborLease, Resource: harborResource}
}

func harborDocs(t *testing.T, in components.HarborInputs) []map[string]any {
	t.Helper()
	manifests, err := components.HostingServed().Harbor(&in, harborSubscription, testutil.ToolsImage, snapshotPlatform)
	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests Harbor renders")
	assert.Equal(t, components.HarborName, manifests[0].Name)
	return testutil.Documents(t, manifests[0].Bytes)
}

// harborPod is the pod spec of the CronJob or the Job named job.
func harborPod(t *testing.T, docs []map[string]any, job string) map[string]any {
	t.Helper()
	for _, cronJob := range testutil.Kind(docs, "CronJob") {
		if testutil.Field(t, cronJob, "metadata", "name") == job {
			return testutil.Field(t, cronJob, "spec", "jobTemplate", "spec", "template", "spec").(map[string]any)
		}
	}
	return testutil.Field(t, testutil.Named(t, docs, "Job", job), "spec", "template", "spec").(map[string]any)
}

// Switched off, which is the default: the cluster runs no Harbor object.
func TestHarbor_ASetWithTheSwitchOffRendersNoHarborObject(t *testing.T) {
	manifests, err := components.HostingServed().Harbor(nil, harborSubscription, testutil.ToolsImage, snapshotPlatform)

	require.NoError(t, err)
	assert.Empty(t, manifests, "a cluster whose configuration leaves Harbor off renders none of it")
}

// Switched on: three copies of each part and of the database, at most one apart per location, so a drain in one
// location leaves Harbor serving and scanning.
func TestHarbor_TheSwitchOnRunsThreeCopiesOfEachPartSpreadOverTheLocations(t *testing.T) {
	docs := harborDocs(t, harborInputs())

	for part, kind := range map[string]string{"harbor-core": "Deployment", "harbor-portal": "Deployment", "harbor-registry": "Deployment",
		"harbor-jobservice": "Deployment", "harbor-trivy": "StatefulSet"} {
		deployment := testutil.Named(t, docs, kind, part)
		assert.EqualValues(t, 3, testutil.Field(t, deployment, "spec", "replicas"), part)
		spread := testutil.Field(t, deployment, "spec", "template", "spec", "topologySpreadConstraints", "0")
		assert.Equal(t, "topology.kubernetes.io/zone", testutil.Field(t, spread, "topologyKey"), "%s spreads over the locations", part)
		assert.EqualValues(t, 1, testutil.Field(t, spread, "maxSkew"), part)
		assert.Equal(t, "DoNotSchedule", testutil.Field(t, spread, "whenUnsatisfiable"), "%s never stacks a location", part)
		assert.Equal(t, testutil.Field(t, deployment, "spec", "selector", "matchLabels", "component"),
			testutil.Field(t, spread, "labelSelector", "matchLabels", "component"), "%s counts its own copies", part)
		assert.EqualValues(t, 1, testutil.Field(t, testutil.Named(t, docs, "PodDisruptionBudget", part), "spec", "maxUnavailable"),
			"a drain takes one copy of %s at a time", part)
	}
	database := testutil.Named(t, docs, "Cluster", "harbor-database")
	assert.EqualValues(t, 3, testutil.Field(t, database, "spec", "instances"))
	assert.Equal(t, "topology.kubernetes.io/zone", testutil.Field(t, database, "spec", "topologySpreadConstraints", "0", "topologyKey"))
	assert.EqualValues(t, 0, testutil.Field(t, database, "spec", "smartShutdownTimeout"),
		"a stopping main instance refuses Harbor's new connections for this many seconds before it ends the old ones")
}

// A label on a pod template would replace every running pod, and the state watcher needs none there to count them.
func TestHarbor_EachDeploymentAndStatefulSetNamesTheRegistryAndItsPodTemplateStaysAsItWas(t *testing.T) {
	onDisk := components.HarborInputs{Host: harborHost, Resource: harborResource}
	for name, in := range map[string]components.HarborInputs{"with a bucket": harborInputs(), "on disk": onDisk} {
		t.Run(name, func(t *testing.T) {
			docs := harborDocs(t, in)
			workloads := slices.Concat(testutil.Kind(docs, "Deployment"), testutil.Kind(docs, "StatefulSet"))

			require.Len(t, workloads, 6, "core, jobservice, portal, registry, trivy and Redis")
			for _, workload := range workloads {
				part, labels := testutil.Field(t, workload, "metadata", "name"), testutil.Labels(t, workload, "metadata", "labels")
				assert.Equal(t, harborSubscription, labels["mitstack.dev/subscription"], "the subscription of %s", part)
				assert.Equal(t, harborResource, labels["mitstack.dev/resource"], "the resource of %s", part)
				assert.NotContains(t, testutil.Labels(t, workload, "spec", "template", "metadata", "labels"), "mitstack.dev/resource", "the pods of %s", part)
			}
		})
	}
}

func TestHarborAcrossZones_KeepsAnInstanceOfEachPartForALostZoneOnceItHasThreeAndLeavesHarborAsItIsForFewer(t *testing.T) {
	onDisk := components.HarborInputs{Host: harborHost, Resource: harborResource}
	for _, tc := range []struct {
		name  string
		in    components.HarborInputs
		zones []string
		parts []string
	}{
		{"three zones, one named twice", harborInputs(), []string{"fsn1", "nbg1", "hel1", "fsn1"},
			[]string{"harbor-core", "harbor-database", "harbor-jobservice", "harbor-portal", "harbor-registry", "harbor-trivy"}},
		{"three zones and one registry, on the cluster's disks", onDisk, []string{"fsn1", "nbg1", "hel1"},
			[]string{"harbor-core", "harbor-database", "harbor-jobservice", "harbor-portal", "harbor-trivy"}},
		{"two zones", harborInputs(), []string{"fsn1", "nbg1"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered, err := components.HostingServed().Harbor(&tc.in, harborSubscription, testutil.ToolsImage, snapshotPlatform)
			require.NoError(t, err)

			placed, err := components.HarborAcrossZones(rendered, tc.zones)

			require.NoError(t, err)
			want := testutil.Documents(t, rendered[0].Bytes)
			var changed []string
			for i, doc := range testutil.Documents(t, placed[0].Bytes) {
				name := testutil.Field(t, doc, "metadata", "name").(string)
				if name == "harbor-redis-ha-server" || reflect.DeepEqual(want[i], doc) {
					continue
				}
				changed = append(changed, name)
				spec := want[i]["spec"].(map[string]any)
				pod, tolerating := spec, spec["affinity"]
				if doc["kind"] != "Cluster" {
					pod = testutil.Field(t, spec, "template", "spec").(map[string]any)
					tolerating = pod
				}
				if doc["kind"] == "Deployment" {
					spec["strategy"] = map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": 0, "maxUnavailable": 1}}
				}
				testutil.Field(t, pod, "topologySpreadConstraints", "0").(map[string]any)["minDomains"] = 3
				tolerating.(map[string]any)["tolerations"] = []any{map[string]any{"key": components.JobIsolationHold, "operator": "Exists", "effect": "NoSchedule"}}
				assert.Equal(t, want[i], doc, "the fields the zones change, and no other")
			}
			slices.Sort(changed)
			assert.Equal(t, tc.parts, changed, "the parts that keep an instance for a lost zone")
		})
	}
}

func TestHarbor_ServesItsPinnedVersionAtTheHostThroughTheIngressOnACertManagerCertificate(t *testing.T) {
	docs := slices.DeleteFunc(harborDocs(t, harborInputs()), func(doc map[string]any) bool {
		return testutil.Field(t, doc, "metadata", "name") == "harbor-redis-ha-server"
	})

	var images []string
	for _, kind := range []string{"Deployment", "StatefulSet"} {
		for _, workload := range testutil.Kind(docs, kind) {
			for _, c := range testutil.Field(t, workload, "spec", "template", "spec", "containers").([]any) {
				images = append(images, testutil.Field(t, c, "image").(string))
			}
		}
	}
	require.Len(t, images, 6, "core, portal, jobservice, the registry and its controller, and the scanner")
	for _, image := range images {
		assert.Regexp(t, `^docker\.io/goharbor/[a-z-]+:v2\.15\.4@sha256:[0-9a-f]{64}$`, image)
	}
	ingress := testutil.Named(t, docs, "Ingress", "harbor-ingress")
	assert.Equal(t, "traefik", testutil.Field(t, ingress, "spec", "ingressClassName"))
	assert.Equal(t, harborHost, testutil.Field(t, ingress, "spec", "rules", "0", "host"))
	assert.Equal(t, map[string]any{"hosts": []any{harborHost}, "secretName": "harbor-ingress-tls"}, testutil.Field(t, ingress, "spec", "tls", "0"))
	certificate := testutil.Named(t, docs, "Certificate", "harbor-ingress")
	assert.Equal(t, "harbor-ingress-tls", testutil.Field(t, certificate, "spec", "secretName"))
	assert.Equal(t, []any{harborHost}, testutil.Field(t, certificate, "spec", "dnsNames"))
	assert.Equal(t, map[string]any{"kind": "ClusterIssuer", "name": "letsencrypt-production"}, testutil.Field(t, certificate, "spec", "issuerRef"))
	assert.Equal(t, "https://"+harborHost, testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "harbor-core"), "data", "EXT_ENDPOINT"))
}

// The release holds no secret value and nothing the cluster repository leaves out: each Secret Harbor reads is made in
// the cluster.
func TestHarbor_EverySecretHarborReadsIsMadeInTheClusterSoTheRenderHoldsNoValue(t *testing.T) {
	docs := harborDocs(t, harborInputs())

	for _, secret := range testutil.Kind(docs, "Secret") {
		assert.Empty(t, secret["data"], "Secret %v", testutil.Field(t, secret, "metadata", "name"))
		assert.Empty(t, secret["stringData"], "Secret %v", testutil.Field(t, secret, "metadata", "name"))
	}
	for _, job := range testutil.Kind(docs, "Job") {
		assert.True(t, testutil.IsHook(job), "Job %v is a hook Argo CD runs, which the cluster repository holds as no object",
			testutil.Field(t, job, "metadata", "name"))
	}
	var made []string
	for _, external := range testutil.Kind(docs, "ExternalSecret") {
		made = append(made, testutil.Field(t, external, "spec", "target", "name").(string))
		assert.Equal(t, "Password", testutil.Field(t, external, "spec", "dataFrom", "0", "sourceRef", "generatorRef", "kind"))
	}
	assert.ElementsMatch(t, []string{"harbor-admin", "harbor-secret-key", "harbor-core-secret", "harbor-xsrf", "harbor-jobservice-secret",
		"harbor-registry-http", "harbor-registry-credentials"}, made)
	assert.Equal(t, "harbor-token", testutil.Field(t, testutil.Named(t, docs, "Certificate", "harbor-token"), "spec", "secretName"))
}

// Harbor's own scanner, Trivy, which core registers as its default scanner at each start, reads its Redis address and its
// empty GitHub token from its environment, since the chart keeps them in a Secret the cluster repository cannot hold.
func TestHarbor_RunsTheTrivyScannerItShipsAsTheDefaultScannerReadingItsSettingsFromNoSecret(t *testing.T) {
	docs := harborDocs(t, harborInputs())

	core := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "harbor-core"), "data").(map[string]any)
	service := testutil.Named(t, docs, "Service", "harbor-trivy")
	scanner := testutil.Named(t, docs, "StatefulSet", "harbor-trivy")
	env := testutil.ContainerEnv(t, testutil.Field(t, scanner, "spec", "template", "spec", "containers", "0"))
	assert.Equal(t, []any{"true", "http://harbor-trivy:8080"}, []any{core["WITH_TRIVY"], core["TRIVY_ADAPTER_URL"]}, "the scanner core registers")
	assert.EqualValues(t, 8080, testutil.Field(t, service, "spec", "ports", "0", "port"))
	assert.Equal(t, testutil.Field(t, scanner, "spec", "selector", "matchLabels"), testutil.Field(t, service, "spec", "selector"))
	for _, name := range []string{"SCANNER_REDIS_URL", "SCANNER_STORE_REDIS_URL", "SCANNER_JOB_QUEUE_REDIS_URL"} {
		assert.Equal(t, "redis+sentinel://:@"+harborSentinels+"/harbor/5?idle_timeout_seconds=30", env[name], name)
	}
	assert.Empty(t, env["SCANNER_TRIVY_GITHUB_TOKEN"], "the scanner downloads its databases with no GitHub token")
}

// The scanner reaches the registries the chart names for its vulnerability databases, and the host ghcr.io sends a
// layer's download to, on 443 alone, and scans offline, since it reaches nothing else.
func TestHarbor_TheScannerReachesOnlyTheHostsItsDatabasesDownloadFromAndScansOffline(t *testing.T) {
	docs := harborDocs(t, harborInputs())
	env := testutil.ContainerEnv(t, testutil.Field(t, testutil.Named(t, docs, "StatefulSet", "harbor-trivy"), "spec", "template", "spec", "containers", "0"))
	want := []string{"egress to pkg-containers.githubusercontent.com on 443/TCP"}
	for _, repository := range strings.Split(env["SCANNER_TRIVY_DB_REPOSITORY"]+","+env["SCANNER_TRIVY_JAVA_DB_REPOSITORY"], ",") {
		host, _, _ := strings.Cut(repository, "/")
		want = append(want, "egress to "+host+" on 443/TCP")
	}
	pods := map[string]testutil.CiliumEndpoint{"the scanner": testutil.Endpoint(components.HarborNamespace, nil, map[string]string{"component": "trivy"})}

	var reached []string
	for _, grant := range testutil.Grants(t, testutil.Named(t, docs, "CiliumClusterwideNetworkPolicy", "mitstack-harbor-flows"), pods, "the scanner") {
		if strings.HasPrefix(grant, "egress to ") && !strings.HasPrefix(grant, "egress to entity ") {
			reached = append(reached, grant)
		}
	}

	assert.ElementsMatch(t, slices.Compact(slices.Sorted(slices.Values(want))), reached, "the hosts outside the cluster the scanner reaches")
	assert.Equal(t, "true", env["SCANNER_TRIVY_OFFLINE_SCAN"], "the scanner asks no other host about a package")
}

// A chart the kit cannot serve the scanner from fails the render, rather than a pod that waits on a missing Secret or a
// rule naming a host no download comes from.
func TestHarbor_TheRenderRefusesAChartItCannotServeTheScannerFrom(t *testing.T) {
	databases := "mirror.gcr.io/aquasec/trivy-db,ghcr.io/aquasecurity/trivy-db"
	logLevel := "            - name: \"SCANNER_LOG_LEVEL\"\n              value: \"info\"\n"
	pod := components.HarborChart + "---\napiVersion: v1\nkind: Pod\nmetadata: {name: other}\nspec:\n  volumes:\n  - name: settings\n"
	for _, tc := range []struct{ name, chart, refusal string }{
		{"another object reads the scanner's Secret", pod + "    secret: {secretName: harbor-trivy}\n", "still reads the Secret harbor-trivy"},
		{"another object projects the scanner's Secret", pod + "    projected:\n      sources:\n      - secret: {name: harbor-trivy}\n",
			"still reads the Secret harbor-trivy"},
		{"a scanner setting with no name", strings.Replace(components.HarborChart, logLevel, "            - value: \"info\"\n", 1), "with no name"},
		{"a database registry named with its scheme", strings.Replace(components.HarborChart, databases, "https://"+databases, 1), `"https:" is no DNS name`},
		{"a database list ending in a comma", strings.Replace(components.HarborChart, databases, databases+",", 1), `"" is no DNS name`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Contains(t, components.HarborChart, databases, "the chart's database registries")
			require.Contains(t, components.HarborChart, logLevel, "the scanner's log level setting")

			_, _, err := components.HarborScanner(tc.chart)

			assert.ErrorContains(t, err, tc.refusal)
		})
	}
}

// The storage lease nearing its end: a run every six hours writes a key leased for fourteen, so Harbor writes with the
// new key before the old one lapses, even when one run fails.
func TestHarbor_StoresLayersInTheBucketWithAKeyLeasedForFourteenHoursAndReplacedEverySixHours(t *testing.T) {
	in := harborInputs()
	docs := harborDocs(t, in)
	lease, err := components.Lease{Image: testutil.ToolsImage, PlatformURL: snapshotPlatform, Resource: harborLease, Mode: "bucket-lease",
		Env: map[string]string{"LEASE_HOURS": "14", "LEASE_KEY_DIR": snapshotKeyDir}, Mounts: map[string]string{"bucket-key": snapshotKeyDir}}.Container()
	require.NoError(t, err)

	config := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "harbor-registry"), "data", "config.yml").(string)
	assert.Equal(t, map[string]any{"bucket": in.Bucket, "region": in.Region, "regionendpoint": in.Endpoint, "rootdirectory": "/harbor/" + harborSubscription},
		testutil.Field(t, testutil.Documents(t, []byte(config))[0], "storage", "s3"), "Harbor writes its layers under its cluster's prefix")
	registry := testutil.Field(t, testutil.Named(t, docs, "Deployment", "harbor-registry"), "spec", "template", "spec", "containers", "0", "envFrom")
	assert.Contains(t, registry, map[string]any{"secretRef": map[string]any{"name": "harbor-bucket-key"}}, "the registry signs with the leased key")
	cronJob := testutil.Named(t, docs, "CronJob", components.HarborBucketKeyJob)
	assert.Equal(t, components.SnapshotNamespace, testutil.Field(t, cronJob, "metadata", "namespace"), "the Job runs beside the lease's bearer")
	assert.Regexp(t, `^[0-5]?[0-9] \*/6 \* \* \*$`, testutil.Field(t, cronJob, "spec", "schedule"))
	pod := harborPod(t, docs, components.HarborBucketKeyJob)
	assert.Equal(t, testutil.Documents(t, []byte(lease))[0], testutil.Field(t, pod, "initContainers", "0"), "the key is leased through the lease helper")
	assert.Equal(t, map[string]any{"medium": "Memory"}, testutil.Field(t, testutil.Item(t, pod, "bucket-key", "volumes"), "emptyDir"))
}

// harborOnDisk switches Harbor on with no bucket, so it keeps its layers on the cluster's own disks.
func harborOnDisk() components.HarborInputs {
	return components.HarborInputs{Host: harborHost, Pushers: harborPushers, Resource: harborResource}
}

// rendered says whether docs hold a document of kind named name.
func rendered(t *testing.T, docs []map[string]any, kind, name string) bool {
	t.Helper()
	return slices.ContainsFunc(testutil.Kind(docs, kind), func(doc map[string]any) bool { return testutil.Field(t, doc, "metadata", "name") == name })
}

// With a bucket bound, Harbor's render is the golden file and then its Redis as rendered but for two labels, byte for byte.
func TestHarbor_WithABucketBoundRendersTheManifestsOfTheReleaseBefore(t *testing.T) {
	in := harborInputs()
	in.Pushers = harborPushers

	manifests, err := components.HostingServed().Harbor(&in, harborSubscription, testutil.ToolsImage, snapshotPlatform)

	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests Harbor renders")
	redis, err := os.ReadFile("harbor/redis.yaml")
	require.NoError(t, err)
	const server = "\n  name: harbor-redis-ha-server\n  namespace: \"harbor\"\n  labels:\n"
	labels := "    mitstack.dev/subscription: " + harborSubscription + "\n    mitstack.dev/resource: " + harborResource + "\n"
	labelled := strings.Replace(string(redis), "kind: StatefulSet\nmetadata:"+server, "kind: StatefulSet\nmetadata:"+server+labels, 1)
	chart, ends := strings.CutSuffix(string(manifests[0].Bytes), "\n---\n"+labelled)
	require.True(t, ends, "Harbor's manifests end with those of its Redis as rendered but for the labels of its StatefulSet")
	testutil.Golden(t, "testdata/golden/harbor-with-a-bucket.yaml", []byte(chart))
}

// With no bucket bound, Harbor keeps its layers on one local-path volume claim, so one registry copy holds the claim
// and is stopped before its replacement starts, and nothing leases a bucket's key or reaches a bucket's endpoint.
func TestHarbor_WithNoBucketStoresLayersOnALocalPathVolumeClaimAndRendersNoBucketKeyJob(t *testing.T) {
	in := harborOnDisk()

	manifests, err := components.HostingServed().Harbor(&in, harborSubscription, testutil.ToolsImage, snapshotPlatform)

	require.NoError(t, err, "a Harbor with no bucket")
	require.Len(t, manifests, 1, "the manifests Harbor renders")
	docs := testutil.Documents(t, manifests[0].Bytes)
	claim := testutil.Named(t, docs, "PersistentVolumeClaim", "harbor-registry")
	assert.Equal(t, components.HarborNamespace, testutil.Field(t, claim, "metadata", "namespace"))
	assert.Equal(t, "local-path", testutil.Field(t, claim, "spec", "storageClassName"), "the claim's storage class")
	assert.Equal(t, []any{"ReadWriteOnce"}, testutil.Field(t, claim, "spec", "accessModes"), "a local-path volume serves one node")
	assert.Equal(t, "5Gi", testutil.Field(t, claim, "spec", "resources", "requests", "storage"), "the claim's size, as Harbor's database claims")
	registry := testutil.Named(t, docs, "Deployment", "harbor-registry")
	assert.EqualValues(t, 1, testutil.Field(t, registry, "spec", "replicas"), "one registry copy holds the claim")
	assert.Equal(t, "Recreate", testutil.Field(t, registry, "spec", "strategy", "type"), "the old copy lets go of the claim before the new one starts")
	pod := testutil.Field(t, registry, "spec", "template", "spec")
	assert.Equal(t, map[string]any{"claimName": "harbor-registry"}, testutil.Field(t, testutil.Item(t, pod, "registry-data", "volumes"), "persistentVolumeClaim"),
		"the registry's storage volume")
	for _, container := range testutil.Field(t, pod, "containers").([]any) {
		assert.NotContains(t, testutil.Field(t, container, "envFrom"), map[string]any{"secretRef": map[string]any{"name": "harbor-bucket-key"}},
			"%s reads no bucket key", testutil.Field(t, container, "name"))
	}
	config := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "harbor-registry"), "data", "config.yml").(string)
	storage := testutil.Field(t, testutil.Documents(t, []byte(config))[0], "storage").(map[string]any)
	assert.Equal(t, map[string]any{"rootdirectory": "/storage"}, storage["filesystem"], "the registry writes its layers under the claim's mount")
	assert.NotContains(t, storage, "s3", "the registry writes to no bucket")
	assert.Equal(t, "filesystem", testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "harbor-core"), "data", "REGISTRY_STORAGE_PROVIDER_NAME"),
		"the storage Harbor's core reports")
	for _, absent := range [][2]string{{"CronJob", components.HarborBucketKeyJob}, {"Job", components.HarborBucketKeySyncJob},
		{"Secret", "harbor-bucket-key"}, {"ServiceAccount", components.HarborBucketKeyJob}, {"Role", components.HarborBucketKeyJob},
		{"RoleBinding", components.HarborBucketKeyJob}} {
		assert.False(t, rendered(t, docs, absent[0], absent[1]), "Harbor with no bucket renders the %s %s", absent[0], absent[1])
	}
	for _, job := range []string{components.HarborLibraryJob, components.HarborPullAccountSyncJob} {
		assert.True(t, rendered(t, docs, "Job", job), "Harbor with no bucket still runs %s after each sync", job)
	}
	flows := testutil.Named(t, docs, "CiliumClusterwideNetworkPolicy", "mitstack-harbor-flows")
	for _, spec := range testutil.Field(t, flows, "specs").([]any) {
		selector := testutil.Field(t, spec, "endpointSelector", "matchLabels").(map[string]any)
		assert.NotEqual(t, "registry", selector["k8s:component"], "a flow out of the registry: %v", spec)
	}
	assert.NotContains(t, string(manifests[0].Bytes), "kit-placeholder", "the render keeps no placeholder of the chart's bucket")
}

func TestHarbor_WithNoBucketRefusesAChartWhoseRegistryMountsItsStorageElsewhere(t *testing.T) {
	moved := strings.ReplaceAll(components.HarborChart, "mountPath: /storage", "mountPath: /data")
	require.NotEqual(t, components.HarborChart, moved, "the chart mounts the registry's storage at /storage")

	_, err := components.HarborOnDisk(moved)

	assert.ErrorContains(t, err, "/storage", "the refusal names where the registry's configuration stores its layers")
}

func TestHarbor_WithNoBucketRefusesAChartNoneOfWhoseContainersMountsTheRegistrysStorage(t *testing.T) {
	unmounted := strings.ReplaceAll(components.HarborChart, "        - name: registry-data\n          mountPath: /storage\n          subPath: \n", "")
	require.NotEqual(t, components.HarborChart, unmounted, "the chart's containers mount the registry's storage at /storage")
	require.Contains(t, unmounted, "- name: registry-data\n", "the chart keeps the registry's storage volume")

	_, err := components.HarborOnDisk(unmounted)

	assert.ErrorContains(t, err, "no container mounts registry-data at /storage", "the refusal names the mount no container makes")
}

// A fresh build: each sync of Harbor's Application runs the key Job's pod before the registry starts, and once every
// part answers, one Job deletes library and one runs the pull account Job's pod, each pod writing only what is missing.
func TestHarbor_EachSyncLeasesTheKeyBeforeTheRegistryStartsThenDeletesLibraryAndWritesThePullAccountOnceHarborAnswers(t *testing.T) {
	docs := harborDocs(t, harborInputs())
	deleted := "BeforeHookCreation,HookSucceeded"
	afterHealthy := map[string]any{"argocd.argoproj.io/hook": "PostSync", "argocd.argoproj.io/hook-delete-policy": deleted}
	wave := func(kind, name string) any {
		annotations, _ := testutil.Field(t, testutil.Named(t, docs, kind, name), "metadata").(map[string]any)["annotations"].(map[string]any)
		return annotations["argocd.argoproj.io/sync-wave"]
	}

	annotations := map[string]any{}
	for _, job := range testutil.Kind(docs, "Job") {
		annotations[testutil.Field(t, job, "metadata", "name").(string)] = testutil.Field(t, job, "metadata", "annotations")
	}
	assert.Equal(t, map[string]any{components.HarborLibraryJob: afterHealthy, components.HarborPullAccountSyncJob: afterHealthy,
		components.HarborBucketKeySyncJob: map[string]any{"argocd.argoproj.io/hook": "Sync", "argocd.argoproj.io/sync-wave": "-1",
			"argocd.argoproj.io/hook-delete-policy": deleted}}, annotations, "the Jobs each sync runs, the key's in the wave before Harbor's parts")
	for _, needed := range [][2]string{{"Namespace", components.HarborNamespace}, {"Secret", "harbor-bucket-key"},
		{"ServiceAccount", components.HarborBucketKeyJob}, {"Role", components.HarborBucketKeyJob}, {"RoleBinding", components.HarborBucketKeyJob}} {
		assert.Equal(t, "-2", wave(needed[0], needed[1]), "the key Job's %s stands before the Job runs", needed[0])
	}
	assert.Nil(t, wave("Deployment", "harbor-registry"), "the registry starts in wave 0, once the key Job has ended")
	for job, tc := range map[string]struct {
		cronJob, containers string
		only                []any
	}{
		components.HarborBucketKeySyncJob: {components.HarborBucketKeyJob, "initContainers", []any{map[string]any{"name": "LEASE_KEY_SECRET",
			"value": "harbor/harbor-bucket-key"}, map[string]any{"name": "LEASE_KEY_KEEP_HOURS", "value": "8"}}},
		components.HarborPullAccountSyncJob: {components.HarborPullAccountJob, "containers", []any{map[string]any{"name": "MITSTACK_PULL_KEEP_EXISTING", "value": "true"}}},
	} {
		scheduled := testutil.Named(t, docs, "CronJob", tc.cronJob)
		synced := testutil.Named(t, docs, "Job", job)
		container := testutil.Field(t, synced, "spec", "template", "spec", tc.containers, "0").(map[string]any)
		env := container["env"].([]any)
		container["env"] = slices.DeleteFunc(slices.Clone(env), func(e any) bool {
			return slices.ContainsFunc(tc.only, func(o any) bool { return assert.ObjectsAreEqual(o, e) })
		})
		assert.Len(t, container["env"], len(env)-len(tc.only), "%s sets %v", job, tc.only)
		assert.Equal(t, testutil.Field(t, scheduled, "metadata", "namespace"), testutil.Field(t, synced, "metadata", "namespace"), job)
		assert.Equal(t, testutil.Field(t, scheduled, "spec", "jobTemplate", "spec"), testutil.Field(t, synced, "spec"), "%s runs %s's pod", job, tc.cronJob)
	}
	library := harborPod(t, docs, components.HarborLibraryJob)
	assert.Equal(t, components.HarborNamespace, testutil.Field(t, testutil.Named(t, docs, "Job", components.HarborLibraryJob), "metadata", "namespace"))
	assert.Equal(t, false, testutil.Field(t, library, "automountServiceAccountToken"), "deleting library calls Harbor alone")
}

// A sync, then the scheduled runs: a sync keeps only a key with more hours left than the run period plus two, a fresh
// key outlives one failed run by two hours, and a newly leased key is never one a sync replaces.
func TestHarbor_ASyncKeepsOnlyAKeyThatOutlivesTheNextScheduledRunByTwoHoursAndAKeyOutlivesOneFailedRun(t *testing.T) {
	docs := harborDocs(t, harborInputs())
	hours := func(text string) int {
		n, err := strconv.Atoi(strings.TrimPrefix(text, "*/"))
		require.NoError(t, err)
		return n
	}
	env := testutil.ContainerEnv(t, testutil.Field(t, harborPod(t, docs, components.HarborBucketKeySyncJob), "initContainers", "0"))
	period := hours(strings.Fields(testutil.Field(t, testutil.Named(t, docs, "CronJob", components.HarborBucketKeyJob), "spec", "schedule").(string))[1])

	keep, leased := hours(env["LEASE_KEY_KEEP_HOURS"]), hours(env["LEASE_HOURS"])
	assert.GreaterOrEqual(t, keep-period, 2, "the hours a kept key has left, at least, when the next scheduled run starts")
	assert.GreaterOrEqual(t, leased-2*period, 2, "the hours a fresh key has left when the run after one failed run starts")
	assert.Greater(t, leased, keep, "a sync keeps a key just leased")
	assert.Less(t, leased, 24, "the platform refuses a lease whose expiry lies more than a day ahead")
}

// No setting keeps Harbor from creating library public, so the only project anyone may create is the admin's, and the
// settings read only from Harbor's environment refuse every change through its API.
func TestHarbor_OnlyHarborsAdminMayCreateAProjectAndItsSettingsTakeNoChange(t *testing.T) {
	docs := harborDocs(t, harborInputs())

	core := testutil.Field(t, testutil.Named(t, docs, "Deployment", "harbor-core"), "spec", "template", "spec", "containers", "0")
	overwrite := testutil.ContainerEnv(t, core)["CONFIG_OVERWRITE_JSON"]
	require.NotEmpty(t, overwrite, "Harbor's core reads its settings from its environment")
	var settings map[string]any
	require.NoError(t, json.Unmarshal([]byte(overwrite), &settings))
	assert.Equal(t, map[string]any{"project_creation_restriction": "adminonly"}, settings)
}

// The cluster's configuration names each lease source, so the snapshots and Harbor may share a bucket's source or not.
func TestHarbor_TheSnapshotsAndHarborEachLeaseFromTheSourceItNamesWhetherTheSameOrAnother(t *testing.T) {
	for _, tc := range []struct{ name, harborSource string }{{"the same source", snapshotKeyLease}, {"another source", harborLease}} {
		t.Run(tc.name, func(t *testing.T) {
			in := harborInputs()
			in.LeaseResource = tc.harborSource

			snapshots, harbor := snapshotDocs(t, components.HostingServed(), snapshotTarget(t)), harborDocs(t, in)

			leased := func(pod map[string]any) string {
				return testutil.ContainerEnv(t, testutil.Field(t, pod, "initContainers", "0"))["LEASE_RESOURCE"]
			}
			assert.Equal(t, snapshotKeyLease, leased(snapshotPod(t, snapshots, components.EtcdSnapshotJob)))
			assert.Equal(t, tc.harborSource, leased(harborPod(t, harbor, components.HarborBucketKeyJob)))
		})
	}
}

func TestHarbor_RefusesInputsItCannotRunWith(t *testing.T) {
	for _, tc := range []struct {
		name         string
		set          components.Set
		change       func(*components.HarborInputs)
		subscription string
		image        string
		says         string
	}{
		{name: "a host that is no DNS name", change: func(in *components.HarborInputs) { in.Host = "registry example.com" }, says: "host"},
		{name: "a host with a port", change: func(in *components.HarborInputs) { in.Host = harborHost + ":8443" }, says: "host"},
		{name: "a bucket name S3 does not take", change: func(in *components.HarborInputs) { in.Bucket = "Registry_Layers" }, says: "bucket"},
		{name: "an endpoint over plain HTTP", change: func(in *components.HarborInputs) { in.Endpoint = "http://s3.storage.example.com" }, says: "endpoint"},
		{name: "no source to lease the bucket's key from", change: func(in *components.HarborInputs) { in.LeaseResource = "" }, says: "lease"},
		{name: "a bucket with no region or endpoint", change: func(in *components.HarborInputs) { in.Region, in.Endpoint = "", "" }, says: "region"},
		{name: "a source to lease a key from and no bucket", change: func(in *components.HarborInputs) {
			in.Bucket, in.Region, in.Endpoint = "", "", ""
		}, says: "bucket"},
		{name: "a subscription no prefix can hold", subscription: "cluster/../other", says: "subscription"},
		{name: "no resource its Jobs are part of", change: func(in *components.HarborInputs) { in.Resource = "" }, says: "resource"},
		{name: "a tools image that is not named by digest", image: "ghcr.io/mitstack-eu/talos-tools:v0.1.0", says: "tools image"},
		{name: "a set without the ingress and certificates Harbor is served through", set: components.Default(), says: "hosting"},
		{name: "a pushing repository named by its name rather than GitHub's id", change: func(in *components.HarborInputs) {
			in.Pushers = []components.HarborPusher{{Repository: "shop/web", Project: "shop"}}
		}, says: "repository"},
		{name: "a project name Harbor refuses", change: func(in *components.HarborInputs) {
			in.Pushers = []components.HarborPusher{{Repository: "123456789", Project: "Shop Images"}}
		}, says: "project"},
		{name: "a repository listed twice", change: func(in *components.HarborInputs) {
			in.Pushers = []components.HarborPusher{{Repository: "123456789", Project: "shop"}, {Repository: "123456789", Project: "tools"}}
		}, says: "twice"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in, set := harborInputs(), tc.set
			if set.Served == nil {
				set = components.HostingServed()
			}
			if tc.change != nil {
				tc.change(&in)
			}

			_, err := set.Harbor(&in, cmp.Or(tc.subscription, harborSubscription), cmp.Or(tc.image, testutil.ToolsImage), snapshotPlatform)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.says)
		})
	}
}

// Harbor's address joins the registries every cluster admits, with or without runners, and must be a DNS name.
func TestHarbor_ASetWithHarborOnAdmitsAnImageUnderHarborsAddressAndRefusesAnotherHostNamingTheListedRegistries(t *testing.T) {
	_, err := components.Default().WithHarborRegistry("registry.example.com', 'docker.io")
	require.ErrorContains(t, err, "no DNS name")
	const digest = "@sha256:0000000000000000000000000000000000000000000000000000000000000000"
	pod := func(image string) map[string]any {
		return map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "image": image}}}}
	}
	namespace := map[string]any{"metadata": map[string]any{"name": "app-shop"}}
	for name, base := range map[string]components.Set{"a set without runners": components.Default(), "a set with runners": components.Default().WithRunnerServices()} {
		t.Run(name, func(t *testing.T) {
			set, err := base.WithHarborRegistry(harborHost)

			require.NoError(t, err)
			policies := testutil.Documents(t, testutil.Manifest(t, "mitstack-restrict-image-registries", set.Inline).Bytes)
			require.Len(t, policies, 2, "the pod policy and its twin for an added ephemeral container")
			for _, policy := range policies {
				name := testutil.Field(t, policy, "metadata", "name")
				for image, admitted := range map[string]bool{
					harborHost + "/shop/api" + digest:               true,
					"ghcr.io/mitstack-eu/app" + digest:              true,
					"registry.other.example/shop/api" + digest:      false,
					harborHost + ".other.example/shop/api" + digest: false,
					"docker.io/library/busybox:1.37.0" + digest:     false,
				} {
					assert.Equal(t, admitted, testutil.Admits(t, policy, pod(image), namespace), "%s admitting %s", name, image)
				}
				message := testutil.Field(t, policy, "spec", "validations", "0", "message").(string)
				assert.Contains(t, message, harborHost+"/", "the refusal of %s names Harbor's address", name)
				assert.Contains(t, message, "ghcr.io/mitstack-eu/", "the refusal of %s names every cluster's registry", name)
			}
		})
	}
}

// Only a labelled namespace gets the copy, and only the store's account and Kyverno's login reader may read the original.
func TestHarbor_CopiesThePullSecretIntoEachNamespaceLabelledToPullFromHarborAndGrantsReadingItAlone(t *testing.T) {
	docs := harborDocs(t, harborInputs())
	selector := map[string]any{"matchLabels": map[string]any{components.HarborPullLabel: "true"}}

	copies := testutil.Kind(docs, "ClusterExternalSecret")
	require.Len(t, copies, 1, "one copy for every labelled namespace")
	spec := testutil.Field(t, copies[0], "spec", "externalSecretSpec")
	assert.Equal(t, []any{selector}, testutil.Field(t, copies[0], "spec", "namespaceSelectors"), "the namespaces the copy reaches")
	assert.Equal(t, []any{components.HarborPullSecret, "kubernetes.io/dockerconfigjson", components.HarborPullSecret, ".dockerconfigjson"}, []any{
		testutil.Field(t, spec, "target", "name"), testutil.Field(t, spec, "target", "template", "type"),
		testutil.Field(t, spec, "data", "0", "remoteRef", "key"), testutil.Field(t, spec, "data", "0", "remoteRef", "property")},
		"the Secret each namespace gets and what it is copied from")
	store := testutil.Named(t, docs, "ClusterSecretStore", testutil.Field(t, spec, "secretStoreRef", "name").(string))
	assert.Equal(t, []any{map[string]any{"namespaceSelector": selector}}, testutil.Field(t, store, "spec", "conditions"),
		"only a labelled namespace may read through the store")
	provider := testutil.Field(t, store, "spec", "provider", "kubernetes")
	reader := testutil.Field(t, provider, "auth", "serviceAccount").(map[string]any)
	assert.Equal(t, []any{components.HarborNamespace, components.HarborNamespace}, []any{testutil.Field(t, provider, "remoteNamespace"), reader["namespace"]},
		"the store reads Harbor's namespace as an account of it")
	binding := testutil.Named(t, docs, "RoleBinding", reader["name"].(string))
	assert.Equal(t, []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"}, "resourceNames": []any{components.HarborPullSecret},
		"verbs": []any{"get"}}}, testutil.Field(t, testutil.Named(t, docs, "Role", testutil.Field(t, binding, "roleRef", "name").(string)), "rules"),
		"the reader gets the pull Secret alone")
	assert.ElementsMatch(t, []any{
		map[string]any{"kind": "ServiceAccount", "namespace": components.HarborNamespace, "name": reader["name"]},
		map[string]any{"kind": "ServiceAccount", "namespace": components.SignatureLoginNamespace, "name": components.SignatureLoginReader},
	}, testutil.Field(t, binding, "subjects"), "the accounts that read the pull Secret")
}

type harborProject struct {
	name         string
	public       bool
	autoScan     bool
	repositories int
}

type harborRobot struct {
	ID        int    `json:"id"`
	Name      string `json:"name"`
	ExpiresAt int64  `json:"expires_at"`
	secret    string
}

// fakeHarbor serves the part of Harbor's API and registry the Jobs call, knowing the admin by its password and a robot
// by its secret, and handing each a token that names it.
type fakeHarbor struct {
	mu             sync.Mutex
	projects       map[int]*harborProject
	robots         []harborRobot
	robotsMade     int
	robotRequest   map[string]any
	blobs          map[string][]byte
	manifests      map[string][]byte
	pulledBy       []string
	anonymousPulls bool
	// engineConfig is what OpenBao's Harbor engine holds at harbor/config, writeAnswer has a write of it answered with
	// that status, which leaves it unwritten unless a proxy's 502 lost the answer, refuseRead has OpenBao refuse reading
	// it, engineStopped has it answer as for an engine it could not start, noSecret has Harbor answer a new robot without
	// its secret, refuseRobots has Harbor refuse listing robots, revoked records the engine account Job's token revoked,
	// and openBaoCalls counts the calls OpenBao took.
	engineConfig  map[string]string
	writeAnswer   int
	engineStopped bool
	refuseRead    bool
	noSecret      bool
	refuseRobots  bool
	revoked       bool
	openBaoCalls  int
	// updated names each project an update request wrote, in order.
	updated []string
}

func newFakeHarbor() *fakeHarbor {
	return &fakeHarbor{projects: map[int]*harborProject{}, blobs: map[string][]byte{}, manifests: map[string][]byte{}}
}

func (h *fakeHarbor) identity(r *http.Request) string {
	user, password, ok := r.BasicAuth()
	if ok && user == "admin" && password == harborAdmin {
		return "admin"
	}
	for _, robot := range h.robots {
		if ok && robot.Name == user && robot.secret == password {
			return robot.Name
		}
	}
	return "anonymous"
}

func (h *fakeHarbor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	route := r.Method + " " + r.URL.Path
	id, _ := strconv.Atoi(r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:])
	switch {
	case strings.HasPrefix(r.URL.Path, "/v1/"):
		h.openBao(w, r, body)
	case route == "GET /service/token":
		_ = json.NewEncoder(w).Encode(map[string]string{"token": h.identity(r)})
	case strings.HasPrefix(r.URL.Path, "/v2/"):
		h.registry(w, r, body)
	case h.identity(r) != "admin":
		w.WriteHeader(http.StatusUnauthorized)
	case route == "GET /api/v2.0/projects":
		// Harbor matches name as a substring and answers a page of at most page_size projects, ten unless asked otherwise.
		q := r.URL.Query()
		list := []map[string]any{}
		for _, id := range slices.Sorted(maps.Keys(h.projects)) {
			if p := h.projects[id]; (p.public || q.Get("public") != "true") && strings.Contains(p.name, q.Get("name")) {
				list = append(list, map[string]any{"project_id": id, "name": p.name})
			}
		}
		page, _ := strconv.Atoi(cmp.Or(q.Get("page"), "1"))
		size, _ := strconv.Atoi(cmp.Or(q.Get("page_size"), "10"))
		_ = json.NewEncoder(w).Encode(list[min((page-1)*size, len(list)):min(page*size, len(list))])
	case route == "HEAD /api/v2.0/projects":
		w.WriteHeader(cmp.Or(h.projectStatus(r.URL.Query().Get("project_name")), http.StatusOK))
	case route == "POST /api/v2.0/projects":
		var p struct {
			Name     string            `json:"project_name"`
			Metadata map[string]string `json:"metadata"`
		}
		_ = json.Unmarshal(body, &p)
		if h.projectStatus(p.Name) == 0 {
			w.WriteHeader(http.StatusConflict)
			return
		}
		h.projects[len(h.projects)+1] = &harborProject{name: p.Name, public: p.Metadata["public"] == "true", autoScan: p.Metadata["auto_scan"] == "true"}
		w.WriteHeader(http.StatusCreated)
	case strings.HasPrefix(route, "GET /api/v2.0/projects/") && h.project(r) != nil:
		p := h.project(r)
		metadata := map[string]string{"public": strconv.FormatBool(p.public)}
		if p.autoScan {
			metadata["auto_scan"] = "true"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"name": p.name, "metadata": metadata})
	case strings.HasPrefix(route, "PUT /api/v2.0/projects/") && h.project(r) != nil:
		// Harbor keeps each metadata key an update leaves out.
		var p struct{ Metadata map[string]string }
		_ = json.Unmarshal(body, &p)
		h.updated = append(h.updated, h.project(r).name)
		if public, ok := p.Metadata["public"]; ok {
			h.project(r).public = public == "true"
		}
		if autoScan, ok := p.Metadata["auto_scan"]; ok {
			h.project(r).autoScan = autoScan == "true"
		}
	case strings.HasPrefix(route, "DELETE /api/v2.0/projects/") && r.Header.Get("X-Is-Resource-Name") == "true":
		w.WriteHeader(h.deleteProject(path.Base(r.URL.Path)))
	case route == "GET /api/v2.0/robots" && h.refuseRobots:
		w.WriteHeader(http.StatusServiceUnavailable)
	case route == "GET /api/v2.0/robots":
		// Harbor answers a page of at most page_size robots, ten unless asked otherwise.
		page, _ := strconv.Atoi(cmp.Or(r.URL.Query().Get("page"), "1"))
		size, _ := strconv.Atoi(cmp.Or(r.URL.Query().Get("page_size"), "10"))
		_ = json.NewEncoder(w).Encode(h.robots[min((page-1)*size, len(h.robots)):min(page*size, len(h.robots))])
	case route == "POST /api/v2.0/robots":
		_ = json.Unmarshal(body, &h.robotRequest)
		// Harbor gives no robot the id of one it deleted.
		h.robotsMade++
		robot := harborRobot{ID: 100 + h.robotsMade, Name: "robot$" + h.robotRequest["name"].(string), ExpiresAt: time.Now().Add(day).Unix()}
		robot.secret = "RobotSecret" + strconv.Itoa(robot.ID)
		h.robots = append(h.robots, robot)
		w.WriteHeader(http.StatusCreated)
		answer := map[string]any{"id": robot.ID, "name": robot.Name, "secret": robot.secret, "expires_at": robot.ExpiresAt}
		if h.noSecret {
			delete(answer, "secret")
		}
		_ = json.NewEncoder(w).Encode(answer)
	case strings.HasPrefix(route, "DELETE /api/v2.0/robots/"):
		held := len(h.robots)
		h.robots = slices.DeleteFunc(h.robots, func(robot harborRobot) bool { return robot.ID == id })
		if len(h.robots) == held {
			w.WriteHeader(http.StatusNotFound)
		}
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// openBao answers the engine account Job's calls as OpenBao does, issuing its token to the engine's login role alone.
func (h *fakeHarbor) openBao(w http.ResponseWriter, r *http.Request, body []byte) {
	const token = "s.engine-account-token"
	h.openBaoCalls++
	route := r.Method + " " + strings.TrimPrefix(r.URL.Path, "/v1/")
	var login struct{ Role, JWT string }
	switch {
	case route == "POST auth/kubernetes/login" && json.Unmarshal(body, &login) == nil && login.Role == components.HarborEngineRole && login.JWT == harborJWT:
		_ = json.NewEncoder(w).Encode(map[string]any{"auth": map[string]string{"client_token": token}})
	case r.Header.Get("X-Vault-Token") != token || h.revoked || (route == "GET harbor/config" && h.refuseRead):
		w.WriteHeader(http.StatusForbidden)
	case strings.HasSuffix(route, " harbor/config") && h.engineStopped:
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"errors":["no handler for route \"harbor/config\". route entry found, but backend is nil."]}`)
	case route == "GET harbor/config" && h.engineConfig != nil:
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{"url": h.engineConfig["url"], "username": h.engineConfig["username"]}})
	case route == "POST harbor/config":
		// Unmarshalling over the held account keeps its password when the write names none, as the engine does.
		written, answer := maps.Clone(h.engineConfig), h.writeAnswer
		_ = json.Unmarshal(body, &written)
		if answer == 0 && !slices.ContainsFunc(h.robots, func(robot harborRobot) bool {
			return robot.Name == written["username"] && robot.secret == written["password"]
		}) {
			answer = http.StatusBadRequest
		}
		if answer == 0 || answer == http.StatusBadGateway {
			h.engineConfig = written
		}
		if answer != 0 {
			w.WriteHeader(answer)
			_, _ = io.WriteString(w, `{"errors":["the reason of the `+http.StatusText(answer)+`"]}`)
		}
	case route == "POST auth/token/revoke-self":
		h.revoked = true
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// project is the project the request's path names, by its name when the request says so and else by its id.
func (h *fakeHarbor) project(r *http.Request) *harborProject {
	ref := path.Base(r.URL.Path)
	if r.Header.Get("X-Is-Resource-Name") != "true" {
		id, _ := strconv.Atoi(ref)
		return h.projects[id]
	}
	for _, p := range h.projects {
		if p.name == ref {
			return p
		}
	}
	return nil
}

// projectStatus is 0 when a project of that name exists, and 404 otherwise.
func (h *fakeHarbor) projectStatus(name string) int {
	for _, p := range h.projects {
		if p.name == name {
			return 0
		}
	}
	return http.StatusNotFound
}

// deleteProject answers as Harbor does: a project holding repositories stays, and a name no project has is not found.
func (h *fakeHarbor) deleteProject(name string) int {
	for id, p := range h.projects {
		if p.name != name {
			continue
		}
		if p.repositories > 0 {
			return http.StatusPreconditionFailed
		}
		delete(h.projects, id)
		return http.StatusOK
	}
	return http.StatusNotFound
}

func (h *fakeHarbor) registry(w http.ResponseWriter, r *http.Request, body []byte) {
	who := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	rest := strings.TrimPrefix(r.URL.Path, "/v2/")
	kind, repo, ref := "manifests", "", ""
	var found bool
	if repo, ref, found = strings.Cut(rest, "/manifests/"); !found {
		kind = "blobs"
		repo, ref, _ = strings.Cut(rest, "/blobs/")
	}
	write := r.Method == http.MethodPost || r.Method == http.MethodPut
	if (write && who != "admin") || (!write && who == "anonymous" && !h.anonymousPulls) || repo != harborCheckRepo {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch {
	case kind == "blobs" && r.Method == http.MethodPost:
		w.Header().Set("Location", "/v2/"+repo+"/blobs/uploads/upload-"+strconv.Itoa(len(h.blobs)))
		w.WriteHeader(http.StatusAccepted)
	case kind == "blobs" && r.Method == http.MethodPut:
		if digest := r.URL.Query().Get("digest"); digest == sha256Digest(body) {
			h.blobs[digest] = body
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	case kind == "blobs" && h.blobs[ref] != nil:
		_, _ = w.Write(h.blobs[ref])
	case kind == "manifests" && r.Method == http.MethodPut:
		h.manifests[ref] = body
		w.Header().Set("Docker-Content-Digest", sha256Digest(body))
		w.WriteHeader(http.StatusCreated)
	case kind == "manifests" && h.manifests[ref] != nil:
		h.pulledBy = append(h.pulledBy, who)
		_, _ = w.Write(h.manifests[ref])
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func sha256Digest(b []byte) string {
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// harborRun is one run of a Harbor Job's script, with the files its pod mounts in dir.
type harborRun struct {
	tools *testutil.Tools
	// api is the address the run reached Harbor at.
	api string
	dir string
	out string
	err error
}

// runHarborJob runs the script of job's container against harbor, with the admin's password, robot's pull config and a
// leased key mounted, kubectl writing what it is handed on stdin to applied.json and finding each object the file live
// names by kind and name, and each of setup changing those files first.
func runHarborJob(t *testing.T, job string, harbor *fakeHarbor, robot harborRobot, setup ...func(dir string)) harborRun {
	t.Helper()
	in := harborInputs()
	in.Pushers = harborPushers
	return runHarborJobWith(t, in, job, harbor, robot, setup...)
}

// runHarborJobWith is runHarborJob on the Jobs Harbor renders for in.
func runHarborJobWith(t *testing.T, in components.HarborInputs, job string, harbor *fakeHarbor, robot harborRobot, setup ...func(dir string)) harborRun {
	t.Helper()
	server := httptest.NewTLSServer(harbor)
	t.Cleanup(server.Close)
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	container := testutil.Field(t, harborPod(t, harborDocs(t, in), job), "containers", "0")
	run := harborRun{api: server.URL, dir: t.TempDir()}
	pull, err := json.Marshal(map[string]any{"auths": map[string]any{address.Host: map[string]string{
		"auth": base64.StdEncoding.EncodeToString([]byte(robot.Name + ":" + robot.secret))}}})
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(filepath.Join(run.dir, "bucket-key"), 0o700))
	for name, content := range map[string]string{"ca.crt": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})),
		"admin": harborAdmin, "pull.json": string(pull), "bucket-key/accessKey": snapshotAccessKey, "bucket-key/secretKey": snapshotSecretKey,
		"bucket-key/expiresAt": harborKeyExpiry, "jwt": harborJWT} {
		require.NoError(t, os.WriteFile(filepath.Join(run.dir, name), []byte(content), 0o600))
	}
	for _, change := range setup {
		change(run.dir)
	}
	run.tools = testutil.NewTools(t, map[string]string{"kubectl": `[[ $3 != get ]] || { grep -sx "$4/$5" "` + run.dir + `/live" || true; exit 0; }
[[ "$*" != *" -f -"* && "$*" != *--patch-file* ]] || cat > "` + run.dir + `/applied.json"`})
	env := []string{"TMPDIR=" + run.dir, "CURL_CA_BUNDLE=" + filepath.Join(run.dir, "ca.crt"), "HARBOR_API=" + server.URL,
		"HARBOR_ADMIN_PASSWORD_FILE=" + filepath.Join(run.dir, "admin"), "MITSTACK_PULL_CONFIG=" + filepath.Join(run.dir, "pull.json"),
		"MITSTACK_TERMINATION_LOG=" + filepath.Join(run.dir, "termination-log"), "MITSTACK_BUCKET_KEY_DIR=" + filepath.Join(run.dir, "bucket-key"),
		"MITSTACK_OPENBAO_ADDR=" + server.URL, "MITSTACK_OPENBAO_CA=" + filepath.Join(run.dir, "ca.crt"), "MITSTACK_OPENBAO_JWT_FILE=" + filepath.Join(run.dir, "jwt")}
	// The check reaches Harbor at its host, where the pull account only names it.
	if job == components.HarborCheckJob {
		env = append(env, "MITSTACK_REGISTRY_HOST="+address.Host)
	}

	run.out, run.err = run.tools.RunContainer(t, container, env...)
	return run
}

func (run harborRun) applied(t *testing.T) map[string]any {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(run.dir, "applied.json"))
	require.NoError(t, err, "the Job wrote nothing through kubectl")
	var applied map[string]any
	require.NoError(t, json.Unmarshal(data, &applied))
	return applied
}

// liveObjects makes kubectl find each object, named as its kind and name.
func liveObjects(objects ...string) func(dir string) {
	return func(dir string) {
		_ = os.WriteFile(filepath.Join(dir, "live"), []byte(strings.Join(objects, "\n")+"\n"), 0o600)
	}
}

func TestHarborBucketKey_HandsTheLeasedKeyAndItsExpiryToTheRegistryAndRestartsItWithTheKeyOnNoCommandLine(t *testing.T) {
	run := runHarborJob(t, components.HarborBucketKeyJob, newFakeHarbor(), harborRobot{}, liveObjects("deployment/harbor-registry"))

	require.NoError(t, run.err, run.out)
	assert.Equal(t, map[string]any{"metadata": map[string]any{"annotations": map[string]any{"mitstack.dev/lease-expires-at": harborKeyExpiry}},
		"data": map[string]any{
			"REGISTRY_STORAGE_S3_ACCESSKEY": base64.StdEncoding.EncodeToString([]byte(snapshotAccessKey)),
			"REGISTRY_STORAGE_S3_SECRETKEY": base64.StdEncoding.EncodeToString([]byte(snapshotSecretKey)),
		}}, run.applied(t))
	assert.Equal(t, []string{"kubectl -n harbor patch secret harbor-bucket-key --type merge --patch-file /dev/stdin",
		"kubectl -n harbor get deployment harbor-registry --ignore-not-found -o name",
		"kubectl -n harbor rollout restart deployment/harbor-registry"}, run.tools.Calls(t))
}

// A sync's key Job runs before the registry exists, and a later one finds the key lasting and leases none.
func TestHarborBucketKey_LeavesTheRegistryAloneWhenItIsNotYetDeployedOrTheLeaseWroteNoKey(t *testing.T) {
	noKey := func(dir string) {
		for _, file := range []string{"accessKey", "secretKey", "expiresAt"} {
			_ = os.Remove(filepath.Join(dir, "bucket-key", file))
		}
	}
	for _, tc := range []struct {
		name  string
		setup func(string)
		calls []string
		says  string
	}{
		{"a first sync, before the registry is deployed", liveObjects(), []string{
			"kubectl -n harbor patch secret harbor-bucket-key --type merge --patch-file /dev/stdin",
			"kubectl -n harbor get deployment harbor-registry --ignore-not-found -o name"}, "the registry starts on the newly leased key"},
		{"a sync whose lease found the key lasting", noKey, nil, "the registry keeps the key it has"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := runHarborJob(t, components.HarborBucketKeySyncJob, newFakeHarbor(), harborRobot{}, tc.setup)

			require.NoError(t, run.err, run.out)
			assert.Equal(t, tc.calls, run.tools.Calls(t))
			assert.Contains(t, run.out, tc.says)
		})
	}
}

func TestHarborLibrary_DeletesTheProjectHarborCreatesPublicAtItsFirstStart(t *testing.T) {
	for _, tc := range []struct {
		name     string
		projects map[int]*harborProject
		left     []string
		says     string
		refused  bool
	}{
		{name: "a fresh Harbor holding library, public and empty", projects: map[int]*harborProject{1: {name: "library", public: true},
			2: {name: "apps"}}, left: []string{"apps"}, says: "deleted the project library"},
		{name: "a Harbor a sync before already rid of library", projects: map[int]*harborProject{2: {name: "apps"}}, left: []string{"apps"},
			says: "holds no project library"},
		{name: "a library someone pushed an image to", projects: map[int]*harborProject{1: {name: "library", public: true, repositories: 1}},
			left: []string{"library"}, says: "library holds repositories", refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harbor := newFakeHarbor()
			harbor.projects = tc.projects

			run := runHarborJob(t, components.HarborLibraryJob, harbor, harborRobot{})

			if tc.refused {
				require.Error(t, run.err, run.out)
			} else {
				require.NoError(t, run.err, run.out)
			}
			assert.Contains(t, run.out, tc.says)
			var left []string
			for _, p := range harbor.projects {
				left = append(left, p.name)
			}
			assert.ElementsMatch(t, tc.left, left, "the projects Harbor holds after the Job")
		})
	}
}

// A sync writes a pull account only where none was written, so it neither replaces nor multiplies the accounts.
func TestHarborPullAccount_ASyncCreatesAPullAccountOnlyWhileItsSecretIsMissing(t *testing.T) {
	for _, tc := range []struct {
		name, live string
		robots     int
	}{{"a fresh Harbor", "", 1}, {"a Harbor whose pull account a run has written", "secret/harbor-pull-account", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			harbor := newFakeHarbor()

			run := runHarborJob(t, components.HarborPullAccountSyncJob, harbor, harborRobot{}, liveObjects(tc.live))

			require.NoError(t, run.err, run.out)
			assert.Len(t, harbor.robots, tc.robots, "the pull accounts Harbor holds after the sync")
		})
	}
}

func TestHarborPullAccount_ReplacesThePullAccountTwiceADayWithOneLivingADay(t *testing.T) {
	harbor := newFakeHarbor()
	past, future := time.Now().Add(-time.Hour).Unix(), time.Now().Add(time.Hour).Unix()
	harbor.robots = []harborRobot{{ID: 7, Name: "robot$mitstack-pull-20260101000000", ExpiresAt: past},
		{ID: 8, Name: "robot$mitstack-pull-20260101120000", ExpiresAt: future}, {ID: 9, Name: "robot$someone-else", ExpiresAt: past}}

	run := runHarborJob(t, components.HarborPullAccountJob, harbor, harborRobot{})

	require.NoError(t, run.err, run.out)
	assert.Regexp(t, `^[0-5]?[0-9] ([0-9]|1[01]),(1[2-9]|2[0-3]) \* \* \*$`,
		testutil.Field(t, testutil.Named(t, harborDocs(t, harborInputs()), "CronJob", components.HarborPullAccountJob), "spec", "schedule"))
	assert.Equal(t, map[string]any{"level": "system", "duration": 1.0, "permissions": []any{map[string]any{"kind": "project", "namespace": "*",
		"access": []any{map[string]any{"resource": "repository", "action": "pull"}}}}},
		map[string]any{"level": harbor.robotRequest["level"], "duration": harbor.robotRequest["duration"], "permissions": harbor.robotRequest["permissions"]})
	created := harbor.robots[len(harbor.robots)-1]
	var names []string
	for _, robot := range harbor.robots {
		names = append(names, robot.Name)
	}
	assert.Equal(t, []string{"robot$mitstack-pull-20260101120000", "robot$someone-else", created.Name}, names, "only the expired pull account goes")
	secret := run.applied(t)
	assert.Equal(t, []any{"Secret", "kubernetes.io/dockerconfigjson", "harbor-pull-account", "harbor"}, []any{secret["kind"], secret["type"],
		testutil.Field(t, secret, "metadata", "name"), testutil.Field(t, secret, "metadata", "namespace")})
	config, err := base64.StdEncoding.DecodeString(testutil.Field(t, secret, "data", ".dockerconfigjson").(string))
	require.NoError(t, err)
	assert.JSONEq(t, `{"auths":{"`+harborHost+`":{"auth":"`+base64.StdEncoding.EncodeToString([]byte(created.Name+":"+created.secret))+`"}}}`, string(config))
}

func TestHarborCheck_PushesAnImageBuiltFromNothingPullsItBackWithThePullAccountAndReportsItsDigest(t *testing.T) {
	harbor := newFakeHarbor()
	robot := harborRobot{ID: 8, Name: "robot$mitstack-pull-20260101120000", ExpiresAt: time.Now().Add(day).Unix(), secret: "RobotSecret8"}
	harbor.robots = []harborRobot{robot}

	run := runHarborJob(t, components.HarborCheckJob, harbor, robot)

	require.NoError(t, run.err, run.out)
	require.Contains(t, harbor.manifests, "check", "the check pushed no image")
	var manifest struct {
		Config struct{ Digest string }
		Layers []struct{ Digest string }
	}
	require.NoError(t, json.Unmarshal(harbor.manifests["check"], &manifest))
	require.Len(t, manifest.Layers, 1)
	assert.Equal(t, make([]byte, 1024), harbor.blobs[manifest.Layers[0].Digest], "the one layer is an empty tar archive")
	assert.Contains(t, harbor.blobs, manifest.Config.Digest)
	assert.Equal(t, []any{"mitstack-check", false}, []any{harbor.projects[1].name, harbor.projects[1].public})
	assert.Contains(t, harbor.pulledBy, robot.Name, "the pull account pulled the image back")
	report, err := os.ReadFile(filepath.Join(run.dir, "termination-log"))
	require.NoError(t, err)
	assert.Equal(t, sha256Digest(harbor.manifests["check"]), strings.TrimSpace(string(report)), "the check reports the digest it pushed")
}

func TestHarborCheck_FailsWhenHarborServesAnAnonymousPull(t *testing.T) {
	harbor := newFakeHarbor()
	robot := harborRobot{ID: 8, Name: "robot$mitstack-pull-20260101120000", ExpiresAt: time.Now().Add(day).Unix(), secret: "RobotSecret8"}
	harbor.robots, harbor.anonymousPulls = []harborRobot{robot}, true

	run := runHarborJob(t, components.HarborCheckJob, harbor, robot)

	require.Error(t, run.err, run.out)
	assert.Contains(t, run.out, "anonymous pull")
}

// A public project serves anonymous pulls, so the check reports it as a failure rather than any Job quietly undoing it.
func TestHarborCheck_FailsNamingAProjectThatReadsPublic(t *testing.T) {
	harbor := newFakeHarbor()
	robot := harborRobot{ID: 8, Name: "robot$mitstack-pull-20260101120000", ExpiresAt: time.Now().Add(day).Unix(), secret: "RobotSecret8"}
	harbor.robots = []harborRobot{robot}
	harbor.projects[1] = &harborProject{name: "apps", public: true}

	run := runHarborJob(t, components.HarborCheckJob, harbor, robot)

	require.Error(t, run.err, run.out)
	assert.Contains(t, run.out, "public project apps")
	assert.True(t, harbor.projects[1].public, "the check changes no project")
}

func harborPushingDocs(t *testing.T) []map[string]any {
	t.Helper()
	in := harborInputs()
	in.Pushers = harborPushers
	return harborDocs(t, in)
}

// A listed repository's run reaches OpenBao at Harbor's host on three paths alone, through Traefik to the active
// member over TLS checked against the cluster's CA, and OpenBao reaches GitHub's issuer and Harbor's core.
func TestHarbor_AListedRepositoryReachesOnlyOpenBaosLoginCredsAndRevokePathsAtHarborsHost(t *testing.T) {
	docs := harborPushingDocs(t)
	openBao := testutil.Documents(t, testutil.Manifest(t, "openbao", components.HostingServed().Served).Bytes)
	pods := map[string]testutil.CiliumEndpoint{
		"openbao":     testutil.Endpoint("openbao", nil, map[string]string{"app.kubernetes.io/name": "openbao"}),
		"traefik":     testutil.Endpoint("traefik", nil, map[string]string{"app.kubernetes.io/name": "traefik"}),
		"harbor core": testutil.Endpoint(components.HarborNamespace, nil, map[string]string{"component": "core"}),
		"the engine account Job": testutil.Endpoint(components.HarborNamespace, nil,
			map[string]string{"app.kubernetes.io/name": components.HarborEngineJob}),
		"kube-dns": testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
	}
	mesh := "8200/TCP 15008/TCP"

	ingress := testutil.Named(t, docs, "Ingress", components.OpenBaoPublicName)
	service := testutil.Named(t, docs, "Service", components.OpenBaoPublicName)
	transport := testutil.Named(t, docs, "ServersTransport", components.OpenBaoPublicName)
	flows := testutil.Named(t, docs, "CiliumClusterwideNetworkPolicy", components.HarborOpenBaoFlows)

	assert.Equal(t, "openbao", testutil.Field(t, ingress, "metadata", "namespace"))
	assert.Equal(t, map[string]any{"traefik.ingress.kubernetes.io/router.entrypoints": "websecure",
		"traefik.ingress.kubernetes.io/router.tls": "true"}, testutil.Field(t, ingress, "metadata", "annotations"))
	assert.Equal(t, "traefik", testutil.Field(t, ingress, "spec", "ingressClassName"))
	require.Len(t, testutil.Field(t, ingress, "spec", "rules"), 1, "the one host OpenBao is reached at")
	assert.Equal(t, harborHost, testutil.Field(t, ingress, "spec", "rules", "0", "host"))
	var paths []string
	for _, p := range testutil.Field(t, ingress, "spec", "rules", "0", "http", "paths").([]any) {
		paths = append(paths, fmt.Sprintf("%v %v to %v:%v", testutil.Field(t, p, "pathType"), testutil.Field(t, p, "path"),
			testutil.Field(t, p, "backend", "service", "name"), testutil.Field(t, p, "backend", "service", "port", "number")))
	}
	backend := components.OpenBaoPublicName + ":8200"
	assert.Equal(t, []string{"Exact /v1/auth/jwt/login to " + backend, "Prefix /v1/harbor/creds/ to " + backend,
		"Exact /v1/auth/token/revoke-self to " + backend}, paths)
	assert.Equal(t, testutil.Field(t, testutil.Named(t, openBao, "Service", "openbao-active"), "spec", "selector"),
		testutil.Field(t, service, "spec", "selector"), "the route reaches the active member alone")
	assert.Equal(t, map[string]any{"traefik.ingress.kubernetes.io/service.serversscheme": "https",
		"traefik.ingress.kubernetes.io/service.serverstransport": "openbao-" + components.OpenBaoPublicName + "@kubernetescrd"},
		testutil.Field(t, service, "metadata", "annotations"))
	tls := testutil.Documents(t, testutil.Manifest(t, "mitstack-hosting-tls", components.HostingServed().Served).Bytes)
	assert.Contains(t, testutil.Field(t, testutil.Named(t, tls, "Certificate", "openbao-tls"), "spec", "dnsNames"),
		testutil.Field(t, transport, "spec", "serverName"), "Traefik checks OpenBao's certificate for a name it carries")
	assert.Equal(t, []any{map[string]any{"configMap": "openbao-ca"}}, testutil.Field(t, transport, "spec", "rootCAs"))
	assert.ElementsMatch(t, []string{"ingress with traefik on " + mesh, "ingress with the engine account Job on " + mesh,
		"egress with kube-dns on 53/UDP 53/TCP through the DNS proxy", "egress to token.actions.githubusercontent.com on 443/TCP",
		"egress with harbor core on 8080/TCP 15008/TCP"}, testutil.Grants(t, flows, pods, "openbao"))
	assert.Equal(t, []string{"egress with openbao on " + mesh}, testutil.Grants(t, flows, pods, "traefik"))
	assert.Equal(t, []string{"ingress with openbao on 8080/TCP 15008/TCP"}, testutil.Grants(t, flows, pods, "harbor core"))
	assert.Equal(t, []string{"egress with openbao on " + mesh}, testutil.Grants(t, flows, pods, "the engine account Job"))
}

// A running cluster with Harbor on and no list, and one switching Harbor off: nothing reaches OpenBao from outside, the
// engine account Job lists no project, and OpenBao's members keep the configuration they run.
func TestHarbor_NoListedRepositoryRendersNoOpenBaoRouteAnEngineAccountJobListingNoProjectAndLeavesOpenBaoAsServed(t *testing.T) {
	docs := harborDocs(t, harborInputs())
	set := components.HostingServed()
	unlisted := harborInputs()

	for _, in := range []*components.HarborInputs{nil, &unlisted} {
		patched, err := set.RunningHarborEngine(in, testutil.ToolsImage)

		require.NoError(t, err)
		assert.Equal(t, set.Served, patched.Served, "OpenBao's members are served as they are for %+v", in)
	}
	for _, doc := range docs {
		assert.NotEqual(t, "openbao", testutil.Field(t, doc, "metadata").(map[string]any)["namespace"], "%v %v reaches into OpenBao's namespace",
			doc["kind"], testutil.Field(t, doc, "metadata", "name"))
	}
	engine := testutil.Field(t, harborPod(t, docs, components.HarborEngineJob), "containers", "0")
	assert.Equal(t, "[]", testutil.ContainerEnv(t, engine)["MITSTACK_HARBOR_PROJECTS"], "the projects the engine account Job keeps an account for")
}

// Harbor's project list matches names by substring, so the Job finds a listed project past a page of others holding it.
func TestHarbor_TheEngineAccountJobFindsAListedProjectAmongMoreThanAPageOfProjectsWhoseNamesHoldIt(t *testing.T) {
	harbor := newFakeHarbor()
	for i := range 100 {
		harbor.projects[i+1] = &harborProject{name: fmt.Sprintf("shop-%d", i)}
	}
	harbor.projects[101] = &harborProject{name: "shop"}

	run := runHarborJob(t, components.HarborEngineJob, harbor, harborRobot{})

	require.NoError(t, run.err, run.out)
	assert.Len(t, harbor.projects, 102, "the projects Harbor holds once tools is created")
}

// Once no repository is listed, the engine account Job deletes each account the engine was given, whose secret OpenBao
// no longer holds, and leaves every other robot and OpenBao alone.
func TestHarbor_WithNoListedRepositoryTheEngineAccountJobDeletesTheEnginesAccountsAndCallsNoOpenBao(t *testing.T) {
	harbor := newFakeHarbor()
	pull := harborRobot{ID: 3, Name: "robot$mitstack-pull-20260101000000"}
	harbor.robots = []harborRobot{{ID: 7, Name: "robot$mitstack-engine-000000000000"}, pull, {ID: 9, Name: "robot$mitstack-engine-111111111111"}}

	run := runHarborJobWith(t, harborInputs(), components.HarborEngineJob, harbor, harborRobot{})

	require.NoError(t, run.err, run.out)
	assert.Equal(t, []harborRobot{pull}, harbor.robots, "the robots Harbor keeps")
	assert.Zero(t, harbor.openBaoCalls, "the calls OpenBao took")

	orphan := harborRobot{ID: 7, Name: "robot$mitstack-engine-000000000000"}
	harbor.robots, harbor.refuseRobots = []harborRobot{orphan}, true
	refused := runHarborJobWith(t, harborInputs(), components.HarborEngineJob, harbor, harborRobot{})

	require.Error(t, refused.err, "a run Harbor refused its robots reports success: %s", refused.out)
	assert.Contains(t, refused.out, "Harbor refused GET /robots")
	assert.Equal(t, []harborRobot{orphan}, harbor.robots, "the robots Harbor keeps when it refuses the list")
}

// A listed repository: each OpenBao member copies the engine from the tools image into the plugin directory its
// configuration names, reading it there alone, and the changed configuration's checksum makes it a new revision.
func TestHarbor_AListedRepositoryRunsTheEngineFromTheToolsImageInOpenBaosPluginDirectory(t *testing.T) {
	in := harborInputs()
	in.Pushers = harborPushers
	set := components.HostingServed()
	sum := func(s components.Set) (pod, config any) {
		openBao := testutil.Manifest(t, "openbao", s.Served)
		return testutil.Field(t, namedDocument(t, openBao, "StatefulSet", "openbao"), "spec", "template", "metadata", "annotations",
				"openbao.hashicorp.com/config-checksum"),
			testutil.Field(t, namedDocument(t, openBao, "ConfigMap", "openbao-config"), "metadata", "annotations", "vault.hashicorp.com/config-checksum")
	}

	patched, err := set.RunningHarborEngine(&in, testutil.ToolsImage)

	require.NoError(t, err)
	assert.Equal(t, "/openbao/plugins", hclString(t, openBaoConfig(t, patched), "plugin_directory"))
	pod := testutil.Field(t, namedDocument(t, testutil.Manifest(t, "openbao", patched.Served), "StatefulSet", "openbao"), "spec", "template", "spec")
	copier := testutil.Item(t, pod, "harbor-engine", "initContainers")
	assert.Equal(t, testutil.ToolsImage, copier["image"])
	assert.Equal(t, []any{"cp", "/usr/local/lib/mitstack/vault-plugin-secrets-harbor", "/openbao/plugins/"}, copier["command"])
	assert.Equal(t, map[string]any{"name": "plugins", "mountPath": "/openbao/plugins"}, testutil.Item(t, copier, "plugins", "volumeMounts"))
	assert.Equal(t, map[string]any{"name": "plugins", "mountPath": "/openbao/plugins", "readOnly": true},
		testutil.Item(t, testutil.Item(t, pod, "openbao", "containers"), "plugins", "volumeMounts"))
	assert.Equal(t, map[string]any{"name": "plugins", "emptyDir": map[string]any{}}, testutil.Item(t, pod, "plugins", "volumes"))
	podSum, configSum := sum(patched)
	servedSum, _ := sum(set)
	assert.Equal(t, configSum, podSum, "the pod template carries the checksum of the configuration it runs")
	assert.NotEqual(t, servedSum, podSum, "the configuration naming the plugin directory is a new revision")

	renamed := components.HostingServed()
	renamed.Served = slices.Clone(renamed.Served)
	for i, m := range renamed.Served {
		if m.Name == "openbao" {
			renamed.Served[i].Bytes = []byte(strings.ReplaceAll(string(m.Bytes), "extraconfig-from-values.hcl:", "config.hcl:"))
		}
	}
	_, err = renamed.RunningHarborEngine(&in, testutil.ToolsImage)
	assert.ErrorContains(t, err, "extraconfig-from-values.hcl", "a configuration the chart keeps under another key")
}

// Argo CD runs the engine's two Jobs, which Talos would apply as plain objects, on either side of OpenBao's rollout.
func TestHarbor_NoOpenBaoMemberRollsUntilTheEnginesHashIsRegisteredAndEachSyncRunsTheRolloutWhole(t *testing.T) {
	in := harborInputs()
	in.Pushers = harborPushers
	set, err := components.HostingServed().RunningHarborEngine(&in, testutil.ToolsImage)
	require.NoError(t, err)
	openBao := testutil.Manifest(t, "openbao", set.Served)
	assert.NotContains(t, string(openBao.Bytes), "mitstack-openbao-engine-", "the objects Talos applies")
	files, err := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: "https://github.com/acme/cluster",
		Components: []components.Manifest{openBao}}.Files("acme/cluster")
	require.NoError(t, err)
	var hooks []testutil.ObjectRef
	for _, job := range [][2]string{{"mitstack-node", "mitstack-openbao-engine-register"}, {"openbao", "mitstack-openbao-rollout"}, {"mitstack-node", "mitstack-openbao-engine-settle"}} {
		hooks = append(hooks, testutil.ObjectRef{Group: "batch", Kind: "Job", Namespace: job[0], Name: job[1]})
	}
	for _, hook := range []testutil.ObjectRef{hooks[0], hooks[2]} {
		assert.Equal(t, "BeforeHookCreation,HookSucceeded", testutil.Field(t, testutil.Named(t, testutil.Documents(t, files[0].Bytes), "Job", hook.Name), "metadata", "annotations",
			"argocd.argoproj.io/hook-delete-policy"), "each sync runs %s anew, and leaves none that Argo CD lists and the read-back refuses", hook.Name)
	}
	for name, ran := range map[string]int{"nothing stops it": 3, "the registration fails": 1, "the members' rollout stops": 2} {
		t.Run(name, func(t *testing.T) {
			c := testutil.BuildCluster(t)
			if ran < len(hooks) {
				c.FailHook(hooks[ran-1])
			}
			committed := map[string][]byte{}
			for _, f := range files {
				committed[f.Path] = f.Bytes
			}
			c.Commit(committed)

			c.Sync()

			var want, got []string
			for _, hook := range hooks[:ran] {
				want = append(want, "run "+hook.String())
			}
			for _, step := range c.Steps(rollout.ApplicationPrefix + "openbao") {
				if strings.HasPrefix(step, "run ") && strings.Contains(step, "/mitstack-openbao-") {
					got = append(got, step)
				}
			}
			assert.Equal(t, want, got, "the hooks the sync ran")
		})
	}
}

// The engine account Job's first run: each listed project exists, private, and OpenBao holds a robot account that
// lists robots and creates and deletes them, pulling and pushing, in the listed projects alone.
func TestHarbor_TheEngineAccountJobCreatesEachListedProjectAndWritesOpenBaoAnAccountManagingRobotsInThemAlone(t *testing.T) {
	harbor := newFakeHarbor()

	run := runHarborJob(t, components.HarborEngineJob, harbor, harborRobot{})

	require.NoError(t, run.err, run.out)
	var projects []string
	for _, p := range harbor.projects {
		projects = append(projects, p.name)
		assert.False(t, p.public, "project %s is private", p.name)
	}
	assert.ElementsMatch(t, []string{"shop", "tools"}, projects)
	require.Len(t, harbor.robots, 1, "the engine's robot accounts")
	assert.Regexp(t, `^mitstack-engine-[0-9a-f]{12}$`, harbor.robotRequest["name"])
	manages := func(project string) any {
		return map[string]any{"kind": "project", "namespace": project, "access": []any{
			map[string]any{"resource": "robot", "action": "create"}, map[string]any{"resource": "robot", "action": "delete"},
			map[string]any{"resource": "repository", "action": "pull"}, map[string]any{"resource": "repository", "action": "push"}}}
	}
	assert.Equal(t, map[string]any{"name": harbor.robotRequest["name"], "level": "system", "duration": float64(-1), "permissions": []any{
		map[string]any{"kind": "system", "namespace": "/", "access": []any{map[string]any{"resource": "robot", "action": "list"}}},
		manages("shop"), manages("tools")}}, harbor.robotRequest)
	assert.Equal(t, map[string]string{"url": run.api, "username": harbor.robots[0].Name, "password": harbor.robots[0].secret}, harbor.engineConfig)
	assert.True(t, harbor.revoked, "the Job revoked its OpenBao token")
	assert.NotContains(t, run.out, harbor.robots[0].secret, "the Job logged the account's secret")
}

// Each listed project, whether this run creates it or an earlier one did, has Harbor scan each image pushed to it, and an
// unlisted project is left as it is.
func TestHarbor_TheEngineAccountJobHasEachListedProjectScanEachImagePushedToIt(t *testing.T) {
	harbor := newFakeHarbor()
	harbor.projects[1], harbor.projects[2] = &harborProject{name: "shop"}, &harborProject{name: "unlisted"}

	run := runHarborJob(t, components.HarborEngineJob, harbor, harborRobot{})

	require.NoError(t, run.err, run.out)
	scanning := map[string]bool{}
	for _, p := range harbor.projects {
		scanning[p.name] = p.autoScan
		assert.False(t, p.public, "project %s is private", p.name)
	}
	assert.Equal(t, map[string]bool{"shop": true, "tools": true, "unlisted": false}, scanning, "whether each project scans on push")
}

// A listed project that already scans each image pushed to it gets no update, so an hourly run writes nothing to it.
func TestHarbor_TheEngineAccountJobLeavesAListedProjectAlreadyScanningOnPushUnwritten(t *testing.T) {
	harbor := newFakeHarbor()
	harbor.projects[1], harbor.projects[2] = &harborProject{name: "shop", autoScan: true}, &harborProject{name: "tools"}

	run := runHarborJob(t, components.HarborEngineJob, harbor, harborRobot{})

	require.NoError(t, run.err, run.out)
	assert.Equal(t, []string{"tools"}, harbor.updated, "the projects the run updated")
}

func TestHarbor_TheEngineAccountJobKeepsACurrentAccountReplacesAStaleOneAndDeletesANewOneOpenBaoRefuses(t *testing.T) {
	stale := harborRobot{ID: 7, Name: "robot$mitstack-engine-000000000000", secret: "StaleSecret"}
	current := func(t *testing.T, harbor *fakeHarbor) {
		first := runHarborJob(t, components.HarborEngineJob, harbor, harborRobot{})
		require.NoError(t, first.err, first.out)
		harbor.revoked = false
	}
	heldStale := func(harbor *fakeHarbor) {
		harbor.robots = append(harbor.robots, stale)
		harbor.engineConfig = map[string]string{"url": "http://harbor-core.harbor.svc", "username": stale.Name, "password": stale.secret}
	}
	replaced := func(t *testing.T, harbor *fakeHarbor, run harborRun, robots []harborRobot, _ map[string]string) {
		require.NoError(t, run.err, run.out)
		assert.Len(t, harbor.robots, len(robots), "the stale account is replaced by one")
		assert.NotContains(t, harbor.robots, stale, "the stale account is deleted once OpenBao holds the new one")
		assert.Equal(t, harbor.robots[len(harbor.robots)-1].Name, harbor.engineConfig["username"])
	}
	refused := func(said string) func(*testing.T, *fakeHarbor, harborRun, []harborRobot, map[string]string) {
		return func(t *testing.T, harbor *fakeHarbor, run harborRun, robots []harborRobot, config map[string]string) {
			require.Error(t, run.err, run.out)
			assert.Contains(t, run.out, said)
			assert.ElementsMatch(t, robots, harbor.robots, "Harbor's accounts are left as they were")
			assert.Equal(t, config, harbor.engineConfig, "OpenBao's account is left as it was")
		}
	}
	inDoubt := func(t *testing.T, harbor *fakeHarbor, run harborRun, _ []harborRobot, _ map[string]string) {
		require.Error(t, run.err, run.out)
		assert.Contains(t, run.out, "the next run checks it")
		require.Len(t, harbor.robots, 1, "Harbor keeps an account of the name OpenBao holds")
		assert.Equal(t, harbor.robots[0].Name, harbor.engineConfig["username"])
	}
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, harbor *fakeHarbor)
		check   func(t *testing.T, harbor *fakeHarbor, run harborRun, robots []harborRobot, config map[string]string)
	}{
		{name: "OpenBao holds the account a run wrote for the listed projects", prepare: current,
			check: func(t *testing.T, harbor *fakeHarbor, run harborRun, robots []harborRobot, config map[string]string) {
				require.NoError(t, run.err, run.out)
				assert.Equal(t, robots, harbor.robots, "the current account stays")
				assert.Equal(t, config, harbor.engineConfig, "OpenBao's account is left as it was")
			}},
		{name: "OpenBao holds the current account and a run that failed deleting a stale one left it", prepare: func(t *testing.T, harbor *fakeHarbor) {
			current(t, harbor)
			harbor.robots = append(harbor.robots, stale)
		}, check: func(t *testing.T, harbor *fakeHarbor, run harborRun, robots []harborRobot, config map[string]string) {
			require.NoError(t, run.err, run.out)
			assert.Equal(t, robots[:1], harbor.robots, "the stale account is deleted and the current one stays")
			assert.Equal(t, config, harbor.engineConfig, "OpenBao's account is left as it was")
		}},
		{name: "OpenBao holds the current account under a secret Harbor no longer takes", prepare: func(t *testing.T, harbor *fakeHarbor) {
			current(t, harbor)
			harbor.robots[0].secret = "SecretRefreshedElsewhere"
		}, check: func(t *testing.T, harbor *fakeHarbor, run harborRun, _ []harborRobot, _ map[string]string) {
			require.NoError(t, run.err, run.out)
			require.Len(t, harbor.robots, 1, "the refused account is replaced by one")
			assert.NotEqual(t, "SecretRefreshedElsewhere", harbor.robots[0].secret, "the refused account is deleted")
			assert.Equal(t, map[string]string{"url": run.api, "username": harbor.robots[0].Name, "password": harbor.robots[0].secret}, harbor.engineConfig,
				"OpenBao holds the account Harbor takes")
		}},
		{name: "OpenBao holds the current account and Harbor keeps refusing it", prepare: func(t *testing.T, harbor *fakeHarbor) {
			current(t, harbor)
			harbor.writeAnswer = http.StatusBadRequest
		}, check: inDoubt},
		{name: "OpenBao holds the current account and its engine cannot reach Harbor to check it", prepare: func(t *testing.T, harbor *fakeHarbor) {
			current(t, harbor)
			harbor.writeAnswer = http.StatusInternalServerError
		}, check: refused("OpenBao answered 500")},
		{name: "OpenBao holds an account written for other projects", prepare: func(_ *testing.T, harbor *fakeHarbor) {
			heldStale(harbor)
		}, check: replaced},
		{name: "Harbor lists the stale account past its first page", prepare: func(_ *testing.T, harbor *fakeHarbor) {
			for i := range 100 {
				harbor.robots = append(harbor.robots, harborRobot{ID: 1000 + i, Name: fmt.Sprintf("robot$mitstack-pull-%d", i)})
			}
			heldStale(harbor)
		}, check: replaced},
		{name: "OpenBao refuses reading the account it holds", prepare: func(t *testing.T, harbor *fakeHarbor) {
			current(t, harbor)
			harbor.refuseRead = true
		}, check: refused("OpenBao answered 403")},
		{name: "OpenBao holds the current account and could not start the engine", prepare: func(t *testing.T, harbor *fakeHarbor) {
			current(t, harbor)
			harbor.engineStopped = true
		}, check: refused("backend is nil")},
		{name: "OpenBao refuses the account", prepare: func(_ *testing.T, harbor *fakeHarbor) {
			harbor.writeAnswer = http.StatusForbidden
		}, check: refused("the reason of the Forbidden")},
		{name: "the engine cannot reach Harbor to check a new account", prepare: func(_ *testing.T, harbor *fakeHarbor) {
			harbor.writeAnswer = http.StatusInternalServerError
		}, check: refused("the reason of the Internal Server Error")},
		{name: "OpenBao stores the account and its answer is lost", prepare: func(_ *testing.T, harbor *fakeHarbor) {
			harbor.writeAnswer = http.StatusBadGateway
		}, check: inDoubt},
		{name: "Harbor answers the new account without its secret", prepare: func(_ *testing.T, harbor *fakeHarbor) {
			harbor.noSecret = true
		}, check: refused("secret")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harbor := newFakeHarbor()
			tc.prepare(t, harbor)
			config, robots := maps.Clone(harbor.engineConfig), slices.Clone(harbor.robots)

			run := runHarborJob(t, components.HarborEngineJob, harbor, harborRobot{})

			tc.check(t, harbor, run, robots, config)
		})
	}
}
