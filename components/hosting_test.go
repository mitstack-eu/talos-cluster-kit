package components_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func hostingSet(t *testing.T, in components.HostingInputs) components.Set {
	t.Helper()
	set, err := components.Hosting(in)
	require.NoError(t, err)
	return set
}

func hclBlock(t *testing.T, config, header string) string {
	t.Helper()
	blocks := hclBlocks(t, config, header)
	require.NotEmpty(t, blocks, "the configuration has no %s block", header)
	return blocks[0]
}

// hclBlocks is the body of each block that header opens in config, in the order config holds them.
func hclBlocks(t *testing.T, config, header string) []string {
	t.Helper()
	var blocks []string
	for rest := config; ; {
		start := strings.Index(rest, header+" {")
		if start < 0 {
			return blocks
		}
		rest = rest[start+len(header)+2:]
		depth, end := 1, -1
		for i := 0; i < len(rest) && end < 0; i++ {
			switch rest[i] {
			case '{':
				depth++
			case '}':
				if depth--; depth == 0 {
					end = i
				}
			}
		}
		require.GreaterOrEqual(t, end, 0, "an unclosed %s block", header)
		blocks, rest = append(blocks, rest[:end]), rest[end:]
	}
}

func openBaoConfig(t *testing.T, set components.Set) string {
	t.Helper()
	return testutil.Field(t, namedDocument(t, testutil.Manifest(t, "openbao", set.Served), "ConfigMap", "openbao-config"), "data", "extraconfig-from-values.hcl").(string)
}

// openBaoMetricsListener is the body of the one OpenBao listener that serves the metrics path alone.
func openBaoMetricsListener(t *testing.T, set components.Set) string {
	t.Helper()
	listeners := slices.DeleteFunc(hclBlocks(t, openBaoConfig(t, set), `listener "tcp"`), func(body string) bool {
		return !regexp.MustCompile(`metrics_only\s*=\s*true`).MatchString(body)
	})
	require.Len(t, listeners, 1, "the OpenBao listeners that serve the metrics path alone")
	return listeners[0]
}

func openBaoMetricsPort(t *testing.T, set components.Set) int {
	t.Helper()
	address := hclString(t, openBaoMetricsListener(t, set), "address")
	_, port, err := net.SplitHostPort(address)
	require.NoError(t, err, address)
	n, err := strconv.Atoi(port)
	require.NoError(t, err, address)
	return n
}

func hclString(t *testing.T, block, key string) string {
	t.Helper()
	m := regexp.MustCompile(`(?m)^\s*` + key + `\s*=\s*"([^"]*)"`).FindStringSubmatch(block)
	require.NotNil(t, m, "no %s in %q", key, block)
	return m[1]
}

func TestHosting_ListensOnlyOnTLSKeepsRaftOnTheUserVolumeAndUnsealsWithAStaticKeyFile(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))

	openbao := testutil.Manifest(t, "openbao", set.Served)

	config := testutil.Field(t, namedDocument(t, openbao, "ConfigMap", "openbao-config"), "data", "extraconfig-from-values.hcl").(string)
	listener := hclBlock(t, config, `listener "tcp"`)
	assert.NotContains(t, config, "tls_disable")
	assert.Equal(t, "/openbao/tls/tls.crt", hclString(t, listener, "tls_cert_file"))
	assert.Equal(t, "/openbao/tls/tls.key", hclString(t, listener, "tls_key_file"))
	seal := hclBlock(t, config, `seal "static"`)
	assert.Equal(t, "file:///openbao/seal/key", hclString(t, seal, "current_key"))
	raft := hclString(t, hclBlock(t, config, `storage "raft"`), "path")

	statefulSet := namedDocument(t, openbao, "StatefulSet", "openbao")
	assert.EqualValues(t, components.OpenBaoMembers, testutil.Field(t, statefulSet, "spec", "replicas"))
	container := testutil.Field(t, statefulSet, "spec", "template", "spec", "containers", "0")
	assert.Equal(t, raft, testutil.Item(t, container, "data", "volumeMounts")["mountPath"], "Raft keeps its data outside the claim's mount")
	assert.Equal(t, "/openbao/seal", testutil.Item(t, container, "seal-key", "volumeMounts")["mountPath"])
	assert.Equal(t, "openbao-local", testutil.Field(t, statefulSet, "spec", "volumeClaimTemplates", "0", "spec", "storageClassName"))

	volumes := testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "mitstack-openbao-storage", set.Inline).Bytes), "PersistentVolume")
	require.Len(t, volumes, components.OpenBaoMembers)
	for i, pv := range volumes {
		assert.Equal(t, "/var/mnt/openbao", testutil.Field(t, pv, "spec", "local", "path"))
		assert.Equal(t, "openbao-local", testutil.Field(t, pv, "spec", "storageClassName"))
		assert.Equal(t, fmt.Sprintf("data-openbao-%d", i), testutil.Field(t, pv, "spec", "claimRef", "name"))
		node := testutil.Field(t, pv, "spec", "nodeAffinity", "required", "nodeSelectorTerms", "0", "matchExpressions", "0", "values", "0")
		assert.Equal(t, testutil.HostingNodes[i], node)
	}
	assert.Contains(t, set.UserVolumes, components.OpenBaoVolume)
}

func TestHosting_ServesEachMembersMetricsAloneWithoutATokenOnATLSListenerOfItsOwn(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	config := openBaoConfig(t, set)

	api, metrics := hclBlock(t, config, `listener "tcp"`), openBaoMetricsListener(t, set)

	for _, key := range []string{"tls_cert_file", "tls_key_file", "tls_min_version"} {
		assert.Equal(t, hclString(t, api, key), hclString(t, metrics, key), "the metrics listener's %s", key)
	}
	assert.Regexp(t, `unauthenticated_metrics_access\s*=\s*true`, hclBlock(t, metrics, "telemetry"), "a scrape needs no token")
	assert.NotContains(t, api, "unauthenticated_metrics_access", "the API's own metrics path still needs a token")
	assert.Regexp(t, `^127\.0\.0\.1:`, hclString(t, metrics, "cluster_address"), "the cluster port OpenBao opens beside each listener takes no call from outside the pod")
	telemetry := hclBlock(t, config, "\ntelemetry")
	assert.Regexp(t, `disable_hostname\s*=\s*true`, telemetry, "no metric's name holds its member's")
	assert.NotEqual(t, "0", hclString(t, telemetry, "prometheus_retention_time"), "a retention of 0 builds no Prometheus sink")
}

func TestHosting_KeepsOpenBaosMembersOnDeleteAndGivesEachPodTemplateTheChecksumOfItsConfiguration(t *testing.T) {
	openBao := testutil.Manifest(t, "openbao", hostingSet(t, testutil.HostingInputs(t)).Served)
	members := namedDocument(t, openBao, "StatefulSet", "openbao")
	config := namedDocument(t, openBao, "ConfigMap", "openbao-config")

	podSum := testutil.Field(t, members, "spec", "template", "metadata", "annotations", "openbao.hashicorp.com/config-checksum")

	assert.Equal(t, "OnDelete", testutil.Field(t, members, "spec", "updateStrategy", "type"),
		"OpenBao moves its standbys before the active member, which the rollout Job orders and a rolling update would not")
	assert.Regexp(t, `^[0-9a-f]{64}$`, podSum, "the chart's checksum of the configuration")
	assert.Equal(t, testutil.Field(t, config, "metadata", "annotations", "vault.hashicorp.com/config-checksum"), podSum,
		"the pod template carries the checksum of the configuration the ConfigMap holds, so a new configuration is a new revision")
}

// rbacRules are a Role's rules as one "<group> <resource> <verb>" line for each right they grant, followed by the
// names a rule limits the right to.
func rbacRules(t *testing.T, role map[string]any) []string {
	t.Helper()
	var rights []string
	for _, rule := range testutil.Field(t, role, "rules").([]any) {
		names, _ := rule.(map[string]any)["resourceNames"].([]any)
		for _, group := range testutil.Field(t, rule, "apiGroups").([]any) {
			for _, resource := range testutil.Field(t, rule, "resources").([]any) {
				for _, verb := range testutil.Field(t, rule, "verbs").([]any) {
					rights = append(rights, strings.TrimSpace(fmt.Sprintf("%q %s %s %s", group, resource, verb, strings.TrimSpace(fmt.Sprintln(names...)))))
				}
			}
		}
	}
	slices.Sort(rights)
	return rights
}

func TestHosting_GivesOpenBaosRolloutAnAccountThatMayReadTheMembersEvictOneAndRunACommandInsideItInOpenBaosNamespaceAlone(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	openBao := testutil.Manifest(t, "openbao", set.Served)
	account := map[string]any{"kind": "ServiceAccount", "name": "mitstack-openbao-rollout", "namespace": "openbao"}

	role := namedDocument(t, openBao, "Role", "mitstack-openbao-rollout")
	binding := namedDocument(t, openBao, "RoleBinding", "mitstack-openbao-rollout")
	budgets := testutil.Kind(testutil.Documents(t, openBao.Bytes), "PodDisruptionBudget")
	require.Len(t, budgets, 1, "OpenBao's disruption budgets")
	budget := testutil.Field(t, budgets[0], "metadata", "name")
	var bound []string
	for _, m := range slices.Concat(set.Served, set.Inline) {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			if subjects, ok := doc["subjects"].([]any); ok && slices.ContainsFunc(subjects, func(s any) bool { return assert.ObjectsAreEqual(account, s) }) {
				bound = append(bound, fmt.Sprintf("%s %s/%s", doc["kind"], testutil.Field(t, doc, "metadata", "namespace"), testutil.Field(t, doc, "metadata", "name")))
			}
		}
	}

	assert.Equal(t, "openbao", testutil.Field(t, namedDocument(t, openBao, "ServiceAccount", "mitstack-openbao-rollout"), "metadata", "namespace"))
	assert.Equal(t, "openbao", testutil.Field(t, role, "metadata", "namespace"))
	assert.Equal(t, []string{
		`"" pods get`, `"" pods list`, `"" pods watch`, `"" pods/eviction create`, `"" pods/exec create`, `"apps" statefulsets get`,
		`"policy" poddisruptionbudgets get ` + budget.(string), `"policy" poddisruptionbudgets watch ` + budget.(string),
	}, rbacRules(t, role), "the rights the rollout uses: read and watch the members, read their StatefulSet, read and watch OpenBao's one "+
		"disruption budget, evict a member and read inside it")
	assert.Equal(t, map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "mitstack-openbao-rollout"}, testutil.Field(t, binding, "roleRef"))
	assert.Equal(t, []string{"RoleBinding openbao/mitstack-openbao-rollout"}, bound, "every binding that grants the account a right, so it holds none outside OpenBao's namespace")
}

func TestHosting_LetsOpenBaosRolloutJobReachTheAPIServerAloneAndNoPodReachIt(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	rollout := testutil.Endpoint("openbao", nil, map[string]string{"app.kubernetes.io/name": "mitstack-openbao-rollout", "mitstack.dev/app": "openbao"})
	flows := namedDocument(t, testutil.Manifest(t, "mitstack-hosting-flows", set.Served), "CiliumClusterwideNetworkPolicy", "mitstack-hosting-flows")
	pods := map[string]testutil.CiliumEndpoint{
		"OpenBao":         testutil.Endpoint("openbao", nil, map[string]string{"app.kubernetes.io/name": "openbao", "component": "server"}),
		"the rollout Job": rollout,
	}

	assert.Equal(t, []string{"egress to entity kube-apiserver"}, hostingEgress(t, rollout),
		"the Job's reads, evictions and execs all go to the API server, which reaches the kubelet for an exec")
	assert.Empty(t, slices.DeleteFunc(testutil.Grants(t, flows, pods, "the rollout Job"), func(g string) bool { return !strings.HasPrefix(g, "ingress") }),
		"what reaches the Job")
	assert.Empty(t, slices.DeleteFunc(testutil.Grants(t, flows, pods, "OpenBao"), func(g string) bool { return !strings.Contains(g, "the rollout Job") }),
		"no flow between the Job and a member, whose port 8200 the Job never calls")
}

func TestHosting_LetsTheCollectorsClusterCopyAloneReachOpenBaosMetricsListenerAndOnlyFromOutsideTheMesh(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	port := openBaoMetricsPort(t, set)
	collector := collectorDocs(t, set, testutil.TelemetryExport())
	pods := map[string]testutil.CiliumEndpoint{"OpenBao": testutil.Endpoint("openbao", nil, map[string]string{"app.kubernetes.io/name": "openbao"})}
	for _, which := range collectorCopies {
		pods["the Collector's "+which+" copy"] = testutil.Endpoint("kube-system", nil, testutil.Labels(t, podTemplate(t, collector, which), "metadata", "labels"))
	}
	flows := namedDocument(t, testutil.Manifest(t, "mitstack-hosting-flows", set.Served), "CiliumClusterwideNetworkPolicy", "mitstack-hosting-flows")
	ports := namedDocument(t, testutil.Manifest(t, "mitstack-hosting-mesh", set.Served), "AuthorizationPolicy", "mitstack-openbao-ports")

	onMetrics := slices.DeleteFunc(testutil.Grants(t, flows, pods, "OpenBao"), func(g string) bool { return !strings.Contains(g, strconv.Itoa(port)) })

	assert.Equal(t, []string{fmt.Sprintf("ingress with the Collector's cluster copy on %d/TCP", port)}, onMetrics, "who reaches OpenBao's metrics listener")
	assert.False(t, testutil.Denies(t, ports, "", port), "the cluster copy's call, which carries no workload identity")
	for _, principal := range []string{"cluster.local/ns/external-secrets/sa/external-secrets", "cluster.local/ns/openbao/sa/openbao"} {
		assert.True(t, testutil.Denies(t, ports, principal, port), "a call from %s, which Cilium admits on 15008 inside the mesh", principal)
	}
}

func TestHosting_LetsEveryPodInAnAppsNamespacePushToTheCollectorsNodeCopyOnItsOTLPPortAlone(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	collector := collectorDocs(t, set, testutil.TelemetryExport())
	port := testutil.Field(t, testutil.Named(t, collector, "Service", "mitstack-telemetry-otlp"), "spec", "ports", "0", "targetPort")
	pods := map[string]testutil.CiliumEndpoint{"an app pod": sliceEndpoints["app"], "a database slice's pod": sliceEndpoints["instance"],
		"kube-dns": testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}), "a cert-manager pod": testutil.Endpoint("cert-manager", nil, nil)}
	for _, which := range collectorCopies {
		pods["the Collector's "+which+" copy"] = testutil.Endpoint("kube-system", nil, testutil.Labels(t, podTemplate(t, collector, which), "metadata", "labels"))
	}
	flows := namedDocument(t, testutil.Manifest(t, "mitstack-hosting-flows", set.Served), "CiliumClusterwideNetworkPolicy", "mitstack-hosting-flows")
	push := fmt.Sprintf("egress with the Collector's node copy on %v/TCP", port)

	for _, pod := range []string{"an app pod", "a database slice's pod"} {
		assert.Equal(t, []string{push}, testutil.Grants(t, flows, pods, pod), "what the hosting flows add to the slice's own policies for %s", pod)
	}
	assert.NotContains(t, testutil.Grants(t, flows, pods, "a cert-manager pod"), push, "a system namespace has no app to trace")
	assert.Contains(t, string(manifest(t, "mitstack-generate-default-deny").Bytes), "'kube-system'", "kube-system gets no mitstack-default-deny")
	for _, m := range append(slices.Clone(set.Served), set.Inline...) {
		for _, policy := range testutil.Documents(t, m.Bytes) {
			if !strings.HasPrefix(fmt.Sprint(policy["kind"]), "Cilium") {
				continue
			}
			specs, _ := policy["specs"].([]any)
			for _, spec := range append(specs, policy["spec"]) {
				s, _ := spec.(map[string]any)
				defaults, _ := s["enableDefaultDeny"].(map[string]any)
				if denies, present := defaults["ingress"].(bool); s != nil && (denies || !present) {
					assert.False(t, pods["the Collector's node copy"].SelectedBy(t, s["endpointSelector"]), "%s selects the Collector, which would refuse every caller it does not name", testutil.Field(t, policy, "metadata", "name"))
				}
			}
		}
	}
}

func secretForms(value []byte) []string {
	forms := []string{string(value), base64.StdEncoding.EncodeToString(value), hex.EncodeToString(value)}
	for _, line := range strings.Split(string(value), "\n") {
		if len(line) >= 16 && !strings.HasPrefix(line, "-----") {
			forms = append(forms, line)
		}
	}
	return forms
}

func pemPrivateKeys(data []byte) []string {
	var lines []string
	for _, line := range strings.Split(string(data), "\n") {
		lines = append(lines, strings.TrimLeft(line, " \t"))
	}
	rest := []byte(strings.Join(lines, "\n"))
	var keys []string
	for {
		i := bytes.Index(rest, []byte("-----BEGIN "))
		if i < 0 {
			return keys
		}
		block, after := pem.Decode(rest[i:])
		if block == nil {
			rest = rest[i+len("-----BEGIN "):]
			continue
		}
		if strings.HasSuffix(block.Type, "PRIVATE KEY") {
			keys = append(keys, block.Type)
		}
		rest = after
	}
}

func holds(m components.Manifest, value []byte) bool {
	return slices.ContainsFunc(secretForms(value), func(form string) bool { return bytes.Contains(m.Bytes, []byte(form)) })
}

func TestHosting_KeepsEverySecretInlineAndNoServedManifestHoldsOne(t *testing.T) {
	in := testutil.HostingInputs(t)
	sealedWriteValue := regexp.MustCompile(components.DeployKeyItem + `: (\S+)`).FindSubmatch(in.SealedWriteKey)[1]
	sealedReadValue := regexp.MustCompile(components.RepositoryCredentialItem + `: (\S+)`).FindSubmatch(in.SealedReadKey)[1]
	secrets := map[string][]byte{
		"the seal key":            in.SealKey,
		"the Sealed Secrets key":  in.SealedSecretsKeyPEM,
		"the Sealed Secrets cert": in.SealedSecretsCertPEM,
		"the sealed write key":    sealedWriteValue,
		"the write key in plain":  []byte(testutil.WriteKey(t)),
		"the sealed read key":     sealedReadValue,
		"the read key in plain":   []byte(testutil.ReadKey(t)),
	}

	set := hostingSet(t, in)

	for _, m := range set.Served[len(components.Default().Served):] {
		assert.Empty(t, testutil.Kind(testutil.Documents(t, m.Bytes), "Secret"), "served manifest %s holds a Secret", m.Name)
	}
	for _, m := range set.Served {
		for _, secret := range testutil.Kind(testutil.Documents(t, m.Bytes), "Secret") {
			assert.Nil(t, secret["data"], "served manifest %s holds a Secret with data", m.Name)
			assert.Nil(t, secret["stringData"], "served manifest %s holds a Secret with data", m.Name)
		}
		assert.Empty(t, pemPrivateKeys(m.Bytes), "served manifest %s holds a PEM private key", m.Name)
		for what, value := range secrets {
			assert.False(t, holds(m, value), "served manifest %s holds %s", m.Name, what)
		}
	}
	for manifest, values := range map[string][][]byte{
		"mitstack-openbao-seal-key":   {in.SealKey},
		"mitstack-sealed-secrets-key": {in.SealedSecretsKeyPEM, in.SealedSecretsCertPEM},
		"mitstack-openbao-deploy-key": {sealedWriteValue},
		"mitstack-cluster-repository": {sealedReadValue},
	} {
		for _, value := range values {
			var holders []string
			for _, m := range set.Inline {
				if holds(m, value) {
					holders = append(holders, m.Name)
				}
			}
			assert.Equal(t, []string{manifest}, holders)
		}
	}
	seal := namedDocument(t, testutil.Manifest(t, "mitstack-openbao-seal-key", set.Inline), "Secret", "openbao-seal-key")
	assert.Equal(t, base64.StdEncoding.EncodeToString(in.SealKey), testutil.Field(t, seal, "data", "key"))
	pair := namedDocument(t, testutil.Manifest(t, "mitstack-sealed-secrets-key", set.Inline), "Secret", "sealed-secrets-boot-key")
	assert.Equal(t, string(in.SealedSecretsKeyPEM), testutil.Field(t, pair, "stringData", "tls.key"))
	assert.Equal(t, string(in.SealedSecretsCertPEM), testutil.Field(t, pair, "stringData", "tls.crt"))
	assert.Equal(t, "active", testutil.Field(t, pair, "metadata", "labels", "sealedsecrets.bitnami.com/sealed-secrets-key"))
	for _, m := range set.Inline {
		assert.False(t, holds(m, []byte(testutil.WriteKey(t))), "inline manifest %s holds the write key in plain", m.Name)
		assert.False(t, holds(m, []byte(testutil.ReadKey(t))), "inline manifest %s holds the read key in plain", m.Name)
	}
	assert.Equal(t, []string{"RSA PRIVATE KEY"}, pemPrivateKeys(testutil.Manifest(t, "mitstack-sealed-secrets-key", set.Inline).Bytes))
}

func argoCDCredentialWriters(t *testing.T, set components.Set) map[string]map[string]any {
	t.Helper()
	writers := map[string]map[string]any{}
	for _, m := range slices.Concat(set.Served, set.Inline) {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			group, _, _ := strings.Cut(fmt.Sprint(doc["apiVersion"]), "/")
			external := group == "generators.external-secrets.io" || group == "external-secrets.io" && strings.HasSuffix(fmt.Sprint(doc["kind"]), "ExternalSecret")
			if metadata, _ := doc["metadata"].(map[string]any); external || slices.Contains([]string{"repository", "repo-creds", "repository-write", "repo-write-creds"}, secretType(doc)) {
				writers[fmt.Sprintf("%s %v/%v", doc["kind"], metadata["namespace"], metadata["name"])] = doc
			}
		}
	}
	return writers
}

func secretType(doc map[string]any) string {
	if doc["kind"] == "SealedSecret" {
		spec, _ := doc["spec"].(map[string]any)
		doc, _ = spec["template"].(map[string]any)
	}
	metadata, _ := doc["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	value, _ := labels["argocd.argoproj.io/secret-type"].(string)
	return value
}

func TestHosting_GivesArgoCDTheClusterRepositoryOverSSHOnPort443FromTheSealedReadKey(t *testing.T) {
	in := testutil.HostingInputs(t)

	set := hostingSet(t, in)

	var repositories []map[string]string
	for _, doc := range argoCDCredentialWriters(t, set) {
		if opened := testutil.Unseal(t, in.SealedSecretsKeyPEM, doc); opened.Namespace == "argocd" && secretType(doc) == "repository" {
			repositories = append(repositories, opened.Data)
		}
	}
	assert.Equal(t, []map[string]string{{
		"type":          "git",
		"url":           "ssh://git@ssh.github.com:443/" + testutil.InitRepository + ".git",
		"sshPrivateKey": testutil.ReadKey(t),
	}}, repositories, "the data of each repository credential in argocd")
	assert.Equal(t, "ssh://git@ssh.github.com:443/"+testutil.InitRepository+".git", components.RepositorySSHURL(testutil.InitRepository))
}

func TestHosting_GivesTheInitJobTheWriteKeyInTheNamespaceItRunsIn(t *testing.T) {
	in := testutil.HostingInputs(t)

	set := hostingSet(t, in)

	sealed := namedDocument(t, testutil.Manifest(t, "mitstack-openbao-deploy-key", set.Inline), "SealedSecret", components.DeployKeySecret)
	opened := testutil.Unseal(t, in.SealedSecretsKeyPEM, sealed)
	assert.Equal(t, components.DeployKeyNamespace, opened.Namespace)
	assert.Equal(t, map[string]string{components.DeployKeyItem: testutil.WriteKey(t)}, opened.Data)
}

func TestHosting_RendersNoExternalSecretGeneratorOrOtherWriterOfArgoCDRepositoryCredentials(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))

	writers := slices.Sorted(maps.Keys(argoCDCredentialWriters(t, set)))

	assert.Equal(t, []string{"SealedSecret argocd/" + components.RepositoryCredentialName}, writers, "the objects that write an Argo CD repository credential")
}

func TestSeal_SealsAValueOnlyTheKeyPairOpensInTheStrictScopeOfItsSecret(t *testing.T) {
	_, keyPEM, certPEM := testutil.SealedSecretsKeyPair(t)

	file, err := components.Seal(certPEM, components.DeployKeyNamespace, components.DeployKeySecret, components.DeployKeyItem, []byte("a private key"))

	require.NoError(t, err)
	opened := testutil.Unseal(t, keyPEM, testutil.Documents(t, file)[0])
	assert.Equal(t, testutil.OpenedSecret{
		Namespace: components.DeployKeyNamespace, Name: components.DeployKeySecret,
		Data: map[string]string{components.DeployKeyItem: "a private key"},
	}, opened)
	in := testutil.HostingInputs(t)
	in.SealedSecretsKeyPEM, in.SealedSecretsCertPEM, in.SealedWriteKey = keyPEM, certPEM, file
	in.SealedReadKey, err = components.Seal(certPEM, components.RepositoryCredentialNamespace, components.RepositoryCredentialName, components.RepositoryCredentialItem, []byte("another"))
	require.NoError(t, err)
	_, err = components.Hosting(in)
	assert.NoError(t, err, "the hosting set refuses what Seal sealed")
}

func TestSealValue_SealsAValueTheControllerOpensAndOpenReadsOnlyUnderItsSecret(t *testing.T) {
	_, keyPEM, certPEM := testutil.SealedSecretsKeyPair(t)

	sealed, err := components.SealValue(certPEM, "argocd", "app-repository-shop", []byte("a private key"))

	require.NoError(t, err)
	doc := map[string]any{
		"kind":     "SealedSecret",
		"metadata": map[string]any{"namespace": "argocd", "name": "app-repository-shop"},
		"spec":     map[string]any{"encryptedData": map[string]any{"sshPrivateKey": sealed}},
	}
	assert.Equal(t, map[string]string{"sshPrivateKey": "a private key"}, testutil.Unseal(t, keyPEM, doc).Data, "what the controller opens")
	opened, err := components.Open(keyPEM, "argocd", "app-repository-shop", sealed)
	require.NoError(t, err)
	assert.Equal(t, "a private key", string(opened), "what Open reads")
	for _, other := range []struct{ namespace, name string }{{"argocd", "app-repository-other"}, {"mitstack-node", "app-repository-shop"}} {
		_, err := components.Open(keyPEM, other.namespace, other.name, sealed)
		assert.Error(t, err, "the value sealed for argocd/app-repository-shop opened as %s/%s", other.namespace, other.name)
	}
}

func TestNewDeployKey_MintsAFreshEd25519KeyWhosePrivateHalfMatchesThePublicHalfARepositoryLists(t *testing.T) {
	key, err := components.NewDeployKey("mitstack Argo CD")
	require.NoError(t, err)
	again, err := components.NewDeployKey("mitstack Argo CD")
	require.NoError(t, err)

	assert.Regexp(t, `^ssh-ed25519 [A-Za-z0-9+/]+=*$`, key.AuthorizedKey, "the public half GitHub is given")
	assert.Equal(t, key.AuthorizedKey, testutil.AuthorizedKey(t, string(key.PrivateKeyPEM)), "the public half of the OpenSSH private key")
	assert.NotEqual(t, key.AuthorizedKey, again.AuthorizedKey, "two calls minted the same key")
}

func podTemplates(t *testing.T, m components.Manifest) map[string]map[string]any {
	t.Helper()
	templates := map[string]map[string]any{}
	for _, doc := range testutil.Documents(t, m.Bytes) {
		switch doc["kind"] {
		case "Deployment", "StatefulSet", "DaemonSet", "Job":
			key := testutil.Field(t, doc, "metadata", "namespace").(string) + "/" + testutil.Field(t, doc, "metadata", "name").(string)
			templates[key] = testutil.Field(t, doc, "spec", "template").(map[string]any)
		}
	}
	return templates
}

func TestHosting_LabelsEveryPodTheAppLabelPolicyChecks(t *testing.T) {
	label := testutil.Documents(t, manifest(t, "mitstack-require-app-label").Bytes)[0]
	exempt := testutil.Field(t, label, "spec", "matchConstraints", "namespaceSelector", "matchExpressions", "0", "values").([]any)

	set := hostingSet(t, testutil.HostingInputs(t))

	checked := 0
	for _, m := range set.Served[len(components.Default().Served):] {
		for workload, template := range podTemplates(t, m) {
			if slices.Contains(exempt, any(strings.Split(workload, "/")[0])) {
				continue
			}
			checked++
			labels, _ := testutil.Field(t, template, "metadata", "labels").(map[string]any)
			assert.NotEmpty(t, labels["mitstack.dev/app"], "the admission policy refuses the pods of %s", workload)
		}
	}
	assert.GreaterOrEqual(t, checked, 7, "the hosting set runs fewer workloads than it renders")
}

func TestHosting_AddsToTheDefaultSetAndLeavesItAsItIs(t *testing.T) {
	def := components.Default()

	set := hostingSet(t, testutil.HostingInputs(t))

	assert.Equal(t, def.Served, set.Served[:len(def.Served)])
	assert.Equal(t, def.Inline, set.Inline[:len(def.Inline)])
	assert.Equal(t, def.TalosImages, set.TalosImages)
	assert.Equal(t, append(slices.Clone(def.UserVolumes), components.OpenBaoVolume), set.UserVolumes)
	assert.Equal(t, components.Default(), def, "rendering the hosting set changed the default set")
}

func TestHosting_RefusesInputsItCannotBoot(t *testing.T) {
	_, _, otherCert := testutil.SealedSecretsKeyPair(t)
	cases := map[string]struct {
		change func(*components.HostingInputs)
		want   string
	}{
		"a seal key of 31 bytes":       {func(in *components.HostingInputs) { in.SealKey = in.SealKey[:31] }, "the seal key is 31 bytes, want 32"},
		"a certificate of another key": {func(in *components.HostingInputs) { in.SealedSecretsCertPEM = otherCert }, "certifies another key"},
		"a write key sealed to another pair": {func(in *components.HostingInputs) {
			in.SealedWriteKey = testutil.SealedWriteKey(t, otherCert, testutil.WriteKey(t))
		}, "the sealed write key is not sealed to the Sealed Secrets key pair"},
		"a write key in another namespace": {func(in *components.HostingInputs) {
			in.SealedWriteKey = bytes.Replace(in.SealedWriteKey, []byte("namespace: "+components.DeployKeyNamespace), []byte("namespace: default"), 1)
		}, "want bitnami.com/v1alpha1 SealedSecret mitstack-node/" + components.DeployKeySecret},
		"a read key sealed to another pair": {func(in *components.HostingInputs) {
			in.SealedReadKey = testutil.SealedReadKey(t, otherCert, testutil.ReadKey(t))
		}, "the sealed read key is not sealed to the Sealed Secrets key pair"},
		"a read key under another name": {func(in *components.HostingInputs) {
			in.SealedReadKey = bytes.Replace(in.SealedReadKey, []byte("name: "+components.RepositoryCredentialName), []byte("name: other"), 1)
		}, "want bitnami.com/v1alpha1 SealedSecret argocd/" + components.RepositoryCredentialName},
		"a read key with a username sealed beside it": {func(in *components.HostingInputs) {
			item := regexp.MustCompile(`(?m)^(\s*)` + components.RepositoryCredentialItem + `:`)
			in.SealedReadKey = item.ReplaceAll(in.SealedReadKey, []byte("${1}username: c2VhbGVk\n${1}"+components.RepositoryCredentialItem+":"))
		}, "the sealed read key's encryptedData holds 2 items, want only " + components.RepositoryCredentialItem},
		"an init Job image named by tag alone": {func(in *components.HostingInputs) { in.Init.ToolsImage = "ghcr.io/x/tools:v1" }, "OpenBao's init Job: tools image"},
		"a write key file with a second object": {func(in *components.HostingInputs) {
			in.SealedWriteKey = append(in.SealedWriteKey, []byte("---\napiVersion: v1\nkind: Secret\n")...)
		}, "more than one document"},
		"two nodes":              {func(in *components.HostingInputs) { in.Nodes = in.Nodes[:2] }, "2 nodes are named, want one for each of OpenBao's 3 members"},
		"a node named twice":     {func(in *components.HostingInputs) { in.Nodes = []string{"a", "b", "a"} }, "a node is named twice"},
		"a node name with a dot": {func(in *components.HostingInputs) { in.Nodes = []string{"a", "b", "c.d"} }, `"c.d" is not a DNS-1123 label`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			in := testutil.HostingInputs(t)
			tc.change(&in)

			_, err := components.Hosting(in)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestHosting_ServesOpenBaoACertificateForEveryAddressItsMembersAndClientsDial(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	config := testutil.Field(t, namedDocument(t, testutil.Manifest(t, "openbao", set.Served), "ConfigMap", "openbao-config"), "data", "extraconfig-from-values.hcl").(string)

	cert := namedDocument(t, testutil.Manifest(t, "mitstack-hosting-tls", set.Served), "Certificate", "openbao-tls")

	assert.Equal(t, map[string]any{"group": "cert-manager.io", "kind": "ClusterIssuer", "name": "openbao-ca"}, testutil.Field(t, cert, "spec", "issuerRef"))
	var patterns []string
	for _, name := range testutil.Field(t, cert, "spec", "dnsNames").([]any) {
		patterns = append(patterns, "^"+strings.ReplaceAll(regexp.QuoteMeta(name.(string)), `\*`, `[a-z0-9-]+`)+"$")
	}
	_, initEnv := initJob(t, set)
	initAddr, err := url.Parse(initEnv["MITSTACK_OPENBAO_ADDR"])
	require.NoError(t, err)
	hosts := []string{"openbao.openbao.svc", initAddr.Hostname()}
	for _, m := range regexp.MustCompile(`leader_api_addr = "https://([^:"]+):8200"`).FindAllStringSubmatch(config, -1) {
		hosts = append(hosts, m[1])
	}
	require.Len(t, hosts, 2+components.OpenBaoMembers)
	for _, target := range testutil.Field(t, testutil.ScrapeJobs(t, collectorDocs(t, set, testutil.TelemetryExport()))["openbao"], "static_configs").([]any) {
		hosts = append(hosts, strings.Split(testutil.Field(t, target, "targets", "0").(string), ":")[0])
	}
	for _, host := range hosts {
		assert.True(t, slices.ContainsFunc(patterns, func(p string) bool { return regexp.MustCompile(p).MatchString(host) }), "the certificate does not name %s", host)
	}
	assert.Contains(t, testutil.Field(t, cert, "spec", "ipAddresses"), "127.0.0.1", "the probes dial OpenBao on the loopback address")
}

func TestHosting_KeepsEachAuthoritysKeyInTheTrustNamespacePublishesItsCertificateEverywhereAndIssuesOnlyWhereItServes(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	tls := testutil.Manifest(t, "mitstack-hosting-tls", set.Served)
	for name, ca := range map[string]map[string]any{"openbao-ca": namedDocument(t, tls, "Certificate", "openbao-ca"), "mitstack-database-ca": namedDocument(t, tls, "Certificate", "mitstack-database-ca")} {
		assert.Equal(t, []any{"mitstack-trust", true, name}, []any{testutil.Field(t, ca, "metadata", "namespace"), testutil.Field(t, ca, "spec", "isCA"), testutil.Field(t, ca, "spec", "secretName")})
		assert.Equal(t, map[string]any{"ca": map[string]any{"secretName": name}}, namedDocument(t, tls, "ClusterIssuer", name)["spec"])
		assert.Equal(t, map[string]any{"sources": []any{map[string]any{"secret": map[string]any{"name": name, "key": "tls.crt"}}}, "target": map[string]any{"configMap": map[string]any{"key": "ca.crt"}}}, namedDocument(t, tls, "Bundle", name)["spec"])
	}
	assert.Contains(t, string(testutil.Manifest(t, "cert-manager", set.Served).Bytes), "--cluster-resource-namespace=mitstack-trust\n")
	assert.Contains(t, string(testutil.Manifest(t, "trust-manager", set.Served).Bytes), `"--trust-namespace=mitstack-trust"`)
	policy := namedDocument(t, tls, "ValidatingPolicy", "mitstack-restrict-trust-issuers")
	assert.Equal(t, []any{[]any{"Deny"}, []any{"certificates", "certificaterequests"}}, []any{testutil.Field(t, policy, "spec", "validationActions"), testutil.Field(t, policy, "spec", "matchConstraints", "resourceRules", "0", "resources")})
	for ns, labels := range map[string]map[string]any{"openbao": {}, "app-postgres": {"mitstack.dev/database-slice": "true"}, "app-shop": {}} {
		for issuer, at := range map[string]string{"openbao-ca": "openbao", "mitstack-database-ca": "app-postgres", "letsencrypt-production": "*"} {
			for _, kind := range []string{"ClusterIssuer", "Issuer"} {
				assert.Equal(t, kind == "Issuer" || at == "*" || at == ns, testutil.Admits(t, policy, map[string]any{"spec": map[string]any{"issuerRef": map[string]any{"kind": kind, "name": issuer}}}, map[string]any{"metadata": map[string]any{"name": ns, "labels": labels}}), "a Certificate from the %s %s in %s", kind, issuer, ns)
			}
		}
	}
}

func initJob(t *testing.T, set components.Set) (testutil.CiliumEndpoint, map[string]string) {
	t.Helper()
	job := namedDocument(t, testutil.Manifest(t, "mitstack-openbao-init", set.Inline), "Job", "mitstack-openbao-init")
	env := testutil.ContainerEnv(t, testutil.Field(t, job, "spec", "template", "spec", "containers", "0"))
	return testutil.Endpoint(testutil.Field(t, job, "metadata", "namespace").(string), nil, testutil.Labels(t, job, "spec", "template", "metadata", "labels")), env
}

func TestHosting_TheInitJobTrustsTheSSHHostKeysArgoCDTrustsForGitHubOn443(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	argo := namedDocument(t, testutil.Manifest(t, "argocd", set.Served), "ConfigMap", "argocd-ssh-known-hosts-cm")
	init := namedDocument(t, testutil.Manifest(t, "mitstack-openbao-init", set.Inline), "ConfigMap", "mitstack-openbao-init")

	onPort443 := func(knownHosts string) []string {
		var lines []string
		for line := range strings.Lines(knownHosts) {
			if strings.HasPrefix(line, "[ssh.github.com]:443 ") {
				lines = append(lines, strings.TrimSpace(line))
			}
		}
		return lines
	}

	want := onPort443(testutil.Field(t, argo, "data", "ssh_known_hosts").(string))
	require.NotEmpty(t, want, "Argo CD trusts no host key for ssh.github.com on 443")
	assert.Equal(t, want, onPort443(testutil.Field(t, init, "data", "known_hosts").(string)))
}

func TestHosting_LetsTheInitJobReachOnlyClusterDNSOpenBaoAndGitHubsSSHOn443AndOpenBaoTakeItsCalls(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	initPod, env := initJob(t, set)
	repository, err := url.Parse(env["MITSTACK_REPOSITORY_URL"])
	require.NoError(t, err)
	github := repository.Hostname()
	require.Equal(t, "ssh.github.com", github, "the host the init Job pushes to")
	policy := namedDocument(t, testutil.Manifest(t, "mitstack-hosting-flows", set.Served), "CiliumClusterwideNetworkPolicy", "mitstack-hosting-flows")
	pods := map[string]testutil.CiliumEndpoint{
		"cluster DNS":  testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
		"OpenBao":      testutil.Endpoint("openbao", nil, map[string]string{"app.kubernetes.io/name": "openbao", "component": "server"}),
		"the init Job": initPod,
	}

	initFlows, openBaoFlows := testutil.Grants(t, policy, pods, "the init Job"), testutil.Grants(t, policy, pods, "OpenBao")

	assert.Equal(t, []string{
		"egress to " + github + " on 443/TCP",
		"egress with OpenBao on 8200/TCP 15008/TCP",
		"egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy",
	}, initFlows, "the init Job's flows")
	assert.Contains(t, openBaoFlows, "ingress with the init Job on 8200/TCP 15008/TCP", "OpenBao refuses the init Job's calls")
}

// talosSecrets is the hosting set's manifests with the Talos secrets CronJobs a release adds to them.
func talosSecrets(t *testing.T) (components.Set, components.Manifest) {
	t.Helper()
	escrow, err := components.TalosSecrets(testutil.ToolsImage, testutil.InitRepository)
	require.NoError(t, err)
	return hostingSet(t, testutil.HostingInputs(t)), escrow
}

func cronJobPod(t *testing.T, escrow components.Manifest, name string) map[string]any {
	t.Helper()
	cronJob := namedDocument(t, escrow, "CronJob", name)
	return testutil.Field(t, cronJob, "spec", "jobTemplate", "spec", "template").(map[string]any)
}

// podSpecs are the pod templates of every workload in manifests, a CronJob's included, by namespace/kind/name.
func podSpecs(t *testing.T, manifests []components.Manifest) map[string]map[string]any {
	t.Helper()
	templates := map[string]map[string]any{}
	for _, m := range manifests {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			path := []string{"spec", "template"}
			switch doc["kind"] {
			case "Deployment", "StatefulSet", "DaemonSet", "Job":
			case "CronJob":
				path = []string{"spec", "jobTemplate", "spec", "template"}
			default:
				continue
			}
			namespace, _ := testutil.Field(t, doc, "metadata").(map[string]any)["namespace"].(string)
			templates[fmt.Sprintf("%s/%s/%s", namespace, doc["kind"], testutil.Field(t, doc, "metadata", "name"))] = testutil.Field(t, doc, path...).(map[string]any)
		}
	}
	return templates
}

func TestHosting_GivesNoPodBothTheWriteKeyAndATalosIdentity(t *testing.T) {
	set, escrow := talosSecrets(t)
	manifests := slices.Concat(set.Served, set.Inline, []components.Manifest{escrow})
	talosIdentities := map[string]bool{}
	for _, m := range manifests {
		for _, doc := range testutil.Kind(testutil.Documents(t, m.Bytes), "ServiceAccount") {
			if doc["apiVersion"] == "talos.dev/v1alpha1" {
				talosIdentities[testutil.Field(t, doc, "metadata", "namespace").(string)+"/"+testutil.Field(t, doc, "metadata", "name").(string)] = true
			}
		}
	}

	holders := map[string][]string{}
	for workload, template := range podSpecs(t, manifests) {
		namespace := strings.Split(workload, "/")[0]
		volumes, _ := testutil.Field(t, template, "spec").(map[string]any)["volumes"].([]any)
		for _, v := range volumes {
			secret, ok := v.(map[string]any)["secret"].(map[string]any)
			if !ok {
				continue
			}
			name := namespace + "/" + secret["secretName"].(string)
			switch {
			case name == components.DeployKeyNamespace+"/"+components.DeployKeySecret:
				holders[workload] = append(holders[workload], "the write key")
			case talosIdentities[name]:
				holders[workload] = append(holders[workload], "a Talos identity")
			}
		}
	}

	assert.Equal(t, []string{"a Talos identity"}, holders["mitstack-node/CronJob/mitstack-talos-secrets-seal"])
	assert.Equal(t, []string{"the write key"}, holders["mitstack-node/CronJob/mitstack-talos-secrets-push"])
	for workload, powers := range holders {
		assert.Len(t, powers, 1, "%s holds %v", workload, powers)
	}
}

func TestHosting_LetsTheTalosSecretsSealReachItsNodesTalosAPIAndTheAPIServerAloneAndThePushGitHubsSSHOn443Alone(t *testing.T) {
	set, escrow := talosSecrets(t)
	endpoint := func(name string) testutil.CiliumEndpoint {
		return testutil.Endpoint("mitstack-node", nil, testutil.Labels(t, cronJobPod(t, escrow, name), "metadata", "labels"))
	}
	seal, push := endpoint("mitstack-talos-secrets-seal"), endpoint("mitstack-talos-secrets-push")
	policy := namedDocument(t, testutil.Manifest(t, "mitstack-hosting-flows", set.Served), "CiliumClusterwideNetworkPolicy", "mitstack-hosting-flows")

	sealFlows, pushFlows := hostingEgress(t, seal), hostingEgress(t, push)

	assert.Equal(t, []string{"egress to entity host", "egress to entity kube-apiserver"}, sealFlows, "the seal's flows")
	assert.Equal(t, []string{
		"egress to ssh.github.com on 443/TCP",
		"egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy",
	}, pushFlows, "the push's flows")
	var hostPorts []any
	for _, spec := range ciliumSpecs(policy) {
		if !seal.SelectedBy(t, testutil.Field(t, spec, "endpointSelector")) {
			continue
		}
		for _, rule := range listOf(spec.(map[string]any)["egress"]) {
			if admitsEntity(map[string]any{"fromEntities": rule.(map[string]any)["toEntities"]}, "host") {
				hostPorts = append(hostPorts, rule.(map[string]any)["toPorts"])
			}
		}
	}
	assert.Equal(t, []any{[]any{map[string]any{"ports": []any{map[string]any{"port": "50000", "protocol": "TCP"}}}}}, hostPorts,
		"the seal reaches its node on a port beside the Talos API's")
}

func TestHosting_IssuesAppCertificatesFromLetsEncryptProductionThroughTraefikAfterCertManagersWebhook(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	issuers := map[string]map[string]any{}
	for _, m := range slices.Concat(set.Served, set.Inline) {
		for _, doc := range testutil.Kind(testutil.Documents(t, m.Bytes), "ClusterIssuer") {
			issuers[testutil.Field(t, doc, "metadata", "name").(string)] = doc
			assert.Greater(t, m.TalosName(), testutil.Manifest(t, "cert-manager", set.Served).TalosName(), "Talos applies a ClusterIssuer before cert-manager's webhook, which abandons the pass")
		}
	}

	require.Contains(t, issuers, "letsencrypt-production")
	assert.Equal(t, map[string]any{"acme": map[string]any{
		"server":              "https://acme-v02.api.letsencrypt.org/directory",
		"privateKeySecretRef": map[string]any{"name": "letsencrypt-production-account-key"},
		"solvers": []any{map[string]any{"http01": map[string]any{"ingress": map[string]any{
			"ingressClassName": "traefik",
			"serviceType":      "ClusterIP",
			"podTemplate":      map[string]any{"metadata": map[string]any{"labels": map[string]any{"mitstack.dev/app": "acme-http01-solver"}}},
		}}}},
	}}, issuers["letsencrypt-production"]["spec"])
}

func hostingEgress(t *testing.T, pod testutil.CiliumEndpoint) []string {
	flows := testutil.Documents(t, testutil.Manifest(t, "mitstack-hosting-flows", hostingSet(t, testutil.HostingInputs(t)).Served).Bytes)
	pods := map[string]testutil.CiliumEndpoint{
		"cluster DNS": testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
		"OpenBao":     testutil.Endpoint("openbao", nil, map[string]string{"app.kubernetes.io/name": "openbao"}),
		"an app":      testutil.Endpoint("app-shop", map[string]string{"mitstack.dev/subscription": "sub_1"}, map[string]string{"mitstack.dev/app": "shop"}),
		"the pod":     pod,
	}
	var grants []string
	for _, policy := range flows {
		grants = append(grants, testutil.Grants(t, policy, pods, "the pod")...)
	}
	slices.Sort(grants)
	return slices.DeleteFunc(slices.Compact(grants), func(g string) bool { return !strings.HasPrefix(g, "egress") })
}

func TestHosting_LetsCertManagerReachOnlyTheAPIServerClusterDNSLetsEncryptsTwoACMEAPIsAWSSTSAndRoute53On443AndAppHostnamesOn80(t *testing.T) {
	assert.Equal(t, []string{
		"egress to *.apps.mitstack.dev on 80/TCP",
		"egress to acme-staging-v02.api.letsencrypt.org on 443/TCP",
		"egress to acme-v02.api.letsencrypt.org on 443/TCP",
		"egress to entity kube-apiserver",
		"egress to route53.amazonaws.com on 443/TCP",
		"egress to sts.*.amazonaws.com on 443/TCP",
		"egress to sts.amazonaws.com on 443/TCP",
		"egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy",
	}, hostingEgress(t, testutil.Endpoint("cert-manager", nil, map[string]string{"app.kubernetes.io/name": "cert-manager", "app.kubernetes.io/component": "controller", "mitstack.dev/app": "cert-manager"})), "cert-manager's flows")
}

func TestHosting_LetsNoCertManagerPodButTheControllerReachLetsEncryptsStagingAPIAWSSTSOrRoute53(t *testing.T) {
	before := []string{"egress to *.apps.mitstack.dev on 80/TCP", "egress to acme-v02.api.letsencrypt.org on 443/TCP", "egress to entity kube-apiserver", "egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy"}
	for name, labels := range map[string]map[string]string{
		"the CA injector": {"app.kubernetes.io/name": "cainjector", "app.kubernetes.io/component": "cainjector", "mitstack.dev/app": "cert-manager-cainjector"},
		"the webhook":     {"app.kubernetes.io/name": "webhook", "app.kubernetes.io/component": "webhook", "mitstack.dev/app": "cert-manager-webhook"},
		"trust-manager":   {"app.kubernetes.io/name": "trust-manager", "mitstack.dev/app": "trust-manager"},
	} {
		assert.Equal(t, before, hostingEgress(t, testutil.Endpoint("cert-manager", nil, labels)), "%s's flows, since only the controller solves a DNS-01 challenge", name)
	}
}

func TestHosting_CertManagersControllerRunsAsTheAccountTheKitNamesAndChecksADNS01RecordThroughClusterDNSAlone(t *testing.T) {
	docs := testutil.Documents(t, testutil.Manifest(t, "cert-manager", hostingSet(t, testutil.HostingInputs(t)).Served).Bytes)

	controller := testutil.Named(t, docs, "Deployment", "cert-manager")
	containers := testutil.Field(t, controller, "spec", "template", "spec", "containers").([]any)

	assert.Equal(t, components.CertManagerNamespace, testutil.Field(t, controller, "metadata", "namespace"), "cert-manager's controller namespace")
	assert.Equal(t, components.CertManagerAccount, testutil.Field(t, controller, "spec", "template", "spec", "serviceAccountName"), "cert-manager's controller account")
	require.Len(t, containers, 1, "cert-manager's controller containers")
	args := testutil.Field(t, containers[0], "args").([]any)
	assert.Contains(t, args, "--dns01-recursive-nameservers-only", "cert-manager's controller args = %v; want its DNS-01 self-check to ask cluster DNS, since the flows let it reach no other name server", args)
	assert.False(t, slices.ContainsFunc(args, func(a any) bool { return strings.HasPrefix(a.(string), "--dns01-recursive-nameservers=") }), "cert-manager's controller args = %v; want no recursive name server named, so it asks the cluster DNS its pod resolves through", args)
}

func TestHosting_LetsExternalSecretsReachOnlyTheAPIServerClusterDNSOpenBaoAndAWSSTSECRAndSSMByNameOn443(t *testing.T) {
	assert.Equal(t, []string{
		"egress to api.ecr.*.amazonaws.com on 443/TCP",
		"egress to entity kube-apiserver",
		"egress to ssm.*.amazonaws.com on 443/TCP",
		"egress to sts.*.amazonaws.com on 443/TCP",
		"egress to sts.amazonaws.com on 443/TCP",
		"egress with OpenBao on 8200/TCP 15008/TCP",
		"egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy",
	}, hostingEgress(t, testutil.Endpoint("external-secrets", nil, map[string]string{"app.kubernetes.io/name": "external-secrets", "mitstack.dev/app": "external-secrets"})), "External Secrets' flows")
}

func TestHosting_KeepsTheMembersAloneOnOpenBaosClusterPortAndEveryoneOffItsOtherPorts(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	policy := namedDocument(t, testutil.Manifest(t, "mitstack-hosting-mesh", set.Served), "AuthorizationPolicy", "mitstack-openbao-ports")
	member, secrets := "cluster.local/ns/openbao/sa/openbao", "cluster.local/ns/external-secrets/sa/external-secrets"

	assert.False(t, testutil.Denies(t, policy, member, 8201), "a member's call to the cluster port")
	assert.False(t, testutil.Denies(t, policy, secrets, 8200), "External Secrets' call to the API")
	assert.True(t, testutil.Denies(t, policy, secrets, 8201), "External Secrets' call to the cluster port")
	assert.True(t, testutil.Denies(t, policy, member, 8202), "a call to a port OpenBao's flows do not name")
}

func TestHosting_ServesTraefikOnNodePorts30080And30081OnEveryNode(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))
	traefik := testutil.Manifest(t, "traefik", set.Served)

	service := namedDocument(t, traefik, "Service", "traefik")

	assert.Equal(t, "NodePort", testutil.Field(t, service, "spec", "type"))
	assert.Equal(t, "Local", testutil.Field(t, service, "spec", "externalTrafficPolicy"))
	nodePorts := map[any]any{}
	for _, port := range testutil.Field(t, service, "spec", "ports").([]any) {
		nodePorts[testutil.Field(t, port, "targetPort")] = testutil.Field(t, port, "nodePort")
	}
	assert.Equal(t, map[any]any{"web": 30080, "websecure": 30081}, nodePorts)
	namedDocument(t, traefik, "DaemonSet", "traefik")
}

func TestHosting_TraefikTrustsTheLoadBalancersProxyProtocolOnWebAndWebsecureFromTheIngressLoadBalancerAlone(t *testing.T) {
	committed, err := components.HostingServed().PublishingIngress([]netip.Addr{netip.MustParseAddr("198.51.100.7")})
	require.NoError(t, err)

	for name, served := range map[string][]components.Manifest{
		"the set every gateway serves": hostingSet(t, testutil.HostingInputs(t)).Served,
		"the set a block commits":      committed.Served,
	} {
		daemonSet := namedDocument(t, testutil.Manifest(t, "traefik", served), "DaemonSet", "traefik")
		var proxyArgs []string
		for _, container := range testutil.Field(t, daemonSet, "spec", "template", "spec", "containers").([]any) {
			for _, arg := range listOf(container.(map[string]any)["args"]) {
				if strings.Contains(arg.(string), "proxyProtocol") {
					proxyArgs = append(proxyArgs, arg.(string))
				}
			}
		}

		assert.ElementsMatch(t, []string{
			"--entryPoints.web.proxyProtocol.trustedIPs=10.0.0.4/32",
			"--entryPoints.websecure.proxyProtocol.trustedIPs=10.0.0.4/32",
		}, proxyArgs, "the PROXY protocol arguments of Traefik in %s", name)
	}
}

func TestHosting_RefusesATraefikRenderThatTrustsAProxyHeaderFromMoreThanOneHostAndNamesWhatItTrusts(t *testing.T) {
	served := testutil.Manifest(t, "traefik", components.HostingServed().Served).Bytes
	bothTrust := "proxyProtocol.trustedIPs=10.0.0.4/32"
	webTrust := "--entryPoints.web." + bothTrust
	for _, tc := range []struct {
		name, old, new, want string
	}{
		{"both entry points trusting the subnet the nodes join", bothTrust, "proxyProtocol.trustedIPs=10.0.0.0/24", "want the ingress load balancer's address alone"},
		{"both entry points trusting a second host beside the load balancer", bothTrust, bothTrust + ",10.0.0.2/32",
			`trusts PROXY headers from "10.0.0.4/32,10.0.0.2/32"`},
		{"web trusting another host than websecure", webTrust, "--entryPoints.web.proxyProtocol.trustedIPs=10.0.0.2/32", "want [web websecure] trusting the same one host"},
		{"web trusting no host at all", webTrust, "--entryPoints.web.address=:8000/tcp", "want [web websecure] trusting the same one host"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			render := bytes.ReplaceAll(served, []byte(tc.old), []byte(tc.new))
			require.NotEqual(t, served, render, "the render with %s", tc.name)

			_, err := components.TrustedProxySender(render)

			assert.ErrorContains(t, err, tc.want)
		})
	}
}

const publishedServiceArg = "--providers.kubernetesingress.ingressendpoint.publishedservice=traefik/traefik"

func withoutIngressEndpoint(t *testing.T, traefik components.Manifest) []map[string]any {
	t.Helper()
	docs := testutil.Documents(t, traefik.Bytes)
	for _, daemonSet := range testutil.Kind(docs, "DaemonSet") {
		for _, container := range testutil.Field(t, daemonSet, "spec", "template", "spec", "containers").([]any) {
			c := container.(map[string]any)
			c["args"] = slices.DeleteFunc(listOf(c["args"]), func(arg any) bool { return strings.Contains(arg.(string), ".ingressendpoint.") })
		}
	}
	return docs
}

func TestHosting_TraefikPublishesTheAddressItIsGivenOnEveryIngressInPlaceOfItsNodesAddressesAndChangesNothingElse(t *testing.T) {
	served := components.HostingServed()

	publishing, err := served.PublishingIngress([]netip.Addr{netip.MustParseAddr("198.51.100.7")})

	require.NoError(t, err)
	before, after := testutil.Manifest(t, "traefik", served.Served), testutil.Manifest(t, "traefik", publishing.Served)
	assert.Equal(t, []string{testutil.PublishedAddressArg + "198.51.100.7"}, testutil.IngressEndpointArgs(t, after), "what Traefik writes into an Ingress's status")
	assert.Equal(t, []string{publishedServiceArg}, testutil.IngressEndpointArgs(t, before), "the set every gateway serves stays the chart's render")
	assert.Equal(t, withoutIngressEndpoint(t, before), withoutIngressEndpoint(t, after), "every other field of the Traefik manifest")
	for i, m := range served.Served {
		if m.Name != "traefik" {
			assert.Equal(t, m, publishing.Served[i], "the served manifest %s", m.Name)
		}
	}
	assert.Equal(t, served.Inline, publishing.Inline, "the inline manifests")
}

func TestHosting_RefusesAnIngressAddressTraefikCannotPublishAndNamesIt(t *testing.T) {
	first, second := netip.MustParseAddr("198.51.100.7"), netip.MustParseAddr("198.51.100.8")
	for _, tc := range []struct {
		name      string
		addresses []netip.Addr
		want      []string
	}{
		{"an output that maps two locations, since Traefik writes one address", []netip.Addr{first, second}, []string{"198.51.100.7", "cannot publish 198.51.100.8"}},
		{"no address at all", nil, []string{"no address"}},
		{"an address that is none", []netip.Addr{{}}, []string{"invalid"}},
		{"the address that names no host", []netip.Addr{netip.IPv4Unspecified()}, []string{"0.0.0.0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			publishing, err := components.HostingServed().PublishingIngress(tc.addresses)

			require.Error(t, err)
			for _, want := range tc.want {
				assert.ErrorContains(t, err, want)
			}
			assert.Empty(t, publishing.Served, "the set a refusal hands back")
		})
	}
}

func TestHosting_RefusesATraefikManifestThatDoesNotHoldTheChartsPublishedServiceArgumentOnce(t *testing.T) {
	for _, times := range []int{0, 2} {
		set := components.HostingServed()
		set.Served = slices.Clone(set.Served)
		i := slices.IndexFunc(set.Served, func(m components.Manifest) bool { return m.Name == "traefik" })
		set.Served[i].Bytes = bytes.ReplaceAll(set.Served[i].Bytes, []byte(publishedServiceArg), []byte(strings.Repeat(publishedServiceArg+" ", times)))

		_, err := set.PublishingIngress([]netip.Addr{netip.MustParseAddr("198.51.100.7")})

		assert.ErrorContains(t, err, fmt.Sprintf("names its published Service %d times, want once", times))
	}
}

func TestDefault_ASetWithoutTraefikPublishesNoIngressAddressAndComesBackAsItIs(t *testing.T) {
	set := components.Default()

	publishing, err := set.PublishingIngress(nil)

	require.NoError(t, err)
	assert.Equal(t, set, publishing)
}

func toleratesControlPlane(t *testing.T, template map[string]any) bool {
	t.Helper()
	tolerations, _ := testutil.Field(t, template, "spec").(map[string]any)["tolerations"].([]any)
	for _, toleration := range tolerations {
		tol := toleration.(map[string]any)
		key, effect := tol["key"], tol["effect"]
		anyKey := key == nil && tol["operator"] == "Exists"
		if (key == "node-role.kubernetes.io/control-plane" || anyKey) && (effect == "NoSchedule" || effect == nil) {
			return true
		}
	}
	return false
}

func TestHosting_RunsOpenBaosMembersOnTheTaintedControlPlaneNodesAndEveryOtherHostingWorkloadOnTheWorkers(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))

	members := podTemplates(t, testutil.Manifest(t, "openbao", set.Served))["openbao/openbao"]
	require.NotNil(t, members, "the openbao manifest has no openbao/openbao workload")
	assert.True(t, toleratesControlPlane(t, members), "OpenBao's members cannot run on the control-plane nodes their volumes are pinned to")
	for _, name := range []string{"traefik", "cert-manager", "trust-manager", "external-secrets", "sealed-secrets", "argocd", "mitstack-openbao-init", "plugin-barman-cloud"} {
		templates := podTemplates(t, testutil.Manifest(t, name, set.Served, set.Inline))
		assert.NotEmpty(t, templates, "the %s manifest renders no workload", name)
		for workload, template := range templates {
			assert.False(t, toleratesControlPlane(t, template), "%s runs on the control-plane nodes", workload)
		}
	}
}

func ingressPorts(t *testing.T, item map[string]any) []string {
	t.Helper()
	var ports []string
	for _, rule := range listOf(item["toPorts"]) {
		for _, port := range listOf(rule.(map[string]any)["ports"]) {
			ports = append(ports, fmt.Sprint(port.(map[string]any)["port"]))
		}
	}
	return ports
}

func listOf(v any) []any {
	list, _ := v.([]any)
	return list
}

func admitsEntity(item map[string]any, entity string) bool {
	return slices.Contains(listOf(item["fromEntities"]), any(entity))
}

func admitsControlPlaneNodes(item map[string]any) bool {
	return slices.ContainsFunc(listOf(item["fromNodes"]), func(selector any) bool {
		labels, _ := selector.(map[string]any)["matchLabels"].(map[string]any)
		return len(labels) == 1 && labels["node-role.kubernetes.io/control-plane"] == ""
	})
}

func ciliumSpecs(doc map[string]any) []any {
	if spec, ok := doc["spec"].(map[string]any); ok {
		return []any{spec}
	}
	return listOf(doc["specs"])
}

func apiServerIngressFaults(t *testing.T, set components.Set) (faults []string, items int) {
	t.Helper()
	for _, m := range slices.Concat(set.Served, set.Inline) {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			if doc["kind"] != "CiliumNetworkPolicy" && doc["kind"] != "CiliumClusterwideNetworkPolicy" {
				continue
			}
			for _, spec := range ciliumSpecs(doc) {
				ingress := listOf(spec.(map[string]any)["ingress"])
				for _, raw := range ingress {
					item := raw.(map[string]any)
					if !admitsEntity(item, "kube-apiserver") {
						continue
					}
					items++
					ports := ingressPorts(t, item)
					where := fmt.Sprintf("%v in %s %v", ports, m.Name, spec.(map[string]any)["description"])
					if _, both := item["fromNodes"]; both {
						faults = append(faults, "one item combines fromEntities and fromNodes, which Cilium refuses, at "+where)
					}
					if !slices.ContainsFunc(ingress, func(other any) bool {
						return admitsControlPlaneNodes(other.(map[string]any)) && slices.Equal(ingressPorts(t, other.(map[string]any)), ports)
					}) {
						faults = append(faults, "no fromNodes item admits the control-plane nodes to "+where)
					}
					for _, other := range ingress {
						otherPorts := ingressPorts(t, other.(map[string]any))
						for _, entity := range []string{"remote-node", "host", "world", "cluster", "all"} {
							if admitsEntity(other.(map[string]any), entity) && (otherPorts == nil || slices.ContainsFunc(otherPorts, func(p string) bool { return slices.Contains(ports, p) })) {
								faults = append(faults, fmt.Sprintf("%s reaches %s", entity, where))
							}
						}
					}
				}
			}
		}
	}
	return faults, items
}

func TestHosting_AdmitsTheAPIServerToEveryWebhookPortFromTheControlPlaneNodesAndNoOtherNodeOrTheWorld(t *testing.T) {
	for _, tc := range []struct {
		name         string
		set          components.Set
		apiServerUse bool
	}{
		{"the default set", components.Default(), false},
		{"the hosting set", hostingSet(t, testutil.HostingInputs(t)), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := namedDocument(t, testutil.Manifest(t, "cilium", tc.set.Served), "ConfigMap", "cilium-config")

			faults, items := apiServerIngressFaults(t, tc.set)

			assert.Empty(t, faults)
			assert.Equal(t, tc.apiServerUse, items > 0, "ingress items that admit the API server: %d", items)
			assert.Equal(t, "true", testutil.Field(t, config, "data", "enable-node-selector-labels"), "Cilium gives a node an identity by its labels")
			assert.Equal(t, "node-role.kubernetes.io/control-plane", testutil.Field(t, config, "data", "node-labels"), "the node label Cilium's identities carry")
		})
	}
}

func TestHosting_AppliesTheBarmanCloudPluginsCertificatesAfterCertManagersWebhook(t *testing.T) {
	set := hostingSet(t, testutil.HostingInputs(t))

	plugin := testutil.Manifest(t, "plugin-barman-cloud", set.Served)

	assert.Greater(t, plugin.TalosName(), testutil.Manifest(t, "cert-manager", set.Served).TalosName(), "Talos applies a Certificate before cert-manager's webhook, which abandons the pass")
}
