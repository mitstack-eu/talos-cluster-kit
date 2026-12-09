package controlplane_test

// The builder embeds the kit's configuration with the plane's own manifests, and the gateway runs the kit's cloud-config.

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"mime"
	"mime/multipart"
	"net/mail"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/cryptotest"
	"text/template"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/image"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

type mergeRule struct {
	Name     string   `yaml:"name"`
	Settings []string `yaml:"settings"`
}

type renderedCloudConfig struct {
	MergeHow   []mergeRule    `yaml:"merge_how"`
	WriteFiles []renderedFile `yaml:"write_files"`
	RunCmd     [][]string     `yaml:"runcmd"`
}

type renderedFile struct {
	Path        string `yaml:"path"`
	Permissions string `yaml:"permissions"`
	Content     string `yaml:"content"`
	Encoding    string `yaml:"encoding"`
}

func decodeCloudConfig(t *testing.T, data string) renderedCloudConfig {
	t.Helper()
	require.True(t, strings.HasPrefix(data, "#cloud-config\n"), "a cloud-config opens with its header")
	var c renderedCloudConfig
	require.NoError(t, yaml.Unmarshal([]byte(data), &c))
	return c
}

func (c renderedCloudConfig) file(t *testing.T, path string) renderedFile {
	t.Helper()
	for _, f := range c.WriteFiles {
		if f.Path != path {
			continue
		}
		switch f.Encoding {
		case "":
		case "gz+b64":
			zipped, err := base64.StdEncoding.DecodeString(f.Content)
			require.NoError(t, err, "the base64 of %s", path)
			r, err := gzip.NewReader(bytes.NewReader(zipped))
			require.NoError(t, err, "the gzip of %s", path)
			plain, err := io.ReadAll(r)
			require.NoError(t, err, "the gzip of %s", path)
			f.Content, f.Encoding = string(plain), ""
		default:
			require.Failf(t, "unknown encoding", "%s is in the encoding %q, which this test does not decode", path, f.Encoding)
		}
		return f
	}
	require.Failf(t, "no such file", "the cloud-config writes no %s", path)
	return renderedFile{}
}

// gatewayParts splits the gateway's MIME user data into its cloud-config parts, in order, each gzipped one decompressed
// as cloud-init decompresses it.
func gatewayParts(t *testing.T, data string) []string {
	t.Helper()
	msg, err := mail.ReadMessage(strings.NewReader(data))
	require.NoError(t, err)
	mediaType, params, err := mime.ParseMediaType(msg.Header.Get("Content-Type"))
	require.NoError(t, err)
	require.Equal(t, "multipart/mixed", mediaType)
	reader := multipart.NewReader(msg.Body, params["boundary"])
	var parts []string
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			return parts
		}
		require.NoError(t, err)
		body, err := io.ReadAll(part)
		require.NoError(t, err)
		if part.Header.Get("Content-Type") == "application/gzip" {
			require.Equal(t, "base64", part.Header.Get("Content-Transfer-Encoding"), "a gzipped part's transfer encoding")
			zipped, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(string(body), "\n", ""))
			require.NoError(t, err, "the base64 of a gzipped part")
			r, err := gzip.NewReader(bytes.NewReader(zipped))
			require.NoError(t, err, "the gzip of a gzipped part")
			body, err = io.ReadAll(r)
			require.NoError(t, err, "the gzip of a gzipped part")
		} else {
			assert.Equal(t, `text/cloud-config; charset="us-ascii"`, part.Header.Get("Content-Type"))
		}
		parts = append(parts, string(body))
	}
}

func installedOnce(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	require.NoError(t, h.converge())
	return h
}

func (h *harness) gatewayKitPart() renderedCloudConfig {
	h.t.Helper()
	return decodeCloudConfig(h.t, gatewayParts(h.t, h.cloud.UserData[h.byRole(controlplane.RoleGateway)[0].ID])[0])
}

// builderConfiguration reads the builder's create request, so it holds once the builder is deleted.
func builderConfiguration(t *testing.T, h *harness) []map[string]any {
	t.Helper()
	config := decodeCloudConfig(t, h.cloud.SpecFor(t, controlplane.RoleBuilder).UserData).file(t, controlplane.BuilderConfigPath)
	return testutil.Documents(t, []byte(config.Content))
}

func TestInstall_GivesEachNodeOfAClusterShippingItsTelemetryBothLogSinksAndNoneToOneShippingNone(t *testing.T) {
	for _, tc := range []struct {
		name     string
		opts     []func(*harness)
		forwards bool
	}{
		{"a cluster bound to a Cockpit", []func(*harness){telemetry}, true},
		{"a cluster shipping no telemetry", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)

			require.NoError(t, h.converge())

			docs := builderConfiguration(t, h)
			var machine map[string]any
			for _, doc := range docs {
				if doc["version"] == "v1alpha1" {
					machine = doc["machine"].(map[string]any)
				}
			}
			require.NotNil(t, machine, "the node's v1alpha1 document")
			kernel := testutil.Kind(docs, "KmsgLogConfig")
			if !tc.forwards {
				assert.NotContains(t, machine, "logging", "a cluster with no Collector to take the lines")
				assert.Empty(t, kernel, "a cluster with no Collector to take the lines")
				return
			}
			assert.Equal(t, map[string]any{"destinations": []any{map[string]any{
				"endpoint": fmt.Sprintf("tcp://127.0.0.1:%d", components.ServiceLogPort), "format": "json_lines",
			}}}, machine["logging"], "where Talos sends each service's lines")
			require.Len(t, kernel, 1, "the kernel log sink")
			assert.Equal(t, fmt.Sprintf("tcp://127.0.0.1:%d", components.KernelLogPort), kernel[0]["url"], "where Talos sends the kernel's lines")
		})
	}
}

func inlineManifests(t *testing.T, config []map[string]any) map[string][]map[string]any {
	t.Helper()
	manifests := map[string][]map[string]any{}
	for _, doc := range testutil.Kind(config, "KubeInlineManifestConfig") {
		manifests[testutil.ManifestName(doc["name"].(string))] = testutil.Documents(t, []byte(doc["manifest"].(string)))
	}
	return manifests
}

func TestBuilder_EmbedsAConfigurationThatCarriesTheReportTheCredentialsAndTheApplication(t *testing.T) {
	h := installedOnce(t)

	c := decodeCloudConfig(t, h.cloud.UserData[h.byRole(controlplane.RoleBuilder)[0].ID])

	config := c.file(t, controlplane.BuilderConfigPath)
	assert.Equal(t, "0600", config.Permissions, "the configuration's permissions")
	docs := testutil.Documents(t, []byte(config.Content))
	var inline []string
	for _, doc := range testutil.Kind(docs, "KubeInlineManifestConfig") {
		inline = append(inline, testutil.ManifestName(doc["name"].(string)))
	}
	assert.Subset(t, inline, []string{"mitstack-node-report", "mitstack-cluster-tokens", "mitstack-cluster-application"})
	clusterDocs := testutil.Kind(docs, "KubeClusterConfig")
	require.Len(t, clusterDocs, 1, "KubeClusterConfig documents")
	endpoint := testutil.Field(t, clusterDocs[0], "endpoint")
	assert.Equal(t, "https://"+h.loadBalancer(controlplane.RoleAPI).PrivateIPs[h.network().ID]+":6443", endpoint, "the control-plane endpoint")
	assert.Equal(t, []string{controlplane.BuilderScriptPath, image.PinnedImager, controlplane.BuilderConfigPath, controlplane.RouterAddress,
		builderMirrorURL, builderGatewayCA}, c.RunCmd[0], "the build command")
}

// The builder asks the gateway's mirror, at the gateway's fixed address, under the CA its user data carries.
const (
	builderMirrorURL = "https://" + controlplane.GatewayAddress + "/v2/"
	builderGatewayCA = "/root/mitstack-build/gateway-ca.crt"
)

func TestBuilder_BothBuildersWaitForTheGatewaysMirrorUnderTheGatewaysOwnCA(t *testing.T) {
	h := installedOnce(t)
	require.Len(t, h.installed, 1, "installs")

	for _, r := range []controlplane.Role{controlplane.RoleBuilder, controlplane.RoleWorkerBuilder} {
		c := decodeCloudConfig(t, h.cloud.SpecFor(t, r).UserData)

		require.Len(t, c.RunCmd, 1, "the %s's commands", r)
		require.GreaterOrEqual(t, len(c.RunCmd[0]), 6, "the %s's build command: %v", r, c.RunCmd[0])
		assert.Equal(t, []string{builderMirrorURL, builderGatewayCA}, c.RunCmd[0][4:6], "where the %s asks for the mirror, and the CA it trusts", r)
		ca := c.file(t, builderGatewayCA)
		assert.Equal(t, string(h.installed[0].GatewayCA), ca.Content, "the CA the %s trusts for the mirror", r)
		assert.Equal(t, "0644", ca.Permissions, "the %s's gateway CA's permissions", r)
	}
}

func TestBuilder_TheAPIServersCertificateNamesTheAPILoadBalancer(t *testing.T) {
	h := installedOnce(t)
	want := []any{h.loadBalancer(controlplane.RoleAPI).PrivateIPs[h.network().ID]}

	docs := builderConfiguration(t, h)

	assert.Equal(t, want, testutil.Field(t, docs[0], "machine", "certSANs"), "the Talos API's certificate names")
	apiServer := testutil.Kind(docs, "KubeAPIServerConfig")
	require.Len(t, apiServer, 1, "KubeAPIServerConfig documents")
	assert.Equal(t, want, testutil.Field(t, apiServer[0], "certExtraSANs"), "the Kubernetes API's certificate names")
}

func TestBuilder_TheApplicationSyncsTheClusterRepositoryTheEnrolmentNamesThePlatformAndTheReportRunsTheBlocksProofScript(t *testing.T) {
	h := installedOnce(t)

	manifests := inlineManifests(t, builderConfiguration(t, h))

	apps := testutil.Kind(manifests["mitstack-cluster-application"], "Application")
	require.Len(t, apps, 2, "Applications")
	for _, app := range apps {
		assert.Equal(t, testRepoURL, testutil.Field(t, app, "spec", "source", "repoURL"), "Application %v's repository", app["metadata"])
	}
	jobs := testutil.Kind(manifests["mitstack-cluster-tokens"], "Job")
	require.Len(t, jobs, 1, "enrolment Jobs")
	container := testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0")
	assert.Equal(t, tools.Image, testutil.Field(t, container, "image"), "the enrolment's image")
	assert.Contains(t, testutil.Field(t, container, "env"), map[string]any{"name": "PLATFORM_URL", "value": platformURL})
	cronJobs := map[string]any{}
	for _, job := range testutil.Kind(manifests["mitstack-node-report"], "CronJob") {
		cronJobs[testutil.Field(t, job, "metadata", "name").(string)] = testutil.Field(t, job, "spec", "jobTemplate", "spec", "template", "spec", "containers", "0")
	}
	require.Len(t, cronJobs, 3, "the node report's CronJob, its outside probe's and the security scan's")
	assert.Contains(t, cronJobs, "mitstack-security-scan", "the security scan's CronJob")
	for name, container := range cronJobs {
		assert.Equal(t, tools.Image, testutil.Field(t, container, "image"), "the image %s runs", name)
	}
	assert.Equal(t, proofScript, testutil.ContainerEnv(t, cronJobs["mitstack-node-report"])["REPORT_PROOF_SCRIPT"], "the script that signs each report")
}

func TestBuilder_TheEnrolmentAndTheRenewalRunTheClusterTokensScriptTheToolsImageCarries(t *testing.T) {
	tokens := inlineManifests(t, builderConfiguration(t, installedOnce(t)))["mitstack-cluster-tokens"]
	jobs, cronJobs := testutil.Kind(tokens, "Job"), testutil.Kind(tokens, "CronJob")
	require.Len(t, jobs, 1, "enrolment Jobs")
	require.Len(t, cronJobs, 1, "renewal CronJobs")

	enrol := testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0", "command")
	renew := testutil.Field(t, cronJobs[0], "spec", "jobTemplate", "spec", "template", "spec", "containers", "0", "command")

	assert.Equal(t, []any{"bash", tools.ScriptDir + "/cluster-tokens.sh", "enrol"}, enrol, "the enrolment's command")
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/cluster-tokens.sh", "renew"}, renew, "the renewal's command")
}

func TestCluster_ArgoCDsComponentAloneConfiguresItsNotificationsAndTheEnrolmentAloneWritesTheirSecret(t *testing.T) {
	h := newHarness(t)

	set, err := h.plane.ClusterComponents("enrolment-token")

	require.NoError(t, err)
	var configs, secrets []string
	for _, m := range slices.Concat(set.Served, set.Inline) {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			metadata, _ := doc["metadata"].(map[string]any)
			switch {
			case doc["kind"] == "ConfigMap" && metadata["name"] == "argocd-notifications-cm":
				configs = append(configs, m.Name)
			case doc["kind"] == "Secret" && metadata["name"] == "argocd-notifications-secret":
				secrets = append(secrets, m.Name)
			}
		}
	}
	assert.Equal(t, []string{"argocd"}, configs, "manifests holding argocd-notifications-cm, of which Talos keeps the first it creates")
	assert.Empty(t, secrets, "manifests holding argocd-notifications-secret, which would hide a spent enrolment that never wrote it")
}

type webhookHeader struct {
	Name  string `yaml:"name"`
	Value string `yaml:"value"`
}

type notificationsSubscription struct {
	Recipients []string `yaml:"recipients"`
	Triggers   []string `yaml:"triggers"`
}

// notificationsData is the served Argo CD's argocd-notifications-cm data, each value decoded from its YAML into into[key].
func notificationsData(t *testing.T, into map[string]any) {
	t.Helper()
	set := components.Default()
	configMaps := testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "argocd", set.Served, set.Inline).Bytes), "ConfigMap")
	i := slices.IndexFunc(configMaps, func(doc map[string]any) bool {
		return testutil.Field(t, doc, "metadata", "name") == "argocd-notifications-cm"
	})
	require.GreaterOrEqual(t, i, 0, "argocd holds no argocd-notifications-cm")
	for key, target := range into {
		value, ok := testutil.Field(t, configMaps[i], "data", key).(string)
		require.True(t, ok, "argocd-notifications-cm holds no %s", key)
		require.NoError(t, yaml.Unmarshal([]byte(value), target), "argocd-notifications-cm's %s", key)
	}
}

func TestArgoCD_NotifiesThePlatformTheEnrolmentNamesWithItsTokenOfEveryApplicationsOutcome(t *testing.T) {
	var service struct {
		URL     string          `yaml:"url"`
		Headers []webhookHeader `yaml:"headers"`
	}
	var subscriptions []notificationsSubscription
	triggers := map[string]*[]struct {
		OncePer string   `yaml:"oncePer"`
		Send    []string `yaml:"send"`
	}{"on-deployed": {}, "on-sync-failed": {}, "on-health-degraded": {}}
	into := map[string]any{"service.webhook.mitstack": &service, "subscriptions": &subscriptions}
	for name, conditions := range triggers {
		into["trigger."+name] = conditions
	}

	notificationsData(t, into)

	assert.Equal(t, "$platform-url/v1/gitops-notifications", service.URL, "where the webhook posts, the enrolment's platform-url")
	assert.Contains(t, service.Headers, webhookHeader{"Authorization", "Bearer $platform-token"}, "the webhook's bearer, the enrolment's platform-token")
	assert.Equal(t, []notificationsSubscription{{Recipients: []string{"mitstack"}, Triggers: []string{"on-deployed", "on-sync-failed", "on-health-degraded"}}},
		subscriptions, "the subscription every Application takes")
	for name, conditions := range triggers {
		require.Len(t, *conditions, 1, "trigger %s's conditions", name)
		assert.Equal(t, []string{"mitstack"}, (*conditions)[0].Send, "where trigger %s sends", name)
	}
	assert.Equal(t, "app.status.operationState?.syncResult?.revision", (*triggers["on-deployed"])[0].OncePer, "how often on-deployed fires")
}

// argoFuncs stand in for the two sprig functions the webhook's body calls.
var argoFuncs = template.FuncMap{
	"toJson": func(v any) (string, error) {
		out, err := json.Marshal(v)
		return string(out), err
	},
	"dig": func(args ...any) any {
		keys, fallback, node := args[:len(args)-2], args[len(args)-2], args[len(args)-1]
		for _, key := range keys {
			fields, ok := node.(map[string]any)
			if !ok {
				return fallback
			}
			if node, ok = fields[key.(string)]; !ok {
				return fallback
			}
		}
		return node
	},
}

func TestArgoCD_TheWebhookPostsTheRevisionTheOperationSyncedElseTheComparedOne(t *testing.T) {
	var notification struct {
		Webhook map[string]struct {
			Method string `yaml:"method"`
			Body   string `yaml:"body"`
		} `yaml:"webhook"`
	}
	notificationsData(t, map[string]any{"template.mitstack": &notification})
	body, err := template.New("body").Funcs(argoFuncs).Parse(notification.Webhook["mitstack"].Body)
	require.NoError(t, err)
	status := func(operation map[string]any) map[string]any {
		s := map[string]any{"sync": map[string]any{"status": "Synced", "revision": "compared"}, "health": map[string]any{"status": "Healthy"},
			"reconciledAt": "2026-10-30T17:29:10Z"}
		if operation != nil {
			s["operationState"] = operation
		}
		return s
	}
	for _, tc := range []struct {
		name   string
		status map[string]any
		want   map[string]string
	}{
		{"an Application whose operation synced a revision", status(map[string]any{"phase": "Succeeded", "message": "done", "syncResult": map[string]any{"revision": "synced"}}),
			map[string]string{"revision": "synced", "phase": "Succeeded", "message": "done"}},
		{"an Application with no operation", status(nil), map[string]string{"revision": "compared", "phase": "", "message": ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := map[string]any{"metadata": map[string]any{"name": "app-orbit"}, "spec": map[string]any{"project": "orbit"}, "status": tc.status}
			var out bytes.Buffer

			require.NoError(t, body.Execute(&out, map[string]any{"app": app}))

			var posted map[string]string
			require.NoError(t, json.Unmarshal(out.Bytes(), &posted), "the body is not JSON: %s", out.String())
			assert.Equal(t, "POST", notification.Webhook["mitstack"].Method)
			assert.Equal(t, map[string]string{"app": "app-orbit", "project": "orbit", "sync": "Synced", "health": "Healthy",
				"reconciledAt": "2026-10-30T17:29:10Z", "revision": tc.want["revision"], "phase": tc.want["phase"], "message": tc.want["message"]}, posted)
		})
	}
}

func TestGateway_RunsTheKitsCloudConfigAndThenBootstrapsTheFirstNodeWithAShortLivedAdminTalosconfig(t *testing.T) {
	h := installedOnce(t)
	gw := h.byRole(controlplane.RoleGateway)[0]

	parts := gatewayParts(t, h.cloud.UserData[gw.ID])

	require.Len(t, parts, 2, "user data parts")
	decodeCloudConfig(t, parts[0]).file(t, "/usr/local/bin/mitstack-talos-bootstrap")
	bootstrap := decodeCloudConfig(t, parts[1])
	assert.Equal(t, []mergeRule{{Name: "list", Settings: []string{"append"}}, {Name: "dict", Settings: []string{"no_replace", "recurse_list"}}}, bootstrap.MergeHow)
	talosconfig := bootstrap.file(t, controlplane.BootstrapTalosconfigPath)
	assert.Equal(t, "0600", talosconfig.Permissions)
	cert := adminCertificate(t, talosconfig.Content)
	assert.WithinDuration(t, testStart.Add(controlplane.AdminTalosconfigTTL), cert.NotAfter, time.Minute, "the admin certificate's expiry")
	assert.Equal(t, []string{"systemctl", "start", "--no-block", controlplane.BootstrapUnit}, bootstrap.RunCmd[0])
	assert.LessOrEqual(t, len(h.cloud.UserData[gw.ID]), cloudtest.UserDataLimit, "Hetzner's user data limit")
	assert.Contains(t, h.cloud.UserData[gw.ID], `boundary="mitstack-test-boundary"`, "the boundary the plane is given")
}

func TestGateway_StartsTheMirrorBesideItsFirewallAndPassesPullsThroughIt(t *testing.T) {
	kit := installedOnce(t).gatewayKitPart()

	assert.Contains(t, kit.file(t, "/etc/mitstack-gateway/Caddyfile").Content,
		"  route /v2/* {\n    reverse_proxy @pull 127.0.0.1:5000\n    respond 405\n  }\n", "the mirror tries the registry for a pull before refusing")
	assert.JSONEq(t, `{"iptables": false, "ip6tables": false, "bridge": "none"}`, kit.file(t, "/etc/docker/daemon.json").Content,
		"Docker writes iptables rules the gateway's nftables deletes, so the mirror never starts")
}

func TestGateway_ForwardsPort80ToTheIngressLoadBalancersPublicAddressAlone(t *testing.T) {
	h := installedOnce(t)
	ingress := h.loadBalancer(controlplane.RoleIngress)

	nftables := h.gatewayKitPart().file(t, "/etc/nftables.conf").Content

	require.NotEmpty(t, ingress.PublicIPv4, "the ingress load balancer's public address")
	assert.Contains(t, nftables, " ip daddr "+ingress.PublicIPv4+" tcp dport 80 accept\n", "cert-manager's HTTP-01 self-check to an app's hostname")
	assert.Len(t, regexp.MustCompile(`\b80\b`).FindAllString(nftables, -1), 1, "the gateway's rules naming port 80")
}

func TestBuilder_TheNodeRoutesThroughTheNetworksRouterAndKeepsItsDHCPAddress(t *testing.T) {
	docs := builderConfiguration(t, installedOnce(t))

	assert.Equal(t, []map[string]any{{"apiVersion": "v1alpha1", "kind": "LinkConfig", "name": "eth0",
		"routes": []any{map[string]any{"gateway": controlplane.RouterAddress}}}}, testutil.Kind(docs, "LinkConfig"), "the node's default route")
	assert.Equal(t, []map[string]any{{"apiVersion": "v1alpha1", "kind": "DHCPv4Config", "name": "eth0"}}, testutil.Kind(docs, "DHCPv4Config"),
		"the node's DHCP, which its LinkConfig would otherwise stop")
}

func TestBuilder_TheClusterRunsKyvernoAndCloudNativePGFromManifestsTheGatewayServes(t *testing.T) {
	config := builderConfiguration(t, installedOnce(t))

	served := map[string]map[string]any{}
	for _, doc := range testutil.Kind(config, "KubeExternalManifestConfig") {
		served[testutil.ManifestName(doc["name"].(string))] = doc
	}
	for _, name := range []string{"kyverno", "cloudnative-pg"} {
		require.Contains(t, served, name, "the served manifests the node applies")
		assert.Equal(t, "https://"+controlplane.GatewayAddress+"/manifests/"+served[name]["name"].(string)+".yaml", served[name]["url"], "where the node fetches the %s manifest", name)
	}
}

func TestBuilder_TheClusterAdmitsOnlyLabelledPodsIsolatesEachAppNamespaceAndAdmitsDatabaseSlices(t *testing.T) {
	manifests := inlineManifests(t, builderConfiguration(t, installedOnce(t)))

	for _, want := range []struct{ manifest, kind, name string }{
		{"mitstack-require-app-label", "ValidatingPolicy", "mitstack-require-app-label"},
		{"mitstack-generate-default-deny", "GeneratingPolicy", "mitstack-generate-default-deny"},
		{"cloudnative-pg-namespace", "Namespace", "cnpg-system"},
		{"mitstack-database-slices", "CiliumClusterwideNetworkPolicy", "mitstack-database-slices"},
	} {
		docs := testutil.Kind(manifests[want.manifest], want.kind)
		if assert.Len(t, docs, 1, "%s documents in the inline manifest %s", want.kind, want.manifest) {
			assert.Equal(t, want.name, testutil.Field(t, docs[0], "metadata", "name"), "the %s in %s", want.kind, want.manifest)
		}
	}
}

type workload struct {
	namespace, name string
	podLabels       map[string]any
}

func workloads(t *testing.T, docs []map[string]any) []workload {
	t.Helper()
	var found []workload
	for _, doc := range docs {
		var template any
		switch doc["kind"] {
		case "Job", "Deployment", "DaemonSet", "StatefulSet":
			template = testutil.Field(t, doc, "spec", "template")
		case "CronJob":
			template = testutil.Field(t, doc, "spec", "jobTemplate", "spec", "template")
		default:
			continue
		}
		metadata, _ := template.(map[string]any)["metadata"].(map[string]any)
		labels, _ := metadata["labels"].(map[string]any)
		found = append(found, workload{
			namespace: testutil.Field(t, doc, "metadata", "namespace").(string),
			name:      testutil.Field(t, doc, "metadata", "name").(string),
			podLabels: labels,
		})
	}
	return found
}

func exemptNamespaces(t *testing.T, policy map[string]any) []string {
	t.Helper()
	var exempt []string
	for _, expr := range testutil.Field(t, policy, "spec", "matchConstraints", "namespaceSelector", "matchExpressions").([]any) {
		if m := expr.(map[string]any); m["key"] == "kubernetes.io/metadata.name" && m["operator"] == "NotIn" {
			for _, ns := range m["values"].([]any) {
				exempt = append(exempt, ns.(string))
			}
		}
	}
	return exempt
}

func TestBuilder_ThePlanesOwnPodsPassTheAppLabelPolicyAndKeepTheirEgress(t *testing.T) {
	manifests := inlineManifests(t, builderConfiguration(t, installedOnce(t)))
	labelPolicies := testutil.Kind(manifests["mitstack-require-app-label"], "ValidatingPolicy")
	require.Len(t, labelPolicies, 1, "the app label policy")
	denyPolicies := testutil.Kind(manifests["mitstack-generate-default-deny"], "GeneratingPolicy")
	require.Len(t, denyPolicies, 1, "the default-deny policy")

	exempt := exemptNamespaces(t, labelPolicies[0])
	denyCondition := testutil.Field(t, denyPolicies[0], "spec", "matchConditions", "0", "expression").(string)
	own := append(workloads(t, manifests["mitstack-node-report"]), workloads(t, manifests["mitstack-cluster-tokens"])...)

	require.NotEmpty(t, own, "the plane's workloads")
	for _, w := range own {
		if w.podLabels["mitstack.dev/app"] == nil {
			assert.Contains(t, exempt, w.namespace, "%s/%s's pods carry no mitstack.dev/app label, so their namespace must be exempt", w.namespace, w.name)
		}
		assert.Contains(t, denyCondition, "'"+w.namespace+"'", "%s/%s reaches the platform, so its namespace must get no default-deny", w.namespace, w.name)
	}
}

func mirroredImages(t *testing.T, kit renderedCloudConfig) map[string]string {
	t.Helper()
	mirrored := map[string]string{}
	for _, ref := range strings.Fields(kit.file(t, "/etc/mitstack-gateway/images.txt").Content) {
		image, err := components.ParseImage(ref)
		require.NoError(t, err, "the mirror's image list")
		mirrored[image.Name] = image.Digest
	}
	return mirrored
}

// assertCopiesOutOfTheToolsImage fails a gateway that would copy its tools or a served manifest out of other than the
// release's tools image, which its mirror holds.
func assertCopiesOutOfTheToolsImage(t *testing.T, kit renderedCloudConfig) {
	t.Helper()
	assert.Contains(t, strings.Fields(kit.file(t, "/etc/mitstack-gateway/images.txt").Content), tools.Image, "the mirror holds the tools image")
	assert.Contains(t, strings.Split(kit.file(t, "/etc/mitstack-gateway/tools.env").Content, "\n"), "TOOLS_IMAGE="+tools.Image)
	copied := strings.Fields(kit.file(t, "/etc/mitstack-gateway/manifests.txt").Content)
	for _, m := range components.Default().Served {
		assert.Contains(t, copied, tools.ManifestPath(m.Path), "where in the tools image the gateway copies %s from", m.Name)
	}
}

func TestGateway_MirrorsTheClustersImagesByDigestAndCopiesTheirManifestsOutOfTheToolsImageItMirrors(t *testing.T) {
	kit := installedOnce(t).gatewayKitPart()

	mirrored := mirroredImages(t, kit)
	for _, repo := range []string{
		"ghcr.io/cloudnative-pg/cloudnative-pg", "ghcr.io/cloudnative-pg/postgresql",
		"ghcr.io/kyverno/kyverno", "ghcr.io/kyverno/kyvernopre", "ghcr.io/mitstack-eu/talos-cluster-kit-kyverno-background-controller",
		"docker.io/rancher/local-path-provisioner", "docker.io/library/busybox",
		"docker.io/istio/pilot", "docker.io/istio/install-cni", "docker.io/istio/ztunnel",
	} {
		assert.Regexp(t, `^sha256:[0-9a-f]{64}$`, mirrored[repo], "the mirror's digest for %s", repo)
	}
	assertCopiesOutOfTheToolsImage(t, kit)
}

func TestGateway_ALostGatewaysRebuildCopiesItsToolsAndManifestsOutOfTheToolsImageItMirrors(t *testing.T) {
	h := newHarness(t, withReports)
	h.built()
	lost := h.gatewayIn("hel1").ID

	h.lose("hel1")
	h.built()

	rebuilt := h.gatewayIn("hel1")
	require.NotEqual(t, lost, rebuilt.ID, "the gateway in hel1 was not rebuilt")
	assertCopiesOutOfTheToolsImage(t, decodeCloudConfig(t, gatewayParts(t, h.cloud.UserData[rebuilt.ID])[0]))
}

func TestCluster_PutsEveryPodInIstiosAmbientMeshWithStrictMTLS(t *testing.T) {
	manifests := inlineManifests(t, builderConfiguration(t, installedOnce(t)))

	strict := testutil.Kind(manifests["mitstack-strict-mtls"], "PeerAuthentication")
	require.Len(t, strict, 1, "the mesh-wide policy")
	assert.Equal(t, "STRICT", testutil.Field(t, strict[0], "spec", "mtls", "mode"))
	for _, policy := range []string{"mitstack-require-mesh", "mitstack-require-strict-mtls"} {
		assert.Len(t, testutil.Kind(manifests[policy], "ValidatingPolicy"), 1, "the admission policy %s", policy)
	}
}

func adminCertificate(t *testing.T, talosconfig string) *x509.Certificate {
	t.Helper()
	var cfg struct {
		Contexts map[string]struct {
			Crt string `yaml:"crt"`
		} `yaml:"contexts"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(talosconfig), &cfg))
	raw, err := base64.StdEncoding.DecodeString(cfg.Contexts["admin"].Crt)
	require.NoError(t, err)
	block, _ := pem.Decode(raw)
	require.NotNil(t, block, "the admin certificate is PEM")
	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	return cert
}

func TestPlane_KeepsTheClustersKeysOutOfTheOutputsAndTheProblems(t *testing.T) {
	h := newHarness(t)
	require.NoError(t, h.converge())
	machine := builderConfiguration(t, h)[0]
	keys := []string{
		testutil.Field(t, machine, "machine", "token").(string),
		testutil.Field(t, machine, "machine", "ca", "key").(string),
		testutil.Field(t, machine, "cluster", "token").(string),
	}
	h.built()

	outputs, detail := h.plane.Outputs(h.read())

	for _, key := range keys {
		for name, value := range outputs {
			assert.NotContains(t, value, key, "output %s carries a cluster key", name)
		}
		assert.NotContains(t, detail, key, "the detail carries a cluster key")
	}
}

func TestBuilder_UserDataIsOneCloudConfigDocumentWithinHetznersLimit(t *testing.T) {
	h := installedOnce(t)
	data := h.cloud.UserData[h.byRole(controlplane.RoleBuilder)[0].ID]

	docs := testutil.Documents(t, []byte(data))

	t.Logf("the builder's user data is %d bytes", len(data))
	assert.LessOrEqual(t, len(data), cloudtest.UserDataLimit, "the builder's user data is %d bytes; Hetzner accepts %d", len(data), cloudtest.UserDataLimit)
	assert.Len(t, docs, 1, "YAML documents in the builder's user data")
}

func TestWithoutCommentLines_LeavesOutEachLineButTheFirstThatHoldsOnlyAComment(t *testing.T) {
	script := "#!/usr/bin/env bash\n# Builds the image.\nset -euo pipefail\n\n  # an indented comment\n\t# a tabbed comment\n" +
		"echo '# a quoted hash'\nrun # a trailing comment\n"

	got := controlplane.WithoutCommentLines(script)

	assert.Equal(t, "#!/usr/bin/env bash\nset -euo pipefail\n\necho '# a quoted hash'\nrun # a trailing comment\n", got,
		"WithoutCommentLines(%q)", script)
}

func TestBuilder_CarriesTheBuildScriptWithItsCommentLinesLeftOut(t *testing.T) {
	shipped := shippedBuildImageScript(t)

	assert.Equal(t, controlplane.WithoutCommentLines(controlplane.BuildImageScript), shipped, "the build script the builder's user data carries")
}

func TestBuilder_UserDataOverHetznersLimitFailsTheRender(t *testing.T) {
	incompressible := make([]byte, 2*cloudtest.UserDataLimit)
	_, err := rand.Read(incompressible)
	require.NoError(t, err)

	_, err = controlplane.BuilderUserData(incompressible)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "over Hetzner's 32768")
}

// userDataReserve is the room each server of an install keeps under Hetzner's limit, for the names and URLs a block
// passes and for minted keys that gzip shortens less than the ones the reserve test holds.
const userDataReserve = 1024

// heldKeySeed fixes the cluster's key bundle and heldDrawSeed every other minted value, the only inputs that move the
// builder's size between runs, each at the seed that gave the largest builder of those measured.
const (
	heldKeySeed  = 82
	heldDrawSeed = 9
)

// longestProofScript gives the plane a proof script at the report's limit, of random printable text, which gzip shortens
// by about a sixth.
func longestProofScript(h *harness) {
	random := mathrand.New(mathrand.NewChaCha8([32]byte{}))
	script := make([]byte, report.ProofScriptLimit)
	for i := range script {
		script[i] = byte('!' + random.IntN('~'-'!'+1))
	}
	h.plane.ReportProofScript = string(script)
}

func TestPlane_EveryServerOfAnInstallKeepsTheUserDataReserveWithTheLongestProofScriptUnderEachOptionOfThePlane(t *testing.T) {
	cryptotest.SetGlobalRandom(t, heldKeySeed)
	keys, err := nodeconfig.NewSecrets(testStart)
	require.NoError(t, err)
	heldKeys := func(h *harness) {
		h.plane.MintSecrets = func(time.Time) (*nodeconfig.Secrets, error) { return keys, nil }
	}
	// The hosting fixtures mint their keys on first use in the binary, which would shift the first hosting install's draws.
	testutil.Recipient(t)
	testutil.WriteKey(t)
	testutil.ReadKey(t)
	for _, tc := range []struct {
		name string
		opts []func(*harness)
	}{
		{"a cluster", nil},
		{"a cluster whose apps run on workers", []func(*harness){appsOnWorkers}},
		{"a cluster that hosts the platform", []func(*harness){hosting}},
		{"a cluster that hosts the platform and runs its apps on workers", []func(*harness){hosting, appsOnWorkers}},
		{"a cluster that ships its telemetry", []func(*harness){telemetry}},
		{"a cluster whose apps run on workers and that ships its telemetry", []func(*harness){appsOnWorkers, telemetry}},
		{"a cluster that hosts the platform and ships its telemetry", []func(*harness){hosting, telemetry}},
		{"a cluster that hosts the platform, runs its apps on workers and ships its telemetry", []func(*harness){hosting, appsOnWorkers, telemetry}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cryptotest.SetGlobalRandom(t, heldDrawSeed)
			opts := append([]func(*harness){sequential}, tc.opts...)
			h := newHarness(t, append(opts, heldKeys, longestProofScript, longestSignerList)...)

			require.NoError(t, h.converge())

			require.NotEmpty(t, h.cloud.ServerSpecs, "the servers the install created")
			for _, spec := range h.cloud.ServerSpecs {
				t.Logf("the user data of %s is %d bytes", spec.Name, len(spec.UserData))
				assert.LessOrEqual(t, len(spec.UserData), cloudtest.UserDataLimit-userDataReserve,
					"the user data of %s is %d bytes, which keeps %d of Hetzner's %d free; want %d", spec.Name, len(spec.UserData),
					cloudtest.UserDataLimit-len(spec.UserData), cloudtest.UserDataLimit, userDataReserve)
			}
		})
	}
}

// recordedToolsImage stands in for tools.Image, which every kit release pins anew.
const recordedToolsImage = "ghcr.io/mitstack-eu/talos-cluster-kit-tools:recorded@sha256:0000000000000000000000000000000000000000000000000000000000000000"

func TestCluster_RendersTheRecordedComponentsMirrorAndBuilderApartFromTheNodeReport(t *testing.T) {
	controlplane.SwapToolsImage(t, recordedToolsImage)

	got := defaultClusterRecord(t)

	testutil.Golden(t, "testdata/default-cluster.golden", got)
}

// defaultClusterRecord lists the component set, the gateway's mirror and the builder's cloud-config and documents, one per line.
func defaultClusterRecord(t *testing.T) []byte {
	t.Helper()
	h := newHarness(t, sequential)
	require.NoError(t, h.converge())
	set, err := h.plane.ClusterComponents("enrolment-token")
	require.NoError(t, err)
	var out strings.Builder
	record := func(fields ...string) {
		out.WriteString(strings.Join(slices.DeleteFunc(fields, func(f string) bool { return f == "" }), " ") + "\n")
	}
	record("versions", set.Versions.Talos, set.Versions.Kubernetes)
	for _, m := range set.Served {
		record("served", m.Name, m.Path, m.SHA256())
	}
	for _, m := range set.Inline {
		digest := m.SHA256()
		if m.Name == "mitstack-node-report" {
			digest = "unrecorded"
		}
		record("inline", m.Name, m.Path, digest)
	}
	for _, ref := range strings.Fields(h.gatewayKitPart().file(t, "/etc/mitstack-gateway/images.txt").Content) {
		record("mirror", ref)
	}
	builder := decodeCloudConfig(t, h.cloud.UserData[h.byRole(controlplane.RoleBuilder)[0].ID])
	for _, f := range builder.WriteFiles {
		record("builder-file", f.Path, f.Permissions, f.Encoding)
	}
	for _, cmd := range builder.RunCmd {
		record(append([]string{"builder-run"}, cmd...)...)
	}
	for _, doc := range builderConfiguration(t, h) {
		kind, _ := doc["kind"].(string)
		version, _ := doc["version"].(string)
		name, _ := doc["name"].(string)
		record("document", cmp.Or(kind, version), name)
	}
	return []byte(out.String())
}

// appliedManifests are the manifests a control-plane node of h's cluster applies, keyed by their name in its
// configuration, a served one read from served at the URL the node fetches it from.
func appliedManifests(t *testing.T, h *harness, served []components.Manifest) map[string][]byte {
	t.Helper()
	config := builderConfiguration(t, h)
	if h.plane.Hosting != nil {
		config = append(config, servingFile(t, h)...)
	}
	return configuredManifests(t, config, served)
}

// configuredManifests are the manifests the documents of a control-plane node's configuration name, keyed by their
// name in it, a served one read from served at the URL the node fetches it from.
func configuredManifests(t *testing.T, config []map[string]any, served []components.Manifest) map[string][]byte {
	t.Helper()
	manifests := map[string][]byte{}
	for _, doc := range testutil.Kind(config, "KubeInlineManifestConfig") {
		manifests[doc["name"].(string)] = []byte(doc["manifest"].(string))
	}
	for _, doc := range testutil.Kind(config, "KubeExternalManifestConfig") {
		i := slices.IndexFunc(served, func(m components.Manifest) bool { return manifestURL(m) == doc["url"] })
		require.GreaterOrEqual(t, i, 0, "no served manifest at %v", doc["url"])
		manifests[doc["name"].(string)] = served[i].Bytes
	}
	return manifests
}

func manifestURL(m components.Manifest) string {
	return nodeconfig.ManifestURL(netip.MustParseAddr(controlplane.GatewayAddress), m).String()
}

// webhookOrderFaults names each object a webhook intercepts that Talos creates before the webhook's configuration, the
// Service it calls, ztunnel and istio-cni have all applied, or before the node report and cluster tokens have.
func webhookOrderFaults(t *testing.T, order []testutil.AppliedObject) []string {
	t.Helper()
	last := map[string]int{}
	services := map[string]string{}
	for i, o := range order {
		last[testutil.ManifestName(o.Manifest)] = i
		if o.Doc["kind"] == "Service" {
			services[testutil.Field(t, o.Doc, "metadata", "namespace").(string)+"/"+testutil.Field(t, o.Doc, "metadata", "name").(string)] = o.Manifest
		}
	}
	plurals := testutil.Plurals(t, order)
	var faults []string
	for _, w := range testutil.Webhooks(t, order) {
		needs := []string{testutil.ManifestName(w.Configuration.Manifest), "ztunnel", "istio-cni"}
		if w.Service != "" {
			require.Contains(t, services, w.Service, "the Service the webhook %s calls", w.Name)
			needs = append(needs, testutil.ManifestName(services[w.Service]))
		}
		needs = slices.Compact(slices.Sorted(slices.Values(needs)))
		for i, o := range order {
			if !w.Intercepts(o, plurals) {
				continue
			}
			for _, needed := range needs {
				require.Contains(t, last, needed, "a manifest the webhook %s needs", w.Name)
				if last[needed] > i {
					faults = append(faults, fmt.Sprintf("%s applies before %s, which the webhook %s needs", o, needed, w.Name))
				}
			}
			for _, reporter := range []string{"mitstack-node-report", "mitstack-cluster-tokens"} {
				require.Contains(t, last, reporter, "the manifests the node applies")
				if last[reporter] > i {
					faults = append(faults, fmt.Sprintf("%s applies after %s, which the webhook %s can refuse", reporter, o, w.Name))
				}
			}
		}
	}
	return faults
}

// Every webhook counts whatever it does when it cannot answer, since istiod turns its validators from Ignore to Fail.
func TestBuilder_TalosAppliesEveryObjectAWebhookInterceptsAfterTheWebhookTheMeshAndTheNodeReport(t *testing.T) {
	hostingSet, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		opts   []func(*harness)
		served []components.Manifest
	}{
		{"the default set", nil, components.Default().Served},
		{"the hosting set", []func(*harness){hosting}, hostingSet.Served},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)
			require.NoError(t, h.converge())

			order := testutil.TalosOrder(t, appliedManifests(t, h, tc.served))

			assert.Empty(t, webhookOrderFaults(t, order), "objects Talos creates before a webhook that intercepts them can answer")
		})
	}
}

func TestBuilder_EveryManifestTheNodeAppliesDecodesToTheSameObjectsOnceTalosTrimsEachOfItsDocuments(t *testing.T) {
	hostingSet, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	for _, tc := range []struct {
		name      string
		manifests func(t *testing.T) map[string][]byte
		includes  string
	}{
		{"the default set", func(t *testing.T) map[string][]byte {
			return appliedManifests(t, installedOnce(t), components.Default().Served)
		}, "mitstack-mesh-probe"},
		{"the hosting set", func(t *testing.T) map[string][]byte {
			h := newHarness(t, hosting)
			require.NoError(t, h.converge())
			return appliedManifests(t, h, hostingSet.Served)
		}, "openbao"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifests := tc.manifests(t)

			var applied []string
			for name := range manifests {
				applied = append(applied, testutil.ManifestName(name))
			}
			require.Contains(t, applied, tc.includes, "the manifests the node applies")
			for name, manifest := range manifests {
				trimmed, untrimmed := testutil.TalosObjects(t, manifest)
				require.Len(t, trimmed, len(untrimmed), "the objects Talos reads from %s", name)
				for i, object := range untrimmed {
					assert.Equal(t, object, trimmed[i], "%s, as Talos reads it", testutil.AppliedObject{Manifest: name, Doc: object})
				}
			}
		})
	}
}

func TestPlane_CarriesEachInlineManifestOfItsSetWithoutYAMLCommentsAsTalosReadsItsFile(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
	}{
		{"a cluster", nil},
		{"a cluster that hosts the platform, runs runners and its apps on workers and ships its telemetry", []func(*harness){hosting, runners, appsOnWorkers, telemetry}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)
			h.withLoadBalancers()
			plane, err := h.plane.WithGatewayCA()
			require.NoError(t, err)
			set, err := plane.BuildSet(t.Context(), testStart, "enrolment-token")
			require.NoError(t, err)

			config, err := nodeconfig.InlineManifests(set.Inline)

			require.NoError(t, err)
			carried := map[string]string{}
			for _, doc := range testutil.Kind(testutil.Documents(t, config), "KubeInlineManifestConfig") {
				carried[doc["name"].(string)] = doc["manifest"].(string)
			}
			require.Len(t, carried, len(set.Inline), "the inline manifest documents")
			for _, m := range set.Inline {
				assert.Empty(t, testutil.InlineFaults(t, m.Bytes, []byte(carried[m.TalosName()])), "the inline manifest %s", m.Name)
			}
		})
	}
}

func TestBuilder_TheNodeFetchesEachServedManifestUnderItsNameWhereTheGatewayServesIt(t *testing.T) {
	h := installedOnce(t)

	external := testutil.Kind(builderConfiguration(t, h), "KubeExternalManifestConfig")

	served := strings.Fields(h.gatewayKitPart().file(t, "/etc/mitstack-gateway/manifests.txt").Content)
	require.Len(t, external, len(components.Default().Served), "the served manifests the node applies")
	for _, doc := range external {
		name := doc["name"].(string)
		m := testutil.Manifest(t, testutil.ManifestName(name), components.Default().Served)
		assert.Equal(t, manifestURL(m), doc["url"], "where the node fetches %s", name)
		assert.Equal(t, "https://"+controlplane.GatewayAddress+"/manifests/"+name+".yaml", doc["url"], "the path the node fetches %s at", name)
		assert.Contains(t, served, name+".yaml", "the file the gateway serves %s from", name)
	}
}

func TestPlane_InstallsWithTheKeysItsMintSecretsReturnsMintedOnce(t *testing.T) {
	keys, err := nodeconfig.NewSecrets(testStart)
	require.NoError(t, err)
	var mints int
	h := newHarness(t, func(h *harness) {
		h.plane.MintSecrets = func(time.Time) (*nodeconfig.Secrets, error) { mints++; return keys, nil }
	})

	require.NoError(t, h.converge())

	require.Len(t, h.installed, 1)
	assert.Same(t, keys, h.installed[0].Secrets, "the cluster's keys are the ones the plane's minter returned")
	assert.Equal(t, 1, mints, "the install mints its keys once")
}

func TestPlane_ThatSetsNoMintSecretsMintsNewKeysForEachInstall(t *testing.T) {
	var keys [][]byte
	for range 2 {
		h := newHarness(t, sequential, func(h *harness) { h.plane.MintSecrets = nil })
		require.NoError(t, h.converge())
		require.Len(t, h.installed, 1)
		b, err := h.installed[0].Secrets.Bytes()
		require.NoError(t, err)
		keys = append(keys, b)
	}

	assert.NotEqual(t, keys[0], keys[1], "two installs of a plane that sets no minter hold different keys")
}
