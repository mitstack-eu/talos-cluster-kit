package report_test

import (
	"cmp"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const (
	reportToken       = "report-token-fixture"
	nodesRead         = "get nodes -o json --show-managed-fields"
	applicationsRead  = "get applications.argoproj.io -n argocd -o json"
	keySetRead        = "get --raw /openid/v1/jwks"
	cloudNativePGRead = "get clusters.postgresql.cnpg.io,databases.postgresql.cnpg.io,databaseroles.postgresql.cnpg.io -A -o json"
	storageRead       = "get persistentvolumeclaims,storageclasses.storage.k8s.io,services -A -o json"
	objectStoresRead  = "get objectstores.barmancloud.cnpg.io -A -o json"
	podsRead          = "get pods -A -o json"
	workloadsRead     = "get deployments.apps,statefulsets.apps,daemonsets.apps,jobs.batch,cronjobs.batch -A -o json"
	ingressesRead     = "get ingresses.networking.k8s.io -A -o json"
	defaultDenyRead   = "get networkpolicies.networking.k8s.io -A --field-selector metadata.name=mitstack-default-deny -o json"
	membersRead       = "-n 10.0.0.6 etcd members"
	etcdStatusRead    = "-n 10.0.0.6,10.0.0.5,10.0.0.7 etcd status"
	volumesRead       = "-n 10.0.0.5,10.0.0.6,10.0.0.7 get volumestatus -o json"
	meshProbeRead     = "get configmap mitstack-mesh-probe -n kube-system -o json"
	sealedSecretsRead = "get sealedsecrets.bitnami.com -n argocd -o json"
	appProjectsRead   = "get appprojects.argoproj.io -n argocd -o json"
	fixturesRead      = "get configmap admission-fixtures -n mitstack-admission-probe -o json"
	dryRun            = "create --dry-run=server -n mitstack-admission-probe -f "
	scansRead         = "get configmap mitstack-security-scans -n kube-system -o json"
	scanCronJobRead   = "get cronjob.batch mitstack-security-scan -n kube-system -o json"
	scanEventsRead    = "get events -n kube-system -o json"
	serviceProbeRead  = "get externalsecrets.external-secrets.io,certificates.cert-manager.io,sealedsecrets.bitnami.com -n mitstack-service-probe -o json"
	selfCheck         = "auth can-i patch jobs.batch --namespace mitstack-node"
	// dryRunAnswer refuses the app-label and Pod Security fixtures as Kyverno and the API server word it, and admits the rest.
	dryRunAnswer = `case "$(cat "${@: -1}")" in
*refused-require-app-label*)
  echo 'Error from server: admission webhook "vpol.validate.kyverno.svc-fail" denied the request: mitstack-require-app-label: every pod must carry a non-empty mitstack.dev/app label' >&2
  exit 1 ;;
*pod-security-restricted*)
  echo 'Error from server (Forbidden): pods "pod-security-restricted" is forbidden: violates PodSecurity "restricted:latest": privileged' >&2
  exit 1 ;;
*) echo 'deployment.apps/refused-require-image-digest created (server dry run)' ;;
esac`
	tokenRequest = "create token mitstack-node-report -n mitstack-node "
	reportProof  = "report-proof-fixture"
	proofScript  = `exec kubectl create token "$4" -n "$3" --for "$2" --body-sha256 "$(sha256sum < "$1" | cut -d ' ' -f 1)"`
	failedRead   = `head -c 2000 /dev/zero | tr '\0' x >&2; printf '\nerror: the server is gone\n' >&2
printf 'token ` + reportToken + `\nAuthorization: Bearer abc.def\nsigned eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ4In0.c2ln\n\0' >&2
exit 3`
)

var subscriptionKinds = []string{"namespace", "serviceaccount", "service", "resourcequota", "limitrange", "deployment.apps",
	"ingress.networking.k8s.io", "networkpolicy.networking.k8s.io", "role.rbac.authorization.k8s.io",
	"rolebinding.rbac.authorization.k8s.io", "application.argoproj.io", "appproject.argoproj.io",
	"externalsecret.external-secrets.io"}

func subscriptionRead(kind string) string {
	return "get " + kind + " -A -l mitstack.dev/subscription -o json"
}

func without(left ...string) []string {
	return slices.DeleteFunc(slices.Clone(subscriptionKinds), func(k string) bool { return slices.Contains(left, k) })
}

var fakeKubectl = kubectlAnswering(nil)

func kubectlWith(read, answer string) map[string]string {
	return map[string]string{"kubectl": kubectlAnswering(map[string]string{read: answer})}
}

var fakeTalosctl = talosctlAnswering("cat testdata/volumes.json")

func talosctlAnswering(volumes string) string {
	return talosctlWith(volumes, "cat testdata/etcd-status.txt")
}

func talosctlWith(volumes, status string) string {
	return "case \"$*\" in\n\"" + membersRead + "\")\ncat testdata/members.txt\n;;\n\"" + volumesRead + "\")\n" + volumes +
		"\n;;\n\"" + etcdStatusRead + "\")\n" + status + "\n;;\n*) exit 1 ;;\nesac\n"
}

func kubectlAnswering(overrides map[string]string) string {
	answers := map[string]string{nodesRead: "cat testdata/nodes.json", applicationsRead: "cat testdata/applications.json",
		keySetRead: "cat testdata/jwks.json", cloudNativePGRead: "cat testdata/cloudnative-pg.json", storageRead: "cat testdata/storage-and-services.json",
		tokenRequest: "echo " + reportProof, meshProbeRead: "cat testdata/mesh-probe.json", podsRead: "cat testdata/pods.json",
		workloadsRead: "cat testdata/workloads.json",
		ingressesRead: `echo '{"apiVersion": "v1", "kind": "List", "items": []}'`, defaultDenyRead: "cat testdata/default-deny.json",
		sealedSecretsRead: "cat testdata/sealed-secrets.json", appProjectsRead: "cat testdata/app-projects.json", objectStoresRead: "cat testdata/object-stores.json",
		fixturesRead: "cat testdata/admission-fixtures.json", dryRun: dryRunAnswer, scansRead: "cat testdata/security-scans.json",
		scanCronJobRead: "cat testdata/security-scan-cronjob.json", scanEventsRead: `echo '{"items": []}'`, selfCheck: "echo yes",
		serviceProbeRead: "cat testdata/service-probe.json"}
	for _, kind := range subscriptionKinds {
		answers[subscriptionRead(kind)] = "cat testdata/subscription-resources/" + kind + ".json"
	}
	maps.Copy(answers, overrides)
	script := "case \"$*\" in\n"
	for read, answer := range answers {
		script += "\"" + read + "\"*)\n" + answer + "\n;;\n"
	}
	return script + "*) exit 1 ;;\nesac\n"
}

type postedReport struct {
	mu            sync.Mutex
	posts         int
	authorization string
	proof         string
	origin        string
	raw           []byte
	// body is the report as the platform serves it to a reader, each list it took joined beside its digest.
	body map[string]any
	// unanswered is how many posts the platform closes unanswered before it takes one, and closed how many it closed.
	unanswered, closed int
	// lists are the lists the platform took by digest, and listPosts each body that sent them with its bearer.
	lists     map[string]json.RawMessage
	listPosts []listsPost
	// listsStatus and listsAnswer, when set, are how the platform answers every list post, refusal, when set, its
	// reason for refusing every list it is sent, reportStatus and reportAnswer, when either is set, how it answers every
	// report, and listsUnanswered whether the platform holds every list post open until the run gives up on it. A post of
	// no list counts in probes alone, probeAnswer, when set, is the 200 the platform answers it with, and
	// withoutListsRoute makes the platform one that answers 404 there and, unless reportStatus or reportAnswer is set,
	// 204 to every report.
	listsStatus, reportStatus                       int
	listsAnswer, refusal, reportAnswer, probeAnswer string
	listsUnanswered, withoutListsRoute              bool
	probes                                          int
}

type listsPost struct {
	authorization string
	raw           []byte
}

const listsPath = "/v1/cluster-report-lists"

// wanted is each digest the report names that the platform has not taken, in report order.
func (p *postedReport) wanted() []string {
	wanted := []string{}
	for _, app := range applicationsOf(p.body) {
		if digest, ok := app["resourcesDigest"].(string); ok && p.lists[digest] == nil && !slices.Contains(wanted, digest) {
			wanted = append(wanted, digest)
		}
	}
	return wanted
}

func applicationsOf(body map[string]any) []map[string]any {
	argocd, _ := body["argocd"].(map[string]any)
	apps, _ := argocd["applications"].([]any)
	out := make([]map[string]any, 0, len(apps))
	for _, app := range apps {
		if m, ok := app.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

// joinLists serves each taken list as the resources of every application naming it, as the platform's read does.
func (p *postedReport) joinLists(t *testing.T) {
	t.Helper()
	for _, app := range applicationsOf(p.body) {
		digest, _ := app["resourcesDigest"].(string)
		if list := p.lists[digest]; list != nil {
			var resources any
			require.NoError(t, json.Unmarshal(list, &resources))
			app["resources"] = resources
		}
	}
}

// takeLists stores each list of a lists post under the digest of its exact bytes and answers what it stored.
func (p *postedReport) takeLists(w http.ResponseWriter, r *http.Request) {
	data, err := io.ReadAll(r.Body)
	if string(data) == `{"lists":[]}` {
		p.probes++
	} else {
		p.listPosts = append(p.listPosts, listsPost{authorization: r.Header.Get("Authorization"), raw: data})
	}
	switch {
	case p.withoutListsRoute:
		http.NotFound(w, r)
		return
	case string(data) == `{"lists":[]}`:
		_, _ = io.WriteString(w, cmp.Or(p.probeAnswer, `{"stored":[],"refused":[]}`))
		return
	}
	if p.listsUnanswered {
		<-r.Context().Done()
		return
	}
	if p.listsStatus != 0 {
		w.WriteHeader(p.listsStatus)
		_, _ = io.WriteString(w, p.listsAnswer)
		return
	}
	var sent struct {
		Lists []json.RawMessage `json:"lists"`
	}
	if err == nil {
		err = json.Unmarshal(data, &sent)
	}
	if err != nil || sent.Lists == nil {
		http.Error(w, "no lists", http.StatusBadRequest)
		return
	}
	stored, refused := []string{}, []map[string]string{}
	for _, list := range sent.Lists {
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256(list))
		if p.refusal != "" {
			refused = append(refused, map[string]string{"digest": digest, "reason": p.refusal})
			continue
		}
		p.lists[digest] = list
		stored = append(stored, digest)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"stored": stored, "refused": refused})
}

func fakePlatform(t *testing.T, unanswered int) (*httptest.Server, *postedReport) {
	t.Helper()
	posted := &postedReport{unanswered: unanswered, lists: map[string]json.RawMessage{}}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posted.mu.Lock()
		defer posted.mu.Unlock()
		if r.URL.Path == listsPath {
			posted.takeLists(w, r)
			return
		}
		if posted.closed < posted.unanswered {
			posted.closed++
			conn, _, err := w.(http.Hijacker).Hijack()
			if assert.NoError(t, err) {
				_ = conn.Close()
			}
			return
		}
		posted.posts++
		posted.authorization = r.Header.Get("Authorization")
		posted.proof = r.Header.Get("Mitstack-Report-Proof")
		posted.origin = "https://" + r.Host
		data, err := io.ReadAll(r.Body)
		posted.raw = data
		if err == nil {
			err = json.Unmarshal(data, &posted.body)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if posted.reportAnswer != "" || posted.reportStatus != 0 {
			if posted.reportStatus != 0 {
				w.WriteHeader(posted.reportStatus)
			}
			_, _ = io.WriteString(w, posted.reportAnswer)
			return
		}
		if wanted := posted.wanted(); len(wanted) > 0 && !posted.withoutListsRoute {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string][]string{"listsWanted": wanted})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return server, posted
}

func writeServerCA(t *testing.T, server *httptest.Server) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.pem")
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

func inputs(url string) report.Inputs {
	return report.Inputs{URL: url, ListsURL: listsURL, SubscriptionID: "sub_0123456789ab", ToolsImage: testutil.ToolsImage, ProofScript: proofScript}
}

const reportURL, listsURL = "https://api.mitstack.dev/v1/cluster-reports", "https://api.mitstack.dev" + listsPath

func manifests(t *testing.T, url string) []byte {
	t.Helper()
	rendered, err := report.Manifests(inputs(url))
	require.NoError(t, err)
	return rendered
}

func stringMap(m any) map[string]string {
	out := map[string]string{}
	for k, v := range m.(map[string]any) {
		out[k] = v.(string)
	}
	return out
}

func cronJob(t *testing.T, rendered []byte, name string) (job map[string]any, labels map[string]string, container any) {
	t.Helper()
	job = testutil.Named(t, testutil.Documents(t, rendered), "CronJob", name)
	pod := testutil.Field(t, job, "spec", "jobTemplate", "spec", "template")
	return job, stringMap(testutil.Field(t, pod, "metadata", "labels")), testutil.Field(t, pod, "spec", "containers", "0")
}

var imageScripts = map[string]string{"mitstack-node-report": "report.sh", "mitstack-mesh-probe": "mesh-probe.sh",
	"mitstack-security-scan": "security-scan.sh"}

func renderedScript(t *testing.T, url, name string) (script string, env map[string]string) {
	t.Helper()
	_, _, container := cronJob(t, manifests(t, url), name)
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/" + imageScripts[name]}, testutil.Field(t, container, "command"),
		"the CronJob runs the script the tools image carries, so the machine configuration carries no script")
	data, err := os.ReadFile(filepath.Join("scripts", imageScripts[name]))
	require.NoError(t, err)
	return string(data), testutil.ContainerEnv(t, container)
}

func meshTarget(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, components.MeshProbeAnswer)
	}))
	t.Cleanup(server.Close)
	return server.URL + "/"
}

func runReport(t *testing.T, fakes map[string]string, env ...string) (*testutil.Tools, *postedReport, string, error) {
	t.Helper()
	return runReportClosing(t, 0, fakes, env...)
}

// runReportClosing is runReport against a platform that closes its first unanswered posts without an answer.
func runReportClosing(t *testing.T, unanswered int, fakes map[string]string, env ...string) (*testutil.Tools, *postedReport, string, error) {
	t.Helper()
	server, posted := fakePlatform(t, unanswered)
	return runScriptOn(t, server, posted, fakes, env...)
}

// runScriptOn runs the report's script against the fakes and the fake platform server serving posted.
func runScriptOn(t *testing.T, server *httptest.Server, posted *postedReport, fakes map[string]string, env ...string) (*testutil.Tools, *postedReport, string, error) {
	t.Helper()
	all := map[string]string{"talosctl": fakeTalosctl, "kubectl": fakeKubectl}
	maps.Copy(all, fakes)
	tools := testutil.NewTools(t, all)
	if _, ok := all["jq"]; !ok {
		tools.AddImageJq(t)
	}
	token, account := filepath.Join(t.TempDir(), "token"), filepath.Join(t.TempDir(), "account")
	require.NoError(t, os.WriteFile(token, []byte(reportToken), 0o600))
	require.NoError(t, os.WriteFile(account, []byte(accountToken+"\n"), 0o600))

	script, rendered := renderedScript(t, server.URL, "mitstack-node-report")

	ca := writeServerCA(t, server)
	out, err := testutil.RunBash(t, script, tools.Env(append([]string{
		"GATEWAYS=10.0.0.2 10.0.0.248 10.0.0.249", "EGRESS_URL=" + egressTarget(t),
		"REPORT_URL=" + server.URL, "LISTS_URL=" + server.URL + listsPath, "SUBSCRIPTION_ID=sub_0123456789ab", "HOST_IP=10.0.0.6", "REPORT_PROOF_SCRIPT=" + rendered["REPORT_PROOF_SCRIPT"],
		"REPORT_TOKEN_FILE=" + token, "CURL_CA_BUNDLE=" + ca, "MESH_PROBE_URL=" + meshTarget(t),
		"MESH_PROBE_ANSWER=" + rendered["MESH_PROBE_ANSWER"], "MESH_PROBE_IDENTITY=" + rendered["MESH_PROBE_IDENTITY"],
		"MESH_PROBE_CONFIGMAP=" + rendered["MESH_PROBE_CONFIGMAP"], "OPENBAO_MEMBERS=" + openBao(t, healthyOpenBao...),
		"OPENBAO_CA_FILE=" + ca, "KNOWN_VALUE_ROLE=" + rendered["KNOWN_VALUE_ROLE"], "KNOWN_VALUE_PATH=" + rendered["KNOWN_VALUE_PATH"],
		"ACCOUNT_TOKEN_FILE=" + account, "SERVICE_PROBE_NAMESPACE=" + components.ServiceProbeNamespace, "ARGOCD_URL=" + argoCD(t, signedOut, http.StatusOK, loginsOff), "ARGOCD_COMPONENT_PREFIX=" + rendered["ARGOCD_COMPONENT_PREFIX"]}, env...)...))
	posted.mu.Lock()
	defer posted.mu.Unlock()
	posted.joinLists(t)
	return tools, posted, out, err
}

const (
	signedOut = `{"loggedIn":false}`
	loginsOff = `{"url":"https://argocd.example","userLoginsDisabled":true,"oidcConfig":null}`
	noSession = `{"error":"no session information","code":16,"message":"no session information"}`
)

// argoCDRoutes are the routes the report asks Argo CD without a session, in its order.
var argoCDRoutes = []string{"/api/v1/session/userinfo", "/api/v1/account", "/api/v1/applications", "/api/v1/applicationsets",
	"/api/v1/certificates", "/api/v1/clusters", "/api/v1/gpgkeys", "/api/v1/notifications/services",
	"/api/v1/notifications/templates", "/api/v1/notifications/triggers", "/api/v1/projects", "/api/v1/repocreds",
	"/api/v1/repositories", "/api/v1/settings", "/api/v1/settings/plugins", "/api/v1/write-repocreds",
	"/api/v1/write-repositories"}

// argoCD fakes the two routes Argo CD answers without a session, userinfo and settings, and refuses every other route.
func argoCD(t *testing.T, userinfo string, settingsStatus int, settings string) string {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.ContentLength > 0 {
			t.Errorf("the report asked %s %s with a credential or a body", r.Method, r.URL.Path)
		}
		switch r.URL.Path {
		case "/api/v1/session/userinfo":
			_, _ = io.WriteString(w, userinfo)
		case "/api/v1/settings":
			w.WriteHeader(settingsStatus)
			_, _ = io.WriteString(w, settings)
		default:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, noSession)
		}
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// openBaoMember is how one fake OpenBao member answers; httptest's servers share one certificate, so one CA covers all.
type openBaoMember struct {
	sealed, active, down bool
	delay                time.Duration
	seal, known          string
}

const accountToken, clientToken = "account-token-fixture", "b.client-token-fixture"

var healthyOpenBao = []openBaoMember{{active: true}, {}, {}}

// serveKnownValue answers the known value as OpenBao does, only to the role that logs in with the pod's account.
func (m openBaoMember) serveKnownValue(t *testing.T, w http.ResponseWriter, r *http.Request) {
	login, err := io.ReadAll(r.Body)
	assert.NoError(t, err)
	switch {
	case m.sealed:
		http.Error(w, `{"errors":["Vault is sealed"]}`, http.StatusServiceUnavailable)
	case r.URL.Path == "/v1/auth/kubernetes/login":
		assert.JSONEq(t, `{"role":"`+openbaoinit.KnownValueRole+`","jwt":"`+accountToken+`"}`, string(login), "the login of the report")
		_, _ = io.WriteString(w, `{"auth":{"client_token":"`+clientToken+`"}}`)
	case r.URL.Path == "/v1/kv/data/"+openbaoinit.KnownValuePath && r.Header.Get("X-Vault-Token") == clientToken:
		_, _ = io.WriteString(w, cmp.Or(m.known, `{"data":{"data":{"value":"`+openbaoinit.KnownValue+`"}}}`))
	default:
		http.NotFound(w, r)
	}
}

func openBao(t *testing.T, members ...openBaoMember) string {
	t.Helper()
	named := make([]string, 0, len(members))
	for i, m := range members {
		if m.down {
			named = append(named, fmt.Sprintf("openbao-%d=https://127.0.0.1:1", i))
			continue
		}
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(m.delay)
			switch r.URL.Path {
			case "/v1/sys/seal-status":
				_, _ = io.WriteString(w, cmp.Or(m.seal, fmt.Sprintf(`{"type":"shamir","initialized":true,"sealed":%t,"t":1,"n":1,"storage_type":"raft"}`, m.sealed)))
			case "/v1/sys/leader":
				_, _ = fmt.Fprintf(w, `{"ha_enabled":true,"is_self":%t,"leader_address":"https://openbao-0.openbao-internal:8200"}`, m.active)
			default:
				m.serveKnownValue(t, w, r)
			}
		}))
		t.Cleanup(server.Close)
		named = append(named, fmt.Sprintf("openbao-%d=%s", i, server.URL))
	}
	return strings.Join(named, " ")
}

func TestReport_PostsEachNodeWithItsTalosVersionAndAllocatableTheEtcdMembershipAndEachApplicationsHealthComparedRevisionAndAppliedObjectsSignedForItsExactBody(t *testing.T) {
	tools, posted, out, err := runReport(t, map[string]string{"date": reportAt})

	require.NoError(t, err, out)
	testutil.Golden(t, filepath.Join("testdata", "golden", "healthy-body.json"), posted.raw)
	assert.Equal(t, "Bearer report-token-fixture", posted.authorization)
	assert.Equal(t, "sub_0123456789ab", posted.body["subscriptionId"])
	assert.Equal(t, readJSON(t, "testdata", "golden", "nodes.json"), posted.body["nodes"], "each node's addresses with their types, the release its machine-config annotation names or null, the time its server-created annotation names or null, its zone and region labels, every manager of its zone label, each taint without the time it was added, and whether the node is unschedulable")
	assert.Equal(t, []any{}, posted.body["ingresses"], "a cluster with no Ingress reports an empty list")
	assert.Equal(t, readJSON(t, "testdata", "golden", "argocd.json"), posted.body["argocd"], "each Application names the revision Argo CD compared it against or null and its last sync's phase with the message cut to 256 characters, and a Secret is among the applied objects, each with its identity, sync and health alone, while a Healthy CronJob's message, which says its last run failed, stays")
	wantCalls := []string{
		"kubectl get applications.argoproj.io -n argocd -o json",
		"kubectl " + nodesRead,
		"kubectl " + keySetRead,
		"talosctl " + membersRead,
		"talosctl " + volumesRead,
		"kubectl " + cloudNativePGRead,
		"kubectl " + storageRead,
	}
	for _, kind := range subscriptionKinds {
		wantCalls = append(wantCalls, "kubectl "+subscriptionRead(kind))
	}
	calls := tools.Calls(t)
	require.NotEmpty(t, calls)
	beside := []string{"kubectl " + meshProbeRead, "kubectl " + podsRead, "kubectl " + workloadsRead, "kubectl " + ingressesRead, "kubectl " + defaultDenyRead,
		"talosctl " + etcdStatusRead, "kubectl " + sealedSecretsRead, "kubectl " + appProjectsRead, "kubectl " + fixturesRead,
		"kubectl " + objectStoresRead, "kubectl " + serviceProbeRead,
		"kubectl " + scansRead, "kubectl " + scanCronJobRead, "kubectl " + scanEventsRead}
	for _, read := range beside {
		assert.Contains(t, calls[:len(calls)-1], read, "a read beside the others ends before the proof")
	}
	calls = slices.DeleteFunc(calls, func(c string) bool {
		return slices.Contains(beside, c) || strings.HasPrefix(c, "date ") || strings.HasPrefix(c, "kubectl "+dryRun)
	})
	assert.Equal(t, append(wantCalls, "kubectl "+proofRequest(posted)), calls, "the proof is minted once the body is final")
	assert.Equal(t, reportProof, posted.proof, "the post carries the proof the block's script printed for its exact body")
}

// bootIDs is each posted node's bootID by its name, failing on a row that carries no bootID member at all.
func bootIDs(t *testing.T, posted *postedReport) map[string]any {
	t.Helper()
	out := map[string]any{}
	for _, row := range posted.body["nodes"].([]any) {
		n := row.(map[string]any)
		require.Contains(t, n, "bootID", "node %v carries no bootID member", n["name"])
		out[n["name"].(string)] = n["bootID"]
	}
	return out
}

func TestReport_PostsANodeWhoseNodeObjectListsNoBootIDWithANullBootIDBesideTheOthersBootIDs(t *testing.T) {
	cases := map[string]string{
		"the node's nodeInfo has no bootID":    `jq '.items[2].status.nodeInfo |= del(.bootID)' testdata/nodes.json`,
		"the node's nodeInfo has an empty one": `jq '.items[2].status.nodeInfo.bootID = ""' testdata/nodes.json`,
	}
	for name, answer := range cases {
		t.Run(name, func(t *testing.T) {
			_, posted, out, err := runReport(t, kubectlWith(nodesRead, answer))

			require.NoError(t, err, out)
			assert.Equal(t, 1, posted.posts, "the report posts once although a node lists no boot ID")
			assert.Equal(t, map[string]any{"poc-talos4-cp1": "6f1c2a4e-8b3d-4f5a-9c7e-0d2b4a6c8e1f",
				"poc-talos4-cp2": "a3e5c7b9-1d2f-4a6b-8c0e-2f4a6b8c0d1e", "poc-talos4-cp3": nil}, bootIDs(t, posted),
				"the node that lists no boot ID reads null and the others keep theirs")
		})
	}
}

func TestReport_GivesEachNodeTheSameBootIDInTwoReportsWithNoBootBetweenAndANewOneToANodeThatRebooted(t *testing.T) {
	rebooted := `jq '.items[1].status.nodeInfo.bootID = "0b7d9f1a-3e5c-4d7f-a1b3-5c7e9a1b3d5f"' testdata/nodes.json`

	_, before, out, err := runReport(t, nil)
	require.NoError(t, err, out)
	_, quiet, out, err := runReport(t, nil)
	require.NoError(t, err, out)
	_, after, out, err := runReport(t, kubectlWith(nodesRead, rebooted))
	require.NoError(t, err, out)

	assert.Equal(t, bootIDs(t, before), bootIDs(t, quiet), "two reports with no boot between them carry each node's same boot ID")
	want := bootIDs(t, before)
	want["poc-talos4-cp2"] = "0b7d9f1a-3e5c-4d7f-a1b3-5c7e9a1b3d5f"
	assert.Equal(t, want, bootIDs(t, after), "only the node that rebooted carries a boot ID that differs from the report before")
}

// etcdMember is the etcd member with each member's health in members.txt order, the leader cp1, and no failed read.
func etcdMember(healthy ...bool) map[string]any {
	members := []any{
		map[string]any{"id": "25afe91c7e8956f1", "hostname": "poc-talos4-cp2", "peerURLs": []any{"https://10.0.0.6:2380"}, "learner": false},
		map[string]any{"id": "a48f107742a8605c", "hostname": "poc-talos4-cp1", "peerURLs": []any{"https://10.0.0.5:2380"}, "learner": false},
		map[string]any{"id": "1948ccd42e0e52cd", "hostname": "poc-talos4-cp4", "peerURLs": []any{"https://10.0.0.7:2380"}, "learner": true},
	}
	for i, member := range members {
		member.(map[string]any)["healthy"] = healthy[i]
	}
	return map[string]any{"members": members, "leader": "a48f107742a8605c", "statusError": nil}
}

func TestReport_NamesEachEtcdMembersHealthTheLeaderAndTheStatusReadThatFailed(t *testing.T) {
	twoAnswer := "head -n 3 testdata/etcd-status.txt; echo 'error from node 10.0.0.7: rpc error: code = Unavailable' >&2; exit 1"
	alarmed := `sed '/^10.0.0.7/s/ *$/     memberID 1948ccd42e0e52cd alarm:NOSPACE/' testdata/etcd-status.txt`
	cases := map[string]struct {
		status      string
		healthy     []bool
		leader      any
		statusError any
	}{
		"every node answers": {"cat testdata/etcd-status.txt", []bool{true, true, true}, "a48f107742a8605c", nil},
		"the learner's node is stopped": {twoAnswer, []bool{true, true, false}, "a48f107742a8605c",
			map[string]any{"exitStatus": float64(1), "stderr": "error from node 10.0.0.7: rpc error: code = Unavailable\n"}},
		"the learner names an alarm": {alarmed, []bool{true, true, false}, "a48f107742a8605c", nil},
		"the status read times out":  {"sleep 10", []bool{false, false, false}, nil, map[string]any{"exitStatus": float64(124), "stderr": ""}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, posted, out, err := runReport(t, map[string]string{"talosctl": talosctlWith("cat testdata/volumes.json", tc.status)}, "REPORT_READ_SECONDS=1")

			require.NoError(t, err, out)
			want := etcdMember(tc.healthy...)
			want["leader"], want["statusError"] = tc.leader, tc.statusError
			assert.Equal(t, want, posted.body["etcd"], "a member whose node does not answer reads unhealthy, never healthy")
		})
	}
}

func TestReport_NamesEachOpenBaoMembersSealStateTheActiveOneTheHashOfTheKnownValueItServesAndEachReadThatFailed(t *testing.T) {
	failed := func(read string, status float64) map[string]any {
		return map[string]any{"error": map[string]any{"read": read, "exitStatus": status}}
	}
	refusedLogin := func(status float64) map[string]any { return failed("auth/kubernetes/login", status) }
	serves := map[string]any{"sha256": fmt.Sprintf("%x", sha256.Sum256([]byte(openbaoinit.KnownValue)))}
	member := func(name string, sealed, active bool, known ...map[string]any) map[string]any {
		return map[string]any{"name": name, "initialized": true, "sealed": sealed, "active": active, "knownValue": append(known, serves)[0]}
	}
	unread := func(name string, status float64, known map[string]any) map[string]any {
		return map[string]any{"name": name, "initialized": nil, "sealed": nil, "active": nil, "knownValue": known,
			"error": failed("sys/seal-status", status)["error"]}
	}
	cases := map[string]struct {
		members []openBaoMember
		want    []any
		leader  any
	}{
		"every member is unsealed": {healthyOpenBao,
			[]any{member("openbao-0", false, true), member("openbao-1", false, false), member("openbao-2", false, false)}, "openbao-0"},
		"one member is sealed": {[]openBaoMember{{active: true}, {sealed: true}, {}},
			[]any{member("openbao-0", false, true), member("openbao-1", true, false, refusedLogin(22)), member("openbao-2", false, false)}, "openbao-0"},
		"the active member does not answer": {[]openBaoMember{{down: true}, {}},
			[]any{unread("openbao-0", 7, refusedLogin(7)), member("openbao-1", false, false)}, nil},
		"one member answers too late": {[]openBaoMember{{active: true}, {delay: 3 * time.Second}},
			[]any{member("openbao-0", false, true), unread("openbao-1", 124, refusedLogin(124))}, "openbao-0"},
		"one member answers JSON that is not an object": {[]openBaoMember{{active: true}, {seal: "[1]"}},
			[]any{member("openbao-0", false, true), unread("openbao-1", 0, serves)}, "openbao-0"},
		"one member's answer holds no known value": {[]openBaoMember{{active: true}, {known: `{"data":{"data":{}}}`}},
			[]any{member("openbao-0", false, true), member("openbao-1", false, false, failed("kv/data/"+openbaoinit.KnownValuePath, 0))}, "openbao-0"},
		"the cluster runs no OpenBao": {nil, []any{}, nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, posted, out, err := runReport(t, nil, "REPORT_READ_SECONDS=1", "OPENBAO_MEMBERS="+openBao(t, tc.members...))

			require.NoError(t, err, out)
			openbao, ok := posted.body["openbao"].(map[string]any)
			require.True(t, ok, "the report carries no openbao member")
			for _, got := range openbao["members"].([]any) {
				for _, read := range []any{got, testutil.Field(t, got, "knownValue")} {
					if failed, ok := read.(map[string]any)["error"].(map[string]any); ok {
						assert.IsType(t, "", failed["stderr"], "the failed read carries curl's stderr")
						delete(failed, "stderr")
					}
				}
			}
			assert.Equal(t, map[string]any{"members": tc.want, "leader": tc.leader}, openbao)
		})
	}
}

func TestReport_PostsNoKnownValueAndPutsNoTokenOnACommandLine(t *testing.T) {
	curl, err := exec.LookPath("curl")
	require.NoError(t, err)

	tools, posted, out, err := runReport(t, map[string]string{"curl": "exec '" + curl + `' "$@"`})

	require.NoError(t, err, out)
	calls := strings.Join(tools.Calls(t), "\n")
	require.Contains(t, calls, "/v1/kv/data/"+openbaoinit.KnownValuePath, "the read of the known value")
	for _, secret := range []string{openbaoinit.KnownValue, accountToken, clientToken} {
		assert.NotContains(t, string(posted.raw)+out+calls, secret, "the report, its log or a command line")
	}
}

func TestReport_ReadsNoServiceProbeOnAClusterThatRunsNoOpenBao(t *testing.T) {
	_, env := renderedScript(t, reportURL, "mitstack-node-report")
	require.Empty(t, env["SERVICE_PROBE_NAMESPACE"], "the manifests of a cluster that runs no OpenBao name none")

	tools, posted, out, err := runReport(t, nil, "SERVICE_PROBE_NAMESPACE=")

	require.NoError(t, err, out)
	assert.NotContains(t, posted.body, "serviceProbe")
	assert.NotContains(t, tools.Calls(t), "kubectl "+serviceProbeRead)
}

func TestManifests_PointsTheReportAtEachOpenBaoPodByANameItsCertificateHoldsTrustsItsAuthorityAndOpenBaoTakesItsCallsOnItsAPIPort(t *testing.T) {
	set, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	tls := testutil.Documents(t, testutil.Manifest(t, "mitstack-hosting-tls", set.Served).Bytes)
	statefulSet := testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "openbao", set.Served).Bytes), "StatefulSet")[0]
	in := inputs(reportURL)
	in.OpenBao = true
	rendered, err := report.Manifests(in)
	require.NoError(t, err)
	job, labels, container := cronJob(t, rendered, "mitstack-node-report")
	env := testutil.ContainerEnv(t, container)
	endpoints := map[string]testutil.CiliumEndpoint{
		"OpenBao":    testutil.Endpoint("openbao", nil, map[string]string{"app.kubernetes.io/name": "openbao", "component": "server"}),
		"the report": testutil.Endpoint("mitstack-node", nil, labels),
	}
	policies := testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "mitstack-hosting-flows", set.Served).Bytes), "CiliumClusterwideNetworkPolicy")
	require.Len(t, policies, 1)
	assert.Contains(t, testutil.Grants(t, policies[0], endpoints, "OpenBao"), "ingress with the report on 8200/TCP 15008/TCP")

	domain := fmt.Sprintf("%s.%s.svc", testutil.Field(t, statefulSet, "spec", "serviceName"), testutil.Field(t, statefulSet, "metadata", "namespace"))
	var want []string
	for i := range components.OpenBaoMembers {
		pod := fmt.Sprintf("%s-%d", testutil.Field(t, statefulSet, "metadata", "name"), i)
		want = append(want, fmt.Sprintf("%s=https://%s.%s:8200", pod, pod, domain))
	}
	assert.Equal(t, strings.Join(want, " "), env["OPENBAO_MEMBERS"])
	assert.Equal(t, []string{openbaoinit.KnownValueRole, openbaoinit.KnownValuePath, components.ServiceProbeNamespace},
		[]string{env["KNOWN_VALUE_ROLE"], env["KNOWN_VALUE_PATH"], env["SERVICE_PROBE_NAMESPACE"]}, "what the report reads on a cluster that runs OpenBao")
	assert.Contains(t, testutil.Field(t, testutil.Named(t, tls, "Certificate", "openbao-tls"), "spec", "dnsNames"), "*."+domain)

	bundle := testutil.Named(t, tls, "Bundle", "openbao-ca")
	assert.Contains(t, testutil.Field(t, job, "spec", "jobTemplate", "spec", "template", "spec", "volumes"),
		map[string]any{"name": "openbao-ca", "configMap": map[string]any{"name": testutil.Field(t, bundle, "metadata", "name"), "optional": true}})
	assert.Contains(t, testutil.Field(t, container, "volumeMounts"),
		map[string]any{"name": "openbao-ca", "mountPath": "/var/run/openbao-ca", "readOnly": true})
	assert.Equal(t, "/var/run/openbao-ca/"+testutil.Field(t, bundle, "spec", "target", "configMap", "key").(string), env["OPENBAO_CA_FILE"],
		"trust-manager names the ConfigMap after its Bundle and writes the authority under the Bundle's key")
}

func TestManifests_GivesTheReportTheDatabaseCAReadOnlyToCheckEachInstanceManagersCertificate(t *testing.T) {
	set, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	tls := testutil.Documents(t, testutil.Manifest(t, "mitstack-hosting-tls", set.Served).Bytes)
	bundle := testutil.Named(t, tls, "Bundle", "mitstack-database-ca")

	job, _, container := cronJob(t, manifests(t, reportURL), "mitstack-node-report")

	assert.Contains(t, testutil.Field(t, job, "spec", "jobTemplate", "spec", "template", "spec", "volumes"),
		map[string]any{"name": "mitstack-database-ca", "configMap": map[string]any{"name": testutil.Field(t, bundle, "metadata", "name"), "optional": true}})
	assert.Contains(t, testutil.Field(t, container, "volumeMounts"),
		map[string]any{"name": "mitstack-database-ca", "mountPath": "/var/run/mitstack-database-ca", "readOnly": true})
	assert.Equal(t, "/var/run/mitstack-database-ca/"+testutil.Field(t, bundle, "spec", "target", "configMap", "key").(string),
		testutil.ContainerEnv(t, container)["DATABASE_CA_FILE"], "trust-manager names the ConfigMap after its Bundle and writes the authority under the Bundle's key")
}

func TestManifests_PointsTheReportAtArgoCDsServerServiceOnItsHTTPSPort(t *testing.T) {
	_, env := renderedScript(t, reportURL, "mitstack-node-report")
	service := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "argocd", components.Default().Served).Bytes), "Service", "argocd-server")

	assert.Equal(t, fmt.Sprintf("https://argocd-server.%s.svc", testutil.Field(t, service, "metadata", "namespace")), env["ARGOCD_URL"],
		"curl asks port 443 of an https URL that names no port")
	assert.Contains(t, testutil.Field(t, service, "spec", "ports"),
		map[string]any{"name": "https", "protocol": "TCP", "port": 443, "targetPort": 8080})
}

func proofRequest(posted *postedReport) string {
	return fmt.Sprintf("%s--for %s --body-sha256 %x", tokenRequest, posted.origin, sha256.Sum256(posted.raw))
}

const (
	clusterRootList           = "sha256:62dcee5ef135fa2701256bdd6f11dc17c992a25260a42fd34d344089a8781e98"
	repositoryCredentialsList = "sha256:e7d0b570618d6e7a64829b4b258c59384f9f2be2d218685b08415dd5652dc3f7"
	shopList                  = "sha256:4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"
)

// namedDigests is the digest each Application of a posted report names by its name, nil for none, failing on an
// Application that carries its list inline.
func namedDigests(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var body map[string]any
	require.NoError(t, json.Unmarshal(raw, &body))
	out := map[string]any{}
	for _, app := range applicationsOf(body) {
		assert.NotContains(t, app, "resources", "%s carries its list inside the report", app["name"])
		out[app["name"].(string)] = app["resourcesDigest"]
	}
	return out
}

// sentDigests is the digest of each list every list post carried, in the order it was sent.
func sentDigests(t *testing.T, posted *postedReport) []string {
	t.Helper()
	out := []string{}
	for _, post := range posted.listPosts {
		var sent struct {
			Lists []json.RawMessage `json:"lists"`
		}
		require.NoError(t, json.Unmarshal(post.raw, &sent))
		for _, list := range sent.Lists {
			out = append(out, fmt.Sprintf("sha256:%x", sha256.Sum256(list)))
		}
	}
	return out
}

func TestReport_SendsEachListThePlatformWantsOnceUnderTheReportTokenAndNoListItHolds(t *testing.T) {
	server, posted := fakePlatform(t, 0)
	posted.lists[clusterRootList] = json.RawMessage(`[]`)

	_, _, out, err := runScriptOn(t, server, posted, kubectlWith(applicationsRead,
		`jq '.items += [.items[-1] | .metadata.name = "shop-copy"]' testdata/applications.json`))

	require.NoError(t, err, out)
	assert.Equal(t, map[string]any{"cluster-root": clusterRootList, "repository-credentials": repositoryCredentialsList,
		"shop": shopList, "shop-copy": shopList}, namedDigests(t, posted.raw), "each list is named by the digest of its exact bytes")
	require.Len(t, posted.listPosts, 1)
	assert.Equal(t, "Bearer "+reportToken, posted.listPosts[0].authorization)
	assert.ElementsMatch(t, []string{repositoryCredentialsList, shopList}, sentDigests(t, posted),
		"a list two Applications share goes once, and the list the platform holds stays home")

	_, _, out, err = runScriptOn(t, server, posted, nil)
	require.NoError(t, err, "a report the platform answers 204, holding each list it names, failed:\n%s", out)
	assert.Len(t, posted.listPosts, 1, "a report whose lists the platform holds sends none")

	posted.reportAnswer = `{}`
	_, _, out, err = runScriptOn(t, server, posted, nil)
	require.NoError(t, err, "a report the platform answers 200 without listsWanted failed:\n%s", out)
	assert.Len(t, posted.listPosts, 1, "an answer without listsWanted wants no list")
}

// failingOn fakes tool to fail on an argument matching pattern and to run the real tool on any other.
func failingOn(tool, pattern string) map[string]string {
	return map[string]string{tool: `for arg; do case $arg in ` + pattern + `) exit 1 ;; esac; done
exec "$(PATH=${PATH#*:} command -v ` + tool + `)" "$@"`}
}

func TestReport_ThatCannotSendItsListsStillSetsTheDayLongTTLAndExitsNonZeroNamingWhy(t *testing.T) {
	type failure struct {
		status                        int
		answer, refusal, reportAnswer string
		fakes                         map[string]string
		says                          string
	}
	failures := map[string]failure{
		"the platform answers 503": {status: http.StatusServiceUnavailable,
			says: "report: the platform did not take the lists: HTTP 503"},
		"the platform answers 400 naming why": {status: http.StatusBadRequest, answer: "no lists\n",
			says: "report: the platform did not take the lists: HTTP 400: no lists"},
		"the platform answers 202": {status: http.StatusAccepted,
			says: "report: the platform did not take the lists: HTTP 202"},
		"the platform answers 200 naming neither what it stored nor what it refused": {status: http.StatusOK, answer: `{}`,
			says: "report: the platform's answer to the lists does not name what it stored and refused as JSON arrays"},
		"the platform answers 200 leaving a list it was sent unnamed": {status: http.StatusOK, answer: `{"stored":[],"refused":[]}`,
			says: "report: the platform's answer to the lists neither stores nor refuses the list " + clusterRootList},
		"the platform refuses each list": {refusal: "the cluster's lists pass 64 MiB",
			says: "report: the platform refused the list " + clusterRootList + ": the cluster's lists pass 64 MiB"},
		"the run cannot write the post of the lists": {fakes: failingOn("cat", "*/lists/*"),
			says: "report: could not write the post of the lists the platform wants"},
		"the run cannot write the headers of the post of the lists": {fakes: failingOn("rm", "*/lists-answer.json"),
			says: "report: could not write the headers of the post of the lists the platform wants"},
	}
	for name, digest := range map[string]string{"a file beside the lists": "sha256:../body.full.json", "a short digest": "sha256:0123abcd",
		"a well-formed digest the report does not name": "sha256:" + strings.Repeat("0", 64)} {
		failures["the platform wants "+name] = failure{reportAnswer: `{"listsWanted":["` + digest + `"]}`,
			says: "report: the platform wants the list " + digest + ", which this report does not name\n"}
	}
	for name, answer := range map[string]string{"whose listsWanted is no list": `{"listsWanted":"all"}`, "with null": `null`, "with an array": `[1]`, "with no JSON": `not json`} {
		failures["the platform answers the report 200 "+name] = failure{reportAnswer: answer, says: "report: the platform's answer to the report does not name the lists it wants as JSON"}
	}
	for name, tc := range failures {
		t.Run(name, func(t *testing.T) {
			server, posted := fakePlatform(t, 0)
			posted.listsStatus, posted.listsAnswer, posted.refusal, posted.reportAnswer = tc.status, tc.answer, tc.refusal, tc.reportAnswer
			failed := "[" + reportJob("mitstack-node", "mitstack-node-report-old-failed", "mitstack-node-report", failedRun, noTTL) + "]"
			fakes := map[string]string{"kubectl": kubectlAnswering(map[string]string{workloadsRead: withJobs(failed), "patch jobs.batch": "echo patched"})}
			maps.Copy(fakes, tc.fakes)

			tools, _, out, err := runScriptOn(t, server, posted, fakes)

			require.Error(t, err, "a run whose lists the platform did not store passed:\n%s", out)
			assert.Contains(t, out, tc.says)
			assert.Equal(t, 1, posted.posts, "the report the platform took")
			assert.Equal(t, tc.status != 0 || tc.refusal != "", len(posted.listPosts) > 0,
				"a post of lists goes only with a list the report names and the platform's answer wants, once the run could write it")
			assert.Equal(t, []string{"kubectl " + selfCheck, ttlPatch + " mitstack-node-report-old-failed"}, ttlStepCalls(t, tools),
				"the run still gives its finished Jobs the one-day TTL")
		})
	}
}

func TestReport_ThatCannotSizeAListNamesItSendsTheListsBeforeAndAfterItAndExitsNonZero(t *testing.T) {
	sizing := `case "$(readlink /proc/$$/fd/0)" in */lists/` + strings.TrimPrefix(clusterRootList, "sha256:") + `) exit 1 ;; esac
exec "$(PATH=${PATH#*:} command -v wc)" "$@"`

	_, posted, out, err := runReport(t, map[string]string{"wc": sizing})

	require.Error(t, err, "a run that sent no list it could not size passed:\n%s", out)
	assert.Contains(t, out, "report: could not size the list "+clusterRootList+"\n")
	assert.ElementsMatch(t, []string{shopList, repositoryCredentialsList}, sentDigests(t, posted),
		"the list queued before the one it could not size and the list after it still go")
}

func TestReport_NamesNoListForAnApplicationWhoseAppliedObjectsPassTheLimitOfOneListAndSaysSo(t *testing.T) {
	cases := map[string]struct {
		answers map[string]string
		kinds   []string
		objects int
	}{
		"4000 applied objects": {map[string]string{applicationsRead: `jq '.items[0].status.resources = [range(4000) | {version: "v1", kind: "ConfigMap", namespace: "app-shop", name: "settings-\(.)", status: "Synced"}]' testdata/applications.json`}, without(), 4},
		"1000 applied objects, each with a 256-character message, beside 1000 labelled namespaces": {map[string]string{
			applicationsRead:              `jq '.items[0].status.resources = [range(1000) | {group: "apps", kind: "Deployment", namespace: "app-shop", name: "web-\(.)", status: "Synced", health: {status: "Degraded", message: ("x" * 256)}}]' testdata/applications.json`,
			subscriptionRead("namespace"): `jq -n '{items: [range(1000) | {metadata: {name: "app-\(.)", labels: {"mitstack.dev/subscription": "sub_slice0123456"}}}]}'`,
		}, without("deployment.apps", "appproject.argoproj.io", "externalsecret.external-secrets.io"), 1000},
	}
	failingLong := `printf 'curl: (28) %s\n' "$(head -c 300 /dev/zero | tr '\0' x)" >&2; exit 28`
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			tc.answers[podsRead] = "cat testdata/traefik-pods.json"
			tc.answers[ingressesRead] = `jq -n '{items: [{spec: {rules: [range(50) | {host: "app-\(.).apps.example"}]}}]}'`

			_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(tc.answers), "date": reportAt,
				"curl": answeringTraefik(t, map[string]string{`*"--resolve "*`: failingLong})})

			require.NoError(t, err, out)
			assert.LessOrEqual(t, len(posted.raw), 256<<10, "the body fits the platform's limit")
			assert.Len(t, posted.body["ingressAnswers"], 150, "every Traefik node's answers for 50 hosts, each message cut to 256 characters, count against the limit")
			assert.Equal(t, readJSON(t, "testdata", "golden", "argocd-without-largest-applied.json"), posted.body["argocd"], "the list past the limit is left out whole, and each Application keeps its revision, so no observer reads a left-out object absent")
			assert.Nil(t, namedDigests(t, posted.raw)["cluster-root"], "the report names no list the platform would refuse")
			assert.Regexp(t, `report: the applied objects of cluster-root take \d+ bytes, past the 262144 the platform takes in one list, so the report names none\n`, out)
			assert.Len(t, posted.body["nodes"], 3, "the rest of the report stays whole")
			assert.ElementsMatch(t, tc.kinds, posted.body["subscriptionResourceKinds"], "a kind whose objects would pass 1000 is left out whole")
			assert.Len(t, posted.body["subscriptionResources"], tc.objects, "each kind listed is listed whole")
		})
	}
}

func TestReport_CarriesEachListInlineToAPlatformWithoutTheListsRouteAsFarAsItsLimitAllowsComponentsGoingFirstLargestFirst(t *testing.T) {
	answers := map[string]struct {
		status int
		body   string
	}{"204": {}, "200 naming no list": {http.StatusOK, `{"took":true}`}, "202": {http.StatusAccepted, ""}}
	for name, tc := range map[string]struct {
		lists string
		want  map[string]int
	}{
		"a body within the limit carries every list": {`{"component-kyverno": 30, "cluster": 40, "app-shop": 10}`, map[string]int{"component-kyverno": 30, "cluster": 40, "app-shop": 10}},
		"a body past the limit by less than the largest component's list leaves out that list alone, though another list is larger": {`{"component-kyverno": 300, "component-harbor": 150, "cluster": 340, "app-shop": 100}`, map[string]int{"component-kyverno": -1, "component-harbor": 150, "cluster": 340, "app-shop": 100}},
		"a body past the limit by more than every component's list leaves those out, then the largest other list":                   {`{"component-kyverno": 120, "component-harbor": 100, "component-cert-manager": 30, "cluster": 450, "app-shop": 340}`, map[string]int{"component-kyverno": -1, "component-harbor": -1, "component-cert-manager": -1, "cluster": -1, "app-shop": 340}},
	} {
		for answer, reply := range answers {
			t.Run(name+", the report answered "+answer, func(t *testing.T) {
				server, posted := fakePlatform(t, 0)
				posted.withoutListsRoute, posted.reportStatus, posted.reportAnswer = true, reply.status, reply.body

				_, _, out, err := runScriptOn(t, server, posted, kubectlWith(applicationsRead, "jq -n --argjson lists '"+tc.lists+`' '{items: [$lists | to_entries[] | .key as $app | {metadata: {name: $app, namespace: "argocd"}, status: {health: {status: "Healthy"}, sync: {status: "Synced"}, resources: [range(.value) | {group: "apps", kind: "Deployment", namespace: "app-shop", name: "\($app)-\(10000 + . | tostring | .[1:])", status: "Synced", health: {status: "Degraded", message: ("x" * 200)}}]}}]}'`))

				require.NoError(t, err, out)
				assert.Equal(t, []int{1, 1, 0}, []int{posted.posts, posted.probes, len(posted.listPosts)}, "the report the platform took, the post of no list that found no route, and the posts of lists")
				assert.Contains(t, out, "report: the platform answers a post of no list with HTTP 404, so the report carries each list inline as far as the platform's limit allows\n"+
					"report: the post of no list ended with curl exit status 0\n")
				carried := map[string]int{}
				for _, app := range applicationsOf(posted.body) {
					resources, listed := app["resources"].([]any)
					carried[app["name"].(string)] = map[bool]int{true: len(resources), false: -1}[listed]
				}
				assert.Equal(t, tc.want, carried, "the objects each Application carries, -1 for no list, in a body of %d bytes", len(posted.raw))
			})
		}
	}
}

func TestReport_LogsTheFirst256BytesOfAProbeAnswerThatSwitchesNothingAndCarriesEachListInline(t *testing.T) {
	server, posted := fakePlatform(t, 0)
	posted.probeAnswer = `{"stored":"` + strings.Repeat("x", 300) + `"}`

	_, _, out, err := runScriptOn(t, server, posted, nil)

	require.NoError(t, err, out)
	assert.Contains(t, out, "report: the post of no list ended with curl exit status 0, and the platform answered: "+posted.probeAnswer[:256]+"\n")
	assert.Empty(t, posted.listPosts, "a run that carries each list inline posts none")
}

// twoHundredApplications answers 200 Applications whose lists of 20 objects each take two posts together.
const twoHundredApplications = `jq -n '{items: [range(200) | "app-\(.)" as $app | {metadata: {name: $app, namespace: "argocd"}, status: {health: {status: "Healthy"}, sync: {status: "Synced"}, resources: [range(20) | {group: "apps", kind: "Deployment", namespace: $app, name: "web-\(.)", status: "Synced", health: {status: "Degraded", message: ("x" * 200)}}]}}]}'`

func TestReport_SendsEveryListOf200ApplicationsWhoseListsTogetherPassThePlatformsLimitInBatchesOfAtMostOneMebibyte(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(applicationsRead, twoHundredApplications))

	require.NoError(t, err, out)
	assert.LessOrEqual(t, len(posted.raw), 256<<10, "the report fits the platform's limit")
	digests := namedDigests(t, posted.raw)
	require.Len(t, digests, 200)
	sent := 0
	for i, post := range posted.listPosts {
		assert.LessOrEqual(t, len(post.raw), 1<<20, "list post %d fits the platform's limit for one post", i)
		assert.Equal(t, "Bearer "+reportToken, post.authorization, "list post %d carries the report token", i)
		sent += len(post.raw)
	}
	assert.Greater(t, sent, 256<<10, "the lists together pass the limit of one report")
	for _, app := range applicationsOf(posted.body) {
		assert.NotNil(t, digests[app["name"].(string)], "%s names its list", app["name"])
		assert.Len(t, app["resources"], 20, "%s's list reached the platform whole", app["name"])
	}
}

func TestReport_LeavesOutTheStartAndMeshRedirectionOfEveryPodButTraefiksIstioCNIsAndZtunnelsBeforeAnyApplicationsAppliedObjects(t *testing.T) {
	crowded, _ := crowdedPods(t)
	started := `.status.startTime = "2026-11-28T08:00:00Z" | .metadata.annotations = {"ambient.istio.io/redirection": "enabled"}`

	_, posted, out, err := runReport(t, kubectlWith(podsRead, `jq -s '{items: ((.[0].items | map(`+started+`)) + .[1].items)}' `+crowded+" testdata/traefik-pods.json"))

	require.NoError(t, err, out)
	assert.LessOrEqual(t, len(posted.raw), 256<<10, "the body fits the platform's limit")
	assert.Equal(t, readJSON(t, "testdata", "golden", "argocd.json"), posted.body["argocd"], "the pods' start and mesh redirection make room before any applied list goes")
	pods := posted.body["pods"].([]any)
	require.Len(t, pods, 1007, "every pod stays listed")
	assert.Equal(t, readJSON(t, "testdata", "golden", "traefik-pods.json").([]any)[:5], pods[1000:1005],
		"Traefik's, istio-cni's and ztunnel's pods keep their start and mesh redirection")
	for _, pod := range append(pods[:1000:1000], pods[1005:]...) {
		assert.NotContains(t, pod, "startedAt", "a left-out start is absent, never null")
		assert.NotContains(t, pod, "meshRedirection", "a left-out mesh redirection is absent, never null")
	}
}

func readJSON(t *testing.T, path ...string) any {
	t.Helper()
	var v any
	data, err := os.ReadFile(filepath.Join(path...))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &v))
	return v
}

func TestReport_ListsTheObjectsOfEachKindItReadWholeAndLeavesOutAKindWhoseReadFailsOrIsCutShort(t *testing.T) {
	cases := map[string]struct {
		read, answer string
		wantKinds    []string
	}{
		"every read answers":                 {nodesRead, "cat testdata/nodes.json", subscriptionKinds},
		"the deployment read fails":          {subscriptionRead("deployment.apps"), `echo 'error: forbidden' >&2; exit 1`, without("deployment.apps")},
		"the deployment read prints no list": {subscriptionRead("deployment.apps"), `echo 'not json'`, without("deployment.apps")},
		"the deployment read is cut short by the time limit": {subscriptionRead("deployment.apps"), "sleep 10",
			subscriptionKinds[:slices.Index(subscriptionKinds, "deployment.apps")]},
		"the namespace read holds more objects than one report carries": {subscriptionRead("namespace"),
			`jq -n '{apiVersion: "v1", kind: "List", items: [range(1001) | {metadata: {name: "app-\(.)", labels: {"mitstack.dev/subscription": "sub_slice0123456"}}}]}'`,
			without("namespace")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, posted, out, err := runReport(t, kubectlWith(tc.read, tc.answer), "REPORT_READ_SECONDS=1")

			require.NoError(t, err, out)
			assert.Len(t, posted.body["nodes"], 3, "a kind left out still leaves a full report")
			kinds := []any{}
			for _, kind := range tc.wantKinds {
				kinds = append(kinds, kind)
			}
			assert.Equal(t, kinds, posted.body["subscriptionResourceKinds"])
			listed := slices.DeleteFunc(readJSON(t, "testdata", "golden", "subscription-resources.json").([]any),
				func(o any) bool { return !slices.Contains(kinds, o.(map[string]any)["kind"]) })
			assert.Equal(t, listed, posted.body["subscriptionResources"], "the list holds exactly the objects of the kinds it names")
			assert.NotContains(t, posted.body, "subscriptionResourcesComplete", "no whole-list flag lets an observer read an unread kind absent")
			madeAt := fmt.Sprint(posted.body["madeAt"])
			_, err = time.Parse("2006-01-02T15:04:05Z", madeAt)
			require.NoError(t, err, "madeAt, when the reads began, in reportedAt's UTC format")
			assert.LessOrEqual(t, madeAt, posted.body["reportedAt"], "the reads begin no later than the report is made")
		})
	}
}

// everyCheck is the checks member naming each of the platform verdict's nine checks, in the order it judges them.
var everyCheck = map[string]any{"contract": "node-report/v1", "names": []any{"routes", "exposure", "credentials", "version",
	"advisories", "admission", "default-deny", "cis-benchmark", "nsa-scan"}}

func TestReport_PostsEachMemberItReadsFromAHealthyCluster(t *testing.T) {
	fakes := kubectlWith(ingressesRead, "cat testdata/ingresses.json")
	fakes["date"] = reportAt
	_, posted, out, err := runReport(t, fakes)
	require.NoError(t, err, out)
	assert.NotContains(t, string(posted.raw), "CIPHERTEXT", "no sealed credential's encrypted data leaves the cluster")
	cases := map[string]struct {
		member, msg string
		want        any
	}{
		"every pod with its namespace, node, phase, controller kind, whether no node can take it, its placement when none can, and containers": {"pods", "", readJSON(t, "testdata", "golden", "pods.json")},
		"each node's state and ephemeral volume with its encryption": {"systemVolumes", "",
			readJSON(t, "testdata", "golden", "system-volumes.json")},
		"the key set the API server signs service account tokens with, under jwks": {"jwks",
			"the report's jwks member is the API server's key set as read", readJSON(t, "testdata", "jwks.json")},
		"CloudNativePG's clusters with their current primary, archiving and last backup, databases and roles": {"cloudNativePG", "",
			readJSON(t, "testdata", "golden", "cloudnative-pg.json")},
		"each plugin CloudNativePG finds by a Service in its own namespace, in name order, and none a Service elsewhere names": {
			"cloudNativePGPlugins", "", []any{"barman-cloud.cloudnative-pg.io", "other.example"}},
		"each ObjectStore with every server's recovery window, and one the plugin has not written a status for": {"cloudNativePGObjectStores", "",
			readJSON(t, "testdata", "golden", "cloudnative-pg-object-stores.json")},
		"each claim with its storage class, phase, requested size and bound capacity, and the default storage classes": {"storage", "",
			readJSON(t, "testdata", "golden", "storage.json")},
		"every Service with its type, whether or not a block labelled it": {"services", "",
			readJSON(t, "testdata", "golden", "services.json")},
		"the node-report contract and each of the verdict's nine checks": {"checks", "", everyCheck},
		"Argo CD's Services": {"argocd.services", "", []any{map[string]any{"name": "argocd-server", "type": "ClusterIP"},
			map[string]any{"name": "argocd-repo-server", "type": "ClusterIP"}}},
		"Argo CD's Ingresses": {"argocd.ingresses", "", []any{map[string]any{"name": "argocd-server"}}},
		"every Ingress in every namespace with its class, each hostname its rules name once, wildcards too, and the addresses its status holds, and one of a class Traefik does not serve with none": {
			"ingresses", "", readJSON(t, "testdata", "golden", "ingresses.json")},
		"Argo CD's pods with their images": {"kubernetes", "", map[string]any{"argocdPods": []any{map[string]any{
			"name": "argocd-server-5d9c7b8f4-x2x7q", "containers": []any{map[string]any{
				"image": "quay.io/argoproj/argocd:v3.5.5@sha256:13db7b10db23283b1b36f855046602e18539a8a8204c9f6f0aa4a9a6ff5e4f3c"}}}}}},
		"each default-deny policy with its selector, types and rule counts": {"defaultDenyPolicies", "",
			readJSON(t, "testdata", "golden", "default-deny-policies.json")},
		"when the service probe's secret was last refreshed, its certificate last issued and each sealed file last opened": {"serviceProbe", "",
			readJSON(t, "testdata", "golden", "service-probe.json")},
		"each sealed repository credential's name, secret type, project and URL, from its template alone": {"repositorySecrets", "",
			readJSON(t, "testdata", "golden", "repository-secrets.json")},
		"each AppProject with its source repositories": {"appProjects", "", readJSON(t, "testdata", "golden", "app-projects.json")},
		"each admission fixture named for a rule, dry-run in rule order with its answer": {"admission", "",
			readJSON(t, "testdata", "golden", "admission.json")},
		"the scan CronJob's last runs and each kept summary": {"securityScans", "", readJSON(t, "testdata", "golden", "security-scans.json")},
		"a call from inside the mesh answered, a plain call from outside refused while ztunnel presents the target's certificate, and a call to a port no policy admits dropped": {
			"mesh", "", map[string]any{"callFromInside": map[string]any{"passed": true},
				"plainCallFromOutside": map[string]any{"passed": true, "probedAt": "2026-10-23T15:42:31Z", "curlExitStatus": float64(56),
					"stderr": "curl: (56) Recv failure: Connection reset by peer\n"},
				"unadmittedCallFromOutside": map[string]any{"passed": true, "probedAt": "2026-10-23T15:42:31Z", "port": float64(8081),
					"curlExitStatus": float64(28), "stderr": "curl: (28) Connection timed out after 5002 milliseconds\n"},
				"workloadIdentity": map[string]any{"passed": true, "probedAt": "2026-10-23T15:42:31Z", "identity": components.MeshProbeIdentity,
					"serial": "5E1C0A9F3B2D47E8", "notBefore": "2026-10-23T09:12:00Z", "notAfter": "2026-10-24T09:12:00Z"}}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, testutil.Field(t, posted.body, strings.Split(tc.member, ".")...), tc.msg)
		})
	}
}

func TestReport_CutsAnIngressClassFromItsAnnotationAndAClustersArchivingMessageTo256CharactersAndReadsALastBackupWithNoConditionAsNull(t *testing.T) {
	long := strings.Repeat("m", 300)
	failing := `jq '.items[0].status.conditions = [{type: "ContinuousArchiving", status: "False", reason: "ContinuousArchivingFailing", message: "` + long + `"}]' testdata/cloudnative-pg.json`
	ingress := `echo '{"items": [{"metadata": {"annotations": {"kubernetes.io/ingress.class": "` + long + `"}}}]}'`

	_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{cloudNativePGRead: failing, ingressesRead: ingress})})

	require.NoError(t, err, out)
	assert.Equal(t, long[:256], testutil.Field(t, posted.body, "ingresses", "0", "class"))
	assert.Equal(t, map[string]any{"status": "False", "reason": "ContinuousArchivingFailing", "message": long[:256]},
		testutil.Field(t, posted.body, "cloudNativePG", "0", "continuousArchiving"))
	assert.Nil(t, testutil.Field(t, posted.body, "cloudNativePG", "0", "lastBackup"), "a Cluster that has taken no backup holds no LastBackupSucceeded condition")
}

func TestReport_NamesEachAppliedObjectsArgoCDHealthAndEachContainersStateButNoTerminatedContainersMessage(t *testing.T) {
	_, posted, out, err := runReport(t, nil)

	require.NoError(t, err, out)
	assert.NotContains(t, string(posted.raw), "termination-message-fixture", "a terminated container's message is whatever the app wrote")
	for name, c := range readJSON(t, "testdata", "golden", "object-health.json").(map[string]any) {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, testutil.Field(t, c, "want"), testutil.Field(t, posted.body, strings.Split(testutil.Field(t, c, "member").(string), ".")...))
		})
	}
}

func TestReport_CarriesEachFailedContainersMessageCutTo256BytesFromTheNewestFailedPodOfEachJobTheKitRendersAndNoneOfAnAppsJob(t *testing.T) {
	_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{podsRead: `jq --rawfile stop ../noderollout/testdata/upgrade-stop/an-installer-the-node-cannot-pull.log '(.items[].status.containerStatuses[] | select(.name == "apply-machine-config") | .state.terminated.message) = $stop' testdata/failed-job-pods.json`, workloadsRead: "cat testdata/failed-jobs.json"})})

	require.NoError(t, err, out)
	assert.Equal(t, readJSON(t, "testdata", "golden", "failed-job-pods.json"), posted.body["pods"], "the newest failed pod of a kit Job carries the message of each container that exited non-zero, cut to 256 bytes, which for the node rollout ends with its stop's quote of the tool's error, or null for one killed before it printed, while its older pod, a container that exited 0 and an app's own Job carry none")
	assert.NotContains(t, string(posted.raw), "app-job-message-fixture", "an app's own Job's message is whatever the app wrote")
}

func TestReport_CarriesTheExitCodeReasonAndTimeOfEachFailedContainerOfARunnerPodInTheRunnersNamespaceNowOrOnItsLastRunWithTheKitContainersMessageAndNoneOfTheJobsOwn(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(podsRead, "cat testdata/failed-runner-pods.json"), "RUNNERS_NAMESPACE="+components.RunnersNamespace)

	require.NoError(t, err, out)
	assert.Equal(t, readJSON(t, "testdata", "golden", "failed-runner-pods.json"), posted.body["pods"], "a runner pod's dind that failed and now waits, runs again or has stopped carries its exit code, reason, time and the last 256 bytes of its message; the runner container, where the job runs, carries its exit code, reason and time alone; a container whose current run ended cleanly, a running runner pod, a runner pod outside the runners namespace and an app's restarted pod carry no failure")
	assert.NotContains(t, string(posted.raw), "runner-job-message-fixture", "the runner container's message is whatever the job wrote")
	assert.NotContains(t, string(posted.raw), "foreign-runner-message-fixture", "a runner pod outside the kit's namespace belongs to an app")
	assert.NotContains(t, string(posted.raw), "app-restart-message-fixture", "an app container's message is whatever the app wrote")
}

func TestReport_CarriesWhatTheSchedulerReservesAndWhyForEachWaitingPodNullWhereItSaysNoneAndNothingForAScheduledOne(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(podsRead, "cat testdata/runner-pods.json"))
	require.NoError(t, err, out)

	waiting, err := report.Read{Body: posted.raw}.Unschedulable()

	require.NoError(t, err)
	requests := map[string]string{}
	for _, w := range waiting {
		requests[w.Name] = w.Request().String()
	}
	assert.Equal(t, map[string]string{
		"mitstack-runners/runner-1": "2500m CPU and 5120Mi",
		"mitstack-runners/runner-2": "4000m CPU and 3072Mi",
	}, requests, "the runner with its dind sidecar, and the runner whose init container started after its sidecar costs most")
	assert.Equal(t, readJSON(t, "testdata", "golden", "runner-pods.json"), posted.body["pods"], "each waiting runner carries its placement with its tolerations, null as it sets none, its requests, and the scheduler's message cut to 256 characters, null where its condition carries none; the scheduled runner carries none of them")
}

func TestReport_CarriesOneMessageOfAtMost256BytesForEachOf40FailedKitJobsInsideThePlatformsLimit(t *testing.T) {
	_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{workloadsRead: "jq -n -f testdata/forty-kit-jobs.jq", podsRead: "jq -n -f testdata/forty-kit-job-pods.jq"})})

	require.NoError(t, err, out)
	assert.LessOrEqual(t, len(posted.raw), 256<<10, "the body fits the platform's limit")
	carried := 0
	for _, pod := range posted.body["pods"].([]any) {
		if message, ok := testutil.Field(t, pod, "containers", "0", "message").(string); ok {
			carried++
			assert.True(t, len(message) == 255 && utf8.ValidString(message) && strings.HasSuffix(message, "."), "a message is the end of its log in whole characters, not %q", message)
		}
	}
	assert.Equal(t, 40, carried, "one message for each Job, from its newest failed pod")
}

// answeringTraefik answers each curl call whose arguments match a pattern as its body says, and passes every other call on.
func answeringTraefik(t *testing.T, answers map[string]string) string {
	t.Helper()
	curl, err := exec.LookPath("curl")
	require.NoError(t, err)
	script := "case \"$*\" in\n"
	for pattern, answer := range answers {
		script += pattern + ")\n" + answer + "\n;;\n"
	}
	return script + "*) exec '" + curl + "' \"$@\" ;;\nesac\n"
}

const timedOut = "echo 'curl: (28) Connection timed out after 5002 milliseconds' >&2; exit 28"

var shopAnswers = map[string]string{
	`*"--resolve shop.example:30081:10.0.0.5 "*`:  "printf 502",
	`*"--resolve shop.example:8443:10.244.1.4 "*`: "printf 200",
	`*"--resolve shop.example:30081:10.0.0.6 "*`:  timedOut,
	`*"--resolve shop.example:8443:10.244.2.4 "*`: "echo 'curl: (7) Failed to connect to shop.example port 8443 after 3 ms' >&2; exit 7",
	`*"--resolve shop.example:30081:10.0.0.7 "*`:  "true",
}

func shopAnswer(node string, address any, pod string, podAddress, nodePort, onPod any) any {
	return map[string]any{"node": node, "address": address, "host": "shop.example",
		"pod": map[string]any{"name": pod, "address": podAddress}, "nodePort": nodePort, "podAddress": onPod}
}

func callFailed(status any, message string) any {
	return map[string]any{"error": map[string]any{"exitStatus": status, "message": message}}
}

var answered502, answered200 = map[string]any{"status": float64(502)}, map[string]any{"status": float64(200)}

func TestReport_CarriesEachTraefiksAnswerForEachIngressHostEachPodsStartAndMeshRedirectionAndTheRestartsOfTraefikIstioCNIAndZtunnel(t *testing.T) {
	fakes := map[string]string{
		"kubectl": kubectlAnswering(map[string]string{podsRead: "cat testdata/traefik-pods.json", ingressesRead: "cat testdata/traefik-ingresses.json"}),
		"curl":    answeringTraefik(t, shopAnswers),
	}

	tools, posted, out, err := runReport(t, fakes)

	require.NoError(t, err, out)
	assert.Equal(t, readJSON(t, "testdata", "golden", "traefik-pods.json"), posted.body["pods"],
		"every pod's start and mesh redirection or null, and each container's restarts and newest start for the pods of Traefik's, istio-cni's and ztunnel's DaemonSets alone")
	assert.Equal(t, []any{
		shopAnswer("poc-talos4-cp1", "10.0.0.5", "traefik-7xk2p", "10.244.1.4", answered502, answered200),
		shopAnswer("poc-talos4-cp2", "10.0.0.6", "traefik-9mq4z", "10.244.2.4", callFailed(float64(28), "curl: (28) Connection timed out after 5002 milliseconds"),
			callFailed(float64(7), "curl: (7) Failed to connect to shop.example port 8443 after 3 ms")),
		shopAnswer("poc-talos4-cp3", "10.0.0.7", "traefik-b2r8w", nil, callFailed(float64(0), "curl exited 0 with no HTTP status"), callFailed(nil, "the pod has no address to call")),
	}, posted.body["ingressAnswers"], "one entry per Traefik node and Ingress host, in node order, and none for a wildcard host, a lookalike in another namespace or another controller's pod")
	var asked []string
	for _, call := range tools.Calls(t) {
		args := strings.Fields(call)
		if target := flagValue(args, "--resolve"); args[0] == "curl" && target != "" {
			assert.Equal(t, "5", flagValue(args, "--max-time"), "a call to Traefik ends within the gateway probe's 5 seconds: %q", args)
			assert.Contains(t, args, "--haproxy-protocol", "a call to Traefik sends the PROXY header the load balancer sends: %q", args)
			assert.False(t, slices.ContainsFunc(args, skipsVerification), "a call to Traefik that accepts any certificate: %q", args)
			asked = append(asked, target+" "+args[len(args)-1])
		}
	}
	assert.ElementsMatch(t, []string{"shop.example:30081:10.0.0.5 https://shop.example:30081/", "shop.example:8443:10.244.1.4 https://shop.example:8443/",
		"shop.example:30081:10.0.0.6 https://shop.example:30081/", "shop.example:8443:10.244.2.4 https://shop.example:8443/",
		"shop.example:30081:10.0.0.7 https://shop.example:30081/"}, asked, "each node's NodePort and each Traefik pod's address, at the host the Ingresses name")
}

func TestReport_NamesWhyItMakesNoCallForANodeWithoutAnInternalIPOrAPodWithoutAWebsecurePortAndCallsANodesRunningTraefikPod(t *testing.T) {
	cases := map[string]struct {
		read, answer string
		first        any
	}{
		"a node with no InternalIP": {nodesRead, `jq '.items[0].status.addresses |= map(select(.type != "InternalIP"))' testdata/nodes.json`,
			shopAnswer("poc-talos4-cp1", nil, "traefik-7xk2p", "10.244.1.4", callFailed(nil, "the node has no InternalIP to call"), answered200)},
		"a pod with no websecure port": {podsRead, `jq '.items[0].spec.containers[0].ports |= map(select(.name != "websecure"))' testdata/traefik-pods.json`,
			shopAnswer("poc-talos4-cp1", "10.0.0.5", "traefik-7xk2p", "10.244.1.4", answered502, callFailed(nil, "the pod names no websecure port to call"))},
		"a failed pod still holding an address beside the running one": {podsRead,
			`jq '.items += [.items[0] | .metadata.name = "traefik-2dead" | .status.phase = "Failed" | .status.podIP = "10.244.1.99"]' testdata/traefik-pods.json`,
			shopAnswer("poc-talos4-cp1", "10.0.0.5", "traefik-7xk2p", "10.244.1.4", answered502, answered200)},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			answers := map[string]string{podsRead: "cat testdata/traefik-pods.json", ingressesRead: "cat testdata/traefik-ingresses.json"}
			answers[tc.read] = tc.answer

			_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(answers), "curl": answeringTraefik(t, shopAnswers)})

			require.NoError(t, err, out)
			entries, ok := posted.body["ingressAnswers"].([]any)
			require.True(t, ok && len(entries) == 3, "one entry per Traefik node: %v", posted.body["ingressAnswers"])
			assert.Equal(t, tc.first, entries[0], "each answer is the call its member names, or the reason no call was made")
		})
	}
}

func TestReport_NamesNoIngressAnswersWhenItCannotReadThePodsOrTheIngressesOrKeepACallsAnswer(t *testing.T) {
	failsOnACallsAnswer := `case "$*" in *'--arg code'*'--rawfile stderr'*) exit 5 ;; esac` + "\nexec '" + imageJq(t) + `' "$@"`
	for name, fakes := range map[string]map[string]string{"pods": kubectlWith(podsRead, "exit 1"), "ingresses": kubectlWith(ingressesRead, "exit 1"),
		"a call's answer": {"kubectl": kubectlAnswering(manyHosts(1)), "curl": answeringTraefik(t, map[string]string{`*"--resolve "*`: "printf 200"}), "jq": failsOnACallsAnswer}} {
		t.Run(name, func(t *testing.T) {
			_, posted, out, err := runReport(t, fakes)

			require.NoError(t, err, out)
			assert.Contains(t, posted.body, "ingressAnswers")
			assert.Nil(t, posted.body["ingressAnswers"], "no list reads as every Traefik answering or as none to call")
		})
	}
}

func answersSeen(t *testing.T, posted *postedReport) map[string]int {
	t.Helper()
	seen := map[string]int{}
	for _, entry := range posted.body["ingressAnswers"].([]any) {
		for _, call := range []string{"nodePort", "podAddress"} {
			answer, err := json.Marshal(entry.(map[string]any)[call])
			require.NoError(t, err)
			seen[string(answer)]++
		}
	}
	return seen
}

func manyHosts(hosts int) map[string]string {
	return map[string]string{podsRead: "cat testdata/traefik-pods.json",
		ingressesRead: fmt.Sprintf(`jq -n '{items: [{spec: {rules: [range(%d) | {host: "app-\(.).apps.example"}]}}]}'`, hosts)}
}

func TestReport_CallsAtMost16EntriesAtOnceAndNoneOnceTheCallsHaveRunOneLimit(t *testing.T) {
	ended := filepath.Join(t.TempDir(), "a call ended")
	runsUntilTheLimitCutsIt := "touch '" + ended + "'; exit 124"
	readsTheClock := `if [ "$*" != +%s ]; then PATH=${PATH#*:} exec date "$@"; elif [ -e '` + ended + `' ]; then echo 1060; else echo 1000; fi`

	tools, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(manyHosts(20)), "date": readsTheClock,
		"curl": answeringTraefik(t, map[string]string{`*"--resolve "*`: runsUntilTheLimitCutsIt})}, "REPORT_READ_SECONDS=60")

	require.NoError(t, err, out)
	require.Len(t, posted.body["ingressAnswers"], 60, "three Traefik nodes and 20 hosts")
	assert.Equal(t, map[string]int{`{"error":{"exitStatus":124,"message":""}}`: 32,
		`{"error":{"exitStatus":null,"message":"the report's time for these calls ran out"}}`: 88}, answersSeen(t, posted),
		"the first 16 entries' calls are cut at the limit, and every later entry says the time ran out")
	assert.Equal(t, 32, strings.Count(strings.Join(tools.Calls(t), "\n"), "--resolve"), "no call for an entry the time ran out on")
}

func TestReport_LeavesOutCurlsMessageFromEveryIngressAnswerWhenTheBodyWouldStillPassThePlatformsLimit(t *testing.T) {
	failingLong := `printf 'curl: (28) %s\n' "$(head -c 300 /dev/zero | tr '\0' x)" >&2; exit 28`

	_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(manyHosts(250)), "date": reportAt,
		"curl": answeringTraefik(t, map[string]string{`*"--resolve "*`: failingLong})})

	require.NoError(t, err, out)
	assert.LessOrEqual(t, len(posted.raw), 256<<10, "the body fits the platform's limit")
	assert.Equal(t, map[string]int{`{"error":{"exitStatus":28}}`: 1250,
		`{"error":{"exitStatus":null,"message":"the pod has no address to call"}}`: 250}, answersSeen(t, posted),
		"every Traefik answer keeps curl's exit status and leaves its message out, never null, and a reason the report gives stays")
}

func TestManifests_LetsTheReportReachTraefiksWebsecurePortInsideAndOutsideTheMesh(t *testing.T) {
	set, err := components.Hosting(testutil.HostingInputs(t))
	require.NoError(t, err)
	_, labels, _ := cronJob(t, manifests(t, reportURL), "mitstack-node-report")
	endpoints := map[string]testutil.CiliumEndpoint{
		"Traefik":    testutil.Endpoint("traefik", nil, map[string]string{"app.kubernetes.io/name": "traefik"}),
		"the report": testutil.Endpoint("mitstack-node", nil, labels),
	}
	policies := testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "mitstack-hosting-flows", set.Served).Bytes), "CiliumClusterwideNetworkPolicy")
	require.Len(t, policies, 1)

	grants := testutil.Grants(t, policies[0], endpoints, "Traefik")

	assert.Equal(t, []string{"egress to entity kube-apiserver", "ingress from entity world on 8000/TCP 8443/TCP", "ingress from nodes map[node-role.kubernetes.io/control-plane:] on 8443/TCP", "ingress with the report on 8443/TCP 15008/TCP"}, grants, "a call to another node's NodePort arrives on 8443 from the control-plane node the report runs on, and one inside the mesh on 15008")
}

func meshLogRead(pod, query string) string {
	return "get --raw /api/v1/namespaces/istio-system/pods/" + pod + "/log?" + query
}

// meshAnswers serve ztunnel's lines with the tab it writes after a message that has no fields, which the fixture files lack.
var meshAnswers = map[string]string{
	podsRead: "cat testdata/mesh-pods.json",
	meshLogRead("ztunnel-h3j6k", "container=istio-proxy"):               `awk -F'\t' 'NF == 4 && $3 ~ /^inpod::/ {$0 = $0 "\t"} 1' testdata/mesh-logs/ztunnel-h3j6k.log`,
	meshLogRead("ztunnel-h3j6k", "previous=true&container=istio-proxy"): "cat testdata/mesh-logs/ztunnel-h3j6k.previous.log",
	meshLogRead("istio-cni-node-q5d7h", "container=install-cni"):        "cat testdata/mesh-logs/istio-cni-node-q5d7h.log",
	meshLogRead("ztunnel-9b2kd", "container=istio-proxy"):               `echo 'Error from server (Forbidden): pods "ztunnel-9b2kd" is forbidden: User "system:serviceaccount:mitstack-node:mitstack-node-report" cannot get resource "pods/log" in API group "" in the namespace "istio-system"' >&2; exit 1`,
}

func TestReport_NamesEachRunningPodOnANodeThatItsZtunnelsLinesDoNotHoldBesideTheLinesOfEachMeshContainersCurrentAndPreviousRun(t *testing.T) {
	_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(meshAnswers)})

	require.NoError(t, err, out)
	assert.Equal(t, readJSON(t, "testdata", "golden", "node-mesh.json"), posted.body["nodeMesh"],
		"each node's running ztunnel with the pods its lines hold and each running pod off the host network they do not, and each run's lines or failed read")
}

func TestReport_SaysItsZtunnelsLinesBeginAfterItsRunStartedAndHoldsAPodWhoseRetrySucceeded(t *testing.T) {
	rotated := `printf '%s\t%s\t%s\t%s\t%s\n' ` +
		`2026-11-28T12:00:00Z info inpod::statemanager 'pod received, starting proxy' 'uid="7e3d5a91-postgres" name="postgres-1" namespace="app-pg"' ` +
		`2026-11-28T12:00:01Z error inpod::workloadmanager 'failed to start proxy: Io(Os { code: 2 })' uid=7e3d5a91-postgres ` +
		`2026-11-28T12:00:31Z info inpod::statemanager 'retrying workload' 'uid="7e3d5a91-postgres"'`
	answers := maps.Clone(meshAnswers)
	answers[meshLogRead("ztunnel-h3j6k", "container=istio-proxy")] = rotated

	_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(answers)})

	require.NoError(t, err, out)
	ztunnel := posted.body["nodeMesh"].([]any)[0].(map[string]any)["ztunnel"].(map[string]any)
	assert.Equal(t, false, ztunnel["holdsFromRunStart"], "no version line, so the lines start after the run did")
	assert.Equal(t, []any{map[string]any{"namespace": "app-pg", "name": "postgres-1"}}, ztunnel["holds"], "a retry with no failure after it holds the pod again")
}

func TestReport_NamesNoNodeMeshWhenItCannotReadThePods(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(podsRead, "exit 1"))

	require.NoError(t, err, out)
	assert.Contains(t, posted.body, "nodeMesh")
	assert.Nil(t, posted.body["nodeMesh"], "no list reads as every node's mesh holding nothing")
}

func TestReport_LeavesOutTheOldestMeshLinesOfEachRunFirstAndCountsThemWhenTheBodyWouldPassThePlatformsLimit(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("testdata", "mesh-logs", "ztunnel-h3j6k.log"))
	require.NoError(t, err)
	ztunnel, cni := strings.Split(strings.TrimSuffix(string(fixture), "\n"), "\n"), []string{}
	for i := range 4000 {
		ztunnel = append(ztunnel, fmt.Sprintf("2026-11-28T11:00:00.%06dZ\tinfo\taccess\tconnection complete\tsrc.addr=10.244.1.4:%d %s", i, i, strings.Repeat("x", 160)))
		cni = append(cni, fmt.Sprintf("2026-11-28T11:00:00.%06dZ\tinfo\tcni-agent\tline %d", i, i))
	}
	answers := maps.Clone(meshAnswers)
	for read, lines := range map[string][]string{meshLogRead("ztunnel-h3j6k", "container=istio-proxy"): ztunnel,
		meshLogRead("istio-cni-node-q5d7h", "container=install-cni"): cni} {
		file := filepath.Join(t.TempDir(), "log")
		require.NoError(t, os.WriteFile(file, []byte(strings.Join(lines, "\n")+"\n"), 0o600))
		answers[read] = "cat " + file
	}

	_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(answers), "date": reportAt})

	require.NoError(t, err, out)
	assert.LessOrEqual(t, len(posted.raw), 256<<10, "the body fits the platform's limit")
	assert.Equal(t, readJSON(t, "testdata", "golden", "argocd.json"), posted.body["argocd"], "the lines go before any Application's applied objects")
	require.Len(t, posted.body["nodeMesh"], 3, "one entry for each node")
	node := posted.body["nodeMesh"].([]any)[0].(map[string]any)
	assert.Equal(t, readJSON(t, "testdata", "golden", "node-mesh.json").([]any)[0].(map[string]any)["ztunnel"], node["ztunnel"],
		"the pods ztunnel holds are read from every line, the left-out ones too")
	for i, source := range map[int][]string{0: cni, 3: ztunnel} {
		run := node["logs"].([]any)[i].(map[string]any)
		left := int(run["linesLeftOut"].(float64))
		require.Positive(t, left, "a run too long for the body leaves lines out: %v", run["pod"])
		var newest []any
		for _, line := range source[left:] {
			newest = append(newest, line)
		}
		assert.Equal(t, newest, run["lines"], "%v keeps its newest lines, and linesLeftOut counts the older ones", run["pod"])
	}
}

func TestReport_PaysForADrillsReadingsWithTheOldestMeshLinesAloneAndKeepsThemWholeInTheFullestBody(t *testing.T) {
	manyLines := map[string]string{meshLogRead("ztunnel-h3j6k", "container=istio-proxy"): `seq -f '2026-11-28T11:00:00Z info access connection complete %g' 8000`}
	manyObjects := `jq '.items[0].status.resources = [range(4000) | {version: "v1", kind: "ConfigMap", name: "settings-\(.)", status: "Synced"}]' testdata/applications.json`
	crowded, _ := crowdedPods(t)
	posts := func(answers map[string]string, env ...string) map[string]any {
		all := maps.Clone(meshAnswers)
		maps.Copy(all, answers)
		_, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(all), "date": reportAt}, env...)
		require.NoError(t, err, out)
		require.LessOrEqual(t, len(posted.raw), 256<<10, "the body fits the platform's limit")
		return posted.body
	}
	leftOut := func(body map[string]any) float64 {
		return body["nodeMesh"].([]any)[0].(map[string]any)["logs"].([]any)[3].(map[string]any)["linesLeftOut"].(float64)
	}

	roomy, without, with := posts(nil), posts(manyLines, "SERVICE_PROBE_NAMESPACE=", "OPENBAO_MEMBERS="), posts(manyLines)
	fullest := posts(map[string]string{applicationsRead: manyObjects, podsRead: "cat " + crowded})

	assert.Greater(t, leftOut(with), leftOut(without), "the readings take their room from the mesh lines")
	assert.Subset(t, fullest, map[string]any{"openbao": roomy["openbao"], "serviceProbe": roomy["serviceProbe"], "cloudNativePG": roomy["cloudNativePG"],
		"argocd": readJSON(t, "testdata", "golden", "argocd-without-largest-applied.json")}, "the readings outlast the largest Application's objects")
	delete(roomy, "nodeMesh")
	assert.Subset(t, with, roomy, "nothing but mesh lines is left out")
}

func TestReport_ReadsAtMost8MeshLogsAtOnceAndNoneOnceTheReadsHaveRunOneLimit(t *testing.T) {
	ended := filepath.Join(t.TempDir(), "a read ended")
	readsTheClock := `if [ "$*" != +%s ]; then PATH=${PATH#*:} exec date "$@"; elif [ -e '` + ended + `' ]; then echo 1060; else echo 1000; fi`
	tenZtunnels := `jq '.items = [range(10) as $i | .items[0] | .metadata.name = "ztunnel-\($i)"]' testdata/mesh-pods.json`
	answers := map[string]string{podsRead: tenZtunnels, "get --raw /api/v1/namespaces/istio-system/pods/": "touch '" + ended + "'; exit 124"}

	tools, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(answers), "date": readsTheClock}, "REPORT_READ_SECONDS=60")

	require.NoError(t, err, out)
	require.Len(t, posted.body["nodeMesh"], 3, "one entry for each node")
	seen := map[string]int{}
	for _, run := range posted.body["nodeMesh"].([]any)[0].(map[string]any)["logs"].([]any) {
		answer, err := json.Marshal(run.(map[string]any)["error"])
		require.NoError(t, err)
		seen[string(answer)]++
	}
	assert.Equal(t, map[string]int{`{"exitStatus":124,"message":""}`: 8, `{"exitStatus":null,"message":"the report's time for these reads ran out"}`: 12}, seen,
		"the first 8 of the 20 runs are cut at the limit, and every later one says the time ran out")
	assert.Equal(t, 8, strings.Count(strings.Join(tools.Calls(t), "\n"), "/log?"), "no read for a run the time ran out on")
}

func TestManifests_LetsTheReportReadTheLogsOfIstioSystemsPodsAndNothingElseThere(t *testing.T) {
	docs := testutil.Documents(t, manifests(t, reportURL))

	roles, bindings := inNamespace(t, testutil.Kind(docs, "Role"), "istio-system"), inNamespace(t, testutil.Kind(docs, "RoleBinding"), "istio-system")

	require.Len(t, roles, 1)
	require.Len(t, bindings, 1)
	assert.Equal(t, "mitstack-node-report-mesh-logs", testutil.Field(t, roles[0], "metadata", "name"))
	assert.Equal(t, []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"pods/log"}, "verbs": []any{"get"}}}, testutil.Field(t, roles[0], "rules"))
	assert.Equal(t, map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "mitstack-node-report-mesh-logs"},
		testutil.Field(t, bindings[0], "roleRef"))
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-node-report", "namespace": "mitstack-node"}},
		testutil.Field(t, bindings[0], "subjects"))
}

func TestReport_AsksEachArgoCDRouteWithoutASessionAndKeepsItsStatusItsSizeAndOneBooleanOfUserinfoAndOfSettings(t *testing.T) {
	signedIn, noJSON := `{"loggedIn":true,"username":"admin","iss":"argocd"}`, "signed out at https://argocd.example"
	cases := map[string]struct {
		userinfo            string
		settingsStatus      int
		settings            string
		loggedIn, loginsOff any
	}{
		"Argo CD refuses each route that needs a session": {signedOut, 200, loginsOff, false, true},
		"userinfo says a caller is signed in":             {signedIn, 200, loginsOff, true, true},
		"userinfo answers no JSON":                        {noJSON, 200, loginsOff, nil, true},
		"the settings say a user can log in":              {signedOut, 200, `{"url":"https://argocd.example","userLoginsDisabled":false}`, false, false},
		"the settings name no userLoginsDisabled":         {signedOut, 200, `{"url":"https://argocd.example","oidcConfig":null}`, false, nil},
		"the settings give userLoginsDisabled as text":    {signedOut, 200, `{"url":"https://argocd.example","userLoginsDisabled":"true"}`, false, nil},
		"the settings answer no JSON":                     {signedOut, 200, noJSON, false, nil},
		"the settings answer is empty":                    {signedOut, 200, "", false, nil},
		"the settings route answers another status":       {signedOut, 502, loginsOff, false, nil},
		"Argo CD does not answer":                         {},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			url, want := "https://127.0.0.1:1", []any{}
			if tc.userinfo != "" {
				url = argoCD(t, tc.userinfo, tc.settingsStatus, tc.settings)
			}
			for _, path := range argoCDRoutes {
				route := map[string]any{"path": path, "status": float64(401), "bytes": float64(len(noSession))}
				switch {
				case tc.userinfo == "":
					route = map[string]any{"path": path, "status": float64(0), "bytes": float64(0), "error": "curl exit 7"}
				case path == argoCDRoutes[0]:
					route = map[string]any{"path": path, "status": float64(200), "bytes": float64(len(tc.userinfo)), "loggedIn": tc.loggedIn}
				case path == "/api/v1/settings":
					route = map[string]any{"path": path, "status": float64(tc.settingsStatus), "bytes": float64(len(tc.settings)), "userLoginsDisabled": tc.loginsOff}
				}
				want = append(want, route)
			}

			_, posted, out, err := runReport(t, nil, "ARGOCD_URL="+url)

			require.NoError(t, err, out)
			assert.Equal(t, want, testutil.Field(t, posted.body, "argocd", "routes"))
			assert.NotContains(t, string(posted.raw), "argocd.example", "the report keeps one boolean of each answer and none of its text")
		})
	}
}

func TestReport_NamesAFailedVolumeCloudNativePGStorageOrServiceReadInlineWithItsExitStatusAsANumberInAFullReport(t *testing.T) {
	failedReads := readJSON(t, "testdata", "golden", "failed-reads.json").(map[string]any)
	cases := map[string]map[string]string{
		"the CloudNativePG read exits 1":                                        kubectlWith(cloudNativePGRead, `echo 'error: the server does not have a resource type "clusters"' >&2; exit 1`),
		"the CloudNativePG read times out":                                      kubectlWith(cloudNativePGRead, "exec tail -f /dev/null"),
		"the volume read exits 1":                                               {"talosctl": talosctlAnswering(`echo 'rpc error: 10.0.0.7 is unreachable' >&2; exit 1`)},
		"the volume read times out":                                             {"talosctl": talosctlAnswering("exec tail -f /dev/null")},
		"the volume read prints no JSON":                                        {"talosctl": talosctlAnswering("echo 'not json'")},
		"the volume read prints no volume":                                      {"talosctl": talosctlAnswering("true")},
		"the storage and Service read exits 1, for every Service and Argo CD's": kubectlWith(storageRead, `echo 'error: persistentvolumeclaims is forbidden' >&2; exit 1`),
		"the storage read times out":                                            kubectlWith(storageRead, "exec tail -f /dev/null"),
		"the storage and Service read prints no JSON":                           kubectlWith(storageRead, "echo 'not json'"),
		"the pod read exits 1, for every pod and Argo CD's":                     kubectlWith(podsRead, `echo 'error: pods is forbidden' >&2; exit 1`),
		"the pod read times out":                                                kubectlWith(podsRead, "exec tail -f /dev/null"),
		"the Ingress read exits 1, for every Ingress and Argo CD's":             kubectlWith(ingressesRead, `echo 'error: ingresses is forbidden' >&2; exit 1`),
		"the Ingress read prints no JSON":                                       kubectlWith(ingressesRead, "echo 'not json'"),
		"the default-deny read times out":                                       kubectlWith(defaultDenyRead, "exec tail -f /dev/null"),
		"a cluster without the Barman Cloud plugin, whose API server knows no ObjectStore and whose operator namespace holds no plugin Service": {
			"kubectl": kubectlAnswering(map[string]string{
				objectStoresRead: `echo "error: the server doesn't have a resource type \"objectstores\"" >&2; exit 1`,
				storageRead:      `jq 'del(.items[] | select(.metadata.labels["cnpg.io/pluginName"]))' testdata/storage-and-services.json`})},
		"the workload read is forbidden, so no CronJob or Job is listed": kubectlWith(workloadsRead, `printf 'Error from server (Forbidden): cronjobs.batch is forbidden: User cannot list resource "cronjobs"\n' >&2; exit 1`),
		"the service probe read times out":                               kubectlWith(serviceProbeRead, "exec tail -f /dev/null"),
		"the service probe read prints no JSON":                          kubectlWith(serviceProbeRead, "echo 'not json'"),
		"the ObjectStore read prints no JSON":                            kubectlWith(objectStoresRead, "echo 'not json'"),
	}
	require.Len(t, failedReads, len(cases), "each case has its expected members in the golden file")
	for name, fakes := range cases {
		t.Run(name, func(t *testing.T) {
			want := failedReads[name].(map[string]any)

			_, posted, out, err := runReport(t, fakes, "REPORT_READ_SECONDS=1")

			requireRunEnd(t, want["scheduledJobs"] != nil, out, err)
			assert.Len(t, posted.body["nodes"], 3)
			assert.Len(t, testutil.Field(t, posted.body, "argocd", "applications"), 3)
			assert.Equal(t, everyCheck, posted.body["checks"])
			for member, value := range want {
				assert.Equal(t, value, testutil.Field(t, posted.body, strings.Split(member, ".")...), member)
			}
		})
	}
}

func TestReport_ListsEachLabelledCronJobWithItsNewestFailureSinceItsLastSuccessAndCutsAMessageAt256BytesWholeCharacters(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(workloadsRead, `jq -s '.[0].items += .[1] | .[0]' testdata/workloads.json testdata/scheduled-jobs.json`))

	require.NoError(t, err, out)
	assert.Equal(t, readJSON(t, "testdata", "golden", "scheduled-jobs.json"), posted.body["scheduledJobs"], "a failure older than or at the last success gives no field, a newer one gives it, a CronJob with no success yet gives its one failure, an older failure shows beside a running Job, a failed counter alone and a same-named CronJob in another namespace name nothing, a tie goes to the greater Job name, and two CronJobs of one namespace keep their own Jobs")
	for _, c := range posted.body["scheduledJobs"].(map[string]any)["cronJobs"].([]any) {
		failure, _ := c.(map[string]any)["failedSinceSuccess"].(map[string]any)
		message, _ := failure["message"].(string)
		assert.True(t, len(message) <= 256 && utf8.ValidString(message), "a message is at most 256 bytes and whole characters")
	}
}

func TestReport_SaysWhenItCutsTheScheduledCronJobsAtTheirBound(t *testing.T) {
	for _, n := range []int{100, 101} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			read := fmt.Sprintf(`jq '.items += [range(%d) | {kind: "CronJob", metadata: {namespace: "app-\(.)", name: "dump", labels: {"mitstack.dev/subscription": "sub_x"}}},
				{kind: "Job", metadata: {namespace: "app-\(.)", name: "dump-run", ownerReferences: [{kind: "CronJob", name: "dump"}]}, status: {conditions: [{type: "Failed", status: "True", message: ("m" * 300)}]}}]' testdata/workloads.json`, n)

			_, posted, out, err := runReport(t, kubectlWith(workloadsRead, read))

			require.NoError(t, err, out)
			jobs := posted.body["scheduledJobs"].(map[string]any)
			assert.LessOrEqual(t, len(posted.raw), 256<<10, "a full list of failures leaves the body inside the platform's limit")
			assert.Equal(t, n > 100, jobs["cut"])
			assert.EqualValues(t, n, jobs["found"])
			assert.Len(t, jobs["cronJobs"], min(n, 100))
		})
	}
}

func TestReport_ThatCannotReadPostsOneReportNamingTheReadAndExitsNonZero(t *testing.T) {
	cases := map[string]struct {
		fakes map[string]string
		want  map[string]any
	}{
		"the nodes read fails":         {kubectlWith(nodesRead, failedRead), map[string]any{"read": "kubectl get nodes", "exitStatus": float64(3)}},
		"the applications read fails":  {kubectlWith(applicationsRead, failedRead), map[string]any{"read": "kubectl get applications", "exitStatus": float64(3)}},
		"the key set read fails":       {kubectlWith(keySetRead, failedRead), map[string]any{"read": "kubectl get --raw /openid/v1/jwks", "exitStatus": float64(3)}},
		"the etcd members read fails":  {map[string]string{"talosctl": failedRead}, map[string]any{"read": "talosctl etcd members", "exitStatus": float64(3)}},
		"the key set read times out":   {kubectlWith(keySetRead, "sleep 10"), map[string]any{"read": "kubectl get --raw /openid/v1/jwks", "timedOut": true}},
		"jq cannot build the body":     {kubectlWith(nodesRead, "echo 'not json'"), map[string]any{"read": "body", "exitStatus": float64(2)}},
		"the token request fails":      {kubectlWith(tokenRequest, failedRead), map[string]any{"read": "kubectl create token", "exitStatus": float64(3)}},
		"the proof script prints none": {kubectlWith(tokenRequest, "true"), map[string]any{"read": "kubectl create token", "exitStatus": float64(0)}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, posted, out, err := runReport(t, tc.fakes, "REPORT_READ_SECONDS=1")

			require.Error(t, err, "the report exits non-zero once it has posted the error")
			require.Equal(t, 1, posted.posts, out)
			assert.Equal(t, "Bearer "+reportToken, posted.authorization)
			assert.Empty(t, posted.proof, "an error report proves nothing, so it goes unsigned")
			assert.Equal(t, []string{"error", "reportedAt", "subscriptionId"}, slices.Sorted(maps.Keys(posted.body)))
			stderr := testutil.Field(t, posted.body, "error", "stderr").(string)
			delete(posted.body["error"].(map[string]any), "stderr")
			assert.Equal(t, tc.want, posted.body["error"])
			assert.NotRegexp(t, reportToken+`|Bearer|eyJ|\\u0000`, string(posted.raw), "no token or NUL reaches the platform")
			if tc.want["exitStatus"] == float64(3) {
				assert.Len(t, stderr, 1024, "the error carries the last 1 KiB of the read's stderr")
				assert.True(t, strings.HasSuffix(stderr, "error: the server is gone\n"), "stderr ends with the read's message: %q", stderr)
			}
		})
	}
}

func TestManifests_LetsTheReportListPodsEachKindItReadsAndCloudNativePGsObjectsAndMintATokenForItsOwnServiceAccountAloneAndGrantsNoVerbOnSecrets(t *testing.T) {
	docs := testutil.Documents(t, manifests(t, reportURL))

	roles := testutil.Kind(docs, "ClusterRole")
	tokenRoles, bindings := inNamespace(t, testutil.Kind(docs, "Role"), "mitstack-node"), inNamespace(t, testutil.Kind(docs, "RoleBinding"), "mitstack-node")

	require.Len(t, tokenRoles, 1)
	require.Len(t, bindings, 1)
	assert.Equal(t, "mitstack-node", testutil.Field(t, tokenRoles[0], "metadata", "namespace"))
	assert.Equal(t, []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"serviceaccounts/token"},
		"resourceNames": []any{"mitstack-node-report"}, "verbs": []any{"create"}}}, testutil.Field(t, tokenRoles[0], "rules"))
	assert.Equal(t, testutil.Field(t, tokenRoles[0], "metadata", "name"), testutil.Field(t, bindings[0], "roleRef", "name"))
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-node-report", "namespace": "mitstack-node"}},
		testutil.Field(t, bindings[0], "subjects"))
	rules := testutil.Field(t, testutil.Named(t, roles, "ClusterRole", "mitstack-node-report"), "rules").([]any)
	assert.ElementsMatch(t, readJSON(t, "testdata", "golden", "report-cluster-role-rules.json"), rules)
	for _, rule := range rules {
		resources := testutil.Field(t, rule, "resources").([]any)
		assert.NotContains(t, resources, "secrets", "rule %v grants a verb on secrets", rule)
		assert.NotContains(t, resources, "*", "rule %v grants a verb on every resource, secrets among them", rule)
	}
}

func TestManifests_RemovesAFinishedReportRunADayLaterSoNoFailedPodLingersPastTheDayItIsReadIn(t *testing.T) {
	job, _, _ := cronJob(t, manifests(t, reportURL), "mitstack-node-report")

	assert.EqualValues(t, 86400, testutil.Field(t, job, "spec", "jobTemplate", "spec", "ttlSecondsAfterFinished"))
	assert.EqualValues(t, 280, testutil.Field(t, job, "spec", "jobTemplate", "spec", "activeDeadlineSeconds"),
		"the deadline the run's reads and its post retries share")
}

func TestManifests_RefusesAReportURLThatIsNotHTTPS(t *testing.T) {
	_, err := report.Manifests(inputs("http://api.mitstack.dev/v1/cluster-reports"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "http://api.mitstack.dev/v1/cluster-reports")
}

func TestManifests_GivesTheReportTheListsURLAndRefusesOneThatIsNotHTTPS(t *testing.T) {
	_, env := renderedScript(t, reportURL, "mitstack-node-report")
	in := inputs(reportURL)
	in.ListsURL = "http://api.mitstack.dev" + listsPath

	_, err := report.Manifests(in)

	assert.Equal(t, listsURL, env["LISTS_URL"])
	require.ErrorContains(t, err, "lists URL \"http://api.mitstack.dev/v1/cluster-report-lists\" is not an https URL")
}

func TestManifests_RefusesInputsWithoutAProofScript(t *testing.T) {
	_, err := report.Manifests(report.Inputs{URL: "https://api.mitstack.dev/v1/cluster-reports", ListsURL: listsURL, SubscriptionID: "sub_0123456789ab", ToolsImage: testutil.ToolsImage})

	require.ErrorContains(t, err, "proof script")
}

func TestManifests_RefusesAProofScriptOneByteOverItsLimit(t *testing.T) {
	in := inputs("https://api.mitstack.dev/v1/cluster-reports")
	in.ProofScript = strings.Repeat("x", report.ProofScriptLimit+1)

	_, err := report.Manifests(in)

	require.ErrorContains(t, err, fmt.Sprintf("the proof script is %d bytes, over the %d a report takes", len(in.ProofScript), report.ProofScriptLimit))
}

const primaryStatusAnswer = `{"currentLsn": "0/5000060", "systemID": "7311", "isPrimary": true, "isWalReceiverActive": false, "node": "poc-talos4-cp2",
	"pod": {"metadata": {"name": "shared-1"}}, "replicationInfo": [{"applicationName": "shared-2", "state": "streaming"}], "sessionID": "s-1"}`

// instanceManager is the port a database pod names for its instance manager, and whether it serves TLS there.
type instanceManager struct {
	port  string
	https bool
}

func instanceManagerAnswering(t *testing.T, newServer func(http.Handler) *httptest.Server, status int, answer string, calls *atomic.Int32) instanceManager {
	t.Helper()
	server := newServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		assert.Empty(t, r.Header.Values("Authorization"), "a status call that sends a credential")
		if r.TLS != nil {
			assert.Empty(t, r.TLS.PeerCertificates, "a status call that presents a client certificate")
		}
		if r.URL.Path != "/pg/status" || r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(server.Close)
	parsed, err := url.Parse(server.URL)
	require.NoError(t, err)
	return instanceManager{port: parsed.Port(), https: parsed.Scheme == "https"}
}

func instanceManagerNeverAnswering(t *testing.T, newServer func(http.Handler) *httptest.Server) instanceManager {
	t.Helper()
	server := newServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	}))
	t.Cleanup(server.Close)
	parsed, err := url.Parse(server.URL)
	require.NoError(t, err)
	return instanceManager{port: parsed.Port(), https: parsed.Scheme == "https"}
}

func closedPort(t *testing.T) instanceManager {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	require.NoError(t, listener.Close())
	return instanceManager{port: port, https: true}
}

// authority is a throwaway CA standing in for the database CA, or for another one.
type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newAuthority(t *testing.T) authority {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "mitstack database CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return authority{cert: cert, key: key}
}

func (a authority) file(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw}), 0o600))
	return path
}

// serving starts each TLS server it makes with the certificate the authority signs for a Cluster's Services, under the
// names postgres-db-kube asks cert-manager for, as CloudNativePG serves an instance's status with it.
func (a authority) serving(t *testing.T, cluster, namespace string) func(http.Handler) *httptest.Server {
	t.Helper()
	var names []string
	for _, service := range []string{"rw", "r", "ro"} {
		name := cluster + "-" + service
		names = append(names, name, name+"."+namespace, name+"."+namespace+".svc", name+"."+namespace+".svc.cluster.local")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: names, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	require.NoError(t, err)
	return func(handler http.Handler) *httptest.Server {
		server := httptest.NewUnstartedServer(handler)
		server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS13,
			ClientAuth: tls.RequestClientCert}
		server.StartTLS()
		return server
	}
}

// kubelet starts a TLS server serving a certificate the authority signs for address, answering every call 401 as a
// kubelet answers an anonymous one, and returns its port.
func (a authority) kubelet(t *testing.T, address string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(3), IPAddresses: []net.IP{net.ParseIP(address)}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	require.NoError(t, err)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	t.Cleanup(server.Close)
	return strconv.Itoa(server.Listener.Addr().(*net.TCPAddr).Port)
}

// unapprovedKubelet starts a TLS server that, as a kubelet whose serving certificate request was never approved, has no
// certificate to serve and fails each handshake, and returns its port.
func unapprovedKubelet(t *testing.T) string {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		return nil, fmt.Errorf("no serving certificate available for the kubelet")
	}})
	require.NoError(t, err)
	server := &http.Server{ReadHeaderTimeout: time.Second, ErrorLog: log.New(io.Discard, "", 0)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
}

func TestReport_ReadsEachNodesKubeletVerifiedOnlyWhenItServesACertificateTheClusterAuthoritySignsForTheNodesAddressAndSaysWhyNot(t *testing.T) {
	cluster, other := newAuthority(t), newAuthority(t)
	ports := map[string]string{"10.0.0.5": cluster.kubelet(t, "10.0.0.5"), "10.0.0.6": other.kubelet(t, "10.0.0.6"), "10.0.0.7": closedPort(t).port,
		"10.0.0.8": unapprovedKubelet(t)}
	nodes := fmt.Sprintf(`jq '.items[0].metadata.labels["node-role.kubernetes.io/control-plane"] = "" `+
		`| .items[0].metadata.annotations["mitstack.dev/verifies-kubelets"] = "true" `+
		`| .items[1].metadata.labels["node-role.kubernetes.io/control-plane"] = "" `+
		`| .items[0].status.daemonEndpoints.kubeletEndpoint.Port = %s | .items[1].status.daemonEndpoints.kubeletEndpoint.Port = %s `+
		`| .items[2].status.daemonEndpoints.kubeletEndpoint.Port = %s `+
		`| .items += [.items[2] | .metadata.name = "poc-talos4-cp4" | .status.addresses = []] `+
		`| .items += [.items[2] | .metadata.name = "poc-talos4-cp5" | .status.addresses = [{type: "InternalIP", address: "10.0.0.8"}] `+
		`| .status.daemonEndpoints.kubeletEndpoint.Port = %s]' testdata/nodes.json`, ports["10.0.0.5"], ports["10.0.0.6"], ports["10.0.0.7"], ports["10.0.0.8"])
	curl, err := exec.LookPath("curl")
	require.NoError(t, err)
	onLoopback := map[string]string{}
	for address := range ports {
		onLoopback[`*"https://`+address+`:"*`] = "exec '" + curl + "' --connect-to '" + address + "::127.0.0.1:' \"$@\""
	}

	tools, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{nodesRead: nodes}), "curl": answeringTraefik(t, onLoopback)},
		"KUBELET_CA_FILE="+cluster.file(t))

	require.NoError(t, err, out)
	assert.True(t, strings.HasPrefix(testutil.Field(t, posted.body, "nodes", "1", "kubeletServing", "error", "message").(string), "curl: (60) "),
		"a certificate another authority signs is named by curl's own message")
	assert.True(t, strings.HasPrefix(testutil.Field(t, posted.body, "nodes", "4", "kubeletServing", "error", "message").(string), "curl: (35) "),
		"a kubelet with no certificate to serve is named by curl's own message")
	got := map[string][]any{}
	for _, node := range posted.body["nodes"].([]any) {
		n := node.(map[string]any)
		if serving, read := n["kubeletServing"].(map[string]any); read {
			if failed, ok := serving["error"].(map[string]any); ok {
				delete(failed, "message")
			}
		}
		got[n["name"].(string)] = []any{n["controlPlane"], n["verifiesKubelets"], n["kubeletServing"]}
	}
	assert.Equal(t, map[string][]any{
		"poc-talos4-cp1": {true, true, map[string]any{"verified": true}},
		"poc-talos4-cp2": {true, false, map[string]any{"verified": false, "error": map[string]any{"exitStatus": float64(60)}}},
		"poc-talos4-cp3": {false, false, nil},
		"poc-talos4-cp4": {false, false, nil},
		"poc-talos4-cp5": {false, false, map[string]any{"verified": false, "error": map[string]any{"exitStatus": float64(35)}}},
	}, got, "each node's control-plane role, its API server's setting, and its kubelet verified, refused with curl's exit status, or unread when no kubelet answered")
	for _, call := range tools.Calls(t) {
		if args := strings.Fields(call); args[0] == "curl" && strings.Contains(call, "https://10.0.0.") {
			assert.Equal(t, "5", flagValue(args, "--max-time"), "a kubelet call gives up after five seconds: %q", args)
		}
	}
}

func TestReport_ReadsEachNodesTokenExpirationAndKubeletAuthorityFromItsKubeSystemAPIServerMirrorPodAndNullOnANodeWithout(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(podsRead, `jq -s '.[0].items += .[1].items | .[0]' testdata/pods.json testdata/api-server-pods.json`))

	require.NoError(t, err, out)
	got := map[string]any{}
	for _, node := range posted.body["nodes"].([]any) {
		got[node.(map[string]any)["name"].(string)] = node.(map[string]any)["apiServer"]
	}
	assert.Equal(t, map[string]any{
		"poc-talos4-cp1": map[string]any{"serviceAccountExtendTokenExpiration": "false", "kubeletCertificateAuthority": true},
		"poc-talos4-cp2": map[string]any{"serviceAccountExtendTokenExpiration": nil, "kubeletCertificateAuthority": false},
		"poc-talos4-cp3": nil,
	}, got, "the setting false with the authority set, both missing, and a node whose only API server pod is outside kube-system, with no other argument")
	versions, err := report.Read{Body: posted.raw}.NodeVersions()
	require.NoError(t, err)
	off := "false"
	assert.Equal(t, []*report.APIServer{{ServiceAccountExtendTokenExpiration: &off, KubeletCertificateAuthority: true}, {}, nil},
		[]*report.APIServer{versions[0].APIServer, versions[1].APIServer, versions[2].APIServer}, "the reader carries each node's API server")
}

func TestReport_NamesEachNodesTalosExtensionsFromTheLabelsTalosWritesAndNoneOnANodeWithout(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(nodesRead,
		`jq '.items[1].metadata.labels += {"extensions.talos.dev/crun": "1.23", "extensions.talos.dev/schematic": "a1b2c3"}' testdata/nodes.json`))

	require.NoError(t, err, out)
	versions, err := report.Read{Body: posted.raw}.NodeVersions()
	require.NoError(t, err)
	got := map[string][]string{}
	for _, node := range versions {
		got[node.Name] = node.Extensions
	}
	assert.Equal(t, map[string][]string{"poc-talos4-cp1": {}, "poc-talos4-cp2": {"crun", "schematic"}, "poc-talos4-cp3": {}}, got,
		"no other label is an extension, and a node with none reads an empty list, where nil means the report read none")
}

func databasePod(t *testing.T, namespace, name string, labels map[string]any, ip string, manager instanceManager) map[string]any {
	t.Helper()
	command := []any{"/controller/manager", "instance", "run", "--status-port=" + manager.port}
	if manager.https {
		command = append(command, "--status-port-tls")
	}
	port, err := strconv.Atoi(manager.port)
	require.NoError(t, err)
	status := map[string]any{"phase": "Running"}
	if ip != "" {
		status["podIP"], status["conditions"] = ip, []any{map[string]any{"type": "Ready", "status": "True"}}
	}
	return map[string]any{
		"metadata": map[string]any{"name": name, "namespace": namespace, "labels": labels},
		"spec": map[string]any{"nodeName": "poc-talos4-cp2", "containers": []any{map[string]any{"name": "postgres", "image": "ghcr.io/cloudnative-pg/postgresql:16.15",
			"command": command, "ports": []any{map[string]any{"name": "postgresql", "containerPort": 5432, "protocol": "TCP"},
				map[string]any{"name": "metrics", "containerPort": 9187, "protocol": "TCP"},
				map[string]any{"name": "status", "containerPort": port, "protocol": "TCP"}}}}},
		"status": status,
	}
}

func instancePod(t *testing.T, namespace, cluster, name, ip string, manager instanceManager) map[string]any {
	t.Helper()
	labels := map[string]any{"cnpg.io/cluster": cluster, "cnpg.io/podRole": "instance"}
	switch {
	case strings.HasSuffix(name, "-1"):
		labels["cnpg.io/instanceRole"] = "primary"
	case ip != "":
		labels["cnpg.io/instanceRole"] = "replica"
	}
	return databasePod(t, namespace, name, labels, ip, manager)
}

func readingInstances(podsFile string, fakes map[string]string) map[string]string {
	all := map[string]string{"kubectl": kubectlAnswering(map[string]string{podsRead: "cat " + podsFile,
		cloudNativePGRead: "cat testdata/instance-status-clusters.json"})}
	maps.Copy(all, fakes)
	return all
}

func podsFile(t *testing.T, pods ...any) string {
	t.Helper()
	list, err := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": pods})
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "pods.json")
	require.NoError(t, os.WriteFile(path, list, 0o600))
	return path
}

func statusCalls(t *testing.T, tools *testutil.Tools) [][]string {
	t.Helper()
	var calls [][]string
	for _, call := range tools.Calls(t) {
		args := strings.Fields(call)
		if args[0] == "curl" && slices.ContainsFunc(args, func(arg string) bool { return strings.HasSuffix(arg, "/pg/status") }) {
			calls = append(calls, args[1:])
		}
	}
	return calls
}

// skipsVerification reads -k alone or in a run of short options, and --insecure, either of which accepts any certificate.
func skipsVerification(arg string) bool {
	short := strings.HasPrefix(arg, "-") && !strings.HasPrefix(arg, "--")
	return arg == "--insecure" || short && strings.Contains(arg, "k")
}

func TestReport_NamesEachDatabaseInstancesRoleAndWhetherItStreamsOrWhyItsStatusIsUnreadable(t *testing.T) {
	var instanceCalls, uncheckedCalls, jobCalls atomic.Int32
	database, other := newAuthority(t), newAuthority(t)
	shared, solo, lost := database.serving(t, "shared", "app-pg"), database.serving(t, "solo", "app-solo"), database.serving(t, "lost", "app-pg")
	answering := func(newServer func(http.Handler) *httptest.Server, status int, answer string) instanceManager {
		return instanceManagerAnswering(t, newServer, status, answer, &instanceCalls)
	}
	unchecked := func(newServer func(http.Handler) *httptest.Server) instanceManager {
		return instanceManagerAnswering(t, newServer, http.StatusOK, `{"isPrimary": true, "isWalReceiverActive": false}`, &uncheckedCalls)
	}
	pods := podsFile(t,
		instancePod(t, "app-pg", "shared", "shared-1", "127.0.0.1", answering(shared, http.StatusOK, primaryStatusAnswer)),
		instancePod(t, "app-pg", "shared", "shared-2", "127.0.0.1", answering(shared, http.StatusOK,
			`{"systemID": "7311", "isPrimary": false, "isWalReceiverActive": true, "receivedLsn": "0/5000060", "node": "poc-talos4-cp1"}`)),
		instancePod(t, "app-pg", "shared", "shared-3", "127.0.0.1", answering(shared, http.StatusOK,
			`{"systemID": "7311", "isPrimary": false, "isWalReceiverActive": false}`)),
		instancePod(t, "app-solo", "solo", "solo-1", "127.0.0.1", answering(solo, http.StatusOK, `{"isPrimary": true, "isWalReceiverActive": false}`)),
		instancePod(t, "app-pg", "lost", "lost-1", "127.0.0.1", closedPort(t)),
		instancePod(t, "app-pg", "lost", "lost-2", "127.0.0.1", instanceManagerNeverAnswering(t, lost)),
		instancePod(t, "app-pg", "lost", "lost-3", "127.0.0.1", answering(lost, http.StatusInternalServerError, `{"isPrimary": true, "isWalReceiverActive": false}`)),
		instancePod(t, "app-pg", "lost", "lost-4", "", answering(lost, http.StatusOK, `{"isPrimary": true, "isWalReceiverActive": false}`)),
		instancePod(t, "app-pg", "lost", "lost-5", "127.0.0.1", answering(lost, http.StatusOK, `{"systemID": "7311"}`)),
		instancePod(t, "app-pg", "lost", "lost-6", "127.0.0.1", unchecked(other.serving(t, "lost", "app-pg"))),
		instancePod(t, "app-pg", "lost", "lost-7", "127.0.0.1", unchecked(database.serving(t, "lost", "app-other"))),
		instancePod(t, "app-pg", "lost", "lost-8", "127.0.0.1", unchecked(httptest.NewServer)),
		instancePod(t, "app-pg", "lost", "lost-9", "127.0.0.1", answering(lost, http.StatusOK, "<html>the instance manager is starting</html>")),
		databasePod(t, "app-pg", "shared-1-initdb-x7k2p", map[string]any{"cnpg.io/cluster": "shared", "cnpg.io/jobRole": "initdb"}, "127.0.0.1",
			instanceManagerAnswering(t, shared, http.StatusOK, primaryStatusAnswer, &jobCalls)),
	)
	caFile := database.file(t)
	curl, err := exec.LookPath("curl")
	require.NoError(t, err)

	tools, posted, out, err := runReport(t, readingInstances(pods, map[string]string{"curl": "exec '" + curl + `' "$@"`}),
		"REPORT_READ_SECONDS=1", "DATABASE_CA_FILE="+caFile)

	require.NoError(t, err, out)
	assert.Equal(t, readJSON(t, "testdata", "golden", "instance-status.json"), posted.body["cloudNativePG"])
	assert.Equal(t, int32(7), instanceCalls.Load(), "one call to each instance whose certificate the database CA signed for its Cluster, and none to another")
	assert.Zero(t, uncheckedCalls.Load(), "a request to an instance whose certificate fails the check, or that serves its status without TLS")
	assert.Zero(t, jobCalls.Load(), "a call to a pod CloudNativePG does not label an instance")
	for _, field := range []string{"currentLsn", "receivedLsn", "replicationInfo", "systemID", "sessionID"} {
		assert.NotContains(t, string(posted.raw), field, "the report keeps no field of the status answer but its two flags")
	}
	calls := statusCalls(t, tools)
	assert.Len(t, calls, 11, "one curl to each instance with an IP, a status port and TLS: %q", calls)
	for _, args := range calls {
		assert.False(t, slices.ContainsFunc(args, skipsVerification), "a status call that accepts any certificate: %q", args)
		assert.Equal(t, caFile, flagValue(args, "--cacert"), "the CA a status call checks the certificate against: %q", args)
	}
}

func flagValue(args []string, flag string) string {
	at := slices.Index(args, flag)
	if at < 0 || at+1 == len(args) {
		return ""
	}
	return args[at+1]
}

func TestReport_ReadsEachDatabaseInstanceUnreadableAndCallsNoneWhenItHoldsNoDatabaseCA(t *testing.T) {
	cases := []struct {
		name  string
		write func(t *testing.T, path string)
	}{
		{"the database CA's ConfigMap is missing, so its optional mount holds no file", func(*testing.T, string) {}},
		{"the database CA's file is empty", func(t *testing.T, path string) { require.NoError(t, os.WriteFile(path, nil, 0o600)) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			pods := podsFile(t, instancePod(t, "app-pg", "shared", "shared-1", "127.0.0.1",
				instanceManagerAnswering(t, newAuthority(t).serving(t, "shared", "app-pg"), http.StatusOK, primaryStatusAnswer, &calls)))
			caFile := filepath.Join(t.TempDir(), "ca.crt")
			tc.write(t, caFile)

			_, posted, out, err := runReport(t, readingInstances(pods, nil), "REPORT_READ_SECONDS=1", "DATABASE_CA_FILE="+caFile)

			require.NoError(t, err, out)
			clusters, ok := posted.body["cloudNativePG"].([]any)
			require.True(t, ok && len(clusters) > 0, "the report names no CloudNativePG object: %v", posted.body["cloudNativePG"])
			shared := clusters[0].(map[string]any)
			require.Equal(t, "shared", shared["name"], "the fixture's first object")
			assert.Equal(t, []any{map[string]any{"name": "shared-1", "role": "primary", "ready": true, "unreadable": "the report holds no database CA to check the certificate with"}},
				shared["instanceStatus"])
			assert.Zero(t, calls.Load(), "a call to an instance manager whose certificate the report cannot check")
		})
	}
}

func TestReport_NamesNoInstanceStatusWhenItCannotKeepOneInstancesAnswer(t *testing.T) {
	var calls atomic.Int32
	database := newAuthority(t)
	shared := database.serving(t, "shared", "app-pg")
	pods := podsFile(t,
		instancePod(t, "app-pg", "shared", "shared-1", "127.0.0.1", instanceManagerAnswering(t, shared, http.StatusOK, primaryStatusAnswer, &calls)),
		instancePod(t, "app-pg", "shared", "shared-2", "127.0.0.1", instanceManagerAnswering(t, shared, http.StatusOK,
			`{"isPrimary": false, "isWalReceiverActive": true}`, &calls)))
	curl, err := exec.LookPath("curl")
	require.NoError(t, err)
	failsOnSharedTwosAnswer := `case "$*" in *'"name":"shared-2"'*'--rawfile answer'*) exit 5 ;; esac` + "\nexec '" + imageJq(t) + `' "$@"`

	_, posted, out, err := runReport(t, readingInstances(pods, map[string]string{"curl": "exec '" + curl + `' "$@"`, "jq": failsOnSharedTwosAnswer}),
		"REPORT_READ_SECONDS=1", "DATABASE_CA_FILE="+database.file(t))

	require.NoError(t, err, out)
	require.Equal(t, int32(2), calls.Load(), "one call to each instance")
	objects, ok := posted.body["cloudNativePG"].([]any)
	require.True(t, ok && len(objects) > 0, "the report names no CloudNativePG object: %v", posted.body["cloudNativePG"])
	for _, object := range objects {
		if cluster := object.(map[string]any); cluster["kind"] == "Cluster" {
			assert.Nil(t, cluster["instanceStatus"], "an instance status list that leaves out shared-2, whose answer was never kept: %v", cluster)
		}
	}
}

func imageJq(t *testing.T) string {
	t.Helper()
	tools := testutil.NewTools(t, nil)
	tools.AddImageJq(t)
	path, err := os.Readlink(filepath.Join(tools.Dir, "jq"))
	require.NoError(t, err)
	return path
}

func TestReport_PostsAgainAfterAClosedConnectionAndSpendsOnAListPostThePlatformNeverAnswersOnlyWhatItsBudgetLeaves(t *testing.T) {
	// With reads limited to a second each the budget is 84 seconds, and the first post of lists tries three times within
	// what the budget leaves after the TTL step's share, so the second has too little left to start.
	server, posted := fakePlatform(t, 1)
	posted.listsUnanswered = true
	start := time.Now()

	_, _, out, err := runScriptOn(t, server, posted, kubectlWith(applicationsRead, twoHundredApplications), "REPORT_READ_SECONDS=1")

	require.Error(t, err, "a run that sent no list the platform wants passed:\n%s", out)
	assert.Equal(t, []int{1, 1}, []int{posted.closed, posted.posts}, "the posts closed unanswered and the posts the platform took")
	assert.Contains(t, out, "report: the platform did not take the lists: HTTP 000\n")
	assert.Contains(t, out, "report: too little of the run's budget is left to send the lists the platform wants, so the next report sends them\n")
	assert.Len(t, posted.listPosts, 3, "the first post's three tries, and none of the second post")
	assert.Less(t, time.Since(start), 84*time.Second, "the run's time, which ends within its budget")
}

func TestReport_StopsPostingOnceWhatTheReadsLeftOfTheRunsBudgetIsSpentAndFailsNamingNoAnswer(t *testing.T) {
	// With reads limited to a second each, the run's budget is nine limits, the token request's, their kill graces and
	// one post: 9*(1+5) + 5+5 + 20 = 84 seconds.
	const budget = 84 * time.Second
	start := time.Now()

	_, posted, out, err := runReportClosing(t, 1000, nil, "REPORT_READ_SECONDS=1")

	took := time.Since(start)
	require.Error(t, err, "a report the platform never answered passed:\n%s", out)
	assert.Contains(t, out, "the platform did not take the report: HTTP 000")
	assert.Greater(t, posted.closed, 1, "the posts that met no answer, past the first")
	assert.Zero(t, posted.posts, "the posts the platform took")
	assert.Less(t, took, budget, "the run's time, which ends within the budget its reads and its post are given")
}

func TestReport_RefusesAnyArgumentAndPostsNothing(t *testing.T) {
	server, posted := fakePlatform(t, 0)
	script, _ := renderedScript(t, server.URL, "mitstack-node-report")

	out, err := testutil.RunBash(t, script, []string{"PATH=" + os.Getenv("PATH"), "REPORT_URL=" + server.URL}, "watch")

	require.Error(t, err, "a run given an argument passed:\n%s", out)
	assert.Contains(t, out, "report: report.sh takes no argument, not watch")
	posted.mu.Lock()
	defer posted.mu.Unlock()
	assert.Zero(t, posted.posts, "the posts the platform took")
}
