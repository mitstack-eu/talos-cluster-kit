package openbaoinit_test

// The init script runs with bash against a fake OpenBao over TLS and a bare Git repository that a fake ssh reaches,
// so each test reads what it committed and which OpenBao calls carried the root token.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	fakeRootToken   = "s.fake-root-token-0123456789"
	fakeRecoveryKey = "6b1e0c3a5d7f9b2e4c6a8d0f1b3e5c7a9d2f4b6e8c0a1d3f5b7e9c2a4d6f8b0e"
	fakeAccessor    = "auth_kubernetes_f1e2d3c4"
	fakeSetupJWT    = "eyJhbGciOiJSUzI1NiJ9.setup-login.signature"
	fakeSetupToken  = "s.fake-setup-token-0123456789"
	defaultBranch   = "main"
	loginPath       = "/v1/auth/kubernetes/login"
)

// call is one request OpenBao received, with which token it carried and what the repository's init file held when it
// arrived.
type call struct {
	method, path, query, body, log string
	// holder names the token the call carried: root, fresh, setup, or empty for none OpenBao issued.
	holder          string
	root, committed bool
	initFile        string
}

// fakeToken is a token OpenBao issued, named for the test's reading.
type fakeToken struct {
	name            string
	policies        []string
	orphan, revoked bool
	// ttl is the seconds the token lives, or 0 for a token that never expires.
	ttl int
}

type fakes struct {
	t            *testing.T
	mu           sync.Mutex
	calls        []call
	initialised  bool
	recoveryKeys *string
	enabled      map[string]bool
	// policies and roles hold each ACL policy's text and each Kubernetes-auth role's body by name, as last written.
	policies, roles map[string]string
	// tokens holds each token OpenBao issued by its value, and minted the values of the root tokens it created.
	tokens map[string]*fakeToken
	minted []string
	// mintsChild and mintsTTL give each token create-orphan mints a parent or an expiry, as OpenBao is not proven not to.
	mintsChild bool
	mintsTTL   int
	// revokeCascades has revoke-orphan revoke each minted token with the one it names, as OpenBao is not proven not to.
	revokeCascades bool
	// loginRefusal is the status OpenBao answers a login it cannot serve with.
	loginRefusal int
	bao          *httptest.Server
	// repo is the bare repository the fake ssh serves as the cluster repository.
	repo string
	// OpenBao answers the call refuse names, as "GET sys/init", with status, and its next sealed calls that carry the root token with 503.
	refuse         string
	status, sealed int
	// tools maps a command, as "curl", to the body of a fake that stands in front of the real one.
	tools    map[string]string
	patience time.Duration
	// opened is the root token Sealed Secrets opened into the setup Job's Secret, and declared the declaration the Job
	// reads in place of the kit's own; each is unset when empty.
	opened, declared string
	// stored holds the body last written to each enabling path and each path under the login or engine it enables.
	stored map[string]string
	harbor *components.HarborInputs
	// catalog holds each version of the Harbor engine OpenBao's catalog registers, the empty one meaning none.
	catalog map[string]bool
}

const engineCatalog = "sys/plugins/catalog/secret/" + components.HarborEngine

// mountedVersion is the plugin_version the Harbor engine's mount was written or last tuned with, empty for none.
func (f *fakes) mountedVersion() string {
	var mount struct {
		PluginVersion string `json:"plugin_version"`
	}
	_ = json.Unmarshal([]byte(f.stored["sys/mounts/harbor"]), &mount)
	return mount.PluginVersion
}

func newFakes(t *testing.T) *fakes {
	t.Helper()
	f := &fakes{t: t, enabled: map[string]bool{}, policies: map[string]string{}, roles: map[string]string{}, tokens: map[string]*fakeToken{},
		stored: map[string]string{}, catalog: map[string]bool{},
		loginRefusal: http.StatusBadRequest, repo: filepath.Join(t.TempDir(), "shop-cluster.git"), patience: time.Minute}
	testutil.Git(t, "", "init", "--quiet", "--bare", "--initial-branch="+defaultBranch, f.repo)
	testutil.Git(t, f.repo, "config", "uploadpack.allowFilter", "true") // as GitHub serves every repository
	f.commit("README.md", "# shop-cluster\n")
	f.tokens[fakeRootToken] = &fakeToken{name: "root", policies: []string{"root"}}
	f.bao = httptest.NewTLSServer(http.HandlerFunc(f.serveOpenBao))
	t.Cleanup(f.bao.Close)
	return f
}

// commit puts a file on the repository's default branch as another writer would.
func (f *fakes) commit(name, content string) {
	f.t.Helper()
	f.commitBy("test@example.com", name, content)
}

func (f *fakes) commitBy(email, name, content string) {
	f.t.Helper()
	work := f.t.TempDir()
	testutil.Git(f.t, work, "clone", "--quiet", f.repo, ".")
	require.NoError(f.t, os.MkdirAll(filepath.Dir(filepath.Join(work, name)), 0o755))
	require.NoError(f.t, os.WriteFile(filepath.Join(work, name), []byte(content), 0o644))
	testutil.Git(f.t, work, "add", name)
	testutil.Git(f.t, work, "-c", "user.email="+email, "commit", "--quiet", "-m", "Add "+name)
	testutil.Git(f.t, work, "push", "--quiet", "origin", "HEAD:"+defaultBranch)
}

func (f *fakes) file() (string, bool) {
	return f.show(openbaoinit.InitFile)
}

// show is the content of the default branch's file name, and whether the branch holds it.
func (f *fakes) show(name string) (string, bool) {
	out, err := exec.Command("git", "--git-dir", f.repo, "show", defaultBranch+":"+name).Output()
	return string(out), err == nil
}

func (f *fakes) head() string {
	return testutil.Git(f.t, "", "--git-dir", f.repo, "rev-parse", defaultBranch)
}

// changedSince lists each file the default branch changed since the commit, as "M openbao-init.asc".
func (f *fakes) changedSince(commit string) []string {
	out := testutil.Git(f.t, "", "--git-dir", f.repo, "diff", "--no-renames", "--name-status", commit, defaultBranch)
	return strings.Split(strings.ReplaceAll(out, "\t", " "), "\n")
}

func (f *fakes) record(r *http.Request) call {
	raw, _ := io.ReadAll(r.Body)
	headers := r.Header.Clone()
	headers.Del("X-Vault-Token")
	initFile, committed := f.file()
	c := call{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery, body: string(raw), root: r.Header.Get("X-Vault-Token") == fakeRootToken, committed: committed,
		initFile: initFile, log: fmt.Sprintf("%s %s %v %s", r.Method, r.URL.RequestURI(), headers, raw)}
	f.mu.Lock()
	defer f.mu.Unlock()
	if held, ok := f.tokens[r.Header.Get("X-Vault-Token")]; ok {
		c.holder = held.name
	}
	f.calls = append(f.calls, c)
	return c
}

func reply(w http.ResponseWriter, status int, body string) {
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func (f *fakes) serveOpenBao(w http.ResponseWriter, r *http.Request) {
	c := f.record(r)
	f.mu.Lock()
	defer f.mu.Unlock()
	token := f.tokens[r.Header.Get("X-Vault-Token")]
	switch {
	case f.refuse == c.method+" "+strings.TrimPrefix(c.path, "/v1/"):
		reply(w, f.status, `{"errors":["refused"]}`)
	case c.root && f.sealed > 0:
		f.sealed--
		reply(w, http.StatusServiceUnavailable, `{"errors":["Vault is sealed"]}`)
	case c.path == "/v1/sys/init" && c.method == http.MethodGet:
		reply(w, http.StatusOK, fmt.Sprintf(`{"initialized":%t}`, f.initialised))
	case c.path == "/v1/sys/init":
		f.initialise(w, c)
	case c.path == loginPath && c.method == http.MethodPost:
		f.login(w, c)
	case token == nil || token.revoked || !f.allows(token, c):
		reply(w, http.StatusForbidden, `{"errors":["permission denied"]}`)
	default:
		f.serveAuthorised(w, c, token)
	}
}

// policyRule is one path block of an ACL policy as the scripts write it.
var policyRule = regexp.MustCompile(`path "([^"]+)" \{\n  capabilities = \[([^\]]*)\]\n\}\n`)

// allows judges c as OpenBao's ACL does: a root token reaches everything, and any other only a path its policies grant
// the capability the method needs, a write needing create on a missing entry and update on an existing one.
func (f *fakes) allows(token *fakeToken, c call) bool {
	if slices.Contains(token.policies, "root") {
		return true
	}
	path := strings.TrimPrefix(c.path, "/v1/")
	need := map[string]string{http.MethodGet: "read", http.MethodDelete: "delete", "LIST": "list"}[c.method]
	if need == "" {
		need = "create"
		if f.exists(path) {
			need = "update"
		}
	}
	for _, name := range token.policies {
		for _, rule := range policyRule.FindAllStringSubmatch(f.policies[name], -1) {
			if covers(rule[1], path) && slices.Contains(strings.Split(strings.ReplaceAll(rule[2], `"`, ""), ", "), need) {
				return true
			}
		}
	}
	return false
}

// covers matches path as a policy path does, a trailing * standing for any rest and a + for exactly one segment.
func covers(glob, path string) bool {
	return regexp.MustCompile("^" + strings.NewReplacer(`/\+`, `/[^/]+`, `\*`, `.*`).Replace(regexp.QuoteMeta(glob)) + "$").MatchString(path)
}

func (f *fakes) exists(path string) bool {
	if name, ok := strings.CutPrefix(path, "sys/policies/acl/"); ok {
		_, found := f.policies[name]
		return found
	}
	if name, ok := strings.CutPrefix(path, "auth/kubernetes/role/"); ok {
		_, found := f.roles[name]
		return found
	}
	_, found := f.stored[path]
	return found || !storedPath(path)
}

// storedPath is a path of the GitHub login, the Harbor engine or a secret, which the fake keeps in stored.
func storedPath(path string) bool {
	return slices.ContainsFunc([]string{"auth/jwt/", "harbor/", "sys/plugins/catalog/", "kv/"}, func(prefix string) bool { return strings.HasPrefix(path, prefix) })
}

// serves is whether a login or engine path is enabled, the engine also needing its running version in the catalog.
func (f *fakes) serves(path string) bool {
	switch {
	case strings.HasPrefix(path, "auth/jwt/"):
		return f.enabled["/v1/sys/auth/jwt"]
	case strings.HasPrefix(path, "harbor/"):
		return f.enabled["/v1/sys/mounts/harbor"] && f.catalog[f.mountedVersion()]
	}
	return true
}

// listing is the auth methods or engines enabled under the path, each with the body it was enabled with.
func (f *fakes) listing(path string) string {
	listed := map[string]map[string]any{"sys/": {}}
	for _, name := range []string{"kv", "kubernetes", "jwt", "harbor"} {
		if !f.enabled["/v1/"+path+"/"+name] {
			continue
		}
		entry := map[string]any{"plugin_version": ""}
		_ = json.Unmarshal([]byte(f.stored[path+"/"+name]), &entry)
		if name == "kubernetes" {
			entry["accessor"] = fakeAccessor
		}
		listed[name+"/"] = entry
	}
	data, _ := json.Marshal(map[string]any{"data": listed})
	return string(data)
}

// keys answers a LIST of path with the names directly under it, a folder's ending in a slash, or OpenBao's 404 for none.
func (f *fakes) keys(w http.ResponseWriter, path string) {
	names := map[string]bool{}
	for stored := range f.stored {
		if below, ok := strings.CutPrefix(stored, strings.TrimSuffix(path, "/")+"/"); ok && below != "" {
			names[strings.SplitAfterN(below, "/", 2)[0]] = true
		}
	}
	if len(names) == 0 {
		reply(w, http.StatusNotFound, `{"errors":[]}`)
		return
	}
	data, _ := json.Marshal(map[string]any{"data": map[string]any{"keys": slices.Sorted(maps.Keys(names))}})
	reply(w, http.StatusOK, string(data))
}

func (f *fakes) serveAuthorised(w http.ResponseWriter, c call, token *fakeToken) {
	path := strings.TrimPrefix(c.path, "/v1/")
	enabling := strings.HasPrefix(path, "sys/mounts/") || strings.HasPrefix(path, "sys/auth/")
	policy, isPolicy := strings.CutPrefix(path, "sys/policies/acl/")
	role, isRole := strings.CutPrefix(path, "auth/kubernetes/role/")
	switch {
	case c.method == http.MethodGet && (path == "sys/mounts" || path == "sys/auth"):
		reply(w, http.StatusOK, f.listing(path))
	case c.method == http.MethodPost && path == "sys/mounts/harbor/tune":
		f.stored["sys/mounts/harbor"] = fmt.Sprintf(`{"type":%q,%s`, components.HarborEngine, strings.TrimPrefix(c.body, "{"))
		w.WriteHeader(http.StatusNoContent)
	case c.method == http.MethodPost && path == "sys/plugins/reload/backend" && (c.body != `{"mounts":["harbor/"]}` || !f.catalog[f.mountedVersion()]):
		reply(w, http.StatusBadRequest, `{"errors":["cannot reload plugin on \"harbor/\": plugin not found in the catalog"]}`)
	case c.method == http.MethodPost && path == engineCatalog:
		var entry struct{ Version string }
		require.NoError(f.t, json.Unmarshal([]byte(c.body), &entry), "the body of %s %s", c.method, c.path)
		f.catalog[entry.Version], f.stored[path] = true, c.body
		w.WriteHeader(http.StatusNoContent)
	case c.method == http.MethodDelete && path == engineCatalog:
		delete(f.catalog, strings.TrimPrefix(c.query, "version="))
		if len(f.catalog) == 0 {
			delete(f.stored, path)
		}
		w.WriteHeader(http.StatusNoContent)
	case c.method == http.MethodPost && enabling && f.enabled[c.path]:
		reply(w, http.StatusBadRequest, `{"errors":["path is already in use"]}`)
	case c.method == http.MethodPost && enabling:
		f.enabled[c.path], f.stored[path] = true, c.body
		w.WriteHeader(http.StatusNoContent)
	case c.method == http.MethodDelete && enabling:
		delete(f.enabled, c.path)
		mount := strings.TrimPrefix(strings.TrimPrefix(path, "sys/mounts/"), "sys/") + "/" // sys/auth/jwt enables auth/jwt/
		maps.DeleteFunc(f.stored, func(stored, _ string) bool { return stored == path || strings.HasPrefix(stored, mount) })
		w.WriteHeader(http.StatusNoContent)
	case c.method == "LIST":
		f.keys(w, path)
	case storedPath(path) && !f.serves(path):
		reply(w, http.StatusNotFound, `{"errors":["no handler for route"]}`)
	case storedPath(path) && c.method == http.MethodDelete:
		delete(f.stored, path)
		w.WriteHeader(http.StatusNoContent)
	case storedPath(path) && c.method == http.MethodPost:
		f.stored[strings.Replace(path, "kv/data/", "kv/metadata/", 1)] = "{}" // a secret's first version brings its metadata
		f.stored[path] = c.body
		w.WriteHeader(http.StatusNoContent)
	case c.method == http.MethodGet && strings.HasPrefix(path, "kv/metadata/") && f.exists(path):
		reply(w, http.StatusOK, `{"data":{}}`)
	case c.method == http.MethodGet && path == "auth/token/lookup-self":
		var expires any
		if token.ttl > 0 {
			expires = "2026-12-01T13:00:00Z"
		}
		data, _ := json.Marshal(map[string]any{"data": map[string]any{"policies": token.policies, "orphan": token.orphan, "ttl": token.ttl, "expire_time": expires}})
		reply(w, http.StatusOK, string(data))
	case c.method == http.MethodPost && path == "auth/token/create-orphan":
		f.mint(w, c)
	case c.method == http.MethodPost && path == "auth/token/revoke-orphan":
		var req struct{ Token string }
		require.NoError(f.t, json.Unmarshal([]byte(c.body), &req), "the body of %s %s", c.method, c.path)
		if revoked, ok := f.tokens[req.Token]; ok {
			revoked.revoked = true
		}
		for _, minted := range f.minted {
			f.tokens[minted].revoked = f.tokens[minted].revoked || f.revokeCascades
		}
		w.WriteHeader(http.StatusNoContent)
	case c.method == http.MethodPost && path == "auth/token/revoke-self":
		token.revoked = true
		w.WriteHeader(http.StatusNoContent)
	case isPolicy && c.method == http.MethodDelete:
		delete(f.policies, policy)
		w.WriteHeader(http.StatusNoContent)
	case isPolicy:
		var req struct{ Policy string }
		require.NoError(f.t, json.Unmarshal([]byte(c.body), &req), "the body of %s %s", c.method, c.path)
		f.policies[policy] = req.Policy
		w.WriteHeader(http.StatusNoContent)
	case isRole && c.method == http.MethodDelete:
		delete(f.roles, role)
		w.WriteHeader(http.StatusNoContent)
	case isRole:
		f.roles[role] = c.body
		w.WriteHeader(http.StatusNoContent)
	case c.method == http.MethodPost:
		w.WriteHeader(http.StatusNoContent)
	default:
		reply(w, http.StatusNotFound, `{"errors":[]}`)
	}
}

// login issues the setup token to the setup Job's service account token alone, through a role that binds that
// account in its namespace.
func (f *fakes) login(w http.ResponseWriter, c call) {
	var req struct{ Role, JWT string }
	_ = json.Unmarshal([]byte(c.body), &req)
	var role struct {
		Names      []string `json:"bound_service_account_names"`
		Namespaces []string `json:"bound_service_account_namespaces"`
		Policies   []string `json:"token_policies"`
	}
	body, found := f.roles[req.Role]
	_ = json.Unmarshal([]byte(body), &role)
	if !found || req.JWT != fakeSetupJWT || !slices.Contains(role.Names, openbaoinit.SetupServiceAccount) ||
		!slices.Contains(role.Namespaces, openbaoinit.DeployKeyNamespace) {
		reply(w, f.loginRefusal, `{"errors":["invalid role name"]}`)
		return
	}
	f.tokens[fakeSetupToken] = &fakeToken{name: "setup", policies: role.Policies}
	data, _ := json.Marshal(map[string]any{"auth": map[string]any{"client_token": fakeSetupToken, "policies": role.Policies}})
	reply(w, http.StatusOK, string(data))
}

// mint creates an orphan token with the policies asked for, named fresh.
func (f *fakes) mint(w http.ResponseWriter, c call) {
	var req struct{ Policies []string }
	require.NoError(f.t, json.Unmarshal([]byte(c.body), &req), "the body of %s %s", c.method, c.path)
	value := fmt.Sprintf("s.fake-fresh-root-token-%d", len(f.minted)+1)
	f.minted = append(f.minted, value)
	f.tokens[value] = &fakeToken{name: "fresh", policies: req.Policies, orphan: !f.mintsChild, ttl: f.mintsTTL}
	data, _ := json.Marshal(map[string]any{"auth": map[string]any{"client_token": value, "policies": req.Policies, "orphan": !f.mintsChild}})
	reply(w, http.StatusOK, string(data))
}

func (f *fakes) initialise(w http.ResponseWriter, c call) {
	var req struct {
		RecoveryPGPKeys []string `json:"recovery_pgp_keys"`
	}
	_ = json.Unmarshal([]byte(c.body), &req)
	key, _ := base64.StdEncoding.DecodeString(strings.Join(req.RecoveryPGPKeys, ""))
	ring, err := openpgp.ReadKeyRing(bytes.NewReader(key))
	if f.initialised || len(req.RecoveryPGPKeys) != 1 || err != nil {
		reply(w, http.StatusBadRequest, `{"errors":["bad init"]}`)
		return
	}
	var sealed bytes.Buffer
	plain, err := openpgp.Encrypt(&sealed, ring, nil, nil, nil)
	require.NoError(f.t, err)
	_, _ = io.WriteString(plain, fakeRecoveryKey)
	require.NoError(f.t, plain.Close())
	f.initialised = true
	recovery := fmt.Sprintf(`,"recovery_keys_base64":[%q]`, base64.StdEncoding.EncodeToString(sealed.Bytes()))
	if f.recoveryKeys != nil {
		recovery = *f.recoveryKeys
	}
	reply(w, http.StatusOK, fmt.Sprintf(`{"root_token":%q%s}`, fakeRootToken, recovery))
}

func (f *fakes) callsSoFar() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// assertHolds checks OpenBao holds exactly the policies and roles given.
func (f *fakes) assertHolds(t *testing.T, policies, roles map[string]string) {
	t.Helper()
	gotPolicies, gotRoles := f.state()
	assert.Equal(t, policies, gotPolicies, "the policies OpenBao holds")
	assert.Equal(t, roles, gotRoles, "the roles OpenBao holds")
}

// state is a copy of the policies and roles OpenBao holds.
func (f *fakes) state() (policies, roles map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.policies), maps.Clone(f.roles)
}

// mintedSoFar is the values of the root tokens OpenBao created, in order.
func (f *fakes) mintedSoFar() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.minted)
}

func (f *fakes) revoked(token string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tokens[token].revoked
}

func writeFile(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

func certificatePEM(s *httptest.Server) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})
}

func rendered(t *testing.T) ([]map[string]any, map[string]any) {
	t.Helper()
	out, err := openbaoinit.Manifests(testutil.InitInputs(t))
	require.NoError(t, err)
	docs := testutil.Documents(t, out)
	jobs := testutil.Kind(docs, "Job")
	require.Len(t, jobs, 1)
	return docs, testutil.Field(t, jobs[0], "spec", "template").(map[string]any)
}

// fakeSSH runs the Git service it is asked for against the bare repository, as GitHub's SSH endpoint does for a deploy
// key it accepts.
const fakeSSH = `service=${*: -1}
exec ${service%% *} "$FAKE_REPO"`

// forbidden prints the status on the line after the body, which is how the script asks curl to print an answer.
const forbidden = `printf '{"errors":["permission denied"]}\n403'`

const refusedTwice = `[ "$(grep -c '^curl ' "$(dirname "$0")/calls.log")" -le 2 ] || PATH=${PATH#*:} exec curl "$@"
echo 'curl: (7) Failed to connect' >&2
exit 7`

const failsCommitOnce = `case " $* " in *" commit "*) [ -e "$0.failed" ] || { touch "$0.failed"; exit 1; } ;; esac
exec "$(PATH=${PATH#*:} command -v git)" "$@"`

func (f *fakes) run(t *testing.T, recipient []byte) (string, error) {
	t.Helper()
	_, pod := rendered(t)
	return f.runContainer(t, testutil.Field(t, pod, "spec", "containers", "0"), "openbao-init", recipient, nil)
}

// runContainer runs container's script against the fakes, with the files and addresses it names set to theirs and each
// variable of set, which the container must name, set as given.
func (f *fakes) runContainer(t *testing.T, container any, name string, recipient []byte, set map[string]string) (string, error) {
	t.Helper()
	commands := map[string]string{"ssh": fakeSSH, "kubectl": namespaceList("kube-system", openbaoinit.DeployKeyNamespace)}
	maps.Copy(commands, f.tools)
	tools := testutil.NewTools(t, commands)
	dir := t.TempDir()
	env := testutil.ContainerEnv(t, container)
	for variable := range set {
		require.Contains(t, env, variable, "the container names no %s for the test to set", variable)
	}
	maps.Copy(env, map[string]string{
		"PATH": tools.Dir + ":" + os.Getenv("PATH"), "HOME": tools.Dir, "TMPDIR": t.TempDir(), "GNUPGHOME": filepath.Join(dir, "gnupg"), "FAKE_REPO": f.repo,
		"MITSTACK_OPENBAO_ADDR":     f.bao.URL,
		"MITSTACK_OPENBAO_CA":       writeFile(t, dir, "openbao-ca.crt", certificatePEM(f.bao)),
		"MITSTACK_RECIPIENT_FILE":   writeFile(t, dir, "recipient.asc", recipient),
		"MITSTACK_DEPLOY_KEY_FILE":  writeFile(t, dir, "ssh-privatekey", []byte(testutil.WriteKey(t))),
		"MITSTACK_KNOWN_HOSTS_FILE": writeFile(t, dir, "known_hosts", []byte(testutil.GitHubKnownHosts)),
		"MITSTACK_RETRY_SECONDS":    "0.05", "KUBERNETES_SERVICE_HOST": "10.96.0.1", "KUBERNETES_SERVICE_PORT": "443",
	})
	maps.Copy(env, set)
	ctx, cancel := context.WithTimeout(context.Background(), f.patience)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", testutil.Field(t, container, "command", "2").(string), name)
	cmd.WaitDelay = time.Second // a subshell that outlives the script killed at the deadline holds its output open
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err(), "the %s script ran past %s:\n%s", name, f.patience, out)
	return string(out) + strings.Join(tools.Calls(t), "\n"), err
}

func TestInit_CommitsTheKeysAsPGPMessagesBeforeAnyRequestCarriesTheRootTokenThenWritesEachSlicesPoliciesAndRolesOnTheAccessorItRead(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := newFakes(t)
	f.commit("cluster/app.yaml", "kind: ConfigMap\n")

	out, err := f.run(t, recipient)

	require.NoError(t, err, out)
	calls := f.callsSoFar()
	inits := slices.DeleteFunc(slices.Clone(calls), func(c call) bool { return c.path != "/v1/sys/init" || c.method == http.MethodGet })
	require.Len(t, inits, 1, "the script sent %d init requests, want one", len(inits))
	assert.Equal(t, http.MethodPut, inits[0].method)
	var initBody map[string]any
	require.NoError(t, json.Unmarshal([]byte(inits[0].body), &initBody))
	assert.Equal(t, map[string]any{"recovery_shares": 1.0, "recovery_threshold": 1.0, "recovery_pgp_keys": initBody["recovery_pgp_keys"]}, initBody,
		"the init must ask for one recovery share of threshold one and a plain root token")
	committed, ok := f.file()
	require.True(t, ok, "the script never committed %s:\n%s", openbaoinit.InitFile, out)
	assert.Regexp(t, `^OpenBao root token:\n-----BEGIN PGP MESSAGE-----\n(?s:.*)\n-----END PGP MESSAGE-----\nOpenBao recovery key:\n-----BEGIN PGP MESSAGE-----\n(?s:.*)\n-----END PGP MESSAGE-----\n$`, committed)
	assert.Equal(t, []string{fakeRootToken, fakeRecoveryKey}, testutil.RecipientDecryptions(t, committed), "gpg must read the root token, then the recovery key")
	assert.Equal(t, "kind: ConfigMap", testutil.Git(t, "", "--git-dir", f.repo, "show", defaultBranch+":cluster/app.yaml"), "another writer's commit is gone")
	var setUp []string
	for _, c := range calls {
		assert.False(t, c.root && !c.committed, "%s %s carried the root token before %s was committed", c.method, c.path, openbaoinit.InitFile)
		if c.root {
			setUp = append(setUp, c.method+" "+c.path+" "+c.body)
		}
	}
	for _, secret := range []string{fakeRootToken, fakeRecoveryKey} {
		assert.NotContains(t, out+fmt.Sprint(calls), secret, "the script or a fake logged a key")
	}
	assert.NotContains(t, testutil.Git(t, "", "--git-dir", f.repo, "log", "--format=%B", defaultBranch), fakeRootToken, "a commit message holds the root token")
	namespace := "{{identity.entity.aliases." + fakeAccessor + ".metadata.service_account_namespace}}"
	reader, err := json.Marshal(map[string]string{"policy": "path \"kv/data/apps/" + namespace + "/*\" {\n  capabilities = [\"read\"]\n}\n" +
		"path \"kv/metadata/apps/" + namespace + "/*\" {\n  capabilities = [\"read\", \"list\"]\n}\n"})
	require.NoError(t, err)
	writer, err := json.Marshal(map[string]string{"policy": "path \"kv/data/apps/" + namespace + "/*\" {\n  capabilities = [\"create\", \"read\", \"update\"]\n}\n" +
		"path \"kv/metadata/apps/" + namespace + "/*\" {\n  capabilities = [\"create\", \"read\", \"update\"]\n}\n"})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"GET /v1/sys/mounts ",
		`POST /v1/sys/mounts/kv {"type":"kv","options":{"version":"2"}}`,
		"GET /v1/sys/auth ",
		`POST /v1/sys/auth/kubernetes {"type":"kubernetes"}`,
		`POST /v1/auth/kubernetes/config {"kubernetes_host":"https://10.96.0.1:443"}`,
		"GET /v1/sys/auth ",
		"POST /v1/sys/policies/acl/app-secrets-reader " + string(reader),
		"POST /v1/sys/policies/acl/app-secrets-writer " + string(writer),
		"POST /v1/sys/policies/acl/" + components.OpenBaoSnapshotRole + ` {"policy":"path \"sys/storage/raft/snapshot\" {\n  capabilities = [\"read\"]\n}\n"}`,
		"POST /v1/sys/policies/acl/" + openbaoinit.SetupRole + " " + setupPolicyBody,
		"POST /v1/sys/policies/acl/" + openbaoinit.KnownValueRole + ` {"policy":"path \"kv/data/` + openbaoinit.KnownValuePath + `\" {\n  capabilities = [\"read\"]\n}\n"}`,
		`POST /v1/auth/kubernetes/role/app-secrets-reader {"bound_service_account_names":["app-secrets-reader"],"bound_service_account_namespaces":["app-*"],"token_policies":["app-secrets-reader"],"token_ttl":"15m"}`,
		`POST /v1/auth/kubernetes/role/app-secrets-writer {"bound_service_account_names":["app-secrets-writer"],"bound_service_account_namespaces":["app-*"],"token_policies":["app-secrets-writer"],"token_ttl":"5m"}`,
		"POST /v1/auth/kubernetes/role/" + components.OpenBaoSnapshotRole + ` {"bound_service_account_names":["` + components.OpenBaoSnapshotJob +
			`"],"bound_service_account_namespaces":["` + components.SnapshotNamespace + `"],"token_policies":["cluster-snapshot"],"token_ttl":"5m"}`,
		"POST /v1/auth/kubernetes/role/" + openbaoinit.SetupRole + " " + setupRoleBody,
		"POST /v1/auth/kubernetes/role/" + openbaoinit.KnownValueRole + ` {"bound_service_account_names":["mitstack-node-report"],"bound_service_account_namespaces":["mitstack-node"],` +
			`"token_policies":["` + openbaoinit.KnownValueRole + `"],"token_ttl":"1m","token_type":"batch"}`,
	}, setUp, "the init wrote every declared policy, then every declared role, with the root token at first init")
}

// setupPolicyBody grants the setup Job's token the writes of policies and roles, the read of the auth methods' list for
// the accessor the app policies name, GitHub's login, the Harbor engine's catalog entry and mount, each pushing
// repository's login and robot roles, the names and deletion of the apps' secrets, the known value's metadata and first
// write, and nothing else.
const setupPolicyBody = `{"policy":"path \"sys/policies/acl/*\" {\n  capabilities = [\"create\", \"update\", \"delete\"]\n}\n` +
	`path \"auth/kubernetes/role/*\" {\n  capabilities = [\"create\", \"update\", \"delete\"]\n}\n` +
	`path \"sys/auth\" {\n  capabilities = [\"read\"]\n}\n` +
	`path \"sys/auth/jwt\" {\n  capabilities = [\"create\", \"update\", \"delete\", \"sudo\"]\n}\n` +
	`path \"auth/jwt/config\" {\n  capabilities = [\"create\", \"update\"]\n}\n` +
	`path \"auth/jwt/role/*\" {\n  capabilities = [\"create\", \"update\", \"delete\", \"list\"]\n}\n` +
	`path \"sys/plugins/catalog/secret/vault-plugin-secrets-harbor\" {\n  capabilities = [\"create\", \"update\", \"delete\", \"sudo\"]\n}\n` +
	`path \"sys/plugins/reload/backend\" {\n  capabilities = [\"update\", \"sudo\"]\n}\n` +
	`path \"sys/mounts\" {\n  capabilities = [\"read\"]\n}\n` +
	`path \"sys/mounts/harbor\" {\n  capabilities = [\"create\", \"update\", \"delete\"]\n}\n` +
	`path \"sys/mounts/harbor/tune\" {\n  capabilities = [\"update\"]\n}\n` +
	`path \"harbor/roles/*\" {\n  capabilities = [\"create\", \"update\", \"delete\"]\n}\n` +
	`path \"kv/metadata/apps/\" {\n  capabilities = [\"list\"]\n}\n` +
	`path \"kv/metadata/apps/+/\" {\n  capabilities = [\"list\"]\n}\n` +
	`path \"kv/metadata/apps/+/+\" {\n  capabilities = [\"delete\"]\n}\n` +
	`path \"kv/metadata/` + openbaoinit.KnownValuePath + `\" {\n  capabilities = [\"read\"]\n}\n` +
	`path \"kv/data/` + openbaoinit.KnownValuePath + `\" {\n  capabilities = [\"create\"]\n}\n"}`

// setupRoleBody binds the setup Job's service account in its namespace to the setup policy.
const setupRoleBody = `{"bound_service_account_names":["mitstack-openbao-setup"],"bound_service_account_namespaces":["mitstack-node"],` +
	`"token_policies":["cluster-setup"],"token_ttl":"5m"}`

func TestInit_ReachesTheRepositoryOverSSHOn443WithTheDeployKeyAndGitHubsPinnedHostKeysAlone(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := newFakes(t)

	out, err := f.run(t, recipient)

	require.NoError(t, err, out)
	assertEverySSHCallPinned(t, out)
}

// assertEverySSHCallPinned checks every ssh call out logs carried the deploy key alone and accepted only a known host key.
func assertEverySSHCallPinned(t *testing.T, out string) {
	t.Helper()
	var sshCalls []string
	for line := range strings.Lines(out) {
		if strings.HasPrefix(line, "ssh ") {
			sshCalls = append(sshCalls, strings.TrimSpace(line))
		}
	}
	require.NotEmpty(t, sshCalls, "the script never reached the repository over ssh:\n%s", out)
	for _, c := range sshCalls {
		for _, want := range []string{"-p 443", "-o IdentitiesOnly=yes", "-o StrictHostKeyChecking=yes", "-o UserKnownHostsFile=", "-i "} {
			assert.Contains(t, c, want, "an ssh call to GitHub")
		}
		assert.Contains(t, c, "'/"+testutil.InitRepository+".git'", "an ssh call to GitHub")
	}
}

// anotherWriterPushesFirst is the start of a fake git that has another writer's commit land just before the first push.
const anotherWriterPushesFirst = `case " $* " in *" push "*) [ -e "$0.raced" ] || {
  touch "$0.raced"
  theirs() { "$(PATH=${PATH#*:} command -v git)" -C "$0.theirs" -c user.name=other -c user.email=other@example.com "$@"; }
  "$(PATH=${PATH#*:} command -v git)" clone --quiet "$FAKE_REPO" "$0.theirs"
  echo theirs > "$0.theirs/theirs.yaml"
  theirs add theirs.yaml
  theirs commit --quiet -m theirs
  theirs push --quiet
} ;; esac
`

func TestInit_OnARepositoryLargerThanItsMemoryDiskCommitsTheInitFileAloneAfterAnotherWritersPushBeatIts(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	_, pod := rendered(t)
	f := newFakes(t)
	testutil.LargeFiles(f.commit)
	f.tools, f.patience = map[string]string{"git": anotherWriterPushesFirst + testutil.MemoryDiskGit(t, pod)}, 20*time.Second
	before := f.head()

	out, err := f.run(t, recipient)

	require.NoError(t, err, out)
	assert.Equal(t, []string{"A " + openbaoinit.InitFile, "A theirs.yaml"}, f.changedSince(before), "the files the init's commit and the other writer's changed")
	assertEverySSHCallPinned(t, out)
}

func TestInit_CommitsTheRootTokenWhenTheInitsAnswerHoldsNoReadableRecoveryKey(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	for name, recoveryKeys := range map[string]string{"missing": "", "malformed": `,"recovery_keys_base64":["not base64!"]`} {
		t.Run(name, func(t *testing.T) {
			f := newFakes(t)
			f.recoveryKeys = &recoveryKeys

			out, err := f.run(t, recipient)

			require.Error(t, err, "the script exited 0 with the recovery key %s:\n%s", name, out)
			assert.Contains(t, out, "the answer to the init holds no readable recovery key")
			committed, _ := f.file()
			assert.Equal(t, []string{fakeRootToken}, testutil.RecipientDecryptions(t, committed), "the root token is lost:\n%s", out)
			assert.NotContains(t, out, fakeRootToken, "the script printed the root token")
		})
	}
}

func TestInit_ChangesNothingOnAStoreItCannotInitialiseOrThatHoldsItsFileAlready(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	cases := []struct {
		name                           string
		recipient                      []byte
		initialised, file, noCalls, ok bool
		want                           string
	}{
		{"a recipient key that cannot encrypt", testutil.SignOnlyRecipient(t), false, false, true, false,
			"cannot encrypt to the recipient key, so OpenBao was left uninitialised"},
		{"a store initialised without the init file", recipient, true, false, false, false,
			"OpenBao is initialised, and the cluster repository holds no " + openbaoinit.InitFile + ", so its root token and recovery key are lost"},
		{"an uninitialised store whose repository already holds an init file", recipient, false, true, false, false,
			"OpenBao is uninitialised, and the cluster repository already holds " + openbaoinit.InitFile + ", so OpenBao was left uninitialised"},
		{"a store initialised with its init file committed", recipient, true, true, false, true,
			"holds " + openbaoinit.InitFile + ", and this Job no longer holds the root token, so it changes nothing"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakes(t)
			f.initialised = tc.initialised
			if tc.file {
				f.commit(openbaoinit.InitFile, "OpenBao root token:\nanother store's\n")
			}
			before := f.head()

			out, err := f.run(t, tc.recipient)

			assert.Equal(t, tc.ok, err == nil, "the script's exit on %s:\n%s", tc.name, out)
			assert.Contains(t, out, tc.want)
			for _, c := range f.callsSoFar() {
				assert.Equal(t, http.MethodGet, c.method, "the script sent %s %s to OpenBao", c.method, c.path)
			}
			assert.Equal(t, before, f.head(), "the script committed to the repository")
			assert.False(t, tc.noCalls && len(f.callsSoFar()) > 0, "the script reached OpenBao before it checked the recipient key")
		})
	}
}

// landsLate is a fake curl whose first kv write gets no answer and lands just before the next try's write.
const landsLate = `cat > "$0.in"; case " $* " in *" POST "*/v1/sys/mounts/kv" "*) [ -e "$0.sent" ] || { touch "$0.sent"; exit 28; }
[ -e "$0.landed" ] || { touch "$0.landed"; PATH=${PATH#*:} curl "$@" < "$0.in" > /dev/null; } ;; esac
PATH=${PATH#*:} exec curl "$@" < "$0.in"`

func TestInit_EndsNamingTheMethodThePathAndTheStatusOnAnAnswerWaitingCannotChangeAndKeepsWaitingOnAnyOther(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	cases := map[string]struct {
		tools           map[string]string
		refuse          string
		status, sealed  int
		said            string
		times           int
		ends, committed bool
	}{
		"OpenBao answering 403 to the first read, through a fake curl, ends the Job naming GET sys/init and 403": {tools: map[string]string{"curl": forbidden}, said: "OpenBao answered 403 to GET sys/init", times: 1, ends: true},
		"an init answered 400 ends the Job with nothing committed":                                               {refuse: "PUT sys/init", status: 400, said: "OpenBao answered 400 to PUT sys/init", times: 1, ends: true},
		"a write answered 404 after the commit ends the Job":                                                     {refuse: "POST auth/kubernetes/config", status: 404, said: "OpenBao answered 404 to POST auth/kubernetes/config", times: 1, ends: true, committed: true},
		"a write answered 405 after the commit ends the Job":                                                     {refuse: "POST sys/policies/acl/app-secrets-reader", status: 405, said: "OpenBao answered 405 to POST sys/policies/acl/app-secrets-reader", times: 1, ends: true, committed: true},
		"OpenBao refusing the connection twice, then answering, has the Job wait and finish initialised":         {tools: map[string]string{"curl": refusedTwice}, said: "OpenBao did not answer GET sys/init", times: 2, committed: true},
		"a commit that git refuses once is made again, and the Job finishes with the file committed":             {tools: map[string]string{"git": failsCommitOnce}, said: "committing " + openbaoinit.InitFile + " failed", times: 1, committed: true},
		"OpenBao sealed for three answers to the root token has the Job keep waiting until it finishes":          {sealed: 3, said: "OpenBao answered 503 to GET sys/mounts", times: 3, committed: true},
		"a kv write lost while it lands, then refused as in use, has the Job finish once the list shows kv":      {tools: map[string]string{"curl": landsLate}, said: "OpenBao answered 400 to POST sys/mounts/kv", times: 1, committed: true},
		"an enable of Kubernetes auth answered 400 while the list never shows it ends the Job":                   {refuse: "POST sys/auth/kubernetes", status: 400, said: "OpenBao answered 400 to POST sys/auth/kubernetes", times: 1, ends: true, committed: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFakes(t)
			f.tools, f.refuse, f.status, f.sealed, f.patience = tc.tools, tc.refuse, tc.status, tc.sealed, 20*time.Second

			out, err := f.run(t, recipient)

			assert.Equal(t, tc.ends, err != nil, "whether the script exited non-zero:\n%s", out)
			assert.Equal(t, tc.times, strings.Count(out, tc.said), "how often the script said %q:\n%s", tc.said, out)
			_, committed := f.file()
			assert.Equal(t, tc.committed, committed, "whether %s is committed when the script ends:\n%s", openbaoinit.InitFile, out)
		})
	}
}

func TestManifests_RunsTheScriptAsAJobInTheDeployKeysNamespaceThatMountsTheKeyTheHostKeysTheRecipientAndOpenBaosAuthority(t *testing.T) {
	docs, pod := rendered(t)

	container := testutil.Field(t, pod, "spec", "containers", "0").(map[string]any)
	env := testutil.ContainerEnv(t, container)

	assert.Equal(t, openbaoinit.DeployKeyNamespace, testutil.Field(t, testutil.Kind(docs, "Job")[0], "metadata", "namespace"))
	assert.Equal(t, []any{
		map[string]any{"action": "Ignore", "onPodConditions": []any{map[string]any{"type": "DisruptionTarget"}}},
		map[string]any{"action": "FailJob", "onExitCodes": map[string]any{"containerName": container["name"], "operator": "NotIn", "values": []any{0}}},
	}, testutil.Field(t, testutil.Kind(docs, "Job")[0], "spec", "podFailurePolicy", "rules"), "a pod Kubernetes disrupts is replaced, and the script's own exit fails the Job")
	assert.NotEmpty(t, testutil.Field(t, pod, "metadata", "labels", "mitstack.dev/app"), "the admission policy refuses a pod without mitstack.dev/app")
	assert.Equal(t, testutil.ToolsImage, container["image"])
	assert.Equal(t, "ssh://git@ssh.github.com:443/"+testutil.InitRepository+".git", env["MITSTACK_REPOSITORY_URL"])
	mounted := testutil.MountedFrom(t, testutil.Field(t, pod, "spec"), container)
	for file, want := range map[string]string{
		"MITSTACK_DEPLOY_KEY_FILE":  "secret " + openbaoinit.DeployKeySecret + "/" + openbaoinit.DeployKeyItem,
		"MITSTACK_KNOWN_HOSTS_FILE": "configMap mitstack-openbao-init/known_hosts",
		"MITSTACK_RECIPIENT_FILE":   "configMap mitstack-openbao-init/recipient.asc",
		"MITSTACK_OPENBAO_CA":       "configMap openbao-ca/ca.crt",
	} {
		assert.Equal(t, want, mounted[filepath.Dir(env[file])]+"/"+filepath.Base(env[file]), "%s=%s", file, env[file])
	}
	assert.Equal(t, string(testutil.InitInputs(t).Recipient), testutil.Field(t, testutil.Kind(docs, "ConfigMap")[0], "data", "recipient.asc"))
}
func TestManifests_RefusesInputsTheJobCannotRunWith(t *testing.T) {
	owner, _ := testutil.Recipient(t)
	cases := map[string]struct {
		change func(*openbaoinit.Inputs)
		want   string
	}{
		"a tools image named by tag alone": {func(in *openbaoinit.Inputs) { in.ToolsImage = "ghcr.io/x/tools:v1" }, "tools image"},
		"a repository with no owner":       {func(in *openbaoinit.Inputs) { in.Repository = "shop-cluster" }, `repository "shop-cluster" is not owner/name`},
		"a recipient that is not a key":    {func(in *openbaoinit.Inputs) { in.Recipient = []byte("not a key") }, "the recipient is not an armored OpenPGP public key"},
		"a recipient that cannot encrypt":  {func(in *openbaoinit.Inputs) { in.Recipient = testutil.SignOnlyRecipient(t) }, "has no key that can encrypt"},
		"a recipient given as its private key": {func(in *openbaoinit.Inputs) {
			in.Recipient = testutil.ArmoredPrivateKey(t, owner, openpgp.PrivateKeyType)
		}, "is not an armored OpenPGP public key"},
		"a private key under a public key header": {func(in *openbaoinit.Inputs) {
			in.Recipient = testutil.ArmoredPrivateKey(t, owner, openpgp.PublicKeyType)
		},
			"is not an armored OpenPGP public key"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			in := testutil.InitInputs(t)
			tc.change(&in)

			_, err := openbaoinit.Manifests(in)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
