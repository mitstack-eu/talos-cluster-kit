//go:build toolsimage

// The OpenBao the kit pins runs the Harbor engine out of the tools image, takes over from an earlier engine at another
// version through the kit's own Jobs, and deletes each login's robot once its lease ends.
package talosclusterkit

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const (
	engineCatalog = "sys/plugins/catalog/secret/" + components.HarborEngine
	// mountedBefore is the version an earlier kit release mounted its engine at.
	mountedBefore    = "v1.4.1"
	robotsPassword   = "engine-account-password-7f3a"
	robotSecret      = "robot-secret-91c2"
	engineLoginLimit = time.Minute
)

// robotHarbor stands in for Harbor's robot API and refuses any password but the engine's.
type robotHarbor struct {
	*httptest.Server
	mu     sync.Mutex
	robots map[string]bool
	// made is the last robot's id, from a million up, where a number OpenBao hands over as a float prints as 1e+06.
	made int
	// failing is how many more deletions it answers with 503, and failed how many it did.
	failing, failed int
}

func startRobotHarbor(t *testing.T) *robotHarbor {
	t.Helper()
	h := &robotHarbor{robots: map[string]bool{}, made: 999_999}
	h.Server = httptest.NewServer(h)
	t.Cleanup(h.Close)
	return h
}

func (h *robotHarbor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, password, _ := r.BasicAuth()
	id := strings.TrimPrefix(r.URL.Path, "/api/v2.0/robots/")
	switch {
	case password != robotsPassword:
		testutil.Reply(w, http.StatusUnauthorized, `{"errors":[{"code":"UNAUTHORIZED","message":"unauthorized"}]}`)
	case r.Method == http.MethodGet:
		testutil.Reply(w, http.StatusOK, `[]`)
	case r.Method == http.MethodPost:
		h.made++
		h.robots[fmt.Sprint(h.made)] = true
		testutil.Reply(w, http.StatusCreated, fmt.Sprintf(`{"id":%d,"name":"robot$shop+%d","secret":%q}`, h.made, h.made, robotSecret))
	case h.failing > 0:
		h.failing--
		h.failed++
		testutil.Reply(w, http.StatusServiceUnavailable, "")
	case !h.robots[id]:
		testutil.Reply(w, http.StatusNotFound, `{"errors":[{"code":"NOT_FOUND","message":"robot not found"}]}`)
	default:
		delete(h.robots, id)
		w.WriteHeader(http.StatusOK)
	}
}

func (h *robotHarbor) holds(id string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.robots[id]
}

// openBao is one member of the release the kit pins, whose files and plugin directory are under dir.
type openBao struct {
	name, dir, address string
	client             *http.Client
	token, unsealKey   string
	signer             *ecdsa.PrivateKey
}

// startOpenBao starts an unsealed OpenBao holding engine, where a Job logs in to the setup role with a token the test
// signs, since Kubernetes' login needs a cluster to review one.
func startOpenBao(t *testing.T, engine []byte) *openBao {
	t.Helper()
	port := testutil.FreePort(t)
	b := &openBao{name: "mitstack-openbao-engine-check", dir: t.TempDir(), address: fmt.Sprintf("https://localhost:%d", port)}
	serving, roots := testutil.ServerTLS(t, "localhost")
	b.client = &http.Client{Timeout: engineLoginLimit, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}}
	key, err := x509.MarshalECPrivateKey(serving.Certificates[0].PrivateKey.(*ecdsa.PrivateKey))
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(filepath.Join(b.dir, "data"), 0o700))
	require.NoError(t, os.Mkdir(filepath.Join(b.dir, "plugins"), 0o700))
	b.write(t, "ca.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serving.Certificates[0].Certificate[0]}))
	b.write(t, "tls.key", pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: key}))
	b.write(t, "plugins/"+components.HarborEngine, engine)
	b.write(t, "config.hcl", []byte(fmt.Sprintf(`
plugin_directory = "/bao/plugins"
api_addr = %q
cluster_addr = "https://127.0.0.1:%d"
storage "raft" {
  path = "/bao/data"
  node_id = "openbao-0"
}
listener "tcp" {
  address = "127.0.0.1:%d"
  tls_cert_file = "/bao/ca.crt"
  tls_key_file = "/bao/tls.key"
}
`, b.address, testutil.FreePort(t), port)))
	served := testutil.Manifest(t, components.OpenBaoName, components.HostingServed().Served)
	member := testutil.Named(t, testutil.Documents(t, served.Bytes), "StatefulSet", "openbao")
	image := testutil.Field(t, member, "spec", "template", "spec", "containers", "0", "image").(string)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("OpenBao's log:\n%s", b.log())
		}
		_ = exec.Command("docker", "rm", "-f", b.name).Run()
	})
	testutil.Docker(t, "run", "-d", "--name", b.name, "--network", "host", "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"-e", "HOME=/tmp", "-v", b.dir+":/bao", "--entrypoint", "bao", image, "server", "-config=/bao/config.hcl")

	b.answers(t, "GET sys/seal-status", 200)
	initialised := b.must(t, "PUT sys/init", map[string]any{"secret_shares": 1, "secret_threshold": 1})
	b.unsealKey, b.token = initialised["keys_base64"].([]any)[0].(string), initialised["root_token"].(string)
	b.unseal(t)
	b.letJobsIn(t)
	return b
}

func (b *openBao) write(t *testing.T, name string, content []byte) {
	t.Helper()
	path := filepath.Join(b.dir, name)
	// OpenBao may still run the file, which is then replaced and not written over.
	_ = os.Remove(path)
	require.NoError(t, os.WriteFile(path, content, 0o700))
}

func (b *openBao) log() string {
	out, _ := exec.Command("docker", "logs", b.name).CombinedOutput()
	return string(out)
}

// call sends OpenBao "<method> <path>" and returns its status and answer, 0 while it does not answer.
func (b *openBao) call(t *testing.T, request string, body any) (int, map[string]any) {
	t.Helper()
	method, path, _ := strings.Cut(request, " ")
	sent, err := json.Marshal(body)
	require.NoError(t, err)
	req, err := http.NewRequest(method, b.address+"/v1/"+path, bytes.NewReader(sent))
	require.NoError(t, err)
	req.Header.Set("X-Vault-Token", b.token)
	resp, err := b.client.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var answer map[string]any
	_ = json.Unmarshal(raw, &answer)
	return resp.StatusCode, answer
}

func (b *openBao) must(t *testing.T, request string, body any) map[string]any {
	t.Helper()
	status, answer := b.call(t, request, body)
	require.True(t, status == http.StatusOK || status == http.StatusNoContent, "OpenBao answered %d to %s: %v", status, request, answer)
	return answer
}

func (b *openBao) answers(t *testing.T, request string, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		status, _ := b.call(t, request, nil)
		return status == want
	}, time.Minute, 200*time.Millisecond, "OpenBao never answered %s with %d", request, want)
}

func (b *openBao) unseal(t *testing.T) {
	t.Helper()
	b.must(t, "PUT sys/unseal", map[string]any{"key": b.unsealKey})
	b.answers(t, "GET sys/health", 200)
}

func (b *openBao) letJobsIn(t *testing.T) {
	t.Helper()
	var err error
	b.signer, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	public, err := x509.MarshalPKIXPublicKey(b.signer.Public())
	require.NoError(t, err)
	var declared struct {
		Policies []struct {
			Name  string
			Paths []struct {
				Path         string
				Capabilities []string
			}
		}
	}
	require.NoError(t, json.Unmarshal([]byte(openbaoinit.Declared()), &declared))
	paths := map[string]any{}
	for _, policy := range declared.Policies {
		if policy.Name == openbaoinit.SetupRole {
			for _, p := range policy.Paths {
				paths[p.Path] = map[string]any{"capabilities": p.Capabilities}
			}
		}
	}
	policy, err := json.Marshal(map[string]any{"path": paths})
	require.NoError(t, err)
	b.must(t, "POST sys/policies/acl/"+openbaoinit.SetupRole, map[string]any{"policy": string(policy)})
	b.must(t, "POST sys/auth/kubernetes", map[string]any{"type": "jwt"})
	b.must(t, "POST auth/kubernetes/config", map[string]any{
		"jwt_validation_pubkeys": []string{string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: public}))}})
	b.must(t, "POST auth/kubernetes/role/"+openbaoinit.SetupRole, map[string]any{"role_type": "jwt", "user_claim": "sub",
		"bound_subject": openbaoinit.SetupServiceAccount, "token_policies": []string{openbaoinit.SetupRole}})
}

// signedToken is a JSON Web Token of the setup Job's service account.
func (b *openBao) signedToken(t *testing.T) []byte {
	t.Helper()
	encode := base64.RawURLEncoding.EncodeToString
	signed := encode([]byte(`{"alg":"ES256","typ":"JWT"}`)) + "." +
		encode([]byte(fmt.Sprintf(`{"sub":%q,"iat":%d,"exp":%d}`, openbaoinit.SetupServiceAccount, time.Now().Unix(), time.Now().Add(time.Hour).Unix())))
	digest := sha256.Sum256([]byte(signed))
	r, s, err := ecdsa.Sign(rand.Reader, b.signer, digest[:])
	require.NoError(t, err)
	return []byte(signed + "." + encode(append(r.FillBytes(make([]byte, 32)), s.FillBytes(make([]byte, 32))...)))
}

// runJob runs the Job the kit renders around OpenBao's rollout in the tools image, as its pod does.
func (b *openBao) runJob(t *testing.T, name string) string {
	t.Helper()
	set, err := components.HostingServed().RunningHarborEngine(&components.HarborInputs{Host: "registry.example.com",
		Pushers: []components.HarborPusher{{Repository: "123456789", Project: "shop"}}}, testutil.ToolsImage)
	require.NoError(t, err)
	job := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, components.OpenBaoName, set.Served).Hooks), "Job", name)
	container := testutil.Field(t, job, "spec", "template", "spec", "containers", "0")
	b.write(t, "jwt", b.signedToken(t))
	env := testutil.ContainerEnv(t, container)
	env["MITSTACK_OPENBAO_ADDR"], env["MITSTACK_OPENBAO_MEMBERS"] = b.address, b.address
	env["MITSTACK_OPENBAO_CA"], env["MITSTACK_OPENBAO_JWT_FILE"] = "/bao/ca.crt", "/bao/jwt"
	args := []string{"run", "--rm", "--network", "host", "--read-only", "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()), "-v", b.dir + ":/bao:ro"}
	for variable, value := range env {
		args = append(args, "-e", variable+"="+value)
	}
	return testutil.Docker(t, append(append(args, os.Getenv("TOOLS_IMAGE")), testutil.KubeletCommand(t, container)...)...)
}

// logIn reads a push login and returns the id of the robot behind it and of its lease.
func (b *openBao) logIn(t *testing.T) (robot, lease string) {
	t.Helper()
	login := b.must(t, "GET harbor/creds/github-123456789", nil)
	data := login["data"].(map[string]any)
	assert.Equal(t, robotSecret, data["secret"], "the login's secret")
	return strings.TrimPrefix(data["name"].(string), "robot$shop+"), login["lease_id"].(string)
}

func (b *openBao) mountEngine(t *testing.T, version string, engine []byte, harbor *robotHarbor, ttl string) {
	t.Helper()
	b.must(t, "POST "+engineCatalog, map[string]any{"sha256": sha256Of(engine), "command": components.HarborEngine, "version": version})
	b.must(t, "POST sys/mounts/harbor", map[string]any{"type": components.HarborEngine, "plugin_version": version})
	b.must(t, "POST harbor/config", map[string]any{"url": harbor.URL, "username": "robot$mitstack-engine-0123", "password": robotsPassword})
	b.must(t, "POST harbor/roles/github-123456789", map[string]any{"project": "shop", "push": true, "ttl": ttl, "max_ttl": ttl})
}

func sha256Of(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// carriedEngine is the engine file the tools image under test holds.
func carriedEngine(t *testing.T) []byte {
	t.Helper()
	built := os.Getenv("TOOLS_IMAGE")
	require.NotEmpty(t, built, "TOOLS_IMAGE names the tools image to take the engine from, as the Go template's image gate passes it to scripts/image-check.sh")
	engine, err := exec.Command("docker", "run", "--rm", built, "cat", tools.ScriptDir+"/"+components.HarborEngine).Output()
	require.NoError(t, err)
	return engine
}

// A byte appended to the engine stands for the earlier one, since OpenBao tells two engines apart by their SHA-256 alone.
func TestToolsImage_OpenBaoMovesFromAnEarlierHarborEngineToTheImagesAndEndsTheLoginsMadeBefore(t *testing.T) {
	engine := carriedEngine(t)
	earlier := append(bytes.Clone(engine), '\n')
	harbor := startRobotHarbor(t)
	bao := startOpenBao(t, earlier)
	bao.mountEngine(t, mountedBefore, earlier, harbor, "10m")
	robot, lease := bao.logIn(t)

	bao.runJob(t, components.HarborEngineRegisterJob)
	bao.logIn(t)

	testutil.Docker(t, "exec", bao.name, "pkill", "-f", "plugins/"+components.HarborEngine)
	status, answer := bao.call(t, "GET harbor/creds/github-123456789", nil)
	assert.NotEqual(t, http.StatusOK, status, "a member that kept the earlier file starts it no more once its engine's process ended: %v", answer)
	t.Logf("a login on a member that kept the earlier file, once its engine's process ended: %d %v", status, answer)

	bao.write(t, "plugins/"+components.HarborEngine, engine)
	testutil.Docker(t, "restart", bao.name)
	bao.answers(t, "GET sys/seal-status", 200)
	bao.unseal(t)
	bao.logIn(t)

	inUse := bao.must(t, "GET sys/mounts/harbor", nil)["data"].(map[string]any)
	bao.must(t, "DELETE "+engineCatalog+"?version="+mountedBefore, nil)
	t.Logf("OpenBao deleted the catalog entry of %s while the mount ran %s", mountedBefore, inUse["running_plugin_version"])
	bao.logIn(t)

	printed := bao.runJob(t, components.HarborEngineSettleJob)
	t.Logf("the settle Job after a move that stopped at that delete:\n%s", printed)
	assert.Contains(t, printed, "runs the Harbor engine of SHA-256 "+sha256Of(engine))
	bao.logIn(t)
	mount := bao.must(t, "GET sys/mounts/harbor", nil)["data"].(map[string]any)
	assert.Equal(t, components.HarborEngineVersion, mount["plugin_version"], "the version the engine is mounted at")
	held := bao.must(t, "GET "+engineCatalog+"?version="+components.HarborEngineVersion, nil)["data"].(map[string]any)
	assert.Equal(t, sha256Of(engine), held["sha256"], "the hash the catalog holds")
	status, _ = bao.call(t, "GET "+engineCatalog+"?version="+mountedBefore, nil)
	assert.Equal(t, http.StatusNotFound, status, "the earlier engine's catalog entry")

	require.True(t, harbor.holds(robot), "the robot of the login made before the move still stands")
	bao.must(t, "PUT sys/leases/revoke", map[string]any{"lease_id": lease, "sync": true})
	assert.False(t, harbor.holds(robot), "the robot is deleted once its lease ends")
}

// OpenBao waits ten seconds before it tries a failed revocation again.
func TestToolsImage_ALoginsRobotIsDeletedByALaterTryOnceHarborAnswersAgainAndNoSecretReachesOpenBaosLog(t *testing.T) {
	engine := carriedEngine(t)
	harbor := startRobotHarbor(t)
	harbor.failing = 1
	bao := startOpenBao(t, engine)
	bao.mountEngine(t, components.HarborEngineVersion, engine, harbor, "2s")

	robot, _ := bao.logIn(t)

	require.Eventually(t, func() bool { return !harbor.holds(robot) }, 2*time.Minute, time.Second, "the robot outlives its lease")
	harbor.mu.Lock()
	assert.Equal(t, 1, harbor.failed, "the deletions Harbor failed before")
	harbor.mu.Unlock()
	log := bao.log()
	assert.Contains(t, log, "503", "OpenBao's log names the failed deletion")
	assert.NotContains(t, log, robotsPassword)
	assert.NotContains(t, log, robotSecret)
}
