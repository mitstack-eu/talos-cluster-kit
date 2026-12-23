// The two Jobs around OpenBao's rollout leave the Harbor engine answering on every member once a rebuilt engine rolled.
package scripts_test

import (
	"cmp"
	"context"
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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	registerJob = "mitstack-openbao-engine-register"
	settleJob   = "mitstack-openbao-engine-settle"
	catalogPath = "sys/plugins/catalog/secret/" + components.HarborEngine
	// earlierEngine is the hash of the engine an earlier tools image built at the version the kit still pins.
	earlierEngine = "1111111111111111111111111111111111111111111111111111111111111111"
	// stoppedEngine is what OpenBao answers on the path of an engine it could not start.
	stoppedEngine = `{"errors":["no handler for route \"harbor/config\". route entry found, but backend is nil."]}`
	globalReload  = `POST sys/plugins/reload/backend {"mounts":["harbor/"],"scope":"global"}`
	setupJWT      = "eyJhbGciOiJSUzI1NiJ9.setup-login.signature"
	setupToken    = "s.fake-setup-token-0123456789"
)

// member is one OpenBao member: the hash of the engine file its pod holds, and of the engine it runs, empty while that
// engine is stopped.
type member struct {
	file, running string
	// starting is how many more calls the member answers with 503, as it does until it serves reads.
	starting int
	server   *httptest.Server
}

// store is an OpenBao of three members, the first of them active, that holds the kit's declared policy for the setup role.
type store struct {
	mu sync.Mutex
	// catalog holds the hash each version of the engine is registered under, and mounted the version the engine is
	// mounted at, empty for no mount.
	catalog map[string]string
	mounted string
	members []*member
	granted []grant
	refuses bool
	// changes is each call that changed OpenBao or reloaded an engine.
	changes []string
}

type grant struct {
	Path         string
	Capabilities []string
}

// storeRunning is a store whose members run the engine of hash file, registered under it at the pinned version.
func storeRunning(t *testing.T, file string) *store {
	t.Helper()
	var declared struct {
		Policies []struct {
			Name  string
			Paths []grant
		}
	}
	require.NoError(t, json.Unmarshal([]byte(openbaoinit.Declared()), &declared))
	s := &store{mounted: components.HarborEngineVersion(), catalog: map[string]string{components.HarborEngineVersion(): file}}
	for _, policy := range declared.Policies {
		if policy.Name == openbaoinit.SetupRole {
			s.granted = policy.Paths
		}
	}
	for range components.OpenBaoMembers {
		m := &member{file: file, running: file}
		m.server = httptest.NewTLSServer(s.serve(m))
		t.Cleanup(m.server.Close)
		s.members = append(s.members, m)
	}
	return s
}

// start starts the member's pod anew holding the engine file of that hash, which OpenBao runs only when it is the one
// registered at the mount's version.
func (s *store) start(m *member, file string) {
	m.file, m.running = file, ""
	if s.catalog[s.mounted] == file {
		m.running = file
	}
}

// roll starts each member anew with the pinned engine file, the active member last, as OpenBao's rollout Job does.
func (s *store) roll() {
	for _, m := range slices.Backward(s.members) {
		s.start(m, components.HarborEngineSHA256())
	}
}

func (s *store) running() []string {
	var running []string
	for _, m := range s.members {
		running = append(running, m.running)
	}
	return running
}

func (s *store) allows(method, path string) bool {
	need := cmp.Or(map[string]string{http.MethodGet: "read", http.MethodDelete: "delete"}[method], "update")
	return slices.ContainsFunc(s.granted, func(g grant) bool {
		return testutil.PolicyCovers(g.Path, path) && slices.Contains(g.Capabilities, need)
	})
}

func (s *store) serve(m *member) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		raw, _ := io.ReadAll(r.Body)
		path := strings.TrimPrefix(r.URL.Path, "/v1/")
		help := path == "harbor/config" && r.URL.RawQuery == "help=1"
		var sent struct {
			Role, JWT, SHA256, Version string
			PluginVersion              string `json:"plugin_version"`
		}
		_ = json.Unmarshal(raw, &sent)
		switch {
		case m.starting > 0:
			m.starting--
			testutil.Reply(w, http.StatusServiceUnavailable, `{"errors":["Vault is sealed"]}`)
			return
		case path == "auth/kubernetes/login" && !s.refuses && sent.Role == openbaoinit.SetupRole && sent.JWT == setupJWT:
			testutil.Reply(w, http.StatusOK, fmt.Sprintf(`{"auth":{"client_token":%q}}`, setupToken))
			return
		// OpenBao answers a help request to any valid token, whatever its policies hold.
		case r.Header.Get("X-Vault-Token") != setupToken || !help && !s.allows(r.Method, path):
			testutil.Reply(w, http.StatusForbidden, `{"errors":["permission denied"]}`)
			return
		case help && m.running == "":
			testutil.Reply(w, http.StatusNotFound, stoppedEngine)
			return
		case help:
			testutil.Reply(w, http.StatusOK, `{"help":"Request: config"}`)
			return
		case r.Method == http.MethodGet && path == "sys/mounts":
			mounts := map[string]any{}
			if s.mounted != "" {
				mounts["harbor/"] = map[string]any{"type": components.HarborEngine, "plugin_version": s.mounted, "running_sha256": m.running}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": mounts})
			return
		}
		s.changes = append(s.changes, strings.TrimSpace(r.Method+" "+path+" "+string(raw)))
		switch r.Method + " " + path {
		case "POST " + catalogPath:
			s.catalog[sent.Version] = sent.SHA256
		case "DELETE " + catalogPath:
			delete(s.catalog, r.URL.Query().Get("version"))
		case "POST sys/mounts/harbor/tune":
			s.mounted = sent.PluginVersion
		case "POST sys/plugins/reload/backend":
			s.reload(w, m, string(raw))
			return
		default:
			testutil.Reply(w, http.StatusNotFound, `{"errors":["unsupported path"]}`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

// reload starts the engine again on the member asked, and at a global scope on every other one too, and answers for the
// member asked alone, as OpenBao does.
func (s *store) reload(w http.ResponseWriter, asked *member, body string) {
	for _, m := range s.members {
		if m == asked || strings.Contains(body, `"scope":"global"`) {
			s.start(m, m.file)
		}
	}
	if asked.running == "" {
		testutil.Reply(w, http.StatusBadRequest, `{"errors":["cannot reload plugin on \"harbor/\": checksums did not match"]}`)
		return
	}
	testutil.Reply(w, http.StatusOK, `{"data":{"reload_id":"5d8a1ab3"}}`)
}

func listing() *components.HarborInputs {
	return &components.HarborInputs{Host: "registry.example.com", Pushers: []components.HarborPusher{{Repository: "123456789", Project: "shop"}}}
}

// engineJob is the Job named as OpenBao's component carries it while Harbor lists a repository.
func engineJob(t *testing.T, name string) map[string]any {
	t.Helper()
	set, err := components.HostingServed().RunningHarborEngine(listing(), testutil.ToolsImage)
	require.NoError(t, err)
	files, err := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: "https://github.com/" + testutil.InitRepository,
		Components: []components.Manifest{testutil.Manifest(t, components.OpenBaoName, set.Served)}}.Files(testutil.InitRepository)
	require.NoError(t, err)
	return testutil.Named(t, testutil.Documents(t, files[0].Bytes), "Job", name)
}

// runEngineJob runs the Job's script against the store until a try succeeds or the Job has none left, and returns what
// the last try printed and what all of them changed.
func (s *store) runEngineJob(t *testing.T, name string) (string, []string, error) {
	t.Helper()
	var addresses []string
	for _, m := range s.members {
		addresses = append(addresses, m.server.URL)
	}
	dir := t.TempDir()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.members[0].server.Certificate().Raw})
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ca.crt"), ca, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "jwt"), []byte(setupJWT), 0o600))
	job := engineJob(t, name)
	container := testutil.Field(t, job, "spec", "template", "spec", "containers", "0")
	env := testutil.ContainerEnv(t, container)
	set := map[string]string{
		"MITSTACK_OPENBAO_ADDR":     addresses[0],
		"MITSTACK_OPENBAO_MEMBERS":  strings.Join(addresses, " "),
		"MITSTACK_OPENBAO_CA":       filepath.Join(dir, "ca.crt"),
		"MITSTACK_OPENBAO_JWT_FILE": filepath.Join(dir, "jwt"),
	}
	for variable := range set {
		require.Contains(t, env, variable, "the container names no %s for the test to set", variable)
	}
	maps.Copy(env, set)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// The test touches the store only between Jobs, so taking the lock before and after one hands it over to the members.
	s.mu.Lock()
	s.changes = nil
	s.mu.Unlock()
	var out []byte
	var err error
	for range testutil.Field(t, job, "spec", "backoffLimit").(int) + 1 {
		cmd := exec.CommandContext(ctx, "bash", "-c", testutil.Field(t, container, "command", "2").(string), name)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
		for k, v := range env {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		if out, err = cmd.CombinedOutput(); err == nil {
			break
		}
	}
	require.NoError(t, ctx.Err(), "the script ran past a minute:\n%s", out)
	s.mu.Lock()
	defer s.mu.Unlock()
	return string(out), s.changes, err
}

func pinnedRegistration() string {
	return fmt.Sprintf(`POST %s {"sha256":%q,"command":%q,"version":%q}`, catalogPath, components.HarborEngineSHA256(), components.HarborEngine,
		components.HarborEngineVersion())
}

func everywhere(hash string) []string { return []string{hash, hash, hash} }

func TestEngineJobs_AnEngineRebuiltAtTheSameVersionAnswersOnEachMemberAsItRollsAndNeitherItNorAnUnchangedOneIsReloaded(t *testing.T) {
	pinned := components.HarborEngineSHA256()
	for name, was := range map[string]string{"rebuilt": earlierEngine, "unchanged": pinned} {
		t.Run(name, func(t *testing.T) {
			s := storeRunning(t, was)

			out, changes, err := s.runEngineJob(t, registerJob)
			require.NoError(t, err, out)
			assert.Equal(t, []string{pinnedRegistration()}, changes, "the register Job's changes")
			assert.Equal(t, everywhere(was), s.running(), "the engine each member runs before any member rolls")

			s.roll()
			assert.Equal(t, everywhere(pinned), s.running(), "the engine each member runs once it rolled")

			out, changes, err = s.runEngineJob(t, settleJob)
			require.NoError(t, err, out)
			assert.Equal(t, []string{pinnedRegistration()}, changes, "the settle Job's changes, with no reload")
			for _, m := range s.members {
				assert.Contains(t, out, m.server.URL+" runs the Harbor engine of SHA-256 "+pinned)
			}
		})
	}
}

func TestEngineJobs_ARolloutStoppedAfterItsRegisterJobAndRunAgainStartsNoEngineOnAMismatch(t *testing.T) {
	s := storeRunning(t, earlierEngine)
	for range 2 {
		out, _, err := s.runEngineJob(t, registerJob)
		require.NoError(t, err, out)
		assert.Equal(t, everywhere(earlierEngine), s.running(), "the engines while no member rolled")
	}

	s.roll()

	assert.Equal(t, everywhere(components.HarborEngineSHA256()), s.running(), "the engines once every member rolled")
}

func TestEngineJobs_AnEngineStoppedOnSomeMembersIsStartedAgainOnEachByOneGlobalReload(t *testing.T) {
	pinned := components.HarborEngineSHA256()
	for _, tc := range []struct {
		name    string
		spoil   func(s *store)
		changes []string
	}{
		{"an earlier release's setup Job wrote the earlier hash back before the members started", func(s *store) { s.roll() },
			[]string{pinnedRegistration(), globalReload}},
		{"one standby's engine is stopped and the other serves no read until the Job's next try", func(s *store) {
			s.catalog[s.mounted] = pinned
			s.roll()
			s.members[1].running, s.members[2].starting = "", 2
		}, []string{pinnedRegistration(), globalReload, pinnedRegistration()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := storeRunning(t, earlierEngine)
			tc.spoil(s)

			out, changes, err := s.runEngineJob(t, settleJob)

			require.NoError(t, err, out)
			assert.Equal(t, tc.changes, changes, "the settle Job's changes")
			assert.Equal(t, everywhere(pinned), s.running(), "the engine each member runs")
		})
	}
}

func TestEngineJobs_AnotherEngineVersionIsMovedToThePinnedOneOnEveryMemberOnlyOnceTheyRolled(t *testing.T) {
	pinned := components.HarborEngineSHA256()
	s := storeRunning(t, earlierEngine)
	s.mounted, s.catalog = "v1.4.0", map[string]string{"v1.4.0": earlierEngine}

	out, changes, err := s.runEngineJob(t, registerJob)
	require.NoError(t, err, out)
	assert.Equal(t, []string{pinnedRegistration()}, changes, "the register Job leaves the mount at the version the members still hold")
	s.roll()

	out, _, err = s.runEngineJob(t, settleJob)

	require.NoError(t, err, out)
	assert.Equal(t, components.HarborEngineVersion(), s.mounted, "the version the engine is mounted at")
	assert.Equal(t, everywhere(pinned), s.running(), "the engine each member runs")
}

func TestEngineJobs_TheSettleJobFailsNamingTheMemberThatDoesNotAnswerWithThePinnedEngine(t *testing.T) {
	const silent = "the Harbor engine does not answer on %s\n"
	for _, tc := range []struct {
		name  string
		spoil func(s *store, last *member)
		says  string
	}{
		{"it holds another engine file", func(s *store, last *member) { s.start(last, earlierEngine) }, silent},
		{"it cannot be reached", func(_ *store, last *member) { last.server.Close() }, silent},
		{"it never rolled", func(_ *store, last *member) { last.file, last.running = earlierEngine, earlierEngine },
			"%s runs the Harbor engine of SHA-256 " + earlierEngine + ", not the pinned " + components.HarborEngineSHA256()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := storeRunning(t, components.HarborEngineSHA256())
			tc.spoil(s, s.members[2])

			out, _, err := s.runEngineJob(t, settleJob)

			require.Error(t, err, out)
			assert.Contains(t, out, fmt.Sprintf(tc.says, s.members[2].server.URL))
		})
	}
}

// Only the setup Job mounts the engine, after GitHub's login, so an emptied list finds the login to remove both by.
func TestEngineJobs_AStoreThatMountsNoEngineYetIsLeftAsItIs(t *testing.T) {
	for _, name := range []string{registerJob, settleJob} {
		t.Run(name, func(t *testing.T) {
			s := storeRunning(t, components.HarborEngineSHA256())
			s.mounted = ""

			out, changes, err := s.runEngineJob(t, name)

			require.NoError(t, err, out)
			assert.Empty(t, changes, "what the Job changed")
			assert.Contains(t, out, "OpenBao mounts no Harbor engine")
		})
	}
}

func TestEngineJobs_ARefusedLoginFailsTheJobBeforeItChangesAnything(t *testing.T) {
	s := storeRunning(t, earlierEngine)
	s.refuses = true

	out, changes, err := s.runEngineJob(t, registerJob)

	require.Error(t, err, out)
	assert.Contains(t, out, "OpenBao refused this Job's login through the role "+openbaoinit.SetupRole)
	assert.Empty(t, changes, "what the Job changed")
}

func TestEngineJobs_RunAsTheSetupJobDoesAndReachEachMemberAtTheNameItsCertificateHolds(t *testing.T) {
	manifests, err := components.HostingServed().OpenBaoSetup("sub_000000000000", testutil.InitRepository, testutil.ToolsImage, listing())
	require.NoError(t, err)
	setup := testutil.Field(t, testutil.Named(t, testutil.Documents(t, manifests[0].Bytes), "CronJob", components.OpenBaoSetupName),
		"spec", "jobTemplate", "spec", "template")
	setupContainer := testutil.Field(t, setup, "spec", "containers", "0")
	for _, name := range []string{registerJob, settleJob} {
		t.Run(name, func(t *testing.T) {
			job := engineJob(t, name)
			pod := testutil.Field(t, job, "spec", "template")
			container := testutil.Field(t, pod, "spec", "containers", "0")
			env := testutil.ContainerEnv(t, container)

			assert.Equal(t, openbaoinit.DeployKeyNamespace, testutil.Field(t, job, "metadata", "namespace"))
			assert.Equal(t, testutil.Field(t, setup, "metadata", "labels"), testutil.Field(t, pod, "metadata", "labels"), "the labels the network policies select")
			for _, field := range []string{"serviceAccountName", "automountServiceAccountToken", "affinity", "securityContext", "restartPolicy"} {
				assert.Equal(t, testutil.Field(t, setup, "spec", field), testutil.Field(t, pod, "spec", field), field)
			}
			for _, field := range []string{"image", "securityContext", "resources"} {
				assert.Equal(t, testutil.Field(t, setupContainer, field), testutil.Field(t, container, field), field)
			}
			assert.Subset(t, testutil.Field(t, setup, "spec", "volumes"), testutil.Field(t, pod, "spec", "volumes"))
			assert.Subset(t, testutil.Field(t, setupContainer, "volumeMounts"), testutil.Field(t, container, "volumeMounts"))
			assert.Equal(t, components.OpenBaoActiveAddress, env["MITSTACK_OPENBAO_ADDR"])
			assert.Equal(t, "https://openbao-0.openbao-internal.openbao.svc:8200 https://openbao-1.openbao-internal.openbao.svc:8200 "+
				"https://openbao-2.openbao-internal.openbao.svc:8200", env["MITSTACK_OPENBAO_MEMBERS"])
		})
	}
}
