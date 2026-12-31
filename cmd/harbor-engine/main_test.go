// The engine checks the Harbor account it is given, makes one robot for each login, and deletes it once the login ends.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/openbao/openbao/sdk/v2/helper/consts"
	"github.com/openbao/openbao/sdk/v2/logical"
	"github.com/openbao/openbao/sdk/v2/plugin/pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	account         = "robot$mitstack-engine-0123"
	accountPassword = "account-password-7f3a"
	robotSecret     = "robot-secret-91c2"
	loginRole       = "github-123456789"
	// list is the call the engine checks an account by.
	list = "GET /api/v2.0/robots?page_size=1"
)

// proxied counts the requests that reached the proxy the environment names, which Go reads once for a whole process.
var proxied atomic.Int32

func TestMain(m *testing.M) {
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxied.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	_ = os.Setenv("HTTP_PROXY", proxy.URL)
	os.Exit(m.Run())
}

// harbor stands in for Harbor's robot API as its v2.15.4 answers.
type harbor struct {
	*httptest.Server
	mu     sync.Mutex
	robots map[int64]string
	last   int64
	calls  []string
	bodies []string
	// instead answers a request in Harbor's place, and returns false for one it leaves to Harbor.
	instead func(w http.ResponseWriter, r *http.Request) bool
}

func newHarbor(t *testing.T) *harbor {
	t.Helper()
	h := &harbor{robots: map[int64]string{}, last: 41}
	h.Server = httptest.NewServer(h)
	t.Cleanup(h.Close)
	return h
}

func (h *harbor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	h.calls, h.bodies = append(h.calls, r.Method+" "+r.URL.RequestURI()), append(h.bodies, string(body))
	if h.instead != nil && h.instead(w, r) {
		return
	}
	user, password, _ := r.BasicAuth()
	id, _ := strconv.ParseInt(strings.TrimPrefix(r.URL.Path, "/api/v2.0/robots/"), 10, 64)
	var sent struct {
		Name        string
		Permissions []struct{ Namespace string }
	}
	_ = json.Unmarshal(body, &sent)
	switch {
	case user != account || password != accountPassword:
		refuse(w, http.StatusUnauthorized, "UNAUTHORIZED")
	case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/robots":
		reply(w, http.StatusOK, `[{"id":1,"name":"robot$mitstack-engine-0123"}]`)
	case r.Method == http.MethodPost && sent.Permissions[0].Namespace != "shop":
		refuse(w, http.StatusForbidden, "FORBIDDEN")
	case r.Method == http.MethodPost:
		h.last++
		h.robots[h.last] = "robot$shop+" + sent.Name
		reply(w, http.StatusCreated, fmt.Sprintf(`{"id":%d,"name":%q,"secret":%q,"expires_at":1893456000}`, h.last, h.robots[h.last], robotSecret))
	case r.Method == http.MethodDelete && h.robots[id] != "":
		delete(h.robots, id)
		w.WriteHeader(http.StatusOK)
	default:
		refuse(w, http.StatusNotFound, "NOT_FOUND")
	}
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// refuse answers in Harbor's error form with both secrets in the message, which the engine must not repeat.
func refuse(w http.ResponseWriter, status int, code string) {
	reply(w, status, fmt.Sprintf(`{"errors":[{"code":%q,"message":"refused %s %s"}]}`, code, accountPassword, robotSecret))
}

func answering(status int, body string) func(http.ResponseWriter, *http.Request) bool {
	return func(w http.ResponseWriter, _ *http.Request) bool {
		reply(w, status, body)
		return true
	}
}

func refusing(status int, code string) func(http.ResponseWriter, *http.Request) bool {
	return func(w http.ResponseWriter, _ *http.Request) bool {
		refuse(w, status, code)
		return true
	}
}

func hanging(_ http.ResponseWriter, r *http.Request) bool {
	<-r.Context().Done()
	return true
}

func (h *harbor) since(n int) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string{}, h.calls[n:]...)
}

func (h *harbor) answerWith(instead func(http.ResponseWriter, *http.Request) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.instead = instead
}

func (h *harbor) held() map[int64]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	held := map[int64]string{}
	for id, name := range h.robots {
		held[id] = name
	}
	return held
}

// engine is the engine over a store of its own, with every line it logged and every error it answered.
type engine struct {
	logical.Backend
	store logical.Storage
	said  *bytes.Buffer
}

func newEngine(t *testing.T, timeout time.Duration) *engine {
	t.Helper()
	e := &engine{store: &logical.InmemStorage{}, said: &bytes.Buffer{}}
	config := &logical.BackendConfig{StorageView: e.store, System: logical.TestSystemView(),
		Logger: hclog.New(&hclog.LoggerOptions{Output: e.said, Level: hclog.Trace})}
	backend, err := factory(timeout)(context.Background(), config)
	require.NoError(t, err)
	e.Backend = backend
	return e
}

// ask sends the engine a request and returns OpenBao's status for the answer beside it.
func (e *engine) ask(operation logical.Operation, path string, data map[string]any) (*logical.Response, int) {
	return e.handle(&logical.Request{Operation: operation, Path: path, Data: data, Storage: e.store})
}

func (e *engine) handle(request *logical.Request) (*logical.Response, int) {
	response, err := e.HandleRequest(context.Background(), request)
	status, err := logical.RespondErrorCommon(request, response, err)
	if err != nil {
		fmt.Fprintln(e.said, err)
	}
	if status == 0 {
		status = http.StatusOK
	}
	return response, status
}

// revoke ends a login with the lease as OpenBao's connection to an engine hands it over, where each number is a float.
func (e *engine) revoke(t *testing.T, internal map[string]any) error {
	t.Helper()
	sent, err := pb.LogicalSecretToProtoSecret(&logical.Secret{InternalData: internal})
	require.NoError(t, err)
	lease, err := pb.ProtoSecretToLogicalSecret(sent)
	require.NoError(t, err)
	response, err := e.HandleRequest(context.Background(), &logical.Request{Operation: logical.RevokeOperation, Storage: e.store, Secret: lease})
	if err == nil && response.IsError() {
		err = response.Error()
	}
	if err != nil {
		fmt.Fprintln(e.said, err)
	}
	return err
}

func (e *engine) stored(t *testing.T, key string) string {
	t.Helper()
	entry, err := e.store.Get(context.Background(), key)
	require.NoError(t, err)
	if entry == nil {
		return ""
	}
	return string(entry.Value)
}

// serving is an engine that holds Harbor's account and a role of the project shop.
func serving(t *testing.T, h *harbor) *engine {
	t.Helper()
	e := newEngine(t, 5*time.Second)
	_, status := e.ask(logical.UpdateOperation, "config", map[string]any{"url": h.URL, "username": account, "password": accountPassword})
	require.Equal(t, http.StatusOK, status, "writing the account: %s", e.said)
	_, status = e.ask(logical.UpdateOperation, "roles/"+loginRole, shopRole(nil))
	require.Equal(t, http.StatusOK, status, "writing the role: %s", e.said)
	return e
}

// shopRole is the role the setup Job writes, with the fields in changed in place of its own.
func shopRole(changed map[string]any) map[string]any {
	role := map[string]any{"project": "shop", "push": true, "ttl": "10m", "max_ttl": "10m"}
	for field, value := range changed {
		role[field] = value
	}
	return role
}

func (e *engine) logIn(t *testing.T) *logical.Response {
	t.Helper()
	login, status := e.ask(logical.ReadOperation, "creds/"+loginRole, nil)
	require.Equal(t, http.StatusOK, status, "the login: %s", e.said)
	return login
}

func TestConfig_HoldingNoAccountAnswers404WithNoError(t *testing.T) {
	e := newEngine(t, time.Second)

	answer, status := e.ask(logical.ReadOperation, "config", nil)

	assert.Equal(t, http.StatusNotFound, status)
	assert.Nil(t, answer, "an answer would carry an error or a warning")
	assert.Empty(t, e.said.String(), "what the engine said")
}

func TestConfig_AnAccountHarborTakesIsReadBackWithoutItsPassword(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)

	answer, status := e.ask(logical.ReadOperation, "config", nil)

	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, map[string]any{"url": h.URL, "username": account}, answer.Data)
	assert.Equal(t, []string{list}, h.since(0), "the calls Harbor got")
}

func TestConfig_AWriteNamingTheAccountAloneKeepsItsAddressAndPasswordAndAsksHarborAgain(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)
	held, asked := e.stored(t, "config"), len(h.since(0))

	_, status := e.ask(logical.UpdateOperation, "config", map[string]any{"username": account})

	assert.Equal(t, http.StatusOK, status, e.said)
	assert.Equal(t, []string{list}, h.since(asked), "the calls Harbor got")
	assert.JSONEq(t, held, e.stored(t, "config"))
}

func TestConfig_AnAccountHarborDoesNotConfirmIsNotStoredAndTheOneHeldStillLogsIn(t *testing.T) {
	redirected := newHarbor(t)
	for _, tc := range []struct {
		name    string
		instead func(http.ResponseWriter, *http.Request) bool
		status  int
		says    string
	}{
		{"Harbor refuses the password", nil, http.StatusBadRequest, "401 UNAUTHORIZED"},
		{"Harbor refuses the account the list of robots", refusing(http.StatusForbidden, "FORBIDDEN"), http.StatusBadRequest, "403 FORBIDDEN"},
		{"Harbor fails", refusing(http.StatusInternalServerError, "UNKNOWN"), http.StatusInternalServerError, "500 UNKNOWN"},
		{"a proxy answers that Harbor is down", answering(http.StatusServiceUnavailable, "no healthy upstream"), http.StatusInternalServerError, "503"},
		{"a proxy denies the call", answering(http.StatusForbidden, "RBAC: access denied"), http.StatusInternalServerError, "403"},
		{"another program answers", answering(http.StatusOK, "<html>Welcome</html>"), http.StatusInternalServerError, "no list of robots"},
		{"Harbor does not answer in time", hanging, http.StatusInternalServerError, "deadline exceeded"},
		{"the answer sends the engine to another host", func(w http.ResponseWriter, r *http.Request) bool {
			http.Redirect(w, r, redirected.URL+r.URL.RequestURI(), http.StatusTemporaryRedirect)
			return true
		}, http.StatusInternalServerError, "307"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarbor(t)
			e := serving(t, h)
			held := e.stored(t, "config")
			impatient := newEngine(t, 100*time.Millisecond)
			impatient.store, impatient.said = e.store, e.said
			h.answerWith(tc.instead)

			_, status := impatient.ask(logical.UpdateOperation, "config", map[string]any{"username": "robot$other", "password": "another"})

			assert.Equal(t, tc.status, status)
			assert.Contains(t, e.said.String(), tc.says)
			assert.Equal(t, held, e.stored(t, "config"), "the account held")
			h.answerWith(nil)
			e.logIn(t)
		})
	}
	assert.Empty(t, redirected.since(0), "the calls that reached the host of the redirect")
}

func TestConfig_AHarborThatIsNotThereIsAServerErrorAndNothingIsStored(t *testing.T) {
	h := newHarbor(t)
	h.Close()
	e := newEngine(t, time.Second)

	_, status := e.ask(logical.UpdateOperation, "config", map[string]any{"url": h.URL, "username": account, "password": accountPassword})

	assert.Equal(t, http.StatusInternalServerError, status)
	assert.Contains(t, e.said.String(), "connection refused")
	assert.Empty(t, e.stored(t, "config"))
}

func TestConfig_ACertificateNoTrustedAuthoritySignedIsRefusedBeforeThePasswordIsSent(t *testing.T) {
	h := newHarbor(t)
	untrusted := httptest.NewUnstartedServer(h)
	untrusted.Config.ErrorLog = hclog.NewNullLogger().StandardLogger(nil)
	untrusted.StartTLS()
	defer untrusted.Close()
	e := newEngine(t, 5*time.Second)

	_, status := e.ask(logical.UpdateOperation, "config", map[string]any{"url": untrusted.URL, "username": account, "password": accountPassword})

	assert.Equal(t, http.StatusInternalServerError, status)
	assert.Contains(t, e.said.String(), "certificate signed by unknown authority")
	assert.Empty(t, h.since(0), "the calls that reached the host")
	assert.Empty(t, e.stored(t, "config"))
}

func TestConfig_TheProxyTheEnvironmentNamesGetsNoRequest(t *testing.T) {
	e := newEngine(t, 5*time.Second)

	_, status := e.ask(logical.UpdateOperation, "config", map[string]any{"url": "http://harbor.invalid", "username": account, "password": accountPassword})

	assert.Equal(t, http.StatusInternalServerError, status)
	assert.Zero(t, proxied.Load(), "the requests that reached the proxy")
}

func TestConfig_AMalformedOrIncompleteAccountIsRefusedBeforeHarborIsAsked(t *testing.T) {
	complete := func(url string) map[string]any {
		return map[string]any{"url": url, "username": account, "password": accountPassword}
	}
	for _, tc := range []struct {
		name  string
		holds bool
		sent  map[string]any
	}{
		{name: "no address", sent: map[string]any{"username": account, "password": accountPassword}},
		{name: "no username", sent: map[string]any{"url": "http://harbor.example.com", "password": accountPassword}},
		{name: "no password while none is held", sent: map[string]any{"url": "http://harbor.example.com", "username": account}},
		{name: "another address without a password, which would send it the one held", holds: true,
			sent: map[string]any{"url": "http://harbor.example.com", "username": account}},
		{name: "an address with no scheme", sent: complete("harbor.example.com")},
		{name: "an address of another scheme", sent: complete("ftp://harbor.example.com")},
		{name: "an address with no host", sent: complete("http://")},
		{name: "an address with a password in it", sent: complete("http://admin:secret@harbor.example.com")},
		{name: "an address with a path", sent: complete("http://harbor.example.com/other")},
		{name: "an address with a query", sent: complete("http://harbor.example.com?x=1")},
		{name: "an address with a fragment", sent: complete("http://harbor.example.com#x")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarbor(t)
			e := newEngine(t, time.Second)
			if tc.holds {
				e = serving(t, h)
			}
			held, asked := e.stored(t, "config"), len(h.since(0))

			_, status := e.ask(logical.UpdateOperation, "config", tc.sent)

			assert.Equal(t, http.StatusBadRequest, status, e.said)
			assert.Equal(t, held, e.stored(t, "config"), "the account held")
			assert.Empty(t, h.since(asked), "the calls Harbor got")
		})
	}
}

func TestRoles_AMalformedRoleIsRefusedAndTheOneHeldStays(t *testing.T) {
	for name, changed := range map[string]map[string]any{
		"no project":                             {"project": ""},
		"a project no Harbor project is named":   {"project": "Shop/../other"},
		"no lifetime":                            {"ttl": "0s"},
		"a lifetime above its limit":             {"ttl": "20m"},
		"a limit above a day":                    {"max_ttl": "25h"},
		"a lifetime that is no length of time":   {"ttl": "soon"},
		"a limit that is shorter than no length": {"max_ttl": "-1m"},
	} {
		t.Run(name, func(t *testing.T) {
			e := serving(t, newHarbor(t))
			held := e.stored(t, "role/"+loginRole)

			_, status := e.ask(logical.UpdateOperation, "roles/"+loginRole, shopRole(changed))

			assert.Equal(t, http.StatusBadRequest, status, e.said)
			assert.Equal(t, held, e.stored(t, "role/"+loginRole))
		})
	}
}

func TestRoles_ADeletedRoleLogsNobodyInAndAnotherStillDoes(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)
	_, status := e.ask(logical.UpdateOperation, "roles/github-2", shopRole(nil))
	require.Equal(t, http.StatusOK, status, e.said)

	_, status = e.ask(logical.DeleteOperation, "roles/github-2", nil)

	require.Equal(t, http.StatusOK, status, e.said)
	_, status = e.ask(logical.ReadOperation, "creds/github-2", nil)
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Empty(t, h.held(), "Harbor's robots after the refused login")
	e.logIn(t)
}

// After two days Harbor lets in no robot whose answer or lease was lost, and the longest lease ends sooner.
func TestCreds_ALoginMakesOneRobotThatPullsAndPushesInItsProjectAloneAndExpiresInHarborAfterTwoDays(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)

	login := e.logIn(t)

	robots := h.held()
	require.Len(t, robots, 1, "Harbor's robots")
	assert.Equal(t, map[string]any{"name": robots[42], "secret": robotSecret}, login.Data)
	assert.Equal(t, 10*time.Minute, login.Secret.TTL)
	assert.Equal(t, 10*time.Minute, login.Secret.MaxTTL)
	assert.False(t, login.Secret.Renewable, "a build gets a new login and renews none")
	require.Equal(t, "POST /api/v2.0/robots", h.since(1)[0])
	var sent map[string]any
	require.NoError(t, json.Unmarshal([]byte(h.bodies[1]), &sent))
	assert.Regexp(t, `^openbao-github-123456789-[0-9a-f]{16}$`, sent["name"])
	delete(sent, "name")
	delete(sent, "description")
	assert.Equal(t, map[string]any{"level": "project", "duration": 2.0, "disable": false, "permissions": []any{map[string]any{"kind": "project",
		"namespace": "shop", "access": []any{map[string]any{"resource": "repository", "action": "pull"},
			map[string]any{"resource": "repository", "action": "push"}}}}}, sent)
}

func TestCreds_ALoginOfARoleWithoutPushMayPullAlone(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)
	_, status := e.ask(logical.UpdateOperation, "roles/"+loginRole, shopRole(map[string]any{"push": false}))
	require.Equal(t, http.StatusOK, status, e.said)

	e.logIn(t)

	sent := h.bodies[len(h.bodies)-1]
	assert.Contains(t, sent, `"action":"pull"`)
	assert.NotContains(t, sent, `"action":"push"`)
}

// A standby can store no lease, so a robot it made itself would outlive its login.
func TestCreds_AStandbyLeavesTheLoginToTheActiveMemberAndMakesNoRobot(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)
	view := logical.TestSystemView()
	view.ReplicationStateVal = consts.ReplicationPerformanceStandby
	standby, err := factory(time.Second)(context.Background(), &logical.BackendConfig{StorageView: e.store, System: view})
	require.NoError(t, err)

	_, err = standby.HandleRequest(context.Background(), &logical.Request{Operation: logical.ReadOperation, Path: "creds/" + loginRole, Storage: e.store})

	require.ErrorIs(t, err, logical.ErrReadOnly, "the answer that has OpenBao pass the request on")
	assert.Empty(t, h.held(), "Harbor's robots")
}

func TestCreds_TwoLoginsOfOneRoleGetARobotEach(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)

	first, second := e.logIn(t), e.logIn(t)

	assert.NotEqual(t, first.Data["name"], second.Data["name"])
	assert.Len(t, h.held(), 2, "Harbor's robots")
}

func TestCreds_ALoginOfAnEngineThatHoldsNoAccountIsRefusedWithTheReasonAndAsksNoHarbor(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)
	require.NoError(t, e.store.Delete(context.Background(), "config"))
	asked := len(h.since(0))

	login, status := e.ask(logical.ReadOperation, "creds/"+loginRole, nil)

	assert.Equal(t, http.StatusBadRequest, status)
	assert.Contains(t, login.Error().Error(), "holds no Harbor account")
	assert.Empty(t, h.since(asked), "the calls Harbor got")
}

func TestCreds_ALoginHarborDoesNotCompleteIsRefusedWithHarborsStatusAndLeavesNoRobot(t *testing.T) {
	created := func(body string) func(http.ResponseWriter, *http.Request) bool {
		return func(w http.ResponseWriter, r *http.Request) bool {
			if r.Method == http.MethodPost {
				reply(w, http.StatusCreated, body)
			}
			return r.Method == http.MethodPost
		}
	}
	for _, tc := range []struct {
		name    string
		project string
		instead func(http.ResponseWriter, *http.Request) bool
		says    string
		deletes bool
	}{
		{name: "the account may not use the project", project: "other", says: "403 FORBIDDEN"},
		{name: "Harbor fails", project: "shop", instead: refusing(http.StatusInternalServerError, "UNKNOWN"), says: "500 UNKNOWN"},
		{name: "the answer holds no secret", project: "shop", instead: created(`{"id":42,"name":"robot$shop+x"}`), says: "no name or secret", deletes: true},
		{name: "the answer holds no name", project: "shop", instead: created(`{"id":42,"secret":"` + robotSecret + `"}`), says: "no name or secret", deletes: true},
		{name: "the answer is cut short", project: "shop", instead: created(`{"id":42,"name":"rob`), says: "no robot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarbor(t)
			e := serving(t, h)
			_, status := e.ask(logical.UpdateOperation, "roles/"+loginRole, shopRole(map[string]any{"project": tc.project}))
			require.Equal(t, http.StatusOK, status, e.said)
			h.answerWith(tc.instead)

			login, status := e.ask(logical.ReadOperation, "creds/"+loginRole, nil)

			assert.Equal(t, http.StatusInternalServerError, status)
			assert.Nil(t, login, "a login would open a lease")
			assert.Contains(t, e.said.String(), tc.says)
			assert.Equal(t, tc.deletes, h.since(0)[len(h.since(0))-1] == "DELETE /api/v2.0/robots/42", "the engine deletes the robot it cannot hand out")
		})
	}
}

func TestRevoke_DeletesTheLoginsRobotAndCountsOneHarborNoLongerHoldsAsDeleted(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)
	ended, other := e.logIn(t), e.logIn(t)

	for _, state := range []string{"while Harbor holds the robot", "once it is gone"} {
		require.NoError(t, e.revoke(t, ended.Secret.InternalData), state)

		assert.Equal(t, map[int64]string{43: other.Data["name"].(string)}, h.held(), "Harbor's robots after a revoke %s", state)
	}
}

// OpenBao tries a failed revoke again, but gives up at once on an error of one of its own final kinds.
func TestRevoke_ARobotHarborDoesNotConfirmDeletedStaysOwedAndALaterTryDeletesIt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		instead func(http.ResponseWriter, *http.Request) bool
		says    string
	}{
		{"Harbor fails", refusing(http.StatusInternalServerError, "UNKNOWN"), "500 UNKNOWN"},
		{"Harbor refuses the account", refusing(http.StatusUnauthorized, "UNAUTHORIZED"), "401 UNAUTHORIZED"},
		{"a proxy answers 404 in Harbor's place", answering(http.StatusNotFound, "404 page not found"), "404"},
		{"Harbor does not answer in time", hanging, "deadline exceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarbor(t)
			e := serving(t, h)
			login := e.logIn(t)
			impatient := newEngine(t, 100*time.Millisecond)
			impatient.store, impatient.said = e.store, e.said
			h.answerWith(tc.instead)

			err := impatient.revoke(t, login.Secret.InternalData)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.says)
			for _, final := range []error{logical.ErrUnrecoverable, logical.ErrUnsupportedOperation, logical.ErrUnsupportedPath, logical.ErrInvalidRequest} {
				assert.False(t, errors.Is(err, final) || strings.Contains(err.Error(), final.Error()), "%v is final to OpenBao", err)
			}
			assert.Len(t, h.held(), 1, "Harbor's robots")
			h.answerWith(nil)
			require.NoError(t, e.revoke(t, login.Secret.InternalData))
			assert.Empty(t, h.held(), "Harbor's robots once a later try succeeded")
		})
	}
}

func TestRevoke_WithoutAnAccountOrARobotIDFailsRatherThanCountingAsDone(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)
	login := e.logIn(t)

	for name, id := range map[string]any{"no id": nil, "an id that is no number": "robot", "an id Harbor gives no robot": 0} {
		require.Error(t, e.revoke(t, map[string]any{"secret_type": "harbor_robot", "id": id}), name)
	}
	require.NoError(t, e.store.Delete(context.Background(), "config"))
	require.Error(t, e.revoke(t, login.Secret.InternalData), "no account")

	assert.Len(t, h.held(), 1, "Harbor's robots")
}

// A cluster's store holds what an earlier release's engine wrote, in this form.
func TestEngine_TakesOverTheAccountTheRolesAndTheOpenLoginsOfAnEarlierReleasesEngine(t *testing.T) {
	h := newHarbor(t)
	h.robots[1_234_567] = "robot$shop+vault-github-123456789-1"
	e := newEngine(t, 5*time.Second)
	for key, value := range map[string]string{
		"config":            fmt.Sprintf(`{"url":%q,"username":%q,"password":%q,"insecure_tls":false}`, h.URL, account, accountPassword),
		"role/" + loginRole: `{"project":"shop","push":true,"delete":false,"ttl":600000000000,"max_ttl":600000000000}`,
	} {
		require.NoError(t, e.store.Put(context.Background(), &logical.StorageEntry{Key: key, Value: []byte(value)}))
	}

	_, status := e.ask(logical.UpdateOperation, "config", map[string]any{"username": account})
	assert.Equal(t, http.StatusOK, status, "the account Job's check: %s", e.said)
	login := e.logIn(t)
	require.NoError(t, e.revoke(t, map[string]any{"secret_type": "harbor_robot", "id": 1_234_567, "name": "robot$shop+vault-github-123456789-1"}))

	assert.Equal(t, 10*time.Minute, login.Secret.TTL)
	assert.Equal(t, map[int64]string{42: login.Data["name"].(string)}, h.held(), "Harbor's robots once the earlier login ended")
}

func TestEngine_NoSecretReachesALogLineOrAnErrorAndTheAccountAndRolesAreSealed(t *testing.T) {
	h := newHarbor(t)
	e := serving(t, h)
	login := e.logIn(t)

	h.answerWith(refusing(http.StatusInternalServerError, accountPassword))
	_, checked := e.ask(logical.UpdateOperation, "config", map[string]any{"username": account})
	_, loggedIn := e.ask(logical.ReadOperation, "creds/"+loginRole, nil)
	revoked := e.revoke(t, login.Secret.InternalData)

	assert.Equal(t, []int{http.StatusInternalServerError, http.StatusInternalServerError}, []int{checked, loggedIn})
	require.Error(t, revoked)
	for _, secret := range []string{accountPassword, robotSecret} {
		assert.NotContains(t, e.said.String(), secret)
		assert.NotContains(t, fmt.Sprint(login.Secret.InternalData), secret, "the lease")
	}
	assert.Equal(t, []string{"config", "role/*"}, e.SpecialPaths().SealWrapStorage)
}
