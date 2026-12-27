package clusterrepo_test

// A fake GitHub answering the repository, topics, contents, branch and commit calls a cluster repository's handling makes.

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/mitstack-eu/block-kit/capabilities/github/ghapi"
	"github.com/mitstack-eu/block-kit/capabilities/github/landing"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
)

const (
	testBlock = "hcloud-talos-cluster"
	testSub   = "sub_Ab12"
	testOwner = "acme"
	testApp   = "shop"
	testRepo  = "acme/shop-cluster"
	movedRepo = "acme/moved"
	testToken = "gh-test-token"
)

type fakeAnswer struct {
	status int
	body   string
}

type seededFile struct {
	content, message string
}

type fakeGitHub struct {
	t      *testing.T
	server *httptest.Server

	mu sync.Mutex
	// repos holds each repository's topics by full name.
	repos map[string][]string
	// files holds each file by "owner/name/path".
	files map[string]seededFile
	// description and commits are the repository's own, the commits by message and oldest first.
	description string
	commits     []string
	// renamedTo is the repository's name now, when it differs from the one it is asked for by.
	renamedTo string
	// beforeCall, when set, runs before each call is answered, with the fake's lock held.
	beforeCall func(call string)
	// createdTopics are the topics GitHub gives a repository it creates.
	createdTopics []string
	// answers override the answer to "METHOD /path".
	answers  map[string]fakeAnswer
	calls    []string
	bodies   map[string]map[string]any
	headers  map[string]http.Header
	bases    []string
	clientOf string
}

func newFakeGitHub(t *testing.T) *fakeGitHub {
	t.Helper()
	gh := &fakeGitHub{
		t:       t,
		repos:   map[string][]string{},
		files:   map[string]seededFile{},
		answers: map[string]fakeAnswer{},
		bodies:  map[string]map[string]any{},
		headers: map[string]http.Header{},
	}
	gh.server = gh.listen(t)
	return gh
}

func (gh *fakeGitHub) locked() (unlock func()) {
	gh.mu.Lock()
	return gh.mu.Unlock
}

func (gh *fakeGitHub) listen(t *testing.T) *httptest.Server {
	server := httptest.NewServer(http.HandlerFunc(gh.serve))
	t.Cleanup(server.Close)
	return server
}

// instance is the access of one operator instance, at an address of its own since ghapi paces writes by address, sending through transport.
func (gh *fakeGitHub) instance(t *testing.T, transport http.RoundTripper) *clusterrepo.Access {
	t.Helper()
	server := gh.listen(t)
	a, err := clusterrepo.Dial(desired(), testBlock, testApp, func(_, token string) *ghapi.Client {
		return ghapi.NewClient(server.URL, token, &http.Client{Transport: transport})
	})
	require.NoError(t, err)
	return a
}

// client stands in for ghapi.NewClient, recording the base Dial resolved and pointing the client at the fake.
func (gh *fakeGitHub) client(base, token string) *ghapi.Client {
	defer gh.locked()()
	gh.bases = append(gh.bases, base)
	gh.clientOf = token
	return ghapi.NewClient(gh.server.URL, token, gh.server.Client())
}

func (gh *fakeGitHub) dial(d contract.Desired, appName string) (*clusterrepo.Access, error) {
	return clusterrepo.Dial(d, testBlock, appName, gh.client)
}

func (gh *fakeGitHub) access(t *testing.T) *clusterrepo.Access {
	t.Helper()
	a, err := gh.dial(desired(), testApp)
	require.NoError(t, err)
	return a
}

func (gh *fakeGitHub) serve(w http.ResponseWriter, r *http.Request) {
	defer gh.locked()()
	call := r.Method + " " + r.URL.Path
	gh.calls = append(gh.calls, call)
	gh.headers[call] = r.Header.Clone()
	if raw, _ := io.ReadAll(r.Body); len(raw) > 0 {
		var body map[string]any
		require.NoError(gh.t, json.Unmarshal(raw, &body), "the body of %s is JSON", call)
		gh.bodies[call] = body
	}
	if gh.beforeCall != nil {
		gh.beforeCall(call)
	}
	if a, ok := gh.answers[call]; ok {
		w.WriteHeader(a.status)
		_, _ = io.WriteString(w, a.body)
		return
	}
	gh.answer(w, r)
}

func (gh *fakeGitHub) answer(w http.ResponseWriter, r *http.Request) {
	path := strings.Replace(r.URL.Path, "/repos/"+movedRepo, "/repos/"+testRepo, 1)
	switch {
	case r.Method == http.MethodPost && path == "/orgs/"+testOwner+"/repos":
		gh.create(w, gh.bodies[r.Method+" "+path])
	case strings.HasPrefix(path, "/repos/"+testRepo+"/contents/"):
		gh.serveContents(w, r, strings.TrimPrefix(path, "/repos/"))
	case path == "/repos/"+testRepo+"/topics":
		gh.serveTopics(w, r)
	case path == "/repos/"+testRepo+"/branches":
		_, _ = io.WriteString(w, `[{"name":"main"}]`)
	case path == "/repos/"+testRepo+"/commits":
		gh.serveCommits(w)
	case path == "/repos/"+testRepo:
		gh.serveRepo(w, r)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

const firstCommit = "Initial commit"

// create refuses a name that is taken, as GitHub does, and gives a new repository the name a renamed one had.
func (gh *fakeGitHub) create(w http.ResponseWriter, body map[string]any) {
	name := testOwner + "/" + body["name"].(string)
	if _, taken := gh.repos[name]; taken && gh.renamedTo == "" {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = io.WriteString(w, `{"message":"Repository creation failed.","errors":[{"message":"name already exists on this account"}]}`)
		return
	}
	gh.repos[name] = append([]string(nil), gh.createdTopics...)
	gh.description, _ = body["description"].(string)
	gh.commits, gh.renamedTo = []string{firstCommit}, ""
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]string{"full_name": name})
}

// serveCommits signs the first commit alone, which GitHub writes itself.
func (gh *fakeGitHub) serveCommits(w http.ResponseWriter) {
	listed := []map[string]any{}
	for _, message := range slices.Backward(gh.commits) {
		email := "person@example.com"
		if message == firstCommit {
			email = "noreply@github.com"
		}
		listed = append(listed, map[string]any{"commit": map[string]any{
			"message": message, "committer": map[string]string{"email": email}, "verification": map[string]any{"verified": message == firstCommit},
		}})
	}
	_ = json.NewEncoder(w).Encode(listed)
}

func (gh *fakeGitHub) serveRepo(w http.ResponseWriter, r *http.Request) {
	_, exists := gh.repos[testRepo]
	switch {
	case !exists:
		w.WriteHeader(http.StatusNotFound)
	case r.Method == http.MethodDelete:
		delete(gh.repos, testRepo)
		w.WriteHeader(http.StatusNoContent)
	default:
		_ = json.NewEncoder(w).Encode(map[string]string{"full_name": cmp.Or(gh.renamedTo, testRepo), "default_branch": "main", "description": gh.description})
	}
}

func (gh *fakeGitHub) serveTopics(w http.ResponseWriter, r *http.Request) {
	if _, exists := gh.repos[testRepo]; !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if r.Method == http.MethodPut {
		var names []string
		for _, n := range gh.bodies[r.Method+" "+r.URL.Path]["names"].([]any) {
			names = append(names, n.(string))
		}
		gh.repos[testRepo] = names
	}
	_ = json.NewEncoder(w).Encode(map[string][]string{"names": append([]string{}, gh.repos[testRepo]...)})
}

// serveContents refuses a write over an existing file, or a delete, that does not name the file's sha, as GitHub does.
func (gh *fakeGitHub) serveContents(w http.ResponseWriter, r *http.Request, file string) {
	path := strings.Replace(file, "/contents/", "/", 1)
	held, holds := gh.files[path]
	body := gh.bodies[r.Method+" "+r.URL.Path]
	switch {
	case r.Method == http.MethodGet && holds:
		_ = json.NewEncoder(w).Encode(map[string]string{"type": "file", "sha": landing.BlobHash([]byte(held.content))})
	case r.Method == http.MethodGet, r.Method == http.MethodDelete && !holds:
		w.WriteHeader(http.StatusNotFound)
	case holds && body["sha"] != landing.BlobHash([]byte(held.content)):
		w.WriteHeader(http.StatusConflict)
	case r.Method == http.MethodDelete:
		delete(gh.files, path)
		gh.commits = append(gh.commits, body["message"].(string))
	default:
		content, err := base64.StdEncoding.DecodeString(body["content"].(string))
		require.NoError(gh.t, err, "the content of %s is base64", path)
		gh.files[path] = seededFile{content: string(content), message: body["message"].(string)}
		gh.commits = append(gh.commits, body["message"].(string))
		w.WriteHeader(http.StatusCreated)
	}
}

// holdRepo holds a repository a person made, which has a commit and no description.
func (gh *fakeGitHub) holdRepo(topics ...string) {
	defer gh.locked()()
	gh.repos[testRepo], gh.commits = topics, []string{firstCommit, "First version"}
}

// holdCreatedFor holds what a create for subscription subID leaves when nothing follows it.
func (gh *fakeGitHub) holdCreatedFor(subID string) {
	defer gh.locked()()
	gh.repos[testRepo], gh.commits, gh.description = nil, []string{firstCommit}, "Created by mitstack for subscription "+subID
}

// holdRenamed holds such a repository under another name, to which GitHub sends every call for the old one.
func (gh *fakeGitHub) holdRenamed(subID string) {
	gh.holdCreatedFor(subID)
	gh.renamedTo = movedRepo
}

func (gh *fakeGitHub) holdFile(path, content string) {
	defer gh.locked()()
	gh.files[testRepo+"/"+path] = seededFile{content: content}
}

func (gh *fakeGitHub) answerWith(call string, status int, body string) {
	defer gh.locked()()
	gh.answers[call] = fakeAnswer{status: status, body: body}
}

func (gh *fakeGitHub) madeCalls() []string {
	defer gh.locked()()
	return append([]string(nil), gh.calls...)
}

func (gh *fakeGitHub) topics() []string {
	defer gh.locked()()
	return append([]string(nil), gh.repos[testRepo]...)
}

func (gh *fakeGitHub) file(path string) (seededFile, bool) {
	defer gh.locked()()
	f, ok := gh.files[testRepo+"/"+path]
	return f, ok
}

type desiredOption func(*contract.Desired)

func desired(opts ...desiredOption) contract.Desired {
	d := contract.Desired{
		Identity: contract.Identity{SubscriptionID: testSub},
		Params:   map[string]string{"appName": testApp},
		Secrets:  map[string]map[string]string{"github": {"token": testToken, "owner": testOwner}},
	}
	for _, opt := range opts {
		opt(&d)
	}
	return d
}

func withGitHubSecret(key, value string) desiredOption {
	return func(d *contract.Desired) { d.Secrets["github"][key] = value }
}

func withParam(key, value string) desiredOption {
	return func(d *contract.Desired) { d.Params[key] = value }
}

func withSubscription(id string) desiredOption {
	return func(d *contract.Desired) { d.SubscriptionID = id }
}

func withGitHubEndpoint(endpoint string) desiredOption {
	return func(d *contract.Desired) {
		d.Instances = map[string]contract.InstanceConfig{"github": {Endpoint: endpoint}}
	}
}

func ctx() context.Context { return context.Background() }
