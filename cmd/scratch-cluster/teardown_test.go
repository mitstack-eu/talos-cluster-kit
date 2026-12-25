// A whole teardown deletes what the run made, and with -keep-github sends GitHub no delete and names what a person has to delete there.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	repositoriesPath = "/orgs/owner-value-77ab/repos"
	repositoryPath   = "/repos/owner-value-77ab/mit7286-cluster"
	versionsPath     = "/orgs/mitstack-eu/packages/container/talos-cluster-kit-tools/versions"
	keptRepository   = "a person has to delete the repository owner-value-77ab/mit7286-cluster"
	keptImage        = "a person has to delete the image version ghcr.io/mitstack-eu/talos-cluster-kit-tools:mit7286.bb5dd48190a0"
)

// hetznerResource is one resource of the fake Hetzner; one that stays outlives the delete Hetzner answers.
type hetznerResource struct {
	kind   string
	id     int
	labels map[string]string
	stays  bool
}

// leftRun is what one run left at Hetzner, GitHub and Scaleway, the only hosts its teardown reaches.
type leftRun struct {
	t      *testing.T
	mu     sync.Mutex
	cloud  []hetznerResource
	github map[string]string
	// githubDeletes are the paths GitHub was asked to delete.
	githubDeletes []string
	bucket, state string
}

func newLeftRun(t *testing.T) *leftRun {
	t.Helper()
	loop := map[string]string{loopLabel: "mit7286"}
	r := &leftRun{t: t,
		cloud: []hetznerResource{
			{kind: "servers", id: 1, labels: clusterLabels(controlplane.RoleNode)},
			{kind: "servers", id: 2, labels: loop},
			{kind: "load_balancers", id: 3, labels: clusterLabels(controlplane.RoleAPI)},
			{kind: "load_balancers", id: 4, labels: clusterLabels(controlplane.RoleIngress)},
			{kind: "networks", id: 5, labels: clusterLabels(controlplane.RoleNode)},
			{kind: "firewalls", id: 6, labels: clusterLabels(controlplane.RoleNode)},
			{kind: "firewalls", id: 7, labels: loop},
			{kind: "ssh_keys", id: 8, labels: loop},
			{kind: "servers", id: 9, labels: map[string]string{loopLabel: "mit7347"}},
		},
		github: map[string]string{
			repositoriesPath:                      `[{"name":"mit7286-cluster"},{"name":"docs"}]`,
			repositoryPath:                        `{"name":"mit7286-cluster"}`,
			repositoryPath + "/topics":            `{"names":["mitstack-scratch-cluster","mitstack-sub-mit7286"]}`,
			"/repos/owner-value-77ab/docs/topics": `{"names":[]}`,
			versionsPath: `[{"id":1,"metadata":{"container":{"tags":["v0.208.0"]}}},
				{"id":2,"metadata":{"container":{"tags":["mit7286.bb5dd48190a0"]}}}]`,
		}}
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	r.state = stateDir(label)
	require.NoError(t, os.MkdirAll(r.state, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(r.state, "recipient.asc"), []byte("recipient"), 0o600))
	r.fakeScaleway()
	system := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = system })
	http.DefaultTransport = roundTrip(r.answer)
	return r
}

// fakeScaleway stands in for curl, which the run asks Scaleway through, with the run's bucket standing until its delete.
func (r *leftRun) fakeScaleway() {
	r.t.Helper()
	bin := r.t.TempDir()
	r.bucket = filepath.Join(bin, "bucket")
	script := `#!/bin/sh
while [ $# -gt 1 ]; do
  case $1 in -X) method=$2 ;; -o) out=$2 ;; esac
  shift
done
code=200 body='<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>'
case "$method $1" in
  "DELETE https://mit7286-harbor."*) rm '` + r.bucket + `'; code=204 body= ;;
  "GET https://s3."*)
    name=
    [ ! -e '` + r.bucket + `' ] || name='<Bucket><Name>mit7286-harbor</Name></Bucket>'
    body="<ListAllMyBucketsResult><Buckets>$name</Buckets></ListAllMyBucketsResult>" ;;
  "GET https://mit7286-harbor."*tagging) body='` + string(bucketTagging(label)) + `' ;;
  "GET https://mit7286-harbor."*) ;;
  *) echo "the fake Scaleway serves no $method $1" >&2; exit 1 ;;
esac
printf '%s' "$body" > "$out"
printf '%s' "$code"
`
	require.NoError(r.t, os.WriteFile(r.bucket, nil, 0o600))
	require.NoError(r.t, os.WriteFile(filepath.Join(bin, "curl"), []byte(script), 0o700))
	r.t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func (r *leftRun) answer(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := httptest.NewRecorder()
	rec.Header().Set("Content-Type", "application/json")
	switch req.URL.Host {
	case "api.hetzner.cloud":
		r.answerHetzner(rec, req)
	case "api.github.com":
		r.answerGitHub(rec, req)
	default:
		r.t.Errorf("the teardown called %s %s, a host the run never used", req.Method, req.URL)
		rec.WriteHeader(http.StatusBadGateway)
	}
	return rec.Result(), nil
}

func (r *leftRun) answerHetzner(w *httptest.ResponseRecorder, req *http.Request) {
	kind, one, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/v1/"), "/")
	switch {
	case req.Method == http.MethodGet && one == "":
		var items []string
		for _, c := range r.cloud {
			if c.kind != kind || !carries(c.labels, req.URL.Query().Get("label_selector")) {
				continue
			}
			labels, err := json.Marshal(c.labels)
			assert.NoError(r.t, err, "the labels of %s %d", kind, c.id)
			items = append(items, fmt.Sprintf(`{"id":%d,"name":"%s-%d","labels":%s}`, c.id, kind, c.id, labels))
		}
		_, _ = w.WriteString(listOf(kind, items...).body)
	case req.Method == http.MethodDelete:
		id, err := strconv.Atoi(one)
		assert.NoError(r.t, err, "the id in DELETE %s", req.URL.Path)
		r.cloud = slices.DeleteFunc(r.cloud, func(c hetznerResource) bool { return c.kind == kind && c.id == id && !c.stays })
		_, _ = w.WriteString(`{"action":` + actionJSON(100+id, "success") + `}`)
	default:
		r.t.Errorf("the fake Hetzner serves no %s %s", req.Method, req.URL.Path)
		w.WriteHeader(http.StatusNotImplemented)
	}
}

// carries is whether labels match selector, a list of key=value.
func carries(labels map[string]string, selector string) bool {
	for _, want := range strings.Split(selector, ",") {
		if key, value, _ := strings.Cut(want, "="); want != "" && labels[key] != value {
			return false
		}
	}
	return true
}

func (r *leftRun) answerGitHub(w *httptest.ResponseRecorder, req *http.Request) {
	body, known := r.github[req.URL.Path]
	switch {
	case req.Method == http.MethodDelete:
		r.githubDeletes = append(r.githubDeletes, req.URL.Path)
		switch req.URL.Path {
		case repositoryPath:
			r.github[repositoriesPath] = `[{"name":"docs"}]`
		case versionsPath + "/2":
			r.github[versionsPath] = `[]`
		}
		w.WriteHeader(http.StatusNoContent)
	case req.Method == http.MethodGet && known:
		_, _ = w.WriteString(body)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// tearDown runs the command as its user types it, and returns its exit code and the lines it printed.
func (r *leftRun) tearDown(flags ...string) (int, []string) {
	r.t.Helper()
	printed, err := os.CreateTemp(r.t.TempDir(), "stderr")
	require.NoError(r.t, err)
	defer printed.Close()
	system := os.Stderr
	os.Stderr = printed
	defer func() { os.Stderr = system }()

	code := cli(append([]string{"-label", "mit7286", "-teardown"}, flags...), envWithout(), printed, run)

	said, err := os.ReadFile(printed.Name())
	require.NoError(r.t, err)
	return code, strings.Split(strings.TrimSpace(string(said)), "\n")
}

func (r *leftRun) standing() []int {
	var ids []int
	for _, c := range r.cloud {
		ids = append(ids, c.id)
	}
	return ids
}

func TestTeardown_KeepingGitHubDeletesTheRestAndNamesLastWhatAPersonHasToDelete(t *testing.T) {
	r := newLeftRun(t)

	code, said := r.tearDown("-keep-github")

	output := strings.Join(said, "\n")
	require.Equal(t, exitOK, code, "the exit code; the run printed:\n%s", output)
	assert.Empty(t, r.githubDeletes, "the deletes sent to GitHub, the kit's own among them")
	assert.Equal(t, []int{9}, r.standing(), "only another run's server stands at Hetzner")
	assert.NoFileExists(t, r.bucket, "the run's bucket")
	assert.NoDirExists(t, r.state, "the run's local state")
	require.Greater(t, len(said), 3, "the lines the run printed:\n%s", output)
	last := said[len(said)-3:]
	assert.Contains(t, last[0], keptRepository, "the repository left")
	assert.Contains(t, last[1], "a new build with the label mit7286 may not finish while that repository holds an earlier cluster's openbao-init.asc",
		"what the repository does to a new build")
	assert.Contains(t, last[2], keptImage, "the image version left")
	assert.NotContains(t, output, "v0.208.0", "a release's image is not the run's")
}

func TestTeardown_KeepingGitHubNamesNothingWhereNothingOfTheRunStands(t *testing.T) {
	r := newLeftRun(t)
	r.github[repositoriesPath], r.github[versionsPath] = `[{"name":"docs"}]`, `[]`

	code, said := r.tearDown("-keep-github")

	output := strings.Join(said, "\n")
	require.Equal(t, exitOK, code, "the exit code; the run printed:\n%s", output)
	assert.NotContains(t, output, "a person has to delete", "nothing of the run stands at GitHub")
	assert.NotContains(t, output, "a new build", "no repository stands in a new build's way")
}

func TestTeardown_KeepingGitHubStillFailsAndKeepsItsState(t *testing.T) {
	for name, c := range map[string]struct {
		arrange func(*leftRun)
		says    string
		names   bool
	}{
		"while a resource stands at Hetzner": {func(r *leftRun) {
			r.cloud = append(r.cloud, hetznerResource{kind: "floating_ips", id: 10, labels: clusterLabels(controlplane.RoleIngress), stays: true})
		}, "1 resources still carry the label mit7286", true},
		"when the kit leaves more than the repository": {func(r *leftRun) {
			labels := clusterLabels(controlplane.RoleNode)
			labels[robotcluster.KeyWorkerInstall] = robotcluster.WorkerRunning
			r.cloud = append(r.cloud, hetznerResource{kind: "networks", id: 10, labels: labels})
		}, "robot-left-in-place", false},
		"when GitHub does not list the image versions": {func(r *leftRun) { delete(r.github, versionsPath) }, versionsPath, false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newLeftRun(t)
			c.arrange(r)

			code, said := r.tearDown("-keep-github")

			output := strings.Join(said, "\n")
			assert.Equal(t, exitFailed, code, "the exit code; the run printed:\n%s", output)
			assert.Contains(t, said[len(said)-1], c.says, "the last line says what failed")
			assert.Equal(t, c.names, strings.Contains(output, keptRepository), "whether the run named the repository:\n%s", output)
			assert.Empty(t, r.githubDeletes, "the deletes sent to GitHub")
			assert.DirExists(t, r.state, "the run's local state")
		})
	}
}

func TestTeardown_WithoutKeepingGitHubDeletesTheRepositoryAndTheImageToo(t *testing.T) {
	r := newLeftRun(t)

	code, said := r.tearDown()

	output := strings.Join(said, "\n")
	require.Equal(t, exitOK, code, "the exit code; the run printed:\n%s", output)
	assert.Equal(t, []string{repositoryPath, versionsPath + "/2"}, r.githubDeletes, "the deletes sent to GitHub, the kit's own first")
	assert.Equal(t, []int{9}, r.standing(), "only another run's server stands at Hetzner")
	assert.NoFileExists(t, r.bucket, "the run's bucket")
	assert.NoDirExists(t, r.state, "the run's local state")
	assert.NotContains(t, output, "a person has to delete", "nothing is left for a person")
}

func TestCLI_RefusesToKeepGitHubWithoutATeardown(t *testing.T) {
	var stderr bytes.Buffer

	code := cli([]string{"-label", "mit7286", "-tools-image", testToolsImage, "-keep-github"}, envWithout(), &stderr,
		func(context.Context, inputs) error {
			t.Fatal("the run started a build with -keep-github")
			return nil
		})

	assert.Equal(t, exitRefused, code, "the exit code; stderr: %s", stderr.String())
	assert.Contains(t, stderr.String(), "-keep-github changes what -teardown deletes, so it takes -teardown beside it", "the refusal names both flags")
}
