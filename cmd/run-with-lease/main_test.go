// These tests run the lease holder in process against a stand-in for the API server, and real child programs.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/client-go/rest"
)

const (
	leasePath = "/apis/coordination.k8s.io/v1/namespaces/parts/leases/part"
	podsPath  = "/api/v1/namespaces/parts/pods"
	patience  = 20 * time.Second
	pollEvery = 10 * time.Millisecond
)

// quick is a timing whose expiry leaves a loaded machine seconds to spare.
var quick = timing{lease: 6 * time.Second, renew: 1200 * time.Millisecond, retry: 200 * time.Millisecond, request: 400 * time.Millisecond, stop: 500 * time.Millisecond}

// leaseServer is an API server that holds one Lease, and one pod where pod names it.
type leaseServer struct {
	*httptest.Server
	mu       sync.Mutex
	lease    *coordinationv1.Lease
	version  int
	written  time.Time
	pod      string
	watching int
	requests []string
	// changed closes at the next change of pod or answer.
	changed chan struct{}
	// answer, once set, answers every request in the server's place.
	answer func(w http.ResponseWriter, r *http.Request)
}

func newLeaseServer(t *testing.T) *leaseServer {
	t.Helper()
	s := &leaseServer{changed: make(chan struct{})}
	s.Server = httptest.NewServer(s)
	t.Cleanup(s.Close)
	return s
}

// change applies a change that every open watch learns of.
func (s *leaseServer) change(apply func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	apply()
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *leaseServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, r.Method+" "+r.URL.Path)
	answer := s.answer
	if answer == nil && strings.HasPrefix(r.URL.Path, podsPath) {
		answer = s.answerPods
	}
	if answer != nil {
		s.mu.Unlock()
		answer(w, r)
		return
	}
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodGet {
		if s.lease == nil {
			refuse(w, http.StatusNotFound, "NotFound")
			return
		}
		_ = json.NewEncoder(w).Encode(s.lease)
		return
	}
	var sent coordinationv1.Lease
	if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
		refuse(w, http.StatusBadRequest, "BadRequest")
		return
	}
	if held := s.lease; held != nil && sent.ResourceVersion != held.ResourceVersion {
		refuse(w, http.StatusConflict, "Conflict")
		return
	}
	s.version++
	sent.ResourceVersion = fmt.Sprint(s.version)
	s.lease, s.written = &sent, time.Now()
	_ = json.NewEncoder(w).Encode(s.lease)
}

// answerPods lists or watches the one pod the request selects, and closes the watch once answer is set.
func (s *leaseServer) answerPods(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	name, one := strings.CutPrefix(query.Get("fieldSelector"), "metadata.name=")
	if r.URL.Path != podsPath || !one {
		refuse(w, http.StatusForbidden, "Forbidden")
		return
	}
	if query.Has("sendInitialEvents") {
		refuse(w, http.StatusUnprocessableEntity, "Invalid") // The client then lists before it watches.
		return
	}
	w.Header().Set("Content-Type", "application/json")
	pod := fmt.Sprintf(`{"kind":"Pod","apiVersion":"v1","metadata":{"name":%q,"namespace":"parts","resourceVersion":"1"}}`, name)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !query.Has("watch") {
		if s.pod != name {
			pod = ""
		}
		_, _ = fmt.Fprintf(w, `{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"1"},"items":[%s]}`, pod)
		return
	}
	s.watching++
	defer func() { s.watching-- }()
	for s.pod == name && s.answer == nil && r.Context().Err() == nil {
		_ = http.NewResponseController(w).Flush()
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-changed:
		case <-r.Context().Done():
		}
		s.mu.Lock()
	}
	if s.pod != name {
		_, _ = fmt.Fprintf(w, `{"type":"DELETED","object":%s}`, pod)
	}
}

func refuse(w http.ResponseWriter, code int, reason string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":%q,"code":%d}`, reason, code)
}

func (s *leaseServer) answersWith(answer func(w http.ResponseWriter, r *http.Request)) {
	s.change(func() { s.answer = answer })
}

func (s *leaseServer) holder() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lease == nil || s.lease.Spec.HolderIdentity == nil {
		return ""
	}
	return *s.lease.Spec.HolderIdentity
}

func (s *leaseServer) lastWrite() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.written
}

// awaitRenewal returns once the Lease is written again.
func (s *leaseServer) awaitRenewal(t *testing.T) {
	t.Helper()
	before := s.lastWrite()
	eventually(t, func() bool { return s.lastWrite().After(before) }, "the instance renews its lease")
}

// podRequests counts the requests for pods, and reports whether a watch of them is open.
func (s *leaseServer) podRequests() (count int, watching bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, request := range s.requests {
		if strings.Contains(request, podsPath) {
			count++
		}
	}
	return count, s.watching > 0
}

// instance is one running lease holder.
type instance struct {
	signals chan os.Signal
	ended   chan int
}

// start runs script under the lease as the instance name, with change applied to its settings.
func (s *leaseServer) start(t *testing.T, name, script string, change func(*settings)) *instance {
	t.Helper()
	set := settings{namespace: "parts", lease: "part", pod: name, address: "127.0.0.1", timing: quick, command: []string{"bash", "-c", script}}
	if change != nil {
		change(&set)
	}
	i := &instance{signals: make(chan os.Signal, 1), ended: make(chan int, 1)}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		// The stand-in reads JSON, where the client would send protobuf.
		code, err := set.run(&rest.Config{Host: s.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}}, i.signals)
		if err != nil {
			t.Logf("%s ended: %v", name, err)
		}
		i.ended <- code
	}()
	t.Cleanup(func() {
		select {
		case i.signals <- syscall.SIGTERM:
		default:
		}
		select {
		case <-stopped:
		case <-time.After(patience):
			t.Errorf("%s never ended", name)
		}
	})
	return i
}

func (i *instance) exitCode(t *testing.T) int {
	t.Helper()
	select {
	case code := <-i.ended:
		return code
	case <-time.After(patience):
		require.FailNow(t, "the instance never ended")
		return 0
	}
}

func eventually(t *testing.T, holds func() bool, what string) {
	t.Helper()
	require.Eventually(t, holds, patience, pollEvery, what)
}

func never(t *testing.T, holds func() bool, what string) {
	t.Helper()
	require.Never(t, holds, 4*quick.retry, pollEvery, what)
}

// journal is a file the children write a line to at each step.
type journal string

func newJournal(t *testing.T) journal { return journal(filepath.Join(t.TempDir(), "journal")) }

func (j journal) lines() []string {
	content, _ := os.ReadFile(string(j))
	return strings.Fields(string(content))
}

func (j journal) holds(line string) func() bool {
	return func() bool { return slices.Contains(j.lines(), line) }
}

// idle keeps a program running until a signal its trap answers.
const idle = "; tail -f /dev/null & wait"

// untilStopped is a program that says it started and, once told to stop, that it ended.
func (j journal) untilStopped(name string) string {
	return fmt.Sprintf(`trap 'echo %[1]s-ended >> %[2]s; exit 0' TERM; echo %[1]s-started >> %[2]s`, name, j) + idle
}

func alive(t *testing.T, pidFile string) func() bool {
	t.Helper()
	content, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	stat := "/proc/" + strings.TrimSpace(string(content)) + "/stat"
	return func() bool {
		line, err := os.ReadFile(stat)
		_, state, _ := strings.Cut(string(line), ") ")
		return err == nil && !strings.HasPrefix(state, "Z")
	}
}

func TestRun_TheWaitingInstanceStartsItsProgramOnlyOnceTheActiveOnesHasEndedAndWithoutAwaitingTheExpiry(t *testing.T) {
	server, j := newLeaseServer(t), newJournal(t)
	mayEnd := filepath.Join(t.TempDir(), "may-end")
	require.NoError(t, syscall.Mkfifo(mayEnd, 0o600))
	first := server.start(t, "first", fmt.Sprintf(`trap 'echo first-stopping >> %[1]s; read -r _ < %[2]s; echo first-ended >> %[1]s; exit 0' TERM
		echo first-started >> %[1]s`, j, mayEnd)+idle, nil)
	eventually(t, j.holds("first-started"), "the first instance runs its program")
	server.start(t, "second", j.untilStopped("second"), nil)
	never(t, j.holds("second-started"), "the second instance waits while the first holds the lease")

	first.signals <- syscall.SIGTERM
	eventually(t, j.holds("first-stopping"), "the first instance tells its program to stop")
	never(t, j.holds("second-started"), "the second instance waits while the first one's program is stopping")
	told := time.Now()
	require.NoError(t, os.WriteFile(mayEnd, []byte("\n"), 0o600))
	eventually(t, j.holds("second-started"), "the second instance takes over")

	assert.Equal(t, []string{"first-started", "first-stopping", "first-ended", "second-started"}, j.lines())
	assert.Less(t, time.Since(told), quick.lease, "the first instance gives the lease up once its program has ended")
}

func TestRun_AnInstanceThatCannotRenewKillsItsProgramAndThatProgramsChildrenBeforeTheLeaseExpires(t *testing.T) {
	for name, answer := range map[string]func(w http.ResponseWriter, r *http.Request){
		"the API server does not answer": func(_ http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		},
		"the API server refuses": func(w http.ResponseWriter, _ *http.Request) {
			refuse(w, http.StatusServiceUnavailable, "ServiceUnavailable")
		},
	} {
		t.Run(name, func(t *testing.T) {
			server, dir := newLeaseServer(t), t.TempDir()
			script := fmt.Sprintf(`trap '' TERM; tail -f /dev/null & echo $! > %[1]s/grandchild; echo $$ > %[1]s/child; wait`, dir)
			i := server.start(t, "stubborn", script, nil)
			eventually(t, func() bool { _, err := os.Stat(dir + "/child"); return err == nil }, "the program runs")
			child, grandchild := alive(t, dir+"/child"), alive(t, dir+"/grandchild")
			server.awaitRenewal(t)

			server.answersWith(answer)
			code := i.exitCode(t)
			spent := time.Since(server.lastWrite())

			assert.Less(t, spent, quick.lease, "no other instance can hold the lease yet")
			assert.False(t, child(), "the program that ignores the stop signal is killed")
			eventually(t, func() bool { return !grandchild() }, "so is the program it started")
			assert.NotZero(t, code, "the container restarts and waits again")
		})
	}
}

// An instance that lost the lease must leave it as it is, since another may have taken it.
func TestRun_AnInstanceThatFindsAnotherHoldingItsLeaseStopsItsProgramAndLeavesTheLease(t *testing.T) {
	server, j := newLeaseServer(t), newJournal(t)
	i := server.start(t, "first", j.untilStopped("first"), nil)
	eventually(t, j.holds("first-started"), "the first instance runs its program")

	server.mu.Lock()
	other := "other_127.0.0.9"
	server.lease.Spec.HolderIdentity = &other
	server.version++
	server.lease.ResourceVersion = fmt.Sprint(server.version)
	server.mu.Unlock()

	assert.NotZero(t, i.exitCode(t))
	assert.Equal(t, []string{"first-started", "first-ended"}, j.lines())
	assert.Equal(t, other, server.holder())
}

func TestTiming_TheProgramIsGoneBeforeTheLeaseCanExpireForTheOthers(t *testing.T) {
	const spare = 2 * time.Second

	// A renewal counts from the moment the API server wrote it, a request's time before the holder learns of it.
	gone := standard.request + standard.retry + standard.renew + standard.stop

	assert.LessOrEqual(t, gone+spare, standard.lease)
}

func TestRun_EndsWithItsProgramsExitCodeAndFreesTheLease(t *testing.T) {
	for name, tt := range map[string]struct {
		script string
		signal os.Signal
		want   int
	}{
		"a program that ends well":                           {"exit 0", nil, 0},
		"a program that fails":                               {"exit 7", nil, 7},
		"a program killed by a signal":                       {"kill -KILL $$", nil, 128 + int(syscall.SIGKILL)},
		"a program that answers the stop signal with a code": {`trap 'exit 3' TERM; echo ready > "$READY"` + idle, syscall.SIGTERM, 3},
		"a program that answers an interrupt with a code":    {`trap 'exit 4' INT; echo ready > "$READY"` + idle, syscall.SIGINT, 4},
	} {
		t.Run(name, func(t *testing.T) {
			server := newLeaseServer(t)
			ready := filepath.Join(t.TempDir(), "ready")
			i := server.start(t, "only", "READY="+ready+"; "+tt.script, nil)
			if tt.signal != nil {
				eventually(t, func() bool { _, err := os.Stat(ready); return err == nil }, "the program runs")
				i.signals <- tt.signal
			}

			assert.Equal(t, tt.want, i.exitCode(t))
			assert.Empty(t, server.holder(), "the lease is free for the next instance at once")
		})
	}
}

func TestRun_AWaitingInstanceToldToStopEndsWellAndNeverRunsItsProgram(t *testing.T) {
	server, j := newLeaseServer(t), newJournal(t)
	server.start(t, "first", j.untilStopped("first"), nil)
	eventually(t, j.holds("first-started"), "the first instance runs its program")
	second := server.start(t, "second", j.untilStopped("second"), nil)
	never(t, j.holds("second-started"), "the second instance waits")

	second.signals <- syscall.SIGTERM

	assert.Zero(t, second.exitCode(t))
	assert.Equal(t, []string{"first-started"}, j.lines())
	assert.Equal(t, "first_127.0.0.1", server.holder())
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	_, port, err := net.SplitHostPort(l.Addr().String())
	require.NoError(t, err)
	return port
}

func status(url string) int {
	client := http.Client{Timeout: time.Second}
	res, err := client.Get(url)
	if err != nil {
		return 0
	}
	defer func() { _ = res.Body.Close() }()
	return res.StatusCode
}

func TestRun_AWaitingInstanceIsHealthyAndAnActiveOneAsHealthyAsItsProgram(t *testing.T) {
	server, j := newLeaseServer(t), newJournal(t)
	program := http.NewServeMux()
	program.HandleFunc("/healthz", func(http.ResponseWriter, *http.Request) {})
	program.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	serving := httptest.NewServer(program)
	firstHealth, secondHealth := freePort(t), freePort(t)
	health := func(port string) func(*settings) {
		return func(s *settings) { s.health, s.program = port, serving.URL }
	}
	server.start(t, "first", j.untilStopped("first"), health(firstHealth))
	eventually(t, j.holds("first-started"), "the first instance runs its program")
	server.start(t, "second", j.untilStopped("second"), health(secondHealth))

	eventually(t, func() bool { return status("http://127.0.0.1:"+secondHealth+"/ready") == http.StatusOK }, "the waiting instance is ready")
	assert.Equal(t, http.StatusOK, status("http://127.0.0.1:"+firstHealth+"/healthz"))
	assert.Equal(t, http.StatusServiceUnavailable, status("http://127.0.0.1:"+firstHealth+"/ready"), "the active one answers as its program does")
	serving.Close()
	assert.Equal(t, http.StatusBadGateway, status("http://127.0.0.1:"+firstHealth+"/healthz"), "a program that does not answer is not healthy")
}

// The active instance's program listens on its own pod's address, so the two instances take an address each here.
func TestRun_AWaitingInstancePassesACallOnToTheActiveOneAndLeavesThePortToItsProgramOnceActive(t *testing.T) {
	server, j := newLeaseServer(t), newJournal(t)
	port := freePort(t)
	at := func(address string) func(*settings) {
		return func(s *settings) { s.address, s.forward = address, []string{port} }
	}
	first := server.start(t, "first", j.untilStopped("first"), at("127.0.0.2"))
	eventually(t, j.holds("first-started"), "the first instance runs its program")
	l, err := net.Listen("tcp", "127.0.0.2:"+port)
	require.NoError(t, err, "the active instance leaves the port to its program")
	active := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }), ReadHeaderTimeout: patience}
	go func() { _ = active.Serve(l) }()
	t.Cleanup(func() { _ = active.Close() })

	server.start(t, "second", j.untilStopped("second"), at("127.0.0.3"))

	eventually(t, func() bool { return status("http://127.0.0.3:"+port) == http.StatusTeapot }, "the active one's program answers")
	first.signals <- syscall.SIGTERM
	eventually(t, j.holds("second-started"), "the second instance takes over")
	freed, err := net.Listen("tcp", "127.0.0.3:"+port)
	require.NoError(t, err, "the port is the program's own by the time it starts")
	require.NoError(t, freed.Close())
}

func TestRun_WaitsForThePodItReplacesToBeGoneBeforeItAsksForTheLease(t *testing.T) {
	server, j := newLeaseServer(t), newJournal(t)
	health := freePort(t)
	server.pod = "old-0"

	server.start(t, "new", j.untilStopped("new"), func(s *settings) { s.replaces, s.health, s.program = "old-0", health, "http://127.0.0.1:1" })

	eventually(t, func() bool { return status("http://127.0.0.1:"+health+"/") == http.StatusOK }, "the new instance is ready, or its rollout never removes the old pod")
	eventually(t, func() bool { _, watching := server.podRequests(); return watching }, "the new instance watches the old pod")
	asked, _ := server.podRequests()
	never(t, func() bool { return server.holder() != "" || j.holds("new-started")() }, "the old pod takes no lease, so the new one waits for it")
	askedSince, _ := server.podRequests()
	assert.Equal(t, asked, askedSince, "the requests for the old pod, which the open watch tells of")
	server.change(func() { server.pod = "" })
	eventually(t, j.holds("new-started"), "the new instance runs its program once the old pod is gone")
}

func TestRun_TakesNoErrorForThePodItReplacesBeingGone(t *testing.T) {
	server, j := newLeaseServer(t), newJournal(t)
	server.pod = "old-0"
	server.start(t, "new", j.untilStopped("new"), func(s *settings) { s.replaces = "old-0" })
	eventually(t, func() bool { _, watching := server.podRequests(); return watching }, "the new instance watches the old pod")

	server.answersWith(func(w http.ResponseWriter, _ *http.Request) {
		refuse(w, http.StatusInternalServerError, "InternalError")
	})
	asked, _ := server.podRequests()
	eventually(t, func() bool { again, _ := server.podRequests(); return again > asked }, "the new instance asks for the old pod again")
	never(t, j.holds("new-started"), "an error says nothing about the old pod")
	server.change(func() { server.pod, server.answer = "", nil })

	eventually(t, j.holds("new-started"), "the new instance learns that the old pod went while its watch was closed")
}

func TestRun_AsksForNothingButItsOwnLease(t *testing.T) {
	server, j := newLeaseServer(t), newJournal(t)
	only := server.start(t, "only", j.untilStopped("only"), nil)
	eventually(t, j.holds("only-started"), "the instance runs its program")
	server.awaitRenewal(t)

	only.signals <- syscall.SIGTERM
	only.exitCode(t)

	server.mu.Lock()
	defer server.mu.Unlock()
	assert.Subset(t, []string{"GET " + leasePath, "PUT " + leasePath, "POST " + strings.TrimSuffix(leasePath, "/part")}, server.requests)
}

func TestParse(t *testing.T) {
	t.Setenv("POD_NAME", "part-abc")
	t.Setenv("POD_IP", "10.1.2.3")

	got, err := parse([]string{"--lease", "parts/part", "--health", "8099", "--program", "http://127.0.0.1:8080", "--forward", "8080,8081",
		"--replaces", "old-0", "--", "program", "--lease", "its-own"})

	require.NoError(t, err)
	assert.Equal(t, settings{namespace: "parts", lease: "part", pod: "part-abc", address: "10.1.2.3", health: "8099", program: "http://127.0.0.1:8080",
		forward: []string{"8080", "8081"}, replaces: "old-0", timing: standard, command: []string{"program", "--lease", "its-own"}}, got)
}

func TestParse_Refuses(t *testing.T) {
	for name, tt := range map[string]struct {
		args        []string
		podName, ip string
		want        string
	}{
		"no program":                 {[]string{"--lease", "parts/part"}, "part-abc", "10.1.2.3", "no program"},
		"a lease with no namespace":  {[]string{"--lease", "part", "--", "program"}, "part-abc", "10.1.2.3", `"part"`},
		"no pod name":                {[]string{"--lease", "parts/part", "--", "program"}, "", "10.1.2.3", "POD_NAME"},
		"no address to be called at": {[]string{"--lease", "parts/part", "--forward", "8080", "--", "program"}, "part-abc", "", "POD_IP"},
		"health with no program URL": {[]string{"--lease", "parts/part", "--health", "8099", "--", "program"}, "part-abc", "10.1.2.3", "--program"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("POD_NAME", tt.podName)
			t.Setenv("POD_IP", tt.ip)

			_, err := parse(tt.args)

			assert.ErrorContains(t, err, tt.want)
		})
	}
}
