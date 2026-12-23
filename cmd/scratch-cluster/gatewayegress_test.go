// A run that names gateway egress ports proves each one with a Job in cert-manager that fetches a page from outside the cluster.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// probeLogWith runs the check's script for port against a curl that prints status and exits with exit, and returns the
// log its pod would leave and the calls curl took.
func probeLogWith(t *testing.T, port int, status string, exit int) (string, [][]string) {
	t.Helper()
	stubs, record := t.TempDir(), filepath.Join(t.TempDir(), "calls")
	stub := fmt.Sprintf("#!/bin/bash\n{ printf '%%s\\n' \"$@\"; echo ---; } >> \"$CALLS\"\n"+
		"[ %[2]d = 0 ] || echo 'curl: (%[2]d) failed' >&2\nprintf '%[1]s'\nexit %[2]d\n", status, exit)
	require.NoError(t, os.WriteFile(filepath.Join(stubs, "curl"), []byte(stub), 0o700))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", gatewayEgressScript(port))
	cmd.Env = append(os.Environ(), "PATH="+stubs+":"+os.Getenv("PATH"), "CALLS="+record)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "the script ran; it printed:\n%s", out)
	return string(out), curlCalls(t, record)
}

func TestGatewayEgressScript_FetchesOnePageOverPlainHTTPOnThePortAndFollowsNoRedirect(t *testing.T) {
	_, calls := probeLogWith(t, 8080, "200", 0)

	require.Len(t, calls, 1, "the requests the check sends")
	assert.Equal(t, []string{"-sS", "-o", "/dev/null", "--max-time", "10", "-w", "%{http_code}", "http://example.com:8080/"}, calls[0],
		"curl's arguments")
}

func TestJudgeGatewayEgress_PassesOnAnyHTTPStatusAndQuotesIt(t *testing.T) {
	for _, status := range []string{"200", "301", "404", "503"} {
		t.Run(status, func(t *testing.T) {
			log, _ := probeLogWith(t, 80, status, 0)

			line, err := judgeGatewayEgress(80, log)

			require.NoError(t, err, "judgeGatewayEgress(80, %q)", log)
			assert.Equal(t, "a pod in cert-manager reached http://example.com:80/ through a gateway and got HTTP "+status, line)
		})
	}
}

func TestJudgeGatewayEgress_FailsWithTheProbesLogWhenNoHTTPStatusCameBack(t *testing.T) {
	for name, exit := range map[string]int{
		"a call nothing answered in time": 28,
		"a refused connection":            7,
		"a name that did not resolve":     6,
	} {
		t.Run(name, func(t *testing.T) {
			log, _ := probeLogWith(t, 80, "000", exit)

			line, err := judgeGatewayEgress(80, log)

			assert.Empty(t, line, "no line to quote as proof")
			assert.EqualError(t, err, fmt.Sprintf("a pod in cert-manager got no HTTP answer from http://example.com:80/ (curl exit %[1]d); "+
				"the probe printed:\ncurl: (%[1]d) failed\negress 000 %[1]d\n", exit))
		})
	}
}

func TestJudgeGatewayEgress_FailsAProbeThatPrintedNoAnswerLine(t *testing.T) {
	_, err := judgeGatewayEgress(80, "bash: curl: command not found\n")

	assert.EqualError(t, err, "the probe of http://example.com:80/ printed no answer line; the probe printed:\nbash: curl: command not found\n")
}

func TestGatewayEgressJob_MeetsWhatCertManagersNamespaceAsksOfAPod(t *testing.T) {
	built := gatewayEgressJob(inputs{label: "mit7286", toolsImage: testToolsImage}, 80)

	job := asJSON[probeJob](t, built)
	assert.Equal(t, "mit7286", job.Metadata.Labels[loopLabel], "the run's label on the Job")
	pod := job.Spec.Template
	assert.Equal(t, "mit7286", pod.Metadata.Labels[loopLabel], "the run's label on the pod")
	assert.NotEmpty(t, pod.Metadata.Labels[appLabel], "the label the kit's app-label policy asks of every pod there")
	require.NotNil(t, job.Spec.TTLSecondsAfterFinished, "an ended Job the cluster never deletes")
	assert.Positive(t, *job.Spec.TTLSecondsAfterFinished, "a TTL of 0 deletes the Job before the run reads its log")
	require.Len(t, pod.Spec.Containers, 1)
	container := pod.Spec.Containers[0]
	assertRestricted(t, container)
	assert.Equal(t, testToolsImage, container.Image, "the run's tools image, named by its digest")
	assert.Equal(t, []string{"bash", "-c", gatewayEgressScript(80)}, container.Command)
	assert.NotEmpty(t, container.Resources.Limits["cpu"])
	assert.NotEmpty(t, container.Resources.Limits["memory"])
}

// fakeCertManagerJobs completes each Job started in cert-manager alone and answers its pod's log with the next of logs,
// and returns the names of the Jobs it took.
func fakeCertManagerJobs(t *testing.T, logs ...string) (*access, *[]string) {
	t.Helper()
	var started []string
	mux := http.NewServeMux()
	mux.HandleFunc("POST /apis/batch/v1/namespaces/cert-manager/jobs", func(w http.ResponseWriter, r *http.Request) {
		var job struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		}
		if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		started = append(started, job.Metadata.Name)
	})
	mux.HandleFunc("GET /apis/batch/v1/namespaces/cert-manager/jobs", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"object":{"status":{"conditions":[{"type":"Complete","status":"True"}]}}}`)
	})
	mux.HandleFunc("GET /api/v1/namespaces/cert-manager/pods", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"items":[{"metadata":{"name":"probe-pod"}}]}`)
	})
	mux.HandleFunc("GET /api/v1/namespaces/cert-manager/pods/probe-pod/log", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, logs[len(started)-1])
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &access{kube: srv.Client(), base: srv.URL}, &started
}

func TestCheckGatewayEgress_RunsOneJobForEachListedPortAndFailsNamingEachPortWithNoAnswer(t *testing.T) {
	api, started := fakeCertManagerJobs(t, "egress 000 28\n", "egress 000 28\n", "egress 200 0\n", "egress 000 7\n")
	in := inputs{label: "mit7286", toolsImage: testToolsImage, gatewayEgressPorts: []int{25, 443, 80, 8080}}

	err := checkGatewayEgress(context.Background(), in, api)

	require.Len(t, *started, 4, "one Job for each listed port, so none is left out unsaid")
	for i, port := range []string{"25", "443", "80", "8080"} {
		assert.True(t, strings.HasPrefix((*started)[i], "gateway-egress-"+port+"-mit7286-"), "Job %d is %q; want it named for port %s", i, (*started)[i], port)
	}
	require.Error(t, err, "three ports got no answer")
	assert.Contains(t, err.Error(), "http://example.com:25/ (curl exit 28)")
	assert.Contains(t, err.Error(), "http://example.com:443/ (curl exit 28)")
	assert.Contains(t, err.Error(), "http://example.com:8080/ (curl exit 7)")
	assert.NotContains(t, err.Error(), "http://example.com:80/", "the port that answered")
}

func TestCheckGatewayEgress_PassesWhenEachPortAnsweredAndStartsNoJobWithNoPortNamed(t *testing.T) {
	for name, c := range map[string]struct {
		ports []int
		jobs  int
	}{
		"port 80 answers":  {ports: []int{80}, jobs: 1},
		"no port is named": {},
	} {
		t.Run(name, func(t *testing.T) {
			api, started := fakeCertManagerJobs(t, "egress 200 0\n")

			err := checkGatewayEgress(context.Background(), inputs{label: "mit7286", gatewayEgressPorts: c.ports}, api)

			assert.NoError(t, err, "checkGatewayEgress on ports %v", c.ports)
			assert.Len(t, *started, c.jobs, "the Jobs started for ports %v", c.ports)
		})
	}
}
