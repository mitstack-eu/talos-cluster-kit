package operator_test

// Main calls out through the egress guard its settings name, or directly with none named, logs its address once it listens, refuses to start when a named guard has no token, fetches its jobs only once enrolled, and answers a job in flight before a stop ends it.

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/block-kit/helpers/sender"
	"github.com/mitstack-eu/block-kit/verify/kittest"
	"github.com/mitstack-eu/block-kit/webhook"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/operator"
)

const callingManifest = `apiVersion: mitstack/v1beta
type: block
metadata:
  id: example
  name: Example
spec:
  version: 1.0.0
  resources: [example.thing]
  lifecycle:
    endpoint: https://example.com/hook
    operations: [subscribe, unsubscribe]
    contract: kit/v1
  reaches:
    - api.example.com
`

// runMainSetting starts this test binary as an operator, so a test can watch how its Main exits.
const runMainSetting = "OPERATOR_TEST_RUN_MAIN"

// workSetting names the address the example block's resource waits on, so a test decides how long a job runs.
const workSetting = "OPERATOR_TEST_WORK_URL"

func TestMain(m *testing.M) {
	kittest.RunMainWhenAsked(runMain)
	if os.Getenv(runMainSetting) == "1" {
		runMain()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func exampleConfig(jwksURL string, logs *webhook.LogBuffer) handler.Config {
	unknown := operator.ObserverFunc(func(context.Context, contract.Desired) (contract.Observation, error) {
		return operator.Unknown("not read"), nil
	})
	return handler.Config{Manifest: []byte(callingManifest), JWKSURL: jwksURL, Resource: nothing{}, Observers: map[string]handler.Observer{"example.thing": unknown}, Logs: logs}
}

func runMain() {
	operator.Main(exampleConfig, func(hook http.HandlerFunc) *http.ServeMux {
		mux := http.NewServeMux()
		mux.HandleFunc("POST /hook", hook)
		mux.HandleFunc("GET /call-out", func(w http.ResponseWriter, _ *http.Request) {
			resp, err := http.Get("https://api.example.com/")
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			_ = resp.Body.Close()
			w.WriteHeader(resp.StatusCode)
		})
		return mux
	})
}

type nothing struct{}

func (nothing) Ensure(context.Context, contract.Desired) error {
	work := os.Getenv(workSetting)
	if work == "" {
		return nil
	}
	resp, err := http.Get(work)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func (nothing) Delete(context.Context, contract.Desired) (map[string]string, error) { return nil, nil }

func TestMain_CallsOutThroughTheEgressGuardItsSettingsNameCarryingItsTokenAndDirectlyWithNoneNamed(t *testing.T) {
	signer := kittest.NewSigner(t, "kid-example", 7)

	kittest.AssertCallsOutThroughTheGuard(t, kittest.OperatorProcess{
		ListenSetting: "LISTEN_ADDR",
		Manifest:      []byte(callingManifest),
		Env:           []string{"MITSTACK_JWKS_URL=" + signer.JWKSServer(t)},
		CallOut: func(tb testing.TB, base string) {
			resp, err := http.Get(base + "/call-out")
			require.NoError(tb, err, "a request to the operator Main serves")
			_ = resp.Body.Close()
		},
	})
}

func TestMain_RefusesToStartWhenItsSettingsNameAGuardButNoTokenFile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), runMainSetting+"=1", "MITSTACK_JWKS_URL=https://example.com/jwks.json", "LISTEN_ADDR=127.0.0.1:0",
		egressnames.GuardAddressSetting+"=127.0.0.1:4750", egressnames.TokenFileSetting+"=")

	out, err := cmd.CombinedOutput()

	var exited *exec.ExitError
	require.ErrorAs(t, err, &exited, "Main's run, which ends in failure: %s", out)
	assert.Contains(t, string(out), egressnames.TokenFileSetting+" names no token file", "the reason Main gives for not starting")
	assert.NotContains(t, string(out), "operator listening", "Main's output, which names no address it serves on")
}

func signedSubscribe(t *testing.T) (*kittest.Signer, []byte) {
	t.Helper()
	signer, now := kittest.NewSigner(t, "kid-example", 7), time.Now()
	obo, err := webhook.MintOBO(signer.Private, signer.Kid, webhook.OBOClaims{Audience: "example", OrgID: "org-1", SubscriptionID: "sub-1"}, time.Hour, now)
	require.NoError(t, err)
	return signer, kittest.Envelope("nonce-"+t.Name(), now, map[string]any{"operation": "subscribe", "subscriptionId": "sub-1", "blockId": "example", "orgId": "org-1", "obo": obo})
}

func TestMain_AnswersTodaysSubscribeAsTheHandlerDoesAndFetchesItAsAJobOnlyOnceEnrolled(t *testing.T) {
	signer, call := signedSubscribe(t)

	status, answer := kittest.AssertFetchesJobsOnlyOnceEnrolled(t, kittest.FetchingProcess{
		ListenSetting: "LISTEN_ADDR",
		Env:           []string{"MITSTACK_JWKS_URL=" + signer.JWKSServer(t)},
		Signer:        signer,
		Operation:     "subscribe",
		Body:          call,
	})

	h, err := handler.New(exampleConfig(signer.JWKSServer(t), webhook.NewLogBuffer(1)))
	require.NoError(t, err)
	own := httptest.NewRecorder()
	h.Serve(own, signer.HookRequest(t, "/hook", call))
	require.Equal(t, http.StatusOK, own.Code, "the handler's own answer to today's subscribe, which must be served rather than a refusal two runs could share: %s", own.Body)
	assert.Equal(t, own.Code, status, "Main's answer to today's subscribe, %s", answer)
	assert.JSONEq(t, own.Body.String(), string(answer), "Main's answer to today's subscribe beside the handler's own")
}

// stoppingPlatform stands in for the platform's agent routes and the work of the one job it hands out: with that job running and the copy's next fetch held, it sends the copy SIGTERM, and the work ends only once the stop has ended that fetch.
type stoppingPlatform struct {
	t                    *testing.T
	job                  chan []byte
	copyProcess, running chan *os.Process
	stopped              chan struct{}
	results              chan map[string]any
}

func (p *stoppingPlatform) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/v1/agent/enrol":
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"enrolmentId":"enrolment-1"}`))
	case "/v1/agent/fetch":
		select {
		case job := <-p.job:
			_, _ = w.Write(job)
		case process := <-p.running:
			assert.NoError(p.t, process.Signal(syscall.SIGTERM), "telling the copy to stop")
			<-r.Context().Done()
			close(p.stopped)
		case <-r.Context().Done():
		}
	case "/work":
		p.running <- <-p.copyProcess
		select {
		case <-p.stopped:
		case <-r.Context().Done():
		}
	case "/v1/agent/send":
		var message map[string]any
		assert.NoError(p.t, json.NewDecoder(r.Body).Decode(&message), "a message the copy sent")
		if message["kind"] == "result" {
			p.results <- message
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func TestMain_AnEnrolledCopyStoppedWhileAFetchedJobRunsSendsThatJobsResultBeforeItExits(t *testing.T) {
	signer, call := signedSubscribe(t)
	job, err := json.Marshal(map[string]any{"job": "job-1", "claim": 1, "operation": "subscribe", "body": call, "keyId": signer.Kid, "signature": signer.SignBody(call)})
	require.NoError(t, err)
	platform := &stoppingPlatform{t: t, job: make(chan []byte, 1), copyProcess: make(chan *os.Process, 1), running: make(chan *os.Process, 1), stopped: make(chan struct{}), results: make(chan map[string]any, 1)}
	platform.job <- job
	srv := httptest.NewTLSServer(platform)
	t.Cleanup(srv.Close)
	certificate := filepath.Join(t.TempDir(), "platform.pem")
	require.NoError(t, os.WriteFile(certificate, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^$")
	cmd.Stdout, cmd.Stderr = t.Output(), t.Output()
	cmd.Env = append(os.Environ(), runMainSetting+"=1", "MITSTACK_JWKS_URL="+signer.JWKSServer(t), "LISTEN_ADDR=127.0.0.1:0", "SSL_CERT_FILE="+certificate, workSetting+"="+srv.URL+"/work",
		sender.OriginSetting+"="+srv.URL, sender.EnrolmentCodeSetting+"=code-1", sender.KeyFileSetting+"="+filepath.Join(t.TempDir(), "key.json"))

	require.NoError(t, cmd.Start())
	platform.copyProcess <- cmd.Process
	exited := cmd.Wait()

	require.Len(t, platform.results, 1, "the results the copy sent for its one job before it exited (%v)", exited)
	result := <-platform.results
	assert.Equal(t, []any{"job-1", float64(http.StatusOK)}, []any{result["job"], result["status"]}, "the job and status of the result sent after the stop: %v", result)
	assert.NoError(t, exited, "the copy's exit once its job was answered")
}
