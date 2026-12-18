package operator_test

// Main calls out through the egress guard its settings name, or directly with none named, logs its address once it listens, refuses to start when a named guard has no token, and fetches its jobs only once enrolled.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/egressnames"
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

// runMainSetting starts this test binary as an operator whose Main a test watches fail.
const runMainSetting = "OPERATOR_TEST_RUN_MAIN"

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

func (nothing) Ensure(context.Context, contract.Desired) error { return nil }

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

func TestMain_AnswersTodaysSubscribeAsTheHandlerDoesAndFetchesItAsAJobOnlyOnceEnrolled(t *testing.T) {
	signer := kittest.NewSigner(t, "kid-example", 7)
	now := time.Now()
	obo, err := webhook.MintOBO(signer.Private, signer.Kid, webhook.OBOClaims{Audience: "example", OrgID: "org-1", SubscriptionID: "sub-1"}, time.Hour, now)
	require.NoError(t, err)
	call := kittest.Envelope("nonce-"+t.Name(), now, map[string]any{"operation": "subscribe", "subscriptionId": "sub-1", "blockId": "example", "orgId": "org-1", "obo": obo})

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
