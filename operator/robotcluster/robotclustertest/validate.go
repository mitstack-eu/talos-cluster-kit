package robotclustertest

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"net/http/httptest"
	"os"
	"strconv"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/verify/kittest"
	"github.com/mitstack-eu/block-kit/webhook"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/require"
)

// The org and app a validate names, which only the token minted for the call reads.
const (
	validateOrg = "org_0123456789ab"
	validateApp = "app_0123456789ab"
)

// Validate sends one validate of the subscription through block-kit's handler serving the manifest at manifestPath
// over the cluster and its observers, naming replace as the platform's dry run of an Update does, and returns the
// handler's status and answer.
func (e *Env) Validate(manifestPath string, replace ...string) (int, contract.Response) {
	e.T.Helper()
	manifest, err := os.ReadFile(manifestPath)
	require.NoError(e.T, err, "reading the manifest the validate is served under")
	m, err := contract.ParseManifest(manifest)
	require.NoError(e.T, err, "parsing %s", manifestPath)
	observers, all := map[string]handler.Observer{}, e.Cluster.Observers()
	for _, r := range m.Block.Spec.Resources {
		if o, ok := all[r.Name]; ok {
			observers[r.Name] = o
		}
	}
	signer := kittest.NewSigner(e.T, "kid-validate", 7)
	h, err := handler.New(handler.Config{Resource: e.Cluster, Manifest: manifest, Observers: observers,
		JWKSURL:   "https://api.mitstack.test/.well-known/jwks.json",
		PublicKey: func(string) (ed25519.PublicKey, error) { return signer.Public, nil }})
	require.NoError(e.T, err, "serving %s", manifestPath)

	d := e.Desired()
	now := time.Now()
	obo, err := webhook.MintOBO(signer.Private, signer.Kid, webhook.OBOClaims{Audience: m.ID(), OrgID: validateOrg, AppID: validateApp,
		SubscriptionID: d.SubscriptionID}, 5*time.Minute, now)
	require.NoError(e.T, err, "minting the validate's token")
	e.validates++
	key := "validate-" + strconv.Itoa(e.validates) + "-" + strconv.FormatInt(now.UnixNano(), 10)
	body, err := json.Marshal(contract.Request{Operation: robotcluster.OperationValidate, SubscriptionID: d.SubscriptionID, BlockID: m.ID(),
		OrgID: validateOrg, AppID: validateApp, Params: d.Params, Secrets: d.Secrets, Bindings: d.Bindings, OwnSecrets: d.OwnSecrets,
		Replace: replace, IdempotencyKey: key, OBO: obo, CreatedAt: now, Nonce: key})
	require.NoError(e.T, err, "encoding the validate")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, signer.HookRequest(e.T, "/hook", body))
	resp, err := contract.DecodeResponse(rec.Body.Bytes())
	require.NoError(e.T, err, "decoding the validate's answer %s", rec.Body.String())
	return rec.Code, resp
}

// Upgrade sends an upgrade a minute as the fakes progress, until a refusal or the cluster reads present with every
// gateway built from the release's list.
func (e *Env) Upgrade() (contract.Observation, error) {
	e.T.Helper()
	return e.UpgradeUntil("the cluster read present with every gateway on the release's list", func() bool {
		return e.Observe().State == contract.Present && !e.gatewaysAwaitRelease()
	})
}

// UpgradeUntil sends an upgrade a minute as the fakes progress, until a refusal or done, which want describes.
func (e *Env) UpgradeUntil(want string, done func() bool) (contract.Observation, error) {
	e.T.Helper()
	ctx := events.WithEnvelope(context.Background(), events.Envelope{Operation: robotcluster.OperationUpgrade})
	for range rounds {
		if err := e.ensure(ctx); err != nil && !Waiting(err) {
			return e.Observe(), err
		}
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
		if done() {
			return e.Observe(), nil
		}
	}
	e.T.Fatalf("%s after none of %d upgrades: %s", want, rounds, e.Observe().StatusDetail)
	return contract.Observation{}, nil
}

func (e *Env) gatewaysAwaitRelease() bool {
	e.T.Helper()
	p, err := e.Cluster.PlaneFor(e.Cloud, e.Desired())
	require.NoError(e.T, err, "the cluster's plane")
	st, err := p.Read(context.Background())
	require.NoError(e.T, err, "the cluster's state")
	awaits, err := p.GatewaysAwaitRelease(st)
	require.NoError(e.T, err, "whether a gateway awaits the release")
	return awaits
}
