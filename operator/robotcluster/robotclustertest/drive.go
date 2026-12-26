package robotclustertest

import (
	"crypto/ed25519"
	_ "embed"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/verify/kittest"
	"github.com/mitstack-eu/block-kit/webhook"
	"github.com/stretchr/testify/require"
)

//go:embed testdata/dedicated-server-manifest.yaml
var dedicatedServerManifest []byte

// Answer is what one hook Post sent through block-kit's handler answered.
type Answer struct {
	Op               string
	Status           int
	Pending, Redrive bool
	Detail           string
	// Waits counts the Cloud's waits on an action during the call, and RobotPolls the reads of something Robot still applied.
	Waits, RobotPolls int
	Outputs           map[string]string
	Resources         map[string]contract.ResourceOutcome
	Absent            *bool
	Replaces          []string
	LookAgainAt       *time.Time
}

// Observed is the observe the answer carries of the resource called name, nil when it carries none.
func (a Answer) Observed(name string) *contract.CallOutcome {
	return a.Resources[name].Observe
}

// Err is the answer as an error when the handler refused or failed the call.
func (a Answer) Err() error {
	if a.Status >= http.StatusBadRequest {
		return fmt.Errorf("%s answered %d: %s", a.Op, a.Status, a.Detail)
	}
	return nil
}

type hooks struct {
	h        http.Handler
	signer   *kittest.Signer
	manifest contract.Manifest
	seq      int
	posted   []Answer
}

// Post sends one signed hook of operation through block-kit's handler, as the platform's engine sends it, keeping the
// own secrets an answer that does not fail carries.
func (e *Env) Post(operation string) Answer {
	e.T.Helper()
	return e.PostWith(operation, nil)
}

// PostWith is Post with extra set in the request body over what the platform sends.
func (e *Env) PostWith(operation string, extra map[string]any) Answer {
	e.T.Helper()
	p := e.hookHandler()
	p.seq++
	d := e.Desired()
	body := map[string]any{"operation": operation, "subscriptionId": e.Sub, "blockId": p.manifest.ID(), "blockVersion": p.manifest.Version(),
		"orgId": validateOrg, "appId": validateApp, "params": d.Params, "secrets": d.Secrets}
	if operation == "upgrade" && e.Replace != nil {
		body["replace"] = e.Replace
	}
	if d.Bindings != nil {
		body["bindings"], body["requirementTypes"] = d.Bindings, requirementTypes(p.manifest, d.Bindings)
	}
	if d.Instances != nil {
		body["instances"] = d.Instances
	}
	if len(e.Own) > 0 {
		body["ownSecrets"] = maps.Clone(e.Own)
	}
	if e.eventsCallback != nil {
		body["eventsCallback"] = e.eventsCallback
	}
	maps.Copy(body, extra)
	obo, err := webhook.MintOBO(p.signer.Private, p.signer.Kid, webhook.OBOClaims{Audience: p.manifest.ID(), OrgID: validateOrg, AppID: validateApp,
		SubscriptionID: e.Sub}, time.Hour, time.Now())
	require.NoError(e.T, err, "minting the %s's token", operation)
	body["obo"], body["idempotencyKey"] = obo, fmt.Sprintf("%s-%d", operation, p.seq)

	waits := e.Cloud.Waits()
	e.Robot.NewCall()
	polls := e.Robot.Polls()
	rec := httptest.NewRecorder()
	p.h.ServeHTTP(rec, p.signer.HookRequest(e.T, "/hook", kittest.Envelope(fmt.Sprintf("nonce-%d", p.seq), time.Now(), body)))
	var doc struct {
		Pending, Redrive    bool
		Absent              *bool
		StatusDetail, Error string
		Outputs, OwnSecrets map[string]string
		Resources           map[string]contract.ResourceOutcome
		Replaces            []string
		LookAgainAt         *time.Time
	}
	require.NoError(e.T, json.Unmarshal(rec.Body.Bytes(), &doc), "the %s answer %s", operation, rec.Body.String())
	if rec.Code < http.StatusBadRequest {
		if e.Own == nil {
			e.Own = map[string]string{}
		}
		maps.Copy(e.Own, doc.OwnSecrets)
	}
	a := Answer{Op: operation, Status: rec.Code, Pending: doc.Pending, Redrive: doc.Redrive, Detail: doc.StatusDetail + doc.Error,
		Waits: e.Cloud.Waits() - waits, RobotPolls: e.Robot.Polls() - polls, Outputs: doc.Outputs, Resources: doc.Resources, Absent: doc.Absent, Replaces: doc.Replaces,
		LookAgainAt: doc.LookAgainAt}
	p.posted = append(p.posted, a)
	return a
}

// Answers is every answer a Post got since the operator last started, oldest first.
func (e *Env) Answers() []Answer {
	if e.hooks == nil {
		return nil
	}
	return slices.Clone(e.hooks.posted)
}

// hookHandler is block-kit's handler over Env.Hooks, or over the cluster serving the dedicated-server manifest while
// Env.Hooks names no manifest, built at the first hook.
func (e *Env) hookHandler() *hooks {
	e.T.Helper()
	if e.hooks != nil {
		return e.hooks
	}
	cfg := e.Hooks
	if cfg.Manifest == nil {
		cfg.Resource, cfg.Manifest = e.Cluster, dedicatedServerManifest
	}
	m, err := contract.ParseManifest(cfg.Manifest)
	require.NoError(e.T, err, "parsing the manifest the hooks are served under")
	if cfg.Observers == nil {
		cfg.Observers, cfg.TypeObservers = map[string]handler.Observer{}, e.Cluster.TypeObservers()
		for name, o := range e.Cluster.Observers() {
			if slices.ContainsFunc(m.Block.Spec.Resources, func(r contract.ManifestResource) bool { return r.Name == name }) {
				cfg.Observers[name] = o
			}
		}
	}
	signer := kittest.NewSigner(e.T, "kid-robot-cluster", 41)
	cfg.JWKSURL = "https://api.mitstack.test/.well-known/jwks.json"
	cfg.PublicKey = func(string) (ed25519.PublicKey, error) { return signer.Public, nil }
	h, err := handler.New(cfg)
	require.NoError(e.T, err, "serving the hooks")
	e.hooks = &hooks{h: h, signer: signer, manifest: m}
	return e.hooks
}

// requirementTypes meets each bound requirement with the first type the manifest lists for it, or with its reference
// where the manifest declares none.
func requirementTypes(m contract.Manifest, bindings map[string]map[string]string) map[string]string {
	types := map[string]string{}
	for ref := range bindings {
		types[ref] = ref
		if i := slices.IndexFunc(m.Block.Spec.Requires, func(q contract.ManifestRequirement) bool { return q.Reference() == ref }); i >= 0 {
			types[ref] = m.Block.Spec.Requires[i].Types[0]
		}
	}
	return types
}

// SettleBudget is how long the platform waits on a call to settle, as the manifest the hooks are served under declares.
func (e *Env) SettleBudget() time.Duration {
	return e.hookHandler().manifest.Block.Spec.Lifecycle.SettleBudget
}

// SettleHooks sends one subscribe, then validates parked 15 seconds doubling to two minutes as the fakes progress,
// re-driving a subscribe whenever a validate asks, and returns the settling answer, or the last subscribe's once stop
// reads true or the settle budget runs out.
func (e *Env) SettleHooks(stop func() bool) Answer {
	e.T.Helper()
	last := e.Post("subscribe")
	for park, began := 15*time.Second, e.Now; last.Pending && last.Err() == nil && e.Now.Sub(began) < e.SettleBudget(); {
		if stop != nil && stop() {
			return last
		}
		e.Now = e.Now.Add(park)
		park = min(2*park, 2*time.Minute)
		e.Progress()
		v := e.Post("validate")
		if !v.Pending || v.Err() != nil {
			return v
		}
		if v.Redrive {
			last, park = e.Post("subscribe"), 15*time.Second
		}
	}
	return last
}

// Driven sends op, then plays the platform within the settle budget: a validate a step and a subscribe when one asks.
func (e *Env) Driven(op string) (first, last Answer) {
	e.T.Helper()
	return e.DrivenUntil(op, nil)
}

// DrivenUntil is Driven that ends early once stop reads true after an answer.
func (e *Env) DrivenUntil(op string, stop func() bool) (first, last Answer) {
	e.T.Helper()
	if first = e.Post(op); first.Err() != nil {
		return first, first
	}
	for park, began := 15*time.Second, e.Now; e.Now.Sub(began) < e.SettleBudget(); {
		if stop != nil && stop() {
			return first, last
		}
		e.await(park)
		park = min(2*park, 2*time.Minute)
		if last = e.Post("validate"); !last.Pending || last.Err() != nil {
			return first, last
		}
		if last.Redrive {
			if redriven := e.Post("subscribe"); redriven.Err() != nil {
				return first, redriven
			}
			park = 15 * time.Second
		}
	}
	return first, last
}

// SettledUpgrade drives an upgrade and requires it and its settle check to succeed and settle.
func (e *Env) SettledUpgrade() Answer {
	e.T.Helper()
	return e.Settled("upgrade")
}

// Settled drives op and requires it and its settle check to succeed and settle.
func (e *Env) Settled(op string) Answer {
	e.T.Helper()
	return e.SettledWatching(op, func() {})
}

// SettledWatching is Settled that calls watch after each answer until the settling one.
func (e *Env) SettledWatching(op string, watch func()) Answer {
	e.T.Helper()
	first, settled := e.DrivenUntil(op, func() bool { watch(); return false })
	require.NoError(e.T, first.Err(), "the %s", op)
	require.NoError(e.T, settled.Err(), "the settle check after the %s", op)
	require.False(e.T, settled.Pending, "the %s did not settle: %s", op, settled.Detail)
	return settled
}

// EventsWith is each progress detail the cluster emitted that starts with prefix.
func (e *Env) EventsWith(prefix string) []string {
	return slices.DeleteFunc(e.EventsSoFar(), func(ev string) bool { return !strings.HasPrefix(ev, prefix) })
}
