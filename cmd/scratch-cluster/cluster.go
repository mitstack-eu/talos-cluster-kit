package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/armor"
	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/callhold"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"go.yaml.in/yaml/v4"
)

const (
	scalewayRegion    = "fr-par"
	scalewayEndpoint  = "https://s3.fr-par.scw.cloud"
	harborRequirement = "harbor-bucket"
	// paramHarborHost carries Harbor's host in the run's request to the run's own Harbor callback; the kit reads no such param.
	paramHarborHost = "harborHost"
	// sslipZone is a public DNS zone that answers a name with the IPv4 address its leftmost address-shaped label spells.
	sslipZone = "sslip.io"
	// noRepositoryID is no repository's, and is listed as pushing since the engine account Job keeps an account only then.
	noRepositoryID = "999999999999999999"
	// Every Cloud pool worker takes this type, in poolLocation unless the run asks for one in every location.
	poolServerType = "cpx32"
	poolLocation   = "fsn1"
	// Harbor needs a cluster that hosts the platform, and the kit refuses one control-plane node for such a cluster.
	controlPlaneSize = 3
	// The control plane and the image builder take the first type Hetzner sells in their location: the kit's default,
	// then one of the same 4 cores and 8 GB, so one type out of stock does not stop a run.
	controlPlaneServerTypes = "cx33,cpx32"

	firstAsk       = 15 * time.Second
	longestAsk     = 2 * time.Minute
	ensureDeadline = 90 * time.Minute
	// redrivesAtOnce bounds the asks in a row with no wait that read the cluster the same, so a kit that reads the same
	// step ready each time cannot spend the rate limit in a tight loop.
	redrivesAtOnce = 3
)

var (
	// longEnsureDeadline leaves room for the kit's own bound on replacing the three gateways one after another.
	longEnsureDeadline = controlplane.GatewayUpgradeBound + ensureDeadline
	// A check opens its access before the wait and still reads through it after.
	adminCertificateLifetime = longEnsureDeadline + 4*time.Hour
)

// scratchConfig is a Cloud-only operator under the scratch block id whose cluster calls the run's stand-in in place of
// the platform.
func scratchConfig(in inputs, toolsImage string) robotcluster.Config {
	cfg := robotcluster.Config{
		Block:                   scratchBlock,
		Boundary:                "mitstack-scratch-cluster-boundary",
		DeclaredSize:            controlPlaneSize,
		DedicatedServerOptional: true,
		Autoscaler:              in.autoscaler,
		GatewayEgressPorts:      in.gatewayEgressPorts,
		PlatformURL:             in.platform,
		ToolsImage:              func() string { return toolsImage },
		MintSecrets:             func(now time.Time) (*nodeconfig.Secrets, error) { return keptSecrets(in.label, now) },
		EmitProgress: func(_ context.Context, detail string) error {
			say("%s", detail)
			return nil
		},
	}
	if in.harbor {
		cfg.Harbor = func(d contract.Desired) (*robotcluster.HarborRequest, error) {
			host := d.Params[paramHarborHost]
			if host == "" {
				return nil, nil
			}
			return &robotcluster.HarborRequest{Host: host, Requirement: harborRequirement,
				Pushers: []components.HarborPusher{{Repository: noRepositoryID, Project: string(in.label)}}}, nil
		}
	}
	return cfg
}

// ingressBalancer is the cluster's ingress load balancer, by the id and the public IPv4 address Hetzner gave it.
type ingressBalancer struct {
	id      int64
	address netip.Addr
}

// harborHost is the name sslip.io resolves to ingress, with the load balancer's id in it, since Let's Encrypt limits the
// certificates of one exact name and Hetzner can give a later cluster the same address, and with no run label, since
// sslip.io answers with the first address a name spells.
func harborHost(ingress ingressBalancer) string {
	return fmt.Sprintf("harbor-%d.%s.%s", ingress.id, strings.ReplaceAll(ingress.address.String(), ".", "-"), sslipZone)
}

// readIngress is the ingress load balancer the kit makes in the gateways' first location before any node, and the zero
// value while Hetzner holds none.
func readIngress(ctx context.Context, hc *hcloud.Client, l runLabel) (ingressBalancer, error) {
	selector := controlplane.Plane{Block: scratchBlock, Subscription: l.subscription()}.RoleSelector(controlplane.RoleIngress)
	found, err := hc.LoadBalancer.AllWithOpts(ctx, hcloud.LoadBalancerListOpts{ListOpts: hcloud.ListOpts{LabelSelector: selector}})
	if err != nil {
		return ingressBalancer{}, fmt.Errorf("reading the cluster's ingress load balancer %s: %w", selector, err)
	}
	for _, lb := range found {
		if lb.Location == nil || lb.Location.Name != controlplane.GatewayLocation || !lb.PublicNet.Enabled {
			continue
		}
		if address, ok := netip.AddrFromSlice(lb.PublicNet.IPv4.IP); ok {
			return ingressBalancer{id: lb.ID, address: address.Unmap()}, nil
		}
	}
	return ingressBalancer{}, nil
}

// scratchContext carries the events callback the platform would send, naming the stand-in, so the kit reads the node
// reports back from it.
func scratchContext(ctx context.Context, in inputs) context.Context {
	return events.WithEnvelope(ctx, events.Envelope{SubscriptionID: in.label.subscription(),
		Callback: &events.Callback{URL: in.platform + robotcluster.OperatorEventsPath, Token: in.platformToken}})
}

// operationSubscribe is the operation of the platform's call that builds a subscription or carries it on.
const operationSubscribe = "subscribe"

// askOperation makes the run's first call to a cluster the kit already reads an upgrade, as the platform's is when a
// running subscription's kit changes, since only an upgrade replaces gateways built from an earlier tools image.
func askOperation(first bool, read contract.State) string {
	if first && read != contract.Absent {
		return robotcluster.OperationUpgrade
	}
	return operationSubscribe
}

// withOperation is ctx with its envelope's operation set to op.
func withOperation(ctx context.Context, op string) context.Context {
	env, _ := events.EnvelopeFrom(ctx)
	env.Operation = op
	return events.WithEnvelope(ctx, env)
}

// scratchRequest is the request the platform would send for the run's subscription, holding Harbor off until ingress has
// an address, and binding the bucket the run asks Scaleway for, made or not, only for Harbor on a bucket.
func scratchRequest(in inputs, recipient []byte, own map[string]string, ingress ingressBalancer) contract.Desired {
	locations := []string{poolLocation}
	if in.everyLocation {
		locations = controlplane.Locations
	}
	workers := len(locations)
	mostWorkers := workers
	if in.autoscaler {
		// A pool whose maximum equals its minimum gives the autoscaler no server to order for a waiting pod.
		mostWorkers++
	}
	d := contract.Desired{
		Identity: contract.Identity{SubscriptionID: in.label.subscription(), BlockID: scratchBlock},
		Params: map[string]string{
			"appName": string(in.label), "controlPlaneSize": strconv.Itoa(controlPlaneSize), "serverType": controlPlaneServerTypes,
			"cloudPoolServerTypes": poolServerType, "cloudPoolLocations": strings.Join(locations, ","),
			"cloudPoolMin": strconv.Itoa(workers), "cloudPoolMax": strconv.Itoa(mostWorkers), "cloudPoolIdleMinutes": "15",
			robotcluster.ParamHostsPlatform: "true", robotcluster.ParamRecipient: string(recipient),
		},
		Secrets: map[string]map[string]string{
			"hetzner": {"api_token": in.hetznerToken},
			"github":  {"token": in.githubToken, "owner": in.githubOwner},
		},
		OwnSecrets: own,
		Bindings:   telemetryBinding(in),
	}
	if in.routeKeeper {
		d.Params[robotcluster.ParamRouteKeeper] = "true"
	}
	if !in.harbor || !ingress.address.IsValid() {
		return d
	}
	d.Params["harbor"], d.Params[paramHarborHost] = "true", harborHost(ingress)
	if !in.harborOnDisk {
		d.Bindings[harborRequirement] = map[string]string{
			"bucket": in.label.harborBucket(), "bucketRegion": scalewayRegion, "bucketEndpoint": scalewayEndpoint}
	}
	return d
}

// buildDeadline is how long a run waits for the cluster to read present, given what the kit read before its first call.
func buildDeadline(in inputs, read contract.State) time.Duration {
	if in.everyLocation || askOperation(true, read) == robotcluster.OperationUpgrade {
		return longEnsureDeadline
	}
	return ensureDeadline
}

// neverPresent is the failure of a run that waited limit for the cluster to stand at commit.
func neverPresent(limit time.Duration, commit string) error {
	return fmt.Errorf("the kit never read the cluster present within %s, so each check reads what still runs, which may be the "+
		"release before %s, and a pass proves nothing about %s", limit, commit, commit)
}

// buildCluster stops waiting for the cluster after buildDeadline and still runs the checks, so a stuck build shows
// which component held it, then fails.
func buildCluster(ctx context.Context, in inputs) (result error) {
	dir := stateDir(in.label)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	recipient, err := keptRecipient(dir)
	if err != nil {
		return err
	}
	ownFile := filepath.Join(dir, "own-secrets.json")
	own, err := readJSON[map[string]string](ownFile)
	if err != nil {
		return err
	}
	if in.platform, in.platformToken, err = ensureStandIn(ctx, in); err != nil {
		return fmt.Errorf("the stand-in for the platform: %w", err)
	}
	defer sayStandInLog(ctx, in)
	ctx = scratchContext(ctx, in)
	cluster := robotcluster.New(scratchConfig(in, in.toolsImage))
	hc := hetzner(in)
	outage := newZoneOutage(in, hc, dir)
	defer func() { result = outage.end(ctx, result) }()
	if err := outage.resume(ctx); err != nil {
		return err
	}
	ingress, err := harborIngress(ctx, hc, in)
	if err != nil {
		return err
	}
	through, err := callsThroughCluster(ctx, hc, in)
	if err != nil {
		return err
	}
	defer through.close()
	before, err := cluster.Observe(withOperation(ctx, operationSubscribe), scratchRequest(in, recipient, own, ingress))
	if err != nil {
		return fmt.Errorf("the kit's Observe before the first call: %w", err)
	}
	if err := through.checkKitUsesIt(); err != nil {
		return err
	}
	var upgrade engineUpgrade
	if in.harbor && askOperation(true, before.State) == robotcluster.OperationUpgrade {
		upgrade = beforeEngineUpgrade(ctx, func(ctx context.Context) (*access, error) { return openAccess(ctx, in) },
			manifestsOf(in))
	}
	// The commit counts as begun and the reads start only once OpenBao is ready, so neither covers the time before the
	// Update.
	if err := beginUpdate(ctx, dir, in.commit, outage); err != nil {
		return err
	}
	limit := buildDeadline(in, before.State)
	deadline := time.Now().Add(limit)
	var unfinished error
	unanswered, atOnce, reading, first, harborNamed := 0, 0, "", true, ""
	readout := newCertificateReadout(say, func(ctx context.Context) (*access, error) { return openAccess(ctx, in) })
	defer readout.close()
	following, stopFollowing := context.WithCancel(ctx)
	defer stopFollowing()
	news := followReports(following, in, say)
	failures := kitFailures{through: through}
	for {
		// The ask about to start reads any report received before it.
		forgetReport(news)
		if ingress, err = harborIngress(ctx, hc, in); err != nil {
			return err
		}
		d := scratchRequest(in, recipient, own, ingress)
		if host := d.Params[paramHarborHost]; host != harborNamed {
			say("Harbor serves at %s, which sslip.io resolves to the ingress load balancer's address", host)
			harborNamed = host
		}
		if d.Replace, err = outage.replace(ctx); err != nil {
			return err
		}
		// Only an upgrade's call carries the worker a run replaces.
		op := askOperation(first || len(d.Replace) > 0, before.State)
		if first && op == robotcluster.OperationUpgrade {
			say("the kit reads the cluster %s already, so the first call is an upgrade, which replaces any gateway built from an earlier tools image",
				before.State)
		}
		first = false
		kept, err := cluster.EnsureOwning(withOperation(ctx, op), d)
		if len(kept) > 0 {
			own = kept
			if err := writeJSON(ownFile, own); err != nil {
				return err
			}
		}
		var waiting *handler.Waiting
		if err != nil && !errors.As(err, &waiting) {
			if err := failures.next(ctx, fmt.Errorf("the kit's Ensure: %w", err)); err != nil {
				return err
			}
			// A caller repeats the call that failed, so an upgrade stays one.
			first = op == robotcluster.OperationUpgrade
			continue
		}
		redrive := false
		if err == nil {
			obs, err := cluster.Observe(withOperation(ctx, operationSubscribe), scratchRequest(in, recipient, own, ingress))
			if err != nil {
				if err := failures.next(ctx, fmt.Errorf("the kit's Observe: %w", err)); err != nil {
					return err
				}
				continue
			}
			failures.answered()
			if obs.State == contract.Present {
				say("the cluster stands: %s", obs.StatusDetail)
				if err := standsAt(dir, in.commit); err != nil {
					return err
				}
				break
			}
			say("the cluster reads %s: %s", obs.State, obs.StatusDetail)
			if releaseUnread(obs.StatusDetail) {
				readout.pass(ctx)
			}
			redrive = obs.Redrive
			if redrive {
				atOnce, reading = sameReadingInARow(atOnce, reading, obs.StatusDetail), obs.StatusDetail
			}
		} else {
			failures.answered()
			say("waiting: %v", err)
		}
		if !redrive {
			atOnce, reading = 0, ""
		}
		if time.Now().After(deadline) {
			unfinished = neverPresent(limit, in.commit)
			say("%v", unfinished)
			break
		}
		if err := askAgainOnReport(ctx, askDelay(err, redrive, unanswered, atOnce), news, say); err != nil {
			return err
		}
		if redrive {
			unanswered = 0
		} else {
			unanswered++
		}
	}
	stopFollowing()
	through.close()
	outage.updated(ctx)
	access, err := openAccess(ctx, in)
	if err != nil {
		return errors.Join(unfinished, err)
	}
	defer access.close()
	stood := unfinished == nil
	outage.replaced(ctx, access, stood)
	unfinished = errors.Join(unfinished, refuseMentions(ctx, access))
	if in.harbor {
		unfinished = errors.Join(unfinished, checkHarbor(ctx, in, access, upgrade))
	} else {
		unfinished = errors.Join(unfinished, checkApplications(ctx, access))
	}
	if in.harborSlowPush > 0 {
		unfinished = errors.Join(unfinished, checkSlowPush(ctx, in, access, harborNamed))
	}
	unfinished = errors.Join(unfinished, checkGatewayEgress(ctx, in, access))
	unfinished = errors.Join(unfinished, checkTelemetry(ctx, in, access))
	unfinished = errors.Join(unfinished, checkEgressGuard(ctx, in, access))
	unfinished = errors.Join(unfinished, checkPodSecurityRules(ctx, in, access))
	outage.check(ctx, access, stood, kitCalls{
		observe: func(ctx context.Context) (contract.Observation, error) {
			return cluster.Observe(withOperation(ctx, operationSubscribe), scratchRequest(in, recipient, own, ingress))
		},
		repair: func(ctx context.Context) error {
			kept, err := cluster.EnsureOwning(withOperation(ctx, operationSubscribe), scratchRequest(in, recipient, own, ingress))
			if len(kept) > 0 {
				own = kept
				return errors.Join(err, writeJSON(ownFile, own))
			}
			return err
		},
		reported: func(ctx context.Context) (time.Time, error) { return newestReport(ctx, in) },
	})
	return unfinished
}

// newestReport is when the platform's stand-in received the cluster's newest node report, and the zero time while it
// holds none.
func newestReport(ctx context.Context, in inputs) (time.Time, error) {
	reports, err := robotcluster.PlatformReports{}.NodeReports(ctx, contract.Desired{}, in.label.subscription())
	if err != nil {
		return time.Time{}, err
	}
	newest := operator.NewestReport(reports, time.Time{})
	if newest == nil {
		return time.Time{}, nil
	}
	return newest.ReceivedAt, nil
}

// harborIngress is the ingress load balancer a run with Harbor names Harbor by, read before each call since the kit
// makes that load balancer in its first steps; a run without Harbor reads nothing.
func harborIngress(ctx context.Context, hc *hcloud.Client, in inputs) (ingressBalancer, error) {
	if !in.harbor {
		return ingressBalancer{}, nil
	}
	return readIngress(ctx, hc, in.label)
}

// sameReadingInARow counts the asks in a row on which the kit read the cluster the same, so a step that moves the
// cluster on starts the count again.
func sameReadingInARow(count int, last, now string) int {
	if now != last {
		return 0
	}
	return count + 1
}

// askDelay re-drives at once on Redrive as the engine does, up to redrivesAtOnce asks in a row that read the cluster
// the same, and otherwise spaces the asks, since each spends calls of the scratch account's rate limit.
func askDelay(err error, redrive bool, unanswered, atOnce int) time.Duration {
	if redrive {
		if atOnce < redrivesAtOnce {
			return 0
		}
		return callhold.Grow(firstAsk, longestAsk, atOnce-redrivesAtOnce)
	}
	var waiting *handler.Waiting
	if errors.As(err, &waiting) && !waiting.LookAgainAt.IsZero() {
		return time.Until(waiting.LookAgainAt)
	}
	return callhold.Grow(firstAsk, longestAsk, unanswered)
}

// askAgain waits wait, or until ctx ends.
func askAgain(ctx context.Context, wait time.Duration) error {
	return askAgainOnReport(ctx, wait, nil, nil)
}

// keptSecrets mints the cluster's keys once and keeps them, so the run can sign its own admin kubeconfig.
func keptSecrets(label runLabel, now time.Time) (*nodeconfig.Secrets, error) {
	file := filepath.Join(stateDir(label), "talos-secrets.yaml")
	if data, err := os.ReadFile(file); err == nil {
		return nodeconfig.ParseSecrets(data)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	minted, err := nodeconfig.NewSecrets(now)
	if err != nil {
		return nil, err
	}
	data, err := minted.Bytes()
	if err != nil {
		return nil, err
	}
	return minted, os.WriteFile(file, data, 0o600)
}

// keptRecipient is the public half of a PGP key the run keeps, which the cluster encrypts its recovery files to.
func keptRecipient(dir string) ([]byte, error) {
	public := filepath.Join(dir, "recipient.asc")
	if data, err := os.ReadFile(public); !errors.Is(err, os.ErrNotExist) {
		return data, err
	}
	entity, err := openpgp.NewEntity("scratch-cluster", "", "scratch-cluster@scratch.invalid", nil)
	if err != nil {
		return nil, err
	}
	var private, pub bytes.Buffer
	for _, out := range []struct {
		buf       *bytes.Buffer
		blockType string
		write     func(io.Writer) error
	}{
		{&private, openpgp.PrivateKeyType, func(w io.Writer) error { return entity.SerializePrivate(w, nil) }},
		{&pub, openpgp.PublicKeyType, func(w io.Writer) error { return entity.Serialize(w) }},
	} {
		w, err := armor.Encode(out.buf, out.blockType, nil)
		if err != nil {
			return nil, err
		}
		if err := out.write(w); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "recovery-key.asc"), private.Bytes(), 0o600); err != nil {
		return nil, err
	}
	return pub.Bytes(), os.WriteFile(public, pub.Bytes(), 0o600)
}

// adminKubeconfig signs a short-lived system:masters certificate with the cluster's Kubernetes CA, for server reached
// through the tunnel and checked under serverName.
func adminKubeconfig(bundle []byte, server, serverName string, now time.Time) ([]byte, error) {
	return adminKubeconfigFor(adminCertificateLifetime, bundle, server, serverName, now)
}

func adminKubeconfigFor(lifetime time.Duration, bundle []byte, server, serverName string, now time.Time) ([]byte, error) {
	var b secrets.Bundle
	if err := yaml.Unmarshal(bundle, &b); err != nil {
		return nil, fmt.Errorf("reading the cluster's secrets: %w", err)
	}
	if b.Certs == nil || b.Certs.K8s == nil || len(b.Certs.K8s.Crt) == 0 {
		return nil, errors.New("the cluster's secrets hold no Kubernetes CA")
	}
	caBlock, _ := pem.Decode(b.Certs.K8s.Crt)
	keyBlock, _ := pem.Decode(b.Certs.K8s.Key)
	if caBlock == nil || keyBlock == nil {
		return nil, errors.New("the Kubernetes CA is no PEM certificate and key")
	}
	ca, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		return nil, err
	}
	caKey, err := parsePrivateKey(keyBlock.Bytes)
	if err != nil {
		return nil, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		return nil, err
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "scratch-cluster-admin", Organization: []string{"system:masters"}},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(lifetime),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, key.Public(), caKey)
	if err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	const name = "scratch-cluster"
	return json.Marshal(map[string]any{
		"apiVersion": "v1", "kind": "Config", "current-context": name,
		"clusters": []any{map[string]any{"name": name, "cluster": map[string]any{
			"server": server, "tls-server-name": serverName, "certificate-authority-data": b.Certs.K8s.Crt}}},
		"users": []any{map[string]any{"name": name, "user": map[string]any{
			"client-certificate-data": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			"client-key-data":         pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})}}},
		"contexts": []any{map[string]any{"name": name, "context": map[string]any{"cluster": name, "user": name}}},
	})
}

func parsePrivateKey(der []byte) (crypto.Signer, error) {
	if key, err := x509.ParsePKCS8PrivateKey(der); err == nil {
		if signer, ok := key.(crypto.Signer); ok {
			return signer, nil
		}
	}
	if key, err := x509.ParseECPrivateKey(der); err == nil {
		return key, nil
	}
	if key, err := x509.ParsePKCS1PrivateKey(der); err == nil {
		return key, nil
	}
	return nil, errors.New("the Kubernetes CA's key is no PKCS#8, EC or PKCS#1 key")
}

func readJSON[T any](file string) (T, error) {
	var v T
	data, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return v, nil
	}
	if err != nil {
		return v, err
	}
	return v, json.Unmarshal(data, &v)
}

func writeJSON(file string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(file, data, 0o600)
}
