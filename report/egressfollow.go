package report

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// EgressCaller is the name the policy writer gives the reach route, which then counts the writer among those an
// admission waits on.
const EgressCaller = "egress-policy"

const (
	// ReachAudience is the audience, beside the platform's origin, of each token that fetches a reach set.
	ReachAudience = "reach"
	// ReportAccount is the node report's service account, whose token the policy writer fetches the reach set under.
	ReportAccount = "mitstack-node-report"
	// A token the platform takes lives ten minutes at most, and the guard's is renewed halfway, which leaves the kubelet
	// minutes to bring the new one into the guard's volume.
	reachTokenLifetime = 10 * time.Minute
	guardTokenRenewal  = reachTokenLifetime / 2
	// The client waits this long past the route's hold, which answers a fetch whose after names the current version only
	// then.
	reachClientMargin = 20 * time.Second
	reachAnswerLimit  = 4 << 20
	// DenyDigestAnnotation on the guard's pod template names its deny list's digest, so a new list restarts the guard.
	DenyDigestAnnotation = "mitstack.dev/egress-deny-digest"
)

// EgressCluster is what the policy writer does in the cluster.
type EgressCluster interface {
	// Token mints a token of account in namespace for audiences, lasting lifetime.
	Token(ctx context.Context, namespace, account string, audiences []string, lifetime time.Duration) (string, error)
	// Apply writes object, a whole Kubernetes object, as the policy writer's own fields.
	Apply(ctx context.Context, object []byte) error
	// RestartGuard sets the guard's pod template annotation to digest, which restarts its pods once the value changes.
	RestartGuard(ctx context.Context, digest string) error
	// NodeAddresses is every address of every node, public ones included.
	NodeAddresses(ctx context.Context) ([]netip.Addr, error)
}

// EgressFollow keeps the guard's Cilium policy, deny list and reach token current with the platform's reach route.
type EgressFollow struct {
	Rules        EgressRules
	Origin       *url.URL
	Subscription string
	// Fixed are the ranges denied whatever the nodes: the pod, service and node network ranges and the control-plane
	// endpoint.
	Fixed   []netip.Prefix
	Cluster EgressCluster
	Client  *http.Client
	Log     io.Writer
	Now     func() time.Time

	applied      string
	guardTokenAt time.Time
	deny         string
}

// Step renews the guard's token when due, rewrites its deny list from the nodes, then fetches the reach route once,
// naming the version last applied, and applies the policy of a new version. A failed step changes nothing it did not
// finish, so the guard keeps its last policy and list, and rules missing a name or rule stop it before any write.
func (f *EgressFollow) Step(ctx context.Context) error {
	if err := f.Rules.check(); err != nil {
		return err
	}
	if err := f.renewGuardToken(ctx); err != nil {
		return err
	}
	if err := f.writeDenyList(ctx); err != nil {
		return err
	}
	job, err := f.fetch(ctx)
	if err != nil {
		return err
	}
	if job.Version == f.applied {
		return nil
	}
	policy, err := GuardPolicy(f.Rules, job, f.Origin)
	if err != nil {
		return err
	}
	if err := f.Cluster.Apply(ctx, policy); err != nil {
		return fmt.Errorf("applying the guard's policy of version %s: %w", job.Version, err)
	}
	f.applied = job.Version
	f.logf("applied the guard's policy of version %s", job.Version)
	return nil
}

// Run takes steps until ctx ends, waiting retry after a failed one.
func (f *EgressFollow) Run(ctx context.Context, retry time.Duration) error {
	for {
		if err := f.Step(ctx); err != nil {
			f.logf("%v", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retry):
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (f *EgressFollow) audiences() []string { return []string{f.Origin.String(), ReachAudience} }

func (f *EgressFollow) renewGuardToken(ctx context.Context) error {
	now := f.Now()
	if !f.guardTokenAt.IsZero() && now.Sub(f.guardTokenAt) < guardTokenRenewal {
		return nil
	}
	token, err := f.Cluster.Token(ctx, components.EgressGuardNamespace, components.EgressGuardName, f.audiences(), reachTokenLifetime)
	if err != nil {
		return fmt.Errorf("minting the guard's reach token: %w", err)
	}
	secret, err := json.Marshal(map[string]any{
		"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
		"metadata":   map[string]any{"name": components.EgressGuardTokenSecret, "namespace": components.EgressGuardNamespace},
		"stringData": map[string]string{components.EgressGuardTokenKey: token},
	})
	if err != nil {
		return err
	}
	if err := f.Cluster.Apply(ctx, secret); err != nil {
		return fmt.Errorf("writing the guard's reach token: %w", err)
	}
	f.guardTokenAt = now
	return nil
}

func (f *EgressFollow) writeDenyList(ctx context.Context) error {
	nodes, err := f.Cluster.NodeAddresses(ctx)
	if err != nil {
		return fmt.Errorf("reading the node addresses the guard denies: %w", err)
	}
	deny := strings.Join(GuardDenyList(f.Fixed, nodes), ",")
	if deny == f.deny {
		return nil
	}
	settings, err := json.Marshal(map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": components.EgressGuardName, "namespace": components.EgressGuardNamespace},
		"data": map[string]string{
			components.EgressGuardOriginKey:       f.Origin.String(),
			components.EgressGuardSubscriptionKey: f.Subscription,
			components.EgressGuardDenyKey:         deny,
		},
	})
	if err != nil {
		return err
	}
	if err := f.Cluster.Apply(ctx, settings); err != nil {
		return fmt.Errorf("writing the guard's deny list: %w", err)
	}
	digest := sha256.Sum256([]byte(deny))
	if err := f.Cluster.RestartGuard(ctx, hex.EncodeToString(digest[:])); err != nil {
		return fmt.Errorf("restarting the guard on its new deny list: %w", err)
	}
	f.deny = deny
	f.logf("the guard denies %s", deny)
	return nil
}

func (f *EgressFollow) fetch(ctx context.Context) (ReachJob, error) {
	token, err := f.Cluster.Token(ctx, components.SnapshotNamespace, ReportAccount, f.audiences(), reachTokenLifetime)
	if err != nil {
		return ReachJob{}, fmt.Errorf("minting the policy writer's reach token: %w", err)
	}
	query := url.Values{"caller": {EgressCaller}}
	if f.applied != "" {
		query.Set("after", f.applied)
	}
	route := f.Origin.JoinPath("v1", "reach", f.Subscription)
	route.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, route.String(), nil)
	if err != nil {
		return ReachJob{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := f.Client.Do(req)
	if err != nil {
		return ReachJob{}, fmt.Errorf("fetching the reach route: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, reachAnswerLimit+1))
	if err != nil {
		return ReachJob{}, fmt.Errorf("reading the reach route's answer: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return ReachJob{}, fmt.Errorf("the reach route answered %d", resp.StatusCode)
	}
	if len(body) > reachAnswerLimit {
		return ReachJob{}, fmt.Errorf("the reach route's answer is past %d bytes", reachAnswerLimit)
	}
	var job ReachJob
	if err := json.Unmarshal(body, &job); err != nil || job.Version == "" {
		return ReachJob{}, fmt.Errorf("the reach route's answer is no reach job")
	}
	return job, nil
}

// NewReachClient is the client the policy writer fetches with, waiting past hold, the route's hold.
func NewReachClient(hold time.Duration) *http.Client {
	return &http.Client{Timeout: hold + reachClientMargin}
}

func (f *EgressFollow) logf(format string, args ...any) {
	_, _ = fmt.Fprintf(f.Log, "egress policy: "+format+"\n", args...)
}
