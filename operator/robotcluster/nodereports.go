package robotcluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
)

// OperatorEventsPath ends the events callback URL a request carries, which the platform serves the node reports beside.
const OperatorEventsPath = "/v1/webhooks/operator-events"

// platformOrigin is where the operator reads the node reports, from the events callback the request carries.
func platformOrigin(ctx context.Context) (string, error) {
	env, ok := events.EnvelopeFrom(ctx)
	if !ok || env.Callback == nil {
		return "", errors.New("the request carries no events callback, so the node reports cannot be read from the platform")
	}
	origin, found := strings.CutSuffix(env.Callback.URL, OperatorEventsPath)
	if !found || !strings.HasPrefix(origin, "https://") {
		return "", fmt.Errorf("the events callback URL is not an https URL ending in %s", OperatorEventsPath)
	}
	return origin, nil
}

// The platform keeps 50 reports of up to 256 KiB each and answers each with its verdict.
const maxNodeReportsBody = 32 << 20

var nodeReportsHTTP = &http.Client{Timeout: 10 * time.Second}

// PlatformReports lists a subscription's node reports from the platform, with the request's events callback token.
type PlatformReports struct{}

func (r PlatformReports) NodeReports(ctx context.Context, _ contract.Desired, subscriptionID string) ([]observe.NodeReport, error) {
	listed, err := r.list(ctx, subscriptionID)
	if err != nil {
		return nil, err
	}
	return listed.reports, nil
}

// EnrolledAt is when the cluster spent its enrolment token, and nil while it has not.
func (r PlatformReports) EnrolledAt(ctx context.Context, _ contract.Desired, subscriptionID string) (*time.Time, error) {
	listed, err := r.list(ctx, subscriptionID)
	if err != nil {
		return nil, err
	}
	if listed.enrolledAt == nil {
		return nil, errors.New("the platform's node reports answer holds no enrolledAt, so whether the cluster enrolled cannot be read")
	}
	var at *time.Time
	if err := json.Unmarshal(listed.enrolledAt, &at); err != nil {
		return nil, fmt.Errorf("decoding the cluster's enrolledAt: %w", err)
	}
	return at, nil
}

type nodeReportList struct {
	reports    []observe.NodeReport
	enrolledAt json.RawMessage
}

// list fails on an answer missing its reports or a report's receivedAt, since either would read as no report at all.
func (PlatformReports) list(ctx context.Context, subscriptionID string) (nodeReportList, error) {
	origin, err := platformOrigin(ctx)
	if err != nil {
		return nodeReportList{}, err
	}
	env, _ := events.EnvelopeFrom(ctx)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/v1/subscriptions/"+url.PathEscape(subscriptionID)+"/node-reports", nil)
	if err != nil {
		return nodeReportList{}, fmt.Errorf("building the node reports request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+env.Callback.Token)
	resp, err := nodeReportsHTTP.Do(req)
	if err != nil {
		return nodeReportList{}, fmt.Errorf("reading the node reports: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nodeReportList{}, fmt.Errorf("the platform answered %d for the node reports", resp.StatusCode)
	}
	var listed struct {
		Reports *[]struct {
			ReceivedAt time.Time       `json:"receivedAt"`
			Body       json.RawMessage `json:"body"`
		} `json:"reports"`
		EnrolledAt json.RawMessage `json:"enrolledAt"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxNodeReportsBody)).Decode(&listed); err != nil {
		return nodeReportList{}, fmt.Errorf("decoding the node reports: %w", err)
	}
	if listed.Reports == nil {
		return nodeReportList{}, errors.New("the platform's node reports answer holds no reports")
	}
	out := nodeReportList{reports: make([]observe.NodeReport, 0, len(*listed.Reports)), enrolledAt: listed.EnrolledAt}
	for i, r := range *listed.Reports {
		if r.ReceivedAt.IsZero() {
			return nodeReportList{}, fmt.Errorf("node report %d of the platform's answer holds no receivedAt", i)
		}
		out.reports = append(out.reports, observe.NodeReport{ReceivedAt: r.ReceivedAt, Body: r.Body})
	}
	return out, nil
}

// reportProblem names why the newest node report or nodes fact since the cluster's last server was created does not read
// each Cloud node, each Cloud worker and the Robot worker Ready by its hostname, or "", counting no node the autoscaler
// left behind with its server gone.
func (k *Cluster) reportProblem(ctx context.Context, d contract.Desired, p controlplane.Plane, st controlplane.State, worker string) string {
	nodes, cloudWorkers := st.Servers[controlplane.RoleNode], st.Servers[pools.RoleCloudWorker]
	last := lastCreated(slices.Concat(nodes, cloudWorkers))
	since := last.UTC().Format(time.RFC3339)
	reports, err := k.cfg.NodeReports(ctx, d, d.SubscriptionID)
	if err != nil {
		return fmt.Sprintf("the node reports since the last node's creation at %s cannot be read: %v", since, err)
	}
	if reports, err = k.withFact(ctx, d, reports, contract.FactNodes, "nodes"); err != nil {
		return fmt.Sprintf("the nodes the cluster states cannot be read: %v", err)
	}
	newest, err := operator.NewestReportNodes(reports, last)
	if err != nil {
		return err.Error()
	}
	if newest == nil {
		return "the cluster has sent no node report since the last node's creation at " + since
	}
	newest = slices.DeleteFunc(newest, func(n operator.ReportedNode) bool { return leftBehind(p, st, n.Name) })
	if worker == "" {
		if len(newest) < len(nodes) {
			return fmt.Sprintf("the newest node report names %d nodes, and the cluster has %d", len(newest), len(nodes))
		}
	} else if want := len(nodes) + 1; len(newest) < want {
		return fmt.Sprintf("the newest node report names %d nodes, and the cluster has %d with its Robot worker", len(newest), want)
	} else if !slices.ContainsFunc(newest, func(n operator.ReportedNode) bool { return n.Name == worker }) {
		return fmt.Sprintf("the newest node report does not name the Robot worker %s", worker)
	}
	for _, n := range newest {
		if !n.Ready {
			return fmt.Sprintf("the newest node report reads node %q not Ready", n.Name)
		}
	}
	return unreportedWorker(newest, cloudWorkers)
}

func lastCreated(servers []controlplane.Server) time.Time {
	var last time.Time
	for _, s := range servers {
		if s.Created.After(last) {
			last = s.Created
		}
	}
	return last
}
