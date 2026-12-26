package robotclustertest

import (
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/require"
)

// Reporting is what sends the node reports of a cluster as its fakes progress.
type Reporting int

const (
	// ReportsEachProgress sends a report at each Progress, so no step waits long for one.
	ReportsEachProgress Reporting = iota
	// ReportsWhenAsked sends one only for a report Job the cluster repository asks for, and no five-minute report.
	ReportsWhenAsked
	// ReportsOnSchedule sends one each report.Interval and plays no asked Job, as a cluster that reads no commit does.
	ReportsOnSchedule
)

// reportingStep is how far the clock moves between two looks at a cluster that does not report at each Progress.
const reportingStep = 15 * time.Second

// askedJob is how far a report Job the cluster repository asks for has come.
type askedJob int

const (
	askedJobCreated askedJob = iota + 1
	askedJobEnded
)

// await lets park pass, ending at the first node report that arrives, which stands for the changed one that wakes a validate.
func (e *Env) await(park time.Duration) {
	e.T.Helper()
	step := park
	if e.Reporting != ReportsEachProgress {
		step = reportingStep
	}
	for sent, until := len(e.Reports), e.Now.Add(park); e.Now.Before(until) && len(e.Reports) == sent; {
		e.Now = e.Now.Add(step)
		e.Progress()
	}
}

// reportDue sends the node reports due now, as Reporting has the cluster send them.
func (e *Env) reportDue() {
	e.T.Helper()
	switch e.Reporting {
	case ReportsWhenAsked:
		e.playAskedReports()
	case ReportsOnSchedule:
		if len(e.Reports) == 0 || e.Now.Sub(e.Reports[len(e.Reports)-1].ReceivedAt) >= report.Interval {
			e.ReportNodes()
		}
	default:
		e.ReportNodes()
	}
}

// playAskedReports has each asked Job report one Progress after Argo CD holds it, once any gateway it waits on serves
// and any release it waits on is applied, and never past its limit.
func (e *Env) playAskedReports() {
	e.T.Helper()
	jobs := testutil.Kind(testutil.Documents(e.T, []byte(e.GitHub.RepoFiles(e.Repo())[report.AskFile])), "Job")
	waitsOn := map[string]string{}
	for _, job := range jobs {
		if env := e.askEnv(job); env["ASK_GATEWAY"] != "" {
			waitsOn[env["ASK_KEY"]] = env["ASK_GATEWAY"]
		}
	}
	for _, job := range jobs {
		ref := testutil.RefOf(e.T, job)
		if !strings.HasPrefix(ref.Name, "mitstack-node-report-") || e.Argo.Object(ref) == nil || e.askedJobs[ref.Name] == askedJobEnded {
			continue
		}
		if e.askedJobs == nil {
			e.askedJobs = map[string]askedJob{}
		}
		if e.askedJobs[ref.Name] == 0 {
			e.askedJobs[ref.Name] = askedJobCreated
			continue
		}
		env := e.askEnv(job)
		until, err := strconv.ParseInt(env["ASK_UNTIL"], 10, 64)
		require.NoError(e.T, err, "the limit of the Job %s", ref.Name)
		if e.Now.Unix() >= until {
			e.askedJobs[ref.Name] = askedJobEnded
			continue
		}
		if address := waitsOn[env["ASK_KEY"]]; address != "" && !e.gatewayServes(address) || !e.applied(e.awaitedBy(env)) {
			continue
		}
		e.askedJobs[ref.Name] = askedJobEnded
		e.ReportNodes()
	}
}

// AwaitedApplications is the marker each Application must list before the cluster sends the report main's request asks
// for once a release is applied, and is empty while it asks for none.
func (e *Env) AwaitedApplications() map[string]string {
	e.T.Helper()
	awaited := map[string]string{}
	for _, job := range testutil.Kind(testutil.Documents(e.T, []byte(e.GitHub.RepoFiles(e.Repo())[report.AskFile])), "Job") {
		maps.Copy(awaited, e.awaitedBy(e.askEnv(job)))
	}
	return awaited
}

func (e *Env) awaitedBy(env map[string]string) (markers map[string]string) {
	e.T.Helper()
	if awaited := env["ASK_APPLICATIONS"]; awaited != "" {
		require.NoError(e.T, json.Unmarshal([]byte(awaited), &markers), "the Applications a report waits on")
	}
	return markers
}

// applied is whether each Application markers names reads Synced and Healthy after a sync that succeeded, and lists its
// marker Synced.
func (e *Env) applied(markers map[string]string) bool {
	e.T.Helper()
	raw, err := e.argoCD()
	require.NoError(e.T, err)
	var state struct {
		Applications []struct {
			Name, Sync, Health string
			Operation          struct{ Phase string }
			Resources          []struct{ Kind, Name, Sync string }
		}
	}
	require.NoError(e.T, json.Unmarshal(raw, &state))
	for _, app := range state.Applications {
		listed := slices.ContainsFunc(app.Resources, func(r struct{ Kind, Name, Sync string }) bool {
			return r.Kind == "ConfigMap" && r.Name == markers[app.Name] && r.Sync == "Synced"
		})
		if app.Sync == "Synced" && app.Health == "Healthy" && app.Operation.Phase == "Succeeded" && listed {
			delete(markers, app.Name)
		}
	}
	return len(markers) == 0
}

func (e *Env) askEnv(job map[string]any) map[string]string {
	e.T.Helper()
	return testutil.ContainerEnv(e.T, testutil.Field(e.T, job, "spec", "template", "spec", "containers", "0"))
}

// gatewayServes is whether the gateway at address answers now: it runs there, GatewayBoots passed since its creation, and
// Failing does not name the address.
func (e *Env) gatewayServes(address string) bool {
	e.T.Helper()
	network := e.Cloud.OnlyNetwork(e.T, e.Plane().Selector())
	return !slices.Contains(e.Failing, address) && slices.ContainsFunc(e.ByRole(controlplane.RoleGateway), func(gw controlplane.Server) bool {
		return gw.Status == controlplane.ServerRunning && gw.Holds(network.ID, address) && !e.Now.Before(gw.Created.Add(e.GatewayBoots))
	})
}

// GatewayTurn is when an Update took each step of one gateway's replacement.
type GatewayTurn struct {
	Old, Successor          controlplane.Server
	Began, Deleted, Created time.Time
}

// GatewayTurns upgrades the cluster, its gateways built from an earlier list, until a report read each successor
// serving, and gives each replacement in the order they began.
func (e *Env) GatewayTurns() []GatewayTurn {
	e.T.Helper()
	old := e.ByRole(controlplane.RoleGateway)
	turns := map[string]*GatewayTurn{}
	upgrade, last := e.DrivenUntil("upgrade", func() bool {
		now := e.ByRole(controlplane.RoleGateway)
		for _, gw := range old {
			held := controlplane.ServersIn(now, gw.Location)
			switch turn := turns[gw.Location]; {
			case turn == nil && len(held) == 1 && held[0].Labels[controlplane.KeyRemovalBegan] != "":
				turns[gw.Location] = &GatewayTurn{Old: gw, Began: e.Now}
			case turn != nil && turn.Deleted.IsZero() && len(held) == 0:
				turn.Deleted = e.Now
			case turn != nil && turn.Created.IsZero() && len(held) == 1 && held[0].ID != gw.ID:
				turn.Successor, turn.Created = held[0], held[0].Created
			}
		}
		return len(e.readServing()) == len(old)
	})
	require.NoError(e.T, upgrade.Err(), "the upgrade")
	require.NoError(e.T, last.Err(), "the upgrade's last answer")
	require.Len(e.T, e.readServing(), len(old), "the successors read serving: %s", last.Detail)
	inOrder := make([]GatewayTurn, 0, len(turns))
	for _, turn := range turns {
		inOrder = append(inOrder, *turn)
	}
	slices.SortFunc(inOrder, func(a, b GatewayTurn) int { return a.Began.Compare(b.Began) })
	return inOrder
}

// readServing is each event that tells a node report read a successor serving.
func (e *Env) readServing() []string {
	return slices.DeleteFunc(e.EventsWith("gateway "), func(event string) bool { return !strings.Contains(event, ", serves: ") })
}

// ReportedBetween is whether a node report arrived later than after and no later than until.
func (e *Env) ReportedBetween(after, until time.Time) bool {
	return slices.ContainsFunc(e.Reports, func(r observe.NodeReport) bool { return r.ReceivedAt.After(after) && !r.ReceivedAt.After(until) })
}

// HeldAsk is the request for a node report the cluster repository's main holds.
func (e *Env) HeldAsk() report.Ask {
	e.T.Helper()
	ask, err := report.ReadAsk([]byte(e.GitHub.RepoFiles(e.Repo())[report.AskFile]))
	require.NoError(e.T, err)
	return ask
}
