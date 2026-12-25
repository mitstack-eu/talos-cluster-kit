package robotclustertest

import (
	"slices"
	"strconv"
	"strings"
	"time"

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

// await lets park pass, ending at the first node report that arrives, since one wakes the platform's next validate.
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

// playAskedReports sends the report of each asked Job that Argo CD holds, one Progress after it created the Job. A Job
// that waits on a gateway reports once that gateway serves, and one past its limit ends with no report.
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
		if address := waitsOn[env["ASK_KEY"]]; address != "" && !e.gatewayServes(address) {
			continue
		}
		e.askedJobs[ref.Name] = askedJobEnded
		e.ReportNodes()
	}
}

func (e *Env) askEnv(job map[string]any) map[string]string {
	e.T.Helper()
	return testutil.ContainerEnv(e.T, testutil.Field(e.T, job, "spec", "template", "spec", "containers", "0"))
}

// gatewayServes is whether the gateway at address answers now: it runs there, and GatewayBoots passed since its creation.
func (e *Env) gatewayServes(address string) bool {
	e.T.Helper()
	network := e.Cloud.OnlyNetwork(e.T, e.Plane().Selector())
	return !slices.Contains(e.Failing, address) && slices.ContainsFunc(e.ByRole(controlplane.RoleGateway), func(gw controlplane.Server) bool {
		return gw.Status == controlplane.ServerRunning && gw.Holds(network.ID, address) && !e.Now.Before(gw.Created.Add(e.GatewayBoots))
	})
}
