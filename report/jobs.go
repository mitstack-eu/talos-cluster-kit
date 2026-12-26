package report

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Applied is what Argo CD keeps of an object an Application applied: its health, and the message of one that is not
// healthy.
type Applied struct{ Health, Message string }

// AppliedJob is what Argo CD keeps of a Job an Application applied.
type AppliedJob = Applied

const (
	// JobCompleted and JobFailed are the health Argo CD reads of a Job that completed and of one that failed.
	JobCompleted = healthy
	JobFailed    = "Degraded"
	jobKind      = "Job"
	healthy      = "Healthy"
)

// AppliedJobs reads Argo CD's health of each Job application applied, and false when r lacks the application or any
// object's health.
func (r Read) AppliedJobs(application string) (map[string]AppliedJob, bool, error) {
	return r.AppliedResources(application, jobKind)
}

// AppliedResources reads Argo CD's health of each object of kind that application applied, and false when r lacks the
// application or any object's health, failing on one whose name, health or message is not text, which no reading of a
// failed Job may pass for one with no health.
func (r Read) AppliedResources(application, kind string) (map[string]Applied, bool, error) {
	resources, readable, err := r.resources(application, func(res map[string]any) bool { return res["kind"] == kind })
	if err != nil || !readable {
		return nil, false, err
	}
	applied := map[string]Applied{}
	for _, res := range resources {
		applied[res.Name] = res.Applied
	}
	return applied, true, nil
}

// Resource is an object an Application applied, as Argo CD keeps it.
type Resource struct {
	Kind, Namespace, Name string
	Applied
}

// UnhealthyResources reads each object application applied that has a health other than Healthy, and false when r lacks
// the application or any object's health; an object of a kind with no health is not one.
func (r Read) UnhealthyResources(application string) ([]Resource, bool, error) {
	return r.resources(application, func(res map[string]any) bool { return res["health"] != nil && res["health"] != healthy })
}

// resources reads each object application applied that wanted accepts, under the rules AppliedResources gives.
func (r Read) resources(application string, wanted func(map[string]any) bool) ([]Resource, bool, error) {
	var body struct {
		ArgoCD struct {
			Applications []struct {
				Name      string            `json:"name"`
				Resources *[]map[string]any `json:"resources"`
			} `json:"applications"`
		} `json:"argocd"`
	}
	if err := json.Unmarshal(r.Body, &body); err != nil {
		return nil, false, fmt.Errorf("the node report read at %s cannot be read: %w", stamp(r.At), err)
	}
	for _, app := range body.ArgoCD.Applications {
		if app.Name != application || app.Resources == nil {
			continue
		}
		var applied []Resource
		for _, res := range *app.Resources {
			health, kept := res["health"]
			if !kept {
				return nil, false, nil
			}
			if !wanted(res) {
				continue
			}
			kind, _ := res["kind"].(string)
			namespace, _ := res["namespace"].(string)
			name, nameIsText := res["name"].(string)
			status, healthIsText := health.(string)
			message, messageIsText := res["message"].(string)
			if !nameIsText || (health != nil && !healthIsText) || (res["message"] != nil && !messageIsText) {
				return nil, false, fmt.Errorf("the node report read at %s gives the %s %v the Application %s applied a name, health or message that is not text",
					stamp(r.At), kind, res["name"], application)
			}
			applied = append(applied, Resource{Kind: kind, Namespace: namespace, Name: name, Applied: Applied{Health: status, Message: message}})
		}
		return applied, true, nil
	}
	return nil, false, nil
}

// Application is Argo CD's reading of one Application, as a node report gives it.
type Application struct {
	Name, Health, Sync string
	// Revision is the commit Argo CD last compared the Application against, empty while the report gives none.
	Revision string
	// LastSync is the phase of Argo CD's last sync of the Application, empty while the report gives none.
	LastSync string
}

// Applications reads each Argo CD Application the report lists, in the report's order.
func (r Read) Applications() ([]Application, error) {
	var body struct {
		ArgoCD struct {
			Applications []struct {
				Name, Health, Sync, Revision string
				Operation                    *struct{ Phase string }
			} `json:"applications"`
		} `json:"argocd"`
	}
	if err := json.Unmarshal(r.Body, &body); err != nil {
		return nil, fmt.Errorf("the node report read at %s cannot be read: %w", stamp(r.At), err)
	}
	apps := make([]Application, len(body.ArgoCD.Applications))
	for i, a := range body.ArgoCD.Applications {
		apps[i] = Application{Name: a.Name, Health: a.Health, Sync: a.Sync, Revision: a.Revision}
		if a.Operation != nil {
			apps[i].LastSync = a.Operation.Phase
		}
	}
	return apps, nil
}

// UnreadJobs says that r carries no health of what application applied, for a wait or a refusal to name.
func (r Read) UnreadJobs(application string) string {
	return fmt.Sprintf("the node report read at %s carries no health of what the Application %s applied", stamp(r.At), application)
}

var attemptSuffix = regexp.MustCompile(`^[a-z0-9]{5}$`)

// JobFailure is the message a failed attempt's pod of the Job left in the report, and empty while none left one.
func (r Read) JobFailure(namespace, job string) (string, error) {
	m, err := r.members()
	if err != nil {
		return "", err
	}
	for _, p := range m.Pods {
		suffix, ok := strings.CutPrefix(p.Name, job+"-")
		if !ok || p.Namespace != namespace || p.Phase != "Failed" || !attemptSuffix.MatchString(suffix) {
			continue
		}
		for _, c := range p.Containers {
			if c.Message != "" {
				return c.Message, nil
			}
		}
	}
	return "", nil
}

var scheduledRun = regexp.MustCompile(`^([0-9]+)-[a-z0-9]{5}$`)

// ScheduledFailure is the message the pod of the CronJob's newest finished run left in the report when that run failed,
// and empty when it succeeded or none has finished; a run's Job is named for the minute it was scheduled.
func (r Read) ScheduledFailure(namespace, cronJob string) (string, error) {
	m, err := r.members()
	if err != nil {
		return "", err
	}
	var newest *reportedPod
	newestMinute := -1
	for i, p := range m.Pods {
		suffix, ok := strings.CutPrefix(p.Name, cronJob+"-")
		run := scheduledRun.FindStringSubmatch(suffix)
		if !ok || run == nil || p.Namespace != namespace || !p.finished() {
			continue
		}
		if minute, err := strconv.Atoi(run[1]); err == nil && minute > newestMinute {
			newest, newestMinute = &m.Pods[i], minute
		}
	}
	if newest == nil || newest.Phase != "Failed" {
		return "", nil
	}
	for _, c := range newest.Containers {
		if c.Message != "" {
			return c.Message, nil
		}
	}
	return "", nil
}

// ListedNodes reads every Node object the report lists, serving when it reads Ready.
func (r Read) ListedNodes() ([]Member, error) {
	m, err := r.members()
	if err != nil {
		return nil, err
	}
	out := make([]Member, 0, len(m.Nodes))
	for _, n := range m.Nodes {
		out = append(out, Member{Name: n.Name, Reading: r.reading(n.Ready)})
	}
	return out, nil
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }
