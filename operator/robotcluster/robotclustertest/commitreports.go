package robotclustertest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
)

// CommitReport is one commit the operator tells the platform it landed.
type CommitReport struct{ Repository, Commit string }

// ReportCommits has a fake platform answer each commit report with status, and returns the reports it was sent.
func (e *Env) ReportCommits(status int) func() []CommitReport {
	e.T.Helper()
	var reports []CommitReport
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method+" "+r.URL.Path != "POST /v1/gitops-commits" || r.Header.Get("Authorization") != "Bearer callback-token" {
			return
		}
		var sent CommitReport
		_ = json.NewDecoder(r.Body).Decode(&sent)
		with(&e.mu, func() { reports = append(reports, sent) })
		w.WriteHeader(status)
	}))
	e.T.Cleanup(platform.Close)
	e.eventsCallback = map[string]string{"url": platform.URL + "/v1/webhooks/operator-events", "token": "callback-token"}
	return func() []CommitReport {
		e.mu.Lock()
		defer e.mu.Unlock()
		return slices.Clone(reports)
	}
}

// LandedReports is a report of each commit to the cluster repository, oldest first, but those that wrote one file alone,
// as seeding does, which the fake records without a SHA.
func (e *Env) LandedReports() (landed []CommitReport) {
	for _, c := range e.GitHub.Commits(e.Repo()) {
		if c.SHA != "" {
			landed = append(landed, CommitReport{Repository: e.Repo(), Commit: c.SHA})
		}
	}
	return landed
}
