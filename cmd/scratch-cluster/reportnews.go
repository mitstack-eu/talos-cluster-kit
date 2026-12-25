package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
)

// nextReport is the stand-in's word that it took a report whose content changed.
type nextReport struct {
	ReceivedAt time.Time `json:"receivedAt"`
}

// nextReportHTTP outlasts the time the stand-in holds a fetch.
var nextReportHTTP = &http.Client{Timeout: egressnames.ReachHoldLimit + 30*time.Second}

// changedReportAfter is the newest of reports received after after whose content differs from the report before it, as
// the platform compares them, which leaves out when a report was made.
func changedReportAfter(reports []storedReport, after time.Time) (time.Time, bool) {
	for i := len(reports) - 1; i >= 0 && reports[i].ReceivedAt.After(after); i-- {
		if i == 0 || !sameContent(reports[i-1].Body, reports[i].Body) {
			return reports[i].ReceivedAt, true
		}
	}
	return time.Time{}, false
}

func sameContent(a, b json.RawMessage) bool {
	return reflect.DeepEqual(reportContent(a), reportContent(b))
}

func reportContent(raw json.RawMessage) any {
	// takeReport keeps valid JSON alone, so nothing here fails to decode.
	content, _ := decodeReport(raw)
	if members, ok := content.(map[string]any); ok {
		delete(members, "madeAt")
	}
	return content
}

// serveNextReport holds the run's fetch until a report received after the time it names changed the content, and answers
// 204 once the hold ends without one.
func (s *standIn) serveNextReport(w http.ResponseWriter, r *http.Request) {
	if !s.fromTheRun(w, r) {
		return
	}
	var after time.Time
	if named := r.URL.Query().Get("after"); named != "" {
		var err error
		if after, err = time.Parse(time.RFC3339Nano, named); err != nil {
			answer(w, http.StatusBadRequest, map[string]string{"error": "after is no RFC 3339 time"})
			return
		}
	}
	hold := time.NewTimer(s.reachHold)
	defer hold.Stop()
	for held := false; ; held = true {
		s.mu.Lock()
		received, found := changedReportAfter(s.reports, after)
		// Every report closes reachChanged, since any may change the reach set.
		taken := s.reachChanged
		s.mu.Unlock()
		if found {
			answer(w, http.StatusOK, nextReport{ReceivedAt: received})
			return
		}
		if !held && s.onHold != nil {
			s.onHold()
		}
		select {
		case <-taken:
		case <-hold.C:
			w.WriteHeader(http.StatusNoContent)
			return
		case <-r.Context().Done():
			return
		}
	}
}

// followReports hands over when the stand-in received each report that changed the content, keeping the newest alone,
// until ctx ends. A fetch that fails is made again after firstAsk, and the run then asks the kit on its timer.
func followReports(ctx context.Context, in inputs, logf func(format string, args ...any)) <-chan time.Time {
	news := make(chan time.Time, 1)
	go func() {
		var after time.Time
		for ctx.Err() == nil {
			received, err := fetchNextReport(ctx, in, after)
			switch {
			case ctx.Err() != nil:
				return
			case err != nil:
				logf("the run asks the kit on its timer alone, since it cannot follow the node reports: %v", err)
				_ = askAgain(ctx, firstAsk)
			case !received.IsZero():
				after = received
				forgetReport(news)
				news <- received
			}
		}
	}()
	return news
}

// forgetReport drops the report news holds, if any.
func forgetReport(news <-chan time.Time) {
	select {
	case <-news:
	default:
	}
}

// fetchNextReport is when the stand-in received the newest report after after that changed the content, or the zero time
// when it held the fetch to its end without one.
func fetchNextReport(ctx context.Context, in inputs, after time.Time) (time.Time, error) {
	from := in.platform + "/v1/subscriptions/" + in.label.subscription() + "/node-reports/next?after=" + url.QueryEscape(after.Format(time.RFC3339Nano))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, from, nil)
	if err != nil {
		return time.Time{}, err
	}
	resp, err := nextReportHTTP.Do(req)
	if err != nil {
		return time.Time{}, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNoContent:
		return time.Time{}, nil
	case http.StatusOK:
	default:
		return time.Time{}, fmt.Errorf("the stand-in answered %d for its next node report", resp.StatusCode)
	}
	var next nextReport
	if err := json.NewDecoder(resp.Body).Decode(&next); err != nil {
		return time.Time{}, fmt.Errorf("decoding the stand-in's next node report: %w", err)
	}
	return next.ReceivedAt, nil
}

// askAgainOnReport waits as askAgain does, and ends the wait early at a report from news, as the platform wakes a parked
// job, saying when the stand-in received it.
func askAgainOnReport(ctx context.Context, wait time.Duration, news <-chan time.Time, logf func(format string, args ...any)) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	case received := <-news:
		logf("asking the kit again before the wait is over: the cluster sent a changed node report, received at %s", received.Format(time.RFC3339))
		return nil
	}
}
