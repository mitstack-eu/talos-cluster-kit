package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

const (
	// The platform's own keepalive, of which the push listener misses three before it drops a stream.
	signalKeepalive = 15 * time.Second
	// The platform ends a stream as its token expires, which is ten minutes after the listener mints it.
	signalStreamLimit = 10 * time.Minute
	maxCommitReport   = 4 << 10
)

// The platform refuses a commit report whose repository or commit has another form.
var (
	fullRepositoryName = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9]|-[A-Za-z0-9]){0,38}/[A-Za-z0-9._-]{1,100}$`)
	fullCommitID       = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

// landedSignal is a commit the run's kit reported, as the stream names it.
type landedSignal struct {
	id         int64
	Repository string `json:"repository"`
	Commit     string `json:"commit"`
}

// takeCommit keeps a commit the run's kit reports and wakes each open stream.
func (s *standIn) takeCommit(w http.ResponseWriter, r *http.Request) {
	if source(r) != s.run {
		answer(w, http.StatusForbidden, map[string]string{"error": "only the run's own address reports a commit"})
		return
	}
	var landed landedSignal
	err := json.NewDecoder(io.LimitReader(r.Body, maxCommitReport)).Decode(&landed)
	if err != nil || !fullRepositoryName.MatchString(landed.Repository) || !fullCommitID.MatchString(landed.Commit) {
		answer(w, http.StatusBadRequest, map[string]string{"error": "the commit report must be a JSON object with repository as owner/name and commit as a full lowercase commit id"})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Numbered by the clock, since a restarted stand-in holds no earlier signal while the listener still names the last.
	landed.id = max(s.now().UnixMilli(), s.lastSignalLocked()+1)
	s.signals = append(s.signals, landed)
	close(s.signalled)
	s.signalled = make(chan struct{})
	answer(w, http.StatusAccepted, map[string]int64{"id": landed.id})
}

// lastSignalLocked is the id of the newest signal, and 0 with none; the caller holds s.mu.
func (s *standIn) lastSignalLocked() int64 {
	if len(s.signals) == 0 {
		return 0
	}
	return s.signals[len(s.signals)-1].id
}

// streamSignals sends the push listener each commit reported while its stream is open as a server-sent event, after those
// since the Last-Event-ID it names, if any, as the platform's route does.
func (s *standIn) streamSignals(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("subscription") != s.subscription {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	s.mu.Lock()
	reported, err := s.reachJobLocked()
	sent := s.lastSignalLocked()
	s.mu.Unlock()
	if err == nil {
		err = checkListener(r, reported.Keys, s.now())
	}
	if err != nil {
		s.logf("refused a signal stream: %v", err)
		answer(w, http.StatusUnauthorized, map[string]string{"error": "stream token refused"})
		return
	}
	if named := r.Header.Get("Last-Event-ID"); named != "" {
		if sent, err = strconv.ParseInt(named, 10, 64); err != nil || sent < 0 {
			answer(w, http.StatusBadRequest, map[string]string{"error": "Last-Event-ID must be the id of a signal the stream sent"})
			return
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	stream := http.NewResponseController(w)
	expired := time.After(signalStreamLimit)
	for {
		s.mu.Lock()
		first := slices.IndexFunc(s.signals, func(signal landedSignal) bool { return signal.id > sent })
		var missed []landedSignal
		if first >= 0 {
			missed = slices.Clone(s.signals[first:])
		}
		signalled := s.signalled
		s.mu.Unlock()
		for _, signal := range missed {
			data, _ := json.Marshal(signal)
			_, _ = fmt.Fprintf(w, "id: %d\nevent: commit\ndata: %s\n\n", signal.id, data)
			sent = signal.id
		}
		if err := stream.Flush(); err != nil {
			s.logf("a signal stream ended: %v", err)
			return
		}
		select {
		case <-signalled:
		case <-time.After(s.keepalive):
			_, _ = io.WriteString(w, ": keepalive\n\n")
		case <-expired:
			return
		case <-r.Context().Done():
			return
		}
	}
}

// checkListener fails unless r carries a token for the signal stream that keys verify as the push listener's.
func checkListener(r *http.Request, keys json.RawMessage, now time.Time) error {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	subject, err := reportproof.VerifySubject(token, keys, report.SignalsAudience, now)
	if err != nil {
		return err
	}
	if subject != "system:serviceaccount:"+nodeconfig.TalosAPINamespace+":"+report.PushListener {
		return fmt.Errorf("its token is %s's, which is not the push listener", subject)
	}
	return nil
}
