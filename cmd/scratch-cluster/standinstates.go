package main

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/mitstack-eu/block-kit/helpers/reportproof"
)

// maxStatesBody is the most the platform takes in one request of states.
const maxStatesBody = 1 << 20

// takeStates logs each state the cluster's watcher sends under the report token and a proof the reported keys verify,
// and refuses any other request in the order the platform does.
func (s *standIn) takeStates(w http.ResponseWriter, r *http.Request) {
	if !s.minted(r) {
		answer(w, http.StatusUnauthorized, map[string]string{"error": "a state needs the report token the enrolment answered"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxStatesBody+1))
	if err != nil {
		answer(w, http.StatusBadRequest, map[string]string{"error": "the stand-in could not read the states: " + err.Error()})
		return
	}
	if len(body) > maxStatesBody {
		answer(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "the states pass 1 MiB"})
		return
	}
	s.mu.Lock()
	reported, err := s.reachJobLocked()
	s.mu.Unlock()
	if err != nil {
		w.Header().Set("Retry-After", reachRetry)
		answer(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	if err := reportproof.Verify(r.Header.Get(reportproof.Header), body, reported.Keys, "https://"+r.Host, s.now()); err != nil {
		s.logf("refused a request of states: %v", err)
		answer(w, http.StatusUnauthorized, map[string]string{"error": "the states need a valid " + reportproof.Header + " of their body"})
		return
	}
	var sent struct {
		Complete bool `json:"complete"`
		Messages []struct {
			Subscription, Resource, State, Reason string
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &sent); err != nil || sent.Messages == nil {
		answer(w, http.StatusBadRequest, map[string]string{"error": "the states are a JSON object with an array messages"})
		return
	}
	kind := "change"
	if sent.Complete {
		kind = "complete list"
	}
	for _, m := range sent.Messages {
		// Quoted, so text from the cluster cannot start a log line of its own.
		s.logf("state in a %s: %q %q %q %q", kind, m.Subscription, m.Resource, m.State, m.Reason)
	}
	answer(w, http.StatusOK, map[string]any{"stored": len(sent.Messages), "unchanged": 0, "refused": []string{}})
}
