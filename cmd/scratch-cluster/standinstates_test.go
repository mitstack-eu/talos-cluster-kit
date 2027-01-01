// The stand-in takes the state watcher's requests as the platform does, and logs each state for the run to read.
package main

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const statesBody = `{"sentAt":"2000-01-01T00:00:00Z","nextBy":"2000-01-01T00:12:00Z","complete":true,"messages":[` +
	`{"subscription":"sub_app","resource":"web","state":"down","reason":"No pod of web is ready\nforged line","at":"2000-01-01T00:00:00Z"},` +
	`{"subscription":"sub_mit7286","resource":"example.cluster","state":"ok","at":"2000-01-01T00:00:00Z"}]}`

// sendStates posts body under token with the proof of proven by key, as the state watcher does.
func (l *loggedStandIn) sendStates(t *testing.T, token string, key clusterKey, body, proven string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/state-messages", strings.NewReader(body))
	req.RemoteAddr = netip.AddrPortFrom(otherAddress, 41000).String()
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set(reportproof.Header, key.token(t, guardSubject, []string{"https://" + req.Host, reportproof.Audience([]byte(proven))}, l.now()))
	rec := httptest.NewRecorder()
	l.ServeHTTP(rec, req)
	return rec
}

func TestStandInStates_LogsEachStateOfARequestTheReportedKeysProve(t *testing.T) {
	s, key, reportToken := reachingStandIn(t, nil)

	rec := s.sendStates(t, reportToken, key, statesBody, statesBody)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.JSONEq(t, `{"stored":2,"unchanged":0,"refused":[]}`, rec.Body.String())
	assert.Contains(t, s.lines, `state in a complete list: "sub_app" "web" "down" "No pod of web is ready\nforged line"`)
	assert.Contains(t, s.lines, `state in a complete list: "sub_mit7286" "example.cluster" "ok" ""`)
}

func TestStandInStates_RefusesARequestAsThePlatformDoesAndLogsNoState(t *testing.T) {
	proving, key, reportToken := reachingStandIn(t, nil)
	unreported := newLoggedStandIn()
	early := unreported.enrolled(t)
	for name, c := range map[string]struct {
		to                  *loggedStandIn
		token, body, proven string
		key                 clusterKey
		want                int
	}{
		"before the first node report":     {unreported, early, statesBody, statesBody, key, http.StatusServiceUnavailable},
		"a token no enrolment handed out":  {proving, "node-secret-token", statesBody, statesBody, key, http.StatusUnauthorized},
		"a proof of another body":          {proving, reportToken, statesBody, "{}", key, http.StatusUnauthorized},
		"a proof by another cluster's key": {proving, reportToken, statesBody, statesBody, newClusterKey(t, "cluster-key-1"), http.StatusUnauthorized},
		"a body with no messages":          {proving, reportToken, "{}", "{}", key, http.StatusBadRequest},
		"a body past 1 MiB": {proving, reportToken, strings.Repeat(" ", 1<<20) + statesBody, strings.Repeat(" ", 1<<20) + statesBody, key,
			http.StatusRequestEntityTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			rec := c.to.sendStates(t, c.token, c.key, c.body, c.proven)

			assert.Equal(t, c.want, rec.Code, rec.Body.String())
			assert.NotContains(t, strings.Join(c.to.lines, "\n"), "state in a")
		})
	}
}
