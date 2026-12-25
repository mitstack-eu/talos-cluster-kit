package routekeeper_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/mitstack-eu/talos-cluster-kit/routekeeper"
)

func TestPause_SendsNoCallAfterARateLimitRefusalUntilAGrowingPauseOrHetznersResetEnds(t *testing.T) {
	now := time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC)
	var sent, status int
	var reset string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sent++
		w.Header().Set("RateLimit-Reset", reset)
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	client := (&routekeeper.Pause{Now: func() time.Time { return now }}).Client(server.Client())
	in := func(d time.Duration) string { return strconv.FormatInt(now.Add(d).Unix(), 10) }

	for _, step := range []struct {
		name   string
		after  time.Duration
		status int
		reset  string
		sent   bool
	}{
		{"the first call", 0, http.StatusTooManyRequests, in(time.Hour), true},
		{"9 seconds into a pause of 10", 9 * time.Second, http.StatusOK, "", false},
		{"the end of that pause", time.Second, http.StatusTooManyRequests, in(time.Hour), true},
		{"19 seconds into a pause of 20", 19 * time.Second, http.StatusOK, "", false},
		{"the end of the longer pause", time.Second, http.StatusOK, "", true},
		{"a refusal after an answer", 0, http.StatusTooManyRequests, in(33 * time.Second), true},
		{"two seconds before the reset", time.Second, http.StatusOK, "", false},
		{"the reset, before the pause ends", 2 * time.Second, http.StatusOK, "", true},
	} {
		now = now.Add(step.after)
		status, reset = step.status, step.reset
		before := sent

		response, err := client.Get(server.URL)

		if err == nil {
			response.Body.Close()
		}
		assert.Equal(t, step.sent, sent > before, "%s: the call reached Hetzner", step.name)
		assert.Equal(t, step.sent && step.status == http.StatusOK, err == nil, "%s: %v", step.name, err)
	}
}
