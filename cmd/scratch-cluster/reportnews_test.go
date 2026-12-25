// The run asks the kit again as soon as the stand-in takes a node report whose content changed, and on its timer when none comes.
package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const nextReportPath = "/v1/subscriptions/sub_mit7286/node-reports/next"

var firstReceived = time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)

// served serves the stand-in on this machine and returns the inputs of a run that reads it.
func (l *loggedStandIn) served(t *testing.T) inputs {
	t.Helper()
	l.run = netip.MustParseAddr("127.0.0.1")
	server := httptest.NewServer(l)
	t.Cleanup(server.Close)
	in := scratchInputs(false)
	in.platform, in.platformToken = server.URL, "callback-token"
	return in
}

// receivingAMinuteApart is a stand-in that receives its first report at firstReceived and each later one a minute on.
func receivingAMinuteApart() *loggedStandIn {
	s := newLoggedStandIn()
	received := firstReceived.Add(-time.Minute)
	s.now = func() time.Time {
		received = received.Add(time.Minute)
		return received
	}
	return s
}

func (l *loggedStandIn) take(t *testing.T, reportToken, body string) {
	t.Helper()
	rec := l.callWith(reportToken, http.MethodPost, "/v1/cluster-reports", body, otherAddress)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
}

// testLimit fails a test whose wait nothing ends, long before the hour the wait would last.
func testLimit(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestAskAgainOnReport_EndsTheWaitAtEachReportWhoseContentChangedAndSaysWhenItWasReceived(t *testing.T) {
	s := receivingAMinuteApart()
	ctx, in, token := testLimit(t), s.served(t), s.enrolled(t)
	var said []string
	logf := func(format string, args ...any) { said = append(said, fmt.Sprintf(format, args...)) }
	news := followReports(ctx, in, t.Logf)

	s.take(t, token, `{"madeAt":"2026-12-08T08:59:50Z","gateways":["starting"]}`)
	require.NoError(t, askAgainOnReport(ctx, time.Hour, news, logf), "the wait the first report ends")
	s.take(t, token, `{"madeAt":"2026-12-08T09:00:50Z","gateways":["starting"]}`)
	s.take(t, token, `{"madeAt":"2026-12-08T09:01:50Z","gateways":["serving"]}`)
	require.NoError(t, askAgainOnReport(ctx, time.Hour, news, logf), "the wait the third report ends")

	require.Len(t, said, 2)
	assert.Contains(t, said[0], "received at 2026-12-08T09:00:00Z")
	assert.Contains(t, said[1], "received at 2026-12-08T09:02:00Z", "the report between them repeats the first but for when it was made")
}

func TestAskAgainOnReport_AsksOnItsTimerWhenNoReportComes(t *testing.T) {
	s := receivingAMinuteApart()
	ctx := testLimit(t)
	news := followReports(ctx, s.served(t), t.Logf)
	var said []string

	err := askAgainOnReport(ctx, time.Millisecond, news, func(format string, args ...any) { said = append(said, fmt.Sprintf(format, args...)) })

	require.NoError(t, err)
	assert.Empty(t, said, "no report ended the wait")
}

func TestFollowReports_FetchesAgainAfterAHoldThatEndedWithNoReport(t *testing.T) {
	s := receivingAMinuteApart()
	s.reachHold = time.Millisecond
	var holds atomic.Int32
	heldAgain := make(chan struct{})
	s.onHold = func() {
		if holds.Add(1) == 2 {
			close(heldAgain)
		}
	}
	ctx, in, token := testLimit(t), s.served(t), s.enrolled(t)
	news := followReports(ctx, in, t.Logf)
	<-heldAgain
	s.take(t, token, `{"nodes":[]}`)

	err := askAgainOnReport(ctx, time.Hour, news, t.Logf)

	assert.NoError(t, err, "a report that came after an empty hold ends the wait")
}

func TestFollowReports_SaysWhyTheStandInDidNotAnswer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }))
	t.Cleanup(server.Close)
	in := scratchInputs(false)
	in.platform = server.URL
	said := make(chan string, 1)

	followReports(testLimit(t), in, func(format string, args ...any) { said <- fmt.Sprintf(format, args...) })

	assert.Contains(t, <-said, "502")
}

func TestStandIn_TellsTheRunAloneOfItsNextReport(t *testing.T) {
	s := newLoggedStandIn()

	stranger := s.call(http.MethodGet, nextReportPath, "", otherAddress)
	other := s.call(http.MethodGet, "/v1/subscriptions/sub_other/node-reports/next", "", runAddress)
	unreadable := s.call(http.MethodGet, nextReportPath+"?after=yesterday", "", runAddress)

	assert.Equal(t, http.StatusForbidden, stranger.Code, "another address")
	assert.Equal(t, http.StatusNotFound, other.Code, "another subscription")
	assert.Equal(t, http.StatusBadRequest, unreadable.Code, "a time it cannot read")
}
