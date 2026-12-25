// push-listener refuses to start without a platform to listen to, opens each stream on a connection of its own, sends its
// token to the platform alone, and ends cleanly once it is stopped.
package main

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
)

func TestRun_RefusesToStartOnAnArgumentAnOriginThatIsNoHTTPSOriginOrNoSubscriptionAndEndsCleanlyOnceStopped(t *testing.T) {
	stopped, stop := context.WithCancel(t.Context())
	stop()
	for name, tc := range map[string]struct {
		args   []string
		change map[string]string
		want   int
	}{
		"stopped with what it needs": {want: 0},
		"an argument":                {args: []string{"follow"}, want: exitUsage},
		"an http origin":             {change: map[string]string{"MITSTACK_PLATFORM_ORIGIN": "http://api.example.com"}, want: exitUsage},
		"an origin with a path":      {change: map[string]string{"MITSTACK_PLATFORM_ORIGIN": "https://api.example.com/v1"}, want: exitUsage},
		"no origin":                  {change: map[string]string{"MITSTACK_PLATFORM_ORIGIN": ""}, want: exitUsage},
		"no subscription":            {change: map[string]string{"SUBSCRIPTION_ID": ""}, want: exitUsage},
	} {
		t.Run(name, func(t *testing.T) {
			values := map[string]string{"MITSTACK_PLATFORM_ORIGIN": "https://api.example.com", "SUBSCRIPTION_ID": "sub_0123456789ab"}
			maps.Copy(values, tc.change)
			var stderr bytes.Buffer
			unreachable := func(context.Context, []byte, string, ...string) ([]byte, error) { return nil, errors.New("no cluster") }

			code := run(stopped, tc.args, func(key string) string { return values[key] }, unreachable, &stderr)

			assert.Equal(t, tc.want, code, stderr.String())
		})
	}
}

func TestFollower_OpensANewConnectionAfterAStreamFellSilent(t *testing.T) {
	var connections atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	f := following(t, server)
	f.Silence = 200 * time.Millisecond

	for range 2 {
		require.ErrorContains(t, f.Step(t.Context()), "silent")
	}

	assert.EqualValues(t, 2, connections.Load(), "connections opened for two streams")
}

func TestFollower_SendsItsTokenNowhereAStreamRedirectsTo(t *testing.T) {
	var redirected []string
	elsewhere := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		redirected = append(redirected, r.Header.Get("Authorization"))
	}))
	t.Cleanup(elsewhere.Close)
	platform := httptest.NewTLSServer(http.RedirectHandler(elsewhere.URL, http.StatusTemporaryRedirect))
	t.Cleanup(platform.Close)

	err := following(t, platform).Step(t.Context())

	assert.ErrorContains(t, err, "307")
	assert.Empty(t, redirected, "the credentials of each request the redirect led to")
}

// following is a follower whose platform is server, trusted by its test certificate.
func following(t *testing.T, server *httptest.Server) *report.PushFollow {
	t.Helper()
	system := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = system })
	http.DefaultTransport = server.Client().Transport
	values := map[string]string{"MITSTACK_PLATFORM_ORIGIN": server.URL, "SUBSCRIPTION_ID": "sub_0123456789ab"}
	token := func(context.Context, []byte, string, ...string) ([]byte, error) { return []byte("a-token"), nil }
	f, err := follower(func(key string) string { return values[key] }, token, t.Output())
	require.NoError(t, err)
	return f
}
