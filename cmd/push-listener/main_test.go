// push-listener refuses to start without a platform to listen to, opens each stream on a connection of its own, and ends
// cleanly once it is stopped.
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
	system := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = system })
	http.DefaultTransport = server.Client().Transport
	values := map[string]string{"MITSTACK_PLATFORM_ORIGIN": server.URL, "SUBSCRIPTION_ID": "sub_0123456789ab"}
	token := func(context.Context, []byte, string, ...string) ([]byte, error) { return []byte("a-token"), nil }
	f, err := follower(func(key string) string { return values[key] }, token, t.Output())
	require.NoError(t, err)
	f.Silence = 200 * time.Millisecond

	for range 2 {
		require.ErrorContains(t, f.Step(t.Context()), "silent")
	}

	assert.EqualValues(t, 2, connections.Load(), "connections opened for two streams")
}
