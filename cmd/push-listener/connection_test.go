// A stream that fell silent may sit on a connection that carries nothing any more, so the next one opens its own.
package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
