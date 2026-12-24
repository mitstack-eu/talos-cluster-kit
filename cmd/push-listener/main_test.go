// push-listener refuses to start without a platform to listen to, and ends cleanly once it is stopped.
package main

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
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
