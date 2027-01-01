// The program refuses to start on settings it cannot send with.
package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRun_ASettingThatCannotWorkEndsTheProgramNamingIt(t *testing.T) {
	good := map[string]string{"MITSTACK_PLATFORM_ORIGIN": "https://api.example.com", "SUBSCRIPTION_ID": "sub_cluster", "RESOURCE": "example.cluster",
		"POD_NAMESPACE": "mitstack-node", "SERVICE_ACCOUNT": "watcher", "REPORT_TOKEN_FILE": "/var/run/mitstack/token", "READINGS_CONFIGMAP": "readings"}
	for name, tc := range map[string]struct {
		args              []string
		changed, to, says string
	}{
		"an argument":             {args: []string{"--help"}, says: "takes no argument"},
		"an origin over http":     {changed: "MITSTACK_PLATFORM_ORIGIN", to: "http://api.example.com", says: "MITSTACK_PLATFORM_ORIGIN"},
		"an origin with a path":   {changed: "MITSTACK_PLATFORM_ORIGIN", to: "https://api.example.com/v1", says: "MITSTACK_PLATFORM_ORIGIN"},
		"no subscription":         {changed: "SUBSCRIPTION_ID", says: "SUBSCRIPTION_ID"},
		"no resource":             {changed: "RESOURCE", says: "RESOURCE"},
		"no namespace":            {changed: "POD_NAMESPACE", says: "POD_NAMESPACE"},
		"no account":              {changed: "SERVICE_ACCOUNT", says: "SERVICE_ACCOUNT"},
		"no file for its token":   {changed: "REPORT_TOKEN_FILE", says: "REPORT_TOKEN_FILE"},
		"no readings to follow":   {changed: "READINGS_CONFIGMAP", says: "READINGS_CONFIGMAP"},
		"a machine in no cluster": {says: "in no cluster"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("KUBERNETES_SERVICE_HOST", "")
			var stderr bytes.Buffer
			env := func(key string) string {
				if key == tc.changed {
					return tc.to
				}
				return good[key]
			}

			code := run(t.Context(), tc.args, env, &stderr)

			assert.Equal(t, exitUsage, code)
			assert.Contains(t, stderr.String(), tc.says)
		})
	}
}
