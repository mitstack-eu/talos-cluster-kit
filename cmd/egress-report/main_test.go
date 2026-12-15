// egress-report prints each block's copy subject, and refuses a policy writer it cannot start safely.
package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/stretchr/testify/assert"
)

func answering(answers map[string]string) func(context.Context, []byte, string, ...string) ([]byte, error) {
	return func(_ context.Context, _ []byte, name string, args ...string) ([]byte, error) {
		line := strings.Join(append([]string{name}, args...), " ")
		for prefix, answer := range answers {
			if strings.HasPrefix(line, prefix) {
				return []byte(answer), nil
			}
		}
		return nil, errors.New("no answer for " + line)
	}
}

func env(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

func TestRun_CopySubjectsPrintsEachBlocksSubjectAndLogsEachAccountLeftOut(t *testing.T) {
	var stdout, stderr bytes.Buffer
	cmd := answering(map[string]string{
		"kubectl get namespaces": `{"items":[{"metadata":{"name":"copies","labels":{"` + egressnames.GuardOnlyNamespaceLabel + `":"true"}}},{"metadata":{"name":"shop"}}]}`,
		"kubectl get serviceaccounts": `{"items":[{"metadata":{"name":"copy","namespace":"copies","labels":{"` + egressnames.CopyBlockLabel + `":"example-block"}}},` +
			`{"metadata":{"name":"copy","namespace":"shop","labels":{"` + egressnames.CopyBlockLabel + `":"other-block"}}}]}`,
	})

	code := run(context.Background(), []string{"copy-subjects"}, env(nil), cmd, &stdout, &stderr)

	assert.Equal(t, 0, code, stderr.String())
	assert.JSONEq(t, `{"example-block":"system:serviceaccount:copies:copy"}`, stdout.String())
	assert.Contains(t, stderr.String(), `left out "system:serviceaccount:shop:copy"`)
}

func TestRun_CopySubjectsFailsWithNothingOnStandardOutputWhenTheAccountsCannotBeRead(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := run(context.Background(), []string{"copy-subjects"}, env(nil), answering(map[string]string{"kubectl get namespaces": `{"items":[]}`}), &stdout, &stderr)

	assert.Equal(t, exitFailed, code)
	assert.Empty(t, stdout.String())
}

func TestRun_RefusesAnUnknownOrMissingSubcommand(t *testing.T) {
	for _, args := range [][]string{nil, {"serve"}, {"follow", "now"}} {
		var stdout, stderr bytes.Buffer

		code := run(context.Background(), args, env(nil), answering(nil), &stdout, &stderr)

		assert.Equal(t, exitUsage, code, "%q", args)
	}
}

func TestRun_FollowRefusesToStartWithoutAnHTTPSOriginASubscriptionOrEveryFixedRange(t *testing.T) {
	good := map[string]string{"MITSTACK_PLATFORM_ORIGIN": "https://api.mitstack.dev", "SUBSCRIPTION_ID": "sub_0123456789ab", "EGRESS_DENY_FIXED": "10.244.0.0/16,10.96.0.0/12"}
	for name, change := range map[string]func(map[string]string){
		"an http origin":          func(e map[string]string) { e["MITSTACK_PLATFORM_ORIGIN"] = "http://api.mitstack.dev" },
		"no subscription":         func(e map[string]string) { delete(e, "SUBSCRIPTION_ID") },
		"no fixed range":          func(e map[string]string) { delete(e, "EGRESS_DENY_FIXED") },
		"a range that is no CIDR": func(e map[string]string) { e["EGRESS_DENY_FIXED"] = "10.244.0.0/16,10.96.0.0" },
	} {
		t.Run(name, func(t *testing.T) {
			values := map[string]string{}
			for k, v := range good {
				values[k] = v
			}
			change(values)
			var stdout, stderr bytes.Buffer

			code := run(context.Background(), []string{"follow"}, env(values), answering(nil), &stdout, &stderr)

			assert.Equal(t, exitUsage, code, stderr.String())
		})
	}
}
