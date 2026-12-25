// egress-report prints each block's copy subject, and refuses a policy writer it cannot start safely.
package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// The program decides by block-kit's own names and rules, which a block labels its copies and checks their reach by.
func TestRun_CopySubjectsSelectsByBlockKitsCopyLabelAndLeavesOutAnIDBlockKitsCheckRefuses(t *testing.T) {
	var stdout, stderr bytes.Buffer
	cmd := answering(map[string]string{
		"kubectl get namespaces": `{"items":[{"metadata":{"name":"copies","labels":{"` + egressnames.GuardOnlyNamespaceLabel + `":"` + egressnames.GuardOnlyNamespaceValue + `"}}}]}`,
		"kubectl get serviceaccounts --all-namespaces --selector " + egressnames.CopyBlockLabel + " ": `{"items":[` +
			`{"metadata":{"name":"copy","namespace":"copies","labels":{"` + egressnames.CopyBlockLabel + `":"example-block"}}},` +
			`{"metadata":{"name":"odd","namespace":"copies","labels":{"` + egressnames.CopyBlockLabel + `":"Example_Block"}}}]}`,
	})

	code := run(context.Background(), []string{"copy-subjects"}, env(nil), cmd, &stdout, &stderr)

	assert.Equal(t, 0, code, stderr.String())
	assert.JSONEq(t, `{"example-block":"system:serviceaccount:copies:copy"}`, stdout.String())
	assert.Contains(t, stderr.String(), egressnames.CheckBlockID("Example_Block").Error())
}

func TestFollower_WaitsPastBlockKitsReachHoldAndRefusesAReachSetHoldingAPatternAnAddressOrTheSSHPortByBlockKitsReachRule(t *testing.T) {
	f, err := follower(env(map[string]string{"MITSTACK_PLATFORM_ORIGIN": "https://api.example.com", "SUBSCRIPTION_ID": "sub_0123456789ab",
		"EGRESS_DENY_FIXED": "10.244.0.0/16"}), answering(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, egressnames.ReachHoldLimit+20*time.Second, f.Client.Timeout, "the reach client waits twenty seconds past block-kit's hold")
	job := func(hosts ...report.ReachHost) report.ReachJob {
		return report.ReachJob{Version: "v1", Blocks: []report.ReachBlock{{Block: "example-block", Hosts: hosts}}}
	}
	exact := report.ReachHost{Host: "api.example.com", Port: 443}
	_, err = report.GuardPolicy(f.Rules, job(exact, report.ReachHost{Host: "mail.example.org", Port: 587}), f.Origin)
	require.NoError(t, err, "a reach set of exact names on ports a copy may reach")

	for name, host := range map[string]report.ReachHost{
		"a pattern":       {Host: "*.example.com", Port: 443},
		"an address":      {Host: "203.0.113.7", Port: 443},
		"a single label":  {Host: "localhost", Port: 443},
		"the SSH port":    {Host: "git.example.com", Port: 22},
		"a trailing dot":  {Host: "api.example.com.", Port: 443},
		"an empty host":   {Host: "", Port: 443},
		"a port past 65k": {Host: "api.example.com", Port: 70000},
	} {
		t.Run(name, func(t *testing.T) {
			policy, err := report.GuardPolicy(f.Rules, job(exact, host), f.Origin)

			assert.Error(t, err)
			assert.Nil(t, policy)
		})
	}
	for _, origin := range []string{"https://203.0.113.80", "https://localhost"} {
		parsed, err := url.Parse(origin)
		require.NoError(t, err)

		_, err = report.GuardPolicy(f.Rules, job(), parsed)

		assert.Error(t, err, "the platform origin %s", origin)
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (r roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return r(req) }

// The platform refuses a token from the second it expires, and a guard with no other token refuses every call.
func TestFollower_AnInstanceTakingOverFromALostOneRenewsTheGuardsTokenWithTimeLeftToReachTheGuard(t *testing.T) {
	const (
		// takeover is the minute run-with-lease's own tests hold it to.
		takeover = time.Minute
		// delivery is a kubelet's sync period of one minute and its jitter of half of it.
		delivery = 90 * time.Second
	)
	now := time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)
	var expiries []time.Time
	cluster := func(_ context.Context, _ []byte, name string, args ...string) ([]byte, error) {
		switch line := strings.Join(append([]string{name}, args...), " "); {
		case strings.HasPrefix(line, "kubectl create token "+components.EgressGuardName+" "):
			lifetime, err := time.ParseDuration(args[slices.Index(args, "--duration")+1])
			expiries = append(expiries, now.Add(lifetime))
			return []byte("a-token"), err
		case strings.HasPrefix(line, "kubectl get nodes "):
			return []byte(`{"items":[{"status":{"addresses":[{"type":"InternalIP","address":"10.0.1.1"}]}}]}`), nil
		case strings.HasPrefix(line, "kubectl create token "):
			return []byte("a-token"), nil
		}
		return nil, nil
	}
	instance := func() *report.EgressFollow {
		f, err := follower(env(map[string]string{"MITSTACK_PLATFORM_ORIGIN": "https://api.example.com", "SUBSCRIPTION_ID": "sub_0123456789ab",
			"EGRESS_DENY_FIXED": "10.244.0.0/16"}), cluster, io.Discard)
		require.NoError(t, err)
		f.Now = func() time.Time { return now }
		f.Client.Transport = roundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"version":"v1"}`))}, nil
		})
		return f
	}
	active := instance()
	for range 600 {
		require.NoError(t, active.Step(context.Background()))
		if len(expiries) > 1 {
			break
		}
		now = now.Add(time.Second)
	}
	require.Len(t, expiries, 2, "the active instance renews the token within its life")

	// The active instance is lost at the end of the longest fetch, which it began a second before the token was due.
	now = now.Add(active.Client.Timeout - time.Second + takeover)
	require.NoError(t, instance().Step(context.Background()))

	require.Len(t, expiries, 3, "the instance that takes over mints a token of its own in its first step")
	assert.GreaterOrEqual(t, expiries[0].Sub(now), delivery+time.Minute, "what is left of the lost instance's token, against its way to the guard and a minute to spare")
}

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
