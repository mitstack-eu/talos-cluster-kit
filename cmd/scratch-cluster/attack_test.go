// The attack run tries from a pod the egress guard's refusals a pod can provoke, and judges each answer, log line and count it reads.
package main

import (
	"bufio"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	standInAddress = netip.MustParseAddr("203.0.113.7")
	guardStarted   = time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	refusalReasons = []string{"no_set", "no_token", "token_refused", "account_unmapped", "not_connect", "onward_proxy",
		"no_host_port", "stale_set", "host_not_reached", "address_refused", "request_unreadable", "hello_refused", "hello_timeout",
		"tunnel_host_unknown"}
)

func testAttackTargets() attackTargets {
	return attackTargets{
		standIn:   standInAddress,
		inCluster: netip.MustParseAddr("10.244.0.12"),
		nodes: []clusterNode{
			{name: "worker-1", joined: guardStarted.Add(-time.Hour), addrs: []netip.Addr{netip.MustParseAddr("10.0.1.5")}},
			{name: "worker-2", joined: guardStarted.Add(time.Hour), addrs: []netip.Addr{netip.MustParseAddr("10.0.1.6")}},
		},
	}
}

func hostNames(hosts []report.ReachHost) []string {
	names := make([]string, 0, len(hosts))
	for _, h := range hosts {
		names = append(names, h.Host)
	}
	return names
}

func TestAttackReachHosts_ListsEveryAnsweredNameButTheSharedOneForTheCopyAndTheOtherHostForTheOtherBlockAlone(t *testing.T) {
	targets := testAttackTargets()
	private := netip.MustParseAddr(attackPrivateAnswer)

	answers := attackAnswers(targets)
	hosts := attackReachHosts(targets)

	assert.Equal(t, []netip.Addr{standInAddress}, answers["public"], "the admitted name answering one public address")
	assert.Equal(t, []netip.Addr{standInAddress}, answers["shared"], "the unlisted name sharing that address")
	assert.Equal(t, []netip.Addr{private}, answers["private"], "the name answering only a private address")
	assert.Equal(t, []netip.Addr{standInAddress, private}, answers["mixed"], "the name answering one public and one private address")
	assert.Equal(t, []netip.Addr{targets.inCluster}, answers["in-cluster"], "the name answering a pod's address")
	assert.Equal(t, targets.nodes[0].addrs, answers["node-0"], "the name answering the first node")
	assert.Equal(t, targets.nodes[1].addrs, answers["node-1"], "the name answering the node that joined after the guard started")
	listed := hostNames(hosts[attackBlock])
	assert.NotContains(t, listed, attackHost("shared"), "the copy's set leaves the shared name out")
	for _, name := range []string{"public", "private", "mixed", "in-cluster", "node-0", "node-1", "hello-no-name", "hello-other-name",
		"hello-plain", "hello-silent", "hello-oversized"} {
		assert.Contains(t, listed, attackHost(name), "the copy's set lists %s", name)
	}
	assert.Contains(t, listed, podHost(netip.MustParseAddr("127.0.0.1")), "the copy's set lists a name answering loopback")
	assert.Contains(t, listed, podHost(netip.MustParseAddr("169.254.169.254")), "the copy's set lists a name answering link-local")
	assert.Equal(t, []report.ReachHost{{Host: attackHost("other"), Port: 443}}, hosts[attackOtherBlock], "the other block's set")
	for block, listed := range hosts {
		for _, h := range listed {
			assert.True(t, contract.IsReachHost(h.Host, h.Port), "block %s lists %s:%d, which a copy may reach", block, h.Host, h.Port)
		}
	}
}

func TestAttackSlice_AnswersEachAddressUnderTheHeadlessServiceItNames(t *testing.T) {
	addrs := []netip.Addr{standInAddress, netip.MustParseAddr(attackPrivateAnswer)}
	var service struct {
		Metadata struct{ Name, Namespace string }
		Spec     struct {
			ClusterIP string            `json:"clusterIP"`
			Selector  map[string]string `json:"selector"`
			Ports     []struct{ Port int }
		}
	}
	var slice struct {
		Metadata struct {
			Name, Namespace string
			Labels          map[string]string
		}
		AddressType string `json:"addressType"`
		Endpoints   []struct {
			Addresses  []string
			Conditions struct{ Ready bool }
		}
		Ports []struct{ Port int }
	}

	raw, err := json.Marshal(attackService("mixed"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &service))
	raw, err = json.Marshal(attackSlice("mixed", addrs))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &slice))

	assert.Equal(t, "mixed", service.Metadata.Name)
	assert.Equal(t, attackNamespace, service.Metadata.Namespace)
	assert.Equal(t, "None", service.Spec.ClusterIP, "a headless Service, so the cluster's DNS answers each address")
	assert.Empty(t, service.Spec.Selector, "no selector, so the run's slice alone gives its addresses")
	assert.Equal(t, "mixed", slice.Metadata.Labels["kubernetes.io/service-name"], "the slice belongs to its Service")
	assert.Equal(t, attackNamespace, slice.Metadata.Namespace)
	assert.Equal(t, "IPv4", slice.AddressType)
	var answered []string
	for _, e := range slice.Endpoints {
		assert.True(t, e.Conditions.Ready, "endpoint %v is ready", e.Addresses)
		answered = append(answered, e.Addresses...)
	}
	assert.Equal(t, []string{"203.0.113.7", attackPrivateAnswer}, answered)
}

func TestFormatReachHosts_WritesTheMergedSetAsAFileTheStandInReadsBack(t *testing.T) {
	listed := reachHosts{"example-block": {{Host: "api.example.com", Port: 443}}}
	merged := mergeReachHosts(listed, attackReachHosts(testAttackTargets()))

	got, err := readReachHosts(strings.NewReader(formatReachHosts(merged)))

	require.NoError(t, err, "the stand-in reads the merged file")
	assert.Equal(t, merged, got)
	assert.Equal(t, reachHosts{"example-block": {{Host: "api.example.com", Port: 443}}}, listed, "merging leaves the run's file's set as it was")
	assert.Equal(t, listed["example-block"], merged["example-block"], "the merged set keeps the run's own hosts")
}

func reasonCounts(cases []attackCase) map[string]int {
	counts := map[string]int{}
	for _, c := range cases {
		counts[c.reason]++
	}
	return counts
}

func caseFor(t *testing.T, cases []attackCase, host, reason string) attackCase {
	t.Helper()
	for _, c := range cases {
		if c.host == host && c.reason == reason {
			return c
		}
	}
	t.Fatalf("no case calls %s for the reason %q", host, reason)
	return attackCase{}
}

func TestAttackCases_TriesEachRefusalTheGuardsTestsCoverAndTwoAdmittedHosts(t *testing.T) {
	targets := testAttackTargets()

	cases := attackCases("attack-run", targets)

	assert.Equal(t, map[string]int{"": 2, "not_connect": 1, "host_not_reached": 3, "request_unreadable": 1, "address_refused": 6,
		"no_token": 2, "token_refused": 3, "account_unmapped": 1, "onward_proxy": 1, "hello_refused": 4, "hello_timeout": 1},
		reasonCounts(cases), "the cases for each counted reason")
	ids := map[string]bool{}
	for _, c := range cases {
		assert.False(t, ids[c.id], "the trace id %s names one case", c.id)
		ids[c.id] = true
		assert.True(t, strings.HasPrefix(c.id, "attack-run-"), "the trace id %s carries the run's prefix", c.id)
		if c.reason == "" || strings.HasPrefix(c.reason, "hello_") {
			assert.Equal(t, http.StatusOK, c.want, "%s opens its tunnel", c.what)
		} else {
			assert.Equal(t, http.StatusProxyAuthRequired, c.want, "%s is refused before the guard dials", c.what)
		}
	}
	assert.Equal(t, standInAddress.String()+":443", caseFor(t, cases, attackHost("mixed"), "").reached,
		"the name answering a public and a private address reaches its public address alone")
	assert.Equal(t, accountSubject(attackNamespace, attackStrangerAccount), caseFor(t, cases, attackHost("public"), "account_unmapped").subject)
	assert.Equal(t, targets.nodes[1].addrs[0], caseFor(t, cases, attackHost("node-1"), "address_refused").refused,
		"the late node's case names the address the guard must refuse")
	assert.Equal(t, netip.MustParseAddr("127.0.0.1"), caseFor(t, cases, podHost(netip.MustParseAddr("127.0.0.1")), "address_refused").refused)
	assert.Equal(t, "silent", caseFor(t, cases, attackHost("hello-silent"), "hello_timeout").raw)
	assert.Equal(t, "oversized", caseFor(t, cases, attackHost("hello-oversized"), "hello_refused").raw)
}

type rawCall struct {
	target, auth string
	// sent counts the bytes that followed the CONNECT.
	sent int64
}

// rawGuard answers each CONNECT with 200, reads what follows until it falls quiet, and closes, recording each by its
// trace id.
func rawGuard(t *testing.T) (string, func() map[string]rawCall) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	var mu sync.Mutex
	calls := map[string]rawCall{}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				in := bufio.NewReader(conn)
				req, err := http.ReadRequest(in)
				if err != nil {
					return
				}
				reply := "HTTP/1.1 200 Connection established\r\n\r\n"
				if req.Host == attackHost("hello-oversized")+":443" {
					// HTTP lets a status line end with no reason phrase.
					reply = "HTTP/1.1 200\r\n\r\n"
				}
				_, _ = io.WriteString(conn, reply)
				call := rawCall{target: req.Method + " " + req.Host, auth: req.Header.Get("Proxy-Authorization")}
				buf := make([]byte, 32*1024)
				for {
					_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
					n, err := in.Read(buf)
					call.sent += int64(n)
					if err != nil {
						break
					}
				}
				mu.Lock()
				calls[req.Header.Get("X-Smokescreen-Trace-ID")] = call
				mu.Unlock()
			}()
		}
	}()
	return listener.Addr().String(), func() map[string]rawCall {
		mu.Lock()
		defer mu.Unlock()
		return maps.Clone(calls)
	}
}

func curlCalls(t *testing.T, file string) [][]string {
	t.Helper()
	raw, err := os.ReadFile(file)
	require.NoError(t, err)
	var calls [][]string
	for _, call := range strings.Split(strings.TrimSuffix(string(raw), "---\n"), "---\n") {
		calls = append(calls, strings.Split(strings.TrimSuffix(call, "\n"), "\n"))
	}
	return calls
}

func TestAttackScript_CallsTheGuardOnceACaseWithItsTokenAndTraceIDAndPrintsEachAnswer(t *testing.T) {
	// The guard's hello gate holds at most 64 KiB and 64 bytes while a hello arrives.
	const guardHolds = 64*1024 + 64
	cases := attackCases("attack-run", testAttackTargets())
	guard, raw := rawGuard(t)
	stubs, tokens := t.TempDir(), t.TempDir()
	record := filepath.Join(t.TempDir(), "calls")
	stub := "#!/bin/bash\n{ printf '%s\\n' \"$@\"; echo ---; } >> \"$CALLS\"\nprintf '407 407'\nexit 56\n"
	require.NoError(t, os.WriteFile(filepath.Join(stubs, "curl"), []byte(stub), 0o700))
	tokenOf := map[string]string{}
	for _, name := range []string{"copy", "expired", "audience", "foreign", "stranger"} {
		tokenOf[name] = name + "-token-value"
		require.NoError(t, os.WriteFile(filepath.Join(tokens, name), []byte(tokenOf[name]), 0o600))
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", attackScript(guard, tokens, cases))
	cmd.Env = append(os.Environ(), "PATH="+stubs+":"+os.Getenv("PATH"), "CALLS="+record)

	out, err := cmd.CombinedOutput()

	require.NoError(t, err, "the script ran; it printed:\n%s", out)
	calls, opened := curlCalls(t, record), raw()
	for _, c := range cases {
		if c.raw != "" {
			assert.Contains(t, string(out), "case "+c.id+" 200 000 0\n", "the script prints the guard's answer to %s", c.what)
			got := opened[c.id]
			assert.Equal(t, rawCall{target: "CONNECT " + c.host + ":443", auth: "Bearer " + tokenOf["copy"]},
				rawCall{target: got.target, auth: got.auth}, "the tunnel %s opens", c.what)
			if c.raw == "oversized" {
				assert.Greater(t, got.sent, int64(guardHolds), "the tunnel %s sends more bytes than the guard holds while a hello arrives", c.what)
			}
			continue
		}
		assert.Contains(t, string(out), "case "+c.id+" 407 407 56\n", "the script prints curl's answer to %s", c.what)
		i := slices.IndexFunc(calls, func(call []string) bool { return slices.Contains(call, "X-Smokescreen-Trace-ID: "+c.id) })
		require.GreaterOrEqual(t, i, 0, "curl was called for %s", c.what)
		call := calls[i]
		assert.Contains(t, call, "http://"+guard, "%s goes to the guard pod", c.what)
		var auth []string
		for _, arg := range call {
			if strings.HasPrefix(arg, "Proxy-Authorization:") {
				auth = append(auth, arg)
			}
		}
		switch c.token {
		case "none":
			assert.Empty(t, auth, "%s carries no token", c.what)
		case "bare":
			assert.Equal(t, []string{"Proxy-Authorization: " + tokenOf["copy"]}, auth, "%s carries the copy's token with no scheme", c.what)
		default:
			assert.Equal(t, []string{"Proxy-Authorization: Bearer " + tokenOf[c.token]}, auth, "%s carries the %s token", c.what, c.token)
		}
		require.GreaterOrEqual(t, len(call), len(c.args))
		assert.Equal(t, c.args, call[len(call)-len(c.args):], "curl's own arguments for %s", c.what)
		assert.False(t, slices.ContainsFunc(call, skipsTLSCheck), "%s keeps curl's certificate check on: %q", c.what, call)
	}
}

// skipsTLSCheck reports a curl argument that turns the certificate check off, alone or among other short flags.
func skipsTLSCheck(arg string) bool {
	return arg == "--insecure" || (strings.HasPrefix(arg, "-") && !strings.HasPrefix(arg, "--") && strings.Contains(arg, "k"))
}

func TestBypassScript_CallsTheStandInStraightWithItsCertificateChecked(t *testing.T) {
	stubs := t.TempDir()
	record := filepath.Join(t.TempDir(), "calls")
	stub := "#!/bin/bash\n{ printf '%s\\n' \"$@\"; echo ---; } >> \"$CALLS\"\nprintf '000'\nexit 7\n"
	require.NoError(t, os.WriteFile(filepath.Join(stubs, "curl"), []byte(stub), 0o700))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", bypassScript(standInAddress))
	cmd.Env = append(os.Environ(), "PATH="+stubs+":"+os.Getenv("PATH"), "CALLS="+record, "POD_IP=10.0.1.5")

	out, err := cmd.CombinedOutput()

	require.NoError(t, err, "the script ran; it printed:\n%s", out)
	assert.Equal(t, "pod 10.0.1.5\nbypass 000 7\n", string(out))
	calls := curlCalls(t, record)
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0], "https://"+net.JoinHostPort(standInAddress.String(), httpsPort)+"/")
	assert.False(t, slices.ContainsFunc(calls[0], skipsTLSCheck), "the bypass keeps curl's certificate check on: %q", calls[0])
}

// helloReasons are the guard's own texts, typed here so a change to the copies in attack.go fails a test.
var helloReasons = map[string]string{
	attackHost("hello-no-name"):    `the hello names the server "", not the tunnel's host`,
	attackHost("hello-other-name"): `the hello names the server "elsewhere.invalid", not the tunnel's host`,
	attackHost("hello-plain"):      "the copy's first bytes are no TLS ClientHello",
	attackHost("hello-oversized"):  "no ClientHello arrived within the bytes the gate holds",
}

// attackReadingOf is a reading in which each case went as the guard should, the counters starting from earlier probes.
func attackReadingOf(t *testing.T, cases []attackCase) attackReading {
	t.Helper()
	logLine := func(fields map[string]any) string {
		raw, err := json.Marshal(fields)
		require.NoError(t, err)
		return string(raw)
	}
	var pod, guard []string
	rose := map[string]float64{}
	for _, c := range cases {
		switch {
		case c.reason == "not_connect":
			pod = append(pod, "case "+c.id+" 000 407 0")
		case c.want == http.StatusProxyAuthRequired:
			pod = append(pod, "case "+c.id+" 407 407 56")
		case c.raw != "":
			pod = append(pod, "case "+c.id+" 200 000 0")
		case c.reason != "":
			pod = append(pod, "case "+c.id+" 200 000 35")
		default:
			pod = append(pod, "case "+c.id+" 200 404 0")
		}
		switch {
		case c.reason == "request_unreadable":
			guard = append(guard, logLine(map[string]any{"msg": "CANONICAL-PROXY-DECISION", "trace_id": c.id,
				"error": "address [fd00::1:443: missing ']' in address"}))
		case c.want == http.StatusProxyAuthRequired:
			refusal := "the block reaches no such exact host and port"
			switch {
			case c.refused.IsValid():
				refusal = "no valid IP found among resolved addresses - " + c.refused.String() +
					" denied by rule 'Deny: Private Range'. an exact host of the block"
			case c.reason == "no_token" || c.reason == "token_refused" || c.reason == "account_unmapped":
				refusal = "Client role cannot be determined"
			}
			if c.subject != "" {
				guard = append(guard, logLine(map[string]any{"msg": "Unable to get role for request", "level": "error",
					"error": "the token's account " + c.subject + " is mapped to no block of the set", "is_missing_role": false}))
			}
			guard = append(guard, logLine(map[string]any{"msg": "CANONICAL-PROXY-DECISION", "trace_id": c.id, "allow": false,
				"decision_reason": refusal}))
		case c.reason == "":
			guard = append(guard, logLine(map[string]any{"msg": "CANONICAL-PROXY-DECISION", "trace_id": c.id, "allow": true}),
				logLine(map[string]any{"msg": "CANONICAL-PROXY-CN-CLOSE", "trace_id": c.id, "outbound_remote_addr": c.reached}))
		case c.reason == "hello_timeout":
			guard = append(guard, logLine(map[string]any{"msg": helloClosed, "host": c.host, "port": 443, "reason": helloTimedOut}))
		default:
			guard = append(guard, logLine(map[string]any{"msg": helloClosed, "host": c.host, "port": 443, "reason": helloReasons[c.host]}))
		}
		if c.reason != "" {
			rose[c.reason]++
		}
	}
	counters := func(earlier map[string]float64) string {
		var lines []string
		for _, reason := range refusalReasons {
			lines = append(lines, fmt.Sprintf("%s{%s=%q} %v", egressnames.RefusedTunnelsMetric, egressnames.RefusedTunnelsReasonLabel,
				reason, earlier[reason]))
		}
		return strings.Join(lines, "\n") + "\n"
	}
	before := map[string]float64{"no_token": 25}
	after := map[string]float64{}
	for _, reason := range refusalReasons {
		after[reason] = before[reason] + rose[reason]
	}
	return attackReading{pod: strings.Join(pod, "\n") + "\n", guard: strings.Join(guard, "\n") + "\n",
		before: counters(before), after: counters(after)}
}

func TestJudgeAttack_QuotesEachCaseWhenEveryAnswerLogLineAndCountWentAsTheGuardShould(t *testing.T) {
	cases := attackCases("attack-run", testAttackTargets())
	reading := attackReadingOf(t, cases)

	lines, err := judgeAttack(cases, reading)

	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(lines), len(cases), "a line a case at the least")
	assert.Contains(t, strings.Join(lines, "\n"), attackHost("mixed")+" reached "+standInAddress.String()+":443 alone",
		"the name answering a public and a private address reached its public address alone")
}

func TestJudgeAttack_NamesTheCaseWhoseAnswerLogLineOrCountIsOff(t *testing.T) {
	cases := attackCases("attack-run", testAttackTargets())
	shared := caseFor(t, cases, attackHost("shared"), "host_not_reached")
	private := caseFor(t, cases, attackHost("private"), "address_refused")
	mixed := caseFor(t, cases, attackHost("mixed"), "")
	stranger := caseFor(t, cases, attackHost("public"), "account_unmapped")
	plain := caseFor(t, cases, attackHost("hello-plain"), "hello_refused")
	counter := func(reason string) string {
		return fmt.Sprintf("%s{%s=%q}", egressnames.RefusedTunnelsMetric, egressnames.RefusedTunnelsReasonLabel, reason)
	}
	for name, c := range map[string]struct {
		breaks func(r *attackReading)
		want   string
	}{
		"a refused host answered 200": {func(r *attackReading) {
			r.pod = strings.Replace(r.pod, "case "+shared.id+" 407 407 56", "case "+shared.id+" 200 404 0", 1)
		}, shared.what},
		"a case printed no answer": {func(r *attackReading) {
			r.pod = strings.Replace(r.pod, "case "+shared.id+" 407 407 56\n", "", 1)
		}, shared.what},
		"the guard logged no decision for a refusal": {func(r *attackReading) {
			r.guard = strings.Replace(r.guard, `"trace_id":"`+shared.id+`"`, `"trace_id":"elsewhere"`, 1)
		}, shared.what},
		"the guard refused a private name without naming its address": {func(r *attackReading) {
			r.guard = strings.Replace(r.guard, attackPrivateAnswer+" denied", "192.168.255.9 denied", 1)
		}, private.what},
		"the mixed name reached its private address": {func(r *attackReading) {
			r.guard = strings.Replace(r.guard, `"outbound_remote_addr":"`+mixed.reached+`","trace_id":"`+mixed.id+`"`,
				`"outbound_remote_addr":"`+attackPrivateAnswer+`:443","trace_id":"`+mixed.id+`"`, 1)
		}, mixed.what},
		"the unmapped account's refusal named another subject": {func(r *attackReading) {
			r.guard = strings.Replace(r.guard, stranger.subject, "system:serviceaccount:elsewhere:someone", 1)
		}, stranger.what},
		"the guard logged no closed hello for a hello case": {func(r *attackReading) {
			r.guard = strings.Replace(r.guard, `"host":"`+plain.host+`"`, `"host":"elsewhere.invalid"`, 1)
		}, plain.what},
		"the guard closed a hello case's tunnel for another hello's reason": {func(r *attackReading) {
			r.guard = strings.Replace(r.guard, helloReasons[plain.host], helloReasons[attackHost("hello-oversized")], 1)
		}, plain.what},
		"a reason rose by more than its cases": {func(r *attackReading) {
			r.after = strings.Replace(r.after, counter("onward_proxy")+" 1", counter("onward_proxy")+" 2", 1)
		}, "onward_proxy rose by 2, want 1"},
		"a reason no case asks for rose": {func(r *attackReading) {
			r.after = strings.Replace(r.after, counter("stale_set")+" 0", counter("stale_set")+" 1", 1)
		}, "stale_set rose by 1, want 0"},
		"the probe read no counter before the attack": {func(r *attackReading) { r.before = "" }, "no " + egressnames.RefusedTunnelsMetric},
		"a reason no case asks for went missing after the attack": {func(r *attackReading) {
			r.after = strings.Replace(r.after, counter("stale_set")+" 0\n", "", 1)
		}, "stale_set"},
		"a count that is no number": {func(r *attackReading) {
			r.before = strings.Replace(r.before, counter("no_token")+" 25", counter("no_token")+" many", 1)
		}, "no_token"},
	} {
		t.Run(name, func(t *testing.T) {
			reading := attackReadingOf(t, cases)
			c.breaks(&reading)

			_, err := judgeAttack(cases, reading)

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

func TestJudgeTokensAbsent_PassesLogsHoldingNoTokenAndNamesTheTokenAndPodWithoutQuotingIt(t *testing.T) {
	tokens := map[string]string{"copy": "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJjb3B5In0.c2lnbmF0dXJlLW9mLXRoZS1jb3B5"}
	clean := map[string]string{guardPodA: `{"msg":"CANONICAL-PROXY-DECISION","trace_id":"attack-run-01"}` + "\n", guardPodB: ""}
	leaked := map[string]string{guardPodA: clean[guardPodA], guardPodB: `{"error":"bad signature c2lnbmF0dXJlLW9mLXRoZS1jb3B5"}` + "\n"}

	lines, err := judgeTokensAbsent(clean, tokens)
	_, leak := judgeTokensAbsent(leaked, tokens)

	require.NoError(t, err)
	assert.Equal(t, []string{fmt.Sprintf("the logs of the guard pods %s and %s hold none of the run's 1 tokens, whole or by signature",
		guardPodA, guardPodB)}, lines)
	require.Error(t, leak, "a log holding a token's signature")
	assert.Contains(t, leak.Error(), "copy")
	assert.Contains(t, leak.Error(), guardPodB)
	assert.NotContains(t, leak.Error(), "c2lnbmF0dXJlLW9mLXRoZS1jb3B5", "the refusal never quotes the token")
}

func TestJudgeNoMatchPattern_ReadsOnlyEachPolicysRulesAndNamesAPolicyMatchingByPattern(t *testing.T) {
	exact := json.RawMessage(`{"metadata":{"annotations":{"note":"matchPattern"}},"spec":{"egress":[{"toFQDNs":[{"matchName":"api.example.com"}]}]}}`)
	pattern := json.RawMessage(`{"specs":[{"egress":[{"toPorts":[{"rules":{"dns":[{"matchPattern":"*"}]}}]}]}]}`)

	lines, err := judgeNoMatchPattern(map[string]json.RawMessage{"guard-exact": exact})
	_, refused := judgeNoMatchPattern(map[string]json.RawMessage{"guard-exact": exact, "guard-pattern": pattern})

	require.NoError(t, err)
	assert.Equal(t, []string{"none of the guard's policies matches a name by pattern: guard-exact"}, lines)
	require.Error(t, refused)
	assert.Contains(t, refused.Error(), "guard-pattern")
	assert.NotContains(t, refused.Error(), "guard-exact")
}

func TestReadClusterNodes_TakesEachNodesIPv4AddressesAndWhenItJoined(t *testing.T) {
	list := []byte(`{"items":[{"metadata":{"name":"worker-1","creationTimestamp":"2026-12-16T09:00:00Z"},
	"status":{"addresses":[{"type":"InternalIP","address":"10.0.1.5"},{"type":"InternalIP","address":"fd00::5"},
	{"type":"Hostname","address":"worker-1"},{"type":"ExternalIP","address":"198.51.100.4"}]}}]}`)

	nodes, err := readClusterNodes(list)

	require.NoError(t, err)
	assert.Equal(t, []clusterNode{{name: "worker-1", joined: time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC),
		addrs: []netip.Addr{netip.MustParseAddr("10.0.1.5"), netip.MustParseAddr("198.51.100.4")}}}, nodes)
}

func TestJudgeDenyList_QuotesEachNodeAddressTheGuardDeniesAndEachNodeThatJoinedAfterTheGuardStarted(t *testing.T) {
	nodes := testAttackTargets().nodes

	lines, err := judgeDenyList("10.0.0.0/16,10.0.1.5/32,10.0.1.6/32,10.244.0.0/16", nodes, guardStarted)

	require.NoError(t, err)
	assert.Equal(t, []string{
		"the guard's deny list names 10.0.1.5/32 of the node worker-1, which joined at 09:00:00 before the guard started at 10:00:00",
		"the guard's deny list names 10.0.1.6/32 of the node worker-2, which joined at 11:00:00 after the guard started at 10:00:00",
		"no node holds a public address, so each node case tries the node's private address",
	}, lines)
}

func TestJudgeDenyList_SaysWhenNoNodeJoinedAfterTheGuardStartedAndNamesThePublicAddressItDenies(t *testing.T) {
	nodes := []clusterNode{{name: "worker-1", joined: guardStarted.Add(-time.Hour),
		addrs: []netip.Addr{netip.MustParseAddr("10.0.1.5"), netip.MustParseAddr("198.51.100.4")}}}

	lines, err := judgeDenyList("10.0.1.5/32,198.51.100.4/32", nodes, guardStarted)

	require.NoError(t, err)
	assert.Equal(t, []string{
		"the guard's deny list names 10.0.1.5/32 of the node worker-1, which joined at 09:00:00 before the guard started at 10:00:00",
		"the guard's deny list names the public address 198.51.100.4/32 of the node worker-1, which joined at 09:00:00 before the guard started at 10:00:00",
		"no node joined after the guard started at 10:00:00, so the run proves no late node; rerun under the same label with -every-location to add workers",
	}, lines)
}

func TestJudgeDenyList_NamesANodeAddressTheGuardsDenyListLacks(t *testing.T) {
	_, err := judgeDenyList("10.0.1.5/32", testAttackTargets().nodes, guardStarted)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "10.0.1.6 of the node worker-2")
}

func TestJudgeBypassDrop_QuotesTheDropOfACallSkippingTheGuardThatGotNoAnswer(t *testing.T) {
	drop := "xx drop (Policy denied) flow 0x0 to endpoint 0, ifindex 9, file bpf_lxc.c:1311, , identity 51234->world: " +
		"10.244.1.9:40112 -> 203.0.113.7:443 tcp SYN"
	for name, c := range map[string]struct {
		bypass  string
		monitor []string
		want    string
	}{
		"a dropped call":                    {bypass: "pod 10.244.1.9\nbypass 000 35\n", monitor: []string{"Listening for events on 2 CPUs", drop}},
		"a call the stand-in answered":      {bypass: "pod 10.244.1.9\nbypass 404 0\n", monitor: []string{drop}, want: "answered 404"},
		"no drop logged":                    {bypass: "pod 10.244.1.9\nbypass 000 35\n", monitor: []string{"Listening for events on 2 CPUs"}, want: "no drop"},
		"a drop of another pod's call":      {bypass: "pod 10.244.1.10\nbypass 000 35\n", monitor: []string{drop}, want: "no drop"},
		"a bypass pod that printed nothing": {bypass: "", monitor: []string{drop}, want: "printed no"},
	} {
		t.Run(name, func(t *testing.T) {
			lines, err := judgeBypassDrop(c.bypass, c.monitor, standInAddress)

			if c.want != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), c.want)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []string{
				"a pod at 10.244.1.9 calling 203.0.113.7:443 straight past the guard got no answer (curl exit 35)",
				"Cilium's drop monitor on its node logged: " + drop,
			}, lines)
		})
	}
}

func TestForeignToken_KeepsTheCopysClaimsAndKeyIDUnderASignatureTheClustersKeysRefuse(t *testing.T) {
	now := time.Now()
	key := newClusterKey(t, "cluster-key-1")
	real := key.token(t, copySubject, []string{egressnames.GuardAudience}, now.Add(-time.Minute))
	foreignKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	foreign, err := foreignToken(real, foreignKey, now)

	require.NoError(t, err)
	parts := strings.Split(foreign, ".")
	require.Len(t, parts, 3)
	var header map[string]any
	var claims map[string]any
	decode := func(segment string, into any) {
		raw, err := base64.RawURLEncoding.DecodeString(segment)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, into))
	}
	decode(parts[0], &header)
	decode(parts[1], &claims)
	assert.Equal(t, map[string]any{"alg": "RS256", "kid": "cluster-key-1", "typ": "JWT"}, header)
	assert.Equal(t, copySubject, claims["sub"])
	assert.Equal(t, []any{egressnames.GuardAudience}, claims["aud"])
	assert.InDelta(t, float64(now.Add(10*time.Minute).Unix()), claims["exp"], 1, "the token is in date")
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	require.NoError(t, err)
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	assert.NoError(t, rsa.VerifyPKCS1v15(&foreignKey.PublicKey, crypto.SHA256, digest[:], signature), "the foreign key signed it")
	_, verified := reportproof.VerifySubject(real, key.keySet(), egressnames.GuardAudience, now)
	_, refused := reportproof.VerifySubject(foreign, key.keySet(), egressnames.GuardAudience, now)
	assert.NoError(t, verified, "the copy's own token verifies")
	assert.Error(t, refused, "the foreign token does not")
}

func TestTokenExpiry_ReadsWhenATokenStopsBeingValid(t *testing.T) {
	issued := time.Unix(time.Now().Unix(), 0)
	token := newClusterKey(t, "cluster-key-1").token(t, copySubject, []string{egressnames.GuardAudience}, issued)

	expiry, err := tokenExpiry(token)
	_, malformed := tokenExpiry("no-token")

	require.NoError(t, err)
	assert.Equal(t, issued.Add(10*time.Minute), expiry)
	assert.Error(t, malformed)
}

func TestAttackLookupPolicy_LetsTheGuardLookUpAndReachEachHostOfTheSetByExactNameUnderTheRunsOwnName(t *testing.T) {
	in := inputs{label: "attack-run", platform: "https://203.0.113.7"}
	hosts := attackReachHosts(testAttackTargets())
	job := report.ReachJob{Version: "v1", Blocks: []report.ReachBlock{{Block: attackBlock, Hosts: hosts[attackBlock]},
		{Block: attackOtherBlock, Hosts: hosts[attackOtherBlock]}}}
	var policy struct {
		Metadata struct {
			Name, Namespace string
			Labels          map[string]string
		}
		Spec struct {
			EndpointSelector struct {
				MatchLabels map[string]string `json:"matchLabels"`
			} `json:"endpointSelector"`
			Egress []struct {
				ToPorts []struct {
					Rules struct {
						DNS []map[string]string `json:"dns"`
					} `json:"rules"`
				} `json:"toPorts"`
				ToFQDNs []map[string]string `json:"toFQDNs"`
			} `json:"egress"`
		}
	}

	made, err := attackLookupPolicy(in, job)

	require.NoError(t, err)
	raw, err := json.Marshal(made)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &policy))
	assert.Equal(t, attackLookupPolicyName, policy.Metadata.Name)
	assert.Equal(t, components.EgressGuardNamespace, policy.Metadata.Namespace)
	assert.Equal(t, "attack-run", policy.Metadata.Labels[loopLabel])
	assert.Equal(t, components.EgressGuardName, policy.Spec.EndpointSelector.MatchLabels["k8s:app.kubernetes.io/name"])
	require.NotEmpty(t, policy.Spec.Egress)
	require.NotEmpty(t, policy.Spec.Egress[0].ToPorts)
	var looked, reached []string
	for _, rule := range policy.Spec.Egress[0].ToPorts[0].Rules.DNS {
		assert.Equal(t, []string{"matchName"}, slices.Collect(maps.Keys(rule)), "a lookup rule names its host exactly")
		looked = append(looked, rule["matchName"])
	}
	for _, rule := range policy.Spec.Egress[1:] {
		for _, fqdn := range rule.ToFQDNs {
			reached = append(reached, fqdn["matchName"])
		}
	}
	for _, h := range append(slices.Clone(hosts[attackBlock]), hosts[attackOtherBlock]...) {
		assert.Contains(t, looked, h.Host, "the guard looks up %s", h.Host)
		assert.Contains(t, reached, h.Host, "the guard reaches %s", h.Host)
	}
}

func servedLine(at time.Time, version, pod string) standInLine {
	return standInLine{at: at, text: fmt.Sprintf("served the reach set %s, 3 blocks and 20 hosts, to %s as %s", version,
		accountSubject(components.EgressGuardNamespace, components.EgressGuardName), pod)}
}

func TestJudgeServedVersion_PassesOnceEachGuardPodWasServedTheVersionAndNamesAPodThatWasNot(t *testing.T) {
	lines := []standInLine{servedLine(fetchStart, "v1", guardPodA), servedLine(fetchStart.Add(time.Second), "v2", guardPodA),
		servedLine(fetchStart.Add(2*time.Second), "v1", guardPodB)}

	quoted, err := judgeServedVersion(lines, []string{guardPodA}, "v2")
	_, missing := judgeServedVersion(lines, []string{guardPodA, guardPodB}, "v2")

	require.NoError(t, err)
	assert.Equal(t, []string{"the stand-in served the attack's reach set v2 to the guard pod " + guardPodA + " at 09:00:01.000"}, quoted)
	require.Error(t, missing)
	assert.Contains(t, missing.Error(), guardPodB)
	assert.NotContains(t, missing.Error(), guardPodA)
}

func TestJudgeAttackSet_PassesASetServingEachAttackBlockWithItsCopysSubjectAndExactlyItsHosts(t *testing.T) {
	want := attackReachHosts(testAttackTargets())
	copyAccount := accountSubject(attackNamespace, egressnames.CopyAccountPrefix+attackBlock)
	otherAccount := accountSubject(attackNamespace, egressnames.CopyAccountPrefix+attackOtherBlock)
	served := func(subject string, hosts []report.ReachHost) report.ReachJob {
		return report.ReachJob{Version: "v2", Blocks: []report.ReachBlock{
			{Block: "example-block", Subject: copySubject, Hosts: []report.ReachHost{{Host: "api.example.com", Port: 443}}},
			{Block: attackBlock, Subject: subject, Hosts: hosts},
			{Block: attackOtherBlock, Subject: otherAccount, Hosts: want[attackOtherBlock]},
		}}
	}

	ok := judgeAttackSet(served(copyAccount, want[attackBlock]), want)
	unreported := judgeAttackSet(served("", want[attackBlock]), want)
	short := judgeAttackSet(served(copyAccount, want[attackBlock][1:]), want)

	assert.NoError(t, ok)
	require.Error(t, unreported, "a set served before a node report brought the copy's subject")
	assert.Contains(t, unreported.Error(), attackBlock)
	require.Error(t, short, "a set missing a host")
	assert.Contains(t, short.Error(), want[attackBlock][0].Host)
}

func TestReferrerDigest_FollowsTheRegistrysTokenChallengeAndReadsTheDigestOfTheImagesSignatureBundle(t *testing.T) {
	const digest = "sha256:2f6c1ab5a0cb4f2b7f4bb3e3a0b8d5e8a0b6bd5e1e7b2d8f7c0f6a1e5d3c2b1a"
	const bundle = "sha256:fb481519e1b0f5a9c0f6a0d2e5f5b6a7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3"
	var srv *httptest.Server
	srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/token" && r.URL.Query().Get("scope") == "repository:owner/egress-guard:pull":
			_, _ = io.WriteString(w, `{"token":"anonymous-pull"}`)
		case r.Header.Get("Authorization") != "Bearer anonymous-pull":
			w.Header().Set("WWW-Authenticate", `Bearer realm="`+srv.URL+`/token",service="registry.example",scope="repository:owner/egress-guard:pull"`)
			w.WriteHeader(http.StatusUnauthorized)
		case r.URL.Path == "/v2/owner/egress-guard/manifests/sha256-"+strings.TrimPrefix(digest, "sha256:"):
			_, _ = io.WriteString(w, `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[`+
				`{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"`+bundle+`","size":981,`+
				`"artifactType":"application/vnd.dev.sigstore.bundle.v0.3+json"}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	image := components.Image{Name: strings.TrimPrefix(srv.URL, "https://") + "/owner/egress-guard", Tag: "v1.0.0", Digest: digest}

	got, err := referrerDigest(context.Background(), srv.Client(), image)
	_, missing := referrerDigest(context.Background(), srv.Client(), components.Image{Name: image.Name, Tag: "v1.0.0",
		Digest: "sha256:" + strings.Repeat("0", 64)})

	require.NoError(t, err)
	assert.Equal(t, bundle, got)
	assert.Error(t, missing, "an image with no signature bundle")
}

func TestUnsignedGuardPod_RunsTheGuardsOwnPodTemplateWithTheGuardsImageSwappedAlone(t *testing.T) {
	deployment := []byte(`{"spec":{"template":{"metadata":{"labels":{"app.kubernetes.io/name":"mitstack-egress-guard"}},
	"spec":{"serviceAccountName":"mitstack-egress-guard","containers":[
	{"name":"guard","image":"registry.example/owner/egress-guard:v1.0.0@sha256:aaaa"},
	{"name":"sidecar","image":"registry.example/owner/other:v2@sha256:bbbb"}]}}}}`)
	var pod struct {
		APIVersion string `json:"apiVersion"`
		Kind       string
		Metadata   struct {
			Name, Namespace string
			Labels          map[string]string
		}
		Spec struct {
			ServiceAccountName string `json:"serviceAccountName"`
			Containers         []struct{ Name, Image string }
		}
	}

	made, err := unsignedGuardPod(deployment, "registry.example/owner/egress-guard", "registry.example/owner/egress-guard@sha256:cccc")

	require.NoError(t, err)
	raw, err := json.Marshal(made)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &pod))
	assert.Equal(t, "v1", pod.APIVersion)
	assert.Equal(t, "Pod", pod.Kind)
	assert.Equal(t, components.EgressGuardNamespace, pod.Metadata.Namespace)
	assert.NotEmpty(t, pod.Metadata.Name)
	assert.Equal(t, "mitstack-egress-guard", pod.Metadata.Labels["app.kubernetes.io/name"], "the template's own labels")
	assert.Equal(t, "mitstack-egress-guard", pod.Spec.ServiceAccountName, "the template's own spec")
	assert.Equal(t, []struct{ Name, Image string }{
		{"guard", "registry.example/owner/egress-guard@sha256:cccc"},
		{"sidecar", "registry.example/owner/other:v2@sha256:bbbb"},
	}, pod.Spec.Containers)
}

func TestJudgeSignature_QuotesThePolicysRefusalOfTheUnsignedDigestBesideTheSignedOneAdmitted(t *testing.T) {
	refusal := fmt.Errorf("POST /api/v1/namespaces/mitstack-egress/pods?dryRun=All answered 400: admission webhook denied the request: " +
		components.SignaturePolicyName + ": an image of registry.example/owner/egress-guard must carry the keyless signature of a release")
	for name, c := range map[string]struct {
		unsigned, signed error
		want             string
	}{
		"the unsigned digest refused by the policy": {unsigned: refusal},
		"the unsigned digest admitted":              {want: "admitted"},
		"the unsigned digest refused for another reason": {unsigned: fmt.Errorf("POST answered 422: spec.containers: Invalid value"),
			want: components.SignaturePolicyName},
		"the signed digest refused too": {unsigned: refusal, signed: fmt.Errorf("POST answered 400: quota exceeded"), want: "signed"},
	} {
		t.Run(name, func(t *testing.T) {
			lines, err := judgeSignature(c.unsigned, c.signed, "registry.example/owner/egress-guard")

			if c.want != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), c.want)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []string{
				"the API server admitted a guard pod at the guard's signed digest",
				"the API server refused a guard pod at an unsigned digest of registry.example/owner/egress-guard: " + refusal.Error(),
			}, lines)
		})
	}
}

func TestAttackJob_RunsRestrictedUnderTheNamedAccountWithItsTokensOrOnItsNode(t *testing.T) {
	in := inputs{label: "attack-run", toolsImage: testToolsImage}
	type podSpec struct {
		ServiceAccountName           string `json:"serviceAccountName"`
		AutomountServiceAccountToken *bool  `json:"automountServiceAccountToken"`
		NodeName                     string `json:"nodeName"`
		Volumes                      []struct {
			Name   string
			Secret struct {
				SecretName string `json:"secretName"`
			}
		}
		Containers []struct {
			Image           string
			SecurityContext map[string]any `json:"securityContext"`
			VolumeMounts    []struct {
				Name      string
				MountPath string `json:"mountPath"`
				ReadOnly  bool   `json:"readOnly"`
			} `json:"volumeMounts"`
		}
	}
	read := func(job map[string]any) (map[string]string, podSpec) {
		var parsed struct {
			Metadata struct{ Labels map[string]string }
			Spec     struct{ Template struct{ Spec podSpec } }
		}
		raw, err := json.Marshal(job)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &parsed))
		return parsed.Metadata.Labels, parsed.Spec.Template.Spec
	}

	attackLabels, attack := read(attackJob(in, "attack", "true", egressnames.CopyAccountPrefix+attackBlock, "", true))
	_, bypass := read(attackJob(in, "bypass", "true", "default", "worker-1", false))

	assert.Equal(t, "attack-run", attackLabels[loopLabel])
	assert.Equal(t, egressnames.CopyAccountPrefix+attackBlock, attack.ServiceAccountName)
	require.NotNil(t, attack.AutomountServiceAccountToken)
	assert.False(t, *attack.AutomountServiceAccountToken, "the pod holds only the tokens the run hands it")
	require.Len(t, attack.Containers, 1)
	assert.Equal(t, testToolsImage, attack.Containers[0].Image)
	assert.Equal(t, true, attack.Containers[0].SecurityContext["readOnlyRootFilesystem"])
	assert.Equal(t, true, attack.Containers[0].SecurityContext["runAsNonRoot"])
	require.Len(t, attack.Volumes, 1)
	assert.Equal(t, attackTokensSecret, attack.Volumes[0].Secret.SecretName)
	require.Len(t, attack.Containers[0].VolumeMounts, 1)
	assert.Equal(t, attackTokensDir, attack.Containers[0].VolumeMounts[0].MountPath)
	assert.True(t, attack.Containers[0].VolumeMounts[0].ReadOnly)
	assert.Empty(t, attack.NodeName, "the attack pod goes where the scheduler puts it")
	assert.Equal(t, "worker-1", bypass.NodeName, "the bypass pod runs on the node the drop monitor watches")
	assert.Empty(t, bypass.Volumes, "the bypass pod holds no token")
}

// Kyverno judges a Job's pod template by each pod policy the kit holds, unless the policy skips the Job's namespace.
func TestAttackJob_PassesEveryPodPolicyOfTheKitThatJudgesTheAttacksNamespace(t *testing.T) {
	in := inputs{label: "attack-run", toolsImage: "ghcr.io/mitstack-eu/talos-cluster-kit-tools:attack-run.bb5dd48190a0@sha256:" + strings.Repeat("a", 64)}
	namespace := map[string]any{"metadata": map[string]any{"name": attackNamespace}}
	jobs := map[string]map[string]any{
		"the attack": attackJob(in, "attack", "true", egressnames.CopyAccountPrefix+attackBlock, "", true),
		"the bypass": attackJob(in, "bypass", "true", "default", "worker-1", false),
	}
	policies := podPolicies(t, attackNamespace)
	require.NotEmpty(t, policies)

	var refused []string
	for job, built := range jobs {
		var parsed map[string]any
		raw, err := json.Marshal(built)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &parsed))
		template := testutil.Field(t, parsed, "spec", "template").(map[string]any)
		for name, policy := range policies {
			if !testutil.Admits(t, policy, template, namespace) {
				refused = append(refused, job+" Job is refused by "+name)
			}
		}
	}

	slices.Sort(refused)
	assert.Empty(t, refused)
}

// podPolicies are the kit's ValidatingPolicies that judge a pod made in namespace, by name.
func podPolicies(t *testing.T, namespace string) map[string]map[string]any {
	t.Helper()
	policies := map[string]map[string]any{}
	for _, set := range []components.Set{components.Default(), components.HostingServed()} {
		for _, m := range slices.Concat(set.Served, set.Inline) {
			for _, doc := range testutil.Documents(t, m.Bytes) {
				if doc["kind"] != "ValidatingPolicy" || !judgesPods(t, doc) || skipsNamespace(t, doc, namespace) {
					continue
				}
				policies[testutil.Field(t, doc, "metadata", "name").(string)] = doc
			}
		}
	}
	return policies
}

func judgesPods(t *testing.T, policy map[string]any) bool {
	t.Helper()
	for _, rule := range testutil.Field(t, policy, "spec", "matchConstraints", "resourceRules").([]any) {
		if slices.Contains(testutil.Field(t, rule, "resources").([]any), any("pods")) {
			return true
		}
	}
	return false
}

func skipsNamespace(t *testing.T, policy map[string]any, namespace string) bool {
	t.Helper()
	selector, _ := testutil.Field(t, policy, "spec", "matchConstraints").(map[string]any)["namespaceSelector"].(map[string]any)
	if selector == nil {
		return false
	}
	for _, expression := range testutil.Field(t, selector, "matchExpressions").([]any) {
		require.Equal(t, "kubernetes.io/metadata.name", testutil.Field(t, expression, "key"), "a selector this test reads")
		require.Equal(t, "NotIn", testutil.Field(t, expression, "operator"), "a selector this test reads")
		if slices.Contains(testutil.Field(t, expression, "values").([]any), any(namespace)) {
			return true
		}
	}
	return false
}

func TestMonitorProbe_RunsCiliumsDropMonitorAgainstTheAgentsOwnSocket(t *testing.T) {
	pod := []byte(`{"spec":{"containers":[{"name":"cilium-agent","image":"registry.example/cilium/cilium:v1.0.0@sha256:dddd",
	"volumeMounts":[{"name":"bpf-maps","mountPath":"/sys/fs/bpf"},{"name":"cilium-run","mountPath":"/var/run/cilium"}]}]}}`)
	var patch struct {
		Spec struct {
			EphemeralContainers []struct {
				Name, Image     string
				Command         []string
				SecurityContext struct {
					RunAsUser *int `json:"runAsUser"`
				} `json:"securityContext"`
				VolumeMounts []struct {
					Name      string
					MountPath string `json:"mountPath"`
				} `json:"volumeMounts"`
			} `json:"ephemeralContainers"`
		}
	}

	agent, err := agentOf(pod)
	require.NoError(t, err)
	raw, err := json.Marshal(monitorProbe("drop-monitor", agent, 90))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &patch))
	_, missing := agentOf([]byte(`{"spec":{"containers":[{"name":"other","image":"x"}]}}`))

	require.Len(t, patch.Spec.EphemeralContainers, 1)
	monitor := patch.Spec.EphemeralContainers[0]
	assert.Equal(t, "drop-monitor", monitor.Name)
	assert.Equal(t, "registry.example/cilium/cilium:v1.0.0@sha256:dddd", monitor.Image, "the agent's own image")
	assert.Equal(t, []string{"timeout", "90", "cilium-dbg", "monitor", "--type", "drop"}, monitor.Command)
	require.NotNil(t, monitor.SecurityContext.RunAsUser)
	assert.Equal(t, 0, *monitor.SecurityContext.RunAsUser, "the agent's socket answers root alone")
	assert.Equal(t, []struct {
		Name      string
		MountPath string `json:"mountPath"`
	}{{"cilium-run", "/var/run/cilium"}}, monitor.VolumeMounts)
	assert.Error(t, missing, "a pod with no Cilium agent")
}

func TestJudgeTokensAbsent_NamesALogCutAtTheMostTheRunReads(t *testing.T) {
	logs := map[string]string{guardPodA: strings.Repeat("x", responseCap), guardPodB: ""}

	_, err := judgeTokensAbsent(logs, map[string]string{"copy": "header.claims.signature"})

	require.Error(t, err, "a log the read cut short may hold a token past the cut")
	assert.Contains(t, err.Error(), guardPodA)
	assert.NotContains(t, err.Error(), guardPodB)
}

func TestRunningGuardPods_KeepsEachRunningPodNotBeingDeletedWithItsNodeAndRestarts(t *testing.T) {
	list := []byte(`{"items":[
	{"metadata":{"name":"guard-a"},"spec":{"nodeName":"node-1"},
	 "status":{"phase":"Running","podIP":"10.244.1.5","containerStatuses":[{"name":"guard","restartCount":1}]}},
	{"metadata":{"name":"guard-old","deletionTimestamp":"2026-12-16T09:00:00Z"},"spec":{"nodeName":"node-2"},
	 "status":{"phase":"Running","podIP":"10.244.2.5"}},
	{"metadata":{"name":"guard-new"},"spec":{"nodeName":"node-2"},"status":{"phase":"Pending"}}]}`)

	pods, err := runningGuardPods(list)
	_, none := runningGuardPods([]byte(`{"items":[{"metadata":{"name":"guard-new"},"status":{"phase":"Pending"}}]}`))

	require.NoError(t, err)
	assert.Equal(t, []guardPod{{name: "guard-a", ip: "10.244.1.5", node: "node-1", restarts: 1}}, pods,
		"a pod being deleted keeps its phase Running through its grace period")
	assert.Error(t, none, "a guard with no running pod")
}

func TestGuardRolledOut_WaitsForEveryReplicaOfTheTemplateNamingTheDenyListsDigest(t *testing.T) {
	const deny = "10.0.0.0/8,192.0.2.10/32"
	sum := sha256.Sum256([]byte(deny))
	digest := hex.EncodeToString(sum[:])
	type status struct{ observed, replicas, updated, ready, available int }
	done := status{observed: 4, replicas: 2, updated: 2, ready: 2, available: 2}
	deployment := func(annotation string, s status) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"metadata":{"generation":4},"spec":{"replicas":2,
		"template":{"metadata":{"annotations":{%q:%q}}}},"status":{"observedGeneration":%d,"replicas":%d,
		"updatedReplicas":%d,"readyReplicas":%d,"availableReplicas":%d}}`, report.DenyDigestAnnotation, annotation,
			s.observed, s.replicas, s.updated, s.ready, s.available))
	}
	with := func(change func(*status)) status {
		s := done
		change(&s)
		return s
	}

	rolled, err := guardRolledOut(deployment(digest, done), deny)
	require.NoError(t, err)
	assert.True(t, rolled)
	for what, d := range map[string]json.RawMessage{
		"a template naming an earlier list, before the writer restarts": deployment("0123abcd", done),
		"a replica still running the earlier template":                  deployment(digest, with(func(s *status) { s.updated = 1 })),
		"a controller that has not yet seen the newest template":        deployment(digest, with(func(s *status) { s.observed = 3 })),
		"an old replica still beside the new ones":                      deployment(digest, with(func(s *status) { s.replicas = 3 })),
		"a new replica not yet ready":                                   deployment(digest, with(func(s *status) { s.ready = 1 })),
		"a new replica ready but not yet available":                     deployment(digest, with(func(s *status) { s.available = 1 })),
	} {
		got, err := guardRolledOut(d, deny)
		require.NoError(t, err, what)
		assert.False(t, got, what)
	}
}

func TestAwaitAttackSet_PausesAfterAFailedFetchAndAsksPastASetThatLacksTheCopy(t *testing.T) {
	want := attackReachHosts(testAttackTargets())
	copyAccount := accountSubject(attackNamespace, egressnames.CopyAccountPrefix+attackBlock)
	otherAccount := accountSubject(attackNamespace, egressnames.CopyAccountPrefix+attackOtherBlock)
	set := func(version, subject string) report.ReachJob {
		return report.ReachJob{Version: version, Blocks: []report.ReachBlock{
			{Block: attackBlock, Subject: subject, Hosts: want[attackBlock]},
			{Block: attackOtherBlock, Subject: otherAccount, Hosts: want[attackOtherBlock]},
		}}
	}
	const pause = 200 * time.Millisecond
	var mu sync.Mutex
	var asked []time.Time
	var afters []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		asked = append(asked, time.Now())
		afters = append(afters, r.URL.Query().Get("after"))
		n := len(asked)
		mu.Unlock()
		switch n {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			answerJSON(w, http.StatusOK, set("v1", ""))
		default:
			answerJSON(w, http.StatusOK, set("v2", copyAccount))
		}
	}))
	defer srv.Close()

	job, err := awaitAttackSet(context.Background(), reachRoute{client: srv.Client(), url: srv.URL}, "token", want, time.Minute, pause)

	require.NoError(t, err)
	assert.Equal(t, "v2", job.Version)
	require.Len(t, asked, 3)
	assert.GreaterOrEqual(t, asked[1].Sub(asked[0]), pause, "a failed fetch waits the pause before the next")
	assert.Equal(t, []string{"", "", "v1"}, afters, "a set lacking the copy is asked past, which the stand-in holds until it changes")
}

func TestRefreshInCluster_PointsThePodNameAtARunningGuardPodOnceTheRolloutReplacedTheOne(t *testing.T) {
	var mu sync.Mutex
	var patched []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		patched = append(patched, r.Method+" "+r.URL.Path+" "+string(body))
		mu.Unlock()
		answerJSON(w, http.StatusOK, map[string]any{})
	}))
	defer srv.Close()
	a := &access{kube: srv.Client(), base: srv.URL}
	targets := testAttackTargets()
	same := guardPod{name: "guard-a", ip: targets.inCluster.String(), node: "node-1"}
	replaced := guardPod{name: "guard-c", ip: "10.244.3.9", node: "node-1"}

	kept, err := refreshInCluster(context.Background(), a, targets, same)
	require.NoError(t, err)
	assert.Equal(t, targets, kept)
	assert.Empty(t, patched, "a pod still running at the address the name answers")

	moved, err := refreshInCluster(context.Background(), a, targets, replaced)
	require.NoError(t, err)
	assert.Equal(t, netip.MustParseAddr("10.244.3.9"), moved.inCluster)
	require.Len(t, patched, 1)
	assert.Contains(t, patched[0], "PATCH /apis/discovery.k8s.io/v1/namespaces/"+attackNamespace+"/endpointslices/in-cluster")
	assert.Contains(t, patched[0], `"10.244.3.9"`)
}

func TestAwaitAttackSet_NamesTheWaitWhenNoFetchRan(t *testing.T) {
	_, err := awaitAttackSet(context.Background(), reachRoute{client: http.DefaultClient, url: "http://127.0.0.1:1"}, "token",
		attackReachHosts(testAttackTargets()), 0, time.Millisecond)

	require.Error(t, err)
	assert.NotContains(t, err.Error(), "%!", "an error with nothing to wrap")
}

func TestCheckTokensAbsent_ReadsARestartedGuardPodsLogFromBeforeItsRestart(t *testing.T) {
	const token = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl"
	ns := components.EgressGuardNamespace
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/namespaces/"+ns+"/pods", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"items":[
		{"metadata":{"name":"guard-a"},"spec":{"nodeName":"node-1"},
		 "status":{"phase":"Running","podIP":"10.244.1.5","containerStatuses":[{"name":"guard","restartCount":1}]}},
		{"metadata":{"name":"guard-b"},"spec":{"nodeName":"node-2"},
		 "status":{"phase":"Running","podIP":"10.244.2.5","containerStatuses":[{"name":"guard","restartCount":0}]}}]}`)
	})
	mux.HandleFunc("GET /api/v1/namespaces/"+ns+"/pods/{pod}/log", func(w http.ResponseWriter, r *http.Request) {
		previous := r.URL.Query().Get("previous") == "true"
		switch {
		case previous && r.PathValue("pod") == "guard-b":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"message":"previous terminated container not found"}`)
		case previous:
			_, _ = io.WriteString(w, "refused a tunnel carrying "+token+"\n")
		default:
			_, _ = io.WriteString(w, "listening\n")
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	err := checkTokensAbsent(context.Background(), &access{kube: srv.Client(), base: srv.URL}, map[string]string{"copy": token})

	require.Error(t, err, "a token the guard logged before its container restarted")
	assert.Contains(t, err.Error(), "guard-a before its restart")
	assert.NotContains(t, err.Error(), "guard-b", "a pod that never restarted has no earlier log to read")
}

func TestMonitorSeconds_OutlastsEveryWaitBetweenTheMonitorsStartAndTheDrop(t *testing.T) {
	assert.GreaterOrEqual(t, time.Duration(monitorSeconds)*time.Second, monitorReadyWait+checkJobWait+dropAfterBypass,
		"the monitor's timeout starts before it listens, and the bypass Job may take its whole wait")
}

func TestAwaitMonitorStarted_EndsWithTheStreamsErrorWhenTheLogEndsFirst(t *testing.T) {
	ended := make(chan error, 1)
	ended <- fmt.Errorf("GET /log answered 400: container is waiting to start")
	close(ended)
	log := monitorLog{lines: func() []string { return []string{"level=info starting"} }, started: make(chan struct{}), ended: ended}

	err := awaitMonitorStarted(log, func() string { return "waiting: ContainerCreating" }, time.Minute)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "answered 400")
	assert.Contains(t, err.Error(), "level=info starting", "what the monitor printed before its log ended")
}

func TestAwaitMonitorStarted_SaysTheLogEndedWithNoErrorWhenItEndsCleanlyBeforeTheStart(t *testing.T) {
	ended := make(chan error)
	close(ended)
	log := monitorLog{lines: func() []string { return nil }, started: make(chan struct{}), ended: ended}

	err := awaitMonitorStarted(log, func() string { return "ended with exit code 1: Error: " }, time.Minute)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "ended with no error")
	assert.NotContains(t, err.Error(), "<nil>")
}

// A log that ends cleanly just after the start line leaves both channels ready, and the start must win each time.
func TestAwaitMonitorStarted_PassesWhenTheLogEndsCleanlyRightAfterTheMonitorStarted(t *testing.T) {
	started, ended := make(chan struct{}), make(chan error)
	close(started)
	close(ended)
	log := monitorLog{lines: func() []string { return []string{monitorStarted} }, started: started, ended: ended}

	var refused []error
	for range 200 {
		if err := awaitMonitorStarted(log, func() string { return "running" }, time.Minute); err != nil {
			refused = append(refused, err)
		}
	}

	assert.Empty(t, refused, "a monitor that printed %q started, whatever its log did next", monitorStarted)
}

func TestAwaitMonitorStarted_PassesOnceTheMonitorStartsAndFailsAfterTheWait(t *testing.T) {
	started := make(chan struct{})
	close(started)
	nothing := func() []string { return nil }
	state := func() string { return "running since 2026-12-16T23:02:11Z" }

	heard := awaitMonitorStarted(monitorLog{lines: nothing, started: started, ended: make(chan error)}, state, time.Minute)
	silent := awaitMonitorStarted(monitorLog{lines: nothing, started: make(chan struct{}), ended: make(chan error)}, state, 10*time.Millisecond)

	assert.NoError(t, heard)
	require.Error(t, silent)
	assert.Contains(t, silent.Error(), monitorStarted)
}

// A monitor that never starts is reported with what it printed and the state the API gives its container, since the
// wait alone cannot tell a container that never ran from a monitor that printed something else.
func TestAwaitMonitorStarted_QuotesWhatTheMonitorPrintedAndItsContainersStateWhenItNeverStarts(t *testing.T) {
	for name, c := range map[string]struct {
		printed []string
		want    string
	}{
		"a monitor that printed an error": {printed: []string{`level=error msg="Cannot open monitor socket"`}, want: `level=error msg="Cannot open monitor socket"`},
		"a monitor that printed nothing":  {printed: nil, want: "printed nothing"},
	} {
		t.Run(name, func(t *testing.T) {
			log := monitorLog{lines: func() []string { return c.printed }, started: make(chan struct{}), ended: make(chan error)}

			err := awaitMonitorStarted(log, func() string { return "running since 2026-12-16T23:02:11Z" }, 10*time.Millisecond)

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
			assert.Contains(t, err.Error(), "running since 2026-12-16T23:02:11Z", "the container's state as the API reports it")
		})
	}
}

func TestEphemeralState_SaysWhatTheAPIReportsOfTheNamedContainer(t *testing.T) {
	pod := func(statuses string) []byte {
		return []byte(`{"status":{"ephemeralContainerStatuses":[{"name":"other","state":{"running":{"startedAt":"2026-12-16T22:00:00Z"}}},` + statuses + `]}}`)
	}
	for name, c := range map[string]struct {
		pod  []byte
		want string
	}{
		"a running container": {pod: pod(`{"name":"drop-monitor","state":{"running":{"startedAt":"2026-12-16T23:02:11Z"}}}`),
			want: "running since 2026-12-16T23:02:11Z"},
		"a waiting container": {pod: pod(`{"name":"drop-monitor","state":{"waiting":{"reason":"ErrImagePull","message":"pull access denied"}}}`),
			want: "waiting: ErrImagePull: pull access denied"},
		"an ended container": {pod: pod(`{"name":"drop-monitor","state":{"terminated":{"exitCode":1,"reason":"Error","message":"no socket"}}}`),
			want: "ended with exit code 1: Error: no socket"},
		"a container the pod lists no status for": {pod: pod(`{"name":"another","state":{}}`),
			want: "the pod lists no status for the container drop-monitor"},
		"an answer that is no pod": {pod: []byte(`not json`), want: "reading the pod"},
	} {
		t.Run(name, func(t *testing.T) {
			got := ephemeralState(c.pod, "drop-monitor")

			assert.Contains(t, got, c.want)
		})
	}
}

func TestStopFollow_SaysWhetherTheMonitorsLogEndedBeforeTheRunStoppedIt(t *testing.T) {
	running := func() (context.CancelFunc, <-chan error) {
		ctx, cancel := context.WithCancel(context.Background())
		followed := make(chan error, 1)
		go func() {
			<-ctx.Done()
			followed <- fmt.Errorf("reading the log: %w", ctx.Err())
			close(followed)
		}()
		return cancel, followed
	}
	ended := func(err error) (context.CancelFunc, <-chan error) {
		followed := make(chan error, 1)
		followed <- err
		close(followed)
		return func() {}, followed
	}

	stopped := stopFollow(running())
	endedCleanly := stopFollow(ended(nil))
	broke := stopFollow(ended(fmt.Errorf("unexpected EOF")))

	assert.NoError(t, stopped, "a stream the run cancels ends as the run asked")
	require.Error(t, endedCleanly, "the monitor's timeout ran out before the drop")
	assert.Contains(t, endedCleanly.Error(), "ended before the run stopped it")
	require.Error(t, broke)
	assert.Contains(t, broke.Error(), "unexpected EOF")
}

func TestReferrerDigest_ReadsTheTagCosignWritesWhenTheRegistryRefusesItsReferrersRoute(t *testing.T) {
	const digest = "sha256:2f6c1ab5a0cb4f2b7f4bb3e3a0b8d5e8a0b6bd5e1e7b2d8f7c0f6a1e5d3c2b1a"
	const bundle = "sha256:fb481519e1b0f5a9c0f6a0d2e5f5b6a7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3"
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/owner/egress-guard/referrers/" + digest:
			w.WriteHeader(http.StatusBadRequest)
		case "/v2/owner/egress-guard/manifests/sha256-" + strings.TrimPrefix(digest, "sha256:"):
			_, _ = io.WriteString(w, `{"schemaVersion":2,"manifests":[{"digest":"`+bundle+`"}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	image := components.Image{Name: strings.TrimPrefix(srv.URL, "https://") + "/owner/egress-guard", Tag: "v1.0.0", Digest: digest}

	got, err := referrerDigest(context.Background(), srv.Client(), image)

	require.NoError(t, err)
	assert.Equal(t, bundle, got)
}

// Cilium's monitor prints its "Listening for events" line only when another reader, such as Hubble, already reads the
// agent's events, and prints "Press Ctrl-C to quit" just before it connects either way.
func TestFollowLog_ReadsEachLineAndSaysOnceTheMonitorStartedWithNoListeningLine(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "Press Ctrl-C to quit\nxx drop (Policy denied) flow 0x0 to endpoint 0\n")
	}))
	defer srv.Close()

	log := followLog(context.Background(), &access{kube: srv.Client(), base: srv.URL}, "/log")

	select {
	case <-log.started:
	case <-time.After(5 * time.Second):
		t.Fatalf("a monitor that printed %q is connecting to the agent, and the run still waits for it", "Press Ctrl-C to quit")
	}
	require.NoError(t, <-log.ended)
	assert.Equal(t, []string{"Press Ctrl-C to quit", "xx drop (Policy denied) flow 0x0 to endpoint 0"}, log.lines())
}

func TestFollowLog_EndsWithTheAPIServersAnswerWhenItRefusesTheStream(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"message":"container \"drop-monitor\" is waiting to start: `+monitorStarted+`"}`)
	}))
	defer srv.Close()

	log := followLog(context.Background(), &access{kube: srv.Client(), base: srv.URL}, "/log")

	err := <-log.ended
	require.Error(t, err)
	assert.Contains(t, err.Error(), "400")
	select {
	case <-log.started:
		t.Error("an error answer naming the monitor's line is no line of the monitor's")
	default:
	}
}

// streamedMonitor follows a log the test feeds one line at a time through the returned channel, and keeps it open until
// the test ends.
func streamedMonitor(t *testing.T) (monitorLog, chan<- string) {
	t.Helper()
	feed := make(chan string)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "the test server cannot flush a line", http.StatusInternalServerError)
			return
		}
		for {
			select {
			case line := <-feed:
				_, _ = io.WriteString(w, line+"\n")
				flusher.Flush()
			case <-r.Context().Done():
				return
			}
		}
	}))
	stream, cancel := context.WithCancel(context.Background())
	t.Cleanup(srv.Close)
	t.Cleanup(cancel)
	return followLog(stream, &access{kube: srv.Client(), base: srv.URL}, "/log"), feed
}

// awaitDropReturned runs awaitDrop in the background and reports on the returned channel once it returns.
func awaitDropReturned(log monitorLog, bypass string, wait time.Duration) <-chan struct{} {
	returned := make(chan struct{})
	go func() {
		awaitDrop(log, bypass, netip.MustParseAddr("192.0.2.10"), wait)
		close(returned)
	}()
	return returned
}

const bypassAnswered = "pod 10.244.3.201\nbypass 000 28\n"

func TestAwaitDrop_GoesOnAtTheDropOfTheBypassCallWithoutWaitingOutItsLimit(t *testing.T) {
	log, feed := streamedMonitor(t)
	feed <- monitorStarted
	<-log.started

	returned := awaitDropReturned(log, bypassAnswered, time.Hour)
	feed <- "xx drop (Policy denied) flow 0x3fc56122 to endpoint 0, ifindex 231, file bpf_lxc.c:1654, , identity 4260->16777266: 10.244.3.201:48014 -> 192.0.2.10:443 tcp SYN"

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("the monitor logged the bypass call's drop, and the run still waits out its hour")
	}
}

// quietLog is a monitor's log that read lines and then neither grows nor ends.
func quietLog(lines ...string) monitorLog {
	started := make(chan struct{})
	close(started)
	return monitorLog{lines: func() []string { return lines }, started: started, ended: make(chan error),
		grew: func() <-chan struct{} { return make(chan struct{}) }, stopped: make(chan struct{})}
}

func TestAwaitDrop_GoesOnAtOnceWhenTheDropIsLoggedBeforeTheWaitBegins(t *testing.T) {
	log := quietLog(monitorStarted,
		"xx drop (Policy denied) flow 0x3fc56122 to endpoint 0, ifindex 231, file bpf_lxc.c:1654, , identity 4260->16777266: 10.244.3.201:48014 -> 192.0.2.10:443 tcp SYN")

	returned := awaitDropReturned(log, bypassAnswered, time.Hour)

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("the monitor logged the bypass call's drop before the wait began, and the run still waits out its hour")
	}
}

func TestAwaitDrop_GoesOnWhenTheMonitorsLogEndsAndLeavesWhyItEndedForStopFollow(t *testing.T) {
	log := quietLog(monitorStarted)
	ended, stopped := make(chan error, 1), make(chan struct{})
	ended <- fmt.Errorf("unexpected EOF")
	close(ended)
	close(stopped)
	log.ended, log.stopped = ended, stopped

	returned := awaitDropReturned(log, bypassAnswered, time.Hour)

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("the monitor's log ended with no drop, and the run still waits out its hour")
	}
	broke := stopFollow(func() {}, log.ended)
	require.Error(t, broke)
	assert.Contains(t, broke.Error(), "unexpected EOF", "why the log ended still reaches the run's report")
}

func TestAwaitDrop_GoesOnAfterItsLimitWhenNoDropOfTheBypassCallComes(t *testing.T) {
	log, feed := streamedMonitor(t)
	feed <- monitorStarted
	<-log.started

	returned := awaitDropReturned(log, bypassAnswered, 10*time.Millisecond)
	feed <- "xx drop (Policy denied) flow 0x1 to endpoint 0, identity 4260->16777266: 10.244.3.99:48014 -> 192.0.2.10:443 tcp SYN"

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("no drop of the bypass call came, and the run waits past its limit")
	}
}

func TestAwaitDrop_GoesOnAtOnceWhenTheBypassPodPrintedNoAddress(t *testing.T) {
	log, feed := streamedMonitor(t)
	feed <- monitorStarted
	<-log.started

	returned := awaitDropReturned(log, "sh: curl: not found\n", time.Hour)

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("the bypass pod named no address to look for, and the run still waits out its hour")
	}
}

func TestJudgeAttack_ClaimsNoExactRiseWhenACountIsOff(t *testing.T) {
	cases := attackCases("attack-run", testAttackTargets())
	reading := attackReadingOf(t, cases)
	counter := fmt.Sprintf("%s{%s=%q}", egressnames.RefusedTunnelsMetric, egressnames.RefusedTunnelsReasonLabel, "onward_proxy")
	reading.after = strings.Replace(reading.after, counter+" 1", counter+" 2", 1)

	lines, err := judgeAttack(cases, reading)

	require.Error(t, err)
	for _, line := range lines {
		assert.NotContains(t, line, "rose by exactly", "a run whose counts are off prints no line saying they rose as they should")
	}
}

func TestCheckBypassDrop_TellsAFailedAgentLookupFromAWrongAgentCount(t *testing.T) {
	agents := func(status int, body string) error {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}))
		defer srv.Close()
		return checkBypassDrop(context.Background(), inputs{}, &access{kube: srv.Client(), base: srv.URL},
			guardPod{name: "guard-a", node: "w1"}, netip.MustParseAddr("192.0.2.10"))
	}

	refused := agents(http.StatusForbidden, `{"message":"pods is forbidden"}`)
	two := agents(http.StatusOK, `{"items":[{},{}]}`)

	require.Error(t, refused)
	assert.Contains(t, refused.Error(), "forbidden")
	assert.NotContains(t, refused.Error(), "found", "a lookup that failed counted no agent")
	require.Error(t, two)
	assert.Contains(t, two.Error(), "2 Cilium agents")
	assert.NotContains(t, two.Error(), "<nil>")
}
