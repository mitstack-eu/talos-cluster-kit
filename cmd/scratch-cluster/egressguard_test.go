// Once the cluster stands, the run gathers each proof of the egress guard a scratch cluster can give and fails on any it cannot read.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var fetchStart = time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)

const (
	guardPodA = "mitstack-egress-guard-7c9d-a1"
	guardPodB = "mitstack-egress-guard-7c9d-b2"
)

func deploymentFrom(t *testing.T, raw string) guardDeployment {
	t.Helper()
	var d guardDeployment
	require.NoError(t, json.Unmarshal([]byte(raw), &d), "decoding a Deployment")
	return d
}

func TestJudgeGuardReplicas_PassesWhenEveryReplicaTheDeploymentAsksForIsReady(t *testing.T) {
	line, err := judgeGuardReplicas(deploymentFrom(t, `{"spec":{"replicas":2},"status":{"readyReplicas":2}}`))

	require.NoError(t, err)
	assert.Contains(t, line, "2 of 2 replicas ready", "the quotable reading")
}

func TestJudgeGuardReplicas_NamesTheReadyCountItReadWhenAReplicaIsNotReady(t *testing.T) {
	for name, raw := range map[string]string{
		"one of two ready":  `{"spec":{"replicas":2},"status":{"readyReplicas":1}}`,
		"none ready":        `{"spec":{"replicas":2},"status":{}}`,
		"no replica wanted": `{"spec":{"replicas":0},"status":{"readyReplicas":0}}`,
	} {
		t.Run(name, func(t *testing.T) {
			d := deploymentFrom(t, raw)

			_, err := judgeGuardReplicas(d)

			require.Error(t, err, "%s", raw)
			assert.Contains(t, err.Error(), fmt.Sprintf("%d of %d", d.Status.ReadyReplicas, d.Spec.Replicas), "the reading")
		})
	}
}

// fakeTokenAPI answers a TokenRequest for any service account with a token key signs for that account and audiences.
func fakeTokenAPI(t *testing.T, key clusterKey, now func() time.Time) *access {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/namespaces/{namespace}/serviceaccounts/{account}/token", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Spec struct {
				Audiences []string `json:"audiences"`
			} `json:"spec"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
		subject := "system:serviceaccount:" + r.PathValue("namespace") + ":" + r.PathValue("account")
		answerJSON(w, http.StatusCreated, map[string]any{"status": map[string]string{"token": key.token(t, subject, request.Spec.Audiences, now())}})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &access{kube: srv.Client(), base: srv.URL}
}

func servedRoute(t *testing.T, s *loggedStandIn) reachRoute {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return reachRoute{client: srv.Client(), url: srv.URL + reachPath}
}

func TestCheckReachTokens_ReadsTheGuardsTokenServedAndAnotherAudienceAndAnotherAccountRefused(t *testing.T) {
	s, key, _ := reachingStandIn(t, listedHosts)
	a := fakeTokenAPI(t, key, s.now)

	lines, err := checkReachTokens(context.Background(), a, servedRoute(t, s))

	require.NoError(t, err)
	require.Len(t, lines, 3, "one line per token")
	assert.Contains(t, lines[0], "answered 200", "the guard's own token")
	assert.Contains(t, lines[1], egressnames.GuardAudience, "the guard's account under the audience copies present")
	assert.Contains(t, lines[1], "answered 401")
	assert.Contains(t, lines[2], "answered 401", "an account that is neither the guard's nor the policy writer's")
	for _, line := range append(lines, s.lines...) {
		assert.NotContains(t, line, "eyJ", "no line holds a token")
	}
}

func TestCheckReachTokens_FailsNamingTheAnswerWhenTheGuardsOwnTokenIsRefused(t *testing.T) {
	s, _, _ := reachingStandIn(t, listedHosts)
	a := fakeTokenAPI(t, newClusterKey(t, "cluster-key-1"), s.now)

	_, err := checkReachTokens(context.Background(), a, servedRoute(t, s))

	require.Error(t, err, "a token the reported keys do not verify")
	assert.Contains(t, err.Error(), "answered 401, want 200")
}

func TestCheckHeldFetch_FetchesTheSetThenNamesItAndReadsTheSameSetOnceTheHoldEnds(t *testing.T) {
	s, key, _ := reachingStandIn(t, listedHosts)
	s.reachHold = 20 * time.Millisecond

	line, err := checkHeldFetch(context.Background(), fakeTokenAPI(t, key, s.now), servedRoute(t, s), s.reachHold)

	require.NoError(t, err)
	assert.Contains(t, line, "waited")
}

func TestJudgeHeldFetch_PassesAFetchAnsweredWithTheSetItNamedAtTheEndOfTheHold(t *testing.T) {
	line, err := judgeHeldFetch("v1", "v1", 50*time.Second+300*time.Millisecond, 50*time.Second)

	require.NoError(t, err)
	assert.Contains(t, line, "50.3s", "how long the fetch waited")
	assert.Contains(t, line, "hold of 50s")
}

func TestJudgeHeldFetch_RefusesAFetchAnsweredEarlyOrWithAnotherSet(t *testing.T) {
	for name, c := range map[string]struct {
		answered string
		waited   time.Duration
		want     string
	}{
		"answered at once":       {answered: "v1", waited: 100 * time.Millisecond, want: "100ms"},
		"answered past the hold": {answered: "v1", waited: 2 * time.Minute, want: "2m0s"},
		"answered another set":   {answered: "v2", waited: 50 * time.Second, want: "v2"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := judgeHeldFetch("v1", c.answered, c.waited, 50*time.Second)

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want, "the error names what it read")
		})
	}
}

func journalJSON(at time.Time, message string) string {
	raw, _ := json.Marshal(map[string]string{"__REALTIME_TIMESTAMP": strconv.FormatInt(at.UnixMicro(), 10), "MESSAGE": message})
	return string(raw)
}

func TestParseStandInJournal_ReadsEachLinesTimeAndMessage(t *testing.T) {
	line, ok := parseStandInJournal(journalJSON(fetchStart, "GET /v1/reach/sub_mit7286 from 203.0.113.9 answered 200"))

	require.True(t, ok)
	assert.True(t, fetchStart.Equal(line.at), "at %s; want %s", line.at, fetchStart)
	assert.Equal(t, "GET /v1/reach/sub_mit7286 from 203.0.113.9 answered 200", line.text)
}

func TestParseStandInJournal_SkipsALineThatIsNoJournalEntry(t *testing.T) {
	_, ok := parseStandInJournal("-- No entries --")

	assert.False(t, ok)
}

func TestFollowStandIn_ReturnsTheLinesOnceTheyAreEnough(t *testing.T) {
	fakeSSH(t, journalJSON(fetchStart, "first")+"\\n"+journalJSON(fetchStart.Add(time.Second), "second")+"\\n"+
		journalJSON(fetchStart.Add(2*time.Second), "third")+"\\n", "", "0", "")

	lines, err := followStandIn(context.Background(), nil, "root@203.0.113.7", journalCursor, time.Minute,
		func(read []standInLine) bool { return len(read) == 2 })

	require.NoError(t, err)
	require.Len(t, lines, 2)
	assert.Equal(t, "second", lines[1].text)
}

func TestFollowStandIn_ReturnsWhatItReadAndSaysTheFollowEndedBeforeTheLinesWereEnough(t *testing.T) {
	fakeSSH(t, journalJSON(fetchStart, "first")+"\\n", "Connection closed", "255", "")

	lines, err := followStandIn(context.Background(), nil, "root@203.0.113.7", journalCursor, time.Minute,
		func([]standInLine) bool { return false })

	require.Error(t, err)
	assert.Len(t, lines, 1, "what it read before the follow ended")
	assert.Contains(t, err.Error(), "Connection closed", "ssh's own words")
}

func served(at time.Time, version string, hosts int, subject, caller string) standInLine {
	return standInLine{at: at, text: fmt.Sprintf("served the reach set %s, 1 blocks and %d hosts, to %s as %s", version, hosts, subject, caller)}
}

// steadyFetches are the stand-in's lines while both guard pods and the policy writer fetch an unchanged set of two hosts.
func steadyFetches() []standInLine {
	return []standInLine{
		served(fetchStart, "v1", 2, writerSubject, "egress-policy"),
		served(fetchStart.Add(time.Second), "v1", 2, guardSubject, guardPodA),
		served(fetchStart.Add(2*time.Second), "v1", 2, guardSubject, guardPodB),
		served(fetchStart.Add(51*time.Second), "v1", 2, guardSubject, guardPodA),
		served(fetchStart.Add(52*time.Second), "v1", 2, guardSubject, guardPodB),
	}
}

func TestJudgeReachFetches_QuotesTheWritersAndEachGuardPodsFetchAndTheGapTheHoldMakes(t *testing.T) {
	lines, err := judgeReachFetches(steadyFetches(), []string{guardPodA, guardPodB}, 50*time.Second)

	require.NoError(t, err)
	all := strings.Join(lines, "\n")
	assert.Contains(t, all, "to the policy writer")
	assert.Contains(t, all, "to the guard pod "+guardPodA)
	assert.Contains(t, all, "to the guard pod "+guardPodB)
	assert.Contains(t, all, "50.0s after", "the gap between a guard pod's answers")
}

func TestJudgeReachFetches_NamesWhatTheStandInNeverServed(t *testing.T) {
	steady := steadyFetches()
	for name, c := range map[string]struct {
		lines []standInLine
		want  string
	}{
		"no fetch at all":      {want: "served the policy writer no reach set"},
		"the writer alone":     {lines: steady[:1], want: "served the guard pod " + guardPodA + " no reach set"},
		"one guard pod silent": {lines: []standInLine{steady[0], steady[1], steady[3]}, want: guardPodB},
		"no repeat fetch":      {lines: steady[:3], want: "no guard pod fetched the set it holds again"},
		"a repeat fetch at once": {lines: []standInLine{steady[0], steady[1], steady[2],
			served(fetchStart.Add(3*time.Second), "v1", 2, guardSubject, guardPodA)}, want: "no guard pod fetched the set it holds again"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := judgeReachFetches(c.lines, []string{guardPodA, guardPodB}, 50*time.Second)

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

func TestJudgeReachFetches_CountsNoFetchUnderTheGuardsAccountFromACallerThatIsNoGuardPod(t *testing.T) {
	lines := []standInLine{
		served(fetchStart, "v1", 2, writerSubject, "egress-policy"),
		served(fetchStart.Add(time.Second), "v1", 2, guardSubject, reachProbeCaller),
		served(fetchStart.Add(51*time.Second), "v1", 2, guardSubject, reachProbeCaller),
	}

	_, err := judgeReachFetches(lines, []string{guardPodA}, 50*time.Second)

	require.Error(t, err, "the run's own fetches under the guard's account")
	assert.Contains(t, err.Error(), guardPodA)
}

// A guard pod's refusal counts and its take of the grown set need only that pod to hold a set.
func TestJudgeReachFetches_MarksAGuardPodLeftWithoutASetApartFromAnyOtherGap(t *testing.T) {
	steady := steadyFetches()
	for name, c := range map[string]struct {
		lines         []standInLine
		guardPodUnset bool
	}{
		"the policy writer served no set while both guard pods hold one": {lines: steady[1:]},
		"both guard pods served once with no repeat fetch":               {lines: steady[:3]},
		"one guard pod served no set":                                    {lines: []standInLine{steady[0], steady[1], steady[3]}, guardPodUnset: true},
		"no fetch at all":                                                {guardPodUnset: true},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := judgeReachFetches(c.lines, []string{guardPodA, guardPodB}, 50*time.Second)

			require.Error(t, err)
			assert.Equal(t, c.guardPodUnset, errors.Is(err, errGuardPodUnset), "errors.Is(%v, errGuardPodUnset)", err)
		})
	}
}

var grownTaken = fetchStart.Add(2 * time.Minute)

// tookLine is the stand-in's line on taking the grown file, which then serves the set v2.
func tookLine() standInLine {
	return standInLine{at: grownTaken, text: reachHostsTaken + " from /var/lib/scratch-stand-in/reach-hosts: 2 blocks and 3 hosts, serving v2"}
}

func grownLines(gap time.Duration, version string, hosts int) []standInLine {
	return append(steadyFetches(), tookLine(),
		served(grownTaken.Add(gap), version, hosts, guardSubject, guardPodA),
		served(grownTaken.Add(gap+time.Millisecond), version, hosts, guardSubject, guardPodB))
}

func TestJudgeGrownSet_TakesAnAnswerTheJournalHoldsBeforeTheStandInsLineOnTakingTheFile(t *testing.T) {
	lines := append(steadyFetches(),
		served(grownTaken.Add(-time.Millisecond), "v2", 3, guardSubject, guardPodA),
		served(grownTaken.Add(-time.Millisecond), "v2", 3, guardSubject, guardPodB),
		tookLine())

	out, err := judgeGrownSet(lines, []string{guardPodA, guardPodB}, 3, 50*time.Second)

	require.NoError(t, err, "a woken fetch may log its answer before the stand-in logs taking the file")
	require.Len(t, out, 3)
	assert.Contains(t, out[1], "v2 with 3 hosts")
}

func TestJudgeGrownSet_QuotesEachGuardPodTakingTheNewSetAsSoonAsTheStandInTookTheFile(t *testing.T) {
	lines, err := judgeGrownSet(grownLines(200*time.Millisecond, "v2", 3), []string{guardPodA, guardPodB}, 3, 50*time.Second)

	require.NoError(t, err)
	require.Len(t, lines, 3, "the stand-in's line, then one per guard pod")
	assert.Contains(t, lines[1], guardPodA)
	assert.Contains(t, lines[1], "v2 with 3 hosts")
	assert.Contains(t, lines[1], "0.2s after")
}

// withTook is lines with the stand-in's line on taking the grown file reading text.
func withTook(lines []standInLine, text string) []standInLine {
	out := slices.Clone(lines)
	for i := range out {
		if strings.HasPrefix(out[i].text, reachHostsTaken) {
			out[i].text = text
		}
	}
	return out
}

// A guard pod the stand-in never wakes re-fetches when its own hold ends, which can fall anywhere in the 50 seconds
// after the stand-in takes the file, so only an answer within seconds shows the wake-up.
func TestJudgeGrownSet_RefusesASetThatDidNotChangeNamedNoVersionOrCameLaterThanAWokenFetch(t *testing.T) {
	file := reachHostsTaken + " from /var/lib/scratch-stand-in/reach-hosts: 2 blocks and 3 hosts"
	for name, c := range map[string]struct {
		lines []standInLine
		want  string
	}{
		"the stand-in never took the file": {lines: steadyFetches(), want: "never logged " + reachHostsTaken},
		"the same set":                     {lines: grownLines(time.Second, "v1", 2), want: "never served the grown set v2"},
		"two hosts where three were named": {lines: grownLines(time.Second, "v2", 2), want: "2 hosts, want 3"},
		"answered when the hold ended":     {lines: grownLines(49*time.Second, "v2", 3), want: "49.0s after"},
		"answered by the pod's own re-fetch thirty seconds on": {
			lines: grownLines(30*time.Second, "v2", 3), want: "30.0s after"},
		"a took line naming no version": {lines: withTook(grownLines(time.Second, "v2", 3), file), want: "names no set it serves"},
		"a took line serving no set yet": {
			lines: withTook(grownLines(time.Second, "v2", 3), file+", serving -"), want: "names no set it serves"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := judgeGrownSet(c.lines, []string{guardPodA, guardPodB}, 3, 50*time.Second)

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

func metricLine(phase, reason string, value int) string {
	return fmt.Sprintf("%s %s{%s=%q} %d", phase, egressnames.RefusedTunnelsMetric, egressnames.RefusedTunnelsReasonLabel, reason, value)
}

// refusalLog is what the probe in a guard pod prints: the counters, refusalProbeTunnels answers, then the counters again.
func refusalLog(before, after map[string]int, answer string) string {
	var b strings.Builder
	for _, reason := range []string{"no_set", noTokenReason, "token_refused"} {
		fmt.Fprintln(&b, metricLine("before", reason, before[reason]))
	}
	for range refusalProbeTunnels {
		fmt.Fprintln(&b, "tunnel "+answer)
	}
	for _, reason := range []string{"no_set", noTokenReason, "token_refused"} {
		fmt.Fprintln(&b, metricLine("after", reason, after[reason]))
	}
	return b.String()
}

func TestJudgeRefusalCounts_PassesWhenNoTokenRisesByEachTunnelAndEveryOtherReasonStays(t *testing.T) {
	for name, c := range map[string]struct {
		before, after map[string]int
		wantBefore    string
	}{
		"a first run, every reason at zero before the probe": {
			before:     nil,
			after:      map[string]int{noTokenReason: refusalProbeTunnels},
			wantBefore: fmt.Sprintf("for 3 reasons, %s at 0", noTokenReason),
		},
		"a rerun on a guard pod that counted refusals before": {
			before:     map[string]int{"no_set": 3, noTokenReason: refusalProbeTunnels},
			after:      map[string]int{"no_set": 3, noTokenReason: 2 * refusalProbeTunnels},
			wantBefore: fmt.Sprintf("for 3 reasons, %s at %d", noTokenReason, refusalProbeTunnels),
		},
	} {
		t.Run(name, func(t *testing.T) {
			lines, err := judgeRefusalCounts(refusalLog(c.before, c.after, "407"))

			require.NoError(t, err)
			all := strings.Join(lines, "\n")
			assert.Contains(t, all, c.wantBefore)
			assert.Contains(t, all, fmt.Sprintf("%d tunnels with no token each answered 407", refusalProbeTunnels))
			assert.Contains(t, all, fmt.Sprintf("rose by exactly the probe's tunnels, %s by %d, and every other reason stayed",
				noTokenReason, refusalProbeTunnels))
		})
	}
}

func TestJudgeRefusalCounts_NamesTheCounterOrAnswerThatIsOff(t *testing.T) {
	rose := map[string]int{noTokenReason: refusalProbeTunnels}
	earlier := map[string]int{"no_set": 3, noTokenReason: refusalProbeTunnels}
	for name, c := range map[string]struct {
		log, want string
	}{
		"no counter read":          {log: "tunnel 407\n", want: "read no " + egressnames.RefusedTunnelsMetric},
		"no_token rose too little": {log: refusalLog(nil, map[string]int{noTokenReason: 24}, "407"), want: noTokenReason + " rose by 24, want 25"},
		"no_token rose too much on a rerun": {log: refusalLog(earlier, map[string]int{"no_set": 3, noTokenReason: 51}, "407"),
			want: noTokenReason + " rose by 26, want 25"},
		"another reason rose on a rerun": {log: refusalLog(earlier, map[string]int{"no_set": 4, noTokenReason: 50}, "407"),
			want: "no_set rose by 1, want 0"},
		"counted as no set":    {log: refusalLog(nil, map[string]int{"no_set": refusalProbeTunnels}, "407"), want: "no_set rose by"},
		"a tunnel let through": {log: refusalLog(nil, rose, "200"), want: "answered 200"},
		"a tunnel too few":     {log: strings.Replace(refusalLog(nil, rose, "407"), "tunnel 407\n", "", 1), want: "opened 24 tunnels, want 25"},
		"no_token unread before": {log: strings.Replace(refusalLog(nil, rose, "407"), metricLine("before", noTokenReason, 0)+"\n", "", 1),
			want: "count of " + noTokenReason + " is missing before or after the probe"},
		"a reason read only after": {log: refusalLog(nil, rose, "407") + metricLine("after", "stale_set", 1) + "\n",
			want: "count of stale_set is missing before or after the probe"},
		"a count that is no number": {log: strings.Replace(refusalLog(nil, rose, "407"), metricLine("before", noTokenReason, 0),
			"before "+egressnames.RefusedTunnelsMetric+`{`+egressnames.RefusedTunnelsReasonLabel+`="no_token"} many`, 1),
			want: `no_token reads "many"`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := judgeRefusalCounts(c.log)

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

func TestJudgeMetricsReach_PassesWhenTheProbesNetworkAnswersAndTheGuardsMetricsPortDoesNot(t *testing.T) {
	lines, err := judgeMetricsReach("control 200 0\nguard 28\n")

	require.NoError(t, err)
	assert.Contains(t, strings.Join(lines, "\n"), "no answer")
}

func TestJudgeMetricsReach_NamesWhatTheProbeRead(t *testing.T) {
	for name, c := range map[string]struct {
		log, want string
	}{
		"the probe's own network silent":   {log: "control 000 28\nguard 28\n", want: "proves nothing"},
		"the metrics port answered":        {log: "control 200 0\nguard 0\n", want: "answered"},
		"the metrics port refused at once": {log: "control 200 0\nguard 7\n", want: "curl exit 7"},
		"the probe printed nothing":        {log: "", want: "printed no"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := judgeMetricsReach(c.log)

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

type probeContainer struct {
	Name            string   `json:"name"`
	Image           string   `json:"image"`
	Command         []string `json:"command"`
	SecurityContext struct {
		RunAsNonRoot             *bool `json:"runAsNonRoot"`
		AllowPrivilegeEscalation *bool `json:"allowPrivilegeEscalation"`
		ReadOnlyRootFilesystem   *bool `json:"readOnlyRootFilesystem"`
		Capabilities             struct {
			Drop []string `json:"drop"`
		} `json:"capabilities"`
		SeccompProfile struct {
			Type string `json:"type"`
		} `json:"seccompProfile"`
	} `json:"securityContext"`
	Resources struct {
		Limits map[string]string `json:"limits"`
	} `json:"resources"`
}

func asJSON[T any](t *testing.T, v any) T {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	var out T
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

func assertRestricted(t *testing.T, c probeContainer) {
	t.Helper()
	sc := c.SecurityContext
	require.NotNil(t, sc.RunAsNonRoot)
	require.NotNil(t, sc.AllowPrivilegeEscalation)
	require.NotNil(t, sc.ReadOnlyRootFilesystem)
	assert.True(t, *sc.RunAsNonRoot)
	assert.False(t, *sc.AllowPrivilegeEscalation)
	assert.True(t, *sc.ReadOnlyRootFilesystem)
	assert.Equal(t, []string{"ALL"}, sc.Capabilities.Drop)
	assert.Equal(t, "RuntimeDefault", sc.SeccompProfile.Type)
}

func TestEphemeralProbe_RunsAsNonRootWithEveryCapabilityDroppedAndNoEscalation(t *testing.T) {
	patch := asJSON[struct {
		Spec struct {
			EphemeralContainers []probeContainer `json:"ephemeralContainers"`
		} `json:"spec"`
	}](t, ephemeralProbe("refusal-probe-1", testToolsImage, "echo probe"))

	require.Len(t, patch.Spec.EphemeralContainers, 1)
	assertRestricted(t, patch.Spec.EphemeralContainers[0])
}

func TestEphemeralEnded_ReadsOnlyTheNamedContainersEnd(t *testing.T) {
	for name, c := range map[string]struct {
		raw  string
		want bool
	}{
		"the probe ended":         {raw: `{"status":{"ephemeralContainerStatuses":[{"name":"probe","state":{"terminated":{"exitCode":0}}}]}}`, want: true},
		"the probe runs":          {raw: `{"status":{"ephemeralContainerStatuses":[{"name":"probe","state":{"running":{}}}]}}`},
		"another probe ended":     {raw: `{"status":{"ephemeralContainerStatuses":[{"name":"earlier","state":{"terminated":{"exitCode":0}}}]}}`},
		"no ephemeral status yet": {raw: `{"status":{}}`},
	} {
		t.Run(name, func(t *testing.T) {
			var pod podState
			require.NoError(t, json.Unmarshal([]byte(c.raw), &pod))

			assert.Equal(t, c.want, ephemeralEnded(pod, "probe"))
		})
	}
}

type probeJob struct {
	Metadata struct {
		Labels map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		TTLSecondsAfterFinished *int `json:"ttlSecondsAfterFinished"`
		Template                struct {
			Metadata struct {
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
			Spec struct {
				Containers []probeContainer `json:"containers"`
			} `json:"spec"`
		} `json:"template"`
	} `json:"spec"`
}

func TestMetricsProbeJob_RunsAsNonRootWithEveryCapabilityDroppedAndNoEscalation(t *testing.T) {
	job := asJSON[probeJob](t, metricsProbeJob(inputs{label: "mit7286", toolsImage: testToolsImage}, "echo probe"))

	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	assertRestricted(t, job.Spec.Template.Spec.Containers[0])
}

// The Job and its pod carry the run's label, which marks what the run makes beside the kit's own, and the cluster
// deletes the Job once it ends, since an ended Job keeps its pod.
func TestMetricsProbeJob_CarriesTheRunsLabelLimitsItsPodAndIsDeletedOnceItEnds(t *testing.T) {
	job := asJSON[probeJob](t, metricsProbeJob(inputs{label: "mit7286", toolsImage: testToolsImage}, "echo probe"))

	assert.Equal(t, "mit7286", job.Metadata.Labels[loopLabel])
	assert.Equal(t, "mit7286", job.Spec.Template.Metadata.Labels[loopLabel])
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	limits := job.Spec.Template.Spec.Containers[0].Resources.Limits
	assert.NotEmpty(t, limits["cpu"])
	assert.NotEmpty(t, limits["memory"])
	require.NotNil(t, job.Spec.TTLSecondsAfterFinished, "an ended Job the cluster never deletes")
	assert.Positive(t, *job.Spec.TTLSecondsAfterFinished, "a TTL of 0 deletes the Job before the run reads its log")
}

// fakePolicyAPI answers the run's apply of its policy and its delete, failing the delete with deleteCode, and returns
// each call it took as its method and path.
func fakePolicyAPI(t *testing.T, deleteCode int) (*access, func() []string) {
	var mu sync.Mutex
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		if r.Method == http.MethodDelete {
			w.WriteHeader(deleteCode)
		}
	}))
	t.Cleanup(srv.Close)
	return &access{kube: srv.Client(), base: srv.URL}, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(calls)
	}
}

// A cluster the run leaves standing must not keep the run's door from the guard to the stand-in.
func TestWithGuardAdmitted_DeletesTheRunsPolicyOnceTheProofsEndPassOrFailAndJoinsTheDeletesError(t *testing.T) {
	in := inputs{label: "mit7286", platform: "https://203.0.113.7"}
	proofFailed := errors.New("a proof failed")
	deleteFailed := "deleting the run's policy " + guardReachPolicyName
	for name, c := range map[string]struct {
		proofs     error
		deleteCode int
		want       []string
	}{
		"the proofs pass":             {deleteCode: http.StatusOK},
		"a proof fails":               {proofs: proofFailed, deleteCode: http.StatusOK, want: []string{proofFailed.Error()}},
		"the delete fails":            {deleteCode: http.StatusInternalServerError, want: []string{deleteFailed}},
		"a proof and the delete fail": {proofs: proofFailed, deleteCode: http.StatusInternalServerError, want: []string{proofFailed.Error(), deleteFailed}},
	} {
		t.Run(name, func(t *testing.T) {
			a, calls := fakePolicyAPI(t, c.deleteCode)
			ran := false

			err := withGuardAdmitted(context.Background(), in, a, func() error {
				ran = true
				assert.Len(t, calls(), 1, "the policy stands while the proofs run")
				return c.proofs
			})

			assert.True(t, ran)
			got := calls()
			require.Len(t, got, 2)
			applied, isPatch := strings.CutPrefix(got[0], http.MethodPatch+" ")
			require.True(t, isPatch, got[0])
			assert.True(t, strings.HasSuffix(applied, "/"+guardReachPolicyName), applied)
			assert.Equal(t, http.MethodDelete+" "+applied, got[1], "the delete names the object the run applied")
			if len(c.want) == 0 {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, want := range c.want {
				assert.Contains(t, err.Error(), want)
			}
		})
	}
}

func TestGuardReachPolicy_AdmitsTheGuardPodsToTheStandInsAddressOnHTTPSAlone(t *testing.T) {
	in := inputs{label: "mit7286", platform: "https://203.0.113.7"}

	policy, err := guardReachPolicy(in)

	require.NoError(t, err)
	got := asJSON[struct {
		Kind     string `json:"kind"`
		Metadata struct {
			Namespace string            `json:"namespace"`
			Labels    map[string]string `json:"labels"`
		} `json:"metadata"`
		Spec struct {
			EndpointSelector struct {
				MatchLabels map[string]string `json:"matchLabels"`
			} `json:"endpointSelector"`
			Egress []struct {
				ToCIDR  []string `json:"toCIDR"`
				ToPorts []struct {
					Ports []struct {
						Port     string `json:"port"`
						Protocol string `json:"protocol"`
					} `json:"ports"`
				} `json:"toPorts"`
			} `json:"egress"`
		} `json:"spec"`
	}](t, policy)
	assert.Equal(t, "CiliumNetworkPolicy", got.Kind)
	assert.Equal(t, components.EgressGuardNamespace, got.Metadata.Namespace)
	assert.Equal(t, "mit7286", got.Metadata.Labels[loopLabel])
	assert.Equal(t, map[string]string{"app.kubernetes.io/name": components.EgressGuardName}, got.Spec.EndpointSelector.MatchLabels)
	require.Len(t, got.Spec.Egress, 1)
	assert.Equal(t, []string{"203.0.113.7/32"}, got.Spec.Egress[0].ToCIDR)
	require.Len(t, got.Spec.Egress[0].ToPorts, 1)
	require.Len(t, got.Spec.Egress[0].ToPorts[0].Ports, 1)
	assert.Equal(t, "443", got.Spec.Egress[0].ToPorts[0].Ports[0].Port)
	assert.Equal(t, "TCP", got.Spec.Egress[0].ToPorts[0].Ports[0].Protocol)
}

func TestGuardReachPolicy_RefusesAStandInServingUnderAHostName(t *testing.T) {
	_, err := guardReachPolicy(inputs{label: "mit7286", platform: "https://platform.example.org"})

	require.Error(t, err, "the policy writer admits a host name itself")
	assert.Contains(t, err.Error(), "platform.example.org")
}
