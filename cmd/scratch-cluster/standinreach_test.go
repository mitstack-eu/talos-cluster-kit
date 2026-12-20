// The stand-in's reach route serves the run's hosts under the key set the cluster reported, to the guard and the policy writer alone.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	reachPath   = "/v1/reach/sub_mit7286"
	copySubject = "system:serviceaccount:copies-example-block:mitstack-copy-example-block"
)

var (
	guardSubject  = "system:serviceaccount:" + components.EgressGuardNamespace + ":" + components.EgressGuardName
	writerSubject = "system:serviceaccount:" + components.SnapshotNamespace + ":" + report.ReportAccount
	reachAudience = []string{"https://203.0.113.7", report.ReachAudience}
	listedHosts   = reachHosts{
		"example-block": {{Host: "api.example.com", Port: 443}},
		"other-block":   {{Host: "files.example.net", Port: 8443}, {Host: "mail.example.net", Port: 587}},
	}
)

// clusterKey is a cluster's token-signing key, as its API server holds it.
type clusterKey struct {
	kid string
	key ed25519.PrivateKey
}

func newClusterKey(t *testing.T, kid string) clusterKey {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	return clusterKey{kid: kid, key: key}
}

func (c clusterKey) keySet() json.RawMessage {
	return reportproof.KeySet(c.kid, c.key.Public().(ed25519.PublicKey))
}

// token is what the API server mints for subject, issued at issued and lasting ten minutes.
func (c clusterKey) token(t *testing.T, subject string, audiences []string, issued time.Time) string {
	t.Helper()
	segment := func(v any) string {
		raw, err := json.Marshal(v)
		require.NoError(t, err)
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	input := segment(map[string]string{"alg": "EdDSA", "kid": c.kid, "typ": "JWT"}) + "." + segment(map[string]any{
		"aud": audiences, "sub": subject, "iat": issued.Unix(), "nbf": issued.Unix(), "exp": issued.Add(10 * time.Minute).Unix()})
	return input + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(c.key, []byte(input)))
}

// report posts a node report carrying the cluster's key set and the subject of each copy it names.
func (l *loggedStandIn) report(t *testing.T, reportToken string, key clusterKey, subjects map[string]string) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"jwks": key.keySet(), "copySubjects": subjects})
	require.NoError(t, err)
	rec := l.callWith(reportToken, http.MethodPost, "/v1/cluster-reports", string(body), otherAddress)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
}

// reachingStandIn is a stand-in serving hosts, which holds a report of a cluster whose example-block copy has a subject.
func reachingStandIn(t *testing.T, hosts reachHosts) (*loggedStandIn, clusterKey, string) {
	t.Helper()
	s := newLoggedStandIn()
	s.setReachHosts(hosts)
	key := newClusterKey(t, "cluster-key-1")
	reportToken := s.enrolled(t)
	s.report(t, reportToken, key, map[string]string{"example-block": copySubject})
	return s, key, reportToken
}

func (l *loggedStandIn) fetchReach(t *testing.T, token, query string) (*httptest.ResponseRecorder, report.ReachJob) {
	t.Helper()
	rec := l.callWith(token, http.MethodGet, reachPath+query, "", otherAddress)
	var job report.ReachJob
	if rec.Code == http.StatusOK {
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &job), rec.Body.String())
	}
	return rec, job
}

func TestStandInReach_ServesTheRunsHostsUnderTheReportedKeysWhichVerifyACopysTokenAsTheGuardDoes(t *testing.T) {
	s, key, _ := reachingStandIn(t, listedHosts)
	now := s.now()
	guardToken := key.token(t, guardSubject, reachAudience, now)

	rec, job := s.fetchReach(t, guardToken, "?caller=mitstack-egress-guard-7c9d")

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.NotEmpty(t, job.Version)
	require.NoError(t, reportproof.CheckKeySet(job.Keys), "the guard's check of the served key set")
	assert.Equal(t, []report.ReachBlock{
		{Block: "example-block", Subject: copySubject, Hosts: listedHosts["example-block"]},
		{Block: "other-block", Hosts: listedHosts["other-block"]},
	}, job.Blocks, "each block by name, with the subject the newest report gives its copy")
	subject, err := reportproof.VerifySubject(key.token(t, copySubject, []string{egressnames.GuardAudience}, now), job.Keys,
		egressnames.GuardAudience, now)
	require.NoError(t, err, "a copy's token, verified as the guard verifies it")
	assert.Equal(t, job.Blocks[0].Subject, subject)
	for _, line := range s.lines {
		assert.NotContains(t, line, guardToken, "no log line holds the caller's token")
	}
}

func TestStandInReach_ServesThePolicyWriterASetItTurnsIntoTheGuardsPolicyByExactNameAlone(t *testing.T) {
	s, key, _ := reachingStandIn(t, listedHosts)
	rules := report.EgressRules{CopyLabel: egressnames.CopyBlockLabel, GuardOnlyLabel: egressnames.GuardOnlyNamespaceLabel,
		GuardOnlyValue: egressnames.GuardOnlyNamespaceValue, CheckBlockID: egressnames.CheckBlockID, IsReachHost: contract.IsReachHost,
		ReachHold: egressnames.ReachHoldLimit}

	rec, job := s.fetchReach(t, key.token(t, writerSubject, reachAudience, s.now()), "?caller="+report.EgressCaller)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	named, err := report.GuardPolicy(rules, job, &url.URL{Scheme: "https", Host: "platform.example.org"})

	require.NoError(t, err)
	for _, host := range []string{"api.example.com", "files.example.net", "mail.example.net"} {
		assert.Contains(t, string(named), `"matchName":"`+host+`"`)
	}
	assert.NotContains(t, string(named), "matchPattern")
}

func TestStandInReach_RefusesEveryTokenButTheGuardsAndThePolicyWritersThatTheReportedKeysVerify(t *testing.T) {
	s, key, _ := reachingStandIn(t, listedHosts)
	now := s.now()
	otherCluster := newClusterKey(t, "cluster-key-1")
	for name, c := range map[string]struct {
		token, path string
		want        int
	}{
		"the guard's token":                      {token: key.token(t, guardSubject, reachAudience, now), want: http.StatusOK},
		"the policy writer's token":              {token: key.token(t, writerSubject, reachAudience, now), want: http.StatusOK},
		"the guard's token from another cluster": {token: otherCluster.token(t, guardSubject, reachAudience, now), want: http.StatusUnauthorized},
		"no token":                               {want: http.StatusUnauthorized},
		"a copy's token":                         {token: key.token(t, copySubject, reachAudience, now), want: http.StatusUnauthorized},
		"the guard's token for another audience": {token: key.token(t, guardSubject, []string{egressnames.GuardAudience}, now), want: http.StatusUnauthorized},
		"the guard's token, expired":             {token: key.token(t, guardSubject, reachAudience, now.Add(-time.Hour)), want: http.StatusUnauthorized},
		"another cluster's route":                {token: key.token(t, guardSubject, reachAudience, now), path: "/v1/reach/sub_other", want: http.StatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			path := reachPath
			if c.path != "" {
				path = c.path
			}

			rec := s.callWith(c.token, http.MethodGet, path, "", otherAddress)

			assert.Equal(t, c.want, rec.Code, rec.Body.String())
		})
	}
}

func TestStandInReach_HoldsAFetchNamingItsSetUntilTheSetChangesThenServesTheChangedSet(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, s *loggedStandIn, key clusterKey, reportToken string){
		"the run's hosts change": func(_ *testing.T, s *loggedStandIn, _ clusterKey, _ string) {
			s.setReachHosts(reachHosts{"example-block": {{Host: "api.example.com", Port: 8443}}})
		},
		"a report gives another block's copy a subject": func(t *testing.T, s *loggedStandIn, key clusterKey, reportToken string) {
			s.report(t, reportToken, key, map[string]string{"example-block": copySubject,
				"other-block": "system:serviceaccount:copies-other-block:mitstack-copy-other-block"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, key, reportToken := reachingStandIn(t, listedHosts)
			token := key.token(t, guardSubject, reachAudience, s.now())
			_, first := s.fetchReach(t, token, "")
			s.reachHold = time.Hour
			holding := make(chan struct{})
			s.onHold = func() { close(holding) }
			type fetched struct {
				code int
				job  report.ReachJob
			}
			done := make(chan fetched, 1)
			go func() {
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, reachPath+"?after="+first.Version, nil)
				req.RemoteAddr = "203.0.113.9:41000"
				req.Header.Set("Authorization", "Bearer "+token)
				s.ServeHTTP(rec, req)
				var job report.ReachJob
				_ = json.Unmarshal(rec.Body.Bytes(), &job)
				done <- fetched{rec.Code, job}
			}()
			<-holding

			change(t, s, key, reportToken)

			select {
			case got := <-done:
				require.Equal(t, http.StatusOK, got.code)
				assert.NotEqual(t, first.Version, got.job.Version, "the held fetch answers the changed set")
				assert.NotEqual(t, first.Blocks, got.job.Blocks)
			case <-time.After(10 * time.Second):
				t.Fatal("the held fetch still waits after the set changed")
			}
		})
	}
}

func TestStandInReach_AnswersAHeldFetchWithItsUnchangedSetOnceTheHoldEnds(t *testing.T) {
	s, key, _ := reachingStandIn(t, listedHosts)
	token := key.token(t, guardSubject, reachAudience, s.now())
	_, first := s.fetchReach(t, token, "")
	s.reachHold = 20 * time.Millisecond

	rec, held := s.fetchReach(t, token, "?after="+first.Version)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, first.Version, held.Version)
}

func TestStandInReach_ServesAnEmptySetUnderTheReportedKeysWhenTheRunNamesNoHost(t *testing.T) {
	s, key, _ := reachingStandIn(t, nil)

	rec, job := s.fetchReach(t, key.token(t, guardSubject, reachAudience, s.now()), "")

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.NotEmpty(t, job.Version)
	assert.NoError(t, reportproof.CheckKeySet(job.Keys))
	assert.Contains(t, rec.Body.String(), `"blocks":[]`, "an empty list, which the guard reads as no host for any block")
}

func TestStandInReach_AsksTheCallerToRetryUntilANodeReportBringsTheClustersKeys(t *testing.T) {
	s := newLoggedStandIn()
	s.setReachHosts(listedHosts)

	rec := s.callWith("any-token", http.MethodGet, reachPath, "", otherAddress)

	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "the guard retries any answer but a refusal")
	assert.Regexp(t, `^[1-9][0-9]*$`, rec.Header().Get("Retry-After"))
}

func TestReadReachHosts_TakesABlockAHostAndAPortALineSkippingBlankAndCommentLines(t *testing.T) {
	input := "# the attack run\nexample-block api.example.com 443\n\nother-block files.example.net 8443\nother-block mail.example.net 587\n"

	hosts, err := readReachHosts(strings.NewReader(input))

	require.NoError(t, err)
	assert.Equal(t, listedHosts, hosts)
}

// The guard keeps an org-owned block's entry, so the run's hosts file names one as the guard reads it.
func TestReadReachHosts_TakesAnOrgOwnedBlockIdBesideACommunityOne(t *testing.T) {
	input := "@some-owner/some-block api.example.com 443\nsome-block files.example.net 8443\n"

	hosts, err := readReachHosts(strings.NewReader(input))

	require.NoError(t, err)
	assert.Equal(t, reachHosts{
		"@some-owner/some-block": {{Host: "api.example.com", Port: 443}},
		"some-block":             {{Host: "files.example.net", Port: 8443}},
	}, hosts)
}

func TestReadReachHosts_RefusesALineThatNamesNoExactHostOnAPortACopyMayReach(t *testing.T) {
	for name, line := range map[string]string{
		"a wildcard under a name":  "example-block *.example.com 443",
		"a wildcard alone":         "example-block * 443",
		"an IPv4 address":          "example-block 192.0.2.10 443",
		"an IPv6 address":          "example-block 2001:db8::1 443",
		"a host carrying a port":   "example-block api.example.com:443 443",
		"a name in capitals":       "example-block API.example.com 443",
		"SSH's port":               "example-block api.example.com 22",
		"no port":                  "example-block api.example.com",
		"a port that is no number": "example-block api.example.com https",
		"a port past the last":     "example-block api.example.com 65536",
		"a block that is no label": "Example_Block api.example.com 443",
		"a block of 41 letters":    strings.Repeat("a", 41) + " api.example.com 443",
		"an owner in capitals":     "@Some-Owner/some-block api.example.com 443",
		"a second slash in an id":  "@some-owner/some/block api.example.com 443",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readReachHosts(strings.NewReader("example-block api.example.com 443\n" + line + "\n"))

			assert.ErrorContains(t, err, "line 2")
		})
	}
}

func writeReachHosts(t *testing.T, content string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "reach-hosts")
	require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
	return file
}

func TestCLI_TakesTheReachHostsFileTheRunNamesAndRefusesOneNamingNoExactHostBeforeMakingAnything(t *testing.T) {
	listed := writeReachHosts(t, "example-block api.example.com 443\n")
	owned := writeReachHosts(t, "@some-owner/some-block api.example.com 443\n")
	for name, c := range map[string]struct {
		file, wantFile, wantRefusal string
		wantCode                    int
	}{
		"a file of exact hosts":      {file: listed, wantFile: listed, wantCode: exitOK},
		"a file naming an owned id":  {file: owned, wantFile: owned, wantCode: exitOK},
		"no file":                    {wantCode: exitOK},
		"a file naming a wildcard":   {file: writeReachHosts(t, "example-block *.example.com 443\n"), wantRefusal: "line 1", wantCode: exitRefused},
		"a file that does not exist": {file: filepath.Join(t.TempDir(), "absent"), wantRefusal: "-reach-hosts", wantCode: exitRefused},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs
			started := false
			args := []string{"-label", "mit7286", "-tools-image", testToolsImage}
			if c.file != "" {
				args = append(args, "-reach-hosts", c.file)
			}

			code := cli(args, envWithout(), &stderr, func(_ context.Context, in inputs) error {
				got, started = in, true
				return nil
			})

			require.Equal(t, c.wantCode, code, "stderr: %s", stderr.String())
			assert.Equal(t, c.wantCode == exitOK, started, "the run starts only on a file it can serve")
			assert.Equal(t, c.wantFile, got.reachHosts)
			assert.Contains(t, stderr.String(), c.wantRefusal)
		})
	}
}

func TestCommitRunArgs_PassesTheReachHostsFileToTheRunInsideTheCommitsTree(t *testing.T) {
	in := inputs{label: "mit7286", commit: "bb5dd48190a03ab21ee8e357951686313f2761e7", toolsImage: testToolsImage,
		reachHosts: "/srv/run/reach-hosts"}

	got := commitRunArgs(in)

	assert.Equal(t, []string{"-reach-hosts", "/srv/run/reach-hosts"}, got[len(got)-2:])
}

func TestCommitRunArgs_PassesTheGrownReachHostsFileToTheRunInsideTheCommitsTree(t *testing.T) {
	in := inputs{label: "mit7286", commit: "bb5dd48190a03ab21ee8e357951686313f2761e7", toolsImage: testToolsImage,
		reachHosts: "/srv/run/reach-hosts", reachHostsNext: "/srv/run/reach-hosts-grown"}

	got := commitRunArgs(in)

	assert.Equal(t, []string{"-reach-hosts", "/srv/run/reach-hosts", "-reach-hosts-next", "/srv/run/reach-hosts-grown"}, got[len(got)-4:])
}

func TestCLI_TakesTheGrownReachHostsFileOnlyBesideTheFirstAndRefusesOneNamingNoExactHost(t *testing.T) {
	listed := writeReachHosts(t, "example-block api.example.com 443\n")
	grown := writeReachHosts(t, "example-block api.example.com 443\nexample-block files.example.com 443\n")
	for name, c := range map[string]struct {
		args             []string
		wantNext, refuse string
		wantCode         int
	}{
		"both files":           {args: []string{"-reach-hosts", listed, "-reach-hosts-next", grown}, wantNext: grown, wantCode: exitOK},
		"the grown file alone": {args: []string{"-reach-hosts-next", grown}, refuse: "-reach-hosts-next", wantCode: exitRefused},
		"a grown file naming a wildcard": {args: []string{"-reach-hosts", listed, "-reach-hosts-next",
			writeReachHosts(t, "example-block *.example.com 443\n")}, refuse: "line 1", wantCode: exitRefused},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs

			code := cli(append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, c.args...), envWithout(), &stderr,
				func(_ context.Context, in inputs) error {
					got = in
					return nil
				})

			require.Equal(t, c.wantCode, code, "stderr: %s", stderr.String())
			assert.Equal(t, c.wantNext, got.reachHostsNext)
			assert.Contains(t, stderr.String(), c.refuse)
		})
	}
}

func TestCLI_TakesTheAttackRunOnlyBesideTheReachHostsItRunsAgainst(t *testing.T) {
	listed := writeReachHosts(t, "example-block api.example.com 443\n")
	for name, c := range map[string]struct {
		args       []string
		wantAttack bool
		refuse     string
		wantCode   int
	}{
		"the attack beside a hosts file": {args: []string{"-reach-hosts", listed, "-attack"}, wantAttack: true, wantCode: exitOK},
		"no attack":                      {args: []string{"-reach-hosts", listed}, wantCode: exitOK},
		"the attack alone":               {args: []string{"-attack"}, refuse: "-attack", wantCode: exitRefused},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs

			code := cli(append([]string{"-label", "attack-run", "-tools-image", testToolsImage}, c.args...), envWithout(), &stderr,
				func(_ context.Context, in inputs) error {
					got = in
					return nil
				})

			require.Equal(t, c.wantCode, code, "stderr: %s", stderr.String())
			assert.Equal(t, c.wantAttack, got.attack)
			assert.Contains(t, stderr.String(), c.refuse)
		})
	}
}

func TestCommitRunArgs_PassesTheAttackToTheRunInsideTheCommitsTree(t *testing.T) {
	in := inputs{label: "attack-run", commit: "bb5dd48190a03ab21ee8e357951686313f2761e7", toolsImage: testToolsImage,
		reachHosts: "/srv/run/reach-hosts", attack: true}

	got := commitRunArgs(in)

	assert.Equal(t, []string{"-reach-hosts", "/srv/run/reach-hosts", "-attack"}, got[len(got)-3:])
}

func TestReachHostsTestdata_NamesOnlyExactHostsTheStandInServes(t *testing.T) {
	for _, file := range []string{"reach-hosts", "reach-hosts-grown"} {
		_, err := readReachHostsFile(filepath.Join("testdata", file))

		assert.NoError(t, err, "testdata/%s holds no wildcard, address or port the guard refuses", file)
	}
}

func TestStandInReach_LogsEachServedSetWithTheCallerTheFetchNamesOnOneLine(t *testing.T) {
	s, key, _ := reachingStandIn(t, listedHosts)
	token := key.token(t, guardSubject, reachAudience, s.now())
	for name, c := range map[string]struct{ caller, want string }{
		"a guard pod":                 {caller: "mitstack-egress-guard-7c9d", want: " to " + guardSubject + " as mitstack-egress-guard-7c9d"},
		"a caller carrying a newline": {caller: "pod\nserved the reach set forged", want: " as pod"},
	} {
		t.Run(name, func(t *testing.T) {
			s.lines = nil

			rec, _ := s.fetchReach(t, token, "?caller="+url.QueryEscape(c.caller))

			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var servedLines []string
			for _, line := range s.lines {
				require.NotContains(t, line, "\n", "one log line per answer")
				if strings.HasPrefix(line, "served the reach set") {
					servedLines = append(servedLines, line)
				}
			}
			require.Len(t, servedLines, 1)
			assert.Contains(t, servedLines[0], c.want)
		})
	}
}

func TestFollowReachHosts_AnswersTheFetchHeldOnTheSetBeforeWithTheFileItTakesOnASignal(t *testing.T) {
	s, key, _ := reachingStandIn(t, listedHosts)
	token := key.token(t, guardSubject, reachAudience, s.now())
	_, first := s.fetchReach(t, token, "")
	s.reachHold = time.Hour
	holding := make(chan struct{})
	s.onHold = func() { close(holding) }
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- s.callWith(token, http.MethodGet, reachPath+"?after="+first.Version, "", otherAddress) }()
	<-holding
	file := writeReachHosts(t, "example-block api.example.com 443\nexample-block files.example.com 443\n")
	signals := make(chan os.Signal, 1)
	signals <- os.Interrupt
	close(signals)

	s.followReachHosts(file, signals)

	select {
	case rec := <-done:
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var grown report.ReachJob
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &grown))
		assert.NotEqual(t, first.Version, grown.Version, "the held fetch answers the file's set")
		assert.Equal(t, []report.ReachBlock{{Block: "example-block", Subject: copySubject,
			Hosts: []report.ReachHost{{Host: "api.example.com", Port: 443}, {Host: "files.example.com", Port: 443}}}}, grown.Blocks)
		assert.Contains(t, strings.Join(s.lines, "\n"),
			reachHostsTaken+" from "+file+": 1 blocks and 2 hosts, serving "+grown.Version, "the line names the set it serves")
	case <-time.After(10 * time.Second):
		t.Fatal("the held fetch still waits after the signal")
	}
}

func TestFollowReachHosts_KeepsServingItsHostsWhenTheFileNamesNoExactHost(t *testing.T) {
	s, key, _ := reachingStandIn(t, listedHosts)
	token := key.token(t, guardSubject, reachAudience, s.now())
	_, first := s.fetchReach(t, token, "")
	signals := make(chan os.Signal, 1)
	signals <- os.Interrupt
	close(signals)

	s.followReachHosts(writeReachHosts(t, "example-block *.example.com 443\n"), signals)

	_, again := s.fetchReach(t, token, "")
	assert.Equal(t, first.Version, again.Version, "the set it served before")
	assert.Contains(t, strings.Join(s.lines, "\n"), "line 1", "the log says why it kept its hosts")
}

func TestServeStandIn_RefusesAReachHostsFileNamingNoExactHostBeforeItOrdersItsCertificate(t *testing.T) {
	var out lockedBuffer

	code := serveStandIn(context.Background(), []string{"-label", "scratch-worker", "-run", runAddress.String(),
		"-address", "203.0.113.7", "-state", t.TempDir(), "-reach-hosts", writeReachHosts(t, "example-block 192.0.2.10 443\n")}, &out)

	assert.Equal(t, exitRefused, code)
	assert.Contains(t, out.String(), "line 1")
	assert.NotContains(t, out.String(), "Let's Encrypt:", "no step taken on a file the stand-in cannot serve")
}
