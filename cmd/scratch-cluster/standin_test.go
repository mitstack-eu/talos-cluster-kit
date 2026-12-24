// The run's stand-in answers the cluster's calls to the platform, logs each, and hands the node reports back to the run.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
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
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/helpers/mailbox"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	runAddress   = netip.MustParseAddr("198.51.100.7")
	otherAddress = netip.MustParseAddr("203.0.113.9")
)

type loggedStandIn struct {
	*standIn
	logMu sync.Mutex
	lines []string
}

func newLoggedStandIn() *loggedStandIn {
	l := &loggedStandIn{}
	l.standIn = newStandIn("sub_mit7286", runAddress, func(format string, args ...any) {
		l.logMu.Lock()
		defer l.logMu.Unlock()
		l.lines = append(l.lines, fmt.Sprintf(format, args...))
	})
	return l
}

func (l *loggedStandIn) call(method, path, body string, from netip.Addr) *httptest.ResponseRecorder {
	return l.callWith("node-secret-token", method, path, body, from)
}

func (l *loggedStandIn) callWith(token, method, path, body string, from netip.Addr) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = netip.AddrPortFrom(from, 41000).String()
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	l.ServeHTTP(rec, req)
	return rec
}

// enrolled is the report token the stand-in mints for the run's subscription.
func (l *loggedStandIn) enrolled(t *testing.T) string {
	t.Helper()
	rec := l.call(http.MethodPost, "/v1/cluster-enrolments", `{"subscriptionId":"sub_mit7286"}`, otherAddress)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var answer map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
	return answer["reportToken"]
}

func TestStandIn_EnrolsTheRunsSubscriptionWithEveryTokenTheEnrolmentJobKeeps(t *testing.T) {
	s := newLoggedStandIn()

	rec := s.call(http.MethodPost, "/v1/cluster-enrolments", `{"subscriptionId":"sub_mit7286"}`, otherAddress)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var answer map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
	for _, field := range []string{"reportToken", "notificationToken", "repositoryToken"} {
		assert.NotEmpty(t, answer[field], "the enrolment answers a %s", field)
	}
	assert.NotEqual(t, answer["reportToken"], answer["notificationToken"])
}

func TestStandIn_RefusesToEnrolAnotherSubscription(t *testing.T) {
	s := newLoggedStandIn()

	rec := s.call(http.MethodPost, "/v1/cluster-enrolments", `{"subscriptionId":"sub_other"}`, otherAddress)

	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Contains(t, rec.Body.String(), "sub_mit7286", "the refusal names the subscription the stand-in serves")
}

func TestStandIn_TakesEachReportAndHandsTheNewestFiftyBackToTheRunAlone(t *testing.T) {
	s := newLoggedStandIn()
	received := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return received }
	token := s.enrolled(t)

	for i := range 51 {
		rec := s.callWith(token, http.MethodPost, "/v1/cluster-reports", fmt.Sprintf(`{"n":%d}`, i), otherAddress)
		require.Equal(t, http.StatusNoContent, rec.Code, "report %d", i)
	}
	refused := s.call(http.MethodGet, "/v1/subscriptions/sub_mit7286/node-reports", "", otherAddress)
	read := s.call(http.MethodGet, "/v1/subscriptions/sub_mit7286/node-reports", "", runAddress)

	assert.Equal(t, http.StatusForbidden, refused.Code, "an address other than the run's reads no report")
	require.Equal(t, http.StatusOK, read.Code, read.Body.String())
	var listed struct {
		Reports []struct {
			ReceivedAt time.Time       `json:"receivedAt"`
			Body       json.RawMessage `json:"body"`
		} `json:"reports"`
	}
	require.NoError(t, json.Unmarshal(read.Body.Bytes(), &listed))
	require.Len(t, listed.Reports, 50, "the platform keeps 50 reports")
	assert.JSONEq(t, `{"n":1}`, string(listed.Reports[0].Body), "the oldest report kept")
	assert.JSONEq(t, `{"n":50}`, string(listed.Reports[49].Body), "the newest report")
	assert.Equal(t, received, listed.Reports[49].ReceivedAt)
}

type countingWriter struct {
	http.ResponseWriter
	sent int
}

func (w *countingWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.sent += n
	return n, err
}

func TestStandIn_SendsTheKitsReaderItsReportsCompressed(t *testing.T) {
	report, err := os.ReadFile("../../report/testdata/golden/healthy-body.json")
	require.NoError(t, err)
	s := newLoggedStandIn()
	s.run = netip.MustParseAddr("127.0.0.1")
	s.restore(slices.Repeat([]storedReport{{ReceivedAt: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC), Body: report}}, keptReports))
	sent := make(chan int, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		counted := &countingWriter{ResponseWriter: w}
		s.ServeHTTP(counted, r)
		sent <- counted.sent
	}))
	t.Cleanup(server.Close)
	system := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = system })
	trusting := system.(*http.Transport).Clone()
	trusting.TLSClientConfig = server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	http.DefaultTransport = trusting
	in := scratchInputs(false)
	in.platform = server.URL

	read, err := robotcluster.PlatformReports{}.NodeReports(scratchContext(context.Background(), in), contract.Desired{}, "sub_mit7286")

	require.NoError(t, err)
	require.Len(t, read, keptReports)
	assert.JSONEq(t, string(report), string(read[keptReports-1].Body), "the kit reads each report as the cluster sent it")
	assert.Less(t, <-sent, keptReports*len(report)/2, "the bytes the stand-in sends for the reports")
}

func TestStandIn_RefusesAReportThatIsNoJSON(t *testing.T) {
	s := newLoggedStandIn()

	rec := s.callWith(s.enrolled(t), http.MethodPost, "/v1/cluster-reports", "not json", otherAddress)

	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

func TestStandIn_TakesAReportOnlyUnderAReportTokenItMinted(t *testing.T) {
	s := newLoggedStandIn()
	minted := s.enrolled(t)

	forged := s.callWith("node-secret-token", http.MethodPost, "/v1/cluster-reports", `{"ready":true}`, otherAddress)
	unsigned := s.callWith("", http.MethodPost, "/v1/cluster-reports", `{"ready":true}`, otherAddress)
	taken := s.callWith(minted, http.MethodPost, "/v1/cluster-reports", `{"ready":true}`, otherAddress)

	assert.Equal(t, http.StatusUnauthorized, forged.Code, "a token the stand-in never minted")
	assert.Equal(t, http.StatusUnauthorized, unsigned.Code, "no token")
	assert.Equal(t, http.StatusNoContent, taken.Code, "the token the enrolment answered")
	read := s.call(http.MethodGet, "/v1/subscriptions/sub_mit7286/node-reports", "", runAddress)
	assert.Equal(t, 1, strings.Count(read.Body.String(), `"ready":true`), "only the report under the minted token is kept")
}

func TestStandIn_HandsEachMintedReportTokenToItsKeeperAndTakesAKeptOneAfterARestart(t *testing.T) {
	first := newLoggedStandIn()
	var kept []string
	first.keep = func(token string) error { kept = append(kept, token); return nil }

	minted := first.enrolled(t)
	restarted := newLoggedStandIn()
	restarted.accept(kept...)
	rec := restarted.callWith(minted, http.MethodPost, "/v1/cluster-reports", `{}`, otherAddress)

	assert.Equal(t, []string{minted}, kept, "the keeper holds the minted report token")
	assert.Equal(t, http.StatusNoContent, rec.Code, "a restarted stand-in takes the cluster's kept token")
}

func TestStandIn_AnswersOnlyTheFirstEnrolmentAsThePlatformDoes(t *testing.T) {
	s := newLoggedStandIn()
	var kept []string
	s.keep = func(token string) error { kept = append(kept, token); return nil }
	minted := s.enrolled(t)

	again := s.call(http.MethodPost, "/v1/cluster-enrolments", `{"subscriptionId":"sub_mit7286"}`, otherAddress)
	restarted := newLoggedStandIn()
	restarted.accept(kept...)
	afterRestart := restarted.call(http.MethodPost, "/v1/cluster-enrolments", `{"subscriptionId":"sub_mit7286"}`, otherAddress)

	assert.Equal(t, http.StatusConflict, again.Code, "a second enrolment mints no second token")
	assert.Equal(t, http.StatusConflict, afterRestart.Code, "a restarted stand-in holding a kept token enrols no one")
	assert.Equal(t, []string{minted}, kept, "one report token for the whole run")
}

func TestReportTokens_ReadsBackEachTokenItKept(t *testing.T) {
	file := filepath.Join(t.TempDir(), "report-tokens")
	keep := keepReportToken(file)

	none, err := readReportTokens(file)
	require.NoError(t, err, "no file yet")
	require.NoError(t, keep("first"))
	require.NoError(t, keep("second"))
	read, err := readReportTokens(file)

	require.NoError(t, err)
	assert.Empty(t, none)
	assert.Equal(t, []string{"first", "second"}, read)
	info, err := os.Stat(file)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "the tokens are readable by the stand-in alone")
}

func TestReportTokens_StopsOnAFileItCannotRead(t *testing.T) {
	_, err := readReportTokens(t.TempDir())

	assert.Error(t, err, "a directory where the token file belongs")
}

func TestStandIn_AnswersAnEnrolmentItCannotKeepWithAServerError(t *testing.T) {
	s := newLoggedStandIn()
	s.keep = func(string) error { return fmt.Errorf("disk full") }

	rec := s.call(http.MethodPost, "/v1/cluster-enrolments", `{"subscriptionId":"sub_mit7286"}`, otherAddress)

	assert.Equal(t, http.StatusInternalServerError, rec.Code, "a token the stand-in would forget on its next start is never handed out")
}

func TestStandIn_HandsEachReportToItsKeeperAndServesAKeptOneAfterARestart(t *testing.T) {
	first := newLoggedStandIn()
	var kept []storedReport
	first.keepReports = func(reports []storedReport) error { kept = reports; return nil }
	minted := first.enrolled(t)

	taken := first.callWith(minted, http.MethodPost, "/v1/cluster-reports", `{"ready":true}`, otherAddress)
	restarted := newLoggedStandIn()
	restarted.restore(kept)
	read := restarted.call(http.MethodGet, "/v1/subscriptions/sub_mit7286/node-reports", "", runAddress)

	assert.Equal(t, http.StatusNoContent, taken.Code)
	require.Len(t, kept, 1, "the keeper holds the report the stand-in took")
	assert.Equal(t, 1, strings.Count(read.Body.String(), `"ready":true`),
		"a restarted stand-in hands the kit the report it took before, as the platform does after its own restart")
}

func TestStandIn_AnswersAReportItCannotKeepWithAServerError(t *testing.T) {
	s := newLoggedStandIn()
	minted := s.enrolled(t)
	s.keepReports = func([]storedReport) error { return fmt.Errorf("disk full") }

	rec := s.callWith(minted, http.MethodPost, "/v1/cluster-reports", `{"ready":true}`, otherAddress)

	assert.Equal(t, http.StatusInternalServerError, rec.Code, "a report the stand-in would forget on its next start is never acknowledged")
}

func TestKeptReports_ReadsBackEachReportItKept(t *testing.T) {
	file := filepath.Join(t.TempDir(), "reports.json")
	keep := keepReports(file)
	at := time.Date(2026, 12, 10, 1, 5, 26, 0, time.UTC)
	reports := []storedReport{{ReceivedAt: at, Body: json.RawMessage(`{"ready":true}`)}, {ReceivedAt: at.Add(time.Minute), Body: json.RawMessage(`{}`)}}

	none, err := readReports(file)
	require.NoError(t, err, "no file yet")
	require.NoError(t, keep(reports[:1]))
	require.NoError(t, keep(reports))
	read, err := readReports(file)

	require.NoError(t, err)
	assert.Empty(t, none)
	assert.Equal(t, reports, read, "the newest list the keeper was handed")
	info, err := os.Stat(file)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "the reports are readable by the stand-in alone")
}

func TestKeptReports_StopsOnAFileItCannotRead(t *testing.T) {
	_, err := readReports(t.TempDir())

	assert.Error(t, err, "a directory where the reports file belongs")
}

func TestStandIn_RefusesEveryLeaseButThePushTokensSoTheBucketKeyStaysUnproven(t *testing.T) {
	s := telemetryStandIn()

	rec := s.call(http.MethodPost, "/v1/cluster-leases", `{"resource":"harbor-bucket","want":{}}`, otherAddress)

	assert.Equal(t, http.StatusForbidden, rec.Code)
	var answer struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
	assert.Contains(t, answer.Error, "stand-in", "the refusal says no platform answered")
}

func TestStandIn_TakesArgoCDsVerdictsAndTheOperatorsEvents(t *testing.T) {
	s := newLoggedStandIn()

	for _, path := range []string{"/v1/gitops-notifications", robotcluster.OperatorEventsPath} {
		rec := s.call(http.MethodPost, path, `{}`, otherAddress)

		assert.Equal(t, http.StatusOK, rec.Code, path)
	}
}

func TestStandIn_AnswersAnyOtherPathNotFound(t *testing.T) {
	s := newLoggedStandIn()

	rec := s.call(http.MethodGet, "/wp-login.php", "", otherAddress)

	assert.Equal(t, http.StatusNotFound, rec.Code)
}

func TestStandIn_LogsEachCallWithItsAnswerAndNeverItsToken(t *testing.T) {
	s := newLoggedStandIn()

	s.call(http.MethodPost, "/v1/cluster-enrolments", `{"subscriptionId":"sub_mit7286"}`, otherAddress)
	s.call(http.MethodPost, "/v1/cluster-leases", `{}`, otherAddress)

	require.Len(t, s.lines, 2, "one line per call")
	assert.Contains(t, s.lines[0], "POST /v1/cluster-enrolments from 203.0.113.9 answered 200")
	assert.Contains(t, s.lines[1], "POST /v1/cluster-leases from 203.0.113.9 answered 403")
	for _, line := range s.lines {
		assert.NotContains(t, line, "node-secret-token", "the log holds no bearer token")
	}
}

func selfSigned(t *testing.T, notAfter time.Time) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "stand-in"},
		NotBefore: notAfter.Add(-160 * time.Hour), NotAfter: notAfter}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestCertificateLasts_ReusesACertificateOnlyWhileItOutlastsTheRun(t *testing.T) {
	now := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)

	assert.True(t, certificateLasts(selfSigned(t, now.Add(48*time.Hour)), now), "two days left")
	assert.False(t, certificateLasts(selfSigned(t, now.Add(time.Hour)), now), "an hour left")
	assert.False(t, certificateLasts(nil, now), "no certificate kept")
	assert.False(t, certificateLasts([]byte("not pem"), now), "a file that holds no certificate")
}

func TestPlatformMentions_CountsEachKindThatNamesTheAddress(t *testing.T) {
	pods := fmt.Sprintf(`{"items":[{"env":"%s/v1/cluster-reports"},{"env":"%[1]s"}]}`, robotcluster.PlatformURL)
	lists := map[string][]byte{"pods": []byte(pods), "cronjobs": []byte(`{"items":[{"env":"https://198.51.100.7"}]}`)}

	assert.Equal(t, map[string]int{"pods": 2, "cronjobs": 0}, platformMentions(robotcluster.PlatformURL, lists))
}

func TestScratchConfig_HandsTheKitTheStandInAsItsPlatformAndReadsTheReportsFromIt(t *testing.T) {
	in := scratchInputs(false)
	in.platform = "https://198.51.100.20"
	in.platformToken = "the-stand-ins-kept-mailbox-token"

	cfg := scratchConfig(in, testToolsImage)
	env, ok := events.EnvelopeFrom(scratchContext(context.Background(), in))

	assert.Equal(t, "https://198.51.100.20", cfg.PlatformURL, "the cluster's nodes call the stand-in")
	assert.Nil(t, cfg.NodeReports, "the kit reads the node reports from the platform the request's callback names")
	require.True(t, ok, "the run's calls carry an events callback")
	require.NotNil(t, env.Callback)
	assert.Equal(t, "https://198.51.100.20"+robotcluster.OperatorEventsPath, env.Callback.URL, "the callback names the stand-in")
	assert.Equal(t, in.platformToken, env.Callback.Token, "the kit opens the helpers' mailboxes under the token the stand-in kept")
	assert.Equal(t, "sub_mit7286", env.SubscriptionID)
}

const keptMailboxTokenForTest = "kept-mailbox-token"

// mailboxStandIn serves the stand-in over TLS with its mailboxes open under keptMailboxTokenForTest.
func mailboxStandIn(t *testing.T) (*loggedStandIn, *httptest.Server) {
	t.Helper()
	s := newLoggedStandIn()
	s.serveMailboxes(keptMailboxTokenForTest)
	server := httptest.NewTLSServer(s)
	t.Cleanup(server.Close)
	return s, server
}

func deposit(t *testing.T, client *http.Client, box mailbox.Box, content string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, box.UploadURL, strings.NewReader(content))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+box.UploadToken)
	resp, err := client.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	return resp.StatusCode
}

func TestStandIn_OpensTheRunsMailboxesUnderTheTokenItKeptAndHandsAHelpersDepositBack(t *testing.T) {
	_, server := mailboxStandIn(t)
	boxes := mailbox.Platform{BaseURL: server.URL, Subscription: "sub_mit7286", Token: keptMailboxTokenForTest, HTTPClient: server.Client()}
	ctx := context.Background()

	box, err := boxes.Open(ctx)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(box.UploadURL, server.URL+"/v1/mailboxes/"), "the helper deposits over https at the stand-in's own address: %s", box.UploadURL)
	require.Less(t, deposit(t, server.Client(), box, "exit 0\nefi no\n"), 300, "the helper's deposit")
	got, deposited, err := boxes.Take(ctx, box.ID)

	require.NoError(t, err)
	assert.True(t, deposited, "the mailbox holds the helper's deposit")
	assert.Equal(t, "exit 0\nefi no\n", string(got))
	require.NoError(t, boxes.Close(ctx, box.ID), "the operator closes the mailbox it took")
}

func TestStandIn_RefusesAMailboxCallUnderAnyTokenButTheOneItKept(t *testing.T) {
	s, server := mailboxStandIn(t)
	ctx := context.Background()

	for _, token := range []string{"node-secret-token", keptMailboxTokenForTest + "x"} {
		_, err := mailbox.Platform{BaseURL: server.URL, Subscription: "sub_mit7286", Token: token, HTTPClient: server.Client()}.Open(ctx)

		var refused *mailbox.Refusal
		require.ErrorAs(t, err, &refused, "an open under %q", token)
		assert.Equal(t, http.StatusUnauthorized, refused.Status, "an open under %q", token)
	}
	for _, line := range s.lines {
		assert.NotContains(t, line, keptMailboxTokenForTest, "the log holds no mailbox token")
	}
}

func TestStandIn_OpensNoMailboxOfAnotherSubscription(t *testing.T) {
	_, server := mailboxStandIn(t)

	_, err := mailbox.Platform{BaseURL: server.URL, Subscription: "sub_other", Token: keptMailboxTokenForTest, HTTPClient: server.Client()}.Open(context.Background())

	var refused *mailbox.Refusal
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, http.StatusForbidden, refused.Status)
}

func TestStandIn_ServesNoMailboxUntilItHoldsAToken(t *testing.T) {
	s := newLoggedStandIn()

	rec := s.callWith("", http.MethodPost, "/v1/subscriptions/sub_mit7286/mailboxes", "", otherAddress)

	assert.Equal(t, http.StatusNotFound, rec.Code)
}

func TestKeptToken_MintsATokenOnceReadableByTheStandInAloneAndReadsTheSameAfterARestart(t *testing.T) {
	file := filepath.Join(t.TempDir(), "mailbox-token")

	first, err := keptToken(file)
	require.NoError(t, err)
	again, err := keptToken(file)
	require.NoError(t, err)

	assert.Len(t, first, 64, "a minted token is 32 random bytes in hex")
	assert.Equal(t, first, again, "a restart serves the token the run already read")
	info, err := os.Stat(file)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "only the stand-in reads the token")
}

func TestKeptToken_RefusesAnEmptyFileRatherThanServeUnderNoToken(t *testing.T) {
	file := filepath.Join(t.TempDir(), "mailbox-token")
	require.NoError(t, os.WriteFile(file, []byte("\n"), 0o600))

	_, err := keptToken(file)

	assert.Error(t, err)
}

const journalCursor = "s=c71d68bd;i=26dec5a;b=c2d46dac;m=e62bf13872;t=66238db64e858;x=83355ed3"

// journalArgs runs command through a local shell whose journalctl prints its arguments, one a line.
func journalArgs(t *testing.T, command string) []string {
	t.Helper()
	out, err := exec.Command("sh", "-c", `journalctl() { printf '%s\n' "$@"; }; `+command).Output()
	require.NoError(t, err, "running %s", command)
	return strings.Split(strings.TrimSpace(string(out)), "\n")
}

func TestStandInCursor_ReadsTheCursorJournalctlShowsAfterItsLastLine(t *testing.T) {
	cursor, err := standInCursor("Started session 4 of user root.\n-- cursor: " + journalCursor + "\n")

	require.NoError(t, err, "a journal that shows its cursor")
	assert.Equal(t, journalCursor, cursor)
}

func TestStandInCursor_RefusesAnOutputWithNoCursor(t *testing.T) {
	_, err := standInCursor("-- No entries --\n")

	assert.Error(t, err, "a journal that shows no cursor")
}

func TestStandInJournal_ReadsOnlyTheUnitsLinesAfterTheCursorTakenBeforeItStarted(t *testing.T) {
	for name, follow := range map[string]bool{"following the start": true, "counting the calls": false} {
		t.Run(name, func(t *testing.T) {
			args := journalArgs(t, standInJournal(journalCursor, follow))

			assert.Contains(t, args, "--after-cursor="+journalCursor, "the lines after the cursor alone, the cursor reaching journalctl whole")
			assert.Contains(t, strings.Join(args, " "), "-u "+standInUnit, "the stand-in's unit alone")
			assert.Equal(t, follow, slices.Contains(args, "-f"), "follows the log only while it waits for the start")
		})
	}
}
