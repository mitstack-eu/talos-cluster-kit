package main

// The stand-in wants each object list a report names that it lacks, as the platform does, and joins each list it takes.

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const webList = `[{"kind":"Deployment","name":"web"}]`

var webDigest = fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(webList)))

// namingWeb is a report whose two Applications share the web list by its digest.
var namingWeb = `{"argocd":{"applications":[{"name":"shop","resourcesDigest":"` + webDigest + `"},{"name":"web","resourcesDigest":"` + webDigest + `"}]}}`

// joinedResources is the resources each Application of each report the run reads carries, in order.
func joinedResources(t *testing.T, s *loggedStandIn) []any {
	t.Helper()
	read := s.call(http.MethodGet, "/v1/subscriptions/sub_mit7286/node-reports", "", runAddress)
	require.Equal(t, http.StatusOK, read.Code, read.Body.String())
	var listed struct {
		Reports []struct {
			Body struct {
				Argocd struct {
					Applications []map[string]any `json:"applications"`
				} `json:"argocd"`
			} `json:"body"`
		} `json:"reports"`
	}
	require.NoError(t, json.Unmarshal(read.Body.Bytes(), &listed))
	out := []any{}
	for _, report := range listed.Reports {
		for _, app := range report.Body.Argocd.Applications {
			out = append(out, app["resources"])
		}
	}
	return out
}

func TestStandIn_WantsEachListAReportNamesThatItLacksAndJoinsEachListItTakesUnderTheReportToken(t *testing.T) {
	s := newLoggedStandIn()
	minted := s.enrolled(t)

	first := s.callWith(minted, http.MethodPost, "/v1/cluster-reports", namingWeb, otherAddress)
	before := joinedResources(t, s)
	forged := s.callWith("node-secret-token", http.MethodPost, "/v1/cluster-report-lists", `{"lists":[`+webList+`]}`, otherAddress)
	taken := s.callWith(minted, http.MethodPost, "/v1/cluster-report-lists", `{"lists":[`+webList+`]}`, otherAddress)
	second := s.callWith(minted, http.MethodPost, "/v1/cluster-reports", namingWeb, otherAddress)

	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	assert.JSONEq(t, `{"listsWanted":["`+webDigest+`"]}`, first.Body.String(), "a list two Applications share is wanted once")
	assert.Equal(t, []any{nil, nil}, before, "an Application whose list has not arrived carries none")
	assert.Equal(t, http.StatusUnauthorized, forged.Code, "a token the stand-in never minted")
	require.Equal(t, http.StatusOK, taken.Code, taken.Body.String())
	assert.JSONEq(t, `{"stored":["`+webDigest+`"],"refused":[]}`, taken.Body.String())
	assert.Equal(t, http.StatusNoContent, second.Code, "a report naming only lists the stand-in holds wants none")
	var list any
	require.NoError(t, json.Unmarshal([]byte(webList), &list))
	assert.Equal(t, []any{list, list, list, list}, joinedResources(t, s), "each Application of both reports carries the list it names")
}

func TestStandIn_RefusesAListNoKeptReportNames(t *testing.T) {
	s := newLoggedStandIn()

	rec := s.callWith(s.enrolled(t), http.MethodPost, "/v1/cluster-report-lists", `{"lists":[`+webList+`]}`, otherAddress)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.JSONEq(t, `{"stored":[],"refused":[{"digest":"`+webDigest+`","reason":"named by no report this cluster keeps"}]}`, rec.Body.String())
}

func TestStandIn_RefusesANamedListAsThePlatformDoesAndAnswersAListSentTwiceInOnePostOnce(t *testing.T) {
	large := `["` + strings.Repeat("x", 256<<10) + `"]`
	digestOf := func(list string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(list))) }
	s := newLoggedStandIn()
	minted := s.enrolled(t)
	s.callWith(minted, http.MethodPost, "/v1/cluster-reports", `{"argocd":{"applications":[{"name":"web","resourcesDigest":"`+webDigest+
		`"},{"name":"large","resourcesDigest":"`+digestOf(large)+`"},{"name":"object","resourcesDigest":"`+digestOf(`{}`)+`"}]}}`, otherAddress)

	rec := s.callWith(minted, http.MethodPost, "/v1/cluster-report-lists", `{"lists":[`+webList+`,`+large+`,{},`+webList+`]}`, otherAddress)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.JSONEq(t, `{"stored":["`+webDigest+`"],"refused":[{"digest":"`+digestOf(large)+`","reason":"list over 256 KiB"},`+
		`{"digest":"`+digestOf(`{}`)+`","reason":"list not a JSON array"}]}`, rec.Body.String())
	var list any
	require.NoError(t, json.Unmarshal([]byte(webList), &list))
	assert.Equal(t, []any{list, nil, nil}, joinedResources(t, s), "a refused list joins no Application")
}

func TestStandIn_HandsItsKeeperTheReportsWithTheirListsSoARestartedOneWantsNoListItTook(t *testing.T) {
	first := newLoggedStandIn()
	var kept []storedReport
	first.keepReports = func(reports []storedReport) error { kept = reports; return nil }
	minted := first.enrolled(t)
	first.callWith(minted, http.MethodPost, "/v1/cluster-reports", namingWeb, otherAddress)
	first.callWith(minted, http.MethodPost, "/v1/cluster-report-lists", `{"lists":[`+webList+`]}`, otherAddress)

	restarted := newLoggedStandIn()
	restarted.accept(minted)
	restarted.restore(kept)
	rec := restarted.callWith(minted, http.MethodPost, "/v1/cluster-reports", namingWeb, otherAddress)

	assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
}

func TestStandIn_NamesWhyItRefusesAPostOfListsItCannotReadOrDecode(t *testing.T) {
	for name, tc := range map[string]struct {
		body   io.Reader
		status int
		says   string
	}{
		"a post whose body breaks off": {iotest.ErrReader(errors.New("connection reset")), http.StatusBadRequest,
			"the stand-in could not read the post of lists: connection reset"},
		"a post past 1 MiB": {strings.NewReader(`{"lists":[` + strings.Repeat(" ", 1<<20) + `]}`), http.StatusRequestEntityTooLarge,
			"a post of lists passes 1 MiB"},
		"a post that is not JSON": {strings.NewReader(`{"lists":`), http.StatusBadRequest,
			`a post of lists is {"lists":[...]}: unexpected end of JSON input`},
	} {
		t.Run(name, func(t *testing.T) {
			s := newLoggedStandIn()
			req := httptest.NewRequest(http.MethodPost, "/v1/cluster-report-lists", tc.body)
			req.Header.Set("Authorization", "Bearer "+s.enrolled(t))
			rec := httptest.NewRecorder()

			s.ServeHTTP(rec, req)

			assert.Equal(t, tc.status, rec.Code)
			var answered map[string]string
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answered), rec.Body.String())
			assert.Equal(t, map[string]string{"error": tc.says}, answered)
		})
	}
}

func TestStandIn_LogsAKeptReportThatDoesNotDecodeAndStoresAListAnotherReportNames(t *testing.T) {
	s := newLoggedStandIn()
	minted := s.enrolled(t)
	s.restore([]storedReport{{Body: json.RawMessage(`{`)}})
	s.callWith(minted, http.MethodPost, "/v1/cluster-reports", namingWeb, otherAddress)

	rec := s.callWith(minted, http.MethodPost, "/v1/cluster-report-lists", `{"lists":[`+webList+`]}`, otherAddress)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.JSONEq(t, `{"stored":["`+webDigest+`"],"refused":[]}`, rec.Body.String())
	assert.Contains(t, s.lines, "the kept node report 0 does not decode, so no list joins it: unexpected EOF")
}
