// The stand-in's certificate order names each step it takes with Let's Encrypt and stops naming the one that stalls.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var certificateAddress = netip.MustParseAddr("203.0.113.7")

func TestKeptCertificate_LogsEachStepOfTheOrderAndKeepsTheCertificate(t *testing.T) {
	ca := newFakeACME(t, "", true)
	dir := t.TempDir()
	var logs []string

	cert, err := keptCertificate(context.Background(), ca.authority(time.Minute), certificateAddress, dir, ca.challenges, collect(&logs))

	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	require.NoError(t, err)
	assert.Equal(t, []string{certificateAddress.String()}, ipsOf(leaf), "the address the certificate names")
	assert.FileExists(t, filepath.Join(dir, "certificate.pem"))
	assertInOrder(t, logs,
		"registering the ACME account",
		"ordering a certificate for 203.0.113.7",
		"reading the authorisation",
		"serving the HTTP challenge",
		"waiting for Let's Encrypt to validate 203.0.113.7",
		"Let's Encrypt validated 203.0.113.7",
		"finalising the order and fetching the certificate",
		"Let's Encrypt issued a shortlived certificate for 203.0.113.7",
	)
	for _, line := range logs {
		assert.NotContains(t, line, "certificate:", "the run reads a line holding it as the stand-in's failure")
	}
}

func TestKeptCertificate_StopsAtTheStepLetsEncryptNeverAnswersAndNamesIt(t *testing.T) {
	ca := newFakeACME(t, "/order", true)
	var logs []string
	started := time.Now()

	_, err := keptCertificate(context.Background(), ca.authority(time.Second), certificateAddress, t.TempDir(), ca.challenges, collect(&logs))

	require.Error(t, err)
	assert.Contains(t, err.Error(), `stopped at "ordering a certificate for 203.0.113.7" after 1s`)
	assert.Contains(t, err.Error(), "deadline exceeded")
	assert.Less(t, time.Since(started), 10*time.Second, "the order ends at the step's limit")
	require.NotEmpty(t, logs)
	assert.Contains(t, logs[len(logs)-1], "ordering a certificate for 203.0.113.7", "the last step logged is the one that stalled")
}

func TestKeptCertificate_StopsNamingTheValidationLetsEncryptNeverCompletes(t *testing.T) {
	ca := newFakeACME(t, "", false)
	var logs []string

	_, err := keptCertificate(context.Background(), ca.authority(time.Second), certificateAddress, t.TempDir(), ca.challenges, collect(&logs))

	require.Error(t, err)
	assert.Contains(t, err.Error(), `stopped at "waiting for Let's Encrypt to validate 203.0.113.7"`)
	assert.True(t, ca.challengeServed(), "the challenge was served before the wait")
}

func TestKeptCertificate_StopsNamingTheStepAndLetsEncryptsAnswerWhenItRateLimitsTheOrder(t *testing.T) {
	ca := newFakeACME(t, "", true)
	ca.rateLimited = "/order"
	var logs []string

	_, err := keptCertificate(context.Background(), ca.authority(time.Second), certificateAddress, t.TempDir(), ca.challenges, collect(&logs))

	require.Error(t, err)
	assert.Contains(t, err.Error(), `stopped at "ordering a certificate for 203.0.113.7"`)
	assert.Contains(t, err.Error(), "rateLimited", "the answer that ended the step, which the library retried until the limit")
	assert.Contains(t, err.Error(), "too many certificates already issued for this IP")
}

func TestCertificateStepLimit_EndsAStalledStepInsideTheRunsWaitForTheStandIn(t *testing.T) {
	assert.Less(t, letsEncrypt.stepLimit, standInStart, "a stalled step names itself before the run stops reading the stand-in's log")
}

func collect(logs *[]string) func(string, ...any) {
	var mu sync.Mutex
	return func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		*logs = append(*logs, fmt.Sprintf(format, args...))
	}
}

func assertInOrder(t *testing.T, logs []string, wants ...string) {
	t.Helper()
	next := 0
	for _, line := range logs {
		if next < len(wants) && strings.Contains(line, wants[next]) {
			next++
		}
	}
	assert.Equal(t, len(wants), next, "the steps logged in order, missing from %q on, in:\n%s",
		wants[min(next, len(wants)-1)], strings.Join(logs, "\n"))
}

func ipsOf(cert *x509.Certificate) []string {
	var out []string
	for _, ip := range cert.IPAddresses {
		out = append(out, ip.String())
	}
	return out
}

// fakeACME answers the calls an RFC 8555 client makes for one IP address certificate, holding every call to the path
// stall until its caller gives up, answering every call to the path rateLimited as Let's Encrypt's rate limit does, and
// validating the address only when validates is set and the challenge is served.
type fakeACME struct {
	server      *httptest.Server
	challenges  *sync.Map
	stall       string
	rateLimited string
	released    chan struct{}
	validates   bool
	caKey       *ecdsa.PrivateKey
	caCert      *x509.Certificate

	mu       sync.Mutex
	accepted bool
	served   bool
	issued   []byte
	nonce    int
}

const fakeChallengeToken = "challenge-token"

func newFakeACME(t *testing.T, stall string, validates bool) *fakeACME {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fake ACME CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	f := &fakeACME{challenges: &sync.Map{}, stall: stall, validates: validates, caKey: key, caCert: caCert, released: make(chan struct{})}
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(func() {
		close(f.released)
		f.server.Close()
	})
	return f
}

func (f *fakeACME) authority(stepLimit time.Duration) certificateAuthority {
	return certificateAuthority{directory: f.server.URL + "/directory", stepLimit: stepLimit}
}

func (f *fakeACME) challengeServed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.served
}

func (f *fakeACME) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == f.stall {
		// A client that gives up leaves its connection open, so the stall also ends when the test does.
		select {
		case <-r.Context().Done():
		case <-f.released:
		}
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nonce++
	w.Header().Set("Replay-Nonce", fmt.Sprintf("nonce-%d", f.nonce))
	if r.URL.Path == f.rateLimited {
		w.Header().Set("Content-Type", "application/problem+json")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "urn:ietf:params:acme:error:rateLimited",
			"detail": "too many certificates already issued for this IP", "status": http.StatusTooManyRequests})
		return
	}
	url := f.server.URL
	order := func(status string) map[string]any {
		o := map[string]any{"status": status, "identifiers": []map[string]string{{"type": "ip", "value": certificateAddress.String()}},
			"authorizations": []string{url + "/authz"}, "finalize": url + "/finalize", "profile": "shortlived"}
		if status == "valid" {
			o["certificate"] = url + "/certificate"
		}
		return o
	}
	switch r.URL.Path {
	case "/directory":
		answerJSON(w, http.StatusOK, map[string]any{"newNonce": url + "/nonce", "newAccount": url + "/account", "newOrder": url + "/order",
			"revokeCert": url + "/revoke", "keyChange": url + "/key-change", "meta": map[string]any{"profiles": map[string]string{"shortlived": "six days"}}})
	case "/nonce":
		w.WriteHeader(http.StatusOK)
	case "/account":
		w.Header().Set("Location", url+"/account/1")
		answerJSON(w, http.StatusCreated, map[string]any{"status": "valid"})
	case "/order":
		w.Header().Set("Location", url+"/order/1")
		answerJSON(w, http.StatusCreated, order("pending"))
	case "/order/1":
		w.Header().Set("Location", url+"/order/1")
		if f.issued != nil {
			answerJSON(w, http.StatusOK, order("valid"))
			return
		}
		answerJSON(w, http.StatusOK, order("ready"))
	case "/authz":
		status := "pending"
		if f.validates && f.accepted && f.served {
			status = "valid"
		}
		w.Header().Set("Retry-After", "1")
		answerJSON(w, http.StatusOK, map[string]any{"status": status, "identifier": map[string]string{"type": "ip", "value": certificateAddress.String()},
			"challenges": []map[string]string{{"type": "http-01", "url": url + "/challenge", "token": fakeChallengeToken, "status": status}}})
	case "/challenge":
		f.accepted = true
		_, f.served = f.challenges.Load("/.well-known/acme-challenge/" + fakeChallengeToken)
		answerJSON(w, http.StatusOK, map[string]string{"type": "http-01", "url": url + "/challenge", "token": fakeChallengeToken, "status": "processing"})
	case "/finalize":
		issued, err := f.issue(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.issued = issued
		w.Header().Set("Location", url+"/order/1")
		answerJSON(w, http.StatusOK, order("valid"))
	case "/certificate":
		w.Header().Set("Content-Type", "application/pem-certificate-chain")
		_, _ = w.Write(f.issued)
	default:
		http.NotFound(w, r)
	}
}

// issue signs the certificate the finalise request's CSR asks for, as a chain of it and the fake CA.
func (f *fakeACME) issue(r *http.Request) ([]byte, error) {
	var jws struct{ Payload string }
	if err := json.NewDecoder(r.Body).Decode(&jws); err != nil {
		return nil, err
	}
	payload, err := base64.RawURLEncoding.DecodeString(jws.Payload)
	if err != nil {
		return nil, err
	}
	var finalize struct{ CSR string }
	if err := json.Unmarshal(payload, &finalize); err != nil {
		return nil, err
	}
	der, err := base64.RawURLEncoding.DecodeString(finalize.CSR)
	if err != nil {
		return nil, err
	}
	csr, err := x509.ParseCertificateRequest(der)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(2), IPAddresses: csr.IPAddresses,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(6 * 24 * time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, f.caCert, csr.PublicKey, f.caKey)
	if err != nil {
		return nil, err
	}
	return append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.caCert.Raw})...), nil
}

func answerJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
