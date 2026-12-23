// While the run waits, it prints why a Certificate on the cluster is not issued, from cert-manager's own objects.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	certificatesPath        = "/apis/cert-manager.io/v1/certificates"
	certificateRequestsPath = "/apis/cert-manager.io/v1/certificaterequests"
	ordersPath              = "/apis/acme.cert-manager.io/v1/orders"
	challengesPath          = "/apis/acme.cert-manager.io/v1/challenges"
)

const (
	unissuedCertificate = `{"metadata":{"namespace":"shop","name":"web","uid":"cert-1"},
		"status":{"nextPrivateKeySecretName":"web-next-key","lastFailureTime":"2026-01-02T10:00:00Z","failedIssuanceAttempts":3,"conditions":[
			{"type":"Ready","status":"False","reason":"DoesNotExist","message":"Issuing certificate as Secret does not exist"},
			{"type":"Issuing","status":"False","reason":"Failed","message":"The certificate request has failed to complete and will be retried"}]}}`
	issuedCertificate = `{"metadata":{"namespace":"shop","name":"api","uid":"cert-2"},
		"status":{"conditions":[{"type":"Ready","status":"True","reason":"Ready","message":"Certificate is up to date"}]}}`
	olderRequest = `{"metadata":{"namespace":"shop","name":"web-1","uid":"request-1","creationTimestamp":"2026-01-02T09:00:00Z",
		"ownerReferences":[{"uid":"cert-1"}]},
		"status":{"conditions":[{"type":"Ready","status":"False","reason":"Failed","message":"an earlier try"}]}}`
	newestRequest = `{"metadata":{"namespace":"shop","name":"web-2","uid":"request-2","creationTimestamp":"2026-01-02T10:00:00Z",
		"ownerReferences":[{"uid":"cert-1"}]},
		"status":{"conditions":[{"type":"Ready","status":"False","reason":"Pending","message":"Waiting on certificate issuance from order shop/web-2-77"}]}}`
	rateLimitedOrder = `{"metadata":{"namespace":"shop","name":"web-2-77","uid":"order-1","ownerReferences":[{"uid":"request-2"}]},
		"status":{"state":"errored","failureTime":"2026-01-02T10:00:05Z","url":"https://acme.example/acct/order-url",
			"reason":"Failed to create Order: 429 urn:ietf:params:acme:error:rateLimited: too many certificates already issued,\nretry after 2026-01-03 08:00:00 UTC"}}`
	pendingOrder = `{"metadata":{"namespace":"shop","name":"web-2-77","uid":"order-1","ownerReferences":[{"uid":"request-2"}]},
		"status":{"state":"pending","url":"https://acme.example/acct/order-url"}}`
	pendingChallenge = `{"metadata":{"namespace":"shop","name":"web-2-77-5","uid":"challenge-1","ownerReferences":[{"uid":"order-1"}]},
		"spec":{"type":"HTTP-01","token":"secret-token","key":"secret-token.thumbprint","url":"https://acme.example/challenge-url",
			"authorizationURL":"https://acme.example/authorization-url"},
		"status":{"state":"pending","presented":true,"processing":true,
			"reason":"Waiting for HTTP-01 challenge propagation: GET http://web.example/.well-known/acme-challenge/secret-token gave 404, want secret-token.thumbprint, see https://acme.example/challenge-url of https://acme.example/authorization-url"}}`
)

const (
	readyLine       = "Certificate shop/web: Ready is False, DoesNotExist: Issuing certificate as Secret does not exist"
	issuingLine     = "Certificate shop/web: Issuing is False, Failed: The certificate request has failed to complete and will be retried"
	failuresLine    = "Certificate shop/web: failed attempts 3, the last at 2026-01-02T10:00:00Z"
	requestLine     = "CertificateRequest shop/web-2: Ready is False, Pending: Waiting on certificate issuance from order shop/web-2-77"
	rateLimitedLine = "Order shop/web-2-77: state errored, failed at 2026-01-02T10:00:05Z: Failed to create Order: 429 " +
		"urn:ietf:params:acme:error:rateLimited: too many certificates already issued, retry after 2026-01-03 08:00:00 UTC"
	pendingOrderLine = "Order shop/web-2-77: state pending"
	challengeLine    = "Challenge shop/web-2-77-5: HTTP-01, state pending, presented true, processing true: " +
		"Waiting for HTTP-01 challenge propagation: GET http://web.example/.well-known/acme-challenge/<token> gave 404, " +
		"want <key>, see <challenge URL> of <authorization URL>"
)

// certManagerAPI answers each list at its path with the objects it holds, and a path in refused with a 403.
type certManagerAPI struct {
	lists   map[string]string
	refused string
}

func (c *certManagerAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == c.refused {
		http.Error(w, `{"message":"forbidden"}`, http.StatusForbidden)
		return
	}
	fmt.Fprintf(w, `{"items":[%s]}`, c.lists[r.URL.Path])
}

// stalledIssuance is a cluster with one issued Certificate and one whose newest request waits on order and challenge.
func stalledIssuance(order, challenge string) *certManagerAPI {
	return &certManagerAPI{lists: map[string]string{
		certificatesPath:        issuedCertificate + "," + unissuedCertificate,
		certificateRequestsPath: newestRequest + "," + olderRequest,
		ordersPath:              order,
		challengesPath:          challenge,
	}}
}

func readoutOf(t *testing.T, api http.Handler, logs *[]string) *certificateReadout {
	t.Helper()
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)
	return newCertificateReadout(collect(logs), func(context.Context) (*access, error) {
		return &access{kube: srv.Client(), base: srv.URL}, nil
	})
}

func TestCertificateReadout_PrintsWhyACertificateIsNotIssuedDownToTheOrderAndItsChallenges(t *testing.T) {
	for name, c := range map[string]struct {
		api  *certManagerAPI
		want []string
	}{
		"an Order errored on a rate limit": {stalledIssuance(rateLimitedOrder, ""),
			[]string{readyLine, issuingLine, failuresLine, requestLine, rateLimitedLine}},
		"a pending Challenge says why, with its token, key and URLs left out": {stalledIssuance(pendingOrder, pendingChallenge),
			[]string{readyLine, issuingLine, failuresLine, requestLine, pendingOrderLine, challengeLine}},
		"a Certificate with no CertificateRequest yet": {
			&certManagerAPI{lists: map[string]string{certificatesPath: unissuedCertificate}},
			[]string{readyLine, issuingLine, failuresLine, "Certificate shop/web: no CertificateRequest yet"}},
		"a CertificateRequest with no Order": {stalledIssuance("", ""),
			[]string{readyLine, issuingLine, failuresLine, requestLine, "CertificateRequest shop/web-2: no Order"}},
		"every Certificate issued": {&certManagerAPI{lists: map[string]string{certificatesPath: issuedCertificate}}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var logs []string

			readoutOf(t, c.api, &logs).pass(context.Background())

			assert.Equal(t, c.want, logs)
		})
	}
}

func TestCertificateReadout_PrintsALineAgainOnlyOnceItsContentChanged(t *testing.T) {
	var logs []string
	api := stalledIssuance(pendingOrder, "")
	readout := readoutOf(t, api, &logs)
	readout.pass(context.Background())
	logs = nil

	readout.pass(context.Background())
	unchanged := logs
	api.lists[ordersPath] = rateLimitedOrder
	readout.pass(context.Background())

	assert.Empty(t, unchanged, "the lines of a pass that read what the last one did")
	assert.Equal(t, []string{rateLimitedLine}, logs, "the lines once the Order alone changed")
}

func TestCertificateReadout_NamesTheReadThatFailedAndKeepsWhatItReadBefore(t *testing.T) {
	certificateLines := []string{readyLine, issuingLine, failuresLine}
	for path, c := range map[string]struct {
		kind   string
		before []string
	}{
		certificatesPath:        {"Certificates", nil},
		certificateRequestsPath: {"CertificateRequests", certificateLines},
		ordersPath:              {"Orders", append(certificateLines[:3:3], requestLine)},
		challengesPath:          {"Challenges", append(certificateLines[:3:3], requestLine, pendingOrderLine)},
	} {
		t.Run(c.kind, func(t *testing.T) {
			var logs []string
			api := stalledIssuance(pendingOrder, pendingChallenge)
			api.refused = path

			readoutOf(t, api, &logs).pass(context.Background())

			want := fmt.Sprintf(`reading the cluster's %s failed: GET %s answered 403: {"message":"forbidden"}`, c.kind, path)
			assert.Equal(t, append(c.before, want), logs)
		})
	}
}

func TestCertificateReadout_OpensTheConnectionAgainAfterItBrokeAndPrintsNoAddressOfTheWorkstation(t *testing.T) {
	var logs []string
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	live := httptest.NewServer(stalledIssuance(rateLimitedOrder, ""))
	t.Cleanup(live.Close)
	bases := []string{gone.URL, live.URL}
	readout := newCertificateReadout(collect(&logs), func(context.Context) (*access, error) {
		require.NotEmpty(t, bases, "the readout opened a connection while the one it held answered")
		base := bases[0]
		bases = bases[1:]
		return &access{kube: http.DefaultClient, base: base}, nil
	})

	readout.pass(context.Background())
	broken := logs
	logs = nil
	readout.pass(context.Background())
	readout.pass(context.Background())

	assert.Equal(t, []string{"reading the cluster's Certificates failed: connect: connection refused"}, broken)
	assert.Equal(t, []string{readyLine, issuingLine, failuresLine, requestLine, rateLimitedLine}, logs)
}

func TestCertificateReadout_SaysOnceWhyItCannotReachTheClusterAndTriesAgainOnTheNextPass(t *testing.T) {
	var logs []string
	tries := 0
	workstation := &net.TCPAddr{IP: net.ParseIP("192.0.2.10"), Port: 40123}
	readout := newCertificateReadout(collect(&logs), func(context.Context) (*access, error) {
		tries++
		return nil, fmt.Errorf("the cluster's API through the tunnel: %w", &url.Error{Op: "Get", URL: "https://127.0.0.1:40124/version",
			Err: &net.OpError{Op: "read", Net: "tcp", Source: workstation, Err: errors.New("connection reset by peer")}})
	})

	readout.pass(context.Background())
	readout.pass(context.Background())

	assert.Equal(t, 2, tries, "the tries to reach the cluster in two passes")
	assert.Equal(t, []string{"reaching the cluster's API to read its Certificates failed: the cluster's API through the tunnel: connection reset by peer"},
		logs, "the lines, which name no address of the workstation")
}

func TestCertificateReadout_GivesUpAConnectionThatDoesNotOpenInTimeSoTheRunGoesOn(t *testing.T) {
	var logs []string
	readout := newCertificateReadout(collect(&logs), func(ctx context.Context) (*access, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	readout.openLimit = time.Millisecond

	readout.pass(context.Background())

	assert.Equal(t, []string{"reaching the cluster's API to read its Certificates failed: context canceled"}, logs)
}

func TestReleaseUnread_HoldsOnlyOnceTheNodesReportAndTheReleaseDoesNotReadBack(t *testing.T) {
	release := rollout.Release{ToolsImage: testutil.ToolsImage, Components: components.HostingPolicies()}
	reading, err := release.ReadBack([]byte(`{}`))
	require.NoError(t, err)

	assert.True(t, releaseUnread(reading.Problem), "what the kit says of a report that lists none of the release's components: %s", reading.Problem)
	assert.False(t, releaseUnread("no node report has come yet"))
}
