// The keepers' lock is one Lease, taken and renewed over the Kubernetes API.
package routekeeper_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/routekeeper"
)

const (
	accountToken = "service-account-token-0123456789"
	leasePath    = "/apis/coordination.k8s.io/v1/namespaces/kube-system/leases"
)

// leaseAPI holds one Lease as the Kubernetes API does, refusing a create of one that exists and an update that names
// another resourceVersion than its own, and answers refuse to every call once it is set.
type leaseAPI struct {
	lease   map[string]any
	version int
	refuse  int
}

func (a *leaseAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	status := a.answer(r)
	w.WriteHeader(status)
	if status < http.StatusMultipleChoices {
		_ = json.NewEncoder(w).Encode(a.lease)
	}
}

func (a *leaseAPI) answer(r *http.Request) int {
	named := r.URL.Path == leasePath+"/route-keeper"
	switch {
	case a.refuse != 0:
		return a.refuse
	case r.Header.Get("Authorization") != "Bearer "+accountToken:
		return http.StatusUnauthorized
	case r.Method == http.MethodGet && named && a.lease == nil:
		return http.StatusNotFound
	case r.Method == http.MethodGet && named:
		return http.StatusOK
	case r.Method == http.MethodPost && r.URL.Path == leasePath && a.lease == nil, r.Method == http.MethodPut && named:
		var sent map[string]any
		if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
			return http.StatusBadRequest
		}
		meta := sent["metadata"].(map[string]any)
		if a.lease != nil && meta["resourceVersion"] != strconv.Itoa(a.version) {
			return http.StatusConflict
		}
		a.version++
		meta["resourceVersion"] = strconv.Itoa(a.version)
		a.lease = sent
		return http.StatusOK
	}
	return http.StatusConflict
}

// keeperLease is holder's view of the API's lease, on the clock now reads.
func keeperLease(t *testing.T, api http.Handler, holder string, now func() time.Time) *routekeeper.Lease {
	t.Helper()
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	return &routekeeper.Lease{
		Kubernetes: routekeeper.Kubernetes{URL: server.URL, HTTP: server.Client(), Token: func() (string, error) { return accountToken, nil }},
		Namespace:  "kube-system", Name: "route-keeper", Holder: holder, Now: now,
	}
}

func holds(t *testing.T, l *routekeeper.Lease) bool {
	t.Helper()
	until, err := l.Hold(t.Context())
	require.NoError(t, err)
	return !until.IsZero()
}

func TestHold_KeepsOneHolderUntilItLeavesTheLeaseUnrenewedForItsLengthOnTheOthersOwnClock(t *testing.T) {
	now := time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC)
	api := &leaseAPI{}
	first := keeperLease(t, api, "a", func() time.Time { return now })
	second := keeperLease(t, api, "b", func() time.Time { return now.Add(time.Hour) })

	until, err := first.Hold(t.Context())
	require.NoError(t, err)
	assert.Equal(t, now.Add(routekeeper.LeaseLength), until, "when the lease the first creates ends, which bounds its change")
	assert.False(t, holds(t, second), "the second while the first holds it, though its own clock runs an hour ahead")
	now = now.Add(routekeeper.LeaseLength - time.Second)
	assert.True(t, holds(t, first), "the first renews it")
	now = now.Add(2 * time.Second)
	assert.False(t, holds(t, second), "the second past the length since it first saw the lease, renewed meanwhile")
	now = now.Add(routekeeper.LeaseLength + time.Second)
	assert.True(t, holds(t, second), "the second once the first left it unrenewed for its length")
	assert.False(t, holds(t, first), "the first once the second took it")
}

// overtaken answers each read with the lease as it stands and then lets another keeper's update land first.
type overtaken struct{ *leaseAPI }

func (o overtaken) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.leaseAPI.ServeHTTP(w, r)
	if r.Method == http.MethodGet {
		o.version++
	}
}

func TestHold_LeavesTheLeaseToTheKeeperWhoseUpdateLandedFirst(t *testing.T) {
	now := time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC)
	api := &leaseAPI{}
	require.True(t, holds(t, keeperLease(t, api, "a", func() time.Time { return now })))

	assert.False(t, holds(t, keeperLease(t, overtaken{api}, "a", func() time.Time { return now })))
}

func TestHold_ReportsTheAPIsRefusalWithoutItsToken(t *testing.T) {
	until, err := keeperLease(t, &leaseAPI{refuse: http.StatusForbidden}, "a", time.Now).Hold(t.Context())

	require.ErrorContains(t, err, "403")
	assert.NotContains(t, err.Error(), accountToken)
	assert.Zero(t, until)
}
