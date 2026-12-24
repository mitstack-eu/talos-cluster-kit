package routekeeper

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

// LeaseLength is how long a keeper holds the lock from each Hold, and so the longest one change may take.
const LeaseLength = 30 * time.Second

// microTime is the format of the API's MicroTime, in which a Lease names its times.
const microTime = "2006-01-02T15:04:05.000000Z07:00"

// Lease is the keepers' lock, which Holder takes and renews.
type Lease struct {
	Kubernetes
	Namespace, Name, Holder string
	Now                     func() time.Time

	// seen is the version another keeper's lease was last read at, and since when this keeper first read that version.
	seen  string
	since time.Time
}

type leaseObject struct {
	APIVersion string    `json:"apiVersion"`
	Kind       string    `json:"kind"`
	Metadata   leaseMeta `json:"metadata"`
	Spec       leaseSpec `json:"spec"`
}

type leaseMeta struct {
	Name            string `json:"name"`
	Namespace       string `json:"namespace"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

type leaseSpec struct {
	HolderIdentity       string `json:"holderIdentity"`
	LeaseDurationSeconds int    `json:"leaseDurationSeconds"`
	RenewTime            string `json:"renewTime"`
}

// Hold takes or renews the lock and returns until when it holds, the zero time while another keeper has it.
func (l *Lease) Hold(ctx context.Context) (time.Time, error) {
	now := l.Now()
	path := l.collection() + "/" + l.Name
	var held leaseObject
	status, err := l.call(ctx, http.MethodGet, path, nil, &held)
	switch {
	case err != nil:
		return time.Time{}, err
	case status == http.StatusNotFound:
		return l.write(ctx, http.MethodPost, l.collection(), "", now)
	case status != http.StatusOK:
		return time.Time{}, refused(http.MethodGet, path, status)
	case held.Spec.HolderIdentity != l.Holder && !l.lapsed(held.Metadata.ResourceVersion, now):
		return time.Time{}, nil
	}
	return l.write(ctx, http.MethodPut, path, held.Metadata.ResourceVersion, now)
}

// lapsed judges another keeper's lease by how long this one has seen it unrenewed, since the two nodes' clocks may differ.
func (l *Lease) lapsed(version string, now time.Time) bool {
	if version != l.seen {
		l.seen, l.since = version, now
	}
	return now.Sub(l.since) >= LeaseLength
}

// write names the version it read, so the API refuses it with a conflict once another keeper's write landed first.
func (l *Lease) write(ctx context.Context, method, path, version string, now time.Time) (time.Time, error) {
	lease := leaseObject{
		APIVersion: "coordination.k8s.io/v1", Kind: "Lease",
		Metadata: leaseMeta{Name: l.Name, Namespace: l.Namespace, ResourceVersion: version},
		Spec: leaseSpec{HolderIdentity: l.Holder, LeaseDurationSeconds: int(LeaseLength / time.Second),
			RenewTime: now.UTC().Format(microTime)},
	}
	status, err := l.call(ctx, method, path, lease, &leaseObject{})
	switch {
	case err != nil:
		return time.Time{}, err
	case status == http.StatusConflict:
		return time.Time{}, nil
	case status >= http.StatusMultipleChoices:
		return time.Time{}, refused(method, path, status)
	}
	return now.Add(LeaseLength), nil
}

func (l *Lease) collection() string {
	return fmt.Sprintf("/apis/coordination.k8s.io/v1/namespaces/%s/leases", l.Namespace)
}
