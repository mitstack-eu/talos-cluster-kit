package components

import (
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"regexp"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
)

const (
	SnapshotsName = "cluster-snapshots"
	// SnapshotNamespace is the namespace whose pods may hold a Talos identity, which the etcd Job needs, and which
	// holds the report token each Job's lease is borne by.
	SnapshotNamespace  = "mitstack-node"
	EtcdSnapshotJob    = "mitstack-etcd-snapshot"
	OpenBaoSnapshotJob = "mitstack-openbao-snapshot"
	// OpenBaoSnapshotRole is the Kubernetes auth role and policy OpenBao's init writes for the OpenBao Job.
	OpenBaoSnapshotRole = "cluster-snapshot"
	// snapshotKeepDays is how long a Job keeps its snapshots before it deletes them.
	snapshotKeepDays = 90
	// snapshotLeaseHours is how long the key each run leases lives, which outlasts the run's 30-minute deadline.
	snapshotLeaseHours = "1"
	// snapshotKeyDir is where a run's lease writes the bucket's key, in its pod's memory, for the snapshot to sign with.
	snapshotKeyDir = "/var/run/mitstack-bucket-key"
)

// SnapshotTarget is the backup bucket a cluster's snapshots go to and the required resource each Job leases the
// bucket's key from for its run; the zero target saves no snapshot.
type SnapshotTarget struct {
	Bucket, Region, Endpoint, LeaseResource string
}

func (s SnapshotTarget) IsZero() bool {
	return s == SnapshotTarget{}
}

var (
	bucketName      = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	regionName      = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*[a-z0-9]$`)
	subscriptionKey = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
)

// CheckBucket names what a Job writing to an S3 bucket could not use of the bucket's name, its region and its endpoint,
// each nil when the Job can use it.
func CheckBucket(bucket, region, endpoint string) (bucketErr, regionErr, endpointErr error) {
	if !bucketName.MatchString(bucket) {
		bucketErr = fmt.Errorf("the bucket %q is no S3 bucket name", bucket)
	}
	if !regionName.MatchString(region) {
		regionErr = fmt.Errorf("the bucket's region %q is no region name", region)
	}
	if u, err := url.Parse(endpoint); err != nil || u.Scheme != "https" || u.Hostname() == "" || (u.Path != "" && u.Path != "/") ||
		u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" || u.User != nil {
		endpointErr = fmt.Errorf("the bucket's endpoint %q is no https address of a host alone", endpoint)
	}
	return bucketErr, regionErr, endpointErr
}

func (s SnapshotTarget) validate(subscription, resource, toolsImage string) error {
	bucketErr, regionErr, endpointErr := CheckBucket(s.Bucket, s.Region, s.Endpoint)
	errs := []error{bucketErr, regionErr, endpointErr}
	if s.LeaseResource == "" {
		errs = append(errs, errors.New("the backup bucket names no resource to lease its key from"))
	}
	if !subscriptionKey.MatchString(subscription) {
		errs = append(errs, fmt.Errorf("the subscription %q cannot name a prefix in the backup bucket", subscription))
	}
	if err := check.LabelValue(resource); err != nil {
		errs = append(errs, fmt.Errorf("the snapshot Jobs' resource: %w", err))
	}
	if err := check.DigestRef(toolsImage); err != nil {
		errs = append(errs, fmt.Errorf("the snapshot Jobs' tools image: %w", err))
	}
	return errors.Join(errs...)
}

var (
	//go:embed snapshots/snapshots.yaml
	snapshotsTemplate string
	//go:embed snapshots/scripts/snapshot.sh
	snapshotScript string
)

var snapshots = tmpl.Must("the cluster snapshots", snapshotsTemplate)

// Snapshots renders the hourly Jobs that save the cluster's etcd and, where the set runs OpenBao, OpenBao's raft
// storage to t's bucket under a prefix naming subscription, each deleting its own snapshots older than 90 days. Each
// run leases the bucket's key for an hour from the platform at platformURL, into its pod's memory alone. The Jobs carry
// subscription and resource, the name the block's manifest declares the cluster by, as labels.
func (s Set) Snapshots(t SnapshotTarget, subscription, resource, toolsImage, platformURL string) ([]Manifest, error) {
	if t.IsZero() {
		return nil, nil
	}
	if err := t.validate(subscription, resource, toolsImage); err != nil {
		return nil, err
	}
	keyLease, err := Lease{Image: toolsImage, PlatformURL: platformURL, Resource: t.LeaseResource, Mode: "bucket-lease",
		Env:    map[string]string{"LEASE_HOURS": snapshotLeaseHours, "LEASE_KEY_DIR": snapshotKeyDir},
		Mounts: map[string]string{"bucket-key": snapshotKeyDir}}.Container()
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(subscription))
	out, err := tmpl.Execute(snapshots, map[string]any{
		"Namespace":    SnapshotNamespace,
		"Subscription": subscription,
		"Resource":     resource,
		// The minute is the subscription's own, so clusters sharing a bucket do not all write at once.
		"Minute":         binary.BigEndian.Uint16(sum[:2]) % 60,
		"Image":          toolsImage,
		"Script":         snapshotScript,
		"KeepDays":       snapshotKeepDays,
		"Target":         t,
		"KeyLease":       keyLease,
		"KeyDir":         snapshotKeyDir,
		"TokenSecret":    ReportTokenSecret,
		"EtcdJob":        EtcdSnapshotJob,
		"OpenBaoJob":     OpenBaoSnapshotJob,
		"OpenBaoRole":    OpenBaoSnapshotRole,
		"OpenBaoAddress": OpenBaoActiveAddress,
		"RunsOpenBao":    s.openBaoMembers() != nil,
		"BurstLabel":     BurstLabel,
	})
	if err != nil {
		return nil, err
	}
	return []Manifest{{Name: SnapshotsName, Path: "components/snapshots/snapshots.yaml", Bytes: out}}, nil
}
