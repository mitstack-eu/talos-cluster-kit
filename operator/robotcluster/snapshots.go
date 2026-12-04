package robotcluster

import (
	"errors"
	"fmt"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

const (
	backupBucketRequirement = "scaleway.backup-bucket"
	refusedBackupBucket     = "backup-bucket-binding"
)

// backupBucket is the bucket a request binds for the cluster's snapshots.
type backupBucket struct {
	bucket, region, endpoint string
}

func (b backupBucket) bound() bool {
	return b != backupBucket{}
}

// readBackupBucket reads the backup bucket d binds, refusing one the snapshot Jobs could not use: one on a cluster that
// hosts no platform, since only a hosting cluster takes snapshots, and one missing an output. The Jobs lease the
// bucket's key for each run, so the key d hands over is never read.
func readBackupBucket(d contract.Desired, hosting bool) (backupBucket, error) {
	outputs, bound := d.Bindings[backupBucketRequirement]
	if !bound {
		return backupBucket{}, nil
	}
	if !hosting {
		return backupBucket{}, handler.Refuse(refusedBackupBucket, "the request binds the %q requirement, and only a cluster that hosts "+
			"the platform takes snapshots, so no other needs a backup bucket", backupBucketRequirement)
	}
	b := backupBucket{bucket: outputs["bucket"], region: outputs["bucketRegion"], endpoint: outputs["bucketEndpoint"]}
	bucketErr, regionErr, endpointErr := components.CheckBucket(b.bucket, b.region, b.endpoint)
	var errs []error
	for _, output := range []struct {
		name string
		err  error
	}{{"bucket", bucketErr}, {"bucketRegion", regionErr}, {"bucketEndpoint", endpointErr}} {
		if output.err != nil {
			errs = append(errs, fmt.Errorf("its output %s: %w", output.name, output.err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return backupBucket{}, handler.Refuse(refusedBackupBucket, "the request binds the %q requirement, which the snapshot Jobs cannot use: %v",
			backupBucketRequirement, err)
	}
	return b, nil
}

// withSnapshots has the plane save its snapshots to b, each Job leasing b's key from the requirement that binds it.
func withSnapshots(p controlplane.Plane, b backupBucket) controlplane.Plane {
	if b.bound() {
		p.Snapshots = components.SnapshotTarget{Bucket: b.bucket, Region: b.region, Endpoint: b.endpoint, LeaseResource: backupBucketRequirement}
	}
	return p
}
