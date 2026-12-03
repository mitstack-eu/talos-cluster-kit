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
	snapshotBucketUnbound   = "the cluster hosts the platform and no snapshot bucket is bound, so it saves no etcd or OpenBao snapshot"
)

// missingBuckets is the cause and detail of the buckets a cluster lacks, the snapshots' before Harbor's, whose
// requirement harborUnbound names; the cause is the first's, since the catalogue lists each alone.
func missingBuckets(d contract.Desired, harborUnbound string) (cause, detail string) {
	var causes, requirements []string
	if _, bound := d.Bindings[backupBucketRequirement]; HostsPlatform(d) && !bound {
		causes, requirements = append(causes, snapshotBucketUnbound), append(requirements, backupBucketRequirement)
	}
	if harborUnbound != "" {
		causes, requirements = append(causes, harborBucketUnbound), append(requirements, harborUnbound)
	}
	for i, requirement := range requirements {
		bind := "bind the " + requirement + " requirement to a bucket the app holds"
		if i == 0 {
			detail = bind
			continue
		}
		detail += "; also, " + causes[i] + ": " + bind
	}
	if len(causes) == 0 {
		return "", ""
	}
	return causes[0], detail
}

// backupBucket is the bucket a request binds for the cluster's snapshots.
type backupBucket struct {
	bucket, region, endpoint string
}

func (b backupBucket) bound() bool {
	return b != backupBucket{}
}

// readBackupBucket reads the backup bucket d binds, refusing one the snapshot Jobs could not use. A cluster that hosts no
// platform takes no snapshot, so it ignores the bucket the engine binds to its optional requirement. The Jobs lease the
// bucket's key for each run, so the key d hands over is never read.
func readBackupBucket(d contract.Desired, hosting bool) (backupBucket, error) {
	outputs, bound := d.Bindings[backupBucketRequirement]
	if !bound || !hosting {
		return backupBucket{}, nil
	}
	b, err := readBucketOutputs(outputs)
	if err != nil {
		return backupBucket{}, handler.Refuse(refusedBackupBucket, "the request binds the %q requirement, which the snapshot Jobs cannot use: %v",
			backupBucketRequirement, err)
	}
	return b, nil
}

// readBucketOutputs reads a bucket binding's outputs, naming each output no Job could use.
func readBucketOutputs(outputs map[string]string) (backupBucket, error) {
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
	return b, errors.Join(errs...)
}

// withSnapshots has the plane save its snapshots to b, each Job leasing b's key from the requirement that binds it.
func withSnapshots(p controlplane.Plane, b backupBucket) controlplane.Plane {
	if b.bound() {
		p.Snapshots = components.SnapshotTarget{Bucket: b.bucket, Region: b.region, Endpoint: b.endpoint, LeaseResource: backupBucketRequirement}
	}
	return p
}
