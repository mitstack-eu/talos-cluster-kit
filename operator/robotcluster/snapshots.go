package robotcluster

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

const (
	backupBucketRequirement = "scaleway.backup-bucket"
	refusedBackupBucket     = "backup-bucket-binding"
)

// backupBucket is the bucket a request binds for the cluster's snapshots, with the key it hands over.
type backupBucket struct {
	bucket, region, endpoint string
	accessKey, secretKey     string
}

func (b backupBucket) bound() bool {
	return b != backupBucket{}
}

// readBackupBucket reads the backup bucket d binds, refusing one the snapshot Jobs could not use: one on a cluster that
// hosts no platform, since only a hosting cluster runs the Sealed Secrets that opens the key, and one missing an output
// or a key.
func readBackupBucket(d contract.Desired, hosting bool) (backupBucket, error) {
	outputs, bound := d.Bindings[backupBucketRequirement]
	if !bound {
		return backupBucket{}, nil
	}
	if !hosting {
		return backupBucket{}, handler.Refuse(refusedBackupBucket, "the request binds the %q requirement, and only a cluster that hosts "+
			"the platform runs the Sealed Secrets that opens the bucket's key in the cluster", backupBucketRequirement)
	}
	secrets := d.Secrets[backupBucketRequirement]
	b := backupBucket{bucket: outputs["bucket"], region: outputs["bucketRegion"], endpoint: outputs["bucketEndpoint"],
		accessKey: secrets["accessKey"], secretKey: secrets["secretKey"]}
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
	for _, key := range []struct{ name, value string }{{"accessKey", b.accessKey}, {"secretKey", b.secretKey}} {
		if key.value == "" {
			errs = append(errs, fmt.Errorf("it hands over no %s", key.name))
		} else if err := components.CheckBucketKey(key.value); err != nil {
			errs = append(errs, fmt.Errorf("its %s: %w", key.name, err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return backupBucket{}, handler.Refuse(refusedBackupBucket, "the request binds the %q requirement, which the snapshot Jobs cannot use: %v",
			backupBucketRequirement, err)
	}
	return b, nil
}

// fingerprint names b's key, the certificate, subscription and Secret it is sealed to without showing the key, so a
// rendering knows the sealed key the cluster repository holds for the same inputs.
func (b backupBucket) fingerprint(certPEM, subscription string) string {
	mac := hmac.New(sha256.New, []byte(b.secretKey))
	for _, part := range []string{b.accessKey, certPEM, subscription, components.SnapshotNamespace, components.SnapshotSecret} {
		mac.Write([]byte(part))
		mac.Write([]byte{0})
	}
	return hex.EncodeToString(mac.Sum(nil))
}

// withSnapshots has the plane save its snapshots to b, with b's key sealed to the Sealed Secrets certificate the cluster
// repository holds, and keeps the sealed key the repository's snapshots hold while the fingerprint matches and every
// item is a sealed value, since sealing draws new values each time and would change the release on every call.
func (g *githubAccess) withSnapshots(ctx context.Context, p controlplane.Plane, b backupBucket) (controlplane.Plane, error) {
	if !b.bound() {
		return p, nil
	}
	cert, found, err := g.readFile(ctx, SealedSecretsCertFile)
	if err != nil {
		return p, err
	}
	if !found {
		return p, fmt.Errorf("%s holds no %s to seal the backup bucket's key to", g.Repo.FullName(), SealedSecretsCertFile)
	}
	target := components.SnapshotTarget{Bucket: b.bucket, Region: b.region, Endpoint: b.endpoint,
		Fingerprint: b.fingerprint(cert, p.Subscription)}
	held, found, err := g.readFile(ctx, rollout.ComponentFile(components.SnapshotsName))
	if err != nil {
		return p, err
	}
	if found {
		kept, err := components.HeldSnapshotKey([]byte(held))
		if err != nil {
			return p, fmt.Errorf("reading the sealed backup bucket key in %s: %w", g.Repo.FullName(), err)
		}
		// A held key missing an item or holding a malformed one is sealed again, since keeping it would refuse every
		// later rendering.
		if kept.Fingerprint == target.Fingerprint && components.CheckSealedKey(kept.EncryptedData) == nil {
			target.EncryptedData = kept.EncryptedData
			p.Snapshots = target
			return p, nil
		}
	}
	target.EncryptedData = map[string]string{}
	for _, key := range []struct{ item, value string }{
		{components.SnapshotAccessKeyItem, b.accessKey}, {components.SnapshotSecretKeyItem, b.secretKey},
	} {
		if target.EncryptedData[key.item], err = components.SealValue([]byte(cert), components.SnapshotNamespace, components.SnapshotSecret, []byte(key.value)); err != nil {
			return p, fmt.Errorf("sealing the backup bucket's %s: %w", key.item, err)
		}
	}
	p.Snapshots = target
	return p, nil
}
