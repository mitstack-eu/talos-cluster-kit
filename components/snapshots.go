package components

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"

	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
)

const (
	SnapshotsName = "cluster-snapshots"
	// SnapshotNamespace is the namespace whose pods may hold a Talos identity, which the etcd Job needs.
	SnapshotNamespace = "mitstack-node"
	// SnapshotSecret is the Secret the Jobs read the backup bucket's key from, which Sealed Secrets opens.
	SnapshotSecret = "mitstack-backup-bucket"
	// SnapshotFingerprintAnnotation names the key the SealedSecret seals, so a later rendering keeps the sealed values
	// while the key stays the same.
	SnapshotFingerprintAnnotation = "mitstack.dev/sealed-fingerprint"
	EtcdSnapshotJob               = "mitstack-etcd-snapshot"
	OpenBaoSnapshotJob            = "mitstack-openbao-snapshot"
	// OpenBaoSnapshotRole is the Kubernetes auth role and policy OpenBao's init writes for the OpenBao Job.
	OpenBaoSnapshotRole = "cluster-snapshot"
	// snapshotKeepDays is how long a Job keeps its snapshots before it deletes them.
	snapshotKeepDays = 90
)

// SnapshotTarget is the backup bucket a cluster's snapshots go to, with its key sealed to the cluster's Sealed Secrets;
// the zero target saves no snapshot.
type SnapshotTarget struct {
	Bucket, Region, Endpoint string
	// EncryptedData is the SealedSecret's encrypted data, each of SnapshotAccessKeyItem and SnapshotSecretKeyItem sealed.
	EncryptedData map[string]string
	// Fingerprint is a SHA-256 in hex naming the key the sealed values hold.
	Fingerprint string
}

const (
	// SnapshotAccessKeyItem and SnapshotSecretKeyItem are SnapshotSecret's items, the files the Jobs read the key from.
	SnapshotAccessKeyItem = "accessKey"
	SnapshotSecretKeyItem = "secretKey"
)

var snapshotKeyItems = []string{SnapshotAccessKeyItem, SnapshotSecretKeyItem}

func (s SnapshotTarget) IsZero() bool {
	return s.Bucket == "" && s.Region == "" && s.Endpoint == "" && len(s.EncryptedData) == 0 && s.Fingerprint == ""
}

var (
	bucketName      = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	regionName      = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*[a-z0-9]$`)
	fingerprint     = regexp.MustCompile(`^[0-9a-f]{64}$`)
	subscriptionKey = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	// The characters a curl config line carries inside its quotes unescaped, as the snapshot script hands the key.
	bucketKey = regexp.MustCompile(`^[A-Za-z0-9._~+/=-]+$`)
)

// CheckBucket names what the snapshot Jobs could not use of the bucket's name, its region and its endpoint, each nil
// when the Jobs can use it.
func CheckBucket(bucket, region, endpoint string) (bucketErr, regionErr, endpointErr error) {
	if !bucketName.MatchString(bucket) {
		bucketErr = fmt.Errorf("the backup bucket %q is no S3 bucket name", bucket)
	}
	if !regionName.MatchString(region) {
		regionErr = fmt.Errorf("the backup bucket's region %q is no region name", region)
	}
	if u, err := url.Parse(endpoint); err != nil || u.Scheme != "https" || u.Hostname() == "" || (u.Path != "" && u.Path != "/") ||
		u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" || u.User != nil {
		endpointErr = fmt.Errorf("the backup bucket's endpoint %q is no https address of a host alone", endpoint)
	}
	return bucketErr, regionErr, endpointErr
}

// CheckBucketKey says why the snapshot Jobs could not sign with key, one half of the bucket's key, or nil when they can.
func CheckBucketKey(key string) error {
	if !bucketKey.MatchString(key) {
		return errors.New("it is empty or holds a character the snapshot Jobs cannot sign with")
	}
	return nil
}

// CheckSealedKey names each of SnapshotSecret's items that encrypted lacks or holds as no sealed value, or nil when
// every item is there.
func CheckSealedKey(encrypted map[string]string) error {
	var errs []error
	for _, item := range snapshotKeyItems {
		sealed := encrypted[item]
		if _, err := base64.StdEncoding.DecodeString(sealed); err != nil || sealed == "" {
			errs = append(errs, fmt.Errorf("the backup bucket's sealed %s is no sealed value", item))
		}
	}
	return errors.Join(errs...)
}

func (s SnapshotTarget) validate(subscription, toolsImage string) error {
	bucketErr, regionErr, endpointErr := CheckBucket(s.Bucket, s.Region, s.Endpoint)
	errs := []error{bucketErr, regionErr, endpointErr, CheckSealedKey(s.EncryptedData)}
	if !fingerprint.MatchString(s.Fingerprint) {
		errs = append(errs, fmt.Errorf("the backup bucket's key fingerprint %q is no SHA-256 in hex", s.Fingerprint))
	}
	if !subscriptionKey.MatchString(subscription) {
		errs = append(errs, fmt.Errorf("the subscription %q cannot name a prefix in the backup bucket", subscription))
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
// storage to t's bucket under a prefix naming subscription, each deleting its own snapshots older than 90 days.
func (s Set) Snapshots(t SnapshotTarget, subscription, toolsImage string) ([]Manifest, error) {
	if t.IsZero() {
		return nil, nil
	}
	if err := t.validate(subscription, toolsImage); err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(subscription))
	out, err := tmpl.Execute(snapshots, map[string]any{
		"Namespace":    SnapshotNamespace,
		"Subscription": subscription,
		// The minute is the subscription's own, so clusters sharing a bucket do not all write at once.
		"Minute":          binary.BigEndian.Uint16(sum[:2]) % 60,
		"Image":           toolsImage,
		"Script":          snapshotScript,
		"KeepDays":        snapshotKeepDays,
		"Target":          t,
		"KeyItems":        snapshotKeyItems,
		"Secret":          SnapshotSecret,
		"FingerprintName": SnapshotFingerprintAnnotation,
		"EtcdJob":         EtcdSnapshotJob,
		"OpenBaoJob":      OpenBaoSnapshotJob,
		"OpenBaoRole":     OpenBaoSnapshotRole,
		"OpenBaoAddress":  OpenBaoActiveAddress,
		"RunsOpenBao":     s.openBaoMembers() != nil,
	})
	if err != nil {
		return nil, err
	}
	return []Manifest{{Name: SnapshotsName, Path: "components/snapshots/snapshots.yaml", Bytes: out}}, nil
}

// HeldSnapshotKey is the sealed key and its fingerprint that manifest, a rendering of the snapshots, holds, or the zero
// target when it holds none.
func HeldSnapshotKey(manifest []byte) (SnapshotTarget, error) {
	dec := yaml.NewDecoder(bytes.NewReader(manifest))
	for {
		var doc struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name        string            `yaml:"name"`
				Namespace   string            `yaml:"namespace"`
				Annotations map[string]string `yaml:"annotations"`
			} `yaml:"metadata"`
			Spec struct {
				EncryptedData map[string]string `yaml:"encryptedData"`
			} `yaml:"spec"`
		}
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return SnapshotTarget{}, nil
		}
		if err != nil {
			return SnapshotTarget{}, fmt.Errorf("the held snapshots are not YAML: %w", err)
		}
		if doc.Kind == "SealedSecret" && doc.Metadata.Name == SnapshotSecret && doc.Metadata.Namespace == SnapshotNamespace {
			return SnapshotTarget{EncryptedData: doc.Spec.EncryptedData, Fingerprint: doc.Metadata.Annotations[SnapshotFingerprintAnnotation]}, nil
		}
	}
}
