package robotcluster

import (
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

const (
	refusedHarborRequest = "harbor-request"
	refusedHarborBucket  = "harbor-bucket-binding"
	harborBucketUnbound  = "the block runs Harbor on this cluster and no bucket is bound for it, so the cluster runs no Harbor"
)

// HarborRequest switches Harbor on: the DNS name it serves at, and the requirement whose binding is the bucket it
// stores layers in, which its key Job also leases the bucket's key from.
type HarborRequest struct {
	Host, Requirement string
}

// harborFor is the Harbor Config.Harbor switches on for d, or, while its bucket is unbound, nil and the requirement to
// bind, refusing a Harbor the cluster cannot run.
func (k *Cluster) harborFor(d contract.Desired) (in *components.HarborInputs, unbound string, err error) {
	if k.cfg.Harbor == nil {
		return nil, "", nil
	}
	req, err := k.cfg.Harbor(d)
	if req == nil || err != nil {
		return nil, "", err
	}
	if req.Requirement == "" {
		return nil, "", handler.Refuse(refusedHarborRequest, "the block switches Harbor on and names no requirement whose binding is its bucket")
	}
	if !HostsPlatform(d) {
		return nil, "", handler.Refuse(refusedHarborRequest, "the block switches Harbor on with its bucket bound by the %q requirement, "+
			"and Harbor runs behind the hosting set's ingress, so only a cluster that hosts the platform runs it", req.Requirement)
	}
	if err := components.CheckHarborHost(req.Host); err != nil {
		return nil, "", handler.Refuse(refusedHarborRequest, "the block switches Harbor on with its bucket bound by the %q requirement: %v",
			req.Requirement, err)
	}
	outputs, bound := d.Bindings[req.Requirement]
	if !bound {
		return nil, req.Requirement, nil
	}
	b, err := readBucketOutputs(outputs)
	if err != nil {
		return nil, "", handler.Refuse(refusedHarborBucket, "the request binds the %q requirement, which Harbor cannot store its layers in: %v",
			req.Requirement, err)
	}
	return &components.HarborInputs{Host: req.Host, Bucket: b.bucket, Region: b.region, Endpoint: b.endpoint,
		LeaseResource: req.Requirement}, "", nil
}
