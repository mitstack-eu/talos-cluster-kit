package robotcluster

import (
	"context"
	"errors"
	"fmt"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/reqcache"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
)

const (
	refusedHarborRequest = "harbor-request"
	refusedHarborBucket  = "harbor-bucket-binding"
	// The outputs of Harbor's registry: the host it serves at, and the Secret its current pull account is written to.
	outputRegistryHost = "registryHost"
	outputPullSecret   = "pullSecret"
	// While a repository pushes, how its run logs in to the registry, where, and the project each repository pushes to.
	outputLoginMethod  = "loginMethod"
	outputLoginAddress = "loginAddress"
	outputPushPaths    = "pushPaths"
)

// HarborRequest switches Harbor on: the DNS name it serves at, the requirement whose binding, while bound, is the bucket
// it stores layers in, which its key Job also leases the bucket's key from, and the GitHub repositories that push to it.
type HarborRequest struct {
	Host, Requirement string
	Pushers           []components.HarborPusher
}

// harborFor is the Harbor Config.Harbor switches on for d, on the bucket its requirement binds or, while that requirement
// is unbound, on the cluster's own disks, refusing a Harbor the cluster cannot run.
func (k *Cluster) harborFor(d contract.Desired) (*components.HarborInputs, error) {
	if k.cfg.Harbor == nil {
		return nil, nil
	}
	req, err := k.cfg.Harbor(d)
	if req == nil || err != nil {
		return nil, err
	}
	if req.Requirement == "" {
		return nil, handler.Refuse(refusedHarborRequest, "the block switches Harbor on and names no requirement whose binding is its bucket")
	}
	if !HostsPlatform(d) {
		return nil, handler.Refuse(refusedHarborRequest, "the block switches Harbor on with its bucket bound by the %q requirement, "+
			"and Harbor runs behind the hosting set's ingress, so only a cluster that hosts the platform runs it", req.Requirement)
	}
	if err := errors.Join(components.CheckHarborHost(req.Host), components.CheckHarborPushers(req.Pushers)); err != nil {
		return nil, handler.Refuse(refusedHarborRequest, "the block switches Harbor on with its bucket bound by the %q requirement: %v",
			req.Requirement, err)
	}
	outputs, bound := d.Bindings[req.Requirement]
	if !bound {
		return &components.HarborInputs{Host: req.Host, Pushers: req.Pushers, Resource: k.cfg.Registry}, nil
	}
	b, err := readBucketOutputs(outputs)
	if err != nil {
		return nil, handler.Refuse(refusedHarborBucket, "the request binds the %q requirement, which Harbor cannot store its layers in: %v",
			req.Requirement, err)
	}
	return &components.HarborInputs{Host: req.Host, Bucket: b.bucket, Region: b.region, Endpoint: b.endpoint,
		LeaseResource: req.Requirement, Pushers: req.Pushers, Resource: k.cfg.Registry}, nil
}

// registryCreated reports Harbor's registry while the request runs Harbor and the block declares the registry.
func (k *Cluster) registryCreated(d contract.Desired) ([]contract.CreatedResource, error) {
	if k.cfg.Registry == "" {
		return nil, nil
	}
	in, err := k.harborFor(d)
	if in == nil || err != nil {
		return nil, err
	}
	return []contract.CreatedResource{{Name: k.cfg.Registry, Type: TypeContainerRegistry,
		Identity: map[string]string{"subscriptionId": d.SubscriptionID}}}, nil
}

// registryObserver reads Harbor's registry present while the cluster stands with Harbor's objects read back from
// Argo CD, and absent while the request runs no Harbor or the cluster is gone.
type registryObserver struct {
	k *Cluster
}

func (o registryObserver) ObserveResource(ctx context.Context, r contract.ResourceRef) (contract.Observation, error) {
	in, err := o.k.harborFor(r.Desired)
	switch {
	case err != nil:
		return operator.Unknown("Harbor's registry cannot be named: " + operator.RefusalDetail(err)), nil
	case in == nil:
		return contract.Observation{State: contract.Absent, StatusDetail: "the request switches Harbor off, so the cluster runs no registry"}, nil
	}
	cluster, err := o.k.clusterReading(ctx, r.Desired)
	if err != nil {
		return contract.Observation{}, err
	}
	switch cluster.State {
	case contract.Absent:
		return contract.Observation{State: contract.Absent, StatusDetail: "the cluster Harbor runs on is absent: " + cluster.StatusDetail}, nil
	case contract.Unknown:
		return operator.Unknown("Harbor's objects are not read as standing, since the cluster reads unknown: " + cluster.StatusDetail), nil
	}
	outputs, err := registryOutputs(in)
	if err != nil {
		return contract.Observation{}, err
	}
	return contract.Observation{State: contract.Present, Outputs: outputs,
		StatusDetail: "Harbor serves at " + in.Host + ", and Argo CD holds its objects as the cluster's release states them"}, nil
}

// registryOutputs are the outputs of Harbor's registry, with how, where and to which project a run pushes only while a
// repository is listed.
func registryOutputs(in *components.HarborInputs) (map[string]string, error) {
	outputs := map[string]string{outputRegistryHost: in.Host, outputPullSecret: components.HarborPullSecret}
	if len(in.Pushers) == 0 {
		return outputs, nil
	}
	pushPaths, err := in.PushPaths()
	if err != nil {
		return nil, fmt.Errorf("the project each repository on Harbor %s pushes to cannot be written: %w", in.Host, err)
	}
	outputs[outputLoginMethod], outputs[outputLoginAddress] = components.HarborLoginMethod, in.LoginAddress()
	outputs[outputPushPaths] = pushPaths
	return outputs, nil
}

type clusterReadingKey struct{ subscription string }

// clusterReading is the cluster's observe, read once in a call that holds one view, so Harbor's registry shares it.
func (k *Cluster) clusterReading(ctx context.Context, d contract.Desired) (contract.Observation, error) {
	return reqcache.Viewed(ctx, clusterReadingKey{d.SubscriptionID}, func() (contract.Observation, error) {
		return k.observeCluster(ctx, d)
	})
}
