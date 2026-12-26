# How operators on a cluster reach the outside

This page is for whoever runs an operator, the web service that mitstack calls to
do a block's work, on a cluster that [hosts the platform](hosting-the-platform.md),
and for whoever finds one of its calls refused. Back to [the README](../README.md).

The egress guard is a proxy, and the only way out of the namespace an operator
runs in. The operator asks it to open a connection to a host. The guard does so
only when that host is on the block's reach set, the list of exact host names and
ports the platform allows that block's operator.

## Send an operator's calls through the guard

Three things put an operator behind the guard:

1. Its namespace carries the guard-only label, which block-kit's
   `helpers/egressnames` package names. Its pods can then look up and call the
   guard, and nothing else.
2. Its service account carries that package's label with the block's id.
3. The operator has two settings, below.

| Setting | Value |
|---|---|
| `MITSTACK_EGRESS_GUARD` | The guard's address, `mitstack-egress-guard.mitstack-egress.svc.cluster.local:4750`. A cluster gives it as the output `egressGuardAddress` |
| `MITSTACK_EGRESS_TOKEN_FILE` | The file that holds the operator's token for the guard |

An operator started with this kit's `operator.Main` then starts a small local
forwarder before it makes any call, and stops with an error when the forwarder
cannot start. Without `MITSTACK_EGRESS_GUARD` it calls out directly. block-kit's
[guide to its helpers](https://github.com/mitstack-eu/block-kit/blob/main/docs/helpers.md)
describes the forwarder.

## What the guard always refuses

Whatever the reach set names, the guard opens no connection to:

- the pod range `10.244.0.0/16`
- the service range `10.96.0.0/12`
- the cluster's network `10.0.0.0/16`, and the control-plane address
  `10.0.0.3`
- any address of any node, public ones included

The public addresses of the ingress load balancer and of the gateways are not on
this list.

## How the guard learns a new reach set

The Deployment `mitstack-egress-policy` in `mitstack-node` keeps the guard up to
date. It renews the guard's own token, rewrites the list of refused addresses from
the nodes, and asks the platform for the newest reach set. For each new set it
applies a network policy that names every host exactly. A host that leaves the set
leaves the policy.

When a step fails, the guard keeps its last policy, list and token, so a failure
never opens a way out. An answer that names a pattern, an address or port 22 is
refused whole. A changed list of refused addresses restarts the guard's pods.

## When a call is refused

The alert `EgressGuardRefusingTunnels` fires when the guard refuses more than 20
connections for one reason within five minutes. It names the cluster and the
reason. It needs [telemetry](telemetry.md) switched on.

Two instances of the guard run, on different nodes where the cluster allows it,
and never on a [burst member](cloud-pool-scaling.md#steady-and-burst-members), a
worker that leaves when it is idle. They wait to start until `mitstack-egress-policy` has written their settings.

## Change the guard's version

The guard's image stands in `components/hosting/egress-guard.yaml`, as a block-kit
release and its digest. Every module of the kit that imports block-kit's
`helpers/egressnames` must require the same release. Those are `cmd/egress-report`,
`cmd/scratch-cluster`, `operator` and `operator/robotcluster`. A test fails when one
differs, so change all of them in one pull request.

Every hosting cluster checks the guard's signature. The kit adds its signer to
[the list of signers](image-signatures.md), where it takes one of the eight places.
