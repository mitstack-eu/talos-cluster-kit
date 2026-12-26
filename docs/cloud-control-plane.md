# How a block drives the Cloud control plane

This page is for a block author who builds a cluster's control plane on Hetzner
Cloud with the `controlplane` package. It covers the call order, what a call
waits on, the refusals, and how a cluster that never reported is built again.
Back to [the README](../README.md).

The Cloud control plane is one or three Talos nodes, which run Kubernetes
itself, and a gateway beside each. A gateway is the Cloud server that gives a
location's nodes their only route out and serves their images. The nodes boot
from the cluster's own snapshot, a disk image that a short-lived builder server
writes. That snapshot holds every key of the cluster.

## What one call does

The platform gives each call to a block two minutes, and a control plane takes
longer to build. So `controlplane.Plane` keeps no state. Every resource carries
the labels `mitstack.dev/block`, `mitstack.dev/subscription` and
`mitstack.dev/role`, and each call reads them back and makes the one change
still missing.

```go
calls := controlplane.Calls{HTTP: cloud.HTTPClient(), PollBackoff: cloud.PollBackoff} // from block-kit's capabilities/hetzner/cloud
plane := controlplane.Plane{
	API:          controlplane.NewAPI(token, "my-cluster-block", calls), // the name goes into the user agent
	Block:        "my-cluster-block",
	Subscription: "sub_0123456789ab",
	AppName:      "shop",
	Size:         3,                         // 1 or 3; 0 builds 3
	ServerTypes:  []string{"cx33", "cpx32"}, // in order of preference
	RepoURL:      "https://github.com/acme/shop-cluster",
	Installed:    install, // receives the cluster's keys and the gateway CA once
	GatewayCA:    kept,    // the CA the block kept from Installed
	ReadReport:   readReport,
	ReadGateway:  readGateway,
	Guard:        guard, // block-kit's redundancy guard
	Notify:       emitEvent,
}
st, err := plane.Read(ctx)
```

This example leaves out fields that a cluster needs before it can report:
`Boundary`, `PlatformURL` and `ReportProofScript`. `ReadEnrolment` is optional: it
lets the plane [build a cluster that never reported
again](#a-cluster-that-never-reported-is-built-again). An upgrade also sets
`Upgrading`, and names the nodes to replace in `ReplaceNodes` with the cluster
repository in `Removals`. The doc comments on `Plane` in `controlplane/plane.go`
describe every field. A call then runs in this order:

1. `plane.Refusal(st)` returns a `*Refusal` with a `Class` and a `Message` when
   no retry can help. Answer it as your framework's refusal, before any change.
2. `plane.EnsureNetwork(ctx, st)` returns the network, and creates it first when
   none exists.
3. `plane.NextStep(ctx, st, network)` returns the next change with a name. Run
   it with `Step.Take`. When it returns no change, answer that the cluster is
   still converging, and the platform calls again.

`Problems` names what is wrong with a plane that stands, and `Unhealthy` names
a failure with a cause. `Outputs` gives the private API endpoint and the
ingress addresses. `Delete` removes everything the labels find, so the
cluster's keys and the data on its servers are gone after it.

`Installed` runs once, inside the change that creates the gateway and the
builder. That is the only moment the keys exist outside the snapshot, so a
block that adds workers renders them there. When `Installed` returns an error,
the plane deletes the gateways and builders it just made, and a later call
starts the install again.

## The order a cluster is built in

The picture shows who waits on whom while the cluster is built, and where a
failed build ends.

```mermaid
sequenceDiagram
    participant M as mitstack
    participant B as Block's operator
    participant H as Hetzner Cloud API
    participant G as Gateway
    participant I as Builder
    participant X as Image registries
    participant N as Nodes
    M->>B: subscribe, again until<br/>the cluster reports
    B->>H: create and start<br/>gateways and builders
    G->>X: copy every image into its mirror
    I->>X: pull Talos's image tool,<br/>through the gateway
    I->>I: build the disk image
    I->>G: ask for the mirror<br/>every 10 seconds
    alt the gateway could not copy an image
        G->>G: power off
        B->>H: delete the builder
        B-->>M: refuse with<br/>gateway-mirror-failed
    else the builder still runs after 60 minutes
        B->>H: delete the builder
        B-->>M: refuse with<br/>image-build-failed
    else the mirror is complete
        I->>I: write the disk,<br/>power off
        B->>H: snapshot the disk,<br/>then delete the builder
        B->>H: create the nodes<br/>from the snapshot
        N->>G: pull images and manifests
        G->>N: find the first node and start etcd on it
        N->>M: enrol, then send node reports
        B->>M: read the newest report
    end
```

A node pulls its kubelet image from the mirror once, with no public fallback.
Talos reboots a node that found no image only after about 70 minutes, so the
nodes are created after the mirror is complete.

The builder must finish within `BuildDeadline`, 60 minutes from its creation.
Past it the plane deletes the builder and refuses. A gateway that powers itself
off before the builder finished could not fill its mirror. The plane then
deletes the builder and refuses with `gateway-mirror-failed`.

Every install also builds a worker image, without any of the cluster's CA keys,
so later Cloud workers need no build of their own.

## How many nodes, and on which servers

| `Size` | Nodes and gateways | After losing a node |
|---|---|---|
| 1 | One node and one gateway, both in `fsn1` | The cluster stops until a replacement serves |
| 3 | One node and one gateway in each of `fsn1`, `nbg1` and `hel1` | etcd, the store Kubernetes keeps its state in, still has two of three members and goes on serving |

The network records the size at creation in `mitstack.dev/control-plane-size`,
and the size never changes afterwards. A plane that hosts the platform,
mitstack's own control plane, needs three nodes.

Each server takes the first type in your list that Hetzner can order in its
location when the server is created. A node also needs a disk at least as large
as the snapshot, which is as large as the builder's disk. When `cx33` is sold
out and the builder runs on `cx43`, no node of that cluster fits a `cx33`. A
running server keeps its type.

## What a call waits on

Hetzner locks a server while an action such as `start_server` runs on it. The
plane sends a busy server no new action, and reads the server again before it
acts, because the server may have changed since it was listed. `Problems` names
the server and what it is doing.

- A build waits only until `BuildDeadline`. A builder that already finished is
  kept, since it holds the keys until its snapshot exists.
- A gateway that was powered back on is judged down after `gateway.Deadline`,
  77 minutes. [The gateways page](gateways.md) says what follows.
- No other wait has a deadline. It lasts until Hetzner ends the action.

A test double for `controlplane.API` must implement `RunningAction` and
`GetServer`, which these checks call.

## Which public addresses the load balancers hold

The ingress load balancer takes traffic from the internet. The API load
balancer has its public interface off and serves the private network only, yet
Hetzner still assigns it a public IPv4 address. `LoadBalancer.PublicIPv4` is
empty while the interface is off, and `AssignedPublicIPv4` always holds the
assigned address. Report the second one when you list every public address of a
cluster. Hetzner's
[API reference](https://docs.hetzner.cloud/reference/cloud#tag/load-balancer-actions)
says that a load balancer with its public interface off cannot be reached from
the internet through that address. The kit has no test that tries it.

## The refusals and what to do

| Class | When | Remedy |
|---|---|---|
| `invalid-param` | The size is neither 1 nor 3 | Ask for 1 or 3 |
| `control-plane-size-fixed` | The size differs from the one the network records | Leave the size as it was subscribed |
| `restore-drill-missing` | One node is asked for a cluster that hosts the platform | Run three nodes, since one server alone would hold the platform's secrets |
| `ambiguous-cluster` | Two resources carry one role, such as two gateways in one place | Delete the extra ones in the Hetzner project and retry |
| `network-gone` | Servers carry the labels, and no network does | Unsubscribe and subscribe again |
| `cluster-secrets-lost` | A gateway exists, but neither the builder nor the snapshot does | Unsubscribe and subscribe again, since the keys are gone |
| `server-unavailable` | Hetzner can order no listed type there, or none with a large enough disk | Retry once Hetzner sells one, or list more types |
| `server-limit-reached` | The Hetzner project is at its server limit | Delete a server or ask Hetzner for a higher limit |
| `image-build-failed`, `worker-image-build-failed` | A builder ran past its deadline | Read the message, which names where the build last moved |
| `gateway-mirror-failed` | The gateway could not fill its mirror | Read the failed stage on the gateway's console, then unsubscribe and subscribe again |

[The gateways page](gateways.md#the-refusals-and-what-to-do) lists the gateways'
own refusals.

## A cluster that never reported is built again

A node report is what a cluster posts to the platform every five minutes about
its own state. An enrolment is the one exchange before it, in which the cluster
spends a one-time token to register with the platform. Every change to a running
node waits on a report, so a cluster that never sent one cannot take a new
release. The plane builds such a cluster
again: it deletes its Cloud workers, nodes and gateways, then installs from the
current release with new keys. **Everything stored on those servers is lost.**
The network, the firewall and the load balancers stay.

The plane does this only when all of these hold:

- The block passes both `ReadReport` and `ReadEnrolment`, and the platform holds
  neither a report nor an enrolment for the cluster. A read that fails, fails
  the call and deletes nothing.
- The plane names no `WorkerAddresses`, so no dedicated server is a worker.
- The newest node is at least `EnrolmentGrace` old, which is 2 hours and 15
  minutes.
- At least one node was built from another release, or carries no release label.

A block for a cluster that hosts the platform must pass no `ReadEnrolment`,
since a rebuild would lose the platform's own state.

The network label `mitstack.dev/reinstall` marks a rebuild under way, so an
interrupted one carries on. When a report or an enrolment arrives halfway, the
plane stops, keeps the servers left and says so in an event. The deleted nodes'
etcd members stay registered then. With one of three nodes deleted the cluster
still serves, and with two deleted it stops. The rebuild asks no redundancy
guard, because that guard judges by node reports and there are none.

The code is in `controlplane/plane.go`, `converge.go`, `install.go`,
`observe.go`, `size.go`, `busy.go` and `reinstall.go`. Tests can run against the
fake in `controlplane/cloudtest`.
