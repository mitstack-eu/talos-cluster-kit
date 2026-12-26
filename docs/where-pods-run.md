# Where pods run, and what survives a lost zone

This page is for a block author who chooses where a cluster's pods run, and for
anyone who asks why a pod waits or what stops when a node or a zone is lost. A
zone is a Hetzner location, such as `fsn1`. Back to [the README](../README.md).

## Keep apps off the control plane

`Plane.AppsOnWorkers` decides where an app's pods may run. When it is off, every
node takes them. When it is on, the control-plane nodes keep Talos's
`NoSchedule` taint, a mark that keeps off every pod that does not tolerate it.

These run on the control plane all the same:

- Cilium, ztunnel and the log collector, which run on every node.
- The kit's own Jobs that read etcd or a node's Talos API, such as the node
  report, the rollout Job and the zone labeller.
- On a cluster that hosts the platform, OpenBao and its volumes.
- istiod, Argo CD's application controller and the CloudNativePG operator when
  the cluster runs CI jobs in isolation. Each may read every Secret, and no job
  runs on the control plane.

istiod and Argo CD may also run there while a new cluster has no other node. A
cluster whose autoscaler orders all its workers keeps that right for good. On
any other cluster the first release applied after a worker joins takes it away.
A running pod stays where it is until it next restarts.

**Every other pod waits as Pending until a worker joins.** On a cluster that
hosts the platform that holds OpenBao up too, because its certificate comes from
cert-manager, which runs on workers.

A cordon marks a node so that no new pod lands on it. The kit's control-plane
Jobs tolerate a cordon, also one that a person sets. Without that, a cluster
with one control-plane node could never report again after a drain, and the
rollout that lifts the cordon waits for a report.

## How a node gets its zone

Every node carries `topology.kubernetes.io/zone`, its location, and
`topology.kubernetes.io/region`, which is `eu-central`.

- **A dedicated worker** takes both from its configuration. Fill
  `nodeconfig.Node.Labels` with `controlplane.TopologyLabels`.
- **A Cloud node** takes both from the topology labeller, a CronJob in
  `kube-system` that runs every five minutes, since all Cloud nodes boot one
  image.

A Cloud control-plane node, a worker that the autoscaler orders and a node with
a zone of its own join with the taint `mitstack.dev/unlabelled`. It keeps
workloads off until the node has its zone, because a pod that spreads by zone
counts only the nodes that carry one. The labeller lifts it once every node it
names has joined. So the workloads of a new cluster can start up to five minutes
late, and one node that never joins keeps the taint on all the others.

The labeller also marks the extra members of a scaling pool with
`mitstack.dev/burst=true` and evicts the pods that must not run there. When a
disruption budget holds a pod, the run fails, names the budget and tries again
five minutes later. The cluster then reads `robotcluster.CauseLabellerFailed`.

The labeller may patch every Node object, which reaches further than labels and
taints. Only a pod with its service account in `kube-system` holds that right.

## Which parts run more than once

When the nodes a controller may use span at least two zones, `Plane.Release`
runs it in several, each with a disruption budget of one:

| Part | Instances |
|---|---|
| Kyverno's admission controller | 3 |
| Kyverno's other controllers, Argo CD's server, repo server and ApplicationSet controller | 2 each |
| Cilium's operator, the CloudNativePG operator, the kubelet certificate approver | 2 each |
| cert-manager, trust-manager, External Secrets, the Barman Cloud plugin, on a cluster that hosts the platform | 2 each |
| istiod | 2 when at least two nodes may take it, one to a node. Each asks for 500m of CPU and 2048Mi of memory |
| CoreDNS | One in each location of the control plane, when there are at least two |

Which nodes count toward the zones:

- A control-plane node counts only while apps may run on it. The kubelet
  certificate approver and Cilium's operator always count the control plane, and
  so does the CloudNativePG operator on a cluster that isolates CI jobs.
- A pool worker counts while its server runs, unless it is a burst member. With
  the autoscaler on, the members of the pool's minimum count, by the location
  the pool gives each.
- A dedicated worker does not count, because the plane does not know its
  location. A cluster whose only workers are dedicated therefore keeps one
  instance of the controllers that run on workers. Such a worker does count for
  istiod.

A changed set of locations reaches the instances with the next release. While
the autoscaler cannot order a worker in one of them, the second instance there
waits as Pending.

With two zones, a lost instance waits as Pending until its zone returns. The
budget then holds a drain of the last instance's node, so a worker's replacement
there ends in `worker-drain-failed`. With three zones the lost instance starts
again in the third.

These parts keep one instance:

| Part | When its node is lost |
|---|---|
| Argo CD's application controller, Harbor's Redis | They stay away until the node answers again. What runs goes on running, and no new commit is applied |
| Argo CD's Redis and notifications, Sealed Secrets, the local path provisioner, the Collector's cluster instance, the mesh probe's target, the runner controller, the autoscaler | They start on another node after about six minutes |

## CoreDNS belongs to the release

Talos creates CoreDNS once, with two replicas. The first release a block commits
takes that Deployment over, runs one replica in each location and pins the image
by digest. At least two replicas answer during the change. On a control plane in
one location the kit leaves Talos's Deployment as it is.

**No release may drop the `coredns` component from a cluster that carries it.**
Argo CD would delete the Deployment, Talos would not create it again, and the
cluster would have no DNS.

While a location is down, its replica waits as Pending and the others answer.
Argo CD then reads `component-coredns` as Progressing, or as Degraded after ten
minutes when a release changed CoreDNS meanwhile. It recovers once a node of
that location is Ready.

The code is in `controlplane/release.go`, `controlplane/topology.go`,
`components/zones.go`, `istiod.go` and `coredns.go`, and in the `topology`
package.
