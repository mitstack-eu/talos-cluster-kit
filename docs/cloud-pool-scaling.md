# Node pools and how a Cloud pool grows and shrinks

This page is for the author of a block that gives a cluster worker nodes. It
lists the pool settings and their limits, and says how the block grows and
shrinks a pool of Hetzner Cloud servers from what the cluster reports.

A cluster can have two pools. The dedicated pool lists Robot servers, which are
physical machines rented from Hetzner. The Cloud pool holds virtual servers
between a minimum and a maximum.

A block can also leave the scaling to the Kubernetes cluster autoscaler, which
runs inside the cluster and reacts within seconds. [The cluster
autoscaler](cluster-autoscaler.md) describes that choice. Everything
below under "How the block decides" then stops.

## The settings

`pools.Parse` reads these inputs and reports every mistake in one error. A
pool with no input stays empty.

| Input | Value | Refused when |
|---|---|---|
| `dedicatedPool` | A JSON list of entries with `serverNumber` and `robotAccount` | A field is missing, the number is not a server number, or a server is listed twice |
| `cloudPoolServerTypes` | Server types, separated by commas, best first | It is empty, or a type is not in `controlplane.ServerTypes` or is listed twice |
| `cloudPoolLocations` | Locations out of `fsn1`, `nbg1` and `hel1` | It is empty, or a location is unknown or listed twice |
| `cloudPoolMin` | The number of servers the pool always keeps, 0 or more | It is missing or negative |
| `cloudPoolMax` | The most servers the pool may hold | It is missing or below the minimum |
| `cloudPoolIdleMinutes` | Minutes a server may stand idle, from 1 to 120 | It is missing while the minimum is below the maximum, or outside that range |

There are no defaults. As soon as one `cloudPool` input is set, the server
types, locations, minimum and maximum are all needed. A pool whose minimum
equals its maximum has a set size and never scales.

The limit of 120 minutes exists because mitstack keeps about four hours of node
reports, and the idle time is measured from them.

`pools.CheckSteadyHome` refuses with `cloud-pool-no-steady-home` when the
minimum is 0, apps run on workers and no worker exists outside the pool.
The kit's own components would then have no lasting place to run. Raise
`cloudPoolMin`.

## Steady and burst members

The servers up to the minimum are steady members. The kit's own components run
there, and scaling never removes them. Every server above the minimum is a
burst member and carries the label `mitstack.dev/burst=true`. The kit's
components stay off it, so it can leave without moving them. When the minimum
changes, `pools.Reclassify` returns the members whose label has to change.

## How the block decides

Take these steps on each call that converges the cluster:

1. If `pools.ChangeUnderWay` says a worker is being replaced or removed, run
   `pools.ReplaceStep` and leave the pool alone.
2. Otherwise call `scaling.Decide` with the pool, its members, the node reports
   and `pools.Holds(ctx, plane, pool)`.
3. If the decision names a member to `Remove`, record it with
   `pools.RemoveWorker`.
4. Otherwise set the pool's maximum to the decision's `Want`, call
   `pools.PlanCloud` and apply the plan with `CloudPlan.Apply`.

`Apply` creates, labels and deletes servers. It drains none. A plan also names
members that no longer fit the pool, because the maximum went down or their type
or location left the list. They leave one at a time, and your block has to act
on these fields:

| Field | What your block does |
|---|---|
| `Drain` | Drain each worker it names yourself |
| `Held` | Report why a member may not be drained yet |
| `Delete` | Nothing: `Apply` deletes these servers. **They are the members for which your `drained` function returned true, so a wrong answer deletes a server that still holds data** |

### When the pool grows

The pool adds one burst member for each waiting pod that a burst member could
take, up to the maximum. It adds no more until a report has read every
member Ready. A new server goes to the location with the fewest members. A
server for a waiting pod gets the smallest listed type that holds the pod, and any
other server gets the first listed type. Either type must be on sale in that
location, with a disk that holds the worker image. Otherwise the plan fails with
`no-server-type-available`.

A pod counts only when one of the listed types has room for it. The room comes
from what the running nodes of that type report. For a type with no running node it is
Hetzner's published size less what the kubelet keeps for itself. That estimate
can be slightly high, so the first server of a new type can turn out too small.

**Known gap:** the decision looks only at a pod's node selector, node affinity,
CPU and memory. A pod that waits for another reason, such as temporary disk
space, makes the pool grow by one worker at a time up to the maximum without
helping the pod.

### When the pool shrinks

A burst member leaves when no pod waits, every member is Ready, and the member
has run only the cluster's own pods for the whole idle window. One member leaves
at a time, the newest in the location with the most members. If a report in the
window cannot be read, that time does not count as idle. If the newest
report cannot be read, the decision fails and the pool stays as it is.

The removal follows the steps of [a worker's
replacement](node-replacement.md#how-a-cloud-worker-is-replaced), without a new
server at the end. The drain first checks the worker once more. The worker is kept
when a pod of an app has landed there, when the guard refuses, or when the drain
fails its last attempt. An event says why, and the worker can be chosen again only
after a whole new idle window.

An upgrade that names a worker under removal is refused. The robot cluster module
never shrinks a pool because its inputs changed. When a lower maximum, or a type or
location taken off the list, would remove a worker, it refuses the change with
`cloud-pool-drain-missing` and names how many workers to keep.

## What a person sees when the pool cannot grow

| Cause | Remedy |
|---|---|
| `scaling.CauseAtMaximum`: pods wait and the pool holds its maximum | Raise `cloudPoolMax`, or lower what the pods ask for. At the maximum the pool does not check whether any listed type has room for the pod, so compare the two before you raise it |
| `scaling.CauseNoTypeHolds`: no listed type has room for the pod | Lower the pod's request, or add a larger type to `cloudPoolServerTypes` |
| `robotcluster.CauseHeldForSteady`: the pods' own placement rules keep them off every burst member | Raise `cloudPoolMin`, so that a steady member takes them |
