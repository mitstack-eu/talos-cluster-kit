# Replacing a node or a Cloud worker

This page is for the author of a block, a capability a person adds to their
stack on mitstack, that uses the kit to run a cluster. It says how an upgrade
replaces one control-plane node or one Cloud worker, what the block has to
pass, and what the person is told when a replacement stops.

A node normally keeps its server and server type for life. It gets a new
server only when an upgrade names it. The kit records each named replacement on
a label of the cluster's Hetzner network, so a later call carries on where the
last one stopped.

**A workload that holds the only instance of its data on a worker's own disk loses
that data when the worker is replaced or removed. The kit takes no snapshot of
those volumes.** Make a backup before you name such a worker. The drain also deletes
what a pod keeps in an `emptyDir` volume, and it deletes a pod that no controller
owns, which nothing then makes again.

## What the block passes

Both replacements need the same three fields on `controlplane.Plane`, on every
call and not only on the upgrade:

- `Removals` reads and writes the removal files in the cluster's Git
  repository. `Held` lists every path there for which `etcd.IsRemovalPath` or
  `pools.IsRemovalPath` is true. `Commit` writes a file, or takes it out when the
  content is nil.
- `ReadReport` reads the newest [node report](node-report.md).
- `Guard` judges whether enough members stay up. The package `redundant` makes
  one.

To replace a node, put its location in `Plane.ReplaceNodes` on the upgrade
call. To replace workers, name them by their member key, which is the location
and a number such as `fsn1-1`. The server's label `mitstack.dev/member` holds
the key.

```go
plane.ReplaceNodes = []string{"fsn1"}
plane.Records = []controlplane.Record{pools.ReplaceWorkers(p.Cloud, []string{"fsn1-1"})}
```

Once `Plane.NextStep` has no step left, ask `pools.ReplaceStep(ctx, plane,
p.Cloud)` for the worker's next step and run it. When it returns false without
an error, the replacement waits, and the block answers that it is still
converging. `pools.ReplacementProblems` gives one sentence for each recorded
replacement, which the block adds to the problems it reports. While a
replacement is recorded, `pools.PlanCloud` plans no other change.

## Refusals before anything changes

| Class | Cause | Remedy |
|---|---|---|
| `node-replacement-unknown` | The location does not run exactly one node | Name a location the message lists |
| `worker-replacement-unknown` | The pool has no member with that key | Name a key the message lists |
| `worker-removal-under-way` | The pool's scaling is already removing that worker | Upgrade again once the removal ends |
| `server-unavailable` | Hetzner sells no listed control-plane type there whose disk holds the snapshot | Upgrade again when a type is in stock |
| `no-server-type-available` | The same, for the pool's worker types in the worker's own location | Add a type that is sold there, or wait for stock. Another location does not help, since the new worker stays where the old one was |
| `worker-image-missing` | The cluster has no worker image to boot from | Wait until the image is available |
| `node-removal-unwritable`, `worker-removal-unwritable` | The block passes no `Removals` | Correct the block |
| `node-replacement-unjudged`, `worker-replacement-unjudged` | The block passes no `ReadReport` or no `Guard`, or the newest report does not say how Argo CD's Jobs ended | Correct the block, or upgrade again once a report carries it |

## How a control-plane node is replaced

The kit replaces one node at a time, in the order `fsn1`, `nbg1`, `hel1`, and
only after the upgrade of the gateways has ended.

1. It labels the server as leaving.
2. It asks the guard whether etcd keeps its majority and OpenBao, the secret
   store, keeps enough members without this node. It also checks that a new
   server can be ordered.
3. It powers the node off.
4. It asks the guard again with the node off. It then commits
   `cluster/mitstack-etcd-remove-<hostname>.yaml`, a Job that Argo CD runs
   to remove the etcd member and the Node object.
5. When a node report lists neither of them, it takes that file out again.
6. It deletes the server and creates a new one from the snapshot, on the first
   listed type that can be ordered.
7. When a report reads the new etcd member healthy and the node Ready, it takes
   the record off the network and starts on the next node. A block that sets
   `Plane.RollsOutMachineConfig` also waits until every node runs the release's
   configuration.

A refusal at step 2 ends the replacement with the node untouched. The classes
are `redundancy-below-minimum`, `server-unavailable` and
`node-replacement-unjudged`. Solve the cause and start a new upgrade.

A refusal at step 4 powers the node back on and withdraws the replacement, as
long as the report still lists the node's etcd member. No test on a real cluster
has shown that such a node serves again, so check its health. When the member is
already gone, the call refuses with `redundancy-below-minimum` and the node stays
off. Repair the member that the message names, and the next call goes on.

If the removal Job fails and the etcd member is still there, the node is powered
on again and the call fails with `node-removal-failed`. If the member is
already gone, the node stays off and the kit writes the Job again until it
succeeds. The kit sets no time limit on a removal that Argo CD never applies.
`Plane.Problems` then names what it waits for.

## How a Cloud worker is replaced

The kit replaces one worker at a time in the order of the keys. A worker waits
for a gateway upgrade or a node replacement that is under way.

1. **Check the others.** Every other worker must be Ready, and OpenBao must
   keep its majority. Otherwise the kit takes the record off and refuses with
   `redundancy-below-minimum`, and the worker stays untouched. It does the same
   with `no-server-type-available` when no listed type can be ordered, and with
   `worker-replacement-unjudged`.
2. **Drain.** The Job in `cluster/mitstack-drain-<key>.yaml` moves the pods
   away and respects their disruption budgets.
3. **Power off.** A worker that is not Ready, or that no report lists, is
   powered off without a drain.
4. **Remove the node.** The Job in `cluster/mitstack-remove-node-<key>.yaml`
   deletes the claims on the worker's local volumes, then the Node object. When
   the Job fails, the kit writes it again, without a limit. The event quotes why.
5. **Replace the server.** The old server is deleted. The new one keeps the
   location, the key and the name. It keeps the server type while the pool lists
   it and Hetzner sells it, and otherwise takes the first type that can be
   ordered.
6. **Finish.** The replacement ends when a report reads the new node Ready.

Both Jobs are deleted from the cluster a day after they finish.

### When the drain does not finish

One attempt takes at most 10 minutes, and the Job makes six, so a disruption
budget gets about an hour. The Job's message names the pod and the
budget that hold it back, such as `drain: pod shop/web-0 waits on a disruption
budget in namespace shop`. After the last attempt the worker takes pods again,
and the call fails with `worker-drain-failed`. Give the workload room to move
and start a new upgrade.

### What happens to data on the worker's disk

Step 4 releases each claim on a volume that exists only on this worker, and
deletes the pods that mount it. The workload then makes a new claim on another
worker. A PostgreSQL cluster of the CloudNativePG operator fills the new volume
from its primary. A workload with no other instance of the data starts empty.
