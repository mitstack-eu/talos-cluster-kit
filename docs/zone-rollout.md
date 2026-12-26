# How running nodes take a new release

This page is for a block author who rolls a kit release out to running nodes, and
for whoever has to find out why a rollout stopped. It covers the order, the
checks between zones, the refusals and what the rollout Job does on one node.
Back to [the README](../README.md).

A release is one published version of this kit, named by the digest of its tools
image. A zone is a Hetzner location, such as `fsn1`. The rollout changes one
zone at a time and one node at a time within it. For each node it applies the
[configuration the release renders](node-configuration.md) without a reboot, and
upgrades Talos when the release pins another patch, which does reboot the node.

## The path of one zone

The picture shows the loop that must close before the next zone may start: the
block learns what the Job did only from the report the cluster sends to mitstack.

```mermaid
flowchart TD
    Argo -->|starts| Job[Rollout Job]
    Report[Node report] -->|checks| Nodes
    Mitstack[mitstack] -->|asks to upgrade| Block["Block's operator"]
    Report -->|reports to| Mitstack
    Argo -->|posts each sync's outcome to| Mitstack
    Argo[Argo CD] -->|reads| Repo
    Block -->|commits one zone's Job to| Repo[("Cluster repository")]
    Job -->|changes one by one| Nodes[Nodes of the zone]
    Block -->|reads the newest report from| Mitstack
```

1. `noderollout.Job` renders the Job for one zone, and the block commits it at
   `noderollout.Path` in the cluster repository. It does so only once all of the
   [release's component files](component-releases.md) are in the repository, and no
   node is being created or replaced. Argo CD, which keeps a repository's files
   applied to the cluster, starts it.
2. The block keeps that file until every node of the zone runs the release's
   configuration, Kubernetes and Talos.
3. The block reads the gate, a set of checks on the newest node report. When it
   passes, one commit removes this zone's file and adds the next zone's.

The order is `fsn1`, `nbg1`, `hel1`, then any other zone by name. Because the
block holds one file at a time, two zones never change together. While the gate
fails, the cluster's status names the zone and the failed check, and each later
call reads the gate again.

## The gate between two zones

`Baseline.Gate` compares the newest report with what served when the zone
started. The Job records that in its own annotations. The gate passes when all
of these hold:

- Every etcd member reads healthy, and none that was there has gone.
- On a cluster that runs OpenBao, the platform's secret store, every member
  reads unsealed and none has gone.
- Every kit component's Argo CD Application reads Healthy and Synced.
- Every Application that was Healthy when the zone started still is. One that
  was already Degraded holds nothing back.

A report that lists no member of a set fails the gate, since a set judged by no
member would always pass. On a cluster without OpenBao, set `WithoutOpenBao` on
both the `Rollout` and the `Baseline` read back from the committed file.
`rollout.Release.RunsOpenBao` tells you which case you have.

`Job` returns `noderollout.ErrGateCannotPass` when the gate already fails before
the zone starts. Treat that as a wait: no node has changed.

## What the block refuses before any node changes

| Class | When | What to do |
|---|---|---|
| `kubernetes-minor-jump` | The release pins another Kubernetes minor release than a node runs | Take no such release. The rollout moves patch releases only |
| `talos-minor-jump` | The release pins another Talos minor release than a node runs | The same |
| `istio-minor-jump` | The release's Istio is more than one minor release away from the oldest one running | Take the kit release the message names first |
| `redundancy-below-minimum` | An etcd member has not read serving since the Update began | Repair the member. The next report starts the next try |

An Update is the step that moves a running cluster to a newer kit release. A kit
release that pins an earlier patch moves every node back to that patch.

The block waits, without a refusal, in these cases:

- The newest report was made before the cluster's newest server was created, since
  it cannot list that server's node.
- A node of any zone does not read Ready in the newest report. No zone starts.
- The report gives no zone, Talos release or kubelet release for a node the
  block built. Any other node without a zone label is left out, so no rollout
  ever changes it.
- The release changes Istio, and the report is older than the newest server or
  lists none of the Istio images. The block then commits nothing of the release.

A release that changes Istio is committed in two parts, because Istio supports
no node agent newer than its control plane. The first commit carries everything
except the agents, so istiod, the control plane, goes first. The agents,
istio-cni and ztunnel, follow once a node report made after that commit shows
istiod's image on the release, and its Application on that commit, Synced,
Healthy and with a succeeded sync. Nobody has to send a second Update.

## What the Job does

The Job runs the kit's tools image in `mitstack-node`, with a Talos identity
that may read and change a node's configuration. Its script is
`noderollout/scripts/apply-machine-config.sh`.

1. It skips each node that already runs the release, so a repeated Update goes
   on where the last one stopped.
2. It renders every remaining node's configuration before it changes any. When
   one would need a reboot to take a setting, or a node runs on a platform the
   kit pins no Talos installer for, the Job fails at once without a retry.
3. It takes the control-plane nodes first. Before each node it waits until the
   disruption budgets allow one more pod down. Such a budget caps how many pods
   of an app may be down at once. It also waits until etcd reads healthy. When
   either does not happen in time, the Job stops before it touches that node,
   and the log names the budget or the etcd member.
4. It applies the configuration and waits until the node names the release.
5. For a Talos upgrade it drains the node, sets the annotation
   `mitstack.dev/upgrading-talos`, starts the upgrade, waits for the new version
   and uncordons the node.
6. It waits until the node reads Ready.

On a cluster whose [runners isolate CI jobs](runner-isolation-setup.md), a new
dedicated worker joins with a taint that keeps those jobs off it. The Job lifts
that taint only after one isolated test pod has completed on the node.

A budget that can never allow a disruption, such as one that keeps the only pod
of an app, is not waited on. The drain then stops the Job at that node, and the
log names the budget.

A worker built from a recent worker image names `worker-config:` and a
fingerprint in place of a release. When the fingerprint matches the release's,
the node counts as done.

| Limit | Value |
|---|---|
| Each call and each wait on a node, `NODE_WAIT_SECONDS` | 300 seconds |
| A Talos upgrade, and all budgets of one node together, `UPGRADE_WAIT_SECONDS` | 900 seconds |
| Retries after a failure | 3 |
| The whole Job | A deadline computed from the waits and the number of nodes |
| A finished Job | Deleted after a day |

## When the Job stops

The cluster's status reads unknown, names the nodes still behind and quotes the
end of the failed pod's log. Nodes it has not reached are unchanged. The Job
uncordons a node it had drained when the drain or the upgrade call fails, and a
later pod finishes a node that an earlier pod left while it rebooted.

On a cluster with one control-plane node, the Job runs on the node it upgrades.
The Kubernetes API is away until that node is back, and the next pod uncordons
it. A cordon that a person set stays, unless the node also needs a Talos
upgrade: the Job then uncordons it afterwards.

When a zone's Job completes and a node is still behind, the block runs the zone
again only once the gate passes against what the first Job recorded.

Never copy a configuration out of the Job. It holds the cluster's keys, so the
Job keeps it in memory, deletes it after use and never prints it.

## Settings a block passes

- `Plane.RollsOutMachineConfig` tells the plane that you roll releases out this
  way. A node's replacement then ends only once every node runs the release.
- `Plane.RolloutBlockers` and `pools.HoldsRollout` name the replacements a
  rollout must wait for.
- `Plane.WithWorkersOnRelease` reads a worker's fingerprint as the release.

The robot cluster module, `operator/robotcluster`, wires all of this. The code
is in `noderollout/noderollout.go` and `gate.go`, and in
`operator/robotcluster/zoneupgrade.go` and `rollout.go`.
