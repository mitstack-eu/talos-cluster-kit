# How a cluster is saved and restored

This page is for a block author whose clusters must survive the loss of every
control-plane node, and for whoever restores one. It covers the hourly snapshots,
the restore, and the repair after one lost node. Back to [the README](../README.md).

Two stores hold what a cluster cannot make again. etcd holds every Kubernetes
object. OpenBao holds the secrets, on a cluster that
[hosts the platform](hosting-the-platform.md). An app's own data in
[a volume](storage.md) is in neither.

## Switch snapshots on

```go
plane.Snapshots = components.SnapshotTarget{
	Bucket:        "cluster-backups",
	Region:        "nl-ams",
	Endpoint:      "https://s3.storage.example.com",
	LeaseResource: "backup-bucket", // the requirement the bucket's key is leased from
}
```

Take the first three from the outputs of a bucket your block requires. **Without
this setting the cluster saves nothing.** The kit refuses a bucket or region name
that is not valid, an endpoint that is not `https://` and a host alone, and an
empty `LeaseResource`.

The [robot cluster module](operator-module.md) takes snapshots only on a cluster
that hosts the platform, into the bucket that its requirement
`scaleway.backup-bucket` is bound to. Without that binding, the cluster's health
says that it saves no etcd or OpenBao snapshot. A bucket whose outputs the Jobs
cannot use is refused with `backup-bucket-binding`. On any other cluster the module
ignores a bound bucket without a message.

## What is saved, and for how long

| CronJob in `mitstack-node` | What it saves | Where |
|---|---|---|
| `mitstack-etcd-snapshot` | etcd | `etcd/<subscription>/<time>.snapshot` |
| `mitstack-openbao-snapshot`, only with OpenBao | OpenBao | `openbao/<subscription>/<time>.snapshot` |

Both run once an hour. The time is in UTC, such as `20261201T150500Z`.

**After each successful save a Job deletes its own snapshots older than 90 days.**
In a bucket without versioning that is final. A bucket with versioning keeps each
deleted snapshot as a hidden version, so old secrets stay there until the bucket's own
rule removes them. The kit does not check whether versioning is on.

Each run leases the bucket's key for one hour and keeps it in memory, so no key
stands in the repository or in a Secret. It asks again every 15 seconds for ten
minutes when the platform does not answer.

## When a snapshot fails

The [node report](node-report.md) carries the last line of the failed Job:

| Message | What to check |
|---|---|
| `the platform answered 409 to the lease of …` | The bucket that the block's requirement is bound to |
| `the bucket answered 403 to PUT …: AccessDenied` | The rights of the leased key on that bucket |
| A login error from OpenBao | An OpenBao set up before kit v0.172.0 has no role for this Job until [the owner adds it](openbao.md#give-an-earlier-store-the-setup-role) |

The next hourly run starts afresh.

## Restore a cluster onto new servers

**The kit does not restore a cluster for you.** An install always starts etcd
empty: a service on the first gateway starts etcd on the first node that answers.
No call of the kit passes it a snapshot. What the kit gives you is the script that
can restore etcd. Its tests run against stand-in commands, not on a real cluster.

You need:

- the etcd snapshot
- the cluster's Talos keys. On a cluster that hosts the platform they are in
  `talos-secrets.asc`
- nodes built with those keys, on which etcd has not started yet
- a Talos admin file for them, which `Secrets.AdminTalosconfig` in the package
  `nodeconfig` makes

The script `etcd.BootstrapScript` is on every gateway as
`/usr/local/bin/mitstack-talos-bootstrap`. Run it before anything else starts etcd:

```bash
mitstack-talos-bootstrap --node 10.0.0.10 --talosconfig /run/talosconfig \
  --recover-from /run/etcd.snapshot \
  --keep shop-node-fsn1 --keep shop-node-nbg1 --keep shop-node-hel1
```

The script restores etcd, waits up to five minutes for the Kubernetes API, and then
**deletes every Node object that no `--keep` names**. Name each new node. Without
any `--keep` it refuses to restore. The old Node objects have to go, because Argo
CD's controller otherwise stays bound to a server that no longer exists. The script
deletes the Talos admin file it was given, whether it succeeds or not, so keep the
original elsewhere.

The kit has no script that restores an OpenBao snapshot. Such a snapshot opens only
with the original seal key. The robot cluster module commits that key, encrypted to
the owner, as `openbao-seal-key.asc`.

## Repair after one lost control-plane node

A lost node leaves its etcd member and its Node object behind.
`etcd.RemoveMemberJob` renders a Job that removes the member first and the Node
after it. Commit the Job at `etcd.RemovalPath(hostname)`.

It renders only when a majority of the etcd members still serves without the lost
one, as the newest node report shows. A report made before the replacement began
does not count. Otherwise it returns a refusal that names each member and how it
reads. Repair a member first then: removing another would stop etcd.

[Replacing a node](node-replacement.md) covers the planned case, where the kit does
all of this itself.

The code is in `components/snapshots.go`, `components/snapshots/scripts/` and
`etcd/`.
