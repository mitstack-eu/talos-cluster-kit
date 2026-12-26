# How a running cluster takes a release's components

This page is for a block author who brings the components of a newer kit release to
a cluster that already runs, and for whoever finds that release stuck. The nodes
themselves follow [another path](zone-rollout.md). Back to
[the README](../README.md).

A component is one named manifest of the kit, such as `cilium`, `argocd` or
`kyverno`. Talos creates each component's objects once, when the cluster is built,
and never changes them again. A later release therefore goes through the cluster
repository, the Git repository a block creates for each cluster. Argo CD runs in the
cluster and applies what that repository holds.

## The path of one release

The picture shows who acts at each step. The block's operator never calls the
cluster: it writes to the repository, and reads the result from mitstack.

```mermaid
flowchart TD
    Mitstack[mitstack] -->|asks to subscribe or upgrade| Block["Block's operator"]
    Block -->|commits the release's files to| Repo[("Cluster repository")]
    Argo[Argo CD] -->|reads| Repo
    Argo -->|applies| Objects[Component objects]
    Argo -->|starts| Handover[Handover Job]
    Handover -->|takes Talos's fields off| Objects
    Argo -->|posts each sync's outcome to| Mitstack
    Report[Node report] -->|reads the sync status from| Argo
    Report -->|posts every five minutes to| Mitstack
    Block -->|reads the newest report from| Mitstack
```

```go
state, err := plane.Read(ctx)
release, err := plane.Release(state)
files, err := release.Files("acme/shop-cluster") // commit each file's Bytes at its Path
retired, err := release.Retired(heldPaths)       // delete these paths in the same commit
reading, err := release.ReadBack(reportBody)     // read the newest node report
```

1. Wait until `Plane.GatewaysServeRelease` is true. The gateways hold the images,
   so an earlier commit can name an image no node can pull.
2. Commit everything `Files` returns, and delete everything `Retired` names, in one
   commit. A release that changes Istio takes
   [two commits](zone-rollout.md#what-the-block-refuses-before-any-node-changes).
3. Read each new node report with `ReadBack`. `Problem` says what is still missing,
   and is empty once the cluster runs the release.

`heldPaths` is every file path the repository holds. `Retired` names only files this
kit wrote, so an app's files stay.

`Plane.Release` can return `ErrNoIngressAddress` on a cluster that hosts the
platform, when Hetzner holds no ingress load balancer with a public address. Commit
nothing then. The plane's next step creates a missing one.

Render the release again on each call. It names the load balancer's address and the
pool's workers, so its files change when those do.

## What the repository holds

| File | Content |
|---|---|
| `components/<name>/manifest.yaml` | The component's objects, its Jobs, and a ConfigMap whose name carries a fingerprint of them |
| `cluster/component-<name>.yaml` | The Argo CD Application that applies that directory |

The cluster's first Application, `cluster`, applies the directory `cluster/`, and so
creates all others.

**Argo CD deletes what a release drops.** When a release drops a whole component,
its objects go, and with a resource definition goes every object of that type in the
cluster. Deleting a `component-` Application by hand does the same. Argo CD also
puts back anything changed by hand.

Three things stay as the build made them, and a release that changes one reaches new
clusters only: a Secret that holds data, a Helm hook, and the Job that enrols the
cluster with the platform. The other way round, a new cluster has no
[telemetry Collector](telemetry.md) until its first release is committed.

## Which address and key Argo CD reads the repository with

| Cluster | Address | Credential |
|---|---|---|
| Ordinary | `Plane.RepoURL` | A short-lived token the platform issues |
| [Hosts the platform](hosting-the-platform.md) | `ssh://git@ssh.github.com:443/<owner>/<name>.git` | The read-only deploy key made at the install |

Argo CD has a credential for that one address, so every Application must use it. A
block that builds a `rollout.Release` itself sets `RepoURL` to the address of its
`cluster` Application. For another repository on a hosting cluster, build a
credential with `components.NewDeployKey` and `components.SealValue`.

## Why each component has a handover Job

Talos and Argo CD both count as writers of an object that Talos created. Kubernetes
removes a field only when none of its writers claims it any more, so a field a
release drops would stay. The Job `component-<name>-handover` takes Talos's claim
away on every object Argo CD has applied. A sync succeeds only once that Job does.

A handover can restart a workload when a dropped field sat in its pod template.

The Job waits at most 120 seconds for Argo CD to apply each object. It changes
nothing and fails, naming the object, in three cases:

- The object is absent or Argo CD has not applied it.
- Argo CD has not applied an object that Talos created.
- Talos wrote the object in another way than server-side apply.

Argo CD then runs the whole sync again.

## When a component stays behind

`ReadBack` names the Application and quotes Argo CD's last message. A component is
read back only when its Application is Synced and Healthy, its last sync succeeded,
and it lists exactly the objects of this release.

- **A failing sync is tried again** after 30 seconds, doubling to at most 5 minutes,
  and takes the newest commit each time. This also covers a component that waits for
  another one's resource definition.
- **After an hour a sync ends as Failed.** Argo CD tries that commit no more, so
  commit a new one once you have repaired the cause.
- **A missing object list** means that the platform has not received it, or that it
  is larger than the 256 KiB it accepts. See
  [the node report](node-report.md).

The platform also hears from the cluster directly. Argo CD's notifications post each
Application's outcome to `POST /v1/gitops-notifications`: a healthy deployment, a
failed sync and degraded health. A cluster gets that wiring only when it is built.

## Rules for a component you add

`Files` refuses a release that breaks one of the first four:

- The component's name, with `component-` before it and `-handover` after it, fits
  a Kubernetes name of 63 characters.
- The tools image is named by digest, and `RepoURL` is set.
- A Job must be a hook that runs at every sync. Give it an Argo CD hook annotation,
  the label `mitstack.dev/rendered-by: talos-cluster-kit` and the delete policy
  `BeforeHookCreation`.
- A field that something in the cluster changes after the sync stands in
  `Manifest.LiveFields`, with one object and one field. Argo CD then leaves it
  alone.
- Everything else is written as the cluster will hold it, or its Application never
  reads Synced. Leave out empty `labels` and `annotations`, and any value a
  controller rewrites.
- A CronJob never sets `concurrencyPolicy: Forbid`, because a run stuck on a dead
  node would then hold back every later one. Set `Replace`, with a deadline shorter
  than the gap between two runs. A test in `rendered_set_test.go` checks both.

Argo CD reads at most 10 MB of manifests from one directory, which is why each
component has its own.

A component's manifests and image names also travel in the start-up data of the
servers that build a cluster, and Hetzner accepts at most 32,768 bytes for one
server. A test in `controlplane/render_test.go` fails when less than 1,024 bytes of
that stay free.

The code is in `rollout/rollout.go`, `rollout/handover.go` and
`controlplane/release.go`.
