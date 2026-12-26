# How the component set is made

The component set is every manifest a cluster starts with, such as Cilium, Argo CD
and Kyverno. This page is for a maintainer who updates a component or changes its
settings. For the rules a pod must follow, see
[changing a policy](changing-a-policy.md). Back to [the README](../README.md).

## From a chart to a cluster

The picture shows where a manifest comes from. You edit a pin or a values file, and
never the rendered file.

```mermaid
flowchart TD
    You(["Maintainer"]) -->|edits a pin in, then runs| Script{{"render-components.sh"}}
    You -->|edits| Values["Values files"]
    Script -->|reads| Values
    Script -->|downloads and checks| Charts("Upstream charts")
    Script -->|writes| Files["Rendered components"]
    CI("CI") -->|runs with --check| Script
    Kit["The kit's Go code"] -->|embeds| Files
    Kit -->|gives a new cluster's files to| Talos["Talos, once"]
    Kit -->|gives each release's files to| Repo["Cluster repository"]
```

The picture was read from `scripts/render-components.sh`, `ci.yml`,
`components/components.go` and `rollout/rollout.go`.

## Update a component

1. Change the chart's version and its sha256 in `scripts/render-components.sh`, or
   the component's file in `components/render/`. The sha256 is the one the chart's
   publisher lists. Two values files also name an image no chart ships: Argo CD's
   Redis and Traefik. Two components have more to change in the script:

   - **Cilium** has a second sha256, of the resource definition that comes from
     Cilium's source.
   - **The local path provisioner** is in no chart repository. Set the commit its
     release tag names, and the sha256 of that commit's source archive on GitHub.
2. Render the set. `HELM` names another helm program than the one on your `PATH`.
   CI uses helm v3.18.6.

   ```bash
   scripts/render-components.sh
   ```

3. Review the changed lines under `components/` and commit them with your change.
4. Run the [tests](testing-the-kit.md). A change to Cilium's rights must also change
   [the README's table](../README.md#what-cilium-holds-of-each-node), which a test
   compares with the render.
5. Prove it on a [scratch cluster](scratch-cluster.md).

CI runs the script with `--check`. It fails when a committed file differs from a
fresh render.

The rendered components are Cilium with one of its resource definitions, Argo CD,
Kyverno, the local path provisioner, Istio, the parts for
[hosting the platform](hosting-the-platform.md), [Harbor](harbor.md) and the
controller of the [CI runners](runner-services.md). The versions stand at the top of
the script. Everything else under `components/` is written by hand, except
CloudNativePG and the generated runner policies below.

A Kyverno update has two more steps. The kit builds Kyverno's background controller
itself, so `kyverno-background-controller/Dockerfile` must name the same release, and
[a later pull request](ci-and-releases.md#publish-a-patched-image) names the new image.
The `components` job in `.github/workflows/ci.yml` must also install the Kyverno CLI of
that release, with its sha256. A test fails when the two differ.

## What the script changes in each chart

| Change | Why |
|---|---|
| It refuses an image that is not named by digest | A tag can move to another image |
| It leaves out empty `labels` and `annotations` in an object's own `metadata` | Kubernetes stores none, so Argo CD would read the component as out of sync for ever |
| It ends some documents with a comment line | Talos trims each document, which would cut the last line break of a text block |
| It keeps every workload but a DaemonSet off burst members, the workers added for a short peak | Removing such a worker then moves no component |
| It prefers a worker for Argo CD and istiod | They accept a control-plane node only so that a new cluster's first worker can be ordered |
| It writes `components/runners/policies/` from three pod policies, and adds the namespace `mitstack-runners` to those they skip | A runner's pod breaks these rules. The script stops when a policy skips no `local-path-storage` |
| It narrows istiod's rights | The next section explains it |

A text block is a YAML value written with `|` or `>`. If a file you write by hand
ends in one, close the document with the same line, or write the value in double
quotes. A test decodes each manifest as Talos does and fails otherwise:

```yaml
# Talos trims each document before it decodes it, so this line keeps the value above whole.
```

The script stops and names a workload that sets a node affinity of its own or writes
its affinity on one line, because it cannot merge the two. Change the values file so
the chart renders none.

## When the script stops on istiod's rights

istiod gives out the mesh's identities and routes. Its chart gives it three rights
that are wider than it needs, and has no setting to narrow them. The script rewrites
them in the ClusterRole `istiod-clusterrole-istio-system`:

| The chart's right | What the script writes |
|---|---|
| Read every resource of Istio's API groups | Read each resource that has a definition in `components/istio/istio-base.yaml` |
| Read every resource of the two Gateway API groups | Read each resource whose status istiod may write |
| Any action on an Ingress's status | `update` only |

The script stops and names what it did not find when a new chart does one of these:

- It changes or repeats the text of one of the three rights.
- It lacks or repeats a Gateway API status rule, or a rule names something without
  `/status`.
- It has no such ClusterRole, or its base chart has no Istio resource definition.

Read the new chart's ClusterRole, change `scripts/lib/istiod-role.sh` to match, and
render again. Then review the changed lines of `components/istio/istiod.yaml`. A name
the chart adds to a status rule passes without a stop, so only your review shows it.

## Update CloudNativePG

CloudNativePG, the operator that runs Postgres, is copied and not rendered. Its two
files in `components/cloudnative-pg/` come from a repository only mitstack's
maintainers can read, so CI cannot fetch them.

1. Copy both files from the newer release.
2. Put back what the kit changes: the opening comment, `POSTGRES_IMAGE_NAME`, the
   closing comment line of a text block and the affinity that keeps pods off burst
   members.
3. Set the two blob ids in
   `TestCloudNativePG_IsClusterBasesV040sComponentWithPostgres16AsItsDefault`.
   `git rev-parse <tag>:cloudnative-pg/<file>` prints them in the source repository.
   The test also holds the opening comment and both Postgres images as text, so change
   that text when one of them changes.

The test undoes the kit's changes before it compares, so any other edit fails it.

## Update Talos or Kubernetes

`tools/tools.env` pins both, with the sha256 of `talosctl` and `kubectl` and the
digest of each Talos installer. No manifest names the images Talos itself pulls, such
as the kubelet and the API server. List them by digest in `pinnedTalosImages` in
`components/image.go`, so the gateways hold them.

Keep the etcd image of the Talos release before it in that list. A cluster upgrades one
location at a time, and a node runs its old etcd until its turn.

## What the tests hold the set to

- No webhook lets a request through when its service is away.
- No component scales on metrics, since the cluster has no metrics API. istiod runs
  a fixed number of instances.
- Only nine named accounts may read the Secrets of every namespace. A new one fails
  `TestManifests_OnlyTheComponentsThatServeEveryNamespacesSecretsReadThem`.
- Kyverno reads only the kinds its policies need.
- No Cilium container is privileged.

[Rules for a component you add](component-releases.md#rules-for-a-component-you-add)
holds what a running cluster asks of a component. Talos creates the set once on a new
cluster. On the first pass it skips an object whose resource definition does not exist
yet, and creates it on a later pass.
