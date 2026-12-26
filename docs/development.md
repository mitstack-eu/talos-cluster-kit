# How to change the kit

This page is for a maintainer who changes talos-cluster-kit. It shows the way of a
change from your branch to a release, where each file belongs, and what the kit
leaves to the blocks that use it. Every path is relative to the repository
root. Back to [the README](../README.md).

## The way of a change

The picture shows who acts on a change. CI tests your branch, and only a push to
`main` publishes a release.

```mermaid
flowchart TD
    You(["Maintainer"]) -->|pushes a branch to| Repo{{"talos-cluster-kit"}}
    You <-->|starts for a cluster change,<br/>and reads the result of| Scratch["Scratch cluster"]
    Repo -->|starts| CI("CI on GitHub Actions")
    CI -->|reports checks to, and<br/>tags the release in| Repo
    CI -->|pushes images to| Registry("ghcr.io")
    Scratch -->|pulls images from| Registry
    Block["A block's operator"] -->|requires a tagged release of| Repo
```

The picture was read from `.github/workflows/ci.yml` and `cmd/scratch-cluster`.

1. Write a failing test, then the change. [Testing the kit](testing-the-kit.md)
   has the commands.
2. If you changed a chart, a values file or a policy, render the components again
   as [the component set](component-set.md) shows.
3. Prove a change to a component, a pin or a server's start-up on a
   [scratch cluster](scratch-cluster.md). It rents real servers.
4. To release, raise the version in `.github/version`, as `MAJOR.MINOR.PATCH`.
   Without a new version the change reaches `main`, and no release carries it yet.
5. Open the pull request. Its title and one of its commits must name an issue, as
   [CI and releases](ci-and-releases.md#the-key-a-pull-request-must-name) explains.

After the merge, CI tags the release. A cluster runs it only once its block
requires that release and upgrades the cluster.
[Component releases](component-releases.md) shows how the cluster takes it.

## The Go modules

The repository holds several Go modules, because a requirement of one would
otherwise bind every block that requires the kit. A test keeps the root module free
of block-kit, the shared kit for blocks. `./...` never reaches a nested module, so
test each from its own directory.

| Module | What it holds |
|---|---|
| The root | What a cluster is made of. Only `controlplane` calls Hetzner. The other packages return files and decisions |
| `operator` | What a block's operator needs to serve mitstack's calls |
| `operator/robotcluster` | The calls that build and upgrade a whole cluster |
| `externalsecrets` | Tests of templates against External Secrets' own code. The root's tests run them |
| `ci` | The block-kit release whose checks CI runs |
| `cmd/scratch-cluster` | The command that builds a scratch cluster |
| `cmd/egress-report` | The program in the tools image that maps callers for the [egress guard](egress-guard.md) |

`operator/robotcluster`, `cmd/scratch-cluster` and `cmd/egress-report` replace the
kit with the code of the same checkout. Their tests therefore judge your change and
not the last release.

## Where to look

| To change | Look in |
|---|---|
| A component, its settings or a policy | `components/`, and the values files in `components/render/` |
| A node's machine configuration | `nodeconfig/`, and `noderollout/` for running nodes |
| What the plane builds at Hetzner | `controlplane/`, `gateway/` and `pools/` |
| How a release reaches running components | `rollout/` |
| The node report and the security scan | `report/` |
| A pin of Talos, Kubernetes, kubectl or talosctl | `tools/tools.env` |
| The image a cluster's Jobs run in | `tools/Dockerfile` |
| The image a CI job runs in | `runner/`, explained in [the runner image](runner-image.md) |

The comment that opens each package says what the package does.

## Where the scripts live

Each script that runs in a cluster or on its servers is a file in the `scripts/`
directory of its package, so you can read and lint it. It travels in one of two
ways:

- **Inside the rendered file.** Go embeds most scripts with `go:embed`, and the
  Job or server carries the text.
- **Inside the tools image**, under `/usr/local/lib/mitstack/`. This holds for the
  scripts of the node report, the mesh probe, the security scan, the node labels,
  the clean-up of removed workers, the cluster tokens, the handover and the OpenBao
  rollout. Hetzner limits a server's start-up data, which has no room for them.

`tools/Dockerfile` builds the tools image from the repository root. It checks each
program it downloads against a sha256 in `tools/*.env`, and it also carries every
manifest a gateway serves. `tools/Dockerfile.dockerignore` keeps every file out that
it does not list, so add a new file there too.

Keep two safeguards when you change a script. Both bootstrap scripts delete the
administrator's Talos login on every exit, so it never stays on a gateway. And
`cluster-tokens.sh` first asks Kubernetes whether it may write each Secret,
because the token a new cluster registers with at mitstack works only once.

## What the kit leaves to its blocks

Your block does these steps, because each needs something only the block has:

| Step | How the block hands it to the kit |
|---|---|
| Keep the key of the gateways' own certificate authority | It stores what `Plane.Installed` receives and passes it as `Plane.GatewayCA`. [Without it](gateways.md#when-a-gateway-is-replaced) no new gateway can be built |
| Choose the bucket for the hourly snapshots | It passes `Plane.Snapshots`. Without it the cluster saves nothing. The robot cluster module fills it from the request's `scaleway.backup-bucket` binding, and only on a cluster that [hosts the platform](hosting-the-platform.md) |
| Say whether a server may go | It passes block-kit's redundancy guard as `Plane.Guard`, which checks that enough others serve. Without it the plane replaces no gateway or node and drains no Cloud worker |
| Say which control-plane nodes an upgrade replaces | It passes their locations as `Plane.ReplaceNodes` |
| Give access to the cluster repository, where a replaced node's removal is written | It passes `Plane.Removals`. Without it the plane refuses an upgrade that names a node to replace |
| Keep calling the plane | The plane acts only when it is called, so a [gateway's certificate](gateways.md#when-a-gateway-is-replaced) is renewed by the first call after its date |
| Choose which dedicated servers join, and over which vSwitch, Hetzner's private network between them | It passes them to the [robot cluster module](robot-workers.md) |

A block that does not use `controlplane` has two more. It delivers the
administrator's Talos login to the gateway and runs
[the bootstrap](snapshots-and-etcd-recovery.md) there. It also writes the token the
cluster got when it first registered with mitstack into the Secret
`mitstack-report-token`, in the namespace `mitstack-node`. With `controlplane` the
first gateway does the first, and a Job in the cluster the second.
