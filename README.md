# talos-cluster-kit

talos-cluster-kit is the Go library that mitstack's Kubernetes cluster blocks
share. It builds clusters of Talos Linux nodes at Hetzner, keeps them on the
kit's release and reports on their health. Talos Linux is an operating system
that runs only Kubernetes. It has no shell and no SSH, and is managed through an
API.

This page is for the author of a block. mitstack is a platform that builds and
runs apps, and a block is a managed service on it, such as a cluster or a
database. Each block has an operator, a web service that mitstack calls to
create, upgrade, check and delete the block's resources. After you sign in to
mitstack, [its guide for block authors](https://api.mitstack.dev/docs/how-to/author-and-publish-a-block)
shows how to write and publish a block.

## What the kit gives you

- **Nodes.** The configuration of every node, the disk image it boots from, and
  the gateway through which each location's nodes reach the internet.
- **The parts inside the cluster.** Networking, the service mesh, Argo CD,
  admission rules and more, each pinned to a version and an image digest.
- **The control plane.** The `controlplane` package creates, upgrades and
  deletes it on Hetzner Cloud, with one server or with three in three locations.
- **Workers.** Pools of Cloud servers that can follow the load, and dedicated
  servers rented from Hetzner's Robot service.
- **A node report.** A Job in the cluster that tells mitstack what runs and what
  is broken.

## Where the kit sits

The kit belongs to the compute block family. It builds on
[block-kit](https://github.com/mitstack-eu/block-kit), the library for every Go
block, and [k3s-cluster-kit](https://github.com/mitstack-eu/k3s-cluster-kit) is
its counterpart for k3s, a lighter Kubernetes.

The first picture shows who calls whom while a cluster runs. The operator, which
is built with this kit, never connects to the cluster. It gives new servers their
settings through Hetzner, puts files in a Git repository, and learns what happened
from the report the cluster sends to mitstack.

```mermaid
flowchart LR
    mitstack[mitstack]
    operator{{"Operator of a<br/>cluster block,<br/>built with the kit"}}
    repo[("Cluster repository<br/>on GitHub")]
    cluster[Talos cluster]
    hetzner("Hetzner")
    mitstack -->|asks to create, check,<br/>upgrade or delete| operator
    operator -->|sends progress to, and<br/>reads node reports from| mitstack
    operator -->|creates and deletes<br/>servers at| hetzner
    operator -->|commits files to| repo
    cluster -->|applies the files of| repo
    cluster -->|sends node reports and<br/>each sync's outcome to| mitstack
    cluster -->|orders workers at,<br/>when a pool scales| hetzner
```

Hetzner only receives calls: it sends no events, so the operator asks it about
every change. GitHub sends the cluster nothing either. Argo CD in the cluster reads
the repository every two to three minutes.

The second picture shows which part of the kit your code uses. An app or database
block needs only the first box, and a cluster block starts at the second.

```mermaid
flowchart TD
    apps[App and<br/>database blocks]
    clusters[Cluster blocks]
    subgraph kit [talos-cluster-kit]
        render["components, nodeconfig and others:<br/>return files and settings"]
        operator["operator and robotcluster:<br/>the shared operator"]
        drive["controlplane and pools:<br/>plan and build servers"]
    end
    blockkit[block-kit]
    apps -->|seal secrets with| render
    clusters -->|render with| render
    clusters -->|run their<br/>operator with| operator
    operator -->|renders with| render
    operator -->|builds servers with| drive
    drive -->|renders with| render
    operator -->|calls mitstack, GitHub<br/>and Hetzner Robot through| blockkit
```

Both pictures were read from the imports of this repository and of the blocks
that use it, and from the scripts that run in the cluster.

Only `controlplane` calls Hetzner from the main module. The other packages
return files and decisions, and your operator acts on them. A cluster block can
also bring control-plane code of its own. A fix in `controlplane` does not reach
such a block.

## How to start

1. Require the kit and its operator modules at one release, as
   [Which versions to require](docs/operator-module.md#which-versions-to-require)
   shows. Never require a commit of `main`, which names no published tools
   image.
2. Start your operator with `operator.Main`, then set up the
   [robot cluster module](docs/operator-module.md#how-to-set-up-the-robot-cluster-module),
   which builds the whole cluster.
3. Read the [node pool settings](#how-a-block-takes-node-pools) if your block
   offers them.
4. Prove a change on a [scratch cluster](docs/scratch-cluster.md), which rents
   real servers.

To change the kit itself, read [Developing the kit](docs/development.md).

## Which page answers your question

| Subject | Pages |
|---|---|
| Your operator | [Build an operator](docs/operator-module.md), [list Hetzner once per request](docs/hetzner-reads.md) |
| Nodes and servers | [Control plane](docs/cloud-control-plane.md), [gateways](docs/gateways.md), [node configuration](docs/node-configuration.md), [dedicated workers](docs/robot-workers.md) |
| Growing and shrinking | [Node pools](docs/cloud-pool-scaling.md), [the cluster autoscaler](docs/cluster-autoscaler.md) |
| Releases and repair | [Component releases](docs/component-releases.md), [node releases](docs/zone-rollout.md), [replacing a node](docs/node-replacement.md), [backup and restore](docs/snapshots-and-etcd-recovery.md) |
| Safety | [What a cluster refuses](docs/isolation.md), [signed images](docs/image-signatures.md), [the mesh](docs/mesh.md), [kubelet certificates](docs/kubelet-certificates.md), [AWS access](docs/aws-access.md), [outside access for operators](docs/egress-guard.md) |
| Watching a cluster | [What the node report carries](docs/node-report.md), [how to read it](docs/reading-a-node-report.md), [logs, metrics and traces](docs/telemetry.md) |
| Running apps | [Where pods run](docs/where-pods-run.md), [traffic from the internet](docs/ingress.md), [volumes](docs/storage.md) |
| CI runners | [Offer them on a cluster](docs/runner-services.md), [how many jobs run at once](docs/runner-capacity.md), [what a job can use](docs/runner-jobs.md), [what keeps a job away from the cluster](docs/runner-isolation.md), [switch job isolation on](docs/runner-isolation-setup.md), [the GitHub token and dead runners](docs/runner-tokens.md), [the image a job runs in](docs/runner-image.md) |
| Optional services | [The Harbor image registry](docs/harbor.md), [OpenBao for secrets](docs/openbao.md), [hosting mitstack itself](docs/hosting-the-platform.md) |
| Changing the kit | [Development](docs/development.md), [update a component](docs/component-set.md), [change a policy](docs/changing-a-policy.md), [test the kit](docs/testing-the-kit.md), [CI and releases](docs/ci-and-releases.md), [scratch clusters](docs/scratch-cluster.md) |

## How a block takes node pools

A node pool is a group of workers with the same settings. Pass the settings
mitstack gives your block to `pools.Parse`. It checks them all and names every
wrong one in a single error.

```go
p, err := pools.Parse(map[string]string{
	"dedicatedPool":        `[{"serverNumber": "1234567", "robotAccount": "inst_robot_main"}]`,
	"cloudPoolServerTypes": "cpx32, cx43",
	"cloudPoolLocations":   "fsn1, nbg1",
	"cloudPoolMin":         "2",
	"cloudPoolMax":         "2",
})
if err != nil {
	fmt.Println(err)
	return
}
fmt.Println(len(p.Dedicated), "dedicated server and", p.Cloud.Max, "Cloud servers over", p.Cloud.Locations)
// Output: 1 dedicated server and 2 Cloud servers over [fsn1 nbg1]
```

[Node pools](docs/cloud-pool-scaling.md) lists each setting with its limits.

## What Cilium holds of each node

Cilium is the cluster's network, so its pods change each node's kernel
networking. No Cilium container runs privileged. Each one drops every Linux
capability, a named part of root's powers, and adds only those in its row. A
test holds the table to the rendered files.

| Workload | Container | Capabilities it adds |
|---|---|---|
| `cilium` | `config` | `NET_ADMIN` |
| `cilium` | `clean-cilium-state` | `NET_ADMIN`, `SYS_ADMIN`, `SYS_RESOURCE` |
| `cilium` | `install-cni-binaries` | None |
| `cilium` | `cilium-agent` | `CHOWN`, `KILL`, `NET_ADMIN`, `NET_RAW`, `IPC_LOCK`, `SYS_ADMIN`, `SYS_RESOURCE`, `DAC_OVERRIDE`, `FOWNER`, `SETGID`, `SETUID` |
| `cilium-envoy` | `cilium-envoy` | `NET_ADMIN`, `BPF` |
| `cilium-operator` | `cilium-operator` | None |

All three workloads also use the node's own network, and the agent runs without
a seccomp or AppArmor profile, which would limit its calls to the kernel.

## Which namespaces the pod policies skip

The rules on host paths, resource limits and image registries skip the
namespaces below, and [the isolation page](docs/isolation.md) explains the
rules. The other rules skip only the first eight. No app's namespace is in the
list. The policies skip `mitstack-runners` only on a cluster with
[CI runners](docs/runner-services.md).

| Namespace | What runs there | Why the pod policies skip it |
|---|---|---|
| `kube-system` | Kubernetes' own parts, Cilium, CoreDNS, Sealed Secrets, the security scan and small helper Jobs | Their images come from upstream registries, and the scan reads the node's directories |
| `kube-public` | Nothing | Kubernetes creates it on every cluster |
| `kube-node-lease` | Nothing; Kubernetes keeps node leases in it | Kubernetes creates it on every cluster |
| `argocd` | Argo CD | Its images come from `quay.io`, and a refusal would stop it applying the cluster |
| `kyverno` | Kyverno, which enforces the rules | Most of its images come from upstream, and a refusal would stop it restarting |
| `cnpg-system` | The CloudNativePG operator and, on a cluster that hosts mitstack, its backup plugin | Their images come from `ghcr.io/cloudnative-pg` |
| `mitstack-node` | The node report, the Job that registers the cluster with mitstack, and OpenBao's setup Jobs | They run the kit's own tools image |
| `istio-system` | The service mesh | Its images come from `docker.io/istio`, and two of its parts mount node paths |
| `traefik` | Traefik, which takes traffic from the internet | Its image comes from Docker Hub |
| `cert-manager` | cert-manager and trust-manager | Their images come from `quay.io/jetstack`, and they set no limits |
| `openbao` | OpenBao | Its image comes from `quay.io/openbao`, and it sets no limits |
| `external-secrets` | External Secrets | Its images come from `ghcr.io/external-secrets`, and it sets no limits |
| `harbor` | Harbor, its database and its Jobs | Its images come from `docker.io/goharbor` |
| `local-path-storage` | The program that makes volumes on a node's disk | Its image comes from Docker Hub, and its helper pods mount node paths |
| `mitstack-runners` | The CI runner controller, its listener and the pods of CI jobs | The controller and listener images come from `ghcr.io/actions` |
