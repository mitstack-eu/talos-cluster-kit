# How to offer CI runners on a cluster

This page is for a block author whose cluster runs the GitHub Actions jobs of one
organisation, and for whoever operates that cluster. It explains how a job gets a
runner, how to switch the runners on and how a new release reaches them. Back to
[the README](../README.md).

A runner is the program that takes one job from GitHub and runs its steps. On a
cluster with runner services, each job gets a pod of its own, which is deleted
when the job ends.

| Your question | Page |
|---|---|
| How many jobs run at once, and why does a job wait? | [Runner capacity](runner-capacity.md) |
| What can a job reach when it breaks out of its pod? | [Runner isolation](runner-isolation.md) |
| How do I run each job in a user namespace of its own? | [Switch job isolation on](runner-isolation-setup.md) |
| Why does a job's container not see a file, a host or a package? | [What a job can use](runner-jobs.md) |
| Where does the GitHub token come from, and who removes dead runners? | [Runner tokens](runner-tokens.md) |
| Which tools are in the runner image, and how do I update them? | [The runner image](runner-image.md) |

## How a job gets a runner

The picture shows the path of one job from GitHub to its pod. Everything that
holds the GitHub token runs on the control-plane nodes, and no job ever does.

```mermaid
flowchart LR
    subgraph control [Control-plane nodes]
        Lease[Lease Job]
        Listener[Listener]
        ARC[Runner controller]
        API[Kubernetes API]
        Report[Node report]
    end
    subgraph workers [Any worker]
        Pod[Job's pod]
    end
    GitHub(GitHub)
    Caches[Package caches]
    Lease -->|asks for a GitHub token| Mitstack[mitstack]
    Lease -->|stores the token and<br/>restarts the listener through| API
    Report -->|removes dead runners from| GitHub
    Listener -->|asks for waiting jobs| GitHub
    Listener -->|asks for a runner through| API
    ARC -->|creates the job's pod through| API
    ARC -->|registers each runner with| GitHub
    Pod -->|takes its job from| GitHub
    Pod -->|fetches packages from| Caches
```

1. A workflow names a scale set in `runs-on`. A scale set is a group of equal
   runners, and a cluster has one for each size of job: small, medium and large.
2. The scale set's listener keeps a connection open to GitHub. When a job waits,
   it asks for one more runner, up to the scale set's
   [maximum](runner-capacity.md).
3. The controller creates a pod for the job. The program is
   actions-runner-controller, ARC for short, which GitHub makes.
4. When no node has room, the pod waits, and a Cloud pool that scales
   [orders a worker](cluster-autoscaler.md) for it.
5. The runner in the pod takes the job, and ARC removes the pod and its
   registration when the job ends. No runner stands ready while no job waits.
6. The [node report](node-report.md), a check that runs in the cluster, removes a
   registration that [stayed behind](runner-tokens.md#how-dead-runners-are-removed).

The pod holds two containers: the runner, where the steps run, and a Docker
daemon beside it, so a job can build and start containers. Both run on
[fixed CPU and memory](runner-capacity.md).

## What the kit adds to the cluster

Everything below runs in the namespace `mitstack-runners`, except the lease job:

| Part | Where it runs |
|---|---|
| ARC's controller, which watches that namespace alone | Control plane |
| A scale set for each size that some server has room for, with its listener | Control plane |
| A pod for each job | Any worker, also one the pool adds for a burst of load |
| [Three package caches](runner-jobs.md#which-packages-come-from-a-cache): Go, npm and Docker Hub images | Any node except a worker added for a burst |
| The CronJob `mitstack-runner-lease` in `mitstack-node`, which [renews the token](runner-tokens.md) | Control plane |

The namespace has the privileged Pod Security level, because the baseline level
refuses the Docker daemon's settings. Three pod policies skip it, as
[the README lists](../README.md#which-namespaces-the-pod-policies-skip). Each
keeps its usual name.

**The cluster needs at least one worker, or a Cloud pool that can add one.**
Without either every job waits, and the kit does not refuse such a cluster.

## Switch the runners on

Set `Plane.Runners` to a `components.RunnerInputs`. A nil value runs no runner.
On the [robot cluster module](operator-module.md#how-to-set-up-the-robot-cluster-module)
you set `Config.Runners` instead, a function that reads the request and returns
the inputs, and you must also switch on `Config.Autoscaler`.

| Field | What to give | What the kit refuses |
|---|---|---|
| `Organization` | The login of the GitHub organisation | A value that is no GitHub login |
| `Group` | The organisation's runner group. It decides which repositories the runners serve | A value that is no DNS label |
| `ScaleSet` | The name a small job puts in `runs-on`. Medium and large jobs add `-medium` or `-large` | A name that is no DNS label with either ending |
| `RunnerImage` | The image the steps run in. `components.RunnerImage` is [the kit's own](runner-image.md) | An image without a digest, or the placeholder an unreleased kit carries: build against a released kit |
| `DindImage` | The Docker daemon's image | An image without a digest |
| `Room` | What each server offers jobs, which [sets each maximum](runner-capacity.md). The robot cluster module fills it and overwrites yours | A `CloudPoolMax` below 0 |
| `LeaseResource` | The type name of the resource whose GitHub token the cluster asks mitstack for. Your operator requires that resource | An empty value |
| `IsolateJobs` | Whether each job runs in [its own user namespace](runner-isolation.md). Off by default, which runs the Docker daemon privileged | Nothing |

When your `Config.Runners` function returns an error, a subscribe or an upgrade
refuses with it before anything changes at Hetzner. The cluster's status then
reads unknown and names the error. An unsubscribe never calls the function, so a
cluster can always be removed.

**Name the runner inputs when you first build the cluster.** On a cluster that
gains them later, some nodes keep
[kubelet settings](runner-capacity.md#which-nodes-have-the-settings-for-ci-jobs)
that do not suit CI jobs. **Give one runner group and scale set name to one
cluster only**, because each cluster
[removes the offline runners](runner-tokens.md#how-dead-runners-are-removed) that
carry its names.

After the build, the first token arrives at the next full or half hour, so the
scale sets can take up to 30 minutes to register with GitHub.

## What a release changes

A node pulls every image through the gateways, the servers that hold a copy of
each image the cluster needs, and a gateway never changes once it runs. So a
release with a new runner image, Docker image or ARC version
[replaces each gateway](gateways.md) first, and reaches the cluster after that.
Switching the runners on does the same.

A change of `Group`, `Organization` or `Room` names no image and leaves the
gateways alone. The one exception is a room that starts or stops holding any job
at all, because the runner and Docker images are mirrored only while it holds one.

A job that runs during the change ends on the image it started with. Each later
job starts on the new one.

`Set.WithRunnerServices` adds only what needs no scale set: the namespace, ARC's
controller and the three policies. A gateway serves that set. `Set.WithRunners`
adds the scale sets and the caches too, and every release carries it.

## Where the code is

| Files | What they hold |
|---|---|
| `components/runners.go`, `components/runners/` | The inputs and their checks, the namespace, its network policy and the scale set's template |
| `components/runner_sizes.go`, `pools/runners.go`, `operator/robotcluster/runnerroom.go` | The three sizes and the room of each server |
| `components/runner_caches.go`, `packagecache/`, `cmd/package-cache/` | The caches |
| `components/secretreaders.go`, `tools/crun.env`, `nodeconfig/documents.go` | The parts of isolation outside the pod, and the kubelet settings |
| `controlplane/runners.go`, `controlplane/manifests/runner-token.yaml`, `controlplane/scripts/cluster-tokens.sh` | The token's Secrets and its lease, and the health the runners read |
| `report/scripts/report.sh`, `operator/robotcluster/runners.go` | The removal of dead runners, and what the block reads of it |
| `runner/`, `runnerimage_test.go`, `dind_test.go` | The runner image, and the tests that run it and the Docker daemon |

`scripts/render-components.sh` writes ARC's controller and the three policies, as
[the component set](component-set.md) explains.
