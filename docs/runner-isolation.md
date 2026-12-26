# What keeps a CI job away from your cluster

This page is for a block author who decides how strictly a cluster separates its
[CI jobs](runner-services.md), and for whoever answers for that cluster's
security. It says what a job that breaks out of its pod could reach, with the
setting `IsolateJobs` off and on, and what has been tested.
[Another page](runner-isolation-setup.md) explains how to switch it on. Back to
[the README](../README.md).

## Choose whether jobs are isolated

`IsolateJobs` is a field of the runner inputs. It is off unless you set it.

| | Off | On |
|---|---|---|
| Root inside a job's pod | Shares the users of its node | Is an unprivileged user on its node, because the pod has a user namespace of its own |
| The job's Docker daemon | Runs privileged | Runs with `privileged: false` and three extra rights |
| A job that breaks out | Can read whatever its node holds, including the service account tokens of the pods beside it | Must first cross the kernel's boundary between the pod's users and the node's |
| Pods that may read every Secret | Some may run on a worker, beside a job | The three of the default set run on the control plane only |

**Two paths stay open with the switch off.** A job that breaks out could use the
account of a component that may read every Secret, the runner token included,
when that component runs on the same worker. It could also reach what the node
holds for other jobs, since jobs of different repositories can share a worker.
The switch closes the first path for the default set, but not on a cluster that
hosts the platform, where
[more pods read every Secret](#where-the-readers-of-every-secret-run). Closing
the second would take one job per worker.

**With the switch on, the kernel is still the one boundary between a job and its
node.** A flaw in its user namespaces would cross it. A virtual machine for each
job would not have that weakness.

## What stands around an isolated job

The picture shows a job with the switch on, on a cluster that does not host the
platform. The job meets its worker only at the kernel, and the pods an attacker
would want most run where no job does.

```mermaid
flowchart LR
    subgraph worker [Worker node]
        subgraph pod [Job's pod, with its own users]
            Steps[Job's steps] -->|ask over a socket| Docker[Docker daemon]
            Docker -->|starts| Containers[Job's containers]
        end
        Kernel[Node's kernel]
    end
    subgraph control [Control-plane nodes]
        Token[Pods that use<br/>the GitHub token]
        Readers[The default set's pods<br/>that may read every Secret]
    end
    pod -->|calls, as unprivileged users| Kernel
    pod -.->|never runs on| control
```

[What a job reaches on the network](runner-jobs.md#what-a-job-reaches-on-the-network)
is a separate limit, which holds with the switch on or off.

## What holds with the switch on or off

**No job runs on a control-plane node.** The job's pod refuses the label that
Talos gives such a node, `node-role.kubernetes.io/control-plane`. The four pods
that [use the GitHub token](runner-tokens.md#who-can-use-the-token) select that
label. They also tolerate the taint of the same name, which a plane with
`AppsOnWorkers` puts on its control-plane nodes.

**A job has no Kubernetes account to use.** Its pod mounts no service account
token, and no role of its account may read the GitHub token.

## What the job's pod runs with

With the switch on, the pod sets `hostUsers: false`, which gives it its own user
namespace, and `runtimeClassName: crun`. crun is the program that starts the
containers, in place of Talos's usual runc. The scale set's manifest holds the
`crun` RuntimeClass.

The Docker daemon needs each of these settings. A local test on ordinary
Kubernetes nodes under runc took them away one at a time:

| Setting on the container `dind` | What fails without it |
|---|---|
| `procMount: Unmasked` | `docker run`, with "failed to disable IPv6 on container's interface eth0" |
| Capability `SYS_ADMIN` | The image's start script, with "mount: permission denied" |
| Capability `NET_ADMIN` | The daemon, with "failed to create NAT chain DOCKER" |
| Capability `SYS_PTRACE` | `docker exec` and a service container's health check, with "failed to open /proc/&lt;pid&gt;/ns/ipc: Permission denied" |
| `seccompProfile` of type `Unconfined`, so no filter on system calls | `docker run` under `RuntimeDefault`, with "unable to join session keyring" |
| `appArmorProfile` of type `Unconfined`, so no AppArmor rules | **Not known.** The test's nodes had no AppArmor, so it never ran without this setting |

When the daemon fails, Kubernetes keeps the end of its log, and
[the node report carries it](reading-a-node-report.md).

With the switch off, the daemon runs privileged, and containerd gives it the
node's own group of resource limits. A small script in front of the daemon mounts
the container's own group instead, so a job's containers stay on the job's cores
and memory. If that mount fails, the container stops. The script is tested on a
Docker host, not on a node of a pool.

### Why crun and not runc

On Talos v1.14.7 the isolated Docker daemon cannot start under runc. The
directory in which it must create groups for its containers belongs to user
65534, a user outside the pod's namespace, so the kernel answers "Permission
denied". Under crun the directory belongs to the pod's root, and the daemon
starts.

The likely cause was read in runc's source and not tested: runc hands that
directory over only from release 1.6.0. If that is right, a Talos with runc 1.6.0
or later could run isolated jobs without crun.

## Where the readers of every Secret run

Three pods of the default set may read the Secrets of every namespace. With the
switch on, they run on control-plane nodes only, so a job that breaks out finds
none of their tokens on its worker:

| Pod | What its role allows | How many run |
|---|---|---|
| Argo CD's application controller | Everything on every resource | One |
| The CloudNativePG operator | Read and write Secrets | One on a one-node control plane, otherwise two in different zones |
| istiod, which steers the mesh | Read Secrets | One on a one-node control plane, otherwise two |

The Sealed Secrets controller may read every Secret too. It is not in the default
set. It runs on the control plane wherever the kit
[seals the Hetzner token](cluster-autoscaler.md#how-the-hetzner-token-gets-into-the-cluster).

**A one-node control plane needs room for them.** They ask for 600m of CPU and
2176Mi of memory, of which istiod asks 500m and 2048Mi. With the kit's other pods
the node comes to about 1500m and 3830Mi. A `cpx32` can give pods 3950m and about
7115Mi. Talos's own pods, such as etcd and the API server, come on top, and
nobody has measured what the application controller uses.

The CloudNativePG operator stops its old pod before it starts the new one, on
every such cluster. Otherwise an old pod on a worker could keep the new one out
of its zone, and the move to the control plane would never finish. Until the new
pod is ready, one instance less runs.

**Known gap:** a cluster that [hosts the platform](hosting-the-platform.md) runs
more pods that may read every Secret: cert-manager, External Secrets, the Barman
Cloud plugin, Sealed Secrets and Traefik. `IsolateJobs` leaves them where they
are. Traefik runs on every node, so the control plane alone cannot hold it.

## What a privileged container can reach

A step may run `docker run --privileged`. Its root is still an unprivileged user
on the node, with Docker's default rights and the three capabilities above. On a
test cluster of Talos v1.14.7, such containers also shared the pod's process list
and network, and tried this:

| Attempt | Result |
|---|---|
| Make a device for one of the node's disks or for its memory | "Operation not permitted" |
| List the node's devices | Only the container's own pseudo-devices, and no disk |
| Read `/var/lib/kubelet`, also through the mounts of process 1 | It does not exist there |
| List the node's processes | Only the seven of the job itself |
| Find a fake password planted in another job | Nothing of the other job showed |
| Write `/proc/sysrq-trigger`, `kernel.core_pattern`, `kernel.sysrq`, `vm.drop_caches` or a file in sysfs | "Permission denied" |
| Load a kernel module | Not tried: `modprobe` found no such module |
| Mount a version 1 cgroup tree | "Invalid argument" |
| Call the kubelet on port 10250 | HTTP 401 |
| Call the Talos API on port 50000 | "certificate required", and a job holds none |
| Read a service account token, or list Secrets | No token is there, and the API server answers 401 |

It could change only what is its own: network settings and links of the pod, a
temporary file system, a cgroup below its own, and a further user namespace.

That cluster ran without Cilium and without a network policy, so the answers of
the kubelet and the two APIs show what an unfiltered pod meets. In that run
Hetzner's metadata service told a job the server's id, name, location, network
and public keys. A second run used Cilium and the kit's policies. There the
runner, a plain container, a privileged container and a job's own container all
failed to reach the metadata service, and all reached GitHub.

## What has been proven, and what has not

Isolated jobs ran on that test cluster, built from the kit's own render with one
control-plane node and one worker. They passed `docker build`, a Postgres service
container, `docker exec`, a Testcontainers test with Postgres, and a Playwright
test in a `container:` job. Each job had 65,536 users of its own that no other
job shared.

These points are open:

- Whether a job survives the restart of containerd, which Talos does whenever a
  `CRICustomizationConfig` document is applied, changed or removed. A
  [node rollout](zone-rollout.md) can bring such a change to a running worker.
- Whether the daemon needs `appArmorProfile: Unconfined` on Talos.
- Where the platform's own readers of every Secret should run.
- [How a running cluster takes the switch](runner-isolation-setup.md), which only
  tests against a stand-in for Talos cover.

The code is in `components/runners/scale-set.yaml`,
`components/secretreaders.go`, `components/zones.go` and
`components/runners/runners.yaml`.
