# How many CI jobs a cluster runs at once

This page is for a block author who sizes a cluster with
[CI runners](runner-services.md), and for whoever has to find out why a job
waits. It explains the three sizes of job, how each maximum is computed, what the
cluster's health says about it and which settings each node needs. Back to
[the README](../README.md).

## The three sizes of job

A job picks its size by the scale set it names in `runs-on`. The figures are the
same for every block and live in `components/runner_sizes.go`.

| Size | Name in `runs-on` | Cores its steps have to themselves | A server type that holds one |
|---|---|---|---|
| Small | Your `ScaleSet` | 2 | cpx32 |
| Medium | Your `ScaleSet` with `-medium` | 3 | cpx32 |
| Large | Your `ScaleSet` with `-large` | 7 | cx43 |

The command `nproc` in a step prints that number of cores. The kubelet, the
program that runs a node's pods, reserves them for the runner container, so
another pod cannot slow the steps down.

Work that a step gives to Docker does not run on those cores. Builds, service
containers and `docker run` share the Docker daemon's own CPU and memory, which
are also the most they may use together. A small job's daemon gets more than a
medium or a large one's, because the database a test starts runs there.

A server cannot give its last core away, since the kubelet keeps one for the
system. A cpx32 has four cores, so three can go to jobs: one small or one medium
job. **A cx23 has two and holds no job at all.**

A cpx32 that also runs istiod, the mesh's control program, has no room for a
small or a medium job. This follows from the figures and nobody has measured it.
Extra workers for a burst carry no istiod, and with
[isolated jobs](runner-isolation.md) it runs on the control plane. The maximum
below does not subtract it.

## How each maximum is computed

A server's room is the CPU and memory it offers pods, less what the kit's own
pods on every node ask for, and its number of whole cores. It holds as many jobs
of one size as the scarcest of the three allows.

For each size, the maximum is `cloudPoolMax` times the jobs that one server of
**the first type in `cloudPoolServerTypes` that holds the size** can take, plus
the jobs each dedicated server holds. A larger type further down the list raises
nothing. `cloudPoolServerTypes`, `cloudPoolMin` and `cloudPoolMax` are
[the pool's settings](cloud-pool-scaling.md#the-settings).

As an example, a cx43 keeps 7450m of CPU, 15022Mi of memory and seven whole cores
for jobs. A small job asks for 3400m, 6144Mi and two cores, so two fit. A pool of
at most 20 servers that lists cx43 first therefore runs 40 small jobs. A
dedicated server that holds ten makes it 50.

The figures come from the newest node report. These rules fill the gaps:

| Case | What counts |
|---|---|
| No server of a listed type has reported yet | The type's published size, less what Talos, the nodes' operating system, keeps |
| A listed type is sold out | Its full room, so a maximum never falls below the runners already running. The pool may then hold fewer or more jobs than the maximum says |
| A listed type is unknown to Hetzner | Nothing, and the status says so |
| A dedicated server has not reported yet | Nothing, and the status names it until a report does |
| A size that no server holds | No scale set is made for it |

**Known gap:** the steady servers that `cloudPoolMin` keeps are of the first type
on sale. When that type cannot hold a size, the maximum still counts them. A pool
of at most 20 that keeps one cpx32 and lists cx43 second reads 20 large jobs and
can run 19. List a type that holds every size first.

## Read the maximum in the cluster's status

The status opens with every maximum and the servers behind it, sizes in the order
small, medium, large:

```text
runners at once: small 50, medium 50 and large 24, on 20 cx43 holding 2, 2 and 1 each and robot-1234567 holding 10, 10 and 4
```

When the sizes land on different types, it names each type:

```text
runners at once: small 20, medium 20 and large 20, on 20 servers each holding 1 as a cpx32, 1 as a cpx32 and 1 as a cx43
```

The platform keeps only the first 300 bytes of a status, so the parts after this
may be cut. The operator's own reply holds all of it.

## Find out why a job waits

| What you see | Why | What to do |
|---|---|---|
| The status names no maximum for the size, and the health reads well | No server holds that size, so it has no scale set and the job waits at GitHub for ever. Nothing in the cluster reports it | List a type that holds the size |
| The upgrade is refused with `runner-room-misfit` | A size that has a scale set fits no fresh server of the pool's types, or a type holds no small job | List only types that hold a job of each size |
| Unhealthy with `CauseRunnerRoomShort`, and the detail starts with a size, such as `large jobs wait` | No server on sale holds that size now | Wait until Hetzner sells the type again, or list another that holds it |
| The same cause, and the detail names a type | That type is too small for a small job | Replace it in `cloudPoolServerTypes` |
| The same cause, and the detail says that no server has room for a job | The pool and the dedicated servers add up to no room | List a larger type, or raise `cloudPoolMax` |
| Unhealthy because Hetzner refused an order | A limit, no stock, a wrong token or a fault at Hetzner | [Read the refusal](cluster-autoscaler.md#find-out-why-the-pool-does-not-grow). The maximum stays as it was |
| The health says that the pool holds its maximum | Every server is in use | Raise `cloudPoolMax`, or wait |
| Every size waits and the pods never appear | ARC, the program that starts the job pods, may have no valid token | [Check the lease](runner-tokens.md) |

The cut after 300 bytes also applies here, and the cause takes 281 of them. When
two sizes fail, the platform's copy shows only the first. While a type is sold
out but another on sale still holds the size, the health stays good and the
status mentions the type.

## Which nodes have the settings for CI jobs

A cluster with runners sets its kubelets up differently:

| Setting | Nodes | Effect |
|---|---|---|
| Image collection | All | Unused images are removed once 80% of a disk is in use, down to 70% |
| Disk eviction | All | Pods are stopped gracefully once less than 15% of a disk stays free for a minute. The node report then reads the node as not serving, so no other node or gateway is taken away meanwhile unless enough others serve |
| The `static` CPU manager policy | Workers | A job's steps get cores of their own |

**A Cloud worker that [the autoscaler](cluster-autoscaler.md) orders follows the
current release.** When the release or your runner inputs change these settings,
the cluster builds a new worker image and replaces those workers one at a time.

**Every other node keeps what its install gave it**: the control-plane nodes, a
dedicated worker, and the workers of a pool without the autoscaler. A later
release reads the choice back from the node. So the kit release at the install,
and whether it had runner inputs, decides:

| Installed with | What the node has |
|---|---|
| No runner inputs, or v0.117.0 or earlier | None of these settings, whatever comes later. Only a new install changes that |
| Runner inputs, on v0.118.0 to v0.128.x | The disk settings. A worker takes the CPU policy at the first Update onto v0.129.0 or later, without a reboot |
| Runner inputs, on v0.129.0 or later | All of them from the first boot |

A new install means that you delete the cluster and create it again, and
[a delete removes its data and keys for good](operator-module.md#what-a-delete-removes-for-good).

In the middle row, a Cloud worker that a pool without the autoscaler adds later
starts without the CPU policy. It takes the policy when
[the node rollout](zone-rollout.md) reaches it, which can take two subscribes.
The status names the next step.

The CPU policy applies to pods that start after the change, and nothing drains
the node first. A job that is already running goes on sharing its cores.

### Check one worker

You need a kubeconfig for an account that may `get` the resource `nodes/proxy`.
Put the node's name in place of `<worker>`:

```bash
kubectl get --raw "/api/v1/nodes/<worker>/proxy/configz" | jq '.kubeletconfig | {evictionSoft, cpuManagerPolicy}'
```

| `evictionSoft` | `cpuManagerPolicy` | Meaning |
|---|---|---|
| `null` | `none` | The worker has none of the settings |
| Set | `none` | The worker has the disk settings and waits for a rollout to bring the CPU policy |
| Set | `static` | The worker has them all |

The node report cannot tell you this. It names the release that a node's
configuration came from, and a node without these settings takes each release
without them too.

The code is in `components/runner_sizes.go`, `pools/runners.go`,
`operator/robotcluster/runnerroom.go` and `nodeconfig/documents.go`.
