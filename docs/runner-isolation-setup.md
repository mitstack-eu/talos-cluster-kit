# How to switch job isolation on

This page is for a block author who sets `IsolateJobs`, and for whoever operates
a cluster with it. It says what a worker needs to run an isolated job, when each
worker gets it, and how a dedicated worker proves itself first.
[What keeps a CI job away from your cluster](runner-isolation.md) explains what
the switch protects. Back to [the README](../README.md).

**Set `IsolateJobs` when you first build the cluster.** Every worker then has
what it needs from its first boot. On a running cluster some workers may never
get it, and the job pods change before the workers do.

## What a worker needs

| Part | What it does | How a worker gets it |
|---|---|---|
| The Talos extension `siderolabs/crun` | Adds crun, the program that starts an isolated job's containers | In the image it boots from, or at a Talos upgrade |
| `SysctlConfig` with `user.max_user_namespaces: 11255` | Allows user namespaces. Talos sets the limit to 0, and 11255 is the value of Talos's guide | In its machine configuration, when it is installed. No release adds it to a running worker |
| `CRICustomizationConfig` named `mitstack-job-isolation`, with crun's `cgroup_writable = true` | Lets the Docker daemon create groups for its containers | In its machine configuration, when it is installed. No release adds it to a running worker |

A control-plane node gets none of the three. The kit refuses to build an image
for an isolating worker without crun, and names the worker before any server is
ordered. A node with a `CRICustomizationConfig` of another name
[is refused](node-configuration.md) when a release renders its configuration
again.

Talos describes these parts in its pages on
[SysctlConfig](https://docs.siderolabs.com/talos/v1.14/reference/configuration/runtime/sysctlconfig),
[CRICustomizationConfig](https://docs.siderolabs.com/talos/v1.14/reference/configuration/cri/cricustomizationconfig),
[containerd](https://docs.siderolabs.com/talos/v1.14/configure-your-talos-cluster/images-container-runtime/containerd.md)
and
[user namespaces](https://docs.siderolabs.com/kubernetes-guides/security/usernamespace).
Sidero Labs, the maker of Talos, lists the crun extension in its extra tier,
which a community maintainer looks after.

## When you change the switch on a running cluster

The job pods follow your inputs at the next subscribe, once every gateway serves
the images. The workers follow later, or not at all:

| Worker | Switched on later | Switched off later |
|---|---|---|
| A Cloud worker that [the autoscaler](cluster-autoscaler.md) orders | Once every node runs the release, the cluster builds a new worker image with all three parts and replaces these workers one at a time | Replaced in the same way, by workers without the three parts |
| A Cloud worker of a pool without the autoscaler | Gets crun at its next Talos upgrade, but not the two documents, so it runs no isolated job until it is installed again | Keeps all three parts |
| A dedicated worker | Gets crun at its next Talos upgrade, but not the two documents, so it runs no isolated job until it is installed again | Keeps all three parts |

**Do not count on a worker for CI jobs until it has all three.** The job pods ask
for crun and a user namespace as soon as the switch is on, so a pool whose
workers lack them runs no job. How a job's pod fails on such a worker has not
been tested.

To install every worker again you delete the cluster and create it again, and
[a delete removes its data and keys for good](operator-module.md#what-a-delete-removes-for-good).

Two cases need care:

- **Switching off** also takes the crun installers off the gateways. A worker
  that keeps crun still asks for its crun installer at the next Talos upgrade.
  Whether it can pull it then is untested, and the rollout stops at a node that
  cannot.
- **A dedicated worker of an older kit release**, installed with the switch on,
  has both documents and no crun. It gets crun at its next Talos upgrade. Whether
  it then runs an isolated job without a new install is unproven.

## Which installer a node upgrades with

Talos upgrades a node from an image called an installer. `tools/crun.env` pins
the crun extension and two installers that contain it: one for Hetzner Cloud
servers and one for dedicated servers, which Talos calls `metal`. With the switch
on, the gateways hold both beside the plain ones.

[The node rollout](zone-rollout.md) picks the crun installer for every node that
already has crun, and for every worker of an isolating cluster. Every other node
takes the plain one. **When the kit pins no crun installer for a node's type of
server, the zone's rollout stops before any node changes.**

This choice, an upgrade through a crun installer and its delivery by a gateway
are tested only against a stand-in for `talosctl`, Talos's command-line client.

## How a dedicated worker proves itself

A Cloud worker boots from an image that was built and checked once for all of
them. A dedicated worker boots from an image built on its own hardware. So on an
isolating cluster it joins with the taint
`mitstack.dev/job-isolation-unproven`, which keeps every CI job off it. The
picture shows how it loses the taint, and that a failure always keeps it.

```mermaid
sequenceDiagram
    participant O as Block's operator
    participant J as Rollout Job
    participant W as Dedicated worker
    participant K as Kubernetes API
    W->>K: join with the taint
    O->>O: read the taint in the newest node report
    O->>J: start the rollout of the worker's zone,<br/>at the next subscribe
    J->>W: upgrade Talos through the crun installer
    alt it does not boot again within 15 minutes
        J->>J: stop, and upgrade again<br/>at the next attempt
    else it boots again
        J->>K: start a small isolated pod on the worker
        alt the pod is refused, fails,<br/>or takes over 5 minutes
            J->>J: fail with no further attempt
        else the pod completes
            J->>K: delete the pod and lift the taint
        end
    end
```

1. While the worker has the taint, the cluster's status reads unknown and says
   that the worker "joined held back from CI jobs".
2. The next subscribe starts the rollout. It upgrades and reboots the worker even
   when it already runs the right Talos release.
3. The pod is called `isolation-check-<node>`. It runs under crun in its own user
   namespace, as a job does, and ends at once.
4. After the taint is gone, the worker takes CI jobs. A reboot does not bring the
   taint back, because the kubelet sets it only when the node first joins.

When the pod check fails, the Job does not try again, because each attempt would
reboot the worker. The status names the worker and the reason. Cloud workers take
the jobs meanwhile, if they have crun.

**The check proves only that crun starts a container in a user namespace.** It
does not start a Docker daemon, so the first CI job on the worker proves that.

When you switch isolation off while a worker still has the taint, the status says
so. The zone's next rollout lifts the taint without that upgrade and without the
pod.

The code is in `nodeconfig/documents.go`, `nodeconfig/rerender.go`,
`controlplane/workerbuild.go`, `operator/robotcluster/workerimage.go`,
`noderollout/scripts/apply-machine-config.sh` and `tools/crun.env`.
