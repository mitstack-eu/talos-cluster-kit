# The cluster autoscaler

This page is for the author of a block that lets the cluster itself order its
Hetzner Cloud workers, and for anyone who has to find out why such a pool grew,
shrank or stood still. The Kubernetes cluster autoscaler is a program that adds a
server when pods wait for room and removes one that stands idle.

It is off by default. While it is on, it alone owns the pool, and the steps in
[Node pools](cloud-pool-scaling.md) stop.

## Who does what

The autoscaler's pod runs on the control plane and has four containers. Each of
them works on two sides, the cluster's Kubernetes API and Hetzner. The block's
operator orders no server. It sets the pool's limits, and reads what became of
them from the node report.

```mermaid
flowchart TD
    Mitstack[mitstack] -->|asks to subscribe or upgrade| Operator["Block's operator"]
    Operator -->|reads the newest report from| Mitstack
    Operator -->|sets limits through the repository and Argo CD| Pod
    subgraph Pod[Autoscaler pod]
        Scaler[Autoscaler]
        Labeller[Labeller]
        Retirer[Retirer]
        Ranker[Ranker]
    end
    Scaler -->|watches pods,<br/>drains nodes| API[Kubernetes API]
    Labeller -->|labels<br/>new nodes| API
    Retirer -->|drains and<br/>removes nodes| API
    Ranker -->|writes the<br/>group order| API
    Scaler -->|orders and<br/>deletes servers| Hetzner("Hetzner Cloud API")
    Labeller -->|finds a<br/>node's server| Hetzner
    Retirer -->|deletes old and<br/>dead servers| Hetzner
    Ranker -->|reads<br/>the stock| Hetzner
    Report[Node report] -->|reads the autoscaler's status| API
    Report -->|posts every five minutes to| Mitstack
```

| Container | What it does |
|---|---|
| Autoscaler | Looks every 3 seconds for pods without room and orders a server. It removes a server that has been idle for `cloudPoolIdleMinutes` |
| Labeller | Gives a new node its provider ID, zone and group labels, then takes off the taint `mitstack.dev/unlabelled`, which keeps pods away. A node that belongs to no group keeps the taint, and the log names it |
| Retirer | Replaces workers on an older image, and workers that belong to no group, one at a time. It also removes workers that stay unready |
| Ranker | Reads every minute which server types Hetzner has in stock, and moves groups that are sold out to the back |

## Switch it on

Set `robotcluster.Config.Autoscaler` to true. The autoscaler then runs for any
pool whose `cloudPoolMax` is 1 or more. A block that sets `Runners` must switch
it on, and `robotcluster.New` panics when it does not.

Three refusals can follow. Each comes before any change.

| Class | Cause | Remedy |
|---|---|---|
| `project-shared` | The Hetzner project holds a server that is not this cluster's | Give the cluster a project of its own, or move the servers the message lists |
| `server-type-too-small` | A pool type's disk is smaller than the worker image | List only types with at least the disk size in the message |
| `runner-room-misfit` | A runner size fits on no fresh server of the listed types, or a type holds no small job | List only types that hold a job of each size |

**The cluster needs a Hetzner project of its own.** The token inside the cluster
can delete any server in its project.

## How the pool is divided

Each server type and location gets a steady group, `<prefix>-steady-<type>-<location>`.
When the maximum is above the minimum, it also gets a burst group,
`<prefix>-burst-<type>-<location>`. Burst groups are used first. Within
each sort the order is that of the server types and then the locations in the pool's
settings, with sold-out groups last.

The pool keeps `cloudPoolMin` steady workers. The Deployment
`mitstack-steady/steady-anchor` runs that many pods that do nothing but hold a
place, one on each steady worker. When a steady worker is missing, its pod waits,
and the autoscaler orders a new worker for it. Leave these pods alone.

When Hetzner refuses an order, the autoscaler leaves that group alone for five
minutes, and up to thirty after repeated refusals. It then tries the next group.
A fallback can therefore put the steady workers in fewer locations than you
listed.

## When a worker stops working

The retirer removes a worker that has not been Ready for 15 minutes. It deletes the
server and the Node object without a drain, since a dead node cannot answer one.
A worker whose server is already gone loses its Node object at once.

There is one guard. The retirer removes a dead worker only while another worker
of the same group is Ready, because a network fault that cuts off the whole
group looks the same as all of them dying. Otherwise it keeps them, logs why,
and tries again when one becomes Ready. **A group whose only worker dies
therefore keeps that worker until you act.** Look for `retire-workers: keeps` in the
retirer's log.

A server that never joins the cluster is deleted by the autoscaler after the same 15 minutes.

## What an upgrade does

The operator builds a new worker image and names it to the autoscaler and the
retirer. The call that upgrades the cluster does not wait for the workers. The
retirer then replaces them one at a time:

1. It releases the worker's holding pod, so that the autoscaler orders a new steady
   worker.
2. It keeps the old worker while fewer than `cloudPoolMin` other steady workers
   are Ready.
3. It stops new pods from landing on the worker and waits until its Jobs and
   runner pods have finished.
4. It drains the worker within 15 minutes, deletes the server and deletes the
   Node object.

**The data on a retired worker's own disk is lost, volumes included.** The drain
also deletes `emptyDir` data, and pods that no controller owns, which nothing makes
again. Unlike [a worker's replacement](node-replacement.md#how-a-cloud-worker-is-replaced),
the retirer does not release the claims on that disk. Such a claim stays bound to
the node that is gone, and its pod waits until you delete the claim.

The retirer takes the workers in the order of their names. While the first one has
to stay, the later ones wait too.

Two known gaps:

- A pool whose minimum equals its maximum has no room for a new worker beside the
  old ones. Its steady workers stay on the old image until you raise
  `cloudPoolMax`.
- The retirer reads at most 50 Cloud workers and stops with an error above that.
  `pools.Parse` does not refuse a larger `cloudPoolMax`, so keep it at 50 or less.

A Job inside the cluster builds the image, because after the install only the
control-plane nodes hold the keys a worker needs to join. It starts once every
node runs the release's configuration and Kubernetes version. It retries
passing faults and sold-out types within its 15 minutes. If it fails, the upgrade
stops with `worker-image-build-failed` and the pool keeps the earlier image. Each
later call refuses the same way while the failed Job's file stands in the cluster
repository. Read the reason in the message, repair the cause, and delete that file,
`cluster/<Job name>.yaml`. Once Argo CD has removed the old Job, the next call
builds again. The earlier image is deleted only when no server uses it and the running autoscaler
names the new one.

## How the Hetzner token gets into the cluster

The operator encrypts the connection's token with the cluster's own Sealed
Secrets certificate and commits the result. Only the cluster can open it. The
Secret is `kube-system/cluster-autoscaler-hcloud`. When the token or the
certificate changes, the next subscribe commits it again and the pod restarts.

The certificate comes from the node report. Until a report carries it, the
cluster's status reads unknown and says that it waits for the certificate. The
message "no endpoints available" passes once the Sealed Secrets controller
runs. If it is still there after an hour, check that the controller's Service
names its port `http`:

```bash
kubectl -n kube-system get service sealed-secrets-controller -o jsonpath='{.spec.ports[*].name}'
```

The Job `cluster-autoscaler-token-wait` holds a new pod back until the new token
has arrived. It waits up to five minutes for the Secret and five more for the
right token. When it fails, the old pod keeps running with the old token, and
Argo CD tries again.

## Find out why the pool does not grow

1. Read the cluster's health. A refused order names Hetzner's error code and the
   group. The code `resource_limit_exceeded` means that the project's server limit is
   reached. `resource_unavailable` and `placement_error` mean that the location is out
   of stock. `unauthorized`, `forbidden` and `token_readonly` mean that the token is
   wrong.
2. If the health says that the pool holds its maximum, raise `cloudPoolMax` or
   lower the load. A pool that runs CI jobs also raises the alert
   `RunnerPoolFull`.
3. Otherwise read the ConfigMap `kube-system/cluster-autoscaler-status`. If more
   than 3 nodes and more than 45 percent of them are unready, the autoscaler stops
   all changes. Find out why the nodes are unready.

## Why the kit builds its own image

The official Hetzner provider waits until each ordered server has started before
it looks for waiting pods again. The kit's build returns as soon as Hetzner accepts
the order, so a later pod does not wait for an earlier server. The patches are in
`cluster-autoscaler/`, and `components.AutoscalerImage` pins the image by digest.
The kit's own build can go when an official release carries the change.

## Removing the cluster

`Plane.Delete` deletes the control-plane servers first, so that the autoscaler
cannot order more. It then deletes every server with the cluster's labels.
