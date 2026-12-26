# What a job can use on the cluster's runners

This page is for a block author who offers [CI runners](runner-services.md), and
for anyone whose job runs on one. It says which files a job's containers see,
what a job reaches on the network, and which packages come from a cache. Back to
[the README](../README.md).

Each job runs in a pod with two containers. The steps run in the runner
container. Whatever a step starts with Docker, such as a `docker build` or a
`services:` database, runs inside the Docker daemon's container beside it.

## Which folders a step shares with its containers

A step can hand a container a folder from these two places only, for every size
of job:

| Folder | What a job keeps there |
|---|---|
| `/home/runner/_work` | The checkout, and the folder `$RUNNER_TEMP` names |
| `/tmp` | Temporary files, such as a Go test's `t.TempDir()` |

`docker run -v` looks the folder up among the Docker daemon's own files. For a
folder from anywhere else, such as `/home/runner/data`, Docker makes an empty one
and the container finds nothing in it. Copy the files into one of the two first.

`/tmp` has the sticky bit, as on GitHub's own runners, so only a file's owner
can delete it. Every disk of the pod starts empty and is deleted with the pod.

## What a job reaches on the network

A Cilium policy, `mitstack-runners-flows`, picks the pods of the namespace by
label:

| Pod | Label | What it reaches beside the cluster's DNS |
|---|---|---|
| Every pod | None needed | GitHub on port 443: `github.com`, `api.github.com` and `*.actions.githubusercontent.com` |
| A job's pod | `app.kubernetes.io/component: runner` | The rest of the internet, and the three caches |
| ARC's controller | `app.kubernetes.io/name: gha-rs-controller` | The API server, on port 6443 only |
| A scale set's listener | `app.kubernetes.io/component: runner-scale-set-listener` | The API server, on port 6443 only |

ARC is GitHub's program that starts the job pods, and it sets the labels of a
job's pod and of a listener. **A job's pod and a cache reach no API server.**
The port matters: Cilium knows the API server by its node's address, so a rule
without a port would open the kubelet and the Talos API on that node too. No pod
calls a job's pod. Another policy keeps every pod away from
[Hetzner's metadata service](isolation.md).

### How a container's traffic gets past the mesh

[The mesh](mesh.md) redirects the connections of every pod, and Docker's bridges
inside a job's pod would confuse it. Two settings in
`components/runners/scale-set.yaml` prevent that for the bridges `docker0` and
`br-+`, which means every network a job creates:

- The annotation `istio.io/reroute-virtual-interfaces` makes the mesh treat a
  container's traffic as outgoing. In a test with the mesh's own rules alone, a
  container's HTTPS fetch and a call between two containers were cut off. Rules
  like those the annotation asks for, added by hand, let both through. Istio
  gives the annotation the status Alpha.
- The init container `docker-bridge-bypass` lets a step's call to its own
  container skip the mesh. No other pod takes part in such a call, so the mesh
  adds no protection to it. The container adds one rule for each bridge before
  the Docker daemon starts, and holds only the capability `NET_ADMIN`:

```sh
iptables -t nat -I OUTPUT -o docker0 -j RETURN
iptables -t nat -I OUTPUT -o br-+ -j RETURN
```

**Known gaps:**

- A container's fetch over plain HTTP, port 80, failed in tests with and without
  the added rules. With them it got `Connection reset by peer` after ten seconds.
  A gateway lets out port 443 alone unless the block
  [opens port 80 too](gateways.md#which-outside-ports-a-gateway-forwards). That
  may be the cause, but no recorded test repeats the fetch with port 80 open. Use
  HTTPS.
- The two `iptables` rules match IPv4 only. A call into a Docker network that a
  job creates with `--ipv6` still meets the redirect, and nobody has tried it.
- The rules that the annotation makes Istio write have never been read on any
  pod. The two `iptables` rules have been seen on pods made by hand, never on a
  pod that ARC made. If the annotation's pattern `br-+` fails there, Istio's
  `ambient.istio.io/bypass-inbound-capture` is the alternative. The kit does not
  use it.

## Which packages come from a cache

Every job of every repository shares three caches, so it does not fetch each
package from the internet again. The picture shows which part of a job asks
which cache, and that npm has no second way out.

```mermaid
flowchart LR
    subgraph pod [Job's pod]
        Runner[Runner]
        Docker[Docker daemon]
    end
    Runner -->|asks for Go modules| Go[go-cache]
    Runner -->|asks for packages| Npm[npm-cache]
    Docker -->|asks for images| Image[image-cache]
    Go -->|fetches and checks at| GoSite(proxy.golang.org and<br/>sum.golang.org)
    Npm -->|fetches at| NpmSite(registry.npmjs.org)
    Image -->|fetches at| Hub(Docker Hub)
    Runner -.->|asks when the cache fails| GoSite
    Docker -.->|asks when the cache fails| Hub
```

A workflow names no cache, because the pod's settings already do:

| Cache | The setting that names it | What it checks before it keeps an entry | Disk, and the size it is trimmed to |
|---|---|---|---|
| `go-cache` | `GOPROXY` on the runner container | A module's `go.mod` or zip against the hash that `sum.golang.org` signed | 6 GiB, 5 GiB |
| `npm-cache` | The global npmrc file, which `npm_config_globalconfig` names | A tarball against its package's strongest `integrity` digest, or its `shasum` | 4 GiB, 3 GiB |
| `image-cache` | The Docker daemon's `--registry-mirror` | Each blob against its digest | 12 GiB, 10 GiB |

The Go and npm caches answer 502 for a file that fails its check. What no digest
covers, such as a list of versions, passes through and is not kept. The Go and
npm caches remove the headers `Authorization` and `Cookie` before they ask
further, because a job's credential is meant for another registry.

**To skip a cache**, set your own `GOPROXY` or npm registry in the workflow. A
project's `.npmrc`, and the one `actions/setup-node` writes, win over the global
file, so publishing to your own registry works with its own token. Yarn 2 and
later read their own registry setting and never use the npm cache.

### What a cache forgets

Every five minutes a cache removes each entry unused for 14 days. It then keeps
the most recently used entries that fit the size in the table. The image cache
also fetches an image again 14 days after it last did. New entries can pass that
size until the next round. The kubelet removes a cache's pod that passes its
whole disk, so 1 to 2 GiB stay free between the two sizes.

The entries live on the pod's own disk. **A cache that restarts or moves to
another node starts empty**, and so do the Go and npm caches at every kit
release, because their image changes.

## When a cache is down

| Cache | What jobs do meanwhile |
|---|---|
| `go-cache` | The go command asks `proxy.golang.org`, then the module's own source |
| `image-cache` | The Docker daemon pulls from Docker Hub |
| `npm-cache` | **Each `npm install` fails** until the cache serves again |

The cluster reads unhealthy with the cause `CauseRunnerCacheDown`, whose detail
names the cache and what Argo CD, the tool that applies the cluster's files,
reads of it. Read the log of that cache's pod. The cause clears once the cache
serves. While it shows, a Cloud pool at its maximum is not reported.

A release's rollout shows the cause too, for about a minute. When it stays, look
for room: the new pod starts beside the old one and asks for a second disk, on a
node that is no extra worker for a burst. Without that room it waits, and the
old one keeps serving.

The health does not show when Docker Hub moves its image layers. The image cache
reaches only the hosts in `components/runner_caches.go`: the registry, its token
service, one storage bucket and `production.*.docker.com`. When Docker uses
another host, a pull through the cache fails until a kit release adds it.

Only job pods can call a cache, and the policy `mitstack-runner-caches-flows`
lets each cache reach just its own sources on port 443. A cache reads as
unjudged, and raises nothing, until Argo CD has reported its health.

The code is in `components/runner_caches.go`, `components/runners/` and
`packagecache/`.
