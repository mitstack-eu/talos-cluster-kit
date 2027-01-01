# Runner services

A cluster with runner services runs the GitHub Actions jobs of one
organisation as pods. ARC starts a pod for each job a repository queues and
removes the pod once the job ends. This page is for whoever writes the block's
operator, the program that builds and upgrades a block's cluster with this kit.
It explains what the kit adds, how to switch the services on, and how a token
and a release reach the cluster.

Back to [the README](../README.md).

## The terms this page uses

| Term | What it means here |
|---|---|
| Plane | The kit's `controlplane.Plane`, which describes one cluster to build |
| Runner inputs | The `components.RunnerInputs` a plane names to switch the runner services on |
| The platform | mitstack's API, which issues leases and receives the node report |
| Lease | A short-lived credential the platform grants a cluster, here a GitHub token |
| ARC | actions-runner-controller, GitHub's operator for self-hosted runners |
| Runner group | A group of an organisation's self-hosted runners, which decides the repositories they serve |
| Scale set | ARC's `AutoscalingRunnerSet`: the runners a workflow reaches by naming the scale set in `runs-on`, which ARC starts as jobs wait |
| dind | Docker in Docker: a Docker daemon in a sidecar container of the job's pod |
| emptyDir | A Kubernetes volume that starts empty with its pod and is deleted with it |
| Gateway | The kit's server in each location, which mirrors every image the cluster's nodes pull |
| Node report | The kit's job that posts each node's state to the platform |
| Report token | The token the node report and the lease job present to the platform |
| Talos | The operating system every node runs, set up by one machine configuration per node |
| Kubelet | The Kubernetes agent on each node, which starts the node's pods and gives them their CPU and memory |
| Cloud pool | The cluster's workers on Hetzner Cloud servers, which grows and shrinks with the load |
| EphemeralRunner | The object ARC keeps for each runner under the runner's name, which it creates before it registers the runner |
| Offline | GitHub's status for a registered runner that no longer reports in to GitHub |
| Dead runner | A runner GitHub still lists offline after ARC has let it go, which no job can ever run on |
| Runner sweep | The node report's removal of each dead runner of the cluster's scale sets, one for each runner size |
| Redundancy guard | block-kit's check that refuses to remove a node or gateway until enough of the others read serving in a node report |
| Right | A permission Kubernetes grants an account through a Role or ClusterRole, such as `list` on one kind of object |
| Capability | A service a block offers the apps subscribed to it, here CI runners, which the block reads as healthy or unhealthy |
| Allocatable | The CPU and memory a node offers pods, which is its size less what Talos and the kubelet keep for the system |
| Room | What a server has left for job pods: its allocatable CPU and memory less what the kit's DaemonSets ask for, and its count of whole cores |
| Burst member | A Cloud worker added for a burst of load, labelled `mitstack.dev/burst` |
| Worker | A node outside the control plane, either a Cloud pool server or a dedicated server |
| Worker image | The disk snapshot an install builds, which every Cloud worker boots from |
| Taint | A mark on a node that keeps off every pod without a matching toleration |
| Toleration | A pod's declaration that it accepts a taint, so it may run on the tainted node |
| Argo CD | The kit's deploy tool, which applies every component's manifests to the cluster |
| Rerender | The kit's render of a running node's configuration for a new release, from the cluster and node settings it reads back from that node |
| Node rollout | The kit's Job that gives each running node a release's configuration, one node at a time and without a reboot |
| Subscribe | The call mitstack sends the operator to build or change the cluster, which the operator answers one step at a time |
| Install | The subscribes that first build a cluster, and render every node's first configuration |
| Update | A later subscribe that moves a running cluster onto a newer release of its block, and so onto the kit release that block release carries. The platform's API and console call it an upgrade |
| Upgrade | A request that changes a running cluster's parameters, such as one that names runner inputs |
| Observe | The operator's read of the cluster's state, whose status names what the next subscribe would do |

A block and the other workspace terms are defined in
[the workspace glossary](https://github.com/mitstack-eu/mitstack-workspace/blob/main/docs/glossary.md).

## What a cluster with runner services runs

A cluster runs runner services when its plane names runner inputs. It then
holds the following parts, beside every component a cluster runs anyway:

- The namespace `mitstack-runners`, at the privileged Pod Security level.
  Each job's Docker daemon runs privileged or, on a runner group that isolates
  its jobs, holds added capabilities and unconfined profiles. The baseline
  level refuses both.
- ARC's controller, which watches that namespace alone and runs on the
  control plane. The kit renders it from the gha-runner-scale-set-controller
  0.15.1 chart.
- Up to three scale sets, one for each size of job, small, medium and large,
  that some server of the cluster has room for. Each is an
  AutoscalingRunnerSet named for the label a workflow's `runs-on` names. The
  small one takes the runner inputs' `ScaleSet` as its name, and the others
  add `-medium` or `-large` to it. Each registers in the organisation's runner
  group, starts no runner while no job waits, and starts at most as many
  runners as its servers have room for, as
  [How many jobs each scale set runs](#how-many-jobs-each-scale-set-runs)
  explains.
- Each scale set's listener, a pod ARC's controller starts on the control
  plane, which holds a long poll open to GitHub and asks the controller for a
  runner pod when a job waits.
- A runner pod for each job. It runs the runner image its block names beside a Docker
  daemon as a sidecar, so a job can build and run containers. Every volume it
  mounts is an emptyDir, it mounts no service account token, and it may run on
  a burst member. It never runs on a control-plane node. With the runner
  inputs' switch `IsolateJobs` on, it runs in its own user namespace, as
  [How a runner group isolates its jobs](#how-a-runner-group-isolates-its-jobs)
  explains. Before the daemon starts, its init container `docker-bridge-bypass`
  keeps the job's own calls into its containers out of the service mesh's
  redirect, as
  [How a job's own calls reach its containers](#how-a-jobs-own-calls-reach-its-containers)
  explains. The daemon shares the job's work folder and `/tmp`, as
  [How a job shares files with its containers](#how-a-job-shares-files-with-its-containers)
  explains.
- A fixed CPU and memory request on each container of the runner pod, the
  same for every block, with a limit equal to each request. Kubernetes then
  gives the pod its `Guaranteed` class, the class whose containers keep what
  they asked for. The runner container asks for whole cores, so a job's steps
  get cores of their own, as the next section explains. The figures of each
  size live only in `components/runner_sizes.go`, so read them there.

  A small and a large job's Docker daemon get more CPU and memory than a medium
  job's, because a database the job's tests start runs in that daemon. On a
  workstation, such tests take about twice as long at the medium job's figures.
  A large job splits its pod almost evenly between its steps and its daemon,
  so a step that needs more memory than its runner container has fails even
  while the daemon's share stands unused.

  A small or a medium job fits on a cpx32, Hetzner's 4 vCPU and 8 GB server,
  and a large one on a cx43 of 8 vCPU and 16 GB. Each fits beside every
  DaemonSet, the pods the kit runs once on each node, such as the mesh and
  network agents. A job that finds no room on any node waits, so a Cloud pool
  that scales adds a burst member for it, as
  [the README](../README.md#how-a-cloud-pool-scales-with-the-load) explains. A
  test in `rendered_set_test.go` at the kit's root sums those DaemonSets'
  requests against the published sizes, or against what a node report read for
  a cpx32, and fails once a size no longer fits.

  A worker that is no burst member also carries system pods, such as istiod,
  the mesh's control plane. A cpx32 worker that carries istiod holds no small
  or medium job beside it, so the job waits for a server without that load.
  This is arithmetic from the manifests and a node report, and no job run
  measured it. The node report reads 3950m, just under four cores, of
  allocatable CPU on a cpx32. The DaemonSets that run on a burst member ask
  for 500m of it, as that test prints, and a worker that is no burst member
  runs at least those. istiod asks for 500m more in
  `components/istio/istiod.yaml`. The 2950m or less left is less than either
  job's pod asks for. A burst member carries no istiod.
  The maximum of runners counts the DaemonSets alone, so it does not subtract
  those pods. With `IsolateJobs` on, istiod runs on the control plane instead,
  as [Where the readers of every Secret run](#where-the-readers-of-every-secret-run)
  explains.
- The CronJob `mitstack-runner-lease` in `mitstack-node`, which runs on the
  control plane and keeps the GitHub token ARC reads from the Secret
  `mitstack-runner-token` fresh. It writes the same token into the Secret
  `mitstack-runner-sweep-token`, which the node report reads to remove dead
  runners.
- Three package caches that every job shares: a Go module cache, an npm cache
  and a Docker Hub image cache.
  [How the jobs share package caches](#how-the-jobs-share-package-caches)
  explains them.

The four pod policies `mitstack-disallow-host-path`,
`mitstack-require-resource-limits`, `mitstack-restrict-image-registries` and
`mitstack-disallow-privileged-pods` skip `mitstack-runners`, as
[the README's table of skipped namespaces](../README.md#which-namespaces-the-pod-policies-skip)
explains. The cluster runs each one under its usual name, so nothing that
names a policy changes.

The Cilium policy `mitstack-runners-flows` lets every pod of the namespace
reach the cluster's DNS. Each pod also reaches GitHub on port 443, at
`github.com`, `api.github.com` and `*.actions.githubusercontent.com`, which
ARC's controller and listener need. Only a job's pod, which ARC labels
`app.kubernetes.io/component: runner`, reaches the rest of the internet, since
a job reaches whatever its workflow pulls or calls.

Only ARC's controller and listener reach the API server, and only on port
6443, the port Talos serves it on. Cilium, the cluster's network layer, names
the API server by the address of the server it runs on. A rule naming the API
server with no port would therefore open every port of the control-plane
server, the kubelet's and the Talos API's among them. A job's pod and a package
cache reach no API server at all.

The policy picks each pod by a label it carries:

| Pod | Label | Who sets it |
|---|---|---|
| ARC's controller | `app.kubernetes.io/name: gha-rs-controller` | The kit's rendered Deployment |
| A scale set's listener | `app.kubernetes.io/component: runner-scale-set-listener` | ARC's controller, as it starts the listener |
| A job's pod | `app.kubernetes.io/component: runner` | ARC's controller, as it starts the job's pod |

A gateway serves the policy file byte for byte as the kit's tools image
carries it, so the file holds 6443 as plain text rather than reading it from
Talos. The runner
tests in `components/runners_test.go` check that number against the API server
port Talos sets in a control-plane node's configuration, as the kit renders it.

On a cluster installed with runner services, every node's kubelet starts
collecting unused images once 80% of a disk is in use, and evicts pods once
less than 15% of a disk is free for a minute. A
job's images and build caches fill a disk quickly, and an eviction stops a pod
gracefully where a full disk would stop the node. A node the kubelet marks with the
`node.kubernetes.io/disk-pressure` taint reads as not serving in the node
report, so the redundancy guard counts it as down.

## How a job gets cores of its own

A job's steps run in the runner container. When that container shares every
core of its node with the node's other pods, a step's timings vary with
whatever else runs there. The Linux command `nproc`, which prints how many
cores a process may use, then prints the node's cores rather than the job's.

Kubernetes counts CPU in thousandths of a core, so `1000m` is one whole core
and `250m` is a quarter of one. A container asks for whole cores when its CPU
request is a whole number of them, such as `1000m` or `2000m`.

Each worker of a cluster that runs CI jobs therefore runs the static CPU
manager policy once it has taken that setting, as
[How each node comes to run the kubelet settings](#how-each-node-comes-to-run-the-kubelet-settings)
explains. The policy is a kubelet setting that splits the node's cores in two:

1. A container of a `Guaranteed` pod that asks for whole cores gets those
   cores alone, and no other container runs on them.
2. Every other container shares the cores left over, which the kubelet calls
   the shared pool.

`nproc` in a step then prints the number of whole cores the runner container
asks for: 2 for a small job, 3 for a medium one and 4 for a large one, at the
requests `components/runner_sizes.go` sets. The Docker daemon asks for no whole
number of cores at any size, and neither do the three init containers that run
before the others start. `init-dind-externals` copies files from the runner
image into a shared volume, `npmrc` writes the npm configuration that names the npm cache, and
`docker-bridge-bypass` adds the iptables rules that
[How a job's own calls reach its containers](#how-a-jobs-own-calls-reach-its-containers)
describes. The Docker daemon and these three therefore run in the shared pool,
beside the node's other pods.

Every job waits for the copy `init-dind-externals` makes, so the copy may use
1500m of CPU, more than its single process can fill and less than the runner
and the Docker daemon reserve together at every size. It asks for no whole
number of cores, because the kubelet would then set cores apart for it on the
job's server.

Everything a job asks the Docker daemon to run, such as the instructions of a
`docker build`, a `docker run` container or a service container, runs inside
the daemon's own container. That work therefore never gets the runner
container's whole cores. It shares the daemon container's CPU and memory
limits, which each size's `dind` in `components/runner_sizes.go` sets with a
request equal to its limit. Those limits are the most that all of it may use
together. The work also never runs on more cores at once than the shared pool
holds. A large job's runner takes four of a cx43's 8 cores, so its daemon has
the other four to run on, up to its limit.

A Docker daemon puts each container it starts under the root of the cgroup
namespace it sees, the kernel's view of the resource groups that hold those
limits. The dind container is the one in each job's pod that runs that daemon.
containerd, the container runtime on every node, gives a privileged container
its node's namespace, and it gives an unprivileged one a namespace of its own,
as `internal/cri/server/container_create.go` in containerd v2.1.4 decides.

While `IsolateJobs`, the switch that runs each job in a user namespace of its
own, is off, the dind container is privileged. It therefore starts the daemon
through a short wrapper in `components/runners/scale-set.yaml`. The wrapper
first mounts the container's own cgroup as the root the daemon sees. Without
it the daemon would put its containers at the node's root, on every core and
outside every pod's limits. If that mount fails, the wrapper stops the
container rather than start the daemon at the node's root. While `IsolateJobs`
is on, the daemon is unprivileged and gets a namespace of its own, so it needs
no wrapper.

`TestDind_APrivilegedDaemonsContainerRunsOnlyOnTheCoresOfTheDindContainer`
in `dind_test.go` proves the wrapper on a Docker host. It starts
the dind container exactly as the scale set renders it, privileged and in the
host's cgroup namespace, as containerd would start it, and holds it to one
core. The test passes when a container that daemon starts can run on that one
core alone. A job on a pool's node has not yet run with the wrapper, which
stays unproven until a pool runs this release. With `IsolateJobs` on, the
daemon starts on Talos only under crun, as
[What a job's pod does on Talos](#what-a-jobs-pod-does-on-talos) explains.

The kubelet refuses the static policy unless some CPU is kept for the system,
so the shared pool never empties. Talos keeps 50m of CPU for the system on
every node, and the kubelet rounds that up to one whole core it keeps in the
shared pool. On a node of N cores, N minus one cores can therefore go to jobs.

The control-plane nodes keep the kubelet's default policy, `none`, under which
every container shares every core. No job runs there.

A cpx32 shows the arithmetic. It has 4 cores, so the kubelet keeps one in the
shared pool and three can go to job runners. The scheduler, which places pods
on nodes, offers pods the node's 4000m less Talos's 50m, so 3950m. That is
short of a fourth whole core, so the scheduler too places at most three whole
cores there. A small job's runner asks for two whole cores, so one small job
fits there and a second does not. On its own, a medium job's three whole cores
fit there as well.

A cx23 has 2 cores, so only one whole core can go to a job there. That is short
of a small job's two, whatever its 4 GB of memory would hold. The kit's health
check of the cluster therefore reads it unhealthy when its Cloud pool lists a
cx23, as the next section explains.

## How many jobs each scale set runs

Each size's scale set starts at most as many runners as its servers have room
for. Room, as the terms table says, is what a server has left for job pods
once the kit's DaemonSets have what they ask for. The cluster has two pools of
servers. The Cloud pool is the Hetzner Cloud servers the cluster orders and
removes as load changes. The dedicated pool is its dedicated servers, each a
machine rented whole from Hetzner's Robot service.

Two inputs bound the Cloud pool. They are parameters of the cluster's block,
whose operator is built on this kit. The person or org that subscribes to the
block sets them, and `pools.Parse` reads them. `cloudPoolServerTypes` lists the server types
the pool may order, and `cloudPoolMax` is the most Cloud servers the pool runs
at once.

`pools.RunnerRoom` works out the room and hands it to the runner inputs as
their `Room`. The robot cluster module, `operator/robotcluster`, which
builds and runs a cluster for each request the platform sends, calls it on
every subscribe, upgrade
and observe. It passes the Cloud workers the cluster runs and the newest node
report that read everything, and every plane of that request takes the one
room. It reads each server's figures from that report:

- Each type `cloudPoolServerTypes` lists offers what a serving node of that
  type last reported. Before any node of the type has reported, it offers the
  type's published size less what Talos keeps.
- The pool's locations are the Hetzner sites it orders servers in. A listed
  type that Hetzner sells in none of them for now still offers its room as
  above, because running out of stock must never remove a scale set or lower
  a maximum below the runners already running. The cluster's status detail,
  the sentence the observe gives about the whole cluster, notes the type while
  it lasts. The health fails only as the end of this section says. A listed
  type that Hetzner does not publish at all adds no room, and the status
  detail notes it too.
- Each dedicated server offers what its node, `robot-<server number>`, last
  reported. A robot cluster's dedicated server, when it has one, is its Robot
  worker, the Hetzner Robot server that joins the cluster as a worker, so the
  robot cluster module passes that worker under its node name. A dedicated server
  no node report names yet adds no room, and the status detail names it until
  a report does. A reported one that holds no job of any size adds no room
  and goes unnamed.
- From each server's allocatable CPU and memory, the kit takes away what the
  DaemonSets that run there ask for. Its whole cores are its allocatable CPU
  rounded down to whole cores, so a cpx32's 3950m gives three, the N minus one
  of the section before.

A job's size is small, medium or large, the three scale sets the list at the
top of this page names, and each size asks for its own CPU, memory and whole
cores. A server holds as many jobs of one size as the smallest of three
counts: the jobs its CPU holds, the jobs its memory holds, and the jobs its
whole cores hold.

The cluster autoscaler is the program that orders a Cloud server when a job
waits and removes one that stands idle. It tries the pool's types in the
order `cloudPoolServerTypes` lists them, and orders the first type whose
server holds the waiting job. For each size, the maximum counts the first
listed type that holds the job: `cloudPoolMax` times the jobs one of its
servers holds, plus each dedicated node's jobs. A roomier type further down
the list does not raise the maximum.

A third input, `cloudPoolMin`, is the number of Cloud servers the pool keeps
running with no job waiting, its steady servers. Those servers are of the first
type on sale. When that type holds no job of a size, those servers run
none of it, and the maximum does not take them off. A pool of at most 20 that
keeps one cpx32 and lists a cx43 second still reads 20 large jobs, while its
cx43s can run 19. Listing a type that holds every size first closes that gap.

The autoscaler keeps its servers in node groups, one for each type in each
location, and tries the groups in a ranked order. Beside it the kit runs a
group ranker, a small program that reads Hetzner's stock once a minute and
rewrites that order. A group whose type Hetzner sells nowhere in its own
location moves behind the groups of its kind, burst or steady, that Hetzner
sells, and back once Hetzner sells it again. The same type in another location
keeps its place.

The maximum does not drop when Hetzner stops selling the first listed type. It
goes on counting that type's room, so a sold-out type lowers no scale set's
maximum below the runners already running. While the type is sold out, the
maximum can therefore be more jobs than the servers the pool can order hold.
It can also be fewer jobs than they hold. A pool of at most 20 listing cpx32
and then cx43 keeps a maximum of 20 small jobs while Hetzner sells only the
cx43, though 20 cx43s could hold 40.

When Hetzner refuses an order, the autoscaler holds that node group back for
a while and orders from the next one. That is the same type in the pool's next
location, or the next type after its last location. The cluster's health then
reads unhealthy. A health that reads unhealthy carries a cause, a fixed text
the platform's catalogue lists, and a detail beside it. A refused order has
causes of its own, apart from the cause for too little room that the end of
this section sets out. The cause follows Hetzner's error, as
`RefusedOrderCause` in `scaling/scaling.go` maps it:

| Hetzner's refusal | The health's cause |
|---|---|
| The Hetzner Cloud project the servers belong to is at a limit, such as its server or core limit | "the project's server limit is reached" |
| The location has run out of the type | "the location has no capacity for the server type" |
| The token is invalid or may only read | "the project's Hetzner Cloud API token is invalid or lacks write access" |
| A rate limit, a server error or any other code | "the Hetzner Cloud API rate-limited the call or answered a server error" |

The detail names the refused node group and Hetzner's reason. The maximum
stays the figure the paragraphs above work out, and the refusal shows beside
it.

A cx43 shows the sum. It has 8 cores and 16 GiB, which is 16384Mi. Talos
reserves 50m of CPU and 384Mi of memory for the system, and the kubelet keeps
another 100Mi free before it evicts pods, as `ServerType.Offers` in
`controlplane/servertypes.go` counts. So a cx43 offers 7950m, 15900Mi and
seven whole cores. A burst member is a Cloud worker added for a burst of
load, labelled `mitstack.dev/burst`, as the table at the top of this page
says. The DaemonSets on a burst member ask 500m and 878Mi, as
the fit test in `rendered_set_test.go` prints, which leaves 7450m and
15022Mi. A small job asks 3400m, 6144Mi and two whole cores, so the CPU holds
two, the memory two and the cores three, and a cx43 holds two small jobs. A
Cloud pool of at most 20 that lists cx43 first therefore allows 40 small
runners. By the same count a cx43 holds two medium jobs, of 3450m, 6144Mi and
three whole cores, and one large job, of 7450m, 13312Mi and four whole cores.
A large job's CPU takes all a cx43 has left, though its whole cores would not.

A cx53, with 16 cores and 32 GiB, leaves 15450m, 31406Mi and 15 whole cores
by the same count, so it holds four small jobs or two large ones. A pool
listing cx43, cpx32, cx53 and cpx42 still allows 40 small runners, because the
cx43 comes first. A dedicated node whose room holds ten small jobs makes it 50.

A runner cluster's status detail opens with every scale set's maximum and
the servers behind it, in one short clause. The platform keeps only the first
300 bytes of a status detail, so the clause comes first and stays short,
leaving room for the nodes and their network, which follow it. The figures
after "holding" follow the sizes in the same order as the maxima: small,
medium, then large. The pool and node above read like this:

```text
runners at once: small 50, medium 50 and large 24, on 20 cx43 holding 2, 2 and 1 each and robot-1234567 holding 10, 10 and 4
```

When the type ordered differs by size, the clause names
each figure's type. Take a pool of at most 20 servers that lists a cpx32 and
then a cx43. A cpx32 holds one small or one medium job but no large one, so a
large job falls to the cx43. It reads like this:

```text
runners at once: small 20, medium 20 and large 20, on 20 servers each holding 1 as a cpx32, 1 as a cpx32 and 1 as a cx43
```

A clause for each dedicated server no node report has read comes next, such
as "robot-2999999 adds no room until a node report reads it".
`RunnerRoom.Capacity` in `components/runner_sizes.go` writes these clauses,
and the robot cluster module's observe puts all of them before the rest of
the detail.

The rest of the detail is the kit's account of a healthy cluster, in this
order: its nodes with their server numbers and addresses, the private
network, the gateways that route its traffic out, the default route, the API
and ingress load balancers, the Robot worker, the node report's reading, the
machine configuration, Argo CD's count of objects, the stock notes and the
autoscaler's size. For the kit's three-node test cluster that runs to 507
bytes on its own, so the platform kept it up to the ingress load balancer.
With the clauses in front it keeps it up to the API load balancer for a Cloud
pool alone, up to the default route with a reported dedicated server, and up
to the last gateway with an unread one. Each further unread dedicated server
takes 57 bytes more, and a real cluster's longer server numbers leave less.
The operator's own reply to the observe holds the whole detail.

A size no server holds renders no scale set, so no scale set ever renders with
a maximum of 0. A pool of cpx32s alone renders no large scale set, and a
workflow that names the large label waits for a runner that never starts.

The cluster reads unhealthy in three cases, all under the cause
`CauseRunnerRoomShort`, the text the runner cluster type in the platform
catalogue lists for this failure:

1. A size whose scale set renders has no server on sale that holds one of its
   jobs. A server on sale is a listed type some location of the pool sells
   now, or a dedicated node that has reported. Its jobs wait, because the pool
   cannot order a server for them.
2. A type the pool lists is too small for one small job, such as a cx23.
3. No server adds room for a small job at all, as when the pool lists only a
   type Hetzner does not publish.

The health's detail, the text beside its cause, names what a job of the size
asks and what each server offers. A line about a size starts with the size's
name, such as `large jobs wait`. The platform stores the cause, a colon and
the detail cut to 300 bytes in all, and the cause alone takes 281. So the
first size's name is what the platform's stored copy still shows. When the
medium and large sizes both fail, that copy names the medium size only, and
the full detail in the operator's reply names both.

The fix for the second and third cases is in the cluster block's inputs: list
a larger type in `cloudPoolServerTypes`, or raise `cloudPoolMax`. The first
case also clears on its own once Hetzner sells a type that holds the size.

Take a pool of at most 20 servers listing cpx32, cx43 and cx53, where a cpx32
holds no large job, a cx43 one and a cx53 two. The cx43 is the first listed
type that holds a large job, so the large scale set's maximum is 20. A type
keeps offering its room while Hetzner is out of stock of it, so the large
scale set keeps rendering with that maximum of 20.

While Hetzner sells no cx53, a cx43 on sale still holds a large job, so the
cluster reads healthy and its status detail notes the cx53. Once Hetzner sells
neither the cx43 nor the cx53, no server on sale holds a large job. The health
then fails with a detail that starts `large jobs wait`, while the cpx32 still
serves the small and medium jobs.

A size no server holds at all renders no scale set, so it still reads
healthy. Its jobs wait at GitHub, with no pod in the cluster, so no health line
names them.

## Which server a job goes to

Jobs fill one server before the next one is used. The servers a burst added
then stand idle sooner, and the autoscaler can remove them. Kubernetes on its
own does the opposite, since its scheduler prefers the server with the most
room left. On a cluster that runs CI jobs, the scheduler picks in this order:

1. Only servers with room for everything the job requests count. The taints
   and the rule that keeps jobs off the control plane hold here too.
2. Dedicated servers go first, then the steady servers, then the burst
   members.
3. Among servers of the same kind, the one that runs the most jobs goes first.
   A server with one job therefore goes before an empty one, even when the
   empty one is smaller.
4. Between servers that run as many jobs, a fuller server scores higher. The
   scheduler's other scores count here too, such as which server already holds
   the job's images.

Two parts make this work together. Each scale set in
`components/runners/scale-set.yaml` names the preferences on its job pods.
`fillingScheduler` in `nodeconfig/documents.go` gives them their weight, in the
scheduler's configuration on each control-plane node.

That configuration covers every pod of the cluster. Copies of a service that
must stand apart still do, and a preference to stand apart still counts for
more than filling a server. Two unrelated services may share a node more often.
A pod that prefers certain nodes now gets them even where its copies would
rather stand apart, while Kubernetes on its own weighs those two wishes the
same. No pod the kit ships prefers nodes that way except a job's, so this
concerns an app's own manifest. Copies that must not share a node need the
required form of the rule.

Filling the steady servers first also leaves less room on them. A pod such as
istiod runs on no burst member. When one of the steady servers is drained
while jobs fill the others, that pod waits until a job ends or a steady server
joins, even while burst members have room.

An Update brings both parts to a running cluster. The node rollout applies the
scheduler's configuration to one control-plane node at a time without a
reboot, and Talos restarts the scheduler there. A job already running stays
where it is. A cluster installed without runner inputs keeps the scheduler as
Kubernetes ships it, for the reason the next section gives for the kubelet.

`apiserver_scheduler_test.go` runs the pinned scheduler on the rendered
configuration against a real API server and checks this order.

## How each node comes to run the kubelet settings

The install alone decides whether a cluster's nodes run CI jobs. Every node
boots on a configuration the install renders: the control-plane nodes, the
dedicated worker, and the worker image every Cloud worker boots from, burst
members included. When the plane names runner inputs at the install, the
install renders the kubelet's CI settings into each of them.

The kit keeps no record of the install's choice outside the nodes, so a
rerender reads it back from the running node. A node that carries the disk
eviction settings takes the CI settings of the kit release an Update carries,
and a node without them takes none. An upgrade that names runner inputs on a
cluster installed without them therefore leaves every kubelet as the install
rendered it.

The table below is the one place this page names kit releases. It maps the
kit release the install ran to the settings it renders and to when a worker
comes to run the static policy.

| Kit release at the install | The kubelet's CI settings it renders | When a worker runs the static CPU manager policy |
|---|---|---|
| v0.117.0 or earlier, or any release on a plane without runner inputs | None | Never, since a rerender finds no disk eviction settings to read |
| v0.118.0 to v0.128.x | The disk eviction settings, on every node | A running worker, from the node rollout of the first Update onto v0.129.0 or later, with no reboot and no rebuild. A Cloud worker the cluster creates later, such as a burst member, boots from the install's worker image without the policy, and runs it from the first node rollout that reaches it |
| v0.129.0 or later | The disk eviction settings on every node, and the static CPU manager policy on each worker | From its first boot, since its configuration or the worker image it boots from carries the policy |

The platform sends an Update once the block release a subscription uses moves
to a newer one. The kit release that block release carries decides the row an
Update moves a running worker into.

A cluster in the first row takes the policy only from a new install. For a
running cluster, that means you delete it and create it again. mitstack sends
the operator an unsubscribe, which removes the cluster, and a later subscribe
builds it with runner inputs on a block release whose kit release sits in the
last row.

A removal deletes every Cloud resource that carries the subscription's labels,
as
[How a block drives the Cloud control plane](../README.md#how-a-block-drives-the-cloud-control-plane)
explains. Those include the worker image and the snapshot that holds the
cluster's keys. A block built on the robot cluster module also deletes the
cluster repository and releases the dedicated server, as
[A cluster with no dedicated server](../README.md#a-cluster-with-no-dedicated-server)
describes. `Cluster.Delete` in `operator/robotcluster/teardown.go` holds that
removal.

At a node rollout, Talos applies the new configuration without a reboot.
Talos stops the kubelet, deletes the CPU manager's state file
`cpu_manager_state` when the kubelet would refuse it under the new policy,
and starts the kubelet again. The kubelet refuses a state file written under
another policy, so without that step it would not start.

Kubernetes applies a CPU manager policy only to the pods the kubelet starts
after the change. Neither Talos nor the rollout drains the node first, which
would move its pods to other nodes before the change. A job pod already
running therefore keeps sharing its node's cores until it ends, and each later
job gets cores of its own.

### How you read which row a worker is in

The kubelet's running settings tell you the row. You read them through the
Kubernetes API's path to a node's kubelet, so you need a kubeconfig for the
cluster, for an account that may `get` the resource `nodes/proxy`. Run this
for a worker, with its node name in place of `<worker>`:

```bash
kubectl get --raw "/api/v1/nodes/<worker>/proxy/configz" | jq '.kubeletconfig | {evictionSoft, cpuManagerPolicy}'
```

| What it prints | What it means for the worker |
|---|---|
| `evictionSoft` null, `cpuManagerPolicy` `none` | The install rendered no CI settings, so the worker is in the first row and runs the policy only once the cluster is built again |
| `evictionSoft` set, `cpuManagerPolicy` `none` | The install rendered the disk eviction settings alone, so the worker is in the middle row and runs the policy once a node rollout of a kit release from the last row reaches it |
| `evictionSoft` set, `cpuManagerPolicy` `static` | The worker runs the policy |

The node report answers a narrower question, and needs no kubeconfig. The
kit posts it to the platform, which serves it at
`GET /v1/subscriptions/<id>/node-reports`. Each node's `machineConfig` in it
names the release the node's machine configuration was rendered from, by the
digest of that release's tools image. The tools image is the one container
image each kit release builds, which carries the kit's scripts and its
`machine-config` command. The report therefore shows whether a release's
node rollout has reached a worker. It cannot tell the row, since a node
without the disk eviction settings takes each later release's configuration
without them too.

### When the rollout reaches a worker created later

A burst member of a cluster whose install rendered the disk eviction settings
alone boots on the install's kit release. The node report names that release
as the source of its machine configuration, so the kit reads the member as
behind. The
member's jobs share its cores until a node rollout reaches it, which takes
these steps:

1. The kit waits for a node report it trusts: one made after the cluster's
   newest server was created, which names every node and reads each one
   Ready. Until then the cluster reads Unknown, and its status names the
   report it waits on.
2. The next subscribe commits the release's rollout file again, and its Job
   gives the member the release's configuration.
3. When the release's earlier Job already completed, that subscribe takes the
   rollout file out instead. Once a later node report no longer reads the
   earlier Job, the subscribe after it commits the file again, so the rollout
   reaches the member on the second subscribe.

The kit's observe names that step in the cluster's status, such as "the next
subscribe commits the release's machine configuration rollout", and the
platform sends a subscribe while the observe names a step. The kit does not
say when the platform observes the cluster after a node report arrives, so
this page cannot say how long a member runs without the policy.
[How an Update reaches each node's configuration](../README.md#how-an-update-reaches-each-nodes-configuration)
gives the rollout's full rules.

## Why the runner token stays on the control plane

The runner token lets its holder register runners in the organisation's
runner groups. A runner registered that way could take jobs queued by any
repository of the organisation. On a runner group that does not isolate its
jobs, a job's Docker daemon runs privileged. A job that escapes its pod can
then read whatever its node holds, including the service account tokens of
the pods beside it.

The kit therefore keeps the four pods that use the runner token on the
control-plane nodes, where no job's pod runs:

1. ARC's controller reads the token to register the scale set.
2. The listener holds the token while it waits for jobs.
3. The lease job writes a new token into the Secret every 30 minutes.
4. The node report reads the lease job's copy of it in
   `mitstack-runner-sweep-token` to remove dead runners.

Each of those pods selects the label Talos gives a control-plane node,
`node-role.kubernetes.io/control-plane`. When a plane sets `AppsOnWorkers`,
so its apps run on workers alone, Talos also gives each control-plane node a
NoSchedule taint under the same key, which keeps off every pod that has no
toleration for it. These four pods carry that toleration. The runner
pod's node affinity refuses the label. The account a job runs as mounts no
service account token, and no role bound to it reads the Secret, so it cannot
read the token through the Kubernetes API either.

Since a job never runs on a control-plane node, a cluster with runner services
needs at least one worker, or a Cloud pool that can add one, or every job
waits unscheduled. The plane does not refuse a cluster without either, since
it sees only the workers that exist and not how far the block's pool may grow.

On a runner group that does not isolate its jobs, this placement leaves two
paths open. Several components on every cluster, Argo CD's application
controller among them, hold cluster-wide roles that may read every Secret, the
runner token included. Argo CD's application controller selects only Linux
nodes, so it may run on a worker beside a job, and a job that escapes onto that
worker could use its account. Jobs from different repositories can also share a
worker, and a job that escapes may reach what that node holds for the other
jobs on it. A runner group that isolates its jobs closes the first path, as
[Where the readers of every Secret run](#where-the-readers-of-every-secret-run)
explains. Closing the second would take one job per worker.

## How a runner group isolates its jobs

A runner group can run each job's pod in its own user namespace. A user
namespace is a Linux feature that maps the users inside a pod onto other users
of its node, so root inside the pod is an unprivileged user on the node. The
switch is the runner inputs' field `IsolateJobs`, and it is off unless the
block sets it. Off, the job's Docker daemon runs privileged and shares its
node's users, as the sections above describe.

### What a job's pod runs with the switch on

The pod sets `hostUsers: false`, which gives it its own user namespace, and
`runtimeClassName: crun`, which runs its containers under crun. crun and runc
are two programs that start a container, and Talos starts each container with
runc unless a pod asks otherwise. The pod asks for crun, as
[What a job's pod does on Talos](#what-a-jobs-pod-does-on-talos) explains.
The scale set's manifest carries that `crun` RuntimeClass, the Kubernetes
object that names the runtime a pod runs under. Its Docker daemon runs with `privileged: false` and the settings in the table
below. A local test ran the daemon with all of them on kind, a Kubernetes
cluster whose nodes are Docker containers on one workstation, and then took
each setting away alone. Each row gives what failed without it.

Linux splits root's power into parts it calls capabilities, such as the power
to mount a filesystem, so a process can hold some of them alone. This section
uses the word capability only in that Linux sense. Seccomp is the kernel's filter of the system calls a process may make, and
AppArmor is a kernel profile of the files and actions a process may use.

| Setting on the `dind` container | What failed without it in the local test |
|---|---|
| `procMount: Unmasked`, which leaves the paths Kubernetes masks in `/proc` readable | `docker run` failed with "failed to disable IPv6 on container's interface eth0" |
| The added capability `SYS_ADMIN` | The image's start script failed with "mount: permission denied" |
| The added capability `NET_ADMIN` | The daemon stopped with "failed to create NAT chain DOCKER" |
| The added capability `SYS_PTRACE` | `docker exec`, and with it a service container's health check, failed with "failed to open /proc/<pid>/ns/ipc: Permission denied" |
| `seccompProfile` of type `Unconfined` | Under `RuntimeDefault`, `docker run` failed with "unable to join session keyring" |
| `appArmorProfile` of type `Unconfined` | Nothing, since the test never ran without it: its nodes had no AppArmor to enforce |

With these settings, `docker run`, `docker build`, `docker exec` and a
service container with a published port all worked in the local test. In that
local test, under runc, a workflow step that runs `docker run --privileged`
failed, since the daemon could not mount the kernel's `/sys` for that
container:

```text
docker: Error response from daemon: failed to create task for container: failed to create shim task: OCI runtime create failed: runc create failed: unable to start container process: error during container init: error mounting "sysfs" to rootfs at "/sys": mount src=sysfs, dst=/sys, dstFd=/proc/thread-self/fd/14, flags=MS_NOSUID|MS_NODEV|MS_NOEXEC: operation not permitted
```

Under crun on Talos, `docker run --privileged` starts, and
[What a privileged container reaches under crun](#what-a-privileged-container-reaches-under-crun)
says what it can reach.

### What each worker holds with the switch on

A Talos machine configuration is a list of documents, each of a type that
names what it sets, such as `SysctlConfig` for the kernel's settings. With the
switch on, each worker's machine configuration carries two more documents. The
control-plane nodes carry neither, since no job runs there.

Containerd is the runtime that starts every pod's containers on a node. runc
and crun are the programs it can start each container with, and a job's pod
picks crun. The second document changes how containerd runs crun. A
`CRICustomizationConfig` adds lines to containerd's own configuration file,
and `cgroup_writable` is containerd's option that lets a container write its
own cgroup.

| Document | What it sets | Why a job's pod needs it |
|---|---|---|
| `SysctlConfig` | The kernel setting `user.max_user_namespaces` to `11255` | Talos's kernel hardening sets the limit to 0, so the kernel would give no pod a user namespace. 11255 is the value Talos's guide to user namespaces sets |
| `CRICustomizationConfig` named `mitstack-job-isolation` | crun's `cgroup_writable = true` in containerd's configuration | crun then gives a pod's container a cgroup it may write, which the Docker daemon needs to start a container. A cgroup is the kernel's group that limits a set of processes' CPU and memory |

Talos ships no crun in its image. With the switch on, the worker image also
carries Talos's `siderolabs/crun` system extension, an add-on that Talos's
image builder writes into the image and that adds containerd's `crun` runtime.
The section
[How a worker comes to carry crun](#how-a-worker-comes-to-carry-crun) says
how.

Talos restarts containerd whenever a `CRICustomizationConfig` is applied,
changed or removed, as its reference for that document says. Whether that
restart stops a job running on the worker is an open question, which
[Open questions about isolated jobs](#open-questions-about-isolated-jobs)
names.

These pages of Talos v1.14, the release the kit pins, describe both
documents and the limit:

- [SysctlConfig](https://docs.siderolabs.com/talos/v1.14/reference/configuration/runtime/sysctlconfig)
- [CRICustomizationConfig](https://docs.siderolabs.com/talos/v1.14/reference/configuration/cri/cricustomizationconfig)
- [Talos's guide to user namespaces](https://docs.siderolabs.com/kubernetes-guides/security/usernamespace),
  whose value Talos's own test patch `hack/test/patches/usernamespace.yaml`
  sets too
- [Talos's page on customising containerd](https://docs.siderolabs.com/talos/v1.14/configure-your-talos-cluster/images-container-runtime/containerd.md)
- The hardening itself, the function `GetKernelParams` in
  `pkg/kernel/kspp/kspp.go` of the Talos v1.14.4 source, which sets
  `user.max_user_namespaces` to 0

### How a worker comes to carry the documents

The install alone decides whether the workers carry them, as it decides the
kubelet's CI settings. The install renders both documents into the dedicated
worker's configuration and into the worker image. Every Cloud worker boots
from that image, so a steady Cloud worker and a burst member carry them
alike. A rerender reads the switch back from the `mitstack-job-isolation`
document on the node. It refuses a node that holds a `CRICustomizationConfig`
under any other name, since the rerender would drop it.

The scale set follows the plane's runner inputs instead. Each subscribe
renders the cluster's manifests from them and commits any change for Argo CD
to apply, once every gateway serves the images they name. An upgrade that sets
the switch on for a cluster installed without it therefore changes the job
pods at its next subscribe, while every worker still lacks both documents.

What such a pod does then follows from the source of Talos, containerd and
Linux, and nobody has tried it on a cluster. Without the `SysctlConfig` the pod
does not start, because the kernel allows no new user namespace. Without the
`CRICustomizationConfig` alone, the pod starts in its own user namespace, but
its Docker daemon cannot start. In neither case does the job run without
isolation.

An upgrade that sets the switch off returns the scale set to its privileged
daemon. Each worker keeps both documents, since nothing removes them. A
rerender reads the switch back from the node and renders both again.

For a running cluster, the switch therefore takes effect on every worker
only from a new install. You delete the cluster and create it again, as
[How each node comes to run the kubelet settings](#how-each-node-comes-to-run-the-kubelet-settings)
describes.

### How a worker comes to carry crun

`tools/crun.env` pins three images by digest. The first is the crun extension
itself. The other two are installers, the image a Talos node upgrades itself
from: one for Hetzner Cloud servers and one for dedicated servers, which Talos
calls `metal`. Sidero Labs' Image Factory, its service that builds Talos
images with chosen extensions, builds both installers from one schematic. A
schematic is the Image Factory's list of the extensions an image carries, and
this one lists crun alone. The file stays apart from
`tools/tools.env`, which `gateway.Render` copies whole into each gateway's
start-up configuration, so a gateway's `tools.env` holds no crun pin. The crun
installer reaches a gateway only as one more image in its mirror list, as the
item below on the cluster's mirror says.

- With the switch on, the install hands the worker builder the extension. A
  builder is the short-lived server that writes a node image to its disk. The
  worker builder's `build-image.sh` passes the extension to Talos's image
  builder. The control-plane builder gets none, so the control-plane image
  stays the plain one.
- With the switch on, a dedicated worker carries crun and upgrades through
  the dedicated crun installer. The image server, the short-lived server that
  builds a dedicated worker's image and serves it to the worker, passes the
  same extension to Talos's image builder. The kit refuses to render the image
  of a worker of an isolating cluster, a cluster with the switch on, that
  lacks the extension, naming the worker, before any server is ordered.
- With the switch on, the cluster's mirror holds both crun installers beside
  the plain ones.
- The node rollout reads each node's extensions. A node carrying crun upgrades
  through the crun installer pinned for its kind of server, Hetzner Cloud or
  dedicated. On an isolating cluster, every worker does too, so a worker an
  earlier release installed without crun takes it at its next Talos upgrade.
  The upgrade brings only the crun extension. The two documents of
  [What each worker holds with the switch on](#what-each-worker-holds-with-the-switch-on)
  come only from an install with the switch on. A worker installed with the
  switch off therefore runs no isolated job after the upgrade either, until
  it is installed again, as
  [How each node comes to run the kubelet settings](#how-each-node-comes-to-run-the-kubelet-settings)
  describes. A dedicated worker that an earlier release installed with the
  switch on holds both documents but no crun, since those releases pinned no
  crun installer for dedicated servers. After the upgrade it holds crun and
  both documents. No test has run an isolated job on such a worker, so
  whether it runs one without a new install is unproven.
  Every other node upgrades through the plain one. A node that needs a crun
  installer on a kind of server the kit pins none for stops its zone's
  rollout before any node changes.
  A zone is the group of nodes in one Hetzner location, which the rollout
  upgrades together.

Three limits apply:

- A cluster that sets the switch off after its workers carry crun keeps crun
  on those workers, while its mirror stops holding the crun installer. When
  the node rollout next moves such a worker to a newer Talos release, it still
  names the crun installer. Whether the worker can pull it then is untested,
  and the rollout stops at a node that cannot pull its installer.
- A running pool's workers keep the extensions they booted with, so an
  existing isolating pool's workers take crun only when they are created
  again or upgraded to a newer Talos release. Until then its job pods ask for
  crun on workers without it, so the pool runs no job. Under runc those pods
  ran no job either, since their daemon could not start.
- Sidero Labs lists `siderolabs/crun` in the extra tier of its extensions,
  which a community maintainer keeps rather than Sidero Labs itself.

### How a dedicated worker proves isolation before it takes jobs

A dedicated worker is a worker on a Hetzner dedicated server, rented whole,
rather than on a Hetzner Cloud server. A Cloud worker boots from the worker
image, which the install built and checked once for every Cloud worker. A
dedicated worker boots from an image built on its own server, on hardware no
test ran. So on a cluster with the switch `IsolateJobs` on, the kit sends no CI
job to a dedicated worker until the worker itself shows that an isolated job's
pod starts there. An isolated job's pod is one that runs under crun, the
container runtime the earlier sections install, in its own user namespace.

That is why, with the switch on, a dedicated worker joins the cluster carrying
the taint `mitstack.dev/job-isolation-unproven`. The taint keeps a job's pod
off the worker, since that pod holds no toleration for it. The parts the kit
runs as one instance per zone do hold one, since the node rollout that lifts the
taint waits for each of their instances to serve. The kubelet adds a
taint of its configuration only when it first registers the node with
Kubernetes. A taint that is lifted therefore stays lifted when the worker
reboots. A Cloud worker and a control-plane node never carry this taint, and
nor does any node of a cluster with the switch off. Their configuration is
unchanged from earlier releases.

The operator lifts the taint in four steps:

1. It reads the taint in the newest node report. A worker carrying it counts
   as not yet running the release, so the operator's observe reads the
   cluster's state as unknown and names the worker as joined held back from
   CI jobs.
2. The next subscribe starts the node rollout of the worker's zone, as it
   does for a node on an earlier release. The rollout upgrades the worker's
   Talos to the release the kit pins, through the installer that carries crun,
   even when the worker already runs that release. The upgrade reboots the
   worker, and the rollout waits until it sees the worker boot again.
3. The rollout then starts a small pod on the worker under crun and in its own
   user namespace, as an isolated job's pod runs. The pod exits at once.
4. Once that pod completes, the rollout deletes it and lifts the taint, and
   the worker takes CI jobs.

When the worker does not boot again, the rollout stops and names why, and its
next attempt upgrades the worker again. When the pod is refused or does not
complete, the rollout fails with no further attempt, since each attempt would
reboot the worker again. Either way the worker keeps the taint, and the
observe names the worker and why the rollout failed.

Meanwhile the Cloud workers take every job, as long as they carry crun
themselves, which the limits above describe. A failed check therefore holds
back only the dedicated worker.

The check proves that crun starts a container in a user namespace on the
worker. It does not start a job's Docker daemon, so the first CI job on the
worker is what proves that the daemon starts there.

When the switch is turned off on a cluster whose worker still carries the
taint, the observe names the worker as carrying it. The node rollout of its
zone then lifts the taint with no upgrade and no pod, since no job runs
isolated.

### How a block reads whether every worker isolates its jobs

A block built on the robot cluster module calls `Cluster.IsolatesJobs`, for
instance to publish to the blocks that use its runners whether a job that holds
a credential may run on them. It answers true only while the switch is on and
the newest node report shows three things of every worker:

- The node's `extensions` in the report names `crun`, the Talos extension of
  [How a worker comes to carry crun](#how-a-worker-comes-to-carry-crun).
- The worker runs the machine configuration of the kit release the block
  carries.
- The worker does not carry the taint `mitstack.dev/job-isolation-unproven`.

A worker known to lack crun makes the answer false, and the answer names each
such worker. It is false whatever the other workers read, and also while an
Update is still to give that worker crun, so a block asks again afterwards. With
the switch off, or on a cluster with no runners, the answer is false and no
report is read.

The answer covers the workers in the newest report. A worker that joined after
it counts from the next report on, and a cluster with no worker at the moment
answers true. No job runs without isolation on a worker the answer has not
counted. Every job's pod asks for crun, and Kubernetes
[fails a pod](https://kubernetes.io/docs/concepts/containers/runtime-class/)
whose runtime the node does not have. A new Cloud worker can lack crun only when
a kit before 0.168.0 built the cluster's worker image and no Update has rebuilt
it since.

A worker that is not yet proven, or that nobody has read, proves nothing either
way. In these cases the call therefore returns block-kit's `handler.Wait`, an
error that says the answer is not known yet, and never false:

- a worker still runs another release's machine configuration, as each one does
  while it waits for its rollout
- a worker still carries the taint, so it takes no CI job yet
- a worker has just joined, so its node names no machine configuration yet.
  Talos writes that annotation and the extension labels in one update after the
  kubelet registers the node
- the platform does not hand over the reports, and the wait then names why
- no report without a failed read has arrived, or the newest one is more than 15
  minutes old
- the report lists no node
- the report lists a worker without its extensions, as an earlier kit release
  does

A block that reads the answer while it subscribes or updates passes the wait on,
so that subscribe or Update stays open until the answer is known. When the
Update replaces the workers, it stays open until the last one is replaced. A
worker whose server is gone counts as it last read, until its Node object is
deleted and a newer report has arrived.

The report does not show the two documents of
[What each worker holds with the switch on](#what-each-worker-holds-with-the-switch-on),
`SysctlConfig` and `CRICustomizationConfig`. A worker that has crun and lacks
only those documents is therefore not detected, and the call answers true for
it. The call assumes the cluster was installed with the switch as it stands
now, since a rerender never adds the documents to a running node. Set
`IsolateJobs` when the cluster is created and do not change it on a running
cluster. The kit does not refuse that change itself, so a block that calls this
must refuse it.

### What a job's pod does on Talos

On Talos v1.14.7, a job's pod with the switch `IsolateJobs` on runs no job
under runc, because its Docker daemon cannot start. That is why the pod runs
under crun. A two-node cluster of that release ran one such pod under runc,
its worker carrying the `SysctlConfig` and runc's `cgroup_writable`. The
daemon stopped on each of its restarts:

1. The start script of the `docker:dind` image makes a cgroup named `init` under
   `/sys/fs/cgroup`, to move its own processes into, and the kernel refuses it
   with "Permission denied".
2. containerd mounts the container's cgroup writable, as `cgroup_writable`
   asks. The cgroup's directory and files still belong to a user outside the
   pod's user namespace, which `ls -ln` inside the pod reads as 65534, so root
   in the pod may not write them.

The daemon started without the script fails the same way at its first
container, with "unable to apply cgroup configuration: mkdir
/sys/fs/cgroup/docker: permission denied".

The steps below explain why runc does not give the cgroup to the pod's root.
They are read from runc's source code and not tested, so they are the
likeliest cause and not a proven one:

1. runc asks for the cgroup to be handed to the user the pod's root maps to,
   when a container has its own view of the cgroups, a writable cgroup mount
   and a user mapping. runc's `specconv` package makes that request.
2. runc can manage cgroups through systemd or by writing the cgroup files
   itself, which it calls the cgroupfs driver. containerd's runc settings on
   the node do not turn on `SystemdCgroup`, so runc uses the cgroupfs driver.
3. runc takes its cgroup code from the library `opencontainers/cgroups`. Its
   cgroupfs driver hands the cgroup over from library version v0.1.1 on, in
   [the commit "fs2: support OwnerUID"](https://github.com/opencontainers/cgroups/commit/a10cc08db8a6).
   The node's `/bin/runc` is built on v0.1.0, as `go version -m` reads it.
4. runc v1.6.0 is the first runc release whose list of libraries, its
   `go.mod`, names a version that new. Talos v1.15.0-beta.1 still ships runc
   1.5.3, which names v0.1.0.

If that reading holds, the isolated daemon starts under runc on a Talos that
ships runc v1.6.0 or later, unless another route hands the cgroup over.

crun runs the same pod differently. On the same cluster, the worker took the
`siderolabs/crun` system extension, and containerd's `crun` runtime took
`cgroup_writable`. In a pod run under crun, `ls -ln` reads the cgroup's
directory as owned by 0, and `mkdir` in it succeeds, so the daemon starts.

Those runs came before the kit rendered crun itself. On 1 December 2026, a
scratch cluster of Talos v1.14.7 built afterwards from the kit's own render
ran job pods rendered from the kit's scale set. It had one control-plane
node built from the plain image and one worker built with the crun extension. Its jobs
ran these steps under crun:

- `docker build`, and a `services:` Postgres container that a query reached
- `docker exec` into a running container
- a Testcontainers Postgres test under Node 22, where Testcontainers is a
  library that starts a throwaway container for a test
- a Playwright test inside a `container:` job, where Playwright drives a web
  browser

Each job's containers read a `uid_map`, the file that shows which node users
a user namespace maps onto. Each job's map held 65,536 users of its own,
which no other job shared.

The scratch cluster never ran the node rollout. The rollout's reading of a
node's extensions, an upgrade through the crun installer, and the mirror
holding that installer are proven only by tests against a stand-in for
`talosctl`, Talos's command-line client.

### What a privileged container reaches under crun

A step's `docker run --privileged` container stays inside the job's user
namespace, so its root is an unprivileged user on the node. It holds the
capabilities the `dind` container holds and no more: Docker's default set with
`SYS_ADMIN`, `NET_ADMIN` and `SYS_PTRACE`. The scratch cluster's jobs tried
each of the following from such a container, with `--pid=host` and
`--net=host`, which ask Docker to share the pod's process list and network.
In the table, `/dev/mem` is the node's physical memory, `nsenter` enters
another process's namespaces, and `kernel.core_pattern` is the kernel setting
that names the program it runs when a process crashes.

| What the container tried | What happened |
|---|---|
| Make a device node for any of the node's 14 block devices, or `/dev/mem` | The kernel refused with "Operation not permitted", since a user namespace may make no device node |
| List the node's devices | `/dev` holds only the container's own pseudo-devices, and no disk |
| Read the kubelet's directory, even after `nsenter` into process 1's mount namespace | `/var/lib/kubelet` does not exist there |
| List the node's processes | `--pid=host` shows the job's own daemon, 7 processes, and neither the kubelet nor containerd |
| Read another job's planted fake credential | Nothing of the other job showed, in the workspace or on the disk |
| Write `/proc/sysrq-trigger`, `kernel.core_pattern`, `kernel.sysrq`, `vm.drop_caches` or a sysfs file | Refused with "Permission denied" |
| Load a kernel module | `modprobe` found no such module under the node's `/lib/modules`, so loading was not tried |
| Mount a cgroup v1 hierarchy | The mount failed with "Invalid argument" |
| Call the kubelet on port 10250 at the node's address | HTTP 401 |
| Call the Talos API on port 50000 at the node's address | The TLS handshake ends in "certificate required", and the job holds no client certificate |
| Read a service account token, or list the API server's secrets | No token is mounted, and the API server answers 401 |

The container could change only what its own namespaces hold: a network
setting and a network link in the pod's own network, a `tmpfs` mount, a
cgroup under its own cgroup, and a user namespace nested inside its own.

That run's cluster used flannel, the network plugin Talos's release ships,
in place of the kit's Cilium, and it had no network policy. Its network rows
therefore show what an unfiltered pod reaches. There, Hetzner's metadata service at
169.254.169.254 answered a job with the server's id, name, location, network
configuration and public keys. A second run used Cilium with the kit's
policies in `components/runners/runners.yaml` and
`components/metadata/metadata-block.yaml`. In it, the runner container, a
plain container, a privileged container and a job container each failed to
reach the metadata service, and each still reached GitHub.

The kernel stays the one boundary between a job and its node. A flaw in the
kernel's user namespaces would cross it, which a virtual machine per job
would not.

The local kind test described above passed with containerd 2.3.4 and runc
1.4.3. Whether its containerd drove runc's systemd driver there is not
established.

Kubernetes keeps the tail of the daemon's log as the message of each failed
run, since the `dind` container sets `terminationMessagePolicy:
FallbackToLogsOnError` with the switch on. The node report carries that
message, as
[the README's section on runner pods](../README.md#how-the-report-carries-why-a-runner-pods-container-failed)
explains.

`docker exec` worked in that job with `SYS_PTRACE`, though Talos's hardening
sets `kernel.yama.ptrace_scope` to 2.

### Where the readers of every Secret run

A job's pod runs on any worker, so the control plane is the one place no job
runs. `IsolateJobs` is the setting a block passes talos-cluster-kit, the kit
this guide describes, for its runners, the self-hosted runners that take an
organisation's GitHub Actions jobs. It makes root inside each job's pod an unprivileged user
on its node, as
[How a runner group isolates its jobs](#how-a-runner-group-isolates-its-jobs)
explains.

In this guide, as in the kit's README, the release means the kit's render for
one cluster. It is the set of component manifests the kit commits to the
cluster's repository, the Git repository Argo CD syncs that cluster from. It
is not a block's release. With `IsolateJobs` on, the release moves to the
control plane every pod of the default set whose service account may read the
Secrets of every namespace. The default set is the components every cluster
the kit builds runs. A job that escapes its pod onto a worker then finds none
of those pods' tokens on that node.

This guide calls such a pod a reader of every Secret. Where it runs matters
because its token opens every namespace's Secrets to whoever holds it, so a
reader on a worker hands those Secrets to any job that escapes onto that
worker. Three pods of the default set are readers of every Secret, each
through the ClusterRole its chart ships. A chart is the upstream project's
package of Kubernetes manifests, which the kit keeps under `components/`. The
CloudNativePG operator is the controller that runs each app's PostgreSQL
database.

| Pod | Manifest | What its ClusterRole grants |
|---|---|---|
| Argo CD's application controller | `components/argocd/argocd.yaml` | Every verb on every resource, through `argocd-application-controller` |
| The CloudNativePG operator | `components/cloudnative-pg/cloudnative-pg.yaml` | Reading and writing Secrets, through `cloudnative-pg` |
| istiod | `components/istio/istiod.yaml` | `get`, `list` and `watch` on Secrets, through `istiod-clusterrole-istio-system` |

The hosting set is the extra components a cluster that runs mitstack's own
platform carries. Its readers of every Secret stay where they are, as the
third open question below says.

The Sealed Secrets controller may read every Secret too. It is no part of the
default set. A plane with an autoscaler, or one whose worker outside Hetzner
Cloud waits on the image server, seals the Hetzner token, so it already runs
that controller on the control plane.

Each of the three pods selects `node-role.kubernetes.io/control-plane` and
tolerates its NoSchedule taint, so it runs on a control-plane node alone. A
one-node control plane runs one copy of each. A control plane with a node in
each of three zones runs three copies of the operator and three of istiod, one
per zone, since the release runs one copy of each in every zone that may take
them. Argo CD's application controller runs as one copy, which starts on another
control-plane node when its own is lost, as
[the README explains](../README.md#the-parts-of-which-one-instance-acts-at-a-time).

When a Deployment's pod template changes, Kubernetes by default starts the new
pod first and stops the old one only once the new one is ready. On a cluster
that isolates its jobs, the CloudNativePG operator's rollout stops its old pod
first instead, whether the control plane has one node or three. That rollout
is the Deployment strategy `maxSurge: 0` and `maxUnavailable: 1`, or 2 over
three zones. The first value lets no pod start beyond the Deployment's copy
count, and the second lets a pod stop, so Kubernetes stops an old pod before it
starts its replacement.

The rollout matters at the Update that first moves the operator from workers
onto the control plane. An Update is the call, made through mitstack, that
moves a running cluster onto a new kit release, a published version of the
kit such as 0.256.0. A zone is a Hetzner location
such as fsn1, and a worker and a control-plane node may stand in the same one.
Before that Update, the operator ran on workers in two or more zones, and an
earlier kit release may have given each of its pods a pod
anti-affinity. A pod anti-affinity is a rule that keeps a pod out of any zone
where another copy runs. The old pod left on a worker still carries that rule
during the move.

The scheduler also holds a running pod's required anti-affinity against each
new pod its label selector matches. Every pod of the operator's Deployment
carries those labels, so the new pod stays out of the old pod's zone while the
old pod runs. That holds even on a one-zone control plane, where the new
release gives the new pod no such rule.

Take a one-node control plane in fsn1, with the old pod on a worker in fsn1.
The new pod may run only on the control-plane node, and the old pod's rule
keeps it out of fsn1, so it waits until the old pod stops. With the default
rollout the old pod stops only once the new one is ready, so neither moves.
With the stop-first rollout the old pod stops at once, and the new pod then
starts on the control-plane node.

The kit's zone spread is the step that runs one copy of a controller in each
zone, up to three. It is `Set.ControllersAcrossZones` in `components/zones.go`,
where `Set` is the kit's type for the manifests of one release, the ones the
kit commits to the cluster's repository. The spread skips a controller whose
nodes lie in fewer than two zones. In that case
`Set.SecretReadersOnControlPlane`, the placement on the control plane
described below, sets the stop-first strategy. On a control plane in two or
more zones the spread runs and sets the stop-first strategy too, so every control
plane stops the operator's old pod before it starts the new one.

istiod, the control program of the Istio service mesh, keeps the rollout its
chart declares on a one-node control plane. There its topology spread
constraint, whose `matchLabelKeys: [pod-template-hash]` compares a pod only
with pods made from the same pod template, lets no old istiod pod block a new
one. Over two zones or more it takes the zone rule and the stop-first strategy,
as [the README explains](../README.md#how-istiod-keeps-a-copy-when-a-node-is-lost).

On a one-node control plane, the three pods add 600m of CPU and 2176Mi of
memory to what that node's pods ask for. istiod asks for 500m and 2048Mi, the
operator for 100m and 128Mi, and Argo CD's application controller for nothing.
The kit's own pods on that node already ask for about 900m and 1654Mi in their
manifests, which brings the node to about 1500m and 3830Mi. A cpx32
control-plane node's report reads 3950m of CPU and 7286040Ki, about 7115Mi, of
memory it can hand out, so the pods fit by what they ask for. Talos's own
control-plane pods, such as etcd and the API server, ask for a further share
the kit does not read, and no cluster has yet measured what the application
controller uses.

`Set.SecretReadersOnControlPlane` in `components/secretreaders.go` moves the
readers onto the control plane in the set of manifests a release commits.
`Plane` in `controlplane/` is the kit's type that describes one cluster to
build, and its method `Plane.Release` renders the release that cluster takes. It
calls `SecretReadersOnControlPlane` only for a cluster with `IsolateJobs` on.

`spreadManifests` in `components/zones.go` lists each controller the zone
spread runs in one copy per zone, and marks those that keep their chart's rollout. A
reader the list names, and does not mark as keeping its chart's rollout, gets
the stop-first strategy on the control plane too. The list therefore stays the
one place that says which controllers roll out that way. Of the three readers,
the list names only the CloudNativePG operator.

Three tests cover this section:

1. `TestSecretReadersOnControlPlane_StopsTheCloudNativePGOperatorsOldPodBeforeItsNewOneNeedsAControlPlaneNode`
   in `components/secretreaders_test.go` asserts the operator's stop-first
   strategy on a control plane in one zone and in three, and that istiod
   keeps its chart's rollout.
2. `TestRelease_RunsEveryPodThatMayReadEachNamespacesSecretsOnTheControlPlaneOfAPlaneThatIsolatesJobs`
   in `controlplane/release_test.go` asserts where the readers run. It finds
   them from the release's roles and bindings, the Kubernetes objects that
   grant each service account its access, so a new reader fails it.
3. `TestRelease_APlaneThatDoesNotIsolateJobsCommitsTheRecordedFiles`, in the
   same file, asserts that two planes with `IsolateJobs` off still render the
   release recorded for them. The recorded files, called golden files, hold
   each plane's expected render byte for byte. They are
   `controlplane/testdata/release-one-node-runners.golden`, for a one-node
   plane with runner services switched on, and
   `controlplane/testdata/release-default.golden`, for a three-node plane. The test fails if the render differs from either file
   by a single byte.

### Open questions about isolated jobs

Three questions stay open:

1. Whether containerd's restart stops a job running on a worker. The restart
   happens when a running worker takes a changed `CRICustomizationConfig`,
   which the node rollout can bring when it applies a new release's
   configuration to each node.
2. Whether the pod needs the `appArmorProfile` of type `Unconfined` on
   Talos, since the test's nodes had no AppArmor.
3. Where the hosting set's readers of every Secret run on a cluster that also
   isolates jobs. cert-manager, External Secrets, the Barman Cloud plugin, the
   Sealed Secrets controller and Traefik hold such roles, and `IsolateJobs`
   leaves them where they are. The Sealed Secrets controller already runs on
   the control plane of a plane that seals the Hetzner token. Traefik runs on every node, so the control
   plane alone cannot hold it.

## How a job's containers reach the network

A container that Docker starts inside a job, such as a step of an image build
or a service container, sends its traffic through one of Docker's bridges in
the job's pod. A bridge is a network device the Docker daemon creates:
`docker0` for its default network, and one whose name starts with `br-` for
each custom network, such as the one a job with `services:` gets.

A job's pod sits in the cluster's service mesh, a layer that wraps each TCP
call between pods in mutual TLS, an encrypted connection in which both ends
present a certificate. The mesh is Istio, run in its ambient mode, which adds
no container to a pod, as
[the README's mesh section](../README.md#how-every-call-between-pods-proves-who-makes-it)
explains. Istio's CNI agent, its Container Network Interface plugin, runs as a
pod on each node and sets up each new pod's network for the mesh. It does so
by writing rules into the pod's packet filter.

The packet filter is the kernel's set of rules for the packets a pod sends and
receives, and iptables is the tool that writes them. The iptables manual
groups those rules into tables, and each table into chains. A chain is a list
of rules that a packet is checked against in order. Istio's redirect sits in
the nat table, which the manual says "is consulted when a packet that creates
a new connection is encountered". For that table, the manual describes the
built-in chain `PREROUTING` as "for altering packets as soon as they come in",
and `OUTPUT` as "for altering locally-generated packets before routing". A
packet that a container sends comes into the pod's network through a bridge,
so it meets `PREROUTING`. A packet that the job's own step sends is generated
in the pod, so it meets `OUTPUT`.

At Istio 1.32.1, the release the kit installs, `cni/pkg/iptables/iptables.go`
hooks Istio's own chain `ISTIO_PRERT` into `PREROUTING`. That chain sends each
arriving TCP packet to what the code calls ztunnel's inbound plaintext port,
the port where Istio takes calls into the pod. The run described below listed
that port as 15006. A mark is a number the kernel can attach to a packet, and
Istio's is `0x539`. That redirect leaves four kinds of TCP packet alone:

1. a packet from the address Istio gives the node's health probes,
   169.254.7.127
2. a packet for port 15008, where ztunnel delivers a call already wrapped in
   mutual TLS, as the README's mesh section says
3. a packet for the pod's loopback address
4. a packet that carries Istio's mark

A container's packet arrives through a bridge, so that redirect treats it as a
call into the pod, although the container is sending it out. The hand run
below tests whether letting that traffic out instead fixes the failures.

A workflow run tried this by hand,
[run 45271994946](https://github.com/mitstack-eu/mit6635-scratch/actions/runs/45271994946)
in the repository `mitstack-eu/mit6635-scratch`. Its job ran on a pod of the
runner group `mitstack-runners`. Its steps ran
`iptables -t nat -I ISTIO_PRERT ...` inside the runner pod. For each of two
interface names, `docker0` and `br-+`, they inserted a pair of rules at the
head of the chain: one sends TCP packets arriving on that interface to port
15001, Istio's port for a pod's outgoing calls, and one is a `RETURN` after
it. The chain as found held no rule for a virtual interface, so the annotation
played no part in the run, and the run shows what the rules do and nothing
about the annotation. The run tried cases a to e first with the pod's rules as
Istio wrote them, then with both pairs inserted, the one for `docker0` and the
one for `br-+`. It tried case f only with both pairs inserted:

| Case | What it fetched | Istio's rules alone | With both pairs inserted |
|---|---|---|---|
| a | A container on Docker's default network fetches `https://deb.debian.org/debian/dists/trixie/InRelease` over HTTPS | `Send failure: Broken pipe` | 200 |
| b | A container on a custom network fetches the same address over HTTPS | `Send failure: Broken pipe` | 200 |
| c | A container on the custom network calls another container by name, `http://srv:8080/index.html`, over plain HTTP | `Connection reset by peer` | 200 |
| d | The job's own step calls a container's published port, `http://127.0.0.1:18080/index.html` | 200 | 200 |
| e | The job's own step fetches the address of case a over HTTPS | 200 | 200 |
| f | A container on the default network fetches the same address over plain HTTP, port 80 | Not tried | `Connection reset by peer` after ten seconds |

With the pair for `docker0` alone, case a returned 200 while cases b and c
still failed.

The runner pod's template in `components/runners/scale-set.yaml` therefore
carries the annotation `istio.io/reroute-virtual-interfaces`, with the value
`"docker0,br-+"`. Istio's code comment on the rules it writes says they
"treat inbound as outbound traffic", and names Docker in Docker as a use.
Istio's API repository, in `annotation/annotations.gen.go` at tag 1.32.1,
gives the annotation the status Alpha, the first of the three statuses it
lists: Alpha, Beta and Stable. At that release, this is what the CNI agent's
code does:

1. `cni/pkg/nodeagent/net.go` splits the annotation's value on commas and
   trims each entry.
2. `cni/pkg/iptables/iptables.go` writes two rules for each entry, as the
   first rules of `ISTIO_PRERT`, and passes the entry unchanged as the
   interface they match.
3. The first rule sends TCP packets arriving on that interface to port 15001,
   the port where Istio takes a pod's outgoing calls.
4. The second rule is a `RETURN`, which the iptables manual says means "stop
   traversing this chain", so the chain's later redirect to port 15006 does
   not apply to those packets.

Both rules match TCP alone. The annotation's own description in that
`annotations.gen.go` says that custom networks "are assigned a randomized
interface name". The kit therefore names a pattern. The iptables manual says
that if an interface name "ends in a "+", then any interface which begins with
this name will match". So `br-+` matches the bridge of every custom network.

In the run, cases a to e each returned 200 with both pairs inserted, as the
table shows. A `docker build` on the default network also fetched its package
updates and upgraded 23 packages. Its Dockerfile first rewrote apt's sources
from HTTP to HTTPS. The packet counters showed the redirect for `docker0`
matching 5 packets and the one for `br-+` matching 2, so `br-+` matched the
custom network's bridge. Both `RETURN` rules counted 0 packets, so the second
rule's effect is read from Istio's code, and the run did not exercise it.

One further case failed. A container on the default network fetching over
plain HTTP, port 80, got `Connection reset by peer` after ten seconds with
both pairs in place. The run did not try that case without the rules, so
whether the rules cause it is not established. A plain-HTTP fetch from a
container may still fail until that case is explained.

ARC's controller, at release 0.15.1, which the kit pins, carries the
template's annotations onto each runner pod. ARC defines three CRDs for it,
AutoscalingRunnerSet, EphemeralRunnerSet and EphemeralRunner. Its
`controllers/actions.github.com/resourcebuilder.go` copies the
AutoscalingRunnerSet's `spec.template` into its EphemeralRunnerSet, and from
there into each EphemeralRunner. In the EphemeralRunner, the pod template's
fields sit directly in `spec`. The controller copies the annotations in that
`spec` onto the runner pod it creates. Each of the three CRDs, in
`components/gha-runner-scale-set-controller/gha-runner-scale-set-controller.yaml`,
declares `annotations` in the template's metadata, so the API server keeps the
field. The listener starts no Docker, so its template carries no annotation.
The two entries live in `dockerBridges` in `components/runners.go`.

A job pod ARC made on a live cluster holds both sets of rules, as
`iptables-save -t nat` lists them inside it. `ISTIO_PRERT` opens with the
annotation's two rules for `docker0` and its two for `br-+`. `OUTPUT` opens
with the two rules `docker-bridge-bypass` adds, as
[How a job's own calls reach its containers](#how-a-jobs-own-calls-reach-its-containers)
describes.

One point is open: the cause of the `Connection reset by peer` in case f is
not known.

### How a job's containers find each other by name

A job can put its containers on a Docker network of its own and call one from
another by its name, as in `http://srv:8080`. Docker answers those names
itself, from a small name server at `127.0.0.11` in each such container. It
passes any name it does not know on to the name server of the job's pod.

Kubernetes gives each pod a list of search domains, such as
`svc.cluster.local`, and a program tries a short name with each of them added.
Docker copies that list into every container it starts. A container on a
network made with `docker network create --internal` has no way out, and
Docker's name server answers each name it does not know there with a failure.
The first question of a container that looks for `srv` is then
`srv.mitstack-runners.svc.cluster.local`, which fails.

What happens next depends on the image's C library, the code its programs look
names up with. An image built on the library glibc, such as Debian, goes on to
plain `srv` and finds its neighbour. An image built on the library musl, such
as Alpine, stops at the failure and reports `bad address 'srv'`.

The daemon therefore starts with `--dns-search=.`, which gives its containers
an empty search list. A container then asks for `srv` itself at once. The
setting has two effects on a workflow:

| Name a container looks up | What it finds |
|---|---|
| Another container on the same custom network, such as `srv` | That container, on musl and glibc alike |
| A cluster Service by its short name, such as `go-cache.mitstack-runners.svc` | Nothing, so write the full name, `go-cache.mitstack-runners.svc.cluster.local` |

The setting reaches every container the daemon starts that names no search
domain of its own, and each `RUN` step of a `docker build`. A job whose
workflow names a `container:` runs its steps in such a container, so those
steps have no search domain either. Steps that run in the runner container
itself, and the daemon, read the pod's own search list. A workflow that
wants a search domain in one container passes `docker run --dns-search`, which
Docker uses in place of the daemon's setting.

`TestDind_AContainerOnAnInternalNetworkFindsAnotherByNameThoughTheJobsPodHasSearchDomains`
in `dind_test.go` starts the rendered daemon with a job pod's search domains
on a Docker host, and looks up a neighbour from a musl container.

### How a job's own calls reach its containers

A job that starts a database in Docker, as with `docker run -p 5432:5432
postgres`, calls it many times a second, so every round trip counts. Docker
gives its containers addresses on bridges inside the pod's own network: the
default bridge `docker0`, and one bridge named `br-` and an id for each network
a job creates. A step's call to a container's address leaves through one of
those bridges. A call to a published port takes the same path: Docker's port
proxy, a process the daemon runs inside the pod, accepts the call and opens a
second one to the container's address on the bridge.

The service mesh, Istio in ambient mode, steers a pod's traffic with
iptables, Linux's packet-filter rules, which sit in named chains grouped into
tables. The nat table decides where a connection goes: the first packet of
each connection a process in the pod opens passes its `OUTPUT` chain, and
Istio hooks its own chain `ISTIO_OUTPUT` onto the end of it. Apart from a few
connections Istio marks or exempts for itself, `ISTIO_OUTPUT` sends every TCP
connection not bound for the pod's loopback address to port 15001 of ztunnel,
Istio's per-node proxy. A step's call to `127.0.0.1:5432` is bound for
loopback, so Istio leaves it alone, but the
port proxy's onward call to the container's address is not. Without the rules
below, that call, and any call the step makes to a container's address, goes
through ztunnel and back, although both ends sit inside the same pod. The
mesh adds no protection to such a call, because no other pod takes part in
it.

Each job pod therefore runs the init container `docker-bridge-bypass` before
the Docker daemon starts. It inserts one rule per entry of `dockerBridges` at
the head of `OUTPUT`. Each rule matches a packet the job or Docker's port proxy
sends out through that bridge:

```sh
iptables -t nat -I OUTPUT -o docker0 -j RETURN
iptables -t nat -I OUTPUT -o br-+ -j RETURN
```

A `RETURN` in a built-in chain ends the chain for that packet, so the packet
skips the jump to `ISTIO_OUTPUT` and goes straight to the bridge. Istio
appends its jump to `OUTPUT`, as `AppendInpodRules` in
`cni/pkg/iptables/iptables.go` shows at 1.32.1, unchanged from 1.31.5. Istio's node agent,
`istio-cni`, writes these rules into each pod. When it removes a pod's rules,
`executeDeleteCommands` in the same file deletes only the jumps to Istio's
own chains and those chains, so by that code the two rules stay ahead of the
jump the agent appends when it writes the pod's rules again. On the test
cluster, a restart of the agent
that found nothing to reconcile left them in place; the removal path itself
has not been run.

The rules sit only in `OUTPUT`, so they change nothing for calls the
containers send out. Each Docker container has a network of its own behind a
bridge, so its calls reach the pod's network from that bridge, the way packets from outside
arrive, and pass the nat table's `PREROUTING` chain, which sees arriving
packets. Istio hooks its chain `ISTIO_PRERT` there, whose rules
[How a job's containers reach the network](#how-a-jobs-containers-reach-the-network)
explains.

`docker-bridge-bypass` uses the dind image the pod already pulls. Every
container of a pod shares the pod's network, so its `iptables` writes to the
same rules Istio wrote. On the test cluster, the `dind` container's
`iptables -t nat -S OUTPUT` listed both rules ahead of `-j ISTIO_OUTPUT`.
`docker-bridge-bypass` runs with a read-only root filesystem and only the
Linux permission `NET_ADMIN`, which lets a container change the pod's network
rules, and asks for 100m of CPU and 128Mi of memory, as `npmrc` does.

The rules match IPv4 packets alone. The kit sets no Docker `ipv6` option, so
the default bridge and every network a job creates without `--ipv6` carry IPv4
alone. The kit turns Istio's IPv6 rules on, so by Istio's code a job's IPv6
calls into an IPv6 network it creates would still meet the redirect. That
case has not been tried.

### How a job's containers call each other

Two containers on one Docker network talk over their bridge alone, so their
calls never need to leave it. The Linux kernel can still send such a call
through the pod's iptables rules, and by default it does. Istio's redirect for
`docker0` or `br-+` would then hand the call to ztunnel, which accepts the
connection even where nothing listens at the other end.

That matters to a proxy under test, such as Caddy in front of an API. A proxy
set to retry can safely send any request again when its connection was
refused, because the API never saw it. Once a connection has opened, Caddy by
default sends only a `GET` again, so another request gets a 502.

The `dind` container's `postStart` hook therefore writes 0 to
`net.bridge.bridge-nf-call-iptables` and `net.bridge.bridge-nf-call-ip6tables`,
the kernel settings that send a bridge's own traffic through iptables. The
settings belong to the pod's network, so the node and its other pods keep
theirs. On a job pod of a live cluster with isolation on, a container's calls
end as follows:

| A container's call | Settings at 1 | Settings at 0 |
|---|---|---|
| To a neighbour that listens | Answered | Answered |
| To a neighbour's port where nothing listens | `Connection reset by peer` | `Connection refused` |
| To an address outside the cluster, over HTTPS | Answered | Answered |

A call that leaves the bridge, such as the last row's, still passes iptables,
so the mesh and Docker's own rules treat it as before.

Two limits follow for a job:

1. An iptables rule the job adds itself, such as one that cuts two containers
   off from each other, does not see their calls on one bridge. The job sets
   both settings to 1 first if it needs such a rule.
2. A network with `com.docker.network.bridge.enable_icc=false`, which forbids
   its containers to call each other, makes Docker set
   `bridge-nf-call-iptables` back to 1 for the rest of that job. Docker needs
   iptables to refuse those calls. By Docker's code, such a network with IPv6
   does the same to `bridge-nf-call-ip6tables`.

`TestDind_AContainersCallToAnotherOnItsNetworkSkipsTheMeshsRedirectOfTheBridge`
in `dind_test.go` adds a redirect like Istio's to the rendered daemon's
network on a Docker host, and calls one container from another.

## How a job shares files with its containers

A step hands a folder to a container with `docker run -v /tmp/data:/data`. The
Docker daemon looks that path up among its own files, because it runs in the
`dind` container and the step runs in the `runner` container. A folder only the
step can see is missing there, so Docker makes an empty one, and the container
finds nothing in it. `components/runners/scale-set.yaml` therefore mounts two
folders at the same path in both containers, at every job size and with
`IsolateJobs` on or off:

| Folder | What a job keeps there |
|---|---|
| `/home/runner/_work` | The checkout, and the folder `$RUNNER_TEMP` names |
| `/tmp` | Temporary files, such as the folder a Go test gets from `t.TempDir()` |

A job that hands a container a folder from anywhere else, such as
`/home/runner/data`, still finds it empty there, so copy the files into one of
these two first.

On GitHub's hosted runners `/tmp` carries the sticky bit, the mark that lets
only a file's owner delete it from a folder everyone may write to. The kubelet
makes an emptyDir without it, and some tools then leave the folder alone.
Ruby's `Dir.mktmpdir`, for example, warns that `/tmp` is world-writable and
uses the working directory. Kubernetes 1.37 has a field for an emptyDir's mode,
but it is alpha and off by default. The `dind` container instead runs
`chmod 1777 /tmp` in its `postStart` hook, a command the kubelet runs as soon as
the container starts. The runner container starts after that, once the daemon
answers, so no step sees `/tmp` without the bit.

The mount hides nothing, since the runner and dind images both hold an empty
`/tmp`. What a job leaves there goes with its pod.

`TestDind_AFileAJobWritesUnderTmpReachesTheContainerItStartsAndBackAndTmpIsStickyAsOnAHostedRunner`
in `dind_test.go` runs a step beside the rendered daemon on a Docker host, with
isolation off. `TestManifests_EachSizesRunnerAndItsDockerDaemonShareOneTmpWithTheJobsIsolatedOrNot`
in `rendered_set_test.go` reads the volume at `/tmp` in each size's pod, with
isolation on and off.

## How the parts fit together

```mermaid
C4Container
  title Runner services on a Talos cluster
  Person(developer, "Developer", "Pushes a commit to a repository of the organisation")
  System_Ext(github, "GitHub", "Queues each workflow job and hands it to a registered runner")
  System_Ext(platform, "mitstack platform", "Leases a GitHub token for the cluster's runner resource")
  System_Boundary(cluster, "Talos cluster") {
    Container(lease, "mitstack-runner-lease", "CronJob in mitstack-node", "Leases a GitHub token every 30 minutes")
    ContainerDb(secret, "mitstack-runner-token", "Secret in mitstack-runners", "Holds the token under github_token")
    Container(controller, "ARC controller", "Deployment in mitstack-runners", "Registers the scale set and starts its listener and runner pods")
    Container(listener, "Listener", "Pod in mitstack-runners", "Holds a long poll open to GitHub for the scale set")
    Container(runner, "Runner pod", "Pod in mitstack-runners", "Runs one job beside a Docker daemon sidecar")
  }
  System_Ext(gateway, "Gateways", "Mirror every image the cluster pulls")
  Rel(developer, github, "Pushes a commit")
  Rel(lease, platform, "POST /v1/cluster-leases", "HTTPS, report token")
  Rel(lease, secret, "Writes the token", "Kubernetes API")
  Rel(controller, secret, "Reads the token")
  Rel(controller, listener, "Starts")
  Rel(listener, github, "Waits for a job", "HTTPS")
  Rel(controller, runner, "Starts one per job")
  Rel(runner, github, "Runs the job", "HTTPS")
  Rel(runner, gateway, "Pulls images")
```

## How the jobs share package caches

A job's pod starts with empty disks, so without a cache each job fetches every
Go module, npm package and Docker Hub image from the internet again. The
runner services therefore run three caches in `mitstack-runners` that every
job of every repository shares. A job reaches them by settings the scale set
gives its pod, so no workflow names a cache.

| Cache | How a job reaches it | What it checks before it keeps an entry | Disk | Sweep limit |
|---|---|---|---|---|
| `go-cache` | `GOPROXY` on the runner container names `http://go-cache.mitstack-runners.svc.cluster.local:8080` first | A module's `go.mod` or zip matches the hash in the signed tree of `sum.golang.org` | 6 GiB | 5 GiB |
| `npm-cache` | The global npmrc, which `npm_config_globalconfig` on the runner container names, holds `registry=http://npm-cache.mitstack-runners.svc.cluster.local:8080/` | A tarball matches the strongest `integrity` digest its package's metadata names, or its `shasum` | 4 GiB | 3 GiB |
| `image-cache` | The Docker daemon's `--registry-mirror` names `http://image-cache.mitstack-runners.svc.cluster.local:5000` | The registry checks each blob it pulls against its digest | 12 GiB | 10 GiB |

Each address is the cache's full name. A workflow that hands `$GOPROXY` on to
a container or to a `docker build` therefore gives it an address that needs no
search domain, which a job's containers do not have.
`packageCache.Address` in `components/runner_caches.go` writes all three, with
the cluster domain Talos gives a cluster by default.

The Go and npm caches run `package-cache`, a server the kit builds into its
tools image from `cmd/package-cache`. Each passes through what no digest
covers, such as a module's version list or a package's metadata, since a
release changes those. The image cache runs the registry
`docker.io/library/registry:3.1.4` as a pull-through mirror of Docker Hub, with
`package-cache sweep` beside it in the same pod.

An init container named `npmrc` writes that global npmrc before the job
starts. npm reads a project's `.npmrc`, and the user npmrc that
`actions/setup-node` writes for a publish, before the global one. A job that
names its own registry therefore keeps it, and its publish goes to that
registry with its own token. The caches also strip the `Authorization` and
`Cookie` headers of a request they pass through, since a job's credential is
meant for another registry.

For example, a job's `go mod download` asks `go-cache` for
`golang.org/x/mod/@v/v0.38.0.zip`. The first time, the cache fetches the zip
from `proxy.golang.org` and asks `sum.golang.org` for its hash. It stores the
zip only if the hashes match, and refuses it with a 502 otherwise. Every later
job gets the stored zip without a fetch.

### How a cache evicts its entries

Every cache sweeps its disk every five minutes. The sweep first removes each
entry unused for 14 days. It then keeps the most recently used entries that fit
the sweep limit and removes the rest. An entry larger than the whole sweep
limit goes alone, and the older entries that fit stay. An entry's last use is
the later of the times it was last read and last written. The Go and npm
caches mark an entry each time they serve it. The registry's reads move only
the read time, which the node's file system updates at most once a day, so a
blob's last use is exact to the day.

The registry also drops each image it pulled 14 days after the pull, and pulls
it again on the next ask. It keeps no cache of blob descriptors, since such a
cache would name a blob the sweep removed as present.

Each sweep limit sits 1 to 2 GiB below the size limit of the cache's
emptyDir. The kubelet evicts a pod whose emptyDir passes its limit, so the
margin keeps a cache that fills between two sweeps from losing its pod. The
cache's container asks the scheduler for the same disk, so a node holds room
for it. A burst of new entries can still pass the sweep limit for the five
minutes until the next sweep.

### What happens when a cache is down

The go command tries `proxy.golang.org` on any error from `go-cache`, and the
Docker daemon pulls from Docker Hub itself when the mirror fails. npm has no
such fallback, so each `npm install` fails until `npm-cache` serves again.

Argo CD is the tool that applies the kit's manifests inside the cluster. It
applies them as Applications, each a group of objects, and judges each object
an Application holds, for example as `Healthy`, `Progressing`, `Degraded` or
`Missing`. The node report the cluster sends every five minutes carries those
judgements.

Each time the cluster's operator observes the cluster, it calls the plane's
`Unhealthy` and hands the platform the cause and detail it returns. Both are
empty when the cluster is well. The cause for a cache is
`CauseRunnerCacheDown`, which the platform's catalogue lists as a transient
failure: one that clears on its own once the cache serves again. It reads the
same whichever cache is down, and the detail names the cache:

```text
a runner package cache does not serve, so its jobs fetch past it from the internet, and each npm install fails while it is the npm cache; the detail names the cache, so read its pod's log
```

`Unhealthy` reads the newest node report for Argo CD's health of each cache's
Deployment. When any reads other than `Healthy`, or the caches' Application
lists no Deployment for one, the plane answers `CauseRunnerCacheDown`. Its
detail names each such cache with its health and the time the report was read,
for example:

```text
the node report read at 2026-11-23T12:00:00Z: Argo CD reads image-cache Progressing: Waiting for rollout to finish: 0 of 1 updated replicas are available...
```

A report that carries no health for the caches' Application, such as one sent
before Argo CD applied it, judges nothing, and neither does a cache whose
health Argo CD has not judged yet.

While a cache is down, a Cloud pool held at its maximum is named beside it in
the detail, after "also". The cluster reads degraded, with the pool's cause
alone, once the cache serves.

### Where the caches run

Each cache is a Deployment of one pod that refuses a burst member, since a
burst member leaves with its idle window and takes its disks with it. Its
entries sit on an emptyDir, so a pod that restarts or moves to another node
starts empty. Each kit release changes the tools image the Go and npm caches
run, so each release starts those two caches empty.

A cache rolls over to a new release with `maxSurge: 1` and
`maxUnavailable: 0`. The old pod serves until the new pod answers its
readiness probe, which the Go and npm caches answer on `/-/healthz`, a path no
module or package name can take. The new pod asks for its own disk, so a
rollout needs room for a second disk on a member that is not a burst member.
Without that room the new pod waits, the old one serves on, and Argo CD reads
the Deployment `Progressing`, which the plane names as a down cache. A node
report sent in the minute a rollout takes reads the same.

Each pod mounts no service account token, runs as uid 65532 and writes only
its emptyDir.

The Cilium policy `mitstack-runner-caches-flows` lets a job's pod reach each
cache, and each cache answer job pods alone. Each cache reaches only its own
upstreams on port 443:

| Cache | The hosts it reaches |
|---|---|
| `go-cache` | `proxy.golang.org` and `sum.golang.org` |
| `npm-cache` | `registry.npmjs.org` |
| `image-cache` | `registry-1.docker.io`, `auth.docker.io`, every host matching `production.*.docker.com`, and `docker-images-prod.6aa30f8b08e16409b46e0173d6de2f56.r2.cloudflarestorage.com`, a storage bucket of Docker Hub's on Cloudflare's R2 service |

Each cache's pod also reaches the cluster's DNS and GitHub, which
`mitstack-runners-flows` gives every pod of the namespace. A cache reaches no
API server.

Docker Hub answers a request for an image layer with a redirect to a content
delivery network host, such as `production.cloudfront.docker.com`, and Docker
moves its layers from one such network to another without notice. The policy
therefore names that host by the pattern `production.*.docker.com`, which
Cilium, the cluster's network layer, matches against each name the cache looks
up. The `*` there stands for one part of a name between dots, so the cache
reaches any `production.<network>.docker.com` host and nothing else under
`docker.com`. Only Docker can create a name under its own domain, so every
host the pattern matches is Docker's. Docker's
[allowlist for Docker Desktop](https://docs.docker.com/desktop/setup/allow-list/)
lists the hosts a pull uses as `registry-1.docker.io` and
`production.cloudfront.docker.com`, beside `auth.docker.io` for the token.

This kit names the registry, the token service and the R2 bucket one by one
in `components/runner_caches.go`, beside the pattern, `dockerHubCDNPattern`.
If Docker Hub moves its layers to a host outside that pattern, a pull through
the image cache fails until a release of this kit names the host.

The gateways mirror the registry image and the tools image for a plane with
runners, so a node pulls both as it pulls every other image.

A node applies the caches' manifest at its build, as it applies the scale
set's. The builder's user data has no room for the caches beside the scale
set, so the builder fetches their manifest from the short-lived serving
server, as
[the README's section on the serving server](../README.md#how-the-hosting-set-reaches-the-builder)
explains. A build of a cluster with runner services therefore orders that
server, which the plane deletes once the build ends.

A job skips a cache when its workflow sets its own `GOPROXY` or npm registry.
A package manager that reads its own registry setting skips the npm cache
too, as Yarn 2 and later do.

### How the image cache moves to Harbor

Harbor is the image registry mitstack plans for its own cluster, and its proxy
cache projects mirror a public registry as the image cache does. Harbor is not
live yet, so the image cache runs the plain registry. Once Harbor serves, the
Docker daemon's `--registry-mirror` names Harbor's Docker Hub proxy in place of
`image-cache`. The image cache's Deployment, ConfigMap, Service and policy
rules then leave the rendered set, and Argo CD removes them from the cluster.
The Go and npm caches stay as they are.

```mermaid
C4Container
  title The runner services' package caches
  System_Boundary(cluster, "Talos cluster, namespace mitstack-runners") {
    Container(runner, "Runner pod", "Pod per job", "Runs the job beside a Docker daemon sidecar")
    Container(gocache, "go-cache", "Deployment, package-cache go", "Keeps Go modules whose hash sum.golang.org holds")
    Container(npmcache, "npm-cache", "Deployment, package-cache npm", "Keeps npm tarballs whose digest their metadata names")
    Container(imagecache, "image-cache", "Deployment, registry 3.1.4 and package-cache sweep", "Mirrors Docker Hub images")
  }
  System_Ext(goproxy, "proxy.golang.org and sum.golang.org", "Serve Go modules and their signed hashes")
  System_Ext(npm, "registry.npmjs.org", "Serves npm packages and their metadata")
  System_Ext(dockerhub, "Docker Hub", "Serves public images")
  System_Ext(harbor, "Harbor", "Takes the image cache's place once it serves")
  Rel(runner, gocache, "GOPROXY", "HTTP 8080")
  Rel(runner, npmcache, "registry in the global npmrc", "HTTP 8080")
  Rel(runner, imagecache, "registry mirror", "HTTP 5000")
  Rel(gocache, goproxy, "Fetches and checks", "HTTPS")
  Rel(npmcache, npm, "Fetches and checks", "HTTPS")
  Rel(imagecache, dockerhub, "Pulls through", "HTTPS")
  Rel(runner, harbor, "Registry mirror, once Harbor serves")
```

## How an operator switches the services on

A block switches the services on by setting `Plane.Runners` to a
`components.RunnerInputs`. Both live in this repository,
`github.com/mitstack-eu/talos-cluster-kit`: `Plane` in the package
`controlplane`, in `controlplane/plane.go`, and `RunnerInputs` in the package
`components`. A plane whose `Runners` is nil runs no runner, and its cluster
renders as it did before.

A block built on the robot cluster module never sets the plane itself. That
module lives under `operator/robotcluster` and holds what an operator of a
cluster with a Robot worker shares, as the
[README](../README.md#the-robot-cluster-module-for-a-cluster-with-a-robot-worker)
describes. The block sets `Config.Runners` instead, a function that reads the
request and returns its `RunnerInputs`, and the module puts the answer on every
plane it renders. A nil `Config.Runners` runs no runner.

When the function returns an error, a subscribe or upgrade refuses with it
before any Hetzner change. `Cluster.Observe`, which reads the whole cluster's
state, then reads the cluster as unknown and names the error. An unsubscribe
never asks the function, so a request whose runners cannot be named still tears
its cluster down to absent.

| Field | What it holds | What the kit refuses |
|---|---|---|
| `Organization` | The GitHub organisation login, which gives the scale set its URL `https://github.com/<Organization>` | A value that is no GitHub login |
| `Group` | The runner group the scale set registers into | A value that is no DNS label |
| `ScaleSet` | The small scale set's name, which is also the label a job's `runs-on` names; the medium and large ones add `-medium` and `-large` | A value that, with either ending, is no DNS label |
| `RunnerImage` | The image each job runs, which `components.RunnerImage` names for the kit's own, as [The kit's runner image](#the-kits-runner-image) explains | An image without its digest |
| `DindImage` | The Docker daemon image each job's sidecar runs | An image without its digest |
| `Room` | What each Cloud pool type and each reported dedicated node offers jobs, and the Cloud pool's maximum, from which each scale set's maximum follows. The robot cluster module fills it from the request's Cloud pool and replaces any room the block sets | A Cloud pool maximum below 0 |
| `LeaseResource` | The resource type whose GitHub token the lease job asks the platform for | An empty value |
| `IsolateJobs` | Whether each job's pod runs in its own user namespace, as [How a runner group isolates its jobs](#how-a-runner-group-isolates-its-jobs) explains. Off by default, which runs the Docker daemon privileged | Nothing |

The block's operator names the resource it requires from the platform as
`LeaseResource`, so the platform knows which GitHub App mints the token. The
kit holds no GitHub key and renders no token. The scale set names the Secret
`mitstack-runner-token`, and the lease job fills it.

The kit builds two sets from the inputs. `Set.WithRunnerServices` adds only
the served services: the namespace, ARC's controller and the four pod
policies that skip the namespace. A gateway mirrors that set, since it needs
no scale set. `Set.WithRunners` adds the same services and the scale set
rendered from the inputs, which the build and every release carry.

A build of a plane with runner inputs carries the runner services from its
first boot. A plane that gains them on an upgrade replaces each gateway first,
as [How a runner release reaches the cluster](#how-a-runner-release-reaches-the-cluster)
shows, and its next release carries the rest.
Its nodes keep the kubelet settings the install rendered, as
[How each node comes to run the kubelet settings](#how-each-node-comes-to-run-the-kubelet-settings)
explains.

## How the GitHub token stays fresh

The platform leases a GitHub installation token, narrowed to the
organisation's self-hosted runners, which lives an hour. ARC's controller
reads it from the Secret to register the scale set. The CronJob
`mitstack-runner-lease` runs
`cluster-tokens.sh runner-lease` every 30 minutes, so a token stays valid
through one failed run. Each run asks for a new token, whatever the Secret
holds, and makes four calls in turn. It asks the platform for a token,
writes it into the runners' Secret, restarts ARC's listener and writes the
token into the sweep's Secret.

The Secret starts empty, so ARC registers the scale set only after the
CronJob's first run. That run comes at the next full or half hour, up to 30
minutes after the build. ARC's controller retries the registration with a
growing delay until the Secret holds a token. The calls of each run are these:

```mermaid
sequenceDiagram
  participant Job as mitstack-runner-lease
  participant Platform as mitstack platform
  participant API as Kubernetes API
  participant ARC as ARC controller
  Job->>Platform: POST /v1/cluster-leases with the report token
  Platform-->>Job: 200 with credential.token and expiresAt
  Job->>Job: Check the token is there and expiresAt is within 65 minutes
  Job->>API: PATCH Secret mitstack-runner-token with github_token and its expiry
  API-->>Job: 200
  Job->>API: DELETE the listener's pods by their label
  API-->>Job: 200
  Job->>API: PATCH Secret mitstack-runner-sweep-token with the same token
  API-->>Job: 200
  ARC->>API: Start a new listener
  ARC->>API: Read mitstack-runner-token
```

The listener keeps the token it started with, so the job deletes the
listener's pods once the new token is in the Secret. ARC's controller then
starts a listener that reads it. The job deletes only the listener's pods,
selected by their label, and no runner pod.

A run fails, and writes nothing, in each of these cases:

- The platform answers anything but 200. A call that met no answer, or a
  408, 429, 500, 502, 503 or 504, is asked again every 15 seconds for the first ten minutes
  of the run. The run then names the last status and the resource, and the
  next run is the retry.
- The answer holds no token, or an expiry that is not after now and within 65
  minutes of now.
- The Secret refuses the patch. The run names the Secret and the status and
  leaves the listener running on the token it holds.

A run can also fail after it has written the runners' Secret. The job writes
the sweep's Secret last, once the listener has restarted. When that Secret
refuses the patch, the run fails naming it and the status. The runners keep
registering with the new token, and the sweep reads the token of the run
before until the next run.

The job's account may patch the one Secret and delete pods by collection in
`mitstack-runners`, which is one call that deletes every pod a label selector
matches. It may also patch the sweep's one Secret in `mitstack-node`. It
may read, list or create nothing. Kubernetes lets that
account delete any pod of the namespace, so the label selector of the job's
call limits the deletion to the listener's pods. The job never prints the
token or passes it on a command line.

## How a dead runner is removed

ARC registers a runner with GitHub for each job. It gives the runner, the
EphemeralRunner object it keeps for it and the runner's pod one name, and
removes the registration once the job ends. A runner pod deleted or killed
mid-job can leave its registration behind. So can a restart of ARC's
controller, which keeps its list of registrations still to remove in memory.
GitHub then lists the runner offline, and the runner group fills with dead
entries.

The node report is a CronJob that starts a Job every 5 minutes, and each of
those Jobs runs the runner sweep, so the sweep adds no job of its own. The
report is given the scale set of each size, small, medium and large, as
`RunnerInputs.ScaleSetNames` names them. It is given all three whether or not
the room renders each, so the dead runners of a size the room stopped holding
are still removed. A report whose plane names runner inputs takes these steps:

1. It finds the id of the runner group the runner inputs name, as
   `GET /orgs/<Organization>/actions/runner-groups`, one page of 100.
2. It lists that group's runners, as
   `GET /orgs/<Organization>/actions/runner-groups/<id>/runners`, 100 to a
   page and at most 3 pages.
3. It then reads the pods and EphemeralRunners in `mitstack-runners`. ARC
   creates a runner's EphemeralRunner before it registers the runner, so a
   runner ARC still holds has one of the two by the time of this read.
4. It picks each listed runner that GitHub reads offline, whose name no pod
   or EphemeralRunner holds, and whose name is ARC's for one of the scale
   sets. ARC 0.15, the release the kit pins, names a runner
   `<scale set>-runner-` followed by five characters Kubernetes generates,
   as in `mitstack-ci-runner-tlmgf`. Kubernetes draws the five from
   `bcdfghjklmnpqrstvwxz2456789`, and first cuts the prefix
   `<scale set>-runner-` to 58 characters, so the sweep matches that exact
   shape. The one list of the group serves all three scale sets.
5. It leaves a picked runner that GitHub still reads busy for a later run,
   since GitHub refuses to remove a runner while it holds a job.
6. It asks GitHub to remove the other picked runners one at a time, at most
   10 a run across all three scale sets, as
   `DELETE /orgs/<Organization>/actions/runners/<id>`, and leaves the rest
   for the next run.
7. It stops asking once GitHub answers a removal with a rate limit, which is
   a 429, or a 403 with a `Retry-After` header or no requests left. GitHub
   asks a client it limits to stop calling for a while, so the rest wait for
   the next run.

Each run starts its 10 removals at a different place in the list of picked
runners. The place moves on by 10 every 5 minutes, worked out from the clock,
so 10 runners GitHub keeps refusing cannot hold back the rest. The sweep
stores nothing between runs for this.

The sweep tells its own runners from the rest of the organisation's by the
runner group and the name. GitHub's runner object carries `id`, `name`, `os`,
`status`, `busy`, `ephemeral`, `labels`, `runner_group_id` and `version`, and
none of them names the scale set. ARC registers a scale set in a runner group
only when the group holds none of that name, and otherwise takes over the one
there. A scale set of the same name in another runner group therefore keeps
its runners. The kit assumes one cluster per scale set name in a runner group:
a second cluster that registers the same name in the same group shares the
scale set, and its sweep could remove the first cluster's starting runners.

The exact shape keeps two kinds of runner that share the group. A name fits
only when it starts with `<scale set>-runner-` and then ends in exactly five
generated characters. A runner of a scale set whose name starts with this
one's, such as `mitstack-ci-kata-runner-tlmgf`, reads `kata-` where
`mitstack-ci-runner-` expects `runner-`, so it does not fit. A runner
registered by hand, such as `mitstack-ci-runner-dev01`, ends in characters
Kubernetes never generates. A hand-registered name that does end in five of
those characters, such as `mitstack-ci-runner-gh2x4`, fits the shape, and the
sweep removes it once it is offline with no pod.

The shape holds the whole `-runner-` only for a scale set name of at most 50
characters, since 50 and the 8 characters of `-runner-` make 58. Past that, the 58-character cut reaches into it. Two scale sets in
one runner group match each other's runners when `<scale set>-runner-` cut to
58 characters reads the same for both, as for a 58-character name and the
same name with `-kata` added.

A runner starting up is offline with its EphemeralRunner, so the sweep keeps
it. A runner whose pod just went may still read online, so a later run
removes it. Within those limits, the sweep removes no runner of another scale
set and none ARC did not name. When a GitHub list or the read of
`mitstack-runners` fails, the sweep removes nothing, since it cannot tell which
runners ARC still holds.
These answers count as failed reads too:

- a runner-group answer with no `runner_groups` array
- a list answer with no `runners` array or no numeric `total_count`
- an offline runner whose `busy` is neither true nor false
- a read of `mitstack-runners` that prints no Kubernetes list

GitHub answers 404 for a runner it no longer lists, as when ARC removed it
after the list, so the sweep counts that runner removed. Whether GitHub also
answers 404 to a token that lacks the right to remove a runner is not yet
proven. A later sweep that removes the same runner again shows that GitHub
still lists it, so the block's check, described below, names that runner.

The report's `runners` member says what the sweep did, in one entry for each
scale set, in the order small, medium and large. In this run the small scale
set listed three runners. The sweep removed one and left one busy runner for
later. GitHub refused the third with status 403, which means the token lacks
the right to remove it. The medium scale set's one dead runner was removed,
and the large scale set listed none:

```json
[
  {
    "scaleSet": "mitstack-ci",
    "listed": 3,
    "removed": ["mitstack-ci-runner-tlmgf"],
    "unremoved": [{"id": 22, "name": "mitstack-ci-runner-m4n5b", "status": 403, "message": "the message GitHub answered with"}],
    "busy": ["mitstack-ci-runner-h5j6k"],
    "deferred": 1,
    "unlisted": 0
  },
  {"scaleSet": "mitstack-ci-medium", "listed": 1, "removed": ["mitstack-ci-medium-runner-wrzwk"], "unremoved": [], "busy": [], "deferred": 0, "unlisted": 0},
  {"scaleSet": "mitstack-ci-large", "listed": 0, "removed": [], "unremoved": [], "busy": [], "deferred": 0, "unlisted": 0}
]
```

The fields of each entry mean this:

- `scaleSet` is the scale set's name.
- `listed` counts the runners of the group that carry ARC's name for the scale
  set, online or offline, busy or idle, held by a pod or not.
- `removed` names each runner GitHub removed, or answered 404 for.
- `unremoved` holds each runner GitHub was asked to remove and did not, with
  GitHub's status and its message cut to 256 characters. The runner stays
  listed, and a later run asks again.
- `busy` names each picked runner GitHub still reads busy, which the sweep
  leaves for a later run.
- `deferred` counts the busy runners and the picked runners the run did not
  ask about, past the 10 a run or after a rate limit, which wait for the next
  run. `Cluster.RunnersDegraded`, the block's check described below, names no
  runner for this count, so a backlog reads no problem however many runs it
  takes to drain.
- `unlisted` counts the runners GitHub lists in the group past the third page,
  which the sweep did not read. The group is one for all three scale sets, so
  every entry carries the same count.

A run whose sweep picked its runners carries the fields above in each entry,
even when it removed none. A run whose sweep could not tell which runners to
remove, or stopped before it finished, carries `scaleSet` and `unread` in each
entry in place of the other fields, naming why. Before the lease job has
written its first token, each entry carries `scaleSet` and `skipped` in their
place.

The node report holds no right on any Secret. The lease job therefore writes
the token into `mitstack-runner-sweep-token` in `mitstack-node`, which the
report mounts as an optional volume, so a report runs before the first lease.
Each GitHub call reads the token from a header file and never from the
command line. Once the sweep has read the token, it drops every line holding
it from the read errors it posts. The sweep's one right beyond the report's
own is a list of EphemeralRunners, which hold no Secret data. The Role
`mitstack-node-report-runners` grants it in `mitstack-runners` alone, and only
a report with runner inputs holds it. Kubernetes creates a Role only in a
namespace that exists. The lease job's Role already lives in
`mitstack-runners`. `Plane.ownComponents` in `controlplane/manifests.go`
returns the node report's manifests and the lease job's in one list, so this
Role reaches the cluster with the lease job's and needs no new step to create
the namespace first.

The sweep is the part of the node report that removes offline runners. It
sends the GitHub token the lease job writes to `https://api.github.com` and to
no other host, because `Manifests` in `report/report.go` fixes that address in
code and no field of `report.Inputs` can change it. `trustedGitHubBase` in
`report/urlguard.go` also checks the address against the one host this package
allows, `api.github.com`, and refuses any other host that a later change
passes to it. block-kit's check of every block's pipeline asks each package a
block uses that names GitHub's API for such a check. This kit,
`talos-cluster-kit`, imports no part of block-kit, so `report/urlguard.go`
carries its own check in place of block-kit's `ghapi.Base`, the helper that
checks a GitHub address against a list of allowed hosts.

A block built on the robot cluster module reads the member through
`Cluster.RunnersDegraded`. It reads the newest report that names no failed
read, since a report whose other read failed carries no sweep. It returns a
`contract.Degraded`, a cause and a detail, which the block puts in the
`Degraded` field of its runner resource's answer while that resource stands.
The resource then reads as working and needing attention, and no subscribe
follows, since the sweep runs with the node report and not with a subscribe.

The check judges each entry on its own, and names once a reading every entry
carries alike, such as `unread`. A report from a kit release before 0.149.0
carries one object for the small scale set, and the check reads that object as
the small scale set's entry.

`CauseRunnersLeft` says GitHub lists offline runners the sweep could not
remove. The detail names the runners and their scale set in these cases:

- GitHub refused the removal, so an entry carries the runner under
  `unremoved`, and the detail quotes GitHub's answer. A rate limit is no
  refusal, since the next run carries on where this one stopped
- a runner reads busy in its scale set's entry of two sweeps 30 minutes or
  more apart
- a runner the newest sweep counts removed was counted removed in its scale
  set's entry of an older sweep too, so GitHub still lists it

`CauseSweepUnproven` says whether the sweep removed every offline runner is
unknown. The detail says why:

- the block cannot read the cluster's runner services or its node reports
- no report that names no failed read has reached the platform
- the newest such report is more than 15 minutes old, which is three report
  runs, so the sweep has stopped
- the report carries no `runners` member, as from a kit release without the
  sweep, or one with no entry
- an entry carries `unread` or `skipped`
- an entry names a scale set that is none of the cluster's three
- an entry says neither how many runners it listed nor why it listed none
- `unlisted` is above zero, since a dead runner past the third page stays
  listed

With cases of both, the cause is `CauseRunnersLeft`, and the detail starts with
"also" and the other cause. The check returns nil when none of these holds, and
for a cluster that runs no scale set.

A run asks for ten runners at most, so with a longer backlog it can pass over a
runner GitHub refused before. The check keeps naming that runner until a later
run removes it, or asks for every idle runner without a refusal for it. It also
stops once no report the platform still keeps carries the refusal. None of this
needs a subscribe.

The sweep never removes a busy runner, so a dead runner GitHub keeps reading
busy would stay listed with no other sign. GitHub's docs give no time within
which it fails the job of a runner that went away, so the 30 minutes is the
kit's own choice.

A backlog the sweep still works through returns nil too, however many runs it
takes, since `deferred` alone names no runner. A time-based check on it would
read degraded for a backlog that drains as designed at ten a run, and a group
that outgrows the drain already reads degraded through `unlisted` once it
passes the 300 runners the sweep reads.

## The kit's runner image

The kit releases one runner image, the image each job's steps run in. Every
runner pool, a cluster of runners that a block built on the kit serves, then
finds the same tools in each job. A job finds each tool the image's list names
on every runner, with no step of its own that installs it. It finds the AWS CLI
and the GitHub CLI there too.

The image is GitHub's actions-runner image, pinned by its digest, plus each
package `runner/tools.txt` lists. Each line of that list names one apt package
at its pinned version, a command that succeeds once it is installed, and the
job that needs it, separated by a bar. The check is all that lies between the
first bar and the last, so it may hold a pipe of its own. The first line is for
the `boot-charts` job of the `cluster-bases` repository, which reads YAML with
Python:

```text
python3-yaml=6.0.1-2build2 | python3 -c 'import yaml' | cluster-bases boot-charts
```

Two lines give a job a C compiler, `gcc`, and the headers of the C library,
`libc6-dev`. Go's race detector, which `go test -race` turns on, needs both, and
GitHub's hosted runner images carry them. The `libc6-dev` pin ends in `*`, so it
fixes the glibc release and takes Ubuntu's newest update of it. The package fits
only the `libc6` of the same update, and Ubuntu's archive drops an update once
the next one is out, so a pin on one update would stop the image from building
as soon as Ubuntu releases another.

One line gives a job Docker Compose, version 2, as a plugin of the Docker client
the image already has, so `docker compose` works as it does on GitHub's hosted
runners. The package brings the plugin alone, with no second client and no
Docker engine. Its pin fixes the Compose release and takes Ubuntu's rebuilds of
it. When Ubuntu moves the package to a newer Compose release, the old one leaves
the archive and the image stops building until the pin names the new one.

The image also carries the AWS CLI, version 2, which a CI job calls to log in
to Amazon's container image registry, ECR, and to read and tag images there. GitHub's hosted runner
images carry it, so a pipeline written for them calls `aws` without installing
it. The image's Ubuntu 24.04 has no `awscli` package in its archive, so the CLI
comes from AWS's own installer instead. `runner/awscli.env` fixes the release
and the SHA-256 of its x86_64 installer, which together are the pin:

```text
AWSCLI_VERSION=2.43.2
AWSCLI_SHA256=2202f3325020120d15bb607616addab35844abc415ed948a325aa8d6b634b705
```

The build downloads that installer and stops when its SHA-256 differs from the
pin. To move to a new release, download its installer and the `.sig` file
beside it from `awscli.amazonaws.com`. Verify the signature with `gpg --verify`
against the AWS CLI public key that AWS's
[install guide](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)
publishes, fingerprint `FB5D B77F D5C1 18B8 0511 ADA8 A631 0ACC 4672 475C`.
Then write the new version and the installer's SHA-256 into the pin.

The image also carries the GitHub CLI, `gh`, which a job calls to read or open a
pull request, or to let git sign in with the job's token. GitHub's hosted runner
images carry it too, so a job written for them runs `gh auth setup-git` without
installing anything. The archive of Ubuntu 24.04 stays at release 2.45.0, so
`gh` comes from the GitHub CLI's own release. `runner/gh.env` fixes the version
and the SHA-256 of its amd64 archive, and the build stops when the download
differs.

To move to a new release, download its archive and check who built it before
you write its version and SHA-256 into the pin. GitHub keeps a signed record of
each build, and `gh attestation verify` fails when the archive has none. Set
`new` to the release's number, without the `v`:

```bash
gh release download "v$new" -R cli/cli -p "gh_${new}_linux_amd64.tar.gz"
gh attestation verify "gh_${new}_linux_amd64.tar.gz" -R cli/cli
sha256sum "gh_${new}_linux_amd64.tar.gz"
```

`runner/Dockerfile` installs each package and both CLIs as root and hands the
image back to actions-runner's own user, `runner`, whom every job runs as. Its
first step upgrades the base's Ubuntu packages to their fixed releases, since
the base lags Ubuntu's security fixes. The kit's CI builds it in block-kit's
Go template, whose image gate runs `scripts/image-check.sh` and so the
`TestRunnerImage_` tests in `runnerimage_test.go` against the built image.
`TestRunnerImage_RunsTheCheckOfEachToolItAddsAsTheRunnerUser` runs a list of
checks in the built image, each in its own container: that the image runs as
`runner`, that `aws --version` and `gh --version` read the releases their pins
name, that `go test -race` passes with the Go of the machine that runs the test,
that `docker compose` reads a file named with `-f`, and each line's check. `TestRunnerImage_TheKitsConstantNamesItsPackageByTagAndDigest` reads
that `components.RunnerImage` names the package by its tag and digest.

Each push to `main` has the template push the image to the public package
`ghcr.io/mitstack-eu/talos-cluster-kit-runner`, tagged with the commit, and
sign its digest with cosign, keyless, so the signature names the template's
workflow at its block-kit tag and no key is stored. The kit's tools image is
pushed and signed the same way. Once every gate passes, the release job
verifies that signature and writes the reference into `components.RunnerImage`
in the commit it tags. A block, the operator that builds a cluster on the kit,
passes that constant as `RunnerInputs.RunnerImage`, so each kit release it
requires brings the image that release published. On `main` the constant holds
a placeholder tagged `unreleased`, which `RunnerInputs.Validate` refuses, so a
block built against an untagged kit fails before it renders a scale set. To add
a tool, add its line to the list, and the next kit release carries it.

GitHub creates a new package private. The first release that pins this image
therefore fails at its pull with no login, until the package is set public and
the release job is run again.

## How a runner release reaches the cluster

Every image a node pulls comes through the gateways' mirror, and a gateway
never changes once it runs. A new runner image, a new dind image or a new ARC
release therefore changes the gateways' list digest, and the upgrade replaces
each gateway before the release reaches the cluster. A change to `Room`,
`Group` or the organisation names no image, so it leaves the gateways alone.
The one exception is a room that starts or stops holding any job. While it
holds none, no scale set renders and the mirror leaves out the runner and dind
images, so that change replaces each gateway as well.

```mermaid
sequenceDiagram
  participant Block as Block
  participant Plane as Control plane
  participant Gateway as Gateway in each location
  participant Repo as Cluster repository
  participant Argo as Argo CD
  Block->>Plane: Upgrade with the new RunnerImage
  Plane->>Plane: Compute the list digest from the set and its images
  Plane->>Gateway: Build a replacement from the new list
  Gateway-->>Plane: The node report reads it serving
  Plane->>Repo: Commit the release with the new scale set
  Argo->>Repo: Read the release
  Argo->>Argo: Apply the AutoscalingRunnerSet
  Note over Argo: ARC's controller starts the next job's pod on the new image
```

A job that runs during the change ends on the image it started with. ARC's
controller starts each later job on the new image.

## Where the parts live

| File | What it holds |
|---|---|
| `components/runners.go` | `RunnerImage`, `RunnerInputs`, its checks, `Set.WithRunnerServices` and `Set.WithRunners`, which renders one scale set for each size the room holds, and `dockerBridges`, the interfaces Istio reroutes out of a job's pod |
| `components/runner_sizes.go` | The three `RunnerSize`s, with the CPU and memory each container of a job's pod asks for and is limited to, and `RunnerRoom` with its `MaxRunners`, `Shortfalls` and `Notes` |
| `pools/runners.go` | `pools.RunnerRoom`, which reads each server's room from the pools and the newest node report |
| `operator/robotcluster/runnerroom.go` | `fillRunnerRoom`, which puts that room on the cluster's runner inputs. A subscribe, an upgrade, its dry run and an observe all call it |
| `runner/Dockerfile`, `runner/tools.txt`, `runner/awscli.env` and `runner/gh.env` | The kit's runner image, the list of the apt packages it adds, and the pinned AWS CLI and GitHub CLI releases |
| `runnerimage_test.go` and `dind_test.go` | The checks of the built runner image and of the rendered dind container's daemon under Docker |
| `components/runners/runners.yaml` | The namespace and its Cilium policy |
| `components/runners/scale-set.yaml` | The template of each size's scale set and listener, its runner pod with each cache's address, and the Role and RoleBinding that let ARC's controller create each listener's Role |
| `components/runner_caches.go` and `components/runners/caches.yaml` | Each cache's sizes, upstreams and address, and the template of the caches, the registry's configuration and their Cilium policy |
| `packagecache/` and `cmd/package-cache/` | The Go and npm caches' server, its digest checks and the sweep |
| `controlplane/runners.go` | `CauseRunnerCacheDown` and the reading of each cache's health, and `CauseRunnerRoomShort` with the reading of the runner room's shortfalls |
| `components/runners/policies/` | The four pod policies that skip `mitstack-runners`, which `scripts/render-components.sh` writes |
| `components/gha-runner-scale-set-controller/gha-runner-scale-set-controller.yaml` | ARC's controller and its CRDs, which `scripts/render-components.sh` renders |
| `controlplane/runners.go` and `controlplane/manifests/runner-token.yaml` | The runner token's Secret, the sweep's Secret and the lease CronJob |
| `controlplane/scripts/cluster-tokens.sh` | The `runner-lease` verb the CronJob runs |
| `nodeconfig/documents.go` | The kubelet's disk eviction settings, a worker's static CPU manager policy, the scheduler's configuration that fills a server with jobs before the next one, and the two documents of a worker whose jobs run in their own user namespace |
| `nodeconfig/rerender.go` | `Rerender`, which reads whether a running node carries the disk eviction settings and the `mitstack-job-isolation` document |
| `report/members.go` | The reading of a node under disk pressure |
| `report/report.yaml` and `report/scripts/report.sh` | The runner sweep's settings, its list of EphemeralRunners and its `sweep_runners` function |
| `operator/robotcluster/runners.go` | `Cluster.RunnersDegraded`, which reads the sweep's member for a block |
| `operator/robotcluster/jobisolation.go` | `Cluster.IsolatesJobs`, which tells a block whether every worker isolates its jobs |

[The development page](development.md) explains how to render the
controller and the policies again.
