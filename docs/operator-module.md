# How to build an operator on the kit's modules

An operator is the web service behind a mitstack block. mitstack calls it to
subscribe an app to the block, to upgrade it, to check its health and to delete
it. This page is for the author of a cluster block's operator. It covers the two
Go modules that hold what such operators share:

| Module | What it holds |
|---|---|
| `github.com/mitstack-eu/talos-cluster-kit/operator` | The operator's start-up, the reads of a request, the log reader, and `clusterrepo`, which keeps the cluster's Git repository on GitHub |
| `github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster` | Everything an operator does to a cluster of Hetzner Cloud servers, with or without a dedicated server rented from Hetzner's Robot service |

Both build on [block-kit](https://github.com/mitstack-eu/block-kit), the library
every Go block uses. The kit's main module does not require block-kit.

## Which versions to require

Require the kit and each module you use at the same version. A release tags all
three at once on one commit: `v0.270.0`, `operator/v0.270.0` and
`operator/robotcluster/v0.270.0`, for example.

```
require (
	github.com/mitstack-eu/talos-cluster-kit v0.270.0
	github.com/mitstack-eu/talos-cluster-kit/operator v0.270.0
	github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster v0.270.0
)
```

The kit's tag also fixes the tools image, the container image the cluster's own
Jobs run in. Raising the version in `go.mod` therefore moves that image too.
Never require a commit of `main`: its `tools.Image` carries the tag `unreleased`
and names no published image. `operator.RefuseUnreleasedTools` refuses to build
a cluster from it with `tools-image-unreleased`.

## How the operator starts

An operator's `main` is one call:

```go
func main() { operator.Main(handlerConfig, routes) }
```

`handlerConfig` returns block-kit's `handler.Config`, with your manifest, your
resource and its observers. `routes` puts the handler on `/hook` and `/logs`,
beside the health check. Keep the routes in your own source: `blockverify`,
block-kit's checker, asks for the test that no secret reaches `/logs` only when
your module names that path.

| Setting | Effect |
|---|---|
| `MITSTACK_JWKS_URL` | Where mitstack publishes the keys it signs its calls with. The operator does not start without it. |
| `LISTEN_ADDR` | The address the operator listens on, `:8080` when empty. |
| `MITSTACK_EGRESS_GUARD` | [The proxy](egress-guard.md) that is the operator's only way out. block-kit's forwarder starts before any call leaves, and the operator does not start when the forwarder cannot. |
| `MITSTACK_EGRESS_TOKEN_FILE` | The file that holds the operator's token for that proxy. Required with it. |
| `MITSTACK_ENROLMENT_CODE` or `MITSTACK_PLATFORM_TOKEN_FILE` | The operator [fetches its jobs from mitstack](https://github.com/mitstack-eu/block-kit/blob/main/docs/helpers.md#fetching-a-copys-jobs-from-the-platform) as well as answering calls. |
| `MITSTACK_GITHUB_API_HOSTS` | GitHub API hosts allowed beside `api.github.com`. |

`GET /logs` answers from the last 500 lines written through Go's standard
logger. After a stop signal the operator finishes running calls for up to 25
seconds, inside the 30 seconds Kubernetes waits by default. A job that runs longer
ends without an answer, and mitstack can hand it out again, so every job must be
safe to repeat.

## What the operator module reads from a request

| Function | What it gives | What it refuses with |
|---|---|---|
| `HetznerToken` | The Hetzner Cloud token | `missing-hetzner-access` |
| `AppName` | The app's name | `missing-param` |
| `ControlPlaneSize` | 1 or 3 servers, from `controlPlaneSize`; 3 when the request names none | `invalid-param`; `restore-drill-missing` for one server on a cluster that hosts the platform |
| `RefuseUndeclaredSize` | Nothing; it checks the size against the one your manifest lists servers for | `control-plane-size-undeclared` |
| `RequestSecrets` | Every secret value to mask in logs | |
| `NewestReportNodes` | The nodes in the newest [node report](node-report.md) after a given time | |

## How a person reads the cluster's logs in mitstack

`operator.LogsReader` answers mitstack's request for a cluster's log lines from
the Cockpit the app is bound to. Cockpit is Scaleway's store for logs, and
[the telemetry page](telemetry.md) says how the lines get there. Hand its `Read`
to `handler.Config.SubscriptionLogs`, and its `Values` to
`SubscriptionLogValues`, which lists the nodes and services a person can filter
on.

Without a filter an answer covers the last 15 minutes and at most 1,000 lines, newest
first. It never reaches back more than 24 hours or takes more than 1 MiB. The reader
gives up after 8 seconds, since mitstack waits 10.

The reader accepts the filters `namespace` and `pod` beside mitstack's common ones.
Declare those two in your manifest under `spec.lifecycle.logFilters`, so that a
person can choose them. The filters `node` and `service` work only when the
manifest lists `log-values` under `spec.lifecycle.operations`.

Set `HostedApps` on a cluster that runs other organisations' apps. A person then
reads only the system namespaces and the namespaces of their own organisation's
apps. `operator.ReportedHostedApps` reads those from the newest node report, so a
cluster that sent no report yet shows the system namespaces alone. Leave the field
nil and the reader never shows more than those.

| Refusal | What to do |
|---|---|
| `logs-store-unbound` | Bind the app to a `scaleway.cockpit` block. Until then the lines stay on the nodes. |
| `logs-read-lease-unusable` | Read the message. A lease that carried no token is worth one retry. |
| `logs-read-refused` | Cockpit refused the read token. The message carries its answer. |
| `invalid-filter` | Drop the filter the message names. |

## How the cluster's repository is kept

Each cluster has a private GitHub repository named `<app>-cluster`, from which
Argo CD, the cluster's deployment tool, reads what to run. `clusterrepo` creates,
marks, seeds, observes and deletes it.

A repository belongs to a subscription when it carries two topics: `mitstack-`
followed by the block's id, and `mitstack-` followed by the subscription's id in
lowercase, with a hyphen for each underscore. The package writes only to a
repository with both.

| Refusal | What to do |
|---|---|
| `repository-not-marked` | A repository of that name exists without the topics. Add both if it belongs to this cluster, or rename or move it. |
| `missing-github-access` | Connect GitHub again: the connection's token or owner is empty. |
| `untrusted-api-base` | The request names an API host outside the allowed list. |
| `invalid-subscription` | The id does not fit in a GitHub topic, which holds 50 lowercase letters, digits and hyphens. |

The first seed writes `cluster/README.md` and `repository-credentials/README.md`
when they are missing. `Ensure` also deletes a `.snyk` file at the root, and
leaves every other file alone.

`Delete` removes the repository and its history. It does not check the topics
itself, so read them first, as the robot cluster module does.

## How to set up the robot cluster module

`robotcluster.New` takes a `Config`. It panics without `Block` and `Boundary`,
the text that separates the parts of a server's start-up data. It also panics
when `Runners` is set without `Autoscaler`.

```go
var cluster = robotcluster.New(robotcluster.Config{
	Block:    "example-talos-cluster",
	Boundary: "example-talos-cluster-user-data",
})
```

| Field | Left empty | Set |
|---|---|---|
| `DeclaredSize` | A request may ask for 1 or 3 control-plane servers | Only that size is accepted. Set it to the number of servers your manifest lists. |
| `ClusterType` | `hetzner.kubernetes-cluster` | The name and type your manifest gives the cluster |
| `DedicatedServerOptional` | Every request must name a dedicated server | A request may leave it out, and apps run on the [Cloud pool](cloud-pool-scaling.md) |
| `RobotServerListRequired` | A Robot login with no server list may reach any server it holds | The connection must list [the servers the login may reach](robot-workers.md) |
| `Autoscaler` | The operator orders the pool's servers | [The cluster autoscaler](cluster-autoscaler.md) orders and deletes them |
| `Runners` | No GitHub Actions runners | [The runner services](runner-services.md) a request asks for |
| `Harbor`, `Registry` | No image registry | [Harbor](harbor.md), and the resource your manifest declares it under |
| `GatewayEgressPorts` | The gateways forward port 443 to outside addresses | These ports [as well](gateways.md#which-outside-ports-a-gateway-forwards) |
| `PlatformURL` | mitstack's own platform | Another installation of the platform |

The remaining fields replace clients and the clock, which tests use.

## Which calls to pass on

Pass block-kit's `EnsureResourcesOwning`, `Delete`, `Observers`,
`TypeObservers` and `PlanReplacements` on to the cluster. Use
`EnsureResourcesOwning` rather than `Ensure`, because it returns the gateways'
certificate authority, which mitstack must keep for the block. A cluster without
it cannot sign a new gateway.

One subscribe takes many calls. mitstack gives each call two minutes, so each
one does what needs no waiting, takes at most one step that waits for Hetzner,
and answers that it is still working. mitstack then calls again, and the module
reads Hetzner and GitHub afresh to find the next step. It keeps no state of its
own between calls. The network and the repository come first, then
[the control plane](cloud-control-plane.md), the dedicated server and the Cloud
workers.

Two rate limits make the answer "still working" as well, and name the time to call
again:

- After Hetzner refuses a call for its rate limit, the operator sends no call with
  that token for a minute. The wait doubles with each refusal in a row, up to an
  hour, and ends earlier when Hetzner names an earlier time.
- GitHub accepts 80 requests a minute that create content, and each file in a commit
  takes one. The first commit of a cluster that hosts the platform holds more files
  than that, so it takes more than one minute. The main branch moves only once every
  file is sent, so Argo CD never reads half a commit.

`PlanReplacements` serves mitstack's dry run of an upgrade. It names the nodes,
workers and gateways the upgrade would replace at that moment. The dry run also
names the nodes that take a new configuration and those that will reboot, or says
why it cannot know. **A clean dry run does not promise that the upgrade starts**:
some refusals, such as `runner-room-misfit`, come only from the upgrade itself.

## What a delete removes for good

`Delete` removes the cluster's Cloud servers, network, load balancers and
[snapshots](snapshots-and-etcd-recovery.md), and that includes the snapshot
that holds the cluster's keys. It releases the dedicated server without erasing
its disks, cancels the vSwitch, and then deletes the repository if it carries
both topics. Nothing in the module brings the cluster back afterwards, so save
data elsewhere first.

Two refusals leave something behind for a person to finish.
`robot-left-in-place` means the operator could not read the dedicated server at
Robot, so the server and its vSwitch stay as they were.
`repository-left-in-place` means the GitHub connection could not be used, so the
repository stays. Each message gives the reason.

## How to test your operator

`robotclustertest` plays Hetzner, Robot and GitHub in memory.
`robotclustertest.New(t, sub, robotclustertest.WithOperator(cfg))` gives an
environment, and its `Block` method hands your handler configuration to
block-kit's `kittest.AssertBlock`. No server is ordered. `Settle` moves the clock a
minute for each subscribe until the cluster reads present. A test that uses
`robotclustertest.CaptureSteps` must not run in parallel, because that function
replaces the log every test of the process writes to.

The kit's own tests of the modules run from their directories, since `./...` at
the root skips a nested module: `go -C operator test -race ./...` and
`go -C operator/robotcluster test -race ./...`.
