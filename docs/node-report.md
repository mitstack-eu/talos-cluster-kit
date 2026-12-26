# What the node report carries

This page is for anyone who reads a cluster's node report or changes
`report/scripts/report.sh`, which builds it. For using a report to find a fault,
read [How to read a node report](reading-a-node-report.md). Back to
[the README](../README.md).

mitstack never connects to a cluster. Instead a CronJob in the namespace
`mitstack-node` reads the cluster every five minutes and posts one JSON body to
the platform, mitstack's API. The platform judges nine named checks on it, and
the result is the cluster's verdict.

## The members of a report

A cluster's nodes and their services:

| Member | What it holds |
|---|---|
| `nodes` | Each node's versions, addresses, zone, taints and boot ID. `machineConfig` names the kit release it runs, and `kubeletServing` whether its kubelet's certificate is verified |
| `etcd` | Each member's health, and the leader |
| `systemVolumes` | How each node's `STATE` and `EPHEMERAL` volumes are encrypted |
| `nodeMesh` | The pods each node's mesh proxy carries, the running pods it does not, and its log lines |
| `gateways` | Whether each gateway's image mirror answered, with a `reason` when it did not |
| `egress` | Whether a connection to Let's Encrypt opened through the default route |
| `jwks` | The key set the API server signs service account tokens with |

What runs on the cluster:

| Member | What it holds |
|---|---|
| `argocd` | Each Application's health, sync state, revision, last sync and applied objects, and what each of 17 Argo CD routes answers a caller without a session |
| `pods` | Every pod's node, phase and container states. A pod that fits no node also gives its requests, its placement and the scheduler's message |
| `images` | Each image that a pod or a workload names, with its digest |
| `ingresses` and `ingressAnswers` | Each Ingress with its hosts and addresses, and what the Traefik on each node answers for each host |
| `cloudNativePG`, `cloudNativePGPlugins`, `cloudNativePGObjectStores` | Each Postgres cluster with its primary, its archiving and its last backup, the plugins, and what each backup store can restore |
| `scheduledJobs` | Each CronJob a block labels `mitstack.dev/subscription`, at most 100, with its last success and any newer failure. `cut` says that more exist |
| `storage` and `services` | Every volume claim with its size, the default storage classes, and every Service |
| `openbao` | Whether each member is initialised, sealed and active, and the hash of a known value it serves |
| `subscriptionResources` | The objects blocks label `mitstack.dev/subscription`, for each object type that `subscriptionResourceKinds` says was read whole |

What protects it:

| Member | What it holds |
|---|---|
| `mesh` | The four results of [the mesh probe](mesh.md#how-the-node-report-checks-the-mesh) |
| `defaultDenyPolicies` | Each namespace's policy that blocks calls by default |
| `admission` | The API server's answer to a dry run of six objects that each break one rule |
| `securityScans` | The last run of [the daily scan](#the-daily-security-scan) and its two summaries |
| `repositorySecrets` and `appProjects` | Each sealed repository credential's name, project and address, and which repositories each project may read |

Some members appear only where they mean something:

| Member | When the report carries it |
|---|---|
| `serviceProbe` | The cluster runs OpenBao |
| `copySubjects` | The cluster [hosts the platform](hosting-the-platform.md) |
| `runners` | It runs [GitHub runners](runner-tokens.md#read-what-the-sweep-did) |
| `sealingCertificate`, or `sealingCertificateUnread` with the reason | It runs [the cluster autoscaler](cluster-autoscaler.md) |

The `checks` member names the contract, `node-report/v1`, and the nine checks:
`routes`, `exposure`, `credentials`, `version`, `advisories`, `admission`,
`default-deny`, `cis-benchmark` and `nsa-scan`. The platform fails a check whose
member reads `unreadable`.

## What the report may read

The report's account reads no Secret. It holds Talos's `os:reader` role, may read
logs in `istio-system` only, and keeps just the status, the size and one boolean
of an Argo CD answer. The admission dry runs never store an object, because a
policy refuses any request there that is not a dry run.

A failed Job of the kit, and a failed container that prepares a runner pod, give
the last 256 bytes of their log as `message`. No test checks that such a message
holds no secret. An app that sets the label
`mitstack.dev/rendered-by: talos-cluster-kit` on its own Job sends the end of
that Job's log too.

## When a read fails

One failed read does not hide the others. It stays in its member as
`{exitStatus, stderr}`, and a cluster without an operator, such as
CloudNativePG, shows the failed read in the same way.

Four reads must succeed: the nodes, the Applications, the key set and the etcd
members. When one fails, or the body or its signature cannot be made, the run
posts a report with only an `error`, unsigned, and ends as failed.

| Setting | Value |
|---|---|
| Longest single read, `REPORT_READ_SECONDS` | 21 seconds |
| Whole run | 264 seconds of the Job's limit of 280 |
| Posting again after no answer or a 408, 429, 500, 502, 503 or 504 | Every 5 seconds while the run's time lasts |
| Posting an applied-objects list again after such an answer | 3 tries, a second apart |
| Finished Jobs and their pods | Deleted after one day |

## The size limits

The platform takes at most 256 KiB in one report. A body over that limit loses
these parts, in this order:

1. The oldest log lines of the mesh.
2. The start time and the mesh state of each pod outside Traefik, `istio-cni` and
   ztunnel.
3. The error text of failed calls to Traefik. The exit status stays.

No step shortens a list of pods, images, claims or Services, since a partial list
would read as a whole one. A body that is still too large is refused, and the run
fails.

The objects each Application applied travel apart. The report names each list by
its digest in `resourcesDigest`, the platform answers with the lists it does not
hold yet, and the run posts those to `LISTS_URL`:

- One list may take 256 KiB. A larger one is left out, and the pod's log says so.
- One post carries at most 1 MiB, so several lists can take several posts.
- A platform without that route gets the lists inside the report. Whole lists
  then drop out until the body fits, the kit's own components first.

A list the platform did not store fails the run, with a log line that starts
`report: the platform` and gives the reason. The next report offers it again.

## How a report is signed

The block passes a proof script in `Plane.ReportProofScript`. The report runs it
on the finished body, and the script asks the API server for a token made for the
body's SHA-256. The post carries that token in the header
`Mitstack-Report-Proof`, so the platform can tell that the body came from this
cluster unchanged.

Use `reportproof.TokenRequestScript` from
[block-kit](https://github.com/mitstack-eu/block-kit/blob/main/docs/helpers.md#signing-a-node-report),
the Go framework for block operators. `report.Manifests` refuses inputs without a
script, and a script over 2,048 bytes.

## The daily security scan

The CronJob `mitstack-security-scan` runs at 03:17 in the scheduler's time zone,
on one control-plane node, with an hour to finish. kube-bench runs the CIS
benchmark `cis-1.10`, and kubescape the NSA framework without exceptions. Know
three limits when you read a result:

- Each run reads one control-plane node, and no run reads a worker's kubelet.
- Check 4.3.1 always fails, since it looks for kube-proxy, which the kit turns
  off.
- Each summary is cut to 16 KiB. The totals stay whole.

A tool that fails leaves its `error` in the summary, and the Job runs again. A
scan that never starts shows why in `securityScans.runner`, with the newest 20
events of its Job. `tools/scan.env` pins both tools.
