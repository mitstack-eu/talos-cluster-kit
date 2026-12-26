# How a cluster ships its logs, metrics and traces

This page is for a block author whose cluster sends its telemetry to a backend,
and for an app team that wants to send its own. The kit installs an OpenTelemetry
Collector for this, a program that reads, masks and forwards telemetry. Back to
[the README](../README.md).

## Turn it on

Fill `Plane.Telemetry` from the outputs of the backend your block requires. Any
backend that takes OTLP, OpenTelemetry's protocol, over HTTPS will do:

```go
plane.Telemetry = components.TelemetryExport{
	Resource:        "scaleway.cockpit",
	MetricsEndpoint: "https://metrics.example.com/otlp/v1/metrics",
	LogsEndpoint:    "https://logs.example.com/otlp/v1/logs",
	TracesEndpoint:  "https://traces.example.com/otlp/v1/traces", // optional
	TokenHeader:     "X-TOKEN",
}
```

`Resource` is the type of the required backend, from which the cluster leases its
push token. Without `TracesEndpoint` no trace leaves a node. A plane that leaves
`Telemetry` empty runs no Collector.

The kit refuses an endpoint that is no `https` address with a host, a
`TokenHeader` that is no header name, and an export without `Resource`. The
endpoints need names that resolve outside the cluster.

## What the Collector reads

The Collector runs as two workloads:

| Workload | What it reads |
|---|---|
| `mitstack-telemetry-node`, on every node | Each container's log, the logs of Talos's own services and of the kernel, the kubelet's metrics, and what [the apps on its node push](#send-an-apps-own-telemetry) |
| `mitstack-telemetry-cluster`, one instance on a control-plane node | Kubernetes events, the state of the cluster's objects, and the metrics of Argo CD, OpenBao, the [egress guard](egress-guard.md) and each database |

Metrics are read every 60 seconds. Only the names in `telemetryKeptMetrics` in
`components/telemetry.go` leave the cluster, because a backend such as Scaleway
Cockpit bills each stored value. To send another one, add its name to
`telemetryReadMetrics`, together with the dashboard panel or alert rule that
reads it. A test refuses a name without a reader.

A target that cannot be read sends `up` with the value 0, so it does not
disappear without a trace.

## When log lines come twice or go missing

The node workload keeps no note of where it stopped. After a restart it reads
Talos's logs again from their start and leaves out lines over an hour old:

- Up to an hour of Talos and kernel lines can arrive twice. Lines that name no
  time all arrive again, under a new time.
- After a stop of more than an hour, the older Talos lines never reach the
  backend.
- While the backend cannot be reached, each batch is retried for five minutes and
  then dropped.

A line in Talos's logs that names no time can arrive about 20 seconds late.

## How records are tagged and masked

Each record carries `mitstack.app`, from its namespace's `mitstack.dev/app` label,
and `mitstack.subscription.id`, the cluster's id. Metrics also carry the names of
their node, namespace, pod and volume claim, so an alert rule can group by them.

The Collector replaces tokens, keys, passwords, e-mail addresses, IP addresses and
card numbers with `****`. An attribute whose name suggests a secret, such as
`password` or `cookie`, loses its whole value. The masks work by pattern, so do
not log a secret and rely on them.

## Send an app's own telemetry

An app pushes to the Collector on its own node and needs no token. The block
passes this address on as an output named `otlpEndpoint`:

```text
http://mitstack-telemetry-otlp.kube-system.svc.cluster.local:4318
```

Set it as `OTEL_EXPORTER_OTLP_ENDPOINT`. The network policies already allow the
call from every app's namespace.

The Collector takes a record's identity from the address the call comes from. It
overwrites any `k8s.*`, `mitstack.app` and `mitstack.subscription.id` attribute
the app set, and drops a record from an address that no pod on the node holds. On
a trace it also deletes the request body, the query string and the authorization
and cookie headers.

No test sends a push through the Service inside the mesh of a real cluster. If the
sender's address were lost there, the push would be dropped, not credited to
another app.

## How the push token is renewed

The CronJob `mitstack-telemetry-lease` runs every 15 minutes. It leases a new
token from the platform when the current one has 11 hours or less left, or was
leased for other signals. The token may only write those signals.

The Collector starts once the first lease has written the token, so a new cluster
sends nothing for up to 15 minutes. A lease that fails leaves the old token in
place, and the next run tries again. The [node report](node-report.md) names the
failed run.

## Watch a database's backups

Four metrics say when a database's backups last worked and last failed, in seconds
since 1970. The first two are about the archive of the change log, and the others
about whole backups:

- `cnpg_pg_stat_archiver_last_archived_time`
- `cnpg_pg_stat_archiver_last_failed_time`
- `barman_cloud_cloudnative_pg_io_last_available_backup_timestamp`
- `barman_cloud_cloudnative_pg_io_last_failed_backup_timestamp`

No rule of the kit reads them, so write your own. Group by `cnpg_cluster` and the
namespace, since a failover moves the value to another pod. An archive time of -1
or a backup time of 0 means that it never happened.

The Collector reads only databases in a namespace labelled
`mitstack.dev/database-slice=true`, and only over plain HTTP.

## The dashboards and alert rules

The kit holds dashboards and alert rules for every Talos cluster, and installs
none of them on a cluster. The block that sets up the backend reads them from
`components.TelemetryDashboards()` and `components.TelemetryRules()` and writes
them into the backend's Grafana and its rule evaluator. The files are in
`components/telemetry/`:

| File | What it covers |
|---|---|
| `dashboards/answers.json` | What needs attention on each cluster, and where to look next |
| `dashboards/cluster.json` | The nodes, pods and volumes of each cluster |
| `rules/metrics/cluster.yaml` | Silent nodes and clusters, disks and volumes over 80% full, Argo CD drift, and OpenBao sealed or unreachable |
| `rules/metrics/answers.yaml` | Nodes not ready, stuck pods, restarting containers, and workloads below their size |
| `rules/metrics/egress-guard.yaml` | The egress guard refusing connections |
| `rules/logs/answers.yaml` | Refusals by Kyverno, bursts of errors, denied OpenBao logins, failovers and backup errors |
| `rules/logs/scheduled-jobs.yaml` | A scheduled run that failed |
| `rules/logs/autoscaler.yaml` | A pool that cannot order a worker for waiting pods |

Each dashboard reads its data source through a variable, so the block sets that to
the cluster's own source.

`ScheduledRunFailed` fires ten minutes after a failed run and ends with the next
good run, or two hours after the failure. The end of the alert is therefore no
proof that a nightly job has worked since. A run that hangs raises no alert unless
its Job has an `activeDeadlineSeconds`.

`StackAlertFiring`, `AdmissionProbeWentQuiet` and `ScheduledRunFailed` have not
yet been proven in a live rule evaluator.
