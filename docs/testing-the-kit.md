# How to test the kit

This page is for a maintainer who wants to know which test to run for a change, and
what the tests cannot show. Back to [the README](../README.md).

## Which test shows what

The picture shows the three places a change is tested. Each one shows something the
one before it cannot.

```mermaid
flowchart LR
    You(["Maintainer"]) -->|runs| Go{{"Go tests"}}
    Go -->|run the rendered scripts with| Fakes["Fake commands"]
    You -->|runs with a build tag| Docker{{"Docker tests"}}
    Docker -->|start| Real["Real API server, Kyverno, Traefik"]
    You -->|starts| Cluster{{"Scratch cluster"}}
    Cluster -->|rents servers at| Hetzner("Hetzner Cloud")
```

The picture was read from `testutil/`, the test files with a build tag, and
`cmd/scratch-cluster`. All three answer to whoever ran them, or to CI. CI runs the
first two. You start the third yourself, as [its own page](scratch-cluster.md) shows.

## Run the Go tests

You need `bash`, `curl`, `jq`, `gpg`, `git`, `python3` and `openssl` on your `PATH`.
The node report's tests also need Linux on amd64. On their first run they fetch the
pinned `jq` from `github.com`. The scratch tests need `perl`.

```bash
go test -race ./...
go test -run TestRemoveMemberJob ./etcd/
go -C operator test -race ./...
go -C operator/robotcluster test -race ./...
cd cmd/scratch-cluster && go test -count=1 -run 'Attack|Bypass|Guard|Capture|Tunnel|WorkloadNodes' .
```

The second line is an example of one test alone. The first line does not reach the
nested modules, so the next three run from their own directories. The last one tests
the [attack on the egress guard](egress-guard.md) against a fake guard.

A script test runs the script a rendered Job or server carries, or the file the
tools image holds. The fakes write down each call, and the test reads the order from
that record:

| Fake | What it stands in for |
|---|---|
| `testutil.NewTools` | `talosctl`, `kubectl`, `curl`, `skopeo`, `docker` and `systemctl` |
| `controlplane/cloudtest` | Hetzner Cloud |
| `robotclustertest` | Hetzner Cloud, Hetzner Robot and GitHub, for the robot cluster module |

The keys in `testutil/testdata/` were made for the tests and open nothing. Tests in the
root package must not call `t.Parallel()`, because they share a store of rendered
manifests that has no lock.

Several tests compare a render with a recorded file under `testdata/golden/`. After a
change you meant, run that package's tests with `-update` and read the changed lines.

## Run the Docker tests

The default run leaves these out, because they need Docker and the network. CI runs
all of them:

| Command | What it proves |
|---|---|
| `go test -tags mirror -count=1 -run '^TestPrepareScript_Mirrors' ./gateway/` | A gateway copies an image for several processor types with its digest unchanged |
| `go test -tags upload -count=1 -run '^TestUpload_' .` | Traefik lets through an upload of 75 seconds, longer than its own default of 60, and cuts off a sender that stops |
| `go test -tags dind -count=1 -run '^TestDind_' .` | A container of a [CI job](runner-jobs.md) stays on the job's cores and shares its `/tmp` |

The next group needs a built tools image:

```bash
docker build -t talos-tools:ci -f tools/Dockerfile .
TOOLS_IMAGE=talos-tools:ci go test -tags apiserver -count=1 -run '^TestAPIServer_' .
TOOLS_IMAGE=talos-tools:ci go test -tags apiserver,collector -count=1 -run '^TestCollector_' .
TOOLS_IMAGE=talos-tools:ci go test -tags toolsimage -count=1 -run '^TestToolsImage_' .
```

| Test | What it proves |
|---|---|
| `TestAPIServer_` | The rendered rights are enough for the real `kubectl`. The security scan, the handover, the autoscaler's clean-up and the policies work against a real API server. It needs the internet for the signature policy |
| `TestCollector_` | The telemetry Collector tags and masks what a pod sends |
| `TestToolsImage_` | A gateway finds every file it needs in the image. The test starts a registry on `127.0.0.1:5000`, so that port must be free |

To run every check CI makes on the image, name it as CI does, since the script picks
its checks by the name:

```bash
docker build -t local/talos-cluster-kit-tools:ci -f tools/Dockerfile .
scripts/image-check.sh local/talos-cluster-kit-tools:ci
```

The runner image has [its own test](runner-image.md).

## What no test shows

These need a cluster:

- **The real Talos API.** No test runs the security scan's reader, `process-list`,
  against it. A cluster's own scan does.
- **The real egress guard.** The attack script and the packet capture run against
  fakes and made-up frames. The flag `-attack` of the scratch cluster runs both for
  real.
- **Debug containers and private signatures.** [Changing a policy](changing-a-policy.md#what-no-test-shows)
  says how to see them.

## Refresh the Grafana comparison

The dashboard "Cluster answers" and its rules were first made by hand in Grafana.
`components/telemetry_answers_test.go` proves that the kit's versions still say the
same. It reads `components/testdata/grafana-export/answers.json`, a shortened export
with the queries, thresholds and waiting times. One difference is allowed: the rule
"Stack alert firing" leaves out its own alert.

Derive that file, and never edit it by hand:

1. Ask the mitstack team for the two full exports, `cluster-answers.api.json` and
   `playground-rules.export.json`. They name data sources, folders and users, so they
   never belong in this repository.
2. Put both in an empty folder outside the repository and run this there:

   ```bash
   jq -n --slurpfile d cluster-answers.api.json --slurpfile r playground-rules.export.json '
   def kind: {prometheus: "metrics", loki: "logs", tempo: "traces"}[.] // error("no kind for the data source type \(.)");
   def comparison: {gt: ">", lt: "<"}[.] // error("no comparison for the threshold \(.)");
   {
     panels: [$d[0].dashboard.panels[] | . as $p | {title, type, queries: [(.targets // [])[] | {kind: ((.datasource // $p.datasource).type | kind), text: (.expr // .query)}]}],
     rules: ($r[0].groups | if length == 1 then .[0] else error("the export holds \(length) groups") end | {interval, rules: [.rules[] | (.data[] | select(.model.type == "threshold")) as $t | (.data[] | select(.refId == $t.model.expression)) as $q | $t.model.conditions[0].evaluator as $e | {title, kind: ($q.model.datasource.type | kind), query: $q.model.expr, comparison: ($e.type | comparison), value: $e.params[0], pending: (.for // ""), noData: .noDataState}]})
   }' > answers.json
   ```

3. Copy the result over `components/testdata/grafana-export/answers.json`. Never copy
   it over `components/telemetry/dashboards/answers.json`, which is the dashboard
   itself.
4. Run the test. It also counts 46 panels and 12 rules, so change those numbers when
   the originals gained or lost one:

   ```bash
   go test -count=1 -run '^TestTelemetryAnswers_' ./components/
   ```
