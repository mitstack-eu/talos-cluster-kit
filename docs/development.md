# Developing the Talos cluster kit

This page is for anyone changing talos-cluster-kit: where the component set
comes from, where each script lives, how its tests run it, and what CI proves
before a release is tagged. Every path below is relative to the repository
root.

Back to [the README](../README.md).

A block, a board and the other workspace terms this page uses are defined in
[the workspace glossary](https://github.com/mitstack-eu/mitstack-workspace/blob/main/docs/glossary.md).

## Where the component set comes from

The component set is the manifests every Talos cluster starts with.
The table lists its files. `scripts/render-components.sh` writes the first
six rows from pinned sources, each checked against a pinned sha256, and refuses
any image that is not named by digest. The CloudNativePG files are copied from
a release, and the rest are written by hand. The hosting set's files follow in
a second table. [The README's mesh section](../README.md#how-every-call-between-pods-proves-who-makes-it)
explains the mesh's terms used here: the CNI agent, ztunnel, port 15008, the
exceptions for callers with no identity, and a Postgres instance's port 8000.

| File | Source | What it runs |
|---|---|---|
| `components/cilium/cilium.yaml` | The cilium 1.19.9 chart with `components/render/cilium-values.yaml` | Cilium as the network plugin and in place of kube-proxy, with Hubble off so the chart mints no key, and with no privileged container, as [the README](../README.md#what-cilium-holds-of-each-node) explains |
| `components/cilium/policy-crd.yaml` | Cilium v1.19.9's `CiliumClusterwideNetworkPolicy` CRD | The CRD the metadata policy needs before Cilium's operator starts |
| `components/argocd/argocd.yaml` | The argo-cd 10.10.5 chart with `components/render/argocd-values.yaml`, Dex and the local `admin` account off | Argo CD v3.5.5 in namespace `argocd`, which no password signs in to and which keeps each object's health on its Application, with a health check that reads a CloudNativePG Cluster passing through a switchover, failover, upgrade or configuration change as Progressing |
| `components/kyverno/kyverno.yaml` | The kyverno 3.10.0 chart with `components/render/kyverno-values.yaml`, its tests and Helm hooks off | Kyverno v1.20.0 in namespace `kyverno`, its images from `ghcr.io`, and its webhooks skipping the system namespaces. The background controller is the kit's own build of the same release, as [the README](../README.md#why-kyvernos-background-controller-is-the-kits-own-build) explains |
| `components/local-path-provisioner/local-path-provisioner.yaml` | The local-path-provisioner 0.0.37 chart with `components/render/local-path-provisioner-values.yaml`, taken from the source archive of the commit the project's v0.0.37 tag names, since the project publishes no chart repository | Rancher's local path provisioner in namespace `local-path-storage`, behind the default StorageClass `local-path`, keeping each claim on the user volume `local-path-provisioner` |
| `components/istio/istio-base.yaml`, `istiod.yaml`, `istio-cni.yaml`, `ztunnel.yaml` | Istio's base, istiod, cni and ztunnel 1.32.1 charts, each with its values file in `components/render/` | Istio in ambient mode in namespace `istio-system`: its CRDs, istiod with no sidecar injector, the CNI agent that puts every pod outside `kube-system`, `istio-system` and `kyverno` in the mesh, and ztunnel on every node |
| `components/cloudnative-pg/cloudnative-pg.yaml`, `components/cloudnative-pg/namespace.yaml` | Copied from mitstack-eu/cluster-bases v0.4.0, with the operator's header and `POSTGRES_IMAGE_NAME` changed, and the closing comment line the render script gives a document that ends in a block scalar, which the paragraph below the table shows | The CloudNativePG 1.30.1 operator in namespace `cnpg-system`, with its PgBouncer image and its default Postgres image by digest. The default is Postgres 16.15, the image postgres-db-kube pins, so the gateway mirrors it |
| `components/admission/policies/` | Written by hand | The Kyverno policies that require the `mitstack.dev/app` label, give each app namespace `mitstack-default-deny`, refuse a pod the mesh leaves out, refuse a PeerAuthentication that takes a call with no workload identity, and refuse a pod outside the system namespaces that mounts a host path, sets no CPU or memory limit, names an image outside mitstack's registries or names an image without its digest. One more writes each CloudNativePG database's peer policy, as [the README's mesh table](../README.md#how-every-call-between-pods-proves-who-makes-it) explains. The first three of those pod policies skip the system namespaces and five more, which [the README's table of skipped namespaces](../README.md#which-namespaces-the-pod-policies-skip) lists |
| `components/admission/mitstack-verify-image-signatures.yaml` | Written by hand, as a template `components.SignaturePolicy` renders for a cluster's signer list | The signature policy and the egress limit on Kyverno's admission controller, which [the README's section on signatures](../README.md#how-a-cluster-checks-who-signed-an-image) explains |
| `components/mesh/strict-mtls.yaml`, `probes.yaml`, `cloudnative-pg.yaml`, `argocd.yaml` | Written by hand | The mesh-wide `STRICT` PeerAuthentication, the Cilium policy that admits the kubelet's probes from `169.254.7.127`, the CloudNativePG operator's webhook exception, the ports and callers a Postgres instance takes with the ClusterRole that lets Kyverno write each database's peer policy, and the network policies that admit the mesh's port 15008 between Argo CD's pods |
| `components/mesh/probe.yaml` | Written by hand | The mesh probe's target in namespace `mitstack-mesh-probe`, on the local path provisioner's busybox image, and the Cilium policy that admits only the node report and its outside probe in `kube-system` to it, as [the README](../README.md#how-the-node-report-shows-the-mesh-refusing-a-call) explains |
| `components/network-policies/mitstack-database-slices.yaml` | Written by hand | The Cilium policy that lets the Postgres instances of a database slice, a namespace labelled `mitstack.dev/database-slice=true`, reach the API server and each other. It admits the CloudNativePG operator and the node report on 8000, the instance manager's port, and the pods of every app slice, a namespace labelled `mitstack.dev/subscription`, on 5432, as [the README](../README.md#which-namespaces-the-pod-policies-skip) explains below its table |
| `components/local-path-provisioner/namespace.yaml`, `components/local-path-provisioner/flows.yaml` | Written by hand | The provisioner's namespace at the privileged Pod Security level, and the Cilium policy that lets its pods reach the API server |
| `components/metadata/metadata-block.yaml` | Written by hand | The policy that drops pod traffic to `169.254.169.254` and isolates nothing else |
| `components/logs/collector.yaml` | Written by hand, as a template `components.LogCollector` fills | The node-local OpenTelemetry Collector on the host network |

`components.Hosting` adds these files for a cluster that hosts the platform,
except `talossecrets/talos-secrets.yaml`, which only a release carries.
The script renders each chart with its CRDs and without its tests, and pins
each chart with the sha256 its repository's `index.yaml` publishes.

| File | Source | What it runs |
|---|---|---|
| `components/openbao/openbao.yaml` | The openbao 0.30.2 chart with `components/render/openbao-values.yaml` | OpenBao 2.7.1 in namespace `openbao`: three Raft members on TLS with the static seal |
| `components/cert-manager/cert-manager.yaml` | The cert-manager v1.21.2 chart with `components/render/cert-manager-values.yaml`, its startup check off | cert-manager in namespace `cert-manager` |
| `components/trust-manager/trust-manager.yaml` | The trust-manager v0.25.0 chart with `components/render/trust-manager-values.yaml` | trust-manager in namespace `cert-manager`, reading Secrets only in `openbao` |
| `components/external-secrets/external-secrets.yaml` | The external-secrets 2.11.0 chart with `components/render/external-secrets-values.yaml` | External Secrets in namespace `external-secrets`, its webhook certificate from cert-manager |
| `components/sealed-secrets/sealed-secrets.yaml` | The sealed-secrets 2.20.0 chart with `components/render/sealed-secrets-values.yaml` | The Sealed Secrets controller in `kube-system`, with key renewal off |
| `components/traefik/traefik.yaml` | The traefik 41.6.1 chart with `components/render/traefik-values.yaml` | Traefik on every node in namespace `traefik`, on NodePorts 30080 and 30081. `Set.PublishingIngress` in `components/hosting.go` replaces the chart's published Service argument with the ingress load balancer's address for the files a block commits, and the gateways serve the file as rendered |
| `components/plugin-barman-cloud/plugin-barman-cloud.yaml` | The plugin-barman-cloud 0.9.0 chart with `components/render/plugin-barman-cloud-values.yaml` | CloudNativePG's Barman Cloud Plugin v0.16.0 in namespace `cnpg-system`, with the image it adds to a Postgres pod by digest, so the gateway mirrors it. [The README](../README.md#how-a-postgres-cluster-backs-up) explains it |
| `components/hosting/tls.yaml`, `components/hosting/flows.yaml`, `components/hosting/mesh.yaml` | Written by hand | OpenBao's authority and certificate, its trust bundle, the flows the hosting namespaces allow, the ports OpenBao takes, and the webhook and Traefik ports that take a call with no workload identity |
| `components/hosting/seal-key.yaml`, `sealed-secrets-key.yaml`, `deploy-key.yaml`, `cluster-repository.yaml`, `storage.yaml` | Written by hand, as templates `components.Hosting` fills | The inline manifests that carry the install's secrets, the deploy keys, Argo CD's credential for the cluster repository and OpenBao's volumes |
| `talossecrets/talos-secrets.yaml` | Written by hand, as a template `talossecrets.Manifests` fills | The two CronJobs in `mitstack-node` that commit a hosting cluster's Talos secrets bundle as a PGP message, their accounts, and the ConfigMap the message passes through |
| `openbaoinit/openbao-init.yaml` | Written by hand, as a template `openbaoinit.Manifests` fills | OpenBao's init Job in `mitstack-node`, and the ConfigMap with the public key the Job encrypts the root token and recovery key to, `openbaoSealKeyRecipient` |

`components.Set.WithRunners` adds these files for a cluster with runner
services, which [the runner services page](runner-services.md) explains. ARC,
GitHub's actions-runner-controller, starts a pod for each GitHub Actions job.
Each job's pod runs in dind mode, Docker in Docker, with a Docker daemon in a
sidecar container. A lease is a short-lived GitHub token the platform grants
the cluster, which the CronJob `mitstack-runner-lease` writes into the
scale set's Secret.

| File | Source | What it runs |
|---|---|---|
| `components/gha-runner-scale-set-controller/gha-runner-scale-set-controller.yaml` | The gha-runner-scale-set-controller 0.15.1 chart from `ghcr.io/actions/actions-runner-controller-charts` with `components/render/gha-runner-scale-set-controller-values.yaml`, pinned by the sha256 of its OCI layer | ARC's controller and its CRDs in namespace `mitstack-runners`, watching that namespace alone |
| `components/runners/policies/` | Written by `scripts/render-components.sh` from the three pod policies in `components/admission/policies/` | The same three policies with `mitstack-runners` added after `local-path-storage` to each list of skipped namespaces |
| `components/runners/runners.yaml` | Written by hand | The namespace at the privileged Pod Security level, and the Cilium policy that lets its pods reach the API server, DNS and GitHub, and a job's pod the internet |
| `components/runners/scale-set.yaml` | Written by hand, as a template `components.Set.WithRunners` fills, following what the gha-runner-scale-set 0.15.1 chart renders in dind mode | The org's one AutoscalingRunnerSet, the manager Role and RoleBinding ARC's controller needs in the namespace, its listener off burst members, and each job's pod with a privileged Docker daemon sidecar on emptyDir volumes. With the runner inputs' switch `IsolateJobs` on, it also renders the `crun` RuntimeClass, the Kubernetes object naming the runtime a pod runs under, and each job's pod runs under it in its own user namespace with an unprivileged Docker daemon, as [the runner services guide](runner-services.md) explains |

mitstack-eu/cluster-bases is the repository of pinned third-party manifests
the k3s blocks copy from. It holds CloudNativePG, which the kit copies, and
none of the charts the script renders. This module renders those the way
cluster-bases renders its own, with a pinned chart, a values file and a check.
To change one, edit its values file or the script's pin, then render again:

```bash
scripts/render-components.sh
```

CI then runs the same script with `--check`, which fails when a committed file
differs from a fresh render.

The script also drops an empty `labels` or `annotations` map from the top-level
`metadata` of every document it renders, with `drop_empty_metadata_maps` in
`scripts/lib/empty-maps.sh`. The API server stores no empty map, so a document
that declares one never matches its live object, and Argo CD reads its
Application as OutOfSync, which means the cluster differs from the repository.
The step names no chart and no kind, and leaves a map anywhere
below the top-level `metadata` as it is. `rendered_set_test.go` runs
the step on documents that hold each kind of map and checks every rendered
manifest for a webhook that fails open, an autoscaler without a metrics API and
an empty map, as [the README](../README.md#what-the-rendered-components-must-look-like-for-argo-cd-to-read-them-synced)
describes.

The script also rewrites three rights in the cluster-wide role of istiod, the
Istio program that hands out the mesh's identities and routing. Istio's chart
writes that role, the ClusterRole `istiod-clusterrole-istio-system`, with a
wildcard in each of the three, and no chart value narrows them. The step is
`narrow_istiod_role` in `scripts/lib/istiod-role.sh`. It takes every name from
the render itself, so the kit keeps no list of its own.

| Right as the chart writes it | What the step writes in its place | Where each name comes from |
|---|---|---|
| Read every resource of Istio's API groups | Read each Istio resource by name | The plural of each Istio CRD in `components/istio/istio-base.yaml` |
| Read every resource of the two Gateway API groups | Read each Gateway API resource by name | The role's own rules that let istiod write a Gateway API resource's status, each name without its `/status` |
| Any action on an Ingress's status | `update` alone | The step |

A render stops with a message naming what the step did not find. It stops when
a chart update changes or doubles the text of one of the three rights, or when
either Gateway API status rule is missing, doubled or names something without
`/status`. It also stops when the render holds no such ClusterRole, or when the
base render holds no Istio CRD. When you see that message after an Istio update, read the
new chart's ClusterRole and change the step to match it. Then render again and
review the changed lines of `components/istio/istiod.yaml`. A name the chart
adds to a status rule passes through, so that review shows it.
`TestNarrowIstiodRole_FailsNamingTheTextOrRuleItDidNotFind` in
`rendered_set_test.go` gives the step each of these changes.

The same file checks what Cilium holds of a node.
`TestManifests_NoCiliumContainerRunsPrivilegedOrAddsACapabilityBeyondTheReadmesList`
reads [the README's table of Cilium's capabilities](../README.md#what-cilium-holds-of-each-node)
and compares it with every Cilium container of the default and the hosting
set. After a change to `components/render/cilium-values.yaml` or to the chart's
version, render again and bring that table in step with the render.

It also checks which service accounts may read the Secrets of every namespace.
`TestManifests_OnlyTheComponentsThatServeEveryNamespacesSecretsReadThem` lists
the accounts that may read a Secret in a namespace no manifest names, and an
account outside that list fails it.

Talos trims the blank space at both ends of each document of a manifest before
it decodes it, in `SetYAML` in Talos v1.14.4, so a document whose last value is
a block scalar loses that value's final line break. A block scalar is a value
written as `|` or `>` with its text on the indented lines below. The script ends
each such document with this comment line:

```yaml
# Talos trims each document before it decodes it, so this line keeps the value above whole.
```

The trim then removes the blank space after the comment, the value's final
line break stays inside the document, and the comment changes no object. The
CloudNativePG copy and the templates written by hand, such as
`components/logs/collector.yaml`, end such a document with the same line, and
`components/mesh/probe.yaml` writes its one-line answer as a double-quoted
string instead. `testutil.TalosObjects` in `testutil/talos.go` decodes a
manifest the way `SetYAML` does, and a test checks every manifest a node
applies with it, so a document a later change leaves ending in a block scalar
fails it.

Talos applies each manifest of the set once, creating every object that does
not exist yet and leaving an existing one as it is. A change to a component or
a policy therefore reaches a running cluster only through the files the
`rollout` package renders. A block commits those files to the cluster
repository at each upgrade, the block's operation that moves a running cluster
to a newer kit release, and Argo CD applies them, as
[the README's section on how a running cluster takes a release's components](../README.md#how-a-running-cluster-takes-a-releases-components)
explains. A field that a release drops leaves an object Talos created only
once that component's handover Job has had Talos give up its fields. On a new cluster, the first pass skips each object whose CRD is not yet
registered, such as the Kyverno policies, and Talos applies it on a later pass.

cluster-bases is private, so CI cannot fetch from it. A newer CloudNativePG
comes in by copying both files from a newer cluster-bases release and setting
the blob ids that `git rev-parse <tag>:cloudnative-pg/<file>` answers there in
`TestCloudNativePG_IsClusterBasesV040sComponentWithPostgres16AsItsDefault`.
That test undoes the operator's two changes, its header and its default
Postgres image, before it compares the blob.

Each admission policy has a `kyverno test` case under
`components/admission/tests/`, which CI runs with the Kyverno CLI v1.20.0, the
release the kit's background controller is built from:

```bash
kyverno test components/admission/tests
```

Kyverno's controllers hold no right to read every kind, so each kind a policy
matches or generates has its rule in `components/render/kyverno-values.yaml`. A
policy that matches a kind the reports controller may not read stays not ready,
and its status names the missing permissions.

The `report-admission-fixtures` case runs the six policies that refuse a pod
or a Deployment, `mitstack-require-app-label`, `mitstack-require-mesh`,
`mitstack-disallow-host-path`, `mitstack-require-resource-limits`,
`mitstack-restrict-image-registries` and `mitstack-require-image-digest`,
against the six fixtures in `report/admission/` that the node report tries.
The fixtures for the app label, the host path, the limits, the registries and
the digest each break one rule, and the matching policy refuses that fixture
alone. `mitstack-require-mesh` admits all six. One fixture is refused by none
of these policies: `pod-security-restricted`, which Pod Security refuses. The
`kube-app-deploy` case feeds the four pod policies a Deployment shaped like
the ones the kube-app-deploy block deploys for an app. It also feeds the
registry policy and the digest policy a `secrets-import` Job shaped like the
one that block runs, once with the busybox image the kit pins, which the
registry policy admits, and four times with a variant of it, which that policy
refuses: another tag, another digest, the tag with no digest and another
Docker Hub image. The digest policy refuses only the variant with no digest.
The `cloudnative-pg` and `acme-http01-solver` cases feed the policies the pods
that CloudNativePG and cert-manager start in an app namespace. The
`cloudnative-pg` case also holds a Postgres pod and a restore pod that carry
the container the Barman Cloud plugin adds. The policies admit both, refuse
that container with no limits, and refuse it from another release of the
plugin. The `mitstack-require-image-digest` case feeds the digest policy each form an
image reference takes, and a pod in `mitstack-node` and in `kube-system`,
which it leaves alone. The `mitstack-generate-database-peers` case feeds that
policy two CloudNativePG Clusters in two namespaces. It is a Kyverno
generating policy, one that writes a new object for each object it matches,
and its document's kind is `GeneratingPolicy`.
The case expects the policy to write an AuthorizationPolicy for each Cluster.
An AuthorizationPolicy is Istio's rule for which callers may reach a pod, and
this one admits that database's own instances to each other.

The policy's own file,
`components/admission/policies/mitstack-generate-database-peers.yaml`, also
holds two ClusterRoles ahead of the policy. A ClusterRole is a set of
Kubernetes rights that holds in every namespace.
`mitstack-kyverno-generate-database-peers` lets Kyverno's background
controller, the part of Kyverno that writes what a generating policy
generates, write the AuthorizationPolicies and read CloudNativePG Clusters.
`mitstack-kyverno-report-database-peers` lets Kyverno's reports controller
read those Clusters. The Kyverno CLI, which runs these cases, accepts only
policy documents in a policy file. The case therefore reads a copy of the
`GeneratingPolicy` document alone, from
`components/admission/tests/mitstack-generate-database-peers/policy.yaml`.
`TestMesh_RendersTheDatabasePeersGeneratorTheKyvernoTestReads` fails when that
copy differs from the `GeneratingPolicy` document as the kit renders it. After
a change to the policy, run this from the repository root to record the copy
again. Its `-update` flag rewrites
`components/admission/tests/mitstack-generate-database-peers/policy.yaml` with
the rendered document:

```bash
go test -count=1 -run '^TestMesh_RendersTheDatabasePeersGeneratorTheKyvernoTestReads$' ./components/ -update
```

The `mitstack-verify-image-signatures` case judges a signature policy that
`components.SignaturePolicy` rendered for the two signers in
`signature_policy_test.go`. `policy.yaml` in its directory holds that
render's two image policies and `egress.yaml` its egress limit, and
`TestSignaturePolicy_RendersThePolicyAndTheEgressLimitTheKyvernoTestsRead`
fails when they differ from it. Record them again with `-update` after a
change to the template. The case reads real signatures from `ghcr.io`, so it
needs the network.
[The README's section on signatures](../README.md#how-a-cluster-checks-who-signed-an-image)
says what CI's three runs of it prove.

The `mitstack-verify-image-signatures-private-registry` case judges the same
pods under a list that also names two repositories of a made-up private
registry in Amazon ECR, `123456789012.dkr.ecr.eu-central-1.amazonaws.com`.
Its `policy.yaml` reads the login copy that its `logins.yaml` keeps, and
`TestSignaturePolicy_RendersForAPrivateRegistryThePolicyLoginCopiesAndEgressLimitTheKyvernoTestsRead`
holds all three files to the render. The case shows that a policy which reads
a login still judges `ghcr.io` images as the public case does. `kyverno test`
reads Secrets only from a fake cluster of the case's own objects
(`applyImageValidatingPolicies` in its
[`test.go`](https://github.com/kyverno/kyverno/blob/v1.20.0/cmd/cli/kubectl-kyverno/commands/test/test.go)),
and CI holds no private registry to read with one, so no CLI case reads a
private registry's signature. Only a cluster with External Secrets and a
registry that refuses an anonymous pull shows that read.

No Kyverno case judges a debug container yet. The Kyverno CLI v1.19.1 sent no
subresource with the request it built for a ValidatingPolicy, so the second
policy of each image rule, which matches only an update of
`pods/ephemeralcontainers`, matched nothing there. The CLI v1.20.0 sends the
subresource a test declares under `subresources` (`ApplyPoliciesOnResource` in
its
[`policy_processor.go`](https://github.com/kyverno/kyverno/blob/v1.20.0/cmd/cli/kubectl-kyverno/processor/policy_processor.go)),
so such a case could now be written, but none is. A Go test holds the
second policy's checks equal to the first policy's, as
[the README's section on debug containers](../README.md#how-the-image-rules-judge-a-debug-container)
says. To watch the second policy refuse, run these commands from the
repository root. They start a kind cluster, a local test cluster in Docker,
which `kind create cluster` also makes `kubectl`'s current cluster, and
install the kit's Kyverno on it:

```bash
kind create cluster --name debug-check
kubectl apply --server-side -f components/kyverno/kyverno.yaml
kubectl -n kyverno wait --for=condition=Available deployment --all --timeout=400s
kubectl apply -f components/admission/policies/mitstack-require-image-digest.yaml
kubectl create namespace app-shop
kubectl -n app-shop run shop --image=ghcr.io/mitstack-eu/talos-cluster-kit-tools:v0.35.0@sha256:9f3f51745e05bf0815682eed41fa4eb2bca2698dcc9577520044cef13118126a --command -- sleep infinity
kubectl debug -n app-shop pod/shop --image=ghcr.io/mitstack-eu/talos-cluster-kit-tools:v0.35.0 --profile=general -- true
kind delete cluster --name debug-check
```

The `kubectl debug` command is refused with a message that opens
`mitstack-require-image-digest:`. `--profile=general` picks kubectl's
general-purpose debug settings, and `true` is the command the debug container
would run, which ends at once.

The registry rule's policy holds each of its six exact images as a literal, since Kyverno reads
YAML. `TestManifests_RestrictImageRegistriesNamesExactlyTheImagesTheKitPinsForPodsInAnAppNamespace`
reads the same six from the manifests that pin them, and fails when the policy
differs from them. It reads the three CloudNativePG images from the operator's
manifest, the ACME solver image from cert-manager's arguments, the Barman Cloud
sidecar image from the plugin's ConfigMap, and the busybox image from the local
path provisioner and the mesh probe, which must pin the same reference.
`components.Set.Images` reads that ConfigMap's `SIDECAR_IMAGE` too, so the
gateways mirror an image no pod template names.

The Talos images, such as the kubelet and the API server, are not in any
manifest. `pinnedTalosImages` in `components/image.go` lists them with the
digests their registries served for the Talos release `tools/tools.env` pins
and Kubernetes 1.37.1. The list also keeps the etcd of the Talos release the
kit pinned before, because a cluster upgrades one zone, which is one Hetzner
location, at a time, and a node runs its old etcd until the upgrade reaches
its zone.

## Where the scripts live

Each script is a file you can read and lint as the shell it is. The Go code
embeds most of them with `go:embed`. The node report's, the labeller's and the
cluster tokens' scripts are copied into the tools image at `tools.ScriptDir`
instead, since the builder's user data has no room for them inside a node's
configuration. The handover script sits there too, since the Job that runs it
reaches a cluster through its repository and never through a node's
configuration.

| Script | Where it runs | What it does | Test |
|---|---|---|---|
| `etcd/scripts/remove-member.sh` | The member removal Job, inline in its command | Looks up the lost node's etcd member, removes it, then deletes the Node | `etcd/etcd_test.go` |
| `components/snapshots/scripts/snapshot.sh` | The hourly etcd and OpenBao snapshot Jobs, inline in their command | Takes an etcd snapshot through Talos, or logs in to OpenBao and takes a raft snapshot, then writes it to the backup bucket under the Job's prefix, signed with the bucket's key. Once the write succeeds, it deletes the Job's own snapshots older than 90 days, which a versioned bucket such as a `scaleway.backup-bucket` keeps as hidden versions. A refused write fails the Job with the bucket's status and error code as the last line of its log, which the node report carries | `components/snapshots_test.go` |
| `noderollout/scripts/apply-machine-config.sh` | The machine configuration rollout Job, inline in its command | Renders with `machine-config` the configuration the release gives every node of its zone not at it or whose kubelet runs another Kubernetes release than the pinned one, and picks the pinned installer of each node's platform for every node not on the pinned Talos, refusing with exit 3 before any node changes when one would take a setting only at reboot, runs another Kubernetes minor release, or runs on a platform with no installer. Then, one node at a time and control-plane nodes first, once every disruption budget that can allow a disruption allows one and etcd reads healthy on every control-plane node, it applies the configuration with `talosctl apply-config --mode no-reboot`, drains the node around its own pod, annotates it, upgrades Talos with `talosctl upgrade --drain=false --wait=false`, uncordons and unannotates it once it runs the pinned Talos, and waits until the node names the release, runs the pinned Kubernetes and reads Ready. A node an earlier pod left annotated is finished without a second drain, and Talos is reached at the control-plane addresses rather than through cluster DNS | `noderollout/noderollout_test.go` |
| `etcd/scripts/bootstrap.sh` | The gateway, as `mitstack-talos-bootstrap` | Bootstraps etcd, or restores it and deletes the old Node objects, then deletes the admin talosconfig | `etcd/etcd_test.go` |
| `gateway/scripts/prepare.sh` | The gateway, once at first boot | Copies each image into the local registry by digest, then copies talosctl, kubectl and each served manifest out of the tools image that registry holds, refusing a file whose sha256 differs from its pin | `gateway/gateway_test.go`, and `toolsimage_test.go` against a built tools image |
| `report/scripts/report.sh` | The node report's CronJob, and with the argument `watch` the report's watcher Deployment on a plane with runner inputs, from the tools image at `/usr/local/lib/mitstack/report.sh` | Reads the cluster and posts the node report, whose members, checks and failure rules [the README's section on the report](../README.md#what-the-node-report-carries) gives. The reads that every report needs run one after another, each under `REPORT_READ_SECONDS`, 21 by default. The labelled-object reads, one per object type in `subscription_kinds`, share one such limit. The mesh, pod, workload, Argo CD, default-deny, OpenBao, etcd status, gateway and egress reads run beside them. The script runs the proof script under a 5-second limit, and a proof script that prints nothing fails like a read that exits non-zero. A cluster whose claims and Services, at about 60 to 100 bytes each, pods with their containers, at about 90 to 210 bytes each and about 450 for one whose container waits with a long message or, in the newest failed pod of a kit Job, ended with one, and images, at about 130 to 200 bytes each, take the body past 256 KiB gets HTTP 413 from the platform, and the Job fails. The watcher runs the same report a quiet second after a runner pod no node can take, as [the README's section on the watcher](../README.md#how-the-watcher-reports-a-pod-no-node-can-take) describes | `report/report_test.go`, and `report/watcher_test.go` for the watcher |
| `report/scripts/mesh-probe.sh` | The outside probe's CronJob in `kube-system`, from the tools image at `/usr/local/lib/mitstack/mesh-probe.sh` | Calls the mesh probe's target from outside the mesh, so the node report can show the mesh refusing a call with no workload identity and a call no policy admits timing out. It makes a plain call to the target, a call to its port 8081 and a TLS handshake to its port 15008, and patches each outcome into `kube-system/mitstack-mesh-probe`, with the certificate's SPIFFE identities, serial and validity | `report/meshprobe_test.go`, and `apiserver_test.go` against a real API server |
| `topology/scripts/label-nodes.sh` | The topology labeller's CronJob, from the tools image at `/usr/local/lib/mitstack/label-nodes.sh` | Once every node `TOPOLOGY_NODES` names has joined, labels each with its zone and `TOPOLOGY_REGION` under the field manager `mitstack-node-topology`, then lifts `STARTUP_TAINT` through the API from each node it names and from each other node carrying a zone it did not set, and names each node that keeps the taint for want of a zone. While a named node has not joined it labels and lifts nothing and fails naming that node, and it fails on a list, label or lift the API server refuses. It evicts from each burst node the pods that refuse one, and when a disruption budget holds one it ends on a line naming the pod, the node and the budget the API's dry-run eviction gives | `topology/topology_test.go` |
| `rollout/scripts/handover.sh` | Each component's handover Job, which Argo CD runs during a sync in the wave of the component's last object, from the tools image at `/usr/local/lib/mitstack/handover.sh` | Waits until each object `HANDOVER_OBJECTS` names exists and names Argo CD's field manager `HANDOVER_ARGOCD_MANAGER` for an apply, with one `kubectl get --watch` of each object, read until that apply shows, and at most `HANDOVER_ADOPTION_TIMEOUT`, a number of seconds such as `120s`, for them all. It then reads each object with its field managers. It then applies each one that Talos and Argo CD both applied under Talos's field manager with no field stated, so the API server drops every field Talos alone owned. It refuses an object that is absent or that Argo CD has not applied when the wait ends, fails when kubectl's watch ends first, refuses an object Talos created that Argo CD has not applied on the read after the wait, and one that names Talos for a write that was no server-side apply, and fails when an object still names Talos afterwards. [The README](../README.md#how-an-object-talos-created-comes-to-hold-only-what-a-release-states) explains why | `rollout/rollout_test.go`, and `apiserver_handover_test.go` against a real API server |
| `openbaoinit/scripts/openbao-init.sh` | OpenBao's init Job, inline in its command | Initialises OpenBao once, commits `openbao-init.asc`, then enables kv and Kubernetes auth and writes each slice's policies and roles, `app-secrets-reader` and `app-secrets-writer`, and the `cluster-snapshot` policy and role that let the OpenBao snapshot Job read a raft snapshot and nothing else. It tries a call again while OpenBao gives no answer or one that a later try may change, and exits 1 naming the method, the path and the status on 400, 403, 404 or 405 | `openbaoinit/openbaoinit_test.go` |
| `talossecrets/scripts/talos-secrets-seal.sh` | The CronJob `mitstack-talos-secrets-seal`, inline in its command | Unless the ConfigMap `mitstack-talos-secrets` holds the message already, reads its control-plane node's configuration through the Talos API, derives the bundle with `talosctl gen secrets --from-controlplane-config`, pipes it straight into gpg to the recipient key, and patches only the PGP message into the ConfigMap. The configuration exists only in the pod's memory volume and is removed before the script exits | `talossecrets/talossecrets_test.go` |
| `talossecrets/scripts/talos-secrets-push.sh` | The CronJob `mitstack-talos-secrets-push`, inline in its command | Clones the cluster repository over SSH with the write deploy key, taking the content of `talos-secrets.asc` alone, and unless it holds that file already, commits the message the ConfigMap holds and pushes it. It refuses anything but one armored PGP message that gpg reads as opening with a session key encrypted to a public key, and a refused push fails naming GitHub's answer | `talossecrets/talossecrets_test.go` |
| `controlplane/scripts/build-image.sh` | A Cloud control plane's builder server, from its user data, which carries it without its comment lines | Builds the cluster's Talos disk image with imager, writes it over the builder's own disk from a tmpfs and powers the builder off, so the block can snapshot that disk | `controlplane/scripts_test.go`, which runs the copy the builder's user data carries |
| `controlplane/scripts/bootstrap-first-node.sh` | The install's first gateway, in `fsn1`, once at first boot | Finds the first node among the addresses the gateway has seen, proves it is the cluster's by its Talos API's certificate, bootstraps etcd on it and deletes the admin talosconfig | `controlplane/scripts_test.go` |
| `controlplane/scripts/cluster-tokens.sh` | A Job and a CronJob in the Cloud control plane's cluster, from the tools image at `/usr/local/lib/mitstack/cluster-tokens.sh` | Asks the Kubernetes API whether it may create and patch each Secret it writes, then spends the enrolment token for the report token, Argo CD's notification token with the platform's URL and the cluster repository's token, refusing an answer missing one before it writes any and applying each Secret server side again until it lands or its retry window ends, renews the repository tokens with each app slice's, and leases the telemetry push token and the runner GitHub token | `controlplane/scripts_test.go` |
| `pools/scripts/worker-job.sh` | A Cloud worker's drain Job and removal Job, inline in their command | Its `drain` step drains the worker with `kubectl drain` and, on an attempt that times out, names each disruption budget, a workload's rule on how many of its pods must keep running, that refuses a pod left on it, or ends on the API's answer when that is no budget's refusal. The Job's last attempt uncordons the worker. Its `remove-node` step releases each claim, a pod's request for storage, on a local volume of the worker, then deletes its Node object. [The README](../README.md#how-a-cloud-worker-is-replaced) explains both | `pools/drain_test.go` |
| `scripts/render-components.sh` | A workstation and CI | Renders the component set with ARC's controller, writes the variant of each of the three pod policies that skips `mitstack-runners`, drops an empty `labels` or `annotations` map from each document's metadata, and ends each document whose last value is a block scalar with a comment line | The `components` CI job |

The member removal Job, the machine configuration rollout Job, the node report and its outside probe, the topology
labeller, the cluster tokens' Job and CronJob, OpenBao's init Job and each
component's handover Job run in the
tools image that `tools/Dockerfile` builds from the repository root: bash,
curl, jq, gpg, openssl, talosctl and kubectl on Alpine 3.22, with the report's,
the outside probe's, the labeller's, the cluster tokens' and the handover's scripts.
It also carries `machine-config` and `process-list`, which a Go stage builds
from `cmd/machine-config` and `cmd/process-list` and the packages they import, with the Go release `go.mod` names. The image
also carries every manifest a gateway serves, at
its repository path under `tools.ScriptDir`, as `tools.ManifestPath` gives it.
`tools/Dockerfile.dockerignore` keeps every other file and every test file out of the build. `tools/tools.env` pins both binaries with
their sha256, beside the Talos installers, which it pins by digest. The Dockerfile checks the binaries it installs against it, and
the gateway's `prepare.sh` checks the ones it copies out of the image, so the
image and the gateway run the same binaries. `tools/jq.env`
pins the image's jq the same way, and the report's tests fetch that jq, since
jq-1.8 parses a number more strictly than the jq a runner may have. Each release
pushes and signs that image and names it in `tools.Image`, which a block
passes to `etcd.RemoveMemberJob`, `noderollout.Job`, `report.Manifests`, `openbaoinit.Inputs` and
`gateway.NewList`, and which the control plane passes to
`topology.Manifests` and as `gateway.Inputs.Tools`.
[The README](../README.md#how-a-release-is-versioned) says how the release
pins it.

## How the tests run the scripts

The script tests run the script a rendered manifest carries, so they test what
a node would run. The report's, the labeller's, the cluster tokens' and the
handover's tests
check that each Job's or CronJob's command names the script's path in the tools
image, then run the repository's file. The `tools image` CI job checks that the
image holds those same bytes. `testutil.NewTools` writes fake `talosctl`, `kubectl`,
`curl`, `skopeo`, `docker` and `systemctl` commands that log each call, and
each test reads that log to check the order of the calls.

One check needs Docker and the network, so the default `go test ./...` leaves
it out and CI runs it as its own `mirror check` step. It starts a registry from
the image the gateway runs its mirror from, copies trust-manager's image index
from quay.io into it with the skopeo image the gateway pins, then reads the
digest the registry serves for the tag:

```bash
go test -tags mirror -count=1 -run '^TestPrepareScript_Mirrors' ./gateway/
```

A second check needs Docker and a built tools image, so the `tools image` CI
job runs it once it has built one. It starts etcd and the kube-apiserver from
the images `components/image.go` pins for Talos, with RBAC on, and applies
every object `report.Manifests` renders in a built-in API group. It then runs
the outside probe's and the security scan's containers in that image as their
CronJobs run them: as their own service account and user, with the
capabilities their container drops, on a read-only root with a tmpfs at each
`emptyDir`. A Role that lacks a verb the real kubectl needs therefore fails
here, as the test's fake kubectl cannot show.

The same check runs the scan's kube-bench step with the real kube-bench, which
the script tests replace with a fake. In the cluster, the scan's first step,
the reader, runs `process-list`, which writes one file per control-plane
component, holding its command line, into the scratch directory the pod
mounts at `/processes`. The check mounts a directory at `/processes` that
holds such a file for each component. `/var/lib/etcd` is a tmpfs with mode 700 and
user and group 60, as Talos creates it. The scheduler's and the controller
manager's secrets directories each hold a kubeconfig with mode 400, as Talos
writes it. An audit still reading a process, a component kube-bench refuses
to run without, a variable kube-bench takes for a flag, a lookup inside the
etcd directory, or a user list that names no uid 60 therefore fails here. So
does a scan that mounts no kubeconfig's directory. No test runs the reader
against a real Talos API, so a cluster's own scan is what shows it.

`apiserver_handover_test.go` runs a component's handover against the same API
server, which merges each server-side apply as a cluster's does. It creates
Cilium as kit release v0.53.0 shipped it, the way Talos does, then applies it
and this release's Cilium the way Argo CD does. The privileged init container
that this release drops is still there, and the handover Job then removes it.
The Job's container runs as Argo CD's application controller, with the
ClusterRole the kit's own Argo CD manifest gives it. A component that states a
CustomResourceDefinition, the Barman Cloud plugin's among them, relies on the
handover fix released as kit v0.63.0, and the file's last test runs the plugin's
handover after cert-manager's definitions exist.

To run both on a workstation, build the image first:

```bash
docker build -t talos-tools:ci -f tools/Dockerfile .
TOOLS_IMAGE=talos-tools:ci go test -tags apiserver -count=1 -run '^TestAPIServer_' .
```

A third check runs a gateway's preparation against that built image, so an
image the Dockerfile left a file out of fails before a release publishes it.
It starts the registry the gateway runs on `127.0.0.1:5000`, pushes the image
into it and removes the local tag. The preparation's Docker therefore reads the
image from that registry by its digest, as a gateway does. The test runs the
rendered `prepare.sh` with the hosting set's `tools.env` and `manifests.txt`,
and expects talosctl, kubectl and every served manifest with its pinned sha256:

```bash
TOOLS_IMAGE=talos-tools:ci go test -tags toolsimage -count=1 -run '^TestToolsImage_' .
```

The tests from `TestReadSettings_` to `TestSeedObserver_` belong to the operator
module under `operator/`. They run with `go -C operator test -race ./...`, since
the root's `./...` does not reach a nested module.

The node rollout rows use two of Talos's own words. An installer is the image
a Talos node upgrades itself from. A node's platform is Talos's name for the
kind of server it runs on, `hcloud` for a Hetzner Cloud server and `metal` for
a dedicated one. In those rows the word never means mitstack's platform API,
which the rest of this page calls the platform.

| Test | What it proves | Against what |
|---|---|---|
| `TestRender_MatchesTheGoldenConfiguration` | The configuration for one and three control-plane nodes on the `hcloud` and the `metal` profile matches its recording | `nodeconfig/testdata/golden/` |
| `TestRenderWorker_IsAWorkerTalosAcceptsThatJoinsThroughThePrivateAPIEndpointAndAppliesNoManifest` | A dedicated worker's configuration passes Talos's own loader and schema, names machine type `worker` and the first private API load balancer, carries no manifest and no Talos API access, and matches its recording | `nodeconfig/testdata/golden/metal-3-worker-wk-fsn1.yaml` |
| `TestRenderWorker_HoldsTheGoldenListOfSecretsWithNeitherTheEtcdNorTheServiceAccountSigningKey` | The worker holds exactly the fixture secrets its recording lists, and neither the etcd authority's key nor the service-account signing key, which the same search finds in a control-plane node's configuration | `nodeconfig/testdata/golden/metal-3-worker-secrets.txt` |
| `TestRender_PullsEveryImageOfTheComponentSetFromEveryGatewaysMirror` | Every image the set names, and every image the configuration names, comes from a mirror with no fallback | The mirror list |
| `TestRender_UsesHetznersResolversAndTimeServersInPlaceOfTalosDefaults` | Hetzner's resolvers and time servers replace Talos's | The rendered documents |
| `TestRender_GivesACloudNodeADefaultRouteThroughHetznersRouterAndKeepsDHCPOnItsLink` | A Cloud node routes through `10.0.0.1` and keeps its DHCP address, and a dedicated node gets neither document | The rendered documents |
| `TestRender_SignsServiceAccountTokensForTheIssuerItIsGiven` | The configuration names the cluster's `ServiceAccountIssuer` as the `issuerURL` Talos passes the API server as `--service-account-issuer` | The rendered `KubeServiceAccountConfig` |
| `TestRender_LeavesTheFirewallToNftablesAndRunsEveryContainerOnTheHostNetwork` | Docker writes no firewall rule, and the mirror and Caddy publish no port through Docker | The rendered cloud-config |
| `TestRender_SendsMirrorPullsToTheRegistryAndRefusesEveryOtherMethod` | The Caddyfile tries the registry for a GET or HEAD before it answers 405 | The rendered Caddyfile |
| `TestRun_KeepsEveryKeyOfTheEmbeddedConfigurationOutOfTheBuildOutput` | No key of the fixture secrets reaches the build's log or error, on success or failure | A fake imager that prints the whole configuration, as imager does |
| `TestRemoveMemberJob_RemovesTheEtcdMemberBeforeDeletingItsNode` | The member goes before its Node, and a failed removal keeps the Node | Fake talosctl and kubectl |
| `TestRemoveMemberJob_RendersNoRemovalWhileASecondEtcdMemberReadsUnhealthy` | A second unhealthy member leaves no majority, so no Job renders and the refusal names that member | A report body and `internal/redundanttest` |
| `TestRemoveMemberJob_RendersNoRemovalOnAReportReadBeforeTheReplacementBegan` | A report read before the replacement began proves no member serving | The same |
| `TestRemoveMemberJob_RendersTheRemovalOfANodeWhoseMemberIsGoneOnlyWhileEveryOtherMemberServes` | A report that no longer lists the node's member still renders the removal, which has the Node object left to delete, and refuses naming another member that reads unhealthy | The same |
| `TestRemovalPath_NamesAFileTheClustersOwnApplicationSyncsAndNoOtherFileIsARemoval` | `RemovalPath` puts a removal under `cluster/` in a file named for its Job, and `IsRemovalPath` reads that path and no other file of the repository as a removal | The rendered paths |
| `TestJob_GivesEachNodeTheReleasesConfigurationOneAtATimeTheControlPlaneFirstAndKeepsNoConfiguration` | Every node's configuration renders before the first one changes, then each node changes without a reboot once Talos's watch reads etcd healthy, control-plane nodes first, going on when a member that read unhealthy reads healthy again, and only after the one before it names the release. The Job leaves no file behind and prints no node's configuration, since both hold the cluster's keys | Fake talosctl, kubectl and `machine-config` playing three nodes, the talosctl watch printing each event's node, event and health on a line each, as talosctl's jsonpath output does, and the kubectl wait answering at once |
| `TestJob_ChangesOnlyTheNodesThatDoNotRunTheReleaseYet` | An Update sent again changes only the nodes that do not name the release yet, a cluster at the release changes no node, and neither reads the configuration of a node at the release | The same |
| `TestJob_ChangesNoNodeAfterARefusalOrANodeThatDoesNotComeUpAtTheRelease` | A reboot-only change on any node exits 3 before any node changes, naming the node and the setting. An unhealthy or destroyed etcd member stops the Job before the next node changes, naming that member's node, whether it reads unhealthy from the start or only after the first node changed, and so does a watch that never answers. A watch that errors on one node stops the Job before any node changes, naming that node and quoting the watch's error. A watch that fails stops the Job before any node changes, quoting the watch's status and error. A node that lists no internal address stops the Job before any node changes, naming it. A node that does not name the release after it took the configuration stops the Job before the next node, a failed node listing stops it before any node changes rather than reading as no node behind, and an apply that does not answer within `NODE_WAIT_SECONDS` stops it | The same |
| `TestJob_RendersNoRolloutUnlessTheReportReadsEveryEtcdMemberServingSinceTheUpdateBegan` | An unhealthy etcd member in the node report, a report read before the Update began, or a report with no etcd member renders no Job, and the refusal names the unhealthy member | A report body and `internal/redundanttest` |
| `TestJob_RunsTheToolsImageWithTheLeastRightsAndNoRetryOnARefusal` | The Job runs the tools image with the image's digest as the release. Its Talos identity holds `os:admin` alone, and its Kubernetes identity may only get, list and watch nodes and disruption budgets. Its pod failure policy fails the Job on exit 3 without a retry, and any other failure retries up to three times | The rendered objects |
| `TestRelease_IsTheToolsImagesDigestAndNamesItsRolloutInTheClustersOwnDirectory` | The release is the tools image's digest, and an image named by its tag alone is refused. `Path` puts a rollout under `cluster/` in a file named for its Job, and `IsPath` reads no removal or other file as a rollout | The test's tools image |
| `TestJob_RendersARolloutOfOneZoneThatRecordsWhatServesAsItStartsAndRunsAwayFromThatZone` | The Job is named for its release and zone, gives its script that zone, records the Applications, OpenBao members and etcd members that serve as it starts, and prefers a node outside its zone | A report body and `internal/redundanttest` |
| `TestJob_GivesTheScriptThePinnedTalosReleaseAndTheInstallerOfEachPlatformWithAndWithoutCrun` | The script receives the Talos release `tools/tools.env` pins, the installer of each Talos platform, and under a key such as `hcloud+crun`, the platform's name followed by `+crun`, the crun installer `tools/crun.env` pins | The rendered Job |
| `TestJob_RendersNoRolloutOfAZoneThatIsNoLabelValue` | A zone that is no valid label value renders no Job | The same |
| `TestJob_UpgradesEachNodeOfItsZoneThroughItsPlatformsInstallerOnceItsConfigurationIsApplied` | Every node's Talos platform is read and its configuration rendered before any node changes. Each node of the zone takes its configuration, then is drained through the admin kubeconfig Talos answers, sparing the Job's own pod, annotated, upgraded through its platform's installer named by its digest alone, uncordoned and unannotated, and a node of another zone is left alone | Fake talosctl, kubectl and `machine-config`, a node on `metal` beside nodes on `hcloud`, and a talosctl that refuses an installer named by tag and digest as Talos does |
| `TestJob_ChangesNoNodeOfAZoneHoldingANodeOnAPlatformNoInstallerIsPinnedFor` | A node on a Talos platform the kit pins no installer for exits 3 before any node changes, naming the node and the platform | The same |
| `TestJob_UpgradesANodeCarryingCrunThroughItsPlatformsCrunInstallerAndAPlainNodeThroughThePlainOne` | A node whose Talos system extensions, the add-ons built into its image, name crun upgrades through its Talos platform's crun installer, and a node without it through the plain one | The same, with a fake talosctl that lists each node's extensions |
| `TestJob_ChangesNoNodeOfAZoneHoldingANodeCarryingCrunOnAPlatformNoCrunInstallerIsPinnedFor` | A node carrying crun on a Talos platform with no pinned crun installer exits 3 before any node changes, naming the node, the platform and the extension | The same |
| `TestJob_StopsTheZoneAtANodeThatCannotPullItsInstallerOrDoesNotComeUpAtThePinnedTalosRelease` | An installer the node cannot pull stops the Job before the zone's next node, naming the node, the installer and `talosctl`'s exit status. The log holds `talosctl`'s whole pull error ahead of the stop, and the stop ends with a quote of it, its first and last 96 bytes once it passes 200. So does a node that does not run the pinned Talos after its upgrade, naming the node. A node whose upgrade call failed is left schedulable and unannotated, and one whose upgrade started stays cordoned and annotated for the next pod | The same, with a 179-byte installer, and the stop of each case in `noderollout/testdata/upgrade-stop/` |
| `TestJob_UpgradesThroughAnInstallerOnARegistryWithAPortByItsDigestAloneAndThroughOneWithNoDigestAsPinned` | An installer on a registry with a port loses its tag and keeps its port, and an installer with no digest goes to `talosctl upgrade` as pinned | The same, with an installer on `registry.local:5000` for each platform |
| `TestJob_LeavesANodeOfItsZoneAlreadyAtTheReleaseAndThePinnedTalosAsItIs` | A zone whose nodes all run the release and the pinned Talos changes no node | The same |
| `TestJob_StopsAZoneNoNodeCarriesNamingTheZoneAndChangesNoNode` | A zone no node carries the label of stops the Job, naming the zone, rather than reading it done | The same |
| `TestJob_StopsTheZoneAtANodeWhoseTalosReleaseCannotBeReadAndUpgradesNoNode` | A failed read of a node's Talos release stops the Job, naming the node, and upgrades no node | The same |
| `TestJob_StopsTheZoneAtANodeThatDoesNotReadReadyAfterItsUpgradeAndUpgradesNoOtherNode` | A node that does not read Ready after its upgrade stops the Job, naming the node, before the zone's next node is upgraded | The same, with the Ready wait of the named node timing out once it runs the pinned Talos |
| `TestJob_FinishesTheTalosUpgradeOfASoleControlPlaneNodeItsOwnPodRunsOnAndLeavesItSchedulable` | On a cluster with one control-plane node, a node left schedulable and one an earlier drain left cordoned with no annotation both end on the pinned Talos, schedulable and unannotated, with no hand step. The pod the reboot ends is followed by one more, and the mounted talosconfig is left as it was | Fake talosctl and kubectl whose drain or upgrade ends the calling pod on its own node, a pod scheduler that honours the Job's tolerations, and a talosctl that fails on `talos.default` while no node is schedulable, as CoreDNS then is not running |
| `TestJob_DrainsAndUpgradesEachNodeOfItsZoneOnceWhetherItsPodRunsOnANodeItUpgradesOrOnAnother` | With the Job's pod on a node it upgrades or on a node of another zone, each node of the zone is drained once and upgraded once | The same, with three control-plane nodes |
| `TestJob_WaitsForANodeAnEarlierPodLeftRebootingIntoThePinnedTalosAndUncordonsItWithoutAnotherDrain` | A node that carries the annotation and still reboots into the pinned Talos is waited on, then uncordoned and unannotated, without a second drain or upgrade | The same |
| `TestJob_UncordonsAndUnmarksANodeWhoseUpgradeAnEarlierPodNeverStartedSoTheNextAttemptUpgradesItAfresh` | A node that carries the annotation but never leaves its earlier Talos is uncordoned and unannotated when the wait ends, and the attempt stops. The next attempt drains it once and upgrades it once | The same, with a one-second upgrade wait and no reboot |
| `TestJob_StopsTheZoneAtANodeItsDrainCannotEmptyAndLeavesItAsSchedulableAsItFoundItOnItsTalos` | A drain that fails stops the Job, naming the node, leaves its Talos as it was and takes no annotation on. A node that was schedulable is uncordoned, and one a person cordoned stays cordoned | The same, with a drain that fails |
| `TestJob_DrainsNoNodeAlreadyOnThePinnedTalosAndKeepsTheCordonAPersonSetOnIt` | A node on the pinned Talos without the annotation is never drained, and a cordon a person set on it stays | The same |
| `TestJob_SparesItsOwnPodFromTheDrainAndToleratesTheCordonSoItsNextPodFinishesTheNode` | The Job's pod carries the label the drain's selector spares, and tolerates the cordon | The rendered Job |
| `TestJob_WaitsBeforeEachNodeForEveryDisruptionBudgetThatCanAllowADisruptionToAllowOne` | Before each node changes, the Job waits until Kubernetes has worked out each budget that changed, then for every budget that can allow a disruption to allow one. It never waits for a disruption on a budget that can never allow one or covers no pod, and each node's log names each budget that never allows one | The same, with fake budgets that allow a disruption at once and that Kubernetes works out at the first wait |
| `TestJob_StopsTheZoneAtADisruptionBudgetThatAllowsNoDisruptionAgainOrBudgetsThatCannotBeListedAndChangesNoOtherNode` | A budget that allows no disruption again once the first node changed stops the Job before the second node, naming the budget and the node and quoting `kubectl`. A failed budget listing, with a quote of `kubectl`'s error, or a budget Kubernetes does not work out in time, stops it before any node changes | The same, with one budget held once a node changed, one Kubernetes never works out, or the listing failing |
| `TestJob_ChecksEachDisruptionBudgetOnceWhenTheTimeForTheBudgetsIsSpentAndTakesADeletedBudgetAsGuardingNothing` | Once the time for the budgets is spent, each remaining budget is still checked once, so one that allows a disruption holds no node. A budget deleted before its wait holds no node either | The same, with no time for the budgets, or the held budget answering that it is not found |
| `TestGate_PassesOnceEverythingThatServedAsTheZoneStartedServesAgainAndAnAppAlreadyDegradedStaysSo` | The gate passes once what served as the zone started serves again, and an Application already Degraded then holds no zone | Report bodies |
| `TestGate_NamesTheCheckAReportAfterTheZoneFails` | The gate names the check that fails: an etcd or OpenBao member that does not serve or is gone, a kit component Application not Healthy and Synced or none listed, or an Application that read Healthy as the zone started and no longer does | The same |
| `TestGate_FailsNamingTheCheckOnAReportListingNoneOfASetOrABaselineThatRecordedNone` | On a cluster that runs OpenBao, a report that lists no etcd or OpenBao member, and a baseline that recorded no etcd member, no OpenBao member or no Healthy Application, fails the gate, naming the set | The same |
| `TestGate_FailsOnAReportItCannotRead` | A report the gate cannot read fails it with an error | The same |
| `TestJob_RendersNoRolloutFromAReportThatReadsNoOpenBaoMemberUnsealedOrNoApplicationHealthy` | On a cluster that runs OpenBao, a report with no OpenBao member, every member sealed, no Application Healthy, or each member a read that could not resolve its host, as the runner pool's report in `noderollout/testdata/runner-cluster-report.json` lists them, renders no Job, and the refusal names the set and the zone | A report body, `noderollout/testdata/runner-cluster-report.json` and `internal/redundanttest` |
| `TestJob_RendersTheRolloutOfAClusterThatRunsNoOpenBaoFromItsRunnerPoolsReportWhoseGateAfterTheZoneJudgesNoOpenBaoMember` | The runner pool is the cluster of CI runners `hcloud-talos-runner-cluster` builds, which runs no OpenBao while a report from kit 0.152.0 or older lists each OpenBao member as a read that could not resolve its host. Its report renders the zone's Job once the rollout says the cluster runs no OpenBao, and the gate after the zone passes on the same report | `noderollout/testdata/runner-cluster-report.json`, a trimmed copy of the runner pool's report |
| `TestJob_EndsByADeadlineThatOutlastsEveryWaitOfEachAttemptAtTheZonesNodesAndFailsTheJobPastIt` | The Job's `activeDeadlineSeconds` exceeds every wait of every attempt at its zone's nodes, read from its own retries and the waits it gives its script, and a rollout naming no node renders no Job | The rendered Job |
| `TestJob_EndsByADeadlineThatOutlastsEveryBoundedCallTheScriptMakesAtEachNodeOfEachAttempt` | The script bounds calls by both `NODE_WAIT_SECONDS` and `UPGRADE_WAIT_SECONDS`, runs `machine-config` only under a timeout, and the Job's deadline for ten nodes exceeds every attempt making each of those calls at each node | The script itself and the rendered Job |
| `TestJob_RendersNoRolloutWhoseGateAfterTheZoneAlreadyFailsAsItStarts` | A report with a kit component out of sync, no kit component Application, or, on a cluster that runs OpenBao, an OpenBao member sealed beside an unsealed one or no OpenBao member renders no Job, refusing with `ErrGateCannotPass` and naming the check and the zone | A report body and `internal/redundanttest` |
| `TestJob_RendersNoRolloutOfAZoneWhoseJobNameIsLongerThanKubernetesTakes` | A zone of 26 characters, whose Job name is the 63 Kubernetes takes, renders, and one of 27 renders no Job, naming the zone | The rendered Job |
| `TestJob_GivesANodeWhoseKubeletRunsAnotherPatchReleaseThePinnedKubernetesThroughItsConfigurationAndWaitsForIt` | Only the node whose kubelet runs another patch release takes the configuration again, and the Job waits for its kubelet to run the pinned release | Fake talosctl, kubectl and `machine-config`, the kubelet moving to the pinned release on an apply |
| `TestJob_StopsTheZoneAtANodeWhoseKubeletDoesNotRunThePinnedKubernetesAfterItsConfigurationAndChangesNoOtherNode` | A kubelet that stays on its release after the apply stops the Job before the zone's next node, naming the node and the release | The same, with one kubelet that does not move |
| `TestRecordedBaseline_RefusesARolloutWhoseJobRecordsNone` | A committed rollout that holds no Job, or whose Job lacks any of the three baseline annotations, is refused | Hand-written rollouts |
| `TestBootstrapScript_RestoresFromTheSnapshotThenDeletesTheOldNodes` | The restore bootstraps from the snapshot, deletes every Node outside `--keep`, and deletes the talosconfig | Fake talosctl and kubectl |
| `TestReport_PostsEachNodeWithItsTalosVersionAndAllocatableTheEtcdMembershipAndEachApplicationsHealthComparedRevisionAndAppliedObjectsSignedForItsExactBody` | The report carries each node, its Talos version, each of its addresses with the address's type, its zone and region labels with every manager of its zone label, its taints without the time each was added, whether it is unschedulable, its boot ID, the release its machine configuration names or `null`, the members, and each Application's health, sync, compared revision, `operation` and applied objects, and makes its reads in order. The `operation` is the phase of Argo CD's last sync, with its message cut to 256 characters unless the sync succeeded, as the jq function `last_sync` in `report/scripts/report.sh` builds it. Each Application's `revision` is its `status.sync.revision`, and one Argo CD compared none for reads `null`, as [the README's section on the revision](../README.md#how-the-report-names-the-revision-each-application-was-compared-against) explains. Its last call runs the proof script with the final body file, the report URL, the namespace and its own service account, and the post carries what the script prints as `Mitstack-Report-Proof`. The test's proof script stands in for block-kit's, which block-kit's own tests cover. An applied object, a Secret among them, carries its API group, object type, namespace, name, sync status and Argo CD's health and message, and no other field. A cluster with no Ingress carries an empty `ingresses` list. The whole body is byte for byte the recorded one | Fake talosctl and kubectl answering `report/testdata/nodes.json`, `report/testdata/applications.json`, `report/testdata/golden/argocd.json`, `report/testdata/golden/healthy-body.json`, a fake `date`, and a local HTTPS server playing the platform |
| `TestReport_PostsANodeWhoseNodeObjectListsNoBootIDWithANullBootIDBesideTheOthersBootIDs` | A node whose Node object lists no `status.nodeInfo.bootID`, or an empty one, gets a row whose `bootID` is `null`, the other nodes keep theirs, and the report still posts once | A fake kubectl answering `report/testdata/nodes.json` with the third node's boot ID removed or emptied, and a local HTTPS server playing the platform |
| `TestReport_GivesEachNodeTheSameBootIDInTwoReportsWithNoBootBetweenAndANewOneToANodeThatRebooted` | Two reports with no boot between them carry each node's same `bootID`, and a report after one node booted again differs from the one before at that node alone | Three runs against `report/testdata/nodes.json`, the third with the second node's boot ID changed, and a local HTTPS server playing the platform |
| `TestReport_PostsEachMemberItReadsFromAHealthyCluster` | One healthy run carries each member that [the README's member table](../README.md#the-members-of-a-report) lists, with the values the fixtures give: `pods` as `report/testdata/golden/pods.json` holds them, `systemVolumes`, `jwks`, `cloudNativePG`, `cloudNativePGPlugins`, `cloudNativePGObjectStores`, `storage`, `services`, `checks`, Argo CD's Services, Ingresses and pods, `ingresses` as `report/testdata/golden/ingresses.json` holds them, `defaultDenyPolicies`, `repositorySecrets`, `appProjects`, `admission`, `securityScans` and `mesh`. `checks` names the nine checks in the order the platform judges them, and `mesh` passes `callFromInside`, `workloadIdentity`, `plainCallFromOutside` and `unadmittedCallFromOutside`. The `ingresses` member lists five Ingresses in three namespaces, each with its namespace, name, class and the addresses its status holds and no other field: two that Traefik gave an address, one of class `nginx` with none, one whose class is its annotation and one with no class. A plugin's name is read only from a Service in `cnpg-system`, and an ObjectStore with no status carries no recovery window. No SealedSecret's encrypted data reaches the platform | Fake talosctl and kubectl answering the `report/testdata/` fixtures, `report/testdata/ingresses.json` among them, `report/testdata/golden/system-volumes.json`, a local server playing the mesh probe's target, and a fake `date` |
| `TestReport_CutsAnIngressClassTakenFromItsAnnotationTo256Characters` | An Ingress whose class comes from a 300-character annotation carries its first 256 characters | A fake kubectl answering one such Ingress |
| `TestReport_LeavesOutEveryApplicationsAppliedObjectsWhenCarryingThemWouldPassThePlatformsLimit` | When the applied objects would take the body past the platform's 256 KiB, no Application carries them, each keeps its name, health, sync and revision, and the rest of the report still posts. Beside 1000 labelled namespaces, `subscriptionResourceKinds` names each object type whose objects it lists whole and no other | A fake kubectl whose Application applies 4000 objects, or 1000 Degraded objects each with a 256-character message, and `report/testdata/golden/argocd-without-applied.json` |
| `TestReport_NamesEachAppliedObjectsArgoCDHealthAndEachContainersStateButNoTerminatedContainersMessage` | A Degraded object carries Argo CD's health and message cut to 256 characters, a Healthy one no message, and a ServiceAccount a `null` health. An Application whose `resourceHealthSource` reads `appTree` gives its objects no health member. A container waiting on `ImagePullBackOff` carries its reason and message cut to 256 characters, and one that ended carries its reason alone, since no Job the kit renders owns its pod | `report/testdata/applications.json`, `report/testdata/pods.json`, and the cases in `report/testdata/golden/object-health.json`, each naming the member it reads and what that member holds |
| `TestReport_CarriesEachFailedContainersMessageCutTo256BytesFromTheNewestFailedPodOfEachJobTheKitRendersAndNoneOfAnAppsJob` | The newest failed pod of a Job labelled `mitstack.dev/rendered-by: talos-cluster-kit` gives each container that exited non-zero its `message`, cut to its last 256 bytes, so one of 257 bytes loses its first byte and one of 256 stays whole, and a container killed for memory before it printed `"message": null`. The Job's older failed pod, a container that exited 0 and the pod of an app's own Job carry no `message`, and the app's message is nowhere in the body. For a node rollout that cannot pull its installer, the cut message still ends with the stop's quote of `talosctl`'s error | A fake kubectl answering `report/testdata/failed-job-pods.json`, with the rollout pod's message read from `noderollout/testdata/upgrade-stop/an-installer-the-node-cannot-pull.log`, and `report/testdata/failed-jobs.json`, and `report/testdata/golden/failed-job-pods.json` |
| `TestReport_CarriesTheExitCodeReasonAndTimeOfEachFailedContainerOfARunnerPodInTheRunnersNamespaceNowOrOnItsLastRunWithTheKitContainersMessageAndNoneOfTheJobsOwn` | A runner pod's `dind` container that failed and now waits to restart, runs again, or has stopped carries `lastFailure` with its exit code, reason, time and the last 256 bytes of its message. Its `runner` container carries the exit code, reason and time alone, and the job's message is nowhere in the body. A container whose current run ended with 0, a running runner pod, a runner pod outside `RUNNERS_NAMESPACE` and an app's restarted pod carry no `lastFailure`, and neither app's message is in the body | A fake kubectl answering `report/testdata/failed-runner-pods.json`, and `report/testdata/golden/failed-runner-pods.json` |
| `TestReport_CarriesWhatTheSchedulerReservesForEachWaitingPodInitSidecarsIncludedAndNothingForAScheduledOne` | Each unschedulable pod carries `requests`, which `report.Read.Unschedulable` sums as the scheduler does: a runner of 1500m and 3Gi beside a `dind` sidecar of 1 CPU and 2Gi reserves 2500m and 5120Mi, and a plain init container of 3 CPUs started after a sidecar of 1 CPU reserves 4000m. A scheduled pod carries no `requests` | A fake kubectl answering `report/testdata/runner-pods.json` |
| `TestReport_CarriesOneMessageOfAtMost256BytesForEachOf40FailedKitJobsInsideThePlatformsLimit` | Forty kit Jobs with three failed pods each, every message 2,047 two-byte characters and a full stop, give one message per Job. Each is the message's last 255 bytes, since its last 256 bytes start inside a character, and the body stays within 256 KiB | A fake kubectl whose workload and pod reads run `report/testdata/forty-kit-jobs.jq` and `report/testdata/forty-kit-job-pods.jq` |
| `TestReport_NamesEachEtcdMembersHealthTheLeaderAndTheStatusReadThatFailed` | Each etcd member reads `healthy` only when its node answered `talosctl etcd status` with an empty `ERRORS` cell. A node that does not answer, an alarm and a status read that times out each leave their member unhealthy, and `statusError` names a read that failed | A fake talosctl answering `report/testdata/etcd-status.txt`, cut short or with an alarm |
| `TestReport_NamesEachOpenBaoMembersSealStateTheActiveOneAndEachReadThatFailed` | Each OpenBao member carries `initialized`, `sealed` and `active`, and `leader` names the active one. A member that does not answer, answers too late, or answers JSON that is no object reads `null` with an `error` naming the read and its exit status, and the report still posts. A report given no member lists none | Local HTTPS servers playing each member's `sys/seal-status` and `sys/leader` |
| `TestManifests_PointsTheReportAtEachOpenBaoPodByANameItsCertificateHoldsTrustsItsAuthorityAndOpenBaoTakesItsCallsOnItsAPIPort` | On a cluster that runs OpenBao, `OPENBAO_MEMBERS` names each pod of OpenBao's StatefulSet at its headless Service, a name that `openbao-tls`, OpenBao's serving certificate, holds. `OPENBAO_CA_FILE` is the key that trust-manager writes in the `openbao-ca` ConfigMap, the copy of OpenBao's certificate authority in each namespace, mounted as an optional volume. OpenBao's Cilium policy in `mitstack-hosting-flows`, the hosting set's manifest of allowed flows, admits the report's pod, as the CronJob labels it, on 8200 and 15008 | The rendered CronJob and the hosting set's TLS, OpenBao and `mitstack-hosting-flows` manifests |
| `TestManifests_GivesTheReportTheDatabaseCAReadOnlyToCheckEachInstanceManagersCertificate` | The database CA is the authority that signs the certificate of each app's Postgres server. The CronJob mounts the `mitstack-database-ca` ConfigMap, the copy of that CA that trust-manager writes in each namespace, read-only as an optional volume. `DATABASE_CA_FILE` names the file that ConfigMap's key `ca.crt` becomes in that volume, `/var/run/mitstack-database-ca/ca.crt` | The rendered CronJob and the hosting set's TLS manifest |
| `TestReport_AsksEachArgoCDRouteWithoutASessionAndKeepsItsStatusItsSizeAndOneBooleanOfUserinfoAndOfSettings` | Each of the 17 routes carries its status and size. Userinfo carries its `loggedIn` boolean and settings its `userLoginsDisabled` boolean, `true` or `false`. Either reads `null` when the answer is not JSON, and `userLoginsDisabled` also when the answer is empty, names none, gives it as text, or comes with another status than 200. No other text of either answer reaches the platform, as [the README's section on the local login](../README.md#how-the-report-shows-whether-a-password-signs-in-to-argo-cd) explains. A request that carries an `Authorization` header, a cookie or a body fails the test, and an Argo CD that does not answer gives each route status 0 and `curl exit 7` | A local HTTPS server playing `argocd-server` without a session, answering three userinfo bodies and seven settings answers |
| `TestManifests_PointsTheReportAtArgoCDsServerServiceOnItsHTTPSPort` | `ARGOCD_URL` names the default set's `argocd-server` Service, whose port 443 serves the server's 8080 | The rendered CronJob and `components/argocd/argocd.yaml` |
| `TestReport_NamesAFailedVolumeCloudNativePGStorageOrServiceReadInlineWithItsExitStatusAsANumberInAFullReport` | A CloudNativePG, volume, storage and Service, pod, Ingress or default-deny read that exits 1 or times out is named inline with its exit status, a number to the tools image's jq, and its stderr, in each member that read fills. An Ingress read that fails is named in `ingresses` and in Argo CD's own Ingresses alike. A volume read that prints no JSON or no `STATE` or `EPHEMERAL`, and a storage and Service read or an Ingress read that prints no JSON, are refused inline. A cluster without the Barman Cloud plugin, whose ObjectStore read exits 1, names that read in `cloudNativePGObjectStores`, lists no plugin and still lists its Clusters. A workload read that is forbidden is named in `scheduledJobs`. The nodes, Applications and `checks` member still post | Fake reads, the jq `tools/jq.env` pins, and `REPORT_READ_SECONDS=1` |
| `TestReport_NamesEachDatabaseInstancesRoleAndWhetherItStreamsOrWhyItsStatusIsUnreadable` | Each Cluster's `instanceStatus` lists its instance pods with `isPrimary` and `isWalReceiverActive`, for a primary, a streaming standby and a standby with no WAL receiver running, each serving a certificate the database CA signed for its Cluster. A call that is refused, times out or answers 500, a pod with no IP, an answer without the two flags and a 200 answer that is not JSON each give `unreadable`. So do three instances that get no request at all: one serving a certificate from another CA, one serving a certificate the database CA signed for the same Cluster name in another namespace, and one serving its status without TLS. Each status call names the database CA file, carries no `-k` or `--insecure`, and sends no `Authorization` header and no client certificate. A pod CloudNativePG does not label an instance gets no call, and no other field of the answer leaves the pod | Fake instance managers on `httptest` servers with throwaway CAs, a `curl` that logs its arguments before it runs the real one, the expected list in `testdata/golden/instance-status.json`, and `REPORT_READ_SECONDS=1` |
| `TestReport_ReadsEachDatabaseInstanceUnreadableAndCallsNoneWhenItHoldsNoDatabaseCA` | With the database CA file missing, as on a cluster without the hosting set, or empty, each instance reads `unreadable` and no instance manager gets a call | A fake instance manager and a `DATABASE_CA_FILE` that names no file, or an empty one |
| `TestReport_NamesNoInstanceStatusWhenItCannotKeepOneInstancesAnswer` | When jq fails as it writes one instance's answer, every Cluster's `instanceStatus` is `null`, so no instance drops out of a list that looks whole | Two fake instance managers and a jq that fails on that one write and runs the tools image's jq for every other |
| `TestReport_CutsAClustersArchivingMessageTo256CharactersAndReadsTheLastBackupItHoldsNoConditionForAsNull` | A Cluster's `continuousArchiving` carries the condition's status, reason and the first 256 characters of its message, and `lastBackup` is `null` for a Cluster with no `LastBackupSucceeded` condition | A fake CloudNativePG read whose Cluster holds one condition with a 300-character message |
| `TestReport_ThatCannotReadPostsOneReportNamingTheReadAndExitsNonZero` | When the nodes, Applications, key set or etcd members read fails, the key set read times out, jq cannot build the body, or the proof script fails its token request or prints no proof, exactly one unsigned report is posted. Its `error` names the read or `body`, its exit status or `timedOut`, and the last 1 KiB of its stderr with no NUL, report token, bearer token or JWT | Fake reads that write those to stderr, and `REPORT_READ_SECONDS=1` |
| `TestReport_ListsTheObjectsOfEachKindItReadWholeAndLeavesOutAKindWhoseReadFailsOrIsCutShort` | `subscriptionResources` lists each labelled object with its namespace, its object type as `kubectl --show-kind` names it, its name and its subscription, and `subscriptionResourceKinds` names the object types whose read finished whole. An object type whose read fails, prints no list, is cut short by the time limit, or holds more than 1000 objects is left out of both, the report stays whole, `madeAt` is no later than `reportedAt`, and the body carries no `subscriptionResourcesComplete` | A fake kubectl answering `report/testdata/subscription-resources/`, and `report/testdata/golden/subscription-resources.json` |
| `TestReport_ListsEachLabelledCronJobWithItsNewestFailureSinceItsLastSuccessAndCutsAMessageAt256BytesWholeCharacters` | `scheduledJobs` lists each labelled CronJob with its schedule and last times. A failure older than the last success gives no `failedSinceSuccess`, a newer one gives it with the Job, time, reason and message, a CronJob with no success yet gives its one failure, and a running newest Job leaves an older failure since the last success showing. Two CronJobs of different subscriptions in one namespace keep their own Jobs, an unlabelled CronJob is left out, a failure exactly at the last success, a Job with only a failed counter and a Job whose owner names a same-named CronJob in another namespace name nothing, two failures at one time give the greater Job name, and messages of 256 and 257 bytes in ASCII and of 2-byte, 3-byte and 4-byte characters that straddle 256 are cut to whole characters of at most 256 bytes | A fake kubectl answering `report/testdata/workloads.json` with `report/testdata/scheduled-jobs.json` added, and `report/testdata/golden/scheduled-jobs.json` |
| `TestReport_SaysWhenItCutsTheScheduledCronJobsAtTheirBound` | 100 CronJobs, each with a failed Job, read `cut` false with `found` 100 and 100 listed, and 101 read `cut` true with `found` 101 and 100 listed. The body stays within 256 KiB | A fake kubectl whose workload read holds generated CronJobs and failed Jobs |
| `TestManifests_LetsTheReportListPodsEachKindItReadsAndCloudNativePGsObjectsAndMintATokenForItsOwnServiceAccountAloneAndGrantsNoVerbOnSecrets` | The report's ClusterRole lists pods, each object type in `subscription_kinds` in `report.sh`, the ExternalSecret among them, CloudNativePG's clusters, databases and roles, the Barman Cloud plugin's ObjectStores, and claims and storage classes, and names neither `secrets` nor `*`. A Role in `mitstack-node`, bound to the report's service account, grants `create` on `serviceaccounts/token` for that one account by name | The rendered ClusterRole, Role and RoleBinding |
| `TestManifests_NoRoleBoundToTheReportGrantsAVerbOnSecretsOrOnEveryResource` | Every Role and ClusterRole any binding gives the report's service account names neither `secrets` nor `*` | Every rendered binding whose subject is the report |
| `TestManifests_LetsTheReportListSealedSecretsInArgoCDAndDryRunFixturesInTheProbeNamespaceAlone` | The report may list SealedSecrets in `argocd`, and get the fixtures and create pods and Deployments in `mitstack-admission-probe`, and nothing more in those namespaces | The rendered Roles and RoleBindings |
| `TestManifests_TheProbeNamespaceEnforcesPodSecurityRestrictedAndHoldsEachRulesFixtureUnderTheRulesName` | The probe namespace carries the Pod Security `restricted` labels, its one ConfigMap holds each fixture as JSON under its rule's name, and the gateway's image list takes no fixture image | The rendered Namespace and ConfigMap, and `components.Set.Images` |
| `TestManifests_RefusesEveryRequestInTheProbeNamespaceThatIsNotADryRun` | A ValidatingAdmissionPolicy bound to the probe namespace, failing closed, denies every pod and Deployment request whose `dryRun` is not true | The rendered policy and binding |
| `TestReport_ClipsEachFixtureTo4KiBAndEachAnswerTo2KiB` | A long fixture and a long refusal are cut to their bounds | A fixture of 10,400 bytes and a refusal of 5,000 |
| `TestReport_NamesASourceReadThatFailsInsideItsMemberInAFullReport` | A failed SealedSecret, AppProject, fixture or CronJob read stays inside its member with its exit status and stderr | Fake kubectl failing one read at a time |
| `TestReport_SendsTheScansAsUnreadableWhenTheirConfigMapCannotBeRead` | A failed read of the scan's ConfigMap sends `securityScans` as `unreadable` with the exit status and stderr | Fake kubectl failing that read |
| `TestReport_KeepsAScanSummaryOnlyAsOneJSONObjectWithin16KiB` | A missing summary is `null`, and one that is no JSON object or is over 16 KiB reads `unreadable`, while the other summary is kept | The scan ConfigMap edited by jq |
| `TestReport_NamesTheScanCronJobsNewestJobAndTheTwentyNewestEventsOfThatJobAndItsPodsAndKeepsTheRunnerWhenEitherReadFails` | The newest Job the scan CronJob owns comes with its conditions, cut to 256 characters, and the newest 20 events of that Job and its pods, while the CronJob's other Jobs and other objects are left out; a failed Job or event read stays inside its member and `runner.output` keeps its text | `testdata/scan-jobs.json`, `testdata/scan-events.json` and `testdata/golden/scan-cause.json` |
| `TestManifests_LetsTheReportListEventsInKubeSystemAndNowhereElse` | Only the Role in `kube-system` grants the report a list of events | The rendered Roles and ClusterRoles |
| `TestSecurityScan_RunsKubeBenchOnTheTalosBenchmarkAndKubescapeOnNSAAndPatchesBothSummariesIntoItsConfigMap` | kube-bench runs `cis-1.10` on every target and kubescape the NSA framework with no exception and no host sensor. Each summary keeps every failure, the controls most severe first with workloads for Critical and High alone, and the scan patches both with its outcome into its ConfigMap | Fake kube-bench and kubescape answering `report/testdata/scan/`, and fake kubectl and `date` |
| `TestSecurityScan_KeepsAToolThatFailsAsAnErrorWithItsStderrRunsTheOtherAndExitsNonZero` | A kube-bench that exits 1 is kept as its summary's `error`, kubescape still runs, and the scan exits non-zero | A fake kube-bench that fails |
| `TestSecurityScan_RunsNoKubeBenchAndKeepsWhyWhenTheReaderFindsAComponentsProcessMissing` | The reader, the scan's first step, runs `process-list`. When it exits 1, kube-bench does not run, its summary's `error` names the reader's stderr, and the scan exits non-zero | A fake `process-list` that fails |
| `TestSecurityScan_PointsEachAuditThatReadsAProcessAtItsComponentsCommandLineInTheReadersDirectory` | Each of the 66 `cis-1.10` audits that reads a process reads its own component's file under `/processes`, the scratch directory the reader writes each command line into, counted per component, and every other audit stays as kube-bench ships it | The config of the kube-bench release `tools/scan.env` pins, with `tools/kube-bench-talos.yaml` over it, and a fake kube-bench that copies the config it is given |
| `TestSecurityScan_KeepsEachSummaryWithinTheReportsBoundAtAnySize` | 2,000 failed checks and 11 High controls on 3,000 workloads each still fit 16 KiB, with the totals whole | Fakes printing outsized results |
| `TestManifests_RunsKubeBenchAsRootOnTheHostsConfigWithNoTokenAndKubescapeAsNonRootWithNoHostPathDailyInKubeSystem` | The scan CronJob runs daily in `kube-system` on a control-plane node and shares no process table with it. Its kube-bench step runs as root with the reader's directory, `/etc/kubernetes`, `/var/lib/kubelet`, `/var/lib/etcd` and the scheduler's and the controller manager's secrets directories read-only and no token, each at the path Talos's constants name, and its kubescape step runs as user 65532 with the token and no host path. Both drop every capability. The pod mounts no other node directory. The first two keep their `Directory` type check and the other three have none, since Talos's kubelet checks a type inside its own container, which holds `/etc/kubernetes` and `/var/lib/kubelet` but neither `/var/lib/etcd` nor `/system` | The rendered CronJob |
| `TestManifests_ReadsTheProcessListFirstAsNonRootWithTheTalosReaderRoleAloneAndNoHostPathOrToken` | The scan's first step, the reader, runs the `processes` step of `report/scripts/security-scan.sh`, which the tools image carries, as user 65532 with every capability dropped, reads its own node by `status.hostIP`, and mounts scratch directories and the Secret of the one Talos identity in `kube-system`, which holds `os:reader` alone | The rendered CronJob and Talos ServiceAccount |
| `TestManifests_LetsTheScanReadNoSecret` | The scan's ClusterRole only gets and lists objects, never a Secret or `*`, and binds the scan's service account alone | The rendered ClusterRole and its binding |
| `TestManifests_RefusesInputsWithoutAProofScript` | `report.Manifests` refuses inputs whose `ProofScript` is empty, so no block renders a report that cannot sign | Inputs with an empty `ProofScript` |
| `TestManifests_RefusesAProofScriptOneByteOverItsLimit` | `report.Manifests` refuses a proof script one byte longer than `report.ProofScriptLimit`, naming both sizes, so no block's script takes more of the builder's user data than the kit keeps free for it | Inputs with a `ProofScript` of 2,049 bytes |
| `TestOutsideProbe_ReadsAClosedPortAResetConnectionAFailedTLSHandshakeAndAServingMirrorAsSuchFromOutsideTheMesh` | The outside probe names a closed port `closed`, a reset or a closed connection `reset`, plain HTTP on the TLS port and a certificate another CA signed `tls-failure`, a 503 `answered` and a 200 `served`, and the report carries each reading with the time the probe took it | The real `mesh-probe.sh` and curl against local peers |
| `TestReport_ReadsEveryGatewayFailedWithTheReasonWhenTheOutsideProbesResultCannotBeTrusted` | A stale result, one with no gateway readings, a missing ConfigMap and a reading the report cannot judge each fail every gateway with the reason | Edited copies of `testdata/mesh-probe.json` |
| `TestManifests_RunsTheOutsideProbeWhereTheMeshLeavesItOutAndLetsItReachEachGatewaysMirrorOn443Alone` | istio-cni leaves the outside probe's namespace out of the mesh, the probe carries the gateways and their CA, the report carries no CA, and the probe's policy reaches each gateway's /32 on 443 and no other address | The rendered manifests |
| `TestManifests_ShipNoCommentLine` | No rendered report manifest holds a line that starts with `#`, since every byte of one counts against a builder's user data | The rendered manifests |
| `TestReport_ReadsATLSConnectionToTheEgressTargetAndWhyOneFailed` | `egress` passes when the target answers over TLS, and otherwise names the target and curl's exit status | A local HTTPS server and a closed port |
| `TestReport_NamesNoGatewayWhenTheClusterHasNone` | An empty `GATEWAYS` gives an empty `gateways` list | The report's environment |
| `TestGateway_ReadsWhetherAReportNamesAReadingOfTheGatewayMadeAfterAGivenTimeAndWhetherItsMirrorServed` | `report.Gateway` counts a reading only when the outside probe took it after the time it is given, reads one with no `probedAt` as before, and names a body it cannot read | Report bodies |
| `TestReport_ListsEachImageReferenceOnceWithItsDigestFromEveryPodAndTheTemplateOfEachDeploymentStatefulSetDaemonSetJobAndCronJob` | `images` names each reference once, with the digest the reference names or a pod's status reports, and a template's tag no pod runs with a `null` digest | A fake kubectl answering `report/testdata/image-pods.json` and `report/testdata/workloads.json` |
| `TestReport_At1000PodsNaming300DistinctImagesTheBodyStaysInsideThePlatformsLimitWithTheImageListWhole` | 1,000 pods naming 300 images make a body within 256 KiB, whose size the test logs, with every image and every pod listed | A fake kubectl answering 1,000 generated pods |
| `TestReport_NamesTheFailedReadInPlaceOfAnImageListAPodOrAWorkloadReadLeavesPartial` | A pod or workload read that fails leaves `images` naming that read with its exit status and stderr, which `report.Images` refuses | A fake kubectl failing one read |
| `TestImages_RefusesAReportThatListsNoImages` | `report.Images` refuses a body without `images`, as a report from an earlier CronJob sends | A report body |
| `TestManifests_RefusesGatewaysWithoutTheirCAsCertificate` | `report.Manifests` refuses gateways whose `GatewayCA` is empty, holds a key, or is more than one certificate | Each input |
| `TestManifests_LabelsEachJoinedNodeWithItsZoneAndTheRegionUnderTheLabellersFieldManager` | The labeller lists the nodes once, labels each node it names with its zone and the region under `mitstack-node-topology`, then lifts the startup taint from each with a JSON patch it sends the API with its own token | A fake kubectl and a fake curl that log each call |
| `TestManifests_LiftsTheStartupTaintFromEachZonedNodeOnceEveryNodeItNamesHasJoined` | With every named node joined, the run lifts the startup taint at its own index from each named node and from a node carrying its own zone, leaves a node the autoscaler's labeller zoned to that labeller, and names a tainted node with no zone, which keeps the taint | A fake kubectl answering `topology/testdata/joined-nodes.json` |
| `TestManifests_LabelsAndLiftsNothingWhileANodeItNamesHasNotJoinedAndEndsOnALineTheReportKeepsNamingIt` | While a named node has not joined, the run labels and lifts nothing, not even on a node carrying its own zone, and fails on a last line under 256 bytes naming the node and the taint | A fake kubectl answering `topology/testdata/unjoined-nodes.json` |
| `TestManifests_FailsWhenALiftIsRefused` | A lift the API server refuses stops the run on a last line under 256 bytes naming the node and ending on the API's answer, or on "an empty answer" or "an answer that is no JSON" | A fake curl answering that node with a 403, nothing, or an HTML page |
| `TestManifests_FailsWithoutLabellingWhenTheNodesCannotBeListed` | A list that fails stops the run before any label, so a refused list is never taken for nodes that have not joined | The same |
| `TestManifests_FailsWhenALabelIsRefused` | A label the API server refuses fails the run before any lift | The same |
| `TestManifests_MayReadTheNodesItNamesListAndPatchEveryNodeAndListAndEvictPodsAndNoOtherObject` | The labeller's ClusterRole grants `get` on the nodes it names, `list` and `patch` on every node, `list` on pods and `create` on evictions, no Role exists, the binding names only its own service account, and that account holds no Talos role | The rendered RBAC |
| `TestManifests_RunsTheToolsImageOnAControlPlaneNodeAsANonRootUserWithAReadOnlyRoot` | The CronJob runs in `kube-system` on a control-plane node, one run at a time, in the tools image, as a non-root user on a read-only root, with exactly its variables, and tolerates the startup taint it lifts | The rendered CronJob |
| `TestManifests_RefusesInputsItCannotLabelANodeWith` | `topology.Manifests` refuses no node, a name that is no DNS label, a zone or region that is no label value, a node named twice, and an image not named by digest | Each input |
| `TestCluster_LabelsEachCloudNodeWithItsLocationAndTheNetworkZone` | The builder's configuration carries the labeller inline, naming each Cloud node by its server's name with its location, and `eu-central` as the region | The configuration the builder embeds |
| `TestRelease_TheLabellerNamesEachCloudPoolWorkerHetznerListsWithItsServersLocationInNameOrder` | A release's labeller names each worker of a Cloud pool that the state `Plane.Read` returns holds, after the control-plane nodes, with the location Hetzner records for its server, in name order, and its ClusterRole names the same nodes, as [How each node is labelled with its zone](../README.md#how-each-node-is-labelled-with-its-zone) describes | A pool grown by one worker and then a second, in the fake Hetzner |
| `TestRelease_RunsOpenBaoOnlyOnAClusterThatHostsThePlatformWhoseReportAloneReadsEachOpenBaoMember` | The release of a plane that hosts the platform, one whose request sets `hostsPlatform` to `true`, runs OpenBao, and its node report names each OpenBao member in `OPENBAO_MEMBERS`. Any other plane's release runs no OpenBao, and its report still sets `OPENBAO_MEMBERS` but names no member in it, since `report.Inputs.OpenBao`, the input that says the cluster runs OpenBao, is false | The release `Plane.Release` renders |
| `TestRelease_TheLabellerOfAClusterThatAlreadyRunsACloudWorkerNamesItWithItsZoneOnceArgoCDAppliesTheRelease` | The labeller of a cluster that was built naming the control-plane nodes alone names a Cloud pool worker the cluster already runs, with its zone, once Argo CD applied the release, and its ClusterRole lets the labeller patch that worker | A stand-in cluster that starts from the labeller a build renders, and `testutil/argocd.go`, which applies the release to it as Argo CD does |
| `TestRenderWorker_LabelsTheNodeWithItsOwnLabelsBesideTheSubscription` | A dedicated worker's `KubeNodeConfig` carries its `Node.Labels` beside `mitstack.dev/subscription` | The rendered worker configuration |
| `TestRender_GivesTheStartupTaintToEachNodeThatCouldTakeAPodBeforeEveryNodeCarriesItsZoneAndToNoOther` | A Cloud control-plane node, a Cloud worker of an autoscaled cluster and a dedicated worker whose labels name its zone register with `mitstack.dev/unlabelled`; a Cloud worker the autoscaler does not order, a dedicated worker with no zone and a dedicated control-plane node with no zone do not | The rendered `KubeletConfig` |
| `TestManifests_EveryPodNeededBeforeTheFirstLiftToleratesTheStartupTaintAndRunsOutsideTheMesh` | The labeller's CronJob, Cilium's agent, operator and envoy, istio-cni and ztunnel are each rendered, each tolerates the startup taint, and each runs in a namespace istio-cni's `EXCLUDE_NAMESPACES` lists, since a pod in the mesh waits for istiod and CoreDNS, which wait for the first lift | Every pod the kit renders and the rendered `istio-cni-config` |
| `TestManifests_NoPodThatSpreadsByZoneToleratesTheStartupTaint` | No pod that spreads by `topology.kubernetes.io/zone`, CoreDNS's and Harbor's among them, tolerates the startup taint | The same |
| `TestManifests_OnlyAPodNeededBeforeTheFirstLiftNamesTheStartupTaint` | Every pod that tolerates the startup taint by name is one the cluster needs before the first lift | The same |
| `TestManifests_EveryDatabaseClusterThatSpreadsByZoneLeavesItsPodsAndJobsWaitingForTheLift` | Every CloudNativePG `Cluster`, Harbor's among them, spreads by zone and carries no toleration of the startup taint, which CloudNativePG copies to its instances and its initdb and join Jobs | Every document the kit renders |
| `TestExternalSecretTemplates_EveryOneTheKitRendersRendersThroughExternalSecretsOwnEngine` | Every `ExternalSecret` template the kit renders runs without an error through the template engine of the external-secrets release the cluster runs, and writes a Secret with data | The nested module `externalsecrets/`, which imports that engine |
| `TestExternalSecretTemplates_HarborsRegistryLoginIsABcryptHtpasswdLineForItsGeneratedPassword` | Harbor's registry login holds the generated password, and its htpasswd line is a bcrypt hash of that password for `harbor_registry_user`, the one hash Harbor's registry accepts | The same |
| `TestExternalSecretTemplates_TheEngineIsTheReleaseTheClusterRuns` | The engine the nested module imports is the external-secrets release whose image the kit renders | `externalsecrets/go.mod` and every rendered manifest |
| `TestRender_RefusesNodeLabelsEveryCloudNodeWouldShareThatReplaceTheSubscriptionsOrThatKubernetesRefuses` | `Node.Labels` is refused on a Cloud node, for a label that replaces the subscription's, for a key or value Kubernetes refuses, and for a label in Kubernetes's own namespace that NodeRestriction refuses a kubelet | Each input |
| `TestRender_AnnotatesTheNodeWithTheReleaseItsConfigurationWasRenderedFrom` | A configuration rendered with `Cluster.Release` sets it as the node annotation `mitstack.dev/machine-config` | The rendered `KubeNodeConfig` |
| `TestRerender_GivesARunningNodeTheConfigurationThisReleaseRendersForItUnderItsOwnKeysAndSettings` | For a Cloud and a dedicated control-plane node, a Cloud worker and a dedicated worker on a vSwitch, `Rerender` of the running configuration equals the release's own render with its release annotation | Each kind of node |
| `TestRerender_GivesANodeAnEarlierReleaseConfiguredThisReleasesSettingsAndKeepsTheManifestsItApplied` | A node holding an earlier release's time servers takes this release's, and keeps the manifests it applied at install | An edited running configuration |
| `TestRerender_RefusesARunningNodeWhoseSettingItTakesOnlyAtRebootTheReleaseChangesNamingTheSetting` | A release changing an etcd setting, a kernel module, a system volume's encryption or a user volume's kind is refused with `ErrRebootOnly`, naming the setting | Each edited running configuration |
| `TestRerender_GivesANodeWhoseKubeletRunsAnotherPatchOfThePinnedMinorThePinnedKubernetes` | A control-plane node and a worker rendered on another patch release of the pinned minor take the release's own render on the pinned Kubernetes | A configuration rendered on another patch release |
| `TestRerender_RefusesANodeWhoseKubeletRunsAnotherMinorThanThePinnedKubernetesNamingBoth` | A kubelet one minor release below or above the pinned one is refused with `ErrKubernetesMinorJump`, naming both releases | An edited kubelet image |
| `TestRerender_RefusesARunningConfigurationHoldingNoKubeletDocumentAsUnreadRatherThanAMinorJump` | A running configuration with no KubeletConfig document is refused with an error naming the kubelet, not `ErrKubernetesMinorJump`, and nothing renders | A configuration with its KubeletConfig document taken out |
| `TestRerender_RefusesWhatIsNoRunningNodesConfigurationOrNamesNoRelease` | Bytes that are no configuration, a configuration without its `v1alpha1` document, and no release are each refused | Each input |
| `TestRerender_RefusesARunningConfigurationItCannotReadBackWholeNamingWhatItCannotRead` | A running configuration holding a document this release does not render, missing its cluster, node or gateway-roots document, naming its API endpoint by host, carrying a taint beside the control plane's or that taint on a worker, running another registry's kubelet or one pinned by digest, trusting another registry or set of roots beside the gateways', or a worker trusting no API server CA or two, is refused, naming what it cannot read | Each edited running configuration |
| `TestRun_PrintsTheConfigurationTheReleaseGivesTheRunningNodeOnStdin` | `machine-config --release` reads a running node's configuration on stdin and writes the release's render of it on stdout, exiting 0 with nothing on stderr | A rendered Cloud control-plane configuration |
| `TestRun_ExitsWithRebootOnlyAndPrintsNothingWhenTheReleaseChangesASettingTheNodeTakesOnlyAtBoot` | A running configuration whose etcd setting the release changes exits 3, prints nothing on stdout and names `cluster.etcd` on stderr | An edited running configuration |
| `TestRun_ExitsRefusedAndPrintsNothingForANodeWhoseKubeletRunsAnotherMinorThanTheKitPins` | A running kubelet one minor release below the pinned one exits 3, prints nothing on stdout and names the running release on stderr | An edited running configuration |
| `TestRun_RefusesNamingWhatIsWrongWhenItCannotRenderTheNode` | No `--release` or an extra argument exits 2, and empty stdin or a document that is no machine configuration exits 1, each naming what is wrong on stderr | Each input |
| `TestWrite_WritesEachComponentsCommandLineFromItsNodesProcessListWithAFlagATalosPatchSet` | `process-list` asks its own node for the process list and writes the API server's, the controller manager's, the scheduler's, etcd's and the kubelet's command lines, a flag a patch set included, one file each under the name kube-bench's audits read | A fake Talos `MachineService` over an in-memory connection |
| `TestWrite_WritesNothingAndNamesWhyWhenTheProcessListLacksAComponent` | A list missing etcd, a list holding none of the five, and an answer carrying an error each write nothing and name why | The same fake answering each list |
| `TestReport_NamesEachMeshResultItCannotPassAsFailedWithItsReason` | A target that is down, a missing ConfigMap, a result over 15 minutes old or dated after the report, an answered plain call, a plain call that reached nothing, a refused handshake, a certificate for another workload, for no identity or out of its validity, a result of a shape the report cannot judge, and a ConfigMap that holds no data, a result that is not JSON or a read that prints no JSON each fail the results they touch, with the reason named, and the report still posts whole. A call to port 8081 that ended with curl's 0, 7 or 56, or a result that holds no such call, fails `unadmittedCallFromOutside` with the exit status named. So does a timeout whose message reads `Resolving timed out`, with the message quoted, while an answered plain call leaves the result passing | Fake reads, a closed port and edits of the fixture |
| `TestMeshProbe_WritesThePlainCallsOutcomeAndTheCertificateZtunnelPresentsIntoTheReportsConfigMap` | The outside probe calls the target's port 8080 and port 15008 by its absolute name, and patches its ConfigMap with curl's exit status and stderr and the certificate's serial, validity and SPIFFE identity | Fake curl and kubectl, and a fake `openssl s_client` printing `report/testdata/mesh-probe-handshake.txt`, which the real `openssl x509` reads |
| `TestMeshProbe_WritesAnAnsweredPlainCallAndAHandshakeThatGaveNoCertificateAsTheyCame` | An answered plain call is written with its answer, and a handshake that gave no certificate is written with a null certificate and its stderr | Fake curl, openssl and kubectl |
| `TestMeshProbe_WritesHowItsCallToTheTargetsPortThatNoPolicyAdmitsEndedBesideThePlainCall` | The outside probe calls the target's port 8081 by its absolute name and writes the port, curl's exit status and its stderr as `unadmittedCall`, apart from the plain call's outcome | A fake curl that times out on 8081 and is reset on every other port |
| `TestManifests_LetsTheOutsideProbeAndTheScanReadAndPatchTheirOwnConfigMapAndTheReportOnlyReadItByNameInKubeSystem` | The outside probe may only get and patch `kube-system/mitstack-mesh-probe`, the scan's Role may only get and patch `kube-system/mitstack-security-scans`, and the report may only get each, all by name, and the outside probe runs in `kube-system` | The rendered Roles, RoleBindings and CronJob |
| `TestAPIServer_TheOutsideProbeAndTheSecurityScanWriteTheirOwnConfigMapAndNoOtherUnderTheRenderedRBAC` | Run as their CronJobs run them, the outside probe writes its result into `mitstack-mesh-probe` and the security scan writes both summaries and its outcome into `mitstack-security-scans`. The scan's kube-bench step, run as its pod runs it with every capability dropped, reads `--profiling=false` off the API server's, the controller manager's and the scheduler's command line, mode 700 and the owner `etcd:etcd` off an etcd directory uid 60 owns, and mode 400 off each kubeconfig, and its summary reaches the ConfigMap with no error. The API server refuses the probe a list, a read or a patch of another ConfigMap, and refuses either one a patch of the other's ConfigMap or of a third | A kube-apiserver and etcd from the images the kit pins for Talos, the objects `report.Manifests` renders, the built tools image, a directory of command lines as the reader writes them for the control plane, a tmpfs with the mode and owner Talos gives `/var/lib/etcd`, and a directory for each kubeconfig holding it with the mode Talos writes it with, under the `apiserver` build tag |
| `TestAPIServer_AnObjectTalosCreatedKeepsAFieldAReleaseDropsUntilItsComponentsHandoverGivesUpTalossFields` | Cilium's agent, created as Talos creates it from kit release v0.53.0 and then synced to this release as Argo CD syncs it, still runs the privileged `mount-bpf-fs` init container, at generation 1. The component's handover Job, run as Argo CD's application controller, then leaves the agent the init containers the release states and no privileged one, at generation 2, and no object of the component names Talos as a field manager. A handover run before Argo CD applied the component waits out its limit, is refused naming the objects and takes no field away, and a second handover and a second sync change nothing. A handover that starts while two objects of the component are absent waits until Argo CD creates them, which the test does once the handover says its wait begins, and succeeds | A kube-apiserver and etcd from the images the kit pins for Talos, `testdata/v0.53.0/cilium.yaml`, the files `rollout.Release.Files` renders and the built tools image, under the `apiserver` build tag |
| `TestAPIServer_AComponentsHandoverGivesUpTalossFieldsOnEachObjectOfTheBarmanCloudPluginAfterCertManagersDefinitionsExist` | The Barman Cloud plugin, created as Talos creates it once cert-manager's definitions exist and then applied as Argo CD applies it while the handover waits, leaves no object of the component naming Talos as a field manager after its handover Job | A kube-apiserver and etcd from the images the kit pins for Talos, the `plugin-barman-cloud` and `cert-manager` manifests of the hosting set, the files `rollout.Release.Files` renders and the built tools image, under the `apiserver` build tag |
| `TestHandover_GivesUpTalossFieldsOnEachObjectTalosAndArgoCDBothAppliedAndOnNoOther` | The handover says its wait begins, watches each object its component states by its kind, version, group, name and namespace until Argo CD's annotation shows, reads every one of them, applies under Talos's field manager a list that names only the objects both Talos and Argo CD applied and states none of their fields, then reads those objects again | A fake kubectl that logs each call and keeps the applied file |
| `TestHandover_ReadsEachWatchPastTheObjectsChangesUntilArgoCDHasAnnotatedIt` | The handover reads each watch past changes of the object that carry no annotation, and stops the watch once one does | A fake kubectl whose watch prints two changes without the annotation and one with it, then waits until stopped |
| `TestHandover_FailsNamingWhatItCouldNotHandOver` | The handover fails without applying when its timeout is no number of seconds, when an object lacks Argo CD's annotation when the wait ends, when kubectl's watch ends before the annotation shows, when an object Talos created has no apply of Argo CD's, when an object names Talos for a write that was no server-side apply, or when the objects cannot be read, and fails when the API server refuses the apply or an object still names Talos afterwards | The same |
| `TestRelease_RunsAComponentsHandoverJobAndAppliesItsMarkerInTheWaveOfItsLastObject` | The handover Job is a Sync hook in the wave of the component's last object, and so is the marker, whatever wave the component's objects name, waves below 0 included | The files `Release.Files` renders |
| `TestRelease_ArgoCDAppliesAComponentOnlyWhenItsApplicationReadsTheRootApplicationsAddress` | A component whose Application reads the cluster repository at the address of the root Application, `cluster`, syncs and serves its objects, because the cluster holds a credential for that address alone. One at another address applies nothing, reads sync `Unknown`, and the read-back names it | `testutil/argocd.go`, holding the `cluster` Application at its address |
| `TestRelease_RefusesAReleaseThatNamesNoAddressForArgoCDToReadTheRepositoryAt` | `Release.Files` refuses a release whose `RepoURL` is empty and returns no file | A release alone |
| `TestMeshProbe_TheTargetAdmitsOnlyTheReportAndTheOutsideProbeWhichLooksUpOnlyItsNameAndReachesOnlyItAndTheAPIServer` | The target's Cilium policy admits the report's and the outside probe's pods, as they are labelled, on 8080 and 15008 and no other pod. The outside probe's own policy lets it look up only the target's name through Cilium's DNS proxy, and reach only the API server and the target on those two ports and on 8081, the port its CronJob calls and the target admits no caller on. The target carries `mitstack.dev/app`, serves the answer, identity and name the report expects, and adds no image to the mirror's list | The component set's target, the rendered CronJobs and Cilium's view of each pod's labels |
| `TestRender_EncryptsStateAndEphemeralWithLUKS2UnderTheNodeIDKeyWithEphemeralsKeyLockedToState` | For one and three nodes on the `hcloud` and the `metal` profile, `STATE` and `EPHEMERAL` are LUKS2 under a `nodeID` key, `EPHEMERAL`'s locked to `STATE` and mounted secure | The rendered `VolumeConfig` documents |
| `TestDefault_RunsKyvernoWithBothPoliciesAndCloudNativePGWithTheDatabaseSlicePolicy` | The set carries Kyverno, its app-label and default-deny policies, CloudNativePG and the slice policy, and the mirror holds each of their images by digest | The default set and its mirror list |
| `TestKyverno_RunsTheReleaseItsChartShipsAndTheKitsBackgroundControllerBuiltFromThatRelease` | Every Kyverno image runs the release the kyverno manifest's header names, and the kit's own background controller, the one image not from `ghcr.io/kyverno`, is built from that release and tagged with it. A chart that ships another release than `kyverno-background-controller/Dockerfile` builds from fails, naming both | The rendered kyverno manifest and the Dockerfile |
| `TestRender_GivesEveryClusterADefaultStorageClassThatProvisionsOnItsNodesUserVolume` | For one node and for three, the configuration carries the user volume `local-path-provisioner` and fetches the provisioner. The set has one default class, the provisioner's. That class waits for its first consumer, makes `local` volumes and deletes a claim's directory with the claim. The provisioner keeps each claim on the user volume and runs with its hardened security context. The mirror holds both of its images by digest. Its manifests hold no Secret, no reference to one, no variable named for a credential and no rule on Secrets | The rendered documents and the set's manifests |
| `TestLocalPathProvisioner_LabelsEveryPodItStartsAndOpensTheAPIServerToItsNamespaceAlone` | The provisioner's pods and its helper pods carry `mitstack.dev/app`. Neither admission policy exempts its namespace, which admits a `hostPath` volume. Its pods may reach the API server and nothing else, and an app pod gains nothing from its policy | Both admission policies, and the flow policy's selectors evaluated in Go against the labels Cilium gives a pod in the namespace and an app pod |
| `TestDatabaseSlicesPolicy_GrantsEachPodExactlyItsAllows` | A slice's Postgres instance, a CloudNativePG Job, an app pod, a pod outside a database slice and a system pod each get exactly their allows, each beside port 15008. The instance admits the node report on 8000, and no other pod in the node report's namespace | Cilium's view of each pod's labels |
| `TestRender_RunsTheMeshAndItsAdmissionPoliciesOnEveryProfileAndSize` | For one and three nodes on the `hcloud` and the `metal` profile, the configuration fetches Istio's four charts and the mesh probe's target, and carries the mesh-wide `STRICT` policy, the probe policy and both mesh admission policies | The rendered documents |
| `TestRender_PutsEveryPodButKubeSystemsIstiosAndKyvernosInTheMeshFromTheMirror` | The CNI agent selects every pod whatever its labels, skips only `kube-system`, `istio-system` and `kyverno`, which Kyverno's mesh policy exempts too, and leaves DNS to Cilium. The mirror holds Istio's three images, `istio-system` is privileged, istiod renders no injector templates, and Cilium keeps other CNI configuration and its socket load balancing to the host | The CNI agent's and Cilium's ConfigMaps and the mirror list |
| `TestRender_RefusesACallWithoutAWorkloadIdentityButOnTheWebhookAndWebPorts` | Every PeerAuthentication is `STRICT`, the only ports that take a call with no identity are the five exceptions, the CloudNativePG operator's in the default set and four in the hosting set. `mitstack-require-strict-mtls` admits the four hosting exceptions by name, and the operator's sits in `cnpg-system`, which the policy skips | Every PeerAuthentication of the hosting set |
| `TestMesh_AdmitsADatabasesOwnInstancesTheOperatorAndTheNodeReportAloneOnAnInstancesManagerPortAndKeepsTheReportOffItsOtherPorts` | A Postgres instance takes 5432 from any caller Cilium admits, and 8000 from the operator, the node report and the instances of its own database alone. An instance of another database, another account in the same namespace and a slice's pod do not reach 8000. The node report reaches neither 5432, Postgres itself, nor 9187, the port the instance serves its metrics on. A database whose peer policy is not written yet still admits the operator | The two policies of `components/mesh/cloudnative-pg.yaml` and the two peer policies the generator's Kyverno test expects, read by `testutil.MeshAdmits`, this repository's test helper that applies Istio's DENY and ALLOW order to a call from one identity to one port of one pod |
| `TestMesh_LetsKyvernoWriteEachDatabasesPeerPolicyAndReadTheClustersItIsWrittenFor` | The ClusterRole joins Kyverno's background controller and grants exactly the AuthorizationPolicy and Cluster rights the generator needs, and the default set carries the generator | The rendered ClusterRole and generator |
| `TestRender_AdmitsZtunnelsPortWhereverArgoCDsChartAdmitsACallBetweenItsPods` | Each Argo CD chart policy that admits a call from its own pods has a policy admitting 15008 from the same pods | Both sets of NetworkPolicies |
| `TestHosting_KeepsTheMembersAloneOnOpenBaosClusterPortAndEveryoneOffItsOtherPorts` | OpenBao takes 8200 from any caller Cilium admits, 8201 from its members alone, and nothing else | The AuthorizationPolicy's rules, read by `testutil.Denies` |
| `TestArgoCD_ReadsACloudNativePGClusterPassingThroughAPhaseAsProgressingAStuckOneAsDegradedAndNoFailedBackupOrPluginPhaseAsDegraded` | The `argocd-cm` health check reads each phase CloudNativePG passes through as Progressing, and a cluster waiting for its user as Degraded. It reads a healthy Cluster whose archiving and last backup failed as Healthy, one that names an unknown plugin as Suspended and one whose plugin does not answer as Unknown, since the node report alone judges a backup and a block fails a deploy on a Degraded object | The check run in gopher-lua, the Lua runtime Argo CD embeds |
| `TestArgoCD_KeepsEachObjectsHealthOnItsApplicationWhereTheNodeReportReadsIt` | `argocd-cmd-params-cm` sets `controller.resource.health.persist` to `"true"`, so Argo CD 3 writes each object's health into its Application's `status.resources`, where the node report reads it | The rendered `components/argocd/argocd.yaml` |
| `TestArgoCD_StartsEveryClusterWithItsLocalAdminAccountOff` | `argocd-cm` sets `admin.enabled` to `"false"`, so Argo CD starts with no local `admin` account and generates no password for it | The rendered `components/argocd/argocd.yaml` |
| `TestInit_CommitsTheKeysAsPGPMessagesBeforeAnyRequestCarriesTheRootTokenThenWritesEachSlicesPoliciesAndRolesOnTheAccessorItRead` | One init with `recovery_pgp_keys`, both keys only as PGP messages gpg reads, committed beside another writer's commit and before any request with the root token, no plain key in a log, and the policy on the accessor read from `sys/auth` | A fake OpenBao over TLS, a bare Git repository behind a fake ssh, and the real git, gpg and openssl |
| `TestInit_ReachesTheRepositoryOverSSHOn443WithTheDeployKeyAndGitHubsPinnedHostKeysAlone` | Every Git call goes through ssh to port 443 with the deploy key alone, strict host key checking and the Job's known hosts file | The same fakes, with the fake ssh recording its arguments |
| `TestInit_ChangesNothingOnAStoreItCannotInitialiseOrThatHoldsItsFileAlready` | A recipient gpg cannot encrypt to, a store initialised without the file, and a file already committed for an uninitialised store each stop the script with that state named. A store initialised with its file committed exits 0. None of them gets a write or a push | The same fakes |
| `TestTalosSecrets_CommitTheBundleTheNodesRunWithAsAPGPMessageToTheRecipientAloneThroughAConfigMapThatHoldsTheMessageAlone` | The seal and the push, run in turn as their CronJobs run them, commit `talos-secrets.asc`, which the recipient's key alone opens to the bundle the nodes run with, and no passphrase opens. The ConfigMap ends holding that message and nothing else, and no line of the bundle reaches either script's output or the repository's history | A fake talosctl that serves the rendered configuration and derives the fixture bundle, a fake kubectl that keeps the ConfigMap as JSON, reads it before it patches it and refuses a verb the rendered Role lacks, a local Git remote behind a fake ssh, and the real git and gpg |
| `TestTalosSecrets_ASecondRunOfBothJobsCommitsNothingAndReadsNoNodeConfiguration` | Once the message is committed, a second seal reads no configuration and writes no ConfigMap, and a second push makes no commit and no push | The same fakes |
| `TestTalosSecrets_APushGitHubRefusesFailsNamingGitHubsAnswerAndTheNextRunPushesTheSameMessage` | A push the remote refuses exits non-zero naming the remote's answer, and the next run pushes the message the ConfigMap still holds | The same fakes, with the fake ssh refusing one push |
| `TestTalosSecrets_ASealThatCannotFinishFailsNamingWhyWritesNothingAndPrintsNoLineOfTheBundle` | A Talos API that refuses, a derivation that fails, a recipient gpg cannot encrypt to and a ConfigMap write the API server refuses each end the seal non-zero naming the step, with the ConfigMap unchanged and no line of the bundle printed | The same fakes |
| `TestManifests_GiveTheSealPodTheTalosIdentityAloneAndThePushPodTheWriteKeyAlone` | The seal pod mounts the Talos identity and no write key, the push pod mounts the write key, carries no Kubernetes token and holds no Talos identity | The rendered manifest |
| `TestManifests_LetTheSealAccountReadAndPatchItsOneConfigMapAndNeitherAccountReadASecret` | The render grants no cluster-wide role. Its one Role allows a read and a patch of `mitstack-talos-secrets` alone, and only the seal's account is bound to it | The rendered manifest |
| `TestObserve_OfAClusterThatHostsThePlatformNamesTheMissingTalosSecretsFileAsItsGapAndReadsPresentWithItOnceItLands` | A hosting cluster whose repository lacks `talos-secrets.asc` names the file as its gap and does not read present, then reads present with the file's content as the output `talosSecrets` once it lands | `robotclustertest` with the file held back |
| `TestObserve_OfAClusterThatHostsThePlatformNamesWhyTheReleaseDoesNotReadBackBesideTheMissingTalosSecretsFile` | While the file is missing and the CronJobs' Application reads OutOfSync, the observe names both | `robotclustertest` with the file held back and the Application drifted |
| `TestInit_EndsNamingTheMethodThePathAndTheStatusOnAnAnswerWaitingCannotChangeAndKeepsWaitingOnAnyOther` | A 403 to the first read, a 400 to the init, a 400 to the enable of Kubernetes auth while its listing never shows it, and a 404 and a 405 to a write after the commit each end the script non-zero within 20 seconds, having said the method, the path and the status once. The file is committed only in the Kubernetes auth, the 404 and the 405 cases. Two refused connections, three 503 answers to calls that carry the root token, and a Git commit that fails once each leave the script trying again until it exits 0 with the file committed. A kv write that gets no answer and lands just before the next try's, which the fake OpenBao answers 400 as in use, also ends in exit 0 with the file committed, because the listing then shows kv | The same fakes, with a fake curl that answers 403 for the first case, the fake OpenBao answering the other statuses and 400 to an enable of a path it already holds, a fake curl that fails to connect twice before it hands each call to the real curl, a fake curl whose first kv write gets no answer and whose second sends that write twice, and a fake git whose first commit fails |
| `TestHosting_TraefikPublishesTheAddressItIsGivenOnEveryIngressInPlaceOfItsNodesAddressesAndChangesNothingElse` | `Set.PublishingIngress` gives Traefik's DaemonSet the one argument `--providers.kubernetesingress.ingressendpoint.ip` with the address, in place of the chart's published Service argument. Every other field of every document stays as the chart renders it, and the set the gateways serve is unchanged | `components.HostingServed` |
| `TestHosting_RefusesAnIngressAddressTraefikCannotPublishAndNamesIt` | Two addresses are refused naming the one Traefik cannot publish, since its ingress endpoint takes one. No address, an unset address and `0.0.0.0` are refused too, and a refusal hands back no set | The same |
| `TestHosting_RefusesATraefikManifestThatDoesNotHoldTheChartsPublishedServiceArgumentOnce` | A Traefik manifest that holds the chart's published Service argument no time or twice is refused naming the count, so a chart that renders the argument another way fails here | `components.HostingServed`, its Traefik manifest edited |
| `TestRelease_TraefikPublishesTheAddressThePlaneOutputsOnEveryIngressAndTheNewOneOnceTheLoadBalancerIsReplaced` | A hosting plane's release names, in Traefik's ingress endpoint, the address `Plane.Outputs` gives as `publicIpByLocation`. Once the load balancer holds another address, the next release names that one and no manifest keeps the first. Traefik's Ingress provider is limited to no namespace, so an app's Ingress in any namespace takes the address | `controlplane/cloudtest`, taken as far as its two load balancers |
| `TestRelease_CarriesNoTraefikWithoutAnAddressAndNamesTheIngressLoadBalancerThatHoldsNone` | A state with no ingress load balancer, or with one that holds no public address, renders no release. The error wraps `ErrNoIngressAddress` and names the location | The same fake |
| `TestPlane_EveryJobAndCronJobTheKitWritesLabelsItsJobsAsTheKitsAndRunsEachContainerWithFallbackToLogsOnError` | Every Job and CronJob that a hosting plane's install set, its release, the cluster components of a plane that hosts no platform and an etcd member's removal render labels its Jobs `mitstack.dev/rendered-by: talos-cluster-kit` and runs each init and app container with `terminationMessagePolicy: FallbackToLogsOnError`. The walk reaches the report, scan, mesh probe, topology, enrolment, repository token, OpenBao init, handover and etcd removal Jobs, and leaves out a Job an upstream chart writes, which carries `helm.sh/chart` | `controlplane/cloudtest`, taken as far as its two load balancers, and `etcd.RemoveMemberJob` |
| `TestHosting_GivesArgoCDTheClusterRepositoryOverSSHOnPort443FromTheSealedReadKey` | What `components.Hosting` returns holds one SealedSecret that opens into a Secret in `argocd` labelled `argocd.argoproj.io/secret-type: repository`. Its data is exactly `type` `git`, the cluster repository's `ssh://git@ssh.github.com:443/` URL and the read-only deploy key. The README section "How Argo CD reads the cluster repository" explains each term | The test helper `testutil.Unseal`, which decrypts a SealedSecret the way the controller does, with the throwaway key pair `testutil.HostingInputs` returns, both in `testutil/hosting.go` |
| `TestHosting_EveryComponentApplicationReadsTheRepositoryAtTheRootApplicationsAddressWithTheClustersOneCredential` | On a cluster that hosts no platform and on a hosting cluster, every `component-` Application reads the cluster repository at the `cluster` Application's address. That address is the one the cluster's credential is stored for, and the credential the enrolment Job is told it holds, `REPOSITORY_CREDENTIAL`, is `platform-token` or `deploy-key`, as the README section "How Argo CD reads the cluster repository" sets out | The build's component set and a release's files, for a plane with and without `Hosting` |
| `TestHosting_AHostingClustersComponentApplicationsAreTheBytesItsRepositoryHolds` | A hosting cluster's `component-` Applications match the bytes a hosting cluster's repository already holds, so a kit upgrade commits nothing to it | `controlplane/testdata/hosting-component-applications.golden` |
| `TestHosting_GivesTheInitJobTheWriteKeyInTheNamespaceItRunsIn` | The write deploy key opens as `github-deploy-key` in `mitstack-node`, where the init Job runs | `testutil.Unseal` and the same fixture |
| `TestSeal_SealsAValueOnlyTheKeyPairOpensInTheStrictScopeOfItsSecret` | `components.Seal` writes a SealedSecret that its key pair opens, under strict scope, into exactly the named Secret and value, and `components.Hosting` accepts what it seals | `testutil.Unseal` and a throwaway key pair from `testutil.SealedSecretsKeyPair` |
| `TestSealValue_SealsAValueTheControllerOpensAndOpenReadsOnlyUnderItsSecret` | `components.SealValue` returns a value that `testutil.Unseal` opens, `components.Open` reads it back under its own namespace and name, and refuses it under any other | A throwaway key pair from `testutil.SealedSecretsKeyPair` |
| `TestNewDeployKey_MintsAFreshEd25519KeyWhosePrivateHalfMatchesThePublicHalfARepositoryLists` | `components.NewDeployKey` returns an `ssh-ed25519` public half that matches its OpenSSH private half, and a second call mints another key | `testutil.AuthorizedKey`, which reads a private key's public half |
| `TestHosting_RendersNoExternalSecretGeneratorOrOtherWriterOfArgoCDRepositoryCredentials` | What `components.Hosting` returns holds no ExternalSecret or ClusterExternalSecret, the namespaced and cluster-wide External Secrets objects that write a Secret. It holds no object of the API group `generators.external-secrets.io`, whose objects mint values such as GitHub tokens. Argo CD reads a Secret labelled `argocd.argoproj.io/secret-type` as a credential, and the only object so labelled is the SealedSecret `TestHosting_GivesArgoCDTheClusterRepositoryOverSSHOnPort443FromTheSealedReadKey` checks | Every document of every manifest `components.Hosting` returns |
| `TestHosting_TheInitJobTrustsTheSSHHostKeysArgoCDTrustsForGitHubOn443` | The init Job's known hosts are exactly the `[ssh.github.com]:443` entries of `argocd-ssh-known-hosts-cm` | The vendored Argo CD manifest |
| `TestHosting_LetsTheInitJobReachOnlyClusterDNSOpenBaoAndGitHubsSSHOn443AndOpenBaoTakeItsCalls` | The init Job's pod may reach cluster DNS, OpenBao on 8200 or 15008 and `ssh.github.com` on 443 and nothing else, and OpenBao takes its calls | Cilium's view of each pod's labels |
| `TestHosting_AppliesTheBarmanCloudPluginsCertificatesAfterCertManagersWebhook` | The Barman Cloud plugin's manifest, which holds two Certificates and an Issuer, is applied after cert-manager's, since Talos abandons a pass at a Certificate that cert-manager's webhook cannot answer for yet | The hosting set's manifests in the order Talos applies them |
| `TestManifests_TheBarmanCloudPluginServesInTheOperatorsNamespaceUnderTheNameAClusterAsksForItBy` | The plugin's Service sits in the namespace the CloudNativePG operator runs in, the only place the operator looks for one, and its `cnpg.io/pluginName` label holds `barman-cloud.cloudnative-pg.io`, the name a Cluster writes and the node report lists | The hosting set's rendered `plugin-barman-cloud` and `cloudnative-pg` manifests |
| `TestManifests_TheBarmanCloudPluginsPodSetsTheLimitsThePolicyAsksOfAnAppsPodThoughItsNamespaceIsSkipped` | The plugin's pod carries a CPU and a memory limit on its container, judged by `mitstack-require-resource-limits` as for a pod in an app namespace, since the policy skips `cnpg-system` | The rendered Deployment and the policy, read by `testutil.Admits` |
| `TestPrepareScript_RefusesAManifestWhoseBytesDifferFromItsPin` | The gateway installs no manifest whose sha256 differs from the list, names its path in the tools image, and writes no completion file | A fake docker |
| `TestPrepareScript_InstallsTalosctlAndKubectlFromTheToolsImageWithTheirPinsWhileEveryOutsideURLIsRefused` | With every URL refused, the gateway installs talosctl and kubectl with their `tools.env` pins out of the tools image. It reads that image from its own registry by digest, once the image is copied there. Every copy runs the skopeo image `skopeoImage` in `gateway/gateway.go` pins by digest, which the rendered `tools.env` names as `SKOPEO_IMAGE`, through Docker with `--all --preserve-digests` | A curl that refuses every URL, a fake docker, and a fake skopeo that no copy may call |
| `TestPrepareScript_StopsBeforeTheMirrorIsCompleteNamingTalosctlWhenTheToolsImageCarriesAnotherOne` | A tools image whose talosctl differs from its pin powers the gateway off naming talosctl, with no completion file and no talosctl installed | A fake docker that copies out other bytes |
| `TestPrepareScript_CopiesEveryManifestTheDefaultAndTheHostingSetServeOutOfTheToolsImageWithItsListedSHA256` | With every URL refused, the gateway serves each manifest of the hosting set, which holds the default set's, with the sha256 the rendered `manifests.txt` lists | A fake docker that copies each manifest out of the repository at the path `tools/Dockerfile` copies it to |
| `TestPrepareScript_PowersTheGatewayOffAndLeavesTheMirrorIncompleteWhenACopyFails` | A tools image copy that fails runs `systemctl poweroff`, names the image, writes no completion file, and installs no binary or manifest | A fake docker that fails one image |
| `TestPrepareScript_MirrorsTrustManagersIndexIntoTheGatewaysRegistryWithItsDigest` | trust-manager's OCI image index copies into the gateway's registry, and the registry serves the digest `testutil.HostingImages` pins for it. It runs only under the `mirror` build tag | The real skopeo image, registry image and quay.io, through Docker |
| `TestToolsImage_AGatewaysPreparationCopiesTalosctlKubectlAndEveryServedManifestOutOfItByItsDigest` | The rendered `prepare.sh` reads the built tools image from the gateway's registry by digest and installs talosctl, kubectl and every hosting manifest with its pin. It runs only under the `toolsimage` build tag | The tools image the CI job builds, the gateway's registry image and Docker |
| `TestToolsImage_MachineConfigPrintsTheConfigurationAReleaseGivesTheRunningNodeOnItsStdin` | The built tools image's `machine-config` writes the release's render of the running configuration it reads on stdin. It runs only under the `toolsimage` build tag | The tools image the CI job builds and Docker |
| `TestToolsDockerfile_BuildsMachineConfigWithTheGoReleaseTheModuleNamesPinnedByDigest` | `tools/Dockerfile` builds `machine-config` in a `golang` stage pinned by its digest, whose Go release is the one `go.mod` names | `tools/Dockerfile` and `go.mod` |
| `TestPrepareScript_PowersTheGatewayOffNamingTheCopyOutOfTheToolsImageWhenTalosctlsCopyHangs` | A copy of talosctl out of the tools image that never ends stops within `EXTRACT_SECONDS`, and the gateway powers off with the copy named on its console and in its issue file | A fake docker that sleeps |
| `TestPrepareScript_PowersTheGatewayOffNamingTheManifestTheToolsImageLacks` | A manifest the tools image lacks powers the gateway off naming its path and Docker's error | A fake docker |
| `TestPrepareScript_PowersTheGatewayOffNamingWhyItCouldNotOpenOrRemoveTheToolsContainer` | A `tools.env` with no tools image, a read of the tools image that fails or hangs past `EXTRACT_SECONDS`, and a container removal that fails each power the gateway off naming the stage, with no completion file | A fake docker that fails or sleeps |
| `TestPrepareScript_PowersTheGatewayOffNamingTheImageWhoseCopyHangs` | A copy that hangs ends within `COPY_SECONDS`, and the gateway powers off naming the image | A fake docker that sleeps |
| `TestPrepareScript_FinishesALargeListCopiedSlowlyButSteadilyWithinEachCopysBound` | Five copies that each take longer than a second finish under a two-second bound per copy | A fake docker that sleeps |
| `TestRender_RunsThePreparationAndTheTLSServersStartEachWithinItsBoundAndPowersOffOnEitherFailing` | The preparation and the TLS server's start each run as a oneshot unit with a bound and `FailureAction=poweroff`, and the plane's deadline covers both | The rendered units and `tools.env` |
| `TestRender_ATLSServerThatDoesNotStartWritesTheStageAndCurlsErrorToTheVGAConsoleAndTheIssueFile` | Each unit's `ExecStopPost` writes the stage, its bound and curl's last error to tty1 and the issue file on one 80-column screen, writes nothing on success, and the preparation's writes nothing over the script's own message | The units' commands run with the console and issue file in a scratch directory |
| `TestRender_NamesTheVGAConsoleAndTheIssueFileAsWhereABuildFailureIsWritten` | `tools.env` names `/dev/tty1` and the issue file, and the cloud-config holds no user, key or password | The rendered cloud-config |
| `TestPlane_RefusesTheBuildNamingTheGatewaysImageMirrorOnceTheGatewayPowersItselfOff` | When the gateway powers off while the builder runs, the plane deletes the builder, refuses with class `gateway-mirror-failed` at least 30 minutes before `BuildDeadline`, the 60 minutes a builder has, and leaves the gateway off | `controlplane/cloudtest` |
| `TestPlane_PowersOnAGatewayFoundOffOnceTheBuilderHasFinished` | A gateway found off once the builder ran and powered itself off is powered on, since its mirror completed | `controlplane/cloudtest` |
| `TestPlane_BuildsANodeInEachOfFsn1Nbg1AndHel1OnOneNetwork` | Calling `NextStep` until it returns none builds a node and a gateway in each location on one network, a builder in `fsn1`, and deletes the builder once its snapshot exists | `controlplane/cloudtest`, a fake of the Hetzner Cloud API |
| `TestPlane_EachCallWaitsOnOneHetznerActionAtMostAndCreatesOneNodeAtMost` | No call waits on more than one Hetzner action or creates more than one node | The same fake |
| `TestPlane_RefusesAnAmbiguousClusterBeforeAnyChange` | Two resources of one role refuse with class `ambiguous-cluster` and change nothing | The same fake |
| `TestPlane_TheInstalledHookReceivesTheClusterWithItsKeysInTheInstallsCall` | The block's `Installed` hook gets the rendered cluster with its secrets in the call that installs it, and a worker rendered from it trusts the control plane's machine CA and joins with its cluster token | The same fake |
| `TestPlane_AnInstalledHookThatFailsRollsTheInstallBack` | A hook that returns an error leaves neither a gateway nor a builder behind, and the network carries neither the enrolment digest nor the issuer bucket | The same fake |
| `TestPlane_ARollbackThatCannotDeleteEveryServerKeepsTheNetworksEnrolmentAndIssuerLabelsBesideTheServersLeft` | A rollback whose delete Hetzner refuses returns that refusal beside the hook's error and leaves both labels on the network beside the servers left | The same fake |
| `TestPlane_AppsOnWorkersKeepsTheControlPlanesTaint` | With `AppsOnWorkers` the control-plane configuration keeps Talos's `NoSchedule` taint, and without it the configuration carries no taint | The configuration the builder embeds |
| `TestPlane_DeleteRemovesEveryResourceItBuilt` | `Delete` leaves nothing that carries the subscription's labels, for a plane in three locations and for one in one location whose only gateway was lost first | The same fake |
| `TestPlane_ANetworkWithoutItsEnrolmentAndIssuerLabelsIsAProblemAndCarriesNoEnrolmentDigest` | A network without `mitstack.dev/issuer-bucket` or `mitstack.dev/enrolment-sha256` reads as a problem naming each, and one without the enrolment digest gives no digest and names the missing label | The same fake |
| `TestPlane_TheFirstCallOfThisReleaseCopiesTheEnrolmentAndIssuerLabelsOfAClusterBuiltEarlierOntoItsNetworkAndOutputsTheSameValues` | A cluster whose gateways alone carry the two labels has them copied onto its network before any gateway is deleted, and its outputs and enrolment digest keep the values the gateways carried | The same fake |
| `TestPlane_CopyIdentityStepCopiesTheEnrolmentAndIssuerLabelsOfAClusterBuiltEarlierOntoItsNetworkAndThenTakesNoStep` | `Plane.CopyIdentityStep` on a cluster an earlier release built copies both labels onto the network when its step runs, and gives no step once the network holds them | The same fake |
| `TestPlane_ASizeOfOneBuildsOneNodeBesideOneGatewayInFsn1AndJudgesNoOtherLocation` | A plane of `Size` 1 builds one node and one gateway, both in `fsn1`, its nodes pull through `10.0.0.2` alone, a present cluster's problems name no other location, and the network records the size 1 | The same fake |
| `TestPlane_ASizeOfThreeBuildsThePlaneAPlaneGivenNoSizeBuilds` | `Size` 3 and a zero `Size` both build a node and a gateway in each of the three locations, and the network records the size 3 | The same fake |
| `TestPlane_RefusesASizeOtherThanOneOrThreeBeforeAnyChange` | A `Size` of 2, 4, 5 or -1 refuses with class `invalid-param`, naming the size asked for, and writes nothing | The same fake |
| `TestPlane_RefusesASizeOtherThanTheOneTheClusterWasSubscribedWithNamingThatSize` | A cluster asked for another size than its network records, or than 3 on a network that records none, refuses with class `control-plane-size-fixed`, naming the size it was subscribed with, and writes nothing | The same fake |
| `TestPlane_RefusesOneServerForAClusterThatHostsThePlatformNamingTheRestoreDrillBeforeAnyChange` | A hosting plane of `Size` 1 refuses with class `restore-drill-missing`, naming OpenBao and the ADR 0125 restore drill, and writes nothing | The same fake |
| `TestPlane_SizeRefusalJudgesASizeFromAStateHoldingOnlyTheSubscriptionsNetworks` | `Plane.SizeRefusal`, given a state that holds only the networks, refuses one server for a three-server cluster with class `control-plane-size-fixed`. It passes the cluster's own size and a cluster with no network yet, and refuses one server for a hosting plane with class `restore-drill-missing` | The same fake |
| `TestPlane_SizeRefusalRefusesAStateHoldingTwoOfTheSubscriptionsNetworksNamingBoth` | `Plane.SizeRefusal`, given a state that holds two networks with the subscription's labels, refuses with class `ambiguous-cluster`, naming both networks, rather than passing as it would for a cluster with no network yet | The same fake |
| `TestPlane_AOneServerClusterWhoseNodeIsLostNamesTheLostNodeAndNoOtherLocation` | A one-server cluster whose node is gone reads that node missing in `fsn1` and no other location | The same fake |
| `TestPlane_TheKitRequiresNeitherBlockKitNorOperatorKit` | The kit's `go.mod` names neither block framework | `go.mod` |
| `TestOperatorModule_RequiresBlockKitAtTheFirstReleaseWhoseLogsRequestCarriesFiltersAndNotTheKitItself` | `operator/go.mod` requires block-kit v0.88.0, the first release whose logs request carries the filters the logs reader reads, and no release of the kit | `operator/go.mod` |
| `TestCI_TestJobVetsAndTestsTheOperatorModule` | The `test` job runs `go vet ./...` and `go test -race ./...` from `operator/` | `.github/workflows/ci.yml` |
| `TestCI_ReleaseTagsTheOperatorModuleAtTheKitsReleaseCommit` | The `release` job tags `operator/$TAG` beside `$TAG` and pushes both in one atomic push, so either both land or neither does | `.github/workflows/ci.yml` |
| `TestCI_TestJobVetsAndTestsTheRobotClusterModule` | The `test` job runs `go vet ./...` and `go test -race ./...` from `operator/robotcluster/` | `.github/workflows/ci.yml` |
| `TestCI_ReleaseTagsTheRobotClusterModuleInTheSamePushAsTheKit` | The `release` job tags `operator/robotcluster/$TAG`, where `$TAG` is the kit's version tag such as `v0.85.0`, and pushes it in the same atomic push as `$TAG` and `operator/$TAG`, so all three land or none does | `.github/workflows/ci.yml` |
| `TestKyvernoBackgroundControllerDockerfile_BuildsTheOfficialReleaseFromItsTagWithEveryPatchAndKyvernosReleaseFlags` | `kyverno-background-controller/Dockerfile` checks out the tag of the Kyverno release whose official image it starts from, applies every patch file in name order, then builds the background controller with Kyverno's release flags. Both the official image and the Go build image are pinned by digest | `kyverno-background-controller/Dockerfile` |
| `TestKyvernoBackgroundControllerPatches_AreNumberedInOrderAndEachNamesTheCommitItCarries` | The patch files are numbered from `0001` with no gap, and each opens with the full SHA and subject of its commit and carries no `Signed-off-by:` line | The patch files |
| `TestKyvernoBackgroundControllerImageScript_TagsTheImageWithItsReleaseAndTheDirectorysCommittedContent` | `scripts/kyverno-background-controller-image.sh tag` prints the Kyverno release and the first 12 hex digits of the directory's committed git tree, so a change to the Dockerfile or to any patch makes a new tag | The repository's own git history |
| `TestKyvernoBackgroundControllerImageScript_BuildPrintsTheBinarysBuildInformationThenScansTheImage` | The script's `build` copies the binary out of the image it built and prints its `go version -m` before it runs the scan of the block-kit release `ci/go.mod` requires, so the build information prints even when the scan refuses the image | `scripts/kyverno-background-controller-image.sh` |
| `TestCI_KyvernoBackgroundControllerImageJobBuildsAndScansTheImageOnEveryEventAndPushesNothing` | The `kyverno-background-controller-image` job runs the script's `build` on every event and holds no registry login or push | `.github/workflows/ci.yml` |
| `TestCI_ReleasePushesTheKyvernoBackgroundControllerImageOnlyWhileItsTagIsMissingOrUnsignedAndPullsItWithNoLogin` | The `release` job needs the image job and looks up the tag the script prints in the package. It builds, scans, pushes and signs the image only while that tag is missing or its signature fails to verify against `KIT_CI_IDENTITY`, the kit's own CI workflow on `main`. It then verifies and pulls the image with no login in the loop that does so for the tools and runner images | `.github/workflows/ci.yml` |
| `TestCI_ComponentsJobJudgesTheAdmissionPoliciesWithTheKyvernoCLIOfTheReleaseTheBackgroundControllerIsBuiltFrom` | The `components` job downloads the Kyverno CLI of the release `kyverno-background-controller/Dockerfile` builds from, checks its sha256, and only then runs `kyverno test components/admission/tests` | `.github/workflows/ci.yml` |
| `TestReadSettings_ListensOnTheAddressItIsGivenOrPort8080` | An operator listens on `LISTEN_ADDR`, or on `:8080` when none is set | A stand-in environment |
| `TestReadSettings_RefusesToStartWithoutTheJWKSURLTheTrustBoundaryReadsItsKeyFrom` | An operator without `MITSTACK_JWKS_URL` refuses to start, saying why | A stand-in environment |
| `TestNewServer_ServesTheMuxOnTheAddressAndBoundsTheTimeToReadARequestsHeaders` | The server bounds the time a client takes to send its headers to 10 seconds | The returned `http.Server` |
| `TestHetznerToken_ReadsTheConnectionsTokenAndRefusesARequestWithoutIt` | A request gives its `secrets.hetzner.api_token`, and one without it refuses with class `missing-hetzner-access` | Two requests |
| `TestAppName_ReadsTheAppTheRequestNamesAndRefusesARequestThatNamesNone` | A request gives its `params.appName`, and one without it refuses with class `missing-param` | Two requests |
| `TestRefuseUnreleasedTools_RefusesOnlyTheToolsImagePlaceholderAnUnreleasedKitCarries` | The `unreleased` placeholder refuses with class `tools-image-unreleased`, and a released image passes | Two image references |
| `TestRefusalDetail_DropsTheRefusedPrefixAValidateAnswerDoesNotCarry` | A refusal, wrapped or not, gives its detail alone, and another error its whole text | Three errors |
| `TestRequestSecrets_ListsEverySecretTheRequestCarriesSoALogLineCanMaskThem` | A request's connection secrets, secret inputs and the block's own secrets are each listed, and a request with none lists none | Two requests |
| `TestControlPlaneSize_ReadsOneOrThreeAndThreeForARequestThatNamesNone` | `params.controlPlaneSize` reads as 1 or 3, and a request that names none reads 3 | Three requests |
| `TestControlPlaneSize_RefusesAnyOtherSizeNamingOneAndThree` | Any other value, such as `2`, `three` or ` 3`, refuses with class `invalid-param`, naming the value and the sizes 1 and 3 | Seven requests |
| `TestControlPlaneSize_RefusesOneServerForAClusterRunningOpenBaoNamingTheRestoreDrill` | A size of 1 beside `hostsPlatform` `true` refuses with class `restore-drill-missing`, naming OpenBao and the ADR 0125 restore drill, and 3 passes | Two requests |
| `TestRefuseUndeclaredSize_RefusesASizeTheBlocksManifestDeclaresNoNodesForNamingTheDeclaredSize` | A size other than the one a block lists a server per location for refuses with class `control-plane-size-undeclared`, saying mitstack waits for each listed server and naming the size to keep | Two sizes |
| `TestNewestReport_IsTheLastReportReceivedAfterSinceAndNilWhenNoneIs` | The report received last after a time is the newest, wherever it sits in the list, and none is nil | Three reports |
| `TestNewestReportNodes_ReadsTheNodesTheNewestReportNamesWithTheirReadiness` | The newest report's nodes are read with whether each is Ready, and an older report's nodes are not read | Two reports |
| `TestNewestReportNodes_TellsAReportNamingNoNodeFromNoReportAndRefusesOneThatIsNotJSON` | A report naming no node reads as an empty list, no report as nil, and a body that is not JSON as an error | Three reads |
| `TestReportedHostedApps_AreTheNamespacesTheClustersNewestReportLabelsWithASubscriptionAndNoneBeforeItReports` | Each namespace the cluster's newest report labels with a subscription is a hosted app of the requesting org, while an empty or missing label, another kind of object and an older report add none. A cluster that sent no report hosts no app, whatever another cluster reports | Two clusters' reports |
| `TestReportedHostedApps_AReportItCannotReadIsAnErrorWithNoTokenInIt` | A platform that cannot answer and a report that is not JSON each answer an error, with no callback token in it | A stand-in platform and one report |
| `TestDial_RefusesARequestWhoseGitHubConnectionCannotBeActedOnBeforeAnyCall` | A missing token or owner, an unusable repository name, a subscription id too long for a topic, and an endpoint outside the allowlist each refuse with its class, and no client is built and no call made | A fake GitHub |
| `TestDial_TakesGitHubsOwnAPIWhenTheRequestNamesNoEndpoint` | A request naming no endpoint reads `https://api.github.com` with its own token | A fake GitHub |
| `TestDialApp_DialsTheRepositoryOfTheAppTheRequestNamesAndRefusesARequestThatNamesNone` | A request's `params.appName` names the repository dialled, and a request without it refuses with class `missing-param` | A fake GitHub |
| `TestRead_ReadsWhetherTheRepositoryExistsAndCarriesTheSubscriptionsMark` | No repository, one without the mark and one with it read as such | A fake GitHub |
| `TestEnsure_CreatesAPrivateRepositoryMarksItBesideGitHubsOwnTopicsAndSeedsBothDirectories` | A missing repository is created private, marked beside the topics GitHub gave it, and seeded with both files, each commit message ending in the line `Mitstack-Subscription: <id>` | A fake GitHub |
| `TestEnsure_SeedsOnlyTheFilesAMarkedRepositoryLacks` | A marked repository is neither created nor marked again, and a file already there is kept | A fake GitHub |
| `TestEnsure_KeepsTheKitsSnykPolicyByteForByteInTheRepository` | A repository with no `.snyk` is given the kit's own byte for byte, one that differs is replaced, and one that holds it is not written again | The kit's `.snyk` and a fake GitHub |
| `TestEnsure_ASnykPolicyGitHubRefusesNamesTheFileAndKeepsTheTokenOutOfTheError` | GitHub's refusal of the write names the file and the repository and carries no token | A fake GitHub |
| `TestEnsure_ACreateGitHubRefusesNamesTheRepositoryAndKeepsTheTokenOutOfTheError` | GitHub's refusal of the create names the repository and carries no token | A fake GitHub |
| `TestRefuseUnmarked_RefusesOnlyARepositoryThatExistsWithoutTheMark` | An unmarked repository refuses with class `repository-not-marked`, naming both topics | A fake GitHub |
| `TestCall_ReadsAtMostItsLimitOfAnAnswer` | A call reads at most 64 KiB of an answer, and a limited call at most its limit | A fake GitHub |

The tests below belong to the robot cluster module under
`operator/robotcluster/`, a Go module nested in the operator module. They run
with `go -C operator/robotcluster test -race ./...`, since the operator
module's `./...` does not reach them either. A Robot server is a dedicated
machine rented from Hetzner, which the cluster adopts as its worker. Robot
holds no labels, so the cluster marks a server as a subscription's by naming
it `mitstack-` and the subscription id.

The robot cluster module's `go.mod` replaces the kit with the repository root
and the operator module with `operator`, both directories of the same checkout.
These tests therefore build against the kit and operator code of their own
commit, and the first test in the table proves it.

| Test | What it proves | Against what |
|---|---|---|
| `TestModule_BuildsAgainstTheKitAndTheOperatorModuleInTheDirectoriesBesideIt` | The test build compiles the kit's `controlplane` package and the operator module from the checkout's `controlplane` and `operator` directories. That is the code a block builds when it requires the kit, the operator module and the robot cluster module at one release | The source paths the test build records for `controlplane.NewRequestReads` and `operator.AppName`. They must be the checkout's `controlplane` and `operator` directories, and they name the module cache when the `replace` lines are missing |
| `TestAdmits_RefusesAServerAnotherSubscriptionNamedAndOneMissingCancelledOrOutsideTheClusterLocations` | A server is admitted when it carries this subscription's name, no name, or a name that does not start with `mitstack-`. One carrying another subscription's name refuses with class `server-taken`, a cancelled one with `server-cancelled`, one outside `fsn1`, `nbg1` and `hel1` with `location-unsupported`, and a missing one with `server-not-found`. Nothing is written to Robot | `robottest`, block-kit's fake of the Robot API, holding six servers |
| `TestWaitOutRobotLimit_AnswersRobotsRequestLimitAsAWaitAndPassesAnyOtherErrorOn` | Robot's answer that its hourly request limit is reached, wrapped or not, becomes block-kit's `handler.Waiting`, so mitstack calls again later instead of failing the call. Any other error, and no error, come back as they went in | A wrapped limit error, a connection error and no error |
| `TestHoldsWorkerRules_ReadsAFirewallAsHeldOnlyWhileActiveWithEveryRuleTheClusterGivesIt` | A server's firewall counts as holding the worker's rules only while Robot reads it `active` and it holds each rule the cluster gives the worker, with the same source address. A rule beside them is allowed | The firewall as written, one with an extra rule, one Robot is still applying, one missing a rule, and one admitting another address |
| `TestNew_PanicsOnAConfigWithoutItsBlockItsBoundaryOrItsWorkerInstall` | `robotcluster.New` panics on a `Config` missing the block id, the boundary that separates the parts of a Cloud server's start-up data, or the function that installs the worker | A full `Config` and three each missing one field |
| `TestRobotName_KeepsTheWholeSubscriptionIdSoNoOtherSubscriptionsNameMatches` | The Robot name is `mitstack-` and the whole subscription id, and two ids differing in one character name two servers | Two ids |
| `TestPlanReplacements_NamesOnlyTheNodesAndCloudWorkersTheRequestNamesThatTheClusterRuns` | Of the nodes and Cloud workers a request asks to replace, only those the cluster runs are named, and a request without a Hetzner token names none | `controlplane/cloudtest`, the kit's fake of the Hetzner Cloud API |
| `TestPlanReplacements_RefusesAControlPlaneSizeTheBlockDeclaresNoServersForNamingTheSizeItKeeps` | With `DeclaredSize` 3, an upgrade asking for 1 refuses with class `control-plane-size-undeclared`, 2 with `invalid-param` and 1 beside `hostsPlatform` with `restore-drill-missing`, while 3 and no size pass | `controlplane/cloudtest` |
| `TestEnsure_RefusesAControlPlaneSizeTheBlockDeclaresNoServersForBeforeAnyChange` | With `DeclaredSize` 3, a subscribe asking for 1 refuses with class `control-plane-size-undeclared` before the Robot login, and writes nothing to Hetzner Cloud | `controlplane/cloudtest` |
| `TestPlanReplacements_TakesOneOrThreeServersForABlockThatDeclaresNoSize` | With `DeclaredSize` left zero, an upgrade asking for 1 or 3 passes | The same fake |
| `TestPlanReplacements_RefusesAControlPlaneSizeOtherThanTheOneTheRunningClusterWasSubscribedWith` | An upgrade of a cluster whose network records 3 servers refuses a request for 1 with class `control-plane-size-fixed`, naming the 3 it keeps, while a request for 3 passes. Neither dry run writes to Hetzner Cloud | The same fake, holding the cluster's network |
| `TestPlanReplacements_ReturnsAFailedNetworkReadRatherThanPassingTheSize` | When the cluster's network cannot be read, the upgrade's dry run returns that failure rather than passing the size it could not judge | The same fake, its network list failing |
| `TestPlaneFor_RunsTheSizeTheRequestNamesAndThreeForARequestThatNamesNone` | `PlaneFor` gives a request naming 1 a plane in `fsn1` alone, and one naming no size a plane in all three locations | A request alone |
| `TestConfig_RunnersPutsTheRunnerServicesInTheReleaseTheClusterRollsOutAndAConfigWithoutRunnersPutsNone` | A cloud-only cluster whose `Config.Runners` names the runner inputs holds the AutoscalingRunnerSet, the CronJob `mitstack-runner-lease` and the Secret `mitstack-runner-token` in its cluster repository, and one with no `Config.Runners` holds none of them | `robotclustertest`, the module's fakes of Hetzner Cloud, Robot, GitHub and Argo CD |
| `TestConfig_RunnersThatFailsRefusesTheUpgradeBeforeAnyChangeAndTheObserveReadsUnknownNamingWhy` | Once `Config.Runners` returns an error, an upgrade of a running cluster refuses with it and writes nothing to Hetzner Cloud, and the observe reads unknown naming the error | The same fakes |
| `TestObserve_AClusterTheNextSubscribeWouldRefuseReadsTheRefusalAheadOfItsLoadBalancerDrift` | A dedicated-server cluster has a pool of two whose inputs are then all left out, or is raised to a pool after losing its worker image. Its observe opens with the refusal the next subscribe gives, `cloud-pool-drain-missing` or `worker-image-missing`, and still names the load balancer's drift, and the subscribe refuses with that class | The same fakes and a fake Robot server |
| `TestDelete_ACloudOnlyClusterWhoseRunnersCannotBeNamedIsDeletedAndReadsAbsent` | An unsubscribe deletes every Cloud resource of a cluster whose `Config.Runners` returns an error, and the cluster then reads absent | The same fakes |
| `TestObserve_ReadsTheClusterRepositorysStateAndSaysWhy` | A request that names no app or has no token reads unknown with the reason and no call, and a missing, unmarked or marked repository reads as such | A fake GitHub |
| `TestRepositoryObserver_AMarkedRepositoryItsCheckFaultsReadsAbsentNamingEachProblem` | A marked repository the operator's own check faults reads absent, naming each problem | A fake GitHub |
| `TestSeedObserver_ReadsTheSeedPresentWhileTheMarkedRepositoryHoldsIt` | The seed reads present only while the marked repository holds `cluster/README.md` | A fake GitHub |
| `TestCluster_RendersTheRecordedComponentsMirrorAndBuilderApartFromTheNodeReport` | A default cluster's components, mirror list and builder user data match their recording | `controlplane/testdata/default-cluster.golden` |
| `TestCloudOnlyCluster_HasEveryComponentApplicationSyncedWithItsObjectsAppliedAtTheRootApplicationsHTTPSAddress` | A cluster without hosting writes each component's Application at the HTTPS address its root `cluster` Application reads, and Argo CD reports each one synced with its objects applied | The fake Argo CD, given the root Application the builder's configuration carries, which applies nothing an Application reads at any other address |
| `TestCloudOnlyCluster_UpgradeMovesEveryComponentApplicationAtTheSSHAddressToTheRootApplicationsAddressInOneCommit` | With the repository holding each component's Application at the SSH address, where none syncs, the next subscribe moves them all to the root Application's address in one commit, and each then syncs | The same |
| `TestRenderingOf_HashesTwoReleasesThatDifferOnlyInTheirAddressToTwoRenderings` | Two releases that differ only in `RepoURL` each get a rendering of their own, the set of files the cluster lands in its repository, holding that release's files | Two releases of the hosting policies, one at the HTTPS address and one at the SSH address, rendered by `Cluster.RenderingOf` |
| `TestValidate_RendersTheReleaseOnceAndHashesItOnceInOneRequest` | A validate, and a subscribe that changes nothing, each render the release once and hash it once for its rendering, and two validates in two calls render it twice | `robotclustertest`, a settled cluster on a dedicated server, with each call in a `reqcache` store of its own |
| `TestReleaseOf_RendersAgainForAnyChangeOfWhatItRendersFromWithinOneRequest` | Within one call the same plane, state, hosting and repository, or an equal copy of them, render once, as does a plane holding other functions. A server's status, the platform address, the gateway CA changed in place behind the same pointer, hosting or the repository each render again, as does a context with no `reqcache` store | The same settled cluster's plane and state |
| `TestReleaseFor_RendersWithNoCallToTheCloudOrToAnyFunctionOfThePlane` | A plane holding no Cloud API renders its release, hosting or not, and calls none of the plane's functions, so the hash a call holds a release under can leave both out | The same settled cluster's plane and state, each function recording a call |
| `TestPlane_LeavesOneWorkerImageLabelledForTheSubscriptionAndNoWorkerBuilder` | An install leaves one available snapshot with the role `worker-image` and deletes its worker builder | `controlplane/cloudtest` |
| `TestPlane_TheWorkerImageHoldsNoneOfTheClustersCAKeysAndItsUserDataFitsHetznersLimit` | The worker builder's configuration holds none of the control plane's CA or service-account keys, and its user data, whose size the test logs, fits in 32,768 bytes | The same fake and the control plane's rendered configuration |
| `TestPlane_EveryNodeAnInstallBuildsNamesTheReleaseOfTheToolsImage` | The control plane's and the worker image's configurations each carry one `KubeNodeConfig` whose `mitstack.dev/machine-config` annotation names the tools image's digest | The same fake and a recorded tools image |
| `TestPlane_TheWorkerBuilderJoinsTheNetworkAtItsFixedAddressAndBuildsOnlyOnceTheGatewayRuns` | The worker builder runs its build at `10.0.0.252`, with the gateway running | The same fake |
| `TestPlane_DeleteDeletesTheWorkerImage` | `Delete` removes the worker image | The same fake |
| `TestPlane_TheWorkerBuilderGoesWithAClusterBuildThatFails` | A cluster whose build failed loses its worker builder on the next call | The same fake |
| `TestNewCA_RefusesACertificateForAnyOtherAddressOrAHostNameUnderCriticalNameConstraints` | The gateway CA's name constraints are critical, and a certificate it signs for another address or for a host name fails verification | Go's verifier |
| `TestPlane_BuildsAGatewayInEachLocationAtItsOwnAddressUnderOneCA` | An install builds a gateway in each of `fsn1`, `nbg1` and `hel1` at its fixed address, each with a certificate for its address alone under the one CA the `Installed` hook receives | The same fake |
| `TestPlane_NoUserDataOrManifestHoldsTheGatewayCAKey` | No server's user data and no manifest of the component set holds the gateway CA's key | The same fake |
| `TestPlane_MovesTheDefaultRouteOffAGatewayThatStoppedServing` | A routed gateway that is off, or that a node report reads failing, loses the default route to a gateway that serves | The same fake and a stand-in for the node report |
| `TestPlane_AddsTheDefaultRouteOnTheNextCallWhenItsAddFailsAfterItsDelete` | A move whose add fails after its delete fails that call, naming the missing route, and the next call adds it first | The same fake |
| `TestPlane_PowersAStoppedGatewayBackOnOnceAnOutageAndReadsItUnhealthyWhenItStaysDown` | A stopped gateway is powered on once with an event naming why it was off, and one that stops again before a report reads it serving stays off and reads unhealthy | The same fake and a stand-in for the node report |
| `TestPlane_UpgradeReplacesOneLocationsGatewayAtATimeAtItsAddressAndNoNodeAndServesTheReleaseOnlyOnceEachIsReplaced` | An upgrade replaces each gateway built from an earlier list, one location at a time, at the same address, with the route never on a missing gateway and no node replaced, and `GatewaysServeRelease` holds only once every location's gateway is built from this release's list and running, and no deletion event names an outage | The same fake and a stand-in for the node report |
| `TestPlane_GatewaysAwaitTheReleaseWhileAGatewayOfAnEarlierListStandsAndServeItOnlyOnceEveryLocationsGatewayOfItsListServes` | `GatewaysAwaitRelease` reads true while one location's gateway carries an earlier list, and for a cluster with no network or built with one gateway. It reads false once every gateway is of this release's list, with one failing its probe or one location's gateway lost, and `GatewaysServeRelease` holds only when each serves | The same fake and a stand-in for the node report |
| `TestPlane_AnUpgradeWhoseReplacementsServeOnlyInTheLastReportBeforeTheirDeadlineEndsWithinGatewayUpgradeBound` | An upgrade whose every replacement a report first reads serving in the last interval before its deadline replaces all three gateways within `GatewayUpgradeBound` | The same fake |
| `TestCluster_RunsTheNodeReportAndTheOutsideProbeOnceEveryReportInterval` | The cluster's node report and outside probe CronJobs both run every `report.Interval`, the interval `GatewayUpgradeBound` counts in | The rendered component set |
| `TestPlane_UpgradeWaitsOnAReplacementNoReportReadsServingAndNeitherReplacesTheNextNorServesTheRelease` | A replacement no report reads serving holds the upgrade, `GatewaysServeRelease` never holds meanwhile, and `Problems` names it with the newest report's reading | The same fake and a stand-in for the node report |
| `TestPlane_NamesAReplacementRunningPastItsDeadlineUnhealthyAndKeepsWaitingWithoutDeletingAGateway` | A replacement past its 77-minute deadline is named with the deadline in the step's wait and as `CauseGatewayOverdue` in `Unhealthy`, no gateway is deleted before a node report from after its replacement began, and once read serving it keeps its place while the upgrade moves on | The same fake and a stand-in for the node report |
| `TestPlane_NamesNoDeadlineForAReplacementThatHasNotReachedIt` | A replacement before its deadline is waited on with no deadline named and reads no cause | The same fake and a stand-in for the node report |
| `TestPlane_ReplacesAFailedGatewayOfThisReleasesListAtItsAddressFromTheSameListOnceAFreshReportReadsTheOthersServing` | A gateway of this release's list running past its deadline without serving, or down after its one power-on, loses the route, is deleted on readings from after its replacement began, and its successor at the same address carries the same list and the failed gateway's id | The same fake, the node report stand-in and `internal/redundanttest` |
| `TestPlane_AnUpgradeReplacesItsReplacementPastItsDeadlineWithoutServingFromTheSameListAndMovesOn` | An upgrade's replacement in `fsn1` that never serves is replaced from the same list after its deadline, and the upgrade then replaces `nbg1` and `hel1` | The same |
| `TestPlane_AnUpgradeOfAPlaneInOneLocationDeletesItsOnlyGatewayNamingTheOutageAndEndsOnceItsSuccessorServesAtTheSameAddressFromThisReleasesList` | An upgrade of a plane in one location deletes its only gateway with an event naming the outage and its bound, and its successor serves at the same address from this release's list with the images the cluster runs | The same fake and a stand-in for the node report |
| `TestPlane_AnUpgradeOfAPlaneInOneLocationWhoseGatewayHetznerDeletedAfterItBeganBuildsOneSuccessorAndTakesItsMarkOff` | A gateway Hetzner deleted during the upgrade gets one successor, and the upgrade's mark leaves the network | The same |
| `TestPlane_ReplacesTheFailedOnlyGatewayOfAPlaneInOneLocationOnceNamingTheOutageAndLeavesASuccessorThatFailsTooUnhealthy` | A plane in one location replaces its failed only gateway once, naming the outage, and a successor that fails too stays and reads `CauseGatewayFailedAgain` | The same |
| `TestPlane_JudgesTheOnlyGatewayOfAPlaneInOneLocationFailedOnlyOnTwoConsecutiveReadingsNotServing` | A plane in one location deletes no gateway on its first report not serving, nor on one that follows a report serving, and deletes it on the second report in a row not serving | The same fake and a stand-in for the node report |
| `TestPlane_APlaneInOneLocationKeepsItsOnlyGatewayWhenTheOnlyReportNotServingWasReceivedInTheSecondItWasFirstRead` | A report received earlier in the second the plane first read the gateway not serving never counts as the second reading, since the plane records that time rounded up to a second | The same fake and a stand-in for the node report |
| `TestPlane_UnhealthyNamesTheReplacementOfTheOnlyGatewayOfAPlaneInOneLocationAsAShortOutageAndNoOtherGateway` | Each detail `Unhealthy` gives for a failed only gateway, before and after its replacement began, names a short outage and no other gateway | The same fake and a stand-in for the node report |
| `TestPlane_UnhealthySaysAPlaneInThreeLocationsReplacesAFailedGatewayOnceTheOtherGatewaysServe` | Each detail `Unhealthy` gives for a failed gateway of a plane in three locations says it waits for the other gateways and names no outage | The same fake and a stand-in for the node report |
| `TestPlane_APlaneInThreeLocationsDeletesAFailedGatewayOnTheReportAfterItsFirstReadingNotServing` | A plane in three locations deletes a failed gateway on the report after the first one that reads it not serving, the report the guard reads the others by | The same fake and a stand-in for the node report |
| `TestPlane_KeepsTheFailedOnlyGatewayOfAPlaneInOneLocationAndRefusesBeforeAnyDeletionWhileItCouldBuildNoSuccessor` | A plane in one location keeps its failed only gateway and refuses before any deletion, with class `gateway-images-unread` while no report lists the images its successor keeps, and with class `gateway-labels-lost` while neither the network nor the gateway holds the enrolment and issuer labels | The same |
| `TestPlane_ReplacesNoFailedGatewayWhileASecondGatewayDoesNotServeAndNamesIt` | With a second gateway read not serving, or not read at all, no gateway is deleted, and the events carry the guard's refusal naming that gateway | The same |
| `TestPlane_DeletesNoGatewayAndMovesNoRouteWhileNoNodeReportReadsTheGatewaysPastTheirDeadline` | With no node report at all, or a block that reads none, gateways past their deadline are not deleted, the route stays where it is, and the events carry the guard's refusal naming each gateway it cannot read | The same |
| `TestPlane_LeavesASuccessorThatFailsFromTheSameListInPlaceAndReadsUnhealthyNamingBothGateways` | A successor that fails as the gateway it replaced did stays, and `Unhealthy` reads `CauseGatewayFailedAgain` naming both | The same |
| `TestPlane_KeepsAGatewayAReportReadsServingJustAfterItsDeadlineAndEndsItsReplacement` | A gateway read serving after its replacement began is not deleted, and its replacement label goes | The same |
| `TestPlane_DeletesAFailedGatewayOnTheCallAfterHetznerRefusedItsDeleteWithNoSecondRouteMove` | A delete Hetzner refuses fails that call naming the gateway, and the next call deletes it with the route left where it is | The same |
| `TestPlane_ReadsAFailedGatewayUnhealthyNamingItAndTheReplacementUnderWay` | A failed gateway reads `CauseGatewayOverdue` or `CauseGatewayDown`, each naming the plane's replacement, with a detail naming the gateway and when its replacement began | The same |
| `TestPlane_LeavesAGatewayOfAnEarlierListDownAfterItsPowerOnToAnUpgradeAndNamesThatRemedy` | A gateway of an earlier list down after its power-on is not replaced, and reads `CauseEarlierGatewayDown`, whose remedy is an upgrade | The same |
| `TestPlane_UpgradeWaitsOnAReplacementNoReportNamesAndNamesTheReportThatMissedIt` | A replacement no report names holds the upgrade as one read failing does, and `Problems` names the report that missed it | The same fake and a stand-in for the node report |
| `TestPlane_UpgradeDeletesNoGatewayWhileASecondEarlierListGatewayDoesNotServeAndNamesIt` | With a second gateway read not serving, or not read at all, the upgrade deletes nothing, and its event carries the guard's refusal naming that gateway | The same fake, the node report stand-in and `internal/redundanttest` |
| `TestPlane_UpgradeReplacesTheEarlierListGatewayThatDoesNotServeBeforeAnyThatServes` | A gateway that never served, in `fsn1` or in `hel1`, read failing or never read at all, is the first replaced, and its deletion event names each other gateway read serving | The same |
| `TestPlane_UpgradeDeletesAGatewayOnlyOnReadingsReceivedAfterItsReplacementBegan` | Each deletion names when its replacement began and rests only on readings from after it, each naming the node report it came from, received after that | The same |
| `TestPlane_UpgradeBeginsAGatewaysReplacementAgainWhenAnEarlierOneBeganForAnotherList` | A replacement label left by an upgrade to another list counts for nothing, so each deletion is judged since this upgrade began | The same |
| `TestPlane_MovesTheDefaultRouteOnlyToAGatewayAReportReadsServing` | The route leaves a failing gateway for one a report reads serving, passing over one no report names | The same fake and the node report stand-in |
| `TestPlane_AnUpgradesReplacementsMirrorAnImageOfTheReleaseBeforeThatARunningPodNamesAndOneACronJobsTemplateNames` | Each upgrade replacement mirrors the release's list and both images the newest report names, and its list label stays the release list's digest | The same fake and a stand-in for the node report |
| `TestPlane_ALostGatewaysRebuildLeavesOutAnImageNoPodAndNoTemplateNamesAnyMore` | A rebuild mirrors only what the newest report names, and a running gateway keeps what it was built with | The same |
| `TestPlane_ALostGatewaysRebuildKeepsTheImagesAnUpgradesReplacementKeeps` | A rebuild and an upgrade's replacement read the same report into the same mirror list | The same |
| `TestPlane_CreatesNoGatewayWhileTheNewestNodeReportPredatesTheLocationsLossAndNamesItsReceivedAt` | A location that lost its gateway gets none while the newest report predates the loss, `Problems` names that report's time, and the label recording the loss goes once the gateway is back | The same |
| `TestPlane_CreatesNoGatewayFromANodeReportReceivedInTheSecondBeforeTheLossWasSeen` | A report from half a second before the plane saw the loss counts as before it, since the record rounds up | The same |
| `TestPlane_CreatesNoGatewayOnceNodesRunWhileTheClusterHasSentNoNodeReport` | With nodes running and no report, a lost gateway is not rebuilt, and `Problems` says no report came | The same |
| `TestPlane_LeavesOutAnUnresolvedTagAndAnImageOnARegistryTheNodesReachDirectlyAndNamesEachBesideWhatItKeeps` | A tag with no digest and an image outside the mirrored registries stay out, a short name is mirrored under its Docker Hub name, and the event names each image kept and each left out with why | The same |
| `TestPlane_APlaneInOneLocationThatLostItsGatewayBuildsItsSuccessorKeepingTheImagesOfTheNewestNodeReportReceivedBeforeTheLossAndSettles` | A plane in one location that lost its only gateway rebuilds it from the newest report, though that report came before the loss, names that report in its event, and then settles with no write and no problem | The same fake and a stand-in for the node report |
| `TestPlane_APlaneInOneLocationThatLostItsGatewayRefusesWithGatewayImagesUnreadWhileNoNodeReportListsItsImagesAndCreatesNoGateway` | With no report, or a newest report listing no images, the lost gateway refuses with class `gateway-images-unread` and no server is created | The same |
| `TestPlane_APlaneInOneLocationThatLostItsGatewayBeforeItsNetworkHeldTheEnrolmentAndIssuerLabelsRefusesAndSaysToSubscribeAgain` | A plane in one location whose network never received the two labels refuses with class `gateway-labels-lost` and says to subscribe again | The same |
| `TestPlane_AnUpgradeReplacesNoGatewayWhileTheNewestNodeReportListsNoImages` | An upgrade whose newest report has no `images` refuses with class `gateway-images-unread` and makes no write, in one location and in three | The same |
| `TestPlane_AGatewayKeeping300ImagesStaysInsideHetznersUserDataLimit` | A gateway keeping 300 images fits in 32,768 bytes, on a default cluster and one that hosts the platform, and the test logs that size and the install's first gateway's | The same |
| `TestPlane_EveryServerOfAnInstallKeepsTheUserDataReserveWithTheLongestProofScriptUnderEachOptionOfThePlane` | Every server an install creates keeps 1,024 of Hetzner's 32,768 bytes free, on a cluster and on one that hosts the platform, with apps on the control plane and on workers. The plane's proof script is `report.ProofScriptLimit` bytes of random printable text and its signer list is the longest the kit takes. The cluster's keys come from the seed `heldKeySeed` beside the test, and every other value the install mints from `heldDrawSeed`, so the builder logs the same size on every run and every server the same size on every run of one test process, as [the README's section on the builder's user data](../README.md#what-fits-in-the-builders-user-data) explains | The same |
| `TestPlane_AnUpgradeWithNoGatewayToReplaceChangesNothingThoughNoReportNamesAGateway` | An upgrade of a cluster whose gateways all carry the current list makes no write and reads no problem, though no report names a gateway | The same fake |
| `TestPlane_APinBumpReplacesNoGatewayWithoutAnUpgrade` | Gateways built from an earlier list stay without `Upgrading`, in one location and in three | The same fake |
| `TestPlane_KeepsAClusterBuiltWithOneGatewayAndReadsItUnhealthyWithItsRemedy` | A cluster with one unlabelled gateway keeps it, and `Unhealthy` names the rebuild | The same fake |
| `TestPlane_AConfirmedUpgradeReplacesTheNamedNodeFromTheKeptSnapshotOnceItsEtcdMemberAndNodeObjectAreGone` | An upgrade naming `fsn1` powers that node off, writes its removal, takes the file out, deletes the server only once its etcd member and Node object are gone, and builds the successor from the cluster's snapshot under the same name on the same network, with the other two nodes kept. [The README's section on replacing a control-plane node](../README.md#how-a-control-plane-node-is-replaced) gives the steps, the refusal classes and the label on the network that records a replacement, which the rows below call its record | The same fake, with `testutil.Cluster` as the cluster repository and the Argo CD that applies the removal the plane wrote, and a stand-in for the node report's etcd members, Node objects, OpenBao members and each applied object's health, which reads the cluster as it stood when the report was received |
| `TestPlane_RefusesANodeReplacementThroughTheRedundancyGuardNamingTheMemberThatDoesNotServe` | With another etcd member read unhealthy, or the OpenBao member on another node read sealed, the replacement refuses with `redundancy-below-minimum` naming that member, the node keeps running, and no later call carries the replacement on once every member serves | The same, with `internal/redundanttest` |
| `TestPlane_AReplacementStoppedAfterItsNodePoweredOffResumesAtTheMemberRemovalOnACallThatNamesNoNode` | A plane built anew after the power-off, on a call that names no node, carries on at the member removal, with one power-off and one beginning in the events | The same |
| `TestPlane_DeletesAFinishedRemovalJobBeforeItAppliesOne` | A removal Job that removed the etcd member and then failed is pruned before its removal is written again, with one event saying the Job failed and no power-on, and an earlier replacement's removal is taken out before another node's is written, so no removal is written while a Job of its name stands | The same |
| `TestPlane_RefusesANodeReplacementWhileItsNodeRunsWhenTheNodeReportCarriesNoHealthOfWhatArgoCDApplied` | A report that carries no objects of the Application `cluster`, or lists them with no `health`, refuses the replacement with the class `node-replacement-unjudged`, since no report could show a removal Job that failed. The refusal names that Application, the node keeps running, and nothing is committed | The same |
| `TestPlane_NamesARemovalJobWhoseHealthNoNodeReportCarriesAndActsOnItsFailureOnceAReportDoes` | With the removal written and its Job failed, a report without those objects or their `health` changes nothing and `Problems` names the Job that cannot be read. Once a report carries the health again, the call refuses with `node-removal-failed` and the node runs again, since the failed Job left the etcd member | The same |
| `TestPlane_PowersTheNodeBackOnAndWithdrawsWhenItsRemovalJobFailedAndLeftItsEtcdMember` | A removal Job that failed with the etcd member still listed has its file taken out, the node powered back on and the replacement refused with `node-removal-failed` and Argo CD's message of the Job, and a later upgrade that names the node again replaces it | The same |
| `TestPlane_RefusesToCarryAReplacementOnWhenALaterCallPassesNoRepositoryNoReportReadOrNoGuard` | With the node off, a later call that passes no `Removals`, no `ReadReport` or no `Guard` refuses with `node-removal-unwritable` for the first and `node-replacement-unjudged` for the other two, as the upgrade's own call does, commits nothing and keeps the record | The same |
| `TestPlane_AReplacedNodeTakesTheListsNextTypeWhenItsLocationCannotOrderTheFirstAndTheEventNamesIt` | With `cx23` sold out in `fsn1` the successor is a `cpx22`, and one event names both types and the location | The same |
| `TestPlane_RefusesANodeReplacementBeforeAnyChangeToTheNode` | A location that can order no successor, at the upgrade's call or after it, a location the cluster runs no node in, and a plane with no `Removals`, no `ReadReport` or no `Guard` each refuse with their class, with the node unchanged, nothing committed and no record left on the network | The same |
| `TestPlane_PowersTheNodeBackOnAndWithdrawsWhenASecondMemberStopsServingBeforeItsMemberIsRemoved` | With the node off and no removal written yet, a second etcd member that stops serving refuses the replacement naming that member, on a report received since the node was found off and never on the one that allowed the power-off, and the node runs again with no record left on the network | The same |
| `TestPlane_TakesAHeldRemovalOutBeforeItCreatesASuccessorForANodeWhoseServerWentMeanwhile` | When the old server is deleted behind the plane's back while the repository holds its removal, the file is taken out before a successor of the same name is created | The same |
| `TestPlane_NamesAReplacementUnderWayInItsProblemsUntilANodeReportReadsItsSuccessorServing` | `Problems` names the node that is powered off, then the successor no report reads serving, and the replacement's record stays until a report received since the successor's creation reads it serving | The same, with a successor that takes longer than two report intervals to join |
| `TestPlane_KeepsAReplacementUnderWayUntilANodeReportReadsItsSuccessorAndEveryNodeOnTheReleasesMachineConfiguration` | With `RollsOutMachineConfig` set, a successor read serving on an earlier release keeps the replacement's record, `Problems` names it behind, and `RolloutBlockers` leaves it out, until a report reads every node on the release | The same fake and a stand-in for the node report |
| `TestPlane_ReplacesTheNodesAnUpgradeNamesOneAtATimeAndNoneOnACallThatIsNoUpgrade` | An upgrade naming `fsn1` and `nbg1` never leaves more than one location without a running node that holds an etcd member, `hel1`'s node stays, and a call that is no upgrade replaces none | The same |
| `TestPlane_AnUpgradeNamingTheNodeInFsn1WhileANewGatewayListIsDueReplacesEveryGatewayAndThenTheNodeWithNoSecondUpgrade` | One upgrade naming `fsn1` while the gateways carry an earlier list records the node on its own call, replaces the three gateways, and only then begins the node's replacement, which ends with the node replaced and `Problems` empty. Until the gateways are replaced, `Problems` says the node's replacement begins once they are | The same, with the gateways relabelled to an earlier list |
| `TestPlane_AnUpgradeNamingANodeWhileAnEarlierStepIsDueRecordsItOnItsOwnCallAndReplacesItOnceThatStepIsDone` | With the firewall or the ingress load balancer gone, the upgrade's own call records `fsn1` and leaves that step to the next call, and the node is replaced once the step is done | The same |
| `TestPlane_NamesARecordedReplacementsOwnNextStepWhileALoadBalancerStepIsDue` | With the ingress load balancer gone, once the upgrade's call recorded `fsn1`, `Problems` says the replacement's next step is to begin replacing that node | The same |
| `TestPlane_RefusesAnUpgradeNamingANodeItCannotReplaceBeforeAnyFirewallLoadBalancerOrGatewayChange` | An upgrade naming a location with no node, or a node whose location can order none of its `ServerTypes`, refuses with `node-replacement-unknown` or `server-unavailable` while the firewall, the ingress load balancer or the gateways have a step due, and makes no write | The same |
| `TestPlane_AnUpgradeNamingTwoLocationsWhileANewGatewayListIsDueRecordsBothInItsOneWriteAndReplacesThemOneAtATime` | An upgrade naming `fsn1` and `nbg1` while the gateways carry an earlier list writes the gateways' mark and both records in its one write, and never leaves more than one location without a running node that holds an etcd member | The same |
| `TestPlane_KeepsAnUpgradesRecordThroughAGatewayStepThatFailsPartWayAndCarriesTheGatewaysAndThenTheNodeOn` | A gateway step that deletes the default route and then fails to add it again leaves the gateways' mark and the node's record on the network, and the later calls replace the gateways and then the node | The same |
| `TestPlane_ALaterCallRecordsNoNodeAnewAndCarriesTheUpgradesRecordOn` | A second upgrade naming `fsn1` leaves the first upgrade's record of it as it stands, a call that is no upgrade naming `nbg1` records nothing, and each of those two calls carries `fsn1`'s replacement on | The same |
| `TestHetznerAdapter_PowersAServerOffAndFailsWhenHetznerRefusesTheAction` | `PowerOffServer` posts the server's `poweroff` action and waits for it, and a server Hetzner refuses fails naming that server | A local HTTP server playing Hetzner's Cloud API |
| `TestBuilder_TheOutsideProbeReadsEachGatewaysMirrorUnderTheGatewayCAAndTheReportATLSConnectionToLetsEncrypt` | The builder's outside probe names each gateway's address, trusts the install's gateway CA by its certificate alone, and the report opens its egress connection to Let's Encrypt's ACME directory | The configuration the builder embeds |
| `TestBuilder_EveryManifestTheNodeAppliesDecodesToTheSameObjectsOnceTalosTrimsEachOfItsDocuments` | Each manifest a control-plane node applies, inline or served, gives the same objects when each document is trimmed of the blank space around it as when it is not, for the default set, the hosting set and a cluster whose logs go to a receiver | `testutil.TalosObjects`, which decodes a manifest the way `SetYAML` does in Talos v1.14.4 |
| `TestHosting_InstallsEveryNodeWithTheBuilderFetchingTheHostingSetFromTheServingServer` | A hosting install creates a node in each location, with the serving server at `10.0.0.251` serving to the builder alone and the builder pinning its key, and deletes the serving server after the build | The same fake |
| `TestHosting_TheBuildersUserDataStaysWithinHetznersLimitAndHoldsNoHostingManifest` | With a 4096-bit Sealed Secrets key the builder's user data, whose size the test logs, fits in 32,768 bytes and carries none of the hosting set's inline manifests | The same fake |
| `TestHosting_TheServingServerGoesWithABuildThatFails` | A build past its deadline takes the serving server with the builder | The same fake |
| `TestBuildImage_HandsImagerTheConfigurationWithTheHostingSetTheServingServerServed` | The build script fetches the hosting set from the real serving program over pinned TLS, imager gets it appended to the configuration, and the served file is gone | `serve/scripts/serve.py` on a local port, and fake build commands |
| `TestBuildImage_AServerThatFailsThePinGetsNoBuildAndTheConfigurationIsRemoved` | A server whose key fails the pin gets no build, and the script removes the configuration | The same |
| `TestBuildImage_HandsImagerEachSystemExtensionImageItIsGivenAfterThePositionalArguments` | `build-image.sh` takes its fixed arguments first, from the imager image to the gateway CA and the optional hosting set, as its `Usage:` line lists them. Each `--system-extension-image` flag given after them reaches imager with its image | Fake build commands |
| `TestBuildImage_RefusesAnExtensionFlagWithNoImageBeforeRouting` | A trailing `--system-extension-image` with no image fails, naming the flag, before the script's routing step, which sends the builder's traffic through the gateway | The same |
| `TestClusterTokens_EnrolOnAClusterThatReadsItsRepositoryWithADeployKeyWritesNoRepositoryCredential` | With `REPOSITORY_CREDENTIAL=deploy-key` the enrolment writes `mitstack-report-token` and `argocd-notifications-secret` alone, and `renew` refuses | Fake kubectl and a local HTTPS server playing the platform |
| `TestClusterTokens_EnrolStoresTheRepositoryTokenForTheAddressItIsGiven` | With `REPOSITORY_CREDENTIAL=platform-token` the enrolment stores the platform's repository token in `cluster-repository` in `argocd` for the address in `REPO_URL`, exactly as given | Fake kubectl and a local HTTPS server playing the platform |
| `TestClusterTokens_EnrolGivesArgoCDsWebhookThePlatformAndTheNotificationToken` | With either credential the enrolment writes the platform's URL as `platform-url` and the answer's `notificationToken` as `platform-token` in `argocd-notifications-secret` | The same |
| `TestArgoCD_NotifiesThePlatformTheEnrolmentNamesWithItsTokenOfEveryApplicationsOutcome` | `argocd-notifications-cm` posts to `$platform-url/v1/gitops-notifications` with `Bearer $platform-token`, on three triggers every Application subscribes to | The served `components/argocd/argocd.yaml` |
| `TestArgoCD_TheWebhookPostsTheRevisionTheOperationSyncedElseTheComparedOne` | The webhook's body, run with stand-ins for its two template functions, is JSON with the eight fields, the operation's synced revision first and the compared one when there is no operation | The same |
| `TestClusterTokens_EnrolRefusesAnAnswerMissingATokenBeforeWritingAnySecret` | A 200 answer missing the report, repository or notification token fails the enrolment before it writes any Secret | Fake kubectl and a local HTTPS server playing the platform |
| `TestClusterTokens_EnrolFailsASpentTokenWhoseNotificationsSecretIsMissing` | A spent enrolment token with no `argocd-notifications-secret` fails the Job on either credential | The same |
| `TestClusterTokens_EnrolAsksWhetherItMayCreateAndPatchEachSecretBeforeItSpendsTheToken` | On either credential the enrolment asks one access review for `create` and one for `patch` on each Secret it writes, all before it posts the enrolment | A local HTTPS server playing the platform and the Kubernetes API |
| `TestClusterTokens_EnrolLeavesTheTokenUnspentWhileTheJobMayNotWriteASecret` | An access review refusing either verb on any Secret fails the run naming that Secret, with no enrolment posted and no Secret written | The same |
| `TestClusterTokens_EnrolWritesEachSecretAgainUntilItLandsOrItsRetryWindowEnds` | Each Secret is a server-side apply under `mitstack-cluster-tokens`, a write failed once lands on the next attempt inside curl, and a write that fails through the window fails the run naming the Secret and the last status. The window counts from the platform's answer, so an answer six seconds late still leaves room for a second write | The same, failing the notifications Secret's write, once with the enrolment answered six seconds late |
| `TestBuilder_CarriesTheBuildScriptWithItsCommentLinesLeftOut` | The builder's user data carries `build-image.sh` with every line but those that hold only a comment, so the script's comments cost no user data | `controlplane.BuilderUserData` |
| `TestBuilder_TheEnrolmentAndTheRenewalRunTheClusterTokensScriptTheToolsImageCarries` | The enrolment Job and the renewal CronJob each run `cluster-tokens.sh` from `tools.ScriptDir` in the tools image, with `enrol` or `renew`, so the builder's user data carries no copy of the script | The builder's rendered configuration on the Cloud fake |
| `TestProgram_ServesTheFileOnceToItsClientOverTLS13AndRemovesTheFileAndTheKey` | The serving program answers its one client once over TLS 1.3, and deletes the file and its key | The program run with python3 on a local port |
| `TestHetznerAdapter_CouplesTheVSwitchThroughItsSubnetAndExposesTheNetworksRoutesToIt` | `AddVSwitchSubnet` sends a `vswitch` subnet with the vSwitch's id and turns on `expose_routes_to_vswitch` | A local HTTP server playing Hetzner's Cloud API |
| `TestHetznerAdapter_ReadsTheAddressHetznerAssignedALoadBalancerWhetherOrNotItsPublicInterfaceIsOn` | A load balancer read with its public interface on holds its address in both of the fields [the README's section on a load balancer's public address](../README.md#which-public-address-a-load-balancer-holds) names. One read with its interface off holds it in `AssignedPublicIPv4` alone, and one Hetzner gave no address holds it in neither | A local HTTP server playing Hetzner's Cloud API |

The fixtures in `testutil/testdata/` are throwaway keys made for these tests:
a Talos secrets bundle, a gateway CA with its certificate and key, and a log
receiver's CA. The script tests need `bash`, `curl`, `jq`, `gpg`, `git`, `python3` and
`openssl` on `PATH`. The report's tests also need linux/amd64 and, on their
first run, network access to github.com, where they fetch the jq `tools/jq.env`
pins into the user cache directory.

```bash
go test -race ./...
go test -run TestRemoveMemberJob ./etcd/
```

## What CI runs

`.github/workflows/ci.yml` runs on every pull request, every push to `main`
and a manual run. Every job runs on `ubuntu-latest`, GitHub's hosted runner,
which is free for a public repository.

| Job | What it proves |
|---|---|
| `test` | On a pull request, `checkpolls`, the check that block-kit, the shared kit every block builds on, ships for added sleeps and polling intervals, judges every line the change adds against its base commit and fails a `time.Sleep`, a ticker or a shell `sleep`, naming each file and line. It runs as a tool of the `ci` module, a Go module of its own under `ci/`. Its `ci/go.mod` alone names the block-kit release, because a tool in the kit's own `go.mod` would force that release on every block that requires the kit. A human reviewer judges the waits `checkpolls -help` says the check cannot see, such as a timer reset inside a loop or a `time.After` in a select. `go vet ./...` and `go test -race ./...` then pass on Go 1.26.10, and again from `operator/` and from `operator/robotcluster/`, since the root's `./...` reaches neither of those Go modules of their own. The `mirror check` step copies trust-manager's index through the gateway's skopeo into its registry. The `dind check` step starts the job pod's Docker daemon container as the scale set renders it and reads that a container it starts runs on that container's cores alone, as [the runner services doc](runner-services.md#how-a-job-gets-cores-of-its-own) describes |
| `components` | Each rendered component matches a fresh render, and shellcheck passes on every script |
| `tools image` | The tools image builds from the repository root, each of its commands runs, and it holds the report's, its outside probe's, the labeller's, the cluster tokens' and the handover's scripts byte for byte as the repository does. The outside probe and the security scan then write their ConfigMaps through a real API server, the scan's kube-bench step reading a stand-in control plane. A component's handover takes Talos's fields off Cilium's objects through that API server. A gateway's preparation then copies talosctl, kubectl and every served manifest out of it with their pins, and its `machine-config` renders a running node's configuration, as [the section on the tests](#how-the-tests-run-the-scripts) describes |
| `runner image` | The runner image builds from `runner/`, runs as `runner`, runs the check of each tool `runner/tools.txt` lists, and runs the AWS CLI release `runner/awscli.env` pins, and `components.RunnerImage` names the runner package by tag and digest, as [the runner services doc](runner-services.md#the-kits-runner-image) describes |
| `kyverno background controller image` | The kit carries its own build of Kyverno's background controller, because the official one stops watching generated objects for good after the API server answers 410 Expired, and no Kyverno release carries the fix yet. `scripts/kyverno-background-controller-image.sh build` builds the image from `kyverno-background-controller/`, prints the Go release, commit and modules of its binary, and runs block-kit's `scan-image.sh` at the release `ci/go.mod` names. That scan fails when Trivy, the scanner it runs, finds anything with a fixed version. The job pushes nothing |
| `pr key gate` | The pull request's title and at least one of its commits each name a board key, the `MIT-` number of an issue on Plain, mitstack's board. A key counts when it opens the subject followed by a colon, as in `MIT-123: fix the thing`, which delivers the issue, or when it closes the subject as `(refs MIT-123)`, which only names the issue and is the form the kit's commits and titles use. A change with no issue has no key to name, so the job fails it, and the issue is filed on the board first |
| `release` | On a push to `main` with a new version in `.github/version`, and only after `test`, `components`, `tools image`, `runner image` and `kyverno background controller image` pass, it pushes and signs the tools image and the runner image. It builds, scans, pushes and signs the Kyverno background controller image only while the tag `scripts/kyverno-background-controller-image.sh tag` prints is missing from `ghcr.io/mitstack-eu/talos-cluster-kit-kyverno-background-controller` or its signature fails to verify. It verifies each image's signature against `KIT_CI_IDENTITY`, the kit's own CI workflow on `main`, and pulls each image with no login. It then tags a commit on top that pins them in `tools.Image` and `components.RunnerImage`, and tags the same commit `operator/` followed by the version for the operator module and `operator/robotcluster/` followed by the version for the robot cluster module, and pushes all three tags in one atomic push, so all of them land or none does, as [the README](../README.md#how-a-release-is-versioned) describes. That commit pins only the tools and runner images. The Kyverno background controller image is named by digest in `components/render/kyverno-values.yaml`, which a later change updates once the release has published the image |
| `record delivery` | On a push to `main`, records on Plain each issue a commit of the push delivers, which means a subject that opens with `MIT-123:`. A subject that only ends with `(refs MIT-123)` records nothing |

## What a Snyk scan skips

Snyk is a security scanner. No workflow in this repository runs it, and Snyk's
own pull request check, which Snyk's service runs, may report beside CI. The
three commands near the end of this section are how you scan this repository
from your own machine. The `.snyk` file at the repository root tells `snyk iac
test` to skip two fixtures and the findings the kit's components cannot run
without, and nothing else. A fixture here is a manifest kept only to be tested.

The `snyk` commands of this section need
[the Snyk CLI](https://docs.snyk.io/developer-tools/snyk-cli/install-the-snyk-cli),
installed and signed in through `snyk auth` with an account of the `crownosss`
Snyk organisation, which limits how many private tests run in a month. The `go` command and the last scan
need a Go toolchain of the version `go.mod` names, first on your `PATH`.

| Fixture | Why it exists |
|---|---|
| `testdata/v0.53.0/cilium.yaml` | Cilium as kit release v0.53.0 rendered it, which only a test reads. `apiserver_handover_test.go` creates it as Talos did, as [the README's handover section](../README.md#how-an-object-talos-created-comes-to-hold-only-what-a-release-states) describes |
| `report/admission/pod-security-restricted.yaml` | A privileged Pod that Pod Security, Kubernetes' own check on pods, must refuse. The node report sends it only as a server-side dry run, which the API server judges without creating anything, as [the README's admission section](../README.md#how-the-report-tries-each-admission-rule) describes |

`snyk iac test` honours no exclusion of a whole file. The `.snyk` file
therefore ignores each rule a fixture breaks, on a path that names that
fixture alone. A rule Snyk adds later shows in the fixtures too, until `.snyk`
lists it.

A component's finding is skipped only when an upstream document says the
component needs the right. A right is a Linux capability of a container, or what
a ClusterRole lets an account do, such as read Secrets. A component file holds several YAML documents, and
`DocId` is a document's place among them, counted from zero. An ignore names one
finding, by that number and the place inside the document, so a new finding in
the same file still shows. A render that adds or removes a document moves those
numbers. An ignore then names another document, which hides a finding there
that matches its rule and place, while the finding it was written for shows
again.

`TestSnykPolicy_EachIgnoreOfADocumentPointsAtTheObjectItWasWrittenFor` in
`rendered_set_test.go` catches that. Its `writtenFor` map records the kind and
name of the object each ignore is written for, such as
`"components/istio/ztunnel.yaml > [DocId: 1]": "DaemonSet ztunnel"`. The test
fails when the number points at another object. It checks this repository's file
and the one the kit writes for the same documents into a cluster repository,
which is the Git repository Argo CD reads for one cluster. That file is
`components/<name>/manifest.yaml`, where `<name>` is the component's name, such
as `components/ztunnel/manifest.yaml`. The test also fails for a number with no
object recorded, so add an entry to `writtenFor` with each ignore you add. Snyk
counts a document that holds only comments, and the test counts as it does. An
ignore reads as below. After `[DocId: n]` come the fields inside the document, a
container by its name in brackets and a list item by its index, and Snyk puts
`input` ahead of a container's fields:

```yaml
- 'components/istio/ztunnel.yaml > [DocId: 1] > input > spec > template > spec > containers[istio-proxy] > securityContext > capabilities > add > SYS_ADMIN':
    reason: 'ztunnel proxies for the whole node, which needs SYS_ADMIN: https://istio.io/latest/docs/ops/deployment/security-model/#ztunnel'
```

After `scripts/render-components.sh` has written the new render, `snyk iac test
--json` lists each finding's `targetFile` and the parts of its `path`, which an
ignore joins with ` > `. When the test fails, correct the ignore's number in
`.snyk` and in the `writtenFor` map of `rendered_set_test.go` to the one the
scan names for its finding. The number for a `manifest.yaml` comes from a scan
of a cluster repository's files. No command writes those files to disk, so you
add three lines to the test that make it write them. `carried`, a local variable
of `TestSnykPolicy_EachIgnoreOfADocumentPointsAtTheObjectItWasWrittenFor`, is the
list of files a kit release writes into a cluster repository, each with its path
`f.Path` and its content `f.Bytes`. The test loops over it to fill the map
`files`, from path to content. From the repository root, this makes a copy of your checkout to
throw away, with the render you have not committed yet, and goes into it:

```bash
copy=$(mktemp -d)
cp -a . "$copy" && cd "$copy"
```

In the copy's `rendered_set_test.go`, add to that loop the three lines that name
`out`. The file already imports `os`, `path/filepath` and `require`, which is
`github.com/stretchr/testify/require`:

```go
for _, f := range carried {
	files[f.Path] = f.Bytes
	out := filepath.Join(os.Getenv("CARRIED_DIR"), f.Path)
	require.NoError(t, os.MkdirAll(filepath.Dir(out), 0o755))
	require.NoError(t, os.WriteFile(out, f.Bytes, 0o644))
}
```

Then run the test and the scan from the root of that copy. The loop runs before
the test checks a number, so the files are written even when the test fails.
Delete `$copy` and `$CARRIED_DIR` when you are done:

```bash
export CARRIED_DIR=$(mktemp -d)
go test . -run TestSnykPolicy_ -count=1
cp .snyk "$CARRIED_DIR"
cd "$CARRIED_DIR" && snyk iac test --json
```

`.snyk` keeps these rights, each with the upstream document that requires it:

| Component | What it keeps | The upstream document |
|---|---|---|
| Cilium | `SYS_ADMIN` in `cilium-agent` and `clean-cilium-state` | [Cilium's system requirements](https://docs.cilium.io/en/v1.19/operations/system_requirements/) for the agent, and [Talos's guide to deploying Cilium](https://docs.siderolabs.com/kubernetes-guides/cni/deploying-cilium) for both |
| Istio's CNI agent | `SYS_ADMIN` in `install-cni` | [The privileges it requires](https://github.com/istio/istio/blob/1.32.1/cni/README.md#privileges-required) |
| ztunnel | `SYS_ADMIN` in `istio-proxy` | [Istio's security model](https://istio.io/latest/docs/ops/deployment/security-model/#ztunnel) |
| cert-manager | The controller's right to Secrets in every namespace, in five ClusterRoles, and to the pods and Services that solve an HTTP-01 challenge | [Its threat model](https://cert-manager.io/docs/devops-tips/threat-modelling/) for both, and [its best practices](https://cert-manager.io/docs/installation/best-practice/) for the namespace it solves a challenge in |

A scan still shows the findings below of severity high, one of Snyk's four levels
low, medium, high and critical. `.snyk` accepts none of them, since no upstream
document was found that says the component needs the right, so they stay open.

| Component | What a scan still reports | Findings |
|---|---|---|
| Argo CD | The application controller's right to every verb on every resource | 2 |
| cert-manager | Secrets in its CA injector's ClusterRole | 1 |
| CloudNativePG | Pods and Secrets in its ClusterRole | 2 |
| external-secrets | Secrets in its ClusterRole | 1 |
| istiod | Secrets in its own ClusterRole | 1 |
| sealed-secrets | Secrets in its ClusterRole | 1 |
| The Barman plugin | Secrets in its ClusterRole | 1 |
| Traefik | Secrets in its ClusterRole | 1 |

istiod keeps its right to read Secrets. On a scratch cluster, an istiod started
without it logged `discovery is not ready` throughout the 93 seconds its log
covers, while it waited for a list of Secrets that the cluster refused.

Argo CD is in the table for its application controller alone. Its web screen and
API show no live object, because
`createClusterRoles: false` in `components/render/argocd-values.yaml` leaves
`argocd-server` no right over the whole cluster. That file also turns off the
local `admin` account (`configs.cm.admin.enabled`) and Dex (`dex.enabled`), so
nobody signs in.

Where a chart can limit a component to named namespaces, the kit leaves that
off, because an app's namespace is created when the app subscribes, after
the kit rendered these components, so a list of namespaces in a chart's values
cannot name it.

`operator/clusterrepo`, the Go package that writes a cluster repository, writes
the kit's `.snyk` to the root of each one, so a scan there skips the same findings. Each
component ignore therefore appears twice, once for its file here and once for
its `components/<name>/manifest.yaml` there. The root's `.snyk` is the one you edit.
`operator/clusterrepo/.snyk` is the copy the operator module carries, which you
make with `cp .snyk operator/clusterrepo/.snyk`, and
`TestEnsure_KeepsTheKitsSnykPolicyByteForByteInTheRepository` fails while the
two differ.

Run the scans from the repository root. The first scans the manifests and
reports findings of every severity. The second reports only the high ones the
table above counts. The last scans the Go dependencies:

```bash
snyk iac test
snyk iac test --severity-threshold=high
snyk test --file=go.mod
```

The last scan reads the module graph through `go`, so it needs the Go toolchain
named at the top of this section.

## What the kit leaves to its blocks

Every package of the root module but `controlplane` renders bytes, so each of
these stays with the block that calls it:

| Step | Why the kit does not do it |
|---|---|
| Delivering the admin talosconfig to the gateway and running the bootstrap there | It needs the block's command channel to the gateway |
| Choosing the bucket the hourly etcd and OpenBao snapshots go to | The kit renders the snapshot Jobs once `Plane.Snapshots` names a bucket. The bucket, its region and its endpoint come from the request's `scaleway.backup-bucket` binding, and each snapshot run leases the bucket's key from that requirement, so a block that declares it in its manifest gives each cluster that hosts the platform its snapshots. On a cluster that hosts no platform the block ignores the binding and renders no snapshot Job |
| Keeping the gateway CA's key | The key must live in the block's own store, which the block passes back as `Plane.GatewayCA` |
| Naming the control-plane nodes an upgrade replaces | Which nodes a confirmed upgrade replaces is the block's reading of its request, which it passes as `Plane.ReplaceNodes` |
| Writing a replaced node's member removal to the cluster repository | It needs the block's credential for that repository, which the block passes as `Plane.Removals` |
| Replacing a gateway before its certificate's year ends | The plane replaces a gateway only for an upgrade or a failure, and the block chooses when to upgrade |
| Writing the report token into `mitstack-report-token` | The token comes from the platform at enrolment |
| A dedicated node's address and its vSwitch, Hetzner's private network between dedicated servers | Which dedicated servers a cluster adopts, and over which vSwitch, is the block's choice |
