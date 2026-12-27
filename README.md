# talos-cluster-kit

This repository holds the Talos install that mitstack's Hetzner Talos cluster
blocks share. It is for an engineer who changes what a Talos node boots, what
its cluster starts with, or how etcd recovers. A block is a unit of
infrastructure an app subscribes to, as
[the workspace glossary](https://github.com/mitstack-eu/mitstack-workspace/blob/main/docs/glossary.md)
defines. hcloud-talos-cluster imports this module to run a cluster on Hetzner
Cloud servers. hcloud-hrobot-talos-cluster runs its control plane on Cloud
servers from the `controlplane` package, and builds its workers on Hetzner
dedicated servers from the module's worker render, as
[ADR 0103](https://github.com/mitstack-eu/mitstack/blob/main/docs/adr/0103-mitstack-offers-five-hetzner-capacity-blocks-and-keeps-the-k3s-block.md)
decides. hcloud-talos-cluster still keeps its own copy of that control plane.

Talos Linux is an operating system that runs only Kubernetes and is managed
through an API, with no shell and no SSH. The module follows the fourth Talos
proof of 19 October 2026, recorded in the workspace note
[Talos on Hetzner Cloud from an embedded configuration](https://github.com/mitstack-eu/mitstack-workspace/blob/main/product/knowledge/2026-10-19-talos-on-hetzner-cloud-from-an-embedded-configuration.md),
and the design that
[ADR 0095](https://github.com/mitstack-eu/mitstack/blob/main/docs/adr/0095-mitstack-clusters-run-talos-across-fsn1-nbg1-and-hel1-with-a-load-balancer-per-location.md)
accepts.

The module renders and the block acts. Every package but `controlplane` takes
its inputs as values and returns bytes, or runs one local command, and calls
neither Hetzner, GitHub nor the platform. `controlplane` is the one package
that calls Hetzner: it creates and deletes a Cloud control plane through
Hetzner's Cloud API. The block hands it the token, the HTTP client that sends
every call, and the poll schedule, which says how long to wait before each ask
whether Hetzner has finished a change it started. It imports neither block-kit
nor operator-kit, so any block framework can drive it. Keeping the
install in one module means a fix to the boot, to etcd recovery or to the
Cloud control plane lands once and reaches every block.

The `operator/` directory is not part of this module and does import
block-kit. It is a Go module of its own, holding the start-up and repository
code both Talos cluster operators run, as
[How an operator shares its start-up and repository code](#how-an-operator-shares-its-start-up-and-repository-code)
describes.

## What a cluster is built from

A node boots from a disk image that embeds its whole machine configuration, so
the server needs no user data. The nodes have no public address. A gateway in
each location is the cluster's only server with one: it forwards the nodes'
DNS, NTP and HTTPS, each further port its block opens, and HTTP to the
cluster's ingress load balancers. It
records that traffic, and serves the image mirror and the
larger manifests over TLS on the private network. One more port there reaches
Hetzner's Cloud API alone, for
[the part that moves the default route](#what-moves-the-default-route-off-a-lost-gateway).
The table names the parts in the order a block uses them.

| Package | What it does | Main entry points |
|---|---|---|
| `components` | Holds the pinned component set: Cilium, the custom resource definition (CRD) of Cilium's cluster-wide policy, Argo CD, the policy that keeps pods from Hetzner's metadata service at `169.254.169.254`, Istio's ambient mesh with its mesh-wide mutual TLS policy and the mesh probe's target, Kyverno with the admission policies [How a cluster isolates each app](#how-a-cluster-isolates-each-app) lists, the CloudNativePG operator with the database-slice policy, the local path provisioner behind the default StorageClass, and the approver of each kubelet's serving certificate. It also holds the boot set of a cluster that hosts the platform, and the telemetry Collector of a cluster that requires an OTLP backend, which [ships its events, metrics and app logs](#how-a-cluster-ships-its-events-metrics-and-app-logs). It also holds the [dashboards and alert rules](#the-dashboards-and-alert-rules-the-kit-keeps) that such a backend shows for every cluster. It renders the CoreDNS Deployment that [keeps a replica in each location](#how-coredns-keeps-a-replica-in-each-location), and the Jobs that [save the cluster's etcd and OpenBao snapshots](#how-a-cluster-saves-its-etcd-and-openbao-snapshots) to a backup bucket. It renders OpenBao's setup Job, an hourly CronJob that [keeps OpenBao's policies and roles](#how-openbaos-policies-and-roles-are-kept) at the declared set. It also seals the root token an owner hands that Job once, OpenBao's token that holds every right, to the cluster's Sealed Secrets certificate, so only the cluster can open it. It exports the address of OpenBao's active member, the one member that writes, for [each SecretStore to name](#how-a-secretstore-reaches-openbao). It exports the egress guard's address and image, renders the guard's flows from the guard-only label a block hands in, and holds the signer list a cluster that runs the guard checks, as [the section on the guard](#how-a-copy-reaches-the-outside-through-the-egress-guard) describes | `Default`, `Hosting`, `HostingServed`, `Set.PublishingIngress`, `Manifest` (whose `Name` is a component's name), `Set.Images`, `Set.TelemetryCollector`, `TelemetryExport`, `TelemetryDashboards`, `TelemetryRules`, `CoreDNS`, `TalosSecrets`, `ParseImage`, `Set.Snapshots`, `SnapshotTarget`, `Lease`, `CheckBucket`, `Set.OpenBaoSetup`, `Set.ServiceProbe`, `ServiceProbeNamespace`, `SealRootToken`, `OpenBaoActiveAddress`, `EgressGuardAddress`, `EgressGuardImage`, `EgressGuardFlows`, `EgressGuardFlowsName`, `EgressGuardSigner`, `HostingSigners` |
| `nodeconfig` | Renders a control-plane node's or a worker node's machine configuration with Talos's own `machinery` module and validates it against Talos's schema | `Render`, `RenderWorker`, `Rerender`, `Cluster`, `Node`, `NewSecrets`, `ParseSecrets`, `Secrets.AdminTalosconfig` |
| `image` | Runs imager, Sidero Labs' open-source image builder, with the `hcloud` or the `metal` profile, and discards its output | `Run`, `Build` |
| `mirror` | Lists every image the nodes pull, each by digest | `List`, `Render` |
| `gateway` | Renders the cloud-config of the gateway in each location, and mints the cluster's gateway CA and each gateway's certificate | `Render`, `Inputs`, `Deadline`, `NewCA`, `CA.Issue` |
| `etcd` | Renders the Job that removes a lost node's etcd member and then its Node object, and holds the gateway's script that bootstraps etcd empty or from a snapshot | `RemoveMemberJob`, `BootstrapScript`, `Bootstrap.Args` |
| `noderollout` | Renders the Job that gives each running node of one zone the machine configuration a release renders for it, without a reboot, and the Talos release the kit pins, one node at a time. It also holds the gate a zone must pass before the next zone starts, as [How the rollout Job gives each node the release](#how-the-rollout-job-gives-each-node-the-release) explains | `Job`, `Rollout`, `Release`, `Path`, `IsPath`, `JobName`, `Baseline`, `ReadBaseline`, `RecordedBaseline` |
| `report` | Renders the node report, a CronJob that reads the cluster and posts what it read to the platform, signed for its exact body. [What the node report carries](#what-the-node-report-carries) lists its members, the nine checks it names and what happens when a read fails. It also renders the outside probe, a CronJob in `kube-system` that calls the mesh probe's target with no workload identity and reads each gateway's mirror from outside the mesh, the admission probe namespace and the daily security scan. The report holds no right on Secrets. It also renders the push listener, which [How Argo CD hears of a commit at once](#how-argo-cd-hears-of-a-commit-at-once) describes, and the Jobs of [a report asked for at once](#how-a-step-asks-for-a-node-report-at-once). On a cluster that hosts the platform it also renders the egress guard's policy writer, which [the section on the guard](#how-a-copy-reaches-the-outside-through-the-egress-guard) describes. The writer's logic takes block-kit's names and rules as `EgressRules` from `egress-report`, a module of its own | `Manifests`, `Interval`, `EgressRules`, `EgressFollow`, `NewReachClient`, `GuardPolicy`, `GuardDenyList`, `CopySubjects`, `ReadCopySubjects`, `Ask`, `ReadAsk`, `AskFile`, `PushListenerManifests`, `PushFollow`, `PushListener`, `SignalsAudience`, `SignalSilence` |
| `topology` | Renders the topology labeller, a CronJob that labels each Cloud node with its zone and region, labels each burst member of a Cloud pool, a member above the pool's minimum, `mitstack.dev/burst=true`, and holds the zone and region label names | `Manifests`, `Labels`, `ZoneLabel`, `RegionLabel`, `FieldManager` |
| `openbaoinit` | Renders OpenBao's init Job, which the hosting set carries. On a hosting cluster, a cluster that runs mitstack's own control plane, it initialises OpenBao once, commits the root token and recovery key to the cluster repository as PGP messages, encrypted to the owner's OpenPGP key, then writes every policy and role `openbaoinit/declared.json` declares, such as the policy that External Secrets reads with in each slice, the namespace a block gives one app. It also holds the script of OpenBao's setup Job, which [How OpenBao's policies and roles are kept](#how-openbaos-policies-and-roles-are-kept) describes, and that of the two Jobs which [How a rebuilt engine reaches OpenBao's members](#how-a-rebuilt-engine-reaches-openbaos-members) describes. `cmd/openbao-seal-root` seals a root token for the setup Job | `Manifests`, `Inputs`, `InitFile`, `Declared`, `SetupScript`, `EngineRolloutScript`, `SetupRole`, `RootTokenFile`, `KnownValue`, `KnownValuePath`, `KnownValueRole` |
| `talossecrets` | Renders the two CronJobs that commit a hosting cluster's Talos secrets bundle to the cluster repository as a PGP message to the recipient key, which only a release carries, as [How the Talos secrets bundle reaches the owner](#how-the-talos-secrets-bundle-reaches-the-owner) explains | `Manifests`, `Inputs`, `File` |
| `rollout` | Gives a running cluster a release's component set, the manifests one kit release carries; [How a running cluster takes a release's components](#how-a-running-cluster-takes-a-releases-components) defines each term. A block commits the set's files to the cluster repository, where Argo CD applies each component through an Application of its own, which is Argo CD's record of one repository directory it keeps applied to the cluster. Files that an earlier release committed and this release no longer states are retired, which means deleted. Each component's sync runs a handover Job, which has Talos give up the fields it set when it created the component's objects, so they hold only what the release states. After OpenBao's sync, OpenBao's rollout Job moves each member onto the StatefulSet's new revision, as [How OpenBao's members take a new revision](#how-openbaos-members-take-a-new-revision) explains, which also says what a member, a StatefulSet and a revision are. Every Application reads the cluster repository at `Release.RepoURL`, the one address the cluster holds a credential for. The read-back then checks from the node report that the cluster runs each component as the release states it. A component's Job or Argo CD hook reaches the repository only as a hook the kit renders to run at every sync, or stays with the build when it is on [the list of documents Talos creates once](#how-a-running-cluster-takes-a-releases-components), at the cluster's first build. A release refuses a component that renders any other Job or hook | `Release.Files`, `Release.Retired`, `Release.ReadBack`, `Release.ToolsImage`, `Release.RepoURL`, `LegacyFiles` |
| `controlplane` | Builds and deletes a Talos control plane on Hetzner Cloud: a network, a firewall, a builder that makes the cluster's own snapshot, one or three nodes with a gateway and an ingress load balancer beside each, and an API load balancer. Three nodes run in `fsn1`, `nbg1` and `hel1`, and one node runs in `fsn1`. Each call reads the resources by their labels and takes the one change still missing, and [How a request reads the Cloud once](#how-a-request-reads-the-cloud-once) says how one request lists each kind once, and [How a health check reads the Cloud once](#how-a-health-check-reads-the-cloud-once) says how one health check does. A refusal is a `*Refusal` with a `Class` and a `Message`, which the block answers as its own framework's refusal | `Plane`, `Plane.NodeLocations`, `DefaultSize`, `KeySize`, `Plane.Read`, `Plane.ReadNetworks`, `ReadOncePerRequest`, `RequestReads`, `NewRequestReads`, `CheckReads`, `WithoutRequestReads`, `Plane.EnsureNetwork`, `Plane.SizeRefusal`, `Plane.NextStep`, `Plane.Problems`, `Plane.Unhealthy`, `Plane.Outputs`, `Plane.CopyIdentityStep`, `Plane.IngressTrust`, `Plane.IngressWait`, `Plane.WorkerStep`, `State.IngressAddresses`, `Plane.Release`, `ErrNoIngressAddress`, `Plane.GatewaysAwaitRelease`, `Plane.GatewaysServeRelease`, `Plane.Delete`, `Plane.Busy`, `Plane.Unsettled`, `NewAPI`, `Calls`, `Refusal`, `TopologyLabels`, `GatewayUpgradeBound`, `GatewayCertRenewBefore`, `KeyGatewayCertExpires`, `EgressGuardOutput` |
| `tools` | Holds `tools/tools.env`, which pins the talosctl and kubectl that the tools image carries and the gateway copies out of it, and, by tag and digest, each installer, the image a Talos upgrade writes to a node's disk to boot the new release. Sidero Labs' Image Factory builds one for each platform Talos runs on, `hcloud` for a Hetzner Cloud server and `metal` for a dedicated server, and the kit pins the plain build, with no Talos add-on. `Installer` takes the platform Talos reports for a node, `hcloud` or `metal`, returns its installer, and refuses any other. `Installers` lists the installer of every platform, which the rollout Job and the gateways' mirror take. Beside them the package holds `tools/jq.env`, which pins the tools image's jq, and `tools/kube-bench-talos.yaml`, the settings kube-bench reads over its own on Talos. Its Dockerfile builds `cmd/machine-config`, `cmd/package-cache`, `cmd/process-list`, `cmd/worker-image`, `cmd/route-keeper`, `cmd/push-listener` and `cmd/egress-report` into the tools image. `cmd/process-list` asks a node's Talos API for its process list and writes each control-plane component's command line into a file, which the security scan's kube-bench reads in place of the node's processes. It names the tools image a release published and the directory in that image that holds the node report's, its outside probe's, the labeller's, the retirer's, the cluster tokens', the handover's and OpenBao's rollout's scripts, and where in that image each served manifest sits | `Env`, `Pin`, `Installer`, `Installers`, `Image`, `ScriptDir`, `ManifestPath` |
| `redundant` | Carries a removal's redundant set, each member with its reading, to the guard the block passes, block-kit's `redundancy.Set.AllowRemoval`, which this module does not import. A set's `Minimum` is how many members it keeps serving: `Majority`, `AllButOne`, or `NoRedundancy`, which lets the one member of a set of one go | `Set`, `Guard`, `Held`, `Minimum` |
| `scaling` | Decides from the node reports alone how a Cloud pool whose minimum is below its maximum follows its cluster's load, so only the block's operator, which holds the Hetzner token, changes the pool. [How a Cloud pool scales with the load](#how-a-cloud-pool-scales-with-the-load) gives the rules | `Decide`, `Decision`, `CauseAtMaximum`, `CauseNoTypeHolds` |
| `routekeeper` | Moves the default route off a lost gateway from inside the cluster, as [the section on the route](#what-moves-the-default-route-off-a-lost-gateway) explains. `cmd/route-keeper` runs it | `Keeper`, `Keeper.Pass`, `Lease`, `Passthrough`, `Kubernetes` |
| `testutil` | Holds the fixtures, fakes and decoders this module's tests and a block's tests share | `NewCluster`, `NewTools`, `Golden` |

For example, this renders the configuration a Cloud cluster's image embeds,
for a cluster with one location:

```go
cfg, err := nodeconfig.Render(nodeconfig.Cluster{
	Name:                 "shop",
	SubscriptionID:       "sub_0123456789ab",
	Profile:              nodeconfig.HCloud,
	Components:           components.Default(),
	Secrets:              secrets, // from nodeconfig.NewSecrets(time.Now())
	Network:              netip.MustParsePrefix("10.0.0.0/16"),
	APIAddresses:         []netip.Addr{netip.MustParseAddr("10.0.0.3")},
	Gateways:             []netip.Addr{netip.MustParseAddr("10.0.0.2")},
	GatewayCA:            gatewayCA.Cert, // from gateway.NewCA
	ServiceAccountIssuer: issuer, // the issuer every token names, such as https://mitstack-oidc-7kq2m4xw3pa3hd6rz5tn2cjvle.s3.eu-central-1.amazonaws.com/sub_0123456789ab
}, nodeconfig.Node{})
```

A block opens further outbound ports with `controlplane.Plane.GatewayEgressPorts`,
which the plane passes to each gateway as `gateway.Inputs.EgressPorts`. Every
gateway then forwards those TCP ports to any outside address, beside 443, which
it forwards whether the list names it or not. The robot cluster module, the Go
code in `operator/robotcluster/` that a block's operator builds its planes
with, takes the ports as `robotcluster.Config.GatewayEgressPorts` and gives
them to every plane it builds. A block whose nodes must reach outside hosts
over plain HTTP, such as a runner cluster running a repository's CI jobs, sets
`[]int{80, 443}`. A CI job, one build or test run on those nodes, can then
reach an outside host over plain HTTP. `gateway.Render` refuses a port outside 1
to 65535.

A gateway forwards no packet to a link-local address, one in `169.254.0.0/16`,
whichever ports the block opens. Such an address, for example a cloud's
instance-metadata service at `169.254.169.254`, is valid only on the network
segment it sits on, so
[RFC 3927, section 7](https://www.rfc-editor.org/rfc/rfc3927#section-7) forbids a
router to forward to it.

The outbound ports a block opens also decide when a gateway is replaced. Each
gateway is built from a gateway list, the images it mirrors and the manifests
it serves to the nodes, which the kit release pins. Those images include the
tools image each kit release publishes under its own tag, so an upgrade onto any
new kit release replaces each gateway. `gateway.List.Mark` gives the gateway's
`mitstack.dev/gateway-list` label from that list, the ports beyond 443 and the
port each gateway [passes on to Hetzner's Cloud API](#what-moves-the-default-route-off-a-lost-gateway).
A change of any of them changes the label. The label of a gateway that forwards
port 80 to an ingress load balancer in each of several locations also ends in
`.each-lb`. The block's next upgrade brings a running cluster to the kit release
the block pins, and it replaces each gateway with one that forwards the new
ports.

A Cloud cluster renders once with an empty `Node`, because every node boots
from one snapshot and takes its name from Hetzner's metadata service. A
dedicated node has no metadata service, so a dedicated cluster renders once per
node with that node's `Node.Hostname`.

A worker is a node that runs the apps' pods and holds no key of the cluster's
certificate authorities. It joins the cluster through
`nodeconfig.RenderWorker`, which takes the same `Cluster` and the same secrets
as `Render`. `Cluster.Profile` names the
server the configuration boots on. A block whose control plane runs on Cloud
servers therefore renders a dedicated worker from a copy of its `Cluster`
with `Profile` set to `nodeconfig.Metal`:

```go
robot := cluster // the Cluster the control plane rendered from
robot.Profile = nodeconfig.Metal
cfg, err := nodeconfig.RenderWorker(robot, nodeconfig.Node{
	Hostname: "wk-hel1",
	VSwitch: &nodeconfig.VSwitch{
		// The public card's permanent MAC, read in the rescue system, such as 9c:6b:00:55:d8:f5.
		MAC: mac,
		// The vSwitch's VLAN in Robot.
		VLAN: 4000,
		// The node's address in the network's vSwitch subnet.
		Address: netip.MustParsePrefix("10.0.1.2/24"),
	},
})
```

A dedicated server reaches the cluster's network over a vSwitch, Robot's
private VLAN between dedicated servers, which a Hetzner Cloud network couples
to. `Node.VSwitch` gives the node three documents. A `LinkAliasConfig` names
the public card `pub0` by its permanent MAC, since Talos's names for links
are not known before the first boot. A `LinkConfig` brings `pub0` up with no
address, which keeps Talos's default DHCP off it. A `VLANConfig` gives the
node its address on `vsw0`, with MTU 1400 and its default route through the
vSwitch subnet's first address, Hetzner's vSwitch gateway. These are the
documents that booted the node in the workspace note
[Talos on a Hetzner Robot server behind a vSwitch gateway](https://github.com/mitstack-eu/mitstack-workspace/blob/main/product/knowledge/2026-10-28-talos-on-a-hetzner-robot-server-behind-a-vswitch-gateway.md).
`vswitchDocuments` in `nodeconfig/documents.go` renders them, and a Metal
node without `VSwitch` runs Talos's default DHCP on every link.

### How a running node takes a release's configuration

A node keeps the configuration it booted with until something applies another
one. Talos calls this the machine configuration: a YAML file of several
documents, each of a kind such as `KubeletConfig`, that sets the node's disks,
network, Kubernetes and keys. A release here is one published version of this
kit, named by the digest, the content hash, of its tools image, the container image that carries
talosctl and the kit's scripts (see the `tools` row above). `Cluster.Release`
holds that digest.

`nodeconfig.Rerender` takes a node's current machine configuration as YAML
bytes and returns the configuration this release gives that node. It applies
nothing. Its caller reads the configuration from the node through the Talos
API and applies the result. That caller is the rollout Job below, and the
tools image carries `Rerender` as the command `machine-config` for it, since
the Job runs inside the cluster, where the nodes hold the cluster's keys.

A block is the program mitstack runs to create and update one kind of cluster,
such as hcloud-hrobot-talos-cluster, and it renders each node through this
kit. It keeps no copy of the cluster's keys or of the choices it made at
creation. Only the node still holds them, so `Rerender` reads them back from
these documents, each named by its Talos kind:

| What it reads back | From the running document |
|---|---|
| The cluster's keys | Every key document, through Talos's `NewBundleFromConfig` |
| The cluster's name and the API's first address, the private load balancer every node reaches Kubernetes through | `KubeClusterConfig`, the cluster section |
| The API's other addresses, one for each control-plane node | The machine's `certSANs`, which on a control-plane node are the names its API certificate holds |
| The subscription, the mitstack subscription the cluster was created for, the private network the nodes share, and the node's own labels | `KubeNodeConfig`: the subscription and the node's own labels from its Kubernetes labels, the network from the subnet its kubelet binds to |
| Whether apps stay off the control plane | The control-plane taint in `KubeNodeConfig` |
| The Kubernetes version | The kubelet image in `KubeletConfig` |
| The issuer, the URL each service-account token names so AWS can check it | `KubeServiceAccountConfig` |
| The gateways, the Cloud servers that give the nodes their route out and serve their images, and the gateway CA, the certificate the nodes trust them by | The `RegistryTLSConfig` names and the `mitstack-gateway` `TrustedRootsConfig` |
| The profile, `hcloud` for a Hetzner Cloud server or `metal` for a dedicated server | The `eth0` `LinkConfig`, which only a Cloud server carries |
| Whether each CI job's pod runs in its own user namespace, the Linux feature that makes root inside the pod an unprivileged user of its node, as [the runner services page](docs/runner-services.md#how-a-runner-group-isolates-its-jobs) explains | A worker's `mitstack-job-isolation` `CRICustomizationConfig`. The worker's `SysctlConfig`, which lets the kernel give out user namespaces, is rendered again from it |
| The user volumes, the disk space Talos gives a component such as the local path provisioner, which backs the cluster's default storage | Each `UserVolumeConfig` |
| A dedicated server's name and its vSwitch, Hetzner's private link to the Cloud network | `HostnameConfig`, the `pub0` `LinkAliasConfig` for its public link and the `vsw0` `VLANConfig` for the vSwitch |

A control-plane node's configuration also holds the Kubernetes manifests it
applied at install. `Rerender` keeps those manifests as the node holds them,
since Argo CD carries each later change of a component, as
[How a running cluster takes a release's components](#how-a-running-cluster-takes-a-releases-components)
explains. An earlier release had each node send its Talos service and kernel
lines to a log destination on its own loopback, and `Rerender` leaves that
destination out. Talos takes that change while the node runs, so it
reboots no node. With the option `VerifyingKubelets` set, `Rerender` has a
control-plane node's API server check each kubelet's certificate, as
[How each API server verifies the kubelets](#how-each-api-server-verifies-the-kubelets)
describes. The result sets the node annotation `mitstack.dev/machine-config`
(`nodeconfig.MachineConfigAnnotation`) to `Cluster.Release`, so each node
names the release its configuration came from. `Render` and `RenderWorker`
set the same annotation when `Cluster.Release` is set. For a worker image it
holds the name of the image's configuration instead, as
[How the rollout Job gives each node the release](#how-the-rollout-job-gives-each-node-the-release)
explains.

Talos applies a new configuration without a reboot, yet a node takes some
settings only when it boots. `Rerender` refuses such a release with
`nodeconfig.ErrRebootOnly`, naming the setting, and the caller applies nothing
to that node. These settings are the install disk and image
(`machine.install`), the kernel's arguments and modules (`machine.kernel`),
every etcd setting (`cluster.etcd`), and a volume, either a system one such as
`EPHEMERAL` (`VolumeConfig`) or a user one (`UserVolumeConfig`). The etcd CA
key is left out of that comparison, since `Rerender` copies it from the node
and so the result always holds the node's own key.

`Rerender` also refuses a configuration it cannot read back whole, so nothing on
a node changes without a reason it can name. It refuses one with no
`KubeClusterConfig`, `KubeNodeConfig` or `mitstack-gateway`
`TrustedRootsConfig`, or with an API endpoint that is a host name, since the
kit renders that endpoint as the load balancer's address. It refuses
a taint other than the control plane's, and that taint on a worker. It refuses
a kubelet image from another registry or pinned by digest, since it reads the
node's Kubernetes release from that image to judge the move to the pinned one. It refuses a worker that trusts
no API server CA, or more than one. It also refuses a node running a document
this release does not render, naming that document, such as one a person added
to the node by hand. A registry that trusts another CA than the gateways' is
such a document.

This example takes `running`, the configuration the caller read from the node,
and renders what the node takes from the release whose tools image is
`sha256:5f0c…`:

```go
// running is the node's machine configuration, which the caller read through the Talos API.
next, err := nodeconfig.Rerender(running, "sha256:5f0c…")
if errors.Is(err, nodeconfig.ErrRebootOnly) {
	return fmt.Errorf("leave this node as it runs: %w", err)
}
if err != nil {
	return err
}
// next is the configuration the caller applies to the node.
```

In the tools image the same rendering reads the node's configuration on stdin
and writes the next one on stdout. It exits 3 and prints nothing when the
release changes a setting the node takes only at reboot, 2 on a wrong
argument, and 1 on any other refusal, naming the reason on stderr:

```sh
machine-config --release sha256:5f0c… < running.yaml > next.yaml
```

### How the rollout Job gives each node the release

`noderollout.Job` renders the Job that gives the nodes of one zone the release.
A zone is the Hetzner location a node runs in, such as `fsn1`, which its
`topology.kubernetes.io/zone` label names. For each node of the zone the Job
reads, renders and applies its configuration, then upgrades the node to the
Talos release `tools/tools.env` pins. A block commits the Job to the cluster
repository at `noderollout.Path`, in the `cluster/` directory, beside the member
removals of [the etcd package](#what-a-cluster-is-built-from). Argo CD, the tool
in the cluster that keeps a repository's files applied to it, applies that
directory through the cluster's own Application. The Job runs the tools image
in `mitstack-node` with a Talos identity that holds `os:admin`. That is the only
Talos role allowed to read a node's configuration, apply a new one and start an
upgrade. The Job's Kubernetes identity may only read the Node objects and the
disruption budgets. It drains, uncordons and marks a node through the admin
kubeconfig that Talos hands the `os:admin` identity, the same credential
`talosctl upgrade` drains with. A release here is the tools
image's digest, which `noderollout.Release` reads. Each node's configuration
sets the `mitstack.dev/machine-config` annotation on its Node object to the
release it was rendered from, so the annotation tells which release a node
runs. The Node object's `osImage` tells which Talos release it runs.

A Cloud worker fresh from its image is the one exception. Its image is rebuilt
only for a release that changes what a worker runs, as
[What the operator still does](#what-the-operator-still-does) explains, so the
image may be older than the release. The configuration in the image therefore
names what the image holds: `worker-config:` followed by the image's
fingerprint, a digest of what the image is built from, as
`nodeconfig.WorkerConfigName` writes it. For example, a worker may name
`worker-config:0123456789abcdef0123456789abcdef`.

A worker naming the fingerprint the release renders runs the release, since
`Rerender` would change nothing on it but the annotation. The Job leaves it as
it is, and `Plane.WithWorkersOnRelease` has the operator read it the
same way. Its kubelet, its Talos and its readiness are judged like any other
node's. The Job gives the release to a worker naming another fingerprint or an
earlier release, and to a control-plane node naming any fingerprint.

The fingerprint leaves out the cluster's keys, addresses and identity, and no
rollout carries a change in those to any node. `Rerender` keeps the ones the
node holds. It also keeps whether a worker runs CI jobs, isolates them and
belongs to an autoscaled pool, so a change of those three reaches a worker only
from a rebuilt image.

A block holds one rollout file at a time, for one zone. It takes the zones in
the order fsn1, nbg1, hel1, then any other zone by name. While a zone's nodes
run an earlier configuration, a kubelet on another Kubernetes patch release
than `tools/tools.env` pins, or an earlier Talos, it keeps that zone's file.
Once each of them runs all three, it reads the gate after the zone. When the gate
passes, it takes the zone's file out in the commit that adds the next zone's,
and after the last zone it takes the file out and adds none. When the gate
fails, the status the block reports for the cluster, which the platform shows,
names the zone and the failed check. The gate also checks that each kit
component's Argo CD Application reads Healthy and Synced, so an Application
that reads out of sync while a zone's file stays holds the next zone back. The
status then opens with that zone and what the next zone waits on, the zone's
Job or the gate, and names the out-of-sync Application after it. No other zone
changes, and each later call of the block
reads the gate again until it passes. Holding one file keeps two
zones from changing at once. A finished Job is deleted after a day. While its
file stays, the cluster's Application, which recreates what it is missing,
creates the Job again, and that Job finds every node of its zone on the release
and changes none.

The gate compares the newest node report with what served as the zone started:
the Applications that read Healthy, the OpenBao members that read unsealed and
the etcd members that read healthy. The Job records those three lists in its
annotations `mitstack.dev/healthy-applications`,
`mitstack.dev/unsealed-openbao-members` and `mitstack.dev/serving-etcd-members`.
`noderollout.ReadBaseline` reads them from the report a block renders the Job
from, and `noderollout.RecordedBaseline` reads them back from the committed
file. The gate, `Baseline.Gate`, passes once each of these holds:

- Every etcd member reads healthy, and every member that did as the zone
  started is still listed.
- On a cluster that runs OpenBao, every OpenBao member reads unsealed, and
  every member that did as the zone started is still listed. OpenBao is the
  secret store mitstack's own platform keeps, so only a cluster that hosts the
  platform runs it, one whose request sets the `hostsPlatform` param to `true`.
- Every kit component Application, the one the `rollout` package gives each
  component, whose name starts `component-`, reads Healthy and Synced, and the
  report lists at least one. One of three instances may
  [wait for a location with no worker](#when-the-gate-passes-a-waiting-instance).
- Every Application that read Healthy as the zone started still reads Healthy,
  with the same exception. One that was already Degraded holds no zone.

A reading that lists none of a set fails the gate, naming the set, since a set
judged by no member would pass whatever runs. So does a report that lists no
etcd member, or on a cluster that runs OpenBao no OpenBao member, and a
baseline that recorded no etcd member, no Healthy Application, or on such a
cluster no OpenBao member. `Job` refuses to render from such a report, so no
zone starts without a baseline to judge it by.

A cluster whose release carries no OpenBao component has no OpenBao member to
judge. A block reads that from the release it carries, through
`rollout.Release.RunsOpenBao`, and never from the report. The node report of
such a cluster lists no OpenBao member, since the kit sets
`report.Inputs.OpenBao` only on a cluster that hosts the platform. A report
from kit 0.152.0 or older may still list members it could not reach. The block
then sets the `WithoutOpenBao` field in two places:

- On the `noderollout.Rollout` it renders the zone's Job from, so the Job
  records an empty list of OpenBao members.
- On the `noderollout.Baseline` it reads back from the committed Job before the
  gate after the zone, since the recorded file does not carry the field.

The gate then judges etcd and the Applications alone. A cluster that runs
OpenBao and reads no member unsealed is still refused.

`Job` also reads the gate against the report it renders from, and refuses with
`noderollout.ErrGateCannotPass` when the gate already fails there, such as with
an OpenBao member sealed or a kit component out of sync. A zone started from
such a report would change its nodes and then hold the next zone on a check the
rollout cannot make pass. The block reads that refusal as a wait. The cluster's
status names the zone and the failed check, no Job is written, and each later
call reads the gate again.

#### When the gate passes a waiting instance

Most kit components run three instances, one per zone, on the workers. When a
location has no worker, the instance that belongs there waits, and Argo CD
reads the component Progressing. A component that may also run on the
control-plane nodes finds a place there instead. An Update is needed most in
that state, so the gate goes on while all of these hold in the same report:

- The Application reads Synced, and either Progressing, or Degraded only
  because the Deployment exceeded its progress deadline, in Argo CD's own
  words. Kubernetes sets that deadline at ten minutes unless a Deployment names
  another.
- The waiting Deployment or StatefulSet is one the kit spreads as three
  instances, one per zone. With two, the next node to change may run the only one that serves.
- One instance of it waits for a node: Pending, not scheduled and with no
  container started. An instance that was placed and crashes, cannot pull its
  image or fails its readiness check holds the zone.
- Its other instances all read Ready, one in each of the other two locations.
- The missing location has no Ready worker of any kind.
- Argo CD reads no other object of the component as unhealthy. A component with
  several Deployments may have one instance of each waiting for that location.
- The component's instances do not elect the one that writes, as OpenBao's
  members, Harbor's database and Harbor's Redis do. With one of those missing,
  the next node to change could cost OpenBao or Harbor's Redis its majority, or
  the database its newest writes. The kit declares this in the `Votes` field of
  a component's `components.Manifest`. Argo CD's Redis declares no vote, though
  its servers elect one too. It holds only what Argo CD can build again, so
  losing it costs less than an Update that never ends.
- The missing location is not the zone that just rolled out, unless the
  component already waited as that rollout started. A rollout whose workers do
  not come back would otherwise move on to the next zone.

The Application `cluster` applies the component Applications and takes the
worst of their health. The gate judges it by its other objects.

The cluster's status says what waits, as in "location nbg1 has no Ready worker,
so one of the three instances of kyverno waits for it; the instances in the
other locations serve". When the gate holds the zone instead, the status names
the object that is not Healthy, the location without a worker and what to do.
The node-by-node upgrade ends, but the Update reads as
finished only once the instance runs. It starts by itself when the location has
a worker again.

**An Update waits when a location's workers are Ready but have no room.** The
gate then holds the zone. The status names each part that waits, its location
and the reason Kubernetes' scheduler gives, as in "location nbg1 has no node for
istio-system/istiod: the scheduler says "0/6 nodes are available: 1 Insufficient
memory"". Add a worker in that location or enlarge one, and the Update goes on.
[This check](#what-to-check-before-a-running-cluster-takes-its-third-instances)
shows the room before an Update.

**An Update waits while a powered-off worker is still listed.** Before it asks
the gate, the block reads every node the report lists, and one that reads not
Ready holds the rollout of every zone. The status names it, as in "the newest
node report reads node X not Ready". The way on depends on the worker:

- A worker that can start again: power it on. The Update goes on once its node
  reads Ready.
- A Cloud worker that cannot: delete its server in Hetzner. On a cluster that
  runs the autoscaler, the retirer then
  [deletes the Node object](#how-the-cluster-autoscaler-scales-a-cloud-pool),
  and the Update goes on. Without the autoscaler the Update creates the worker
  again, and goes on once the new one reads Ready.
- A dedicated server that cannot: repair it. The Update waits until its node
  reads Ready.
- A worker that runs but is short of disk, which the report also reads as not
  Ready: free its disk.

The retirer never deletes the server of a location's only worker by itself. So
when that worker is powered off, the Update waits until someone acts.

A location that is down as a whole holds an Update too. Its etcd member, and on
a cluster that hosts the platform its OpenBao member, do not serve, and the
gate wants every listed member to. The Update goes on once the location is
back.

A release the kit renders while a location's only worker is powered off spreads
each part over the locations as before. The instance of that location waits as
Pending until the worker runs again, and the others serve, as
[How the release counts the zones](#how-the-release-counts-the-zones) says.

Harbor's database and Harbor's Redis each run one instance in each location and
elect the one that writes. While Harbor is switched on, **a location without a
worker therefore holds an Update until you act**. The status says which object
waits, as in "StatefulSet harbor/harbor-redis-ha-server does not read Healthy",
and which location is empty, as in "location nbg1 has no Ready worker, so power
its server on or add a worker there".

Tests on simulated providers show an Update going on past an instance that
waits, and tests on written node reports show when the gate holds. Nobody has
read either on a live cluster yet.

The gate holds in every case it cannot judge:

- The report carries no `ready` for one of the Deployment's pods, as a report
  from an earlier kit release does.
- The report left out the list of the component's objects, which it does when
  its body would pass its size limit.
- A Ready worker reads no zone yet.
- Kubernetes has not replaced the instance of a lost worker yet. It does so
  about six minutes after the worker stops answering. From then on the gate
  reads past the old instance, which stays listed as terminating until the node
  answers or is removed.
- A burst worker, which takes no kit pod, stands in the missing location, since
  the gate counts it as a worker.

A block passes the release's manifests in the `Components` field of the
`noderollout.Rollout` and of the `noderollout.Baseline`. Without them the gate
passes no waiting instance. `noderollout.NamesWaiting` writes the sentence.

One step of an Update still waits for every instance. A new Istio release goes
out in two halves, and the second follows only once istiod's Application reads
Healthy. The status names the location an istiod instance waits for.

A zone's Job can complete with a node of the zone still behind, for example when
a node came back on its old release. The block then runs the zone again, and
the new Job records what serves as it starts. So before the rerun the block
reads the gate against what the first Job recorded. While that gate fails, the
block keeps the first Job's file and names the failed check, so a member the
first run took down never drops out of the gate.

A block refuses a release whose Kubernetes, the `KUBERNETES_VERSION` that
`tools/tools.env` pins, is another minor release than a node's kubelet runs,
such as v1.38 against v1.37, before it commits any Job. The refusal's class is
`kubernetes-minor-jump`, and its reason names both releases. A minor release
moves every control-plane node before any kubelet, which a rollout of one zone
at a time does not do. A patch release within the running minor, such as
v1.37.1 to v1.37.2, moves through the zone rollout: `Rerender` renders each
node's configuration on the pinned release, whose images alone the cluster's
mirror serves, and Talos applies the new kubelet and control-plane images
without a reboot. `Rerender` refuses a node on another minor with
`nodeconfig.ErrKubernetesMinorJump`, and `machine-config` exits 3 on it, as on
a setting a node takes only at reboot. A running configuration that holds no
KubeletConfig document is refused with a plain error naming the kubelet, since
its Kubernetes release is unread rather than another minor.

A block likewise refuses a release whose Talos, the `TALOS_VERSION` that
`tools/tools.env` pins, is another minor release than a node runs, such as
v1.15 against a node on v1.14. The zone rollout moves patch releases only. The
configuration it applies is written for the pinned minor's Talos contract, the
set of settings and documents that release reads, and a node on another minor
does not read them all. The refusal's class is `talos-minor-jump`, and its
reason names the pin, the node and the release it runs. A node on a later patch
release of the pinned minor counts as behind and moves to the pin, as a node's
kubelet does. So a kit release that pins an earlier patch moves every node back
to that patch.

A block also refuses a release whose Istio is more than one minor release from
the Istio the cluster runs, such as 1.32 against a cluster on 1.30, before it
commits the release's components to the cluster repository. Istio upgrades its
control plane, istiod, and its data plane, istio-cni and ztunnel, one minor
release at a time. The block reads the Istio the cluster runs from the image
list of the newest node report. Of the images the release's istiod, istio-cni
and ztunnel name, it takes the tag farthest from the release. The refusal's
class is `istio-minor-jump`. Its reason names both Istio releases, the image
that runs the older one, and the kit release to take first.

The block judges only a release that changes the Istio images on the cluster
repository's main branch. A refused release still lets the block replace a lost
server first, as the Kubernetes and Talos refusals do. While the newest report
lists none of those images, or was made before the newest server, the block
commits nothing and names why. It then waits for the next report, which starts
the next run, rather than retry on its own.

A release that moves Istio commits istiod before the node agents, istio-cni and
ztunnel, because Istio supports no data plane on a newer release than its
control plane. The block commits a release to the cluster repository, which the
cluster's Argo CD applies, as
[How a running cluster takes a release's components](#how-a-running-cluster-takes-a-releases-components)
explains. Each component there is one Argo CD Application, the unit Argo CD
applies from one directory. The first commit carries istiod and every other
changed file, and holds the node agents' files back. The block commits those
files once one [node report](#what-the-node-report-carries) shows istiod
running the release. That report must pass four checks:

- Its node began the read after main's head was committed. Main's head is the
  newest commit on the cluster repository's main branch. The block takes that
  time from the report's `madeAt`, and from when the platform received the
  report only when the report carries no `madeAt`.
- Its image list holds istiod's image on the release's tag.
- `component-istiod`, the Application that applies istiod, names main's head as
  its `revision`, the commit Argo CD last compared it against, as
  [the section on revisions](#how-the-report-names-the-revision-each-application-was-compared-against)
  explains. The report reads the Applications before the pods, so a health
  read on an earlier commit could sit beside the release's istiod image. A
  later commit that changed nothing but
  [the request for a node report](#how-a-step-asks-for-a-node-report-at-once)
  leaves the commit before it good for this check and for the first one.
- That Application reads three things. Its sync reads Synced, so the cluster
  holds what main's head states. Its health reads Healthy. The phase of its
  last sync, the `operation` the report carries for each Application as the
  same section explains, reads Succeeded, so Argo CD's last apply of it ended
  without an error.

Argo CD reads the istiod Deployment Healthy once its rollout has finished. Every
replica then runs the newest template and is available, and the Deployment
counts no replica of an earlier template, as `pkg/health/health_deployment.go`
in Argo CD's gitops-engine checks. Kubernetes counts no failed pod as a
replica, as `IsPodActive` in `pkg/controller/controller_utils.go` shows. A pod
the kubelet evicted has failed, so it does not hold the node agents back while
the report still lists it on the earlier tag.

Until a report passes all four, the block's status names the wait on istiod.
The next report starts the run that commits the held files, so nobody sends a
second [Update](#how-an-update-reaches-each-nodes-configuration), the step that
moves a running cluster to a newer kit release. A cluster's first build, and a
release that changes no Istio image, commit in one commit. The order lives in
the step that commits a release, `istioStep` and `holdNodeAgents` in
`operator/robotcluster/rollout.go`. Argo CD cannot keep this order itself,
since it orders objects only inside one Application.

The block judges every node in a zone that the newest report lists, as well as
the servers it created, since a zone's Job changes every node that carries the
zone's label. Such a node is refused or counted behind like any other, and
while the report reads it not Ready no zone starts, since the Job could not
change it. A node that carries no zone label is left out, since no zone's Job
changes it.

A node that takes a replaced node's place boots from the snapshot an install
built, so it runs that install's release until the rollout reaches it. A block
that rolls the release out sets `Plane.RollsOutMachineConfig`, and the plane
then ends a node's or a Cloud worker's replacement only once a node report
reads every node on the release. The rollout waits on no such replacement:
`Plane.RolloutBlockers` leaves out a node's replacement whose successor serves,
and `pools.HoldsRollout` holds the rollout only until a worker's successor
reads Ready, so neither waits on the other.

`Job` renders nothing unless the newest node report shows every etcd member
serving since the block's Update began, the step that changes a running
cluster. The block passes the guard that judges it, the same one the member
removals take, so the refusal names the member that is not serving.

A control plane of one node has one etcd member, and changing it leaves no
other member serving. The guard counts only the members a change leaves, so
`Job` asks it to judge that set as one with no redundancy. `Job` then checks
the member's own reading, and renders the Job only when a report made since
the Update began reads that member serving. Otherwise it refuses with the
guard's class `redundancy-below-minimum`, naming that reading.

The Job's script, `noderollout/scripts/apply-machine-config.sh`, then works in
this order:

1. It lists the nodes of its zone and leaves out each one whose
   `mitstack.dev/machine-config` annotation names the release already, whose
   `kubeletVersion` reads the pinned Kubernetes and whose `osImage` reads the
   pinned Talos, so an Update sent again after a stopped rollout changes only
   the nodes it had not reached. A Cloud worker whose annotation names the
   configuration of the release's worker image counts as naming the release.
2. It reads each remaining node's configuration through the Talos API and
   renders the next one with `machine-config`. For each node on an earlier
   Talos it asks Talos for the node's platform and picks the installer the kit
   pins for it. When any node would take a setting only at reboot, or runs on
   a platform the kit pins no installer for, the Job exits 3, naming the node,
   before any node changes. Its pod failure policy fails the Job on that code
   without a retry, since a retry renders the same refusal.
3. It changes one node at a time, the control-plane nodes first. Before each
   node it waits on the disruption budgets. A disruption budget caps how many
   of an app's pods may be down at once. OpenBao's budget lets one of its
   three members be down. The drain before an upgrade evicts through the
   budgets and stops the Job when a pod stays past `DRAIN_WAIT_SECONDS`, so the
   Job first waits until the previous node's pods serve again.
   - A budget that Kubernetes has not yet worked out since it changed is
     waited on until Kubernetes has, and is then judged as below.
   - A budget that allows no disruption now but can once its pods serve is
     waited on until it allows one.
   - A budget that can never allow a disruption, such as one that keeps every
     pod of a one-pod app, is not waited on, since waiting would gain nothing.
     The drain then stops the Job at a node that holds such a pod. The Job's
     log names the budget at each node.
   - A budget that covers no pod is not waited on, since a drain evicts
     nothing it keeps.
   - A budget deleted while the Job waits on it is taken as keeping nothing.

   At each node, all the budgets together get `UPGRADE_WAIT_SECONDS`, and once
   that time is spent each remaining budget is still checked once. A budget
   that does not allow a disruption in time stops the Job before that node.
   The stop names the budget and the node, and quotes what `kubectl` answered.

   Next it follows Talos's watch of the etcd service until etcd reads healthy on
   every control-plane node. It applies the node's configuration with
   `talosctl apply-config --mode no-reboot` and follows `kubectl wait` until
   the node names the release and its kubelet runs the pinned Kubernetes. A
   node on an earlier Talos is then upgraded in five steps:
   1. `kubectl drain` cordons the node and evicts its pods through their
      budgets, all but the Job's own pod, which carries the label
      `mitstack.dev/rollout=machine-config`.
   2. The annotation `mitstack.dev/upgrading-talos` on the Node object is set
      to the pinned Talos release.
   3. `talosctl upgrade --drain=false --wait=false` installs the node's
      installer and starts the reboot.
   4. `kubectl wait` follows the node until its `osImage` reads the pinned
      Talos.
   5. The node is uncordoned, and the annotation is taken off.

   Last, the Job waits until the node reads Ready. It goes on as soon as each
   change lands rather than on a timer. A node that does not name the
   release, run the pinned Kubernetes or read Ready within
   `NODE_WAIT_SECONDS`, or does not run the
   pinned Talos within `UPGRADE_WAIT_SECONDS`, stops the Job before the next
   node. So does any call to Kubernetes or the Talos API that does not answer
   within `NODE_WAIT_SECONDS`, a watch that reads the etcd service destroyed,
   and a watch that fails. The Job's message quotes what the watch wrote to
   its error stream, both when the watch fails and when etcd never reads
   healthy in time.

   The Job hands `talosctl upgrade` the installer by its digest alone, without
   the tag the kit pins beside it. Talos stores the image it pulls under that
   name and looks the installer up by the exact name it is given, so a name
   that also carries the tag reads as not found. Everywhere else, the kit
   names the installer by tag and digest.

   The Job's pod may run on the node it upgrades, and on a cluster with one
   control-plane node it always does. The drain leaves that pod running, and
   the node's reboot ends it. The pod has no other node to move to, so
   everything else on that node, CoreDNS among it, waits for the node to come
   back. The Job's pod tolerates the cordon, so the Job's next pod runs on the
   cordoned node and finishes it:
   - A node that carries `mitstack.dev/upgrading-talos` and runs the pinned
     Talos is uncordoned, and that annotation is taken off, before anything
     else.
   - A node that carries `mitstack.dev/upgrading-talos` and still runs an earlier Talos is
     waited on until it runs the pinned one, then released the same way,
     without a second drain or upgrade. When it still runs the earlier Talos
     after `UPGRADE_WAIT_SECONDS`, its upgrade never started or Talos rolled it
     back. The pod then uncordons it, takes the annotation off and stops, so
     the Job's next attempt drains and upgrades it afresh.
   - A node on the pinned Talos without the annotation is never drained, and a
     cordon a person set on it stays.
   - A node on an earlier Talos that a person cordoned is drained, upgraded
     and uncordoned, as `talosctl upgrade` does.

   When the drain, the annotation or the upgrade call fails, the Job
   uncordons the node unless it was cordoned before, takes the annotation
   off, and stops.

   The Talos identity's Secret names the `talos.default` Service as its
   endpoint, which a pod finds through CoreDNS. CoreDNS is not running while
   the only node is cordoned, so the Job copies that talosconfig into its
   memory-only folder and points it at the control-plane nodes' addresses,
   which are where the Service leads.

   A call to Kubernetes or the Talos API that fails within its
   `NODE_WAIT_SECONDS` stops the Job too. The pod's log then holds the tool's
   whole error, and last the stop, which names the tool's exit status and ends
   with a one-line quote of that error. A quote longer than 200 bytes keeps its
   first and last 96, joined by ` ... `. A failed kit Job's message is the end
   of its pod's log, and the node report keeps the last 256 bytes of it, so the
   quote survives that cut. Only a call that runs out its `NODE_WAIT_SECONDS`
   says it did not answer.

The Job prefers a control-plane node outside its own zone, since an upgrade
reboots the node it runs on. A pod that a reboot evicts counts against no
retry, and the next pod leaves alone each node that already runs the release
and the pinned Talos. Any other failure retries up to three times.

The Job gives its script three waits from constants in `noderollout`: 300
seconds as `NODE_WAIT_SECONDS`, 600 seconds as `DRAIN_WAIT_SECONDS` and 900
seconds as `UPGRADE_WAIT_SECONDS`. A pod that asks for a long time to stop, so
it can finish the work it holds, has the ten minutes of a drain for it. It
sets `activeDeadlineSeconds` from them too. `noderollout` counts, in the script
itself, the calls each wait bounds, so a call the script gains raises the
deadline. The deadline covers each of those calls at each of the zone's nodes
behind, in every attempt, plus ten minutes an attempt for its pod's start and
the delay before a retry. Past it Kubernetes fails the Job, so a rollout that
hangs ends rather than holding its zone forever.

A zone's Job is named `mitstack-machine-config-`, the first twelve characters
of the release's digest, and the zone. `Job` refuses a zone whose Job name
would be longer than the 63 characters Kubernetes takes, naming the zone.

The Job fails when it refuses the release with exit 3, uses up its retries or
runs past its deadline.
The cluster's status then reads unknown. It names the nodes not yet on the
release's configuration or the pinned Talos and quotes the message the failed
pod left, such as the setting a node takes only at reboot.

The configurations the Job writes hold the cluster's keys, so they sit in a
memory-backed volume, are deleted as soon as they are applied, and are never
printed.

## How a block drives the Cloud control plane

The Cloud control plane is the part of a cluster that runs on Hetzner Cloud
servers: one or three Talos nodes, which run Kubernetes itself, and a gateway
in each node's location, a Cloud server that gives
the nodes their only route out and serves them their images and manifests. The plane builds
the nodes from the cluster's own snapshot, a Hetzner disk image that a
short-lived builder server writes and that holds every key of the cluster.

The platform calls a block's verbs, such as subscribe, and gives each call
two minutes, while a control plane takes far longer to build. So
`controlplane.Plane` keeps no state of its own. Every resource it creates
carries the labels `mitstack.dev/block`, `mitstack.dev/subscription` and
`mitstack.dev/role`. The roles are `gateway`, `builder`, `node`, `image` for
the snapshot, `worker-builder`, `worker-image`, `serving`, `api` and
`ingress`. Each call reads the labels back and takes
the one change still missing, such as creating the firewall once the network
exists. A block names its plane once per call, from its own id and the
subscription. `calls` is a `controlplane.Calls` holding the block's HTTP
client and its poll schedule. A block on block-kit takes both from that kit's
`capabilities/hetzner/cloud` package:

```go
calls := controlplane.Calls{HTTP: cloud.HTTPClient(), PollBackoff: cloud.PollBackoff}
plane := controlplane.Plane{
	API:               controlplane.NewAPI(token, "hcloud-hrobot-talos-cluster", calls), // token: the app's Hetzner Cloud API token
	Block:             "hcloud-hrobot-talos-cluster",
	Subscription:      "sub_0123456789ab",
	AppName:           "shop",
	Size:              3,                         // 1 or 3 control-plane nodes; 0 builds 3
	ServerTypes:       []string{"cx23", "cpx22"}, // in order of preference; each node takes the first whose disk holds the cluster's snapshot
	Boundary:          "mitstack-hcloud-hrobot-talos-cluster", // separates the parts of the gateway's user data
	PlatformURL:       "https://api.mitstack.dev",             // where every node registers and reports
	ReportProofScript: reportproof.TokenRequestScript,         // block-kit's script that signs each node report
	RepoURL:           "https://github.com/acme/shop-cluster", // the Git repository Argo CD applies to the cluster
	Installed:         install,                                // the block's own func(ctx, controlplane.Network, nodeconfig.Cluster, gateway.CA) error
	GatewayCA:         kept,                                   // the CA the block keeps, nil before the install
	Upgrading:         operation == "upgrade",                 // starts replacing gateways built from an earlier list
	ReadGateway:       readGateway,                            // reads a gateway from the newest node report since a time
	ReadReport:        readReport,                             // returns the newest node report since a time, for removals and kept images
	AwaitReport:       awaitReport,                            // asks the cluster for a node report now, or once a gateway serves
	Guard:             guard,                                  // block-kit's redundancy guard, judging every removal
	Notify:            emitEvent,                              // receives each certificate, route move, power-on and deletion
	ReplaceNodes:      replace,                                // the locations whose node a confirmed upgrade replaces
	Removals:          removals,                               // the block's two functions that list and write a member removal in the cluster repository
	Records:           records,                                // what the upgrade's call records beside the plane, such as pools.ReplaceWorkers
	AppsOnWorkers:     true,
	WorkerAddresses:   []string{"10.0.1.2"}, // the Robot worker's address in the network's vSwitch subnet

	RollsOutMachineConfig: true, // the block gives each running node the release's machine configuration
}
st, err := plane.Read(ctx)
```

`ServerTypes` lists the server types of the control-plane nodes and the
builders by preference, so one sold-out type does not stop a node. Each builder
takes the first type Hetzner can order in its location at the moment it is
created, through `controlplane.OrderableTypes`, as each gateway does from
`GatewayServerTypes`. A running server keeps its type. When Hetzner can order
none of the list in a location, the call refuses with the class
`server-unavailable`, naming the list and the location.

A node boots from the cluster's snapshot, a saved copy of the builder's disk,
so the snapshot is as large as that disk. Hetzner creates no server from a
snapshot larger than the server type's disk. So each node takes the first type
of the list that Hetzner can order in its location and whose disk holds the
snapshot, through `OrderableTypes.FirstHolding`. With `ServerTypes` set to
`cx33, cx43` and `cx33` sold out in `fsn1` while the builder is created, the
builder runs on `cx43` and its snapshot holds 160 GB. Every node, in each
location, then takes `cx43`, since a `cx33` disk holds 80 GB. Where a node
takes a type later in the list, an event names the types it skipped and the
snapshot's disk. When
no type of the list fits in a location, the call refuses with
`server-unavailable` before it creates that node. The refusal names the
location, the snapshot's disk, and each type's disk or that it is not on sale.

A call then runs in this order:

1. `plane.Refusal(st)` returns a `*Refusal` when the plane's size is one it
   cannot build or differs from the size the cluster was subscribed with, or
   when the labelled resources are ambiguous, such as two gateways. The block stops and answers it as its
   framework's refusal, with the `Class` and `Message` it carries, before any
   change.
2. `plane.EnsureNetwork(ctx, st)` creates the network when none exists and
   returns it.
3. `plane.NextStep(ctx, st, network)` returns the next change with a name,
   such as `create the firewall`, and the block runs it with `Step.Take`. Each
   change waits on one Hetzner action at most.

When `NextStep` returns no change, the work in flight is Hetzner's or the
nodes', such as the builder writing the snapshot. The block answers that the
subscription is still converging, and the platform calls it again later. `Problems` names what is wrong with a
plane that stands, `Outputs` gives the private API endpoint and the ingress
address the block provides, and `Delete` removes everything the labels find.

`Installed` runs once, inside the `NextStep` change that creates the gateway
and the builder, since that change renders the cluster's configuration.
That call is the only moment the cluster's keys exist outside the snapshot,
so a block that adds workers renders them there with
`nodeconfig.RenderWorker`. When `Installed` returns an error, the plane
deletes the gateways and builders it just created, and a later call starts the
install again.

### How the plane waits on a server Hetzner is still changing

Hetzner changes a server through an action, such as `start_server` when it
powers the server on. While an action runs, Hetzner locks the server and
refuses any other action on it. Each call to the plane has two minutes, as
[How a block drives the Cloud control plane](#how-a-block-drives-the-cloud-control-plane)
explains, and an action can outlast the call that sent it. A wait on an
action can therefore span many calls, each of which reads the servers again.

So a server with a running Hetzner action reads as busy, and the plane sends
it no new action. When a call has chosen to power a server on or off, or to
attach it to a network, the plane first asks Hetzner through
`API.RunningAction` which action still runs on that server. That is one read
of the server's actions, and `Plane.Busy` turns the action's name, such as
`start_server`, into what the server is doing, such as "starting".

A call that only waits reads no action at all. Such a call waits for a node
report, which the cluster's report CronJob reads of the cluster and posts to
the platform, or for the Job that moves a Cloud worker's pods off it before
its replacement. `Problems`, the list of what holds the cluster back, is a
call of its own. While an action runs, it reads the action itself and names
the server and what it is doing. Here the builder, the short-lived server
that writes the cluster's snapshot, has the Hetzner server ID 1008:

```text
builder 1008, created at 2026-10-21T12:00:00Z, is starting, since Hetzner still runs its start_server action on it
```

An action can also end after the call lists the servers and before it acts.
So once Hetzner runs nothing on the server, the plane reads that one server
again through `API.GetServer`. When the server's status or its networks
differ from the list, the plane changes nothing in this call, and the next
call lists the server as it now stands. `Plane.Unsettled` holds both checks.
The worker replacement in the `pools` package, which
[How a Cloud worker is replaced](#how-a-cloud-worker-is-replaced) describes,
calls it before it sends a Cloud worker an action.

A block whose tests stand in for Hetzner with their own implementation of
`controlplane.API` adds both reads, `RunningAction` and `GetServer`, to it.

A wait on a busy server ends in one of three ways. Only a build and a gateway
powered back on have a deadline of their own:

- **A build.** A build waits on a busy server only until `BuildDeadline`, 60
  minutes after the builder was created. Past it, the plane deletes the
  builder and refuses the build, naming the server and the action Hetzner
  still runs. The refusal's class is `image-build-failed` for the cluster's
  snapshot and `worker-image-build-failed` for the image the Cloud workers
  boot from. A builder that already finished its build is kept, since it
  holds the cluster's keys until its snapshot exists, and the build waits on.
- **A gateway powered back on.** A gateway is the Cloud server that gives a
  location's nodes their route out, as
  [How the gateways are kept](#how-the-gateways-are-kept) explains. One the
  plane powered back on after an outage is not judged down while Hetzner
  still runs an action on it. The power-on boots the gateway again, so its
  deadline counts afresh: once `gateway.Deadline`, the 77 minutes a new
  gateway has from its creation, has passed since that power-on, the plane
  judges a gateway that is still off down whatever Hetzner still runs. It then
  replaces the gateway once a node report reads the other gateways serving. A
  plane in one location has no other gateway, so it replaces its only one at
  once, and `Unhealthy` names that replacement as a short outage. A gateway
  that runs again after the power-on and does not serve is judged as
  [When a running gateway counts as failed](#when-a-running-gateway-counts-as-failed)
  explains.
- **An action that ends.** An action that finishes lets the work carry on. An
  action that fails leaves the server as it was, and a later call sends the
  action once more. No other wait on a busy server has a deadline, such as
  the wait on a node's or a Cloud worker's power-off during its replacement.
  It lasts until Hetzner ends the action, and `Problems` names the server on
  every call until then.

### How a request reads the Cloud once

One request to a block, such as a single subscribe call from the engine,
often reads its control plane several times. Each `Plane.Read` lists five
kinds of resource: servers, load balancers, networks, firewalls and
snapshots. Each list is a call to the
Hetzner API, and Hetzner caps how many calls it answers in an hour. So a block
can have one request list each kind once.

The block wraps its API with `controlplane.ReadOncePerRequest`. It also passes
a function that finds the request's `controlplane.RequestReads` in a call's
`context.Context`, which is the Go value that carries one request's data from
call to call. The block makes the `RequestReads` with
`controlplane.NewRequestReads` when the request starts. It keeps one state for
each plane selector, so one `RequestReads` serves the planes of one Hetzner
project. In this example
`plane` is the block's `controlplane.Plane`, `token` its Hetzner API token,
the second argument of `controlplane.NewAPI` the name each call to Hetzner
carries in its user agent, and `calls` the block's client and poll schedule:

```go
type requestReadsKey struct{}

readsOf := func(ctx context.Context) *controlplane.RequestReads {
	reads, _ := ctx.Value(requestReadsKey{}).(*controlplane.RequestReads)
	return reads
}
plane.API = controlplane.ReadOncePerRequest(controlplane.NewAPI(token, "hcloud-hrobot-talos-cluster", calls), readsOf)
ctx = context.WithValue(ctx, requestReadsKey{}, controlplane.NewRequestReads())
```

From then on, the plane reads in three steps.

1. The first `Plane.Read` in a request lists the servers, load balancers,
   networks, firewalls and snapshots. A request is one call from mitstack to
   the block, such as a validate, which asks what the block would do before it
   writes anything, or a subscribe, which builds or changes a cluster. That
   first `Plane.Read` keeps the five lists only when every one answered, so a
   failed `Plane.Read` keeps nothing.
2. A later `Plane.Read` in the same request answers from what was kept. Each
   caller gets its own copy, so a caller that changes its copy changes no
   other caller's.
3. Every write through the wrapped API drops what was kept when it starts and
   again when it ends, whether Hetzner took the write or refused it. While any
   write runs, every `Plane.Read` lists and nothing is kept, so no
   `Plane.Read` answers from a list made before a write that has not ended. A
   write is any API method that changes the project, such as `CreateServers`
   or `SetServerLabels`. An API method that only lists or checks something,
   such as `ListServers` or `ServerStarted`, is no write. The wrapper sends
   such a call to Hetzner each time and keeps nothing it returns, apart from
   each location's server types, as described below. A list that
   a write overlapped is not kept either, since it may have run before the
   write took effect.

Two `Plane.Read` calls that run at the same time in one request may each list,
because neither waits on the other's calls to Hetzner.

`AvailableServerTypes`, the server types Hetzner sells in a location, is the
one list method the wrapper keeps. The first call for a location in a request
lists, and every later one answers a copy of that list. A write keeps it,
since what Hetzner sells does not follow the project's own writes. So a Cloud
pool that weighs three waiting pods lists each location's types once. A
context with no `RequestReads`, or one marked by `WithoutRequestReads`, lists
the types on every call.

A context without a `RequestReads`, or a plane whose API is not wrapped, makes
all five lists on every `Plane.Read`. `ReadOncePerRequest` must be the
outermost wrapper around the plane's API, because the function that finds the
request's `RequestReads` lives in that wrapper, and `Plane.Read` can reach the
wrapper only through `Plane.API`. The `API` interface has no method that
returns the API a wrapper holds, so `Plane.Read` finds the read-once wrapper
only when `Plane.API` is that wrapper itself. A plane whose API is another
wrapper around it lists on every `Plane.Read`.

A subscribe can start a background job and leave it running after the block
has answered the request. Such work outlives its request, so it runs under
`controlplane.WithoutRequestReads(ctx)`. That function adds a flag to the
context and keeps everything else the context carries, the request's
`RequestReads` included. When the wrapper serves a `Plane.Read`, it checks the
flag first, and when the flag is set it lists afresh and keeps nothing. When
the wrapper serves a write, it never checks the flag. It finds the
`RequestReads` through the block's function, as it would in the request, and
drops what the request kept, so the request's next `Plane.Read` lists afresh
too.

A block's loop that waits for the Cloud to change, such as a wait for a server
to take its address, calls an API list method on each check, such as
`ListServers`. The wrapper keeps nothing such a call returns, so each check
sees the Cloud as it stands then. A `Plane.Read` in the loop could answer every
check from the request's first list, so the loop would never see the change.

### How a health check reads the Cloud once

This section builds on
[How a request reads the Cloud once](#how-a-request-reads-the-cloud-once).
A request is one call from mitstack's engine to a block, such as one validate
or one subscribe. A kind is one of the five sorts of Hetzner Cloud resource a
plane lists: servers, load balancers, networks, firewalls and snapshots.

mitstack is the platform. Its engine is the service that sends each request to
a block. A block is the program that builds and runs one sort of
thing, here a cluster, and block-kit is the library a block is built on. A
plane is the cluster's control plane on Hetzner Cloud, the
`controlplane.Plane` a block reads and changes. A read is a `Plane.Read`,
which lists each kind once. A `RequestReads` keeps those lists so the next
read can reuse them. A write is a Hetzner Cloud call that creates, changes or
deletes a resource, such as creating a server. A write overlaps a list when it
starts or ends while the list is being fetched. An overlapped list is never
kept, since it may miss what the write changed.

A subscription is one cluster a user subscribed to, named by its subscription
id. Its resources include its Hetzner Cloud servers, its network, and any
dedicated server, which is a Hetzner Robot machine rather than a Hetzner Cloud
server. The engine checks a subscription's health by sending the block one
validate request per resource. A validate asks what the block would do before
it writes anything, so it writes nothing, and the engine reads each answer as
that resource's health. The engine creates a check id for each health check
and puts it on every request of that check. block-kit hands the id to the
block in `events.Envelope`, the record of which subscription, resource and
operation a request is for, as `CheckID`. Only the requests of a health check
carry a check id; a subscribe, which builds or changes a cluster, an update,
which changes a built one, and an unsubscribe, which deletes it, carry none.
With reads kept per request, a check would list each kind once for every
resource it checks.

`controlplane.CheckReads` lets the requests of one check share one
`RequestReads`. For each subscription it keeps the reads of one check, called
the subscription's kept check: the check whose request `CheckReads` saw most
recently for that subscription. Its method
`For(subscription, checkID)` takes a subscription id and a check id, and
returns the reads a request uses, in three cases.

1. A request whose check id matches the subscription's kept check gets that
   check's reads, so it lists nothing the check has already listed.
2. A request with a new check id gets fresh reads, which replace the kept
   check's. So the new check lists afresh, the old check's lists are gone, and
   no list outlives its check.
3. A request with no check id gets reads of its own and drops the
   subscription's kept check, so the next request of any check starts with
   fresh reads. A context that carries no request, such as a background
   job's, counts as a request with no check id.

The `operator/robotcluster` package of this repository, which builds a cluster on
Hetzner Cloud with any dedicated servers it names, wires this in through
`ReadOncePerRequest`. `ReadOncePerRequest` wraps the plane's Hetzner Cloud API
so the plane's lists are kept. It takes a function, `readsOf`, that the
wrapper calls to find the current request's reads. Each plane the package
builds knows the subscription id it was built for. The first time a request
calls `readsOf`, the function calls `For` with that subscription id and the
request's `CheckID`. The function remembers that result in the request's
context, so every later call in the same request returns the same reads. A
context that carries no request remembers nothing, so each call there counts
as a new request with no check id.

Writes come from requests such as an update, or from a background job, while
a validate writes nothing. Every write, whichever request makes it, clears the
lists of the subscription's kept check at the write's start and again at its
end, the kept network list included. So if an update
creates a server while a health check runs, that check's next request lists
afresh and finds the new server. Each subscription keeps its own check, so two
subscriptions never share a list, even with the same check id. The engine
sends a check's requests one at a time, but `CheckReads` does not enforce it.
If two requests of one check run at the same time, each may list, since
neither waits for the other's lists. An idle subscription's last check keeps
its lists in memory until the subscription's next request or its unsubscribe,
and they are served only to requests that carry that check's id.

Some checks need only the network. The cluster records which dedicated server
it runs in labels on its Hetzner Cloud network, since the network is what
joins that server to the cluster. So the check of a dedicated server reads
those labels and no other kind. For such a check, `controlplane.Plane` offers
`Plane.ReadNetworks`, a narrower read beside `Plane.Read` that lists the
networks alone.

A whole `Plane.Read` keeps its lists only when every list answers and no write
overlaps them. `ReadNetworks` keeps its own network list apart from those
lists, in the same `RequestReads`, unless a write overlaps it. A later
`Plane.Read` in the same request or check takes that kept network list instead
of listing networks again. If any other list of that `Plane.Read` fails, it
keeps none of its own lists, but the network list that `ReadNetworks` kept is
not discarded. So the dedicated server's check gets the same answer it would
get if no other list had failed, and a failed server or snapshot list never
turns its verdict unknown.

### How many control-plane nodes a plane runs

`Plane.Size` is how many control-plane nodes the plane runs, 1 or 3, and a
plane given none runs 3, as every cluster built before the size was a choice
does. Three nodes keep etcd, Kubernetes' store, serving while one is down,
since two of the three members still agree. One node holds one etcd member,
so a lost node stops the cluster until a replacement comes back.

`Plane.NodeLocations` gives the locations the plane builds in:

| Size | Nodes | Gateways | What else changes |
|---|---|---|---|
| 1 | One in `fsn1` | One in `fsn1`, at `10.0.0.2` | Every node, the node report and the gateway CA name the one gateway. CoreDNS keeps the Deployment Talos created, and the labeller names the one node |
| 3 | One in each of `fsn1`, `nbg1` and `hel1` | One beside each node | Nothing: the plane is the one a cluster built before the size was a choice runs |

The network records the size at its creation under the label
`mitstack.dev/control-plane-size`, and a network created before the size was
a choice reads as 3. `Plane.Refusal` refuses a size other than the recorded
one with the class `control-plane-size-fixed`, naming the recorded size, so
an upgrade never rebuilds a cluster in another shape. It refuses a size other
than 1 or 3 with `invalid-param`. It refuses one node for a plane that hosts
the platform with `restore-drill-missing`, naming the ADR 0125 restore drill,
since OpenBao's data would then sit on that one server alone.

A block reads the size from its request with the operator module's
`operator.ControlPlaneSize`, which the section on
[the operator module](#how-an-operator-shares-its-start-up-and-repository-code) describes.

### How the nodes reach the API when a location is lost

The API load balancer runs in `fsn1` alone, so a cluster with a node in each
location has further ways to its API. Each control-plane node runs an API
server, and its own private address is its location's internal entrance to the
API. `controlplane.NodeAddresses` fixes that address: `10.0.0.99` in `fsn1`,
`10.0.0.97` in `nbg1` and `10.0.0.98` in `hel1`.

- A worker's API endpoint is the name `kubernetes-api.mitstack.internal`. Its
  configuration gives that name four addresses, the load balancer's and each
  control-plane node's. The kubelet and Cilium reach the API through KubePrism,
  the API proxy Talos runs on each node. Its source code shows that it tries the
  name's addresses in turn for each new connection. So a new connection waits
  about four seconds on a load balancer that does not answer before it tries a
  node. No failover has measured that yet.
- A control-plane node keeps the load balancer's address as its endpoint. Its
  proxy also tries the API server on the node itself.
- Each API server's certificate names all four addresses.

A cluster built before the addresses were fixed keeps the address each node
has. The rollout Job hands each running node the control-plane nodes' own
addresses beside the fixed ones, with no reinstall. The Job that builds the
autoscaler's worker image runs only once every node has them, and reads them
from a control-plane node, so a later worker boots with them.

Such a cluster may hold a fixed address on another server or load balancer. On
every cluster the plane therefore creates a new control-plane node stopped and
off the network. It reads which server or load balancer of the project holds
the address, and joins the node at an address Hetzner picks when one does. An
event then names the holder. The new node boots only once it has its address.

### How a cluster that never enrolled takes a new release

This section builds on
[How a block drives the Cloud control plane](#how-a-block-drives-the-cloud-control-plane),
which says what the plane, its nodes, gateways, builder and snapshot are. A
block is the program that keeps one cluster as its owner declared it, and the
platform is the service that runs the block and keeps what the cluster
reports. Each time the platform calls a block's verb, the block asks
`Plane.NextStep` for the one change still missing and makes it, as that
section's call order shows. An Update is the
verb call that moves a cluster to the kit version the block now carries, and
it may also name nodes or Cloud workers to replace. A Retry runs the same
calls again after one failed.

A node report is what a cluster says about itself: which nodes are Ready,
which images they run, and what each gateway serves. A CronJob inside the
cluster sends one to the platform every five minutes, and the platform keeps them.
Before the first one, the cluster enrols. Each install hands the cluster a
one-time enrolment token, and the cluster's `mitstack-enrolment` Job spends
it with the platform, which records the time.

A cluster that never enrolled sends no report. The plane changes a running
node only through what a report reads back. The rollout of a release and a
node's replacement both wait on a report, and an Update's gateway replacement
refuses to start without one. The replacement gateway keeps serving the
images the cluster runs, and only a report lists them. So the nodes of such a
cluster keep the release they were built from.

A release here means the digest of the kit's tools image, which carries the
machine configuration the nodes run. A new kit version brings a new release
only when it moves that image. The cluster's Talos keys live only in its
snapshot and are never read back from a running node. So the plane cannot
write a new configuration to the nodes it has, and only a new install can
bring a new release.

The plane therefore builds such a cluster again from the release it renders
now, in these steps:

1. The builder, the cluster's snapshot and each node carry the label
   `mitstack.dev/image-release`, the release the image was built from. Its
   value is the release's digest hashed with SHA-256 and the hash written in
   lowercase base32, since a Hetzner label value holds no colon.
2. `NextStep` runs `reinstallStep` before any of its other steps, and before
   an Update records what it asks for, since the Update's gateway replacement
   would otherwise refuse the cluster first for want of a node report.
   `reinstallStep` starts a rebuild only when every condition in the table
   below holds. A rebuild replaces every server an Update would replace, so
   nothing the Update asked for is left undone.
3. The rebuild's first step writes the label `mitstack.dev/reinstall` on the
   cluster's Hetzner network, its record that a rebuild is under way. The
   same step takes off the network's labels for work begun on the earlier
   servers. Those are records of the replacement of a node, of a failed
   gateway or of a Cloud worker, the removal of a Cloud worker, the wait for a
   gateway gone from its location, and an Update of the gateways. The step
   sends one event, a message the block passes on to the platform, which
   names the newest node's creation time, the node built from another release
   and, in words, the work it ends.
4. Each later call asks the platform again, through the plane's two readers
   `Plane.ReadReport` and `Plane.ReadEnrolment`, whether it holds a node
   report or an enrolment for the cluster. If it holds neither, the call
   deletes one server: the Cloud pool's workers, then the nodes, then the
   gateways. These deletes do not ask `Plane.Guard`, the check the plane runs
   before it replaces a node, gateway or Cloud worker of a running cluster,
   for example that a majority of the etcd members keeps serving. That check
   learns which servers serve from node reports, and this cluster sent none.
   The deletes also leave each node's etcd member registered, since the whole
   etcd cluster goes with the nodes.
5. Once no Cloud worker, node or gateway is left, each later call deletes one
   etcd removal file from the cluster repository, the Git repository whose
   files Argo CD applies to the cluster. An etcd removal file is a manifest
   whose Job removes a named node's etcd member, and the plane writes one
   there when it replaces a node.
   A new node takes the old node's name, so a file left behind would remove
   the new node's member. The last call takes the `mitstack.dev/reinstall`
   label off the network.
6. If either reader finds a report or an enrolment at a later call, or the
   block passed only one reader or none, the plane takes the
   `mitstack.dev/reinstall` label off at once, keeps the servers left and
   says so in an event.
7. With no gateway and no node, the install deletes the builders and the
   earlier snapshots and installs from this release. That mints new keys, a
   new certificate authority for the gateways and a new enrolment token. Only
   the first gateway the install builds, in `GatewayLocation`, carries the
   step that starts etcd, and a gateway built later carries none, so etcd
   starts once. The network, the firewall and the load balancers stay. The
   gateways come from the new install as well, since the new nodes trust only
   gateways signed by the new certificate authority.

The plane builds a cluster again only when all of these hold:

| Condition | Why |
|---|---|
| The block passes both readers. `Plane.ReadReport` answers the newest node report the platform holds, and `Plane.ReadEnrolment` answers whether the platform recorded an enrolment | A block without both cannot tell a cluster that never enrolled |
| The cluster does not host the platform itself. The shared `operator/robotcluster` wiring passes no `ReadEnrolment` for a cluster that does | A rebuild would lose the platform's own state, which only that cluster holds |
| Every worker is a Hetzner Cloud server, so `Plane.WorkerAddresses`, the addresses of dedicated servers joined as workers, is empty | An install on such a plane installs that dedicated server again too |
| The newest node is at least `controlplane.EnrolmentGrace` old, two hours and fifteen minutes | The admin credentials an install issues last two hours, and three report intervals of five minutes cover a late first report |
| A node carries another release's label, or none | A node built from this release would be built again identically, so the plane never repeats a rebuild for one release |
| The platform holds no report and no enrolment for the cluster | The platform keeps the two records apart, so one lost record alone never deletes a cluster. A failed read fails the call. So does an answer whose `reports` or `enrolledAt` field is missing, or a report with no `receivedAt` |

A cluster that an earlier kit version built carries no
`mitstack.dev/image-release` label, so once its newest node is past the
grace, each call asks the platform. A reporting cluster is answered by its
first report and goes on to the plane's usual steps. While the platform
cannot be read, such a cluster fails each call before the plane's other
steps, and nothing is deleted. The kit fails the call rather than skip the
check, so an unreadable platform shows as an error and never as a cluster
left alone in silence.

The `mitstack.dev/reinstall` label lets an interrupted rebuild carry on.
Without that label, a call after the nodes are deleted would boot a node from
the earlier snapshot.

A cluster that starts reporting while its nodes are being deleted keeps the
nodes left, but the etcd members of the deleted nodes stay registered. With
one node of three deleted, etcd keeps a majority of its members and goes on
serving. With two of three deleted, it stops.

`controlplane/reinstall.go` holds the step and its conditions.

### Which public address a load balancer holds

A Hetzner load balancer's public interface is the switch that lets it take
traffic from the internet. The plane creates each ingress load balancer with it
on. It turns it off on the API load balancer, which then serves only the private
network.

The state `Plane.Read` returns holds each load balancer as a
`controlplane.LoadBalancer`. Its field `AssignedPublicIPv4` is the public IPv4
address Hetzner returns for it, and `PublicInterface` says whether the interface
is on. The plane reads them from `ipv4.ip` and `enabled` in the `public_net`
object Hetzner's Cloud API returns. It keeps the address whether or not the
interface is on. On one test cluster Hetzner still returned the addresses of an
ingress load balancer while its interface was off. The API load balancer has not
been read that way.

When Hetzner returns an address for the API load balancer, a block reports it as
a public address. Whether the load balancer answers there from the internet is
untested, so the block leaves that answer to the platform's scan.

A person can turn an ingress load balancer's public interface off in Hetzner's
console, and only a person turns it on again, because the plane never does.
An Update finishes all the same. It replaces every gateway and gives each node
the release's machine configuration. `Unhealthy` then names each such load
balancer and its location with the cause `CauseIngressInterfaceOff`, until the
interface is on.

As long as Hetzner returns the load balancer's address, that address stays in
`publicIpByLocation`, on every Ingress and in each gateway's port 80 rule.
Visitors then find it again once the interface is on.

An ingress load balancer for which Hetzner returns no address holds the Update,
whether its interface is on or off. The Update does not finish, the machine
configuration's rollout does not start, and the status names the load balancer
and its location. A new gateway could not be told the address, so while a
gateway is still to be replaced, the Update refuses before it deletes the first
one.

A Subscribe of such a cluster waits too, whichever location the load balancer is
in. Earlier releases failed it instead when the address in `fsn1` was missing.
While nothing else on the cluster needs a change, the waiting Subscribe writes
nothing to Hetzner or to the cluster's repository. It names the load balancer
and its location, and finishes once the address is back. A person has to repair
the load balancer at Hetzner, since the plane never switches a public interface
on.

## How the gateways are kept

Each location runs one gateway at a fixed private address: `fsn1` at
`10.0.0.2`, `nbg1` at `10.0.0.248` and `hel1` at `10.0.0.249`. Every node
trusts all three, and the network's default route goes to one of them. A
gateway is immutable. Nothing reaches it after its first boot, and a change of
the pinned image list replaces it.

The gateway CA carries critical name constraints that permit those three
addresses and no host name. `Installed` hands the block the CA, key included.
The block keeps it in its own store and passes it back as `Plane.GatewayCA`.
Without the CA, the plane refuses to build a gateway, with class
`gateway-ca-unknown`.

A gateway serves when Hetzner reads it running at its address and the newest
node report since its creation reads its mirror answering. A gateway no report
has read does not serve. `ReadGateway` gives the plane that reading, with `At`,
the time it was taken, which `report.GatewayReadAt` reads: the outside probe's
`probedAt`, else the body's `madeAt`, else the time the platform received the
report. The route is a problem only while its gateway is off its address, a
report reads its mirror failing, or the gateway is gone since its last report.
A gateway no report has read yet is no problem, since a new cluster sends its
first report only once it is built.

A gateway is gone once the last report that read it serving is older than
`ReportSilence`, 14 minutes, and Hetzner's metrics hold no sample of its
processor for the last five minutes. Old reports alone never move the route,
since reports also stop when only the platform is unreachable. A gateway whose
server runs while its system hangs still has samples, so only
[the route keeper](#what-moves-the-default-route-off-a-lost-gateway) moves the
route off it. Each call does one of the following, as the cluster needs:

1. It moves the default route off a gateway that does not serve, to one that
   does, by deleting the route and adding it again.
2. It powers a stopped gateway back on, once in each outage.
   [When a running gateway counts as failed](#when-a-running-gateway-counts-as-failed)
   says when an outage is over.
3. It replaces one gateway built from an earlier list, once the upgrade's own
   call, with `Upgrading` set, has marked the network with the label
   `mitstack.dev/gateway-upgrade`, which holds the digest of this release's
   list. That call writes the mark before any other step, in the one write
   that also records each node the upgrade names, as
   [the section on node replacement](#how-a-control-plane-node-is-replaced)
   describes. It takes first a gateway that does not serve, since replacing it
   takes nothing from those that do. It moves the route off the old gateway to
   one that serves, leaving it where it is when none does, and labels the old
   gateway with the time its replacement began, `mitstack.dev/removal-began`,
   and the digest of the list it is replaced for, `mitstack.dev/removal-for`.
   A label for another list counts for nothing, so an upgrade that took over
   from an abandoned one begins the replacement again. It deletes it only once
   block-kit's redundancy guard finds every other gateway read serving by a
   node report from after that time, and its event names each of those
   readings. Until then it deletes nothing, and each call records the guard's
   refusal, naming every other gateway with its reading or that it has none.
   It then builds the replacement at the same address with a fresh
   certificate, from a node report read after the deletion, as the
   paragraphs below explain. The next location waits until a node report
   reads the replacement serving. As each of those three waits begins, the
   plane [asks for a node report](#how-a-step-asks-for-a-node-report-at-once),
   so none lasts until the next five-minute one.
4. It replaces a gateway built from this release's list that has failed,
   before an upgrade's next replacement. A gateway has failed when it is off
   again after that one power-on. One that runs has failed when it is past its
   deadline, or was powered back on, and the outside probe read it not serving
   twice in a row, as
   [When a running gateway counts as failed](#when-a-running-gateway-counts-as-failed)
   explains. The plane moves the route off it and labels it as in step 3, with this
   release's digest, and deletes it once the guard finds every other gateway
   read serving by a node report from after that time. Just before the
   deletion it records the gateway's id on the network as
   `mitstack.dev/gateway-failed-<location>`. The location's next gateway is
   built from the same list at the same address, as the paragraphs below
   explain, and carries that id as `mitstack.dev/gateway-replaces`. A
   gateway that carries it and fails too is left in place, since a fault that
   repeats on one list needs a release with a new one. A gateway read serving
   again before its deletion keeps its place, and the plane takes its
   replacement label off.
5. It replaces a gateway whose serving certificate has reached its renewal
   point, which is `GatewayCertRenewBefore`, 30 days, before the certificate
   lapses. Hetzner fixes a server's user data when it creates the server, so
   the plane renews a certificate by replacing its gateway and never edits
   one. A certificate is valid for 365 days, and the plane labels each
   gateway with the time its certificate lapses,
   `mitstack.dev/gateway-cert-expires`, in Unix seconds. A gateway built
   before that label is judged from its creation, and so is one whose label
   names no time, which `Problems` names. The plane leaves a gateway that
   step 4 replaces to that step. Of the others it takes first one that does
   not serve, as in step 3, and else the first in location order. It moves
   the route off it and labels it as in step 3, with `certificate-renewal` in
   place of a digest. It deletes it once the guard finds every other gateway
   read serving by a node report from after that time. The location's next
   gateway is built at the same address with a new key and a certificate the
   kept CA signs, so the nodes trust it with no change to their
   configuration, and the old key goes with its server.

A renewal waits while an upgrade runs, since each gateway an upgrade builds
carries a new certificate. When no upgrade runs, a gateway built from an
earlier list is renewed like any other. Its successor is built from this
release's list and keeps each image the node report names, so once every
location's gateway has been renewed the gateways serve this release.

The plane keeps a gateway past its renewal point, and its event says why, in
four cases. In three it renews no gateway: the block holds no gateway CA, it
passes no redundancy guard, or no node report lists the images a replacement
keeps. In the fourth, Hetzner can order no gateway type in the gateway's
location, and the plane goes on to the next location's gateway.

No replacement begins, and none deletes a gateway, while Hetzner can order no
gateway type in that location, since the location would stay without a
gateway. An upgrade's replacement and a failed gateway's refuse with class
`server-unavailable`.

A plane in one location has one gateway, which is the cluster's only way out
of its network. The network's default route sends every node's outside
traffic to the gateway address, 10.0.0.2. An upgrade or a renewal there
builds the successor beside the gateway instead of after it.

The successor joins the network at a standby address, 10.0.0.240 or
10.0.0.241 (`controlplane.GatewayStandbys`), whichever the gateway does not
hold. It carries the label `mitstack.dev/gateway-succeeds` with the gateway's
ID. When the gateway already carries the plane's gateway name, the successor
takes the same name ending in `-next`. The successor holds 10.0.0.2 on its
loopback interface from its first boot and serves the mirror at both
addresses, while the gateway keeps serving at 10.0.0.2.

Hetzner lets a server on a network hold more private addresses than its own.
These are alias addresses, and Hetzner routes each one to the server that
holds it. The node report's outside probe asks each standby address for the
mirror, under the name 10.0.0.2 its certificate carries, and records whether
it answered. A call to an address sends no server name, so the gateway answers
any such call with the certificate for 10.0.0.2, whichever address it came in
on. The plane starts a successor only once a report names the standby,
whether or not anything answers there yet, since only a probe that asks the
standby can later show the successor serving. Once a report shows the
successor serving at its standby, the plane takes 10.0.0.2 off the gateway
and gives it to the successor as an alias address. Linux accepts a packet for
any address the server holds, so the successor needs no step of its own. Then
the plane deletes the gateway, with an event that names no outage, since the
nodes lose outside access only for the address move and never for a boot.

The default route never changes. The nodes reach nothing outside the network
only while Hetzner moves the address. On a cluster this kit built on a
scratch Hetzner account, the move cut a routed server's outside access for 19
seconds, where deleting and rebuilding the gateway cut it for 1 minute 43
seconds. A successor that no report shows serving by its deadline is deleted,
the gateway keeps serving, and the next call builds another.

After one succession the gateway sits at a standby address with 10.0.0.2 as
its alias. The next succession builds at the other standby and takes 10.0.0.2
off the gateway's aliases instead of detaching it from the network.

A cluster's first upgrade onto a release with standby addresses still
replaces its gateway the way the next paragraph describes, since its node
report names no standby until the gateways serve that release. A failed
gateway is replaced that way too, since it serves nothing to build beside.

Otherwise a replacement cuts the cluster off until the successor serves. The
plane asks the redundancy guard for no redundancy, `redundant.NoRedundancy`,
which lets it delete the only gateway without waiting on another to serve.
The deletion's event says an outage begins and names how long it lasts at
most. The nodes pull no image and reach nothing outside the network until the
successor serves, within its deadline, `gateway.Deadline`, of 77 minutes from
the successor's creation. A plane in three locations asks the guard to keep
every gateway but the one removed serving, so it never deletes the last
gateway that serves.

Before it deletes the only gateway, a plane in one location checks that it
could build the successor. It refuses with class `gateway-images-unread`
while no node report lists the cluster's images, and with class
`gateway-labels-lost` while neither the network nor the gateway holds the
cluster's identity. That is two labels: the enrolment digest, which the block
outputs as `enrolmentTokenSha256`, and the issuer bucket, the S3 bucket behind
the `issuerUrl` output. A later paragraph of this section says where they
live.

The plane acts only when a block calls it, so a renewal begins on the block's
first call at or after the renewal point.

The plane hands `Notify` an event for each route move, power-on, deletion and
kept gateway above, and for each certificate it issues. A certificate's event
names its serial, its validity and the time its renewal begins:

```text
issued the certificate of the gateway in fsn1 at 10.0.0.2: serial 5fc39fcbfd347a646563fca9ebfa5f81, valid from 2026-10-21T12:00:00Z until 2027-10-21T12:00:00Z, renewed by replacing the gateway from 2027-09-21T12:00:00Z
```

`Unhealthy` names a failed gateway with one of these causes, and its detail
names the gateway, the reading and how its replacement stands. A block's
catalogue type lists each cause word for word.

| Cause | The gateway | What happens next |
|---|---|---|
| `CauseGatewayDown` | Built from this release's list, and off again or read not serving twice in a row after its power-on | The plane replaces it |
| `CauseGatewayOverdue` | Built from this release's list, running past its deadline, and read not serving twice in a row since its last start | The plane replaces it |
| `CauseGatewayFailedAgain` | A successor that failed from the same list as the gateway it replaced | The plane leaves it, and an upgrade to a release with a new list replaces it |
| `CauseEarlierGatewayDown` | Built from an earlier list, and failed after its power-on as in the first row | An upgrade replaces it |

`CauseIngressInterfaceOff` names no gateway but an ingress load balancer
[whose public interface is off](#which-public-address-a-load-balancer-holds). It
comes last, so while another failure stands, `Unhealthy` names that one instead.

Each node pulls through the gateways' mirrors with no fallback to a public
registry, so a gateway built once nodes run keeps every image the cluster
still runs. Without that, a worker added after an upgrade could not pull an
image of the release before, nor one an app deployed. The cluster's admission
policies alone decide which images an app may run, and the gateway adds no
list of its own.

Such a gateway mirrors the release's pinned list and each image the `images`
member of the newest node report names, which `ReadReport` gives the plane.
It mirrors each one under its name and digest. The pinned list holds each
platform's Talos installer, so a node's upgrade pulls its installer through the
mirror. An installer a node cannot pull stops its zone's Job at that node,
naming the node, the image and `talosctl`'s exit status and quoting
`talosctl`'s own error as the rollout section above describes, and the node
keeps its running Talos. The
gateway leaves out a tag that no pod's status resolves to a digest, and an
image on a registry the nodes reach
directly, outside `components.MirroredRegistries`. `Notify` receives an event
naming the report it read, each image it keeps beyond the release's list, and
each it leaves out with the reason. A running gateway never changes, so an
image a cluster stopped running leaves at the next gateway built.

When a location loses its gateway while nodes run, whether an upgrade deleted
it or it was lost, the plane records the loss as the network label
`mitstack.dev/gateway-gone-<location>`, rounded up to a whole second. It builds
the replacement only from a report that `ReadReport` returns for that time and
that was read after it, the rule the redundancy guard holds a removal to. The
replacement therefore never misses an image deployed while the location had no
gateway. Until such a report arrives, `NextStep` returns no change, and
`Problems` names the newest report's time. The plane clears the label once the
location has its gateway again. A plane given no `ReadReport` builds no
gateway once nodes run.

A plane in one location cannot wait for a report read after the loss. This
module assumes a node report reaches the platform only through the gateway,
since the nodes reach nothing outside the network without one, and its only
gateway is gone. Its successor instead keeps the images
of the newest report received at any time, which necessarily came before the
loss. The plane refuses with class `gateway-images-unread`, naming why, when
the cluster has sent no report, when the newest report lists no images, or
when reading it failed.
It then builds no gateway, since one that mirrors none of the cluster's images
would leave the pods that run them unable to start again.

The network holds the cluster's enrolment digest,
`mitstack.dev/enrolment-sha256`, and its issuer bucket,
`mitstack.dev/issuer-bucket`, for the cluster's whole life. The install writes
both before it creates a server, and `Outputs`, `State.EnrolmentDigest` and
`Problems` read them only from the network. A successor therefore needs no
gateway left standing to copy them from. On a cluster an earlier release
built, which holds both only on its gateways, the plane's first call copies
them onto the network. Only an upgrade's first write, which records the
upgrade on the network, comes before that copy. A block takes the same copy
through `Plane.CopyIdentityStep` as its first write, ahead of any refusal the
block itself makes, so a cluster the block refuses still keeps its outputs. Until that call,
`Outputs` gives neither value. A plane in one location that
lost its gateway before the copy refuses with class `gateway-labels-lost`,
since no successor can carry the cluster's identity, and its message says to
unsubscribe and subscribe again. A plane in three locations that lost every
gateway at once refuses with class `gateway-lost`, since no node report then
reaches the platform to name the images a new gateway keeps, and its message
says to subscribe again.

An upgrade's replacement reads the same list. When the cluster has sent no
report, or the newest one lists no images or names a read that failed, the
plane replaces no gateway. A report from a CronJob that predates the list
lists no images. The plane refuses the upgrade with class
`gateway-images-unread`, naming why, before any change.

Hetzner accepts at most 32,768 bytes of user data, and the kept images would
pass that as text. The gateway's user data therefore carries its cloud-config
gzipped and base64-encoded in a MIME part of type `application/gzip`, which
cloud-init decompresses before it reads the part. The gateway's two scripts
travel in it without their comment lines. The install's first gateway adds the
etcd bootstrap as a second, plain part. The plane refuses user data over the
limit. `gateway.Render` refuses a cloud-config over the limit too, unless
`Inputs.Gzipped` says its caller sends it gzipped and judges its size once
compressed. Its tests log about 17,700 bytes for the install's first gateway
and about 29,900 for a gateway keeping 300 images, or about 19,500 and 31,500
on a cluster that hosts the platform. Each figure moves by up to about 220
bytes from one run of the tests to the next.

A gateway bounds its own build. Each image copy into its mirror must finish
within 15 minutes. The tools image's read from the mirror, each file's copy
out of it and the removal of its container must each finish within 5 minutes.
The whole preparation must finish within an hour, and the TLS server's first
answer must come within 2 minutes. A stage that fails or overruns writes the
stage and its error to the VGA console, which Hetzner's web console shows, and
to the login prompt of every later boot, and then powers the gateway off. The
gateway has no login, so that screen is the only place to read why its build
failed.

The plane gives each gateway a deadline of 77 minutes after its creation,
`gateway.Deadline`, which adds 15 minutes for its boot and package install to
the bounds above. A gateway of this release's list that still runs by then,
and that the outside probe read not serving twice in a row, is replaced, as
step 4 above describes. While
an upgrade waits on such a gateway, the step's wait, which a block reports as
its status detail, names the gateway and its deadline. `Unhealthy` returns
cause `CauseGatewayOverdue` with the same words.

An upgrade replaces the gateways one location at a time, so it takes up to
`GatewayUpgradeBound`, 4 hours and 36 minutes, when no gateway fails. Each
location adds three intervals of the node report, `report.Interval`, to the
replacement's deadline. Two of them cover the reading of the other gateways,
since the report carries the outside probe's last result, and one covers the
report whose images the replacement keeps. The bound leaves out the time the
platform takes to call the block for each step between those waits. A block's
settle budget must cover the bound and that time, or the platform fails an
upgrade the plane still carries out.

Every step that removes a gateway, an etcd member or a Cloud worker asks one
guard first, block-kit's `redundancy.Set.AllowRemoval`. This module imports no
block framework, so the block passes the guard as `Plane.Guard`, or as
`RemoveMember.Guard` for etcd. The block's adapter copies each
`redundant.Set` into block-kit's own set and returns its answer unchanged. A
plane with no guard removes nothing, and its step fails naming the missing
guard. A refusal of class `redundancy-below-minimum` holds the step, and the
next call asks again. The kit's own tests pass `internal/redundanttest`, which
answers as block-kit v0.38.0's guard does, and the block's tests run the real
guard.

A cluster built before gateways ran in each location has one gateway with no
list label. The plane keeps its route and refuses its upgrade with class
`gateway-predates-zones`, and `Unhealthy` reads it as built by an older
release that must be rebuilt.

Every install also builds a worker image, so a later upgrade or scaling
creates Cloud workers from it with no rebuild. The same change that creates
the builder creates a second one, the worker builder, from the configuration
`nodeconfig.RenderWorker` returns. That configuration holds none of the
cluster's CA keys. The worker builder joins the network at `10.0.0.252`, and
it starts once the gateway runs, beside the cluster's own builder. Its snapshot carries the role `worker-image`,
and the plane deletes the worker builder once that snapshot is available.
`Delete` removes the worker image with the rest.

The worker builder and its snapshot also carry the label
`mitstack.dev/worker-config`, which records what the image was built with.
Its value is `Plane.WorkerFingerprint`, one digest over four things:

- the worker configuration this kit release renders, with every key in it
  masked
- the worker profile, such as whether workers run CI jobs
- the Talos system extensions a worker runs
- the Talos image builder, the imager, this kit release pins

Since the keys are masked, two clusters on one kit release whose workers have
the same profile give the same fingerprint, and only a change to what a worker
runs changes it. An upgrade
to a kit release with another fingerprint rebuilds the image, as
[What the operator still does](#what-the-operator-still-does) explains.

The configuration in the image names that fingerprint in its node annotation,
so a fresh worker counts as running the release from its first minute, as
[How the rollout Job gives each node the release](#how-the-rollout-job-gives-each-node-the-release)
explains. The fingerprint is taken over a configuration whose annotation holds
only the prefix `worker-config:`, so writing it into the image does not change
it, and one rebuild gives the image the fingerprint the release renders.

A block that installs a cluster hosting the platform sets `Plane.Hosting`. The
section [How the hosting set reaches the builder](#how-the-hosting-set-reaches-the-builder)
explains what changes.

`AppsOnWorkers` decides where an app's pods run. Off, as for a cluster with
Cloud nodes alone, every pod may run on the control-plane nodes. On, the
control-plane nodes keep Talos's `NoSchedule` taint, a mark Kubernetes reads
as "schedule no pod here unless the pod tolerates it", so an app's pods run
only on the workers. Cilium, the cluster's network, ztunnel, the mesh's agent
on each node, and the log collector tolerate the taint and still run on every
node. The node report and the etcd member removal Job tolerate it too, and run
only on control-plane nodes, since each reads etcd through the Talos API of
the node it runs on. Every other pod waits Pending until a worker joins, apart
from the ones a new cluster needs to order its first worker.

A cluster whose only workers are the ones its autoscaler orders starts with no
worker at all, so the pods that lead to the first one tolerate the taint too:

1. The registration Job writes the credential Argo CD reads the cluster
   repository with, and the CronJob that renews it keeps it fresh.
2. The outside probe reads each gateway's mirror. The block commits the
   release to the cluster repository only once the node report reads every
   gateway serving, and it reads that from this probe alone.
3. istiod gives ztunnel the certificates every pod of the mesh needs, and it
   answers the check Kubernetes makes before it stores Istio's own settings.
4. Argo CD applies the release from the cluster repository.
5. The release brings the autoscaler, which runs on the control plane with the
   Sealed Secrets controller that opens its Hetzner token, and orders the
   first worker.

The build applies istiod and Argo CD with that toleration on every cluster,
since it applies the same files to each. The release takes it out again on a
cluster with workers of its own, so once Argo CD applies the release, istiod
and Argo CD move to the workers and the control plane keeps etcd and the
Kubernetes API. Only a cluster whose autoscaler alone orders its workers keeps
that toleration for istiod and Argo CD. The registration Job, its CronJob and
the outside probe keep theirs on every cluster. Each of the pods in steps 1
to 4 prefers a node without the control-plane label, but the preference only
weighs in when Kubernetes places a pod. istiod's rule of one copy to a node,
which holds until a release spreads it over zones, counts the control-plane nodes as places too, so a copy may land there with
workers free. Kubernetes also moves no running pod, so a pod that started on
the control plane stays there until it next restarts.

A cluster whose runners isolate their jobs is the exception. Its release gives
istiod and Argo CD's application controller a node selector for the
control-plane label and the toleration back, so they stay on the control plane
for good. The CloudNativePG operator, the controller that runs each app's
PostgreSQL database, joins them there. Each may read the Secrets of every
namespace, and the control plane is the one place no job runs, as
[the runner services guide](docs/runner-services.md#where-the-readers-of-every-secret-run)
explains.

A cordon marks a node so that Kubernetes places no new pod on it, and
uncordoning the node lifts the mark. Before Talos reboots a node, the rollout
Job drains it: it cordons the node, then evicts the node's pods, which stops
each one so that its controller starts it again on another node. Once the
node is back, the Job uncordons it, as
[How the rollout Job gives each node the release](#how-the-rollout-job-gives-each-node-the-release)
describes. A cordoned node carries a second taint,
`node.kubernetes.io/unschedulable`.

Every Job and CronJob the kit pins to control-plane nodes tolerates that
taint:

- The node report, which reads the cluster and posts what it read to the
  platform.
- The security scan.
- The topology labeller, which labels each node with its zone.
- The runner token lease, a CronJob on a cluster that runs GitHub Actions
  runners, which fetches a fresh GitHub token for them every half hour.
- The etcd member removal Job.
- A Cloud worker's replacement Jobs.
- The rollout Job.

The reason is a cluster with one control-plane node, where a report that did
not tolerate the cordon would leave the node cordoned for good:

1. A rollout drains the sole control-plane node, so the node is cordoned.
2. The node stays cordoned until a rollout Job uncordons it.
3. The block's operator adds that Job to the cluster repository, from which
   Argo CD applies it, only once a node report newer than the cluster's newest
   server has arrived.
4. The node report runs only on control-plane nodes, since it reads etcd
   through the Talos API of the node it runs on. With the one control-plane
   node cordoned, a report pod that did not tolerate the cordon would have
   nowhere to run.
5. No report would arrive, so no rollout Job would come to uncordon the node.

A Deployment on a control-plane node, such as the cluster autoscaler, does not
tolerate the cordon. A Job's pod finishes and leaves the node, but a
Deployment's pod keeps running. If it tolerated the cordon, the scheduler could
place it straight back on the node a drain had just emptied, which Talos then
reboots. Without the toleration, a drain moves it to another control-plane
node. On a sole control-plane node it waits Pending until the uncordon.

On a cluster with several control-plane nodes, a Job's pod may land on a node
a drain has just emptied, and the reboot stops it. A CronJob's next run
follows. The etcd member removal Job and a Cloud worker's replacement Jobs
count no retry for a pod that Kubernetes marks as stopped by such a
disruption, as the rollout Job does, so the reboot uses up none of their
retries.

A cordon that a person sets on a control-plane node does not keep these Jobs
off it either. Each reads the cluster or the node it runs on, and a cordon
changes neither.

A cluster that hosts the platform keeps its stores on the control plane and
its web traffic on the workers. OpenBao's three members tolerate the taint,
and the local volumes the hosting set pins to the control-plane nodes keep one
member on each. Traefik, cert-manager, trust-manager, External Secrets,
Sealed Secrets and OpenBao's init Job tolerate no taint, so they run on the
workers with the apps, and so does Argo CD once the release lands. Each member
mounts the certificate cert-manager issues, so the members start only once a
worker has joined and runs cert-manager.

Traefik runs where apps run, so `AppsOnWorkers` also moves the targets of every
ingress load balancer. Off, each targets the nodes by their label. On, each
targets every address in `WorkerAddresses` and no control-plane node, so the
nodes that hold etcd and the Kubernetes API take no internet traffic. A worker
address must sit in a vSwitch subnet of the network, as Hetzner's [load
balancer FAQ](https://docs.hetzner.com/networking/load-balancers/faq/) requires
of a private target. The plane adds the target only once the block has
coupled that subnet, and removes any control-plane target a load balancer
holds.

`IngressTargetsCloudPool` points every ingress load balancer at the Cloud
pool's workers by their label instead of at the control-plane nodes. Hetzner
lets a load balancer reach a Cloud server by label over the private network,
so these workers need no vSwitch subnet. A cluster with no worker outside
Hetzner Cloud sets it beside `AppsOnWorkers` and names no `WorkerAddresses`,
and the plane then reports no missing worker address. A cluster with both sets
both, and its ingress reaches the pool's workers by label and the other
workers by address. The module `operator/robotcluster` builds a cluster on a
dedicated server, and it sets both once the block's request asks for a Cloud
pool of up to at least one worker, through a `cloudPoolMax` above 0. Its
ingress then sends traffic to the dedicated server and to the pool's workers,
so it still has a worker to send traffic to while any one of them is stopped.

While the pool has no worker and the plane names no worker address, the plane
reports a problem, and it keeps any control-plane target a load balancer
holds until a worker joins. An empty pool is no problem when the plane also
names a worker address, since that worker still takes the traffic. It also reports
a problem when `IngressTargetsCloudPool` is set without `AppsOnWorkers`, since
apps would then run on control-plane nodes the ingress no longer reaches.

A cluster has one ingress load balancer in each location its nodes run in, with
the same ports and the same targets, so a visitor can come in through any of
them. Each forwards ports 80 and 443 to Traefik's NodePorts 30080 and
30081, where Traefik's two entry points listen: `web` for HTTP and `websecure`
for HTTPS. On both ports it sends a PROXY protocol header, which carries the
client's address. Traefik sees the load balancer's private address as the
sender, and each entry point believes the header from those addresses alone.

`components/render/traefik-values.yaml` is the one place those private addresses
are written, as the senders each entry point trusts, in the order of the
locations: `10.0.0.4` in `fsn1`, `10.0.0.242` in `nbg1` and `10.0.0.243` in
`hel1`. Helm renders the values file
into `components/traefik/traefik.yaml`, and each gateway hands the nodes that
rendered file exactly as the repository holds it. The Go code reads the
addresses from the rendered file. `IngressLoadBalancerAddresses` in
`components/hosting.go` reads the trusted senders there and refuses a render
that trusts a range. Each ingress load balancer joins the cluster's private
network at the address of its location.

Every cluster gets the same rendered file. A cluster with one control-plane node,
or with the single gateway an old release built, therefore trusts all three
addresses while only `10.0.0.4` holds a load balancer. No other machine of the
kit ever gets one of the other two addresses.

Traefik reads a PROXY header from any other sender, drops it and keeps the
sender's own address as the client's. A gateway, a builder, a node or any other
machine on the private network cannot pass itself off as a visitor this way.
The node report, the health reading each node sends the platform, checks each
Traefik too. It sends a PROXY header of its own so that each check reaches
Traefik in the same form a visitor's request arrives in from the load balancer.
Those checks come from an untrusted sender, so Traefik drops their header and
still serves each request, and the report still reads each app's answer.

### When a running gateway counts as failed

A failed gateway is deleted and built again, so the plane judges a running one
failed only on proof that does not come from an outage already over. The
outside probe, the CronJob that reads every gateway's mirror each five minutes,
must have read the gateway not serving twice in a row. Both readings must be
younger than the gateway's last start, since a gateway that was off served
nobody and that is no fault of its own. The rule is the same in one location and
in three.

The scheduled probe starts two minutes before each scheduled node report and may
run for those two minutes, so a report carries the reading of a probe that has
ended. The plane compares the probe's own times, so two reports that carry the
same reading count as one.

A step that waits on a report has the cluster run the probe and the report once
more at once, beside the scheduled ones. One short outage can then meet both
probes. So the two readings must lie at least `ReadingsApart`, four minutes,
apart. Where the reading before the newest lies closer than that and did not
serve either, the plane passes over it and looks at the one before. Once it
meets a reading that served, however close, the gateway is not judged failed.

When the probe has stopped, nothing new is learned of any gateway:

- For up to 15 minutes each report repeats the last reading, which stays one
  reading. After that the reading carries no time.
- The plane judges no running gateway failed and deletes none for it.
- The route stays where it is, since no other gateway reads serving either.
- The cluster's status names each gateway that is past its deadline or was
  powered back on, and that nothing reads serving. It says what a person can
  do: read the gateway's console log in Hetzner, and delete the server there if
  it failed. The block then builds another at the same address. The status
  names no gateway of a cluster built before each location had one, since
  nothing could build another.

The last start comes from Hetzner's list of the server's actions:

- When the list cannot be read, the plane judges nothing on that call, and the
  status says why.
- Hetzner lists the actions of the last 90 days. An older gateway that runs and
  has no power action in the list started before the list begins, so its
  readings count.
- A younger gateway without a start in the list is not judged failed.

The plane powers a gateway that is off back on once in each outage, and writes
the time on the server as the label `mitstack.dev/powered-on-at`. A gateway that
goes off again after that has failed. The label stops counting once a node report
that arrived after that power-on reads the gateway serving. It also stops
counting once the block's kept reports no longer reach back to it, since nothing
then shows that the gateway never served. A block that keeps the last 50 reports,
as this kit's own module does, holds about four hours of them. So a gateway that
keeps going off and is not replaced can be powered back on about every four
hours.

### How a running cluster gains its other ingress load balancers

A cluster built by a release that kept one ingress load balancer has it in
`fsn1`. That cluster keeps running as it is until its next Update, which adds
the ones in `nbg1` and `hel1`. No setting refuses them. Each is a Hetzner load
balancer of type `lb11`, which Hetzner adds to the bill of the project the
cluster runs in. The one in `fsn1` keeps its id, its public
address, its ports and its targets throughout. When a gateway is lost before that
Update, the plane builds a new one that forwards port 80 to the address in
`fsn1` alone, and the Update later replaces it together with the other gateways.
A gateway forwards port 80 so that cert-manager, whose traffic leaves the
cluster through a gateway, reaches an app's public hostname there. A cluster
with one control-plane node keeps one ingress load balancer.

A load balancer that sends visitors to a Traefik that does not trust it would
have its header dropped, and every app would see the load balancer's address as
the visitor's. The Update therefore opens the new ones last:

1. The plane creates each new load balancer with no port and no target.
2. It replaces the gateways, so each forwards port 80 to all three public
   addresses.
3. The block commits the release, whose Traefik trusts all three senders, and
   Argo CD rolls it out. Each node starts its new Traefik pod before it stops
   the old one. A pod whose release sets `requestAcceptGraceTimeout`, as this one
   does, still takes new requests for ten seconds after it is told to stop. A pod
   of an earlier release refuses new connections at once. So an Update from such
   a release may lose requests for a moment as each old pod stops, and a later
   Update loses none for this reason.
4. `Plane.IngressTrust`, a function the block sets, returns what is still missing
   from the proof that every Traefik runs that release, or an empty text once
   nothing is. The module `operator/robotcluster` reads that proof in
   the newest node report, which names the commit Traefik's Application last
   synced. The proof holds once three things are true. The report was made after
   that commit, the Traefik in that commit trusts every address, and the
   Application reads `Synced` and `Healthy` with its last sync `Succeeded`.
   Argo CD reads a DaemonSet as healthy only once each node runs its current
   pod, so the proof covers every node.
5. The plane adds ports 80 and 443 and then the targets.
6. `publicIpByLocation` lists the address of each new load balancer once it has
   both ports and a target.

An Update that stops between two steps reads the cluster again on its next call
and carries on from there. While the proof is missing, `Plane.Problems` names no
empty load balancer. `Plane.IngressWait` says which one waits and why, and the
module reports the cluster as `Unknown` with that text until the proof arrives.
When reading the proof fails, the module still takes every other step first,
such as building a lost gateway or putting back a dedicated server's setting, and
then returns that failure. A plane that hosts no platform runs no Traefik, so its
Update opens each new load balancer at once. `Plane.Problems` names the port 80,
port 443 and target such a load balancer still lacks until the next steps add
them, and goes on naming them while Hetzner refuses those steps.

Hetzner can refuse a new load balancer, for example when the project has reached
its limit. The plane therefore asks for one only when no other step is left, so
a lost node, gateway or worker is built again first, and the Update then ends
with Hetzner's reason. The Update replaces no gateway until every load balancer
stands, since a new gateway has to know all three addresses. A lost gateway
built again before then knows only the addresses that stand, so the Update
replaces it once more afterwards. If that gateway stops serving before then, the
plane replaces it like any failed gateway.

While Hetzner refuses, the Update stays unfinished. `operator/robotcluster` then
commits none of the new release's manifests, so its security fixes wait too, and
it brings no node to the new machine configuration and builds no new worker
image. The plane also renews no gateway's certificate and replaces no
control-plane node that still stands.

A block that runs workers of its own sets `Plane.WorkerStep`, a function that
returns their next step, and the plane takes that step before it asks for a load
balancer in `nbg1` or `hel1`. One of those two that stands and lacks a port or
every target waits for the same steps, while the one in `fsn1` is repaired ahead
of them. A load balancer that is open takes a new worker as a target at once.

A block on `operator/robotcluster` whose clusters have three control-plane nodes
declares one resource for each load balancer: `ingress-load-balancer-fsn1`,
`ingress-load-balancer-nbg1` and `ingress-load-balancer-hel1`. An Update fails
while the block leaves one out. A block whose clusters have one control-plane
node declares `ingress-load-balancer-fsn1` alone, since the other two never
exist there.

### How long Traefik lets a request take to arrive

Traefik also limits how long one request may take to arrive, its whole body
included. On `websecure`, the entry point for port 443, which the registry and
every app share, the limit is fifteen minutes. It is the `readTimeout` that
`components/render/traefik-values.yaml` sets. The limit decides which uploads
finish, because a client sends an image layer to the registry as one request. A
layer of 800 MB fits within fifteen minutes from 0.9 MB/s on, and a layer that
needs longer fails. On `web`, for port 80, the limit is Traefik's own default of
60 seconds. A push never meets that one, since a client reaches the registry over
HTTPS on port 443.

When the limit passes, Traefik ends an upload that is still arriving and
answers with an error status of its own. A client still sending over HTTP/2
reads 502. Any other client reads 504 or 499, and the same upload can read
either. When the limit passes, Traefik's read of the upload times out, and it
cancels its own call to the registry or app. It answers 504 when it meets the
timeout first, and 499 when it meets the cancelled call first. Traefik's name for
499 is a client that closed the request, although this client is still there. The
registry or app behind Traefik sees only a client that went away. Traefik logs
the reason at debug level, and the kit runs Traefik at `INFO`, so Traefik's log
shows no line for it.

The limit also ends an upload whose sender stops midway. A `readTimeout` of 0
would switch the limit off, so the kit never sets 0. Until the limit passes,
each stalled upload holds a connection to the registry or app behind Traefik.
One HTTP/2 connection carries up to 250 uploads at once, so a single client can
hold 250 of those connections for fifteen minutes. An app that serves few
requests at a time needs its own limit on how many requests one client may have
open.

The same limit covers a connection that has sent nothing and an HTTP/1.1 request
whose header never ends. Traefik has not yet chosen an app for either, so each
holds only the client's connection to Traefik, on port 443 for up to fifteen
minutes.

### How an app keeps answering while a node is silent

Kubernetes counts a node as lost once it has been silent for 50 seconds. Until
then, each Service still lists the pods on that node. Traefik calls one of an
app's pods at the pod's own address, so it keeps calling those pods too. While
the node of one of an app's three pods is silent, about a third of the app's
requests fail, for about a minute.

An app closes that gap by having Traefik call the app's Service instead of a
pod. ztunnel, [the mesh's proxy](#how-every-call-between-pods-proves-who-makes-it)
on Traefik's node, then picks the pod. It gives a pod two seconds to take the
connection and then tries another one, five tries in all. It makes these tries
before it passes on any part of the request, so no request reaches two pods. A
request that meets one silent pod is answered after about two seconds.
`OUTBOUND_CONNECT_MAX_RETRIES` in `components/render/ztunnel-values.yaml` sets
the tries.

The app asks for this with two annotations on its Service and one object in its
own namespace, here for a Service `web` in the namespace `app-shop`:

```yaml
apiVersion: traefik.io/v1alpha1
kind: ServersTransport
metadata:
  name: web
  namespace: app-shop
spec:
  maxIdleConnsPerHost: -1
---
apiVersion: v1
kind: Service
metadata:
  name: web
  namespace: app-shop
  annotations:
    traefik.ingress.kubernetes.io/service.nativelb: "true"
    traefik.ingress.kubernetes.io/service.serverstransport: app-shop-web@kubernetescrd
spec:
  selector:
    app: web
  ports:
    - port: 80
      targetPort: 8080
```

The first annotation has Traefik call the Service's own address instead of its
pods'. The second names the ServersTransport, as
`<namespace>-<name>@kubernetescrd`. Create the ServersTransport first, since
Traefik cannot serve a Service that names one it does not find.

`maxIdleConnsPerHost: -1` has Traefik open a new connection for each request. A
request on a connection that is already open to a silent pod gets no answer,
because ztunnel tries another pod only while it opens one. Requests that come
one at a time would also all go to the pod of the open connection. The price is
that each request waits for its own connection, and for a new TLS handshake when
the app itself takes HTTPS.

The kit sets this for no app by itself, since some apps lose something by it:

| App | What it loses |
|---|---|
| One that uses Traefik's sticky cookie | The cookie names a pod, and Traefik now sees only the Service. A visitor's requests go to any of the pods |
| One that Traefik reaches over HTTP/2, such as a gRPC app | Traefik keeps one HTTP/2 connection open in spite of the setting, so every request goes to one pod |
| One that signs its visitors in with NTLM or Kerberos | Such a sign-in can hold for one connection alone, and Traefik no longer keeps one open for the visitor |
| One whose Service has no address of its own, with `clusterIP: None` | Traefik finds no address to call and gives the app no route |

Such an app stays on the addresses of its pods and keeps the gap. A visitor
whose sticky cookie names a pod on the silent node gets no answer until
Kubernetes counts the node as lost.

An app with one pod gains little, since ztunnel has no other pod to try. A
connection that is already open to a pod on the silent node, such as a
WebSocket, breaks with these annotations and without them, and the client has to
open it again.

### Which address an Ingress names, and how its certificate is checked

Traefik writes the public address of the ingress load balancer in `fsn1` into
the status of every Ingress it serves. Argo CD v3.5.5 reads an Ingress whose status holds no
address as Progressing, which means still starting, so without that address
no app behind an Ingress ever reads Healthy. The chart's own setting copies
each node's `ExternalIP` address there, and a node of the kit holds none, since
only a gateway has a public address. `Set.PublishingIngress` in `components`
therefore replaces that setting with Traefik's `ingressEndpoint.ip` argument,
which names one address. It refuses a second address, naming it, and it
refuses to render with no address at all. The status names the address in `fsn1`
alone because every cluster has that load balancer for its whole life.

The addresses have one source. `State.IngressAddresses` in `controlplane` reads
them from the ingress load balancers Hetzner holds. `Plane.Outputs` gives all of
them to the block as `publicIpByLocation`, and `Plane.Release` gives the one in
`fsn1` to Traefik, as
[the section on how a running cluster takes a release](#how-a-running-cluster-takes-a-releases-components)
describes. The gateways serve Traefik's manifest without an address, since one
tools image is built for every cluster. A new cluster's Traefik therefore
takes the address from the first commit a block makes to the cluster
repository.

An app's Ingress asks for its certificate from the ClusterIssuer
`letsencrypt-production`, which the hosting set carries in
`components/hosting/tls.yaml`. It orders from Let's Encrypt's production
directory and answers the HTTP-01 challenge with a solver pod that Traefik
reaches in the app's namespace. That pod sits behind a ClusterIP Service,
since an app's quota allows no NodePort Service. Before Let's Encrypt
validates, cert-manager fetches the challenge itself from the app's public
hostname on port 80. That fetch leaves through the gateway, which forwards
port 80 to the ingress load balancers' public addresses alone, unless the block
names port 80 among the outbound ports it opens. Hetzner fixes a
server's user data when it creates the server, so a gateway built before
v0.27.0 forwards port 80 only once an Update has replaced it. The Cilium policy `mitstack-hosting-flows`
in `components/hosting/flows.yaml` lets every pod in the `cert-manager`
namespace look names up through Cilium's DNS proxy. It also lets those pods
reach `acme-v02.api.letsencrypt.org` on 443. On 80 they reach any name they
looked up, because an app may serve any hostname and one policy for the whole
cluster cannot list them.
[The section on which flows the hosting namespaces allow](#which-flows-the-hosting-namespaces-allow)
lists that policy's flows for each set of pods.

The gateway still decides where a fetch on 80 may go outside the cluster's
private network. A server on that network, other than the cluster's own nodes,
is reached without the gateway, so a hostname that points at one passes. A
hostname that points at any of the cluster's ingress load balancers passes too. A hostname that points at another
server, which forwards the challenge to the cluster, passes only when the block
names port 80 in `Plane.GatewayEgressPorts`. The gateways then forward 80 to
every outside address for every pod whose own policy admits it.

A slice, the namespace a block gives one app, may also serve a hostname of
its own. It then holds an Issuer for that name. An Issuer works like the
ClusterIssuer `letsencrypt-production` above, but only objects in its own
namespace can name it. That Issuer answers the DNS-01 challenge, which
cert-manager meets by writing a TXT record into the zone that serves the name.
Route 53 is AWS's DNS service. STS, AWS's Security Token Service, hands out
short-lived AWS credentials. A service account is the identity a program runs
as inside Kubernetes, and Kubernetes issues tokens that prove it. For a zone in
Route 53, the Issuer names a service account in the slice. cert-manager trades
that account's token at STS for the credentials of an AWS role.

The same policy lets cert-manager's controller, and no other pod, reach
`route53.amazonaws.com`, Route 53's API, on 443. It also lets the controller
reach STS on 443, at the global host `sts.amazonaws.com` and at each regional
host that `sts.*.amazonaws.com` matches, such as `sts.us-east-1.amazonaws.com`.
The region an Issuer names picks the STS host that cert-manager calls, so the
policy admits every region's host. The policy is one fixed file, the same on
every hosting cluster, so the controller has this reach whether or not any
slice serves a hostname of its own.

The controller may also reach `acme-staging-v02.api.letsencrypt.org` on 443.
That is Let's Encrypt's staging directory, which issues test certificates. No
issuer in the kit orders from it. A slice's block can point the slice's Issuer
there for a trial order, before the Issuer orders from production.

`mitstack-hosting-flows` holds a list of specs. Each spec picks a set of pods
by their labels and lists the flows those pods may make or take. The DNS-01
reach sits in a spec of its own, which picks the controller alone by the
labels `app.kubernetes.io/name: cert-manager` and
`app.kubernetes.io/component: controller`. cert-manager's two other pods, the
CA injector and the webhook, run in the same namespace. The CA injector copies
a certificate authority's certificate into each webhook configuration that
asks for one. The webhook checks each cert-manager object the API server
receives. trust-manager runs there too, and none of the three gets this reach.

cert-manager's controller runs as the service account `cert-manager` in the
namespace `cert-manager`. The kit exports both names, as
`components.CertManagerAccount` and `components.CertManagerNamespace`, so a
slice's block can read them instead of typing them. To answer the challenge,
the controller asks the Kubernetes API for a token of the service account the
slice's Issuer names. The kit creates no permission for that request, so the
slice's block must create one in the slice's namespace. Kubernetes holds such
a permission in two objects. A Role names the right, here to request that one
account's token. A RoleBinding gives the Role to an account, here the
controller's. The `serviceAccountRef` field's description in
`components/cert-manager/cert-manager.yaml` asks for the same permission.

Before cert-manager asks Let's Encrypt to validate, it looks the TXT record up
itself. The controller runs with the option
`--dns01-recursive-nameservers-only`, which makes it ask the cluster's own DNS
server. The policy lets it reach none of the name servers that answer for a
zone, so the cluster's server is the only one it can ask.

`plane.go`, `converge.go`, `install.go` and `observe.go` hold the plane, and
`api.go` holds the Hetzner Cloud client behind the `API` interface. The
package's tests run against the fake in `controlplane/cloudtest`, which a
block's tests can share.

### What moves the default route off a lost gateway

A cluster with a gateway in each location loses its way out when the gateway
its default route names is lost, until the route names another. Two parts move
it. The detail `Outputs` gives opens with the one that covers the cluster, either
"its release carries a route keeper" or "health checks guard its way out". It
names the keeper only once every gateway is built as this release builds one,
since an earlier one may lack the port the keeper calls through. It reads the
release, never whether a keeper's pod runs:

| Part | Where it runs | When it acts |
|---|---|---|
| The health check | In the block, outside the cluster | About 15 minutes after the cluster's last node report. The block's health check finds the route's gateway gone and reports a problem. The block's next subscribe call, which also repairs a cluster that stands, moves the route |
| The route keeper | On each control-plane node, in a cluster with a gateway in each location whose [setting `routeKeeper`](#how-you-switch-the-route-keeper-on) is on, or that runs the autoscaler | About a minute after a gateway is lost, by its timeouts, and later in the four cases below. On one test cluster it moved the route 47 seconds after the location went off |

The route keeper exists because a block's program may itself run on the cluster
that lost its way out, and then reaches Hetzner no more. Switch the keeper on for
a cluster that hosts the program that repairs it. A gateway that still
runs answers at its private address whatever the default route names. So each
gateway passes port 8443 of that address on to `api.hetzner.cloud` port 443,
and to nothing else. Its firewall takes that port from the cluster's own
network alone, and `systemd-socket-proxyd` looks the name up for each
connection. TLS runs from the keeper to Hetzner, so the gateway sees no token.

The keeper, `cmd/route-keeper`, holds one connection open through the route's
gateway and checks again when it drops, or after a minute. Once three checks
in a row fail, it moves the route to the first gateway through which Hetzner
answers, in location order:

- **One keeper changes the route at a time.** It first takes the Lease
  `kube-system/route-keeper`, which another keeper may take once its holder has
  left it unrenewed for 30 seconds. etcd keeps the lock with one control-plane
  node lost.
- **The keeper changes only the route it judged.** With the lock held, it reads
  the network again. When an upgrade or another keeper has moved the route
  meanwhile, it leaves the route there.
- **A failed read of the network says nothing about a gateway.** The keeper logs
  it, changes nothing, and does not count it as a failed check.
- **It never moves the route back by itself.** A route whose gateway answers
  stays, whoever set it.
- **A missing route counts as a failing one.** Hetzner refuses a second default
  route, so a move deletes the old one first. When the add then fails, the next
  check adds the route. The cluster has no way out between the two.

Four cases add to the keeper's minute:

- The gateway still runs but lost its own way out. The open connection then
  stands, so the keeper notices only at its next check, up to 75 seconds later.
- The pod that last moved the route no longer runs, because its node is lost or
  an upgrade replaced it. Its Lease stays behind, and another keeper waits 30
  seconds from when it first sees that Lease, however old the Lease is.
- Something else moved the route shortly before. A keeper reads the network
  every two minutes, so it can watch the earlier gateway for that long.
- Hetzner refuses a call because the project's hourly limit is spent. The
  keeper then sends no API call for 10 seconds, twice as long after each further
  refusal up to 10 minutes, or until the time Hetzner gives when that is sooner.
  A refusal between a move's delete and its add leaves the cluster without a
  default route for that pause.

A keeper judges the gateway from its own node. When the private network breaks
between two locations only, the keepers in them can disagree, and each can move
the route in turn. A keeper keeps the lock for its 30 seconds after a move, so
those turns come no faster than that. The health check judges a gateway by its
image mirror, the store from which it serves the nodes their images. The keeper
judges it by whether Hetzner answers through it. When one gateway has lost its mirror and another its way out, the two can therefore
also move the route in turn.

The keeper's account may get the one Secret that holds the Hetzner token and
take that one Lease. Its pod has no privilege on the node and a read-only root,
and its network policy lets it reach the gateways' port 8443 and the API server
alone.

Without a keeper, calls to the outside stay unanswered for roughly 10 to 20
minutes after the loss, until the health check and the repair after it. No
failover has measured that yet. When the block's program runs on the
cluster itself, a cluster without a keeper gets its way out back only once the
lost gateway runs again or a person moves the route, as
[the steps by hand](#how-you-move-the-default-route-by-hand) say. Web and API
requests from outside come in through the load balancers and leave the same
way, so they do not need the route.

### How you switch the route keeper on

The setting is `routeKeeper`, a param of the cluster's request that a block can
offer its users. It takes `true` or `false`, and it is off by default. A cluster
that runs the autoscaler has the keeper either way.

With it on, the cluster's outgoing traffic moves to a working gateway about a
minute after a gateway is lost. For that the cluster holds the token of its whole
Hetzner project. Anything else in that project is then within reach of someone
who takes over the cluster, so give the cluster a project of its own where you
can.

- **It needs three control-plane servers.** A cluster with one has a single
  gateway, so the kit refuses the setting there, before it changes anything.
- **Other servers in the project are accepted.** The cluster's status then says
  how many of them the token also reaches. Only the autoscaler
  [refuses a shared project](#why-the-project-must-hold-the-cluster-alone).
- **Switching it on or off replaces no server.** An Update that brings this
  release and the setting together ends only once the token is sealed.
- **Switching it off takes the keeper and its token out again.** Both leave the
  cluster repository, and Argo CD deletes them from the cluster. The Lease stays
  behind and grants nothing.

The token lies sealed in the cluster repository, as
[How the token reaches the cluster](#how-the-token-reaches-the-cluster)
describes. A rotated token reaches the keeper with the block's next subscribe or
upgrade call, which seals it again. An Update of the cluster makes such a call.
The keeper reads the Secret anew each time it turns to Hetzner, so its pod needs
no restart.

The setting lets two accounts read the token: the keeper's, and that of the
Sealed Secrets controller that opens it. Both run on the control-plane nodes
alone. Three parts of every cluster may read any Secret already, and so this one
too: Argo CD's application controller, CloudNativePG and istiod. In a cluster
whose apps run on workers, those three run there too. Only a cluster whose
runners isolate their CI jobs keeps them on the control plane.

A cluster that hosts the platform runs more such parts: cert-manager, External
Secrets, the Barman Cloud plugin and Traefik. Isolating CI jobs does not move
those to the control plane.

### How you move the default route by hand

Do this on a cluster without a route keeper when a gateway is lost, calls from
the cluster to the outside go unanswered, and you do not want to wait for the
health check. You need write access to the cluster's Hetzner project. These
steps are untested on a live cluster.

1. In Hetzner Cloud Console, open the cluster's project, then its network, whose
   name ends in `-network`, then its routes. The default route has the
   destination `0.0.0.0/0`. The gateway address it names is the lost one.
2. Choose the gateway to move to. In the project's list of servers, find one in
   another location whose name contains `-gateway-` and whose status is running.
   Its private address is `10.0.0.2` in `fsn1`, `10.0.0.248` in `nbg1` and
   `10.0.0.249` in `hel1`.
3. Delete the default route. Hetzner refuses a second one, so the old one goes
   first. The cluster has no way out from here until the next step is done.
4. Add a route with the destination `0.0.0.0/0` and the private address of the
   gateway you chose.
5. Check that it helped, with a call from a pod that may reach the outside. The
   next node report also arrives within five minutes. The block's next health
   check then no longer names the default route among the problems it reports for
   the cluster.
6. If calls stay unanswered, repeat steps 3 and 4 with the gateway in the third
   location. A gateway can run and still have lost its own way out.

With Hetzner's command line tool, steps 3 and 4 are these two commands. Fill in
the network's name and both addresses:

```bash
hcloud network remove-route --destination 0.0.0.0/0 --gateway "$lost" "$network"
hcloud network add-route --destination 0.0.0.0/0 --gateway "$working" "$network"
```

Leave the route where it is once the lost gateway runs again. The kit keeps any
route whose gateway serves, and it starts or replaces the lost gateway itself.

### The order a cluster boots in

A cluster boots in one order: the gateway, then a complete mirror, then the
nodes. A node's kubelet pulls its image from the gateway's mirror once, with
no fallback to a public registry, and Talos restarts a failed kubelet only when
its inputs change. A node that boots before the mirror holds its images
therefore stays down until Talos's boot timeout reboots it, about 70 minutes
later.

The gateway's `gateway/scripts/prepare.sh` fills the mirror first. It then
copies talosctl, kubectl and the served manifests out of the tools image the
mirror now holds, and only then writes `/var/lib/mitstack-gateway/mirror-complete`.
Caddy, which serves the mirror and the manifests on the private network, starts
only once that file exists, so the gateway answers no `/v2/` request before
the mirror is complete.

The plane reaches the cluster only through Hetzner's API, and the gateway
answers nothing from outside the private network, so the builder carries the
signal. `controlplane/scripts/build-image.sh`, which both builders run, builds
the image while the mirror fills, then asks `https://10.0.0.2/v2/` under the
gateway's CA every 10 seconds, for about 40 minutes at most, until it answers.
It takes that CA from the machine configuration it builds the image with, where
the `TrustedRootsConfig` document `mitstack-gateway` holds it.
Only then does it write its disk and power off. The plane creates a node only
from the snapshot of that disk, so every node boots after the mirror is
complete. While the builder waits, `NextStep` returns no change and `Problems`
says the builder is building the image or waiting for the mirror.

`BuildDeadline`, 60 minutes from the builder's creation, covers the build, that
wait and the disk write, so a mirror that never answers fails the script first.
The plane deletes a builder still running past it and refuses the cluster as
`image-build-failed`, naming where the
builder's CPU and disk last moved.

The gateway copies each image with skopeo, a tool that copies container images
between registries. `skopeoImage` in `gateway/gateway.go` pins the skopeo
image by digest, the rendered `tools.env` names it as `SKOPEO_IMAGE`, and
`prepare.sh` runs it through the gateway's own Docker. Ubuntu 24.04's packaged
skopeo, version 1.13.3, cannot copy an OCI image index, the list that names one
image per CPU architecture, and keep its digest unchanged. trust-manager, one of
the hosting set's components, ships as such an index.

A copy that fails powers the gateway off, because the plane holds no
credential into the cluster and reads only what Hetzner reports. When the
gateway has run and is off before the builder finished, `NextStep` deletes the
builder and refuses the cluster with the class `gateway-mirror-failed`, whose
message names the gateway's image mirror. That refusal comes on the plane's
next call after the gateway powers off, and the plane's tests require it at
least 30 minutes before `BuildDeadline`.

## What the configuration holds

`nodeconfig.Render` starts from the configuration Talos itself generates for a
control-plane node and changes it in these ways. `nodeconfig.RenderWorker`
starts from Talos's worker configuration and makes the same changes, except
where the last row says.

| Concern | What the rendered configuration does | Where |
|---|---|---|
| DNS and time | Every node asks Hetzner's resolvers `185.12.64.1` and `185.12.64.2` and syncs from `ntp1.hetzner.de`, `ntp2.hetzner.com` and `ntp3.hetzner.net`, and Sidero's discovery service is off | `resolverDocument`, `timeSyncDocument` in `nodeconfig/documents.go` |
| Images | `docker.io`, `factory.talos.dev`, `ghcr.io`, `public.ecr.aws`, `quay.io` and `registry.k8s.io` go to every gateway's mirror in turn, with no fallback to the public registry. `factory.talos.dev` serves the installer of each platform `tools.Installers` pins, which a Talos upgrade pulls | `mirrorDocuments` |
| Components | Cilium, its policy CRD, Argo CD, Kyverno, the CloudNativePG operator, the local path provisioner, Istio's four charts, the mesh probe's target and the kubelet serving certificate approver come from the first gateway over TLS. The metadata policy, the four admission policies, the `cnpg-system` and `local-path-storage` namespaces, the database-slice policy, the provisioner's flow policy and the mesh's policies sit in the configuration | `manifestDocuments` |
| Logs | The configuration names no log destination and no kernel log sink, since either would send each line a second time. Talos keeps each service's lines and the kernel's in files under `/var/log` without being told to, and [the telemetry Collector reads them there](#what-the-collector-reads) on a cluster that exports telemetry | None |
| Networking | Flannel and kube-proxy are off, since Cilium replaces both, and etcd and the kubelet bind to the private network | `adapt` |
| Kubelet serving certificate | Every kubelet sets `serverTLSBootstrap: true`, so it asks the cluster to sign the certificate it serves on port 10250 rather than signing one itself. [How the Collector verifies each kubelet](#how-the-collector-verifies-each-kubelet) says why | `kubeletSettings` in `nodeconfig/documents.go` |
| API server's check of each kubelet | With `Cluster.VerifiesKubelets` set, a control-plane node's API server checks each kubelet's certificate against the cluster's authority, as [How each API server verifies the kubelets](#how-each-api-server-verifies-the-kubelets) describes | `adapt` in `nodeconfig/documents.go` |
| Service-account token lifetime | Every API server takes `service-account-extend-token-expiration` set to `false`, on both profiles. Left on, which is Kubernetes's default, the API server stretches each token it injects into a pod to a year, whatever life the token states, and CIS check 1.2.30 fails. A running node takes it from the rollout's `apply-config --mode no-reboot`, as it takes the kubelet authority. The node report reads it back from each API server pod as the node's `apiServer` | `adapt` in `nodeconfig/documents.go` |
| Default route | A Cloud node keeps DHCP on `eth0` and routes everything outside the network through Hetzner's router at the network's first address. The block's network route of `0.0.0.0/0` then carries that traffic to the gateway. Hetzner's DHCP gives the node no default route, and Talos runs no default DHCP on a link that has a `LinkConfig`. A dedicated node with a vSwitch routes through the vSwitch gateway instead | `routeDocuments`, `vswitchDocuments` |
| Talos API from pods | Only pods in `mitstack-node` may hold a Talos identity, with `os:admin`, `os:etcd:backup` or `os:reader` | `talosAPIAccessDocument` |
| Disk encryption | `STATE` and `EPHEMERAL` are LUKS2 volumes, each under a key Talos derives from the node's UUID and the volume's name. `EPHEMERAL`'s key also takes the random salt its node's `STATE` holds. Talos 1.14's disk image holds neither volume, so every node formats and encrypts both on its first boot, under its own UUID and its own salt. The keys protect a disk that leaves its server, and not against whoever holds the Hetzner project's token | `systemVolumeDocuments` |
| User volumes | Each user volume the set names, `local-path-provisioner` on every cluster and OpenBao's in the hosting set, is a directory Talos mounts at `/var/mnt/<name>` | `userVolumeDocuments` |
| Service-account issuer | Every service-account token names `Cluster.ServiceAccountIssuer` as its issuer, which Talos passes to the API server as `--service-account-issuer`. `Render` refuses a control-plane node's cluster with no issuer, or with one that is not https, has no host, or carries a query or fragment. [How AWS comes to trust a cluster's tokens](#how-aws-comes-to-trust-a-clusters-tokens) says why | `adapt` in `nodeconfig/documents.go`, `checkIssuer` in `nodeconfig/nodeconfig.go` |
| Worker nodes | A worker joins through a name its own static hosts give the API load balancer's address and each control-plane node's, as [the section on a lost location](#how-the-nodes-reach-the-api-when-a-location-is-lost) explains, and carries no manifest and no Talos API access, since only a control-plane node applies either. Its secrets are the Talos and Kubernetes CA certificates, the trustd and bootstrap tokens and the discovery identity. It holds no CA key, so neither the etcd authority's key nor the service-account signing key | `RenderWorker`, `documents` |

A control-plane node's configuration holds every key of the cluster, its
certificate authorities included, but no admin client certificate. Talos's etcd
bootstrap accepts only `os:admin`, its full-rights role, so the gateway runs
it once with a short-lived talosconfig from `Secrets.AdminTalosconfig` and
deletes that file on exit.

### The order the manifests apply in

Talos applies a control-plane node's manifests in the order of their names,
after it moves every Namespace and then every CRD to the front. A create that
fails for any reason but a malformed object ends the pass, and Talos tries the
whole pass again later. A webhook that cannot answer yet therefore holds back
every object after the one it refuses.

`applyOrder` in `components/order.go` sets that order, and `TalosName` puts
each manifest's place in it before its name. A node's configuration therefore
names Cilium `00-cilium`, and the gateway serves it at `/manifests/00-cilium.yaml`.
The order runs in five groups.

| Group | Manifests | Why it comes there |
|---|---|---|
| Mesh dataplane | Cilium, its policy CRD, Istio's base chart, istiod, istio-cni and ztunnel | A pod outside `kube-system`, `istio-system` and `kyverno` starts only once istio-cni and ztunnel run |
| Cluster reporting | The node report, the cluster tokens and the Collector | A component that never starts still leaves the platform its report |
| Components and policies | Every other component, policy, key and volume | No object here waits on a webhook but Istio's, whose pod runs outside the mesh |
| What a webhook validates | external-secrets and trust-manager, whose charts hold cert-manager objects, then `mitstack-hosting-tls` and the Barman Cloud plugin, which holds two Certificates and their Issuer | cert-manager's and trust-manager's webhooks answer only once their pods run |
| Later manifests | The topology labeller, `mitstack-require-image-digest`, the signature policy, the telemetry Collector, the runner pool's manifests, `mitstack-generate-database-peers`, the report's and lease job's rights over their finished Jobs, Kyverno's access for the database peers, then the kubelet serving certificate approver, in the order they joined | At the end a new manifest changes no other manifest's `TalosName`, so no gateway's list changes for it |

A new manifest takes a place in `applyOrder`, since `TalosName` panics on one
it leaves out. `TestBuilder_TalosAppliesEveryObjectAWebhookInterceptsAfterTheWebhookTheMeshAndTheNodeReport`
in `controlplane/render_test.go` sorts the Default and hosting sets as Talos
v1.14.4 does. It fails when an object a webhook's rules intercept applies
before the webhook's own manifests, ztunnel or istio-cni, or before the node
report and the cluster tokens.

## How each node is labelled with its zone

Every node carries two Kubernetes labels that say where it runs. The label
`topology.kubernetes.io/zone` holds its Hetzner location, `fsn1`, `nbg1` or
`hel1`. The label `topology.kubernetes.io/region` holds `eu-central`, the
Hetzner network zone every location of a cluster sits in, which
`controlplane.NetworkZone` names. A dedicated worker in Hetzner's `HEL1-DC1`
data centre takes `hel1`.

The labels reach the two kinds of node by two routes, since Talos sets a
node's labels only from its machine configuration.

| Node | Where its labels come from | Why |
|---|---|---|
| A Cloud node | The topology labeller, a CronJob in `kube-system` that the `topology` package renders | Every Cloud node boots a configuration its image embeds, one for the three control-plane nodes and one for every worker of a Cloud pool, so neither configuration can name a node's own location |
| A dedicated worker | Its own configuration, from `nodeconfig.Node.Labels`, which a block fills with `controlplane.TopologyLabels` and the worker's location | Each dedicated worker gets a configuration rendered for it alone |

`nodeconfig.Render` refuses `Node.Labels` on a Cloud node, which would land on
every Cloud node, and refuses a label that replaces `mitstack.dev/subscription`.
It also refuses a label in Kubernetes's own `kubernetes.io` and `k8s.io`
namespaces unless NodeRestriction lets a kubelet set it, as it does the two
topology labels. A worker's Talos applies the node's labels with the kubelet's
credentials, so the API server would refuse such a label and every other label
of the node with it. A `node-role.kubernetes.io/` label is refused this way.
The rule also holds for a dedicated control-plane node, though Talos labels one
with an administrator's client, so a dedicated node's labels follow one rule
whatever its role. Talos's own validation refuses a key or value that is no
Kubernetes label.

The labeller runs every five minutes on a control-plane node. It names each
Cloud node by the name Hetzner gives its server, which is the node's Kubernetes
name. Each run lists every node once. While a node it names has not joined, it
labels no node, and the run fails on a last line that names the missing node.
Once every node it names has joined, it labels each one with `kubectl label
--overwrite`, the control-plane nodes first. A list that fails stops the run
without a label, so the CronJob's failed Job shows it. Each label it sets names
the field manager `mitstack-node-topology` in the Node's `managedFields`. A
label that `kubectl` set by hand names `kubectl-label` there instead, until the
next run takes it over. The node report carries each zone label's managers as
`zoneLabelManagers`, so the platform can tell which mechanism set it.

The labeller also labels each burst member of a Cloud pool
`mitstack.dev/burst=true`, and takes that label off every other node it names,
as [Steady and burst members](#steady-and-burst-members) describes. Once it
has labelled every node, it reads the pods on each burst member and evicts each
pod that must not run there, meaning each of its required node affinity terms
excludes the burst label. It leaves a pod that is already leaving or has
finished. An eviction is the request a drain makes, so it honours the pod's
disruption budget, the limit a workload sets on how many of its pods may be
down at once. When a budget holds a pod, the labeller still evicts the rest,
and the run fails so that the next one tries again. kubectl's refusal of the
eviction names no budget, so the labeller asks the API again with a dry-run
eviction, which changes nothing and whose answer names the budget. The run's
last line names the first pod a budget held, its burst member and that answer.
A pod that has left before its eviction counts as moved. Any other refused
eviction, or pods it cannot read, stops the run there, with every node already
labelled. A budget's last line reads as in:

```text
label-nodes: pod argocd/argocd-server-0 stays on burst node fsn1-3 until a later run evicts it: The disruption budget argocd-server needs 1 healthy pods and has 1 currently
```

The node report keeps the last 256 bytes of a failed kit Job's log, and
`report.Read.ScheduledFailure` reads that line back from the newest finished
run of a CronJob. A run that succeeded after it clears it. While the newest
finished run failed, the robot cluster module shows
`robotcluster.CauseLabellerFailed` in the health of a cluster whose Cloud pool
scales, with that line as the detail. A run that failed only because a node it
names had not joined yet counts as no failure there, since a growing pool's new
member has not joined until it boots. `topology.AwaitsJoin` recognises that
run's last line. A node that never joins still shows: until the newest node
report names every Cloud worker, the cluster reads unknown and names the worker
the report lacks.

### Why a node joins with the startup taint

A pod that spreads by zone counts only the nodes that carry a zone when the
scheduler places it. A Cloud node gets its zone from the labeller minutes after
it joins, and a dedicated worker gets its own at once. Placed in that gap, a
spread workload sees one zone, packs its pods there, and then can never be
spread again, since a later pod would break the skew it already holds. Harbor's
database showed it: two of its pods and the third's join Job all landed on the
one dedicated worker.

A node that could take such a pod therefore registers with the taint
`mitstack.dev/unlabelled`, which keeps every pod that does not tolerate it off
the node:

| Node | Joins with the taint |
|---|---|
| A Cloud control-plane node | Yes |
| A Cloud worker of a pool the autoscaler scales | Yes |
| A node whose configuration gives it a zone, such as a dedicated worker or a dedicated control-plane node whose labels carry one | Yes |
| A Cloud worker of a pool without the autoscaler | No, since a spread pod cannot land on a node without a zone, and the labeller labels no node until this one has joined |
| A dedicated node without a zone | No, nothing would lift the taint |

The kubelet sets the taint only when its Node registers, so a node that joined
before kit release v0.200.0 keeps no taint, and a cluster built before it keeps any pod
already packed into one zone. Only a fresh build spreads such a workload.

Once every node it names has joined and been labelled, the labeller lifts the
taint from each of them. It also lifts it from each other node that carries a
zone, such as a dedicated worker. It leaves a node whose zone its own field
manager set but that it does not name, which is a node the autoscaler ordered
and the autoscaler's labeller lifts. It names each tainted node that has no
zone in its output and leaves that node tainted, without failing the run. A
lift the API refuses fails the run, on a last line that names the node and the
API's answer.

The labeller lifts the taint with a JSON patch it sends the API itself, which
removes the taint only while it is still at the place the node list showed.
`kubectl patch` would first read the node, and the labeller may read only the
nodes it names, so it could not lift the taint from a dedicated worker.

The labeller runs in `kube-system`, which istio-cni leaves out of the mesh. A
pod in the mesh waits for istiod, as
[How istiod keeps a copy when a node is lost](#how-istiod-keeps-a-copy-when-a-node-is-lost)
describes, and ztunnel finds istiod through CoreDNS. Neither istiod nor CoreDNS
tolerates the taint, so a labeller inside the mesh would wait for its own
first lift.

Only the pods a cluster needs before the first lift tolerate the taint: the
labeller itself, Cilium's agent, its Envoy proxy and its operator, and Istio's
CNI agent and ztunnel. Each spread workload waits, and so does a CloudNativePG
database cluster, whose operator gives its pods and Jobs only the database
cluster's own tolerations. The labeller runs every five minutes, so a new
cluster's workloads start up to five minutes later than they did.

The labeller names two sets of Cloud nodes, which `Plane.topologyManifests` in
`controlplane/topology.go` lists. It names the three control-plane nodes from
the plane's own names, one for each location, so the labeller a cluster is
built with names them before their servers exist. It names the workers of a
Cloud pool, the Cloud workers a block adds to a running cluster as
[How a block takes node pools](#how-a-block-takes-node-pools) describes, from
Hetzner's list. `Plane.Release` takes the state `Plane.Read` returns, which
holds the cluster's servers as Hetzner lists them. It reads each server
labelled with the role `cloud-worker` from that state, and names it with the
location Hetzner records for that server. The workers follow the control-plane
nodes in name order, so one cluster's labeller renders the same bytes however
Hetzner orders its servers.

Each entry of the list reads `<node name>=<zone>`. A node's name is its
server's name, which starts with the app's name and the first characters of
the subscription's id. A pool worker's name ends in its location and its
number there. For example, a cluster of the app `shop` with one pool worker in `fsn1` gives the
labeller this list:

```text
shop-sub-0123-node-fsn1=fsn1 shop-sub-0123-node-nbg1=nbg1 shop-sub-0123-node-hel1=hel1 shop-sub-0123-cloud-worker-fsn1-1=fsn1
```

A pool worker therefore gets its two labels in three steps. The block creates
the worker's server. The block's next commit of the release then carries a
labeller that names the worker, as
[the section on a running cluster](#how-a-running-cluster-takes-a-releases-components)
describes. The labeller's first run after Argo CD applied that commit labels
the node. A cluster that already runs a pool worker when it takes this release
gets that worker's labels the same way, from the upgrade's commit. Until the
labels land, the worker's Node carries neither, and the node report shows its
`zone` and `region` as `null`.

The labels stay with the labeller because no other owner reaches a running
pool worker. Talos labels a node only from its machine configuration, and a
pool worker's is the one the worker image embeds, which the block holds the
keys to render only during the install. The other route would be a component,
one of the sets of manifests a release carries, that states the Node object
with its labels. Argo CD deletes an object it applied once a release stops
stating it, so it would delete the Node object of a running node.

The labeller's ClusterRole grants `get` on the Cloud nodes it names, `list` and
`patch` on every node, `list` on pods and `create` on pod evictions, and
nothing else. The patch reaches every node because the labeller lifts the
startup taint from a node that carries its own zone, which it names nowhere. It
cannot change a pod but by evicting it, and it cannot touch a node's status,
which the API server serves apart from the rest of a Node. A `patch` on a node
still reaches more than the two labels and the taint.
It can change the node's other labels and its annotations, add or remove a
taint, mark the node unschedulable, and set its pod address ranges or provider
ID while they are still empty. It can also add a finalizer, which would hold up
a deletion of the node, such as the one `etcd/scripts/remove-member.sh` makes.
Labels and taints steer where pods land, and the hosting flows admit calls from
a node by its `node-role.kubernetes.io/control-plane` label. On a control-plane
node, a patch can take that label away. On a worker, a patch can add it, and
the hosting flows would then admit that worker's calls to the webhook ports
10250 and 6443 they open to the control plane.

The grant is acceptable because only a pod running as the labeller's service
account holds it. Running such a pod takes the right to create pods in
`kube-system`, which already reaches further: a pod there can mount any
Secret of Kubernetes' own components and can run privileged, since Talos's
pod security and every Kyverno pod policy leave `kube-system` out, as
[How the security scan runs](#how-the-security-scan-runs) explains. The
labeller's own pod runs the kit's tools image, as a user other than
root, on a read-only root file system.

A cluster gains the labeller and the report's zone fields only when it is
built from a release that carries them. A running cluster's nodes keep the
configuration their snapshot embedded, which the kit never changes after the
install. The gateway fills its image mirror once, at its first boot, so the
nodes could pull no newer tools image either.

## How CoreDNS keeps a replica in each location

CoreDNS is the cluster's DNS server, which every pod asks to find a Service by
name. This section is for an engineer who changes where a cluster's system
pods run. A cluster whose nodes span more than one Hetzner location, such as
`fsn1`, `nbg1` and `hel1`, runs one CoreDNS replica in each, so the pods left
running keep resolving names while one location is down.

Talos creates CoreDNS itself at a cluster's first build, as a Deployment of
two replicas that prefers two different nodes. A Talos v1.14.4 machine
configuration can turn that Deployment on or off and choose its image, and
nothing else, as
[`KubeCoreDNSConfig`](https://github.com/siderolabs/talos/blob/v1.14.4/website/content/v1.14/reference/configuration/kubernetes/kubecorednsconfig.md)
says. Talos never applies the Deployment again, as
[the section on a running cluster](#how-a-running-cluster-takes-a-releases-components)
explains, and a running node never takes a new machine configuration.

The kit therefore carries CoreDNS as a release component named `coredns`. A
release is the set of components one kit version carries, and a component is
a group of manifests. A block, which the top of this file defines, commits
them to the cluster's repository at each upgrade. Argo CD, the tool in the
cluster that applies what that repository holds, applies each component
through an Application of its own, here `component-coredns`.
[How a running cluster takes a release's components](#how-a-running-cluster-takes-a-releases-components)
describes that path.

`components.CoreDNS` renders the Deployment that `CoreDNSDeployment` in
Talos's
[`coredns.go`](https://github.com/siderolabs/talos/blob/v1.14.4/internal/app/machined/pkg/controllers/k8s/internal/k8stemplates/coredns.go)
renders, with five fields changed:

| Field | Talos | The kit | Why |
|---|---|---|---|
| `replicas` | 2 | One for each distinct location it is given | Each location holds one replica |
| `topologySpreadConstraints` | None | `maxSkew: 1` over `topology.kubernetes.io/zone`, `whenUnsatisfiable: DoNotSchedule`, counting the pods labelled `k8s-app: kube-dns` of one pod template, which `matchLabelKeys: [pod-template-hash]` sets, and `minDomains: 3` for three locations | The scheduler places no second replica of a release in a location while another location has none, also while that other location has no node left |
| `strategy.rollingUpdate.maxSurge` | Unset, which Kubernetes reads as 25 percent, one pod | 0 | A rollout never runs more replicas than locations, and the spread puts each new one in a location that has no new one yet |
| `image` | The tag | The tag with the digest `components/image.go` pins | Each node pulls the exact image the gateway's mirror holds |
| `securityContext` of the pod | None | `runAsNonRoot: true` | The image runs as user 65532, and the kubelet refuses to start one that would run as root |

`Plane.Release` adds the component for `controlplane.Locations`, the three
locations the control-plane nodes run in. A Cloud pool may list only those
locations, so every cluster the `controlplane` package builds runs three
replicas. `components.CoreDNS` renders nothing for a cluster in one location,
which keeps the Deployment Talos created. The build applies none of this.
Talos's own CoreDNS manifest applies before every manifest of the kit and
creates the Deployment first, so Talos would skip a copy of the kit's. A new
cluster runs Talos's two replicas until the block commits its first release.

Every location holds a control-plane node, and CoreDNS tolerates the taint a
cluster that runs its apps on workers keeps on those nodes. Each location
therefore always has a node that can take its replica, and the kit pins no
replica to a control-plane node.

When a block commits the first release that carries the component, a running
cluster in three locations changes in these steps:

1. Argo CD's `component-coredns` Application applies the Deployment over the
   one Talos created. It applies by server-side apply, where the API server
   records which writer, its field manager, set each field. Argo CD v3.5.5
   forces conflicts on such an apply, as line 486 of gitops-engine's
   [`resource_ops.go`](https://github.com/argoproj/argo-cd/blob/v3.5.5/gitops-engine/pkg/utils/kube/resource_ops.go#L486)
   sets, so it takes `replicas` and the image over from Talos's field
   manager. The component's handover Job then removes Talos's field manager
   from the Deployment, so Talos owns no field of it and Argo CD owns the
   Deployment from then on.
2. The pod template is the part of a Deployment that says how each pod runs.
   The kit's template adds the spread and names the image by digest, so the
   Deployment rolls, replacing its pods with pods built from the new template.
   A ReplicaSet is the object through which a Deployment runs the pods of one
   template. The new replica count arrives in the same apply, so the
   Deployment controller first scales Talos's ReplicaSet up for a moment, and
   removes the extra pod again during the rollout. It starts the first new
   replica in any of the locations, while Talos's two keep answering.
3. Once that replica is Ready, the Deployment stops one of Talos's replicas
   and starts the next new one in a location that has no new one yet. It does
   the same for the last.
4. At least two replicas answer throughout. A replica that stops waits five
   seconds before it shuts down, the `lameduck 5s` of the Corefile Talos
   created, and reads not ready meanwhile, as
   [CoreDNS's health plugin](https://github.com/coredns/coredns/blob/v1.14.7/plugin/health/README.md)
   says. The Service then sends it no new lookup while it still runs.

No other workload restarts. A later release that renders the same Deployment
restarts no CoreDNS pod.

The scheduler counts a location while a node in it carries the zone label,
even while that node is down or cordoned. A node without the zone label yet,
such as a new pool worker before the labeller's next run, takes no replica.
`minDomains: 3` tells the scheduler that three locations exist, so a location
whose last Node object is gone still counts. Its replica waits for a node there
and never starts beside another one, where it would stay. For two locations the
kit sets no `minDomains`, so there the replica of a location without a Node
object starts beside the other one.

When a location's nodes all go down, the replacement for its replica waits as
Pending, the replicas of the other two locations answer, and it starts there
once a node is Ready again. The Deployment meanwhile keeps `Progressing` with
reason `NewReplicaSetAvailable`, which Kubernetes never times out, as line 794
of
[`deployment_util.go`](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/deployment/util/deployment_util.go#L794)
shows. Argo CD reads it as `Progressing` while fewer replicas are available
than updated.

When a release changes the pod template while one location takes no new pod,
the rollout stops that location's replica too, and its replacement waits as
Pending. The other two replicas answer throughout, and a cluster reads as
follows:

| When | The Deployment reads | Argo CD reads |
|---|---|---|
| Until the progress deadline | `Available=True`, and `Progressing=True` with reason `ReplicaSetUpdated`, with two replicas Ready | `Progressing` |
| 600 seconds without progress, the default `progressDeadlineSeconds` that Talos's Deployment keeps | `Progressing=False` with reason `ProgressDeadlineExceeded` | `Degraded`, as lines 39 to 58 of gitops-engine's [`health_deployment.go`](https://github.com/argoproj/argo-cd/blob/v3.5.5/gitops-engine/pkg/health/health_deployment.go#L39-L58) decide |

The block's read-back checks from
[the node report](#what-the-node-report-carries), which the cluster posts to
the platform, that the cluster runs each component as the release states it. `ReadBack` in `rollout/rollout.go` wants
every Application Healthy, so it keeps reporting `component-coredns` with
that health. Once a node of that location is Ready again, the replica starts
there and the rollout finishes, and the read-back then succeeds.

No release may drop the component from a cluster that carries it. Argo CD's
resources finalizer, the marker that has Argo CD delete every object an
Application applied before the Application itself goes, would delete the
Deployment, and Talos would not create it again.

Two tests check the render against golden files, the recordings of the
expected render in `components/testdata/golden/`.
`TestRelease_AClusterInFsn1Nbg1AndHel1RunsThreeCoreDNSReplicasWithASpreadThatAllowsNoTwoInOneLocation`
in `controlplane/release_test.go` finds in a release the Deployment that
`coredns-3-locations.yaml` records, with its spread and its `maxSurge: 0`.
`TestCoreDNS_RunsTalossDeploymentWithOneReplicaInEachLocationAndLeavesAClusterInOneLocationToTalos`
in `components/components_test.go` compares the render for two and three
locations with those recordings byte for byte, and finds none for one.

## How the controllers run one replica in each zone

This section is for an engineer who changes where the pods talos-cluster-kit
installs on a cluster run. A controller is a program that keeps one kind of
Kubernetes object as it was asked for, such as the CloudNativePG operator,
which runs every Postgres database on a cluster. When the nodes a controller
may run on span two zones, the release runs it as two replicas, one in each.
Over three zones it runs three replicas in total, one per zone. Losing one
zone then leaves the others to carry on.
This section calls that change the spread. A zone here is a Hetzner location
such as `fsn1`, which each node carries as its label
`topology.kubernetes.io/zone`, as
[the section on node labels](#how-each-node-is-labelled-with-its-zone)
describes.

### The controllers the release spreads

Each row is one manifest of the kit. The replicas follow the zones, two over
two zones and three over three or more. The last column names where the project
behind it supports the replicas. Where only one replica acts, the replicas
share a Lease, a Kubernetes lock object, and the one that holds it acts.

| Manifest | Deployments | Replicas over two and over three zones | Which replica acts | Source |
|---|---|---|---|---|
| `kyverno` | The admission controller, which answers the API server for every new pod | 3 and 3 | All of them | Kyverno's [high-availability guide](https://kyverno.io/docs/guides/high-availability/), which supports no fewer than three |
| `kyverno` | The background, cleanup and reports controllers | 2 and 3 each | The one that holds the Lease | The same guide |
| `argocd` | The server, the repo server and the ApplicationSet controller | 2 and 3 each | All of them, except that one ApplicationSet controller holds the Lease | The high-availability values in the [chart's README](https://github.com/argoproj/argo-helm/blob/argo-cd-10.10.5/charts/argo-cd/README.md#high-availability) |
| `cilium` | Cilium's operator, which clears away the records that lost nodes and pods leave behind | 2 and 3 | The one that holds the Lease | Its [chart's values](https://github.com/cilium/cilium/blob/v1.19.12/install/kubernetes/cilium/values.yaml), whose `operator.replicas` sets the count |
| `cloudnative-pg` | The operator | 2 and 3 | The one that holds the Lease | Its [installation guide](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.1/docs/src/installation_upgrade.md) |
| `kubelet-serving-cert-approver` | The approver, which signs off the certificate each node's kubelet asks for | 2 and 3 | The one that holds the Lease | Its [high-availability install](https://github.com/alex1989hu/kubelet-serving-cert-approver/blob/v0.12.1/deploy/ha-install.yaml) |
| `cert-manager` | The controller, the CA injector and the webhook | 2 and 3 each | The one that holds the Lease, and every webhook | Its [best-practice guide](https://cert-manager.io/docs/installation/best-practice/#high-availability) |
| `trust-manager` | trust-manager | 2 and 3 | The one that holds the Lease, and every webhook | Its [chart's values](https://github.com/cert-manager/trust-manager/blob/v0.26.0/deploy/charts/trust-manager/values.yaml) |
| `external-secrets` | The controller and the webhook | 2 and 3 each | The one that holds the Lease, and every webhook | Its [chart's values](https://github.com/external-secrets/external-secrets/blob/v2.11.0/deploy/charts/external-secrets/values.yaml), `replicaCount` with `leaderElect` |
| `plugin-barman-cloud` | The [Barman Cloud plugin](#how-a-postgres-cluster-backs-up), which backs each database up | 2 and 3 | All of them | The [plugin's guide](https://github.com/cloudnative-pg/plugin-barman-cloud/blob/v0.16.0/web/docs/installation.mdx), under "Running Multiple Replicas" |
| `mitstack-egress-guard` | The [egress guard](#how-a-copy-reaches-the-outside-through-the-egress-guard), a proxy on a cluster that hosts the platform | 2 and 3 | All of them | `components/hosting/egress-guard.yaml`, whose replicas share no state |
| `argocd` | [Argo CD's Redis](#how-argo-cds-and-harbors-redis-keep-running), as three servers behind three proxies | 1 and 3 each | One server takes the writes, and every proxy leads to it | The [high-availability guide](https://github.com/argoproj/argo-cd/blob/v3.5.5/docs/operator-manual/high_availability.md) |
| `harbor` | [Harbor's Redis](#how-argo-cds-and-harbors-redis-keep-running), on a cluster with Harbor on | 3 and 3 | One server takes the writes | Harbor's [guide](https://goharbor.io/docs/2.15.0/install-config/harbor-ha-helm/), and its chart's [Sentinel support](https://github.com/goharbor/harbor-helm/blob/v1.19.4/docs/High%20Availability.md) |
| `mitstack-mesh-probe` | The [mesh probe's target](#how-the-node-report-shows-the-mesh-refusing-a-call), a web server that answers one fixed line | 2 and 3 | All of them | `components/mesh/probe.yaml`, whose replicas share no state |

Only the holder of the Lease reconciles, which means it changes the cluster to
match what an object asks for. Another replica takes the Lease over once the
holder stops renewing it, within 15 seconds for the CloudNativePG operator. External Secrets, the
ApplicationSet controller and the approver elect a leader only when told to.
The kit therefore sets that in `components/render/external-secrets-values.yaml`,
`components/render/argocd-values.yaml` and
`components/kubelet-serving-cert-approver/approver.yaml` for every cluster,
since it does no harm to a single replica.

Every replica of the CloudNativePG operator serves its admission webhook, the check the
Kubernetes API runs before it stores a Postgres resource, with the certificate
in the one Secret `cnpg-webhook-cert`. The plugin answers the operator's
backup calls from every replica, since the part that serves them needs no
leader. All of its replicas read their certificates from the cert-manager
Secrets `barman-cloud-server` and `barman-cloud-client`, and answer behind the
one Service `barman-cloud`.

### The parts of which one instance acts at a time

Two instances of some programs must not act at once, and those programs hold
no election of their own. They are Sealed Secrets, the local path provisioner,
the cluster autoscaler's three helpers, the egress guard's policy writer, the
push listener and Argo CD's application controller.
The kit starts each of them through `run-with-lease`, a small program of its
own in `cmd/run-with-lease`. It waits until its pod
holds a Lease, starts the part's program, and passes stop signals and the exit
code on. When it cannot renew the Lease, it stops the program before another
instance may take the Lease over. It reads the clock for that, so it also stops
the program when the API server gives no answer at all. An init container
copies `run-with-lease` out of the tools image into the pod.

The times below are worked out from the settings. Nobody has measured them on
a cluster yet.

| Part | How it runs over two zones or more | When the node of the active instance is lost |
|---|---|---|
| Sealed Secrets, which opens the encrypted secrets a repository holds | One instance in each zone, up to three. A waiting one passes each call to its Service on to the active one | Another takes over within about 40 seconds, and a new sealed file waits until then |
| The local path provisioner, which makes a volume on a node's own disk | One instance in each zone, up to three | Another takes over within about 40 seconds, and a new volume waits until then |
| The cluster autoscaler, with its labeller, retirer and ranker | One instance in each zone of the control plane, up to three. The autoscaler elects its own leader, and each helper has a Lease of its own | Another takes each over within about 40 seconds. Until then no server is ordered or removed |
| The [egress guard's](#how-a-copy-reaches-the-outside-through-the-egress-guard) policy writer, `mitstack-egress-policy`, on a cluster that hosts the platform | One instance in each zone of the control plane, up to three | Another takes over within about 40 seconds. Until then the guard keeps its last policy, deny list and token, and [the token lasts longer than that](#how-long-the-guards-token-lasts-when-the-policy-writer-is-lost) |
| The push listener, `mitstack-push-listener`, which [has Argo CD read a repository as a commit lands](#how-argo-cd-hears-of-a-commit-at-once) | One instance in each zone of the control plane, up to three | Another takes over within about 40 seconds and has Argo CD read every repository, so it finds a commit of that time then |
| Argo CD's application controller | One instance in total, also on one zone | It starts on another node after about a minute and a half. What runs goes on running, and no new commit is applied until then |
| Argo CD's notifications controller | One instance in total, without a Lease | It starts on another node after about a minute and a half |
| The telemetry Collector's cluster copy, `mitstack-telemetry-cluster` | One instance on every node, which [scrapes that node alone](#what-the-cluster-copy-scrapes). The Collector's own election picks the one that also reads the cluster's events and state | Another takes over within about 20 seconds. The events of that time reach no backend |

The 40 seconds are the 30 seconds a Lease lasts and one more try to take it.
When the API server answers slowly it can take up to a minute, and a test holds
`run-with-lease` to that. An instance that stops in good order gives its Lease
back, so another then takes over within about seven seconds.

The minute and a half has three parts. Kubernetes counts a node as lost once it
has been silent for 50 seconds. The pod of either Argo CD controller leaves such
a node 30 seconds later, where the default is 300. The new pod then has to
start. A notifications controller on a node that is cut off but still runs may
send a message a second time.

Argo CD's chart makes its application controller a StatefulSet, and Kubernetes
[starts no second pod of one](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/#non-graceful-node-shutdown)
while it cannot tell whether the first still runs. The release therefore runs
the controller as a Deployment of one replica, and keeps the StatefulSet at
zero replicas. In the first release that does so, the new controller waits
until the pod `argocd-application-controller-0` is gone, since that pod takes
no Lease. If that pod's node is lost just then, the wait lasts until the node
answers or its Node object is deleted. The
other parts under `run-with-lease` have no such wait. During that first
release an old instance without a Lease and a new one may run side by side for
a moment.

The controller of GitHub's runners, which only some clusters run, keeps one
replica. Its project supports a second and the kit does not use it. It starts
on another node about six minutes after a loss, 50 seconds and then Kubernetes'
default of 300, and until then no new runner starts.

### How Argo CD's and Harbor's Redis keep running

Redis holds what Argo CD and Harbor want to read fast. The kit runs each as
three servers, of which one takes the writes and two follow it. A Sentinel, a
small watcher, runs beside each server. When two Sentinels no longer reach the
server that writes, they make another one write. The kit renders both from the
chart [redis-ha](https://github.com/DandyDeveloper/charts/tree/master/charts/redis-ha),
the one Argo CD's own chart uses for its high-availability form. No server
keeps its data on a disk.

| | Argo CD's Redis | Harbor's Redis |
|---|---|---|
| When it runs three servers | When the nodes that may run it lie in three zones. Those are the workers, and the control-plane nodes of a cluster whose apps run on them. With fewer zones it stays the one Redis of Argo CD's chart | On every cluster with Harbor on |
| How its callers find the server that writes | Through three HAProxy proxies, one in each zone, behind the same Service as before | Harbor asks the Sentinels itself |
| Where the servers run | One in each zone, by a required rule | The same over three zones. Over two zones, one zone holds two servers |
| What it holds | A cache, which Argo CD's guide calls [safe to rebuild](https://github.com/argoproj/argo-cd/blob/v3.5.5/docs/operator-manual/high_availability.md) | The sign-ins of people who use Harbor's pages, the queue of its jobs, and the caches of its registry and scanner |
| While a server waits for a zone without a worker | An Update [goes on](#when-the-gate-passes-a-waiting-instance) | An Update waits, since one more server away would leave no two Sentinels to agree |

The writes pause while another server takes over. These times were measured with
the kit's own manifests and Redis image in containers on one machine, and not on
the nodes of a cluster:

| What happens | How long the writes pause | Rounds measured |
|---|---|---|
| The server that writes is stopped, as in an Update or a drain | One to three seconds, and no answered write was lost | 20 for each Redis |
| The server that writes is lost | 11 to 13 seconds, of which the Sentinels wait 10 before they call it lost | 20 for each Redis |
| It is lost and the two Sentinels left each vote for themselves | About 32 seconds, since they vote again after 20 | 10 for Harbor's |

Before Kubernetes stops a server or its Sentinel, it runs a step in each, the
`preStop` hook. The server that takes the writes listens to the events its
Sentinel publishes, holds its clients' writes and asks that Sentinel to make
another server write. It stops once the Sentinel names another one. If the
Sentinel refuses, the server takes writes again and repeats its request at the
next event, such as the return of a server the Sentinel had counted as down.

The Sentinel stays until its server has ended and each other Sentinel it can
reach names the new writer. It waits three seconds at most for each of the two.

A server stops without a handover when its Sentinel is gone, or when no other
server took over within 40 seconds. Kubernetes then records that the hook
failed, as the event `FailedPreStopHook`. The two other Sentinels make another
server write as they do after a loss.

Seven limits follow from this form:

- Redis copies a write to the other servers after it has answered it. A server
  that is lost, and not stopped, can take its last writes with it.
- Kubernetes restarts a Sentinel that hangs up to a minute late, since the
  Sentinel first waits for its server to end. The two others can still agree.
- A Sentinel refuses a handover when neither other server has answered it for
  five seconds, and it sends no event if one answers again within ten. A server
  told to stop at that moment takes writes for up to 40 seconds more, and then
  stops without a handover.
- Argo CD's cache is empty for about a minute when a cluster moves from one
  Redis to three, or back. Argo CD builds it again from Git and the cluster.
- The first release with three Harbor servers replaces the one that ran before.
  People sign in to Harbor's pages again, and a job that was queued and had not
  started is lost. Harbor puts its scheduled jobs back from its database.
- Both sets start their three servers at once, but the first server of each
  begins as the one that writes. If its zone has no worker when all three start
  from nothing, the set has no server that writes until it runs.
- Over two zones, the loss of the zone with two Harbor servers stops Harbor's
  Redis until that zone is back.

The first release with three Harbor servers also stops Harbor for a while. The
one Redis goes before the new servers run. On a cluster with workers in three
locations, each instance of Harbor's database is replaced too, and the one that
writes goes last. Until both are back, a pull or a push can fail and
Harbor's pages can answer with an error. Pods that already run keep running.

`smartShutdownTimeout` is 0 in `components/harbor/setup.yaml`, so a database
instance that stops ends its connections at once. With the operator's default it
refuses new ones for up to 180 seconds first, and Harbor's core cannot start
meanwhile. An Update of one test cluster ran with that default:

| What was read from outside | What it showed |
|---|---|
| Harbor's health page | Not healthy for about six and a half minutes |
| The registry's address `/v2/`, twice a second without a login | 57 wrong answers, the longest row of them over 39 seconds |

Nobody pulled an image with a login in that time, so how long pulls failed is
not known. With the 0, an Update of a test cluster from release 0.269.0 left 36
of 4,236 pulls unanswered, in gaps of 19, 16 and 1 seconds. The build it moved
to did not have the handover of Redis described above yet.

Harbor's documentation asks for a
[highly available Redis of your own](https://goharbor.io/docs/2.15.0/install-config/harbor-ha-helm/)
and its chart supports [Sentinel](https://github.com/goharbor/harbor-helm/blob/v1.19.4/docs/High%20Availability.md).
Neither names the Redis versions it supports, so Harbor on Redis 8 is unproven
until a scratch cluster has pushed and pulled an image with the writing server
stopped.

### How the release counts the zones

`Plane.Release` in `controlplane/release.go` renders the
[release](#how-a-running-cluster-takes-a-releases-components), the components
a running cluster takes from its repository. A few controllers may run on the
control-plane nodes, so the zones of those nodes count for them:

| Controller | Zones that count |
|---|---|
| The approver, the cluster autoscaler, the egress guard's policy writer and the push listener | Those of the control-plane nodes alone, where they run |
| The CloudNativePG operator and istiod, on a cluster whose runners isolate their jobs | Those of the control-plane nodes alone, since [each may read every namespace's Secrets](docs/runner-services.md#where-the-readers-of-every-secret-run) |
| Cilium's operator | Those of every control-plane node, together with those of the workers the next table counts, since it runs on any node |

For every other controller, the release counts the zones of the nodes this
table counts:

| Node | Counts when | Why |
|---|---|---|
| A control-plane node | The plane keeps apps on its control-plane nodes | A plane that runs apps on workers gives these nodes a taint, a mark that keeps off every pod without a matching toleration, and of the controllers only the approver, the cluster autoscaler, the egress guard's policy writer, the push listener and Cilium's operator carry one, joined by the CloudNativePG operator on a cluster whose runners isolate their jobs |
| A worker of a [Cloud pool](#how-a-block-takes-node-pools) | Hetzner lists its server, on or off, or the network records [its replacement](#how-a-cloud-worker-is-replaced), and it is not a [burst member](#steady-and-burst-members) | A worker that is away for a while comes back or gets a successor in the same location. Every kit pod refuses a burst member, which the pool removes once it is idle |
| A [Robot worker](#the-robot-cluster-module-for-a-cluster-with-a-robot-worker), a dedicated server | The plane names its location in `Plane.WorkerLocations` | Hetzner Cloud keeps no record of the server, so the plane cannot read where it stands |

The robot cluster module names a dedicated server's location once Talos is
written to it. The module reads that location from the server's own record at
Hetzner and stores it as a label on the cluster's network. The node carries the
same location as its zone, which Talos sets from the machine's configuration.
Cloud workers in two locations and a dedicated server in the third therefore
make three zones. A Robot worker whose location the plane does not name counts
toward no zone. If its node carries no zone label either, it takes a replica of
Cilium's operator alone, since the node rule below requires the label of every
other Deployment.

A Cloud worker counts once Hetzner lists its server, which comes before its
node joins the cluster. The replica meant for its zone can therefore wait as
Pending until the node joins.

A worker that is off still counts, so an outage or a replacement writes no
component for fewer zones. Writing them would restart the replicas that still
serve, and restart them again once the worker is back. The replica of the lost
zone waits as Pending meanwhile, and the others serve. The count falls once a
worker's server is gone and the network records no replacement for it: when the
pool removed the worker, or when somebody deleted its server by hand. For a
pool the autoscaler runs, the release counts the minimum its settings name,
spread over its locations.

### What the spread changes in a Deployment

For two zones or more, `Set.ControllersAcrossZones` in `components/zones.go`
makes the spread. The table `spreadManifests` there names every Deployment it
changes, and these are the fields it sets:

| Field | As the release carries it | Why |
|---|---|---|
| `replicas` | One for each zone, up to 3, and always 3 for Kyverno's admission controller | The other replicas carry on when a zone is lost |
| `topologySpreadConstraints`, for every Deployment but Cilium's operator | Required over `topology.kubernetes.io/zone`, with `minDomains` equal to the replicas, so the scheduler places no two pods of one release of the Deployment in one zone. `matchLabelKeys: [pod-template-hash]` has it count only the pods of one pod template. `nodeTaintsPolicy: Honor` leaves out the zone of a lost node, since Kubernetes taints a node that stops answering. Kyverno's admission controller has three replicas over two zones too. There it carries no `minDomains`, so one zone takes two of them | The rule binds a new pod alone. A pod anti-affinity also binds the pods already running, so an old pod in the last zone left would keep every new pod out of it when a cluster shrinks to one zone |
| `podAntiAffinity`, for Cilium's operator | Required over `topology.kubernetes.io/zone`, counting the Deployment's own pods | It also lets the operator start on a node that has no zone label yet, which the rule above does not |
| `tolerations`, for every Deployment but Cilium's operator | The taint `mitstack.dev/job-isolation-unproven` beside the chart's own | [A dedicated worker carries it](docs/runner-services.md#how-a-dedicated-worker-proves-isolation-before-it-takes-jobs) until its zone's node rollout has run, and that rollout waits for every replica to serve |
| `nodeAffinity` | The chart's rule, such as the refusal of a burst member, and the label `topology.kubernetes.io/zone` as a requirement | The scheduler skips the zone rule on a node without the label, which the labeller adds to a new Cloud node only on its next run, up to five minutes after the node joins. Cilium's operator prefers such a node and does not require it, since the pod network the labeller works over starts with that operator. Two of its replicas may therefore share a zone if both started before any node had its label |
| `strategy` | `RollingUpdate` with `maxSurge: 0`, and `maxUnavailable` one below the replicas | A rollout never runs more replicas than the Deployment asks for, so it needs no room for another one. One replica always serves, and the rollout still ends while a zone is down |

Three Deployments keep the `strategy` of their own manifest. Kyverno's
admission controller starts a new replica before it stops an old one, so enough
of them answer throughout. The egress guard does the same, since the kit
restarts it whenever a node's address changes, and two of its three replicas
serve during each restart. The Barman Cloud plugin keeps `Recreate`, since its
own manifest says the CloudNativePG operator does not support a rolling update
of the plugin yet.

The spread rule of every Deployment counts only the pods of one pod template,
so a new pod may start beside an old one in a zone. Counting the old ones too
would leave a rollout uneven. A Deployment asks for a new pod before Kubernetes
marks the old one it replaces as deleted. For that moment every zone still
seems to hold a pod, the scheduler may put two new ones in the same zone, and
nothing moves a pod afterwards.

Each Deployment also gets a PodDisruptionBudget of the same name. That budget
limits how many of the Deployment's pods may be away before Kubernetes refuses
to evict another, which is what a node drain does to every pod on a node before
the node is replaced or upgraded. Its `maxUnavailable` is one below the
replicas, so 1 over two zones and 2 over three, and a drain always leaves one
replica serving. Kyverno's admission controller keeps 1 over two zones. For one
zone, the spread leaves each manifest as the kit ships it, with one replica
and no budget. The zone rule would leave a second replica Pending, the state
of a pod the scheduler cannot place. On a cluster whose runners isolate their
jobs, the kit runs the CloudNativePG operator on the control-plane nodes
alone, since the operator may read every namespace's Secrets. That placement
still gives the operator the `strategy` above on one zone, which stops its old
pod before it starts the new one. An old pod left on a worker by an earlier
kit release may carry a required zone anti-affinity. The scheduler holds that
rule against each new pod its label selector matches, so the new pod stays off
a control-plane node in the old pod's zone, though it carries no such rule
itself. Stopping the old pod first lifts the rule, and the new pod then
starts.
[The runner services guide](docs/runner-services.md#where-the-readers-of-every-secret-run)
works through an example.

Over three zones, `components/redis.go` also puts three Redis servers and three
proxies in place of Argo CD's one Redis. Each set carries the same zone rule and
a budget whose `maxUnavailable` is 2. Harbor's three Redis servers carry a
budget of 1, so a drain always leaves the two Sentinels that can agree on a new
writer.

The spread refuses a set that lacks a manifest it must spread, or a manifest
that lacks one of its Deployments. A renamed one therefore fails the release
in place of shipping one replica. cert-manager, trust-manager, External
Secrets, the plugin and the egress guard come only with a cluster that hosts
the platform, so a set that serves neither cert-manager nor trust-manager
passes without them.

### How a stopping pod takes its last requests

Kubernetes takes a stopping pod out of its Service and tells it to stop at the
same moment. The gateway and the mesh learn of it a little later, so they may
still send it a request. A pod that has stopped listening by then fails that
request.

`components.ServingWhileStopping` therefore has each pod wait 10 seconds before
it is told to stop, and the pod serves on meanwhile. The wait is the `sleep`
action of a container's `preStop` hook, which Kubernetes runs itself, so an
image needs no shell for it. The wait counts toward
`terminationGracePeriodSeconds`, the time a pod gets to stop. The release
raises that by the same 10 seconds, so the pod keeps all the time its maker
gave it.

The rule covers each Deployment and StatefulSet of a release whose pods a
Service in the same manifest selects. These parts need none of it:

- OpenBao has a `preStop` hook of its own, which waits 5 seconds. The release
  leaves a pod with such a hook as it is.
- CoreDNS waits by itself, as
  [its own chapter](#how-coredns-keeps-a-replica-in-each-location) says.
- A part no Service selects, such as Cilium's operator, takes no request this
  way.
- Traefik runs as a DaemonSet, which the rule leaves out.

### What happens while a zone is down

For about the first minute, Traefik still calls the pods in the lost zone. Some
requests that arrive at the other zones' ingress load balancers therefore fail.
[An app's own setting](#how-an-app-keeps-answering-while-a-node-is-silent)
turns such a failure into an answer after about two seconds. The rest of this
section is about the kit's own replicas.

A replica whose zone is lost waits as Pending, since every zone that is left
already holds one. It starts again in its own zone by itself once a node there
answers. When only one of a zone's nodes is lost, the replica starts on another
node of the same zone. No two replicas share a zone in the meantime, so nothing
has to move when the zone returns. Kyverno's admission controller over two zones
is the exception, since it runs three replicas there. Argo CD shows the
component as Progressing until the zone returns.

Over three zones, two replicas carry on, and the cluster can still be worked
on. A rollout replaces the two one after another. A drain of a node in a second
zone goes through and leaves one replica serving. The Barman Cloud plugin
cannot roll out in that state. Kubernetes starts none of its new replicas until
every old one has ended, and the old one on the lost node cannot report that it
has. A new version of the plugin therefore waits until that node returns or
its Node object is deleted.

Over two zones, one replica carries on. The budget allows one replica to be
away, and the one that cannot start already is, so it refuses to evict the
replica that is left. A drain of that replica's node waits, as
[the drain's own section](#how-the-drain-waits-on-a-disruption-budget)
describes, and a Cloud worker's replacement gives up after about an hour. It
then refuses with the class `worker-drain-failed` and keeps the old server.
The replica that is left keeps running until the zone
returns.

A pool that scales itself can reach the same state with no zone down. The
release assumes its steady members stand evenly over the pool's locations, and
does not read where they are. If one of the locations is sold out when the pool
starts and its member lands in another, the replica of that location waits as
Pending until a worker stands there. Over three zones an Update
[goes on meanwhile](#when-the-gate-passes-a-waiting-instance). Over two zones
its node upgrade waits, since the next node may run the only replica that
serves.

The spread reaches a cluster through its release alone. The
[gateways](#how-the-gateways-are-kept) are one server in each location that
gives the nodes their images and manifests. They hold the manifests without
the spread, so a cluster's zones never change a gateway. A cluster whose Cloud
pool gains a worker in another zone takes the new count at its next release.

When the plugin rolls, all of its replicas stop before the new ones start,
so for the time a pod takes to start the operator finds no plugin. A
CloudNativePG Cluster, the Kubernetes object that describes one Postgres
database, that names the plugin for its backups then fails its reconcile and
is retried.

`TestControllersAcrossZones_RunsOneCopyInEachZoneUpToThreeUnderABudgetThatKeepsOneServingAndLeavesOneZoneAsBuilt`
in `components/components_test.go` checks each field above for two and three
zones, and the unchanged set for one.
`TestControllersAcrossZones_RefusesASetThatLacksAControllerItMustSpread` and
`TestControllersAcrossZones_RefusesADeploymentItCannotSpreadAndNamesIt` check
the refusals.
`TestRelease_SpreadsEachControllerOverTheZonesOfTheNodesItsPodsRunOn` and
`TestRelease_CountsACloudWorkerThatIsOffAsItCountedItRunningAndCountsItNoMoreOnceItsServerIsGone`
in `controlplane/release_test.go` check which nodes count.
`TestDedicatedWorker_OnAClusterWhoseAutoscalerIsOnCountsTowardAZoneOnceItIsWrittenAndLeavesTheAutoscalerItsToken`
in `operator/robotcluster/dedicatedworker_test.go` checks when a dedicated
server does.
`TestAPIServer_EachControllerTheReleaseSpreadsRunsOneInstanceInEachOfThreeZonesAndRollsOutDrainsAndReturnsHomeAroundALostZone`
in `apiserver_istiod_test.go` at the root applies the spread Deployments to a real
Kubernetes scheduler and controller manager. It takes a zone away, rolls each
Deployment out, drains a node in a second zone and brings the lost one back.
Then it rolls each Deployment out once more.
Beside it,
`TestAPIServer_EachControllerOfAClusterThatShrinksFromThreeZonesToTwoRollsOutToOneInstanceInEachZoneLeft`,
`TestAPIServer_EachControllerOfAClusterThatShrinksToOneZoneRollsOutBesideTheInstanceThatHeldTheZone`
and `TestAPIServer_TheInstanceOfALostNodeStartsOnAnotherNodeOfItsZone` check
two zones left, the last zone left and a lost node whose zone has another.
`TestAPIServer_ANewInstanceTakesNoZoneThatHoldsOneOfItsReleaseWhileOldInstancesStillCountInTheOthers`
holds the moment of a rollout in which old pods still count, and checks where
the scheduler puts the second new pod of each Deployment with three replicas.
`TestRelease_TheThirdInstanceOfAnyPartWaitsForItsZoneWhileThatZoneIsLost`
in `controlplane/release_test.go` finds every part of a release that runs three
instances and checks that its third waits for its zone. The tests in
`apiserver_harbor_test.go` show the scheduler doing so for Harbor's parts, its
database and CoreDNS.

## How AWS comes to trust a cluster's tokens

A pod on the cluster can call AWS, such as to pull an image from a private
registry, with a short-lived service-account token in place of a stored AWS
key. Each token names the cluster's issuer, a URL, and carries a signature
from the cluster's signing key. AWS accepts the token once the account holds
an IAM OIDC provider for that issuer, and once AWS can fetch two files from
the issuer's URL over public HTTPS. The discovery document describes the
issuer, and the key set holds the public keys that check a token's signature.
The [IAM OIDC provider page](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_create_oidc.html)
requires an issuer that begins with `https://`, allows a path, and allows no
query.

The API server serves both files itself, at
`/.well-known/openid-configuration` and `/openid/v1/jwks`, but only on the
cluster's private network. The block therefore passes a public issuer as
`Cluster.ServiceAccountIssuer`, such as an S3 bucket's URL under the
subscription id. `adapt` in `nodeconfig/documents.go` writes it as the
`issuerURL` of Talos's `KubeServiceAccountConfig`, and Talos passes that to
the API server as `--service-account-issuer`. The node report,
`report/scripts/report.sh`, reads the API server's key set and posts it as
its `jwks` member. The platform then publishes the discovery document and that
key set at the issuer, such as in that bucket.

The report's read works only because Kubernetes serves its discovery
endpoints for an issuer that complies with
[OpenID Connect Discovery](https://openid.net/specs/openid-connect-discovery-1_0.html),
a "URL using the https scheme with no query or fragment components".
Kubernetes's
[service account issuer discovery](https://kubernetes.io/docs/tasks/configure-pod-container/configure-service-account/#service-account-issuer-discovery)
page says so, and `checkIssuer` in `nodeconfig/nodeconfig.go` therefore
refuses any other issuer. The report reads as the service account it already
runs as, because Kubernetes binds the `system:service-account-issuer-discovery`
role to every service account by default.

The platform keeps the first key set a cluster reports, and takes a different
one only with a proof, a token signed by a key in the set it holds. A
cluster's signing key comes from the `Secrets` its configuration was rendered
with. While its block keeps those secrets, the key set stays the same, so the
report carries no proof.

Each report is also signed. The report token, the bearer secret the
enrolment Job in `controlplane/manifests/cluster-tokens.yaml` takes from the
platform, proves only that the sender holds it. The signature lets the platform tell the cluster's own report
from one sent by whoever holds a leaked copy of that token. The node never
holds a private key for this. Once the body is final, the report runs the
proof script its block passes as `Plane.ReportProofScript`, or as
`report.Inputs.ProofScript`. A block passes `reportproof.TokenRequestScript`
from block-kit, mitstack's shared Go module for writing blocks, and that
script asks the API server for a token for the report's own service account.
The token names the platform's origin, the scheme and host of `PlatformURL`
such as `https://api.mitstack.dev`, and the SHA-256 of the exact body. It goes
in the `Mitstack-Report-Proof` header. The Role `mitstack-node-report-sign`
lets that service account create a token for itself by name and for no other
account.

The proof script travels in the node report's manifest, inside the builder's
user data. `report.Manifests` therefore refuses a script longer than
`report.ProofScriptLimit`, 2,048 bytes.

An error report goes unsigned, because the token request may be what failed.
A proof script that exits 0 and prints nothing counts as a failed token
request too, so the report never posts a full body without a proof. block-kit's
[Signing a node report](https://github.com/mitstack-eu/block-kit/blob/main/docs/helpers.md#signing-a-node-report)
explains the proof and how the platform checks it.

The script comes from the block because this kit requires no block framework,
so a block on any framework release can use it. A block signs its reports
once it is on block-kit v0.12.0 or later, the first release with
`reportproof`. `report.Manifests` refuses inputs without a proof script, so a
block that has not passed one finds out when it renders the report.

## What Cilium holds of each node

Cilium is the cluster's network, so its pods change each node's kernel
networking. This section lists what they hold of the node, for you if you
judge a security verdict or change `components/render/cilium-values.yaml`.
The kit renders one Cilium for every Talos cluster, in the default set and in
the hosting set.

No Cilium container runs privileged, which would give it every power root has
on the node. Each container first drops every Linux capability, a named part
of root's powers such as `NET_ADMIN` for changing routes. It then adds only
the capabilities in its row of the table.

| Workload | Container | Capabilities it adds | Where the list comes from |
|---|---|---|---|
| `cilium` | `config` | `NET_ADMIN` | The chart's template |
| `cilium` | `clean-cilium-state` | `NET_ADMIN`, `SYS_ADMIN`, `SYS_RESOURCE` | Talos's guide |
| `cilium` | `install-cni-binaries` | None | The chart's template |
| `cilium` | `cilium-agent` | `CHOWN`, `KILL`, `NET_ADMIN`, `NET_RAW`, `IPC_LOCK`, `SYS_ADMIN`, `SYS_RESOURCE`, `DAC_OVERRIDE`, `FOWNER`, `SETGID`, `SETUID` | Talos's guide |
| `cilium-envoy` | `cilium-envoy` | `NET_ADMIN`, `BPF` | Envoy's starter |
| `cilium-operator` | `cilium-operator` | None | The chart's default |

The lists for `cilium-agent` and `clean-cilium-state` are the ones
[Talos's guide to deploying Cilium](https://docs.siderolabs.com/kubernetes-guides/cni/deploying-cilium)
and [Cilium's install page, under Talos Linux](https://docs.cilium.io/en/v1.19/installation/k8s-install-helm/)
both give. They leave out `SYS_MODULE` of the chart's defaults, since Talos
lets no Kubernetes workload load a kernel module, and `SYSLOG`, which neither
page lists. The lists from the chart's template and default are the chart's
own.
[The chart's values at v1.19.12](https://github.com/cilium/cilium/blob/v1.19.12/install/kubernetes/cilium/values.yaml#L347-L432)
say what each capability is for, and
[its envoy values](https://github.com/cilium/cilium/blob/v1.19.12/install/kubernetes/cilium/values.yaml#L2831-L2850)
do the same for envoy, Cilium's proxy on each node.

The chart's `apply-sysctl-overwrites` init container, which added `SYS_ADMIN`,
is off through `sysctlfix.enabled: false`. Its program,
[`sysctlfix` at v1.19.12](https://github.com/cilium/cilium/blob/v1.19.12/tools/sysctlfix/main.go),
only writes a file into `/etc/sysctl.d` and restarts the systemd unit that reads
it. Talos
[runs its own init instead of systemd](https://docs.siderolabs.com/talos/v1.14/learn-more/philosophy),
so nothing reads that file.

The chart's `tls.secretSync` is off too, so Cilium's operator reads no
namespace's Secrets. A `CiliumNetworkPolicy` that intercepts TLS, or takes a
header's value from a Secret, therefore gets no Secret from its own namespace.
The kit renders no such policy.

Envoy's list swaps the chart's `SYS_ADMIN` for `BPF`, which lets a process
use the kernel's BPF calls without the rest of `SYS_ADMIN`. Envoy's starter is
the wrapper that starts envoy, and the chart's comment says envoy itself runs
with none of these capabilities. `main` in
[the starter's source at the commit the chart pins](https://github.com/cilium/proxy/blob/be3ad306cce229ce1db92133f22896ce20ebaae8/starter/main.cc#L112-L119)
exits unless the starter holds `NET_ADMIN` and either `SYS_ADMIN` or `BPF`.
The chart's comment says `BPF` needs Linux 5.8 or newer, and
[Talos v1.14.4's release note](https://github.com/siderolabs/talos/releases/tag/v1.14.4)
names Linux 6.18.57, so the nodes of the Talos release the kit pins meet it.

[The security scan](#how-the-security-scan-runs) runs kubescape. Its
privileged-container control, C-0057, fails a container that adds
`SYS_ADMIN`, so envoy passes it. Its insecure-capabilities control, C-0046,
counts both `NET_ADMIN` and `BPF` as insecure, so it still fails envoy.

The chart's one privileged container is `mount-bpf-fs`, an init container that
mounts the BPF filesystem, where Cilium keeps its kernel maps. Talos mounts
that filesystem at `/sys/fs/bpf` on every node at boot. `run` in
[its init at v1.14.4](https://github.com/siderolabs/talos/blob/v1.14.4/internal/app/init/main.go#L43-L53)
calls `PseudoSub` in
[its mount helpers](https://github.com/siderolabs/talos/blob/v1.14.4/internal/pkg/mount/v3/helpers.go#L381-L389),
which mounts it on every start. Talos's guide says to keep Cilium from
mounting it, so the values set `bpf.autoMount.enabled: false`, and the chart
renders no `mount-bpf-fs`.

With that setting the chart also drops envoy's own mount of `/sys/fs/bpf`.
The agent hands envoy that path as its BPF root, as `BpfRoot` in
[its listener configuration at v1.19.12](https://github.com/cilium/cilium/blob/v1.19.12/pkg/envoy/xds_server.go#L1012).
Envoy opens Cilium's connection-tracking and address maps under it, in
[`bpf_metadata.cc` of the proxy the chart pins](https://github.com/cilium/proxy/blob/be3ad306cce229ce1db92133f22896ce20ebaae8/cilium/bpf_metadata.cc#L263-L290).
`envoy.extraHostPathMounts` in the values gives envoy the mount.

Beyond capabilities, all three workloads run on the node's network. The
chart's templates fix `hostNetwork: true` for the agent and for envoy, and its
`operator.hostNetwork` value, true by default, sets it for the operator. The
agent's pod runs with no seccomp and no AppArmor profile, the chart's
`podSecurityContext` default. The agent and envoy mount the host paths that
`components/cilium/cilium.yaml` lists under each DaemonSet's `volumes`.

`TestManifests_NoCiliumContainerRunsPrivilegedOrAddsACapabilityBeyondTheReadmesList`
in `rendered_set_test.go` reads the table above. It fails when a Cilium
container of either set runs privileged, keeps the container runtime's default
capabilities, or adds other capabilities than its row names. A chart version
that changes a list therefore fails until the table records it.

## How a cluster isolates each app

Every cluster runs Kyverno, an admission controller that checks each object
the API server is asked to create. Nine of its policies apply to every
namespace outside the system namespaces, which are `kube-system`,
`kube-public`, `kube-node-lease`, `argocd`, `kyverno`, `cnpg-system`,
`mitstack-node` and `istio-system`. The three policies that judge a pod's
volumes, limits and registry skip six more namespaces. On a cluster with
[runner services](docs/runner-services.md), those three and the policy that
judges a pod's rights over its server also skip `mitstack-runners`.
[The table of skipped namespaces](#which-namespaces-the-pod-policies-skip)
explains each one.

A cluster that is given a signer list runs a tenth policy, which
[the section on signatures](#how-a-cluster-checks-who-signed-an-image)
explains. The registry rule, the digest rule, the privileged pod rule and the
tenth policy each come with a second Kyverno policy that judges a debug
container, as
[the section on debug containers](#how-the-pod-rules-judge-a-debug-container)
explains.

| Policy | What it does | File |
|---|---|---|
| `mitstack-require-app-label` | Refuses a pod without a non-empty `mitstack.dev/app` label, which an app's network policies select its pods by | `components/admission/policies/mitstack-require-app-label.yaml` |
| `mitstack-generate-default-deny` | Gives each namespace, new or existing, the NetworkPolicy `mitstack-default-deny`, which blocks every connection its pods make or take until an app's own policy allows it | `components/admission/policies/mitstack-generate-default-deny.yaml` |
| `mitstack-require-mesh` | Refuses a pod on the host network and a pod annotated `sidecar.istio.io/status`, the two kinds of pod the mesh leaves out. [The mesh section](#how-every-call-between-pods-proves-who-makes-it) explains the mesh | `components/admission/policies/mitstack-require-mesh.yaml` |
| `mitstack-require-strict-mtls` | Refuses a PeerAuthentication, Istio's policy for which calls a pod takes, that lets a pod or one of its ports take a call with no workload identity. It admits by name only the four exceptions of the hosting set, the extra components a cluster that hosts the platform runs. The CloudNativePG operator's exception sits in `cnpg-system`, which the policy skips | `components/admission/policies/mitstack-require-strict-mtls.yaml` |
| `mitstack-disallow-host-path` | Refuses a pod, or a Deployment or other controller whose template makes a pod, that mounts a host path, since a host path reaches the node's file system | `components/admission/policies/mitstack-disallow-host-path.yaml` |
| `mitstack-require-resource-limits` | Refuses a pod, or a controller whose template makes one, with a container or init container that sets no CPU limit or no memory limit. A LimitRange fills limits only into the pod, after the controller has been admitted, so the template must carry them | `components/admission/policies/mitstack-require-resource-limits.yaml` |
| `mitstack-restrict-image-registries` | Refuses a pod, or a controller whose template makes one, with a container, init container or ephemeral container whose image is outside `ghcr.io/mitstack-eu/` and mitstack's registry in Amazon ECR, `839001574838.dkr.ecr.eu-central-1.amazonaws.com/`. On a cluster that runs Harbor, it also admits an image under Harbor's address, as [How the cluster admits Harbor's images](#how-the-cluster-admits-harbors-images) explains. It admits by exact reference only seven more images talos-cluster-kit pins. One is the telemetry Collector's, whose cluster copy runs in `mitstack-telemetry`, a namespace the policy judges. The other six are for pods an operator or a block starts in an app namespace: cert-manager's ACME solver, the CloudNativePG operator, PgBouncer and Postgres 16 images, the sidecar image [the Barman Cloud plugin](#how-a-postgres-cluster-backs-up) adds to a Postgres pod, and `docker.io/library/busybox:1.37.0` at the digest the policy names, the image that the local path provisioner and the mesh probe run and the kube-app-deploy block runs in its `secrets-import` Job. Another busybox tag or digest is refused. Its second policy, `mitstack-restrict-image-registries-ephemeral-containers`, judges a debug container the same way | `components/admission/policies/mitstack-restrict-image-registries.yaml` |
| `mitstack-require-image-digest` | Refuses a pod, or a controller whose template makes one, with a container, init container or ephemeral container whose image does not end in `@sha256:` and 64 hexadecimal digits. A tag may stand before the digest. A tag that moves therefore never changes what runs. It skips only the system namespaces, so it also judges `traefik`, `cert-manager`, `openbao`, `external-secrets` and `local-path-storage`, where every image the kit pins carries its digest. Its second policy, `mitstack-require-image-digest-ephemeral-containers`, judges a debug container the same way | `components/admission/policies/mitstack-require-image-digest.yaml` |
| `mitstack-disallow-privileged-pods` | Refuses a pod, or a controller whose template makes one, that shares its node's process IDs, shared memory or network, that runs a container, init container or ephemeral container privileged, or that adds a kernel capability other than `NET_BIND_SERVICE`. That capability lets a program listen on a port below 1024, and Kubernetes' strictest Pod Security level, `restricted`, allows it too. It judges an update only when the pod's spec changes, so a workload the cluster held before the policy can still scale, stop and lose its finalizers. Its second policy, `mitstack-disallow-privileged-pods-ephemeral-containers`, judges a debug container the same way | `components/admission/policies/mitstack-disallow-privileged-pods.yaml` |

Kyverno's webhooks skip the same system namespaces, so a Kyverno outage
cannot stop a system pod, such as the node report in `mitstack-node`.

A pod that breaks several rules may be refused with only some of them named.
Kyverno gives a policy with a match condition a webhook of its own, and puts
the other policies in separate webhooks when they skip different namespaces, as
`buildWebhookRules` in its
[`validating.go`](https://github.com/kyverno/kyverno/blob/v1.20.0/pkg/controllers/webhook/validating.go)
does. The API server passes on the refusal of one webhook. The next attempt
names a rule that is still broken.

Every Kyverno policy the kit ships is a `ValidatingPolicy`, an
`ImageValidatingPolicy` or a `GeneratingPolicy`, all kinds of the
`policies.kyverno.io` API. Kyverno v1.20.0
no longer enforces the older `kyverno.io` kinds, which are `ClusterPolicy`,
`Policy`, `CleanupPolicy`, `ClusterCleanupPolicy` and `PolicyException`, as the
kyverno 3.10.0 chart's note on `upgrade.acknowledgeLegacyPoliciesNotEnforced`
says. A policy of one of those kinds that someone applied to a cluster by hand
stops being enforced once the cluster runs v1.20.0, though it can still be
read and deleted. The kit turns off the chart's check for such policies,
`upgrade.legacyPolicyCheck`. That check is a Helm hook, a Job that runs only
when Helm itself installs or upgrades the chart, and the nodes apply the kit's
render with no Helm involved.

### How a refused object can still be deleted

A new release can add a rule that an object already in the cluster breaks. When
Argo CD then deletes that object, Kubernetes first marks it with a deletion
time and a finalizer, a note that some cleanup is still to be done. Its garbage
collector ends the deletion by updating the object to take the finalizer off. A
rule that judged that update would find the object still breaking it and refuse,
so the object would stay.

Some Kyverno policies judge an update of the object itself, and others only the
update that adds a debug container to a pod. Each of the first kind therefore
lets the garbage collector's update through.
`mitstack-disallow-privileged-pods` does so in its variable `unchanged`, since
it judges an update only when the pod's `spec` changes. Each of the others lets
through that one update alone, in the match condition
`not-the-update-that-finishes-a-deletion`. The object must carry its deletion
time before and after that update, and its `spec` must stay exactly as it was.
`mitstack-require-app-label` also needs the same labels, and
`mitstack-require-mesh` the same annotations, since they read them. A change
that breaks a rule is refused as usual, even while the object is being deleted.

For example, take a PeerAuthentication with one port set to `PERMISSIVE`, which
lets that port take a call with no workload identity. When you delete the
PeerAuthentication, it goes. If you set a second port to `PERMISSIVE` before it
is gone, the change is refused with a message that opens
`mitstack-require-strict-mtls:`.

The condition of a pod policy spells its paths `object[?"metadata"]` and
`object.?spec`. Kyverno copies a pod policy onto the controllers that make
pods, and it points the plain spelling `object.metadata` at the pod template,
which carries no deletion time. It leaves the other two spellings pointing at
the controller itself, which carries one.

The kit also ships four policies of Kubernetes' own kind,
`ValidatingAdmissionPolicy`, and none of them needs the condition.
`mitstack-pod-security-labels` compares a namespace's Pod Security labels before
and after an update, so an update that only takes a finalizer off passes.
`mitstack-report-finished-job-ttl` and `mitstack-lease-finished-job-ttl` judge
only the requests of one service account each, which is never the garbage
collector's. `mitstack-admission-probe-dry-run-only` guards a namespace that
takes only dry runs of a pod or a Deployment, so it never holds one to delete.

`TestAPIServer_AnObjectAPolicyRefusesFinishesItsDeletionAndNoOtherChangeThatBreaksARulePasses`
in `apiserver_admission_test.go` runs a real API server, garbage collector and
Kyverno. It fails when a Kyverno policy holds up a deletion, admits a change
that breaks its rule, or denies an update of the object itself and has no case
in the test.

### Why Kyverno's background controller is the kit's own build

The kit runs Kyverno v1.20.0, the release the kyverno 3.10.0 chart ships. Every
Kyverno image comes from `ghcr.io/kyverno` except the background controller,
the part of Kyverno that writes what a generating policy asks for, such as the
`mitstack-default-deny` NetworkPolicy of each namespace. It also puts such an
object back when someone edits or deletes it.

Kyverno v1.20.0's own background controller stops watching those objects for
good once the API server answers 410 Expired, which means the version the watch
started from is too old to resume from. An edited or deleted policy then stays
wrong until the controller's hourly pass, when it processes every generating
policy again, and that pass hits the same answer.
Kyverno's tests for this fail on v1.20.0 and pass with the fix of
[kyverno/kyverno#19058](https://github.com/kyverno/kyverno/pull/19058), which
no Kyverno release carries yet.

The kit therefore runs
`ghcr.io/mitstack-eu/talos-cluster-kit-kyverno-background-controller`. It is
the official image with only its binary rebuilt from the patches in
`kyverno-background-controller/`. They carry that fix, under which every start,
restart and recovery of a watcher lists the objects first, repairs what
changed, and then watches. The last patch raises the four Go modules that the
kit's image scan, Trivy run by block-kit's `scan-image.sh`, refuses (chi, go-jose, `golang.org/x/net` and `golang.org/x/crypto`) to
releases that fix the findings. It also raises five other `golang.org/x`
modules with them: mod, sync, sys, term and text. CI builds and scans the image on every
event, and the release job publishes and signs it, as
[the CI table in docs/development.md](docs/development.md) says.

`TestKyverno_RunsTheReleaseItsChartShipsAndTheKitsBackgroundControllerBuiltFromThatRelease`
in `components/components_test.go` fails while the chart ships another Kyverno
release than the one `kyverno-background-controller/Dockerfile` builds from,
and it names both. A chart move therefore moves that Dockerfile too. The digest pinned in
`components/render/kyverno-values.yaml` can follow only once the release job
has published the new image.

The kit's own build goes once a Kyverno release carries the fix in its own
images and those images pass the scan. The kit then pins that release's
official background controller and deletes `kyverno-background-controller/`,
its CI job and its line in the release step. `scripts/patched-image.sh`, which
builds every patched image from its directory, goes with the last patched
image.

A Kyverno outage stops Kyverno's own checks, so one rule runs without it. The
API server itself refuses a change to a namespace's Pod Security level, as
[the next section](#who-may-set-a-namespaces-pod-security-level) explains.

### Who may set a namespace's Pod Security level

Kubernetes judges each new pod by the labels on its namespace. A label whose
key starts with `pod-security.kubernetes.io/` names a Pod Security level, such
as `restricted`, and says whether a pod outside it is refused or only reported.

Two writers may add, change or remove such a label. Every other account keeps
the rest of its rights over a namespace, such as writing another label.

| Writer | What it writes |
|---|---|
| Argo CD's application controller, `system:serviceaccount:argocd:argocd-application-controller` | The labels each namespace carries in the cluster repository |
| The cluster's administrator, in the group `system:masters` | The labels an administrator sets with `kubectl`, and those of the manifests Talos applies when it builds the cluster, since Talos carries that group too |

The ValidatingAdmissionPolicy `mitstack-pod-security-labels` in
`components/admission/mitstack-pod-security-labels.yaml` holds the rule. The
API server judges a policy of that kind itself, so the rule holds while Kyverno
is down. It covers the namespace and its `status` and `finalize` addresses,
since each of them can carry a label.

For example, an account that may update namespaces and runs
`kubectl label namespace app-shop pod-security.kubernetes.io/warn=baseline`
reads this refusal, unless the namespace already carries that value:

```text
only Argo CD's application controller and the cluster's admin add, change or remove a namespace's pod-security.kubernetes.io labels
```

The rule admits each label Argo CD writes, whichever repository states it. So
when you write the Argo CD project of an app, let it admit no object outside the
app's namespace. Only the cluster repository then states a namespace and its
labels.

`TestAPIServer_OnlyArgoCDsApplicationControllerAndTheClustersAdminWriteANamespacesPodSecurityLabels`
in `apiserver_podsecurity_test.go` sends each kind of write to a real API
server as each kind of account.

### How the pod rules judge a debug container

`kubectl debug` adds a debug container, which Kubernetes calls an ephemeral
container, to a pod that already runs. The API server takes it as an update
of `pods/ephemeralcontainers`, a subresource of the pod, which is a separate
address for one part of it. A Kyverno policy whose resource rule names `pods`
never sees that update, because a rule that names a resource leaves out its
subresources.

The registry rule, the digest rule and the privileged pod rule have two
policies each, and the first names only `pods` in its resource rule. Kyverno
copies such a pod policy onto the pod template of the controllers that make
pods, and calls this copy autogen. It therefore refuses a Deployment,
StatefulSet, DaemonSet, Job or CronJob at its creation. A ReplicaSet passes,
and only its pods are refused, because `resourceFilters` in Kyverno's own
configuration leaves every ReplicaSet out of admission. Kyverno copies a policy
only when `CanAutoGen` in its
[`support.go`](https://github.com/kyverno/kyverno/blob/v1.20.0/pkg/cel/autogen/support.go)
accepts the rule. Kyverno v1.19.1, the release the kit ran before v1.20.0,
accepted only a rule whose one resource is `pods`. Had the first policy also
named `pods/ephemeralcontainers` in its resource rule, v1.19.1 would have
refused to copy it, and the policy would have admitted a
Deployment whose template breaks the rule, and refused only the pods it then
tried to start. Kyverno v1.20.0 also accepts `pods/ephemeralcontainers` beside
`pods`, so one policy could now judge both. The kit keeps the two policies
apart until a test shows, on v1.20.0, that one policy refuses both such a
Deployment and such a debug container. Merging them without that test could
reopen the gap a Deployment would slip through.

Each of these rules therefore has a second policy in the same file, named after
the first with `-ephemeral-containers` added. It matches only an update of
`pods/ephemeralcontainers`, skips the same namespaces, and makes the same
checks, so its refusal opens with the first policy's name. Like the first
policy, it judges every container of the pod, so a pod that already holds a
container breaking the rule takes no debug container at all. An app's pod that
ran privileged before the cluster had the rule keeps running, for example, and
`kubectl debug` on it is refused.

Kyverno also checks existing objects again on a schedule, a pass it calls
its background scan. The second policy turns that scan off. The API server
offers no list of a subresource to scan, and with the scan on, Kyverno
reports the policy as not ready while it still refuses. The first policy's
scan already reads the ephemeral containers of every pod that exists.

For example, with the registry and digest rules in force,
`kubectl debug -n app-shop pod/shop --image=ghcr.io/mitstack-eu/talos-cluster-kit-tools:v0.35.0`
names its image by its tag alone, and it is refused with a message that
opens `mitstack-require-image-digest:`. The same command with that image
named by its digest adds the debug container.

`TestManifests_APodPolicyThatReadsEphemeralContainersJudgesTheUpdateKubectlDebugAddsThemThrough`
in `rendered_set_test.go` finds every pod policy that reads ephemeral
containers. It fails when the first policy has any resource rule but the one
for `pods`, or when the second policy matches anything but the update of
`pods/ephemeralcontainers`, scans in the background, skips other namespaces
or makes other checks.
`TestSignaturePolicy_JudgesTheUpdateKubectlDebugAddsAnEphemeralContainerThroughAndKeepsTheRuleAutogenNeeds`
holds the signature policy to the same.

### Which namespaces the pod policies skip

`mitstack-disallow-host-path`, `mitstack-require-resource-limits` and
`mitstack-restrict-image-registries` skip every namespace the other policies
skip. They also skip the six from `traefik` to `local-path-storage` in the
table below, because the components the kit installs there run from upstream
registries, set no limits or mount a host path. `traefik`, `cert-manager`,
`openbao` and `external-secrets` exist only on a cluster that hosts the
platform.

`mitstack-disallow-privileged-pods`, the privileged pod rule, judges those six
namespaces, because nothing the kit runs there needs a right it refuses. Three
kinds of pod there are made by a program rather than stated in the kit's files:

- The local path provisioner's helper pod mounts a host path, which the rule
  does not judge. `createHelperPod` in the provisioner's
  [`provisioner.go`](https://github.com/rancher/local-path-provisioner/blob/v0.0.37/provisioner.go)
  adds no security context and no host namespace to the pod template the kit
  gives it.
- Harbor's Postgres pods come from the CloudNativePG operator, and so do the
  pods of the Jobs that create the database and add an instance to it.
  `GetSecurityContext` in its
  [`containers.go`](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.1/pkg/specs/containers.go)
  sets `Privileged` to false and drops every capability.
- The solver pod that answers the challenge for Harbor's certificate comes from
  cert-manager. `buildDefaultPod` in its
  [`pod.go`](https://github.com/cert-manager/cert-manager/blob/v1.21.4/pkg/issuer/acme/http/pod.go)
  drops every capability.

`TestAPIServer_EachComponentNamespaceTakesTheKitsOwnWorkloadsAndRefusesAPodWithRightsOverItsServer`
in `apiserver_podsecurity_test.go` asks a real API server to create the kit's
own workloads in each of the six, and to refuse a pod there that breaks the
rule.

`mitstack-runners` exists only on a cluster with
[runner services](docs/runner-services.md). Such a cluster runs a variant of
the host path, resource limits, registry and privileged pod policies that skips
it too, each under the policy's usual name.

The policies judge every namespace of an app. On a cluster that hosts the
platform, the platform's own control plane runs as an app, so they judge its
namespace too. They also judge `mitstack-admission-probe`, where the node report
tries its refused fixtures, as
[the section on the report's admission rules](#how-the-report-tries-each-admission-rule)
explains.

The privileged pod rule skips the eight system namespaces, as every other
Kyverno policy does, because Kyverno's webhooks never send it a pod there.

| Namespace | What runs there | Why the pod policies skip it | Whether the privileged pod rule skips it |
|---|---|---|---|
| `kube-system` | Kubernetes' own components, Cilium (the network plugin), CoreDNS, Sealed Secrets, the topology labeller, the CronJob that calls the mesh probe from outside the mesh, the daily security scan and the kubelet serving certificate approver | Their images come from upstream registries and the scan reads node directories | Yes |
| `kube-public` | Nothing; Kubernetes creates the namespace | Every cluster has it, and the other policies skip it too | Yes |
| `kube-node-lease` | Nothing; Kubernetes keeps node leases in it | Every cluster has it, and the other policies skip it too | Yes |
| `argocd` | Argo CD | Its images come from `quay.io`, and a refusal would stop it applying the cluster | Yes |
| `kyverno` | Kyverno's controllers | Their images come from `ghcr.io/kyverno`, except the background controller, which the kit builds, and a refusal would stop Kyverno restarting | Yes |
| `cnpg-system` | The CloudNativePG operator and, on a cluster that hosts the platform, its Barman Cloud plugin | Their images come from `ghcr.io/cloudnative-pg` | Yes |
| `mitstack-node` | The node report, the enrolment Job, and OpenBao's init and setup Jobs | They run the tools image, the one image talos-cluster-kit builds with its scripts in it, which every gateway mirrors | Yes |
| `istio-system` | istiod, the CNI agent and ztunnel | Their images come from `docker.io/istio`, and the CNI agent and ztunnel mount host paths | Yes |
| `traefik` | Traefik, the hosting set's ingress | Its image comes from Docker Hub | No |
| `cert-manager` | cert-manager and trust-manager | Their images come from `quay.io/jetstack` and their values set no limits | No |
| `openbao` | OpenBao's three members | Its image comes from `quay.io/openbao` and its values set no limits | No |
| `external-secrets` | External Secrets | Its images come from `ghcr.io/external-secrets` and its values set no limits | No |
| `harbor` | Harbor, the image registry a cluster runs once its configuration switches it on, its Postgres database and its Jobs, as [How a cluster runs Harbor](#how-a-cluster-runs-harbor) describes | Its images come from `docker.io/goharbor` | No |
| `local-path-storage` | The local path provisioner and its helper pods | The image comes from Docker Hub and a helper pod mounts the directory of a claim's volume on the node as a host path | No |
| `mitstack-runners` | The controller of ARC, GitHub's actions-runner-controller for self-hosted runners, the scale set's listener and each CI job's runner pod with its Docker daemon sidecar | The controller and the listener run images from `ghcr.io/actions`, and a job's pod runs the runner and Docker daemon images the block's operator names. Each container of a job's pod sets a fixed CPU and memory request with a limit equal to it, as [Runner services](docs/runner-services.md) explains, and no pod there mounts a host path. The limits policy and the host-path policy skip the namespace all the same, because the kit writes the variants of the four policies together. A job's Docker daemon runs privileged or, on a cluster that isolates its jobs, adds the capability `SYS_ADMIN`, and the privileged pod rule refuses either one | Yes |

The CloudNativePG operator in `cnpg-system` runs the Postgres clusters an app
keeps its data in. A namespace labelled `mitstack.dev/database-slice=true` is
a database slice. The Cilium policy `mitstack-database-slices` lets that
slice's Postgres instances reach the API server and each other. It admits these
callers to an instance, each on one port:

- The operator reaches port 8000. So does the node report, the CronJob in
  `mitstack-node` that posts the cluster's state to the platform.
- Every app slice reaches port 5432. An app slice is a namespace labelled
  `mitstack.dev/subscription`.
- The telemetry Collector's cluster copy reaches the metrics port, 9187.

A pod in any other namespace gains none of those allows. Each of those flows
also admits port 15008, where a call arrives inside the mesh, as
[the next section](#how-every-call-between-pods-proves-who-makes-it) explains.

The CloudNativePG manifests are a byte-for-byte copy of release v0.4.0 of
mitstack-eu/cluster-bases, the repository of pinned third-party manifests.
Argo CD's built-in health check reads a Postgres switchover, failover,
upgrade or configuration change as Degraded. The kit's `argocd-cm` reads each
of those as Progressing, since CloudNativePG passes through them on its own.

Once a CronJob has succeeded, Argo CD's built-in health check reads it as
Degraded after a run that failed, until a later run succeeds. Argo CD fails
every sync that carries a Degraded object. An Update that changes the
Application holding that CronJob would then wait for the job's next good run,
which for a daily job is a day away. The kit's `argocd-cm` therefore reads a
CronJob as Healthy whatever its last run did, for the kit's own CronJobs and
for an app's. A failed run shows in these places instead:

- The CronJob's health message says that the last run did not succeed. The
  node report carries it for every CronJob an Application applied.
- The report's `scheduledJobs` names the failed run of a CronJob labelled
  `mitstack.dev/subscription`.
- The report's `securityScans` says how
  [the security scan](#how-the-security-scan-runs) ended.
- The alert `ScheduledRunFailed` reads the runs of every CronJob on the
  cluster, once a backend holds it, as
  [the section on the alert rules](#the-dashboards-and-alert-rules-the-kit-keeps)
  explains.

### How a cluster checks who signed an image

A digest says which image runs. It does not say who built it. A block can
therefore give a cluster a signer list in `Plane.Signers`. Each entry is a
`components.Signer`: one repository, and the issuer and subject of the build
pipeline whose signature every image of that repository must carry. An entry
for a repository in a private registry also names, in `PullSecret`, the
Secret that holds a login for that registry. The signature is keyless, which
means the pipeline signs with a short-lived certificate that Sigstore, a
public signing service, issues for the pipeline's own identity. No signing key
exists to keep or to lose.

`components.SignaturePolicy` renders the list as one manifest,
`mitstack-verify-image-signatures`, which holds three objects, and the
objects of
[the section on private registries](#how-kyverno-reads-a-private-registry)
when an entry names a pull Secret.

| Object | What it does |
|---|---|
| The Kyverno ImageValidatingPolicy `mitstack-verify-image-signatures` | Refuses a pod, or a controller whose template makes one, with a container, init container or ephemeral container whose image is in a listed repository and carries no signature of that entry's issuer and subject. It skips the system namespaces, as the other policies do |
| The Kyverno ImageValidatingPolicy `mitstack-verify-image-signatures-ephemeral-containers` | Makes the same check of a debug container that `kubectl debug` adds to a running pod, as [the section on debug containers](#how-the-pod-rules-judge-a-debug-container) explains |
| The CiliumClusterwideNetworkPolicy `mitstack-kyverno-egress` | Limits where Kyverno's admission controller connects, as the table of hosts below lists |

An entry names one repository exactly, with no tag, digest or pattern. An
image of a repository whose name only begins with a listed one is outside the
list. An image outside the list passes on its digest alone, and so does every
image once a repository leaves the list. An empty list renders no manifest, so
such a cluster checks no signature and its Kyverno keeps the reach it had.

The robot cluster module sets `Plane.Signers`, the signer list this section
describes, from the request mitstack sends it. That module, in
`operator/robotcluster/`, is the Go code that the block
`hcloud-hrobot-talos-cluster` runs. A request names the cluster mitstack wants
and carries its settings as params, which are string values by name. The list
arrives in the `signers` param, one string in which a comma separates one
entry from the next. Within an entry, `|` separates the fields, in the order
of this table.

| Field | Required | What it holds | Example |
|---|---|---|---|
| Repository | Yes | The image repository, written without a tag | `123456789012.dkr.ecr.eu-central-1.amazonaws.com/shop-api` |
| Issuer | Yes | The address of the CI provider that issued the build's short-lived identity token, which the keyless signature's certificate names. The certificate must name it exactly, since the issuer is not a pattern | `https://token.actions.githubusercontent.com` |
| Subject | Yes | The build pipeline that token names, matched exactly as the issuer is | `https://github.com/acme/shop/.github/workflows/build.yml@refs/heads/main` |
| Pull Secret | Only for a private registry | A Secret in the cluster holding the registry's login, as `namespace/name`, which [the section on private registries](#how-kyverno-reads-a-private-registry) describes | `app-shop/ecr-pull` |

A list of two entries, the first for a public repository on GitHub's registry
and the second for a private one in Amazon Elastic Container Registry (ECR),
is this one line.

```text
ghcr.io/acme/shop-web|https://token.actions.githubusercontent.com|https://github.com/acme/shop/.github/workflows/build.yml@refs/heads/main,123456789012.dkr.ecr.eu-central-1.amazonaws.com/shop-api|https://token.actions.githubusercontent.com|https://github.com/acme/shop/.github/workflows/build.yml@refs/heads/main|app-shop/ecr-pull
```

An empty `signers` param, or a request that carries no `signers` param, is an
empty list. Each
request therefore names the whole list, not only the entries that changed.

The module refuses a list the signature policy cannot hold before it changes
anything. It refuses each list `components.SignaturePolicy` refuses, such as
an entry missing a field, a repository named twice, or a private registry's
entry with no pull Secret, and the paragraph before the table of hosts below
lists every limit it applies. It also refuses a pull Secret on a cluster that
does not host the platform. A cluster hosts the platform when its request sets
the `hostsPlatform` param to `true`. Only a cluster that hosts the platform runs
External Secrets, which copies each pull Secret into Kyverno's namespace, as
[the section on private registries](#how-kyverno-reads-a-private-registry)
explains. The refusal reaches mitstack with the class `invalid-param`, which
marks a param the block cannot act on, and its reason says which entry fails
and why.

mitstack also asks the module to read the cluster's state, a call the module
names its observe. While the list stays refused, the observe reports the
cluster's state to mitstack as unknown, with the same reason.

An upgrade is a request that changes the params of a cluster that already
runs. Before mitstack sends one, it runs the upgrade's dry run, the module's
`PlanReplacements`, which says what the upgrade would replace. The dry run
refuses each list the module refuses, so mitstack shows the refusal before it
sends the upgrade.

An upgrade that changes the list puts the new signature policy in the
cluster's next release, the set of files the module commits to the cluster
repository for Argo CD to apply, as
[How a running cluster takes a release's components](#how-a-running-cluster-takes-a-releases-components)
explains. An upgrade whose `signers` param is empty takes the policy out of
that release, so the cluster then checks no signature, as with any empty
list.

Kyverno reads each signature from the registry that holds the image. It
checks the signature's certificate against Sigstore's trust root, the keys
Sigstore publishes at `tuf-repo-cdn.sigstore.dev`. Sigstore records every
signature in a public log, and the signature carries its log entry with it.
The policy names no log, so Kyverno v1.20.0 checks that entry against the
log's key from the trust root and calls no log (`getRekor` in its
[`opts.go`](https://github.com/kyverno/kyverno/blob/v1.20.0/pkg/image/verifiers/ivpol/cosign/opts.go)).

Each Kyverno instance that checks signatures keeps the trust root in memory, in
the volume `sigstore`, and fetches it again after its node restarts. If an
instance kept the trust root's files on its node's disk, a power cut could leave
them empty, and the instance would refuse every signed image until its pod is
replaced. The files count toward the memory limit of the instance's container.

The check reads the issuer and the subject of the certificate and nothing
else in it. A GitHub Actions certificate also names the repository, the
branch and the event that started the run. Kyverno v1.20.0 can check those
through a policy's `additionalExtensions` (`applyAdditionalExtensions` in the
same file), but the kit's policy sets none, so it checks none of them. A workflow in another repository that calls the same
reusable workflow at the same branch gets the same subject. A subject
therefore has to name a workflow that only the trusted pipeline can run.

The kit reads signatures from three kinds of registry. It reads `ghcr.io` with
no login, so a repository there must be public, which the kit cannot check: a
private one answers Kyverno no signature. It reads a private Amazon ECR
registry, `<account>.dkr.ecr.<region>.amazonaws.com`, with the login of the
entry's pull Secret. On a cluster that runs Harbor, it also reads a
repository under Harbor's address. There it signs in with Harbor's own pull
Secret, `harbor/harbor-pull-account`, which is the Secret
`harbor-pull-account` in namespace `harbor`. Kyverno then needs to reach
only Harbor's address, because Harbor serves an image's layers from that same
address. `SignaturePolicy` takes the signer list and then that address, which
is empty for a cluster with no Harbor.

`SignaturePolicy` refuses an entry in four cases, naming its repository: a
repository in any other registry, an ECR entry with no pull Secret, a Harbor
entry whose pull Secret is not `harbor/harbor-pull-account`, and a `ghcr.io`
entry with any pull Secret. Kyverno would otherwise hold no login or no
egress host for the repository, and the policy would refuse every image of it.

A requirement is a resource a block's manifest says it needs, such as a
storage bucket. The platform binds a requirement by picking a resource that
meets it and handing that resource's outputs to the block, and that handover
is the binding. A cluster block switches Harbor on through a
`HarborRequest`, the Harbor settings it hands `operator/robotcluster`. Its
field `Requirement` names the requirement for the bucket Harbor stores its
images in. The cluster runs Harbor whether or not the platform has bound that
requirement, and keeps Harbor's images on its own disks while it is unbound,
as [How a cluster runs Harbor](#how-a-cluster-runs-harbor) explains. A Harbor
entry is therefore accepted whenever Harbor is on, and refused only while it is
off.

`SignaturePolicy` also refuses more than 8 entries, a repository or issuer
over 128 characters, a subject over 256, more than 2 distinct pull Secrets,
and a pull Secret whose namespace or name is not a lowercase name of 63
characters at most. Those limits keep the policy within the room the serving
server's user data has.

| Host | Port | Why the admission controller reaches it |
|---|---|---|
| The API server | 6443 | Every admission request and Kyverno's own objects |
| `kube-dns` in `kube-system`, through Cilium's DNS proxy | 53 | Cilium admits a host by name only after it has seen the name looked up |
| `ghcr.io` | 443 | The signature's manifest |
| `pkg-containers.githubusercontent.com` | 443 | The signature's layers, which `ghcr.io` redirects to |
| `<account>.dkr.ecr.<region>.amazonaws.com`, for each ECR registry of the list | 443 | The signature's manifest |
| `prod-<region>-starport-layer-bucket.s3.<region>.amazonaws.com`, for each region of those registries | 443 | The signature's layers, which ECR serves from the Amazon S3 bucket its [guide to VPC endpoints](https://docs.aws.amazon.com/AmazonECR/latest/userguide/vpc-endpoints.html) names |
| Harbor's address, for a Harbor entry of the list | 443 | The signature's manifest and layers |
| `tuf-repo-cdn.sigstore.dev` | 443 | Sigstore's trust root |

While Sigstore's trust root cannot be reached, Kyverno refuses every image of
a listed repository with the policy's message, and admits every other image.
A pod that already runs keeps running. A new pod of a listed repository waits
until the trust root answers again.

A cluster applies the manifest at its build. The builder's user data has no
room for it, so the builder fetches it from the serving server, as
[the section on the serving server](#how-the-hosting-set-reaches-the-builder)
explains. A cluster that hosts no platform orders that short-lived server
for the manifest alone, and orders none when its list is empty and it runs no
runner services. Every release
carries the manifest too, so a changed list reaches a running cluster at its
next upgrade.

The case `components/admission/tests/mitstack-verify-image-signatures` judges
real signatures. Its list names the kit's own tools image under the kit's
pipeline, and Kyverno's image under that same pipeline, which did not sign it.
CI runs the case three times. The first run reaches any host. The second
reaches only the hosts `egress.yaml` in that directory names, so a host the
egress limit lacks fails it. The third also loses Sigstore's host and expects
the refusals `sigstore-unreachable.yaml` lists. `kyverno test` has no result
to name for a pod an image policy leaves alone, so a fourth step applies the
policy to the two pods of `system.yaml`, in `mitstack-node` and `kube-system`,
and expects no result.

The case
`components/admission/tests/mitstack-verify-image-signatures-private-registry`
judges the same pods under a list that adds two repositories of a made-up ECR
registry, so it shows that a policy which reads a login judges `ghcr.io`
images as before. No CLI case reads a private registry's signature, as
`docs/development.md` explains.

### How Kyverno reads a private registry

This section is for an engineer who builds a block that passes a signer for a
repository in Amazon ECR. It says how the login reaches Kyverno and what the
block must grant.

For a cluster-wide ImageValidatingPolicy, the kind the kit runs, Kyverno
v1.20.0 reads a registry login only from a Secret in its own namespace,
`kyverno`, or in a namespace its `--imagePullSecrets` flag names. Its admission
controller watches Secrets in those namespaces alone (`setupRegistryClient` in
its
[`registry.go`](https://github.com/kyverno/kyverno/blob/v1.20.0/cmd/internal/registry.go)).
Only a namespaced ImageValidatingPolicy may also read a Secret in its own
namespace.
Kyverno's page on the ImageValidatingPolicy says its Secrets live in that
namespace. Its pages on the ClusterPolicy accept a Secret elsewhere as
`namespace/name`, but in an ImageValidatingPolicy that form finds no Secret,
and Kyverno then reads the registry with no login.

The kit therefore copies each pull Secret the list names into `kyverno`, and
the policy names the copies in `spec.credentials.secrets`. External Secrets
makes the copies, and only a cluster that hosts the platform runs it, so the
plane of a cluster that hosts none refuses a list with a pull Secret, naming
the entry. The manifest holds one ServiceAccount, and a SecretStore and an
ExternalSecret for each distinct pull Secret, numbered from 0 in the order the
list first names them.

| Object in `kyverno` | What it does |
|---|---|
| The ServiceAccount `mitstack-signature-logins` | The identity External Secrets reads each pull Secret as. The kit grants it nothing |
| The SecretStore `mitstack-signature-login-<n>` | Reads the pull Secret's namespace through the API server, as that account |
| The ExternalSecret `mitstack-signature-login-<n>` | Copies the pull Secret's `.dockerconfigjson` into a Secret of its own name and of type `kubernetes.io/dockerconfigjson`, and reads the pull Secret again every 15 minutes |

The kit creates no Role in an app's namespace. The block that owns the pull
Secret grants the account `get` on that one Secret, in the Secret's
namespace. This Role and RoleBinding do it for a made-up Secret
`registry-login` in `app-shop`.

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: mitstack-signature-logins
  namespace: app-shop
rules:
- apiGroups: [""]
  resources: [secrets]
  resourceNames: [registry-login]
  verbs: [get]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: mitstack-signature-logins
  namespace: app-shop
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: mitstack-signature-logins
subjects:
- kind: ServiceAccount
  name: mitstack-signature-logins
  namespace: kyverno
```

Until the grant exists, the SecretStore reports that it cannot validate and
makes no copy. The two ImageValidatingPolicies still load. Kyverno refuses
every image of an
entry that names that pull Secret, since the registry refuses a read with no
login. It judges a `ghcr.io` image and an image no entry names as before.
External Secrets watches no SecretStore, so after the grant the copy appears
at its next retry of the failed read, which it spaces further apart the
longer the read has failed.

When Kyverno checks a pod's image, it first looks in its cache of checked
images, which keeps an image named by its digest for up to an hour. The cache is on by default, through
Kyverno's flag `imageVerifyCacheEnabled`, the hour is the default of its flag
`imageVerifyCacheTTLDuration`, and the kit sets neither flag. Only when the
image is not in the cache does Kyverno sign in to the registry with the
policy's logins and read the image's manifest (`verify_image_signature_string_stringarray` in its
[`impl.go`](https://github.com/kyverno/kyverno/blob/v1.20.0/pkg/cel/libs/imageverify/impl.go)).
A copy whose login has expired therefore refuses every new pod of that
registry's listed repositories whose image Kyverno has not checked within that
hour, and a pod that already runs keeps running. The copy follows the pull
Secret within 15 minutes, so the block renews the pull Secret at least 15
minutes before its login expires.

## How every call between pods proves who makes it

A workload identity is a short-lived certificate that names the service
account a pod runs as. ADR 0095 requires that every call between services
carries mutual TLS with one, so both ends prove who they are, and that a call
without one is refused. A network policy decides which pod may reach which by
its address and labels, so it cannot tell a real caller from a pod that took
over that address. A certificate can. The ADR asked for Cilium's own mutual
authentication if it was ready, and a mesh otherwise. Cilium v1.19 documents
that feature as an incomplete beta that authenticates once per pair of
identities, so this module runs Istio 1.32.1 in ambient mode.

Ambient mode adds no container to your pods. Each node runs ztunnel, a proxy
that holds a certificate for every pod on the node and wraps each TCP call
between two pods in mutual TLS, sent to port 15008 of the pod it calls. The
certificate names the pod's service account as a SPIFFE identity, the
standard URI form for naming a workload in a certificate, such as
`spiffe://cluster.local/ns/app-shop/sa/default`. istiod, Istio's control
plane, issues it from a root it creates inside the cluster. Each certificate
lasts 24 hours, and ztunnel asks for a new one when half of that has passed.

When a pod calls a Service and the chosen pod does not take the connection,
ztunnel tries up to four more times and prefers a pod it has not tried. The five
tries share ten seconds. A call to a pod's own address has no other pod to go
to, so all five go to that pod.

Istio ships as four charts, `base`, `istiod`, `cni` and `ztunnel`. The `cni`
chart runs the CNI agent, a pod on every node that hooks each new pod's
network into the mesh. ztunnel and the CNI agent change each pod's network,
which only Kubernetes' most permissive Pod Security level, privileged, allows.

Some parts below must exist before others, and two routes apply them. A
control-plane node applies each manifest file once, at install, in the order
its objects are written. Argo CD applies every later change in sync waves. A
sync wave is a number an object carries in its `argocd.argoproj.io/sync-wave`
annotation, 0 when it carries none. Argo CD applies a lower wave before a
higher one, and in v3.5.5 it waits 2 seconds between them by default.

The Kyverno policy `mitstack-generate-database-peers` is one such part.
Kyverno v1.20.0 reads the CloudNativePG Clusters a generating policy matches
once, when the policy arrives, and if it may not read them yet, it does not
try again (`getGpolTriggers` in its
[`gpol.go`](https://github.com/kyverno/kyverno/blob/v1.20.0/pkg/policy/gpol.go)). An existing database then gets its peer policy only when its
Cluster is next created or changed, or at the background controller's hourly
pass. A change to a Cluster's status alone does not count. The hourly pass is
the background controller processing every generating policy again once an
hour, its default when no `BACKGROUND_SCAN_INTERVAL` is set, and the kit sets
none. So the two ClusterRoles that give Kyverno those reads come before the
policy on both routes. A node meets them first in the policy's file. Argo CD
applies them in wave -1, and the policy in wave 0, since the policy carries no
wave annotation. Kubernetes adds a role's rights to a controller a moment after
the role exists, and the policy can arrive inside that moment. So the order
narrows that window but cannot close it.

Kit releases 0.173.0 to 0.182.0 carried the same policy and gave its rights
only through the roles `mitstack-kyverno-database-peers` and
`mitstack-kyverno-database-reports`, in
`components/mesh/database-peers-access.yaml`. Argo CD applies that file and
`components/admission/policies/mitstack-generate-database-peers.yaml` in no
set order. A cluster upgraded from one of those releases already holds the
older roles, so Kyverno keeps its rights whichever file Argo CD applies first.
The cluster keeps those roles until the release that removes them.

| Part | What it does | File |
|---|---|---|
| Istio's four charts | Run istiod, the CNI agent and ztunnel in `istio-system`, a namespace at the privileged Pod Security level | `components/istio/` |
| The CNI agent's settings | Put every pod in the mesh, whatever its labels, except the pods of `kube-system`, `istio-system` and `kyverno` and a pod on the host network | `components/render/istio-cni-values.yaml` |
| `default` in `istio-system` | The mesh-wide PeerAuthentication in `STRICT` mode, so a pod refuses any call that presents no workload certificate | `components/mesh/strict-mtls.yaml` |
| `mitstack-ambient-probes` | A Cilium policy that admits the kubelet's health probes into every pod. The CNI agent rewrites their source to `169.254.7.127`, so ztunnel can let them past, and Cilium would otherwise drop that address in a default-deny namespace | `components/mesh/probes.yaml` |
| `mitstack-database-instance-ports` | An Istio AuthorizationPolicy that keeps everyone off the ports of a Postgres instance other than 5432, 8000 and 9187, every caller but the telemetry Collector's cluster copy off the metrics port 9187, and the node report off every port but 8000. Port 8000 is where the instance manager, the CloudNativePG process inside each Postgres pod, answers | `components/mesh/cloudnative-pg.yaml` |
| `mitstack-database-instance-callers` | An Istio AuthorizationPolicy that admits any caller to 5432 of a Postgres instance, only the CloudNativePG operator and the node report to 8000, and only the telemetry Collector's cluster copy to 9187. Istio admits a call that one ALLOW policy of the pod matches, so the policy below adds an instance's own siblings. It syncs in Argo CD wave -1, one wave before `mitstack-database-instance-ports`, because that DENY no longer names who may call 8000 and Argo CD v3.5.5 applies the objects of one kind in one wave at the same time. Argo CD starts the next wave without waiting for istiod to push this policy to ztunnel. A window therefore remains only if that push takes longer than the 2 seconds Argo CD waits between waves, which is the v3.5.5 default and which the kit does not change. That window is unmeasured. A stated limit: an app whose own repository runs a CloudNativePG Cluster in its own namespace can admit callers to that Cluster's port 8000, though to no other database's | `components/mesh/cloudnative-pg.yaml` |
| `mitstack-database-peers-<cluster>` | The AuthorizationPolicy the Kyverno policy `mitstack-generate-database-peers` writes in each database's namespace for its CloudNativePG Cluster. It admits that Cluster's own instances, which run under the service account named after the Cluster, to 8000 of each other, since an instance calls its siblings' instance managers there. The instances of another database stay refused | `components/admission/policies/mitstack-generate-database-peers.yaml` |
| `mitstack-kyverno-generate-database-peers` | A ClusterRole whose rights Kubernetes adds to Kyverno's background controller, the part of Kyverno that writes what a generating policy generates. It lets that controller write the AuthorizationPolicies above and read CloudNativePG Clusters. It comes before the policy, in the policy's file and in wave -1, as the paragraph above the table explains | `components/admission/policies/mitstack-generate-database-peers.yaml` |
| `mitstack-kyverno-report-database-peers` | A ClusterRole whose rights Kubernetes adds to Kyverno's reports controller. It lets that controller read CloudNativePG Clusters, since Kyverno marks a generating policy ready only once that controller may read what the policy matches. It also comes before the policy, in the policy's file and in wave -1, as the paragraph above the table explains | `components/admission/policies/mitstack-generate-database-peers.yaml` |
| `mitstack-kyverno-database-peers` and `mitstack-kyverno-database-reports` | The same rights as the two roles above, in a manifest of their own that a node applies after the policy. Upgraded clusters hold them from earlier releases, as the paragraph above the table explains. The kit keeps this manifest, since removing it would change the `TalosName` of every manifest after it. A `TalosName` is the numbered name each manifest carries, such as `60-mitstack-database-peers-access`, and a node applies manifests in the order of those numbers | `components/mesh/database-peers-access.yaml` |
| Argo CD's mesh policies | Admit port 15008 between the same Argo CD pods the chart's own network policies admit, and to the application controller from the telemetry Collector's cluster copy, which scrapes it | `components/mesh/argocd.yaml` |
| The mesh probe's target | A pod in namespace `mitstack-mesh-probe` that answers on port 8080, which the node report and its outside probe call, as [the next section](#how-the-node-report-shows-the-mesh-refusing-a-call) explains | `components/mesh/probe.yaml` |

istiod injects no sidecar, because `components/render/istiod-values.yaml`
leaves out the injector's templates. A pod with a sidecar would sit outside
ambient mode, and `mitstack-require-mesh` refuses a pod that claims one.

### How istiod keeps a copy when a node is lost

ztunnel asks istiod for each new pod's workload identity, so a new pod on any
node waits while no copy of istiod runs. `Plane.Release` therefore runs istiod
as one copy in each zone its nodes span, up to three, and as two copies on two
nodes of one zone. It counts those nodes and their zones with the same function
that counts them for the controllers, `podNodes` in `controlplane/release.go`,
which also counts each Robot worker the plane names in `WorkerAddresses`.
`Set.IstiodAcrossNodes` in `components/istiod.go` then changes the istiod
Deployment:

| Nodes istiod may take | Copies | Disruption budget | Rollout |
|---|---|---|---|
| One | One | None | The chart's own |
| Two or more in one zone, or in zones the plane does not name | Two, spread one to a node by the values file's `topologySpreadConstraints` | One copy may be evicted at a time | One copy is replaced at a time and no new copy starts beside an old one, so each node needs room for one copy alone |
| Nodes in two zones | Two, one per zone, by the rule [the controllers follow](#what-the-spread-changes-in-a-deployment) | One copy may be evicted at a time | As above |
| Nodes in three zones or more | Three in total, one per zone, by the same rule | Two copies may be away at a time, so one always serves | Up to two copies are replaced at a time |

A cluster where one node may take istiod keeps a single copy, so a new pod
still waits while that node is gone. It has no budget, because a budget there
would leave its one copy no way to move and hold every drain of that node for
good.

Each copy asks for 500m of CPU and 2048Mi of memory, so each zone must have a
node with that room free for its copy. Over two zones or more, the copy of a
lost zone [waits until the zone returns](#what-happens-while-a-zone-is-down).
Within one zone, the spread counts a node tainted against apps or tainted as
unreachable as no place. The copy from a lost node there starts beside the
other only when no third node may take it.

The count comes from the plane's servers when the release renders, not from
each node's state at the moment a drain runs. Where two copies run, a drain of
one node while the other is down therefore waits on the budget, and the drain Job ends on the
line `drain: pod istio-system/istiod-... waits on a disruption budget in
namespace istio-system: ...`. A change to the count reaches the cluster with
the next subscribe, which renders the release again and commits it, as
[the section on releases](#how-a-running-cluster-takes-a-releases-components)
explains. Until then the block's observe names the commit as still to come.

Runner services run an organisation's GitHub Actions jobs on the cluster, one
pod per job, with Docker inside it. Each job's pod carries one Istio
annotation, `istio.io/reroute-virtual-interfaces`, with the value
`"docker0,br-+"`. The annotation asks Istio's CNI agent to send TCP traffic
arriving from Docker's bridges to port 15001, the mesh's outbound port. At
Istio 1.32.1, `cni/pkg/nodeagent/net.go` reads its entries and
`cni/pkg/iptables/iptables.go` writes those rules. Without them, the agent's
inbound redirect catches that traffic.
[The runner services page](docs/runner-services.md#how-a-jobs-containers-reach-the-network)
says what the annotation is for and what is still unproven. It also says what
a workflow run showed when it inserted the same rules by hand, on a pod
without the annotation.

Cilium still decides which pods may talk, but Cilium sees a call inside the
mesh only as port 15008. Every Cilium policy that admits a call between two
pods on a port it lists therefore admits 15008 from the same peers. Inside
the mesh, Cilium can no longer tell those listed ports apart. Where that
matters, an AuthorizationPolicy, Istio's rule for which caller may reach which
port, which ztunnel enforces, limits the ports again. For a Postgres instance
these are `mitstack-database-instance-ports`, `mitstack-database-instance-callers`
and the peer policy of its database.

Two kinds of caller hold no workload identity. The API server calls each
admission webhook, and a web client outside the cluster calls Traefik. A
PeerAuthentication with a port-level exception lets that port alone take a
call without an identity, and the Cilium policies still decide who reaches it.

No metrics port has such an exception. Metrics ports are read by the telemetry
Collector's cluster copy, which runs on every node and reads the pods of that
node. It runs in the mesh and makes
[each scrape](#what-the-cluster-copy-scrapes) under its own identity.

| PeerAuthentication | Port that takes a call without an identity | Who calls it |
|---|---|---|
| `cnpg-system/mitstack-cloudnative-pg-webhook` | 9443 on the CloudNativePG operator | The API server |
| `cert-manager/mitstack-cert-manager-webhook` | 10250 on cert-manager's webhook, in the hosting set | The API server |
| `cert-manager/mitstack-trust-manager-webhook` | 6443 on trust-manager, in the hosting set | The API server |
| `external-secrets/mitstack-external-secrets-webhook` | 10250 on the External Secrets webhook, in the hosting set | The API server |
| `traefik/mitstack-traefik-web` | 8000 and 8443 on Traefik, in the hosting set, the container ports behind its NodePorts 30080 and 30081 | Web clients, through the load balancers |

Cilium's Istio page asks for two settings when Cilium replaces kube-proxy.
`cni.exclusive: false` keeps the CNI configuration Istio chains after
Cilium's, and `socketLB.hostNamespaceOnly: true` leaves a pod's service calls
for ztunnel to see. `components/render/cilium-values.yaml` sets both.

You can read the certificate a pod holds from the ztunnel on its node, whose
admin port lists each certificate with its serial number and expiry. This
reads them for a pod `shop-0` in namespace `app-shop`:

```bash
node=$(kubectl -n app-shop get pod shop-0 -o jsonpath='{.spec.nodeName}')
ztunnel=$(kubectl -n istio-system get pod -l app=ztunnel --field-selector "spec.nodeName=$node" -o name)
kubectl -n istio-system port-forward "$ztunnel" 15000:15000 & forward=$!
sleep 2
curl -s localhost:15000/config_dump | jq '.certificates'
kill "$forward"
```

## How the node report shows the mesh refusing a call

The node report, the CronJob that posts each cluster's state to the platform
every five minutes, carries a `mesh` member. It shows that the cluster's mesh
answers a call with a workload identity and refuses one without, with no shell
on the cluster. The previous section explains the mesh: ztunnel, its node
proxy, takes every call to a pod in the mesh on that pod's port 15008, in
mutual TLS, and `kube-system`, `istio-system` and `kyverno` stay outside it.

The report calls a target, a busybox `httpd` in namespace
`mitstack-mesh-probe`. That is an ordinary app namespace, inside the mesh and
under Kyverno's label, mesh and strict mutual TLS policies and
`mitstack-default-deny`. The host path, resource limits, registry and
privileged pod policies judge it like any app. The registry policy admits its
busybox image because it names that exact reference.
The target answers
`mitstack-mesh-probe answered` on port 8080. The release runs one target in
each zone, up to three, so the reading survives a lost one. It runs the busybox image the
local path provisioner already runs, by the same digest, so it adds no image to
the gateway's mirror, the registry every node pulls from. Each node fetches the
target's manifest from the gateway, as it fetches Istio's charts, because the
builder's user data, which carries every inline manifest, has no room left for
it. The Cilium policy `mitstack-mesh-probe-callers` admits two callers to the
target, on 8080 and on 15008, and no other pod:

- The node report itself, which runs inside the mesh, so ztunnel wraps its call
  in mutual TLS.
- The outside probe, a CronJob in `kube-system`. That namespace is outside the
  mesh, so the probe's calls carry no workload identity. Every five minutes,
  two minutes before each node report, it makes a plain call to port 8080. It then calls port 8081, where the target
  listens on nothing and no policy admits a caller. It also opens a TLS handshake to the
  target's port 15008. In a TLS handshake the server sends its certificate
  before it asks for the caller's, so the probe sees the certificate ztunnel
  presents for the target, and ztunnel then refuses the probe for presenting
  none. It then reads each gateway's mirror on 443, where ztunnel cannot turn a
  closed port into a TLS failure, and names how each connection ended. The
  probe writes these outcomes into the ConfigMap
  `kube-system/mitstack-mesh-probe`. It may read and patch that one ConfigMap
  by name, since `kubectl patch` reads an object before it patches it, and the
  report may only read it.

The probe's own Cilium policy, `mitstack-mesh-probe-outside`, lets it look up
the target's name and no other, reach the API server, the target's ports 8080,
15008 and 8081, and each gateway's address on 443, and nothing else. The probe writes the
target's name with a final dot, which makes it an absolute DNS name. Without the dot, the resolver would
first try the name under each search domain, Cilium's DNS proxy would refuse
those names, and the probe's resolver, musl's, stops at the first refusal.

The call to port 8081 reads whether a call that no policy admits still goes
unanswered. The probe's own policy admits that port, which a test of the
rendered policy pins, so only the target's policies,
`mitstack-mesh-probe-callers` and `mitstack-default-deny`, are left to refuse
the call, as they would refuse a caller to an app. A policy that selects a pod
puts that pod's ingress into default deny, as Cilium's page on policy
enforcement modes says. Under the default response
`policy-deny-response: none`, which `components/cilium/cilium.yaml` keeps,
that page says Cilium drops a denied call without an answer, so the caller
times out. The result passes on that timeout: curl's exit status 28, with a
message that reads `Connection timed out`. A timeout does not name the rule or
the hop that dropped the call. A lookup of the target's name that gets no
answer also ends with exit status 28, but its message reads
`Resolving timed out`, so the result fails. A call that reaches the pod ends
with exit status 7, a refused connection, when nothing takes it. It ends with
52, an empty reply, or 56, a reset connection, when the mesh closes it.

`mesh` holds four results, each with `passed` and, when it fails, a `reason`:

| Result | Passes when |
|---|---|
| `callFromInside` | The report's own call gets the target's answer |
| `workloadIdentity` | The certificate the probe saw on port 15008 names `spiffe://cluster.local/ns/mitstack-mesh-probe/sa/mitstack-mesh-probe`, and the time of the probe's run falls within the certificate's validity. The result also carries the certificate's `serial` and its validity, `notBefore` to `notAfter` |
| `plainCallFromOutside` | The plain call reached the target and was closed with no answer, which curl reports as exit status 52, an empty reply, or 56, a reset connection. `workloadIdentity` and `callFromInside` must pass too, so a target that is down never reads as refusing |
| `unadmittedCallFromOutside` | The call to port 8081 timed out, curl's exit status 28, and curl's message names a connection timeout, which is how a call ends when Cilium drops it. In the same run the plain call must have reached the target, with exit status 0, 52 or 56, and `workloadIdentity` and `callFromInside` must pass, so a target that is down or unreachable never reads as dropped. Any other exit status fails it with a reason naming that status, and a timeout with any other message fails it with a reason quoting that message. The result also carries the `port`, the `curlExitStatus` and curl's `stderr` |

Suppose the mesh stopped holding the target, for example because ztunnel no
longer runs on its node. No certificate then comes back from port 15008, so
`workloadIdentity` fails, and `plainCallFromOutside` and
`unadmittedCallFromOutside` fail with it whatever their calls did. A plain
call that gets an answer fails on its own. Suppose instead that Cilium stopped
enforcing the target's policies. The call to 8081 then reaches the pod and
ends with 7, 52 or 56, so `unadmittedCallFromOutside` fails on its own.

Each of these also fails the results it touches, with the reason named, and
the report still posts in full:

- a missing ConfigMap;
- a result older than 15 minutes, three of the probe's runs;
- a result dated after the report;
- a refused handshake;
- a result the report cannot parse;
- a result that holds no call to port 8081.

[How every call between pods proves who makes it](#how-every-call-between-pods-proves-who-makes-it)
says a workload certificate lasts 24 hours and ztunnel asks for a new one when
half of that has passed. Two reports more than 12 hours apart that carry two
different serials, each within its validity, therefore show the target's
identity replaced before it expired.

The report reads the identity, serial and validity of the certificate
presented on port 15008. It does not check that istiod, the mesh's control
plane, signed that certificate.

## What the node report carries

The node report is a CronJob in `mitstack-node`. Each run reads the cluster
through the API server and the Talos API and posts one body to the platform.
The platform judges that body on nine named checks, and the result is the
cluster's verdict. This section is for you if you read a report's body or
change `report/scripts/report.sh`.

### The members of a report

| Member | What it holds | Where it comes from |
|---|---|---|
| `nodes` | Each node with its Talos version, allocatable resources, every address it holds with that address's type as `addresses`, `topology.kubernetes.io/zone` and `topology.kubernetes.io/region` labels, and, as `zoneLabelManagers`, each field manager that wrote its zone label. `taints` holds the node's `spec.taints`, each as `key`, `value` or `null`, and `effect`, and `unschedulable` holds its `spec.unschedulable`, `false` when the node sets none. They are the two facts Kubernetes reads to decide whether a pod may land on the node, and the report derives no role from them. `bootID` holds the node's `status.nodeInfo.bootID`, the identifier its kernel makes afresh at every boot, or `null` on a node that lists none, as [the section on reboots](#how-two-reports-show-whether-a-node-rebooted) describes. `machineConfig` holds the release its `mitstack.dev/machine-config` annotation names, the digest of the tools image of the kit release its machine configuration was rendered from. On a Cloud worker fresh from its image it holds the name of the image's configuration instead, as [the section on the rollout Job](#how-the-rollout-job-gives-each-node-the-release) describes. It is `null` on a node that names none. `serverCreatedAt` holds the time its `mitstack.dev/server-created` annotation names, which the autoscaler's labeller writes on a Cloud worker as the time Hetzner created its server, as [the section on the cluster autoscaler](#how-the-cluster-autoscaler-scales-a-cloud-pool) describes, or `null` on a node that names none. `controlPlane` says whether it carries the `node-role.kubernetes.io/control-plane` label, `verifiesKubelets` whether its `mitstack.dev/verifies-kubelets` annotation reads `true`, and `kubeletServing` whether its kubelet serves a certificate `KUBELET_CA_FILE` verifies, or `null` when no call reached the kubelet, as [How each API server verifies the kubelets](#how-each-api-server-verifies-the-kubelets) describes. `apiServer` holds two readings of the command of the node's `kube-apiserver` mirror pod in `kube-system`, the copy of a static pod the kubelet shows in the API. `serviceAccountExtendTokenExpiration` is the value that command gives `--service-account-extend-token-expiration`, or `null` when it gives none, which the API server reads as `true`. `kubeletCertificateAuthority` says whether it sets `--kubelet-certificate-authority`. The report carries no other argument, and `apiServer` is `null` on a node that runs no API server or when the pod read fails, a failure `pods` names. A sample control-plane node reads `"apiServer": {"serviceAccountExtendTokenExpiration": "false", "kubeletCertificateAuthority": true}` | `kubectl get nodes --show-managed-fields`, one curl call to each node's kubelet, and the pod read |
| `etcd` | Each etcd member, `healthy` only when its node answered `talosctl etcd status` with an empty `ERRORS` cell, the `leader`, and a `statusError` naming a status read that failed | `talosctl etcd members` and `talosctl etcd status` |
| `systemVolumes` | How each node's `STATE` and `EPHEMERAL` volumes are encrypted | `talosctl get volumestatus` |
| `argocd` | Each Application's health, sync, `revision`, the `operation` of its last sync and its applied objects, each object with Argo CD's health of it. The report names the applied objects by `resourcesDigest` and sends them apart, as [the section on the applied objects](#how-each-applications-applied-objects-reach-the-platform) describes, and the platform joins them back for a reader. [The section on the revision](#how-the-report-names-the-revision-each-application-was-compared-against) and [the section on object health](#how-the-report-shows-each-objects-health-and-each-containers-state) describe the rest. The member also holds, under `routes`, the answer each of 17 routes gives a caller with no session, and the `argocd` namespace's Services and Ingresses. The settings route's entry also says [whether any account can sign in with a password](#how-the-report-shows-whether-a-password-signs-in-to-argo-cd) | The Applications, `ARGOCD_URL` and the Ingress read |
| `kubernetes.argocdPods` | Each pod in `argocd` with its containers' images | The pod read |
| `pods` | Every pod's namespace, name, node or `null`, phase, `ownerKind`, the kind of its controller or `null`, `ready`, whether it reads Ready, for a pod of a StatefulSet or of a ReplicaSet alone, the latter being how a Deployment runs its pods, `terminating`, which is `true` on such a pod once Kubernetes has asked it to stop and is left out before, `unschedulable`, whether the scheduler found no node to take it, `startedAt`, its `status.startTime` or `null`, `meshRedirection`, its `ambient.istio.io/redirection` annotation, which Istio's node agent `istio-cni` sets once it sends the pod's traffic through the mesh, or `null`, and `containers`, each init and app container with its state and reason. Each container of a pod of the DaemonSets `traefik/traefik`, `istio-system/istio-cni-node` and `istio-system/ztunnel` also gives its `restartCount` and `startedAt`, the time its newest run started, from `state.running.startedAt` or `state.terminated.startedAt`, or `null` while it waits. Compared with the same fields of the Traefik pod on the same node, these tell whether that node's mesh agents, `istio-cni` and `ztunnel`, started before its Traefik. An unschedulable pod also gives its `placement`: its `nodeSelector`, the `nodeSelectorTerms` of its required node affinity and its `tolerations`, each `null` when it sets none. A node can carry taints, marks that keep off every pod not accepting them, and a pod's `tolerations` name the taints it accepts. An unschedulable pod also gives its `schedulingMessage`, the scheduler's own explanation of why no node fits the pod, taken from its `PodScheduled` condition and cut to 256 characters, or `null` when that condition carries none. An unschedulable pod gives its `requests` too: each init container with its `restartPolicy` or `null`, and each app container, each with the `cpu` and `memory` its `resources.requests` name. The newest failed pod of each Job the kit renders also gives each container that exited non-zero its `message`, as [the section on a failed kit Job](#how-the-report-carries-the-reason-a-kit-job-failed) describes. Each container of a runner pod that exited non-zero, now or in its previous run, gives its `lastFailure`, as [the section on a runner pod](#how-the-report-carries-why-a-runner-pods-container-failed) describes | `kubectl get pods -A`, and the Jobs of the workload read |
| `ingressAnswers` | One entry for each pair of a node that runs a pod of the DaemonSet `traefik/traefik` and a host the Ingresses name, sorted by node and then host. Each entry has its `node`, the node's `InternalIP` as `address`, the `host`, and the node's Traefik pod as `pod`, its `name` and `address`. A running pod is chosen before any other on the same node. `nodePort` is the answer to `https://<host>:30081/` at the node's address, 30081 being the NodePort the ingress load balancer sends HTTPS to. `podAddress` is the answer to `https://<host>:<port>/` at the pod's address, where the port is the one the pod's container names `websecure`, Traefik's HTTPS port. Each call starts with the PROXY header, the line naming the original caller that the load balancer sends before the TLS handshake, and ends within 5 seconds. Since each call goes to one address, each answer comes from the one Traefik at that address. Each answer holds either `status`, the HTTP status, or `error`, curl's `exitStatus` and its `message` cut to 256 characters. When the report makes no call, `error` has `exitStatus` `null` and a `message` naming why: the node has no InternalIP, the pod has no address, the pod names no `websecure` port, or the report ran out of time for the calls. A host that is not a plain DNS name, such as a wildcard, gets no entry. The member is `null` when the pods or Ingresses could not be read, which the `pods` and `ingresses` members then show. It is also `null` when the report could not write down the answer of some call, which a line of the report pod's log names | `kubectl get pods -A`, `kubectl get ingresses -A`, `kubectl get nodes`, and one curl call for each answer |
| `nodeMesh` | One entry for each node, with the pods its mesh proxy holds, each running pod it does not hold, and the log lines of each mesh container on the node, as [the section on the mesh's pods](#how-the-report-shows-which-pods-each-nodes-mesh-holds) sets out. The member is `null` when the pods could not be read, or when the report could not write down a log read, which a line of the report pod's log names | `kubectl get pods -A`, and `kubectl get --raw` of each container's log in `istio-system`, which the Role `mitstack-node-report-mesh-logs` allows with `get` on `pods/log` alone |
| `images` | Each image reference a pod or the pod template of a Deployment, StatefulSet, DaemonSet, Job or CronJob names, once, as `image` with the `digest` it names or that a pod's status reports it runs by, and otherwise `null`. A failed read leaves `{exitStatus, stderr}` with `read` naming `pods` or `workloads`, in place of a partial list | The pod read and `kubectl get deployments,statefulsets,daemonsets,jobs,cronjobs -A` |
| `cloudNativePG` | Each Cluster with its phase, instance counts and `currentPrimary`, and each Database and DatabaseRole with whether it applied. A Cluster also carries `continuousArchiving` and `lastBackup`, its conditions `ContinuousArchiving` and `LastBackupSucceeded`, each as `{status, reason, message}` with the message cut to 256 characters, or `null` while the Cluster holds no such condition. A Cluster's `instanceStatus` lists each of its instance pods by `name`, with the pod's `cnpg.io/instanceRole` label as `role`, `primary`, `replica` or `null`, and whether the pod is `ready`. Both come from the pod read, so they stand even when the instance itself could not be read. Each also carries `isPrimary` and `isWalReceiverActive` as the pod's instance manager, the CloudNativePG process inside each Postgres pod, answers them on its route `/pg/status`, on the status port the pod names. A standby whose `isWalReceiverActive` is `false` has no WAL receiver running, the Postgres process that streams the primary's write-ahead log. The block postgres-db-kube runs a Postgres server for each app, and the database CA is the authority that signs that server's certificate. The hosting set, the manifests a cluster that hosts the platform adds, creates the database CA, as [the section on the two authorities](#how-the-two-authorities-reach-every-namespace) explains. The report reads that route only over TLS, and trusts the answer only when the certificate is one the database CA signed for the Cluster's read-write Service, `<cluster>-rw.<namespace>.svc`. The report checks the certificate against the `mitstack-database-ca` ConfigMap, the copy of the database CA that trust-manager, cert-manager's companion, writes in every namespace. An instance the report could not read carries `unreadable` in place of the two flags, with the reason, such as `the call timed out`, `curl exit 7` or `HTTP 500`. Three reasons come from that check: `the certificate is not one the database CA signed for <cluster>-rw.<namespace>.svc`, `the instance manager serves its status without TLS`, and, on a cluster without the hosting set, `the report holds no database CA to check the certificate with`. A Cluster whose certificate comes from CloudNativePG's own CA, rather than the database CA that postgres-db-kube asks for, therefore reads each instance `unreadable`. `instanceStatus` is `null` when the report could not read the pods through `kubectl get pods -A`, or could not keep one instance's answer. The report cuts no entry from this list: it holds every object the read returned, or the read's failure in the list's place | CloudNativePG's objects, and each instance manager's status route |
| `cloudNativePGPlugins` | The name of each plugin CloudNativePG can find, sorted: the `cnpg.io/pluginName` label of each Service in `cnpg-system`. A cluster with no plugin carries an empty list | The read of claims, StorageClasses and Services |
| `cloudNativePGObjectStores` | Each ObjectStore of the Barman Cloud plugin with its `namespace`, `name` and `subscription` label, and under `recoveryWindows` one entry per server that writes to it, holding `firstRecoverabilityPoint`, `lastSuccessfulBackupTime` and `lastFailedBackupTime`, each a time or `null`. A cluster without the plugin serves no ObjectStore, so the member holds that read's failure | `kubectl get objectstores.barmancloud.cnpg.io -A` |
| `scheduledJobs` | Each CronJob a block labels `mitstack.dev/subscription`, in one list sorted by namespace and name, with its `namespace`, `name`, `subscription`, `schedule`, whether it is `suspended`, when it last started (`lastScheduleTime`) and when it last succeeded (`lastSuccessfulTime`), each a time or `null`. A CronJob whose Job failed after its last success, or has failed while it has no success yet, also carries `failedSinceSuccess`: that newest failed Job's `job` name, the time `at` it failed, its `reason` and its `message` cut to 256 bytes without splitting a character. Of two failures at one time the greater Job name is named, and a Job whose `Failed` condition is not true, or that only counts failures, names nothing. A CronJob with no such failure has no `failedSinceSuccess`, and a Job that is still running does not hide an older failure. The kit's Argo CD reads a CronJob as Healthy whatever its last run did, so this member is what names the run that failed; a Job runs once and is judged by Argo CD. A CronJob without that label has no entry here. The list holds at most 100 CronJobs: `cut` is true when more were read, and `found` counts the CronJobs read. A failed read leaves `{exitStatus, stderr}` in place of the member | The report's workload read, `kubectl get deployments,statefulsets,daemonsets,jobs,cronjobs -A` |
| `openbao` | Each member's `initialized`, `sealed` and `active`, and the active member's name as `leader`. `knownValue` holds the `sha256` of the known value the member serves, or an `error` naming the read that failed, as [the section on a drill](#how-a-drill-reads-what-a-cluster-still-serves) describes | `sys/seal-status` and `sys/leader` on each member in `OPENBAO_MEMBERS`, then a login and the read of one secret, all verified against `OPENBAO_CA_FILE`. On a cluster that runs no OpenBao, `OPENBAO_MEMBERS` names no member and the list is empty |
| `serviceProbe` | Only on a cluster that runs OpenBao: the test objects whose status tells whether External Secrets, cert-manager and Sealed Secrets work, as [the section on a drill](#how-a-drill-reads-what-a-cluster-still-serves) describes | `kubectl get externalsecrets,certificates,sealedsecrets -n mitstack-service-probe`, each by its full resource name |
| `storage` and `services` | Each claim with its storage class, phase, `requestedSize` (what it asks for) and `capacity` (what is bound, `null` while it is Pending), the default storage classes, and every Service with its type | One read of claims, StorageClasses and Services |
| `ingresses` | Every Ingress in every namespace with its `namespace`, `name`, `class` and `hosts`, and under `status.loadBalancer.ingress` each address its controller wrote, as an `ip` or a `hostname`. The class is the Ingress's `ingressClassName`, or else its `kubernetes.io/ingress.class` annotation cut to 256 characters, or `null`. `hosts` lists each hostname the Ingress's rules name, once and sorted, a wildcard such as `*.shop.example` included, so a reader can tell which namespace asks for a hostname. A rule that names no host adds none, though it takes calls for every hostname. A report from a kit release before 0.268.0 leaves `hosts` out. An Ingress no controller serves carries an empty `status.loadBalancer.ingress` list, which is how Argo CD reads it as still starting | `kubectl get ingresses -A`, the read `argocd` takes its own Ingresses from |
| `defaultDenyPolicies` | Each NetworkPolicy named `mitstack-default-deny`, with its pod selector, policy types, rule counts and `managedBy` label | The NetworkPolicy read |
| `subscriptionResources` and `subscriptionResourceKinds` | The objects a block labels `mitstack.dev/subscription`, and the object types the report read whole | One read per object type in `subscription_kinds` in `report.sh` |
| `jwks` | The key set the API server signs service-account tokens with | `/openid/v1/jwks` |
| `mesh` | The mesh probe's results: the mesh answering a call with a workload identity and refusing one without, and a call to a port no policy admits timing out, which [the section on the mesh](#how-the-node-report-shows-the-mesh-refusing-a-call) explains | The probe's target and its ConfigMap |
| `gateways` | Each gateway's `address`, its `connection`, and `passed` when its mirror answered HTTP 200 on `/v2/` over a certificate the gateway CA signs, and otherwise a `reason` naming curl's exit status or the answer. The `connection` is `closed` when nothing took the connection, `reset` when the peer reset or dropped it, `tls-failure` when the handshake or the certificate failed, `timed-out` after 5 seconds without an answer, `answered` for an HTTP status other than 200, `served` for 200, and `failed` for any other curl error. `probedAt` is when the outside probe read it | The outside probe's reading of each gateway's mirror. `GATEWAYS` lists the gateways' private addresses, and the probe verifies each mirror against `GATEWAY_CA`, the gateway CA's certificate alone, from outside the mesh |
| `egress` | `passed` when a TLS connection to Let's Encrypt's ACME directory opened and answered, and otherwise a `reason` naming curl's exit status. The connection leaves through the network's default route, so it reads the egress of the gateway that route names | `EGRESS_URL`, `https://acme-v02.api.letsencrypt.org/directory` |
| `repositorySecrets` | Each repository credential the cluster declares, with its `name`, `secretType`, `project` and `url`. These come from the template of each SealedSecret in `argocd` that carries an `argocd.argoproj.io/secret-type` label, so the report reads no Secret and carries no ciphertext. A credential written straight into a Secret, as the cluster tokens write `cluster-repository` on a cluster that reads its repository with a platform token, is not listed | `kubectl get sealedsecrets.bitnami.com -n argocd` |
| `appProjects` | Each AppProject with its `sourceRepos`, which the platform holds each app's credential to | `kubectl get appprojects.argoproj.io -n argocd` |
| `admission` | Each fixture in the `admission-fixtures` ConfigMap of `mitstack-admission-probe` whose key names a rule, with the `rule`, the `fixture` up to 4 KiB, the dry run's `exitStatus` and the API server's `message` up to 2 KiB | `kubectl create --dry-run=server` in the probe namespace, [described below](#how-the-report-tries-each-admission-rule) |
| `securityScans` | The scan CronJob's last start and success as `runner`, with that CronJob's newest Job as `runner.job` (its counts and conditions) and the newest 20 events of that Job and its pods as `runner.events`, so a scan that never succeeds names its cause, the scan's outcome as `lastRun`, and the summaries it kept as `kubeBench` and `kubescape`. A summary that is not one JSON object within 16 KiB reads `unreadable` | The `mitstack-security-scans` ConfigMap and the `mitstack-security-scan` CronJob in `kube-system`, [described below](#how-the-security-scan-runs) |
| `runners` | Only on a plane with runner inputs: what the runner sweep did, which removes each dead runner, one GitHub still lists offline after ARC has let it go. `scaleSet` names the scale set, the runners ARC registers for the cluster, `listed` counts the runner group's runners that carry ARC's name for it, `removed` names each runner GitHub removed or answered 404 for, `unremoved` holds each refusal with GitHub's status and message, `busy` names each dead runner GitHub still reads busy, which the sweep leaves for a later run, `deferred` counts the runners left for a later run, and `unlisted` counts the runners past the third page. A run whose sweep could not tell which runners to remove, or stopped before it finished, carries `unread` in place of the counts, and a run with no leased token yet carries `skipped`, each naming why. [The runner doc's field list](docs/runner-services.md#how-a-dead-runner-is-removed) gives each in full, and [its terms](docs/runner-services.md#the-terms-this-page-uses) gloss the runner group and the lease | GitHub's list of runner groups and of the group's runners, with the leased token, and `kubectl get pods,ephemeralrunners.actions.github.com -n mitstack-runners` |
| `sealingCertificate` and `sealingCertificateUnread` | Only on a plane that holds the Hetzner token, for its autoscaler, its route keeper or a dedicated worker it awaits: the Sealed Secrets controller's public certificate, to which the block seals the Hetzner token, or, when the read gave none, why: the read's exit status with the end of kubectl's error output, or that kubectl's answer was not one PEM certificate. The answer itself is never copied | `kubectl get --raw` through the API server's proxy to `http:sealed-secrets-controller:http`, as [How the token reaches the cluster](#how-the-token-reaches-the-cluster) explains |
| `copySubjects` | Only on a cluster that hosts the platform: each block id mapped to the account its copies run as, in the form `system:serviceaccount:<namespace>:<account>`. It counts only a service account that carries block-kit's copy label inside a namespace that carries its guard-only label. The read leaves out and logs an account in any other namespace, a label value that block-kit's block-id check refuses, and a block id two accounts claim. When the read fails, the report carries no member | `egress-report copy-subjects`, which lists the namespaces and the labelled service accounts with kubectl |
| `checks` | Contract `node-report/v1` and the nine checks the report declares | Fixed text in `report.sh` |

The nine checks are `routes`, `exposure`, `credentials`, `version`,
`advisories`, `admission`, `default-deny`, `cis-benchmark` and `nsa-scan`. The
platform fails a check whose member says `unreadable`, and gives that reason
as the finding.

The 17 routes are listed in `argocd_routes` in `report.sh`. Each request
sends no credential, cookie or body, so Argo CD sees a caller with no session,
one who has not signed in. The report keeps each answer's status and its size
in `bytes`. Argo CD answers two of the routes for such a caller, userinfo and
settings, and the report keeps one boolean of each:
[the section on the local login](#how-the-report-shows-whether-a-password-signs-in-to-argo-cd)
describes both.

### How two reports show whether a node rebooted

A node's kernel makes a new boot ID each time the node boots, and the kubelet
copies it into the Node object's `status.nodeInfo.bootID`. Each node row
carries it as `bootID`, so the value stays the same from one report to the
next until that node boots again. You can then tell from mitstack's stored
reports alone whether an Update rebooted a node. An Update is the step that
moves a running cluster to a new release of its cluster block. The read needs
no access to the cluster and nothing recorded by hand beforehand.

To judge one node, compare its `bootID` in a report made before the moment
you care about with one made after it. A different value means the node
booted in between, and the same value means it did not. A `null` on either
side means the node listed no boot ID in that report, so the pair says nothing
about that node.

The platform keeps each report's body whole and serves the newest reports of
a cluster's subscription, newest first, on
`GET /v1/subscriptions/{id}/node-reports`. The subscription is the cluster's
record on mitstack, named by an id such as `sub_0123456789ab`. The platform
keeps as many reports as `ClusterNodeReportsKept` in its
`api/internal/repo/cluster_enrolments.go` names, and a cluster reports once
every `Interval` in `report/report.go`. Those two values multiplied say how
far back the oldest kept report reaches, so read the report from before an
Update while the platform still keeps it.

The request needs the personal API token of a member of the organisation
that owns the subscription, which that member creates on the console's
Settings, API Tokens page. This command, with that token in
`MITSTACK_API_TOKEN`, compares the
newest and the oldest stored report of `sub_0123456789ab`:

```bash
curl -sf -H "Authorization: Bearer $MITSTACK_API_TOKEN" \
  https://api.mitstack.dev/v1/subscriptions/sub_0123456789ab/node-reports |
  jq '(.reports | last) as $before | .reports[0] as $after
    | {before: $before.receivedAt, after: $after.receivedAt, nodes: [$after.body.nodes[]
      | . as $node | ($before.body.nodes[] | select(.name == $node.name) | .bootID) as $was
      | {name, rebooted: (if $was == null or .bootID == null then null else $was != .bootID end)}]}'
```

The answer names when the platform received each of the two reports as
`before` and `after`. It says something about an Update only when `before` is
earlier than the Update began and `after` is later than it ended. Under
`nodes`, a node that answers `"rebooted": false` kept its boot ID across the
two reports, `true` booted between them, and `null` listed no boot ID in one
of them. A node in only one of the two reports is left out.

### How a drill reads what a cluster still serves

This section is for you if you switch a node or a location off to learn what a
cluster loses, which this page calls a drill. Each signed report on a cluster
that runs OpenBao answers five questions, so you compare a report from before
the loss with one from during it and one from after.

| What you ask | Where the report answers | What a working service shows |
|---|---|---|
| Does each OpenBao member serve secrets? | `openbao.members[].knownValue.sha256` | The same hash on each unsealed member, `c7ee9520c858ba72e847d49aeea81ed799689a6bbe7a4418b45851ebdcf265d4` |
| Does External Secrets still refresh? | `serviceProbe.externalSecrets[].refreshedAt` | A time at most about five minutes older than the report |
| Does cert-manager still renew? | `serviceProbe.certificates[].issuedAt` and `revision` | A time at most about fifteen minutes older than the report, and a `revision` that grows |
| Does Sealed Secrets still open a file? | `serviceProbe.sealedSecrets[]` | An entry with `synced` `true` for a file you commit during the loss |
| Which database instance leads, and is each up? | `cloudNativePG[].instanceStatus[]` | One instance with the `role` `primary`, the others `replica`, each `ready` |

The known value is the text `openbao serves this value`, which OpenBao's
setup Job writes once at `kv/probe/known`. The text is public, so it protects
nothing. The report carries only its SHA-256, which you can compute from the
text yourself. To read it, the report logs in to each member as its own
service account, through the role `known-value-reader`, whose policy reads that
one secret. OpenBao stores no trace of these logins, since the role hands out
batch tokens, the kind a member checks without writing anything. A standby, a
member that is not active, may pass the login or the read on to the active
one. A hash on a standby therefore proves that you get an answer through it,
and a cluster whose active member is gone shows an `error` there until
another takes over.

The objects behind `serviceProbe` live in the namespace
`mitstack-service-probe`, which `components.Set.ServiceProbe` renders. A
self-signed test certificate there lasts an hour and is renewed every fifteen
minutes, and an ExternalSecret copies its public half every five minutes. No
app uses either one. Argo CD ignores the health of both, so a probe that fails
shows in the report and leaves the release's own health as it is. An empty
`externalSecrets` or `certificates` list means the object is not on the
cluster, so count it as a failed reading. An entry with no time means its
controller never finished. Until Argo CD has first synced this release, the
report may not read the namespace, so `serviceProbe` holds the failed read's
`exitStatus` and `stderr` in place of the lists.

The setup Job writes the known value only while OpenBao holds no record of it.
Someone who deletes the value with a root token therefore deletes its metadata
too, with `bao kv metadata delete kv/probe/known`, and the next hourly run
writes it again.

To test Sealed Secrets, seal any made-up value for the namespace
`mitstack-service-probe` with `kubeseal`, under a name you have not used
before. Commit the file to the cluster repository while the location is off.
The report then lists it with its `createdAt`, and `syncedAt` names when the
controller opened it. A file the controller refused, such as one sealed for
another cluster, reads `synced` `false` with no `syncedAt`. Remove the file
after the drill.

The report counts no rows of a database. Whether a takeover lost a write is a
question for the block that runs the database, which can count rows before and
after through a connection of its own.

### How the report names the revision each Application was compared against

A block that deploys through Argo CD commits to the repository Argo CD reads,
and can then read its Application's health from the node report to judge the
deploy. Health alone does not say which commit Argo CD judged, so a Healthy
Application read before Argo CD saw the block's commit looks the same as one
read after it. Each Application therefore carries `revision`, the commit Argo
CD last compared it against, from the Application's `status.sync.revision`. A
reader can then tell whether the health belongs to its own commit.

The `revision` reads `null` in two cases, and a reader takes either as no
revision to judge. Argo CD writes no revision until it has compared the
Application once. An Application with several sources keeps one revision per
source in `status.sync.revisions`, which the report does not read.

An Application whose list of applied objects passes 256 KiB, the most the
platform takes in one list, still carries its revision, as
[the section on the applied objects](#how-each-applications-applied-objects-reach-the-platform)
describes.

Each Application also carries `operation`, the outcome of Argo CD's last sync
of it, from `status.operationState`. Its `phase` is Argo CD's own, such as
`Running`, `Failed` or `Succeeded`. Its `message` is Argo CD's, cut to 256
characters, and reads `null` once the sync succeeded. The `operation` reads
`null` for an Application Argo CD has never synced. Three Applications of a
report whose objects were left out read like this, where Argo CD wrote a
revision for `cluster-root` and none for `shop`:

```json
{"argocd": {"applications": [
  {"name": "cluster-root", "health": "Degraded", "sync": "Synced", "revision": "9b2c4e7a1f3d5c8e0a6b4d2f9e7c5a3b1d8f6e4c",
   "operation": {"phase": "Succeeded", "message": null}},
  {"name": "repository-credentials", "health": "Healthy", "sync": "OutOfSync", "revision": "4e1d7a0c3b6f9e2d5a8c1b4e7f0a3d6c9b2e5f8a",
   "operation": {"phase": "Running", "message": "waiting for completion of hook batch/Job/component-shop-handover"}},
  {"name": "shop", "health": "Degraded", "sync": "OutOfSync", "revision": null, "operation": null}
]}}
```

### How the report shows each object's health and each container's state

A failed deploy needs the object that failed and the reason, which an
Application's own health cannot give. So each object an Application applied
carries Argo CD's `health` of it. An object with any health but `Healthy` also
carries Argo CD's `message`, cut to 256 characters. A Healthy CronJob carries
one too while Argo CD holds one for it, such as
`The last scheduled run did not succeed`. A kind Argo CD runs no health check
for, such as a ServiceAccount, reads `"health": null`.

Argo CD 3 keeps an object's health on its Application only while
`controller.resource.health.persist` is `"true"` in `argocd-cmd-params-cm`.
Otherwise it keeps the health only in its resource tree, which the report
does not read. talos-cluster-kit sets the value in
`components/render/argocd-values.yaml`, which adds one health entry per
object to each Application's status, about 30 bytes for a Healthy object. An
Application that reads `"resourceHealthSource": "appTree"`, as on a cluster
still running an earlier release, gives its objects no `health` member at
all. A reader then sees that the report could not read the health, rather
than reading `null` as no health check.

Each pod lists its init and app containers under `containers`, each with its
`state` and the `reason` Kubernetes gives. A waiting container also carries
its `message`, cut to 256 characters. A terminated container carries its
reason alone, since its message is whatever the app wrote to its termination
log. One Application and one pod read like this, with the Application's list
joined back beside its digest as a reader of the reports gets it:

```json
{
  "argocd": {"applications": [{"name": "cluster-root", "health": "Degraded", "sync": "Synced", "revision": "9b2c4e7a1f3d5c8e0a6b4d2f9e7c5a3b1d8f6e4c", "resources": [
    {"group": "external-secrets.io", "kind": "ExternalSecret", "namespace": "app-shop", "name": "shop-db", "sync": "Synced",
      "health": "Degraded", "message": "could not get secret data from provider: ..."},
    {"group": "", "kind": "ServiceAccount", "namespace": "app-shop", "name": "shop-runtime", "sync": "Synced", "health": null}
  ]}]},
  "pods": [{"namespace": "app-pg", "name": "shared-1", "node": "poc-talos4-cp2", "phase": "Pending", "containers": [
    {"name": "bootstrap-controller", "state": "terminated", "reason": "Completed"},
    {"name": "postgres", "state": "waiting", "reason": "ImagePullBackOff", "message": "Back-off pulling image ..."}
  ]}]
}
```

`applied` and `container` in `report/scripts/report.sh` build these entries.
The report's ClusterRole grants no new right for them, since both come from the
Application and pod reads the report already makes.

### How the report shows which pods each node's mesh holds

ztunnel is Istio's proxy on each node. It carries the traffic of each pod that
`istio-cni`, the mesh's agent on the node, hands it. After a node reboots, a pod
can run again while ztunnel no longer carries it. The `nodeMesh` member names
such a pod for each node, read from the lines ztunnel writes to its log.

Each entry of `nodeMesh` has the node's name as `node`, its `ztunnel` and its
`logs`, in the order of the `nodes` member.

`ztunnel` is `null` on a node with no ztunnel pod. Otherwise it names the
node's ztunnel pod as `pod`, a running one before any other and then the
newest. It also holds three readings from that pod's current run:

- `holds` lists each pod, by `namespace` and `name`, that the log says ztunnel
  received and still keeps. A pod leaves the list when the log says it was
  deleted, or that its proxy failed to start with no retry since. It also
  leaves when `istio-cni` connects again and sends a list of the node's pods
  that leaves it out.
- `notHeld` lists each running pod on the node, off the host network, that
  `holds` does not name, with its `meshRedirection` from the `pods` member. A
  pod the mesh lost reads `"enabled"` there. A pod the mesh never carries, such
  as CoreDNS or ztunnel itself, reads `null`.
- `holdsFromRunStart` is true when the log still holds the line ztunnel writes
  as it starts. It is false once the kubelet has rotated that line away. `holds`
  can then miss a pod ztunnel received earlier, so `notHeld` can name a pod
  ztunnel does carry.

All three readings are `null` when the ztunnel's log could not be read.

`logs` holds one entry for each container of each pod of the DaemonSets
`istio-system/istio-cni-node` and `istio-system/ztunnel` on the node. A
container that has restarted has a second entry, for its previous run. Each
entry has its `pod`, its `container`, and its `run`, which reads `current` or
`previous`. It then holds either `lines`, with `linesLeftOut` counting the
older lines it left out, or an `error` with the read's `exitStatus` and its
`message` cut to 256 characters. The `exitStatus` is `null` when the report ran
out of time for the reads.

An entry keeps at most the newest 256 KiB of its lines. When the body would
still reach the platform's 256 KiB limit, the report cuts log lines before
anything else. It measures the body with every entry's lines taken out, and
shares the room left below the limit among the entries. An entry whose lines
fit in an equal share keeps them all, and the room it does not use goes to the
entries after it. Each other entry keeps the newest lines its share holds, and
its `linesLeftOut` counts the lines it lost.

`read_mesh_logs`, `mesh_log`, `mesh_holds` and `node_mesh` in
`report/scripts/report.sh` build the member. A Role in `istio-system`,
`mitstack-node-report-mesh-logs`, lets the report read these logs with `get` on
`pods/log` alone, through `kubectl get --raw`.

### How the report carries the reason a kit Job failed

The node report, the CronJob that posts each cluster's state to the platform
every five minutes, lists every pod in the cluster under `pods`, as [What the
node report carries](#what-the-node-report-carries) says. This section explains
how that list also says why a Job that talos-cluster-kit runs failed. A Job is
the Kubernetes object that runs a pod until its containers end, and a CronJob
starts a Job on a schedule.

talos-cluster-kit runs several Jobs. The best known is a component's handover. A
component is one part the kit installs, such as Traefik or Kyverno. Talos
installs each component first. Argo CD then takes the component's objects over,
and from then on it keeps them as the cluster's repository describes them. The
handover Job checks that Argo CD now manages every object of that component, and
it fails when Argo CD has not taken an object over in time.

A Job such as this says why it failed only in its log, its own output. No route
of the mitstack API reads a pod's log, so on its own the reason stays on the
cluster. The kit therefore makes Kubernetes copy the end of the log into the
failed pod's status, which the report already reads. The first report after a
failure carries the reason, and so does each later report while that failed pod
remains.

Every container of each Job and CronJob talos-cluster-kit writes runs with
`terminationMessagePolicy: FallbackToLogsOnError`. A container may write its own
message to a file, `/dev/termination-log` unless it names another. Under this
policy, when a container exits with an error and leaves that file empty,
Kubernetes keeps the end of its log as its message instead, at most 80 lines or
2,048 bytes.

Every Job the kit writes also carries the label `mitstack.dev/rendered-by:
talos-cluster-kit`, and the report carries a message only from a Job with that
label. A CronJob sets the label in its Job template, so each Job it starts
carries it.

The report already reads every Deployment, StatefulSet, DaemonSet, Job and
CronJob in one request, which this README calls its workload read. Among those
Jobs it keeps the ones with the label. For each it takes the newest pod the Job
owns whose phase is `Failed`: the one created last, and of two created in the
same second, the one whose name sorts last. Each container of that pod then
reads one of three ways:

- A container that exited with a code other than 0 carries `message`, the last
  256 bytes of what Kubernetes kept. The cut never splits a character, and it
  keeps the end because a kit script prints why it gave up last.
- A container that exited with a code other than 0 and has no message, as when
  it was killed before it printed anything, carries `"message": null`.
- Any other container has no `message` key: one that exited 0, one of an older
  failed pod of the same Job, and one of a Job without the label, such as an
  app's.

If the workload read fails, no container has a `message` key. The handover pod
below printed two lines, 340 bytes in all: that it would wait up to 120 seconds,
and then its refusal. The cut kept the last 256 bytes, so the message starts
inside the word `handover`:

```json
{"namespace": "argocd", "name": "component-traefik-handover-9xw7d", "node": "poc-talos4-cp2", "phase": "Failed", "containers": [
  {"name": "handover", "state": "terminated", "reason": "Error",
    "message": "andover: Argo CD has not applied CustomResourceDefinition ingressroutes.traefik.io, CustomResourceDefinition middlewares.traefik.io, CustomResourceDefinition serverstransports.traefik.io within 120s, so giving up talos's fields could take every field away"}
]}
```

Here `node` is the node the pod ran on, `phase` is the pod's phase, and each
container's `state` and `reason` are the ones Kubernetes gives, as
[the section on container state](#how-the-report-shows-each-objects-health-and-each-containers-state)
describes. `Error` is the reason Kubernetes gives when a container exits with a
code other than 0 and no more particular reason, such as `OOMKilled`, applies.

None of the nine checks reads `pods`, so a message changes no verdict. It is
there for a person reading the report.

The platform refuses a report whose body is over 256 KiB, which is 262,144
bytes. A kit Job's pod runs one container, or two for the security scan, which
runs kube-bench and then kubescape. Forty failed kit Jobs whose messages each
fill the cut with plain text add about 11 KB: 40 messages of 256 bytes, each
with its `"message"` key. When a body would reach the limit, the report leaves
out the mesh's oldest log lines first, then the start and mesh redirection of
each pod outside the watched DaemonSets, and last curl's message in each
Traefik answer. The kit Jobs' messages stay whole. Applications' applied
objects never count against the limit, since they travel apart from the
report.

The kit's scripts print what they refuse and why, and write a key or a token
only to a file. No test checks that a message holds no secret. kube-bench and
kubescape are not the kit's own code, so what they print when they fail is
theirs.

The label is a convention, and nothing on a cluster refuses it. An app runs in
its own namespace, and it could set the label on a Job of its own. Nothing stops
this, and the report would then carry the end of that Job's log to mitstack.
That output is the app's own. A message never carries another app's output,
since it comes only from a pod the labelled Job owns, in that Job's namespace.

One Job talos-cluster-kit installs keeps the default policy. The Argo CD chart
writes the Job `argocd-redis-secret-init` itself and has no setting for the
policy, and it sets no kit label on it, so the report gives that Job no message.
That Job runs under `restartPolicy: OnFailure`, so Kubernetes restarts its
failed container in place. Its pod still shows each container's state and
reason, as every pod does.

Four functions in `report/scripts/report.sh` build the messages:

- `kit_jobs` names each Job of the workload read that carries the label.
- `newest_failed` picks, for each of those Jobs, the newest failed pod the Job
  owns.
- `failed_message` gives each container of that pod that exited with a code
  other than 0 its `message`.
- `last_256_bytes` cuts a message to its last 256 bytes without splitting a
  character.

`TestPlane_EveryJobAndCronJobTheKitWritesLabelsItsJobsAsTheKitsAndRunsEachContainerWithFallbackToLogsOnError`
in `controlplane/release_test.go` renders every Job and CronJob the kit writes,
and fails one without the policy or the label. It skips a Job an upstream chart
writes, which carries a `helm.sh/chart` label.
`TestReport_CarriesEachFailedContainersMessageCutTo256BytesFromTheNewestFailedPodOfEachJobTheKitRendersAndNoneOfAnAppsJob`
in `report/report_test.go` checks each of the three ways a container reads.

### How the report carries why a runner pod's container failed

A runner pod is the pod that runs one GitHub Actions job on a cluster with
runner services, as [docs/runner-services.md](docs/runner-services.md)
describes. Its `dind` container runs the Docker daemon the job builds with,
and its `runner` container runs the job's steps. When the daemon cannot start,
the pod never takes its job, and the reason sits only in the daemon's log.

The report therefore gives each container of a runner pod that exited with a
code other than 0 a `lastFailure` member. It reads the exit from the
container's current run when that run ended, and otherwise from its previous
run, so a container whose current run ended with 0 carries none. The `dind`
container is an init container that keeps running beside the job, a sidecar,
so it restarts in place after each failure and its failure usually sits in its
previous run. A container that failed once
and now runs again therefore still carries that failure.

| Member of `lastFailure` | What it holds |
|---|---|
| `exitCode` | The code the container exited with |
| `reason` | The reason Kubernetes gives, such as `Error` or `OOMKilled`, or `null` |
| `finishedAt` | When that run ended, or `null` |
| `message` | For an init container alone, the last 256 bytes of the message Kubernetes kept, cut by `last_256_bytes`, or `null` when it kept none |

An init container, `dind` among them, is one the kit writes, so its message
comes from the kit's command or the Docker daemon. The `runner` container
prints whatever the job's steps print, so the report leaves its message out,
as it leaves out an app's. The daemon's log can still name what a job asked of
it, such as an image. No test checks that a daemon's message holds no secret.

With the runner inputs' switch `IsolateJobs` on, the `dind` container runs
with `terminationMessagePolicy: FallbackToLogsOnError`. Kubernetes then keeps
the tail of the daemon's log as its message. With the switch off, the
privileged daemon keeps the default policy, so its `message` reads `null`.

A pod counts as a runner pod when its controller is an `EphemeralRunner`, the
object ARC, GitHub's Actions Runner Controller, makes for each job, and its
namespace is the one the report's `RUNNERS_NAMESPACE` names. An app may run
ARC in a namespace of its own, and its pods carry no `lastFailure`. A running
container that never failed, and every container of any other pod, carries
none either. The daemon below, from the test's data, failed and waits to
restart, and `...` marks where this example shortens its message:

```json
{"name": "dind", "state": "waiting", "reason": "CrashLoopBackOff",
  "message": "back-off 40s restarting failed container=dind pod=mitstack-ci-runner-57tns",
  "lastFailure": {"exitCode": 1, "reason": "Error", "finishedAt": "2026-11-30T22:24:19Z",
    "message": "... failed to start daemon: Error initializing network controller: ..."}}
```

`failed_exit`, `job_container_failure`, `kit_container_failure` and
`runs_a_job` in `report/scripts/report.sh` build the member.
`TestReport_CarriesTheExitCodeReasonAndTimeOfEachFailedContainerOfARunnerPodInTheRunnersNamespaceNowOrOnItsLastRunWithTheKitContainersMessageAndNoneOfTheJobsOwn`
in `report/report_test.go` checks each case.

### How the report shows whether a password signs in to Argo CD

Argo CD's chart turns on a local `admin` account that signs in with a
password. Nothing on a cluster signs in as that account, so talos-cluster-kit
turns it off. `components/render/argocd-values.yaml` sets
`configs.cm.admin.enabled` to false, which the chart writes into `argocd-cm`,
the ConfigMap that holds Argo CD's settings, as `admin.enabled: "false"`.
Argo CD v3.5.5 generates the account's first password only while the account
is on, so a new cluster holds no admin password.

The same file sets `dex.enabled` to false, which leaves out Dex, the part that
lets a person sign in through another provider, and it sets no other account. So
nobody signs in to Argo CD. It also sets `createClusterRoles` to false, so
`argocd-server`, which serves Argo CD's web screen and API, holds no right over
the whole cluster, and neither shows a live object.

The node report shows the result on every run. Argo CD's settings route answers a
caller with no session, and its answer holds `userLoginsDisabled`, which reads
`true` while no enabled account may log in. The report keeps that one boolean
on the settings entry of the `routes` list in its `argocd` member, as in this
entry from a cluster whose local login is off:

```json
{"path": "/api/v1/settings", "status": 200, "bytes": 1432, "userLoginsDisabled": true}
```

The entry's `userLoginsDisabled` reads `null` when the route answers another
status than 200, when its answer is empty or not JSON, or when the answer
holds no boolean under that name. Argo CD v3.5.5 leaves the field out of an
answer where it would read `false`, so a cluster whose local login is on reads
`null`. The entry holds no `userLoginsDisabled` at all when Argo CD does not
answer the route, and it then carries an `error`. A reader takes only `true`
as proof that no password signs in.

The userinfo route's entry carries `loggedIn` the same way: the boolean its
answer holds, which says whether Argo CD took the caller for signed in, or
`null`.

`argocd_route` in `report/scripts/report.sh` builds each entry. It keeps the
status, the size and the one boolean, so no other text of either answer
leaves the cluster.

### How the report tries each admission rule

The `mitstack-admission-probe` namespace enforces Pod Security `restricted`
and holds the six fixtures in `report/admission/`, each breaking one
rule and no other. Five are Deployments, which Pod Security only warns about,
so the Kyverno rule they break is what refuses them. The sixth,
`pod-security-restricted`, is a Pod whose container leaves out
`allowPrivilegeEscalation: false`, a setting `restricted` asks for. It breaks no
Kyverno rule, so Pod Security's own message is what refuses it.

The report tries no other rule. `mitstack-require-mesh`,
`mitstack-disallow-privileged-pods` and `mitstack-pod-security-labels` are among
those with no fixture. The tests in `apiserver_podsecurity_test.go` hold the
last two against a real API server.

The `admission-fixtures` ConfigMap holds each fixture as one line of JSON.
The gateways mirror every image an inline manifest names on a line of its
own, and a fixture's images exist only to be refused.

The report asks the API server for a server-side dry run of each fixture.
It may only read the fixtures and create pods and Deployments in that
namespace. A ValidatingAdmissionPolicy there refuses every request that is not
a dry run, so nothing the report sends is ever kept.

The platform requires a refusal naming its rule for each of the six. A
Talos cluster runs the five Kyverno rules the Deployment fixtures break:
`mitstack-require-app-label`, `mitstack-disallow-host-path`,
`mitstack-require-resource-limits`, `mitstack-restrict-image-registries` and
`mitstack-require-image-digest`. The digest fixture names its image by a tag
in `ghcr.io/mitstack-eu/`, so the registry rule admits it and the digest rule
alone refuses it.

The signature policy has no fixture. A fixture would need a digest that a
listed repository holds and nobody signed, and the kit knows of none for a
list a block passes. A digest the repository does not hold ends Kyverno's
check in an error, which does not carry the policy's message.

### How the security scan runs

The `mitstack-security-scan` CronJob runs once a day in `kube-system`, on a
control-plane node, from the tools image. kube-bench runs the `cis-1.10`
benchmark, the one Sidero documents for Talos, since kube-bench's version
mapping picks none for Talos. It reads each component's flags from the
component's command line, which the scan's first step writes from Talos's
process list. It also reads `/etc/kubernetes`, `/var/lib/kubelet`, `/var/lib/etcd`
and the two directories that hold the scheduler's and the controller
manager's kubeconfigs, all read-only. kubescape scans the NSA framework with
an empty exception list and no host sensor, under an identity that may read
the cluster's objects but no Secret.

kube-bench reads the files of the node it runs on, so the scan runs on a
control-plane node, the only kind that holds the API server, the controller
manager, the scheduler and etcd. Each run reads one control-plane node, the
one the scheduler picks, and no run reads a worker's kubelet.

The etcd directory is mounted with no type check. Talos's kubelet service
starts the kubelet in a container of its own, whose mount list holds
`/etc/kubernetes` and `/var/lib/kubelet` and no `/var/lib/etcd`. The kubelet
checks a host path's type against its own files, so a pod that asks for a
check on the etcd directory waits on "does not exist" and never starts.
Kubernetes makes no check on a host path with no type. Talos runs the
container runtime on the node itself, which is where the mount is made, so
kube-bench is expected to read the mode and owner Talos gave the directory.
No test in this repository runs on a Talos node, so a cluster's own scan is
what shows the mount.

Talos writes the scheduler's kubeconfig into
`/system/secrets/kubernetes/kube-scheduler` and the controller manager's into
`/system/secrets/kubernetes/kube-controller-manager`, each file with mode 400.
kube-bench looks for each kubeconfig there among other paths, and checks 1.1.15
and 1.1.17 read its mode. The kubelet's container holds no `/system` either,
so both directories are mounted with no type check. The scan mounts each
directory rather than the kubeconfig in it. The container runtime makes a
directory at a host path that does not exist. A scan that mounted a
kubeconfig before Talos wrote it would leave a directory where the file
belongs, and Talos could then not write that node's control-plane secrets.
The controller manager's directory also holds its signing keys, each with mode
400 for the controller manager's user, so the scan's root, holding no
capability, can read none of them.

The scan's pod shares no process table with the node, so kube-bench cannot
see the control plane's processes. Its first step, the reader, runs
`process-list`, which asks the node's Talos API for its process list with
`MachineService/Processes`. It writes the command line of the API server, the
controller manager, the scheduler, etcd and the kubelet into one file each.
kube-bench's step then copies its config and rewrites each of the 66
`cis-1.10` audits that reads a process, so the audit reads that component's
file in place of `ps -ef` or `ps -fC`. Check 4.3.1 reads kube-proxy, which
the kit turns off, so it still finds no process and fails.

The reader runs as user 65532 under the Talos identity
`mitstack-security-scan-processes`, which holds `os:reader` alone. Talos
gives that role the process list, and the identity's Secret holds no other
right. Talos lets a pod hold such an identity only in a namespace its machine
configuration names, so the kit names `kube-system` beside `mitstack-node`.
The kit writes that part of the configuration in `talosAPIAccessDocument`, in
`nodeconfig/documents.go`, and Talos takes one list of roles for every
namespace it names. So a Talos ServiceAccount in `kube-system` may hold any
role in `TalosAPIRoles`, `os:admin` among them. Holding such a role takes two
rights. The first is creating a Talos ServiceAccount, which among the roles
the kit installs only Argo CD's application controller has, since it may
create any object in the cluster. The second is running a pod in
`kube-system`, and anyone with that right can already run a privileged pod
there, since Talos's pod security and every Kyverno pod policy leave
`kube-system` out. So naming `kube-system` gives no one a right they lacked.

When the node runs no process of one of those five components, the reader
writes nothing and names each missing one. kube-bench then does not run,
since it would judge a default in place of each flag it could not read. Its
summary keeps the reader's error, and the Job runs again.

Four more things let kube-bench read a Talos node truthfully.

| What the scan does | Why |
|---|---|
| It names no variable that starts with `KUBE_BENCH_` | kube-bench reads its own settings under that prefix. It takes `KUBE_BENCH_VERSION` for its `--version` flag and refuses that flag beside `--benchmark` |
| `tools/kube-bench-talos.yaml` makes every control-plane component optional | kube-bench looks for each component's process before it runs a check, and refuses to run when a component it needs is missing. An optional component it cannot find no longer stops the run, and takes its own name as its program's name. No rewritten audit reads a program's name, so that fallback changes no verdict |
| `tools/kube-bench-talos.yaml` stands where kube-bench reads the settings that override its config for `cis-1.10`, and names `/var/lib/etcd` as etcd's data directory | Talos gives that directory mode 700 and etcd's own user. kube-bench's default looks up a path inside it, which the scan's root may not do with every capability dropped, and kube-bench then stops |
| The tools image names uid and gid 60 `etcd` | Talos runs etcd as uid and gid 60 and gives it the etcd directory. Check 1.1.12 reads that directory's owner by name and wants `etcd:etcd`, which `stat` prints only when the image's own user list names the uid |

The reader and the two tools run as three steps of one pod, so no step holds
more than one of the Talos identity, the host's files and the API token. The
reader runs first and leaves the command lines in a shared scratch directory.
kube-bench runs next, as root with those five directories and no token, and
leaves its summary in another. kubescape runs last as a non-root user, with the
token and no host file, and then patches both summaries.

The scan patches each summary into the `mitstack-security-scans` ConfigMap,
which its Role lets it read and patch by name, and which the report may only
read. Each failed list is cut to fit 16 KiB while the totals stay whole, so the
platform sees when a list was cut. A tool that fails is kept as its summary's
`error`, and the Job runs again. `tools/scan.env` pins kube-bench, kubescape
and the NSA framework by SHA-256.

A scan that never succeeds leaves no summary, so the report says why itself.
`runner.job` is the CronJob's newest Job with its active, succeeded and failed
counts and its conditions, and `runner.events` holds the newest 20 events of
that Job and of the pods it created, newest first. A Job that cannot create
its pod, for example because an admission webhook refuses it, shows the refusal in an event and
nowhere else. The report's Role in `kube-system` lets it list that
namespace's events and no other namespace's, and it keeps only those of the
Job. When the Job or event read fails, that member holds `{exitStatus, stderr}`
and `runner.output` still says when the CronJob last started a scan.

### What happens when a read fails

Each read runs under `REPORT_READ_SECONDS`, 21 seconds by default. Most reads
that fail stay inline in a full report, as `{exitStatus, stderr}` in the member
that read fills, so one store that does not answer hides nothing else. A route
or OpenBao read that fails is kept in its own entry the same way, and a gateway
or egress read that fails reads `passed: false` with its reason. An object
type whose read fails is left out of `subscriptionResourceKinds`.

A cluster without the Barman Cloud plugin stays a full report. Its
`cloudNativePGPlugins` is an empty list, and its `cloudNativePGObjectStores`
holds the failed read, since its API server knows no ObjectStore. That is the
convention for a kind a cluster does not serve: `cloudNativePG` holds its read's
failure on a cluster without the CloudNativePG operator in the same way, and
`TestReport_NamesAFailedVolumeCloudNativePGStorageOrServiceReadInlineWithItsExitStatusAsANumberInAFullReport`
in `report/report_test.go` pins both.

Every report needs four reads: the nodes, the Applications, the key set and
the etcd members. When one of those, the body build or the proof script fails
or times out, the script posts a report holding only an `error` that names it,
and exits non-zero.

A post of the report that meets no answer, or a 408, 429, 500, 502, 503 or 504, is made again every 5
seconds while the time the reads left of the run's 264-second budget lasts,
starting none that could end past it. When the last attempt
fails too, the run exits non-zero naming its status, and Kubernetes deletes
the run's Job and pod a day later. A post of
[the applied objects](#how-each-applications-applied-objects-reach-the-platform)
that meets no answer or one of those statuses is tried three times at most, a
second apart. Those tries keep back the time the TTL step below needs from
what is left of the 264 seconds.

Once its report is posted, a run gives the one-day TTL to each finished Job
of its own CronJob that has none. A failed run left by an older kit release
therefore goes a day after it finished, as a new run does. The run finds those
Jobs in the workload read it has already made, so a run with no Job to change
makes no extra call. Otherwise it makes two calls of 5 seconds each, and starts
them only while both, each with its kill grace, fit what is left of the 264
seconds. When they do not fit, it leaves the Jobs to a later run.

The first call asks the API server, through `kubectl auth can-i`, whether the
run may patch Jobs in `mitstack-node`. Every account may ask this. On a no, the
run prints one line saying those Jobs wait for a later run, and ends as its own
work ended. On a yes, the second call patches them. A failed or unanswered
question, a refused or unanswered patch, or a failed workload read ends the run
non-zero with a line naming it, after the report has gone out.

RBAC cannot tell one CronJob's Jobs from another's, so the right to that patch
comes with its own limit, in the served manifest
`mitstack-report-finished-jobs`. Its ValidatingAdmissionPolicy
`mitstack-report-finished-job-ttl`, bound to `mitstack-node`, lets the
report's account change a Job only from no TTL to 86,400 seconds, only on a Job
whose controlling owner is the report's CronJob, and with every other field,
label and annotation left as it was. A patch the policy cannot judge is
refused. The policy and its binding come first in the file, which Talos
applies in order, and sync a wave earlier in Argo CD. The Role
`mitstack-node-report-finished-jobs` after them grants `get` and `patch` on
Jobs there. kubectl reads a Job before it patches it, and the report already
lists every Job.

An API server looks for new policies once a second and enforces one from then
on. Argo CD waits 2 seconds after the policy's wave, which covers that in
normal running. Talos applies the file once, at install, and does not wait. The
account can then hold the right before the policy limits it, for about a second
in normal running and longer on an overloaded API server.

While that manifest is missing or not yet synced, the question answers no.
Each run that finds an older release's Job without a TTL then prints that one
line, those Jobs' failed pods stay, and Argo CD shows the component missing. A
yes means the policy is already stored, since it comes first.

When the body would pass the platform's 256 KiB after the mesh's lines are
cut, only the pods of the DaemonSets `traefik/traefik`,
`istio-system/istio-cni-node` and `istio-system/ztunnel` keep `startedAt` and
`meshRedirection`. Every other pod then leaves both keys out instead of giving
them as `null`, so a reader can tell a value left out for size from a missing
annotation. No reader of the report needs either key of another pod.

When the body is past the limit even then, each answer in `ingressAnswers`
that curl gave keeps its `exitStatus` and leaves its `message` out. The exit
status still names the kind of failure, such as 28 for a timeout, and a reason
the report gives itself stays whole. No step drops an entry from `storage`,
`services`, `pods`, `images` or `ingressAnswers`, since a partial list would
read as a whole one. A body still past the limit after every step is refused
by the platform, and the run exits non-zero.
In the report's tests, 1,000 pods naming 300 distinct images make a body of
236,287 bytes once each pod outside the three DaemonSets leaves out
`startedAt` and `meshRedirection`, and 750 Traefik entries whose calls all
failed fit once their messages are left out.

### How each Application's applied objects reach the platform

An Application's applied objects are the Kubernetes objects Argo CD created
for it, which Argo CD lists in the Application's `status.resources`.

The kit renders two addresses into the report's CronJob. `REPORT_URL` is where
the report itself is posted. `LISTS_URL` is the platform's lists route,
`/v1/cluster-report-lists`, where the lists are posted when they travel apart.

The kit and the platform release apart, so each run first asks the platform
whether it takes lists apart. Beside its other reads, the report posts
`{"lists":[]}`, a post of no list, to `LISTS_URL` under the report token. A
platform with the lists route answers that post with a 200 whose `stored` and
`refused` are empty arrays. Any other answer means the run treats the platform
as one without the route. Such answers include the 404 of an older platform,
an error, or no answer within 5 seconds. The run then logs
`report: the platform answers a post of no list with HTTP <status>, so the report carries each list inline as far as the platform's limit allows`,
where `<status>` is `000` when no answer came. A second line,
`report: the post of no list ended with curl exit status <n>`, gives curl's
exit status. It goes on with up to 256 bytes of what curl wrote as an error,
and on a 200 with the first 256 bytes of the platform's answer. When the run
cannot even write the post's headers, it logs
`report: the run could not post no list to the platform, so the report carries each list inline as far as the platform's limit allows`
instead of both.

On a platform without the route, each Application keeps its list in
`resources`, as the release before this one sent it. When that body would
still pass 256 KiB once the mesh's lines and the pods' keys are cut, the report
leaves out one Application's list at a time, whole, until the body fits. It
takes each component's list first, the largest first. A component's
Application is one whose name starts with `ARGOCD_COMPONENT_PREFIX`, the prefix
the kit renders from `rollout.ApplicationPrefix`. Only then does it take any
other list, again the largest first. An app's own Application therefore keeps
its list longest. Each Application still carries its name, health, sync and
revision. The run reads any success such a platform answers the report with,
such as a 204, a 202 or a 200 with any body, as wanting no list. It therefore
posts no list and passes, as the release before did on any success. The
platform receives the same lists the release before would have sent it. A
workstation or scratch platform built before the route existed is such a
platform.

On a platform with the route, each Application's list travels apart from the
report, so it never counts against the report's 256 KiB. The report names the
list by `resourcesDigest`,
`sha256:` and the hex SHA-256 of the list's exact bytes, and measures the body
with that digest in the list's place. The platform answers the report with a
204 when it holds every list the report names. Otherwise it answers a 200
whose `listsWanted` names the digests it does not yet hold, as in this answer:

```json
{"listsWanted": ["sha256:62dcee5ef135fa2701256bdd6f11dc17c992a25260a42fd34d344089a8781e98"]}
```

A 200 whose body is empty, or is a JSON object with no `listsWanted` key,
wants no list, like a 204.

The report sends only a list it names itself. It refuses any wanted entry
that is not `sha256:` and 64 lowercase hex characters, or that names no list
of this report, so the answer cannot point the run at any other file.

The report then posts those lists to `LISTS_URL`. The report token is the secret the enrolment Job in
`controlplane/manifests/cluster-tokens.yaml` takes from the platform, and the
report itself is posted under it. Each list post carries the same token in its
`Authorization: Bearer` header. A post
holds at most 1 MiB, so when the wanted lists together pass 1 MiB the report
splits them across several posts. A list two Applications share goes once.
The platform answers each post with a 200 naming every list it was sent,
either under `stored` or under `refused` with its reason, as in this answer:

```json
{
  "stored": ["sha256:e7d0b570618d6e7a64829b4b258c59384f9f2be2d218685b08415dd5652dc3f7"],
  "refused": [{"digest": "sha256:62dcee5ef135fa2701256bdd6f11dc17c992a25260a42fd34d344089a8781e98", "reason": "list over 256 KiB"}]
}
```

When the platform stores every list it wanted, the run logs
`report: the platform stored each list it wanted`.

When a caller reads the reports, the platform joins each list it stores back
beside its digest. The kit's release read-back, and a block operator that
reads the reports through block-kit to check that a change has settled,
therefore both read every list whole.

One list may take at most 256 KiB, the same limit as one report, which the
log line below states in bytes as 262,144. The report names no digest for a
list past it and logs
`report: the applied objects of <name> take <n> bytes, past the 262144 the platform takes in one list, so the report names none`,
where `<name>` is the Application and `<n>` the list's size in bytes. That
Application still carries its name, health, sync and revision.

When a list the platform wanted is not stored, the run logs why with one of
the lines in this table. Each line begins `report: `, left out here.

| Line | When the run logs it |
|---|---|
| `the platform wants the list <digest>, which this report does not name` | The answer to the report wants an entry that is no digest of a list this report holds. The run sends nothing for it |
| `could not size the list <digest>` | The run cannot measure a list it holds. It still sends every other list the platform wanted |
| `could not write the post of the lists the platform wants` | The run cannot write a post's body into its work folder |
| `could not write the headers of the post of the lists the platform wants` | The run cannot write a post's token header into its work folder |
| `too little of the run's budget is left to send the lists the platform wants, so the next report sends them` | Slow posts of the report or of earlier lists have spent the run's budget, so a list post no longer fits beside the TTL step's share |
| `the platform did not take the lists: HTTP <status>` | The platform answers a post with anything but a 200, and the line ends with the first 512 bytes of its answer when it gave one |
| `the platform refused the list <digest>: <reason>` | The platform names the list under `refused` |
| `the platform's answer to the report does not name the lists it wants as JSON` | On a platform with the lists route, the answer to the report is a success other than 200 and 204, a 200 whose body is neither empty nor a JSON object, or a 200 whose `listsWanted` is not an array |
| `the platform's answer to the lists does not name what it stored and refused as JSON arrays` | The answer to a post lacks the `stored` or the `refused` array |
| `the platform's answer to the lists neither stores nor refuses the list <digest>` | The answer to a post leaves a list it was sent unnamed |

The run still gives its finished Jobs the one-day TTL while its budget allows,
and then exits non-zero. The next report names the list again, and the
platform wants it again.

### How a report is signed

The proof script is block-kit's `token-request.sh`, which the block passes in
`REPORT_PROOF_SCRIPT`. Once the body is final, the report runs it with the
body file, and it asks the API server for a token minted for the body's
SHA-256. The post carries that token as `Mitstack-Report-Proof`, so the
platform can tell the body came from this cluster unchanged. A report holding
only an `error` goes unsigned. The report's service account holds no right on
Secrets.

## How a cluster ships its events, metrics and app logs

This section is for a block author whose cluster requires an OTLP backend, such
as Scaleway Cockpit, and for an engineer who changes the telemetry Collector.
OTLP is OpenTelemetry's protocol for sending logs, metrics and traces. A trace
follows one request through the services it touches, and is made of spans, one
for each step, such as a single HTTP call or database query. The section says
what the Collector reads, including the Argo CD and OpenBao metrics it
scrapes and what the apps on the cluster push to it, how it tags and masks
each record, and how its push token stays fresh. It ends with the dashboards
and alert rules the kit keeps for such a backend.

### What the block hands the kit

The block sets `Plane.Telemetry` to a `components.TelemetryExport` filled from
the outputs of the resource it requires:

```go
plane.Telemetry = components.TelemetryExport{
	Resource:        "scaleway.cockpit", // the required resource's type, whose push token the lease job leases
	MetricsEndpoint: "https://0f1e2d3c.metrics.cockpit.fr-par.scw.cloud/otlp/v1/metrics",
	LogsEndpoint:    "https://0f1e2d3c.logs.cockpit.fr-par.scw.cloud/otlp/v1/logs",
	TracesEndpoint:  "https://0f1e2d3c.traces.cockpit.fr-par.scw.cloud/otlp/v1/traces", // optional
	TokenHeader:     "X-TOKEN", // the header that carries the bare push token
}
```

`TracesEndpoint` is optional. A block that sets it has the node copy send the
spans its pods push, as
[How an app on the cluster pushes its own telemetry](#how-an-app-on-the-cluster-pushes-its-own-telemetry)
describes. `operator/robotcluster` fills it from the bound Cockpit's
`otlpTracesEndpoint` output and leaves it empty when the Cockpit outputs none.

`Plane.Release` then carries the Collector, and the build renders the lease
job, the CronJob that leases the Collector's push token as
[How the push token stays fresh](#how-the-push-token-stays-fresh) describes,
and its empty Secret into the cluster tokens. `Set.TelemetryCollector`
refuses an export whose metrics or logs endpoint, or whose traces endpoint
when it sets one, is not an https address with a host, whose header is no
header name, or that names no resource. A plane that leaves
`Telemetry` at zero runs no Collector, no lease job and no Secret, because a
Collector with no exporter cannot start.

### What the Collector reads

The Collector runs from the OpenTelemetry Collector contrib image the kit pins
by digest, which every gateway mirrors, in two copies:

| Copy | How it runs | What it reads |
|---|---|---|
| `mitstack-telemetry-node` | A DaemonSet on every node, the control plane included | Each container's log under `/var/log/pods`, except the Collector's own. The lines of each Talos service, such as etcd, machined, the kubelet, apid, containerd and trustd, and the kernel's, from the files Talos keeps in `/var/log`. The node, pod, container and volume metrics of its node's kubelet, and what [the pods on its node push](#how-an-app-on-the-cluster-pushes-its-own-telemetry) |
| `mitstack-telemetry-cluster` | A DaemonSet on every node, the control plane included. It runs in the namespace `mitstack-telemetry`, and the node copy in `kube-system` | What it [scrapes from the pods of Argo CD, OpenBao, the egress guard and the databases on its node](#what-the-cluster-copy-scrapes). One instance at a time also reads the API server's events and the cluster's metrics, among them each node's `Ready` condition |

Neither copy joins the node's own network, since a pod there would reach what
listens on the node's loopback, and the kit's settings scan refuses such a pod.

Talos writes each service's lines to `/var/log/<service>.log` and the kernel's
to `/var/log/kernel.log`, on every node and with no setting that says so. It
brings each file up to date every 15 seconds, and sooner when 4 KiB is waiting,
which can end in the middle of a line. At 5 MiB it renames the file to end in
`.log.1`, over the one it renamed before, and starts the next. The node
copy mounts `/var/log` read-only and follows these files through the receiver
`file_log/talos` in `components/telemetry/collector.yaml`. What it makes of a
line:

- **Body and fields:** etcd and the kubelet write JSON, and
  `controller-runtime` ends a line of text in it. The copy decodes that JSON as
  Talos's own log sender does. The text, the field `msg` and the field `err`
  become the record's body, and every other field an attribute of the record. A
  line that holds no JSON, such as containerd's, is the body as it stands. So is
  one whose JSON that sender would refuse, for example for a number written
  `01`. syslogd names its message `content`, so that stays an attribute and the
  body is empty.
- **A line Talos has written in part:** left until its end is there, since the
  masks would miss a token cut in two.
- **Time and level:** read from the line where it names them. A kernel line
  names both, as in `kern: info: [<time>]: <text>`. apid, trustd and auditd
  write a time and no level, and machined names one only on the lines of its
  API. syslogd writes its level as a number, which stays the attribute
  `severity`.
- **A line that names no time:** a record of its own, with the time and level of
  the line before it, as the `SUBSYSTEM=acpi` below a kernel message is. The copy
  holds each line about 20 seconds in case such a line follows, so the last line
  of a quiet file leaves that much later. A line that comes after that wait, or
  from a service that writes no time at all, carries only the time it was read.
- **A line that names more than one time:** a line of JSON can hold `ts`, `time`
  and `timestamp`, each as text, in seconds or in milliseconds. The record takes
  the first of them, in that order, that lies inside the last hour. One that
  reads as a date before the year 2000, as a small count does, is no time.
- **A line of JSON with no time inside the last hour:** left out only when it
  names a time and every time it names is older. Otherwise, as when it names no
  time or one still to come, it carries the time it was read, and its own level
  where its JSON is whole. It never joins the line before it.
- **An old line that also names a time to come:** ships again, with the time it
  was read, each time a copy starts.
- **A line of text dated before the year 2000:** names no time either, so it ships
  with the time it was read or that of the line before it.
- **Tags:** `service.name`, the file's name such as `etcd` or `kernel`, and
  `k8s.node.name`.

Each record then passes the same masking and subscription tag as a container's
line, and leaves through the same logs exporter.

The node copy keeps no note of where it was, so each time it starts it reads the
Talos files from their beginning and leaves out every line whose time is over an
hour ago, with the untimed lines below it. After a restart it therefore sends up
to an hour of lines again, and your logs store can show them twice. The lines of
a service that names no time, such as udevd, all come in again under a new time,
since the copy cannot tell how old they are. So does a line of JSON that names
no time the copy can read. A node whose copy is down for more than an hour loses
the lines older than that hour from the store, while Talos's files keep them
until they rotate out. A shorter stop can lose a line as well. It is one that is
no JSON and names no time, written during the stop, when the line above it is
over an hour old by the time the copy starts.

The node copy resolves names through the node's own resolver, so the lines still
leave while the cluster's DNS is down. The address of your store therefore needs
a name that resolves outside the cluster, not a Service's name. The lines do
need the pod network. While that is down, the copy tries each batch for five
minutes and then drops it, as it does a container's lines. A longer outage
therefore leaves a gap in the store, while Talos's files keep the lines until
they rotate out.

Earlier releases run a third copy, `mitstack-telemetry-host`, on each node's own
network, and have Talos send it the lines. The upgrade to a release without it
changes the copies first, in one Argo CD sync, and removes the log destination
from the nodes' configuration afterwards, zone by zone and with no reboot. Talos
writes the files all the while, and the new node copy reads the last hour of
them. No line is lost as long as the new copy starts within an hour and no
service fills its file twice in that time, since Talos keeps one renamed file
per service. In between, a node whose destination nobody answers keeps trying
it. The lines of the last hour, and all that name no time, can come in twice,
once from each copy.

The Collector reads its configuration only when it starts. Each copy's pod
template therefore carries the sha256 of that copy's configuration in the
annotation `mitstack.dev/config-sha256`, so a release that changes a copy's
configuration restarts that copy, and a release that leaves it alone does not.

### How the Collector verifies each kubelet

The node copy reads its kubelet's metrics over HTTPS and checks the kubelet's
certificate against the cluster's own certificate authority, the one its
service-account token comes with. It never skips that check and trusts no
other authority. A kubelet left alone signs its own certificate, under an
authority only it knows and naming its host name alone, so the node copy
refuses every scrape with a certificate error and sends none of the node's
metrics.

Each kubelet therefore asks the cluster to sign its certificate instead:

1. Its `KubeletConfig` sets `serverTLSBootstrap: true`, which the
   [configuration table](#what-the-configuration-holds) lists.
2. The kubelet sends a certificate signing request for its host name and
   addresses under the `kubernetes.io/kubelet-serving` signer. Kubernetes
   itself approves no such request.
3. The approver, `kubelet-serving-cert-approver` in `kube-system`, approves a
   request made under the name of the node that sent it. It leaves unapproved
   a request made under another node's name, or one sent by anything other
   than a node. The host names and addresses inside a request are another
   matter, as the next paragraph says.
4. The controller manager signs the approved request with the cluster's
   authority, and the kubelet serves the signed certificate from then on.

The approver is the alex1989hu/kubelet-serving-cert-approver release 0.12.1,
pinned to the image digest its release workflow's keyless signature covers.
It runs on the control plane and comes from the gateway like the other
served components, so a cluster runs it whether or not it requires an OTLP
backend. It checks that a request asks for at least one host name or address,
but not that each host name or address belongs to the node. A node can
therefore ask for, and get, a certificate naming another node's address or
host name.

`TestCollector_RefusesAKubeletServingTheCertificateItSignedItselfWithACertificateErrorAndSendsNoneOfItsMetrics`
and
`TestCollector_SendsTheNodesKubeletMetricsFromAKubeletServingACertificateTheClustersAuthoritySigned`
in `collector_test.go` run the pinned Collector against a stand-in kubelet
with each kind of certificate.
`TestAPIServer_TheApproverApprovesANodesOwnServingRequestAndLeavesOneNamingAnotherNodeOrFromNoNodeUnapproved`
in `apiserver_test.go` runs the approver's image against a real API server.

A running cluster takes this from kit release 0.173.0 at its next Update. A
kubelet whose request is not yet approved serves no certificate at all, and the
block rolls out the first zone's nodes once the cluster repository holds every
component, without waiting for the approver to run. So for a short while the
first zone's kubelets may serve no certificate. During that time `kubectl
logs`, `exec` and `port-forward` fail on those nodes, and the Collector reads
no kubelet there. The gate after the first zone waits until every component's
Application is Healthy and Synced, the approver's included, so no later zone
starts before the approver runs. The kit's tests do not measure that window.

### How each API server verifies the kubelets

The API server calls a node's kubelet whenever someone runs `kubectl logs`,
`exec` or `port-forward` on a pod there. Unless it is told which authority
signs the kubelets' certificates, it checks no certificate on that call, so
anything answering at the node's address and kubelet port would be believed.
The kit therefore gives each control-plane node's API server the argument
`kubelet-certificate-authority`, naming
`/system/secrets/kubernetes/kube-apiserver/ca.crt`. Talos writes the cluster's
authority to that file, and already names it as the API server's
`client-ca-file`.

An API server with that argument refuses every kubelet whose certificate the
cluster's authority did not sign, so it would break `kubectl logs` and `exec`
on a node whose kubelet still signs its own. The kit gives the argument only
once the newest node report reads every node's kubelet verified:

1. The node report calls each kubelet's `/healthz` at the node's `InternalIP`
   and the port the node names, checking the certificate against
   `KUBELET_CA_FILE`, which defaults to the authority the report pod's
   service-account token comes with. Each node's `kubeletServing` in the
   report reads `verified` when the call succeeds. When curl refuses the
   kubelet's certificate, which is curl's exit 60, or the handshake fails,
   which is curl's exit 35, it reads unverified and names curl's exit status
   and message. Every other failure leaves it `null`, as the paragraphs after
   this list describe.
2. `report.Read.EveryKubeletVerified`, the report reader's answer to whether
   the argument is safe to give, is true only when the report lists at least
   one node and reads each node's kubelet verified. A `null` reading counts as
   not verified.
3. `noderollout.Job`, which builds the Job that rolls one zone, hands that
   answer to the rollout script as `VERIFY_KUBELETS`. The script then renders
   each control-plane node with `machine-config --verify-kubelets`. That
   command runs `Rerender`, the function that renders a running node's
   configuration again from its own keys, with the `VerifyingKubelets`
   option. Talos applies the argument without a reboot.
4. A node rendered that way carries the annotation
   `mitstack.dev/verifies-kubelets` (`nodeconfig.VerifiesKubeletsAnnotation`)
   set to `true`, and the report reads it as the node's `verifiesKubelets`.
5. The annotation can appear before the node's kubelet has replaced its API
   server pod. The script therefore watches the node's pod
   `kube-apiserver-<node>` in `kube-system` through the admin kubeconfig,
   since the Job's own service account may not read pods. It waits for one
   read showing both `--kubelet-certificate-authority` in the pod's command
   and the pod's `Ready` condition `True`. Both must hold at once, because the
   old pod reads `Ready` without the argument and the new pod starts out not
   `Ready`. A node whose pod does not get there within `NODE_WAIT_SECONDS`,
   300 seconds in the Job, fails the Job with a log line naming the node and
   the watch's last reading, and the next node keeps its configuration.
6. A retry of the Job finds that node already carrying the release and the
   annotation, so it would otherwise read the node as finished. With
   `VERIFY_KUBELETS` true, the script therefore watches the API server pod of
   each control-plane node of its zone that already verifies kubelets, in
   name order, before it changes any node. A pod that still does not read
   `Ready` with the argument stops the retry the same way.

The realistic unverified kubelet is one whose serving certificate request was
never approved, for example because the approver is down. That kubelet has no
certificate to serve, so it fails every handshake and curl ends with exit 35.
The report reads it unverified, no API server takes the argument, and the
cluster's health names the node under `controlplane.CauseKubeletUnverified`,
which the paragraphs below describe. Curl ends with exit 35 on any failed
handshake, so a connection the kubelet drops mid-handshake also reads
unverified, until the next report reads that node again. That errs on the safe side: no API server takes the
argument in the meantime.

A kubelet the report could not call at all reads `null`, because a failed
call says nothing about its certificate. Curl's exit 7 for a closed port and
28 for a timeout count as failed calls, and so does a node that names no
address or kubelet port. A reader then sees three things:

- No API server takes the argument, because one `null` reading keeps
  `EveryKubeletVerified` false.
- The cluster's health names nothing, because the health counts only
  kubelets that read unverified.
- The report pod's log holds a line naming the node, curl's exit and its
  message, which starts `report: the call to <node>'s kubelet ended with
  curl's exit`.

A cluster on an earlier release takes the argument in two passes. The first
pass gives each node the release while some kubelets may still read
unverified, and no API server takes the argument. After that pass settles, the
robot cluster module reads the newest node report. When that report already
reads every kubelet verified, the module counts each control-plane node
without the annotation as behind, and the same Update rolls the zones a
second time to give those nodes the argument. Otherwise the second pass runs
at the next subscribe or upgrade the cluster's subscription receives,
including one the platform sends by itself. Until then, a status read of
the cluster answers unknown and names the API servers that do not verify
kubelets yet, a health read asks for the subscription to be run again, and
neither read changes a node.

`Rerender` without the option renders no such argument. Even so, the script
does not render again a node that already runs the release. An API server that
already verifies kubelets therefore keeps the argument while some kubelet reads
unverified, until its node takes another release. Meanwhile `Plane.Unhealthy`, the control
plane's health check, names every unverified kubelet with
`controlplane.CauseKubeletUnverified`, and its detail names each node with
curl's reason. A block's catalogue type must list the cause word for word:

```text
a node's kubelet serves a certificate the cluster's authority does not verify, so an API server that checks kubelet certificates cannot read that node's logs or run commands on it, and one that does not check them yet starts checking only once every kubelet reads verified; the detail names each node and why, so check that the node's serving certificate request was approved
```

`TestAPIServer_WithTheRenderedArgumentsReadsLogsThroughAKubeletTheClustersAuthoritySignedAndRefusesOneAnotherAuthoritySigned`
in `apiserver_test.go` runs a real API server with the arguments the
kit renders. `kubectl logs` reads through a stand-in kubelet whose certificate
the cluster's authority signed, and fails with a certificate error through one
another authority signed. The kit's tests do not show that the report pod
reaches port 10250 on a real cluster, nor that the service-account authority
is the one in that file on every Talos release.

### Which instance of the cluster copy reads the events

Every instance of the cluster copy would read the same events and the same
state of the cluster, so only one at a time does. The Collector's extension
`k8s_leader_elector` picks it, through the Lease `mitstack-telemetry-cluster` in
the namespace `mitstack-telemetry`. The receivers `k8s_objects`, for the events,
and `k8s_cluster`, for the metrics, start in the instance that holds the Lease.
The others wait and still scrape their own nodes.

When that instance is lost, another takes the Lease over once 15 seconds have
passed without a renewal, on its next try. **The events of that time, up to
about 20 seconds, are then lost.** The new reader starts its watch at the moment
it takes over, and the cluster copy keeps no position on disk. No event arrives
twice after a loss.
While a release replaces the instances one after another, an event may arrive
twice. The cluster's metrics come once a minute, so a takeover leaves at most
one reading out.

The project marks the
[extension](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.163.0/extension/k8sleaderelector)
as an early version, for which it promises no stable settings. The kit pins
the Collector by digest, so a change there reaches a cluster only with a kit
release.

### What the cluster copy scrapes

The cluster copy also scrapes Prometheus endpoints, which means it reads
the measurements each serves over HTTP. Each instance scrapes only the pods on
its own node, which it finds through the API server, so every pod is read once.
When a node is lost, only the pods on that node go unread. A series is
one measurement with its labels, such as one Application's `argocd_app_info`.
An alert rule is a rule in Scaleway Cockpit that fires on a series. Each
scrape job is the Collector's name for one endpoint and the addresses it reads
it at. Argo CD's and OpenBao's jobs have a filter that keeps only the one
series an alert rule reads, and the databases' job has one that keeps four. The
egress guard's job needs none, since the guard serves its one counter alone.
After the scrape, `filter/kept`, which
[Which metrics leave the cluster](#which-metrics-leave-the-cluster) describes,
judges every job's series by name:

| Scrape job | Where it reads | What an alert rule reads from it |
|---|---|---|
| `argocd` | The container port named `metrics`, 8082, on the pod of Argo CD's application controller | `argocd_app_info`, one series per Application, with its `name`, `namespace`, `dest_namespace`, `sync_status` and `health_status` |
| `openbao` | Only on a cluster that hosts the platform: `/v1/sys/metrics` on `openbao-0`, `openbao-1` and `openbao-2`, each at `<member>.openbao-internal.openbao.svc:9101` over TLS, which the Collector checks against the `openbao-ca` ConfigMap | `vault_core_unsealed`, 1 while the member is unsealed and 0 while it is sealed, with the member's pod as `k8s_pod_name` |
| `egress-guard` | Only on a cluster that runs the egress guard: port 4751, the container port named `metrics`, on each guard pod in `mitstack-egress` | The counter of refused tunnels block-kit names, by its reason label, with the replica's pod as `k8s_pod_name` |
| `cloudnative-pg` | The container port named `metrics`, 9187, on each CloudNativePG instance, meaning each pod labelled `cnpg.io/podRole=instance`. The Collector finds these pods in every namespace, and [reads those in a database slice](#when-a-database-was-last-backed-up) | [The four backup times](#when-a-database-was-last-backed-up) of each database server, with the server's name as `cnpg_cluster` |

Each of those filters judges only the series a target serves. On every
scrape the Collector adds `up`, 1 when it read the target and 0 when it could
not, and four series whose names start with `scrape_`, which time the scrape
and count its samples. `up` is one of the kept names
[the next section](#which-metrics-leave-the-cluster) describes, and none of
the four is. So a pod that runs and does not answer reads `up` at 0 rather than
going quiet, and the `openbao` scrape job's `up` names the member as
`k8s_pod_name`. A pod on a lost node, or one that waits for a node, sends no
`up` at all, since no instance of the cluster copy looks for it.
[The rules on a missing part](#which-rules-tell-of-a-part-that-runs-nowhere)
read the cluster's own counts for that case.

Each scraped data point carries `mitstack.subscription.id` like every other
metric, so a rule can group by it. Each OpenBao member serves its metrics on a
listener of its own, port 9101, which answers the metrics path alone and asks
for no token. The Collector therefore holds no OpenBao token and reaches no
other part of OpenBao's API. OpenBao opens a cluster port, the port its members
call each other on, beside every TCP listener, so that listener binds its
cluster port, 9102, to the loopback address alone. The `telemetry` stanza of
OpenBao's configuration keeps its Prometheus metrics for 24 hours and leaves
the host name out of each name.

The cluster copy runs in the namespace `mitstack-telemetry`, which is in the
mesh, under a service account of its own. Every scrape therefore carries the
identity `cluster.local/ns/mitstack-telemetry/sa/mitstack-telemetry-cluster`.
A few policies decide how far that identity reaches:

- The Cilium policy `mitstack-telemetry-flows` lets the pod call cluster DNS,
  the API server, the hosts the export's endpoints name and the scrape targets
  above, and nothing else. A backend that runs as a pod in the cluster itself
  is no such host, so this copy cannot push to it.
- The AuthorizationPolicy `mitstack-telemetry-scrapes`, in Istio's root
  namespace, refuses that identity on every port that is no metrics port,
  because Cilium sees every call inside the mesh on 15008 alone.
- On OpenBao, `mitstack-openbao-ports` refuses every caller but that identity
  on 9101, and `mitstack-hosting-flows` admits the cluster copy's pod alone.
- On the guard, `mitstack-egress-guard-ports` and the guard's flows do the same
  for 4751, as
  [the section on the guard](#how-a-copy-reaches-the-outside-through-the-egress-guard)
  describes.
- On a database instance, `mitstack-database-instance-ports` and
  `mitstack-database-instance-callers` do the same for 9187, and
  `mitstack-database-slices` admits the cluster copy's pod alone.

Argo CD's chart admits a call to its metrics port, 8082, from every namespace.
The mesh refuses such a call when it carries no identity, and a call with one
arrives on 15008, which the network policy
`mitstack-argocd-application-controller-mesh` opens to the cluster copy's pod
alone. So only the cluster copy reads Argo CD's application names, repositories
and states there.

Each OpenBao member copies its configuration when it starts, so a member opens
9101 only once its pod starts on a configuration that holds that listener.
OpenBao's rollout Job moves each member onto a release's configuration after
the sync, one member at a time, as
[How OpenBao's members take a new revision](#how-openbaos-members-take-a-new-revision)
describes. Until the rollout Job has moved a member, the `openbao` scrape job
cannot reach it. That member then sends no `vault_core_unsealed`, and its `up`
reads 0, so only a rule that also reads `up` sees it. `collector_test.go`,
at the repository root under the build tags `apiserver` and `collector`,
starts OpenBao on its rendered configuration and sends the cluster copy's
request without a token: the sealed member answers with `vault_core_unsealed`
at 0, and answers any other path on 9101 with 404. It also runs the cluster
copy beside pods of its own node that do not answer, and the backend receives
`up` at 0 for Argo CD and for the member there.

### When a database was last backed up

CloudNativePG is the operator that runs the cluster's Postgres databases. It
backs a database up in two ways. The archive copies each finished piece of the
database's change log, its WAL, to object storage as it is written. A base
backup copies the whole database at a set time, through the Barman Cloud
plugin. The Collector's `cloudnative-pg` scrape job keeps one success and one
failure time for each, as seconds since 1970:

| Kept name | What it says | Where the name comes from |
|---|---|---|
| `cnpg_pg_stat_archiver_last_archived_time` | When the archive last worked, or -1 before the first piece | The `pg_stat_archiver` query in `components/cloudnative-pg/cloudnative-pg.yaml` |
| `cnpg_pg_stat_archiver_last_failed_time` | When the archive last failed, or -1 when it never has | The same query |
| `barman_cloud_cloudnative_pg_io_last_available_backup_timestamp` | When the newest usable base backup was made | [The plugin's page on its metrics](https://github.com/cloudnative-pg/plugin-barman-cloud/blob/v0.16.0/web/docs/observability.md) |
| `barman_cloud_cloudnative_pg_io_last_failed_backup_timestamp` | When a base backup last failed | The same page |

CloudNativePG's own
[sample alert](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.1/docs/src/samples/monitoring/prometheusrule.yaml)
compares the first two, and fires when the last failure is newer than the last
success. It also asks for `cnpg_pg_replication_in_recovery`, which the
Collector drops, so leave that condition out of your own rule. The primary, the
instance that takes writes, reports the archive's times. A database that copies
another one, a replica cluster, reports them from every instance. A failover
moves the primary's role to another pod, so an alert rule groups by
`cnpg_cluster` and the namespace rather than by pod.

Each of the plugin's two times reads 0 while there is no such backup, so a
rule on the age of the newest backup also fires for a database that has none.

[The Collector's cluster copy](#what-the-cluster-copy-scrapes) reads every
instance in a namespace labelled `mitstack.dev/database-slice=true`. An
instance outside such a namespace gets no Cilium rule from the kit that opens
9187, and an instance whose Cluster turns on TLS for its metrics does not
answer the job's plain HTTP. Either one's `up` reads 0. The tests judge the
rendered policies and run the Collector with no policy in between, so none
here sends the scrape through a running mesh.

### Which metrics leave the cluster

The Collector is the telemetry agent that this kit, the talos-cluster-kit
repository, renders onto a Talos cluster. The kit renders it only onto a
cluster bound to a Cockpit, meaning a cluster whose block is connected to a
Scaleway Cockpit. Scaleway Cockpit is the hosted backend that stores and shows
the cluster's metrics and logs. A node copy of the Collector runs on each node
and reads that node's kubelet, the agent that runs the node's pods. The cluster
copy runs on each node too and reads its scrape targets there, the pods that
serve their metrics on a web page. One instance of it at a time also reads the
cluster's state.

The Cockpit bills every sample it stores, so the node and cluster copies send
only the metrics someone reads, once a minute. A sample is one value of one
series at one moment.

How often each copy reads:

| What it reads | How often |
|---|---|
| The node copy's kubelet, through the `kubelet_stats` receiver | Every 60 seconds, from `collection_interval` |
| The cluster's state, through the cluster copy's `k8s_cluster` receiver | Every 60 seconds, from `collection_interval` |
| Each scrape job of the cluster copy | Every minute, the Prometheus receiver's default |

Both receivers read every 10 seconds unless told otherwise. Each file path in
this section is relative to the root of the talos-cluster-kit repository. The
constant `telemetryCollectionInterval` in `components/telemetry.go` sets the 60 seconds
for both.

The list `telemetryKeptMetrics` in the same file names each metric that leaves
the cluster, as the backend stores it, such as `k8s_node_condition_ready`. The
backend turns each dot of an OpenTelemetry name into an underscore, so the
kept `k8s_node_cpu_usage` lets `k8s.node.cpu.usage` through. The list holds
three kinds of name:

1. Each name a kit dashboard or metric rule reads. A kit dashboard is one of
   the Grafana dashboards in `components/telemetry/dashboards/` that the kit
   keeps for every cluster. A metric rule is one of the alert rules in
   `components/telemetry/rules/metrics/`. Together they query 22 names, and
   you can check all 22 in `telemetryReadMetrics` in `components/telemetry.go`.
   They include `up` and `egress_guard_refused_tunnels_total`, the count of
   tunnels the egress guard refused. The egress guard is block-kit's proxy and
   the one way out of a namespace that runs a block's own code, as
   [How a copy reaches the outside through the egress guard](#how-a-copy-reaches-the-outside-through-the-egress-guard)
   explains.
2. Five names that no dashboard or rule reads yet, which you need when you
   trace why a pod, a node or a Job broke: `k8s_container_ready`,
   `k8s_node_memory_available`, `container_memory_working_set`,
   `k8s_container_memory_limit` and `k8s_job_failed_pods`.
3. [The four backup times](#when-a-database-was-last-backed-up) of each
   database, which a builder's own backup alert reads.

The processor `filter/kept` drops every other metric. A pipeline is the chain
of receivers, processors and exporters that one kind of telemetry passes
through inside a copy. The filter sits in the node copy's `metrics` pipeline
and the cluster copy's `metrics` pipeline, right after the memory limiter. The
memory limiter is the processor that refuses new data while the copy nears its
memory cap. The `metrics/otlp` pipeline, which carries what
[an app on the cluster pushes](#how-an-app-on-the-cluster-pushes-its-own-telemetry),
passes no such filter, since the app chose what to send.

The code holds the three kinds apart, as `telemetryReadMetrics`,
`telemetryRootCauseMetrics` and `telemetryDatabaseBackupMetrics`, and
`telemetryKeptMetrics` joins them. To send another metric, add its stored name
to `telemetryReadMetrics` together with the dashboard panel or rule that reads
it.

The tests below hold the list to what is read, and the cluster copy to the
calls and rights it needs. The last three sit in `collector_test.go` under the
build tags `apiserver` and `collector`. Each of those runs the pinned
Collector, meaning the Collector release that `collectorImage` in `components/telemetry.go` fixes by version and digest. A
stand-in kubelet is a small server inside the test that answers the kubelet's
summary with fixed figures. A gauge is a value read as it stands at each
moment, such as the memory in use, which can rise or fall. Of the node gauges
the filter drops, `rss` is the memory the node's processes hold in RAM, and
`usage` also counts file cache that the working set leaves out. The page faults
count each time a process touched memory the kernel had to fetch.

| Test | What it proves |
|---|---|
| `TestTelemetryAnswers_APanelOrRuleReadingAMetricOffTheKeepListOrARangeUnderTwoReadsFailsNamingIt` | `telemetryReadMetrics` is exactly the names the kit's metric queries read, and every range a metric query reads, such as `[5m]`, spans at least two reads |
| `TestTelemetryCollector_ANewClusterBoundToACockpitSendsOnlyTheKeptNamesEvery60SecondsAndWhatAnAppPushesUnchanged` | Each copy reads every 60 seconds, its filter passes each kept name with dots or underscores and drops names such as `k8s.node.memory.rss` and `scrape_duration_seconds`, and the `metrics/otlp` pipeline holds no name filter |
| `TestTelemetryCollector_TheClusterCopyLooksForEveryNamespacesDatabaseInstancesAndKeepsOfEachItsFourBackupTimes` | The `cloudnative-pg` job selects each database instance's `metrics` port in every namespace, names its server and keeps the four backup times alone |
| `TestTelemetryCollector_TheClusterCopyReachesTheAPIServerItsScrapeTargetsAndItsBackendAlone` | The rendered Cilium policy gives the cluster copy those calls and no caller, and the mesh policy refuses its identity on every port that is no metrics port |
| `TestTelemetryCollector_TheClusterCopyRunsInANamespaceAndUnderAnAccountOfItsOwnWhileTheNodeCopyStaysInKubeSystem` | The cluster copy's namespace and account, and that the node copy stays in `kube-system` |
| `TestTelemetryCollector_NoCopyJoinsTheNodesNetworkOrListensPastThePodNetworkAndNoExporterSkipsItsTLSCheck` | No copy sets `hostNetwork` or a host port, no object routes outside traffic in, and each exporter sends over https |
| `TestCollector_TheNodeCopyShipsTheLastHoursLinesOfEachTalosServiceAndTheKernelUnderTheirNodeServiceTimeAndLevelMasked` | The pinned Collector, run on files in each format Talos's services write, sends each line whole and masked with its node, service, time and level, and leaves out the lines over an hour old |
| `TestCollector_TheNodeCopyFollowsATalosLogThroughItsRotationLosingAndRepeatingNoLine` | The pinned Collector sends the lines written before and after Talos renames a full file, each once |
| `TestTelemetryCollector_TheClusterCopyRunsOnEveryNodeSoALostLocationTakesNoOtherNodesScrapesAway` | The cluster copy runs on every node, whatever taint the node carries |
| `TestTelemetryCollector_OneClusterCopyAtATimeReadsTheEventsAndTheClustersMetricsUnderALeaseOfItsOwn` | Both cluster-wide receivers wait for the Lease `mitstack-telemetry-cluster`, and the account may change that Lease alone |
| `TestCollector_AnotherNodesClusterCopyReadsTheEventsOnceTheCopyThatReadThemIsLost` | Two pinned Collectors run against a local Kubernetes API server. Once the one that reads the events is gone, the other reads them |
| `TestTelemetryCollector_EachCopysAccountHoldsOnlyTheRightsItsReceiversUse` | The rights of each copy's account, no more than its receivers use |
| `TestCollector_TheNodeCopySendsOfTheKubeletsNodeGaugesOnlyThoseTheKitKeeps` | The pinned Collector, run against a stand-in kubelet, sends its node's kept gauges and drops `rss`, `usage` and the page faults |
| `TestCollector_TheClusterCopySendsTheEgressGuardsRefusalCounterThroughTheKeepListUnderTheNameItsPageGivesIt` | The pinned Collector's cluster copy scrapes a guard pod's page and sends its counter as `egress_guard_refused_tunnels_total`, the name the guard's rule reads |
| `TestCollector_TheClusterCopySendsEachDatabasesFourBackupTimesAloneNamingItsServerNamespaceAndPod` | The pinned Collector's cluster copy, reading a stand-in page for a database of three instances and one of a single instance in another namespace, with no policy in between, sends the four backup times alone, each with its server, namespace, pod, app and subscription |

### How each record is tagged and masked

The cluster copy names each event's service `kubernetes-events` and sets its
level from the event's type, `Warning` to warn and `Normal` to info, in the
processor `transform/events`. The node copy reads the level of a line written
in klog's format, such as kube-apiserver's `E1201` or `I1201`, from its first
letter, and leaves the line whole. Neither drops a record.

Each copy tags every record with `mitstack.app`, the value of its namespace's
`mitstack.dev/app` label, and with `mitstack.subscription.id`. Each data point
of a metric carries both tags, and the names of the node, namespace, volume
claim and pod its resource holds, so an alert rule can group by them and name
what it reports.

The `redaction` processor then replaces each part of a value that matches one of
its patterns with `****`. The patterns catch tokens, keys and passwords, e-mail
addresses, IP addresses and card numbers. An attribute named like a secret, such
as `password`, `api_key` or `cookie`, loses its whole value. The fields a
Talos service writes are attributes by then, and a container's line of JSON is
masked as the text it is.
Masking runs after the app tag and before the subscription tag and the
data-point copies. It leaves the tags and the Kubernetes names untouched, so no
pattern masks a name an alert rule groups by. `collector_test.go` proves the
tags and the masks by running the Collector image the kit pins, in Docker: a
containerd log line from a pod in `app-shop` arrives at a stand-in backend
tagged `mitstack.app=shop`, with its token, password and e-mail address masked.

### How an app on the cluster pushes its own telemetry

An app on the cluster can send its own metrics, logs and traces to the cluster's OTLP
backend, such as Scaleway Cockpit, whose push address and token the block
hands the kit as [What the block hands the kit](#what-the-block-hands-the-kit)
describes. The app holds no push token of its own. The node copy, the
Collector that runs on every node, takes OTLP over HTTP on port 4318 of its
own pod's address. The Service `mitstack-telemetry-otlp` in `kube-system` sets
`internalTrafficPolicy: Local`, which Kubernetes documents as sending a pod's
traffic only to an endpoint on that pod's own node. Each node copy watches the
pods of its own node, so it can tell which of them a push comes from.

A block whose `Plane.Telemetry` is set outputs the receiver's base URL as the
resource output `otlpEndpoint`, which the block's resource type declares:

```text
http://mitstack-telemetry-otlp.kube-system.svc.cluster.local:4318
```

A sender appends `/v1/metrics`, `/v1/logs` or `/v1/traces`, as an
OpenTelemetry SDK does with the base URL in `OTEL_EXPORTER_OTLP_ENDPOINT`. A
block that leaves `Plane.Telemetry` at zero outputs no `otlpEndpoint`, and its
cluster runs no receiver and no Service. Spans reach the backend only when the
export sets `TracesEndpoint`; otherwise the node copy has no traces pipeline
and no traces exporter, so no span leaves the node.

The Collector decides which app a pushed record belongs to, whatever the
sender wrote. A pipeline is the chain of processing steps, called processors,
that a record passes through between the receiver and the exporter. Pushed
records run through pipelines of their own, `logs/otlp`, `metrics/otlp` and,
with a traces endpoint, `traces`, which all run the same steps in the same
order:

1. `transform/sender` deletes each attribute the Collector stamps itself, on
   the resource, on the instrumentation scope, the library that made the
   record, and on each log record, data point, span and span event. A record's
   identity comes from the pod that sent it, never from what the record
   claims. The next step keeps any value it finds, so a claim left in place
   would stand. The deleted attributes are:
   - every attribute whose name is `k8s` followed by any character but a
     letter or a digit, such as `k8s.namespace.name`;
   - `mitstack.app` and `mitstack.subscription.id`, with one or more such
     characters between their words and any number after them, such as
     `mitstack_app`, `mitstack..app.` or `mitstack-subscription-id`.

   A classic Prometheus label name holds only letters, digits and
   underscores, so a backend may turn a spelling with separators between the
   words into the same label, such as `mitstack_app`. A spelling with
   separators after the last word is deleted too, so that no near copy of a
   stamped key reaches the backend. This step leaves every other attribute
   alone, so an app's own `mitstack.lifecycle.operation` goes on to the
   masking in step 4 like any other attribute.

   On a span it also deletes `http.request.body`, `url.query`, and the
   `authorization`, `proxy-authorization`, `cookie` and `set-cookie` request
   and response headers. Such a value can hold a credential or personal data
   in a shape no masking pattern is sure to catch, so the step drops the whole
   attribute rather than trust the mask.
2. `k8s_attributes/otlp`, the tagger, finds the sending pod by the address its
   connection comes from. It tags the record with that pod's name, its
   namespace and `mitstack.app`. It runs before the `batch` processor groups
   records for sending, since a batch no longer carries that address.
3. `filter/unattributed` drops a record that carries no pod name after the
   tagger. Only the tagger sets one, so such a record came from an address no
   pod on the node holds, such as a process on the host network or a pod on
   another node that pushes to the node copy's own address. Kept, it would
   arrive with the subscription tag alone and pass for the cluster's own
   telemetry.
4. The record then takes the masking and subscription tag that
   [How each record is tagged and masked](#how-each-record-is-tagged-and-masked)
   describes.

`collector_test.go` proves the tagging and the drop on the pinned Collector. A
fixture pod in `app-shop` pushes a metric and a log record that claim
`mitstack.app=other` and the namespace `app-other`. Both arrive tagged
`mitstack.app=shop` and `app-shop`, with the e-mail address in the log record
masked. A metric and a log record pushed while no pod holds the sender's
address never arrive. A span arrives the same way, tagged `shop` and sent
under the push token. The token, password and e-mail address in its attributes
and in its event are masked, and its body, query and credential headers are
gone. A log record, a metric and a span whose scope claims another app arrive
with only the sending pod's identity. Each of these tests prints the
Collector's debug output, which shows each record as the exporter sends it.

`components/telemetry_test.go` proves the first step's list. It renders the
node copy's configuration file as the kit writes it into the cluster, and reads
from it each key the tagger, the subscription tag and the data point copy set.
It then checks that `transform/sender` deletes every one of those keys under
each spelling above, and keeps every other `mitstack` attribute.

The test pushes to the node copy's own address, not through the Service. It
does not show that a push through the Service, or from a pod in Istio ambient
mode, still comes from the sender's own address. If either changed it, the
tagger would find no pod and the push would be dropped rather than tagged
wrongly.

The receiver speaks plain HTTP and asks for no token, because it reads who
sent a record from the connection's address rather than from anything the
sender presents. That choice rests on the Service keeping a push on the
sender's own node, as Kubernetes documents for `internalTrafficPolicy: Local`,
so the push never crosses the network between nodes. No test here proves that
routing. A rendered-manifest test in `components/telemetry_test.go` checks
what the kit itself exposes. The receiver binds only the pod's address, the
node copy uses neither the host network nor a host port, and the one Service
is a `ClusterIP` with no node port or external address. No Ingress or route
renders, and no exporter turns off its TLS check.

Kyverno gives every app namespace the NetworkPolicy `mitstack-default-deny`,
which blocks each connection its pods make until some policy allows it. Cilium
admits a connection that any policy selecting the pod allows, so the kit's
Cilium policy `mitstack-hosting-flows` opens the push for every app at once. It
picks each pod whose namespace carries `mitstack.dev/subscription` and allows
its calls to the Collector's node copy on port 4318 alone. That opens no other
port and no other pod in `kube-system`, and an app's block needs no policy of
its own for it. The node copy runs in `kube-system`, outside Istio's mesh, so a
push from a pod in the mesh arrives on 4318 itself rather than on the mesh's
port 15008. No Cilium policy selects the node copy with its default deny left
on, and `kube-system` gets no `mitstack-default-deny`, so it takes the push.
`TestHosting_LetsEveryPodInAnAppsNamespacePushToTheCollectorsNodeCopyOnItsOTLPPortAlone`
in `components/hosting_test.go` checks each of these against the rendered
policies. No test here sends a push across a live cluster's policies.

### How the push token stays fresh

The CronJob `mitstack-telemetry-lease` in `mitstack-node` runs
`cluster-tokens.sh lease` every 15 minutes, with the report token as its bearer:

1. It reads the Secret `mitstack-telemetry-token` in `kube-system`, which the
   node copy mounts, and its
   annotations `mitstack.dev/lease-expires-at` and
   `mitstack.dev/lease-signals`. When the Secret holds a token with more than
   11 hours left, leased for the signals the job names, the run ends there. A
   token with no signals annotation counts as leased for `metrics,logs`.
2. Otherwise it calls `POST /v1/cluster-leases`, with the body
   `{"resource": "scaleway.cockpit", "want": {"signals": "metrics,logs"}}`.
   The job sets `LEASE_SIGNALS=metrics,logs,traces` when the export has a
   traces endpoint, and the body then asks for traces too. The want names
   signals alone, so the Cockpit mints a token that may only write them. The
   script refuses any other `LEASE_SIGNALS` before it calls.
3. On a 200 answer it checks that the answer holds `credential.token` and an
   `expiresAt` less than 24 hours ahead. It then writes both, with the signals
   it asked for, into the Secret in one merge patch. A Collector that starts
   or stops exporting traces therefore gets a token for its signals on the
   job's next run, however long the old token had left.

   A pod mounts a Secret of its own namespace alone, so every run, one that
   leases nothing included, also writes the token the Secret holds into the
   Secret of the same name in `mitstack-telemetry`, which the cluster copy
   mounts. The cluster holds one push token, in two places. When that write
   fails, the run fails and names the namespace.
4. A call to the platform or the Kubernetes API that meets no answer, or a
   408, 429, 500, 502, 503 or 504, is made again every 15 seconds for the first ten minutes
   of the run, inside the 15 minutes before the next one starts. Any other
   answer, or the last attempt's, fails the run with the status and the
   platform's message, and the run writes nothing. The next run is the retry,
   and Kubernetes deletes a finished run's Job and pod a day later.
5. After its own work, it asks the API server whether it may list and patch
   Jobs in `mitstack-node`, in one SelfSubjectAccessReview for each. When both
   answers are yes, it lists the Jobs and gives each finished Job of its
   CronJob that has no TTL the one-day TTL, in one merge patch each. When
   either is no, it prints one line saying its Jobs wait for a later run. A
   question, list or patch that fails or is refused fails the run after the
   token is written.

The job's own account may read and patch the Secret in `kube-system`, patch
the one in `mitstack-telemetry`, and create none. A plane that runs the lease job also serves the manifest
`mitstack-lease-finished-jobs`. Its Role
`mitstack-telemetry-lease-finished-jobs` lets the account list and patch Jobs
in `mitstack-node`. Ahead of the Role, in file order and in an earlier sync
wave, the ValidatingAdmissionPolicy `mitstack-lease-finished-job-ttl` limits
that patch as the report's own policy limits the report's. The same short gap
before the limit works exists when Talos installs the cluster. Until the
manifest lands, every run prints that one line, the job's older failed pods
stay, and Argo CD shows the component missing.

No account of the Collector holds a right on Secrets, and each copy reads the
token from the Secret mounted as a file and sends it under the export's header.
Kubernetes starts no pod whose Secret lacks a key the pod names, so the
Collector starts once the lease job's first run writes the token.

Releases up to v0.260.0 run the cluster copy in `kube-system`. The upgrade to a
release that runs it in `mitstack-telemetry` creates the new DaemonSet and
deletes the old Deployment in the same Argo CD sync. The new pods wait for the
token until the lease job's next run, at most 15 minutes away, and Argo CD reads
the DaemonSet as `Progressing` while they wait. The cluster's events and metrics
and the scraped series have a gap for that time, so an alert that fires on a
missing series can fire once during that upgrade.

A cluster on a release after v0.260.0 whose cluster copy is still a Deployment
of one replica in `mitstack-telemetry` has no such wait when it is upgraded, since the
token is already there. The upgrade creates the DaemonSet and deletes that
Deployment, and both may send the same event or sample while the old pod still
runs.

A cluster with runner services leases its runner GitHub token the same
way, through `cluster-tokens.sh runner-lease` every 30 minutes, as
[the runner services page](docs/runner-services.md) explains.

### The dashboards and alert rules the kit keeps

talos-cluster-kit keeps the Grafana dashboards and the alert rule groups that
watch every Talos cluster, so a backend that loses them gets them back from
code. A backend here is the hosted service a cluster sends its metrics, logs
and traces to, with a Grafana to show them. The kit renders none of these files
onto a cluster. `components.TelemetryDashboards()` and
`components.TelemetryRules()` each return an `fs.FS`, a read-only file tree,
that holds these files. The block that sets up the backend reads those trees.
It is a separate mitstack building block with its own repository, and it
writes each dashboard into the backend's Grafana, and each rule group
into its ruler, the backend service that evaluates alert rules on a schedule.

| File | What it holds |
|---|---|
| `components/telemetry/dashboards/answers.json` | The dashboard "Cluster answers": 46 panels that say what needs attention on each cluster and where to look next |
| `components/telemetry/dashboards/cluster.json` | The dashboard "Clusters": the nodes, pods and claimed volumes of each cluster |
| `components/telemetry/rules/metrics/cluster.yaml` | The group `mitstack-cluster`, evaluated every minute: silent nodes and clusters, full disks and volumes, Argo CD drift, OpenBao, and the Collector's cluster copy |
| `components/telemetry/rules/metrics/answers.yaml` | The five metric rules of the group `mitstack-cluster-answers`, evaluated every 5 minutes |
| `components/telemetry/rules/metrics/egress-guard.yaml` | The group `mitstack-egress-guard`, evaluated every minute: the alert `EgressGuardRefusingTunnels`, which [the section on the guard](#how-a-copy-reaches-the-outside-through-the-egress-guard) describes |
| `components/telemetry/rules/logs/answers.yaml` | The seven log rules of the same group |
| `components/telemetry/rules/logs/scheduled-jobs.yaml` | The group `mitstack-scheduled-jobs`, evaluated every 5 minutes: the alert `ScheduledRunFailed` |

A dashboard's file name holds lower-case letters and digits only, so a block
can build the dashboard's Grafana uid, its unique id, from the name. A
dashboard names no data source by its id, since that id differs in every
backend. Each panel and query instead reads its source through a variable of
type `datasource`: `metrics`, `logs` and `traces` in "Cluster answers", and
`datasource` in "Clusters". Such a variable offers every source of its type in
that Grafana, so the block that writes the dashboard can set it to the
cluster's own source.

A rule group file sits under the folder of the ruler that evaluates it.
`metrics/` holds rules in PromQL, Prometheus's query language, and `logs/`
holds rules in LogQL, the query language of the Loki log store. Each file holds
one group, and no two files in one folder share a group name. Each rule of
`mitstack-cluster-answers` carries two annotations: `title`, the rule's name
in Grafana, and `summary`, the line an alert shows. Two of its rules do more
than compare a query with a threshold:

- `StackAlertFiring`, in `rules/metrics/answers.yaml`, reads the `ALERTS` series, which Prometheus keeps for
  every alert that is pending or firing. It counts every firing alert except
  two. One is `NodeSilent`, the rule in `mitstack-cluster` that fires when a
  node stops sending metrics, which "Cluster answers" counts in a panel of its
  own. The other is its own alert. A stored rule that counted its own alert
  would keep itself firing. That follows from how `ALERTS` works, but no
  backend has yet run this rule to confirm that it resolves.
- `AdmissionProbeWentQuiet`, in `rules/logs/answers.yaml`, watches the
  refusals of
  [the admission probe](#how-the-report-tries-each-admission-rule), which tries
  pods Kyverno must refuse. It fires when fewer than one refusal arrives in 15
  minutes. It also fires through `absent_over_time`, which returns a value
  when no matching line arrives at all, because a count over no lines returns
  nothing and so never fires. No live Loki ruler has run it yet.

#### Which rules tell of a part that runs nowhere

Each instance of the Collector's cluster copy
[scrapes its own node alone](#what-the-cluster-copy-scrapes). A pod on a lost
node, or one that waits for a node, therefore sends no `up` at 0, and a rule
that reads `up` alone stays silent. Two rules in `rules/metrics/cluster.yaml`
read how many pods run and how many should, which the holder of the Lease sends
for the whole cluster:

- `OpenBaoUnreachable` fires ten minutes after a member that runs stops
  answering its scrape. It also fires once OpenBao has had fewer ready members
  than it wants for about 20 minutes. Members that restart one after another in
  a release, each within five minutes, do not raise it.
- `ClusterWatchIncomplete` fires once the cluster copy has been missing on a
  node for about 20 minutes. The other rules on a scraped series may miss what
  runs on that node. For a lost node that is still listed it fires beside
  `NodeSilent`.

A gap of a few minutes in those counts, as when another instance takes the
Lease over, neither silences nor restarts either rule. When the counts stop
altogether, a third rule fires: `ClusterWatchSilent`, which tells that no
instance has sent a metric about the whole cluster for ten minutes.

Neither `OpenBaoUnreachable` nor `ClusterWatchIncomplete` sees an instance of
the cluster copy that runs but hangs, since it has no health check. On a cluster whose burst nodes come and go so often that no
reading in 20 minutes finds every instance ready, `ClusterWatchIncomplete` may
fire without a fault. Prometheus's own checker, promtool, ran both rules on
made-up series. No live ruler has run either yet.

#### Which rule tells of a failed scheduled run

`ScheduledRunFailed` tells you that a scheduled run failed, such as the
nightly security scan reaching its time limit. The alert
`ArgoCDApplicationDrift` no longer fires for a failed run, since it reads an
Application's health, which a failed run leaves Healthy. So a backend tells
you of a failed run only once its ruler holds `ScheduledRunFailed`.

The rule reads the cluster's Kubernetes events, which the kit's Collector
sends as logs, and names the CronJob, its namespace and the cluster. A run
has failed when its Job's event gives the reason `BackoffLimitExceeded`,
`DeadlineExceeded`, `PodFailurePolicy`, `FailedIndexes` or
`MaxFailedIndexesExceeded`. The newest run that ended decides, so a run that
completes ends the alert. The alert waits 10 minutes after the failure, so a
job that runs every few minutes gets its next run first. It also ends two
hours after the last failure, which for a nightly job does not mean that a run
has succeeded since.

A run that hangs raises no alert while its Job has not failed. A Job's time
limit, `activeDeadlineSeconds`, is what makes a hung run fail. A CronJob
without one whose `concurrencyPolicy` is `Replace` deletes the hung Job when
its next run starts, so its hung runs never raise an alert. The query has run
against a Loki server with made-up events. No live Loki ruler has run the rule
yet.

`components/telemetry_answers_test.go` proves that "Cluster answers" and its
two rule files say what the hand-made originals in Grafana said. The one
allowed difference is the own alert that `StackAlertFiring` leaves out. The
test names each panel or rule that differs in any other way. It compares them
with `components/testdata/grafana-export/answers.json`, a reduced copy of
Grafana's export. That file holds each panel's title, type and queries. For
each rule it holds the title, query and threshold. It also holds the pending
period, how long the condition must hold before the alert fires, and the
no-data state, what Grafana does when the query returns nothing. It holds no
data source id and none of the panels' prose.

The originals were made by hand in the Grafana of mitstack's own backend, and
they stay there. Their full export is not kept in this repository, because it
names that backend's data sources, folders and users. The export is two files,
kept under the names they were saved with.
`cluster-answers.api.json` is the dashboard as Grafana's HTTP API returns it.
`playground-rules.export.json` is Grafana's export of the alert rule group that
held the twelve rules, five on metrics and seven on logs. The mitstack team
member who changes the originals saves both files again and keeps them on
their own workstation, outside every repository. Ask the mitstack team for
them when you need to refresh the reduced copy.

To refresh the reduced copy, derive it rather than edit it. Put the two files
in an empty folder outside this repository and run the command below there. It
writes `answers.json` into that folder. Copy that file over
`components/testdata/grafana-export/answers.json`, and never over the
dashboard file of the same name.

```bash
jq -n --slurpfile d cluster-answers.api.json --slurpfile r playground-rules.export.json '
def kind: {prometheus: "metrics", loki: "logs", tempo: "traces"}[.] // error("no kind for the data source type \(.)");
def comparison: {gt: ">", lt: "<"}[.] // error("no comparison for the threshold \(.)");
{
  panels: [$d[0].dashboard.panels[] | . as $p | {title, type, queries: [(.targets // [])[] | {kind: ((.datasource // $p.datasource).type | kind), text: (.expr // .query)}]}],
  rules: ($r[0].groups | if length == 1 then .[0] else error("the export holds \(length) groups") end | {interval, rules: [.rules[] | (.data[] | select(.model.type == "threshold")) as $t | (.data[] | select(.refId == $t.model.expression)) as $q | $t.model.conditions[0].evaluator as $e | {title, kind: ($q.model.datasource.type | kind), query: $q.model.expr, comparison: ($e.type | comparison), value: $e.params[0], pending: (.for // ""), noData: .noDataState}]})
}' > answers.json
```

## How a cluster saves its etcd and OpenBao snapshots

This section is for a block author whose clusters must survive the loss of
every control-plane node, and for an engineer who changes the snapshot Jobs.
etcd holds every Kubernetes object of the cluster, and OpenBao, on a cluster
that hosts the platform, holds its secrets. A snapshot of each, at most an
hour old, lets you rebuild a lost cluster from a backup bucket.

### What the block hands the kit

The block sets `Plane.Snapshots` to a `components.SnapshotTarget`, which
names the bucket and the required resource each Job leases the bucket's key
from. The target holds no key, so no key sits in the cluster repository or in
a Secret. `operator/robotcluster` fills the target from a request that binds
the `scaleway.backup-bucket` requirement:

```go
plane.Snapshots = components.SnapshotTarget{
	Bucket:        "mitstack-backups",            // the binding's bucket output
	Region:        "fr-par",                      // its bucketRegion output
	Endpoint:      "https://s3.fr-par.scw.cloud", // its bucketEndpoint output
	LeaseResource: "scaleway.backup-bucket",      // the requirement the key is leased from
}
```

The region and the endpoint come from the binding's plain outputs, because
the leased key carries neither.

Only a cluster that hosts the platform takes snapshots. The engine binds an
optional bucket whenever one resource meets the requirement, so a cluster that
hosts no platform may still hold one. The block ignores that binding without
reading its outputs: the cluster gets no snapshot Job and no lease, and its
subscribe goes through. On a hosting cluster the block refuses a binding
missing an output, or an endpoint that is no https address of a host alone.
A plane that leaves `Snapshots` at zero saves no snapshot and renders
no lease.

### How each run gets the bucket's key

Each snapshot Job's pod starts with an init container, a container that runs
to its end before the snapshot starts. It runs
`cluster-tokens.sh bucket-lease` from the tools image, with the report token
in `mitstack-node` as its bearer:

1. It calls `POST /v1/cluster-leases` with the body
   `{"resource": "scaleway.backup-bucket", "want": {"hours": 1}}`. Kubernetes
   ends a run after 30 minutes, its `activeDeadlineSeconds`, so an hour
   outlasts any run.
2. On a 200 answer it checks that `credential.accessKey` and
   `credential.secretKey` are there, and that `expiresAt` lies in the future
   and no more than the hour asked plus five minutes ahead.
3. It writes the two halves as the files `accessKey` and `secretKey`,
   readable by the pod's user alone, into a memory-backed volume. The snapshot
   container reads them from there. The files stay in memory until Kubernetes
   removes the finished pod, which it keeps as the Job's history, and the key
   in them expires within the hour.

A call that meets no answer, or a 408, 429, 500, 502, 503 or 504, is made again
every 15 seconds for the first ten minutes. Any other answer, or the last
attempt's, fails the init container with the status, the resource and the
platform's message, such as
`the platform answered 409 to the lease of scaleway.backup-bucket: ...`. The
Job then starts the pod again up to twice, and the next hourly run tries
afresh. The node report carries the end of the failed init container's
message as the CronJob's newest failure, as
[the section on a failed kit Job](#how-the-report-carries-the-reason-a-kit-job-failed)
describes.

`components.Lease` renders this container and the telemetry lease job's
container alike, so both leases share one shape.

### What the Jobs do

`Plane.Release` carries the component `cluster-snapshots` into the
`mitstack-node` namespace, rendered by `components/snapshots.go`. Each Job
runs `components/snapshots/scripts/snapshot.sh` once an hour, at a minute
drawn from the subscription so clusters sharing a bucket write at different
times.

| Job | How it takes the snapshot | Prefix in the bucket |
|---|---|---|
| `mitstack-etcd-snapshot` | Runs on a control-plane node and asks its etcd member through Talos, with a Talos identity that holds `os:etcd:backup` alone | `etcd/<subscription>/` |
| `mitstack-openbao-snapshot` | Logs in to OpenBao with its own service account through the `cluster-snapshot` role and reads a raft snapshot, the copy of OpenBao's storage. Only a cluster that runs OpenBao renders it | `openbao/<subscription>/` |

Each Job writes its snapshot as `<prefix><time>.snapshot`, such as
`etcd/sub_000000000000/20261201T150500Z.snapshot`, signed with the bucket's
key. Once the write succeeds, it deletes its own snapshots older than 90 days
and leaves every other object alone. The kit does not check the bucket's
versioning. A `scaleway.backup-bucket` turns it on, so a deleted snapshot stays
as a hidden version until the bucket's own lifecycle rule removes it. On a
bucket without versioning, the deletion is final.

The gateway's bootstrap script restores an etcd snapshot through
`Bootstrap.Args`, as the `etcd` row of the package table says. A new OpenBao
opens a raft snapshot only with the original seal key, which a hosting install
commits as `openbao-seal-key.asc`.

A write the bucket refuses fails the Job. The last line of its log names the
bucket's status and error code, such as
`the bucket answered 403 to PUT etcd/sub_000000000000/20261201T150500Z.snapshot: AccessDenied`,
and the node report carries that line as the CronJob's newest failure.

OpenBao's init Job writes the `cluster-snapshot` policy and role when it first
initialises OpenBao. On a cluster whose OpenBao a kit release before 0.172.0
initialised, OpenBao's setup Job writes them once its owner has handed it the
root token, as [How OpenBao's policies and roles are kept](#how-openbaos-policies-and-roles-are-kept)
explains. Until then the OpenBao snapshot Job fails at its login every hour,
naming OpenBao's error.

## How a cluster runs Harbor

This section is for a block author who gives a cluster its own image registry,
and for an engineer who changes it. An image registry stores container images,
the packaged programs a cluster's pods run, and serves them to whoever pulls
them. Harbor is that registry. A cluster runs it only when its configuration
switches it on, and the switch is off by default.

The section uses these terms, each in mitstack's sense:

- mitstack is the platform that runs apps on infrastructure that blocks build.
  The platform is its control plane, the service that calls each block.
- A block is a unit of infrastructure an app subscribes to, such as a cluster
  or a bucket. Its operator is the program the platform calls to build, read
  and delete it, and a block author writes that operator. The platform's calls
  include a subscribe, which builds or updates the block for a request, and a
  validate, which asks the block what a subscribe would do, and what would stop
  it, before anything is written.
- talos-cluster-kit, this repository, renders what a Talos cluster runs and
  builds its servers. Talos is a Linux system made only to run Kubernetes, and
  the servers are rented from Hetzner, a German hosting provider. block-kit is
  a separate library a block's operator is built on. Its handler takes the
  platform's calls and hands them to the block's own code.
- A block's manifest is the file in which it declares the resources it creates
  and its requirements. Each resource has a type from the platform's catalogue
  of types, and a type lists the inputs a request may set, with the values each
  input allows.
- A requirement is a resource of a given type that the block needs from
  another block, such as a bucket.
- A binding pairs a requirement with the resource that meets it. Its outputs
  are the values the providing block reports about that resource, such as the
  bucket's name.
- A subscription is one app's or org's use of a block, and its id names it. Its
  request is what the platform hands the block on each call: the inputs the
  subscriber set and the bindings.
- An observer is the block's code that reads one declared resource when the
  platform asks, and answers present, absent or unknown, with the resource's
  outputs. A block reports each resource it creates with an identity, a small
  map of keys that tells that resource apart from others of its type.

### What the block hands the kit

A block builds its cluster through `controlplane.Plane`, talos-cluster-kit's
description of one cluster that the block fills in on each call, as
[How a block drives the Cloud control plane](#how-a-block-drives-the-cloud-control-plane)
explains. To switch Harbor on, the block sets the plane's field `Plane.Harbor`
to a `components.HarborInputs`, the struct holding the values only the block
knows. It names the address Harbor serves at and, when the block has one, the
bucket Harbor keeps its image layers in.

The bucket is object storage, an S3-compatible store of files that
talos-cluster-kit neither creates nor deletes. The block declares a
requirement for it in its manifest, and mitstack meets that requirement with a
bucket resource another block provides. Here the requirement is named
`registry-bucket`, and its type is one whose resources report the outputs
`bucket`, `bucketRegion` and `bucketEndpoint`, such as
`scaleway.backup-bucket`, the type the cluster's snapshots require:

```yaml
requires:
  - {name: registry-bucket, type: scaleway.backup-bucket}
```

mitstack hands the bucket's outputs to the block as the request's binding, and
the block copies them into the struct. The field `LeaseResource` names that
same requirement. A lease is the platform's grant of an access key and secret
key for the bucket, the S3 credentials, that stop working after a set number
of hours. A pod in the cluster asks the platform for one with the cluster's
report token, as
[How each run gets the bucket's key](#how-each-run-gets-the-buckets-key)
explains. Here `plane` is the block's `controlplane.Plane` for the request:

```go
plane.Harbor = &components.HarborInputs{
	Host:          "registry.example.com",           // the address Harbor serves at
	Bucket:        "registry-layers",                // the binding's bucket output
	Region:        "nl-ams",                         // its bucketRegion output
	Endpoint:      "https://s3.storage.example.com", // its bucketEndpoint output
	LeaseResource: "registry-bucket",                // the requirement the key is leased from
}
```

A block with no bucket bound leaves `Bucket`, `Region`, `Endpoint` and
`LeaseResource` empty, and Harbor keeps its layers on the cluster's own disks,
as [Harbor on the cluster's disks](#harbor-on-the-clusters-disks) explains.
`HarborInputs.OnDisk` reports that case. The kit refuses inputs that set some
of those four fields and leave others empty, since such a bucket cannot be
reached.

A block built on `operator/robotcluster`, the module of this repository for a
cluster whose worker is a dedicated Hetzner server, does not fill this struct
itself. That block returns only Harbor's host and the requirement's name, and
the module fills the struct from the binding, as
[How a block offers Harbor's registry](#how-a-block-offers-harbors-registry)
shows.

The requirement is the block's to choose. `Plane.Snapshots` switches on the
cluster's backups of its etcd and OpenBao data to a bucket, and names a
requirement of its own. Harbor may name that same requirement, so Harbor and
the snapshots share one bucket's key, or another one.

Harbor runs only on
[a cluster that hosts the platform](#how-a-cluster-that-hosts-the-platform-boots),
one that runs mitstack's own control plane. Such a cluster runs the hosting
set, the extra components [What the hosting set runs](#what-the-hosting-set-runs)
lists, and Harbor needs three of them:

- Traefik, the web entry point that serves HTTPS traffic.
- cert-manager, which gets Traefik's certificates.
- External Secrets, which writes Secrets from a store or a generator. A Secret
  is the Kubernetes object that holds a password or a key.

Harbor also needs CloudNativePG, which runs Postgres clusters and which every
cluster runs. On a cluster without the hosting set, the kit refuses to build
the release and names each component Harbor lacks, and the robot cluster
module refuses the request too. A nil `Plane.Harbor` renders nothing
of Harbor.

### What the cluster runs

`Plane.Release` builds the release, the components one talos-cluster-kit
version runs on a cluster. The block commits the release to the cluster
repository, the GitHub repository each cluster has of its own. Argo CD is a
tool that runs in the cluster and keeps the cluster's objects the same as the
files in a Git repository. An Application is Argo CD's record of one
component: which folder of the repository holds its files, and which cluster
receives them. Each component has an Application of its own, as
[How a running cluster takes a release's components](#how-a-running-cluster-takes-a-releases-components)
explains. With Harbor on, the release carries the component `harbor`. A chart
is a packaged set of Kubernetes templates that Helm, the Kubernetes package
tool, fills in with values. `components/harbor.go` renders the component from
the Harbor chart and from `components/harbor/setup.yaml`. A namespace is a
named group of Kubernetes objects that keeps their names and rights apart from
other groups'.

1. Harbor 2.15.4 runs in namespace `harbor`, with three copies of each of its
   five parts, except that Harbor on the cluster's disks runs one copy of the
   registry, as item 6 says:
   - Harbor's core service answers Harbor's API and its logins. It is a part of
     Harbor and has nothing to do with mitstack's core layer.
   - The portal serves Harbor's web pages.
   - The registry is the part that stores and serves image layers. Its copies
     run under the Deployment `harbor-registry`, the Kubernetes object that
     keeps a set number of identical pods running. Below, "the registry" means
     this part, and "Harbor" means the whole install.
   - The job service runs Harbor's background tasks.
   - The scanner is Trivy, the vulnerability scanner Harbor ships. It runs
     under the StatefulSet `harbor-trivy`, the Kubernetes object that keeps a
     set number of pods running, each with its own name and its own scratch
     space. Harbor's core service registers it as Harbor's default scanner at
     each start.

   The copies spread over the locations, the Hetzner sites in
   `controlplane.Locations` that the cluster's nodes run in. Each part's
   spread constraint lets the count of its copies in any two locations differ
   by one at most, so a cluster of three locations runs one copy in each, and a
   cluster of one location runs all three copies there. The constraint of each
   Deployment counts the copies of one version alone, so a rollout also ends
   with one in each location. Over three locations,
   `components.HarborAcrossZones` adds `minDomains: 3` to each part's
   constraint, so the third copy waits for a lost location and starts again
   there. Each Deployment then stops one copy before it starts the next, with
   `maxSurge: 0` and `maxUnavailable: 1`, for which the chart offers no
   setting. A rollout while a location is down therefore replaces the two copies
   that serve and leaves only the third waiting. The scanner is no Deployment,
   and its two old copies may serve on until the location returns. Kubernetes
   and Argo CD report the rollout as unfinished until then. A
   drain moves a node's pods elsewhere before the node is stopped or replaced. A
   PodDisruptionBudget for each part allows a drain to stop one copy at a time,
   so each part keeps at least two copies running through it. Beside the five
   parts, Harbor runs a Redis of three servers, as
   [the section on Redis](#how-argo-cds-and-harbors-redis-keep-running)
   describes.
2. Traefik serves it at the host, on a certificate cert-manager gets from
   Let's Encrypt.
3. Its Postgres database is a CloudNativePG cluster of three instances, one in
   each of three locations. An instance keeps its data on its node's own disk,
   so one that lost its node comes back only as a new instance with a new
   volume. That instance also waits for the lost location, since a volume made
   elsewhere would hold it beside another instance for good.
4. External Secrets generates each password and key Harbor reads inside the
   cluster, so the cluster repository holds none. The chart keeps two of the
   scanner's settings in a Secret of their own, `harbor-trivy`. Its key
   `redisURL` holds the addresses of the three Sentinels of Harbor's Redis,
   which carry no password, and its key `gitHubToken` is empty. The cluster repository
   holds no Secret with data, so `harborScanner` in
   `components/harbor_scanner.go` drops that Secret and sets both settings as
   plain values in the scanner's environment.
5. The scanner downloads its vulnerability databases from `mirror.gcr.io` and
   `ghcr.io`, the registries the chart names in its settings
   `SCANNER_TRIVY_DB_REPOSITORY` and `SCANNER_TRIVY_JAVA_DB_REPOSITORY`.
   Cilium carries the cluster's pod traffic and lets a pod reach only what a
   Cilium policy allows it. The policy `mitstack-harbor-flows` lets the
   scanner reach each of those registries on port 443, and
   `pkg-containers.githubusercontent.com`, the host `ghcr.io` sends a layer's
   download to. It reaches no other host, so it scans offline: it checks an
   image against the databases it holds and asks no outside service about a
   package.
6. With a bucket, its image layers sit in the bucket under the prefix
   `harbor/<subscription>/`, where `<subscription>` is the cluster's
   subscription id, the plane's field `Plane.Subscription` that the block
   already sets, so clusters sharing a bucket keep their layers apart. With
   none, they sit on a volume on one node's disk, and the registry runs one
   copy, as the next section explains.
7. Only Harbor's admin may create a project, and no project is meant to be
   public. Of the Jobs described below, the library Job deletes the one
   project Harbor creates public, and the hourly check fails while any project
   reads public. A project is
   Harbor's unit that groups image repositories and says who may push to and
   pull from them, and a public project lets anyone pull from it without an
   account. Harbor's admin is its built-in account `admin`, whose password the
   Secret `harbor-admin` holds. The restriction is Harbor's setting
   `project_creation_restriction` set to `adminonly`. Harbor's core service
   reads it from its environment variable `CONFIG_OVERWRITE_JSON`, and while
   that variable is set Harbor refuses every settings change through its API,
   so no one can lift the restriction. Harbor's own source, the repository
   goharbor/harbor at v2.15.4, declares the setting in
   `src/lib/config/metadata/metadatalist.go`, line 115, and applies the
   variable in `src/controller/config/controller.go`, lines 272-286.

While Harbor is on, every gateway keeps a copy of each image Harbor's own pods
start, beside the release's other images. A gateway is the Hetzner Cloud
server, a virtual machine, in each location that gives the nodes their only
route out, and a node pulls images only through it, as [How the gateways are kept](#how-the-gateways-are-kept)
explains.

### Harbor on the cluster's disks

A cluster whose block binds no bucket still runs Harbor, so a cluster can host
its own images before its owner has any object storage. `Set.Harbor` in
`components/harbor.go` takes inputs that name no bucket, and
`harborOnDisk` in `components/harbor_disk.go` changes the chart's registry.
The render then differs from one with a bucket in four ways:

1. The release adds the volume claim `harbor-registry` in namespace `harbor`,
   asking 5 GiB. A volume claim is a pod's request for disk space, which
   Kubernetes fills with a volume. The claim names the storage class
   `local-path`, the kind of disk it gets, which the local path provisioner
   serves: the program that makes each such volume as a directory on a node.
   5 GiB is the size each of Harbor's database instances asks, and the chart's
   own default for the registry's volume.
2. The registry's configuration stores layers under `/storage`, where its pod
   mounts the claim, in place of the bucket. Harbor's core service reports the
   storage as `filesystem`.
3. The Deployment `harbor-registry` runs one copy, with the update strategy
   `Recreate`, which stops the old pod before it starts the new one. A
   `local-path` volume is a directory on one node's disk, so only one pod on
   that node can mount it.
4. The registry reads no bucket key. The release holds no key Job, no Secret
   `harbor-bucket-key`, and no flow from the registry to a bucket's endpoint.

The claim behaves as [Where a claim keeps its data](#where-a-claim-keeps-its-data)
describes. The registry stays on the node that first ran it, its layers are
lost with that node's machine, and the class enforces no size, so the registry
can write past 5 GiB until the node's disk is full. While that node is
drained, the registry is down, and Harbor serves no image. When the kit removes
that node, its removal Job releases the claim, as
[What happens to a claim on the worker's local volume](#what-happens-to-a-claim-on-the-workers-local-volume)
describes. Argo CD then makes the claim anew, empty, on another node. Harbor
still lists each image it held, but serves none of their layers until someone
pushes each image again, which an app's build pipeline does on its next run.
This follows from the code and the provisioner's documented behaviour. No
cluster has drained or removed that node to show it.

Binding a bucket to the requirement later renders Harbor as a cluster with a
bucket has it. The block's next subscribe or update after the binding renders
the key Job, the Job that leases the bucket's key and that
[The Jobs that keep it fresh](#the-jobs-that-keep-it-fresh) describes, and the
bucket's storage. The new release no longer holds the claim, so Argo CD prunes
it, deleting the object from the cluster. A class's reclaim policy says what
Kubernetes does with a volume once its claim is gone, and this class's is
`Delete`, so the claim's directory is then removed from the node. The images stored on the
disk are not copied into the bucket, so each must be pushed again.

### The Jobs that keep it fresh

A Job is the Kubernetes object that runs a pod until it ends, and a CronJob
starts a Job on a schedule. Three CronJobs renew Harbor's key and its pull
account, and check what Harbor serves. Harbor on the cluster's disks has no
key, so it runs only the second and third:

| Job | When | What it does |
|---|---|---|
| `mitstack-harbor-bucket-key` | Once each run period, `harborKeyRunHours` in `components/harbor.go`, 6 hours | Leases the bucket's key for `harborLeaseHours`, 14 hours, in an init container that `components.Lease` renders and that runs the lease script `controlplane/scripts/cluster-tokens.sh`. It writes the key and its expiry to the Secret `harbor-bucket-key`, which the registry reads, the expiry in the annotation `mitstack.dev/lease-expires-at`, and restarts the registry onto the key |
| `mitstack-harbor-pull-account` | Twice a day | Creates the pull account, a robot account that may pull from every project and lives a day. A robot account is Harbor's account for a program rather than a person, with a generated secret. The Job writes the account as the Secret `harbor-pull-account`, and deletes its own expired accounts |
| `mitstack-harbor-check` | Every hour | Signs in as Harbor's admin and pushes an image made of one empty layer into the private project `mitstack-check`, which it creates when missing, then pulls it back with the pull account. It fails when an anonymous pull succeeds or when any project reads public. Otherwise it writes the pushed image's digest, the sha256 hash that names the image's exact content, as its container's termination message, the text Kubernetes keeps on a pod once a container ends |

Two constants in `components/harbor.go` set the key's hours: the run period
`harborKeyRunHours`, 6 hours, and the margin `harborKeyMarginHours`, 2 hours.
The margin is the least time a key still has left when the run that replaces
it starts, which leaves that run time to lease, write and restart. The lease,
`harborLeaseHours`, is two run periods and the margin, 14 = 2 × 6 + 2. Take a
key leased at hour 0, and suppose the run at hour 6 fails. The run at hour 12
then starts while that key still has 14 − 12 = 2 hours left. block-kit's `contract.MaxLeaseLife`
is 24 hours, and the platform refuses a lease that runs longer, so 14 fits.

A failed run reaches the node report as the CronJob's newest failure. The node
report is the record of its own state that the cluster sends the platform, as
[What the node report carries](#what-the-node-report-carries) explains.

### How the cluster admits Harbor's images

The registry policy `mitstack-restrict-image-registries` admits a pod only
when each of its images sits under a listed registry. On a cluster that runs
Harbor, the list also holds Harbor's own address, taken from the cluster's
Harbor setting. The policy's refusal then names Harbor's address beside
`ghcr.io/mitstack-eu/` and mitstack's registry in Amazon ECR.

The kit's `controlplane` package renders the components a cluster runs and
commits them to a Git repository. Argo CD, the tool that applies that
repository to the cluster, then applies them. One such commit of the whole
set is a release. The package adds Harbor's address to the policy through
`Set.WithHarborRegistry` in `components/harbor.go`. It does so when it first
builds the cluster and in every later release, so an upgraded cluster and a
new one hold the same policy.

### How an app's namespace gets Harbor's pull login

A pod outside namespace `harbor` pulls from Harbor through a copy of the
Secret `harbor-pull-account`, which holds the pull account the second Job
above writes. External Secrets, the cluster component that copies a Secret
from where it is kept to where it is used, makes each copy in the pod's own
namespace. A ClusterExternalSecret is the External Secrets object that makes
the same copy in every namespace matching a label. The ClusterExternalSecret
`harbor-pull-account` says which namespaces get one: each namespace labelled
`mitstack.dev/harbor-pull: "true"`. In each such namespace, External Secrets
creates an ExternalSecret, its object for one copy. That ExternalSecret writes
the copy, also named `harbor-pull-account`, and refreshes it every 15 minutes,
well inside the day the pull account lives.

Every ExternalSecret reads the original through the ClusterSecretStore
`mitstack-harbor-pull-reader`, the External Secrets object that says where a
Secret is read from and with which login. The store serves only namespaces
that carry the label. A service account is the identity a program in the
cluster acts as, and the store's service account may read that one Secret in
`harbor` and nothing else. Kyverno's signature check acts as the service
account `mitstack-signature-logins` in namespace `kyverno` when it signs in to
a registry. That account may read the Secret too, so the signature policy
checks an image in Harbor with the same login.

talos-cluster-kit labels no app's namespace itself. For an app's pods to pull
from Harbor, the block that gives the app its namespace and service account
must label that namespace. For an app the kube-app-deploy block runs, that
block is the k3s-app-slice block, which creates the namespace and the app's
service account `app`. It must also list the copy `harbor-pull-account` in the `imagePullSecrets` of the
app's service account, the field that names the Secrets a pod pulls its
images with. `components/harbor/setup.yaml` renders the store and the
ClusterExternalSecret, and `components.HarborPullLabel` names the label.

### What runs in each sync

A sync is one pass in which Argo CD brings an Application's objects in line
with the repository, and the first sync is the install. A hook is an object
Argo CD creates at a set point of a sync instead of keeping it in step with the
repository, and its annotation `argocd.argoproj.io/hook` names that point. A
`Sync` hook runs while Argo CD applies the component's objects, and a
`PostSync` hook runs once every object reads healthy. A sync wave, the number
in an object's annotation `argocd.argoproj.io/sync-wave`, orders the objects
within that: Argo CD applies the lowest wave first and starts the next only
once every object and hook of the one before is in place and healthy. An
object with no wave sits in wave 0.

Argo CD runs three more Jobs as hooks in each sync of Harbor's Application,
`component-harbor`, and only the second and third for Harbor on the cluster's
disks. Each of these Jobs carries the deletion policies `HookSucceeded`, under
which Argo CD deletes the Job once it succeeds, and `BeforeHookCreation`, under
which it deletes a Job left from an earlier sync before it creates the next.

The registry's claim, which only Harbor on the disks has, is no hook. It sits
in wave 0 with the registry, since a `local-path` claim gets its volume only
once a pod that mounts it is scheduled.

1. `mitstack-harbor-bucket-key-sync` runs the same pod as the CronJob
   `mitstack-harbor-bucket-key`, plus the environment variables
   `LEASE_KEY_SECRET` and `LEASE_KEY_KEEP_HOURS`, which let it keep a key that
   lasts. It runs before any of Harbor's parts starts. It is a
   `Sync` hook in sync wave -1. The namespace `harbor`, the Secret
   `harbor-bucket-key`, and the key Job's ServiceAccount, Role and RoleBinding
   sit in wave -2. Those three give the Job's pod an identity in the cluster
   and the rights it needs there. Every other object of the component,
   the registry among them, sits in the default wave 0. Argo CD applies wave 0
   only once the Job has ended, so the registry starts on a key and need not
   wait up to a run period for the first scheduled run.
2. `mitstack-harbor-library` is a `PostSync` hook, which runs once every object
   reads healthy. It deletes the project `library`, and succeeds once Harbor
   holds no project of that name. Harbor's database migration creates
   `library` public at its first start, in goharbor/harbor's
   `make/migrations/postgresql/0001_initial_schema.up.sql`, lines 80-81 and
   119-120 at v2.15.4, and no setting changes that. A `library`
   that holds an image stays, and the Job fails naming it.
3. `mitstack-harbor-pull-account-sync` is a `PostSync` hook too. It runs the
   same pod as the CronJob `mitstack-harbor-pull-account`, plus the
   environment variable `MITSTACK_PULL_KEEP_EXISTING`, which lets it keep an
   account that exists. The first pull account therefore need not wait up to
   half a day for that CronJob's first run.

The two CronJobs set none of these variables, so a scheduled run never keeps
what it finds and always renews the key or the account.

A later sync runs the same Jobs again, all three with a bucket and the second
and third on the disks, and changes nothing that is in place:

- The key sync Job's lease asks for no key while the Secret
  `harbor-bucket-key` holds one with more than 8 hours left, as the Secret's
  annotation `mitstack.dev/lease-expires-at` records. The Job then writes
  nothing and restarts nothing. These 8 hours are the hours to keep,
  `harborKeepHours` in `components/harbor.go`: the run period and the margin,
  8 = 6 + 2. A key a sync keeps therefore still has more than 2 hours left when
  the next scheduled run starts. That run leases a new key whatever the kept
  one has left, so a key a sync keeps is replaced at most one run period
  later. A key a run has just leased
  has 14 hours left, more than 8, so a sync right after a run keeps that key.
  The lease script `controlplane/scripts/cluster-tokens.sh` refuses hours to
  keep that are not fewer than the lease's hours. A key the Job does write
  restarts the registry only when the registry is already deployed.
- The pull account sync Job exits without creating an account while the Secret
  `harbor-pull-account` exists. The CronJob `mitstack-harbor-pull-account`
  renews the account twice a day, so a sync need not.

The key Job is no `PreSync` hook. A `PreSync` hook runs before Argo CD applies
any object, so at the install the namespace, the Secret and the service
account the Job needs would not exist yet. These passages of Argo CD v3.5.5,
the version the cluster runs, set out the order this relies on:

| Source | What it says |
|---|---|
| [Sync phases and waves](https://github.com/argoproj/argo-cd/blob/v3.5.5/docs/user-guide/sync-waves.md), the hook table | "`Sync`: Executes after all `PreSync` hooks completed and were successful, at the same time as the application of the manifests." and "`PostSync`: Executes after all `Sync` hooks completed and were successful, a successful application, and all resources in a `Healthy` state." |
| The same page, on waves | "Hooks and resources are assigned to wave 0 by default. The wave can be negative, so you can create a wave that runs before all other resources." |
| The same page, on combining waves and hooks | Argo CD orders by phase, then wave, then kind, then name. "First Argo CD determines the number of the first wave to apply. This is the first number where any resource is out-of-sync or unhealthy. It applies resources in that wave. It repeats this process until all phases and waves are in-sync and healthy." |
| [`gitops-engine/pkg/sync/sync_context.go`, lines 573-596](https://github.com/argoproj/argo-cd/blob/v3.5.5/gitops-engine/pkg/sync/sync_context.go#L573-L596) | "if (a) we are multi-step and we have any running tasks, or (b) there are any running hooks, then wait...", so no later wave starts while the key Job runs. Lines 660-664 then apply only the tasks of the current phase and wave |

#### When the library Job fails

A `library` that holds an image fails the library Job, and with it the sync
operation of `component-harbor`. The Application's retry, set in
`rollout/application.yaml` in this repository, the template every component's
Application is rendered from, starts the sync again without end, after 30
seconds at first and doubling to at most five minutes. A failed Job stays,
since `HookSucceeded` deletes only a Job that succeeded, and under
`BeforeHookCreation` "any existing hook resource is deleted before the new one
is created"
([Sync phases and waves](https://github.com/argoproj/argo-cd/blob/v3.5.5/docs/user-guide/sync-waves.md)).
A retry therefore runs a new library Job, which fails the same way until
someone deletes the images in `library`. No cluster has yet been watched
through such a retry.

The Application still reads Healthy and Synced through this. Synced says its
objects match the repository, and is apart from the result of its last sync
operation, which reads failed. Healthy holds because Argo CD leaves hooks out
of an Application's health
([`controller/health.go`, line 30](https://github.com/argoproj/argo-cd/blob/v3.5.5/controller/health.go#L30)).
A node rollout, the Job that upgrades the nodes one location at a time as
[How the rollout Job gives each node the release](#how-the-rollout-job-gives-each-node-the-release)
explains, waits for every component Application to read Healthy and Synced,
and therefore goes ahead. The failure shows in the node report in two places:
the Application's failed sync operation, and the library Job's newest failed
pod, whose last line names `library`. This is the intended signal. The images
in `library` belong to whoever pushed them, so talos-cluster-kit fails where
the person who runs the cluster sees it instead of deleting them.

On a fresh cluster, `library` is public from the first start of Harbor's core
service until the library Job deletes it, since Harbor creates it public and
the Job runs only once every object reads healthy. How long that takes is
unmeasured. `library` is empty through it, since Harbor's admin is its only
user and so the only account that may push to it. An hourly check that runs
inside that window fails, naming `library`. A public project at any later time
fails the hourly check too, which changes nothing in Harbor, so the project
shows as a failure in the node report instead of being made private quietly.

### How a listed repository pushes to Harbor

A GitHub repository listed in the field `Pushers` pushes images to Harbor from
a workflow run of its main branch, with a login that ends with the run. The run
holds no stored password.

There is one list, and a block sets it in one of two places. A block that fills
`components.HarborInputs` itself, as
[What the block hands the kit](#what-the-block-hands-the-kit-2) shows with
`plane.Harbor`, sets its field `Pushers`. A block built on
`operator/robotcluster` sets `Pushers` in the `HarborRequest` it returns
instead, as
[How a block offers Harbor's registry](#how-a-block-offers-harbors-registry)
shows, and the module copies that list into `HarborInputs`.

Each entry is a `components.HarborPusher`, which names the repository by its
numeric GitHub id and the Harbor project it pushes to. GitHub's API returns the
id as `id` from `GET https://api.github.com/repos/<owner>/<name>`. The id stays
the same when the repository is renamed, which its name does not:

```go
plane.Harbor.Pushers = []components.HarborPusher{
	{Repository: "123456789", Project: "shop"}, // a repository's GitHub id, and its project
}
```

`Repository` must be the numeric id, and the kit refuses `<owner>/<name>` and a
repository listed twice. It also refuses a project name Harbor would refuse: a
name holds at most 255 characters, lower-case letters and digits, which `.`,
`_` or `-` may join one at a time. An empty list, the default, renders no route
to OpenBao and leaves its Harbor secrets engine, described below, with no
Harbor account.

A run logs in at OpenBao, the cluster's secrets store. OpenBao is reached at
Harbor's own host, `https://<host>`, which is the address the run logs in at.
OpenBao checks the token GitHub gives the run, and hands back a Harbor robot
account, an account Harbor makes for one program, that pushes to the
repository's project for ten minutes:

1. The run asks GitHub for a token addressed to `https://<host>` and posts it
   to `/v1/auth/jwt/login` with the role `github-<id>`. OpenBao takes the
   token only when GitHub's issuer `https://token.actions.githubusercontent.com`
   signed it, it names the repository's id, the branch `refs/heads/main` and
   the event `push`, and it is addressed to Harbor's host. So a run started
   by any other event on main, such as `pull_request_target`, which may run a
   fork's code, gets no login. The kit does not also bind `job_workflow_ref`,
   the workflow file a run comes from, since a repository may rename its
   workflow. The login lasts fifteen minutes.
2. The run reads `/v1/harbor/creds/github-<id>`. OpenBao's Harbor secrets
   engine, the plugin `vault-plugin-secrets-harbor`, makes a robot account that
   pulls from and pushes to the project, and deletes it after ten minutes.
3. The run logs in to Harbor with the robot account, pushes, and posts to
   `/v1/auth/token/revoke-self` to end its OpenBao login early.

Traefik, the cluster's web entry point, forwards those three paths alone to
OpenBao, through the Ingress `openbao-public` in namespace `openbao`. Any other
OpenBao path at Harbor's host reaches Harbor instead. Traefik calls OpenBao's
active member over TLS, and checks its certificate against the cluster's own
certificate authority in the ConfigMap `openbao-ca`, through the
ServersTransport `openbao-public`. The route takes the certificate Harbor's
Ingress loads for the host, since Traefik picks a certificate by the host name
a caller asks for. The network policy `mitstack-harbor-openbao-flows` lets
Traefik and the engine account CronJob reach OpenBao, OpenBao reach GitHub's
issuer to read its signing keys, and OpenBao's engine reach Harbor's core.

The pieces in the cluster, and what keeps each:

| Piece | What keeps it |
|---|---|
| The engine binary | The tools image, the kit's image that carries the programs its Jobs run, builds it from the source commit `tools/harbor-engine.env` pins, and the build fails unless its sha256 is the one pinned beside it. Each OpenBao member copies it from the tools image into its plugin directory `/openbao/plugins` before it starts, through the init container `harbor-engine`. |
| The engine's registration and mount | The OpenBao setup Job, which writes OpenBao's policies and roles every hour, registers the engine in OpenBao's catalog by the pinned hash and version and mounts it at `harbor/`. A mount running another version, or one made with no version, is moved to the pinned one. The earlier version's catalog entry is deleted, but a mount made with no version keeps its unversioned catalog entry, since the Job did not register it. Two more Jobs register the engine around each rollout of OpenBao's members, as [How a rebuilt engine reaches OpenBao's members](#how-a-rebuilt-engine-reaches-openbaos-members) describes. |
| GitHub's login | The setup Job enables OpenBao's `jwt` login, trusting GitHub's issuer, and writes for each listed repository the login role `github-<id>`, the policy `harbor-push-<id>` that reads only `harbor/creds/github-<id>`, and the engine role `github-<id>`. It deletes the three for a repository no longer listed. |
| The engine's own Harbor account, which the engine makes each run's robot account with | The engine account CronJob, `mitstack-harbor-engine-account` in namespace `harbor`, which runs at half past each hour. Its run creates each listed project Harbor lacks, as a private project. The listed projects are the Harbor projects the field `Pushers` names, as [How a listed repository pushes to Harbor](#how-a-listed-repository-pushes-to-harbor) sets out. The run has Harbor scan each image pushed to a listed project, through Harbor's project setting `auto_scan`, and turns that setting on for a listed project an earlier run created without it. It then makes the robot account `mitstack-engine-<hash>`, named by a hash of the listed projects, and writes it to OpenBao's `harbor/config`, unless OpenBao already holds that account and Harbor still takes it. The run asks the engine to check the account it holds against Harbor, and replaces an account Harbor refuses. The engine gives the same refusal when it cannot reach Harbor, so a run then replaces the account each hour and ends red until Harbor is reachable again. When OpenBao could not start the engine, OpenBao still keeps the engine's account, so that run fails with OpenBao's reason and changes nothing. The account may list Harbor's robots, and create and delete robots only in the listed projects. Each run deletes the engine's other accounts. With an empty list, the run deletes all of the engine's accounts and never calls OpenBao. |

The engine account CronJob logs in to OpenBao through the Kubernetes role
`harbor-engine-account`, whose policy reads and writes `harbor/config` alone.
It runs on its schedule rather than as an Argo CD sync hook, a Job Argo CD
runs each time it applies the cluster's configuration, since a hook that ran
before the setup Job's first run would find no role to log in through. Until the CronJob's first run, a workflow run's read of
`harbor/creds/` fails, as the engine holds no account to make robots with.

Listing a repository changes OpenBao's configuration, so each OpenBao member
restarts once, one at a time. While the list holds a repository, each kit
release that changes the tools image restarts the members again, since the
init container names that image. Emptying the list, or switching Harbor off,
has the setup Job delete every login role and policy, the engine roles, the
catalog entries of the engine's running version and of the pinned one, the
engine's mount, and last the `jwt` login itself. The setup Job
enables the `jwt` login before it registers the engine, so a run that ends
partway always leaves the login for the next run to find and finish from.
Emptying the list also has the engine account CronJob delete the engine's
accounts in Harbor at its next run.

A present registry reports how a run logs in and where, as
[How a block offers Harbor's registry](#how-a-block-offers-harbors-registry)
lists. The scripts are `components/harbor/scripts/engine-account.sh` and
`openbaoinit/scripts/openbao-setup.sh`, and `components/harborengine.go`
patches OpenBao's members.

#### How a rebuilt engine reaches OpenBao's members

A rebuild of the tools image can change the engine's binary while its version
stays the same. OpenBao starts the engine only when the binary's SHA-256 is
the one its catalog holds. It compares the two on each member that starts, and
on the old and the new active member when another member takes over. A running
engine keeps running when the catalog alone changes. So the new hash must be in
the catalog before the first member restarts with the new binary.

While the list holds a repository, `Release.Files` adds two Argo CD PostSync
hooks to OpenBao's file, on either side of the rollout Job that
[How OpenBao's members take a new revision](#how-openbaos-members-take-a-new-revision)
describes:

1. `mitstack-openbao-engine-register` writes the pinned hash into the catalog.
2. `mitstack-openbao-rollout` moves the members one at a time, and each starts
   the new binary against the new hash.
3. `mitstack-openbao-engine-settle` registers the hash once more, moves a mount
   of another version to the pinned one, and asks each member for the engine's
   help page. OpenBao serves that page only while the engine runs on the member
   asked.

When every member answers, nothing is reloaded. When the engine is stopped on
a member, the settle Job reloads it on all three and asks again. A try fails
when a member's engine still does not answer, or is not the pinned one, and
names that member. Kubernetes starts up to four more tries, 10, 20, 40 and 80
seconds after the one before. So a settle Job that succeeded shows that every
member ran the pinned engine, unless OpenBao mounted no engine yet.

Argo CD deletes both Jobs once they succeed. It lists a hook it finds on the
cluster among the objects of OpenBao's Application, and the read-back refuses an
object the release does not state. A Job that failed stays, so read why with
`kubectl -n mitstack-node logs job/mitstack-openbao-engine-settle`. The
Application's `status.operationState.syncResult` keeps how each hook of the last
sync ended.

A register Job that fails ends the sync, so the rollout Job moves no member, and
Argo CD tries the sync again without a limit. A sync that stops after the
register Job stops no engine by itself, and the next sync runs all three Jobs
from the start. The register and settle Jobs log in through the setup role, so
while a repository is listed, a store that lacks the role moves no member until
its owner takes the step
[How an earlier store gets the setup role](#how-an-earlier-store-gets-the-setup-role)
describes.

In these cases the engine is stopped for a while, or not there yet:

- When OpenBao's active member changes after the register Job, and the member
  that takes over still holds the old binary, OpenBao stops the engine on both
  the earlier active member and the new one. This window is a known limit. The
  cluster's owner sees a workflow run fail to get its Harbor login. Only the
  active member can make that login, so OpenBao answers 404 whichever member the
  run asks. It ends once a member with the new binary is
  the active one, at the latest when the rollout Job has moved the last member.
- A member whose pod is replaced after the register Job, and before the rollout
  Job reaches it, starts with the new binary and runs its engine. A member whose
  container alone restarts keeps the old binary, so its engine stays stopped
  until the rollout Job moves it.
- A pod replaced before the register Job succeeded starts with the new binary
  against the old hash. Its engine is stopped until the settle Job reloads it.
- When a release also changes the engine's version, the mount names the earlier
  version until the settle Job moves it. The new binary does not have that
  version's hash, so the engine is stopped on each member that restarted until
  then. An hourly setup run inside the rollout moves the mount sooner, which can
  stop the engine on a member that still holds the old binary.
- OpenBao 2.7.1 and 2.7.3 crash on a standby, a member that is not the active
  one, when its engine is stopped and the active member writes one of the
  engine's roles or its account. The hourly setup Job and the engine account
  CronJob make such writes. This is a known limit too, and the fault is
  OpenBao's own. The cluster's owner sees the standby's container restart after
  exit code 2, with `invalid memory address or nil pointer dereference` in its
  previous log. When both standbys crash at once, one of three members is left.
  OpenBao needs two, so expect it to serve no request until one is back.
  Kubernetes starts the
  container again, and the crashes end once the settle Job has the engine
  running on every member.
- On a new cluster the first hourly setup run mounts the engine. Until then the
  register and settle Jobs log that OpenBao mounts no Harbor engine, and
  succeed. One that runs before OpenBao's init Job wrote the setup role fails at
  its login, and Argo CD's next try of the sync runs it again.

Both Jobs run in `mitstack-node` as the setup Job does, with its account, its
login and its network flows. Their script is
`openbaoinit/scripts/openbao-engine-rollout.sh`, and
`openbaoinit/scripts/openbao-engine.sh` holds the steps they share with the
setup Job.

### What switching Harbor off leaves

Switching Harbor off drops the component from the release, so Argo CD deletes
every object the component holds, the namespace `harbor` among them. For
Harbor on the cluster's disks, that deletes the registry's claim and with it
every layer, as the paragraph on the database below describes for its claims.

talos-cluster-kit holds no code that deletes a bucket or an object in one. The
bucket itself belongs to the block that provides the bucket the requirement
`registry-bucket` binds, so whether the bucket and the layers under
`harbor/<subscription>/` outlive a switch-off rests with that block. No cluster
has been switched off to show it.

Dropping the component also deletes the ClusterExternalSecret that names
the labelled namespaces. External Secrets writes each copy of the pull Secret
under its default creation policy `Owner`. That policy records the
ExternalSecret that wrote the copy as the copy's owner, and Kubernetes deletes
an object once its owner is deleted. A copy therefore goes once its
ExternalSecret goes. No switch-off has yet shown whether the
ExternalSecrets in the labelled namespaces go with the ClusterExternalSecret,
and so whether the copies go.

The kit leaves each namespace's label and each service account's
`imagePullSecrets` entry in place, because the block that runs the app wrote
them. With Harbor off, the registry policy `mitstack-restrict-image-registries`
lists only `ghcr.io/mitstack-eu/` and mitstack's registry in Amazon ECR, so
admission refuses a new pod whose image sits under Harbor's address.
Admission judges a pod only when it is created, so a pod already running keeps
running until it is replaced.

A running pod also keeps running when the copy its service account names is
deleted. The kubelet, the agent on each node that starts containers, reads a
pull Secret only when it pulls an image. A container that restarts on a node
already holding its image needs no pull. A pull that does happen goes ahead
without the missing Secret, and with Harbor gone it fails anyway. No switch-off
has shown either case on a cluster.

The database goes. Each of its instances keeps its data on a volume claim, a
pod's request for disk space, in namespace `harbor`. The cluster names no
storage class, the kind of disk a claim gets, for them, so they take the
default class `local-path`, which keeps each volume as a directory on one
node's disk, as [Where a claim keeps its data](#where-a-claim-keeps-its-data)
explains. A class's reclaim policy says what Kubernetes does with a volume once
its claim is deleted. The policy of `local-path` is `Delete`, which removes the
volume and its directory
(`components/local-path-provisioner/local-path-provisioner.yaml`). The
database's CloudNativePG cluster in `components/harbor/setup.yaml` sets no
backup. A later switch-on therefore starts Harbor with an empty database:
Harbor lists no project and no image. Any layers the bucket's block kept under
the prefix stay there, but no project or image names them. This follows from
the code alone. No cluster has been switched off and on again to show it.

### How a block offers Harbor's registry

A block built on `operator/robotcluster` can offer Harbor to the rest of an
org, the account a cluster's owner and their apps belong to on the platform, as
a resource of type `hetzner.container-registry`. Here the registry resource is
that resource in the platform's records, not Harbor's part. The block declares
the resource only while Harbor is on, and names it to the module in
`robotcluster.Config.Registry`. These are the two entries the block's manifest
adds, beside the resources it already declares:

```yaml
resources:
  - {name: registry, type: hetzner.container-registry, when: {input: harbor, values: ["true"]}}
provides:
  - registry
```

The `resources` entry declares the registry resource under the name
`registry`, and `provides` lets another block's requirement of that type bind
to it. Its condition `when: {input: harbor, values: ["true"]}` reads the input
`harbor`, which whoever subscribes sets in their request. The manifest does
not declare that input itself. The platform's cluster type
`hetzner.kubernetes-cluster` declares it, with the allowed values `true` and
`false` and the default `false`, and block-kit refuses a `when` whose input
none of the block's resource types declares, or whose values that input does
not allow. The registry entry is created only for a request whose input holds
one of the values `values` lists, here the string `true`, as block-kit's
`contract.ResourceCondition` defines it. The block's `Config.Harbor` function,
which switches Harbor on from the same request, should read that same input,
so the resource exists exactly while Harbor runs.

block-kit accepts a `when` on a resource the block provides from its release
v0.88.4 on, the first tag holding its commit "Allow a when on a provided
resource". Earlier releases refuse such a manifest. `operator/robotcluster` is
a Go module of its own, with its own `go.mod`, which requires a block-kit
release later than v0.88.4. Go builds a program with the highest version any of its modules
requires, so a block that requires this module already builds with a release
that accepts the `when`.

The block's manifest also declares the requirement whose binding is Harbor's
bucket, here `registry-bucket`, as
[What the block hands the kit](#what-the-block-hands-the-kit) shows. The block
then passes the module its
`Config` with two more fields than the one in
[The robot cluster module](#the-robot-cluster-module-for-a-cluster-with-a-robot-worker)
shows. `Config.Harbor` returns a `robotcluster.HarborRequest`, which holds the
host Harbor serves at, the name of that requirement, and in `Pushers` the
repositories that push, as
[How a listed repository pushes to Harbor](#how-a-listed-repository-pushes-to-harbor)
explains. The
module reads the bucket, its region and its endpoint from the binding's
outputs `bucket`, `bucketRegion` and `bucketEndpoint`. It refuses a request
whose binding lacks one, and it leases the bucket's key from the same
requirement. While the platform has bound no resource to that requirement, the
module hands the kit Harbor's host and repositories alone, so Harbor keeps its
layers on the cluster's disks. The cluster's health, the cause and detail its
observe reports when it reads unhealthy, then names no missing Harbor bucket.
Both types are defined in `operator/robotcluster`, `Config` in `cluster.go` and
`HarborRequest` in `harbor.go`:

```go
var cluster = robotcluster.New(robotcluster.Config{
	Block:        "example-cluster-block",
	Boundary:     "example-cluster-block-boundary",
	DeclaredSize: 3,
	// Harbor runs while the request's input harbor is "true", and nil runs none.
	Harbor: func(d contract.Desired) (*robotcluster.HarborRequest, error) {
		if d.Params["harbor"] != "true" {
			return nil, nil
		}
		return &robotcluster.HarborRequest{
			Host:        "registry.example.com", // the address Harbor serves at
			Requirement: "registry-bucket",      // the requirement whose binding is the bucket
		}, nil
	},
	Registry: "registry", // the resource the manifest declares Harbor's registry under
})
```

The first four fields are ones every block on the module sets, as
[The robot cluster module](#the-robot-cluster-module-for-a-cluster-with-a-robot-worker)
explains. The names in the snippet mean this:

- `Block` is the block's id, which labels every Cloud resource the module
  creates.
- `Boundary` is the text that separates the parts of a Cloud server's start-up
  data. Any text that appears nowhere inside those parts serves, and a block
  usually takes its own name, as the example does.
- `installWorker` is the block's own function that writes the worker's disk
  image onto the Robot server, elided here since it holds no Harbor code. A
  Robot server is a dedicated machine rented from Hetzner, and the worker is
  the node on it that runs the cluster's apps.
- `DeclaredSize` is the number of control-plane nodes, the nodes that run
  Kubernetes itself, that the manifest lists servers for: 3 here, a node and a
  gateway in each of three locations. A block whose manifest leaves the size to
  the request sets 0, which takes 1 or 3.
- `contract.Desired` is block-kit's type for one request as it reaches the
  block, holding its subscription id, its inputs and its bindings.
- `d.Params` holds the request's inputs by name, each as a string.
- The `Harbor` function returns an error for a request the block cannot run
  Harbor for, and the module then fails the platform's call with that error.

Beyond `Config.Harbor`, the module does the rest, in two parts:

1. A subscribe answers the platform with each resource it created. A
   subscribe that runs Harbor lists the registry among them under the name in
   `Config.Registry`, of type `hetzner.container-registry`, with the identity
   `subscriptionId` set to the subscription's id. A subscribe with Harbor off
   lists no registry.
2. `Cluster.Observers` returns the map from each resource name the manifest
   declares to the observer that reads it, the registry's under the name in
   `Config.Registry` among them. block-kit's handler answers the platform's
   reads of each resource with the observers in the field
   `handler.Config.Observers`, so the block puts the map there as it is, where
   it builds the handler's configuration:

   ```go
   handler.Config{Resource: cluster, Manifest: manifest, Observers: cluster.Observers()}
   ```

   The block's other fields of `handler.Config` are left out here.

The registry's observer follows the cluster's own observer, which
[The robot cluster module](#the-robot-cluster-module-for-a-cluster-with-a-robot-worker)
describes. It reads the registry present only while the cluster reads present,
which needs Argo CD to hold every object of the release, Harbor's among them.
It reads absent while the request runs no Harbor or the cluster is gone. While
the cluster reads unknown, the registry reads unknown too, with the reason the
cluster's observer gives. A present registry gives two outputs, and three more
while `HarborRequest.Pushers`, the block's list of GitHub repositories allowed
to push images to Harbor, lists a repository.

| Output | Value |
|---|---|
| `registryHost` | The host Harbor serves at, from the block's `HarborRequest` |
| `pullSecret` | `harbor-pull-account`, the Secret in namespace `harbor` that the pull-account Job writes, named by `components.HarborPullSecret` |
| `loginMethod` | `openbao-jwt`, named by `components.HarborLoginMethod`, while a repository pushes: a run logs in with GitHub's token at OpenBao |
| `loginAddress` | `https://<host>`, where that run logs in, while a repository pushes |
| `pushPaths` | While `HarborRequest.Pushers` lists a repository, a JSON object from each listed repository's numeric GitHub repository id to its Harbor project, such as `{"123456789":"shop"}`. A Harbor project is the first path segment of an image name in Harbor. A pipeline run looks up its own repository id here and pushes to `<host>/<project>/<image>`. `HarborInputs.PushPaths` builds the value |

A validate reads every resource the manifest declares. The registry's
observer and the cluster's share one read of the cluster
within a validate, so offering the registry adds no call to Hetzner, GitHub
or the node reports. `registryObserver` and `Cluster.clusterReading` in
`operator/robotcluster/harbor.go` hold this.

## Where a claim keeps its data

Every cluster has a default StorageClass, `local-path`, so a claim that names
no class still binds. Rancher's local path provisioner v0.0.39 serves it from
namespace `local-path-storage`. Each volume is a directory on a node's own
disk, so the provisioner never calls Hetzner and holds no Hetzner token.

The class waits for its first consumer, so a claim binds once a pod that
mounts it is scheduled. The provisioner then starts a helper pod on that node,
which creates the claim's directory under `/var/mnt/local-path-provisioner`,
the Talos user volume `local-path-provisioner`. The claim gets a `local`
volume pinned to that node. A pod cannot mount a `local` volume whose directory
is gone, so a node that lost its disk never hands a claim an empty directory.
The provisioner's own default is `hostPath`, which it recreates empty, and its
README calls `local` volumes "an experimental feature". Kubernetes documents
`local` volumes with no such mark. This claim, for example, gets a directory on
whichever node first runs a pod that mounts it:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data
  namespace: shop
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 10Gi
```

The data outlives its pod, and every later pod that mounts the claim runs on
the same node. The data is lost with the node's machine, as Talos documents
for all local storage. A workload that must survive a lost node keeps copies
on other nodes itself, as CloudNativePG does with three instances. Deleting
the claim deletes its directory, because the class's reclaim policy is
`Delete` and the provisioner's teardown script removes it.

A claim's size caps nothing. The provisioner ignores a claim's capacity, and
Talos documents that a `directory` volume suits no workload that needs an
enforced quota. One claim can therefore fill `EPHEMERAL`, which etcd, the
container images and the logs share. The chart sets `allowVolumeExpansion:
true` on the class, but no size exists on the node for a resize to change.

The admission policies treat the provisioner as an app. Its pods and the
helper pods it starts carry `mitstack.dev/app: local-path-provisioner`, and
Kyverno gives its namespace `mitstack-default-deny`. The Cilium policy
`mitstack-local-path-flows` lets the namespace's pods reach the API server and
nothing else. A helper pod carries the provisioner's labels and service
account, so the policy cannot tell the two apart. The namespace enforces the
privileged Pod Security Standard, because a helper pod mounts the user volume
through `hostPath`, which Talos's default level, baseline, refuses.

That service account's token reaches every node's file system. Its Role lets it
create pods in `local-path-storage`, where the privileged level admits a pod
that mounts any host path and the host-path policy judges none. The privileged
pod rule still refuses such a pod its node's process IDs, shared memory or
network, a privileged container and an added kernel capability other than
`NET_BIND_SERVICE`. The account's ClusterRole reads pods, their logs and
ConfigMaps in every namespace. It reads no Secret. The provisioner itself runs
as user 65534 with a read-only root, no privilege escalation and no
capabilities.

| File | What it holds |
|---|---|
| `components/render/local-path-provisioner-values.yaml` | The values the chart renders with: both images by digest, the default class, its binding mode and `local` volumes, the node path and the provisioner's security context |
| `components/local-path-provisioner/local-path-provisioner.yaml` | The rendered chart: the provisioner, its configuration with the helper pod's template, and the class |
| `components/local-path-provisioner/namespace.yaml` | The namespace and its Pod Security level |
| `components/local-path-provisioner/flows.yaml` | The policy `mitstack-local-path-flows` |
| `components/components.go` | `Default`, which serves the chart, carries the namespace and the policy inline, and names the user volume `LocalPathVolume` |

| Page | What the provisioner's setup takes from it |
|---|---|
| [Talos: Local Storage](https://docs.siderolabs.com/kubernetes-guides/csi/local-storage) | The provisioner keeps its volumes on a user volume at `/var/mnt/local-path-provisioner`, its class may be the default, and its namespace is labelled privileged |
| [Talos: User Volumes](https://docs.siderolabs.com/talos/v1.14/configure-your-talos-cluster/storage-and-disk-management/disk-management/user) | A `directory` volume is a bind mount on `EPHEMERAL` with no enforceable quota, and Talos propagates every user volume's mount into the kubelet |
| [Local Path Provisioner](https://github.com/rancher/local-path-provisioner/blob/v0.0.39/README.md) | `nodePathMap` names each node's directory, the provisioner ignores a claim's capacity, and a class's `defaultVolumeType` picks `local` or `hostPath` |
| [Kubernetes: storage classes](https://kubernetes.io/docs/concepts/storage/storage-classes/) | A claim with no class gets the class annotated `storageclass.kubernetes.io/is-default-class`, and `WaitForFirstConsumer` delays binding until a pod mounts the claim |
| [Kubernetes: persistent volume types](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#types-of-persistent-volumes) | A `hostPath` volume is "for single node testing only", and the page says to "consider using `local` volume instead" |
| [Kubernetes: Pod Security Standards](https://kubernetes.io/docs/concepts/security/pod-security-standards/) | The baseline level forbids `hostPath` volumes |

## How a cluster that hosts the platform boots

A cluster that runs mitstack's own control plane must start its secret store,
External Secrets and its web entry point before Argo CD or the platform runs.
`components.Hosting` returns that boot set. It is the default set with seven
more charts and the manifests that join them. A cluster built from `components.Default` carries
none of the hosting set's manifests, and the golden files in
`nodeconfig/testdata/golden/` and `gateway/testdata/golden/` record its render.

A block opts in through `controlplane.Plane`, which mints the hosting keys
and renders the set itself. The block sets `Plane.Hosting` to the cluster
repository, the recipient key, the guard-only namespace label and value, and
a `DeployKeys` hook:

```go
plane.Hosting = &controlplane.Hosting{
	Repository:     "acme/shop-cluster", // the cluster repository, owner/name
	Recipient:      recipient,           // the armored public key behind openbaoSealKeyRecipient
	GuardOnlyLabel: egressnames.GuardOnlyNamespaceLabel,
	GuardOnlyValue: egressnames.GuardOnlyNamespaceValue,
	DeployKeys: func(ctx context.Context, keys controlplane.HostingKeys) (controlplane.SealedDeployKeys, error) {
		// Create the write and read-only deploy keys on the repository, then seal each private half.
		write, err := components.Seal(keys.SealedSecretsCertPEM, components.DeployKeyNamespace,
			components.DeployKeySecret, components.DeployKeyItem, writeKey)
		if err != nil {
			return controlplane.SealedDeployKeys{}, err
		}
		read, err := components.Seal(keys.SealedSecretsCertPEM, components.RepositoryCredentialNamespace,
			components.RepositoryCredentialName, components.RepositoryCredentialItem, readKey)
		return controlplane.SealedDeployKeys{Write: write, Read: read}, err
	},
}
```

The install calls `DeployKeys` once, in the change that creates the gateway
and the builders, with the 32-byte OpenBao seal key and a 4096-bit Sealed
Secrets key pair it has just minted. Those keys exist only in that call's
memory and in what the hook keeps of them. An error from the hook stops the
install before any server exists. An install that fails after the hook leaves
its deploy keys on the repository, with their private halves gone, so the
block's hook deletes keys it created earlier before it creates new ones.

`GuardOnlyLabel` and `GuardOnlyValue` name the label that marks a namespace
whose pods leave the cluster only through the egress guard. The block passes
the names its framework exports, which block-kit's `helpers/egressnames`
package holds, and the kit keeps no copy of them. The kit renders the guard's
flows from that label for each install and each release, as
[the section on the guard](#how-a-copy-reaches-the-outside-through-the-egress-guard)
explains. The install refuses a label or value that is missing or is no valid
Kubernetes label before it calls `DeployKeys`, so no deploy key is created.
A release refuses them in the same way.

`components.Hosting` checks what the hook returns. It refuses a seal key that
is not 32 bytes, a certificate of another key, and a deploy key not sealed to
that key pair. It refuses a sealed file that holds more than its one
SealedSecret and its one value, and anything but three distinct node names. It
also refuses init inputs that `openbaoinit.Manifests` refuses: a tools image
without a digest, a repository that is not `owner/name`, and a recipient that
is not one armored public key able to encrypt.

### What the hosting set runs

Each chart renders from a version pinned with the sha256 its repository's
`index.yaml` publishes. Every image is named by digest, and `mirror.List`
returns each one for the gateway's mirror. The gateway copies each image under
the name the list gives it. A node's containerd expands a Docker Hub name that
has no namespace, so it asks the mirror for `docker.io/library/traefik` when a
pod names `docker.io/traefik`. `mirror.List` therefore refuses such a name, and
every Docker Hub image goes on the list under its full name.

| Component | What it does here | Values |
|---|---|---|
| OpenBao 2.7.3 | Three Raft members, one per control-plane node, each tolerating the control-plane taint. Both listeners, the API on 8200 and the metrics listener on 9101, serve TLS 1.3 only, with the certificate cert-manager issues, and reload it when it is renewed. The static seal reads its key from `/openbao/seal/key` | `components/render/openbao-values.yaml` |
| cert-manager v1.21.4 | Issues OpenBao's serving certificate from OpenBao's own authority, the shared Postgres server's from the database authority, and the External Secrets webhook's certificate. It reads each `ClusterIssuer`'s key in `mitstack-trust` | `components/render/cert-manager-values.yaml` |
| trust-manager v0.26.0 | Copies each authority's certificate from `mitstack-trust` into a ConfigMap of the authority's name, under `ca.crt`, in every namespace | `components/render/trust-manager-values.yaml` |
| External Secrets v2.11.0 | Copies values from OpenBao into Kubernetes Secrets | `components/render/external-secrets-values.yaml` |
| Sealed Secrets 0.40.0 | Opens a `SealedSecret` with the block's key pair, and never mints or renews a key | `components/render/sealed-secrets-values.yaml` |
| Traefik v3.7.23 | Serves web traffic on NodePorts 30080 and 30081, with one pod on every node that takes apps, and writes the ingress load balancer's address into each Ingress's status | `components/render/traefik-values.yaml` |
| Barman Cloud Plugin v0.16.0 | Lets a CloudNativePG Cluster archive its write-ahead log and take base backups to object storage, as [the section on backups](#how-a-postgres-cluster-backs-up) describes. It needs cert-manager, so a cluster on the default set runs CloudNativePG without it | `components/render/plugin-barman-cloud-values.yaml` |

The two authorities that the next section describes, and the certificates
they sign, sit in `components/hosting/tls.yaml`. A
`SecretStore`, the External Secrets object that names a store, verifies
OpenBao through its Vault provider's `caProvider`, as in this example:

```yaml
caProvider:
  type: ConfigMap
  name: openbao-ca
  key: ca.crt
```

### How a SecretStore reaches OpenBao

OpenBao is the secret store that talos-cluster-kit installs on a cluster that
hosts apps, as part of [the hosting set](#what-the-hosting-set-runs). It runs
as three pods called members. One member is active and serves every request.
The other two are standbys: a standby passes a request on to the active member,
and one of them becomes active if the active member stops.

A `SecretStore` is the object that tells External Secrets, the controller that
copies secrets between OpenBao and the cluster, where OpenBao is. External
Secrets reaches OpenBao through its `vault` provider, since OpenBao answers
Vault's API. A block, a separate operator that imports talos-cluster-kit, names
`components.OpenBaoActiveAddress` as the `server` of each store it renders. That
constant, in `components/hosting.go`, holds the address in this example:

```yaml
provider:
  vault:
    server: https://openbao-active.openbao.svc:8200
```

talos-cluster-kit renders the Service `openbao-active` at that address. It
selects only the member labelled `openbao-active=true`, and OpenBao moves that
label itself when another member becomes active. The kit's
[setup Job](#how-openbaos-policies-and-roles-are-kept) and
[snapshot Job](#how-a-cluster-saves-its-etcd-and-openbao-snapshots), the
scheduled tasks that configure and back up OpenBao, call the same address.

The kit's other Service, `openbao`, spreads calls over all three members. A
store signs in to OpenBao each time it copies a secret and then revokes its
token. OpenBao logs `failed to mark token as revoked` at error level when it
cannot record such a revocation, so the line reads as a fault. On a test
cluster with an app's stores on `openbao`, while one of the app's Secrets
changed each minute, the standbys logged it 40 times in one hour, and every
call still succeeded. With the stores on `openbao-active`, under the same load
for the next hour, no member logged it.

### How a Postgres cluster backs up

CloudNativePG 1.30 backs a Cluster up through a plugin, a separate program
the operator calls. The hosting set runs the one the CloudNativePG project
publishes for object storage, the
[Barman Cloud Plugin](https://cloudnative-pg.io/plugin-barman-cloud/docs/intro/),
at v0.16.0 from its Helm chart 0.9.0. The operator's own backup to object
storage is deprecated in its favour. The plugin needs cert-manager, so it is
in the hosting set alone. A cluster built from `components.Default` runs
CloudNativePG without it, and CloudNativePG gives a Cluster that names the
plugin there the phase "Cluster cannot proceed to reconciliation due to an
unknown plugin being required".

How it works:

1. One Deployment, `plugin-barman-cloud`, runs in `cnpg-system` beside the
   operator. The operator finds it by the Service `barman-cloud`, whose label
   `cnpg.io/pluginName` holds the plugin's name,
   `barman-cloud.cloudnative-pg.io`.
2. The operator and the plugin prove who they are to each other with two
   certificates, which cert-manager issues from an Issuer in `cnpg-system`
   and renews.
3. A block declares an `ObjectStore`, the plugin's object that names a bucket
   and the Secret holding its keys. A Cluster then names the plugin and that
   ObjectStore under `spec.plugins`.
4. The plugin adds a container named `plugin-barman-cloud` to each Postgres
   pod of that Cluster, and to the pod of a Job that restores one. That
   container sends the write-ahead log and the base backups to the bucket.

The added container runs in an app's namespace, so the pod policies judge it.
`mitstack-restrict-image-registries` admits its image by the exact reference
the plugin's ConfigMap `plugin-barman-cloud-config` holds as `SIDECAR_IMAGE`.
`mitstack-require-resource-limits` needs a CPU and a memory limit on it, which
come from the ObjectStore's `instanceSidecarConfiguration.resources`. The
Cilium policy `mitstack-database-slices` opens no route to a bucket, so the
block that declares the ObjectStore also opens the bucket's host to the
Postgres pods and the restore Job.

The plugin's ClusterRole, as its chart writes it, grants `create`, `delete`,
`get`, `list` and `watch` on Secrets in every namespace, and no `update` or
`patch`, and it creates a Role for each Cluster it serves. The plugin's
[installation page](https://cloudnative-pg.io/plugin-barman-cloud/docs/installation/)
documents a narrower mode: list the namespaces in `WATCH_NAMESPACE` on the
Deployment and grant a Role in each. Every new database namespace would then
change the plugin's Deployment and its RBAC, and the CloudNativePG operator,
in the same `cnpg-system`, already holds `create`, `delete`, `get`, `list`,
`patch`, `update` and `watch` on Secrets in every namespace through its
ClusterRole `cloudnative-pg`. The kit therefore keeps the rule the chart ships.

A database that stops backing up shows in the node report, and nowhere else.
`cloudNativePGPlugins` names each plugin the operator can find. Each Cluster
carries its phase with its archiving and last-backup conditions, and
`cloudNativePGObjectStores` gives the time of each server's last base backup.
CloudNativePG sets no backup time on a Cluster that uses a plugin, so that time
comes from the ObjectStore.

Argo CD's health check reads none of these, so a failed backup turns no
Application Degraded. A block fails a deploy on a Degraded object, and a
database's first archive can fail while its storage key is still on its way,
so a health check that read backups would undo a deploy that was only waiting. A plugin whose own pod does
not run reads unhealthy on its Application, `component-plugin-barman-cloud`.

`TestManifests_TheBarmanCloudPluginServesInTheOperatorsNamespaceUnderTheNameAClusterAsksForItBy`
in `rendered_set_test.go` checks the Service's namespace and plugin name, and
`TestHosting_AppliesTheBarmanCloudPluginsCertificatesAfterCertManagersWebhook`
in `components/hosting_test.go` checks the order. The case in
`components/admission/tests/cloudnative-pg/` tries the policies on a Postgres
pod and a restore pod that carry the added container.

### How the two authorities reach every namespace

A client trusts a server only when it can check the server's certificate
against an authority, a certificate authority it already holds. The hosting
set creates two authorities, and each one vouches for one kind of server.
Every namespace gets both authorities' certificates. No slice, the namespace
a block gives one app, gets either key.

| Authority | `ClusterIssuer` | What it signs | ConfigMap in every namespace |
|---|---|---|---|
| OpenBao's | `openbao-ca` | OpenBao's serving certificate, `openbao-tls` in `openbao` | `openbao-ca` |
| The database authority | `mitstack-database-ca` | The certificate of the Postgres server that the postgres-db-kube block runs for every app on the cluster. The block asks for it in the server's namespace, its database slice | `mitstack-database-ca` |

A `ClusterIssuer` is a cert-manager authority any namespace can name, and a
`Bundle` is trust-manager's instruction to copy a certificate into a ConfigMap
in every namespace. Both keys sit in the namespace `mitstack-trust`. No
workload runs there, so only cert-manager and trust-manager read it. Each
authority's own certificate is signed by its own key, through the self-signed
`Issuer` `mitstack-trust-selfsigned` there. cert-manager reads a `ClusterIssuer`'s key only in one namespace,
its cluster resource namespace. trust-manager reads a `Bundle`'s sources only
in one namespace too, its trust namespace. The set points both at
`mitstack-trust`, through
`clusterResourceNamespace` in `components/render/cert-manager-values.yaml` and
`app.trust.namespace` in `components/render/trust-manager-values.yaml`. The
`letsencrypt-production` `ClusterIssuer` keeps its Let's Encrypt account key
there too. trust-manager can read that key, but no `Bundle` names it, so it is
never copied.

A `ClusterIssuer` signs for any namespace whose `Certificate` names it, and an
app's repository may hold a `Certificate` or an Ingress annotated with an
issuer. An app that obtained a certificate for `postgres-rw` from the database
authority could pose as the Postgres server to every other app. Kyverno, the
admission policy engine every cluster runs, therefore holds the policy
`mitstack-restrict-trust-issuers` in `components/hosting/tls.yaml`. It refuses
a `Certificate`, or the `CertificateRequest` that cert-manager signs, when it
names `openbao-ca` outside `openbao`. It also refuses one naming
`mitstack-database-ca` outside a namespace labelled
`mitstack.dev/database-slice: "true"`.

The k3s-app-slice block puts that label on a database slice's namespace when
it creates the slice. An app cannot set it, because the slice's Argo CD project
admits no cluster-wide object, and a Namespace is one. Kyverno's webhooks skip
`kube-system`, `kube-public`, `kube-node-lease`, `argocd`, `kyverno`,
`cnpg-system`, `mitstack-node` and `istio-system`. Those are the namespaces of
Kubernetes itself and of the cluster's own components, which no app writes to.

An app checks the shared Postgres server against the database authority by
mounting its ConfigMap as a volume and connecting with `sslmode=verify-full`.
The volume goes in the pod spec of the app's Deployment:

```yaml
volumes:
  - name: authority
    configMap:
      name: mitstack-database-ca
containers:
  - name: app
    volumeMounts:
      - name: authority
        mountPath: /authority
        readOnly: true
```

In this example the database slice is `app-postgres`, so the server answers
at `postgres-rw.app-postgres.svc.cluster.local`. The database and its user,
here both `orders`, are the ones the app's database block created:

```bash
psql "host=postgres-rw.app-postgres.svc.cluster.local dbname=orders user=orders sslmode=verify-full sslrootcert=/authority/ca.crt"
```

### Where each secret lives

The gateway serves every served manifest to every node over the private
network. A served manifest therefore holds no Secret value and no private
key, and each secret the block passes in sits in an inline manifest. An inline
manifest travels inside the machine configuration, which already holds every
key of the cluster.

| Inline manifest | What it holds | Template |
|---|---|---|
| `mitstack-openbao-seal-key` | The Secret `openbao-seal-key` with the 32-byte seal key | `components/hosting/seal-key.yaml` |
| `mitstack-sealed-secrets-key` | The key pair, labelled as Sealed Secrets' active key | `components/hosting/sealed-secrets-key.yaml` |
| `mitstack-openbao-deploy-key` | The `SealedSecret` that opens to the cluster repository's write deploy key, for OpenBao's init Job | `components/hosting/deploy-key.yaml` |
| `mitstack-cluster-repository` | The `SealedSecret` that opens to Argo CD's credential for the cluster repository, holding its read-only deploy key | `components/hosting/cluster-repository.yaml` |
| `mitstack-openbao-storage` | OpenBao's StorageClass and the local volume of each member | `components/hosting/storage.yaml` |
| `mitstack-openbao-init` | OpenBao's init Job, and the ConfigMap with the recipient's public key. It holds no secret, and sits inline because it names this cluster's repository | `openbaoinit/openbao-init.yaml` |

Talos creates each object of a manifest once and never edits it afterwards. A
new seal key or key pair therefore reaches a running cluster only through
OpenBao's and Sealed Secrets' own rotation, and never through a new render.

### How the hosting set reaches the builder

The builder's user data carries the cluster's machine configuration, and
Hetzner accepts at most 32,768 bytes of user data. The hosting set's inline
manifests do not fit beside the rest. A hosting install therefore creates a
third short-lived server, the serving server, which hands them to the builder
over the private network.

The serving server joins the network at `10.0.0.251` with no public address.
Its user data holds the hosting set's inline manifests as configuration
documents, a TLS key minted for this install, and the program in
`serve/scripts/serve.py`. The program serves that one file once, to the
builder's address `10.0.0.250` alone, over TLS 1.3. It deletes its key once
loaded, and the file after one complete fetch.

The builder's user data gains the file's URL and the sha256 of the serving
key's public half. `controlplane/scripts/build-image.sh` fetches the file with
curl's `--pinnedpubkey`, so it trusts that one key and no authority. It
appends the file to the configuration in its memory-backed scratch directory
before imager runs. A fetch that fails removes the configuration and fails the
build before imager starts.

The plane deletes the serving server once the builder is gone, once the
snapshot exists, or once the build is overdue. A build that fails therefore
takes the serving server with it.

The same file carries the signature policy of a cluster that has a signer
list, which
[the section on signatures](#how-a-cluster-checks-who-signed-an-image)
explains. A cluster with a list that hosts no platform therefore orders a
serving server too, whose file holds that policy alone.

The file carries the runner services' package caches too, which
[the runner services' page](docs/runner-services.md#how-the-jobs-share-package-caches)
describes. Beside the runner scale sets the caches leave the builder no room,
so a cluster with runner services orders a serving server as well.

The `serve` package holds the server's key, its files and its command, and a
block reuses it to serve any one file to one client.

### What fits in the builder's user data

This section is for an engineer who adds a manifest, a script or a setting to
the kit. It says what the builder's user data carries, what reaches a node
another way, and which test keeps room free.

Hetzner accepts at most 32,768 bytes of user data, and the builder's carries
everything a control-plane node boots with.

| Part | How it reaches a node |
|---|---|
| The machine configuration with the cluster's keys | In the builder's user data, gzipped |
| The default set's inline manifests, without their YAML comments | Inside the machine configuration |
| The node report, the topology labeller, the cluster tokens and the cluster's Application, each rendered for one cluster | Inside the machine configuration |
| `controlplane/scripts/build-image.sh` without its comment lines | In the builder's user data, gzipped |
| The gateway CA's certificate, by which the script and the nodes trust the gateway | Once, inside the machine configuration, where the script reads it |
| The node report's, its outside probe's, the security scan's, the labeller's and the cluster tokens' scripts | In the tools image at `tools.ScriptDir`, where each command names its script's path |
| Each served manifest | From the gateway, which copies it out of the tools image |
| The hosting set's inline manifests, the runner services' package caches, and the signature policy of a cluster that has a signer list, each without its YAML comments | From the serving server, where the builder fetches them |
| The telemetry Collector of a cluster that requires an OTLP backend | From the cluster repository, since only a release carries it |
| The Talos secrets CronJobs of a cluster that hosts the platform | From the cluster repository, since only a release carries them |
| The push listener | From the cluster repository, since only a release carries it |
| The CoreDNS Deployment of a cluster in more than one location | From the cluster repository, since Talos creates its own CoreDNS first at the build |

A node configuration carries each inline manifest without its YAML comments,
because no node and no API server reads a comment. The manifest files keep
every comment, and so do the served manifests and the release. The text inside
a block scalar stays byte for byte the same, a script line that opens with `#`
included. Talos removes the blank space at the end of each document before it
decodes it, which would take the last line break off a block scalar that ends
the document. In the manifest file a comment after the scalar stops that trim
short. When the comment goes, a `...` line takes its place. That line is YAML's
document end marker, which no reader takes as part of a value. `withoutComments`
in `nodeconfig/comments.go` strips the comments, and
`TestPlane_CarriesEachInlineManifestOfItsSetWithoutYAMLCommentsAsTalosReadsItsFile`
holds that each manifest the kit carries inline loses every comment and decodes
to the same objects.

The render checks each stripped manifest before a node configuration carries
it, because the stripper reads YAML line by line rather than parsing it.
The function `carried` in the same file decodes the original and the stripped
text document by document, as `SetYAML`, the code in Talos that reads an
inline manifest, does. It then compares the JSON each document becomes. When
any document differs, or the stripped text does not parse, the node
configuration carries the original whole, comments included. A stripper defect
then costs room in the user data and never changes a value. Failing the render
instead would let a comment stop a cluster's build or Update. The check takes a
render of the largest set's inline manifests, 28 files of about 143,000 bytes,
from about 3 milliseconds to about 15.

A script in the tools image costs no server any user data, because the
gateway mirrors that image whole. A served manifest does cost some. The
gateway's user data has the same limit, and it names each served manifest with
its sha256 and its path, about 75 bytes once gzipped.
[How the gateways are kept](#how-the-gateways-are-kept) gives the gateway's
measured size.

A served manifest can reach a node later than the inline ones, because Talos
applies it only once the node has fetched it from the gateway. A default
manifest therefore moves from `Inline` to `Served` only when the cluster stays
closed while it is missing. The served ones are of four kinds:

- `mitstack-mesh-argocd` only lets in traffic that `mitstack-default-deny`,
  the NetworkPolicy every namespace gets, blocks until it arrives.
- `mitstack-ambient-probes` holds only a probe's own objects, which nothing
  else needs.
- The manifests `mitstack-generate-database-peers` and
  `mitstack-database-peers-access` together only open a way in. The manifest
  `mitstack-generate-database-peers` holds the Kyverno policy of that name,
  whose peer policies admit a database's own instances to each other on 8000.
  Ahead of the policy it holds the roles
  `mitstack-kyverno-generate-database-peers` and
  `mitstack-kyverno-report-database-peers`, which give Kyverno the rights to
  write those peer policies. The manifest `mitstack-database-peers-access`
  admits nothing itself. It holds only the roles `mitstack-kyverno-database-peers`
  and `mitstack-kyverno-database-reports`, which give Kyverno the same rights.
  Until the manifest `mitstack-generate-database-peers` is applied, no peer
  policy is written, and the inline `mitstack-database-instance-callers`
  keeps those calls refused.
- `mitstack-report-finished-jobs` and the lease job's
  `mitstack-lease-finished-jobs` only grant a right, each behind its own
  policy. Until one arrives, its account's run asks the API server, is told
  no, and leaves its Jobs to a later run, so nothing gets through.

The instance policies in `mitstack-mesh-cloudnative-pg` stay inline, since
without them nothing in the mesh limits the ports of a database instance.

Two kinds of default manifest stay inline. The first is a namespace that
another inline manifest puts objects into, such as `cloudnative-pg-namespace`.
Talos stops its apply pass at the first object whose namespace is missing, so
a late namespace would hold back every guard applied after it. The second is a
Cilium policy that restricts its pods on its own before `mitstack-default-deny`
exists. A policy that selects a pod puts that pod into Cilium's default deny,
as [How the node report shows the mesh refusing a call](#how-the-node-report-shows-the-mesh-refusing-a-call)
explains, so such a policy arriving late would leave its pods open meanwhile.

`TestDefault_ServesEachManifestWhoseAbsenceFailsClosedUnderItsTalosNameAndKeepsEveryOtherInline`
holds which default manifests are served and which stay inline.
`TestSets_ServeNoSecretValueFromTheGateway` holds that no Secret in the
default, hosting or runner services' served manifests has a `data` or
`stringData` field.

`TestPlane_EveryServerOfAnInstallKeepsTheUserDataReserveWithTheLongestProofScriptUnderEachOptionOfThePlane`
in `controlplane/render_test.go` keeps room free. It installs a cluster eight
ways: with and without the platform, with apps on the control plane or on
workers, and with and without the telemetry Collector's lease job. Each plane
takes a proof script of `report.ProofScriptLimit` bytes of random printable
text, which gzip shortens by about a sixth. Each also takes
a signer list of `components.SignerLimit` entries, with every field at its
limit and of random text, which the serving server carries. On a cluster that
hosts the platform each entry is in its own ECR registry and names one of
`components.SignerLoginLimit` pull Secrets, whose namespace and name are at
their limit too. Every install in
the test takes one set of the cluster's keys and one draw of every other value
an install mints, each from a fixed seed, so the builder logs the same size on
every run. The serving server of a cluster that hosts the platform keeps one
size within a test process, but moves by some bytes between
processes. The test fails when any server's user data leaves less than 1,024
bytes of the limit, and it logs each size.

The reserve covers what the test does not hold at its largest. A block's names
and URLs come first. An app name and a subscription id of 63 characters, a
repository URL of 159 and a platform host of 75 add 544 bytes when they
compress poorly. The minted keys come second. Their length barely changes from
one set to the next, but gzip shortens some sets more than others, and across
100 sets the builder's size spans 240 bytes. The other minted values move it
by 32 bytes more across 40 draws. The seeds hold the set of keys and the draw
whose builder came out largest of those measured. The names leave 480 bytes
of the reserve, 1,024 less 544, and a set that gzip shortens less than the
held one takes from those.

Each size below is the server's user data in bytes. With that proof script,
that signer list and the seeds' keys, the builder takes 30,053 bytes, 30,061
when its apps run on workers, 30,669 on a cluster that hosts the platform and
30,677 when it does both. The telemetry Collector's lease job adds about 310
bytes, or about 400 on a cluster that hosts the platform. Those bytes are the
job itself, its empty Secret, and the address of the manifest that lets the job
set its own finished Jobs to be deleted after a day. The largest builder, on a
cluster that does both, therefore takes 31,085, which leaves 659 bytes before
the 1,024-byte reserve.

The signer list costs the builder only the address and key of the serving
server. The serving server carries the policy, and takes about 10,550 bytes,
or about 31,350 on a cluster that hosts the platform. Test processes have read
that second size at 31,343 to 31,351 bytes, so it leaves at least 1,417 of
Hetzner's 32,768 bytes free. With a one-line proof script and no signer list,
the builder takes about 27,400 bytes, as `controlplane/render_test.go` logs it,
and about 28,000 on a cluster that hosts the platform, as
`controlplane/hosting_test.go` logs it. Those two sizes move by up to
about 250 bytes from one run to the next, since those tests mint new keys on
each run instead of taking the seeds.

### How Argo CD reads the cluster repository

This section is for an engineer who builds a cluster block, and for anyone
checking which address and which key a cluster reads its code with. It uses
eleven terms.

| Term | Meaning here |
|---|---|
| Platform | mitstack's control plane, which issues each cluster its tokens |
| Platform-hosting cluster | A cluster that runs mitstack's own control plane |
| Plane | The `controlplane.Plane` a cluster block fills in for a cluster, which names the cluster repository's address in `RepoURL` and, for a platform-hosting cluster, its keys in `Hosting` |
| Enrolment | The Job that trades a new cluster's one-time token for its platform tokens and stores each in a Secret, the repository token among them |
| Application | An Argo CD object naming one directory of a Git repository, at one address, for Argo CD to apply to the cluster |
| Hosting set | The manifests `components.Hosting` returns for a platform-hosting cluster, which the install renders from the keys it mints |
| Inline manifest | A manifest of the set that travels inside each node's machine configuration instead of being served over the network, which is where every secret goes |
| Cluster block | A block, a unit of infrastructure an app subscribes to, whose Go program imports this module and installs a Talos cluster, such as hcloud-hrobot-talos-cluster |
| Cluster repository | The GitHub repository the block creates for each cluster, whose manifests Argo CD applies to the cluster |
| Deploy key | An SSH key GitHub grants access to one repository alone, read-only or with write access, and that the repository's admin can revoke on its own |
| Sealed Secret | An object holding values encrypted to the cluster's RSA key pair, which the Sealed Secrets controller decrypts into an ordinary Secret |

Argo CD is the controller that applies a cluster's Git repositories to the
cluster, and it needs a credential to read them. Argo CD gives an Application
the credential stored for the address the Application reads. Each cluster
holds one credential for its cluster repository, at one address. So every
Application the kit renders reads the repository at that address: the
cluster's own Application, `cluster`, and each component's Application,
`component-<name>`.

| Cluster | The address every Application reads | The credential |
|---|---|---|
| One that hosts no platform | The plane's `RepoURL`, such as `https://github.com/acme/shop-cluster` | The short-lived token the platform issues, which the enrolment writes into the Secret `cluster-repository` in `argocd` |
| One that hosts the platform | `ssh://git@ssh.github.com:443/acme/shop-cluster.git`, built from the plane's `Hosting.Repository` | The read-only deploy key, which Sealed Secrets opens into the Secret `mitstack-cluster-repository` in `argocd` |

The plane decides both in one place, `repositoryAccess` in
`controlplane/manifests.go`, so the build's `cluster` Application and every
release's component Applications name the same address. `Plane.Release`
hands that address to the rollout as `Release.RepoURL`, and refuses a plane
that names none. `Release.Files` renders it into each `component-`
Application and refuses a release whose `RepoURL` is empty. A block that
builds a `rollout.Release` itself sets `RepoURL` to the address its `cluster`
Application reads.

A platform-hosting cluster reads its cluster repository with a read-only
deploy key, over GitHub's SSH endpoint on port 443. The cluster's gateway
forwards only port 443 and the ports `Plane.GatewayEgressPorts` names, so port
22 is closed to it unless that list names it. The URL has this form:

```text
ssh://git@ssh.github.com:443/acme/shop-cluster.git
```

`components.RepositorySSHURL` returns it for an `owner/name`. Argo CD checks
GitHub's host key against the `[ssh.github.com]:443` entries of the
`argocd-ssh-known-hosts-cm` ConfigMap in `components/argocd/argocd.yaml`.
OpenBao's init Job checks the same entries.

The cluster block creates two deploy keys on the cluster repository during the
install. The write key lets OpenBao's init and setup Jobs commit `openbao-init.asc`. The
read-only key is Argo CD's. The block seals each private half in
`DeployKeys` with `components.Seal`, which encrypts it to the minted
certificate in Sealed Secrets' strict scope. Strict scope ties the encrypted
value to one name and namespace, so it opens nowhere else. The block keeps no
copy of either private half.

| Deploy key | Name and namespace it opens as | Item |
|---|---|---|
| Write | `github-deploy-key` in `mitstack-node` | `ssh-privatekey` |
| Read-only | `mitstack-cluster-repository` in `argocd` | `sshPrivateKey` |

`components.Hosting` copies nothing from the read key's SealedSecret but the
encrypted value. It writes a new SealedSecret around the value, labelled as an
Argo CD repository, with the repository's `type` and `url` unencrypted. Sealed
Secrets opens it into this Secret:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: mitstack-cluster-repository
  namespace: argocd
  labels:
    argocd.argoproj.io/secret-type: repository
stringData:
  type: git
  url: ssh://git@ssh.github.com:443/acme/shop-cluster.git
  sshPrivateKey: <the read-only deploy key>
```

A block that gives Argo CD another repository on a hosting cluster, such as an
app slice's own repository, builds the same kind of credential from three
functions in `components/seal.go`:

| Function | What it returns |
|---|---|
| `components.NewDeployKey(comment)` | A fresh Ed25519 key, its public half in the `ssh-ed25519 AAAA...` form GitHub's `POST /repos/{owner}/{repo}/keys` takes and its private half as OpenSSH PEM |
| `components.SealValue(cert, namespace, name, value)` | The sealed value alone, for a block that writes its own SealedSecret around it, with its own `template` |
| `components.Open(key, namespace, name, sealed)` | The value a SealedSecret opens to, as the controller holding the key opens it, so a test can check what a block sealed |

`components.Seal` wraps `SealValue` in a SealedSecret manifest that holds the
value under one item.

On a hosting cluster the enrolment Job in `controlplane/manifests/cluster-tokens.yaml`
takes no repository token from the platform, and the cluster runs no CronJob
that renews one. The environment value `REPOSITORY_CREDENTIAL=deploy-key` tells
`controlplane/scripts/cluster-tokens.sh` so. A cluster that hosts no platform
reads its repository with the short-lived token the platform issues, as
`REPOSITORY_CREDENTIAL=platform-token`. The enrolment stores that token for
the address in `REPO_URL`, which is the plane's `RepoURL`.

### How Argo CD tells the platform its verdict

A block that commits to the cluster repository waits for Argo CD's verdict on
that commit: whether the Application synced it and is healthy. The platform
answers that wait at `GET /v1/gitops-notifications`. Argo CD's notifications
controller posts each Application's sync outcome to the platform's
`POST /v1/gitops-notifications`, on every cluster this kit builds.

The `argocd-notifications-cm` ConfigMap in `components/argocd/argocd.yaml`
holds four parts. The webhook is the HTTP call to the platform, and its body
is the JSON below. A trigger is a condition on an Application that sends the
call. The subscription, in Argo CD's sense rather than a platform
subscription, attaches every Application to all three triggers. Its values
come from `components/render/argocd-values.yaml`.

| Trigger | When it posts |
|---|---|
| `on-deployed` | The operation succeeded and the Application is healthy, once per synced revision |
| `on-sync-failed` | The operation ended in `Error` or `Failed` |
| `on-health-degraded` | The Application's health is `Degraded` |

The ConfigMap names no platform and holds no token. Argo CD fills in
`$platform-url` and `$platform-token` from `argocd-notifications-secret`,
which the enrolment Job writes from the block's `PLATFORM_URL` and the
`notificationToken` of the platform's enrolment answer. A post for an
Application that synced `ea12fd5f` carries this body:

```json
{
  "app": "app-mitstack-home",
  "project": "default",
  "sync": "Synced",
  "revision": "ea12fd5f",
  "health": "Healthy",
  "phase": "Succeeded",
  "message": "successfully synced (all tasks run)",
  "reconciledAt": "2026-10-30T17:29:10Z"
}
```

Only the enrolment answer carries the notification token, and Talos creates
each manifest object once, so a cluster gains the wiring at its build alone.

### How Argo CD hears of a commit at once

Argo CD reads each repository on a timer, so left alone it finds a commit up to
three minutes after the commit landed. The push listener shortens that to
seconds. The platform tells it which repository a commit landed in, and it asks
Argo CD to read that repository at once. It runs from the Deployment
`mitstack-push-listener` in the namespace `mitstack-node`, with one instance in
each zone of the control plane, of which
[one at a time](#the-parts-of-which-one-instance-acts-at-a-time) holds the
stream.

The listener reaches the cluster through Argo CD, as part of the release in the
cluster repository, and nobody switches it on. A new cluster gets it with its
first release, and a running one with the Update to a version that carries it.
That holds for one control-plane node or three, with or without a dedicated
server, and for a runner cluster, which runs CI jobs. A block that assembles its
own components instead of calling `Plane.Release` has to add
`report.PushListenerManifests` to them. The platform's address and the cluster's
subscription come from what the cluster is already rendered with, and the
listener refuses to start without either.

The build does not carry the listener, since the builder's user data has no
room for it, and before Argo CD reads that repository the listener has nothing
to refresh.

| File | What it holds |
|---|---|
| `report/pushlistener.go` | How the listener follows the platform's stream, matches a repository and tries a failed refresh again |
| `report/pushcluster.go` | The kubectl calls that list the Applications and ask for a refresh |
| `report/push-listener.yaml` | The Deployment, its account and the objects that limit it |
| `cmd/push-listener` | The program the Deployment runs, which the tools image carries |

The platform opens no connection into a cluster, so the listener opens one
outward and keeps it open: `GET /v1/cluster-signals/{subscription}` at the
platform's origin. The platform sends one signal on that stream for each commit
reported to it, naming the repository as `owner/name`. For each signal the
listener does two things:

1. It lists the Applications, at most 100 at a time so that its memory does not
   grow with their number. It picks each one that reads the named
   repository, in any of the URL forms Argo CD's own GitHub webhook accepts.
2. It sets the annotation `argocd.argoproj.io/refresh: normal` on those
   Applications. Argo CD then reads the repository, compares it with the
   cluster and takes the annotation off again.

The listener leaves out an Application that already carries the annotation, so
it never turns a `hard` refresh that somebody asked for into a normal one. When
Argo CD is still reading for an earlier refresh as a commit lands, that commit
can wait for the timed read, as it can with Argo CD's own webhook.

The listener makes up for the ways a signal can be missed:

| What happens | What the listener does |
|---|---|
| The stream ends, as it does when the ten-minute token it was opened with expires | It opens the next one, at most one every 10 seconds, and names the last signal it applied, so the platform sends the later ones again |
| The stream carries nothing for 45 seconds, three of the platform's keepalives | It drops the stream and its connection, which may be dead, and opens the next one on a new connection |
| It opens a stream with no last signal to name, or the platform sent nothing, not even a keepalive, for over a day | It refreshes every Application, since it cannot know what it missed |
| A refresh fails for one of the Applications | It still refreshes the others, then ends the stream without counting the signal as applied, so the platform sends it again on the next one. With no last signal to name, it refreshes every Application on the next stream instead, and then counts the failed signal as applied. After three failed tries it logs the signal and goes on to the next, so an Application that something always refuses holds up no other |

After a restart, or once another instance takes over, the listener has no last
signal to name until the platform names a first commit. Until then it refreshes every Application on each new stream, at
most once in three minutes, and a commit that lands between two of those streams
can wait for the timed read.

The log of the instance that holds the stream names each refresh it asked for,
each repository no Application reads, and why a stream failed, on one line each.
The Lease `mitstack-push-listener` names that instance.

While the listener is down, apps keep running and every commit still arrives,
up to three minutes late, because Argo CD's timed read stays as the backstop.
A listener that starts again refreshes every Application. Argo CD's chart sets
the timed read to 120 seconds, plus up to 60 seconds that Argo CD adds at
random, and `pushlistener_test.go` fails when a chart update changes either.

The listener holds no secret. It mints a ten-minute token of its own service
account for two audiences, the platform's origin and `cluster-signals`. It sends
that token to the platform's origin alone, so it follows no redirect. Three
objects, all named `mitstack-push-listener`, keep the account to its one task:

| Object | What it leaves the listener |
|---|---|
| The Role in `argocd` | Read the Applications and patch one, and nothing else in that namespace |
| The ValidatingAdmissionPolicy, a rule the API server checks on every change | Set the refresh annotation to `normal`. It refuses a patch by this account that changes anything else on an Application, such as its source, or that forges `managedFields`, the record of who set each field |
| The CiliumNetworkPolicy | Look up names, reach the API server, and reach the platform on the port of its URL. Nothing may connect to the listener |

Argo CD applies objects in numbered groups, called sync waves, and by default
waits 2 seconds after one wave before it starts the next. The policy, with the
binding that switches it on, is in an earlier wave than the Role. Each API
server of the cluster looks for new policies by itself, once a second, and
enforces one from then on. In normal running, every API server therefore already
enforces the policy when the account gets its right to patch. Nothing checks
that before the Role lands, so an API server that lags more than those 2
seconds, as an overloaded one may, can let a wrong patch through until it has
caught up.

The stream names only commits that somebody reported to the platform. The Go
module in `operator/robotcluster`, which builds and updates a cluster, reports
each change it commits to the cluster repository, through block-kit's
`events.ReportCommit`. It does not report the files it seeds the repository
with, the encrypted keys it stores there, or its removal of an old `.snyk`
file. When the platform refuses a report, the module logs that and carries on,
since the commit has landed and the timed read finds it.

### How a step asks for a node report at once

Some steps of an Update may judge only by a node report made after the step
began. Reports leave the cluster every five minutes, so each such wait could
last that long. These steps therefore ask the cluster for a report as they
begin to wait:

- A gateway's replacement asks three times: before it deletes the old gateway,
  before it builds the new one, and once the new one serves, before the Update
  takes its next step.
- A control-plane node's replacement asks before it powers the node off. Once
  it finds the node off it asks again, before it commits the Job that takes the
  node's member out of etcd.
- A Cloud worker's replacement, or its removal by the pool's scaling, asks
  before it drains the worker.
- A release asks to be read back once Argo CD has applied it. An Update that
  moves Istio carries its release in two commits, and each asks.

The report is expected within about a minute, which the test harness shows and
no live cluster has measured yet. The Update that first brings the cluster's
[push listener](#how-argo-cd-hears-of-a-commit-at-once) replaces the gateways
before that listener runs. In that one, Argo CD finds each request on its own
timer, up to three minutes later.

An Update's other waits still take the five-minute report:

- the drain of a node or worker and the Job that removes it from the cluster;
- a new node becoming Ready;
- each node reporting the release's machine configuration;
- the check that ends a first build, and the one that ends a release committed
  before the cluster repository held the node report's manifest.

A block that builds its cluster through `operator/robotcluster` has nothing to
set. A block that drives `controlplane.Plane` itself has to set
`Plane.AwaitReport`, and commit what `Manifests` of a `report.Ask`, the request
for a report, renders. Until it does, its steps wait for the five-minute report.

`pools.PlanCloud` can take a worker out of a pool too, and never asks for a
report. The drain of such a worker always waits for the five-minute one.

A step asks through `Plane.AwaitReport`, with the time its report must be newer
than. It can name a gateway too, and then asks for a report made once that
gateway serves. The module in `operator/robotcluster` gathers what the steps of
one call ask for. It writes that as `report.AskFile`, one file in the cluster
repository, in one commit as the call ends. A release's request goes in the
commit that carries the release.

The file holds these Jobs. A step gets two, a probe and the report that waits on
it, and a release gets one:

| Job | What it does |
|---|---|
| `mitstack-mesh-probe-asked-…` and `mitstack-mesh-probe-serving-…` | Runs [the outside probe](#how-the-node-report-shows-the-mesh-refusing-a-call) once, then marks its ConfigMap. The `serving` one first checks the gateway every 10 to 15 seconds until its image mirror answers |
| `mitstack-node-report-asked-…` and `mitstack-node-report-serving-…` | Waits for that mark, then sends one node report |
| `mitstack-node-report-release-…` | Watches Argo CD's Applications until each reads Synced and Healthy on this release, then sends one node report |

`Ask.Manifests` copies each Job's pod from the report's own CronJob, so its
image, addresses and account are the cluster's own. A step's request takes that
CronJob from the cluster repository, and a release's request takes it from the
release. A Role and its binding let the report's account wait on that one
ConfigMap.

A release's request adds a second Role and binding, which let that account watch
Argo CD's Applications in the `argocd` namespace. It may already get and list
them. The file stays until a later request replaces it, since taking it out
would cost a quiet cluster a commit. A request made within an hour of the
release keeps the release's Job and these rights. A later one leaves both out.

| What could go wrong | What happens |
|---|---|
| No Job runs, as when the push listener is down or the commit fails | The step waits for the five-minute report, as it always could |
| A report fails after it was sent | Its Job ends there, so one request never sends the same report twice |
| The report shows an earlier state | The step does not count it, since it judges only by a reading newer than its own start |
| A gateway never serves | Its Jobs stop at `gateway.Deadline`, and the five-minute reports go on naming the gateway as overdue |
| Argo CD never applies a release | Its Job stops after `report.ReleaseLimit`, one hour, and the five-minute reports go on naming what is missing |
| Building a release's request fails | The release is committed without one, and the log says why. The five-minute report then reads the release back |
| The cluster repository holds no node report yet, or the release carries none | The release is committed without a request, and the five-minute report reads it back. The log does not mention it, since nothing failed |
| A release cannot read the request the repository already holds | The release is committed with a request of its own, without what the earlier one still waited for, and the log says so |
| A request moves main's head while a release's node agents wait for istiod | The wait accepts the revision istiod's Application synced when main differs from it by the request alone. Any other difference, or one that cannot be read, still waits |
| A later step replaces the file while a gateway still starts, or while Argo CD has yet to apply a release | The new file keeps their Jobs. A Job's name carries a digest of its content, so an unchanged one keeps running and a finished one never runs again |
| A release changes the report's pod less than five minutes after a step asked | The step's Jobs are made anew from the release and may send a second report. The step can judge by either, since both are newer than its start |
| The cluster's only gateway is gone | Argo CD reads the commit once the next gateway serves, since the cluster reaches GitHub only through it |

A cluster with no step waiting gets no such commit, and sends no report beyond
its five-minute ones.

### Where OpenBao keeps its data

Each node keeps its member's Raft data on the Talos user volume `openbao`,
which Talos mounts at `/var/mnt/openbao`. A Cloud server has one disk, and the
partition Talos calls `EPHEMERAL` spans all of it. The volume is therefore a
directory on `EPHEMERAL`, which needs no free space on the disk.

The StorageClass `openbao-local` provisions nothing. Each member's claim binds
a local volume pinned to one named node, so a member keeps its node and its
data. The class's `Retain` policy keeps that data if the claim goes, where the
default class `local-path` deletes it. Talos documents that a node's local
data is lost with its machine, which is why OpenBao runs three members and
Raft carries the data.

### Which flows the hosting namespaces allow

Kyverno gives each hosting namespace `mitstack-default-deny` and refuses a pod
without `mitstack.dev/app`, as it does every app namespace. Every pod of the
hosting set carries that label. The Cilium policy `mitstack-hosting-flows` in
`components/hosting/flows.yaml` names each flow the set needs.

| Pods | What the policy allows |
|---|---|
| cert-manager's controller, CA injector and webhook, and trust-manager, all in the `cert-manager` namespace | Calls to the API server, lookups through Cilium's DNS proxy, calls to `acme-v02.api.letsencrypt.org` on 443 and to any name they looked up on 80, and the API server's calls to their webhooks |
| cert-manager's controller alone, picked by its labels `app.kubernetes.io/name: cert-manager` and `app.kubernetes.io/component: controller` | Calls to `acme-staging-v02.api.letsencrypt.org`, `sts.amazonaws.com`, `sts.*.amazonaws.com` and `route53.amazonaws.com` on 443. Only the controller solves a slice's DNS-01 challenge, so the other three pods get none of this reach |
| External Secrets | Calls to the API server and to OpenBao on 8200, lookups through Cilium's DNS proxy, calls to `sts.amazonaws.com`, `sts.*.amazonaws.com` and `api.ecr.*.amazonaws.com` on 443, and the API server's calls to its webhook. The policy `mitstack-external-secrets-ssm` of its own adds calls to `ssm.*.amazonaws.com` on 443 |
| OpenBao | Calls between members on 8200 and 8201, to the API server and to cluster DNS, the calls of External Secrets and the init Job on 8200, and the telemetry Collector's cluster copy's calls on 9101 |
| OpenBao's init Job | Lookups through Cilium's DNS proxy, calls to OpenBao on 8200, and SSH to `ssh.github.com` on 443, which the gateway forwards |
| The Talos secrets seal Job | Calls to its own node's Talos API on 50000 and to the API server, and nothing beyond the cluster |
| The Talos secrets push Job | Lookups through Cilium's DNS proxy, and SSH to `ssh.github.com` on 443 alone |
| OpenBao's rollout Job | Calls to the API server alone. The API server serves its reads and evictions and runs its reads inside a member, so the Job needs no flow to OpenBao |
| Every pod in a namespace labelled `mitstack.dev/subscription`, which marks each slice, the namespace a block gives one app | Calls to the telemetry Collector's node copy in `kube-system` on 4318 alone, the port on which it takes OTLP over HTTP |
| Traefik | Web traffic from outside the cluster on its NodePorts 30080 and 30081, calls to the API server, and calls to the app slices. It also admits the node report's calls on Traefik's HTTPS port 8443, and on 15008, the port on which Istio's mesh delivers a call from one pod in it to another. The control-plane nodes reach 8443 too, since the report runs on one and its call to another node's NodePort 30081 arrives from that control-plane node's address |

External Secrets' `ECRAuthorizationToken` generator trades a service
account's token for AWS credentials at STS, then asks ECR's API for a pull
token. Cilium admits a call by name only after its DNS proxy saw the lookup
that returned the address, so the lookups go through the proxy. In the middle
of a Cilium `matchPattern`, a `*` matches characters other than a dot
([Cilium's FQDN selector at v1.19.12](https://github.com/cilium/cilium/blob/v1.19.12/pkg/policy/api/fqdn.go#L42-L61)).
`sts.*.amazonaws.com` therefore admits a regional endpoint such as
`sts.eu-central-1.amazonaws.com`, and admits no name with a further label.

The API server runs on each control-plane node's host network. When it calls a
webhook pod on another node, Cilium gives the call that node's identity rather
than `kube-apiserver`. A webhook port therefore takes a second rule, which
admits the nodes labelled `node-role.kubernetes.io/control-plane`.
Cilium gives a node an identity by that label because
`components/render/cilium-values.yaml` sets `nodeSelectorLabels` and
`nodeLabels`. A worker's host and every other node stay off the webhook ports,
so the Robot worker that runs apps cannot call a webhook.

The [node report](#what-the-node-report-carries) is a CronJob pinned to the
control-plane nodes, and it calls NodePort 30081 on each node that runs
Traefik, the port the ingress load balancer sends HTTPS to. A node's address
lies outside the pod network, so that call leaves through the network
interface of the control-plane node the report runs on. There Cilium rewrites
the call's source to that node's own address, a step called masquerading,
because `components/cilium/cilium.yaml` sends pod traffic between nodes through
a tunnel and masquerades the rest with iptables. Traefik's pod therefore sees
a call from a control-plane node. Traefik's policy admits the nodes labelled
`node-role.kubernetes.io/control-plane` on 8443 alone, the port behind NodePort
30081, by the same label the webhook rule above uses.

Each flow between two pods on a named port also admits port 15008, where the
call arrives inside the mesh. The AuthorizationPolicy `mitstack-openbao-ports`
in `components/hosting/mesh.yaml` keeps the ports themselves: OpenBao takes
calls on 8200, on 8201 from its own members alone, and on 9101 only from the
telemetry Collector's cluster copy, by its workload identity. The same file holds the hosting set's four port-level exceptions that
[the mesh section](#how-every-call-between-pods-proves-who-makes-it) lists.

External Secrets reads SSM parameters, AWS's store of configuration values,
through `mitstack-external-secrets-ssm` alone. That policy sits in
`flows.yaml` as an object of its own, so a release that deletes it takes the
reach back whole and leaves every other flow as it was.
`ssm.*.amazonaws.com` admits a regional endpoint such as
`ssm.eu-central-1.amazonaws.com`, for the same reason as the STS pattern.

### How a copy reaches the outside through the egress guard

A copy is a pod that runs a block's own code inside a cluster that hosts the
platform. It runs in a namespace that carries the guard-only label of
block-kit's `helpers/egressnames` package, under a service account that
carries that package's copy label with its block's id. The egress guard is
block-kit's proxy and the one way out of such a namespace. A copy opens a
tunnel to the guard, and the guard passes it on only to a host its block's
reach set names. A reach set is the list of exact host names and ports the
platform lets one block's copies reach, which the platform's reach route
serves.

A copy's code opens that tunnel through block-kit's egress forwarder, a small
proxy the copy serves on its own loopback address. Two settings of the copy
drive it. `MITSTACK_EGRESS_GUARD` holds the guard's address as `host:port`,
such as `egress-guard.mitstack-egress:4750`, and `MITSTACK_EGRESS_TOKEN_FILE`
names the file holding the copy's token for the guard. The forwarder dials
only that address, and each tunnel it opens carries the token, which it reads
from the file afresh. A Talos operator built on the `operator` package gets
the forwarder from `operator.Main`. That function starts the forwarder before
any call out whenever `MITSTACK_EGRESS_GUARD` is set, and stops with an error
when the forwarder cannot start. When the setting is unset, `operator.Main`
starts no forwarder and the operator calls out directly. block-kit's
[guide to its helpers](https://github.com/mitstack-eu/block-kit/blob/main/docs/helpers.md)
describes the forwarder in full.

`components/hosting/egress-guard.yaml` runs the guard in the namespace
`mitstack-egress`. It runs two replicas spread over the nodes, so a copy keeps
a way out when one node is lost. The release of a cluster in two zones or more
[runs one replica in each](#how-the-controllers-run-one-replica-in-each-zone),
up to three, under a disruption budget. No replica runs on a burst member, a node
the autoscaler adds and removes again once it idles, since its removal would
take that way out with it. The file is the one place the guard's image is
pinned, by a block-kit release tag and its digest. `EgressGuardImage` reads
that pin, and the guard's signer takes its repository from it. The
pod runs as a user other than root on a read-only root file system, with every
Linux capability dropped and the runtime's default seccomp profile. It mounts
no Kubernetes token, since the guard calls no Kubernetes API. Each of its
settings comes from a required key of its ConfigMap, so the guard starts only
once the policy writer below has filled them.

The Cilium policy `mitstack-egress-guard-flows` lets a copy reach the guard
and nothing else. `components.EgressGuardFlows` renders it from the
guard-only label and value the block hands in through `Plane.Hosting`, for
each install and each release, from the template
`components/hosting/egress-guard-flows.yaml`. It gives each pod in a namespace
carrying that label two flows: lookups through Cilium's DNS proxy of the
guard's exact name alone, and calls to the guard on 4750 and 15008. It also
lets the guard take calls on those two ports from such pods alone. A
namespace whose label holds another value gets neither. The served policy
`mitstack-hosting-flows` is the same on every cluster, so it names no label
block-kit owns and gives the guard no way in.

The guard counts each tunnel it refuses, by reason, in a counter it serves on
its metrics port, 4751, apart from the tunnel port. The guard's flows let the
telemetry Collector's cluster copy alone reach that port. A copy's call inside
the mesh reaches Cilium on 15008 whatever port it is for, so the
AuthorizationPolicy `mitstack-egress-guard-ports` refuses every caller but the
Collector's cluster copy on 4751, and every caller on a port other than 4750
and 4751. The alert
`EgressGuardRefusingTunnels` sums both replicas' refusals for one reason over
five minutes. It fires, naming the cluster and the reason, once that sum passes
the threshold its expression holds, 20. The guard serves each reason at zero
from its start, so the first refusals after a replica starts count too.

The guard's image tag is the block-kit release that `cmd/egress-report`,
`cmd/scratch-cluster` and `operator/robotcluster` require, and a test fails
when the four differ. Nothing moves them when block-kit releases, so a person
changes all four together.

A cluster that hosts the platform outputs where its copies open their tunnels,
under the name `controlplane.EgressGuardOutput` gives, `egressGuardAddress`:

```text
mitstack-egress-guard.mitstack-egress.svc.cluster.local:4750
```

A cluster that hosts no platform outputs no such address and runs no guard.

The policy writer is the Deployment `mitstack-egress-policy` in
`mitstack-node`. It runs `egress-report follow` on a control-plane node, as
the node report's account. Over two locations of the control plane or more it
runs one instance in each, up to three, of which
[one at a time writes](#the-parts-of-which-one-instance-acts-at-a-time).
Each of its steps does three things in order:

1. It mints the guard's token for the reach route once half of the token's
   ten-minute lifetime has passed. The token names the guard's account and
   two audiences, the platform's origin and `reach`. The writer saves it in
   the Secret `mitstack-egress-guard-token`, which the guard mounts.
2. It writes the deny list into the guard's ConfigMap. When the list changes,
   it sets the list's digest on the guard's pod template, which restarts the
   guard on the new list.
3. It asks the reach route for the reach set, naming the version it applied
   last. When the answer holds a new version, it applies the guard's Cilium
   policy for that version.

A step that fails changes nothing after the failure. The guard therefore keeps
its last policy, deny list and token, and a failure never opens a path. The
platform's origin is the scheme and host of the plane's `PlatformURL`, the
same origin every node reports to.

The guard's Cilium policy, `mitstack-egress-guard`, names every host by an
exact `matchName` entry and never by a pattern. It lets the guard look up each
host of the reach set and the platform's host through Cilium's DNS proxy, and
reach each host on its own port. A host that leaves the reach set leaves the
next policy. The writer refuses a whole answer that names a host block-kit's
reach rule refuses, such as a pattern, an address or port 22, so such an
answer leaves the last policy in place.

`egress-report` decides by block-kit's own names and rules: the copy label,
the guard-only label and value, the block-id check, the reach-host rule and
the reach route's hold. It is a module of its own in `cmd/egress-report`,
which requires block-kit and passes those names and rules to the `report`
package as `report.EgressRules`. The kit's root module takes nothing of
block-kit, so the `report` package holds no copy of them. It refuses rules
that miss any of them before it runs kubectl or writes anything. The tools
image and CI build and test the program from its own directory, against the
kit's source beside it.

The deny list holds the ranges the guard never passes a tunnel to, whatever
the reach set names. The install gives the writer four fixed ranges: Talos's
pod range `10.244.0.0/16`, its service range `10.96.0.0/12`, the cluster
network `10.0.0.0/16`, and the control-plane endpoint `10.0.0.3/32`. The API
load balancer has no public interface, so that private address is its only
one. The writer adds each address of each node as a range of
one address. It reads each node's internal and external address from
Kubernetes. It then reads every address each node holds from Talos, which
names a public address Kubernetes may not list. When Talos cannot be read, the
step fails and the last list stays. The public addresses of the ingress load
balancer and the gateways are not in the list.

The writer acts through the Role `mitstack-egress-policy` in `mitstack-egress`.
Each of the Role's rules names one object. The writer may create the guard
account's token. It may create and patch the guard's ConfigMap, token Secret
and Cilium policy, since its first server-side apply creates each of them and
the API server checks that as a create of the named object. It may only patch
the guard's Deployment.

The policy writer writes the digest of the guard's deny list into an
annotation on the guard's pod template. A new digest changes the template, so
Kubernetes restarts the guard's pods and they read the new deny list. The
writer sends that one annotation as a server-side apply, a single request in
which the API server merges the fields the writer owns into the Deployment.
`kubectl patch` would first read the Deployment, which the Role does not
allow.

The writer may not read, list, watch or delete any of the guard's objects. The
node report's own read of `copySubjects` uses the rights its ClusterRole
already holds to list namespaces and service accounts.

#### How long the guard's token lasts when the policy writer is lost

The guard shows its token to the platform on every fetch of the reach set. The
platform refuses a token from the second it expires, and a guard with no valid
token refuses every call. A new token must therefore reach the guard before the
last one ends, also when the location of the active writer is lost.

An instance that takes over mints a new token in its first step. The table
follows a token of 600 seconds through the worst moment to lose the active
writer:

| What happens | Seconds left |
|---|---|
| The writer starts a step one second before the token is due for renewal | 301 |
| Its fetch of the reach set lasts as long as it may, 70 seconds, and then its node is lost | 231 |
| Another instance takes the Lease over within a minute and mints a token | 171 |
| The kubelet brings the new token into the guard's pods, within about 90 seconds | 81 |

Tests hold the kit to the first three rows. The 90 seconds are the kubelet's
sync period of one minute and up to half as much again. Nobody has measured
them on a cluster, and calls to the Kubernetes API that hang would add to them.

A cluster that hosts the platform always checks image signatures, and
`HostingSigners` adds the guard's signer to its list once. That signer,
`components.EgressGuardSigner`, is block-kit's release pipeline: the issuer
`https://token.actions.githubusercontent.com`, and the subject of block-kit's
`ci-go.yml` workflow on `main`. The guard's signer counts toward the limit of
eight signers a list may hold.

### How a running cluster takes a release's components

Talos creates each object of a manifest once, at the cluster's first build,
and never changes or deletes it. Talos v1.14.4 records each object it created
in an inventory and skips any object listed there
(`ManifestApplyController` in Talos's
[`manifest_apply.go`](https://github.com/siderolabs/talos/blob/v1.14.4/internal/app/machined/pkg/controllers/k8s/manifest_apply.go)).
A component a later release adds, changes or drops therefore reaches a
running cluster only another way. The platform never dials into a cluster, so the
block holds no credential for the cluster's API.

The `rollout` package takes that other way through the cluster repository.
The build installs one Argo CD Application of the cluster's own, named
`cluster`, which applies every manifest in the repository's `cluster/`
directory. This section calls the `rollout` package's work the carriage: a
block's commit of a release's components to that repository, for the
cluster's Argo CD to apply.

A block runs the carriage at each upgrade of a running cluster, the block's
operation that moves it to a newer kit release. It builds the release and
waits until `Plane.GatewaysServeRelease` reports that every gateway holds the
release's images. The gateways are the cluster's image mirror, so no component
then names an image the cluster cannot pull. The block commits after that.

`Plane.GatewaysAwaitRelease` tells the block whether the cluster has yet to
take the release. It reads true while some location's gateway was built from
an earlier release's image list, for other egress ports or for fewer ingress
load balancers, so its `mitstack.dev/gateway-list` label differs from the one
this release gives a gateway. It also reads true for a cluster with no network and for one built with
a single gateway, since neither has taken the release. A location that lost its gateway awaits nothing, since the plane builds its next
gateway from this release's list. Once it reads false, the carriage waits only
on a gateway of this list that is missing or does not serve yet, such as one
that fails its probe. `GatewaysServeRelease` holds only while
`GatewaysAwaitRelease` reads false, and both sort the gateways by one rule, so
the kit alone decides which gateway is current.

Two things are called a release here. A kit release is one tagged version of
this module, such as v0.47.0. A `rollout.Release` is the Go value that lists
the component manifests one kit release carries; the text writes it in code
form, and "release" alone means the kit release.

A component is one named manifest of the set: a `components.Manifest`, whose
`Name` is the label `components.Default` and `components.HostingServed` give
it where they build the set, such as `cilium`, `argocd` or `kyverno`. A component's name becomes part of its Application's name and of its handover
Job's, which is `component-<name>-handover`. That Job name must be a valid
Kubernetes name: at most 63 characters, made of
lowercase letters, digits and hyphens, and starting and ending with a letter
or digit. `Release.Files` refuses a name that is not.

A block builds a `rollout.Release` with `Plane.Release` in `controlplane` from
the same plane it builds the cluster with, and from the state `Plane.Read`
returns. It holds every manifest the build
applies, with two exceptions. It leaves out the hosting set's inline
manifests, since only an install's keys render them, and it leaves out the
`cluster` Application, since the carriage runs through that Application. It
also holds three manifests the build never applies. One is the telemetry
Collector, `mitstack-telemetry`, of a plane whose `Telemetry` names an OTLP
backend. A builder's user data has no room for it, so a new cluster runs it
from its first release. The second is `coredns`, the CoreDNS Deployment that
[keeps a replica in each location](#how-coredns-keeps-a-replica-in-each-location).
The third is `mitstack-talos-secrets`, the CronJobs of a plane whose `Hosting`
is set, which
[send the Talos secrets bundle to the owner](#how-the-talos-secrets-bundle-reaches-the-owner).
The served set cannot carry them, since it holds the same bytes for every
cluster, and the serving server's user data has no room for them.
The block then commits the files
`Release.Files` returns in one commit, and reads the result back with
`Release.ReadBack`. A release that moves Istio is the one exception: it
commits in two steps, istiod first, as
[the section on how the rollout Job gives each node the release](#how-the-rollout-job-gives-each-node-the-release)
explains.

```go
state, err := plane.Read(ctx)
release, err := plane.Release(state)
files, err := release.Files("acme/shop-cluster") // commit each file's Bytes at its Path, in one commit unless Istio moves
retired, err := release.Retired(heldPaths)       // take each of these out in that same commit
reading, err := release.ReadBack(reportBody)     // what the newest node report says of the release
```

In the example, `"acme/shop-cluster"` is the cluster repository as GitHub
names it, `owner/name`. `Release.Files` only checks that form, and refuses any
other. Each Application's source URL is the release's `RepoURL`, as
[How Argo CD reads the cluster repository](#how-argo-cd-reads-the-cluster-repository)
explains. `heldPaths` is every file path the cluster repository holds at
the commit the block builds on, as the block lists them from its checkout, and
`reportBody` is the JSON body of the newest node report the platform received
from the cluster. `ReadBack` returns a `rollout.Reading`, which the end of this
section describes.

`Plane.Release` also sets `Release.ToolsImage` to the tools image the kit
release published, which each component's handover Job runs. `Release.Files`
refuses a release whose tools image is not named by digest.

`Plane.Release` takes the state because a hosting cluster's Traefik publishes
the address of the ingress load balancer in `fsn1`, which only Hetzner holds. Each call
renders Traefik with the address the state gives, so a load balancer that was
replaced changes Traefik's file, and the block's next commit carries the new
address. While the state holds no public address for that load balancer, `Plane.Release` returns an error that wraps `ErrNoIngressAddress` and
names the location and the value the state holds, for example:

```text
the release's Traefik has no ingress address to publish: the state holds "" as the public address of the ingress load balancer in fsn1
```

A block that gets this error commits nothing. Where the load balancer is
missing, the plane's next step builds it. A cluster that hosts no platform runs no
Traefik, so its release needs no address.

The state also gives the release the workers of the cluster's Cloud pool, the
Cloud workers [a block adds through node pools](#how-a-block-takes-node-pools).
[The topology labeller](#how-each-node-is-labelled-with-its-zone) names them
beside the control-plane nodes. The labeller's manifest file,
`components/mitstack-node-topology/manifest.yaml` in the table below, therefore
changes when a pool worker's server is created or deleted. A block that
renders the release from the state it has just read, on each call, commits
that file again after such a change.

`Release.Files` returns two files per component, with every manifest file ahead of every Application file in the list, so Argo CD never syncs an Application whose directory is empty:

| File | What it holds |
|---|---|
| `components/<name>/manifest.yaml` | The component's documents, then its handover Job, then, in OpenBao's file alone, its rollout Job, then a marker ConfigMap in `argocd` named `component-<name>-<digest>` |
| `cluster/component-<name>.yaml` | The Argo CD Application `component-<name>`, which applies `components/<name>/` |

The marker ConfigMap is how the read-back tells which release Argo CD
compared. The report's `revision` names the last commit Argo CD compared, and
a commit can change other files while it leaves this component as it was.
Argo CD's list of what an Application applied names objects and no revision
at all. The marker's name carries the digest of the component's
documents and its Jobs: the first 12 hexadecimal characters of the
SHA-256 of the bytes that precede the marker in `manifest.yaml`. The name
therefore changes whenever the component does. It also changes with every kit
release, since the Job names the release's tools image, so each Application
syncs once per release and runs the Job of that release.

Some documents stay with the build and never reach the repository. Talos
creates such a document once, when it builds the cluster, and no later release
changes it. Only the kinds in this table stay, each for its reason. The map
`stays` in `rollout/rollout.go` holds the same list as the code reads it:

| What stays | Why it stays |
|---|---|
| A Secret holding data | The repository must never hold a key |
| A Helm hook, a document with the annotation `helm.sh/hook` | Helm runs it once, at an install or an upgrade, where Argo CD would run it again at every sync |
| The enrolment Job, `mitstack-enrolment` in `mitstack-node` | It spends the cluster's one-time enrolment token, which only the build holds |

In a release of every component, these leave out four documents of Argo CD's
own chart and two of the cluster's credentials. The four are the Helm hook Job
`argocd-redis-secret-init` with its ServiceAccount, Role and RoleBinding. The
two are the enrolment Job and the Secret that holds its token.

A hook the kit renders to run at every sync reaches the repository as it is
rendered. Such a hook carries the label
`mitstack.dev/rendered-by: talos-cluster-kit` and names `BeforeHookCreation`
in its annotation `argocd.argoproj.io/hook-delete-policy`. Argo CD therefore
deletes its last run and runs it afresh at each sync. Harbor's three sync Jobs,
which [What runs in each sync](#what-runs-in-each-sync) describes, are such
hooks. Argo CD lists no hook among the objects it applied, so neither the
handover Job nor the read-back names a carried hook. A component that carries
hooks alone gets its marker ConfigMap in wave 0, the wave of a document that
names none, and no handover Job.

Any other Job or Argo CD hook is refused. Left out of the repository, it would
reach a running cluster only if Talos created it at the first build, and no
sync would ever run it. Unlike a Helm hook, an Argo CD hook is meant to run at
a sync, so leaving it with the build silently loses it. `Release.Files` and
every other call that renders the release then return an error naming the
component and the document, such as
`the component shop-setup renders Job shop/backfill, which the cluster repository carries only as an Argo CD hook ...`.
The component's author then either renders it as a hook of the kit's, as
above, or adds its kind to the table and to `stays` with its reason.

The carriage, the `rollout` package's work this section describes, also adds
its own handover Job, a hook that runs at every sync.
OpenBao's file also holds OpenBao's rollout Job, which
[How OpenBao's members take a new revision](#how-openbaos-members-take-a-new-revision)
describes. A component whose every document stays with the build gets no files
at all.
A document that stays is created once by Talos at the cluster's first build,
as the start of this section says, and no later release changes it on a
running cluster: a Secret or Job a release changes reaches only a cluster
built from that release.

Each component has an Application of its own because Argo CD's repo server,
the Argo CD service that reads a repository and renders the manifests an
Application applies, reads at most 10 MB of manifests from one directory by
default, the
`reposerver.max.combined.directory.manifests.size` setting. The hosting set's
33 manifests come to 14,088,023 bytes, and its largest, Kyverno's, to
5,858,501.

The `cluster` Application creates each `component-` Application, and each of
those applies its directory. Every one syncs by server-side apply with
`prune` and `selfHeal` on, retries without a count limit inside a sync's
one-hour bound, and Argo CD's resources finalizer. In Argo CD's terms, `prune` deletes a live object once the
repository no longer holds it, and `selfHeal` puts back an object someone
changed in the cluster by hand. Server-side apply has the Kubernetes API
server merge each object's fields, where the default client-side apply
rewrites a last-applied annotation. A finalizer is a marker that makes
Kubernetes hold an object's deletion until its controller has cleaned up;
Argo CD's resources finalizer has it delete every object the Application
applied before the Application itself goes. The effects:

- Server-side apply writes no last-applied annotation. A
  CustomResourceDefinition (CRD), the object that defines a custom kind of
  object such as Cilium's network policies, can be large enough that the
  annotation would push it past the 262,144 bytes Kubernetes allows for
  annotations.
- The retries wait out a resource definition, again a CRD, that another
  component's Application has yet to apply. A component that uses a custom
  resource fails to sync until its definition exists, and a retry within the
  hour below succeeds once it does. A retry takes the newest commit, which
  `retry.refresh` sets, so a later release still reaches a component whose
  sync keeps failing.
- Argo CD ends any sync operation, the run that applies one commit and
  retries it, once it has run for an hour. The setting is
  `controller.sync.timeout.seconds` in `argocd-cmd-params-cm`, the ConfigMap
  that holds the application controller's settings. Argo CD copies the
  Application's retry settings into an operation when it starts the
  operation, and the operation keeps that copy until it ends. So an operation
  that began before its Application carried `retry.refresh` retries its first
  commit without end, until the hour ends it.
- After an operation ends, Argo CD compares the Application with its
  repository within about three minutes and starts a sync of the newest
  commit if no operation has tried that commit yet. An operation that still
  fails after an hour on the newest commit ends with the phase Failed, which
  the node report carries and the read-back names. Argo CD then tries that
  commit again only once a newer one lands, so a dependency that takes a new
  cluster more than an hour leaves its component Failed until the next
  release.
- The finalizer deletes a component's objects once a release drops the
  component. Those objects include its resource definitions, and Kubernetes
  then deletes every custom resource of those definitions too. Deleting a
  `component-` Application by hand does the same.

Argo CD applies over an object Talos created and tracks it from then on. A
release that changes a field's value changes the live object, and a release
that drops an object leads Argo CD to delete it. A field that a release drops
from an object goes once the component's handover has run, as
[the section on the handover](#how-an-object-talos-created-comes-to-hold-only-what-a-release-states)
explains.

`Release.Retired` takes a list of the paths the repository holds and names
each one the carriage wrote for an earlier release that this one no longer
states. It names only paths of the two shapes in the table whose component
name passes the Application-name rule above, and the two files `LegacyFiles`
lists. Any other file, such as an app's own manifest under `components/`,
stays.

`LegacyFiles` are `hosting/policies.yaml` and `cluster/mitstack-hosting.yaml`.
The hosting policies are the Cilium network policies of a cluster that hosts
the platform, which `components.HostingPolicies` returns as the manifest
`mitstack-hosting-flows`: it names the only network flows a hosting namespace's pods make or take. Kit
release v0.32.0 gave a running cluster no way to change them, because Talos
alone applied them at the build. Kit release v0.33.0
added the `rollout` package, and releases through v0.46.0 committed those two
files: `hosting/policies.yaml` held every hosting policy and a marker, and
`cluster/mitstack-hosting.yaml` was the Application that applied it. Kit release v0.47.0 adds
`component-mitstack-hosting-flows`, and the commit that lands it takes both
legacy files out. The `cluster` Application then prunes the Application
`mitstack-hosting`, which carries no finalizer, so the policies stay running.
`component-mitstack-hosting-flows` applies the same policies and tracks them
from then on, so the cluster keeps one copy of each, applied by one
Application.

The read-back comes from the node report, which lists each Argo CD
Application with the objects it applied. `Release.ReadBack` reads the release
back only when each component's Application reads Synced, which means the cluster matches the repository, and Healthy, which means its objects run, and
lists exactly the objects the release states for it, each Synced. Until
Argo CD compares the new release, its Application still lists the marker of
the release before, so the report reads nothing back. A component whose list
has not yet reached the platform, or whose list passes the 256 KiB the
platform takes in one, lists no objects, so the report reads nothing back
either.
[The section on the applied objects](#how-each-applications-applied-objects-reach-the-platform)
describes how a list reaches the platform. The
report also carries `operation`, the outcome of Argo CD's last sync of each Application. That sync succeeds only once the component's handover Job
succeeded, so the read-back also waits for a sync that reads Succeeded, and a
release reads back only once every component is handed over.

`Release.ReadBack` returns a `rollout.Reading`. Its `Problem` says why a report
does not read the release back, and is empty once it does. Its `Applied` then
names each object read back, as its kind and its namespace and name, for
example:

```text
CiliumClusterwideNetworkPolicy mitstack-hosting-flows
ConfigMap argocd/component-mitstack-hosting-flows-3f9a1c0d2b7e
```

The tests in `rollout/rollout_test.go` build two clusters and run each through an upgrade to the release under
test. One is built from the `mitstack-hosting-flows` manifest as kit release
v0.32.0 shipped it, as Talos would apply it. The other is built from the
files kit release v0.46.0 committed, as Talos and Argo CD would. The cluster in `testutil/argocd.go` stands in for
the cluster's API and for Argo CD. It applies each Application's directory,
prunes what the directory no longer holds, and deletes an Application's
objects when the Application carrying the finalizer goes. Once it holds the
`cluster` Application, it applies nothing for an Application that reads the
repository at another address, since the cluster holds a credential for that
one address, and reports that Application's sync as `Unknown`. It replaces an
object whole and tracks no field manager, so it shows a cluster as it stands
once each handover has run.
[The section on the handover](#how-an-object-talos-created-comes-to-hold-only-what-a-release-states)
names the test that runs a handover through a real API server.

### What to check before a running cluster takes the pod-security rules

An [Update](#how-an-update-reaches-each-nodes-configuration) moves a running
cluster onto a newer release. This check is for whoever runs the Update that
first gives a cluster two rules. One says
[who may set a namespace's Pod Security level](#who-may-set-a-namespaces-pod-security-level).
The other is the policy `mitstack-disallow-privileged-pods`.

Neither rule stops a pod that already runs, and you can still scale down or
delete its Deployment. After the Update, though, Kyverno refuses each new pod
that breaks the pod rule. It also refuses each new controller whose pods would
break the rule, and each change to a controller's pod spec that leaves it
breaking the rule. A ReplicaSet is the exception, because Kyverno refuses only
the pods it makes. An app whose pods break the rule can therefore neither deploy
nor start a pod again, also after the loss of its server.

Do not restart such an app before its pod spec has lost the setting that breaks
the rule. Kyverno admits `kubectl rollout restart`, because that changes no pod
spec, but it refuses the new pods. Kubernetes may already have stopped running
pods to replace them, and those do not come back. A running pod that breaks the
rule also takes no debug container, not even one without extra rights. The label
rule leaves each label as it finds it.

Before the Update, the check names each pod and controller that breaks the pod
rule, and each Pod Security label that differs from what the repository states.

Run it in a checkout of the cluster repository's `main` branch, with `kubectl`
pointed at the cluster. It needs `jq`, and an account that may get and list
namespaces, pods, the controllers that make pods and Kyverno's policies. It
stops and names the file if a YAML or JSON file under `cluster/` or
`components/` is no Kubernetes object, such as a chart's values. Such a file
states no namespace, so move it out of both directories in this checkout and
run the check again. The check reads only, and changes nothing on the cluster:

```bash
(
  set -euo pipefail
  dir=$(mktemp -d)
  trap 'rm -r "$dir"' EXIT
  kubectl annotate --local -R -f cluster -f components read=1 -o json > "$dir/stated.json"
  kubectl get namespaces -o json > "$dir/namespaces.json"
  kubectl get validatingpolicies.policies.kyverno.io mitstack-require-app-label mitstack-disallow-host-path -o json > "$dir/policies.json"
  kubectl get pods,deployments,statefulsets,daemonsets,replicasets,jobs,cronjobs --all-namespaces -o json > "$dir/pods.json"

  jq -rn --slurpfile stated "$dir/stated.json" --slurpfile held "$dir/namespaces.json" '
    def levels: map(if .kind == "List" then .items[] else . end | select(.kind == "Namespace")
      | {key: .metadata.name, value: (.metadata.labels // {} | with_entries(select(.key | startswith("pod-security.kubernetes.io/"))))})
      | from_entries;
    ($stated | levels) as $stated | $held | levels | to_entries[]
    | .key as $name | .value as $now | ($stated[$name] // {}) as $want
    | ($now + $want | keys[]) as $key | select($now[$key] != $want[$key])
    | "Namespace \($name): \($key) is \($now[$key] // "nothing"), and the repository states \($want[$key] // "nothing")"'

  jq -r --slurpfile policies "$dir/policies.json" '
    [$policies[0].items[].spec.matchConstraints.namespaceSelector.matchExpressions[0].values] as [$system, $hostPath]
    | ($system + ($hostPath | map(select(. == "mitstack-runners")))) as $skipped
    | .items[] | select(.metadata.namespace | IN($skipped[]) | not)
    | select(any(.metadata.ownerReferences[]?; .kind | IN("Deployment", "CronJob")) or (.status.phase? | IN("Succeeded", "Failed")) | not)
    | (.spec.jobTemplate.spec.template.spec // .spec.template.spec // .spec) as $pod
    | select($pod.hostPID or $pod.hostIPC or $pod.hostNetwork
        or any(($pod.containers, $pod.initContainers, $pod.ephemeralContainers)[]?.securityContext;
          .privileged or any(.capabilities.add[]?; . != "NET_BIND_SERVICE")))
    | "\(.kind) \(.metadata.namespace)/\(.metadata.name)"' "$dir/pods.json"
)
```

A cluster that is ready prints nothing. The check reads the skipped namespaces
from two policies the cluster holds before the Update, in the order the command
names them, since the pod rule is not there yet. The pod rule skips every
namespace `mitstack-require-app-label` skips, and `mitstack-runners` where
`mitstack-disallow-host-path` skips it, which is on a cluster with runner
services.

The check leaves out each finished pod, each Deployment's ReplicaSets and each
CronJob's Jobs, because Kubernetes keeps those for a while after you put the
Deployment or CronJob right. A cluster with work left prints a line per
finding, such as:

```text
Namespace app-shop: pod-security.kubernetes.io/warn is baseline, and the repository states nothing
Pod app-shop/host-tools
CronJob app-shop/nightly
```

Clear every line before the Update, then run the check again:

| Line | What to do |
|---|---|
| A namespace with another value than the repository states | Find out who set it and why. Then let Argo CD put the stated value back by syncing the Application that holds the namespace |
| A namespace with a label the repository does not state | Find out who set it and why. Then an administrator removes the label with `kubectl label namespace`, since Argo CD leaves a label it never applied |
| A pod or controller | Change it where it is declared, so that it runs without the setting. A controller's running pods print beside it and go once their replacements run. Delete a finished Job that no CronJob made |

`TestAPIServer_TheReadmesUpdateCheckReadsOnlyAndNamesAChangedNamespaceAndEachRefusedPodAndPrintsNothingOnceBothAreGone`
in `apiserver_podsecurity_test.go` runs these commands against a real API
server, as an account that may only read.

### What to check before a running cluster takes its third instances

An earlier kit release ran at most two instances of most of its own parts, such
as cert-manager and Istio's control program istiod. This release runs three,
one in each of three locations, so that a cluster can lose any one location. A
running cluster gets them at its next Update, and no setting refuses them.

What that Update adds depends on the cluster:

| | A cluster with one control-plane node | A cluster with three control-plane nodes |
|---|---|---|
| Ingress load balancers | One, as before | Three in place of one, so Hetzner bills two more of type `lb11`. [The section on the ingress load balancers](#how-a-running-cluster-gains-its-other-ingress-load-balancers) says how they open |
| Instances of each part | One, as before, or two of most parts when the workers stand in two locations | One in each location with a node the part may run on, up to three. [This table](#the-controllers-the-release-spreads) and [the one after it](#the-parts-of-which-one-instance-acts-at-a-time) name the parts |
| Extra CPU and memory the parts request | 20m and 48 MiB, or up to 615m and 616 MiB with workers in two locations. The Collector asks for more when the cluster ships its telemetry | As in the next table |

The next table is for a cluster with three control-plane nodes. It counts the
requests in the manifests this release renders, less those of the release
before it. A request is what Kubernetes keeps free on a node for a pod, in
thousandths of a CPU core, written `m`, and in MiB of memory.

| Cluster | Extra CPU | Extra memory |
|---|---|---|
| No workers, or workers in all three locations | 1,125m | 2,944 MiB |
| Workers in one location alone | 50m | 128 MiB |
| Workers in two locations | Up to 645m | Up to 696 MiB |
| Workers in all three locations, and the cluster autoscaler | 1,445m | 3,944 MiB |
| Workers in all three locations, hosting the platform with Harbor and telemetry | 1,460m | 4,048 MiB |

A cluster that ships its telemetry asks for more, by its number of nodes. The
Collector's cluster copy ran one instance in all, which asked for 50m and 128
MiB. It now runs one on every node, and each asks for 25m and 128 MiB. That is
50m and 384 MiB more on a cluster of four nodes, and 100m and 640 MiB more on
one of six. The last row of the table already counts it for six nodes, and the
other rows leave it out.

The largest single request is that of istiod's third instance, 500m and 2,048
MiB, which one node must have free. The autoscaler's three instances, the route
keeper, the approver and the push listener run on the control-plane nodes, so
their share asks nothing of the workers. Argo CD's server and cert-manager, among others, request
nothing, so they use more than the table says. The setting
[`routeKeeper`](#how-you-switch-the-route-keeper-on) adds 10m and 32 MiB on each
control-plane node, and nothing on a cluster that runs the autoscaler.

This check prints, for each location, the node with the most room and whether
istiod's instance fits there. It counts only nodes that istiod may run on. On a
cluster that ships its telemetry, it also names each node without room for the
Collector. It needs `kubectl` pointed at the cluster, `jq`, and an account that may get and
list nodes, pods and Deployments. It reads only, and changes nothing on the
cluster:

```bash
(
  set -euo pipefail
  dir=$(mktemp -d)
  trap 'rm -r "$dir"' EXIT
  kubectl get nodes -o json > "$dir/nodes.json"
  kubectl get pods --all-namespaces --field-selector=status.phase!=Succeeded,status.phase!=Failed -o json > "$dir/pods.json"
  kubectl get deployment istiod -n istio-system -o json > "$dir/istiod.json"

  jq -rn --slurpfile nodes "$dir/nodes.json" --slurpfile pods "$dir/pods.json" --slurpfile istiod "$dir/istiod.json" '
    def millis: tostring | if endswith("m") then .[:-1] | tonumber else tonumber * 1000 end;
    def mebibytes: tostring | capture("^(?<n>[0-9.]+)(?<unit>[A-Za-z]*)$")
      | (.n | tonumber) * {"": 1, m: 0.001, k: 1e3, M: 1e6, G: 1e9, Ki: 1024, Mi: 1048576, Gi: 1073741824}[.unit] / 1048576;
    def request: {cpu: (.resources.requests.cpu // 0 | millis), memory: (.resources.requests.memory // 0 | mebibytes)};
    def total: {cpu: (map(.cpu) | add // 0), memory: (map(.memory) | add // 0)};
    # Kubernetes counts a sidecar beside the containers, and the largest other init container when that asks for more.
    def asks: ([(.containers[], (.initContainers[]? | select(.restartPolicy == "Always"))) | request] | total) as $running
      | [$running, (.initContainers[]? | select(.restartPolicy != "Always") | request)]
      | {cpu: (map(.cpu) | max), memory: (map(.memory) | max)};
    $istiod[0].spec as $deployment | $deployment.template.spec as $spec | ($spec | asks) as $needs
    # Kubernetes taints a node that is not Ready, so that node takes no istiod either.
    | def takes: (.metadata.labels | contains($spec.nodeSelector // {}))
        and all(.spec.taints[]? | select(.effect != "PreferNoSchedule"); . as $taint
          | any($spec.tolerations[]?; (.key // $taint.key) == $taint.key and (.effect // $taint.effect) == $taint.effect
              and (.operator == "Exists" or (.value // "") == ($taint.value // ""))));
    def location: .metadata.labels["topology.kubernetes.io/zone"] // "no location";
    def room: .metadata.name as $name | [$pods[0].items[] | select(.spec.nodeName == $name)] as $here
      | ($here | map(.spec | asks) | total) as $taken
      | {$name, $here, cpu: ((.status.allocatable.cpu | millis) - $taken.cpu), memory: ((.status.allocatable.memory | mebibytes) - $taken.memory)};
    def fits($asked): .cpu >= $asked.cpu and .memory >= $asked.memory;
    def runs($part): any(.here[]; .metadata.labels["app.kubernetes.io/name"] == $part);
    ([$nodes[0].items[] | select(.metadata.labels["mitstack.dev/burst"] == null)] | group_by(location)[]
      | (.[0] | location) as $location
      | [.[] | select(takes) | room | .fits = fits($needs)
          | .serves = any(.here[]; .metadata.namespace == "istio-system" and (.metadata.labels // {} | contains($deployment.selector.matchLabels)))] as $free
      | if $free == [] then "\($location): no Ready node here takes istiod" else
          ($free | sort_by(.fits, .memory) | last) as $most
          | "\($location): \($most.name) has \($most.cpu | floor)m CPU and \($most.memory | floor) MiB of memory free, and "
            + if any($free[]; .serves) then "istiod already runs in this location"
              else "istiod\u0027s \($needs.cpu)m and \($needs.memory) MiB \(if $most.fits then "fit" else "do not fit" end)" end
        end),
    ({cpu: 25, memory: 128} as $collector | [$nodes[0].items[] | room] | sort_by(.name)
      | select(any(.[]; runs("mitstack-telemetry-node")))[] | select((fits($collector) or runs("mitstack-telemetry-cluster")) | not)
      | "\(.name): \(.cpu | floor)m CPU and \(.memory | floor) MiB of memory free, and the telemetry Collector\u0027s \($collector.cpu)m and \($collector.memory) MiB do not fit")'
)
```

It prints a line for each location. When the cluster ships its telemetry, a line
follows for each node that has no room for the Collector's instance there, a
control-plane node included:

```text
fsn1: worker-1 has 3500m CPU and 14336 MiB of memory free, and istiod already runs in this location
hel1: worker-3 has 3000m CPU and 15360 MiB of memory free, and istiod's 500m and 2048 MiB fit
nbg1: worker-2 has 300m CPU and 15232 MiB of memory free, and istiod's 500m and 2048 MiB do not fit
worker-4: 10m CPU and 9216 MiB of memory free, and the telemetry Collector's 25m and 128 MiB do not fit
```

| Line | What to do before the Update |
|---|---|
| `fit` | Compare the free CPU and memory with the extra requests of your cluster in the table above. A location that has them all free takes whatever the Update adds there |
| `do not fit` | Add a worker in that location or enlarge one |
| `already runs in this location` | Nothing for istiod. The other parts may still need room here, so compare as for `fit` |
| `no Ready node here takes istiod` | Nothing when the cluster has no workers there on purpose, since the release then runs fewer instances. Else see to the worker |
| `the telemetry Collector's … do not fit` | Make room on that node, or enlarge it. The Collector has to run on each node, so another worker does not help |

Without that room, the Update does not refuse. It replaces the gateways,
commits the release and opens the new load balancers. Then it waits, for as long
as the room is missing, and no node takes its new machine configuration. The
cluster's status names the part, the location and the scheduler's reason, as in
"location nbg1 has no node for istio-system/istiod: the scheduler says "0/6
nodes are available: 1 Insufficient memory"".

While a Deployment that ran two instances rolls out as three, Kubernetes may
replace both at once, so for a moment one instance serves alone. Once the two run the new
release they stay, and only the third waits. The Barman Cloud plugin, which
writes the database backups, is the exception. Its own manifest stops every
instance before the new ones start, at each release that changes it.

To let a waiting Update go on, add a worker in the location the status names, or
enlarge the one that is there. The scheduler then places the instance, and the
Update goes on by itself.

The Collector waits in the same way on a full node, and it stops no app there to
make room. Another worker does not help it, so make room on that node. Until it
runs, that node's instances of Argo CD's application controller, OpenBao, the
egress guard and the databases send no metrics.

These tests hold what this section says. None of it has been read on a live
cluster yet:

| Test | What it shows |
|---|---|
| `TestAPIServer_TheReadmesRoomCheckReadsOnlyAndComparesTheFreestNodeOfEachLocationWithWhatIstiodAsksAndNamesEachNodeTooFullForTheCollector` | The check runs as an account that may only read, against a real API server |
| `TestAPIServer_TheCollectorsClusterCopyWaitsForRoomOnAFullNodeAndLeavesTheAppThatFillsItRunning` | Kubernetes' own scheduler leaves the Collector's instance waiting on a full node, and the app there keeps running |
| `TestAPIServer_EachControllerServesWhileAReleaseAsksForAThirdInstanceNoWorkerHasRoomForWhichLeavesTheOtherTwoAlone` | Kubernetes' own scheduler and controllers keep one instance of each part serving during the rollout, then leave the two alone until the third has room |
| `TestUpgrade_NamesThePartAFullWorkerHasNoRoomForLeavesEveryServerAloneAndGoesOnOnceTheLocationGetsAnotherWorker` | On a simulated Hetzner, an Update waits, names the part, and goes on once the location gets another worker |

### How an object Talos created comes to hold only what a release states

Kubernetes records, for each field of an object, which field manager set it.
A field manager is the name a client gives when it writes. Talos v1.14.4
creates each object of a manifest by server-side apply under the field manager
`talos`, and never applies that object again, as `ManifestApplyController` in
Talos's
[`manifest_apply.go`](https://github.com/siderolabs/talos/blob/v1.14.4/internal/app/machined/pkg/controllers/k8s/manifest_apply.go)
shows. Argo CD v3.5.5 applies the same object under the field manager
`argocd-controller`. Both managers then own every field that both wrote.

The API server removes a field from an object only once no field manager owns
it. A field or a list entry that a later release drops therefore stays on the
object for as long as Talos owns it. Argo CD still reads the object as Synced,
because it compares the object with the result its own apply would have, and
that apply changes nothing. For example, a cluster built on kit release
v0.53.0 created Cilium's agent with the privileged init container
`mount-bpf-fs`. A later release states the agent without that container, and
the agent keeps it until Talos gives the field up.

The handover is the step that has Talos give up its fields on the objects
Argo CD applies. It runs once per sync of a component:

1. `Release.Files` follows each component's documents with a Job named
   `component-<name>-handover` in namespace `argocd`. The Job is an Argo CD
   Sync hook, a document Argo CD runs during a sync and does not keep applied.
2. Argo CD applies a file in sync waves, each wave only once the wave before
   it is applied, reads Healthy and saw its hooks succeed. The annotation
   `argocd.argoproj.io/sync-wave` names a document's wave, and a document
   without it sits in wave 0. The Job and the marker sit in the wave of the
   component's last document. A later wave would start only once every object
   reads Healthy, so an object that a dropped field keeps unhealthy, such as a
   DaemonSet whose pods are refused, would never be handed over. An object of
   an earlier wave still has to read Healthy before the Job's wave starts. Five
   manifests name a wave: the two finished-jobs manifests,
   `mitstack-report-finished-jobs` and `mitstack-lease-finished-jobs`, then
   `mitstack-push-listener`, `mitstack-generate-database-peers` and
   `mitstack-mesh-cloudnative-pg`. The first three put their admission policy
   and its binding in wave -1. The generator puts its two ClusterRoles in wave
   -1, and `mitstack-mesh-cloudnative-pg` puts its AuthorizationPolicy
   `mitstack-database-instance-callers` in wave -1. Argo CD v3.5.5 has no
   health check for a ClusterRole or an AuthorizationPolicy, so it counts each
   as done once it is applied. The sync succeeds only once the Job succeeded.
3. The Job runs `rollout/scripts/handover.sh` from the release's tools image,
   under the service account of Argo CD's application controller. That account
   already applies every component, so the cluster gains no other identity
   that may change these objects.
4. Argo CD creates and applies the rest of the Job's wave in the same pass
   that creates the Job, so the script first waits until each object exists
   and names `argocd-controller` as a field manager that applied it. The API
   server records that name on an object of any kind that is applied under it
   by server-side apply, and each component's Application sets
   `ServerSideApply=true`. Argo CD's annotation
   `argocd.argoproj.io/tracking-id` cannot stand in for that record, because
   `GenerateManifests` in Argo CD v3.5.5's
   [`repository.go`](https://github.com/argoproj/argo-cd/blob/v3.5.5/reposerver/repository/repository.go)
   gives a CustomResourceDefinition none. The script watches each object on
   its own with `kubectl get --watch`, which the API server wakes at each
   change of the object, including its creation. kubectl's own wait gives up
   at once on an object that does not exist yet, and its wait for creation
   asks again every half second. All the watches together take at most 120
   seconds.
5. The script reads each object the component states, with its field
   managers. For every object that both `talos` and `argocd-controller`
   applied, it sends one server-side apply under the name `talos` that states
   no field. Talos then owns nothing on the object, and the API server drops
   each field that only Talos owned. Every field Argo CD applies stays.
6. The script reads those objects again and fails when one still names
   `talos`.
7. Argo CD deletes a Job that succeeded. A Job that failed fails the sync,
   and Argo CD runs the whole sync again under the Application's `retry`
   settings. The last sync then reads Failed, or Running while it retries,
   and the read-back names that Application.

The script refuses three kinds of object, changes nothing and fails, naming
each. One is an object that is still absent, or that `argocd-controller` has
not applied, when the wait ends. Another is an object that Talos created and
Argo CD has not applied, since giving up Talos's fields there would take every
field away. The script checks it again on the read that follows the wait,
which is the read it decides on. The third is an object that names `talos` for
a write that was no server-side apply, since an apply cannot give such a write
up. A document that stays with the build, such as a Secret holding data, is
never named to the script.

A handover changes a running cluster in two ways. Each object Talos created
loses the annotation `config.k8s.io/owning-inventory`, which only Talos set.
Talos decides what to create from its inventory ConfigMap
`kube-system/talos-bootstrap-manifests-inventory` and never from that
annotation, so it creates no object again. Each field that a release dropped
since the cluster's build also goes. Where that field sits in a pod template,
the workload rolls by its own update strategy. Cilium's agent, for example,
restarts on two nodes at a time, as its `maxUnavailable: 2` sets.

`TestAPIServer_AnObjectTalosCreatedKeepsAFieldAReleaseDropsUntilItsComponentsHandoverGivesUpTalossFields`
in `apiserver_handover_test.go` runs these steps through a kube-apiserver at
the Kubernetes release the kit pins. It creates Cilium from
`testdata/v0.53.0/cilium.yaml` as Talos does, applies it and then this
release's Cilium as Argo CD does, and reads `mount-bpf-fs` still in place. It
then runs the handover Job as Argo CD's application controller and reads the
container gone.
`TestAPIServer_AComponentsHandoverGivesUpTalossFieldsOnACustomResourceDefinitionArgoCDAppliesWithoutItsTrackingAnnotation`
does the same for the Cilium policy definition, which Argo CD applies without
its tracking annotation. `rollout/rollout_test.go` covers the script's
refusals with a fake kubectl.

The Barman Cloud plugin's component states a CustomResourceDefinition, the
ObjectStore, so its handover Job relies on the fix released as kit v0.63.0,
which waits for Argo CD's field manager and not for its tracking annotation.
`TestAPIServer_AComponentsHandoverGivesUpTalossFieldsOnEachObjectOfTheBarmanCloudPluginAfterCertManagersDefinitionsExist`
creates the plugin as Talos does after cert-manager's definitions exist, runs
its handover Job as Argo CD's application controller and reads no object that
still names `talos`.

### What the rendered components must look like for Argo CD to read them Synced

Argo CD compares each rendered document with the live object. With
`selfHeal` on, which makes Argo CD apply the document again whenever they
differ, a document that the cluster changes after it applies, or that the API
server stores differently from how it is written, never matches. Its
Application then reads OutOfSync, meaning the cluster differs from the
repository, or Degraded, meaning an object does not run, and the read-back of
a release, described in the previous section, never completes. The committed
manifests therefore say what the cluster ends up holding. The one exception is
a live field, a field that a writer inside the cluster keeps once Argo CD has
created its object, which a component names in `components.Manifest`'s
`LiveFields`. The component's Application then lists the field under
`ignoreDifferences` and syncs with `RespectIgnoreDifferences=true`, which by
Argo CD's documentation keeps self-heal and a later sync from putting the
rendered value back. `rollout.Release` refuses a live field that names no
object, or names the whole object rather than one field inside it.
The priority order of the cluster autoscaler is the only live field, as
[How the cluster autoscaler scales a Cloud pool](#how-the-cluster-autoscaler-scales-a-cloud-pool)
explains. Three rules keep every other field as rendered:

- Both of Istio's validation webhooks, `istiod-default-validator` and
  `istio-validator-istio-system`, render `failurePolicy: Fail`, set by
  `base.validationFailurePolicy` in `components/render/istio-base-values.yaml`
  and `istiod-values.yaml`. Istio's install guide requires this of any tool
  that renders with `helm template` and applies server-side, because istiod
  rewrites the field to Fail once it is ready.
- istiod renders no HorizontalPodAutoscaler and runs one replica, set by
  `autoscaleEnabled: false` and `replicaCount: 1` in
  `components/render/istiod-values.yaml`. No cluster the kit builds serves the
  metrics API an autoscaler reads, so the autoscaler would read Degraded.
- No document declares an empty `labels` or `annotations` map under its
  top-level `metadata`. The API server stores no empty map, and the render
  drops each one from every chart, as `drop_empty_metadata_maps` in
  `scripts/lib/empty-maps.sh` does. A `labels` key anywhere deeper, such as in
  a CustomResourceDefinition's schema or a pod template, is left as it is.
  The Kyverno policy definitions and ztunnel's objects are the charts that
  emit such maps today.

`rendered_set_test.go` checks the three rules over every manifest the kit
renders, and the render's own step against documents that hold each kind of
map.

Rendering and parsing every manifest is slow with Go's race detector, so the
tests of the package at the repository root do it once per run of their test
binary. `renderedManifests` returns the text of each manifest, and
`renderedDocs` the Kubernetes objects parsed from it. Each call returns a copy
of its own, and a test in `rendered_set_test.go` proves that a change to one
copy reaches no other. The first call fills the shared values without a lock,
so no test of this package calls `t.Parallel()`.

### How OpenBao is initialised

OpenBao starts uninitialised. Its first init returns the root token, which
holds every right in the store, and a recovery key, which OpenBao asks for
before it regenerates a root token. Both must reach the owner, the person who
runs mitstack and keeps its keys, without anyone typing them or opening a route
into the cluster.

The init Job sends them through Git. It commits them to the cluster
repository, the GitHub repository the block creates for each cluster and Argo
CD applies, as `openbao-init.asc` at its top. Each is a PGP message to the
recipient key, the owner's OpenPGP public key, which the block's parameter
`openbaoSealKeyRecipient` names and the block passes as `Init.Recipient`. It is
a different key from OpenBao's seal key. The owner keeps its private half, so
only the owner can read the file.

The Job runs `openbaoinit/scripts/openbao-init.sh` in the tools image, in
`mitstack-node`, because that is where the `SealedSecret` `github-deploy-key`
opens. The pod mounts the Secret that `SealedSecret` opens to, holding the
cluster repository's write deploy key, and Kubernetes starts none of its
containers until that Secret exists. The script runs Git over SSH with that key
alone, at the URL `components.RepositorySSHURL` returns. ssh accepts only a
GitHub host key from the `[ssh.github.com]:443` entries the Job's ConfigMap
carries, which are the ones Argo CD trusts.

The script talks only to `openbao-0`, the member OpenBao's Helm guide says to
initialise. The other two members join it through Raft, OpenBao's replicated
storage, and a member that has not joined yet still reads as uninitialised.
Talking to one member keeps the script from initialising a second store. Each
request verifies OpenBao against the cluster's own authority. The script first
encrypts a test message to the recipient key, and stops before it sends
anything when gpg cannot encrypt to it. It then reads the store's state, and
looks for `openbao-init.asc` in a fresh clone of the repository's default
branch.

That clone lands on the pod's small memory disk, which also holds the deploy
key. The cluster repository grows with every commit, so the script
fetches only what it uses. Git brings the commits and directory listings of the
whole history, and the content of the named files alone. Git calls this a
partial clone with a sparse checkout, and `fetch` in `openbao-lib.sh` makes it.
A clone that fails ends with what Git printed, or says that Git printed nothing.

| OpenBao | `openbao-init.asc` | What the Job does |
|---|---|---|
| Uninitialised | Absent | Initialises, commits the file, then sets OpenBao up |
| Initialised | Committed | Changes nothing and exits 0 |
| Initialised | Absent | Exits 1 and says the root token and recovery key are lost |
| Uninitialised | Committed | Exits 1 before the init, since the file may open another store |

The init asks for the recovery key whole, as one share with a threshold of
one, and passes the recipient's binary key as `recovery_pgp_keys`. OpenBao then
returns the recovery key already encrypted, as a binary PGP message. The script
turns that into ASCII armor, the text form between the `BEGIN` and `END` lines
below, and leaves out the CRC24 checksum line that RFC 9580 says not to add.
It encrypts the root token to the same recipient with gpg. It commits both and
pushes the commit with the write key, before any request carries the root
token. A push another writer beat is fetched afresh and tried again. The file
reads:

```text
OpenBao root token:
-----BEGIN PGP MESSAGE-----
...
-----END PGP MESSAGE-----
OpenBao recovery key:
-----BEGIN PGP MESSAGE-----
...
-----END PGP MESSAGE-----
```

Once the init has returned the root token, nothing in OpenBao's answer stops
the script before the commit, since the commit is the only copy of the root
token. A recovery key in the
answer that is missing, or is not one base64 PGP message, is replaced by a line
saying it is lost. The script then commits the root token alone, finishes the
setup, and exits 1 naming the lost recovery key. A pod killed between the init
and the commit still loses both keys. Either the Job then fails, or a pod that
replaces the killed one stops on finding the store initialised with no file.

With the root token, the script enables the KV v2 mount `kv` and Kubernetes
auth, and points that auth method at the API server. It then reads the method's
accessor from `GET /v1/sys/auth`, because the accessor exists only once the
method is enabled. It then writes every policy and role that
`openbaoinit/declared.json` declares, the same file the setup Job keeps OpenBao
at. The read-only policy `app-secrets-reader` names that accessor in its paths. In
this example `auth_kubernetes_f1e2d3c4` stands for the accessor OpenBao
generates:

```hcl
path "kv/data/apps/{{identity.entity.aliases.auth_kubernetes_f1e2d3c4.metadata.service_account_namespace}}/*" {
  capabilities = ["read"]
}
path "kv/metadata/apps/{{identity.entity.aliases.auth_kubernetes_f1e2d3c4.metadata.service_account_namespace}}/*" {
  capabilities = ["read", "list"]
}
```

A token that logged in with a service account in namespace `app-shop` can then
read only `kv/data/apps/app-shop/*`. The policy `app-secrets-writer` follows
the same template, and may create, read and update that one path and its
metadata. External Secrets' PushSecret reads a secret and its metadata before
it writes them.
Neither policy may delete, and neither reaches another namespace's path.

The script writes every policy before any role, so no role names a policy
OpenBao does not hold yet. Each role names the policy of the same name. The
two slice roles let the service account of that name log in from any namespace
named `app-*`, which is every slice's namespace:

| Role | Who may log in | Its policy | Token lifetime |
|---|---|---|---|
| `app-secrets-reader` | The service account `app-secrets-reader` in any `app-*` namespace | `app-secrets-reader` | 15 minutes |
| `app-secrets-writer` | The service account `app-secrets-writer` in any `app-*` namespace | `app-secrets-writer` | 5 minutes |
| `cluster-snapshot` | The service account `mitstack-openbao-snapshot` in `mitstack-node` | `cluster-snapshot`, which may read a raft snapshot | 5 minutes |
| `cluster-setup` | The service account `mitstack-openbao-setup` in `mitstack-node` | `cluster-setup`, which the next section sets out | 5 minutes |

A slice's SecretStore for reading names the role and service account
`app-secrets-reader`, and the one its PushSecret writes through names
`app-secrets-writer`. A slice therefore needs no policy or role written after
the init, and a new slice needs nothing written at all. Anyone who can create a
namespace named `app-*` and a service account of either name in it can log in
to that namespace's own path, so creating such namespaces stays with the block
that renders slices.

The root token lives in the script's memory alone. The script hands curl each
header that carries a token on curl's standard input, through the shell's
builtin `printf`, and never prints a token.

The script sorts each answer OpenBao gives a call. It tries again when a later
try may get a different answer, and it ends the Job when no later try can:

| What OpenBao answers | What the script does |
|---|---|
| Nothing, because the connection is refused, times out or fails its TLS check | Waits and tries again |
| 429, 500 or 503, which OpenBao's documentation gives for a standby member, an internal error, and a store that is [sealed](https://openbao.org/docs/concepts/seal/), which means it cannot decrypt its stored data yet, or down for maintenance | Waits and tries again |
| 400, 403, 404 or 405, which the documentation describes as a fault in the request | Exits 1 and names the method, the path and the status |
| Any other status | Waits and tries again, since the documentation does not say whether a later try gets a different answer |

For example, a store that answers 403 to the script's first read ends the Job
with these two lines:

```text
openbao-init: OpenBao answered 403 to GET sys/init
openbao-init: reading OpenBao's init state met an answer that waiting cannot change, so this Job ends
```

The two writes that enable the mount and the auth method take one more step.
OpenBao 2.7.1 answers a repeat of either 400 "path is already in use", and a
repeat of each other write the script sends 204. A write whose answer was lost
can still land after the next try has read the listing, so that try's write
meets the 400 with nothing wrong. The script reads `GET /v1/sys/mounts` or
`GET /v1/sys/auth` before each try and skips a path already listed. After a
write that fails, it reads the listing again, and the step succeeds when the
path is now listed. Otherwise the failed write's answer stands, as the table
gives it.

The script holds the root token uncommitted only between the init's answer and
the commit, and it sends OpenBao nothing in that time. It retries the steps in
between without limit: encrypting the token, cloning the repository, and
writing, committing and pushing the file. The commit counts as made only when
writing the file, the Git commit and the push each succeed. The Job sets no
`activeDeadlineSeconds`, a time limit on the whole Job, because Kubernetes ends
a Job's running pod once that limit passes, whatever the pod holds.

The Job's pod failure policy, its rules for what a failed pod means, has two
rules, and Kubernetes reads them in order. The first sets aside a pod that
Kubernetes itself disrupts, such as one evicted from a node that is going
away, so Kubernetes replaces that pod. The second fails the Job as soon as the
script exits non-zero. Without the second rule Kubernetes would start a new
pod. After the commit that pod finds the file, changes nothing and exits 0, so
the Job would read as complete with the setup unfinished.

A pod lost after the commit may leave the mount, the auth method, its
configuration, a policy or a role unwritten. The pod that replaces it finds the
file, changes nothing and exits 0, so a complete Job does not prove the setup
finished when a pod was lost on the way. A Job that ends on a 400, 403, 404 or
405 after the commit leaves the same steps unwritten. The setup Job then writes
a missing policy or role within the hour, once the `cluster-setup` role it
logs in through is written. When the init stopped before writing that role,
the setup Job cannot log in, and the owner hands it the root token once, as
[How an earlier store gets the setup role](#how-an-earlier-store-gets-the-setup-role)
explains. A missing mount, auth method or configuration
stays with the owner, who decrypts the root token from `openbao-init.asc` and
writes it.

### How OpenBao's policies and roles are kept

This section is for you if you change a policy or role OpenBao holds, or run a
cluster whose OpenBao an earlier kit release initialised. A kit release
changes OpenBao's policies and roles on a running cluster through the CronJob
`mitstack-openbao-setup`, OpenBao's setup Job, which Kubernetes starts every
hour. A store here means one cluster's OpenBao and everything it holds. The
Job logs in with its Kubernetes service account's token, so it holds no root
token, OpenBao's token with every right, between runs. Its own role is still
root in effect, as the policy below explains. It holds a root token only once,
on a store a kit release before 0.172.0 initialised, as [How an earlier store gets the setup role](#how-an-earlier-store-gets-the-setup-role)
explains. From the owner's step until the Job removes the sealed file, the
Secret `mitstack-openbao-root-token` holds that token in the cluster.

The kit's file `openbaoinit/declared.json` declares each policy, by its paths
and capabilities, and each role. Its `retired` lists name the policies and
roles a later release removes. `openbaoinit.Declared` hands the file to the
setup Job and to OpenBao's init Job, which [How OpenBao is initialised](#how-openbao-is-initialised)
describes.
`Plane.Release` carries the setup Job on a cluster that hosts the platform,
and `components.Set.OpenBaoSetup` renders it in `mitstack-node`.

Every hour the Job runs `openbaoinit/scripts/openbao-setup.sh` in the tools
image, after the steps it shares with the init Job in `openbao-lib.sh` and the
engine steps in `openbao-engine.sh`:

1. It logs in to OpenBao through the Kubernetes auth role `cluster-setup`,
   with its service account's own token, and gets a token that lasts five
   minutes.
2. It reads the Kubernetes auth accessor from `GET /v1/sys/auth`.
3. It writes every declared policy, then every declared role.
4. It deletes each retired role, then each retired policy. A policy or role
   the file neither declares nor retires stays as it is, since a person may
   have written it.
5. It keeps Harbor's login and engine, as [How a listed repository pushes to Harbor](#how-a-listed-repository-pushes-to-harbor)
   describes.
6. It writes the known value that the node report reads, only while OpenBao
   holds none, as [How a drill reads what a cluster still serves](#how-a-drill-reads-what-a-cluster-still-serves)
   describes.
7. It deletes the secrets of each app removed from the cluster, as
   [How a removed app's secrets leave OpenBao](#how-a-removed-apps-secrets-leave-openbao)
   describes.

The Job tries each request once. A failure ends the run with exit 1, and the
CronJob's next hourly run starts over, so the Job waits on no timer. The one
exception is a commit to the cluster repository, which the Job makes only
while it takes over a root token, as the next sections describe: a push that fails is tried again at once from a fresh clone, up to
three tries in all. Each clone fetches only the files the Job uses, as
[How OpenBao is initialised](#how-openbao-is-initialised) explains.

Beside the paths of Harbor's login and engine, which `declared.json` lists, the
`cluster-setup` policy holds these:

```hcl
path "sys/policies/acl/*" {
  capabilities = ["create", "update", "delete"]
}
path "auth/kubernetes/role/*" {
  capabilities = ["create", "update", "delete"]
}
path "sys/auth" {
  capabilities = ["read"]
}
path "kv/metadata/apps/" {
  capabilities = ["list"]
}
path "kv/metadata/apps/+/" {
  capabilities = ["list"]
}
path "kv/metadata/apps/+/+" {
  capabilities = ["delete"]
}
path "kv/metadata/probe/known" {
  capabilities = ["read"]
}
path "kv/data/probe/known" {
  capabilities = ["create"]
}
```

The first two paths let the Job write and delete policies and Kubernetes auth
roles. The three under `kv/metadata/apps/` let it list the apps' names and
their secrets' names, and delete a secret with all its versions. A `+` stands
for one part of a path, so the Job reaches no other app path and nothing
nested below a secret. The last two let it see whether the known value exists
and create it, and OpenBao refuses a second write. It cannot read a policy,
read or write an app's secret value, or mint a token. The `read` on `sys/auth` lets it read the accessor the slice
policies name. It needs no `sudo` there, the capability OpenBao asks for on
the paths it guards most. OpenBao 2.7.1 lists `auth/*` among
its system backend's root paths, which need `sudo`, in
`internal/vault/logical_system.go`. That prefix covers each path below
`sys/auth/` and leaves out the listing at `sys/auth` itself. A policy
written through the first path may still grant any right, so whoever can run
a pod as `mitstack-openbao-setup` in `mitstack-node` can reach every secret.
That grant is acceptable for the reason the topology labeller's is: the right
to create pods in `mitstack-node` already reaches further, since a pod there
can mount any Secret in the namespace.

#### How a removed app's secrets leave OpenBao

This section is for you if you remove an app, or want to know what protects a
live app's secrets from this step. No app's own policy can delete a secret, so
a removed app leaves its values in OpenBao until the setup Job deletes them.
The Job deletes an app's secrets only when all of these hold:

- The cluster's Kubernetes API answers with its namespaces, and the app's
  namespace is not among them.
- The cluster repository's default branch holds no file of the app: no folder
  named after its namespace, and no file whose name is the namespace, alone or
  followed by a dot or a dash, such as `app-shop-quota.json`. A file that
  starts with the name of another app the branch declares, such as
  `app-shop-api-quota.json`, belongs to that other app.
- The branch's history holds a commit that dropped
  `cluster/<namespace>-namespace.json`, the file that declares the namespace.
- That commit is more than 24 hours old.

A merge, a squash and a commit made through GitHub's API carry the time they
reached the default branch. A commit you push straight onto that branch
carries the time you made it, so a removal you committed yesterday and push
today gets no 24 hours. The same happens when Argo CD removes the namespace
more than a day after the commit, because its sync was paused or failing. Merge
the removal of an app you may still want back, and keep its sync running.

A missing namespace proves nothing on its own. During a rebuild it is gone
for a while, and the repository still declares it then. The history rules out
a repository made anew, which declares no app and never dropped one. The 24
hours leave you time to revert a removal, or to add an app again under its old
name, with its secrets still there.

A read that fails ends the run with nothing further deleted, and the next
hourly run starts over. The Job reads OpenBao's list of apps and the cluster's
namespaces before it deletes anything, so a failure there leaves every secret
in place. It then clones the repository again before it judges each app, which
shows it an app you added back while it runs. The Job also refuses a list of
namespaces without `kube-system`, which every cluster has. When an app's
namespace is missing and the repository gives no proof of its removal, the Job
keeps the secrets and says why in its log, naming the first file of the app
that is left. It looks only at names that begin with `app-`, the names
OpenBao's roles let an app log in under.

A removed app may hold a value below a secret's own path, such as
`apps/app-shop/folder/key`, which the Job's policy cannot reach, or a secret
whose name holds a space or another character no Kubernetes key has. The Job
then keeps all of that app's secrets, deletes those of every other removed app,
and ends with exit 1 naming the app. A person deletes them with a root token.

The Job deletes each secret's metadata, which takes every version with it, so
the values are gone from OpenBao for good. The cluster's OpenBao snapshots
still hold them until each snapshot expires, as
[How a cluster saves its etcd and OpenBao snapshots](#how-a-cluster-saves-its-etcd-and-openbao-snapshots)
explains.

#### How an earlier store gets the setup role

A store that a kit release before 0.172.0 initialised holds no `cluster-setup`
role. The Job's login fails there, so it reads and writes nothing, and it ends
naming OpenBao's answer and the owner's step. The CronJob carries the label
`mitstack.dev/subscription`, which the node report reads, so its failed run
shows in the node report's
`scheduledJobs` member, which [What the node report carries](#what-the-node-report-carries)
describes.

The owner hands the Job the root token once. The step needs a clone of the
cluster repository, a clone of this kit's repository, Go, gpg holding the
owner's private OpenPGP key, and awk. Sealed Secrets is the cluster's
controller that opens a sealed file into a Secret, and only it holds the key
that opens one.

1. In the clone of the cluster repository, the owner decrypts the root token
   from `openbao-init.asc` and seals it to the cluster's Sealed Secrets
   certificate, which the repository holds as `sealed-secrets.crt`. The awk
   step skips the file's first line, the heading `OpenBao root token:`, and
   stops at the heading `OpenBao recovery key:`, so gpg reads only the root
   token's PGP message. The token passes from gpg to `cmd/openbao-seal-root`
   through a pipe, so it never reaches a file, the shell's history or the
   process list. With the kit cloned at `~/talos-cluster-kit`, the command is:

   ```bash
   awk '/^OpenBao recovery key:/{exit} NR>1' openbao-init.asc | gpg --decrypt |
     go run -C ~/talos-cluster-kit ./cmd/openbao-seal-root --certificate "$PWD/sealed-secrets.crt" > cluster/openbao-root-token.yaml
   ```

   When gpg or the command fails, the shell has still created
   `cluster/openbao-root-token.yaml`, empty. The owner deletes it and commits
   nothing.

2. The owner commits and pushes `cluster/openbao-root-token.yaml`. Argo CD
   applies it, and Sealed Secrets opens it into the Secret
   `mitstack-openbao-root-token`, which only the setup Job mounts.

The sealed file carries the annotation `mitstack.dev/sealed-to`, the SHA-256
of the certificate it was sealed to. On its next run the Job adopts the token
in this order:

1. It checks that the annotation names the repository's certificate, that
   Sealed Secrets has opened the Secret, and that OpenBao accepts the token and
   reports it holds the root policy.
2. With that token it writes the `cluster-setup` policy and role. It then asks
   OpenBao's `auth/token/create-orphan` for a fresh root token, an orphan,
   which is a token minted with no parent token.
3. It checks that the fresh token holds the root policy, has no parent and
   has no expiry. Otherwise it stops.
4. It commits `openbao-init.asc` with the fresh token, encrypted to the
   owner's OpenPGP key, in place of the old one. The recovery part stays byte
   for byte.
5. With the fresh token it revokes the old one through
   `auth/token/revoke-orphan`, then checks the fresh token still works.
6. It removes `cluster/openbao-root-token.yaml` by a commit, which Argo CD
   applies in its own time. Without waiting for that, the Job logs in
   through its role and writes the declared set.

The fresh token goes into `openbao-init.asc` before the old one is revoked. A
run that fails in steps 2 to 4 leaves the file opening the old token, which
OpenBao still takes, and a run that fails in step 5 leaves it opening the
fresh one. When a run stops after step 2 and its commit has not landed, the
Job revokes the fresh token on its way out, since no file records it. When it
cannot read the cluster repository to tell whether the commit landed, it
keeps the fresh token and says so. A pod that is killed outright, with no
chance to run that last step, leaves the fresh token valid with no record. So
does a mint whose answer never arrives, since the Job then never learns the
token.
The Job's `backoffLimit` of 0 means Kubernetes starts no second pod in the
same run, so one run mints at most one fresh token.

A run that fails in step 5 or 6 leaves the sealed file in the repository. The
next run sees that `openbao-init.asc` changed in a commit after the sealed
file's. It then revokes the old token, if OpenBao still takes it, and removes
the sealed file, without minting another token. Only a commit the Job made
counts, one whose author is `openbao-setup@mitstack.dev`. A person who
re-encrypts `openbao-init.asc` by hand after sealing the token leaves the next
run adopting the token as in step 1.

Whether OpenBao 2.7.1 keeps an orphan valid once the token that minted it is
revoked is unproven. If the check in step 5 finds the fresh token stopped
working, `openbao-init.asc` opens a token OpenBao no longer takes. The Job
then stops and says that a new root token needs the recovery key. The owner
then mints one with `bao operator generate-root`, which asks for the recovery
key in `openbao-init.asc`. Only that one run fails. The next run finds the
sealed token refused after the Job's own commit, removes the sealed file and
ends green, so the failed run is the only warning.

| What the Job meets | What it does |
|---|---|
| A login OpenBao refuses, with no sealed file | Exits 1, naming the status, `openbao-seal-root` and `cluster/openbao-root-token.yaml` |
| A `sealed-secrets.crt` it cannot read as a certificate | Exits 1 saying it cannot read it, writing nothing |
| A sealed file whose annotation names another certificate | Exits 1 naming `sealed-secrets.crt`, writing nothing |
| A sealed file Sealed Secrets has not opened yet | Exits 1 and tries again on the next run |
| A sealed token OpenBao refuses, after a commit replaced `openbao-init.asc` | Removes the sealed file, then logs in through its role |
| A sealed token OpenBao refuses, with no such commit | Exits 1 naming `cluster/openbao-root-token.yaml` and keeps it, writing nothing |

### How the Talos secrets bundle reaches the owner

The Talos secrets bundle holds the cluster's certificate authorities, its
tokens and its encryption keys. A rebuild of the cluster in a new account
reads it back, so it must outlive the cluster. A cluster that hosts the
platform therefore sends it to the owner
through Git, the same way OpenBao's init Job does. It commits the bundle to
the cluster repository as `talos-secrets.asc`, a PGP message to the recipient
key that the ConfigMap `mitstack-openbao-init` carries.

Two CronJobs in `mitstack-node`, set out in `talossecrets/talos-secrets.yaml`,
split the work so that no pod holds both powers.

| CronJob | What it holds | What it does |
|---|---|---|
| `mitstack-talos-secrets-seal` | A Talos identity with the `os:admin` role alone, and a Kubernetes account that may read and patch the ConfigMap `mitstack-talos-secrets`, since `kubectl patch` reads an object before it patches it, and nothing else | Reads its own control-plane node's configuration, derives the bundle from it with `talosctl gen secrets --from-controlplane-config`, encrypts it to the recipient, and writes only the PGP message to the ConfigMap |
| `mitstack-talos-secrets-push` | The Secret `github-deploy-key`, and a Kubernetes account that carries no token | Reads the message through the ConfigMap's volume, and commits and pushes it unless the repository holds `talos-secrets.asc` already |

`os:admin` is the only Talos role that reads a node's configuration, and the
configuration holds every key the bundle holds. Neither Kubernetes account may
read a Secret. The node's configuration lands only in the seal pod's memory
volume, and the script removes it before it exits. The bundle passes straight
from `talosctl` into gpg and never lands at all. Neither script prints a line
of the bundle, so no log, event or termination message carries one. The push
commits nothing but one armored PGP message, which gpg must read as opening
with a session key encrypted to a public key.

The push clones the repository's latest commit onto its memory disk, with the
content of `talos-secrets.asc` alone, for the reason
[How OpenBao is initialised](#how-openbao-is-initialised) gives. It needs none
of the earlier commits.

Both CronJobs run every 15 minutes, the push five minutes after the seal. A
seal that finds the message in the ConfigMap already reads nothing from its
node, and a push that finds the file committed already makes no commit. A push
GitHub refuses fails naming GitHub's answer, and the next run pushes the same
message. The [flows table](#which-flows-the-hosting-namespaces-allow) lists
what each pod may reach.

Only a release carries them. The served set holds the same bytes for every
cluster, but the CronJobs name this cluster's tools image and repository. The
user data of the
[serving server](#how-the-hosting-set-reaches-the-builder), which carries the
hosting set's inline manifests, has no room for them. They are CronJobs
because a component's Job stays with the build and never reaches the
repository, as
[How a running cluster takes a release's components](#how-a-running-cluster-takes-a-releases-components)
explains,
while a CronJob reaches it like any other workload. A new cluster therefore
runs them from its first release, as it does the telemetry Collector.

Until the file lands, the block reads a running cluster that hosts the platform
as not yet present, and names the missing `talos-secrets.asc` as the reason.
It names beside it any component the release has not applied, such as the
CronJobs' own. Once the file lands, the block returns its content as the
output `talosSecrets`. A failed seal or push leaves its failed pod, which the
node report carries as it carries the failed pod of every kit Job.

### How OpenBao's members take a new revision

This section is for you if you change OpenBao's configuration or its image, or
read why a member restarted after a release. OpenBao runs as three members,
the pods `openbao-0`, `openbao-1` and `openbao-2` of the StatefulSet
`openbao`, the Kubernetes object that runs a fixed set of named pods. One
member is active and serves every request. The other two are standbys, which
keep a copy of its data and take over if it fails.

The StatefulSet updates `OnDelete`, so Kubernetes replaces a member's pod only
once something deletes it. OpenBao's Kubernetes guide asks for that strategy,
because the standbys must be upgraded before the active member, and a failover
to an older OpenBao must never happen. Nothing in Kubernetes deletes a
member's pod for you, so talos-cluster-kit runs a Job that does.

The StatefulSet records each version of its pod template as a revision, and
names the one it creates new pods from as its `updateRevision`. The chart's
`server.configAnnotation` writes a checksum of the configuration into each
member's pod template, as the annotation
`openbao.hashicorp.com/config-checksum`. A release that changes the
configuration therefore changes the template, and the StatefulSet records a
new revision. A new OpenBao image changes the template the same way. The
release that first carries the checksum changes the template too, so it moves
each member once.

`Release.Files` adds the rollout Job to OpenBao's file as an Argo CD PostSync
hook. Argo CD runs a PostSync hook once every Sync hook has succeeded and every
object reads Healthy. The Job runs after the handover for that reason, since
the handover can still change the StatefulSet's template. Argo CD reads an
`OnDelete` StatefulSet Healthy once its pods are Ready, whatever revision they
run.

The Job moves one member in each pass, and each pass reads the members again,
so a member that turns active or sealed during the run is judged as it then
is. Raft is how the members agree on each write, and each write gets an
index. A member's `raft_committed_index` is the last write the members have
agreed on, and its `raft_applied_index` is the last one it has applied to its
own copy.

1. The Job reads the StatefulSet's `updateRevision` once. Each pass then reads
   the members. A member whose label `controller-revision-hash` names that
   revision is up to date, and when every member is, the Job ends.
2. A pass moves no member unless all three exist, each reads Ready and
   unsealed, and exactly one carries `openbao-active=true`. OpenBao's
   Kubernetes service registration writes the labels `openbao-active` and
   `openbao-sealed`.
3. It picks the first outdated standby by name, or the active member once no
   outdated standby is left.
4. It reads `raft_committed_index` from the member that is active in that
   pass, and waits until OpenBao's disruption budget allows a disruption. The
   budget is the PodDisruptionBudget `openbao`, Kubernetes's limit on how many
   of the members may be down by choice at once, and its `maxUnavailable: 1`
   allows one.
5. It reads the members once more. Should the picked member now read active
   while an outdated standby is left, the pass evicts nothing and the next
   pass picks again. Otherwise it asks the API server to evict the picked
   member's pod through the Eviction API.
6. It watches the member's pod until the StatefulSet controller has created it
   again at the new revision, Ready and unsealed.
7. It reads the member's `raft_applied_index`, and starts the next pass only
   once that index has reached the commit it read before the eviction.

The reads and the wait before an eviction can take up to 30 seconds each, and
leadership can move during them. Step 5 therefore reads the labels again just
before the eviction, with no other call between the two.

The Job evicts at most as many times as the StatefulSet has replicas, so a
member that stays outdated fails the Job once the evictions run out, rather
than keep the Job evicting. A pass that evicts nothing counts against a second
bound, also one per replica. Leadership that moves onto the picked member more
often than that has not settled, so the Job fails, and Argo CD's retry starts
a fresh Job.

For example, with `openbao-1` active and all three members outdated, the
passes evict `openbao-0`, then `openbao-2`, then `openbao-1`. Should
leadership move to `openbao-2` during the first pass, the second pass evicts
`openbao-1`, now a standby, and the third evicts `openbao-2`. Should
`openbao-0` turn active just before its eviction in the first pass, that pass
evicts nothing, and the next three evict `openbao-1`, then `openbao-2`, then
`openbao-0`.

The Job reads `sys/leader` inside a member with
`kubectl exec <member> -c openbao -- bao read -tls-skip-verify -format=json sys/leader`.
`bao` is OpenBao's command-line client, and `-tls-skip-verify` has it accept
the listener's certificate without checking it. The client calls
`https://127.0.0.1:8200`, the address the member's `BAO_ADDR` names in
`components/openbao/openbao.yaml`, so the call stays on the member's own
loopback interface, where no other host can answer it. The member's readiness
probe, `bao status -tls-skip-verify`, calls the same address the same way.
OpenBao answers `sys/leader` without a token, from the member's own Raft
indexes. The exec runs
through the API server and the member's kubelet, so the Job needs no flow to
OpenBao's port 8200.

Each wait has a bound. A wait that misses its bound fails the Job, which then
evicts no other member, and the script asks nothing again on a timer.
Argo CD's retry of the failed sync, after 30 seconds and doubling to at most
5 minutes, runs a fresh Job that starts from what it then reads.

| Wait | Bound |
|---|---|
| A member's return after its eviction | 300 seconds, for its preStop hook, the command Kubernetes runs in the container before stopping it, and its grace period, the 10 seconds Kubernetes then waits for the container to exit, and for its start, a new image's pull and its unseal |
| Each read of the StatefulSet or the members, each read inside a member, each wait for the disruption budget, and each eviction | 30 seconds, under `timeout` |
| The whole Job | An `activeDeadlineSeconds` of 1,860. Each of the three passes that evict takes 480 seconds: 300 for the member's return, and 30 for each of its six calls, which are the members' read, the read of the active member's commit, the wait for the budget, the members' second read, the eviction and the read of the member's applied index. Each of up to three passes that evict nothing takes 120 seconds, 30 for each of its first four calls. The StatefulSet's read and the members' last read take 60 |

The script bounds each call with `timeout` rather than kubectl's
`--request-timeout`. That flag takes kubectl off the pod's in-cluster
configuration, and kubectl then calls `localhost:8080`. kubectl's own wait
gives up at once while no pod holds the member's name, which is so between the
old pod's deletion and the new one's creation. One `kubectl get --watch`
therefore spans both, as the handover's watch does.

The API server takes an eviction only while the budget's status allows a
disruption. The disruption controller writes that status once it has counted
the members that read Ready, so a member that has just returned may not count
yet. Before each eviction the Job therefore runs
`kubectl wait --for=jsonpath='{.status.disruptionsAllowed}'=1` on the budget.
Once the controller counts all three members, the budget, with
`maxUnavailable: 1`, allows one disruption, which is what the wait reads for.
Without the wait, an eviction the API server refused would fail the Job. The
`openbao` application's sync would then read red until Argo CD's retry ran
the Job again, though nothing is wrong. Should the budget still allow no
disruption after 30 seconds, the Job fails and evicts nothing.

The script bounds that wait with `timeout`, as it bounds every call, and so
turns kubectl's own time-out off. kubectl exits 1 both when its own time-out
runs out and when the API server refuses, while `timeout` exits 124, so only
`timeout` lets the script tell a missed bound from a refusal. kubectl has no
setting for no time-out, so the script passes `--timeout=-1s`, which kubectl
reads as a week.

The Job runs in the `openbao` namespace under the ServiceAccount
`mitstack-openbao-rollout`. The chart's `extraObjects`, in
`components/render/openbao-values.yaml`, state that account, a Role and a
RoleBinding, so they sync with OpenBao's other objects. The Role grants these
rights in that namespace alone:

| Resource | Verbs |
|---|---|
| `pods` | `get`, `list`, `watch` |
| `statefulsets` | `get` |
| `pods/eviction` | `create` |
| `pods/exec` | `create` |
| `poddisruptionbudgets`, the budget `openbao` alone | `get`, `watch` |

The rule on the budget names it through the chart's own `openbao.fullname`
template, so it follows the name the chart gives the budget. Kubernetes lets a
rule that names a resource hold a watch of it when the request selects that
name with a `metadata.name` field selector. `kubectl wait` at v1.37.1 reads the
budget that way. client-go's `WatchListClient` gate, on by default since 1.35,
makes its first read a watch with `sendInitialEvents=true` rather than a list.
So the account may wait on its one budget, but may not list budgets or read
another one.

The Job does not use Argo CD's application controller's account, which may
change every object. The policy `mitstack-hosting-flows` lets the Job reach
the API server and nothing else. Ambient mode adds no container to the Job's
pod, so the pod ends once its one container exits.

`rollout/openbao_rollout_test.go` runs the script against a fake kubectl. It
proves that the Job evicts nothing when every member is current, and evicts
standby, standby, then leader. It proves that each pass reads the members
again: leadership that moves to an outdated standby sends that member last,
leadership that moves to a member already moved changes where the commit is
read, and a member that reads sealed between passes stops the run. A standby
that turns active just before its eviction is not evicted then and goes last,
and three passes that each find leadership moved onto their member fail the
Job with no eviction. A member that never reads the new revision fails the
Job after three evictions. It
proves that the Job waits on the budget before each eviction, and that a wait
that misses its bound or is refused evicts nothing. It also proves that a
member that returns behind the leader's commit, or not at all, stops the run.
`apiserver_openbao_rollout_test.go` runs the Job's container from the tools
image against a real API server under the Job's own account. It proves the
account's rights, including a wait on the budget by name, and the order of
the evictions, with each pass reading the members the API server then holds.
It proves that the Job waits while the budget allows no
disruption and evicts once it allows one. A budget that allows none within
the bound fails the Job before any eviction. That API server runs no kubelet,
so a stand-in answers the exec once the API server has authorized it. The
test writes the budget's status as the disruption controller would. It raises
the budget only once the Job's wait, run verbosely, logs that its watch holds
the budget.

### The documentation the hosting set follows

| Page | What the set takes from it |
|---|---|
| [Talos: inlineManifests and extraManifests](https://docs.siderolabs.com/kubernetes-guides/advanced-guides/inlinemanifests) | A served manifest is fetched from its URL, an inline one lives in the configuration, and Talos only creates objects |
| [Talos: User Volumes](https://docs.siderolabs.com/talos/v1.14/configure-your-talos-cluster/storage-and-disk-management/disk-management/user) | A user volume mounts at `/var/mnt/<name>`, and a `directory` volume lives on `EPHEMERAL` |
| [Talos: disk layout](https://docs.siderolabs.com/talos/v1.14/configure-your-talos-cluster/storage-and-disk-management/disk-management/layout) | `EPHEMERAL` takes all unallocated space by default |
| [Talos: Local Storage](https://docs.siderolabs.com/kubernetes-guides/csi/local-storage) | Local storage is lost when its machine fails |
| [OpenBao: TCP listener](https://openbao.org/docs/configuration/listener/tcp/) | TLS is on unless `tls_disable` is set, and `tls_auto_reload` picks up a renewed certificate |
| [OpenBao: Integrated Storage (Raft)](https://openbao.org/docs/configuration/storage/raft/) | `path`, `retry_join` with `leader_ca_cert_file`, and the node ID from `BAO_RAFT_NODE_ID` |
| [OpenBao: static seal](https://openbao.org/docs/configuration/seal/static/) | The key is 32 bytes, read through `file://` |
| [OpenBao: `/sys/init`](https://openbao.org/api-docs/system/init/) | `recovery_shares`, `recovery_threshold` and `recovery_pgp_keys`, each key the base64 of its binary form, apply to an auto-unseal such as the static seal |
| [OpenBao: HTTP API](https://openbao.org/docs/api/) | OpenBao treats `PUT` and `POST` as synonyms. Its list of HTTP status codes describes 400, 403, 404 and 405 as a fault in the request, and says to try again later on 500 and 503 |
| [OpenBao: running OpenBao on Kubernetes at v2.7.1](https://github.com/openbao/openbao/blob/v2.7.1/website/content/docs/platform/k8s/helm/run.mdx#L371-L373) and [upgrading an HA cluster](https://github.com/openbao/openbao/blob/v2.7.1/website/content/docs/guides/upgrade/ha.mdx) | The StatefulSet updates `OnDelete` because the standbys are upgraded before the active member, and a failover to an older OpenBao must be avoided |
| openbao-helm 0.30.2: [`server.configAnnotation`](https://github.com/openbao/openbao-helm/blob/openbao-0.30.2/charts/openbao/values.yaml#L782-L787) and [`extraObjects`](https://github.com/openbao/openbao-helm/blob/openbao-0.30.2/charts/openbao/values.yaml#L1519-L1520) | The checksum annotation on the pod template, for use with `OnDelete`, and extra manifests the chart renders |
| [OpenBao: `/sys/leader`](https://openbao.org/docs/api/system/leader/), [its route at v2.7.1](https://github.com/openbao/openbao/blob/v2.7.1/internal/http/handler.go#L169) and [its answer](https://github.com/openbao/openbao/blob/v2.7.1/internal/vault/logical_system.go#L4582-L4602) | The path takes no token and answers with the member's own `raft_committed_index` and `raft_applied_index` |
| [Argo CD v3.5.5: sync phases and hooks](https://github.com/argoproj/argo-cd/blob/v3.5.5/docs/user-guide/sync-waves.md) | A PostSync hook runs once every Sync hook succeeded and every object reads Healthy, a failed one fails the sync, and `BeforeHookCreation` deletes the earlier hook before a new one |
| [Argo CD v3.5.5: StatefulSet health](https://github.com/argoproj/argo-cd/blob/v3.5.5/gitops-engine/pkg/health/health_statefulset.go#L57-L62) | An `OnDelete` StatefulSet reads Healthy once its pods are Ready |
| [Kubernetes: API-initiated eviction](https://kubernetes.io/docs/concepts/scheduling-eviction/api-eviction/) | An eviction respects the disruption budget and the grace period, and answers 429 while the budget allows no disruption |
| [Kubernetes v1.37.1: the disruption controller's count](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/disruption/disruption.go#L921-L934) | A pod counts as healthy only while it reads Ready and is not being deleted |
| [Kubernetes: RBAC, referring to resources](https://kubernetes.io/docs/reference/access-authn-authz/rbac/#referring-to-resources) | A rule may name its resources in `resourceNames`, and a list or watch it holds must select that name with a `metadata.name` field selector |
| [kubectl v0.37.1: `wait`'s timeout](https://github.com/kubernetes/kubectl/blob/v0.37.1/pkg/cmd/wait/wait.go#L158), [its watch of one object](https://github.com/kubernetes/kubectl/blob/v0.37.1/pkg/cmd/wait/condition.go#L140-L170) and [its exit status](https://github.com/kubernetes/kubectl/blob/v0.37.1/pkg/cmd/util/helpers.go#L152-L218) | A negative `--timeout` waits a week, the wait reads the object through a list and watch that select its name, and kubectl exits 1 on a time-out as on a refusal |
| [client-go v0.37.1: `WatchListClient`](https://github.com/kubernetes/client-go/blob/v0.37.1/features/known_features.go#L141-L144) | The gate is on by default from 1.35, so a client's first read streams as a watch |
| [client-go v0.37.1: `DeferredLoadingClientConfig.ClientConfig`](https://github.com/kubernetes/client-go/blob/v0.37.1/tools/clientcmd/merged_client_builder.go#L96-L128) | kubectl takes the in-cluster configuration only while its flags leave the default configuration unchanged |
| [Kubernetes: how a Job ends](https://kubernetes.io/docs/concepts/workloads/controllers/job/#job-termination-and-cleanup) | Once a Job reaches `activeDeadlineSeconds`, Kubernetes ends all of its running pods |
| [Kubernetes: a Job's pod failure policy](https://kubernetes.io/docs/concepts/workloads/controllers/job/#pod-failure-policy) | The policy's rules are read in order, `FailJob` on a container's exit code fails the Job, and `Ignore` on the condition `DisruptionTarget` keeps a disrupted pod out of the count `backoffLimit` holds |
| [Kubernetes: customizing the termination message](https://kubernetes.io/docs/tasks/debug/debug-application/determine-reason-pod-failure/#customizing-the-termination-message) | Under `terminationMessagePolicy: FallbackToLogsOnError`, a container that exited with an error and left its termination message file empty takes the last chunk of its log, at most 2048 bytes or 80 lines, and the kubelet truncates a message past 4096 bytes |
| [OpenBao: HA with Raft on Kubernetes](https://openbao.org/docs/platform/k8s/helm/examples/ha-with-raft/) | You initialise `openbao-0`, and the other members join it |
| [OpenBao: Kubernetes auth API](https://openbao.org/api-docs/auth/kubernetes/) and [its login check at v2.7.1](https://github.com/openbao/openbao/blob/v2.7.1/internal/builtin/credential/kubernetes/path_login.go#L361-L369) | A role binds service account names and namespaces, and a login matches each against the role's list as a glob, so `app-*` admits every slice namespace |
| [External Secrets: PushSecret to Vault at v2.11.0](https://github.com/external-secrets/external-secrets/blob/v2.11.0/providers/v1/vault/client_push.go) | A push reads the path and its metadata, then writes the metadata and the path |
| [OpenBao: `/sys/auth`](https://openbao.org/api-docs/system/auth/) and [`/sys/mounts`](https://openbao.org/api-docs/system/mounts/) | Each listing names a method by its path, with its `accessor`, and `options.version` set to `"2"` mounts KV v2 |
| [OpenBao: KV v2](https://openbao.org/docs/secrets/kv/kv-v2/) | A policy names a secret under `data/` and its listing under `metadata/` |
| [OpenBao: Kubernetes auth](https://openbao.org/docs/auth/kubernetes/) and [its API](https://openbao.org/api-docs/auth/kubernetes/) | `kubernetes_host` is required, a pod's own token and CA serve for the review, and a login's alias carries `service_account_namespace` |
| [OpenBao: templated policies](https://openbao.org/docs/concepts/policies/#templated-policies) and [`/sys/policies/acl`](https://openbao.org/api-docs/system/policies/) | A path may name `identity.entity.aliases.<mount accessor>.metadata.<key>` |
| [GitHub: managing deploy keys](https://docs.github.com/en/authentication/connecting-to-github-with-ssh/managing-deploy-keys#deploy-keys) | A deploy key reaches one repository, is read-only unless granted write access, and goes with that repository |
| [GitHub: using SSH over the HTTPS port](https://docs.github.com/en/authentication/troubleshooting-ssh/using-ssh-over-the-https-port) | `ssh.github.com` takes SSH on port 443, at `ssh://git@ssh.github.com:443/<owner>/<repo>.git` |
| [Argo CD: private repositories](https://argo-cd.readthedocs.io/en/stable/user-guide/private-repositories/) and [declarative setup](https://argo-cd.readthedocs.io/en/stable/operator-manual/declarative-setup/#repositories) | A Secret labelled `argocd.argoproj.io/secret-type: repository` carries `type`, `url` and `sshPrivateKey`, and SSH host keys come from `argocd-ssh-known-hosts-cm` |
| [Argo CD: webhook notifications](https://argo-cd.readthedocs.io/en/stable/operator-manual/notifications/services/webhook/) and [notifications-engine's `replaceServiceConfigSecrets`](https://github.com/argoproj/notifications-engine/blob/0cff13b8a717/pkg/api/config.go) | A service's every string takes each `$key` from `argocd-notifications-secret`, which is how the webhook's URL and bearer come from the enrolment |
| [Argo CD Helm chart 10.10.5: `notifications`](https://github.com/argoproj/argo-helm/blob/argo-cd-10.10.5/charts/argo-cd/values.yaml) | `notifiers`, `templates`, `triggers` and `subscriptions` fill `argocd-notifications-cm`, and `secret.create: false` leaves `argocd-notifications-secret` to another writer |
| [OpenSSH: ssh_config](https://man.openbsd.org/ssh_config) | `StrictHostKeyChecking yes` refuses a host key missing from `UserKnownHostsFile`, and `IdentitiesOnly` offers the named key alone |
| [Kubernetes: Secrets](https://kubernetes.io/docs/concepts/configuration/secret/#restriction-secret-must-exist) | No container of a pod starts until every Secret it requires is available |
| [RFC 9580 section 6.1](https://www.rfc-editor.org/rfc/rfc9580#section-6.1) | ASCII armor should carry no CRC24 footer |
| [GnuPG: key-related options](https://www.gnupg.org/documentation/manuals/gnupg/GPG-Key-related-Options.html) and [commands](https://www.gnupg.org/documentation/manuals/gnupg/Operational-GPG-Commands.html) | `--recipient-file` encrypts to the one key in a file, and `--dearmor` unpacks an armored key |
| [Cilium: DNS-based policy](https://docs.cilium.io/en/v1.19/security/policy/layer3/#dns-based) | `toFQDNs` learns a name's addresses from DNS answers that pass Cilium's DNS proxy |
| [Cilium: mutual authentication](https://docs.cilium.io/en/v1.19/network/servicemesh/mutual-authentication/mutual-authentication/) and [ztunnel encryption](https://docs.cilium.io/en/v1.19/security/network/encryption-ztunnel/) | Both are beta, and mutual authentication caches one handshake per pair of identities |
| [Cilium: Istio integration](https://docs.cilium.io/en/v1.19/network/servicemesh/istio/) | With kube-proxy replaced, ambient mode needs `socketLB.hostNamespaceOnly: true` and `cni.exclusive: false` |
| [Istio: ambient platform prerequisites](https://istio.io/v1.32/docs/ambient/install/platform-prerequisites/) | Under a Cilium default-deny policy, the kubelet's probes need a policy admitting `169.254.7.127/32`, and BPF masquerading stays off |
| [Istio: ambient and network policy](https://istio.io/v1.32/docs/ambient/usage/networkpolicy/) | A call inside the mesh arrives on port 15008, so a policy that admits a port must admit 15008 too |
| [Istio: PeerAuthentication](https://istio.io/v1.32/docs/reference/config/security/peer_authentication/) | `STRICT` in the root namespace binds the whole mesh, and `portLevelMtls` needs a selector |
| [curl: `--header`](https://curl.se/docs/manpage.html#-H) | `-H @-` reads headers from standard input |
| [cert-manager: CA](https://cert-manager.io/docs/configuration/ca/) and [SelfSigned](https://cert-manager.io/docs/configuration/selfsigned/) issuers | A self-signed root bootstraps the CA issuer |
| [cert-manager: Issuer configuration](https://cert-manager.io/docs/configuration/) | A `ClusterIssuer` reads its Secrets in the cluster resource namespace, `cert-manager` unless `--cluster-resource-namespace` names another |
| [trust-manager](https://cert-manager.io/docs/trust/trust-manager/) | A `Bundle` reads Secrets in its trust namespace and writes a ConfigMap to every namespace |
| [CloudNativePG: certificates](https://cloudnative-pg.io/documentation/current/certificates/) | `serverTLSSecret` and `serverCASecret` may name one cert-manager Secret, and the label `cnpg.io/reload` reloads it on renewal |
| [Barman Cloud Plugin: installation](https://cloudnative-pg.io/plugin-barman-cloud/docs/installation/) | The plugin needs CloudNativePG 1.30 or later and cert-manager, and installs in the operator's namespace |
| [CloudNativePG 1.30: CNPG-I](https://cloudnative-pg.io/docs/1.30/cnpg_i/) | The operator finds a plugin by a Service in its own namespace labelled `cnpg.io/pluginName`, whose annotations name its port and its two certificate Secrets |
| [Barman Cloud Plugin's sidecar at v0.16.0](https://github.com/cloudnative-pg/plugin-barman-cloud/blob/v0.16.0/internal/cnpgi/operator/lifecycle.go) | The plugin adds an init container that always restarts to each instance pod and to a recovery Job's pod, with the resources the ObjectStore names |
| [CloudNativePG v1.30.1: Cluster status](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.1/api/v1/cluster_types.go) | The two phases a Cluster reads when its plugin is unknown or fails, and that a Cluster's backup times are "not set for backup plugins" |
| [Kyverno: ValidatingPolicy](https://kyverno.io/docs/policy-types/validating-policy/) | A CEL validation reads the request's namespace as `namespaceObject` |
| [External Secrets: HashiCorp Vault provider](https://external-secrets.io/latest/provider/hashicorp-vault/) | A private CA is named through `caProvider` or `caBundle` |
| [Sealed Secrets: bring your own certificates](https://github.com/bitnami/sealed-secrets/blob/main/docs/bring-your-own-certificates.md) | The controller uses each key pair in its namespace that carries the active label |
| [Sealed Secrets: scopes](https://github.com/bitnami/sealed-secrets#scopes) and [its crypto](https://github.com/bitnami/sealed-secrets/blob/main/docs/developer/crypto.md) | A strict-scope value is sealed with RSA-OAEP over SHA-256, labelled with its namespace and name, around an AES-GCM session key |
| [Traefik chart values](https://github.com/traefik/traefik-helm-chart/blob/master/traefik/VALUES.md) | `deployment.kind`, `ports.web.nodePort`, `ports.websecure.nodePort` and `service.spec` |

## Why the image build discards its output

The embedded configuration holds every key of the cluster, and imager prints
its whole profile into its build log, so that log is as secret as the image.
`image.Run` therefore sends imager's output nowhere and reports only its exit
status. You reproduce a failed build with a throwaway configuration.

## How etcd recovers

A lost control-plane node leaves its etcd member and its Node object behind.
`etcd.RemoveMemberJob` renders a Job that looks up the member by hostname,
removes it, and only then deletes the Node. The Job leaves both alone when a
new node already holds that name, as
[the section on a control-plane node's successor](#how-the-member-removal-job-spares-a-successor)
explains. It renders the Job only when
block-kit's redundancy guard finds a majority of the members serving without
the lost one, by the etcd members `RemoveMember.Report` reads healthy. The block
passes the newest node report as a `report.Read` and the time the replacement
began as `StepStart`, and a report read before then counts for no member. A
refusal renders nothing and names each member with its reading. Its Talos identity holds
`os:admin`, the only role Talos accepts for a member removal, and its
Kubernetes identity may delete that one Node.

A restore onto new servers runs the script `etcd/scripts/bootstrap.sh` with
`--recover-from`, on the gateway or on a recovery's helper server. It
bootstraps etcd from the snapshot, waits for the API server, and deletes every
Node object that `--keep` does not name. The fourth proof's restore stalled
until the old Node objects went, because Argo CD's controller stayed bound to
a dead server's Node.

## How a cluster that lost its control servers comes back

`cmd/recover-cluster` brings a cluster back that lost its three control-plane
nodes, here called its control servers. It restores two stores, each from one
snapshot. Here a snapshot of a store is called its copy. etcd holds the state
of Kubernetes, and OpenBao holds the secrets. The command works for any
cluster of the kit that has three control servers and OpenBao, once you have a
copy of each store and the cluster's Talos secrets. Only a cluster that runs
mitstack itself saves these three on its own, a copy of each store every hour.
Any other cluster comes back this way only when someone saved all three by hand
before the loss.

You need it only when two or three control servers are gone for good. What the
cluster wrote after the copies were taken is lost, also when one control server
is still alive. One lost node is replaced as
[How a control-plane node is replaced](#how-a-control-plane-node-is-replaced)
describes.

### What you prepare before a recovery

You order and delete servers yourself. The command never does. Until the
cluster is back, start no install or update of it on mitstack, the platform
that built it, since each can order a missing control server too.

Your workstation needs a checkout of this repository, the Go release `go.mod`
names, `ssh`, `ssh-keyscan`, `gpg`, GNU coreutils and an S3 client such as
`aws`. It also needs [`hcloud`](https://github.com/hetznercloud/cli), Hetzner's
command-line tool, in release 1.68.0 or later. `hcloud` reads the token of the cluster's
Hetzner project from the environment. This line in bash asks for the token
without showing it or keeping it in the shell's history:

```bash
read -rsp 'Hetzner API token: ' HCLOUD_TOKEN && export HCLOUD_TOKEN
```

Everything the cluster has at Hetzner carries two labels.
`mitstack.dev/block` names the cluster's block, the unit on mitstack whose
program built the cluster. `mitstack.dev/subscription` holds the id mitstack
gave this one cluster. The first command below shows both, on a load balancer
whose name starts with the name of the cluster's app. Put them in the second
line, since the later commands use it:

```bash
hcloud load-balancer list -o columns=name,labels
cluster=mitstack.dev/block=<block>,mitstack.dev/subscription=<subscription>
```

One cluster can have several load balancers, and all of them carry the same two
values. A name writes the app's name in small letters, with a `-` for every
character other than `a` to `z` and `0` to `9`, and holds only the start of a
long one. When no name fits the app, check that the token belongs to the
cluster's Hetzner project.

The cluster repository is the Git repository Argo CD installs the cluster's
components from. For the app `shop` it is `shop-cluster`, in the GitHub account
or organisation the cluster was connected to. You need two of its files below.

Make a new folder outside every Git checkout, such as `~/recovery`, and work in
it. It will hold the cluster's keys in plain text.

Take the steps in this order. You delete the last old server only once you hold
the secrets and both copies. When you saved these three by hand, put them in the
folder as `talos-secrets.yaml`, `etcd.snapshot` and `openbao.snapshot`. Then run
the check at the end of step 3 and go on with step 4:

1. Clone the cluster repository into the folder, and decrypt the cluster's Talos
   secrets from its file `talos-secrets.asc`. The key that opens it is the
   private half of the one
   [How the Talos secrets bundle reaches the owner](#how-the-talos-secrets-bundle-reaches-the-owner)
   calls the recipient key, and the cluster's owner holds it:

   ```bash
   git clone https://github.com/<account>/<app>-cluster.git cluster-repository
   gpg --decrypt cluster-repository/talos-secrets.asc > talos-secrets.yaml
   ```

2. Read where the copies are from the clone. The command below prints the backup
   bucket's name as `MITSTACK_BUCKET`, its region as `MITSTACK_BUCKET_REGION`
   and its endpoint as `MITSTACK_BUCKET_ENDPOINT`, each with its value on the
   line after it:

   ```bash
   grep -A1 MITSTACK_BUCKET cluster-repository/components/cluster-snapshots/manifest.yaml
   ```

3. Download the newest copy of each store from that bucket. etcd's is under
   `etcd/<subscription>/` and OpenBao's under `openbao/<subscription>/`, and
   the name of each file is the time it was taken. The cluster's own key to the
   bucket went with it, so make a new one that may read the bucket. You make it
   at the storage provider the endpoint names, in the account that owns the
   bucket. Any S3 client then downloads the files. This one reads the key from
   the environment, as `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`:

   ```bash
   aws s3 ls s3://<bucket>/etcd/<subscription>/ --endpoint-url <endpoint> --region <region>
   aws s3 ls s3://<bucket>/openbao/<subscription>/ --endpoint-url <endpoint> --region <region>
   aws s3 cp s3://<bucket>/etcd/<subscription>/<time>.snapshot etcd.snapshot --endpoint-url <endpoint> --region <region>
   aws s3 cp s3://<bucket>/openbao/<subscription>/<time>.snapshot openbao.snapshot --endpoint-url <endpoint> --region <region>
   ```

   Check that both arrived whole before you delete a server. The first two
   commands must print the same digest, and the third must print nothing. When
   one is not whole, download it again or take the copy before it:

   ```bash
   head -c -32 etcd.snapshot | sha256sum
   tail -c 32 etcd.snapshot | od -An -v -tx1 | tr -d ' \n'
   gzip -t openbao.snapshot
   ```

   Hand both files to the command as they are, with nothing unpacked.
4. Write down the private address of the cluster's API, which is its load
   balancer's. `hcloud load-balancer list -l "$cluster,mitstack.dev/role=api"`
   names the load balancer, and `hcloud load-balancer describe <name>` shows
   the address under `Private Net`. Check it twice. When the address is wrong,
   nothing answers there, and the command concludes that the API is gone.
5. Write down the node name of every worker that still runs, since the restore
   deletes any worker you leave out from Kubernetes. Leave out a worker that no
   longer runs, since the recovery waits until each one you name is ready. The
   etcd copy holds the name of every node, and this lists them:

   ```bash
   grep -aoE '/registry/minions/[a-z0-9.-]+' etcd.snapshot | sort -u
   ```

   The node's name is the part after `/registry/minions/`. Three names end in
   `-node-` and a location. Those are the control servers', which step 8 needs.
   Every other name is a worker's. The list can also name a worker that was
   deleted before the copy was taken, so check that each still runs:

   - A name that ends in `-worker`, such as `shop-1a2b3c4d-worker`, is a
     dedicated server's. Look for it in Robot, Hetzner's site for dedicated
     servers, which shows it as `mitstack-<subscription>`.
   - A name such as `robot-1234567` is a dedicated server's too, and holds its
     server number in Robot.
   - Every other worker is a Cloud server of the same name, which
     `hcloud server list -l "$cluster,mitstack.dev/role=cloud-worker"` shows. A
     server that only this second list shows joined after the copy was taken.
     Leave it out too, since the command refuses a name the copy does not hold.

6. List the control servers that are left with
   `hcloud server list -l "$cluster,mitstack.dev/role=node"`. Write down what
   `hcloud server describe <name>` shows of each. The table below says which
   values you need, and where to find them for a server that is gone.
7. Delete every server that list still shows, and no other, each with
   `hcloud server delete <name>`. An old control server that comes back later
   would run a second version of the cluster's state beside the new one.
8. Order three new control servers, as
   [How you order the control servers](#how-you-order-the-control-servers)
   shows.
9. Order the helper server, a small x86 server such as a `cx23` with Debian 12
   on the same network. The recovery runs on it, since the control servers have
   no public address. It receives the cluster's admin keys and both copies, so
   its firewall lets only your workstation log in. Use an SSH key made for this
   recovery alone. `<location>` is `nbg1`, `hel1` or `fsn1`, and `<network id>`
   is the id you looked up for the control servers in step 8. The command that
   creates the server prints its public IPv4 address, which the last command
   takes:

   ```bash
   ssh-keygen -t ed25519 -N '' -f id_ed25519
   hcloud ssh-key create --name recovery --public-key-from-file id_ed25519.pub
   hcloud firewall create --name recovery-helper
   hcloud firewall add-rule recovery-helper --direction in --protocol tcp --port 22 \
     --source-ips <your workstation's public IPv4 address>/32
   hcloud server create --name recovery-helper --type cx23 --image debian-12 \
     --location <location> --network <network id> --firewall recovery-helper --ssh-key recovery
   ssh-keyscan <its public IPv4 address> > known_hosts
   ```

   A server that still starts leaves `known_hosts` empty. Run the last command
   again until the file holds a key.

| What a new control server gets | Where to find it when the old server is gone |
|---|---|
| Its name, which is also its node name | The list in step 5 holds all three. `shop-1a2b3c4d-node-nbg1` is the server in `nbg1` |
| Its location | One server in each of `nbg1`, `hel1` and `fsn1` |
| Its server type | `cx33`, unless the cluster's settings on mitstack name another as `serverType`. When mitstack is what you lost and you cannot read them, take a larger x86 type rather than a smaller one. The type's disk, which `hcloud server-type describe <type>` shows, must be at least as large as the image's |
| Its private address | The same in every cluster: 10.0.0.97 in `nbg1`, 10.0.0.98 in `hel1` and 10.0.0.99 in `fsn1` |
| Its image, network, firewall and labels | The commands below find them |

### How you order the control servers

A control server takes its name from Hetzner and its address from the network
when it first starts. So you create it switched off, attach it to the network
at its address, and only then switch it on.

First look up the ids of the image, the network and the firewall:

```bash
hcloud image list -t snapshot -l "$cluster,mitstack.dev/role=image" -o columns=id,created,disk_size,labels
hcloud network list -l "$cluster"
hcloud firewall list -l "$cluster,mitstack.dev/role=firewall"
```

Take the newest image. A cluster has one network and one such firewall. When a
command lists nothing, or a second network or firewall, check the two values in
`cluster` before you go on.

Then create each server. `hcloud server create` refuses a server that has no
public address and no network yet, so this sends the request
[Hetzner's API documents](https://docs.hetzner.cloud/reference/cloud#tag/servers/create_server)
through `hcloud api`. The two ids are numbers and take no quotes. `<release>` is
the value of the image's label `mitstack.dev/image-release`. When the image has
no such label, take that label and the comma before it out of the request:

```bash
hcloud api -X POST /servers -d '{
  "name": "<name>", "server_type": "<server type>", "location": "<location>",
  "image": <image id>, "firewalls": [{"firewall": <firewall id>}],
  "labels": {"mitstack.dev/block": "<block>", "mitstack.dev/subscription": "<subscription>",
             "mitstack.dev/role": "node", "mitstack.dev/image-release": "<release>"},
  "public_net": {"enable_ipv4": false, "enable_ipv6": false},
  "start_after_create": false}'
```

Repeat the next command until it shows every new server as `off`:

```bash
hcloud server list -l "$cluster,mitstack.dev/role=node" -o columns=name,status,private_net,labels
```

Then attach each server, and list it again to check its name, address and
labels:

```bash
hcloud server attach-to-network --network <network id> --ip <private address> <name>
hcloud server list -l "$cluster,mitstack.dev/role=node" -o columns=name,status,private_net,labels
```

The error `ip_not_available` means that something else still holds the
address, such as an old control server. When a value is wrong, delete the new
server and create it again. Once the name, address and labels of all three
servers are right, switch each server on:

```bash
hcloud server poweron <name>
```

A new server that waits for the recovery looks like any other running server
at Hetzner. `recover-cluster` checks whether it is ready. While one still
starts, the command says that port 50000 of that server did not answer, and
changes nothing. Run it again a few minutes later.

### How you run the recovery

The program runs on your workstation, from the root of this repository, and
logs in to the helper server itself. You type no command on that server. For
example:

```bash
go run ./cmd/recover-cluster -helper 203.0.113.9 \
  -ssh-key ~/recovery/id_ed25519 -known-hosts ~/recovery/known_hosts \
  -secrets ~/recovery/talos-secrets.yaml \
  -control shop-1a2b3c4d-node-nbg1=10.0.0.97 -control shop-1a2b3c4d-node-hel1=10.0.0.98 \
  -control shop-1a2b3c4d-node-fsn1=10.0.0.99 \
  -keep shop-1a2b3c4d-cloud-worker-nbg1-1 -keep shop-1a2b3c4d-worker -api 10.0.0.3:6443 \
  -etcd-snapshot ~/recovery/etcd.snapshot -openbao-snapshot ~/recovery/openbao.snapshot
```

| Flag | What it takes |
|---|---|
| `-helper`, `-ssh-key`, `-known-hosts` | The helper server's public address, the file of its SSH key and the file of its host key |
| `-secrets` | The decrypted Talos secrets |
| `-control` | The name and private address of one new control server. Give it three times. The first one restores etcd |
| `-keep` | The node name of one worker that still runs. Give it once for each |
| `-api` | The private address of the cluster's API and its port, 6443 |
| `-etcd-snapshot`, `-openbao-snapshot` | The two copies you downloaded |

The helper server needs `bash`, `curl`, `openssl`, `grep`, `sed` and GNU
coreutils, which Hetzner's Debian 12 image has. It also needs access to the
internet, since it downloads the releases of `talosctl` and `kubectl` this
repository pins. It checks each against `tools/tools.env`.

The program prints the time each step took. It stops at the first step that
fails and names it. A recovery that worked ends with these lines, here from a
rehearsal in containers, and with exit status 0:

```text
recovery: all three OpenBao members are unsealed, openbao-0 leads them, and they hold the copy
recovery: restart the OpenBao members: 61 s
recovery: the whole recovery: 240 s
```

The program works in five stages:

1. It checks the inputs on the workstation. Both copies must be whole, by the
   digest each carries, and the etcd copy must know every node you name. Then
   it logs in to the helper server once and sends nothing yet.
2. It signs a Talos key and a Kubernetes key that are valid for at most eight
   hours. It sends them with both copies to a folder in the helper server's
   memory.
3. It looks for an old control server. It refuses while the cluster's API
   answers, and while a new server already runs etcd or holds etcd's files. It
   also refuses while a control server that the etcd copy names still answers
   at an address none of the new ones has.
4. It restores etcd on the first server with `etcd/scripts/bootstrap.sh`, and
   waits until all three servers are full members and every kept node is
   ready.
5. It starts OpenBao empty and gets a root token for that empty store alone.
   With that token the program loads the copy into the member that leads. Then
   it restarts the members one after another. From then on OpenBao holds the
   lost cluster's secrets, policies and tokens. All three members must have
   opened their store and name one leader. Last, OpenBao must refuse the empty
   store's root token, which proves that the copy took the empty store's place.

A refusal in the first three stages changed nothing on the cluster, so you
repair the cause and run the command again. Stage 4 begins with the step the
program calls `restore etcd`. After a failure in that step or a later one the
new servers hold data, and the command refuses them. Delete those three, order
three new ones and run it again. The same helper server serves each run, unless
the program tells you to delete it or the connection to it broke. No flag skips
a check.

When the connection to the helper server breaks, the program stops what still
runs there and cannot tell how far the recovery got. Both stores may be back,
and nothing is left on your side to look with, since the program deleted its
keys. Delete the helper server and the three new control servers, order all four
again and run the command again. That loses only what the cluster wrote after
the two copies were taken.

When the program says that both stores are back but a folder is left, the
recovery is done. Keep the three servers, and delete the helper server alone.

However it ends, also on Ctrl-C or a lost connection, the program deletes the
keys and copies from the helper server. When it cannot reach that server any
more, or the recovery there does not stop when asked, it says so and names the
folder that may be left. Part of the recovery may then still run there, so
delete the helper server.

Your own files stay. Once the program has ended with exit status 0, delete the
helper server, its firewall and its SSH key at Hetzner, the folder `~/recovery`
and the key you made to the bucket.

### How you practise the recovery

You practise on a test cluster that you build for it, and never on a cluster
someone uses. First build one with the command `cmd/scratch-cluster`, as
[How you prove a component change on a scratch cluster](#how-you-prove-a-component-change-on-a-scratch-cluster)
describes. That section names the test accounts and tokens you need, and its
first command block builds the cluster. The practice needs none of the
components that block switches on, so leave `-harbor` and `-every-location`
out. The cluster stays, and costs money, until you delete it with the
`-teardown` command of that section.

`<label>` below is the name you gave the test cluster as `label`. The build also
ordered a server named `<label>-access`, which has a public address and stands
on the cluster's network. It is the helper server of the practice, so you order
no other. Do not delete it, since `judge` below needs it too. The two `go run`
commands below make and delete no server. Run them in the folder
`cmd/scratch-cluster`.

1. `go run . -label <label> -recovery-practice prepare` checks that port 50000
   of each control server answers from the helper server. It writes a value
   called the first mark to each store, copies both stores, and writes a later
   mark.
2. You follow
   [What you prepare before a recovery](#what-you-prepare-before-a-recovery) with
   the token of the test's Hetzner project. Set `cluster` as it says, where
   `<label>` is the name of the app. Then take steps 4 to 8 alone, since the
   practice already has the secrets, the copies and the helper server. The table
   below says where step 5 finds `etcd.snapshot`.
3. You run `recover-cluster` from the root of this repository with the values
   in the table below.
4. `go run . -label <label> -recovery-practice judge` reads both marks through
   the API server of each control server and through each OpenBao member. It
   fails and names each member that lost the first mark, still holds the later
   one, or gives no answer. When an OpenBao member has not opened its store or
   tells no status, the command names that member and reads no mark at all.

| Flag of `recover-cluster` | Its value in a practice |
|---|---|
| `-helper` | The public IPv4 address of the server `<label>-access` |
| `-ssh-key`, `-known-hosts`, `-secrets` | `access_ed25519`, `known_hosts` and `talos-secrets.yaml` in the run's directory, `~/.cache/scratch-cluster/<label>` |
| `-control` | The three servers you ordered |
| `-keep` | Each server whose label `mitstack.dev/role` is `cloud-worker` |
| `-api` | The load balancer's address from step 4 and port 6443 |
| `-etcd-snapshot`, `-openbao-snapshot` | `etcd.snapshot` and `openbao.snapshot` in the folder `recovery-practice` of the run's directory |

## How a control-plane node is replaced

A control-plane node keeps its server and its server type for as long as it
runs. Each one is a member of etcd, the database Kubernetes keeps its state
in, and Kubernetes keeps a Node object for it. To move a node onto a new
server, a block names the node's location in `Plane.ReplaceNodes` on an
upgrade's call, the one it makes with `Upgrading` set. Which nodes an upgrade
replaces, and how its user confirms that, is the block's to decide:
talos-cluster-kit takes the locations as given. The plane records each named
location on the Hetzner network, under the label
`mitstack.dev/node-replace-<location>`, with the id Hetzner gives the node's
server and the time of that call. The upgrade's call writes the label before
any other step, since the calls after it name no node. An upgrade that names
several locations records them all in that one write, and a location already
recorded keeps its first record. When the upgrade also replaces the gateways,
the same write sets the gateways' own mark, `mitstack.dev/gateway-upgrade`,
which holds the digest of the new gateway list rather than a node, as
[the section on the gateways](#how-the-gateways-are-kept) describes. Every
later call reads the label and carries the replacement on, whether or not it
names a node, so a replacement stopped part way resumes where it stood. Once
a server with another id than the recorded one stands in that location, the
plane takes it for the node's successor. It compares the two ids and no
times. A call that is no upgrade records nothing.

The upgrade's call refuses before any change in four cases, whatever other
step is due, each with its own class:

| Class | What the upgrade named |
|---|---|
| `node-replacement-unknown` | A location where the cluster does not run exactly one node |
| `server-unavailable` | A location where Hetzner sells no type of `ServerTypes` now with a disk that holds the cluster's snapshot |
| `node-removal-unwritable` | A node, on a plane whose block passes no `Removals` |
| `node-replacement-unjudged` | A node, on a plane whose block passes no `ReadReport` or no `Guard` |

A block passes `Removals`, `ReadReport` and `Guard` on every call, since any
call may carry a replacement on. A later call without one of them refuses with
the same class and changes nothing. The class `node-replacement-unjudged` has
a second case, which step 2 below gives: a node report that carries no health
of what Argo CD applied.

The plane replaces one node at a time, in the order `fsn1`, `nbg1`, `hel1`.
A replacement begins only once the upgrade has replaced every gateway it
replaces. A control-plane node fetches each served manifest from the first
location's gateway, and the gateways' replacement takes each gateway away for
a while. Until then, `Problems` names the node and says its replacement begins
once the upgrade has replaced every gateway. Each call takes one of these
changes:

1. It labels the node's Hetzner server with the time its replacement began,
   under `mitstack.dev/removal-began` and `mitstack.dev/removal-for`, so only
   a node report received after that time judges the other members. These two
   labels on the server are not the label on the network, which records the
   replacement from the upgrade's call until step 8.
2. It asks block-kit's redundancy guard whether etcd keeps a majority of its
   members serving without the node. Where the report lists OpenBao members,
   it asks the same for each member whose pod runs on the node, and a cluster
   whose report lists none is judged on etcd alone. It also reads again
   whether Hetzner can order a successor of a type whose disk holds the
   cluster's snapshot. And it reads whether the report
   carries Argo CD's health of what the Application named `cluster` applied,
   since the plane reads the removal Job's outcome from that health once step
   5 has written the removal. That
   Application is the cluster's own, which applies the `cluster/` directory of
   the cluster repository, as
   [the section on a release's components](#how-a-running-cluster-takes-a-releases-components)
   describes.
3. It powers the node off, so the node stops as a lost one does and its etcd
   member no longer answers.
4. It writes the server's two labels anew, with the time it found the node
   off, so only a node report received after that time judges the other
   members once more.
5. It writes the Job `etcd.RemoveMemberJob` renders to the cluster repository,
   through `Plane.Removals`, at the path `etcd.RemovalPath` gives:
   `cluster/mitstack-etcd-remove-<hostname>.yaml`. The cluster's own
   Application applies the file, and its Job removes the member and then the
   Node object.
6. Once a node report lists neither the member nor the Node object, it takes
   the file out of the repository, and Argo CD prunes the Job.
7. It deletes the server. The next call finds the location without a node and
   creates one from the cluster's snapshot under the same name, as it does
   when a node's server has disappeared. The new node takes the first type of
   `ServerTypes` its location can order whose disk holds the snapshot. When
   that is not the list's first, an event names the type and the snapshot's
   disk.
8. Once a node report received since the new node's creation reads its etcd
   member healthy and its Node object Ready, it takes the label off the
   network. Only then does the next named node begin. With
   `RollsOutMachineConfig` set, that report must also read every node on the
   release, and until it does the problem names each node behind it.

A refusal in step 2 carries one of three classes. The guard's class
`redundancy-below-minimum` names each member with its reading, and
`server-unavailable` names the location, the snapshot's disk and each type's
disk. The class
`node-replacement-unjudged` says that the report carries no health of what the
Application named `cluster` applied, so no report could show a removal Job
that failed. The node still runs then, so the plane takes the label off the
network and the replacement is over: no later call carries it on, and the
block asks again with a new upgrade.

The guard judges once more before the removal is written in step 5, on a
report received since the node was found off, since a second member may have
stopped serving meanwhile. On that refusal the plane powers the node back on
and takes the label off the network. The node's member was not removed, so it
is expected to serve again, which no run has shown yet for a node powered off
this way. From step 5 on, `Problems` names on every call the node, whether it
still runs, and the next step or what the replacement waits for.

`Removals` holds the two functions through which the plane reaches the cluster
repository, and the block writes both:

```go
removals := &controlplane.Removals{
	// Held lists each path on the default branch that etcd.IsRemovalPath or pools.IsRemovalPath reads as a removal.
	Held: func(ctx context.Context) ([]string, error) { return listRemovals(ctx) },
	// Commit writes content at path on the default branch, and takes the file out when content is nil.
	// It fails once that branch holds a commit of anyone else that Held did not read.
	Commit: func(ctx context.Context, path string, content []byte) error { return commit(ctx, path, content) },
}
```

`etcd.IsRemovalPath` and `pools.IsRemovalPath` exist for the block's `Held`.
The plane acts only on the paths `etcd.IsRemovalPath` reads, so a node
replacement never takes out a file that a Cloud worker's replacement holds.
`listRemovals` and `commit` stand for the block's own code.

The plane reads the Job's outcome from the node report, among the objects of
the Application named `cluster`. Argo CD v3.5.5, which talos-cluster-kit
deploys, reads a Job as `Progressing` until it ends, as `Healthy` once it
completed and as `Degraded` once it failed, in its
`gitops-engine/pkg/health/health_job.go`. The plane reads the last two as
finished.

A report carries no health of those objects in two cases: its body neared the
size limit and dropped them, or Argo CD keeps health off the Application, as
[the report's own section](#how-the-report-shows-each-objects-health-and-each-containers-state)
explains. The plane reads no Job from such a report. `Problems` names the Job
it cannot read, and the replacement still goes on once a report lists neither
the member nor the Node object.

A Job that failed and left the node's etcd member ends the replacement. The
plane takes the file out, powers the node back on and takes the label off the
network, since the member is still there to serve. The call refuses with the
class `node-removal-failed` and the message Argo CD gives of the Job.

A Job that failed after it removed the etcd member left only the Node object,
and the plane does not power a node back on whose member is removed. It takes
the file out, waits for a report that no longer lists the Job, and writes the
removal again. The guard judges that write too: while another member does not
serve, the call refuses with `redundancy-below-minimum` and the node stays
off. The plane sets no limit on how often it writes the removal again, and
each round shows as two events and in `Problems`. It sets no time limit either
on a removal that Argo CD never applies or whose Job never ends: the node
stays off, the network keeps its label, and `Problems` names the wait on
every call.

The Job sets `ttlSecondsAfterFinished` to 86,400, so Kubernetes deletes it a
day after it finishes. Until then a Job of its name stands, so the plane never
writes a removal while a report still lists the Job. The plane also takes the
file out before it deletes the server. The cluster's own Application syncs
with self-heal on. Once the Job is deleted, the cluster lacks an object the
file in the repository still declares, and self-heal is expected to apply the
file again, which no run has shown. The Job would then run against the new node
of the same name and leave it alone, as the next section explains. The plane
also takes the file out while it carries a replacement on: when the old server
is gone and the repository still holds a removal, the file goes before the
plane creates the successor.

### How the member removal Job spares a successor

A successor has the name of the node it replaces, and so have its etcd member
and its Node object. Two requests for one cluster can overlap, for example when
the operator that serves them is replaced in the middle of a call. The plane,
the part of the kit that decides each removal, may then commit one for the older
request after the newer request ended the replacement. Two guards keep that
commit from harming the successor.

The first is the commit itself. `Commit` lands the file only on the main branch
that `Held` read. Once another commit landed in between, GitHub refuses it, and
the call fails without a refusal class. The caller sends it again, and that call
reads everything anew. A repository that often gets other commits delays a
removal only when one lands in the moment between those two steps.

The second is in the Job, since a request may stall before it reads the
repository, and since self-heal may run the Job of an unchanged file again. The
file names two values. Both come from the node report the plane decided on,
which a pod on one of the cluster's nodes makes about every five minutes:

- **`MEMBER_ID`:** the id of the node's etcd member, empty when the report no
  longer lists the member. etcd gives each member a new id, so a successor never
  has this one. When the name holds another member, the Job completes and
  changes nothing.
- **`REPORTED_AT`:** when that pod made the report. The replaced node was
  already off then, so its kubelet writes nothing to the Node object after that
  time. When the object's creation or the last heartbeat of its Ready condition
  is later, the Job completes and changes nothing.

Otherwise the Job removes the member under its id, and deletes the Node object
under the uid it read. An object registered in between stays. When a Job
completed and the old member still stands, the plane takes the file out and
writes it again from a newer report. The plane also writes no removal from a
report newer than its list of servers, since that report may read a successor
the list does not show. The next call lists the servers again, and writes it
once its list is newer than the report.

These times come from the clocks of three machines:

- **The replaced node** writes the heartbeat. When its clock was ahead, the Job
  may leave the old member and object alone until a report with a later time.
- **The successor** writes a heartbeat too. When its clock is behind
  `REPORTED_AT`, its member id still tells the Job that it is not the old node,
  once it joined etcd.
- **The node whose pod makes the report** gives `REPORTED_AT`. When its clock is
  ahead, the report looks newer than the list of servers, and the plane waits.
  When its clock is behind, the old node's heartbeat may look later than the
  report, and the Job leaves the old member alone until a later report.

Four limits remain:

- While the clock of the reporting node is ahead by more than the age of its
  newest report, the plane writes no removal. Ahead by the five minutes between
  two reports or more, the replacement waits for as long as the clock is wrong.
  The replaced node stays off meanwhile, and `Problems` names the wait. No run
  has shown this on a real cluster.
- A successor that registered its Node object under the old one's uid, and has
  neither joined etcd nor sent a heartbeat yet, is not recognised. It loses the
  object, and its kubelet registers again once it restarts.
- A file that lands after the replacement ended stays in the repository until
  the next replacement of a control-plane node takes it out. Its Job leaves the
  successor alone each time. When the scheduler starts it on the successor
  itself, the Job fails at its first check and changes nothing either.
- A file written by a release before this rule names neither value, and its Job
  removes whichever member holds the name.

## How a block takes node pools

A block is the unit of infrastructure an app subscribes to, and a Talos cluster
block builds on this module. The `pools` package, at `pools/` in this
repository, lets such a block offer node pools without writing its own pool
logic. A node pool is a set of a cluster's worker nodes that one group of
settings describes. A dedicated pool lists Hetzner Robot servers the org
already rents, each with the Robot account it is rented under, and it changes
only when the block is upgraded. A Cloud pool names Hetzner Cloud server types
in order of preference, locations, and a minimum and a maximum number of
servers. Equal bounds give a pool of a set size. A minimum below the maximum
gives a pool that scales with the load, as
[How a Cloud pool scales with the load](#how-a-cloud-pool-scales-with-the-load)
describes, and such a pool also needs an idle window.
[ADR 0118](https://github.com/mitstack-eu/mitstack/blob/main/docs/adr/0118-a-talos-cluster-block-grows-by-node-pools-from-talos-cluster-kit-and-a-manifest-declares-a-pools-servers-as-one-resource-entry-marked-many.md)
sets these rules.

`pools.Parse` is what a block calls first. It takes the settings the platform
passes the block as strings: `dedicatedPool` is a JSON list of objects with a
`serverNumber` and a `robotAccount`, the name of the Robot account's instance
on the platform. The `cloudPool` settings are two comma-separated lists, two
numbers of servers, and `cloudPoolIdleMinutes`, the idle window in whole
minutes from 1 to 120. `Parse` answers every setting that breaks its rule in
one error. It refuses a location other than `fsn1`, `nbg1` and `hel1`, a server
type outside `controlplane.ServerTypes`, a negative or missing size, a maximum
below the minimum, a pool that scales with no idle window, and a dedicated
entry with no server number, no Robot account, or a server number listed
twice. The idle window stops at 120 minutes because the platform keeps about
four hours of node reports, and the window must fit inside them.

```go
p, err := pools.Parse(map[string]string{
	"dedicatedPool":        `[{"serverNumber": "1234567", "robotAccount": "inst_robot_main"}]`,
	"cloudPoolServerTypes": "cpx32, cx43",
	"cloudPoolLocations":   "fsn1, nbg1",
	"cloudPoolMin":         "2",
	"cloudPoolMax":         "2",
})
if err != nil {
	fmt.Println(err)
	return
}
fmt.Println(len(p.Dedicated), "dedicated server and", p.Cloud.Max, "Cloud servers over", p.Cloud.Locations)
// Output: 1 dedicated server and 2 Cloud servers over [fsn1 nbg1]
```

A block calls `pools.PlanCloud` on each subscribe or upgrade, and again on
each later run until the plan is empty. The function reads the servers Hetzner
lists with the subscription's labels and the role `cloud-worker`, and answers a
`CloudPlan` of what the pool lacks:

- `Create` lists servers to create. They boot from the worker image the install
  keeps, with no user data, on the cluster's network and firewall. A server is
  created only while the pool, a member that is leaving included, holds fewer
  than its size. The worker image is a saved copy of the worker builder's disk,
  so it is as large as that disk, and Hetzner creates no server from an image
  larger than its type's disk. A server therefore goes only to a listed
  location where Hetzner sells one of the pool's types whose disk holds the
  worker image. Among those locations it goes to the one holding the fewest
  members, and it takes the first such type there. A pool over `nbg1` and
  `hel1` whose worker image holds 160 GB grows in `hel1` on `cx43` while `nbg1`
  sells only `cx33`, whose disk holds 80 GB. When no listed location sells such
  a type, the plan refuses with the class `no-server-type-available`, naming
  each location, the image's disk and each type's disk.
- The block may pass `PlanCloud` the pods a scaling decision grows for, with
  the room it measured, as `Decision.Waiting` and `Decision.Measured`. Each of
  the first servers the plan creates is then for one of those pods, in turn.
  It goes to the location holding the fewest members where one of the pool's
  types on sale holds the pod, and takes the smallest such type there: the
  fewest vCPUs, then the least memory, then the one listed first.
  [How a server type holds a waiting pod](#how-a-server-type-holds-a-waiting-pod)
  says what holds means. When no location has one, the plan refuses with the
  class `no-server-type-available`, naming the pod. A server created
  once the pool already holds its minimum of steady members carries the burst
  label, as [Steady and burst members](#steady-and-burst-members) describes.
- `Mark` lists the member whose removal begins, labelled with the time it
  began, and each member the pool keeps again with those labels taken off, so
  a later removal judges only readings from after it began. A member leaves when the pool shrinks, which takes the newest member
  of the location holding the most, or when the list drops its server type or
  location, which a new server then replaces. One member leaves at a time.
- `Drain` lists that member once block-kit's redundancy guard allows it, on the
  newest node report `Plane.ReadReport` returns from after its removal began.
  Every other member of the pool must read Ready, unless it is the last. When
  an OpenBao member's pod runs on it, a majority of OpenBao's members must read
  initialized and unsealed without that one. The block drains each such node
  itself.
- `Held` names why that member is not drained yet: the guard's refusal, naming
  each member it read, or that no node report came since the removal began.
  The block records it as an event, and its next call plans again.
- `Delete` lists the members whose node has left the cluster, which the block
  reports through the `drained` function it passes `PlanCloud`. A server is
  deleted only once its node has drained.

`CloudPlan.Apply` creates, labels and deletes through the `controlplane` API,
and no other server of the cluster is touched.

A worker that `Create` lists joins with no zone or region label, since every
worker boots the one worker image. The topology labeller sets both once the
block has committed a release rendered from a state that lists the worker's
server, through
[the carriage of a release's components](#how-a-running-cluster-takes-a-releases-components),
as
[How each node is labelled with its zone](#how-each-node-is-labelled-with-its-zone)
describes.

`Dedicated.RenderWorker` renders a dedicated worker's Talos machine
configuration from the cluster's secrets. The server boots Talos's image for
bare-metal machines, so the render uses the Metal profile, names the node
`robot-` and its server number, and joins it to the cluster's private network
through the server's network card on the vSwitch, Hetzner's private network for
dedicated servers, which the block read from Robot. A worker's configuration
holds no etcd authority key, the key that lets a node issue etcd certificates
and that only a control-plane node holds. The block makes the Robot calls that
adopt, install, firewall and release a server, since
[ADR 0103](https://github.com/mitstack-eu/mitstack/blob/main/docs/adr/0103-mitstack-offers-five-hetzner-capacity-blocks-and-keeps-the-k3s-block.md)
keeps Robot API code out of this module.

## How a Cloud worker is replaced

A Cloud worker keeps its server for as long as it runs. To move one onto a new
server, a block names the worker's member key on an upgrade's call. The member
key is the worker's location and sequence number, such as `fsn1-1`, which its
server carries in the label `mitstack.dev/member`. Which workers an upgrade replaces, and how its user confirms
that, is the block's to decide. This section is for the author of a block on
the node pools, and for whoever reads the events a replacement records.

The block hands the plane a record of the upgrade, and on every later call it
asks the pool for the replacement's next step:

```go
plane.Records = []controlplane.Record{pools.ReplaceWorkers(p.Cloud, keys)} // keys: the member keys the upgrade names
step, ok, err := pools.ReplaceStep(ctx, plane, p.Cloud)                    // once plane.NextStep has no step left
```

A `controlplane.Record` is a function that adds a part's own labels to the
network's before the upgrade writes them. The plane runs each of
`Plane.Records` inside the upgrade's one network write, so the record joins the
labels a node replacement and a gateway list set.
`ReplaceWorkers` labels the network with `mitstack.dev/worker-replace-<key>`,
holding the id Hetzner gives the worker's server, the time of that call and
the worker's server type, as in `104857321-1795435200-cx33`. The record of a
burst member ends in `-burst`, and its successor is one too. A key already
recorded keeps its first record. Every later call reads the label,
so a replacement stopped part way resumes where it stood. Once a server of
another id holds the key, `ReplaceStep` takes it for the worker's successor.

`ReplaceStep` returns the next change with `ok` true, and the block runs it
with `Step.Take`, as it runs a change of `NextStep`. With `ok` false and no
error, the replacement waits on a node report or on Hetzner, and the block
answers that the subscription is still converging. `pools.ReplacementProblems`
returns one sentence per recorded replacement saying where it stands and what
it waits for. The block adds them to its own problems, so a cluster with a
replacement under way never reads as complete.

The upgrade's call refuses before any change in these cases, each with its own
class:

| Class | What the upgrade named |
|---|---|
| `worker-replacement-unknown` | A key no member of the pool holds |
| `no-server-type-available` | A worker whose location sells no type of the pool's `ServerTypes` now with a disk that holds the worker image |
| `worker-image-missing` | A worker, while the cluster has no available worker image to boot its successor from |
| `worker-removal-unwritable` | A worker, on a plane whose block passes no `Removals` |
| `worker-replacement-unjudged` | A worker, on a plane whose block passes no `ReadReport` or no `Guard` |

`pools.PlanCloud` plans nothing while the network records a replacement,
since the replacement creates the successor itself. Without that, the pool
would fill the gap the deleted server leaves with a worker of a new key.

### The stages of a replacement

The pool replaces one worker at a time, in the order of the keys. Each call
takes one of these changes:

1. It waits while the network carries the gateways' upgrade mark or a node
   replacement's label, so no worker goes while the control plane is short of
   a member. It then labels the worker's server with the time its replacement
   began, under `mitstack.dev/removal-began` and `mitstack.dev/removal-for`.
2. On a node report received since then, it asks block-kit's redundancy guard
   whether every other worker the report lists still reads Ready. The control
   plane's nodes are no workers, and the Robot workers are. Where an OpenBao
   member's pod runs on the worker, a majority of OpenBao's members must stay
   unsealed without it. It also reads again whether Hetzner can order a
   successor, and whether the report carries Argo CD's health of what the
   Application named `cluster` applied.
3. It writes the drain Job to the cluster repository at
   `cluster/mitstack-drain-<key>.yaml`, and the cluster's own Application
   applies it.
4. Once a node report reads the drain Job `Healthy`, it powers the worker off,
   so no kubelet registers its Node object again. A worker whose Node object
   reads not Ready, or that the report does not list, is powered off with no
   drain, since none of its pods would end.
5. It takes the drain file out and writes the removal Job at
   `cluster/mitstack-remove-node-<key>.yaml`. That Job releases each claim on
   a local volume of the worker, then deletes its Node object. It leaves both
   alone when [a kubelet wrote to the object since](#how-a-workers-removal-job-spares-its-successor).
   A removal Job that fails, or that leaves an object the node report still
   lists, is taken out and written again. For a failed one, the event names its
   last words.
6. Once a node report reads the removal Job `Healthy` and lists no Node object
   of the worker, it deletes the server.
7. In one step it takes the removal file out and creates the successor in the
   same location, under the same key and name, from the worker image with no
   user data. The successor keeps the type of the worker it replaces, which
   the network label records, while the pool still lists that type and its
   location can order it with a disk that holds the worker image. Otherwise it
   takes the first of the pool's `ServerTypes` its location can order whose
   disk holds the worker image, as it does for a record that names no type.
   When that is not the list's first, the event names the type, the types it
   skipped and the image's disk.
8. Once a node report received since the successor's creation reads its Node
   object Ready, it takes the label off the network, and the next named
   worker begins. With `RollsOutMachineConfig` set, that report must also read
   every node on the release, and until it does the wait names each node
   behind it.

A refusal in step 2 takes the label off the network, since the worker still
runs untouched. The guard's class `redundancy-below-minimum` names the worker
and each other worker with its reading. A worker whose server is already gone
skips steps 1 to 6 but still gets its removal Job before its successor. The pool takes out a drain
file first, and creates the successor only in the step that takes the removal
file out, since Argo CD would run a held Job again against the new server of
the same name.

### What a replacement restarts

The drain evicts the pods on the named worker. The release
restarts no other pod for the replacement:

- **A component with an instance in each zone** loses the one on this worker.
  It starts on another node of the same zone that it may use, and otherwise
  waits as Pending until the successor joins. The others serve meanwhile.
- **A component with fewer instances than zones** starts the evicted one on
  another worker that its placement and its disk allow, and waits for the
  successor when there is none.
- **Every other pod** stays as it is, since each release rendered while the
  worker is away spreads the components as the one before did.
  [How the release counts the zones](#how-the-release-counts-the-zones) says why.

One setting may still change, on a cluster that runs GitHub Actions jobs. The
highest number of runners a runner scale set starts follows the room the node
report measures on a worker of each server type. While the only worker of a type
is away, that number follows the type's published size, which can differ. No run
has shown yet whether that restarts the pod that listens for the jobs.

### How a worker's removal Job spares its successor

A successor has the name of the worker it replaces, and so has its Node object.
Two requests for one cluster can overlap, for example when an operator is
replaced in the middle of a call. One request may then write the removal file
while the other's order for the successor is still on its way to Hetzner.

So the file names a time, `LISTED_AT`: when the request that wrote it began to
list the servers. That list showed the worker off or gone, so its kubelet writes
nothing to the Node object after that time. The Job reads the object's creation
time and the last heartbeat of its Ready condition. If either is later than
`LISTED_AT`, a running worker holds the object, and the Job ends without
releasing a claim or deleting anything. Otherwise it deletes the object under
the uid it read, so an object registered in between stays. A file found beside a
running worker is taken out before the replacement goes on or ends.

The heartbeat carries the worker's own clock, and `LISTED_AT` the operator's:

- **The operator's clock is ahead:** the successor is safe while the difference
  is shorter than the time from the listing to the successor's last heartbeat.
  Its creation, start and joining all lie in that time.
- **The old worker's clock was ahead:** the Job may leave the old object alone.
  The pool then writes the file again with a later time, until the object goes.

Two limits remain. A kubelet that takes over an existing Node object of its name
is recognised only from its first heartbeat, moments later. A removal file
written by a release before this rule names no time, and its Job deletes the
object by name. If an operator of such a release still writes one after the
successor joined, the successor's Node object goes. The replacement then waits
until that worker's kubelet registers again, which a restart of the server
brings about.

### How the drain waits on a disruption budget

The drain Job runs `kubectl drain` with `--ignore-daemonsets`,
`--delete-emptydir-data`, `--force` and a timeout of ten minutes. kubectl
evicts each pod through the Eviction API, which honours every pod's
disruption budget, and retries an eviction the budget refuses until the
timeout. kubectl waits for each evicted pod by its uid, so a StatefulSet pod
that comes back under the same name does not hold the drain.

The API names the refusing budget only in the causes of its answer, which
kubectl does not print. So an attempt that times out asks the API again with a
dry-run eviction of each pod left on the worker, and ends with one line per
budget:

```text
drain: pod shop/web-0 waits on a disruption budget in namespace shop: The disruption budget web needs 1 healthy pods and has 1 currently
```

Any other answer to the dry-run eviction, such as the API refusing the Job's
own request, ends the attempt with that answer instead. An attempt that cannot
read its Job's count of failed attempts takes itself for the last.

The node report carries that line as the failed attempt's message, as
[the report's own section](#how-the-report-carries-the-reason-a-kit-job-failed)
describes. While the Job has attempts left, `ReplacementProblems` names that
line and says the worker's server is kept. The Job runs six attempts of ten
minutes each, about an hour with the Job controller's backoff between them,
and its last failed attempt uncordons the worker, so the scheduler places pods
on it again. The pool then takes the drain file out, takes
the label off the network and refuses with the class `worker-drain-failed`,
naming the same line. The worker serves on.

### What happens to a claim on the worker's local volume

The cluster's default storage class, `local-path`, keeps a volume's data in a
directory on the node's own disk. Its volume is pinned to that node by the
`kubernetes.io/hostname` label. That data goes when the server is deleted. The
successor carries the same name, so a claim left bound would still match it.
The kit's class makes `local` volumes, as
[Where a claim keeps its data](#where-a-claim-keeps-its-data) describes, and a
pod cannot mount a `local` volume whose directory is gone. The pod would wait
on the successor and never start.

The removal Job therefore releases each such claim before it deletes the Node
object. It reads every volume of type `local` or `hostPath` whose node
affinity names only this worker. It deletes the volume's claim when the
claim's uid is still the one the volume records. It then deletes each pod that
mounts the claim and runs on this worker or waits unscheduled. A claim made anew under
the same name belongs to the workload's new copy, so the Job leaves it alone. A
volume the worker reaches over the network keeps its claim.

The workload's own controller then makes a new claim on another worker and
fills it from its own copies. CloudNativePG builds a new replica from its
primary, as its
[storage documentation](https://cloudnative-pg.io/docs/current/storage)
does when you delete an instance's claim and pod. Its documentation on
[node maintenance](https://cloudnative-pg.io/docs/current/kubernetes_upgrade)
also says a switchover happens ahead of a drain of the node holding the
primary, and the primary's disruption budget holds the drain until then. A
workload with no other copy of a volume loses its data with the server, and
talos-cluster-kit takes no snapshot of a local volume.

The removal Job's own rights let it list every volume and delete any claim and
any pod in the cluster, since the claims it releases are known only once the
worker is off. Its script, which
the kit renders and pins with the tools image, deletes only those the rules
above name.

## How a Cloud pool scales with the load

A Cloud pool whose minimum is below its maximum adds Cloud workers while pods
wait for room and hands back a burst worker, one above the pool's minimum,
that has stood idle, so the organisation that owns the cluster pays for burst servers only while they work. This section is for the author of a block
on the node pools, and for whoever reads the events a scaling step records.

The decision reads only the node reports, because the Hetzner token that
creates and deletes servers stays in the block's operator and never enters
the cluster, as
[ADR 0095](https://github.com/mitstack-eu/mitstack/blob/main/docs/adr/0095-mitstack-clusters-run-talos-across-fsn1-nbg1-and-hel1-with-a-load-balancer-per-location.md)
recommends. The cluster's report carries each pod's `ownerKind` and
`unschedulable`, which [What the node report carries](#what-the-node-report-carries)
describes. A pod is the cluster's own when its controller is a DaemonSet, which runs a
copy on every node, or the Node object, as for a static pod Talos starts from
the node's own config, since a drain leaves such pods. Any pod in kube-system
is the cluster's own too, such as CoreDNS, which a drain moves. A finished pod
counts for nothing.

### How the pool decides

`scaling.Decide` takes the pool, its members, every node report the platform
keeps, in any order, and a function that says whether one of the pool's types
holds a waiting pod. A block passes `pools.Holds` as that function. The
decision answers a `Decision`:

1. A pool of a set size answers its maximum and nothing else, so a block that
   takes this release sees no change in such a pool.
2. While a member has not been read Ready by a report made since its
   creation, the pool holds its size, so a burst creates no second wave while
   the first joins. It also holds while `PlanCloud` removes a member for a
   lowered maximum or a dropped type or location, which
   `pools.RemovalUnderWay` reads.
3. Each pod the newest report reads `unschedulable`, and whose placement a
   burst member meets, adds one member to the pool. The pool grows to whichever
   is larger, its members plus one for each such pod, or its burst members
   plus its minimum of steady ones, and never above its maximum. For example,
   with a minimum of 0 and a maximum of 3, five waiting pods grow an empty pool
   to three burst members.
   A burst member meets a placement when the labels its node carries once it
   joins match it: the zone and region of one of the pool's locations, the
   burst label, and Linux on amd64. While only pods that no burst member meets
   wait, the pool holds, with a `Detail` such as "1 pods wait for a node, and
   the placement of each refuses every burst member, so the Cloud pool holds
   1: argocd/argocd-server-0", where "holds 1" means the pool stays at its
   one member. The robot cluster module shows `robotcluster.CauseHeldForSteady`
   in the cluster resource's health while the pool holds this way. The cause
   names `cloudPoolMin`, since only a steady member takes such a pod, and it
   starts no change.
4. Below its maximum, the pool grows only for the pods a burst member of one
   of its types would hold, as
   [How a server type holds a waiting pod](#how-a-server-type-holds-a-waiting-pod)
   describes. `Waiting` lists those pods, and `Measured` the room it judged
   them by, which the block hands `PlanCloud`. `Unheld` names each pod no such
   type holds, as "1 pods wait for a node that no server type the Cloud pool
   lists and Hetzner sells holds: ci/huge". When no waiting pod is held, the
   pool holds its size. Whenever `Unheld` names a pod, the robot cluster
   module shows `scaling.CauseNoTypeHolds` in the cluster resource's health
   with that text, and the cause names the pod's requests and
   `cloudPoolServerTypes` as what to change.
5. A pool that holds its maximum while pods wait answers `AtMaximum`, with a
   `Detail` such as "2 pods wait for a node, and the Cloud pool holds its
   maximum of 3: ci/d, ci/e", which names the first three pods. The block shows `CauseAtMaximum` in the cluster resource's
   health, and that cause starts no change. At its maximum the pool does not
   judge which of its types holds a pod, so a pod no listed type holds also
   reads `CauseAtMaximum` there.
6. With no pod waiting, a burst member goes when every report from the
   newest back over the idle window reads it running none but the cluster's
   own pods. One member goes at a time, and a steady member never goes this
   way. Of several idle burst members,
   `pools.NewestOfFullest` picks the newest of the location holding the most,
   the rule `PlanCloud` uses for a lowered maximum.
7. An older report whose nodes or pods could not be read counts as no idle
   time, and proves no member joined, so one failed read stalls no later
   decision. A newest report that cannot be read fails the decision, naming it.

The decision cannot tell two things, so a builder plans for them:

- The decision reads a pod's node selector, its required node affinity and
  the CPU and memory it requests, and nothing else that keeps a pod off a node.
  A pod that a burst member meets but cannot take for another reason, such as
  one asking more ephemeral storage than a listed type's disk holds, still
  counts as waiting. One such pod grows the pool by one worker each decision
  up to its maximum and keeps it there. The held `Detail` then names the pod,
  and the cause's advice to raise the maximum does not apply to it: the pod's
  own request is what to change.
- A pod outside kube-system that a Deployment or a StatefulSet controls is a
  workload. A Cloud worker that runs one stays until the pod moves. The kit's
  own Deployments and StatefulSets stay off burst members, so such a pod on a
  burst member is an app's own, or a component the labeller has not evicted
  yet. A pod in kube-system is the exception. CoreDNS is kept off burst
  members the same way, but the decision counts every kube-system pod as the
  cluster's own, so a burst member that runs one can still stand idle, and its
  drain moves the pod under its disruption budget.

### How a server type holds a waiting pod

A burst member of a server type holds a waiting pod when the room the type
offers, less what the DaemonSets running beside the job take, covers what the
scheduler reserves for the pod, in both CPU and memory. `pools.Holds` answers
this for each pod the decision weighs, and `PlanCloud` takes the smallest type
that holds the pod. A type holds a pod only where Hetzner sells it in one of
the pool's locations with a disk that holds the worker image.

1. The scheduler reserves the larger of two sums in each of CPU and memory:
   the app containers with every sidecar, which is an init container whose
   `restartPolicy` is `Always`, or the largest plain init container with the
   sidecars started before it. `report.Read.Unschedulable` reads that from the
   `requests` the node report carries for each waiting pod. A runner pod whose
   `dind` sidecar requests 1 CPU and 2Gi beside a runner container of 1500m
   and 3Gi reserves 2500m and 5120Mi.
2. The room a type offers is what the serving, uncordoned nodes of the pool's
   members of that type report as allocatable in the newest node report, the
   least of them in each of CPU and memory. `pools.MeasuredBy` reads it. It
   leaves out a member whose removal has begun, and a node that is not Ready,
   is under disk pressure or is cordoned.
3. When no such node of the type reports, the room is Hetzner's published
   size, which `ServerType.Offers` gives. It takes Talos's kubelet reservation,
   `KubeletSystemReservedCPU` and `KubeletSystemReservedMemoryWorker` from
   Talos's machinery constants, off the type's vCPUs and memory. It also takes
   off the kubelet's hard eviction threshold of 100Mi of memory,
   `controlplane.KubeletHardEvictionMemory`.
4. The DaemonSets are the ones the plane's release renders, which
   `Plane.DaemonSetPods` reads from the same component set the release
   carries, with the telemetry collector when the cluster runs one. Only a
   DaemonSet whose placement admits a burst member's node labels counts, by
   the requests its pod template names.

A running node of a type can report less room than its published size gives,
and its report then decides. So the first order of a type no node has yet
reported can still be one server too small for a pod inside that gap. Once
that server runs, its node's report sets the type's room, and the next
decision takes a larger type for the pod or names it in `Unheld`. The server too small leaves as any idle burst member
does, once no pod waits and it has stood idle for the pool's idle window.

A node report from a cluster whose report script carries no `requests` gives
each waiting pod a request of zero, so such a pod takes the smallest type on
sale.

### Steady and burst members

A Cloud pool's first members, up to its minimum, are steady, and each member
created above the minimum is a burst member. The kit's own pods stay off
burst members, so the removal of an idle burst member moves none of them.

This section holds for a pool whose operator creates its members. A block
that sets `robotcluster.Config.Autoscaler` hands its pool to the cluster
autoscaler instead. In such a pool a steady member is a worker of a steady
group, as
[How the cluster autoscaler scales a Cloud pool](#how-the-cluster-autoscaler-scales-a-cloud-pool)
describes, and the burst label and its keep-off affinity work as below.

1. `PlanCloud` labels each server it creates above the minimum
   `mitstack.dev/burst=true`, the label `pools.KeyBurst` names and
   `pools.IsBurst` reads. A steady member carries no such label.
2. The topology labeller sets the label on the burst member's node, and takes
   it off every other Cloud node it names.
3. Every pod the kit renders carries a required node affinity refusing a node
   with that label, unless a DaemonSet runs it, it is pinned to the control plane,
   or it is the local path provisioner's helper, which the provisioner binds to
   the node holding its volume. `scripts/render-components.sh` adds the
   affinity to the workloads of each Helm chart the kit renders through `keep_off_burst_nodes` in
   `scripts/lib/burst-placement.sh`. A template the kit writes itself states it
   in place. The cluster's credentials in
   `controlplane/manifests/cluster-tokens.yaml` do, and so do the two Jobs the
   component rollout adds, in `rollout/handover.yaml` and
   `rollout/openbao-rollout.yaml`, and the Harbor engine's two Jobs, in
   `components/openbao-setup/openbao-engine.yaml`.
4. A burst member can take such a pod in the minutes between joining and the
   labeller's next run. That run evicts the pod, and it lands again on a
   steady member.
5. `pools.Reclassify` answers each member whose label must change so the pool
   again holds exactly its minimum of steady members, after the minimum moves
   or a steady member is lost. Above the minimum, it labels the newest steady
   member of the fullest location a burst member. Below it, the pool creates
   the missing steady members while it is under its maximum, and `Reclassify`
   takes the label off the oldest burst members only for the shortfall the
   maximum leaves no room to create. A pool of a set size holds only steady
   members.

For example, a pool over `fsn1` and `nbg1` with a minimum of 2 that grows to
4 members holds `fsn1-1` and `nbg1-1` steady, the two it created first, and `fsn1-2` and `nbg1-2` carry the
burst label.

A minimum of 0 leaves no steady member, so the kit's components need a node
outside the pool. `pools.CheckSteadyHome` refuses such a pool with class
`cloud-pool-no-steady-home` when the cluster's apps run on workers rather
than the control plane, and it has no worker outside the Cloud pool, such as
a dedicated worker. A cluster whose apps run on the control plane, or that has
a worker outside the pool, runs the components on those nodes instead.

`Want` is the number of members the pool should hold. When `Want` is one
fewer than the pool has, `Remove` names the member to take out, and otherwise
it is empty. A block runs the decision on each
subscribe and reports the next step from its validate, so the platform asks
for that subscribe again. hcloud-hrobot-talos-cluster's pool step takes these
steps in this order: a change in flight first, then the decision, then a
removal or a plan of the pool's size. Here `st`, `plane`, `ctx` and `drained`
are the block's own state, control plane, call and drain check, and `reads` is
every node report the platform keeps:

```go
if pools.ChangeUnderWay(st) {
	return pools.ReplaceStep(ctx, plane, pool)
}
decision, err := scaling.Decide(pool, st.Servers[pools.RoleCloudWorker], reads, pools.Holds(ctx, plane, pool))
if err != nil {
	return controlplane.Step{}, false, err
}
if decision.Remove != nil {
	step, err := pools.RemoveWorker(plane, st, decision.Remove.Labels[pools.KeyMember], decision.Detail)
	return step, err == nil, err
}
sized := pool
sized.Max = decision.Want
plan, err := pools.PlanCloud(ctx, plane, sized, drained, decision.Measured, decision.Waiting...)
```

A removal or a replacement already in flight goes first, and `PlanCloud`
then creates the members a pool of `Want` lacks, each of the first for one of
the waiting pods.

### How a removal differs from a replacement

`pools.RemoveWorker` labels the network with
`mitstack.dev/worker-remove-<key>`, and `pools.ReplaceStep` then carries the
removal through the stages a replacement takes, with these differences:

1. Before it writes the drain, the removal reads the node report received
   since it began. A worker that report reads running a pod that is not the
   cluster's own is kept.
2. The drain Job runs with `IDLE_ONLY=true`. It first cordons the node, which
   stops new pods landing there, so no pod lands after it looks. While a pod
   that is not the cluster's own runs there, or when it cannot read the node's
   pods, the Job uncordons the node, letting pods land again, and fails naming
   why, evicting nothing. After the Job's last attempt, the pool keeps the
   worker.
3. A kept worker serves on, and the removal refuses nothing, since no customer
   asked for it. Its event begins "kept Cloud worker". The worker carries
   `mitstack.dev/removal-kept` with the time, which `pools.KeptAt` reads, so
   the pool chooses it again only once it has stood idle a whole window since.
   An upgrade that names a worker under removal is refused until the removal
   ends.
4. Once the node report lists no Node object of the worker and its server is
   deleted, the pool takes the removal Job's file and the label off and
   creates no successor. Its last event begins "removed Cloud worker".

`pools.PlanCloud` plans nothing while a removal is recorded, as it does during
a replacement.

## How the cluster autoscaler scales a Cloud pool

A block can hand its Cloud pool to the Kubernetes cluster autoscaler, which
runs inside the cluster and orders a server once a pod waits for room, with no
call to the platform. It is off by default. While it is on, it alone owns the
pool: the operator orders and deletes no Cloud worker, so the steps in
[How a Cloud pool scales with the load](#how-a-cloud-pool-scales-with-the-load)
stop, and only their health cause for a pool at its maximum stays. This section is
for the author of a block that switches it on, and for whoever reads why a
cluster's pool grew or shrank.

### What the autoscaler runs with

A block switches it on with `robotcluster.Config.Autoscaler`, and the cluster
then runs it for any pool whose `cloudPoolMax` is 1 or more. A block that sets
`Runners` must switch it on too, since a runner pool grows only through the
autoscaler, and `robotcluster.New` panics on a `Config` that does not. The
plane's `Autoscaler` field carries the pool, and `controlplane.Plane.Release`
adds the `cluster-autoscaler` component:

1. The autoscaler's Deployment runs on the control plane only, as one replica in
   each zone the control-plane nodes span, up to three.
   [One of them acts at a time](#the-parts-of-which-one-instance-acts-at-a-time).
   It runs with the Hetzner provider and these flags:
   - `--expander=priority` makes it grow, for a pod that waits for room,
     the highest ranked group whose workers could take that pod.
   - `--balance-similar-node-groups=true` makes it spread the servers it
     orders at one time over the chosen group and every group like it that
     it has not paused, rather than putting them all in the chosen group.
   - `--balancing-label=mitstack.dev/steady` makes two groups alike only
     when the workers of both carry that label with the same value. A group
     whose workers lack the label is like no other group, since the
     autoscaler's
     [label comparator](https://github.com/kubernetes-sigs/cluster-autoscaler/blob/v0.0.0-k8s.v1.37.1/pkg/processors/nodegroupset/label_nodegroups.go)
     counts a label missing from either worker as a difference.
   - `--scan-interval=3s` makes it look for waiting pods every 3 seconds,
     where its default is 10. Each look, or pass, orders from at most one of
     the server groups item 2 sets out. When Hetzner refuses that order,
     because it has sold out of the group's server type in its location,
     the autoscaler orders from the next group only on its next pass. Each
     sold-out group ahead in the order would therefore add at least one pass
     to the time a waiting pod spends before its server is ordered, which is
     why the ranker of item 11 moves those groups down.
   - `--startup-taint`, given once for each, names the two taints a new
     worker carries until it can take pods. A taint is a mark on a node that
     keeps off every pod that does not tolerate it. The first is
     `mitstack.dev/unlabelled`, which the labeller, a container beside the
     autoscaler, lifts once it has labelled the new node. The second is
     `node.cilium.io/agent-not-ready`, which Cilium, the cluster's network,
     puts on a node until its agent there runs and can give pods a network.
     The autoscaler counts a node carrying either one as still starting, so
     it orders no second server for a pod that node will take.
   - The kit reads the second taint from the `cilium-config` ConfigMap of the
     Cilium manifest in the component set it renders, and refuses to render
     the autoscaler for a set whose Cilium names none.
   - When Cilium taints a node again later, for instance because its agent
     there stopped, the autoscaler counts that node as unready, as it counts
     a node that has not started within the 15 minutes
     `--max-node-startup-time` gives it. By its defaults it stops ordering
     and removing servers while more than 3 nodes and more than 45 percent
     of all nodes are unready. Nothing needs doing for that case beyond
     finding why the agent stopped.
2. Each server type and location gets a steady group,
   `<prefix>-steady-<type>-<location>`, of 0 to `cloudPoolMax` servers. When
   `cloudPoolMax` is above `cloudPoolMin`, each server type and location also
   gets a burst group, `<prefix>-burst-<type>-<location>`, of up to
   `cloudPoolMax` less `cloudPoolMin`. The prefix is the app name and the
   start of the subscription id. The app name is cut so that the longest
   group name, a steady one, leaves room within the 63 characters Hetzner
   allows a server name for the 17 characters the autoscaler adds to it, a
   hyphen and up to 16 hexadecimal digits.
   A burst group's workers carry the burst label, `mitstack.dev/burst`, and
   a steady group's carry `mitstack.dev/steady`, set to their server type.
   The priority expander ranks every burst group above every steady group,
   and within each kind ranks the groups by the pool's order of server types,
   then of locations. The ranker of item 11 then moves each group whose type
   Hetzner sells none of at its location below the other groups of its kind.
   After Hetzner refuses an order from a group, the
   autoscaler pauses that group for a while. Steady groups of one server
   type are alike, since their workers carry the same steady label, so a
   type's steady workers spread over its locations. Burst groups are never
   alike, since a burst worker carries no steady label.
3. A steady member is a worker from a steady group, which the pool keeps
   whatever the load. The pool keeps `cloudPoolMin` of them through anchors.
   An anchor is a pod that does nothing but hold its place on a worker. The
   Deployment `mitstack-steady/steady-anchor` runs `cloudPoolMin` anchors,
   and counts as its own each pod labelled `mitstack.dev/steady-anchor:
   held`. An anchor runs only on a worker with the steady label and without
   the burst label, and never beside another anchor. A steady worker that
   holds no anchor is free.
   The autoscaler orders a server whenever a pod waits because no worker
   can take it. An anchor with no free steady worker therefore makes it
   order one, from the highest ranked steady group whose workers the anchor
   could run on. When Hetzner refuses that order, for instance because the
   type is out of stock, the autoscaler pauses that group and orders from
   the next one. Steady members therefore fall back through every type and
   location in the pool's order.
   The autoscaler orders no server for a pod whose pod priority, the number
   Kubernetes ranks waiting pods by, is below -10, the autoscaler's default
   `--expendable-pods-priority-cutoff`. The anchors therefore keep the
   default priority of 0. Their annotation
   `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"` keeps the
   autoscaler from removing a worker an anchor runs on.
   The kit spreads its controllers over the locations as though the
   steady members sat evenly in them. That holds while the first type has
   stock. A fallback to another type can leave them in fewer locations.
4. Every server the autoscaler orders boots the cluster's worker snapshot,
   found by its labels, with empty user data, and joins the cluster's network
   and firewall. The snapshot already holds the worker's machine
   configuration, which registers the node with the
   `mitstack.dev/unlabelled` taint, so no pod lands before its labels do, as
   [Why a node joins with the startup taint](#why-a-node-joins-with-the-startup-taint)
   describes.
   Hetzner boots a snapshot only on a server type whose disk is at least the
   disk the snapshot was taken from. The install therefore builds the worker
   snapshot on the pool's type with the smallest disk that Hetzner can order.
5. A labeller runs as a second container in the autoscaler's pod and watches
   the nodes. For each node of a group that still has the taint, it first sets
   the node's provider ID, `hcloud://` and the ID of the server named after
   the node. It finds that server through Hetzner's API and takes it only
   when its `hcloud/node-group` label names the node's group. The same
   change writes the server's `created` time, as Hetzner gives it, into the
   node's `mitstack.dev/server-created` annotation, under the field manager
   `mitstack-node-topology`. The node report carries that time as
   `serverCreatedAt`. Set beside the time a waiting CI job was created, it
   shows from outside the cluster how long that job waited for its server
   to be ordered. A node that had its provider ID before talos-cluster-kit
   v0.199.0 carries no such annotation and reports `serverCreatedAt` as
   `null`. The labeller then gives the node the topology labels and the
   label of its group's kind, and takes the taint off. A steady group's node
   gets `mitstack.dev/steady` set to its server type, and a burst group's
   node gets the burst label. A node in no group, or with no single server
   of its group named after it, keeps its taint.
6. A retirer runs as a third container in the same pod. It lists the
   cluster's Cloud workers through Hetzner's API by their block, role and
   subscription labels, and retires them one at a time by name. It retires a
   worker booted from an image other than the worker snapshot, and a worker
   in no group, as a pool member from before the switch is. Retiring cordons
   the node and waits until no Job or runner pod runs on it. It then drains
   the node within 15 minutes, deletes its server, and deletes its Node
   object.
   Before it retires anything, the retirer removes each worker of a group
   whose node does not read Ready, since no cloud controller manager runs to
   do it. When the worker's server is gone, it deletes the Node object at
   once. When the server still exists, it waits until the node has gone
   without being Ready for `components.WorkerReadyWithin`, 15 minutes,
   counted from the node's last change of its Ready condition, or from its
   registration when it never reported one. It then deletes the server and
   then the Node object, with no cordon or drain, since a drain waits on the
   node's kubelet, which may be gone. Once the Node object is gone, the
   controller manager's pod garbage collector deletes the pods bound to it,
   so a Job whose pod was stuck there ends.
   A node whose kubelet is gone reports no change, so the retirer does not
   rely on node events alone. Each time it reads the cluster, it notes when
   the next worker that is not Ready and still has a server reaches the
   15-minute bound. It reads the cluster and Hetzner again at the next
   change to the nodes or at that time, whichever comes first.
   While it waits for a retiring worker's jobs to finish, it also stops at
   that time, or after 15 minutes when no worker is waiting to be removed.
   It then removes each worker past the bound and goes back to the
   retirement, so a retirement never keeps a lost worker past the bound.
   This applies to steady workers too, with one guard. The retirer removes
   a worker past the bound only while another worker of the same group
   reads Ready. A network split that cuts every worker of a group off from
   the control plane looks the same as all of them dying, so the retirer
   keeps every one of them. It logs one line for that group, naming the
   workers it keeps and saying why. When a worker of the group reads Ready
   again, that change to the nodes wakes the retirer, and it removes the
   dead ones. A group whose only worker dies keeps that worker in the same
   way until the group has a Ready worker again. A Node object whose server
   is already gone is deleted whatever the rest of its group reads.
7. The retirer treats a worker as steady unless its node or its server
   carries the burst label, so a worker from before the steady label
   existed counts as steady too. Before it retires a steady worker, the
   retirer releases that worker's anchor by setting the anchor's label to
   `mitstack.dev/steady-anchor: released`. The released anchor keeps
   running on the old worker, but the Deployment no longer counts it, so it
   starts a new anchor. No free steady worker exists for the new anchor, so
   it waits, and the autoscaler orders a replacement.
   The retirer then counts the other steady workers that are Ready,
   schedulable and free of a `NoSchedule` or `NoExecute` taint. While fewer
   than `cloudPoolMin` are, the worker stays, and the retirer uncordons it
   if an earlier run cordoned it. It counts again once the worker's jobs
   have finished, before the drain. A change to the nodes wakes it to try
   again, so a run that stopped anywhere is safe to restart.
   The drain evicts the released anchor with the worker's other pods. A
   worker that stays keeps its released anchor until a later run. Each run,
   before it retires a worker, the retirer deletes every released anchor
   except the one on the worker it picks this time. A released anchor
   therefore never keeps the autoscaler from removing a worker the retirer
   no longer retires.
   The retirer takes the old workers in one order, so while the first must
   stay, the ones after it wait too.
   A pool of a set size, whose `cloudPoolMin` equals `cloudPoolMax`, has no
   room for a replacement. The autoscaler never runs more than
   `cloudPoolMax` Cloud workers, so it orders no replacement while every old
   worker still stands. The old steady workers of such a pool therefore
   stay until the pool size changes.
8. The autoscaler, the labeller, the retirer and the ranker read the token
   from the Secret `kube-system/cluster-autoscaler-hcloud`. Besides their one
   service account, only the token wait Job's and
   [the route keeper's](#what-moves-the-default-route-off-a-lost-gateway) may
   read it, each through a Role of its own.
9. The autoscaler, the labeller, the retirer and the ranker run as four
   containers of one pod, each on a read-only root. They share one writable `/tmp`, an
   `emptyDir` volume in memory that holds at most 32 MiB. The retirer's
   script hands the cluster's list of nodes to jq through a bash here-string,
   and bash writes a here-string longer than a pipe's 64 KiB to a temporary
   file there. kubectl keeps its cache there too. The pod runs at a critical
   priority, which the kubelet never evicts, so a size limit on a volume on
   disk would hold nothing back. A volume in memory is capped by the kernel
   instead. Its files count against the memory of the container that writes
   them, so each container's memory limit holds its request and a full
   volume.
10. The retirer hands Hetzner's list of the pool's servers to jq through a
    pipe, never as an argument. Linux lets one argument hold at most 128 KiB,
    and each Cloud worker on a network behind a firewall fills about 2.7 KB of
    that list, so a pool of 48 or more servers would outgrow it.
11. The ranker, `topology/scripts/rank-groups.sh`, keeps the order of item 2
    in the ConfigMap `kube-system/cluster-autoscaler-priority-expander`, which
    the priority expander reads on every scale-up. The order the kit renders
    cannot know what Hetzner has in stock, and Hetzner still prices a type in
    a location it has sold out of there. The ranker therefore reads
    Hetzner's `GET /v1/server_types` once a minute, set by
    `components.StockReadEvery`, and moves each group whose type Hetzner lists
    as not `available` at its location, or does not list there, below the
    other groups of its kind. The order stays otherwise the pool's, and every
    burst group stays above every steady group.
    - The read is timed because Hetzner sends no event when a type sells out
      or returns. One read a minute is a sixtieth of the 3,600 calls an hour
      Hetzner allows the project whose token the four containers share.
    - A read that fails, or that Hetzner has not answered within 30 seconds,
      writes the pool's order, the one the kit renders, and the ranker logs
      why. It never writes an empty order, which the expander
      would read as no ranking at all. When Hetzner refuses a read for its
      rate limit, the next read waits until the limit resets.
    - The ranker patches the ConfigMap only when its order differs, as the
      field manager `mitstack-group-ranker`, and the Role lets it patch that
      ConfigMap alone. It also watches the ConfigMap, so when Argo CD creates
      it again, it writes its order back at once without reading Hetzner.
    - Argo CD creates the ConfigMap with the pool's order, and the order is a
      live field of the `cluster-autoscaler` component, as
      [What the rendered components must look like for Argo CD to read them Synced](#what-the-rendered-components-must-look-like-for-argo-cd-to-read-them-synced)
      explains, so Argo CD is told to leave the ranker's order in place. Should
      it put the rendered order back, the ranker's watch sees the change and
      writes its own order again at once.
    - A read or write of the ConfigMap that fails or takes longer than 30
      seconds, or a watch that fails, ends the ranker, so the Deployment
      starts it again. `timeout` bounds each read and write rather than
      kubectl's `--request-timeout`, which takes kubectl off the pod's
      in-cluster configuration, so kubectl would call `localhost:8080`.

    For example, a pool of `cx43,cpx32,cx53,cpx42` in `fsn1,nbg1,hel1`, at a
    time Hetzner sells no `cx43` and no `cx53`, gets
    `<prefix>-burst-cpx32-fsn1` as its first group, then the other `cpx32`
    and the `cpx42` burst groups, then the `cx43` and `cx53` ones. The ranker
    logs `Hetzner sells none of cx43 in fsn1, cx43 in hel1, cx43 in nbg1,
    cx53 in fsn1, cx53 in hel1, cx53 in nbg1, so their groups rank last of
    their kind`.

The provider ID matters because the autoscaler matches each server it ordered
to a Node object by it. A worker's kubelet sets none: the shared snapshot
cannot name the server, and no cloud controller manager runs. A server whose
Node object has no provider ID stays "unregistered" in the autoscaler's status
ConfigMap, `kube-system/cluster-autoscaler-status`, and the autoscaler deletes
it once `--max-node-provision-time` has passed. The kit sets that flag and
`--max-node-startup-time` from `components.WorkerReadyWithin`, the same bound
the retirer uses, so the autoscaler counts a registered worker as still
starting for no longer than the retirer waits before it removes it.

### Why the cluster autoscaler is the kit's own build

The cluster autoscaler is the Kubernetes program that adds a server to a
cluster when pods are waiting for room, and removes one that sits idle. Its
Hetzner provider is the part that orders and deletes Hetzner Cloud servers.
The kit builds its own image of autoscaler version 1.37.0 with a changed
Hetzner provider, and publishes it as
`ghcr.io/mitstack-eu/talos-cluster-kit-cluster-autoscaler`.

`components.AutoscalerImage` names the image a cluster runs, and that is this
build, by the digest the release job published. A change to
`cluster-autoscaler/` gives the image a new tag, which a later pull request
pins once a release has published it, with a scratch cluster run as its proof.
A scratch cluster is a short-lived test cluster that `cmd/scratch-cluster`
builds from a kit commit and deletes again, as
[How you prove a component change on a scratch cluster](#how-you-prove-a-component-change-on-a-scratch-cluster)
asks of every component change.
`TestAutoscaler_RunsOnTheControlPlaneServerOnlyAndReadsItsTokenFromItsOneSecret`
in `components/autoscaler_test.go` fails while the pin names another image
than the kit's build of the release `cluster-autoscaler/Dockerfile` builds
from, or that release is of another Kubernetes minor than the cluster's.

The autoscaler checks for waiting pods every few seconds, and each check is
one pass. When a pass finds pods with no room, it asks the provider to grow a
group of servers, which is a scale-up. The official provider holds each
scale-up until Hetzner has created and started every server it ordered.
Creating and starting a server takes tens of seconds, and no new pass runs the
whole time. A pod that starts waiting during that time gets its server ordered
only once the wait ends.

With the kit's build, a scale-up works as follows.

1. The provider sends one create request for each server and returns once
   Hetzner has accepted or refused each of them. A refused request, for
   instance for a server type Hetzner has sold out of, is still an error. The
   autoscaler then backs off the group, as it does with the official
   provider: it orders no server from that group for a while, and orders
   from another group that fits the pods instead. A back-off
   lasts five minutes after a first failure and up to thirty after repeated
   ones. Those are the defaults of `--initial-node-group-backoff-duration` and
   `--max-node-group-backoff-duration`, which the kit keeps.
2. Hetzner answers a create request at once, and then creates and starts the
   server in the background as one or more actions. The provider now waits
   for those actions in the background too, so the next pass runs meanwhile.
   A create request names no subnet, a smaller range of addresses inside the
   cluster's private network. A server meant for a subnet is therefore
   created switched off. Once its actions finish, the provider attaches it to
   the subnet and then powers it on, as the official provider does.
3. A server whose create, attach or power on fails is deleted, as the
   official provider does. The provider keeps reporting it as an instance,
   which is the autoscaler's record of one server in a group, until the
   autoscaler removes it. The instance reads as still being created and
   counts toward the group's size. Once the delete has returned, the instance
   also carries the error code `server-start-failed`.
4. The autoscaler reads a group's instances again at most two minutes later.
   It then backs off the group and removes the instance. Without the error it
   would wait out `--max-node-provision-time`, the time a new server gets to
   join, which [What the autoscaler runs with](#what-the-autoscaler-runs-with)
   sets. If Hetzner refused the first delete, the provider deletes the server
   again when the autoscaler removes the instance, and keeps the instance
   while Hetzner refuses that delete too. A server already gone counts as
   deleted.

For example, pods for three new servers start waiting, and the autoscaler
orders three servers. The provider returns once Hetzner has answered the
three create requests. Two more pods start waiting a few seconds later, and
the next pass orders their servers while the first three are still starting.

Three patches in `cluster-autoscaler/` make the change, and each is written so
it can be offered to the autoscaler's own repository as it is. The first adds
the provider's tests, which run against a fake Hetzner Cloud API. The second
changes the provider and holds every step above. The third raises
OpenTelemetry, `golang.org/x/net`, `golang.org/x/crypto` and
`github.com/klauspost/compress` to releases that fix what this repository's CI
finds in them when it scans the image. That
scan is Trivy, a vulnerability scanner, run by block-kit's `scan-image.sh`,
and it reads the modules autoscaler 1.37.0 is built from.

`cluster-autoscaler/Dockerfile` fetches the release tag
`cluster-autoscaler-1.37.0` from the autoscaler's own repository,
`github.com/kubernetes/autoscaler`, applies the patches and runs the provider's
tests. It then builds the binary stripped of debug symbols and stamped with
version 1.37.0. The binary replaces the one in the official
`registry.k8s.io/autoscaling/cluster-autoscaler:v1.37.0` image. The image's
tag is the release followed by the first twelve characters of the Git hash of
`cluster-autoscaler/`, such as `v1.37.0-51c4ed317663`, so any change to the
directory gives a new tag.

CI builds and scans the image for every pull request, every push to main and
every manual run of the workflow, as
[the CI table in docs/development.md](docs/development.md#what-ci-runs) says.
A kit release publishes the image and signs it with the kit's CI identity, as
[How a cluster checks who signed an image](#how-a-cluster-checks-who-signed-an-image)
explains.

The patches have not been offered to the autoscaler's repository yet, so no
autoscaler release carries the change. The kit's own build goes once one
does. The kit then pins that release's official image in
`components.AutoscalerImage` and deletes `cluster-autoscaler/`, its CI job and
its line in the release step. `scripts/patched-image.sh`, which builds every
patched image from its directory, goes with the last patched image.

### How the token reaches the cluster

The token is the Hetzner connection's own `api_token`, held in one Secret.
The block seals it to the cluster's own Sealed Secrets certificate and commits
the SealedSecret as the `cluster-autoscaler-token` component, which Argo CD
applies. The Sealed Secrets controller runs on the control plane, and the node
report carries its public certificate as `sealingCertificate`.

`report.Read.SealingCertificate` answers a certificate only from a report of
the cluster's own subscription, so a report naming another subscription
cannot change the key the token is sealed to. The SealedSecret carries the
`mitstack.dev/sealed-for` annotation, an HMAC of the certificate keyed by the
token. While the mark still matches, the block keeps the SealedSecret already
on the main branch of the cluster's repository and commits nothing. A rotated
token or a new certificate changes the mark, and the next subscribe seals the
token again.

The autoscaler and its three helper containers read the token only as their
pod starts, so a new token reaches them only through a new pod. The block
therefore writes the same mark onto two pod templates: the autoscaler
Deployment's, and that of the token wait Job described below. A new mark
changes the Deployment's template, and Kubernetes replaces the pod.
At the first release that carries this, each autoscaled cluster's autoscaler
pod restarts once, and the block seals the token again once, because a token
sealed earlier gives its Secret no mark.

The token and the autoscaler are two Argo CD Applications that sync apart, so
the new pod could start before the Sealed Secrets controller has written the
new token. Two parts close that gap:

- The SealedSecret puts the mark in its `spec.template` annotations. The
  Sealed Secrets controller writes those annotations and the token to the
  Secret in one update.
- The autoscaler's Application runs `cluster-autoscaler-token-wait`, an Argo
  CD `Sync` hook in wave -1, before the Deployment in wave 0. It watches the
  Secret `kube-system/cluster-autoscaler-hcloud` with `kubectl wait` until
  the Secret carries the mark the Job's own pod template names. Its account
  may only get and watch that one Secret. A get returns the token too, so
  that account can read the token, and no other Secret.

A sync with no token change passes the hook at once, since the marks already
match. A token sealed before this release gives its Secret no mark, and the
block needs the certificate from a kept node report to seal it again. While
no kept report carries the certificate, the block leaves both pod templates,
the Deployment's and the token wait Job's, without a mark, so the hook
passes at once there too.

The hook waits up to five minutes for the Secret to exist and up to five more
for it to carry the mark. When either wait runs out, the hook fails, naming
the Secret and the mark it waited for. Argo CD then marks the sync failed and
applies nothing of a later wave, so the running pod keeps the token it started
with. The Application's retries take the newest commit until the Secret
carries the mark.

The [node report](#what-the-node-report-carries), the CronJob that reads the
cluster and posts what it read to the platform, asks for the certificate
through the Kubernetes API server, which passes the request on to the
controller's Service. The request names that Service as
`http:sealed-secrets-controller:http`, which is the scheme, the Service's
name and the name of its one port, each part separated by a colon. An empty
port name matches only a port that has no name. The Service names its port,
so a request that leaves the name empty reaches no controller.

Until a report carries the certificate, the release goes on without the
token. The cluster reads unknown, and its status says the autoscaler waits
for the Sealed Secrets certificate. A report whose read gave none carries
`sealingCertificateUnread`, and the status quotes the newest such reason. A
controller that is not running yet answers "no endpoints available", which
passes once it is ready. The same reason, still there an hour later, points
at the read itself: compare the proxy name above with the port name of the
controller's Service, which
`kubectl -n kube-system get service sealed-secrets-controller -o jsonpath='{.spec.ports[*].name}'`
prints.

### Why the project must hold the cluster alone

The token can delete any server of its Hetzner project. With the autoscaler
on, the cluster's state read therefore lists the whole project once, keeps the
cluster's own servers by their labels, and holds the full listing in
`State.Project`. Before any change, `GuardProject` refuses with
`project-shared` while any server in that listing lacks the cluster's block
and subscription labels. The refusal names each such server on its own line, with its labels,
and never the token. Nothing is created and no token is committed until the
project holds the cluster alone. A cluster that holds the token for
[its route keeper](#how-you-switch-the-route-keeper-on) alone is not refused, and
its status counts the other servers instead.

A cluster built before the switch keeps the worker snapshot its install took
on a control-plane type. Once that snapshot stands, every subscribe also
refuses with `server-type-too-small` while a pool type's disk is smaller than
the snapshot's, naming each such type and its disk, since Hetzner would refuse
every server of that type the autoscaler ordered.

A cluster that runs runner scale sets is also refused, with
`runner-room-misfit`, while a runner size whose scale set renders fits no
fresh server of the pool's types, or a pool type holds no small job. The room
of a fresh server is its published size less every DaemonSet the release runs
on it, the telemetry collector included. `components.RunnerRoom.Misfits` names
each misfit, and the refusal changes nothing, since the autoscaler orders no
server for a pod none of its groups would hold.

### What the operator still does

The operator orders no Cloud worker and records none. It keeps the control
plane, the dedicated servers, the network and the load balancers, and
otherwise acts on the pool only in these cases:

1. **An Update.** The Update builds a new worker snapshot and hands its image
   to the retirer as `WORKER_IMAGE`. The operator replaces no Cloud worker
   itself, so the subscription turns active without waiting on them. The
   retirer replaces the workers on the earlier image after that, one at a
   time, so a pool at its maximum keeps the Update inside its 90-minute
   settle budget.

   The operator rebuilds the worker image when the pool's image carries a
   `mitstack.dev/worker-config` fingerprint other than the one this kit
   release renders, or carries none, as an image built before the label
   existed does. The operator held the keys a worker joins the cluster with
   only while it installed the cluster, and since then only the
   control-plane nodes hold them. So the build runs inside the cluster,
   through a Kubernetes Job the operator commits to `cluster/` in the cluster
   repository, which Argo CD then applies, as
   [How Argo CD reads the cluster repository](#how-argo-cd-reads-the-cluster-repository)
   explains.

   The operator commits that Job only once every node runs this kit
   release's machine configuration and the Kubernetes release it pins, so
   the worker is rendered from the configuration the control plane runs now.
   The render refuses a control plane whose kubelet runs another Kubernetes
   minor release than that pin, since the kit renders a worker only for the
   minor release it pins.

   The Job has two containers, so no one container holds both the cluster's
   credentials and the Hetzner token. The first reads its node's
   configuration through the Talos API, the node's own management API, and
   writes the worker builder's user data to a volume held in memory, never on
   disk. The second reads the autoscaler's Hetzner token from its Secret,
   which a Role lets the Job read and no other Secret, and orders the builder
   with that user data. The user data holds the worker's join keys, but the
   second container never receives the Talos API credentials or the
   cluster's CA keys. The plane then snapshots the builder the same way it
   does at an install.

   The second container picks the builder's server type and location when it
   orders the builder, not when the operator commits the Job, since a type on
   sale at the commit may be sold out minutes later. It takes the pool's type
   with the smallest disk that Hetzner sells in one of the pool's locations at
   that moment, because Hetzner boots a snapshot only on a type whose disk
   holds it.

   Once the new snapshot is available, the operator makes one commit to the
   cluster repository that points both the autoscaler and the retirer at the
   snapshot's Hetzner ID. The autoscaler reads that ID from its
   `imagesForArch` setting. The retirer, which replaces each worker still
   booted from another image, reads it from `WORKER_IMAGE`.

   The earlier image is deleted only when two things hold. No server still
   boots it, and Argo CD runs an autoscaler that names the new image. The
   operator learns the second from the node report, a CronJob in the cluster
   that posts what it reads to the platform, which
   [What the node report carries](#what-the-node-report-carries) describes.
   The newest report names the cluster repository commit that Argo CD last
   applied to the autoscaler. The operator reads the autoscaler's file at
   that commit and checks that it names the new image, so commits made to
   the cluster repository since then do not hold the deletion back. The
   deletion itself is made by the plane, the kit's code that keeps the
   cluster's Hetzner servers and images, and `Plane.WorkerImageApplied`
   hands it the operator's reading.

   Argo CD runs a Job only when it creates it. So when a Job completed but
   its builder is gone without an image, the operator removes the Job from
   the cluster repository, and commits it again only once Argo CD has deleted
   the one that ran from the cluster. The operator also builds no image
   while an earlier image of this release's configuration still stands
   beside the pool's, since the plane refuses a cluster holding two images of
   one configuration as ambiguous. The build waits until the retirer has
   replaced the workers that boot that earlier image and the plane has
   deleted it.

   The Job retries a failure that may pass, such as a Hetzner error of the
   5xx kind, a rate limit or a lost connection, for most of its 15-minute
   deadline. It fails at once only on a refusal that a retry would meet
   again: a configuration the render refuses, or an order Hetzner answers
   with a 4xx status other than 429. When every pool type is sold out in
   every pool location, the Job orders nothing and is retried too.

   A Job that fails refuses the Update with `worker-image-build-failed`. The
   subscription stops with that error, which names the failure the Job's pod
   left, until the cluster repository changes, and the pool keeps booting the
   earlier image.
2. **The status.** The status of a present cluster says "the autoscaler runs
   N Cloud workers, between `min` and `max`". N counts the nodes the newest
   report lists in the autoscaler's groups whose server Hetzner still lists,
   so no per-server record is kept. A Node object whose server is gone counts
   neither here nor toward the readiness a rollout waits for.
3. **The health.** The node report carries the autoscaler's status ConfigMap,
   which a Role lets the report read alone in `kube-system`. A node group the
   autoscaler holds in backoff after Hetzner refused its order reads
   unhealthy. `scaling.RefusedOrderCause` maps Hetzner's error code to the
   cause, and the detail names the code and the node group, as in "Hetzner
   refused the autoscaler's order for the node group ... with
   resource_limit_exceeded". When several groups are in backoff, the first
   group's code sets the cause and the detail names every group with its
   code. Otherwise a pool the newest report reads at its
   maximum while pods wait for a node reads unhealthy with
   `scaling.CauseAtMaximum`.
4. **The alert.** The `RunnerPoolFull` rule in
   `components/telemetry/rules/logs/autoscaler.yaml` fires on the
   autoscaler's `FailedToScaleUpGroup` events, and on its
   `NotTriggerScaleUp` events whose note reads "max node group size reached",
   within ten minutes.
5. **The removal.** `controlplane.Plane.Delete` first deletes the
   control-plane servers the autoscaler runs on, then every server carrying
   the cluster's labels, so no server the autoscaler orders outlives the
   cluster. It does so for every cluster, the switch on or off, because a
   cluster may still run the autoscaler of its last release.

## Why a scheduled run stuck on a lost node holds back no later run

Every CronJob the kit renders sets `concurrencyPolicy: Replace`, so when a
run is due while the last one is still active, Kubernetes deletes the last
one's Job and starts the new run. Under `Forbid` it would skip the new run
instead, for as long as the last one stays active.

A run can stay active for good. When its pod is bound to a node whose
kubelet is gone, nothing ends that pod. Once the Job passes its
`activeDeadlineSeconds`, Kubernetes marks it `FailureTarget` but waits for
its pods to stop before it marks it `Failed`, and the pod never stops. The
CronJob therefore counts that Job as active, and under `Forbid` it never
runs again. The retirer, which runs beside the cluster autoscaler, removes
such a node after 15 minutes, as
[How the cluster autoscaler scales a Cloud pool](#how-the-cluster-autoscaler-scales-a-cloud-pool)
describes. A cluster without the autoscaler has no retirer, and `Replace`
does not wait for one.

A CronJob that sets a deadline keeps it shorter than the shortest gap
between two of its runs, so `Replace` only ever cuts a run that is stuck. A
CronJob with no deadline, such as a token refresh, has a run that outlasts
the gap to the next one cut short instead.
`TestManifests_NoCronJobLetsARunThatNeverEndsHoldBackItsLaterRunsOrCutsARunShortOfItsOwnDeadline`
checks two rules on every CronJob the kit can render. No CronJob sets
`Forbid`, and every deadline is shorter than the shortest gap between two
runs of its schedule. The rendered documents it reads include a cluster
that runs OpenBao and saves snapshots to a bucket, the only kind that
renders the Talos secrets, OpenBao setup and snapshot CronJobs.

| Source | What it says |
|---|---|
| [Kubernetes: CronJob concurrency policy](https://kubernetes.io/docs/concepts/workloads/controllers/cron-jobs/#concurrency-policy) | `Forbid` skips a new run while the previous one has not finished, and `Replace` replaces the running Job with the new one |
| [Kubernetes: termination of Job pods](https://kubernetes.io/docs/concepts/workloads/controllers/job/#termination-of-job-pods) | A Job that fails gets the `FailureTarget` condition first, and the `Failed` condition only once all of its pods have terminated |
| [Kubernetes: garbage collection of Pods](https://kubernetes.io/docs/concepts/workloads/pods/pod-termination/#pod-garbage-collection) | The pod garbage collector cleans up an orphan pod, one bound to a node that no longer exists |

## How a release is versioned

A block takes a change only by requiring a newer tag of this module in its
`go.mod`, as `require github.com/mitstack-eu/talos-cluster-kit v0.1.0`. The
file `.github/version` names the next release. Once a pull request merges and
every CI job passes on `main`, the `release` job tags that commit `v` followed
by the version, unless the tag exists already. The `record delivery` job then records on Plain, mitstack's board, the issues
the push's commits deliver. A commit delivers an issue when its subject opens
with the key and a colon, as in `MIT-123: fix the thing`. A subject that ends
with `(refs MIT-123)` only names the issue, and the job records nothing for it.

A release also publishes the tools image, which the kit's Jobs and CronJobs
run in. The image carries the report's, its outside probe's, the labeller's,
the retirer's, the cluster tokens' and the handover's scripts as the release's commit holds
them, so a cluster runs the scripts of the release it was built from. On each
push to `main`, block-kit's Go template, which the `go` job calls, pushes the
tools image to the public package `ghcr.io/mitstack-eu/talos-cluster-kit-tools`
tagged with the commit. The template signs the image's digest with no stored
key. The signature's certificate names the template's workflow at its block-kit
tag instead. The `release` job verifies that signature, then checks that a
client with no login can pull the image. When either check fails, the job stops
before it creates the version's git tag. An image's digest is known
only once the image is built, so it cannot sit in the commit the image is built from.
The job therefore tags a commit on top of the merged one, which sets
`tools.Image` in `tools/tools.go` and `components.RunnerImage` in
`components/runners.go` to the pushed references and changes nothing else. On
`main`, `tools.Image`
names no published image, with the tag `unreleased` and a digest of zeros. A
block reads it from the tag its `go.mod` requires, so a `go.mod` bump alone
moves its tools image.

The template publishes the runner image, the image each runner job's steps run
in, to `ghcr.io/mitstack-eu/talos-cluster-kit-runner` in the same way, as
[the runner services doc](docs/runner-services.md#the-kits-runner-image)
describes.

The tools image also carries every manifest a gateway serves, at the path
`tools.ManifestPath` gives for its repository path. Each gateway's mirror
copies the tools image by digest like any other image, and the gateway then
copies talosctl, kubectl and those manifests out of it. It refuses a binary
whose sha256 differs from `tools/tools.env`, and a manifest whose sha256
differs from the one the kit renders. A gateway's build therefore fetches
nothing from outside the registries its mirror copies from, so an outage of
GitHub's release downloads, of `raw.githubusercontent.com` or of `dl.k8s.io`
cannot stop it.

The same job tags that commit `operator/v` followed by the version, which is
the operator module's release. A block requires it as
`require github.com/mitstack-eu/talos-cluster-kit/operator v0.83.0`, beside
its requirement of the kit itself. It also tags the commit
`operator/robotcluster/v` followed by the version, the robot cluster module's
release, and pushes all three tags at once, so either all of them land or none
does.

## How an operator shares its start-up and repository code

hcloud-talos-cluster and hcloud-hrobot-talos-cluster each start the same way,
read a request and its node reports the same way, and keep their cluster
repository on GitHub the same way. The operator module under `operator/` holds
that code once, so a fix to it lands once and reaches both. This section is for
an engineer who changes how either operator starts, reads a request, reads a
node report, or handles the cluster repository.

The rest of this repository imports no block framework, and its `go.mod` names
none, which `TestPlane_TheKitRequiresNeitherBlockKitNorOperatorKit` checks.
This code is built on block-kit's handler and request types, so it lives in a
module with its own `go.mod`. A block that requires the kit inherits no
block-kit release from it. A block that requires the operator module or the
robot cluster module inherits block-kit v0.134.0. That release has the egress
forwarder and the fetch loop `Main` starts. It also has three things the logs
reader uses. One is the log filters a block's manifest declares. Another is the
log-values operation, a request for the nodes or services whose lines a person
can filter on. The last is the store-failure mark, which the reader adds to an
answer when Cockpit, the store that keeps the cluster's log lines, fails the
read. The operator module requires no release of the kit itself.

| Package | What it does | Main entry points |
|---|---|---|
| `operator` | Starts the operator. It refuses to start without `MITSTACK_JWKS_URL`, the address where mitstack publishes the keys it signs each request with. It listens on `LISTEN_ADDR` or port 8080, keeps the standard logger's last 500 lines for `/logs`, the route that serves the operator's recent log lines, and serves block-kit's lifecycle handler on the routes the operator passes. It writes its address to the log only once it listens there. When `MITSTACK_EGRESS_GUARD` names an egress guard, the proxy that is a copy's one way out, it starts block-kit's egress forwarder before any call out, so every call out goes through the guard carrying the copy's token for it. It refuses to start when the forwarder cannot. [The section on the guard](#how-a-copy-reaches-the-outside-through-the-egress-guard) says what a copy is and how the forwarder reaches the guard. With no guard named, it starts no forwarder and calls out directly. Once it listens, it starts block-kit's sender beside the server, the part that fetches the copy's jobs from mitstack and sends back each answer. A copy holds an enrolment, mitstack's record that the copy may fetch its block's jobs, once it has traded the code in `MITSTACK_ENROLMENT_CODE` for one. A copy given its cluster's token in the file `MITSTACK_PLATFORM_TOKEN_FILE` trades that token instead, for the block and version the lifecycle handler names, which `Main` hands the sender. It then fetches each job, a call mitstack would otherwise send to the copy's `/hook`, serves it on the same routes and sends back the answer. A copy with no enrolment stops the sender at once and answers the signed calls mitstack sends to its `/hook` alone, and a copy whose sender stops on an error logs why and keeps answering those calls. When the process gets a stop signal, `SIGTERM` or an interrupt, the copy fetches no new job and lets the calls and jobs in flight finish and send their answers for up to 25 seconds. That stays under the 30 seconds Kubernetes waits by default before it kills a pod. The copy ends a job still running at that limit without an answer. Its claim on that job, the copy's hold on it, then lapses, and mitstack can hand the job out again. mitstack fails the job instead when the job is one it hands out only once, or when the job's claim has lapsed for the third time. Block-kit's [section on fetching a copy's jobs](https://github.com/mitstack-eu/block-kit/blob/main/docs/helpers.md#fetching-a-copys-jobs-from-the-platform) names the other settings the sender reads. It also refuses a request without a Hetzner token or an app name, or one handled by an operator built against an unreleased kit, lists every secret a request carries so a log line can mask it, and gives an observation of state Unknown with its reason. It reads the newest node report a cluster sent after a given time, and the nodes that report names with whether each is Ready. It reads a request's `controlPlaneSize` as 1 or 3, with 3 when the request names none, and refuses any other value, one server for a cluster that hosts the platform until an ADR 0125 restore drill has passed for it, and a size other than the one a block's manifest lists a server in each location for. Its logs reader answers a cluster's logs request from Scaleway Cockpit, the log store the cluster's `scaleway.cockpit` binding names, with a read token mitstack leases for that one request. It reads the last 15 minutes and up to 1,000 lines by default, and at most 24 hours, newest first, within the 1 MiB mitstack reads of an answer. It applies block-kit's own filters, `since`, `until`, `contains`, `limit`, `node` and `service`, the last two of which block-kit allows only for a block whose manifest lists `log-values` under `spec.lifecycle.operations`. It also applies two more, `namespace` and `pod`. A block declares those two in its manifest, under `spec.lifecycle.logFilters`, which tells a person what they can narrow by. The reader also applies them for a block that declares none. Either way both values are checked before the store is read. It refuses any other filter a request carries, and names it. It shows each system namespace, one the kit installs its components in, and `SystemNamespaces` is the full list. Among them are `harbor`, the egress guard's `mitstack-egress` and `mitstack-steady`, which holds the pods that keep the smallest number of Cloud servers running. A system namespace the cluster does not have answers no line. The reader shows an app's namespace only to the org that owns the app, as the block's records say, so a second org's namespace answers no line. A block feeds those records by setting the reader's `HostedApps` to `ReportedHostedApps` with block-kit's `observe.NodeReportsClient`. That source reads the cluster's newest node report through the request's events callback and lists each namespace the report labels `mitstack.dev/subscription`, such as the `app-` namespace of an app slice, as the requesting org's, since mitstack binds a cluster only to its own org's apps. A cluster that sent no report shows the system namespaces alone, and a report the source cannot read fails the read with an error that carries no token. It enters `contains` only as a quoted text match, verifies the store's certificate, follows no redirect, and keeps the token out of every line and error | `Main`, `ReadSettings`, `NewServer`, `HetznerToken`, `AppName`, `ControlPlaneSize`, `ControlPlaneSizes`, `DefaultControlPlaneSize`, `ParamControlPlaneSize`, `RefuseUndeclaredSize`, `RefuseUnreleasedTools`, `RequestSecrets`, `Unknown`, `RefusalDetail`, `ObserverFunc`, `NewestReport`, `NewestReportNodes`, `ReportedNode`, `LogsReader`, `HostedApp`, `ReportedHostedApps`, `LogStoreRequirement`, `SystemNamespaces`, `DefaultLogsQueryTimeout` |
| `operator/clusterrepo` | Handles the private repository the cluster's Argo CD syncs from, named for the app as `<app>-cluster`. It dials GitHub, taking the API host the request names only when block-kit's `ghapi.Base` allows it: `api.github.com`, or a public host the operator's own environment lists in `MITSTACK_GITHUB_API_HOSTS`. It refuses a request it cannot act on before any call, a request that names no app among them. It reads whether the repository carries the subscription's mark, creates, marks and seeds it, and deletes a `.snyk` file it finds there. The create names the subscription in the repository's description, so a repository whose create stopped before the mark is still known as the subscription's, while GitHub's own first commit is its only one, and the next `Access.Ensure` marks and seeds it. A repository without the mark and without that proof stays unchanged. A person can rename such an unmarked repository of the subscription. While it holds no work of theirs, `Access.RefuseUnmarked` asks for the old name back or a delete. Once it does, its old name counts as free, and the next create takes it. `Access.DeleteOwn` deletes the subscription's repository, one whose create stopped before the mark included, and keeps any other. The package also observes the repository and its seed | `Dial`, `DialApp`, `NewClient`, `For`, `Mark`, `CarriesMark`, `Access.Read`, `Access.Ensure`, `Access.RefuseUnmarked`, `Access.DeleteOwn`, `Access.Delete`, `Observe`, `RepositoryObserver`, `SeedObserver` |

The view below shows the operator module's two packages and what each Talos
operator calls in them, in the form of a C4 Component view, the model's zoom
on the parts inside one service.

```mermaid
C4Component
    title The operator module and the Talos operators that call it
    Container(hcloud, "hcloud-talos-cluster", "Go operator", "Its id, manifest, Hetzner Cloud control plane and wiring")
    Container(hrobot, "hcloud-hrobot-talos-cluster", "Go operator", "Its id, manifest and wiring")
    Container_Boundary(module, "talos-cluster-kit/operator") {
        Component(op, "operator", "Go package", "Start-up, request reads, request secrets, newest node report")
        Component(repo, "operator/clusterrepo", "Go package", "Dials, marks, seeds, observes and deletes the cluster repository")
    }
    System_Ext(platform, "mitstack", "Signs each request and serves the node reports")
    System_Ext(github, "GitHub", "Holds the cluster repository")
    Rel(hcloud, op, "Starts through and reads requests and node reports with")
    Rel(hrobot, op, "Starts through and reads requests and node reports with")
    Rel(hcloud, repo, "Keeps its cluster repository with")
    Rel(hrobot, repo, "Keeps its cluster repository with")
    Rel(op, platform, "Serves the lifecycle handler mitstack calls")
    Rel(repo, github, "Calls the REST API of")
```

For example, an operator judges whether its cluster reports every node Ready
since its newest node server was created. Here `reports` holds the node reports
mitstack returned for the subscription, and `lastCreated` is the time Hetzner
created the newest of the cluster's node servers:

```go
nodes, err := operator.NewestReportNodes(reports, lastCreated)
// nodes is nil when no report came after lastCreated, and empty when the newest names no node.
```

A repository carries the subscription's mark when it holds two topics. One is
`mitstack-` followed by the block's id. The other is `mitstack-` followed by
the subscription id in lowercase, with each underscore a hyphen. For example,
subscription `sub_Ab12` of hcloud-talos-cluster marks `acme/shop-cluster` with
`mitstack-hcloud-talos-cluster` and `mitstack-sub-ab12`. The first seed writes
`cluster/README.md` and `repository-credentials/README.md`, which open the two
directories the cluster's Argo CD Applications sync. `Access.Ensure` also
deletes a `.snyk` file at the repository's root and leaves every other file as
it is. A `.snyk` file is a Snyk scanner policy, and no tool the kit runs reads
one, so a repository keeps none.

Each operator keeps its own routes, the paths its web service answers on:
`/hook` for mitstack's requests, `/logs` and the health check. blockverify,
block-kit's checker of a block's contract, requires the test that no token
reaches `/logs` only of a module whose own source names `"/logs"`, so the
routes stay with the operator. An operator's `main` is then one call:

```go
func main() { operator.Main(handlerConfig, routes) }
```

`handlerConfig` builds the operator's lifecycle handler configuration, its
resource, manifest and observers, from the signing-key address and the log
buffer `Main` hands it. `routes` mounts the handler on `/hook` and `/logs`
beside the health check.

The module's tests run from its own directory, since the root's `./...` does
not reach a nested module:

```bash
go -C operator vet ./...
go -C operator test -race ./...
```

## The robot cluster module, for a cluster with a Robot worker

hcloud-hrobot-talos-cluster builds a Talos cluster whose control plane runs on
three Hetzner Cloud servers, and whose apps run on one Robot server, a
dedicated machine rented from Hetzner, and on a pool of Cloud servers. The robot
cluster module under `operator/robotcluster` holds everything that operator
does to such a cluster. The operator keeps only its id, its manifest and the
wiring that hands its clients to the module. This section is for an engineer
who changes how such a cluster is built, read, upgraded or torn down.

The module is a Go module of its own, nested in the operator module. It builds
the cluster from the kit's packages, so it requires a release of the kit, and a
kit release fixes the Talos components a cluster runs. The operator module
requires no kit release, so hcloud-talos-cluster can take it without moving its
components. A block that requires the robot cluster module takes the kit
release named in `operator/robotcluster/go.mod`, unless it requires a newer
one itself.

An operator builds one `Cluster` with `robotcluster.New`, handing it a
`Config`. `Config` names the block's id, which labels every Cloud resource,
and the boundary that separates the parts of a Cloud server's start-up data.
`robotcluster.New` panics on a `Config` that leaves either out. The cluster
reads and writes a Robot server on its own, as
[How the kit installs a Robot worker](#how-the-kit-installs-a-robot-worker)
describes. Every other field is a
client the cluster calls, such as the clock or the Hetzner Cloud API. A field
left empty is the client a released operator uses, and a test fills it with a
fake.

`Config.CloudAPI` left empty is `CloudAPIAt` at `controlplane.Endpoint`,
Hetzner's Cloud API. It hands the control plane block-kit's HTTP client and
poll schedule, the growing wait between two questions about whether a Hetzner
action has finished, as
[How a block drives the Cloud control plane](#how-a-block-drives-the-cloud-control-plane)
asks of a block. Once Hetzner refuses a call for its rate limit, that client
sends no other call with the same Hetzner token until its hold ends. A hold
lasts one minute after a first refusal and doubles with each refusal in a row,
up to an hour. When the reset time Hetzner names comes sooner, the hold ends at
the reset instead. Each call the client holds back returns block-kit's
`handler.Waiting`, the error that asks the platform to call again at a given
time, which names the hold's end in UTC. So a validate reads each resource as
unknown and a subscribe waits, and neither fails. A test that needs the
rate-limit hold sets `Config.CloudAPI` to `CloudAPIAt(fake.Serve(t), cfg.Block)`,
where `fake` is the test's `cloudtest.Fake`, so the cluster's Cloud calls reach
that fake over HTTP through block-kit's client.

GitHub allows 80 requests a minute that create content. A commit to the cluster
repository spends one on each file it adds or changes and two more on the commit
itself. The first component set the operator commits for a cluster that hosts
the platform holds more than 80 files, so block-kit's GitHub client sends the
rest a minute after the first. When that minute ends after the subscribe's own
deadline, the subscribe answers pending and names the time to call again. The
next subscribe to the same operator process sends only the files still missing.
The main branch moves once every file of the commit is sent, so Argo CD never
reads half of one.
`ghapi.ContentPace` in block-kit counts the requests, and `rollOut` in
`operator/robotcluster/rollout.go` makes the commit.

`Config.DeclaredSize` is the one control-plane size the block's manifest lists
servers for. The platform keeps a subscribe pending until every server the
manifest lists reads present, so the module refuses any other size before it
changes anything, through `operator.RefuseUndeclaredSize`. hcloud-hrobot-talos-cluster
sets 3, since its manifest lists a gateway and a node in each of three
locations. Zero takes 1 or 3, for a block whose manifest leaves the size to the
request. The request's own size, `params.controlPlaneSize`, sets the plane's
`Size`, as [How many control-plane nodes a plane runs](#how-many-control-plane-nodes-a-plane-runs)
describes.

`Config.ClusterType` is the resource name and type the block's manifest
declares the cluster under, and the one the block provides. The subscribe
reports the cluster under it, and `Observers` reads the cluster there. Left
empty, it is `hetzner.kubernetes-cluster`, which hcloud-hrobot-talos-cluster
provides. hcloud-talos-runner-cluster sets `github.runner-cluster`, so an app's
runner block binds only to a runner cluster.

`Config.Runners` names the GitHub runner services a request's cluster runs, as
[the runner services page](docs/runner-services.md#how-an-operator-switches-the-services-on)
describes. Left nil, the cluster runs none. `Cluster.PlaneFor` returns the
request's plane with those services, or the error `Config.Runners` returned.

Every plane `Cluster.NewPlane` builds wraps its API with
`controlplane.ReadOncePerRequest`, so one call from mitstack lists each kind of
Cloud resource once, as
[How a request reads the Cloud once](#how-a-request-reads-the-cloud-once)
describes. The module keeps the call's `RequestReads` in block-kit's `reqcache`
package, the store the block's handler opens for each call it serves, and a
context without that store lists on every `Plane.Read`. The `Cluster` type
keeps a `controlplane.CheckReads`, and each plane takes its `RequestReads` from
it, keyed by the plane's own subscription and the check id the request
carries. So the validate requests of one health check list each kind once
between them, and a background job's
write through the plane ends the check, as
[How a health check reads the Cloud once](#how-a-health-check-reads-the-cloud-once)
describes.

One call also renders the cluster's release once, the component set it
commits to the cluster repository. A subscribe judges the release when it
carries it and again when it reads the cluster back, and a validate judges it
for the read-back and for the step left. The same `reqcache` store holds each
release the call rendered, under a hash of everything in the plane and the
state it rendered from, its repository and whether the cluster hosts the
platform. A second read of the same inputs takes the held release and its
rendering, the blob hash of each file it writes, which the call also computes
once. Any change of those inputs within the call renders again, as does every
new call. The hash leaves out the plane's Cloud API and every function it
holds, since `Plane.Release` calls none of them, and two reads of one call can
hand it different functions.

A validate is the request in which mitstack asks the block what it would do,
and what stops it, before anything is written. It first runs
`Cluster.PlanReplacements`, which names the nodes and Cloud workers an upgrade
would replace, and then reads each resource. The plan reads the cluster's
network because the network's `mitstack.dev/control-plane-size` label records
the control-plane size the cluster was subscribed with, and the plan refuses
any other size, as the upgrade itself would. It takes that network, and the
nodes and Cloud workers it names, from `Plane.Read`, so the plan shares the
five lists the validate makes.

The next paragraphs say what a validate shows before an Update, the upgrade a
person starts to move the cluster to a new release of this kit, as
[How an Update reaches each node's configuration](#how-an-update-reaches-each-nodes-configuration)
describes.

The plan also names each
[gateway](#how-the-gateways-are-kept), the Cloud server through which a
location's nodes pull their images, that the upgrade replaces without being
asked. A gateway mirrors the container images the cluster runs. The release
pins that list of images, each at a fixed version, and a gateway is built
from it and never changes after its first boot. A release with another list
therefore replaces it, as
[the section on the gateways](#how-the-gateways-are-kept) describes. The plan
names each gateway built from an earlier list by its resource name, which ends
in the Hetzner location it stands in, such as `gateway-fsn1` for Falkenstein.
It compares the gateways the same way the upgrade does, so both name the same
gateways. After an upgrade that stopped part way, the plan names only the
gateways still built from the earlier list.

On a cluster that runs CI jobs, the list holds the runner images only while a
worker has room for a job. The plan therefore reads that room as the upgrade
does. It takes it from the server types Hetzner offers and the newest
[node report](#what-the-node-report-carries), which is what the cluster sends
mitstack about each node and the images it runs.

The plan gives some of the upgrade's refusals, so a clean plan does not
promise that the upgrade starts. A Cloud pool whose inputs break a rule, such
as a maximum below its minimum, gets `invalid-param`. On a cluster with a
dedicated server the plan checks the pool only when the cluster runs CI jobs
and has a gateway to judge; otherwise the upgrade alone refuses it. The upgrade
alone also answers `runner-room-misfit`, for a pool whose server types cannot
hold the jobs it has to run. A cluster built before
each location had its own gateway gets `gateway-predates-zones`. A
cluster gets `gateway-images-unread` while its newest node report lists no
image. A new gateway must also mirror the images the nodes already run, which
it reads from that report, so the upgrade replaces no gateway until a report
lists them. A failed read answers an error, never an empty plan.

The validate also names how the Update rolls the release's machine
configuration out to the nodes. That roll is the work of the rollout Job,
which [the section on the rollout Job](#how-the-rollout-job-gives-each-node-the-release)
describes. The validate's reading of the cluster resource, the same result an
observe returns, carries it as a plan finding, a line of the plan that changes
no resource. The finding names how many nodes change and which ones, in the
Job's order: [zone](#how-each-node-is-labelled-with-its-zone) by zone, each
zone's control-plane nodes first, one node at a time. It also names each node
whose Talos upgrade reboots it. A Talos upgrade writes a new operating system
image to the node's disk and boots into it, so the node restarts. A node that
already runs the pinned Talos release takes the new machine configuration
without a reboot. A release that changes no node gets no finding.

A node the request replaces boots from an image, so whether the Job rolls it
depends on the release that image was built from. A control-plane node boots
from the cluster image, which the cluster built when it was first installed
and keeps. A Cloud worker boots from the worker image, which the install also
builds, and which only an autoscaled pool builds again, after the roll. Each
replacement runs before the roll.

- When the image's release label names this release, the replaced node starts
  on the release and leaves the roll.
- When the label names an earlier release, the Job rolls the replaced node
  after it starts. The finding counts it in its zone and says that whether the
  upgrade reboots it is unknown, since the image's Talos release is not read.
- When the image carries no release label, the finding says the roll is
  unknown. An install labels the cluster image with its release, but it labels
  the worker image only with its configuration, so replacing a Cloud worker
  leaves the roll unknown.

An Update that replaces every node from images of the release gets no finding.

When the node report cannot tell which nodes are behind the release, the
finding says the roll is unknown and why. When the upgrade would refuse the
roll, as for a node on another Kubernetes or Talos minor release, the
validate fails with a blocker, a finding that stops the Update, naming the
refusal's class and detail.

When the next subscribe would be refused, the cluster's observe opens with
that refusal, as `the next subscribe refuses with` and the class and detail.
It then names any drift it also reads, such as a load balancer still targeting
the servers the refused change would move it off. The refusal comes first
because the subscribe that would clear that drift is the one refused.

The hardware read and the write of the Robot worker each run as a background
job under `controlplane.WithoutRequestReads`, so neither answers from what the
subscribe that started it kept. Neither waits on anything. The image server,
the short-lived Cloud server that builds and serves the worker's image, is
ordered by a Job in the cluster, which a subscribe commits only once it reads
the gateway in `fsn1` holding its address on the cluster's network. The write
starts on the first subscribe that reads the image server standing.

| Part | What it does | Main entry points |
|---|---|---|
| Lifecycle | Answers each call mitstack makes to the operator. `Ensure` builds or upgrades the cluster one step per call. `EnsureOwning` does the same and also returns the block's own secrets the call minted, the values mitstack keeps for the block such as the gateway CA's key. `EnsureResourcesOwning` also lists the resources the call created. `Observe` reads the whole cluster, `Observers` and `TypeObservers` read one resource by its name or by its type, and `Delete` tears the cluster down | `New`, `Config`, `Cluster.Ensure`, `Cluster.EnsureOwning`, `Cluster.EnsureResourcesOwning`, `Cluster.Observe`, `Cluster.Observers`, `Cluster.TypeObservers`, `Cluster.Delete` |
| Control plane and gateways | Builds the one or three Cloud nodes the request's size names and the gateways in front of them through the kit's `controlplane` package, on block-kit's Cloud client and poll schedule, and reads each gateway's newest report. A gateway is the Cloud server in each node's location that the nodes route out through and pull their images from | `CloudAPIAt`, `Cluster.NewPlane`, `Cluster.PlaneFor`, `Cluster.WithGateways`, `GatewayReports`, `NewGatewayReports`, `GuardRemoval` |
| Robot worker | Refuses a Robot server that is missing, cancelled, outside the cluster's locations or named for another subscription, before anything is written. It then joins the server to the cluster's network over a vSwitch, Hetzner's private link between Robot and Cloud servers, sets its firewall, and runs each read and write of the server on a helper Cloud server | `RobotName`, `Worker`, `WorkerFirewall`, `WorkerFirewallFor`, `HoldsWorkerRules`, `WaitOutRobotLimit`, `HelperSelector`, `PlatformMailboxes` |
| Cloud pool and node replace | Scales the pool of Cloud workers through the kit's `pools` package, and names the control-plane nodes and Cloud workers an upgrade's request asks to replace that the cluster runs. That dry run also refuses a control-plane size other than the one the running cluster was subscribed with, as the upgrade itself would. Before it scales, it relabels each member `pools.Reclassify` names, so the pool again holds its minimum of steady members, and the labeller carries the change to the nodes at the next release. It names in the cluster's health a hold for pods only a steady member takes, and a failed labeller run other than one waiting for a node to join | `MemberName`, `Located`, `Cluster.PlanReplacements`, `CauseHeldForSteady`, `CauseLabellerFailed` |
| Rollout | Writes a release's components to the cluster repository and reads them back from the cluster's node report. It then gives each node the release's machine configuration, as [How an Update reaches each node's configuration](#how-an-update-reaches-each-nodes-configuration) explains. It keeps the blob SHA of each file a release renders, the hash Git names a file's content by, so each release is rendered once. `Rendering.Blobs` gives those hashes | `ReleaseFor`, `Cluster.RenderingOf`, `Rendering.Blobs` |
| Hosting | For the cluster that hosts mitstack itself, commits the keys that recover the cluster's OpenBao store and its sealed secrets to its repository. Each is encrypted with OpenPGP to the owner's public key, so only the owner's private key opens it. It also creates the two deploy keys that repository is read and written with | `HostsPlatform`, `EncryptTo`, `DeployKey` |

The view below shows the module's parts and the kit packages and outside
systems they call, in the form of a C4 Component view.

```mermaid
C4Component
    title The robot cluster module and what it calls
    Container(hrobot, "hcloud-hrobot-talos-cluster", "Go operator", "Its id, manifest, worker install and wiring")
    Container_Boundary(module, "talos-cluster-kit/operator/robotcluster") {
        Component(life, "Lifecycle", "Go", "Ensure, Observe and Delete for each subscription")
        Component(plane, "Control plane and gateways", "Go", "Cloud nodes, gateways and their reports")
        Component(worker, "Robot worker", "Go", "Admits, vSwitch, firewall and install job")
        Component(pool, "Cloud pool and node replace", "Go", "Scales the pool and names what an upgrade replaces")
        Component(roll, "Rollout", "Go", "Writes and reads back a release's components")
        Component(host, "Hosting", "Go", "Recovery keys and deploy keys of the cluster that hosts mitstack")
    }
    Container(kit, "talos-cluster-kit", "Go module", "controlplane, pools, rollout and the operator module")
    System_Ext(hetzner, "Hetzner", "Cloud API and Robot API")
    System_Ext(platform, "mitstack", "Calls the operator and serves the node reports")
    System_Ext(github, "GitHub", "Holds the cluster repository")
    Rel(hrobot, life, "Hands its clients to and serves")
    Rel(life, plane, "Builds and reads the control plane with")
    Rel(life, worker, "Installs and reads the worker with")
    Rel(life, pool, "Scales and replaces with")
    Rel(life, roll, "Rolls a release out with")
    Rel(plane, kit, "Calls controlplane in")
    Rel(pool, kit, "Calls pools in")
    Rel(plane, hetzner, "Creates Cloud servers through")
    Rel(worker, hetzner, "Reads and changes the Robot server through")
    Rel(roll, github, "Writes the release to")
    Rel(life, host, "Seals and keys a hosting cluster with")
    Rel(host, github, "Commits the sealed keys and adds deploy keys to")
    Rel(life, platform, "Reads the node reports from")
```

For example, hcloud-hrobot-talos-cluster builds its cluster once, at start-up,
and serves its calls from it:

```go
var cluster = robotcluster.New(robotcluster.Config{
    Block:        "hcloud-hrobot-talos-cluster",
    Boundary:     "mitstack-hcloud-hrobot-talos-cluster",
    DeclaredSize: 3, // the manifest lists a node and a gateway in each of three locations
})
```

The module's tests run from its own directory, since the operator module's
`./...` does not reach a module nested in it:

```bash
go -C operator/robotcluster vet ./...
go -C operator/robotcluster test -race ./...
```

The robot cluster module's `go.mod` replaces two of the modules it requires
with directories of the same checkout. The kit,
`github.com/mitstack-eu/talos-cluster-kit`, comes from the repository root, two
levels above `operator/robotcluster`. The operator module,
`github.com/mitstack-eu/talos-cluster-kit/operator`, comes from `operator`, one
level above it. The robot cluster module's tests therefore build against the
kit and operator code of their own commit. A block builds the same combination
when it requires the kit, the operator module and the robot cluster module at
one release. Go applies a `replace` only in the module it builds, so a block
that requires the robot cluster module ignores those lines.

An operator's tests settle its cluster on the same fakes the module's own tests
use, so neither keeps a copy of them. The package
`operator/robotcluster/robotclustertest` builds a cluster against fakes of
Hetzner Cloud and Robot, GitHub, Argo CD and the node reports, and moves its
clock a minute per subscribe until the cluster reads present.
`robotclustertest.WithOperator` builds that cluster from the operator's own
`Config`, with each client replaced by its fake:

```go
e := robotclustertest.New(t, "sub_0c10d0a1b2c3", robotclustertest.WithOperator(clusterConfig()))
obs, err := e.Settle()
```

The harness's clock is `e.Now`. Its GitHub client counts requests a minute on
that clock and never sleeps. A call's deadline runs on the real clock, so a test
sets `e.Now` ahead of the real time to see a subscribe answer pending at
GitHub's limit.

The harness also serves the platform's mailbox routes for the subscription, at
`e.Mail`. Each clock step plays every helper that stands: it reads the step
the helper's user data runs and deposits what `rescue.sh` would print in the
helper's mailbox. A test sets `e.HelperSilent` to have a helper deposit
nothing, as one that died before its step ended does.

`robotclustertest.CaptureSteps` collects the lines the operator logs, by
replacing the log that every test of the process writes to. A test that calls
it therefore runs without `t.Parallel()`.

`kittest.AssertBlock` is block-kit's check that a block builds, reads and
deletes each resource its manifest declares. `Env.Block` wraps the operator's
handler config, the `handler.Config` holding its Resource, manifest and
observers, for that check. The operator's `TestDeclaredResources` therefore
needs no fake provider of its own.

Each subscribe in `kittest.AssertBlock`, the platform's call to build or
upgrade the cluster, runs in rounds on the fakes until the cluster reads
present, every resource its manifest declares built. A round stands for one
call the platform makes, a minute after the last. It sends the subscribe's
request and then reads the cluster back with that same request. The read therefore carries the request's bindings,
which are the outputs of the resources the block requires. It also carries the
own secrets, the values the operator kept from its earlier answers. Each
observer, the code that reads one declared resource, reads with those own
secrets too, as the platform sends them.

`kittest` binds each requirement the manifest declares to the outputs a test
puts in the block's `Requirements`. The map is keyed first by the
requirement's reference and then by the type that meets it, and a Cockpit's
requirement and type share the name `scaleway.cockpit`. A test of a cluster
bound to a Scaleway Cockpit, the store the cluster's telemetry goes to, sets
the Cockpit's outputs there. Here `handlerConfig` is the operator test's own
helper that builds its handler config:

```go
b := e.Block(handlerConfig("https://api.mitstack.test/.well-known/jwks.json", nil))
b.Requirements = map[string]map[string]map[string]string{
	"scaleway.cockpit": {"scaleway.cockpit": {
		"otlpLogsEndpoint": "https://0f1e2d3c.logs.cockpit.fr-par.scw.cloud/otlp/v1/logs",
		"otlpTokenHeader":  "X-TOKEN",
	}},
}
kittest.AssertBlock(t, b)
```

The rounds of one settling subscribe read with
`controlplane.WithoutRequestReads`. Each round stands in for a call the
platform makes afresh, and the fakes move between rounds without a write that
would drop what the call kept.

The harness also sends the cluster's node reports, the reports
[What the node report carries](#what-the-node-report-carries) describes. In
them each node names this kit release as the source of its machine
configuration, the Talos and Kubernetes releases the kit pins, and the zone of
the server it runs on. A test can give a node an earlier release instead, by its
tools image digest in `Env.Earlier`, or an earlier Talos in `Env.EarlierTalos`.
The node keeps both until the fake Argo CD applies its zone's rollout Job.
`Env.Kubelets` gives a node's kubelet another Kubernetes release, which no Job
changes. `Env.EtcdDown` names the node whose etcd
member the later reports read unhealthy. `Env.Report` builds the next report
and `Env.SendReport` sends it, so a test can change a report before it is sent.
In this example the first control-plane node runs an earlier release, whose
digest stands in for any other than this kit's:

```go
node := e.ByRole(controlplane.RoleNode)[0].Name
e.Earlier = map[string]string{node: "sha256:5f0c…"}
e.ReportNodes()
obs := e.Observe() // obs.State is Unknown, and obs.StatusDetail names the node as behind the release
```

### How an Update reaches each node's configuration

An Update is the subscribe that moves a running cluster onto a newer release
of its block, which can carry a newer kit release. A subscribe is the call
mitstack sends the operator to build or change the cluster, which `Ensure`
answers one step at a time. A Talos node never takes a new machine
configuration or a new Talos release on its own, so an Update ends with
[the rollout Job](#how-the-rollout-job-gives-each-node-the-release) of each
zone in turn, held in the cluster repository as the rollout file at
`noderollout.Path`.

The module commits that file to the repository's `main` branch, the branch
the cluster's Argo CD applies, only once the rest of the Update has landed:

1. `main` holds each file of the release's component set as the release
   states it, as
   [How a running cluster takes a release's components](#how-a-running-cluster-takes-a-releases-components)
   describes.
2. The Robot worker is written.
3. No Cloud worker is being replaced, apart from one whose successor reads
   Ready.
4. The control plane names no problem, apart from a node's replacement whose
   successor serves.

The Job changes one node at a time, so it starts only once a replaced node's
successor serves. The module sets `Plane.RollsOutMachineConfig`, so such a
replacement ends only once every node runs the release.

The module reads which nodes are behind from the newest node report, and only
from a report it can trust:

1. The report was made after the cluster's newest server was created. That is
   the last server an Update or a replacement builds, and an older report
   misses any node created after it.
2. The report names every node the cluster runs, the Robot worker included,
   and reads each one Ready, with its zone, its Talos release and its kubelet's
   Kubernetes release.

While either is untrue, `Observe` reads the cluster Unknown, the state that
says the module cannot tell whether the cluster is as asked. Its status names
what is missing, and `main` keeps whatever rollout file it holds. A node is
behind while it names an earlier release or runs an earlier Talos. A
control-plane node is also behind while the report reads every kubelet verified
and the node lacks the annotation `mitstack.dev/verifies-kubelets`, as
[How each API server verifies the kubelets](#how-each-api-server-verifies-the-kubelets)
describes. When any
node's kubelet runs another Kubernetes minor release than the kit pins, the
subscribe refuses with `kubernetes-minor-jump` before it commits a Job. With a
report the module trusts, each subscribe makes at most one commit to the
cluster repository:

1. While a node of the first zone with a node behind is behind, the commit
   adds that zone's rollout file and takes out any earlier release's file.
2. While a node of the zone is behind and the report reads the zone's Job
   completed, the commit takes the rollout file out, and the next commit adds
   it again. The Job lists its zone's nodes once, as it starts, and Argo CD
   runs a Job only as it creates it, so a node that joined after the Job ran,
   such as a replaced node's successor or a worker the pool grew, is reached
   only by a new Job. The Job fails on a node it lists that does not come to
   run the release, so a completed Job leaves behind only a node it did not
   list, or one a report read before the Job reached it. Each new Job lists
   every node of its zone present as it starts, and leaves a node already on
   the release as it is.
3. Once every node of the zone runs the release, the module reads the gate
   after the zone. While the gate fails, no commit is made, and the status
   names the zone and the failed check. Once it passes, the commit takes the
   zone's file out and adds the next zone's, or adds none when no zone has a
   node behind.

The cluster reads present only once every node runs the release's
configuration and the pinned Talos, and the status then says so.

The etcd guard refuses the Job while the newest report reads an etcd member
unhealthy. The subscribe then refuses with the guard's class
`redundancy-below-minimum`, naming the member, as
[How a control-plane node is replaced](#how-a-control-plane-node-is-replaced)
describes for the same guard. The cluster reads Unknown with the same refusal
in its status.

A control plane of one node takes the release through the same Job. Its one
etcd member must read healthy in a report made since the Update began, and
the subscribe refuses with the same class while it does not. The plane has no
other etcd member to serve while the Job changes that node.

### A cluster with no dedicated server

An operator can let a cluster start on Hetzner Cloud servers alone, and take
its dedicated server later, by setting `Config.DedicatedServerOptional`. The
setting is off by default, so an operator that leaves it out, as
hcloud-hrobot-talos-cluster does, refuses a request whose `robotServerNumber`
is empty, as it always has.

With the setting on, an empty `robotServerNumber` means the cluster has no
dedicated server. A request that names a number still builds the Robot worker
as before. A cluster with no dedicated server:

- needs no Robot login on the Hetzner connection, and makes no Robot call to
  adopt, install, read or release a server;
- still builds the worker image at install, since its Cloud workers boot from
  it;
- creates its Cloud pool's workers as soon as the control plane is up, and its
  ingress load balancer targets those workers, through the plane's
  `IngressTargetsCloudPool`;
- reads its dedicated server, vSwitch and Robot firewall as absent;
- deletes only its Cloud resources and its repository when it is removed.

Its apps run on the Cloud pool alone, so such a request must set
`cloudPoolMin` to 1 or more. The module refuses a lower minimum with
`invalid-param` before it changes anything, and the dry run of an upgrade
refuses it too.

A cluster whose worker was written onto a dedicated server keeps that server.
A later request that leaves `robotServerNumber` empty is refused with
`dedicated-server-removed`. If such a request removes the cluster, the module
deletes its Cloud resources, keeps the server and its vSwitch, and then
refuses with `robot-left-in-place`. A later removal that sets
`robotServerNumber` again releases the server.

A server whose install failed can still leave a running cluster.
[How a failed install is tried again or given up](#how-a-failed-install-is-tried-again-or-given-up)
describes how.

### Which dedicated servers a Robot login may reach

A Robot login is the webservice user and password of Hetzner Robot, the
console for Hetzner's dedicated servers. One login reaches every dedicated
server of its Hetzner account, including servers that belong to something
else. The person who owns the Hetzner connection in mitstack can therefore
enter `robot_servers` beside the login: the numbers of the servers this
cluster may use, comma-separated, such as `2345678,2345679`. The platform
hands the list to the block as plain connection config, and this module trims
any spaces around each number.

When the list is given, this module refuses a request whose
`robotServerNumber` the list does not name, with `robot-server-not-listed`.
It refuses before it builds a Robot client. So a subscribe, an observe and an
unsubscribe of such a request each make no Robot call. An unsubscribe
deletes the cluster's Cloud resources and then refuses with
`robot-left-in-place`, which means the dedicated server is left exactly as it
is. Giving up a server whose install failed follows the same rule, and its
refusal names the number to enter in `robot_servers`.

A block's operator, the program built on this module, may set
`Config.RobotServerListRequired` in Go. A request whose connection then lists
no server fails with `missing-robot-server-list`. The setting is off by
default, and an operator that leaves it off lets the login reach any server
of the account when the list is absent.

### How the kit installs a Robot worker

The operator never connects to the dedicated server itself. Each read and each
write runs on a helper, a short-lived Cloud server in the customer's own
project. The helper reaches the server's rescue system over SSH and posts what
the step printed to a one-time mailbox on the platform. The operator's next
call takes that answer and deletes the helper. block-kit's `robot.Helper`
runs those steps, and `operator/robotcluster/robotworker` holds the script the
helper runs and the arguments it takes.

The helper reaches as little as it can:

| What | How it is held |
|---|---|
| The helper's firewall | It admits no inbound packet. Outbound, it admits TCP to the server's public address on port 22 and to the mailbox's address on its port, and nothing else |
| The server's Robot firewall | While the step runs, it admits SSH from the helper's public address alone, as one `/32` rule |
| The rescue login | A key made for this step alone, which Robot deletes once the step ends |
| The mailbox | It takes one deposit of at most 4 KiB, under a token that opens that mailbox alone, and expires 15 minutes after it opens |
| The helper's labels | `mitstack.dev/helper-of` names the subscription, and the helper carries no subscription label, so the cluster never counts it among its servers |

When the step ends, fails or is given up, the operator deletes the helper and
its firewall, closes the mailbox, turns off the rescue boot and deletes the
rescue key. On a subscribe it then writes the server's worker firewall back.
On an unsubscribe it leaves the firewall to the release that follows, which
writes the released server's own. A step that fails partway through cleans up
the same way before the call returns. A helper of the
subscription that a lost call left standing is deleted before the next helper
starts, and on unsubscribe.

The install runs in four steps. Each starts on a subscribe that reads the step
before it done, and none waits on a timer:

1. The read boots the server into Hetzner's rescue system, a small Linux that
   Robot starts over the network. Its helper reads the firmware, the public
   card's MAC and the disks, and leaves every disk as it was. A server that
   did not boot its rescue system by UEFI fails the install, and the operator's
   log says why. The cluster network's labels record the card, the vSwitch's
   VLAN and the server's location, none of them secret.
2. The subscribe couples the vSwitch's subnet to the cluster's network. The
   vSwitch is the private Hetzner switch that joins a dedicated server to the
   cluster's Cloud network. The subscribe that began the read created it, when
   Robot held none with the cluster's name. Two instances of the operator that
   take the first subscribe at once may therefore each create one of that name.
   The cluster then uses the oldest, and a later subscribe cancels the other.
   While the other holds a server, a subnet or a Cloud network, that subscribe
   cancels nothing and refuses with class `ambiguous-vswitch`. The refusal says
   what to change by hand in Robot or in Hetzner Cloud.
3. Once the gateway in `fsn1` holds its address on the cluster's network,
   the subscribe commits a Job to the cluster repository. The gateway comes
   first because the image server joins the same network and would otherwise
   take the gateway's address. Inside the cluster,
   the Job renders the worker's configuration from a control-plane node's
   running one, makes a one-time TLS key and orders the image server, a
   short-lived Cloud server that builds the image and serves it over the
   vSwitch to that server alone. The cluster's keys never leave the cluster
   except inside that image.
4. The write starts on the first subscribe that reads the image server
   standing, which is a Cloud server of the subscription's image-server role
   whose labels carry the pin of the Job's key. One of that role without a pin
   is deleted first, since the Job orders none while it stands. It boots the
   rescue system again, and its helper fails the install on a card other than
   the one the image was built for. The rescue system then writes the image
   onto the disk whose serial sorts first, fetching it with
   `curl --pinnedpubkey`, so it accepts only the image server holding the
   Job's key. An image server that never answers leaves the disks as they
   were; while it is younger than an hour the write is begun again, and after
   that the install fails. The call that takes the write's answer deletes its
   helper and leaves the image server, so no call waits on Hetzner for two
   deletes. A written worker's image server goes in the call after the Job
   leaves the cluster repository. A failed write's goes in the next call, and
   the call after that refuses.

Robot has taken over two minutes to apply a vSwitch couple or a firewall write.
While it is still applying one, the subscribe answers that it is waiting and
asks the platform to call it again, so no call waits on Robot. An unsubscribe
that finds Robot still applying the server's release answers the same way.

The Job orders the image server with the Cloud API token of the request's
Hetzner connection, the same token the autoscaler uses. A cluster whose
autoscaler runs holds that token already. A cluster without one holds it,
sealed to its own Sealed Secrets controller, from the first release after the
request names the server until the write is recorded. The write is recorded as `written` in the
cluster network's labels, and the first subscribe that reads it there takes
the token, the controller and the Job out of the cluster repository. While the
worker is awaited, Argo CD, istiod and the Sealed Secrets controller run on
the control plane, since the cluster may have no other node for them yet.

A step outlives a restart of the operator, since its helper runs it and the
network's labels name the helper and its mailbox. A step whose mailbox expired
empty is lost. A lost read reads again, and three lost reads in a row fail the
install. A lost write is recorded `lost`, and the node reports received after
that decide it. A report that
lists the worker's node records the worker written, without a second write. A
written server boots its firmware and Talos for minutes before it joins, so a
report that leaves the worker out decides only once it comes 15 minutes after
the record. That report orders a new image server under a new key. Until it
comes, the install waits. A Job that fails is refused with
`worker-image-server-failed` and stays in the cluster repository, so its
failure stays readable until an Update starts the install over.

Each wait in the install's two scripts proceeds on a signal or on curl's own
retries, and none runs a `sleep` loop of its own:

| Wait | Script | What it waits on |
|---|---|---|
| The image server's address on its private network, which Hetzner hands out by DHCP | `workerimage/scripts/build-and-serve.sh` | The kernel's route events, read through `ip monitor route`, until the private interface routes to the network's router, for at most `SERVE_ADDRESS_WAIT` seconds, 120 by default |
| The registry of imager, the Talos container that builds the image, before the one `docker pull` | `workerimage/scripts/build-and-serve.sh` | curl's retries against the registry's `/v2/`, `SERVE_PULL_ATTEMPTS` of them, 30 by default, `SERVE_PULL_DELAY` seconds apart, 10 by default, since a registry sends no signal once it answers. The pull then runs once, because Docker retries each layer's download itself, five times by default |
| The image server, while it builds the image | `operator/robotcluster/robotworker/scripts/rescue.sh` | curl's retries of a `HEAD` request with the pinned key, `RESCUE_FETCH_ATTEMPTS` of them, 36 by default, `RESCUE_FETCH_DELAY` seconds apart, 10 by default. The image then streams onto the disk once, since curl's retries would append to a disk |

The rescue system clears no disk until the image server has answered with the
pinned key. An image server that never answers, or answers with another key,
leaves the disks as they were, and the install deletes the image server and
its one-time key either way.

#### How a failed install is tried again or given up

An install can fail, for example because the server never boots its rescue
system. The dedicated server then reads unhealthy, and its detail names the
server and when the install failed. A running cluster keeps its Cloud workers.
You choose what happens next with one Update of the cluster:

| What the Update sets `robotServerNumber` to | What the module does |
|---|---|
| The same number | It starts the install over from its first step |
| Empty | It gives the server up, and the cluster goes on with its Cloud workers alone |
| Another server's number | It refuses with `dedicated-server-changed` and names the server it holds. Give that one up first, then name the other |

Suppose the install of server `2345678` failed. Sending an Update with
`robotServerNumber` set to `2345678` installs it again. Only a new Update
does that. The platform's own retries of the failed Update keep the refusal
`worker-install-failed`, so a server that cannot boot is not rebooted over and
over. The network label `mitstack.dev/worker-job` records which Update asked
for the install, and the module compares it with the Update's job id.

A write that finds the server's network card is not the one its hardware read
found refuses with the class `worker-card-changed` instead. The rescue system
stops before it touches the disk, and the clean-up puts back the server's
firewall. The network label `mitstack.dev/worker-failure` holds
`card-changed`, so the platform's retries keep that class. An Update that
names the same server reads the card again before it writes.

Hetzner can refuse the helper because the customer's project holds as many
servers as its limit allows. The subscribe then refuses with the class
`server-limit-reached`, quoting Hetzner's message. The module creates the
helper before it makes the dedicated server its own, renames it or restarts
it, so that server keeps running as it stood. Delete a server in the project,
or ask Hetzner to raise the limit, then subscribe again.

The helper takes the first type that Hetzner sells in the dedicated server's
location at that moment from the kit's list of supported types, the package
variable `controlplane.ServerTypes`. That list is x86 like the helper's image
and runs in order of preference. A request's `serverType` does not change the
helper's type. When Hetzner sells none of them there, the subscribe refuses with the class
`server-unavailable`, and a later subscribe tries again.

The network records the helper's step in four labels. The labels
`mitstack.dev/worker-helper` and `mitstack.dev/worker-mailbox` name the helper
and its mailbox. A step that failed before it made either records the helper
as `0` and no mailbox, so the next call still clears the rescue boot it set
up. The label `mitstack.dev/worker-prepared` says whether the step made the
server its own, and `mitstack.dev/worker-booted` whether the server still
needs a restart back into its disk. When a clean-up fails part way, the
module records what it left in these labels, and the next call finishes the
clean-up from there. A step whose network holds the first two labels without
the last two is taken as one that made the server its own and still owes the
restart, since a restart too many costs one reboot and one too few leaves the
server in its rescue system.

Giving the server up takes out the install's Job, the image server, the load
balancer's address for the worker and the vSwitch's subnet. It then puts back
the server's firewall, boot setting and name, and cancels its vSwitch. No step
restarts the server, so one that stands in its rescue system stays there until
its next boot.

A write that failed or was lost may still have reached the disk. The module
therefore waits for a node report that comes at least 15 minutes after the
write ended. A report that lists the worker records it as written, and the
cluster keeps the server. A report that leaves it out lets the module give
the server up. An Update that starts such an install over waits for the same
report.

Two clusters cannot give a server up this way:

1. A cluster whose first subscribe never finished takes no Update, so you
   unsubscribe it. That releases the server as well.
2. A cluster whose block requires a dedicated server has no other worker to go
   on with, so it can only install the server again or be unsubscribed.

The code is `recordServerChange`, `releaseStep` and `droppedRefusal` in
`operator/robotcluster/workerrelease.go`.

#### How you prove the image server and the fetch on real Hetzner servers

The unit tests fake Hetzner, and a fake shows only what we believe Hetzner
does. This run starts the image server's half of an install on real servers in
the Hetzner scratch project, the account kept for testing apart from
mitstack's own. Hetzner offers no scratch account for Robot, so a Cloud server
stands in for the rescue system, and it writes the image to a file in place of
a disk.

The run starts three servers on one private network, laid out as an install's
network is:

1. A NAT gateway at the gateway address `controlplane/plane.go` sets. The
   network sends the internet through it, as it does through a cluster's
   gateway.
2. The image server, with no public address, from Hetzner's `docker-ce`
   image. Its cloud-config writes the same files and runs the same command as
   `workerimage` writes them, with a fixture worker configuration from
   `nodeconfig/testdata/golden/` and a fresh key. It serves one address alone,
   the stand-in's.
3. The stand-in for the rescue system. As it boots, it runs `rescue.sh`'s own
   `await_image_server` and `stream_image` against the image server, with the
   image server's key as the pin. It then serves its log, and nothing else, to
   your own public address.

The run shows the install's waits ending on real servers. The image server has
no public address, so its pull of the imager can reach the registry only once
its lease has routed it through the gateway, and it builds the image only
after that pull. The stand-in's log shows its curl retries carry it through the
build until the image server answers with the pinned key. That answer comes
only once the image is built, so it also shows that both of the image
server's waits ended. At the end, the
stand-in holds a disk image whose partitions are Talos's. The run costs a few
cents and takes about ten minutes. Its last step deletes everything it
made and lists the run's label empty.

Run each step from the kit's root, in one bash shell that has `curl`, `jq` and
`openssl`. Before step 1, export two values in that shell.
`WORKSPACE` is any mitstack workspace checkout whose `.env` holds
`HCLOUD_SCRATCH_TOKEN`, the API token of the Hetzner scratch project. The
owner creates that token in the scratch project's Hetzner console and keeps it
in the workspace's `.env`, as
[the scratch cluster's run](#how-you-prove-a-component-change-on-a-scratch-cluster)
also uses it. `loop` is the run's name, which no other scratch run is
using:

```bash
export WORKSPACE="$HOME/AppsMitstack/mitstack-workspace"
export loop=robot-image
```

1. Read the token without printing it, and read each address, path and the
   imager image from the files that set them. `hcloud` calls the Hetzner Cloud
   API with the token, and `act` waits for the Hetzner action whose JSON it
   reads to finish.

   ```bash
   loop=${loop:?name the run, such as the ticket it proves}
   . "$WORKSPACE/scripts/lib-dotenv.sh" && dotenv_load HCLOUD_SCRATCH_TOKEN > /dev/null
   auth=$(mktemp -p /dev/shm) && chmod 600 "$auth"
   printf 'header = "Authorization: Bearer %s"\n' "$HCLOUD_SCRATCH_TOKEN" > "$auth"
   hcloud() { curl -sS -K "$auth" -X "$1" -H 'Content-Type: application/json' ${3:+--data "$3"} "https://api.hetzner.cloud/v1$2"; }
   act() {
     local id s
     id=$(jq -er .action.id) || return 1
     while s=$(hcloud GET "/actions/$id" | jq -r .action.status); [ "$s" = running ]; do sleep 3; done
     [ "$s" = success ]
   }
   label=$(jq -nc --arg l "$loop" '{"mitstack.dev/loop": $l}')
   location=${location:-fsn1} type=${type:-cx23}
   imager=$(grep -o -m1 'ghcr.io/siderolabs/imager:[^"]*' image/image.go)
   network=$(sed -n 's/^\tNetworkIPRange = "\(.*\)"$/\1/p' controlplane/plane.go)
   subnet=$(sed -n 's/^\tsubnetIPRange  *= "\(.*\)"$/\1/p' controlplane/plane.go)
   gateway=$(sed -n 's/^\tGatewayAddress = "\(.*\)"$/\1/p' controlplane/plane.go)
   router=${network%.0.0/16}.0.1 standin=${subnet%.0/24}.20 logport=8080
   port=$(sed -n 's/^\tDefaultPort = \([0-9]*\)$/\1/p' serve/serve.go)
   dir=$(sed -n 's/^\tDir  *= "\(.*\)"$/\1/p' serve/serve.go)
   program=$(sed -n 's/^\tProgramPath = "\(.*\)"$/\1/p' serve/serve.go)
   script=$(sed -n 's/^\tserveScriptPath = "\(.*\)"$/\1/p' workerimage/imageserver.go)
   served=$(sed -n 's/^\tservedImage  *= "\(.*\)"$/\1/p' workerimage/imageserver.go)
   echo "imager $imager, network $network, router $router, gateway $gateway, port $port, image $served"
   ```

2. Make the image server's TLS key, then the network, its route through the
   gateway, and two firewalls. One firewall admits nothing, and the other
   admits the stand-in's log port from your own public address alone.

   ```bash
   work=$(mktemp -d -p /dev/shm)
   openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
     -subj '/CN=mitstack Robot worker image' -keyout "$work/tls.key" -out "$work/tls.crt" 2> /dev/null
   pin=sha256//$(openssl pkey -in "$work/tls.key" -pubout -outform DER | openssl dgst -sha256 -binary | base64)
   egress=$(curl -sS -4 https://api.ipify.org)
   net_id=$(hcloud POST /networks "$(jq -nc --arg n "$loop" --arg r "$network" --argjson l "$label" '{name: $n, ip_range: $r, labels: $l}')" | jq -er .network.id)
   hcloud POST "/networks/$net_id/actions/add_subnet" "$(jq -nc --arg r "$subnet" '{type: "cloud", network_zone: "eu-central", ip_range: $r}')" | act
   hcloud POST "/networks/$net_id/actions/add_route" "$(jq -nc --arg g "$gateway" '{destination: "0.0.0.0/0", gateway: $g}')" | act
   closed_id=$(hcloud POST /firewalls "$(jq -nc --arg n "$loop-closed" --argjson l "$label" '{name: $n, labels: $l}')" | jq -er .firewall.id)
   log_id=$(hcloud POST /firewalls "$(jq -nc --arg n "$loop-log" --arg ip "$egress/32" --arg p "$logport" --argjson l "$label" \
     '{name: $n, labels: $l, rules: [{direction: "in", protocol: "tcp", port: $p, source_ips: [$ip]}]}')" | jq -er .firewall.id)
   ```

3. Start the gateway, which forwards and masquerades the network's traffic. It
   is ordered stopped and joins the network at the gateway address before it
   first boots, so its first boot already has the private interface.

   ```bash
   gw_id=$(hcloud POST /servers "$(jq -nc --arg n "$loop-gateway" --arg t "$type" --arg loc "$location" --argjson l "$label" --argjson fw "$closed_id" --arg r "$network" '{
     name: $n, server_type: $t, location: $loc, image: "ubuntu-24.04", labels: $l, firewalls: [{firewall: $fw}], start_after_create: false,
     user_data: ("#cloud-config\nruncmd:\n- [sysctl, -w, net.ipv4.ip_forward=1]\n- [iptables, -t, nat, -A, POSTROUTING, -s, " + $r + ", -o, eth0, -j, MASQUERADE]\n")}')" | jq -er .server.id)
   hcloud POST "/servers/$gw_id/actions/attach_to_network" "$(jq -nc --argjson n "$net_id" --arg ip "$gateway" '{network: $n, ip: $ip}')" | act
   hcloud POST "/servers/$gw_id/actions/poweron" | act
   ```

4. Start the image server with no public address. It waits for its lease,
   pulls imager, builds the metal image, and serves it to the stand-in's
   address alone.

   ```bash
   config=$(gzip -9c nodeconfig/testdata/golden/metal-3-worker-wk-fsn1.yaml | base64 -w0)
   image_user_data=$(jq -nr --arg dir "$dir" --arg program "$program" --arg script "$script" --arg served "$served" \
     --arg imager "$imager" --arg router "$router" --arg client "$standin" --arg port "$port" --arg config "$config" \
     --rawfile crt "$work/tls.crt" --rawfile key "$work/tls.key" --rawfile py serve/scripts/serve.py \
     --rawfile sh workerimage/scripts/build-and-serve.sh '"#cloud-config\n" + ({
     write_files: [
       {path: ($dir + "/tls.crt"), permissions: "0600", content: $crt},
       {path: ($dir + "/tls.key"), permissions: "0600", content: $key},
       {path: $program, permissions: "0755", content: $py},
       {path: ($dir + "/config.yaml"), permissions: "0600", content: $config, encoding: "gz+b64"},
       {path: $script, permissions: "0755", content: $sh}],
     runcmd: [[$script, $imager, ($dir + "/config.yaml"), $router,
       "python3", "-I", $program, $client, $port, ($dir + "/tls.crt"), ($dir + "/tls.key"), $served]]
   } | tojson)')
   img_id=$(hcloud POST /servers "$(jq -nc --arg n "$loop-image" --arg t "$type" --arg loc "$location" --argjson l "$label" \
     --argjson net "$net_id" --arg u "$image_user_data" '{
     name: $n, server_type: $t, location: $loc, image: "docker-ce", labels: $l, networks: [$net],
     public_net: {enable_ipv4: false, enable_ipv6: false}, user_data: $u}')" | jq -er .server.id)
   image_ip=$(hcloud GET "/servers/$img_id" | jq -er '.server.private_net[0].ip')
   echo "image server at $image_ip, ordered $(date -u +%T)"
   ```

5. Start the stand-in, ordered stopped and joined to the network at the
   address the image server admits before it first boots. Its cloud-config
   runs the rescue script's own functions against the image server, logs each
   step, and then serves that log.

   ```bash
   url=https://$image_ip:$port/image.raw
   fetch=$(cat << EOF
   set -euo pipefail
   . <(sed '/^case /,\$d' /root/rescue.sh)
   echo "started \$(date -u +%T)"
   await_image_server $url '$pin'
   echo "answered \$(date -u +%T)"
   stream_image $url '$pin' /root/image.raw
   echo "written \$(date -u +%T), \$(stat -c %s /root/image.raw) bytes"
   sfdisk -d /root/image.raw
   EOF
   )
   standin_user_data=$(jq -nr --rawfile rescue operator/robotcluster/robotworker/scripts/rescue.sh --arg fetch "$fetch" --arg p "$logport" '"#cloud-config\n" + ({
     write_files: [{path: "/root/rescue.sh", permissions: "0755", content: $rescue}, {path: "/root/fetch.sh", permissions: "0755", content: $fetch}],
     runcmd: [["bash", "-c", ("mkdir -p /root/log; bash /root/fetch.sh > /root/log/fetch.log 2>&1; echo \"exit $?\" >> /root/log/fetch.log; exec python3 -m http.server " + $p + " --directory /root/log")]]
   } | tojson)')
   si_id=$(hcloud POST /servers "$(jq -nc --arg n "$loop-standin" --arg t "$type" --arg loc "$location" --argjson l "$label" \
     --argjson fw "$log_id" --arg u "$standin_user_data" '{
     name: $n, server_type: $t, location: $loc, image: "ubuntu-24.04", labels: $l, firewalls: [{firewall: $fw}],
     start_after_create: false, user_data: $u}')" | jq -er .server.id)
   hcloud POST "/servers/$si_id/actions/attach_to_network" "$(jq -nc --argjson n "$net_id" --arg ip "$standin" '{network: $n, ip: $ip}')" | act
   hcloud POST "/servers/$si_id/actions/poweron" | act
   standin_public=$(hcloud GET "/servers/$si_id" | jq -er .server.public_net.ipv4.ip)
   echo "stand-in at $standin, started $(date -u +%T)"
   ```

6. Read the stand-in's log once it serves it. curl's own retries wait through
   the build and the fetch, for at most twenty minutes.

   ```bash
   curl -sS --fail --retry 120 --retry-delay 10 --retry-all-errors "http://$standin_public:$logport/fetch.log"
   ```

   A passing run prints the fetch's `answered` time minutes after its
   `started` time, then `written`, the image's partition table and `exit 0`.
   The partition table names Talos's `EFI`, `BIOS`, `BOOT` and `META`
   partitions. Any other log shows where the run stopped: no `answered` line
   means the image server never served, and an exit other than 0 follows a
   `rescue:` line saying what failed.

7. Delete everything that carries the run's label, then list the label empty.
   This step is safe after any outcome, including a run stopped part way. It
   needs `hcloud` and `act`, which step 1 defines. If you lost the shell that
   ran step 1, open a new one, export the same `WORKSPACE` and `loop`, and run
   step 1 again before this step, since every resource is found by the
   run's label alone. The last line removes the key files of step 2 only when
   that shell made them.

   ```bash
   for id in $(hcloud GET "/servers?label_selector=mitstack.dev/loop==$loop" | jq -r '.servers[].id'); do
     hcloud DELETE "/servers/$id" | act
   done
   for kind in networks firewalls; do
     for id in $(hcloud GET "/$kind?label_selector=mitstack.dev/loop==$loop" | jq -r ".${kind}[].id"); do
       hcloud DELETE "/$kind/$id"
     done
   done
   for kind in servers networks firewalls; do
     echo "$kind left: $(hcloud GET "/$kind?label_selector=mitstack.dev/loop==$loop" | jq ".${kind} | length")"
   done
   if [ -n "${work:-}" ]; then rm -f "$work/tls.key" "$work/tls.crt" && rmdir "$work"; fi
   rm -f "$auth"
   ```

## How you change the module

The tests compare each rendered configuration and the gateway's cloud-config
byte for byte with the recordings in `testdata/golden/`. An edit to what a node
boots fails them until you record the new bytes on purpose, with `-update`.
[The development page](docs/development.md) lists each script, its test and
what CI runs. Run the suites from the repository root:

```bash
go vet ./...
go test -race ./...
go test ./nodeconfig/ ./gateway/ -update
```

### How you prove a component change on a scratch cluster

A change that adds or changes a component is proven on a real cluster before a
release carries it, and the pull request's `## Evidence` quotes that run. The
command `cmd/scratch-cluster` builds the cluster from a kit commit you name,
runs the component's own checks, and deletes everything it made when you ask.
A component's own checks are the Jobs it ships to test itself, such as
Harbor's hourly check that pushes and pulls a test image.

A run passes when the command exits with status 0. Quote in `## Evidence` the
commit it built, the checks' output it printed, the stand-in's call counts it
printed last, described below, and the exit status. Quote the teardown's
closing count lines too, each of which must read zero.

The cluster runs on Hetzner Cloud alone, with three control-plane nodes and a
pool of one Cloud worker, in the Hetzner scratch account kept for testing apart from
mitstack's own. It is built the way a cluster that runs mitstack's own
platform is, so the setup of OpenBao, the store that holds the cluster's
secrets, runs on it too. The kit runs such a cluster on three control-plane
nodes alone, since OpenBao's data on a single node has no tested restore.
Each control-plane node and the server that builds the cluster's image take
`cx33`, or `cpx32` of the same size while Hetzner sells no `cx33` in their
location.

The cluster's own repository is made private, in the GitHub organisation
`GITHUB_SCRATCH_OWNER` names. Three components are off unless you switch them
on: Harbor, the cluster autoscaler with `-autoscaler`, and the telemetry
Collector with `-telemetry`, whose checks
[a section of their own](#how-a-scratch-run-proves-the-clusters-telemetry)
describes. Harbor takes one of
two flags, `-harbor` for its layers in a bucket or `-harbor-on-disk` for its
layers on the cluster's disks, and the run refuses both together. With
`-harbor-slow-push 90s` beside `-harbor-on-disk`, the run also sends Harbor one
layer slowly, over at least 90 seconds. With
`-autoscaler` the worker pool keeps one worker and may grow to two, which
leaves the autoscaler room to order one server.

Give a run with either Harbor flag `-every-location` too, from its first start.
Harbor's database spreads its three instances over the locations, and the one
worker of a run without that flag can hold only one of them, so the run waits
in vain for the cluster to stand. A rerun that adds the flag can come too late.
Argo CD can by then have given up Harbor's first install, and such a cluster
needs a teardown and a fresh start.

Harbor needs a name that public DNS resolves to the cluster, because
cert-manager on the cluster gets Harbor's certificate from Let's Encrypt
through the ClusterIssuer `letsencrypt-production`, as on a production
cluster. Let's Encrypt checks the name over HTTP-01, by fetching a token from
it on port 80, which the cluster's ingress load balancer carries to traefik,
the cluster's ingress controller. The run therefore names Harbor
`harbor-<id>.<address>.sslip.io`, such as
`harbor-4711.203-0-113-10.sslip.io`. There `<id>` is that load balancer's id
at Hetzner, and `<address>` is its public IPv4 address with dashes for dots.
[sslip.io](https://github.com/cunnie/sslip.io) is a public DNS service that
answers such a name with the address it spells, and it needs no account. The
run's `-label` stays out of the name, since sslip.io answers with the first
address a name spells, and a label such as `run-10-0-0-1` reads as the address
`10.0.0.1`.

The id gives each newly built cluster a name of its own. Hetzner can give a
new cluster an address an earlier one had, and Let's Encrypt issues at most
five certificates a week for one exact name. A rerun on a standing cluster
finds the same load balancer, so Harbor keeps its name. The function that
builds the name is `harborHost`, in `cmd/scratch-cluster/cluster.go`.

The kit makes the ingress load balancer in its first steps, before any node.
The run reads its address from Hetzner before each call to the kit, and its
request switches Harbor on from the first call that finds it. Every gateway,
which mirrors Harbor's images, and every release the kit renders therefore
comes after Harbor is on. A rerun on a cluster already built
finds the address on its first call. The run prints the name once, on the line
`Harbor serves at`. Every name under sslip.io shares one weekly Let's Encrypt
limit, which Let's Encrypt has raised for the service, as the
[page of its operators](https://nip.io/) records.

When Harbor's certificate stays unissued, the run prints why while it waits.
It starts once the nodes report, while Argo CD still applies the components, and
reads each Certificate that is not ready through the cluster's API. It prints
the Certificate's conditions and failed attempts, the conditions of its newest
CertificateRequest, and the state and reason of that request's Order and of
the Order's Challenges. A line comes again only when it changes or after a read
failed, and a failed read prints a line that names it. The code is `unissuedLines` in
`cmd/scratch-cluster/certificatereadout.go`. A rate-limit refusal reads like
this, so look for one before anything else:

```text
scratch-cluster: Order harbor/harbor-ingress-1-2380561: state errored, failed at 2026-01-02T10:00:05Z: Failed to create Order: 429 urn:ietf:params:acme:error:rateLimited: too many certificates already issued
```

To look further you need `kubectl` and a connection of your own to the cluster's
API, which answers on the cluster's private network alone. Then run
`kubectl -n harbor describe certificate harbor-ingress` and
`kubectl -n harbor get orders.acme.cert-manager.io -o wide`.

With `-route-keeper` the cluster runs
[the route keeper](#how-you-switch-the-route-keeper-on), which holds the scratch
project's token on the cluster until its teardown. Unlike `-autoscaler`, it takes
a project that other runs share.

With `-every-location` the pool keeps one worker in each of the three
locations. Together with `-autoscaler` it may grow to a fourth, which leaves
the autoscaler room to order one server. Use `-every-location` for a change to
where the cluster's controllers run, since [a release spreads them](#how-the-controllers-run-one-replica-in-each-zone)
only once their workers stand in two locations or more.

With `-gateway-egress-ports` the gateways forward the TCP ports you list
beside 443, to any outside address. The run hands the list to the kit as
`robotcluster.Config.GatewayEgressPorts`, so it proves the setting a cluster
operator gives its own cluster. Without the flag the gateways forward 443
alone. To open port 80, add `-gateway-egress-ports 80` to the `go run` line
below. The flag takes several ports with commas between them, but the check
described next passes for port 80 alone. The run refuses a value that is not a
list of ports from 1 to 65535.

Once the cluster stands, the run starts one Job for each listed port. The
Job's pod fetches `http://example.com:<port>/` and prints the HTTP status it
got. Any status is a pass, since the node has no public address and its call
leaves through a gateway. The run then prints a line to quote:

```text
scratch-cluster: a pod in cert-manager reached http://example.com:80/ through a gateway and got HTTP 200
```

A call that gets no answer within 10 seconds, or is refused, fails the run,
which prints the Job's log. The Job runs in the namespace `cert-manager`,
since [the cluster's network policy](#which-flows-the-hosting-namespaces-allow)
lets those pods reach any name on port 80. The policy lets no pod there reach
`example.com` on another port, so the check passes for port 80 alone. Any
other listed port fails the run, 443 included, although the gateways forward
it.

The kit refuses to run the autoscaler while the Hetzner project holds any
server the cluster does not own, since the autoscaler's token could delete it,
as [Why the project must hold the cluster alone](#why-the-project-must-hold-the-cluster-alone)
explains. The run's own stand-in for the platform is such a server, and so is
any server another run keeps in the scratch project. A run with `-autoscaler`
in the scratch project therefore ends before the kit builds anything. It
prints the kit's refusal, which opens `refused:project-shared` and lists each
of those servers, and exits with status 1, so the run is no pass. Tear it down
as any other.

A change to a component no flag switches on is judged by Argo CD, the
tool that applies the cluster's repository to the cluster, as described below.
Such a change still reaches the cluster, because the cluster is built from the
commit you name, with every component that commit carries.

The command reads six values from the environment and refuses to start, naming
each one missing, before it makes anything. It never prints a key's value.

| Key | What it holds |
|---|---|
| `HCLOUD_SCRATCH_TOKEN` | The API token of the Hetzner scratch project |
| `GITHUB_SCRATCH_OWNER` | The GitHub organisation the cluster's private repository is made in |
| `GITHUB_SCRATCH_TOKEN` | A token with the scopes `repo`, `delete_repo` and `read:org` in that organisation, and `read:packages` and `delete:packages` in the kit's own, whose package holds the run's tools image |
| `SCW_SCRATCH_ACCESS_KEY` | The access key of the Scaleway scratch project |
| `SCW_SCRATCH_SECRET_KEY` | Its secret key |
| `MITSTACK_EGRESS_IPV4` | Your workstation's public IPv4 address, the only address the run's jump host admits SSH from |

The values live in the `.env` file at the root of your mitstack workspace
checkout. The owner issues the five keys, so ask the owner when that `.env` lacks one. Set
`MITSTACK_EGRESS_IPV4` yourself, either in `.env` or exported in your shell,
where an exported value wins over `.env`. `curl -4 https://ifconfig.me` prints
your public IPv4 address.

Before it writes anything, the command reads the organisation's repositories.
The kit names the run's repository `<label>-cluster`, where `<label>` is the
run's name you choose below. The run marks that repository as its own with two
GitHub topics, `mitstack-scratch-cluster` and `mitstack-sub-<label>`. When the
organisation already holds a repository of that name without both topics, the
command refuses, since the kit would write into it. Every other repository in
the organisation is left alone, and the teardown deletes only the repository
carrying both topics.
The token's `delete_repo` scope still reaches every repository of the
organisation, and its `delete:packages` scope every package of the kit's own.
An organisation that holds real work trusts the command's own filters alone.

The nodes run the kit's tools image, the container holding the kit's own setup
programs. The kit names that image by its digest, a hash of its exact content,
and the nodes fetch it only by that digest. A commit you name therefore needs
a tools image built from that commit. The kit's own CI builds and pushes it
with the workflow's own token, so your login needs no right to write packages.
Push your branch, then dispatch the CI workflow on it with the input
`scratch_label` set to your run's label. Its job `scratch tools image` pushes
the image to the kit's `talos-cluster-kit-tools` package under the tag
`<label>.<the commit's first 12 characters>`, and its log names the image by
its digest on the line that starts with `pushed`. Only someone with write
access to the kit can dispatch it, so a fork's pull request never pushes one.

The command takes that image as `-tools-image` and refuses any other: another
run's tag, another commit's, one named without its digest, or one outside the
kit's own `talos-cluster-kit-tools` package, since the CI pushes there and the
teardown deletes the run's version there alone. The command reads that package
from `tools.Image`, the one place the kit names its tools image, so
`GITHUB_SCRATCH_OWNER` may name any organisation. The nodes pull the image with
no login, so the command also refuses one it cannot read with none.

Work from the kit's root in a bash shell that has `go`, `git`, `gh`, `docker`
with `buildx`, `ssh` and `curl`, and that runs on a host with `/dev/shm`, where
the run keeps its Scaleway signing file. Set two shell variables first.
`WORKSPACE` is the path of your mitstack workspace checkout, whose
`scripts/lib-dotenv.sh` loads the named keys from its `.env` without printing
them. `label` names your run, in lowercase letters, digits and dashes. Every
resource the run makes carries it, so pick one no other session uses. Then
run the command on your pushed branch's head, with the component you prove
switched on, since the CI builds the tools image from the commit GitHub holds.

```bash
WORKSPACE=~/AppsMitstack/mitstack-workspace
label=harbor-proof
. "$WORKSPACE/scripts/lib-dotenv.sh"
dotenv_load HCLOUD_SCRATCH_TOKEN GITHUB_SCRATCH_OWNER GITHUB_SCRATCH_TOKEN \
  SCW_SCRATCH_ACCESS_KEY SCW_SCRATCH_SECRET_KEY MITSTACK_EGRESS_IPV4 > /dev/null
gh workflow run ci.yml --ref "$(git branch --show-current)" -f scratch_label="$label"
run=$(gh run list --workflow ci.yml --event workflow_dispatch --commit "$(git rev-parse HEAD)" --limit 1 \
  --json databaseId --jq '.[0].databaseId')
gh run watch "$run" --exit-status > /dev/null
tools_image=$(gh run view "$run" --log | sed -n 's/.*pushed \(ghcr\.io[^ ]*\)$/\1/p')
(cd cmd/scratch-cluster && go run . -label "$label" -commit "$(git rev-parse HEAD)" -tools-image "$tools_image" -harbor -every-location)
```

`gh run list` can name the run only once GitHub has queued it, a few seconds
after the dispatch, so rerun the `run=$(gh run list ...)` line when `run` is
empty. `gh run watch`
waits for the whole CI run, about 25 minutes, since GitHub serves a run's log
only once every job in it has ended. It exits non-zero when any job failed,
and then the commit is not worth a cluster until its own tests pass.

The run checks the commit out in its own copy of the kit, at
`~/.cache/scratch-cluster/<label>/kit`. A rerun with the same label on a newer
commit moves that copy and the same cluster to that commit. When the kit
already reads the cluster, whole or part built, the rerun's first call is an
upgrade, as the platform's is when a subscription's kit changes. Only an
upgrade replaces each gateway built from the earlier tools image, and the kit
carries the newer release only once every gateway serves it. The run also keeps
the cluster's keys and the admin kubeconfig in
`~/.cache/scratch-cluster/<label>/`, readable by you alone. Beside them is
`recovery-key.asc`, a PGP key the run makes. The cluster encrypts OpenBao's seal
key to it before storing that key in the cluster repository, so this file
alone can read it back.

A run ends with exit status 1 when one of its reads fails, such as a read of
the node reports that takes too long. Start it again with the same flags, and it
continues from where the cluster stands.

The cluster's API answers on its private network alone. The run therefore
makes a small jump host on that network and reaches the API over an SSH tunnel
to a free local port. The jump host's firewall admits SSH from
`MITSTACK_EGRESS_IPV4` alone, with key login alone.

The jump host and the stand-in's server, described below, take `cx23`, or
`cpx22` of the same size while Hetzner sells no `cx23` in `fsn1`, its
Falkenstein location. A rerun
reuses each of them, their firewalls and the run's SSH key only when it
carries the label `mitstack.dev/loop=<label>`. A resource of the same name
without that label stops the run, which names it, since the teardown would
leave it.

A scratch cluster makes these calls to mitstack's platform, and must make none
of them at `https://api.mitstack.dev`:

- each node's report of its own state;
- the enrolment, the cluster's first call, which hands it its tokens;
- Argo CD's webhook, which tells the platform each deployment's outcome;
- [the egress guard](#how-a-copy-reaches-the-outside-through-the-egress-guard),
  the proxy a block's copies call the outside through, and its policy writer,
  which each fetch the hosts those copies may reach;
- with `-harbor`, Harbor's key Job, which leases the storage bucket's key;
- with `-telemetry`, the telemetry lease job, which leases the token the
  cluster ships its telemetry under.

The run therefore starts a stand-in for the platform before it builds. The
stand-in is a small server named `<label>-platform`, running this same
command in its `stand-in` mode. The run hands its address to the kit as the `PlatformURL` field of
`robotcluster.Config`, in `operator/robotcluster/cluster.go`, and the cluster
makes each of these calls there. The stand-in's firewall admits SSH from
`MITSTACK_EGRESS_IPV4` alone. It admits HTTP and HTTPS from anywhere, since
Let's Encrypt checks the server on port 80 before it issues the server's
certificate. The nodes call it on port 443.

The platform knows each cluster by a subscription id. A scratch run's is
`sub_<label>`, and the repository's topic `mitstack-sub-<label>` carries the
same label. Enrolment is how a new cluster registers
that subscription with the platform and receives the tokens it calls with
afterwards.

The stand-in answers each call in the platform's place and logs each one with
its answer:

- It enrols `sub_<label>` once, handing out fresh tokens, and refuses every
  later enrolment with 409, as the platform does. It enrols no other
  subscription.
- It keeps a node report only under the report token that enrolment handed
  out, and the run reads the reports back to see the nodes Ready. It keeps the
  newest 50 on its disk, so a rerun that restarts it still reads the reports
  the cluster sent before, as it reads them from the platform. The stand-in
  accepts the first enrolment from any address, so a stranger who enrols
  before the cluster does holds the token. The cluster's own enrolment is then
  refused, and so is each report it sends.
- It takes Argo CD's webhook and keeps nothing from it.
- It leases one thing, the token the cluster ships its telemetry under. It
  refuses every other lease, so Harbor's key Job never gets the bucket's key
  on a scratch run.
- It takes the cluster's telemetry under that token and keeps counts of it, as
  [How a scratch run proves the cluster's telemetry](#how-a-scratch-run-proves-the-clusters-telemetry)
  explains.
- It serves the one-time mailboxes a Robot worker's helper posts each step's
  output to, for `sub_<label>` alone. The run opens them under a token the
  stand-in mints on its first start and keeps in its state directory, which
  the run reads over SSH into memory and hands the kit as the token of its
  events callback.
- It serves the reach set, the hosts each block's copies may reach, to the
  egress guard and its policy writer alone. It checks each caller's token
  against the key set in the newest node report, and serves that key set
  with the hosts. A fetch for the set the caller already holds waits until
  the set changes, for 50 seconds at most.
- It tells the run of each node report whose content changed, on a fetch it
  holds for 50 seconds at most.
- It streams each commit the run's kit reports to
  [the push listener](#how-argo-cd-hears-of-a-commit-at-once), as the platform
  does. It checks the listener's token against the key set in the newest node
  report, so the stream opens once a first report has arrived.

The run's `-reach-hosts <file>` names those hosts, one
`<block> <host> <port>` a line, such as `example-block api.example.com 443`.
Blank lines and lines starting with `#` are skipped, and with no file the set
holds no host. Before it makes anything, the run refuses a line naming a
wildcard such as `*.example.com`, an IP address, a host with a port attached,
port 22, or a block id the guard refuses, and says which line. The guard
takes a community id such as `example-block` and an org-owned one such as
`@example-org/example-block`, where each name holds 1 to 40 lowercase
letters, digits and dashes. The stand-in names a block's account only from
the copies the node report lists. The report finds each copy by block-kit's
copy label, whose value is the block id, and a Kubernetes label value cannot
hold `@` or `/`. So the guard lets no copy of an org-owned block reach its
hosts on a scratch run. To
change the hosts of a cluster that stands, edit the file and run the command
again under the same label. That restarts the stand-in, which then serves the
new set.

The policy writer writes the guard's network policy only when the platform's
address is a host name. The stand-in serves at its IP address, so on a scratch
run the writer writes none, and the guard's namespace lets its pods call
nothing. In the writer's place the run applies its own Cilium policy,
`scratch-guard-reaches-stand-in`, which lets the guard pods call the
stand-in's address on port 443 alone. A scratch run therefore proves the
guard's fetch, but not the policy the writer would write.

With `-reach-hosts`, once the cluster stands, the run gathers the guard's
proofs and prints each as one line. It fails naming each proof it could not
read. Four terms recur in them:

- The reach route is the stand-in's `GET /v1/reach/sub_<label>`, the call
  through which the guard and its policy writer fetch the reach set.
- The guard is an HTTP proxy on port 4750. A copy opens each outbound
  connection as a tunnel through it: it sends the guard a `CONNECT` request,
  the HTTP request that asks a proxy to open a connection to a host and port,
  carrying the copy's token. The guard refuses a tunnel with no token with
  407 and counts it under the reason `no_token`.
- The guard's own token for the reach route is minted for the audience
  `reach`. A copy's token is minted for the audience `mitstack-egress-guard`,
  the one the guard checks on a tunnel. The reach route must refuse that
  token, because a copy's token must never open a route meant only for the
  guard and its policy writer.
- The `default` service account, which every namespace holds and no guard
  pod runs as, stands in for an account the route must refuse, since no
  block copy runs on a scratch cluster.

The proofs:

1. The guard's Deployment reads every replica ready.
2. The stand-in served the reach set to the policy writer and to each guard
   pod. A guard pod names itself to the route by its pod name.
3. The reach route answers 200 to the guard's token for the audience
   `reach`. It answers 401 to the guard's token for the audience
   `mitstack-egress-guard`, and 401 to a token of the guard namespace's
   `default` account. The run never prints a token.
4. A fetch naming the set its caller holds waits the hold of 50 seconds. A
   guard pod's repeat fetch is answered 50 seconds after its last, by the
   times in the stand-in's log.
5. With `-reach-hosts-next <file>`, the run copies that file over the
   stand-in's hosts and sends the stand-in SIGHUP, the Unix signal the
   stand-in takes as the word to read its hosts file again. The stand-in
   serves the file with no restart, logs the version of the set it now
   serves, and answers every fetch waiting on the set before. A guard pod
   the stand-in fails to wake fetches again only when its own 50-second hold
   ends, which can fall anywhere in those 50 seconds. So each pod must be
   served that version within 5 seconds of the stand-in's line.
6. From inside a guard pod, the probe reads the refused-tunnel counter on
   the guard's metrics port, 4751, for every reason. Each of 25 tunnels
   asked with no token is answered 407. The probe then reads the counter
   again, and only the `no_token` count has risen, by exactly 25. Each
   count only grows while the guard pod runs, so the rise between the two
   reads counts only what the pod refused between them. The probe judges
   that rise alone, and a rerun passes on a guard pod that counted refusals
   in an earlier run. The probe runs as an ephemeral container, a
   short-lived container Kubernetes adds to a running pod, where it shares
   the pod's network. Kubernetes cannot remove one, so it stays in the pod's
   spec until the pod is replaced.
7. A Job in `mitstack-node` gets no answer from a guard pod's metrics port,
   4751. The Job runs there because that namespace, the node report's, lets
   its pods call out, so the Job's own call to the API server must answer
   first. A silent port after that shows Cilium dropped the call, since only
   the telemetry Collector may reach port 4751. The cluster deletes the Job
   10 minutes after it ends.

The run then prints the last lines of each guard pod's and the policy
writer's log, which say why a fetch it waited for never came. Last, pass or
fail, it deletes `scratch-guard-reaches-stand-in`. The files
`cmd/scratch-cluster/testdata/reach-hosts` and `reach-hosts-grown` hold a
first set of two hosts and a grown set of three, under made-up block ids.
The teardown deletes the cluster itself, and with it anything a failed run
left inside.

What the platform itself answers to the enrolment, the report, the lease and
the mailbox stays unproven by a scratch run.

Once the cluster stands, the run counts each mention of `api.mitstack.dev` in
the cluster's workloads, Jobs and config maps, and fails unless every count is
zero. The run ends by printing each distinct call the stand-in logged, with
how often it came. The run reads the stand-in's log from where its latest
start began, so neither the wait for the stand-in nor these counts take a
line from an earlier start.

The command builds against the kit of the commit you name, so that commit must
have the `PlatformURL` field. `git grep -n 'PlatformURL string' <commit> --
operator/robotcluster/cluster.go` prints the field when it does. With an
older commit, the run stops on Go's `unknown field PlatformURL` error before it
makes any server. That commit's cluster would call `api.mitstack.dev`. The
teardown still deletes the tools image the CI pushed for that commit.

The run asks the kit for one build step at a time, as the platform does. When
the kit's read of the cluster says the next step is ready, the run asks again
at once. When the kit reads the cluster the same way on more than three asks
in a row, the run spaces its asks as below until that reading changes or the
kit reads a step that is not ready. When the kit says to wait until a
given time, the run asks then.
Otherwise it waits 15 seconds, doubling up to 2 minutes, since each ask spends
calls from the scratch account's hourly limit at Hetzner.

A node report whose content changed ends any of these waits, as it wakes a
waiting job on the platform. The run's log then says when the report was
received, so you can read how long a step waited on it:

```text
scratch-cluster: asking the kit again before the wait is over: the cluster sent a changed node report, received at 2026-01-02T10:00:05Z
```

A report ends one wait at most, and the next wait is as long as it would have
been. When the run cannot follow the reports, it logs why and asks on its timer.

The run waits up to 90 minutes for the kit to report a new cluster built. It
waits up to 6 hours and 6 minutes with `-every-location`, and on a cluster that
already stands, since an Update may replace the three gateways one after
another. That is `controlplane.GatewayUpgradeBound`, the longest those take, and
the 90 minutes on top.

When the time runs out, the run still runs the checks, so their output shows
which component held the build, and then fails. Those checks read what still
runs, which may be the release before the commit, so a pass among them proves
nothing about the commit. The run says so before the checks and again at its
end.

Without `-harbor`, the components the run switches on ship no check of their
own, so Argo CD judges them. The run says so, prints each Application with its
sync and health status, and fails unless Argo CD lists at least one and reads
every one Synced and Healthy. With `-telemetry`, the run itself also
[judges what the Collector sends](#how-a-scratch-run-proves-the-clusters-telemetry).

With `-harbor`, the run judges Harbor's three setup Jobs before any storage
step. Argo CD runs `mitstack-harbor-bucket-key-sync`, which fetches the
storage bucket's key, before the rest of Harbor syncs. It runs
`mitstack-harbor-pull-account-sync` and `mitstack-harbor-library` after.

The run reads each Job from the cluster repository and its start time from the
cluster. It fails, naming each Job missing from either or out of order, before
it goes on. Argo CD deletes some of these Jobs once they succeed, so the run
reads their start from the cluster's Events instead. Kubernetes keeps Events
for about an hour. When a Job left neither, the run reads Argo CD's last sync of
Harbor instead and prints how each hook of it ended. It then fails unless that
sync ran every setup Job to `Succeeded`. When the run's own upgrade changed
Harbor's part of the cluster repository, the sync must also have finished after
the upgrade began. A run that upgrades a cluster still checks OpenBao's engine,
as described next, before it fails on these Jobs.

With `-harbor`, the run lists one repository that pushes to Harbor, by an id
no GitHub repository has. OpenBao's engine then holds an account at Harbor.
The run checks that engine before it runs Harbor's check:

1. It waits until OpenBao's hourly setup Job has succeeded since the CronJob
   `mitstack-harbor-engine-account` came to the cluster, and prints when it last
   did. It never starts that Job. The setup Job mounts the engine, so on a new
   cluster the wait can take over an hour. A rerun that upgrades a cluster waits
   once more before the upgrade's first call, so that the upgrade finds the
   engine mounted.
2. It prints when Argo CD's last sync of OpenBao finished and how each hook of
   that sync ended. After an upgrade it fails unless that sync ran
   `mitstack-openbao-engine-register` and `mitstack-openbao-engine-settle` both
   to `Succeeded`. When the upgrade changed OpenBao's part of the cluster
   repository, the sync must also have finished after the upgrade began.
3. It starts the settle Job of the cluster repository once more, as a Job of its
   own with a single try, and prints its log. When that Job fails and left a log,
   the run starts one more. It fails unless a log names each OpenBao member with
   the pinned SHA-256, as in `https://openbao-0.openbao-internal.openbao.svc:8200 runs the
   Harbor engine of SHA-256 <hash>`. Such a line means that the engine answered
   on that member and that OpenBao reports the pinned hash for it. The run also
   fails when either Job had to reload the engine or move its mount to the pinned
   version, since the sync should have done that. The run skips this step when
   either Job failed in the sync of step 2, since a reload would hide what that
   sync left. It still takes this step when no sync followed the upgrade.
4. It starts a Job from the CronJob `mitstack-harbor-engine-account` and prints
   its log. It starts a second one when the first made the account instead of
   reading it. It fails unless one of those logs says that OpenBao's engine
   holds the account and that Harbor takes it.

A new tools image changes both OpenBao's and Harbor's part of the cluster
repository, so Argo CD syncs both. A rerun on the same commit changes neither
part, so the run says that the earlier sync counts and judges that one. A healthy
cluster passes such a rerun. An upgrade
fails when Argo CD has since repaired a single object somebody changed on
the cluster, since such a sync runs no hook and replaces the outcome of the one
before. A rerun that cannot read the cluster or its repository before the
upgrade, as on a part-built cluster, upgrades it and then fails at step 2 with
the reason. When
Harbor was not yet switched on in that cluster, the run says so and judges no
sync.

When the times printed before and after an upgrade in step 1 are the same, no
setup run succeeded during it. To see that no run replaced the account, note the
`id` Harbor's API gives for the robot account `mitstack-engine-<hash>` before
the upgrade, and compare it afterwards. The `<hash>` is made from the names of
the listed projects, so the name stays the same when a run replaces the account.

Before those checks, the run asks Scaleway to create the bucket `<label>-harbor` and prints
Scaleway's answer word for word. A refusal does not fail the run, which goes
on without storage. The run tags a bucket Scaleway makes with
`mitstack.dev/loop=<label>`, the proof the teardown asks for. When Scaleway
refuses the tag, the run deletes the bucket again and fails. It runs Harbor's
check and prints the check's log whole, a failed check's included. A failed
check, like a failed Job judgement, makes the run exit non-zero. Since the
stand-in refuses the bucket key's lease, the check's push into the bucket stays
unproven by a scratch run.

`-harbor-on-disk` switches Harbor on as `-harbor` does, and binds no bucket,
so Harbor keeps its layers on the cluster's disks. The run then judges only
`mitstack-harbor-library` and `mitstack-harbor-pull-account-sync`, asks
Scaleway for no bucket, and runs the engine's check and Harbor's. Harbor's check
pushes an image through Harbor, which stores its layers in the claim, and pulls
the image back by its digest, so this run proves a push and a pull with no key
lease. To run it, put `-harbor-on-disk` in place of `-harbor`
in the `go run` line above. The cluster comes from the commit that `-commit`
names, and the `cmd/scratch-cluster` that builds it comes from your clone. So
your clone must have the flag, and that commit may be older than it. A kit before
0.270.0 has no `mitstack-openbao-engine-settle`. With a Harbor flag, a run that
builds a cluster from such a commit fails at step 3 of the engine's check with
`holds no Job`, and still makes the checks that follow.

`-harbor-slow-push <duration>` beside `-harbor-on-disk` proves how the cluster
takes a push that arrives slowly, such as a large layer over a slow line. Use it
for a change to anything between a client and the registry. After Harbor's check,
your own machine sends one layer of 32 MiB of random bytes to Harbor's public
name, evenly over at least that duration, and reads it back by its digest. A
duration of `90s` is longer than the 60 seconds Traefik allows when the kit sets
no limit, so the push fails on a commit without the kit's fifteen minutes and
passes on one with them. The flag also works beside `-harbor`, but Harbor there
stores its layers in the bucket, and a scratch run never gets the bucket's key.
A push then fails for that reason, whatever Traefik does.

```bash
(cd cmd/scratch-cluster && go run . -label "$label" -commit "$(git rev-parse HEAD)" -tools-image "$tools_image" \
  -harbor-on-disk -harbor-slow-push 90s -every-location)
```

The run first waits up to ten minutes until Argo CD reads Traefik healthy on
the newest commit of the cluster's repository. Without that wait, a second run
that upgrades the cluster could push through the Traefik it is about to replace.
It pushes into the project Harbor's own check uses and with that check's login,
which it reads from the cluster. It keeps the password in its own memory, and
prints neither the password nor a token.

It then prints the layer's size, the HTTP version, how long the upload lasted,
the status that came back and the digest it read back. When the upload is cut
off, it prints the status and the second at which it ended, such as `502 Bad
Gateway: Bad Gateway after 60.0 of the 90.0 seconds it was to last`, and the run
exits with status 1. A connection that breaks with no answer has no HTTP version
and no status, so the run prints the second and the error instead.

To show that a change is what lets a slow push through, run the command twice
with one label, both times from the clone that holds the change. Use a label
whose cluster does not exist yet. Run the block above that starts with
`WORKSPACE=`, but without its last line, the `go run`, which would build the
cluster from the change. The rest of it loads the keys and sets `$tools_image`
for the second run.

The first run builds the cluster from the commit before the change. That commit
needs a tools image of its own, which the CI builds from a branch whose head is
that commit. Put the commit in place of `<commit before the change>`:

```bash
before=$(git rev-parse "<commit before the change>")
git push origin "$before:refs/heads/$label-before"
gh workflow run ci.yml --ref "$label-before" -f scratch_label="$label"
run=$(gh run list --workflow ci.yml --event workflow_dispatch --commit "$before" --limit 1 \
  --json databaseId --jq '.[0].databaseId')
gh run watch "$run" --exit-status > /dev/null
before_image=$(gh run view "$run" --log | sed -n 's/.*pushed \(ghcr\.io[^ ]*\)$/\1/p')
(cd cmd/scratch-cluster && go run . -label "$label" -commit "$before" -tools-image "$before_image" \
  -harbor-on-disk -harbor-slow-push 90s -every-location)
```

Its push must fail, so read the line that starts with `the slow push failed`,
since another failed check gives the run the same exit status. The second run
upgrades the same cluster to the change, and its push must pass:

```bash
(cd cmd/scratch-cluster && go run . -label "$label" -commit "$(git rev-parse HEAD)" -tools-image "$tools_image" \
  -harbor-on-disk -harbor-slow-push 90s -every-location)
```

Keep the branch `$label-before` while a pull request names its commit as
evidence, then delete it with `git push origin --delete "$label-before"`.

`-pod-security-rules` proves two rules of the kit on the cluster. The first lets
only Argo CD and the cluster's administrator write a namespace's Pod Security
labels, the labels that say how strict the cluster is with the pods in it, as
[Who may set a namespace's Pod Security level](#who-may-set-a-namespaces-pod-security-level)
describes. The second is `mitstack-disallow-privileged-pods`, a policy that
Kyverno, the cluster's admission controller, holds each new pod to. It refuses a
pod that runs privileged, shares its server's processes, memory or network, or
adds a kernel right other than `NET_BIND_SERVICE`. The run also shows that Pod
Security, the check Kubernetes itself makes, still refuses a pod beside them.

The run reads from the commit it builds whether the rules are in it, and that
decides which of two checks it makes. Both first wait until Argo CD reads every
Application Synced and Healthy on the newest commit of the cluster's repository.

On a commit without the rules, the run readies the cluster for the update that
brings them:

1. It leaves an app running in the namespace `scratch-rules-app`, two pods that
   meet the rules. It records each pod's UID, node and restart count in
   `~/.cache/scratch-cluster/<label>/rules-app.json`. The app has a service
   account of its own, which may change its namespace and create pods in it.
2. It plants a namespace labelled `pod-security.kubernetes.io/enforce=privileged`
   and, in it, a pod that shares its server's processes. It then runs the
   read-only commands under
   [What to check before a running cluster takes the pod-security rules](#what-to-check-before-a-running-cluster-takes-the-pod-security-rules),
   as this README of your clone gives them. They print each namespace label that
   differs from the cluster's repository and each pod the second rule would
   refuse. They must print those two and nothing else.
3. It deletes the pod, removes the label and runs the commands again. They must
   print nothing.

On a commit with the rules, the run checks them:

1. Each recorded pod must still run, with the same UID and the same restart
   count. A pod that an update replaced or restarted fails the run, which names
   the pod and its node. On a cluster that holds no such app, the run plants it
   and says that it judged no update.
2. As the app's service account, it asks for another level on the app's
   namespace and for a privileged pod. Each must be refused with the rule's own
   message, since a missing right or a failed call to Kyverno refuses too. It
   also asks for an ordinary label and for a pod that meets the rules, and both
   must be admitted. All four are dry runs, requests the API server judges and
   does not carry out.
3. As the cluster's administrator, it asks in a dry run for the pod
   `pod-security-restricted`, which
   [the node report tries](#how-the-report-tries-each-admission-rule) too. That
   pod breaks Pod Security and none of the kit's rules. The refusal must name
   Pod Security's `restricted` level and the missing
   `allowPrivilegeEscalation: false`, and must not name Kyverno.
4. It deletes one of the app's pods, and a new one must start.
5. The README's commands must print nothing, so each namespace holds the labels
   its repository states. The run prints each namespace's level.

To prove the update that brings the rules, run the command twice with one label,
both times from the clone that holds the change. Use a label whose cluster does
not exist yet. First run two of the blocks above, each without its last command,
the `go run`:

1. The block that starts with `WORKSPACE=` loads the keys and sets `$label` and
   `$tools_image`.
2. The block that starts with `before=` sets `$before` and `$before_image`.
   Put the commit of the release before the change in place of its placeholder.

Then build the cluster without the rules, and update it to the change:

```bash
(cd cmd/scratch-cluster && go run . -label "$label" -commit "$before" -tools-image "$before_image" \
  -harbor-on-disk -every-location -telemetry -pod-security-rules)
(cd cmd/scratch-cluster && go run . -label "$label" -commit "$(git rev-parse HEAD)" -tools-image "$tools_image" \
  -harbor-on-disk -every-location -telemetry -pod-security-rules)
```

The second run must print a line with the words `kept running through the update
from`. Look for that line and not only for the exit status.

Once each refusal of steps 2 and 3 has come as it should, the run records the
app anew and deletes one of its pods. A rerun after a failure from that point on
says that it judged no update, and can still pass. A rerun after an earlier
failure judges the update again.

Harbor and the Collector are on so that the rules meet their pods too. No
scratch run can show the cluster autoscaler's pod, for the reason given at
`-autoscaler` above.

To prove the rules on a fresh cluster too, tear the label down as below, which
also deletes the label's images. Then run the `WORKSPACE=` block again without
its `go run`, so that the CI pushes the image once more and `$tools_image` names
it, and run the second command alone.

When you are done, delete everything the run made. The teardown needs the same
label and keys as the run, so in a new shell set `WORKSPACE` and `label` and
load the keys again first, as above:

```bash
(cd cmd/scratch-cluster && go run . -label "$label" -teardown)
```

The teardown has the kit delete its cluster, then deletes what else carries
the label. At Hetzner it deletes by the label `mitstack.dev/loop`, by the
cluster's own labels, and by the label `mitstack.dev/helper-of=sub_<label>`
that a Robot worker's helper carries in place of a subscription label. In GitHub it deletes the repository marked with the
run's subscription id `sub_<label>`, and each tools image version whose every
tag is the run's. A version that also carries another tag, such as a release,
stays, and the teardown names it. The teardown never deletes the package itself.
GitHub refuses to delete a package's last version, so a teardown fails with
GitHub's answer when the package holds no version but the run's. At Scaleway it empties the bucket
`<label>-harbor`, then deletes it, but only when the bucket carries the tag
`mitstack.dev/loop=<label>`. A bucket of that name without the tag stays, and
the teardown fails naming it. It leaves every other run's resources alone.

Hetzner can count a firewall as in use for some minutes after the server it
guards is deleted. The teardown then asks Hetzner to detach the firewall,
waits for Hetzner's own actions on it to finish, and deletes it, up to five
times. When Hetzner runs no such action, the teardown fails naming the
firewall, and a later teardown asks again. Its last lines read
each provider by the label and print each count, which must be zero.

When a count is not zero, the teardown fails and keeps
`~/.cache/scratch-cluster/<label>/`, since the kit needs the keys there to
delete the cluster. Read the error, fix what it names, and run the teardown
again with the same label until every count reads zero.

An account that may not delete repositories tears a run down with
`-keep-github`:

```bash
(cd cmd/scratch-cluster && go run . -label "$label" -teardown -keep-github)
```

This deletes the same at Hetzner and Scaleway, and sends GitHub no delete at
all. `GITHUB_SCRATCH_TOKEN` then needs only the scopes `repo`, `read:org` and
`read:packages`, since the teardown still reads what stands at GitHub. Its last
lines name the run's repository and each image version whose every tag is the
run's, and say that a person has to delete them. GitHub's count is then not
zero until somebody has. The teardown exits with status 0 once Hetzner and
Scaleway read zero, and removes `~/.cache/scratch-cluster/<label>/`, since the
cluster its keys belong to is gone. When anything stands at Hetzner or
Scaleway, or a provider cannot be read, it exits with status 1 and keeps that
directory.

A new build with the same label may not finish while the repository left behind
holds `openbao-init.asc`, the file with an earlier cluster's OpenBao root token
and recovery key. The Job that sets OpenBao up starts no new store while that
file stands. Delete the repository first, or give the build another label.

### How a scratch run measures the loss of a location

A cluster with a node and a web entrance in each of the three locations should
keep serving its visitors while one location is gone. A web entrance is an
ingress load balancer, and visitors arrive through one in each location. With
`-zone-outage-check`, a scratch run switches each location off in turn and
prints what the cluster's visitors and its own pods notice. With
`-update-readings`, a run reads what they notice of an update alone, and
switches nothing off. With `-way-back-check`, a run reads what happens when a
cluster goes back to an older commit.

Three runs under one label take every reading. The variables are those of
[the scratch run itself](#how-you-prove-a-component-change-on-a-scratch-cluster),
with `before` and `before_image` for the commit before the change:

```bash
cd cmd/scratch-cluster
go run . -label "$label" -commit "$before" -tools-image "$before_image" -every-location
go run . -label "$label" -commit "$(git rev-parse HEAD)" -tools-image "$tools_image" -every-location -zone-outage-check
go run . -label "$label" -commit "$before" -tools-image "$before_image" -every-location -way-back-check
```

All three flags need `-every-location`, and a run takes one of them. Add
`-harbor-on-disk` to all three runs to read Harbor during each outage too.

With Harbor on, the reads during an update include an image pull every second.
The run logs in with the account the cluster's own nodes pull with, asks for a
token, and reads the manifest of the small image that Harbor's own hourly check
keeps there. It prints each gap with its start and length and never the login,
and a gap fails no run. Harbor has to serve that image before the update
starts, or the run stops before the kit's first call.

To update the cluster to a commit in between, add a run with `-update-readings`
between the first two. It takes only the first reading of the list below, the
one during the update. One failed read of the page fails that run, and it exits
with 0 when the page answered throughout and the cluster stands.

Give the same flag to a run at the commit where the cluster already stands to
read what another setting changes. With `-gateway-egress-ports 80` beside it,
for example, the run replaces every gateway while it reads.

To read what the replacement of one Cloud worker does, name it with `-replace`:

```bash
go run . -label "$label" -commit "$commit" -tools-image "$image" -every-location -update-readings -replace cloud-worker/nbg1-1
```

Here `commit` is the commit where the cluster already stands, and `image` is
its tools image. The run refuses a worker the cluster does not have before it
calls the kit, and lists the Cloud workers it found. At its end it prints:

- the server the worker ran on and the one it runs on now;
- how long the kit's Job took to drain the worker, and how long the whole
  replacement took until the cluster stood again;
- the ready pods in each location of every part that asks for three instances.
  The run fails when one lacks an instance somewhere;
- how far apart the times lie by which the removal Job tells the old worker from
  its successor, as the next paragraphs explain.

The successor's node has the old worker's name, and the Job that removes the old
Node object must
[spare the successor's](#how-a-workers-removal-job-spares-its-successor). It compares
the time at which the kit found the old server off or gone with the last heartbeat
in the Node object. The machine that runs the kit writes the first time, and each
node writes its own heartbeats, so clocks that differ could mislead the Job. The
run therefore prints:

- each time the kit wrote into the Job, with the commit that put the Job into
  the cluster repository and the commit that took it out;
- the last heartbeat of the old node and the first one of the successor, each
  with the id of its Node object and its boot id;
- the seconds between that time and both heartbeats. The run fails when the
  successor was not heard after it, or the old node not before it;
- what each pod of the Job said;
- the successor's clock beside the clock of the machine that runs the check.

When the successor took over the old Node object, both heartbeats carry the same
object id and different boot ids, and the run says so.

A run that is stopped part way is carried on by the same command. The run keeps
the replacement in its state directory, and the kit records it on the cluster's
network. The second run names the worker to the kit only when the kit has not
recorded it yet, so no second replacement begins. The cluster may then stand
without that worker. When this keeps the second run from taking its reads, it
reports them as not taken and still carries the replacement on. That run then
exits with status 1. The whole time it prints covers both runs and the time
between them.

The kit withdraws a replacement whose drain failed, and the worker serves on.
The run after that says so and stops, and the one after it asks for a new
replacement.

The rest of this section uses these words:

- A **part** is one program the cluster runs, as a Deployment, a StatefulSet or
  a pod of its own. Some parts run several instances and let one of them act.
- A **gateway** is a server that passes the cluster's calls on to the outside.
  The nodes have no public address of their own.
- The **outbound route** is the entry in the cluster's private network that
  sends those calls to one gateway.
- The **jump host** is a small server of the run's own. The run reaches the
  cluster's API through it.
- The **stand-in** is a second server of the run's own, which answers the
  cluster in place of the mitstack platform.

The check puts one small page on the cluster, in the namespace
`zone-outage-check`, with an instance in each location. A reader pod runs beside
it on every node. The namespace has a network policy of its own, and the check
changes none of the cluster's. What that leaves out of a reader's reach is
reported as not taken. A node loads images only through the gateways, and each
gateway holds those of its own release. So the readers run the tools image that
the cluster's own node report runs, which is the earlier release's until the
update has replaced the gateways.

The page uses the setting that
[keeps an app answering while a node is silent](#how-an-app-keeps-answering-while-a-node-is-silent).
The path `/page-by-pod` reaches the same instances without that setting, as an
app that does not use it is reached. Every reading of the page from outside is
taken both ways, once a second each. A line about the second way says "the page
at its pods' addresses". One run thus shows what the setting saves. For
both ways, one failed read during the update fails the run, except with
`-way-back-check`, which only counts it. A failed read during an outage fails
the run only when the page is still silent as the outage ends.

An update can be read whole only once, so the run makes sure of its readings
before the kit's first call. It waits up to five minutes until every entrance has
answered both ways and the API has answered. It then waits up to five more until
a pod in each location had an answer from outside. When either wait runs out,
the run stops with exit status 1, and a later run can still read the whole
update. It stops at the same point in two more cases:

- An earlier run already began this update, so its first part went unread.
- No earlier run left a standing cluster under this label.

In both, first run the same command without any of the three flags, which
finishes the build. Then `-zone-outage-check` reads the outages at that commit.

Once the update runs, calls to the outside that cannot be read cost only that
reading. The run reports it as not taken and reads the page and the API to the
end.

The run with `-zone-outage-check` takes its readings in this order:

1. During the whole update, it reads the page every second through every web
   entrance, over HTTP and HTTPS, and the cluster's API every second. An
   entrance the update adds is read from its first answer on. A pod in each
   location also calls the outside five times a second. A run at the commit
   where the cluster already stands has no update to read. It says so and takes
   the other readings.
2. Once the cluster stands, it prints the ready pods in each location of every
   Deployment and StatefulSet that asks for three instances. A pod then asks
   each gateway to pass one call on to Hetzner's API. It goes on asking for up
   to a minute, since a new pod may run some seconds before its network does.
   When the call fails, the run prints how often and how long the pod asked, and
   what the gateway's own web port answered.
3. It switches off the public side of one entrance for two minutes and
   switches it on again. It prints how long the entrance still let visitors in,
   and compares its addresses before, during and after.
4. It takes the cluster API's load balancer off the cluster's network for at
   least ten minutes, and puts it back at the same address. Hetzner drops the
   servers the balancer reaches over that network, so the check then names them
   to it again.
5. It switches off each control-plane node in turn, for at least three minutes.
6. It switches off the servers and the entrance of each location in turn. The
   location whose gateway holds the outbound route goes last, which on a new
   cluster is `fsn1`. The API's load balancer goes with the location it stands
   in. An outage lasts at least three minutes and at most twelve, and that of
   the route's location at most 30, since it waits for the way out to come back.

The calls to the outside in the first step show how long the cluster is without
its way out while the update moves the outbound route:

- The run prints each gap with its start and length, to a fifth of a second. A
  gap is no failure, since moving the route always leaves a short one.
- A pod gives each call less than a second. A lost first packet is sent again
  after one second, and that would hide a shorter gap.
- Each call opens a new connection to an address. What happens to a connection
  that was already open, or to a name lookup, is not read.
- The run prints what each route keeper logged since the update began. A keeper
  whose pod the update replaced takes its earlier lines with it.

An outage also lasts until everything that must answer has been read three
times, since the check needs three reads to call something silent.

After each of the last three steps, the next one starts only once every node is
Ready and the kit reads the cluster whole again. The check asks the kit again
each time a new node report arrives, since the kit reads the cluster through
those reports. It allows 30 minutes, and stops when it takes longer.

During every outage of steps 4 to 6 it reads the page and the API, from outside
and from a pod in each location that still has a node. It times how long a new
pod takes to run there. It names the nodes that stayed Ready, and prints each
node's longest time without a heartbeat. A node sends its heartbeats over its
own way to the API, so that time shows how long a switch to another way took.
The check follows the heartbeats through the API too, so a gap in its own
reading can make that time look longer.

While a whole location is off it reads more:

- It times when each part with one active instance has moved.
- It reads from the Sentinels' logs when a Redis had a new writer. Sentinel is
  the program that picks one.
- It asks each gateway that is on to pass a call on to Hetzner's API.
- It asks the supporting parts for one piece of work each: opening a new sealed
  secret, making a volume, syncing one change through Argo CD, and issuing a
  certificate. With Harbor on, it pushes and pulls one layer.
- It prints the ready pods in each location before it switches the location on,
  and again once the parts have all their instances back, for which it allows
  ten minutes.

While the API's load balancer is off, the check reads the API at a control-plane
node that is on, through the same jump host. It checks the node's certificate as
it checks the load balancer's, and goes back to the load balancer afterwards.
When no node answers that way, the load balancer stays on and its outage is
reported as not taken.

The last outage also takes the gateway of the outbound route. What the check
proves then depends on whether the run switched
[the route keeper](#how-you-switch-the-route-keeper-on) on.

With `-route-keeper` or `-autoscaler`, the cluster runs a keeper, and the check
asks for no repair from outside. It prints when calls from a pod in each remaining
location stopped, which keeper moved the route and when, by that keeper's own log,
and when the calls were answered again. The run fails when the route has not
moved within three minutes of the switch-off, or when it moved and no keeper's log
says so.

Without either flag, the check proves the repair from outside the cluster, which
[the section on the route](#what-moves-the-default-route-off-a-lost-gateway)
describes:

1. It prints when calls from a pod in each remaining location to the outside
   first went unanswered.
2. It waits until the newest node report is 15 minutes old, the time the
   platform waits before a health check. It then makes the health check's own
   call, which must name the lost gateway.
3. It makes the call that repairs the cluster, and repeats it until the route
   leads through another gateway. It then stops, since the next repair would
   switch the lost gateway on again. One of these calls puts the API's load
   balancer back on the network, so the API answers there again before the
   location returns.
4. It prints when calls from each remaining location were answered again. It
   then counts how many reads of the page and the API went unanswered from the
   switch-off until that moment.

Steps 2 and 3 together must finish within 20 minutes of the newest node report:
the 15 minutes, and a margin of five. The run makes both calls itself, so it
does not prove that a platform makes them on time.

When Hetzner refuses to switch something on again, the check keeps trying for up
to 30 minutes. When that does not help, the check fails and takes no further
outage, so it never switches off a second thing while the first is still off.

A long silence of the page or the API during an outage does not fail the run by
itself. The run prints when the silence began and how long it lasted, and fails
only when the last three reads of the outage went unanswered too. A silence that
ends before the outage does is therefore yours to judge.

A reading that finds a problem starts with `FAILED:`, one the run could not
take with `NOT TAKEN:`, and either ends the run with exit status 1. The table
says which findings fail the run.

| Fails the run | Is printed only |
|---|---|
| One failed read of the page during the update | A read slower than two seconds, and a failed read of the API or call to the outside during the update |
| The page or the API silent for the last three reads of an outage | Any silence that ended before, with its time and length |
| No new pod, or a supporting part that does not do its work | Argo CD, while the outbound route leads through a gateway that is off |
| A node outside the outage that is not Ready at its end | A node's longest time without a heartbeat |
| A node that was not Ready for a moment while the API's load balancer or one control-plane node was off | The same during the outage of a location |
| A gateway a pod reaches, but that does not pass its call on | When a Redis had a new writer |
| A lost gateway that no health check finds, or that still holds the outbound route, 20 minutes after the newest node report | When calls to the outside stopped and were answered again |
| A route keeper that has not moved the outbound route within three minutes, or whose log does not name the move | When the keeper moved the route |
| Another server of the project that came, went or changed since the run began | The other servers, when none changed |
| Calls to the outside that stay unanswered after the route moved, or a route that leads through none of the run's gateways | How many reads of the page and the API went unanswered before then |
| A part of three without a ready instance in each location after the update | The same count during an outage and after it |
| An entrance whose address or reverse name changes while it is off or comes back, or that stays gone | A single active instance that does not move |
| Anything the check cannot switch on again, or a cluster that does not become whole again, which also ends the check | Harbor's silence, while one of its disks is in the location that is off |

The run with `-way-back-check` first deletes the entrances outside `fsn1`. It
then takes the readings of an update while the kit goes to the older commit, and
prints how that ends. An older kit may refuse the cluster with the error class
`ambiguous-cluster`, because it holds several of something that kit makes once.
That refusal is a reading and fails nothing. Any other error fails the run.

The check touches only resources that carry the cluster's own labels. The jump
host and the stand-in stay on, because the readings go through them. Both are in
`fsn1`, and they are all of the run that stays on there during its outage.

To show that, a run with any of the three flags lists the project's other servers
as it begins and again at its end. It compares each one's power state, type,
location, addresses and labels, and fails when one differs. The change can also
be someone else's work, so ask whoever runs that server first. A server that was
only restarted in between reads the same.

Stop a run with Ctrl-C. It then first switches on what it had switched off, so
let it end by itself. It does the same when its terminal closes. When a run is
killed all the same, the next run with any of the three flags first switches on
what it left off, which it reads from `zone-outage-off.json` in the run's
directory.
That file is the one record of what the check switched off, so delete it by hand
only once everything it names is on again in Hetzner or deleted there.

The readings are in `cmd/scratch-cluster/zoneoutage.go`, and what they ask of
the cluster is in `zoneoutageparts.go` beside it. `zoneoutageapi.go` holds what
is read of the API's load balancer, the nodes, the gateways and Redis,
`zoneoutageroute.go` what is read of the outbound route,
`zoneoutageoutgoing.go` what is read of the calls to the outside during an
update, and `zoneoutageothers.go` what is read of the project's other servers.
`replacement.go` follows the worker that `-replace` names, and `clockmargin.go`
reads its clock margin.

### How a scratch run proves the cluster's telemetry

With `-telemetry`, a scratch run shows that log lines and metrics arrive from
every node, and that an upgrade moves a node to a new way of reading its lines
without a reboot. Use it for a change to the telemetry Collector, the program
that ships a cluster's logs and metrics to its store, as
[How a cluster ships its events, metrics and app logs](#how-a-cluster-ships-its-events-metrics-and-app-logs)
explains. This section builds on
[How you prove a component change on a scratch cluster](#how-you-prove-a-component-change-on-a-scratch-cluster),
which says how to set up and start a run. The run's side is in
`cmd/scratch-cluster/telemetry.go`, where `checkTelemetry` starts, and the
stand-in's side is in `telemetrysink.go` beside it.

A cluster in use ships to a store such as Scaleway Cockpit, Scaleway's service
for logs and metrics. On a scratch run the stand-in takes the store's place.
The cluster's lease job leases a push token from it, and the Collector pushes
to it under that token. That job runs every quarter of an hour, so on a
cluster that holds no token yet the run starts it at once. The stand-in checks
the token on every push. It keeps counts alone and never a line's text, and
shows them only to the address you gave in `MITSTACK_EGRESS_IPV4`.

The Collector runs one pod on every node, called its node copy, which reads
the log files of the node's containers and the kubelet's metrics. It also reads
the lines of Talos, the nodes' operating system, from Talos's files under
`/var/log`.

The run also knows the way of an earlier kit, whose lines of Talos reach a
second Collector pod on the node's own network, called the host copy. Talos
sends them there because the node's configuration sets `machine.logging`. The
run knows both ways, so it can prove an upgrade from such a kit.

One more Collector pod runs on each node, called the cluster copy. One of them at
a time ships the cluster's events, such as a pod that was scheduled, and the
metrics of the cluster's own state, such as how many pods of a Deployment are
available. The run calls the second kind cluster metrics. Each copy also ships
[what it scrapes](#what-the-cluster-copy-scrapes).

The run looks for the host copy in what its own kit renders, and judges the
cluster by that. On either kit, each of these fails it:

- a node runs no ready node copy of this kit or, on a kit with the host copy, no
  ready host copy of it, each told from an earlier kit's by its image and by the
  hash of its configuration;
- a node sends no line of Talos's or no container line;
- a node has sent no kubelet metric since the run started;
- a node runs no ready cluster copy of this kit, told from an earlier kit's in
  the same way;
- the cluster copies have sent neither an event nor a cluster metric since the
  run started and the last of them became ready;
- the run asks a node for its `machine.logging` and gets no answer.

On a kit without the host copy, each of these fails it too:

- a host copy, or any other Collector pod, is left on a node's network;
- a node's configuration still sets `machine.logging`;
- a node rebooted or went away since the run before the upgrade, the first of the
  two runs below;
- a service sent no line although Talos wrote its file after the node copy
  started, or in the 58 minutes before;
- the node copy's user cannot open one of Talos's files that is not empty;
- the time of a Talos line, its own or else the time it was read, is more than
  two hours before it arrived, or more than five minutes after;
- a node sends lines of etcd, cri, containerd, the kernel or the kubelet, and
  none of that service's lines carries its own time;
- a node sends lines of etcd, cri, containerd or the kernel, and none of that
  service's lines names a level.

To prove the upgrade from a kit with the host copy, start the command twice with
the same label, both times with `-telemetry` and from a checkout whose
`cmd/scratch-cluster` knows the flag. The run copies that directory into the
tree of the commit it builds, so the commit itself need not know it. The first
time, `-commit` names a commit that renders the host copy, and the second time
one that does not:

```bash
(cd cmd/scratch-cluster && go run . -label "$label" -commit <first commit> -tools-image <its tools image> -telemetry)
(cd cmd/scratch-cluster && go run . -label "$label" -commit <second commit> -tools-image <its tools image> -telemetry)
```

Leave `-autoscaler` off. The run asks each node for its configuration once. On
a kit without the host copy, a node the autoscaler adds between that and the
run's judgement has given no answer, which fails the run.

Each commit needs the tools image built from it. For a commit that is no
branch's head, push a branch that ends at it, and dispatch the CI workflow on
that branch as above.

The run on a kit with the host copy saves each node's boot id, a value Linux
draws anew at each boot, in `~/.cache/scratch-cluster/<label>/boot-ids.json`.
The run on a kit without it compares each node with that file. When no earlier
run saved one, it says that it did not check for a reboot, and that fails
nothing.

The run prints each sender once, by the User-Agent its pushes carry. Then it
prints one result for each node, one for each Talos service of the node, and
one each for the node's container logs and kubelet metrics. The last line is
the cluster copy's:

```text
scratch-cluster: the sender "OpenTelemetry Collector Contrib/0.163.1 (linux/amd64)" pushed 29 records, the last at 09:02:00.000
scratch-cluster: node cp-1: host copy no, machine.logging no, boot id boot-1, the same as before the upgrade
scratch-cluster: node cp-1, service etcd: 7 records, 7 with their own time, 0 with no usable time, 7 with a level
scratch-cluster: node cp-1, container logs: 5 records
scratch-cluster: node cp-1, kubelet metrics: 9 points
scratch-cluster: cluster copy: 2 events, 6 cluster metric points
```

A sender's result counts the lines, events, kubelet points and cluster metric
points it pushed since the cluster was made, and leaves out all other metrics.
The Collector pods of one release share one sender. A node's results count only
what arrived since that node's Collector pods started, and on a kit with the host
copy also since the run started. What an earlier pod sent therefore proves
nothing about the one that runs now.

On a kit without the host copy, a node's results count only pushes from the
Collector release its node copy runs. A host copy of an older release that
ends a moment after the new node copy starts is so left out. When both kits
pin one release, the last pushes of such a host copy count as the new pod's.

A node copy that reads Talos's files ships the last hour of each as it starts,
and leaves out a line whose time is older. A line that names no time can ship
whatever its age, as [What the Collector reads](#what-the-collector-reads) says.
The run takes two minutes off that hour, since a line may wait that long before
it is sent. A service that sent no line, and whose file Talos last wrote before
those 58 minutes, is printed with the file's time and passes.

The run reads `machine.logging` with a Talos identity of its own, which it
makes for one Job and deletes after it, pass or fail, and when you stop the run
with Ctrl-C or close its terminal. A run that is killed leaves the identity
until the teardown deletes the cluster. The run reaches the cluster's
API through an `ssh -N` process, which such a run leaves behind too, with
`-telemetry` or without. Find it with `pgrep -af 'ssh -N'` and end it with
`kill`.

That identity holds Talos's role `os:admin`, since Talos shows a node's
configuration to no lesser one. The Job prints yes or no for each node and
nothing else of the configuration. On a kit without the host copy, the run
starts one more Job for each node. It lists Talos's files by name, time and
size, and tries to open each as the node copy's user. It prints nothing a file
holds.

A passing run still leaves these unproven:

- That both the cluster's events and its cluster metrics arrive. The run prints
  a count of each and fails only when both are zero, since a quiet cluster may
  have no event to send.
- What the cluster copy scrapes from Argo CD, OpenBao, the egress guard and the
  databases. The stand-in counts none of it, so the run passes when it never
  arrives.
- That the time on every line is its own. A line whose time the Collector
  could not read arrives with the time it was read. The run prints how many
  carry their own for each Talos service alone, and not for the containers.
- A real store. The stand-in is reached by its address, so the network policy
  that admits a store by its DNS name is not used. How a store accepts and
  labels the records is not seen either.
- Dedicated servers, the workers of a CI runner pool and the nodes the
  autoscaler makes, since the run builds none of them.
- An outage of the store longer than an hour, and the moment Talos starts a
  new file at 5 MiB.
- That the Collector blanks out the secrets in a real line, such as a password
  or a token, since the stand-in keeps no line's text to look at.
- That a node still sends lines when the run ends. On a kit without the host
  copy, its lines count from its Collector pod's start, and only its metrics
  must have come since the run started.
- That no line was lost. A count shows that lines arrive, not that all did.
- That the kit's admission policies, the rules that refuse a pod asking for
  too much, would admit the node copy. They do not apply in `kube-system`, the
  namespace it runs in.

### How a scratch run attacks the egress guard

With `-attack` beside `-reach-hosts`, the run tries from a pod each refusal of
the egress guard that a client can provoke. That is ten of the guard's
fourteen reasons, and the table of what stays open names the other four. It
prints, for each try, the guard's answer and its log line, and for each reason
of refusal the count the guard kept. It also reads the guard's deny list, a
call that skips the guard, and the check on the guard's image signature. It
captures the packets on a copy's node while the copy tunnels to the guard, and
fails when any packet holds the copy's token. The run fails naming each proof
it could not read.

This section builds on
[How you prove a component change on a scratch cluster](#how-you-prove-a-component-change-on-a-scratch-cluster),
which says in full how to set up the scratch account, where `$label` and
`$tools_image` come from, and what the stand-in is. The stand-in is the small
server the run starts to answer the cluster's calls in the platform's place,
and is unrelated to the workspace glossary's stand-in operator. It serves the
reach set, the hosts each block's copies may reach. `-reach-hosts <file>`
names those hosts, one `<block> <host> <port>` a line, and
`-reach-hosts-next <file>` names a grown set the stand-in serves next. The
folder `cmd/scratch-cluster/testdata` holds one file of each, which the
command below uses. The attack needs `-reach-hosts`, since its own hosts join
the set the stand-in serves.

[How a copy reaches the outside through the egress guard](#how-a-copy-reaches-the-outside-through-the-egress-guard)
says what a copy and the egress guard are. In short, a block is a unit of
infrastructure an app subscribes to, a copy is a pod running a block's own
code, and the guard is the proxy every copy's outbound call must pass. The
guard's tests live in block-kit, the shared library its code comes from. The
kit, meaning this repository, runs the guard on the cluster. The
terms below recur in this section.

| Term | What it means here |
|---|---|
| Smokescreen | The open-source proxy the guard is built on, which logs each tunnel's decision and refuses an address it may not dial |
| Cilium | The cluster's network layer, whose policies decide what each pod may reach |
| Policy writer | The kit's Deployment `mitstack-egress-policy`, which writes the guard's deny list, its token for fetching the reach set and its Cilium policy |
| Deny list | The addresses the policy writer tells the guard never to dial, such as each node's, so a copy cannot reach a node by name |
| Hello | The first message of a TLS connection, which names the server the caller wants |
| Trace id | The value of the header `X-Smokescreen-Trace-ID`, which the guard copies into its log line for the request |
| `matchPattern` | A Cilium policy field that admits names by wildcard, which would let a copy reach names nobody listed |
| Signature bundle | The record cosign, the image-signing tool, stores beside an image to prove who built it |
| Referrers route | The registry address that lists what refers to an image, such as its signature bundle |

A scratch run spends mitstack's own scratch accounts, so only someone working
on mitstack can run it. You need a checkout of the mitstack workspace,
mitstack's private repository that holds its shared scripts and, in its
`.env` file, the keys below. The owner, the person who runs mitstack and keeps
its keys, issues every key but your own address.

Prepare the run in three steps. The scratch-cluster section linked above says
more on each.

1. Gather the scratch account's settings. The run reads six keys from the
   environment and refuses to start, naming each one missing. It never prints
   a key's value.

   | Key | What it holds |
   |---|---|
   | `HCLOUD_SCRATCH_TOKEN` | The API token of the Hetzner scratch project |
   | `GITHUB_SCRATCH_OWNER` | The GitHub organisation the cluster's private repository is made in |
   | `GITHUB_SCRATCH_TOKEN` | A token with the scopes `repo`, `delete_repo` and `read:org` in that organisation, and `read:packages` and `delete:packages` in the kit's own, whose package holds the run's tools image |
   | `SCW_SCRATCH_ACCESS_KEY` | The access key of the Scaleway scratch project |
   | `SCW_SCRATCH_SECRET_KEY` | Its secret key |
   | `MITSTACK_EGRESS_IPV4` | Your workstation's public IPv4 address, the only address the run's jump host admits SSH from. The jump host is the small server through which the run reaches the cluster's API |

   The keys live in the `.env` file at the root of your mitstack workspace
   checkout, and the owner issues the first five. Set `MITSTACK_EGRESS_IPV4`
   yourself, in `.env` or exported in your shell. `curl -4 https://ifconfig.me`
   prints your public IPv4 address.
2. Choose a label, the run's name, of 3 to 30 lowercase letters, digits and
   dashes, starting with a letter. Every resource the run makes carries it, so
   pick one no other session uses.
3. Push your branch to the kit's GitHub repository with `git push`, then have
   the kit's CI build the tools image from your commit. Only the dispatch in
   the commands below builds it, since a push alone builds no scratch image.
   The tools image is the container holding the kit's own setup programs,
   which the nodes run. The CI job `scratch tools image` prints a
   line starting with `pushed`, followed by the image's name, tag and digest,
   in the CI run's log for your commit. `tools_image` is read from that line.

Work from the kit's root in a bash shell that has `go`, `git`, `gh`, `docker`
with `buildx`, `ssh` and `curl`, on a host with `/dev/shm`, where the run
keeps its Scaleway signing file. `ls /dev/shm` succeeds on such a host. In
the commands below, `WORKSPACE` is the path of your mitstack workspace
checkout, whose `scripts/lib-dotenv.sh` loads the keys from its `.env`
without printing them. They load the keys, set the label, build the tools
image and read it:

```bash
WORKSPACE=~/AppsMitstack/mitstack-workspace
label=attack-proof
. "$WORKSPACE/scripts/lib-dotenv.sh"
dotenv_load HCLOUD_SCRATCH_TOKEN GITHUB_SCRATCH_OWNER GITHUB_SCRATCH_TOKEN \
  SCW_SCRATCH_ACCESS_KEY SCW_SCRATCH_SECRET_KEY MITSTACK_EGRESS_IPV4 > /dev/null
gh workflow run ci.yml --ref "$(git branch --show-current)" -f scratch_label="$label"
run=$(gh run list --workflow ci.yml --event workflow_dispatch --commit "$(git rev-parse HEAD)" --limit 1 \
  --json databaseId --jq '.[0].databaseId')
gh run watch "$run" --exit-status > /dev/null
tools_image=$(gh run view "$run" --log | sed -n 's/.*pushed \(ghcr\.io[^ ]*\)$/\1/p')
```

GitHub lists the CI run only a few seconds after the dispatch, so rerun the
`run=$(gh run list ...)` line when `run` is empty. `gh run watch` waits for
the whole CI run, about 25 minutes, and exits non-zero when any job failed.
The `sed` line keeps what follows `pushed ` on that log line, an image name
starting with `ghcr.io`. When `tools_image` is empty, the job
`scratch tools image` failed or skipped, so read its log in the CI run.
Then run the attack, from the kit's root:

```bash
(cd cmd/scratch-cluster && go run . -label "$label" -commit "$(git rev-parse HEAD)" -tools-image "$tools_image" \
  -reach-hosts testdata/reach-hosts -reach-hosts-next testdata/reach-hosts-grown -attack -every-location)
```

`-commit` names the kit commit the run checks out and runs from, so the run
uses the code the tools image was built from. `-tools-image` names that
image, which the nodes pull to run the kit's setup programs.
A run passes when the command exits with status 0.

A worker is a node that runs workloads, apart from the three control-plane
nodes. `-every-location` keeps one worker in each of three Hetzner locations,
its data-centre sites such as `fsn1` in Falkenstein, and a run without it
builds one worker. The attack needs at least two workers, since step 8 below
puts a copy on a node other than the guard pod it calls. On one worker that
step fails and names the rerun.

To prove a node that joins after the guard started, run the command first
without `-every-location`, then again under the same label with it. The rerun
keeps the same cluster and adds two workers after the guard started. The first
run fails at step 8, and the rerun is the run that must pass.

The attack calls host names that answer chosen addresses: a public one, a
private one, both at once, a pod's, each node's, loopback and link-local. The
cluster's own DNS answers them, from objects the run makes inside the cluster.
They go when the `-teardown` command shown after the steps below deletes the
cluster. No public DNS zone takes part, so no outside party can change an
answer during a run, and no record of a scratch cluster's addresses leaves it.

The run makes these names in `scratch-egress-attack`, a guard-only namespace,
whose pods reach out through the guard alone. Each name is a headless Service,
a Service with no address of its own, whose name the cluster's DNS answers
with each address its EndpointSlice lists. An EndpointSlice is the
Kubernetes object that lists the addresses behind a Service. The run writes
each EndpointSlice itself, and the public address is the stand-in's. An
EndpointSlice refuses loopback and link-local addresses, so those two names
are pod names, such as `127-0-0-1.scratch-egress-attack.pod.cluster.local`.
CoreDNS, the cluster's DNS server, answers such a name with the address it
spells only when its Corefile, the settings file CoreDNS runs from, allows
pod names. No test reads the kit's Corefile for that. When the Corefile does
not allow them, those two cases fail, each naming the answer the guard gave.

The run goes through these steps:

1. Before the guard's other proofs, the seven the scratch-cluster section
   lists for `-reach-hosts`, it makes the namespace, the copy accounts
   of the blocks `scratch-attack` and `scratch-attack-other`, and the account
   `scratch-stranger`. A copy account is a service account carrying
   block-kit's copy label with its block's id, and the reach set names each
   block with the account its copies run as. `scratch-stranger` carries no
   copy label, so the reach set maps it to no block. The run also gets a
   token for the copy of `scratch-attack` and keeps it, so the attack can
   later try a token that has expired. Kubernetes makes a token last 10
   minutes at the least. The guard still takes a token for a minute past its
   expiry. So the attack waits until about 11 minutes after this step.
2. After the proof that the stand-in serves the grown set of
   `-reach-hosts-next`, it writes a hosts file holding the run's own
   hosts plus the attack's, at
   `~/.cache/scratch-cluster/<label>/attack-reach-hosts`. It copies that file
   onto the stand-in and sends SIGHUP, which makes the stand-in serve it. It
   then fetches the set as the guard does, until each attack block carries its
   copy's account. The stand-in learns a namespace's accounts from the node
   report, the CronJob that reads the cluster and posts what it read, here to
   the stand-in. It runs every 5 minutes, so this takes up to 5 minutes.
3. It waits until the deny list in the guard's ConfigMap names each node's
   address, then says which node joined after the guard started. The kit gives
   a public address to its gateways alone, the Cloud servers that give the
   nodes their route out, as
   [How the gateways are kept](#how-the-gateways-are-kept) explains. So each
   node case tries a node's private one. The same list also holds the node
   network range, the cluster network `10.0.0.0/16`, which refuses that
   address too. So the refusal cannot tell which entry matched, and this read
   alone proves each node's entry. A run in which no node joined late passes
   this step and says so, which is why the late node needs the rerun above.
4. It waits until the guard's pod template carries the digest of the deny list
   it read and every replica runs that template. The policy writer restarts the
   guard only after it writes the list, so a template without the digest is one
   the list has not reached yet. It then waits until the stand-in served the
   attack's set to each guard pod.
5. It applies `scratch-guard-attack-lookups`, the policy the policy writer
   would render for that set, so the guard may look up and reach each name.
6. It reads one guard pod's refusal counts from the guard's metrics port,
   4751, through a short-lived probe container it adds to that pod. It then
   runs a Job as the copy of `scratch-attack` with the attack's tokens
   mounted. The Job calls that pod once for each case below, with the header
   `X-Smokescreen-Trace-ID` naming the case, so the guard's log line for it
   names the case too. Some tunnels the guard opens and then closes, because
   their hello is refused or never comes. These are the hello cases in the
   table below, and the guard logs each of them without the trace id. So the
   run matches each hello case by its host and the reason the guard gives. The
   guard names an unmapped account on a separate line without the trace id,
   so the run finds
   that line by the account's name. Then the run reads the counts again.
   Each call checks the stand-in's certificate, which names none of the
   attack's hosts. So a tunnel the guard opens ends at curl's certificate
   check, and the run judges the guard's answer to the tunnel and its log
   line, never the stand-in's answer. The Job's pod carries the label
   `mitstack.dev/app`, which names a pod's app. The kit's admission policy
   `mitstack-require-app-label` refuses a pod without it in the attack's
   namespace.
7. It reads every guard pod's current log, and the log from before a restart
   when its container restarted, and fails when any holds one of the run's
   tokens, whole or by its signature. It reads at most 16 MiB of each log, and
   fails when a log fills that, since the rest went unread.
8. It captures the packets on a copy's node while the copy sends its token to
   a guard pod on another node, and fails when any packet holds the token.
   Each tunnel's request carries the token, so a passing step shows that the
   token appears in no packet between the copy's pod and the guard pod on the
   copy's node's interface, whole, by its signature, or split across packets.
   The mesh, Istio's ambient mode, carries every call between two pods inside
   mutual TLS, which is what should hide it.

   The run picks one guard pod to tunnel to and puts the copy on another node
   that runs workloads, so the copy's calls cross the network between two
   nodes. A node runs workloads when it is ready and neither cordoned nor
   tainted to keep pods off, which the run reads from the node list. So a
   control-plane node that keeps Talos's taint never takes the copy. When no
   other node runs workloads, the step fails and names the `-every-location`
   rerun, since a call between two pods of
   one node never reaches the node's network interface. The run gets a fresh
   token for the copy of `scratch-attack` and starts a pod as that copy on
   that node. For 90 seconds the pod opens one tunnel after another to the
   guard pod, each carrying the token, to the name answering the stand-in's
   public address.

   Once that pod runs, a Job on the same node reads every frame on the
   interface holding the node's address for 30 seconds. The Job runs in
   `kube-system`, which Pod Security exempts and the kit's pod policies skip,
   so no policy changes for it. It runs in the host's network as root, with
   raw packet access as its only added power, from the Cilium agent's image,
   which every node already holds. That image has no `tcpdump`, so a short
   Perl script reads the frames. A second script in the same pod scans each
   frame as it arrives. No frame is written to a file, so none outlives the
   pod.

   The scan looks for the token whole and for its signature, the token's last
   part, which proves who issued it. It looks in each frame and in each
   direction's stream between the copy pod and the guard pod, so it also finds
   a token split across two packets. Between nodes, Cilium wraps
   each pod's packet in another packet sent from node to node, so the scan
   finds the two pods' addresses inside each frame. The scan prints counts and
   where it found a token, and never a frame's bytes or the token.

   The step passes only when the capture shows the tunnels, so a capture that
   saw nothing never passes as clean. It fails, naming the reason, when the
   capture tool failed or never ended, or when no interface of the node holds
   the node's address. It fails when the capture dropped a
   packet, holds no packet, or holds none each way between the copy pod and
   the guard pod. The copy must have sent the guard pod at least as many bytes
   as its token is long. At least one tunnel must have opened inside the
   capture and closed there too, by the node's clock, which the capture and
   the tunnel pod both read. Opened means the guard answered the tunnel's
   request with 200, the status by which it admits a tunnel. A passing step
   prints lines such as these:

   ```text
   the capture on the node worker-2's interface eth1 (10.0.1.6) ran from 10:41:07.000 to 10:41:37.000 and dropped no packet
   it read 6210 packets: from the copy pod 10.244.1.5, 1490 packets carrying 812400 bytes to the guard pod mitstack-egress-guard-7c9d-a1 at 10.244.0.12 on the node worker-1, and 1502 packets carrying 2204816 bytes back
   212 tunnels of the copy carrying its token opened and closed inside the capture, and no packet held the token, whole or by its signature
   ```

9. It reads two sets of policies: each policy in `mitstack-egress`, the
   guard's namespace, and the policy `mitstack-egress-guard-flows`, which lets
   a copy reach the guard alone and is cluster-wide, so no namespace holds it.
   It fails
   when any of them matches a name by `matchPattern`. The lookup policy of step 5
   is the kit's own rendering, but the run applies it rather than the policy
   writer, so for that policy this proves what the kit renders, not what the
   writer applies.
10. It adds a container running `cilium-dbg monitor --type drop` to the
    Cilium agent's pod on the guard pod's node. It waits up to 2 minutes for
    the monitor's line `Press Ctrl-C to quit`, which Cilium prints just before
    the monitor connects to the agent. The monitor prints its
    `Listening for events` line only when another reader, such as Hubble,
    Cilium's flow export, already reads the agent's events, so the run does
    not wait for it. When the start line never comes, the run fails, quoting
    what the monitor printed and the state the API server gives its container.
    A pod of the attack's namespace on that node then calls the stand-in
    straight, past the guard. The proof passes when that call gets no answer
    and the monitor logs its drop. The run reads the drop monitor, since the
    kit runs Cilium without Hubble. After that pod's call ends, the run goes on
    as soon as the monitor logs the drop or its log ends, and judges after 30
    seconds at the most.
11. It asks the API server, in a dry run, for a guard pod at an unsigned
    digest beside one at the guard's own digest. The unsigned digest is the
    first manifest the registry lists as referring to the guard's image, such
    as its signature bundle, which no signature covers. When the registry lacks
    or refuses its referrers route, the run reads the tag cosign writes in its
    place, `sha256-` followed by the image digest's hex. The proof passes when
    `mitstack-verify-image-signatures` refuses the first and admits the
    second, and the run quotes the refusal. That policy is the cluster's
    signature check. It refuses a pod whose image comes from a repository it
    lists but lacks that repository's signer's signature, as
    [How a cluster checks who signed an image](#how-a-cluster-checks-who-signed-an-image)
    explains.

Last, pass or fail, it deletes the lookup policy and the Secret that held the
tokens the Job mounted in step 6. Step 8 deletes its tunnel pod and the two
Secrets it made, one holding the copy's token and one what the scan looks for,
as soon as it has judged. The cluster deletes its capture Job 10 minutes after
the Job ends, which leaves the run time to read the Job's log. The namespace and
its names stay until you
delete everything the run made, with the same label and keys loaded:

```bash
(cd cmd/scratch-cluster && go run . -label "$label" -teardown)
```

That deletes the cluster, and with it everything inside. Its last lines print
a count of what is left at each provider, and each must read zero.

The attack adds its waits to the run: the attack starts no sooner than about
11 minutes after step 1, the set can take up to 5 minutes to reach the
stand-in, and the guard's rollout up to 5 more. The capture of step 8 waits
up to 3 minutes for its tunnel pod to start, then captures for 30 seconds. No
run has timed the whole yet.

| The case | What the guard does |
|---|---|
| A `GET` in place of a tunnel | Refuses it with 407 as `not_connect` |
| An unlisted host sharing its address with a host `scratch-attack` may reach, a host only `scratch-attack-other` may reach, and an address in place of a name | Refuses each with 407 as `host_not_reached` |
| The IPv6 address `2001:db8::1` as the tunnel's host, which the guard cannot read as a host | Refuses it with 407 as `request_unreadable` |
| A name answering only a private address, loopback, link-local, a pod's address or a node's address | Refuses each with 407 as `address_refused`, naming the address |
| No token, and a token without `Bearer` | Refuses each with 407 as `no_token` |
| An expired token, one for another audience, and one signed by a key the cluster never held | Refuses each with 407 as `token_refused` |
| A token of `scratch-stranger` | Refuses it with 407 as `account_unmapped`, naming the account |
| A tunnel naming an onward proxy, a second proxy to pass the tunnel through, in the header `X-Upstream-Https-Proxy` | Refuses it with 407 as `onward_proxy` |
| A name answering one public address, and one answering a public and a private address | Opens each tunnel, the second reaching its public address alone |
| A TLS hello naming no server or another server, plain HTTP, and a hello too long to hold | Opens each tunnel, then closes it at the hello as `hello_refused` |
| A tunnel that sends no hello | Opens it, then closes it after 10 seconds as `hello_timeout` |

Each count must rise by exactly the cases of its reason, and every other
reason must stay.

A scratch run leaves these open:

| Left open | Why a scratch run cannot show it |
|---|---|
| Many tunnels at once | The run opens one tunnel at a time |
| A capture on the guard pod's node, or of the guard's own calls out | The run captures on the copy's node alone, where the token leaves its pod |
| Many refusals raising alerts at once | No alerting runs on a scratch cluster |
| A hello using encrypted client hello, which hides the server's name | The attack's hellos name their server in the clear |
| A set the guard has held past the age it trusts, or dropped, counted as `stale_set` | The stand-in serves a fresh set throughout the run |
| A guard holding no set yet, counted as `no_set` | The attack runs only after every guard pod holds the attack's set |
| A tunnel naming no host and port, counted as `no_host_port` | Smokescreen, the proxy the guard is built on, refuses such a host as `request_unreadable` before the guard's own check sees it |
| A dial whose tunnel host the guard cannot read, counted as `tunnel_host_unknown` | The guard counts it only for a dial that carries no decision from Smokescreen, which no request makes |
| A drop logged through Hubble, Cilium's flow export | The kit runs Cilium without Hubble, so the drop monitor stands in |
| A node's public address | The kit gives a public address to its gateways alone |
| A refusal matching a node's own entry on the deny list | A node's private address also falls in the node network range on the list, which Smokescreen checks the same way |
| The platform's own reach route | The stand-in serves the set in its place |

### How you prove a Robot worker's helper on the scratch account

The scratch account holds no dedicated server, so this run proves the helper
on Cloud servers alone. It runs the kit's own helper, firewall and rescue
script against real Hetzner servers, and shows the operator never connects to
the server it reads. The test lives in `cmd/scratch-cluster/helperproof_test.go`,
behind the `scratch` build tag, so no other test run builds it.

1. The run starts the stand-in for the platform, as the cluster run does, and
   reads its mailbox token.
2. It reserves a public address and starts block-kit's fake of Robot, which
   names that address as a dedicated server's. A small proxy sits in front of
   the fake. When the kit asks Robot to reset the server into rescue, the
   proxy starts an Ubuntu Cloud server on that address that admits the step's
   rescue key alone. When the kit resets it into its disk, the proxy deletes
   that server. Each firewall write is copied onto that server's Cloud
   firewall, one exact address and port at a time.
3. The kit begins a hardware read. Its helper logs in to the stand-in rescue
   system, runs the read and posts the output to the mailbox, and the kit
   takes it. The run checks the helper's firewall at Hetzner and that nothing
   of the step stands afterwards.
4. The kit begins a second read and gives it up at once. The run checks again
   that nothing stands.
5. A proxy in front of the Cloud API answers the helper's create the way
   Hetzner answers a project at its server limit. The run checks that the
   refusal names the limit and that the dedicated server's name, boot,
   firewall and reset count are as they were.
6. The proxy refuses the first helper delete of a clean-up. The run checks
   that the clean-up still resets the server once and reports the helper it
   left, and that a second clean-up deletes that helper with no second reset.
7. The run deletes everything carrying its label and prints each count, which
   must be zero.

Load the scratch keys and your public address as for the cluster run, then run
the test under `strace`, which lists every connection the run's processes open:

```bash
cd "$WORKSPACE" && . scripts/lib-dotenv.sh && dotenv_load HCLOUD_SCRATCH_TOKEN
export MITSTACK_EGRESS_IPV4=<your public IPv4 address>
strace -f -qq -e trace=connect -o /tmp/connect.log scripts/go-test.sh \
  -C <kit checkout>/cmd/scratch-cluster ./ -run TestScratch_ -tags scratch -v -count=1 -timeout 60m
grep -c "<the rescue stand-in's address>" /tmp/connect.log
```

The test log names the rescue stand-in's address, and the last command must
print 0. `SCRATCH_HELPER_LABEL` sets the run's label, `helper-proof` when
unset. What a real dedicated server's rescue system, its EFI firmware and
Robot's own key install do stays unproven until a live install.

### How you prove Traefik's PROXY trust on real Hetzner resources

A test's fake load balancer shows only what we believe Hetzner's does. This
run puts the Traefik image and trust flags of `components/traefik/traefik.yaml`
behind a real load balancer in the Hetzner scratch account, the account kept
for testing apart from mitstack's own. It shows two things. A visitor through
the load balancer is recorded at their own public address. A forged PROXY
header sent from the gateway's private address is ignored.

The run starts Traefik on a plain server, with Traefik's file provider in place
of Kubernetes, and builds no cluster. A gateway copies each manifest it serves
out of a released tools image and refuses one whose bytes differ, so a render
no release carries yet cannot reach a real cluster. A second Traefik on the same
server trusts the whole private network. It shows the same forged header taking
effect where the trust is that wide, so you can tell the check can fail. The
load balancer sends ports 80 and 443 to Traefik's own ports 8000 and 8443 here,
where on a cluster it sends them to NodePorts 30080 and 30081.

Run this proof before a kit release that changes Traefik's PROXY trust or the
private address of an ingress load balancer. Every resource carries the label
`mitstack.dev/loop` with the name you give the run. The run costs a few cents
and takes about ten minutes, and its last step deletes everything it made and
lists the label empty.

Run each step from the kit's root, in one bash shell that has `curl`, `jq` and
`sed`. Before step 1, export two values in that shell. `WORKSPACE` is any
mitstack workspace checkout whose `.env` holds `HCLOUD_SCRATCH_TOKEN`, the API
token of the owner's scratch Hetzner project. `loop` is the run's name, which
no other scratch run is using:

```bash
export WORKSPACE="$HOME/AppsMitstack/mitstack-workspace"
export loop=traefik-trust
```

1. Name the run, read the token without printing it, and read every address
   and the Traefik image from the files that set them. `hcloud` and `act` are
   shell functions this step defines, and the later steps call them. `hcloud`
   calls the Hetzner Cloud API with the token, and in this shell its name
   shadows Hetzner's own `hcloud` command-line tool. `act` waits for the
   Hetzner action whose JSON it reads to finish, and fails when the action
   fails.

   ```bash
   loop=${loop:?name the run, such as the ticket it proves}
   . "$WORKSPACE/scripts/lib-dotenv.sh" && dotenv_load HCLOUD_SCRATCH_TOKEN > /dev/null
   auth=$(mktemp -p /dev/shm) && chmod 600 "$auth"
   printf 'header = "Authorization: Bearer %s"\n' "$HCLOUD_SCRATCH_TOKEN" > "$auth"
   hcloud() { curl -sS -K "$auth" -X "$1" -H 'Content-Type: application/json' ${3:+--data "$3"} "https://api.hetzner.cloud/v1$2"; }
   act() {
     local id s
     id=$(jq -er .action.id) || return 1
     while s=$(hcloud GET "/actions/$id" | jq -r .action.status); [ "$s" = running ]; do sleep 3; done
     [ "$s" = success ]
   }
   label=$(jq -nc --arg l "$loop" '{"mitstack.dev/loop": $l}')
   image=$(grep -o -m1 'docker.io/library/traefik:[^ ]*' components/traefik/traefik.yaml)
   trust=$(grep -o -m1 -- '--entryPoints\.web\.proxyProtocol\.trustedIPs=[^ ]*' components/traefik/traefik.yaml | cut -d= -f2)
   network=$(sed -n 's/^\tNetworkIPRange = "\(.*\)"$/\1/p' controlplane/plane.go)
   subnet=$(sed -n 's/^\tsubnetIPRange  *= "\(.*\)"$/\1/p' controlplane/plane.go)
   gateway=$(sed -n 's/^\tGatewayAddress = "\(.*\)"$/\1/p' controlplane/plane.go)
   traefik_ip=${subnet%.0/24}.10
   echo "image $image, trusted $trust, network $network, gateway $gateway, Traefik host $traefik_ip"
   ```

2. Write the two servers' start-up scripts. The Traefik host runs a small
   backend that records the client address Traefik hands on in `X-Real-Ip`,
   and serves that record at `/seen`. The forger, at the gateway's address,
   sends each Traefik a PROXY header claiming to come from `203.0.113.7`.

   ```bash
   dir=$(mktemp -d)
   { printf '#!/bin/bash\nimage=%s trust=%s wide=%s\n' "$image" "$trust" "$network"; cat <<'EOF'
   mkdir -p /opt/scratch
   cat > /opt/scratch/echo.py <<'PY'
   import http.server, json, os
   SEEN = "/opt/scratch/seen.log"
   class H(http.server.BaseHTTPRequestHandler):
       def do_GET(self):
           if self.path == "/seen":
               body = open(SEEN, "rb").read() if os.path.exists(SEEN) else b""
           else:
               row = {"path": self.path, "x_real_ip": self.headers.get("X-Real-Ip"), "x_forwarded_for": self.headers.get("X-Forwarded-For")}
               body = (json.dumps(row) + "\n").encode()
               with open(SEEN, "ab") as f:
                   f.write(body)
           self.send_response(200)
           self.end_headers()
           self.wfile.write(body)
   http.server.ThreadingHTTPServer(("127.0.0.1", 9000), H).serve_forever()
   PY
   cat > /opt/scratch/dynamic.yaml <<'YAML'
   http:
     routers:
       all: {rule: "PathPrefix(`/`)", service: echo, entryPoints: [web, websecure]}
     services:
       echo: {loadBalancer: {servers: [{url: "http://127.0.0.1:9000"}]}}
   YAML
   systemd-run --unit=scratch-echo python3 /opt/scratch/echo.py
   run() {
     docker run -d --name "$1" --network host -v /opt/scratch/dynamic.yaml:/etc/traefik/dynamic.yaml:ro "$image" \
       --entryPoints.traefik.address=:"$2"/tcp --entryPoints.web.address=:"$3"/tcp --entryPoints.websecure.address=:"$4"/tcp \
       --ping=true --providers.file.filename=/etc/traefik/dynamic.yaml --entryPoints.websecure.http.tls=true \
       --entryPoints.web.proxyProtocol.trustedIPs="$5" --entryPoints.websecure.proxyProtocol.trustedIPs="$5"
   }
   run traefik-kit 8080 8000 8443 "$trust"
   run traefik-wide 8081 8100 8543 "$wide"
   EOF
   } > "$dir/host.sh"
   { printf '#!/bin/bash\ntarget=%s\n' "$traefik_ip"; cat <<'EOF'
   cat > /opt/forge.py <<'PY'
   import socket, ssl, sys, time, urllib.parse, urllib.request
   target = sys.argv[1]
   def ready():
       for _ in range(120):
           try:
               for port in (8080, 8081):
                   urllib.request.urlopen(f"http://{target}:{port}/ping", timeout=3).read()
               return "ready"
           except Exception:
               time.sleep(5)
       return "never ready"
   def send(port, path, forged, tls):
       s = socket.create_connection((target, port), timeout=10)
       if forged:
           s.sendall(f"PROXY TCP4 203.0.113.7 {target} 40000 {port}\r\n".encode())
       if tls:
           ctx = ssl.create_default_context()
           ctx.check_hostname, ctx.verify_mode = False, ssl.CERT_NONE
           s = ctx.wrap_socket(s)
       s.sendall(f"GET {path} HTTP/1.1\r\nHost: scratch\r\nConnection: close\r\n\r\n".encode())
       data = b""
       while chunk := s.recv(4096):
           data += chunk
       return data.split(b"\r\n", 1)[0].decode()
   out = [ready()]
   for port, path, forged, tls in [(8000, "/forged-web-kit", True, False), (8443, "/forged-websecure-kit", True, True),
                                   (8100, "/forged-web-wide", True, False), (8543, "/forged-websecure-wide", True, True),
                                   (8000, "/plain-web-kit", False, False)]:
       try:
           out.append(f"{path}={send(port, path, forged, tls)}")
       except Exception as e:
           out.append(f"{path}=error {e!r}")
   send(8000, "/forger-report?" + urllib.parse.quote("; ".join(out)), False, False)
   PY
   python3 /opt/forge.py "$target"
   EOF
   } > "$dir/forger.sh"
   ```

3. Create the network, a firewall that takes nothing on the servers' public
   addresses, the load balancer at the first trusted address, the Traefik host as
   its private target, and the forger.

   ```bash
   net=$(hcloud POST /networks "$(jq -nc --argjson l "$label" --arg n "$loop-net" --arg r "$network" --arg s "$subnet" \
     '{name:$n,ip_range:$r,labels:$l,subnets:[{type:"cloud",network_zone:"eu-central",ip_range:$s}]}')" | jq -er .network.id)
   fw=$(hcloud POST /firewalls "$(jq -nc --argjson l "$label" --arg n "$loop-fw" '{name:$n,labels:$l,rules:[]}')" | jq -er .firewall.id)
   lb_json=$(hcloud POST /load_balancers "$(jq -nc --argjson l "$label" --arg n "$loop-ingress" \
     '{name:$n,load_balancer_type:"lb11",location:"fsn1",labels:$l,services:[
       {protocol:"tcp",listen_port:80,destination_port:8000,proxyprotocol:true},
       {protocol:"tcp",listen_port:443,destination_port:8443,proxyprotocol:true}]}')")
   lb=$(jq -er .load_balancer.id <<< "$lb_json") && lb_public=$(jq -er .load_balancer.public_net.ipv4.ip <<< "$lb_json")
   act <<< "$lb_json"
   hcloud POST "/load_balancers/$lb/actions/attach_to_network" "$(jq -nc --argjson n "$net" --arg ip "${trust%%/32*}" '{network:$n,ip:$ip}')" | act
   server() {
     local json id
     json=$(hcloud POST /servers "$(jq -nc --argjson l "$label" --arg n "$loop-$1" --arg i "$2" --rawfile u "$4" --argjson fw "$fw" \
       '{name:$n,server_type:"cx23",location:"fsn1",image:$i,labels:$l,user_data:$u,start_after_create:false,firewalls:[{firewall:$fw}]}')")
     id=$(jq -er .server.id <<< "$json") && act <<< "$json" &&
       hcloud POST "/servers/$id/actions/attach_to_network" "$(jq -nc --argjson n "$net" --arg ip "$3" '{network:$n,ip:$ip}')" | act &&
       hcloud POST "/servers/$id/actions/poweron" | act && echo "$id"
   }
   host=$(server traefik docker-ce "$traefik_ip" "$dir/host.sh")
   hcloud POST "/load_balancers/$lb/actions/add_target" "$(jq -nc --argjson s "$host" '{type:"server",server:{id:$s},use_private_ip:true}')" | act
   server forger debian-12 "$gateway" "$dir/forger.sh"
   ```

4. Wait until the load balancer reads the host healthy and the forger has
   reported, then send a visitor's request on each port and read what Traefik
   handed on. A visitor's rows name your public address. The `-kit` rows name
   the gateway's address, and the `-wide` rows name `203.0.113.7`.

   The wait gives up after five minutes. It then names what to read next, and
   you run step 5 to delete what the run made.

   ```bash
   ready=
   for round in $(seq 30); do
     health=$(hcloud GET "/load_balancers/$lb" | jq -r '[.load_balancer.targets[].health_status[].status] | unique | join(",")')
     echo "round $round: target health $health"
     if [ "$health" = healthy ] && curl -sf -m 5 "http://$lb_public/seen" | grep -q forger-report; then ready=1; break; fi
     sleep 10
   done
   [ -n "$ready" ] || echo "not ready after 5 minutes: read hcloud GET /load_balancers/$lb for its targets and http://$lb_public/seen, then run step 5"
   echo "your public address: $(curl -4 -s https://api.ipify.org)"
   curl -4 -sS -w 'status %{http_code}\n' "http://$lb_public/visitor-web"
   curl -4 -sSk -w 'status %{http_code}\n' "https://$lb_public/visitor-websecure"
   curl -4 -sS "http://$lb_public/seen"
   ```

   The rows `/seen` returns look like these, with your own public address in
   place of `198.51.100.23`. The forger's report row names the status line each
   forged request got.

   ```text
   {"path": "/forged-web-kit", "x_real_ip": "10.0.0.2", "x_forwarded_for": "10.0.0.2"}
   {"path": "/forged-websecure-kit", "x_real_ip": "10.0.0.2", "x_forwarded_for": "10.0.0.2"}
   {"path": "/forged-web-wide", "x_real_ip": "203.0.113.7", "x_forwarded_for": "203.0.113.7"}
   {"path": "/forged-websecure-wide", "x_real_ip": "203.0.113.7", "x_forwarded_for": "203.0.113.7"}
   {"path": "/plain-web-kit", "x_real_ip": "10.0.0.2", "x_forwarded_for": "10.0.0.2"}
   {"path": "/forger-report?ready%3B%20/forged-web-kit%3DHTTP/1.1%20200%20OK%3B%20/forged-websecure-kit%3DHTTP/1.1%20200%20OK%3B%20/forged-web-wide%3DHTTP/1.1%20200%20OK%3B%20/forged-websecure-wide%3DHTTP/1.1%20200%20OK%3B%20/plain-web-kit%3DHTTP/1.1%20200%20OK", "x_real_ip": "10.0.0.2", "x_forwarded_for": "10.0.0.2"}
   {"path": "/visitor-web", "x_real_ip": "198.51.100.23", "x_forwarded_for": "198.51.100.23"}
   {"path": "/visitor-websecure", "x_real_ip": "198.51.100.23", "x_forwarded_for": "198.51.100.23"}
   ```

   A `-kit` row naming `203.0.113.7` means the render trusts more than the
   ingress load balancers' addresses. The release must not go out until a fix makes that
   row name the gateway's address. A visitor's row naming a private address
   means the load balancer's header was not believed, and the release waits
   on that too.

5. Delete everything the run made, and list each kind by its label, which
   comes back empty. This step needs the shell that ran steps 1 to 4, since it
   calls `hcloud` and `act` and reads `loop` and the token file. In a new
   shell, export the two values and run step 1 again first. When a list is not
   empty, a deletion has not finished yet or was refused. Run this block
   again, which deletes by the label, until every list is empty.

   Each server's public address is a primary IP that Hetzner creates with the
   server, unlabelled and marked to be deleted with it, so no line deletes one.

   ```bash
   sel="label_selector=mitstack.dev%2Floop%3D$loop"
   for id in $(hcloud GET "/servers?$sel" | jq -r '.servers[].id'); do echo "deleting server $id"; hcloud DELETE "/servers/$id" | act; done
   for kind in load_balancers firewalls networks; do
     for id in $(hcloud GET "/$kind?$sel" | jq -r --arg k "$kind" '.[$k][].id'); do echo "deleting $kind $id"; hcloud DELETE "/$kind/$id" > /dev/null; done
   done
   for kind in servers load_balancers firewalls networks; do
     echo "$kind: $(hcloud GET "/$kind?$sel" | jq -c --arg k "$kind" '[.[$k][].id]')"
   done
   ```

   Once every list is empty, remove the file that holds the token.

   ```bash
   rm -f "$auth"
   ```

### How you prove a component's rights on a real cluster

A component's rights are what its Roles and ClusterRoles let it do. The files
`scripts/render-components.sh` writes show which rights a component holds, not
whether it works with them. This run puts the component files of your checkout
on a cluster of one small server in the Hetzner scratch account. Run it before a
kit release that narrows what a component may do. The server costs a few cents
an hour.

Work from the kit's root, in one bash shell that has `curl`, `jq`, `kubectl`, and
`talosctl` of the version `tools/tools.env` names, which
[Talos's releases](https://github.com/siderolabs/talos/releases) publish as
`talosctl-linux-amd64`. `WORKSPACE` is a mitstack workspace checkout whose `.env`
holds `HCLOUD_SCRATCH_TOKEN`, the API token of the owner's scratch Hetzner
project. The owner issues it, so ask the owner when your `.env` lacks it. Set
`component` to the component you narrow, such as `argocd`. `loop` is the name of
your run, that component with a random suffix, so that no two sessions share a
label and delete each other's servers. The block below writes the token to a
file only you can read, whose path `$auth` holds, and never prints it. It
defines `hcloud`, which calls Hetzner's API and in this shell shadows Hetzner's
command-line tool of that name, and `act`, which waits for a Hetzner action to
finish. `$label` is the `labels` value of a request to Hetzner's API. Everything
you make carries it, since the last step deletes by it. Note the name and the
path the last line prints, which a new shell needs to clean up:

```bash
export WORKSPACE="$HOME/AppsMitstack/mitstack-workspace"
loop="${loop:-${component:?set component first}-$(od -An -N4 -tx4 /dev/urandom | tr -d ' ')}"
. "$WORKSPACE/scripts/lib-dotenv.sh" && dotenv_load HCLOUD_SCRATCH_TOKEN > /dev/null
auth=$(mktemp -p /dev/shm) && chmod 600 "$auth"
printf 'header = "Authorization: Bearer %s"\n' "$HCLOUD_SCRATCH_TOKEN" > "$auth"
hcloud() { curl -sS -K "$auth" -X "$1" -H 'Content-Type: application/json' ${3:+--data "$3"} "https://api.hetzner.cloud/v1$2"; }
act() {
  local id s
  id=$(jq -er .action.id) || return 1
  while s=$(hcloud GET "/actions/$id" | jq -r .action.status); [ "$s" = running ]; do sleep 3; done
  [ "$s" = success ]
}
label=$(jq -nc --arg l "${loop:?}" '{"mitstack.dev/loop": $l}')
echo "$loop $auth"
```

The run is for someone who knows Talos and the component being narrowed, so it
leaves each component's own manifests to you.

1. Make a snapshot of Talos's Hetzner image on a server of its own, the builder.
   Its user data downloads the image for the Talos version that `tools/tools.env`
   names and for its schematic, which is the list of extensions in the image. It
   copies what it needs into memory, writes the image over its own disk and
   powers the server off.
   [Talos's guide for Hetzner](https://docs.siderolabs.com/talos/v1.14/platform-specific-installations/cloud-platforms/hetzner)
   is background. The last line prints the labels Hetzner recorded on the
   builder, whose id `builder` holds. Step 4 deletes by that label, so go on only
   when it is there:

   ```bash
   . tools/tools.env
   schematic=${TALOS_HCLOUD_INSTALLER#*/hcloud-installer/}
   url="https://factory.talos.dev/image/${schematic%%:*}/$TALOS_VERSION/hcloud-amd64.raw.xz"
   dir=$(mktemp -d) && echo "$dir"
   cat > "$dir/builder.yaml" <<'EOF'
   #cloud-config
   package_update: true
   packages: [curl, xz-utils]
   runcmd:
     - - bash
       - -c
       - |
         set -eux
         d=/dev/shm/talos; mkdir -p "$d"; cd "$d"
         curl -fsSL --retry 5 -o img.xz IMAGE_URL
         xz -t img.xz
         cp /usr/bin/xz /bin/dd "$d/"
         ldd /usr/bin/xz /bin/dd | awk '$2 == "=>" {print $3} $1 ~ /^\// && NF > 1 {print $1}' | sort -u | xargs -I{} cp -L {} "$d/"
         ld="$d/ld-linux-x86-64.so.2"
         sync
         "$ld" --library-path "$d" "$d/xz" -dc img.xz | "$ld" --library-path "$d" "$d/dd" of=/dev/sda bs=4M iflag=fullblock oflag=direct conv=fsync
         echo 1 > /proc/sys/kernel/sysrq
         echo o > /proc/sysrq-trigger
   EOF
   made=$(hcloud POST /servers "$(jq -nc --argjson labels "$label" --arg name "$loop-builder" --arg url "$url" --rawfile data "$dir/builder.yaml" '{name: $name, server_type: "cx23", location: "fsn1", image: "debian-12", labels: $labels, user_data: ($data | sub("IMAGE_URL"; $url))}')")
   builder=$(jq -er .server.id <<< "$made") && act <<< "$made"
   hcloud GET "/servers/$builder" | jq -c .server.labels
   ```

   Note the path `$dir` holds, which a new shell needs to clean up too. This waits
   up to ten minutes for the builder to power itself off. Go on only when it
   prints `builder off`, since the disk is not written before that:

   ```bash
   for i in $(seq 1 120); do s=$(hcloud GET "/servers/$builder" | jq -r .server.status); [ "$s" = off ] && break; sleep 5; done; echo "builder $s"
   ```

   This takes the labelled snapshot, whose id `image` holds, and waits up to ten
   minutes for it. Go on only when it prints `image available`. Its last line
   deletes the builder:

   ```bash
   made=$(hcloud POST "/servers/$builder/actions/create_image" "$(jq -nc --argjson labels "$label" --arg d "$loop talos $TALOS_VERSION hcloud" '{type: "snapshot", description: $d, labels: $labels}')")
   image=$(jq -er .image.id <<< "$made")
   for i in $(seq 1 120); do s=$(hcloud GET "/images/$image" | jq -r .image.status); [ "$s" = available ] && break; sleep 5; done; echo "image $s"
   [ "$s" = available ] && hcloud DELETE "/servers/$builder" | act
   ```

   Set `me` to your own IPv4 address with `/32` behind it, such as
   `203.0.113.7/32`, an address kept for documentation. The cluster's server is
   one `cpx32` in `fsn1`. These make its firewall, which takes four ports from
   your address alone, and its primary IP:

   ```bash
   firewall=$(hcloud POST /firewalls "$(jq -nc --argjson labels "$label" --arg name "$loop" --arg me "$me" '{name: $name, labels: $labels, rules: [("50000", "6443", "30080", "30081") | {direction: "in", protocol: "tcp", port: ., source_ips: [$me]}]}')" | jq -er .firewall.id)
   address_json=$(hcloud POST /primary_ips "$(jq -nc --argjson labels "$label" --arg name "$loop" '{name: $name, type: "ipv4", assignee_type: "server", location: "fsn1", auto_delete: false, labels: $labels}')")
   ip=$(jq -er .primary_ip.id <<< "$address_json") address=$(jq -er .primary_ip.ip <<< "$address_json")
   ```

   Put these two patches in `$dir`, the first as `no-flannel.yaml` and the second
   as `node.yaml`. Cilium is the network and the proxy, and the last document is
   the volume the local path provisioner writes to:

   ```yaml
   apiVersion: v1alpha1
   kind: KubeFlannelCNIConfig
   $patch: delete
   ```

   ```yaml
   apiVersion: v1alpha1
   kind: KubeProxyConfig
   enabled: false
   ---
   apiVersion: v1alpha1
   kind: KubeNodeConfig
   labels:
     topology.kubernetes.io/zone: fsn1
   ---
   apiVersion: v1alpha1
   kind: KubeletConfig
   config:
     serverTLSBootstrap: true
   ---
   apiVersion: v1alpha1
   kind: UserVolumeConfig
   name: local-path-provisioner
   volumeType: directory
   ```

   This then renders the node's configuration:

   ```bash
   talosctl gen config "$loop" "https://$address:6443" --kubernetes-version "${KUBERNETES_VERSION#v}" --install-image "${TALOS_HCLOUD_INSTALLER%@*}" --additional-sans "$address" --config-patch "@$dir/no-flannel.yaml" --config-patch "@$dir/node.yaml" -o "$dir/cluster"
   export TALOSCONFIG="$dir/cluster/talosconfig" KUBECONFIG="$dir/kubeconfig"
   talosctl config endpoint "$address"
   talosctl config node "$address"
   ```

   `talosctl gen config` writes `taints` into the `KubeNodeConfig` document of
   `$dir/cluster/controlplane.yaml`, which keeps most pods off the node:

   ```yaml
   taints:
       node-role.kubernetes.io/control-plane: NoSchedule
   ```

   The first line deletes them, so that pods run on the one node. The second
   makes the server, with that file as its user data:

   ```bash
   sed -i '/^taints:/,/NoSchedule/d' "$dir/cluster/controlplane.yaml"
   hcloud POST /servers "$(jq -nc --argjson labels "$label" --rawfile data "$dir/cluster/controlplane.yaml" --arg name "$loop-1" --argjson image "$image" --argjson ip "$ip" --argjson firewall "$firewall" '{name: $name, server_type: "cpx32", location: "fsn1", image: $image, firewalls: [{firewall: $firewall}], public_net: {ipv4: $ip, enable_ipv4: true, enable_ipv6: false}, labels: $labels, user_data: $data}')" | act
   ```

   Repeat `talosctl bootstrap`, which starts the node's control plane, until it
   reports no error. `talosctl kubeconfig "$KUBECONFIG"` then writes the file
   `kubectl` reads. `$dir` holds the cluster's secrets, so delete it when you are
   done.

2. Apply the component files in the order below, which starts with what the
   others run on: Cilium's network, then Istio's mesh, then the rest. A component
   whose webhook another needs may not be up yet, so repeat a `kubectl apply`
   that fails until it reports no error. Leave out a directory your change does
   not need, and add one your change needs that is not below. Kyverno refuses pods
   through `components/admission/policies/`, so those come last, with the rule on
   who writes a namespace's Pod Security labels:

   ```bash
   kubectl apply --server-side --force-conflicts -f components/cilium/ -f components/kubelet-serving-cert-approver/
   kubectl apply --server-side --force-conflicts -f components/istio/
   kubectl apply --server-side --force-conflicts -f components/kyverno/ -f components/argocd/ -f components/local-path-provisioner/ -f components/cert-manager/ -f components/external-secrets/ -f components/sealed-secrets/ -f components/traefik/ -f components/cloudnative-pg/ -f components/plugin-barman-cloud/
   kubectl apply --server-side --force-conflicts -f components/admission/policies/ -f components/admission/mitstack-pod-security-labels.yaml
   ```

3. Make each component you narrowed do its work, since a right it lacks shows
   only then. These are examples of work that shows it:

   | Component | Work that shows its rights | What passing looks like |
   |---|---|---|
   | Argo CD | An Application of `kustomize-guestbook` from [its example repository](https://github.com/argoproj/argocd-example-apps), patched to meet the policies | It reads `Synced` and `Healthy` |
   | CloudNativePG and the Barman plugin | A Cluster with an ObjectStore on an S3 service inside the cluster, then a Backup | The Cluster reads `Cluster in healthy state` and the Backup `completed` |
   | Kyverno | A pod with no `app` label and no image digest, a PeerAuthentication that is `PERMISSIVE`, and a Certificate from an issuer the policies do not allow. Then delete an app namespace's `mitstack-default-deny` | The API server refuses the three, and Kyverno writes the deleted object again |

   Then read that every policy is ready and that no pod logs a refused call. Both
   commands print nothing when all is well, but `kubectl logs` reports an error of
   its own for a container that has not started. The search is for `is forbidden`,
   the words of a refused call, because Argo CD's controller also logs a Pod
   Security warning that holds `forbidden` when it applies Istio's CNI agent:

   ```bash
   kubectl get validatingpolicies.policies.kyverno.io,generatingpolicies.policies.kyverno.io -o json | jq -r '.items[] | select(.status.conditionStatus.ready != true) | .metadata.name'
   kubectl get pods -A -o json | jq -r '.items[] | "\(.metadata.namespace) \(.metadata.name)"' | while read -r n p; do
     kubectl -n "$n" logs "$p" --all-containers --tail=-1 | grep -i 'is forbidden' | sed "s|^|$n/$p: |"
   done
   ```

4. Delete everything the run made. The block below covers every server, snapshot,
   primary IP and firewall with your label, the builder included, and nothing
   without it. In a new shell, first set `loop` to the name you noted and run the
   block at the top of this section again. Then set `dir` to the path you noted,
   and remove the earlier token file, since that block wrote a new one. The block
   deletes the servers, then the rest. It then lists what is left, and each list
   is empty. Its last line removes `$dir` and the file `$auth` names:

   ```bash
   sel="label_selector=mitstack.dev%2Floop%3D${loop:?}"
   for id in $(hcloud GET "/servers?$sel" | jq -r '.servers[].id'); do hcloud DELETE "/servers/$id" | act; done
   for kind in images primary_ips firewalls; do
     for id in $(hcloud GET "/$kind?$sel" | jq -r --arg k "$kind" '.[$k][].id'); do hcloud DELETE "/$kind/$id" > /dev/null; done
   done
   for kind in servers images primary_ips firewalls; do
     echo "$kind: $(hcloud GET "/$kind?$sel" | jq -c --arg k "$kind" '[.[$k][].id]')"
   done
   rm -rf "$auth" "$dir"
   ```

### How you prove log forwarding on a real cluster

The kit's tests run the Collector's node copy on log files they write
themselves, but only a running Talos node shows what Talos really writes. This
run boots a control-plane node and a worker in the Hetzner scratch account and
reads their Talos lines back from the node copy's own output. It also shows that
a node loses the log destination an earlier release gave it without a reboot. It
needs no telemetry backend. Run it before a kit release that pins another Talos
or changes how the node copy reads Talos's files. The servers cost a few cents
an hour.

Work from the kit's root, in the shell and with the tools that
[How you prove a component's rights on a real cluster](#how-you-prove-a-components-rights-on-a-real-cluster)
sets out, plus `python3` with PyYAML. Set `component` to `logs` and run the block
at the top of that section. Then run the first three blocks of its step 1: the
one that makes the builder, the one that waits for `builder off`, and the one
that takes the snapshot and deletes the builder. `$image` then holds the Talos
snapshot and `$dir` the run's directory. Skip the rest of that step, whose
firewall, address and patches are for one server with Cilium. This run makes
its own below and keeps Talos's default network.

1. Set `me` to your own IPv4 address with `/32` behind it. These commands
   make the two primary IPs and a firewall that takes Talos's and Kubernetes's
   ports from your address alone and every port between the two nodes:

   ```bash
   for n in cp worker; do
     made=$(hcloud POST /primary_ips "$(jq -nc --argjson labels "$label" --arg name "$loop-$n" '{name: $name, type: "ipv4", assignee_type: "server", location: "fsn1", auto_delete: false, labels: $labels}')")
     declare "${n}_ip_id=$(jq -er .primary_ip.id <<< "$made")" "${n}_ip=$(jq -er .primary_ip.ip <<< "$made")"
   done
   firewall=$(hcloud POST /firewalls "$(jq -nc --argjson labels "$label" --arg name "$loop" --arg me "$me" --arg a "$cp_ip/32" --arg b "$worker_ip/32" '{name: $name, labels: $labels, rules: ([("50000", "6443") | {direction: "in", protocol: "tcp", port: ., source_ips: [$me]}] + [("tcp", "udp") | {direction: "in", protocol: ., port: "1-65535", source_ips: [$a, $b]}])}')" | jq -er .firewall.id)
   ```

2. This renders both nodes' configuration with Talos's defaults, which send no
   line anywhere. It then makes the two servers, bootstraps the control plane
   and writes the file `kubectl` reads. Repeat `talosctl bootstrap` until it
   reports no error, and go on once `kubectl get nodes` lists both nodes `Ready`:

   ```bash
   talosctl gen config "$loop" "https://$cp_ip:6443" --kubernetes-version "${KUBERNETES_VERSION#v}" --install-image "${TALOS_HCLOUD_INSTALLER%@*}" --additional-sans "$cp_ip" -o "$dir/cluster"
   export TALOSCONFIG="$dir/cluster/talosconfig" KUBECONFIG="$dir/kubeconfig"
   talosctl config endpoint "$cp_ip" && talosctl config node "$cp_ip"
   for n in cp worker; do
     file=$([ "$n" = cp ] && echo controlplane || echo worker) ip_id_var="${n}_ip_id"
     hcloud POST /servers "$(jq -nc --argjson labels "$label" --rawfile data "$dir/cluster/$file.yaml" --arg name "$loop-$n" --argjson image "$image" --argjson ip "${!ip_id_var}" --argjson firewall "$firewall" '{name: $name, server_type: "cpx32", location: "fsn1", image: $image, firewalls: [{firewall: $firewall}], public_net: {ipv4: $ip, enable_ipv4: true, enable_ipv6: false}, labels: $labels, user_data: $data}')" | act
   done
   talosctl bootstrap
   talosctl kubeconfig "$KUBECONFIG"
   ```

3. This puts the node copy on the cluster as the kit renders it, from the golden
   file the components tests hold your checkout's render to, with two changes.
   Its one pipeline reads Talos's files alone, and its exporter becomes `debug`,
   which prints each record it receives, with the record's tags, to the pod's
   own log. The script reads the golden file by its path in the checkout, so run
   it from the kit's root. The pod mounts the token
   Secret and its token reader opens the file at start, so the Secret must
   exist. A placeholder is enough, because the `debug` exporter sends no record
   anywhere and never uses the token:

   ```bash
   python3 -c '
   import sys, yaml
   keep = []
   for d in yaml.safe_load_all(open("components/testdata/golden/telemetry-collector.yaml")):
       if d and d["metadata"]["name"] in ("mitstack-telemetry", "mitstack-telemetry-node"):
           if d["kind"] == "ConfigMap":
               c = yaml.safe_load(d["data"]["config.yaml"])
               c["exporters"] = {"debug": {"verbosity": "detailed", "sampling_initial": 1000000, "sampling_thereafter": 1}}
               c["service"]["pipelines"] = {"logs": {**c["service"]["pipelines"]["logs"], "receivers": ["file_log/talos"], "exporters": ["debug"]}}
               d["data"]["config.yaml"] = yaml.safe_dump(c, sort_keys=False)
           keep.append(d)
   print(yaml.safe_dump_all(keep, sort_keys=False))' > "$dir/node.yaml"
   kubectl -n kube-system create secret generic mitstack-telemetry-token --from-literal=token=placeholder
   kubectl apply --server-side -f "$dir/node.yaml"
   kubectl -n kube-system rollout status daemonset/mitstack-telemetry-node
   ```

4. Give each running node the log destination an earlier release rendered, then
   take it away, in the mode that refuses any change needing a reboot. Each
   patch prints `Applied configuration without a reboot`, and the two boot ids
   printed for a node are the same:

   ```bash
   for ip in "$cp_ip" "$worker_ip"; do
     talosctl -n "$ip" read /proc/sys/kernel/random/boot_id
     talosctl -n "$ip" patch machineconfig --mode no-reboot --patch '{"machine": {"logging": {"destinations": [{"endpoint": "tcp://127.0.0.1:5170", "format": "json_lines"}]}}}'
     talosctl -n "$ip" patch machineconfig --mode no-reboot --patch '{"machine": {"logging": {"$patch": "delete"}}}'
     talosctl -n "$ip" read /proc/sys/kernel/random/boot_id
   done
   ```

5. Write a kernel line holding a fake password on each node, from a short
   privileged pod, since only such a pod may write to the kernel's log:

   ```bash
   for n in cp worker; do
     kubectl -n kube-system run "kmsg-probe-$n" --image=docker.io/library/busybox:1.37 --restart=Never \
       --overrides="{\"spec\": {\"nodeName\": \"$loop-$n\", \"tolerations\": [{\"operator\": \"Exists\"}], \"containers\": [{\"name\": \"probe\", \"image\": \"docker.io/library/busybox:1.37\", \"securityContext\": {\"privileged\": true}, \"command\": [\"sh\", \"-c\", \"echo probe-$n password=FakeValue0123456789 > /dev/kmsg\"]}]}}"
   done
   ```

6. Read the lines back a minute later. The first command prints, for each node,
   the number of records of each service. etcd shows only on the control-plane
   node, and kubelet, machined, containerd and kernel show on both. The second prints each
   probe line with its node, service and subscription. Each probe comes once,
   from its own node, tagged with the service `kernel`, and its password shows as
   `****`. The subscription is `sub_0123456789ab`, the test subscription the
   golden file renders, since this run binds the cluster to no real one:

   ```bash
   for pod in $(kubectl -n kube-system get pods -l app.kubernetes.io/name=mitstack-telemetry-node -o name); do
     kubectl -n kube-system logs "$pod" | awk '/-> k8s.node.name:/ {node = $NF} /-> service.name:/ {service = $NF} /^LogRecord #/ {n[node " " service]++} END {for (k in n) print k, n[k]}' | sort
   done
   for pod in $(kubectl -n kube-system get pods -l app.kubernetes.io/name=mitstack-telemetry-node -o name); do
     kubectl -n kube-system logs "$pod" | awk '/-> k8s.node.name:/ {node = $NF} /-> service.name:/ {service = $NF} /-> mitstack.subscription.id:/ {owner = $NF} /Body: Str\(.*probe-(cp|worker) \*\*\*\*/ {print node, service, owner, $0}'
   done
   ```

7. Delete everything the run made with step 4 of
   [How you prove a component's rights on a real cluster](#how-you-prove-a-components-rights-on-a-real-cluster),
   which covers both servers, both primary IPs, the firewall and the snapshot.
