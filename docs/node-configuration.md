# What a node's configuration holds

This page is for a block author who renders a node's configuration, and for
anyone who asks why a cluster's node is set up as it is. It lists the inputs,
what the kit changes from Talos's defaults, what `Render` refuses, and the order
a new cluster applies its manifests in. Back to [the README](../README.md).

Talos Linux runs only Kubernetes and has no shell or SSH. One YAML file of
several documents sets a node's disks, network, Kubernetes and keys, and Talos
calls it the machine configuration. The kit embeds that file in the disk image a
server boots, so the server needs no user data.

## Render a control-plane node and a worker

`Render` gives a control-plane node its configuration. Every Cloud node of a
cluster boots from one snapshot and takes its name from Hetzner's metadata
service, so a Cloud cluster renders once with an empty `Node`.

```go
cluster := nodeconfig.Cluster{
	Name:                 "shop",
	SubscriptionID:       "sub_0123456789ab",
	Profile:              nodeconfig.HCloud,
	Components:           components.Default(),
	Secrets:              secrets, // from nodeconfig.NewSecrets(time.Now())
	Network:              netip.MustParsePrefix("10.0.0.0/16"),
	APIAddresses:         []netip.Addr{netip.MustParseAddr("10.0.0.3")},
	Gateways:             []netip.Addr{netip.MustParseAddr("10.0.0.2")},
	GatewayCA:            gatewayCA.Cert, // from gateway.NewCA
	ServiceAccountIssuer: issuer,         // an https URL, see the page on AWS access
}
cfg, err := nodeconfig.Render(cluster, nodeconfig.Node{})
```

A worker runs the apps' pods and holds no key of the cluster's certificate
authorities. `RenderWorker` takes the same `Cluster`. A dedicated server has no
metadata service, so it is rendered on its own, with a host name. It reaches the
cluster over a vSwitch, Hetzner's private VLAN between dedicated servers:

```go
robot := cluster
robot.Profile = nodeconfig.Metal
cfg, err := nodeconfig.RenderWorker(robot, nodeconfig.Node{
	Hostname: "wk-hel1",
	Labels:   controlplane.TopologyLabels("hel1"),
	VSwitch: &nodeconfig.VSwitch{
		MAC:     mac,  // the public card's permanent MAC, read in the rescue system
		VLAN:    4000, // the vSwitch's VLAN in Hetzner Robot
		Address: netip.MustParsePrefix("10.0.1.2/24"),
	},
})
```

The node gets that address on the link `vsw0`, with MTU 1400 and its default
route through the subnet's first address. Its public card stays up without an
address. A `Metal` node without a `VSwitch` runs DHCP on every link.

A disk image built from this configuration holds every key of the cluster, and so
does the log of imager, the program that builds it. `image.Run` therefore throws
that log away. To study a failed build, repeat it with throwaway secrets.

`AppsOnWorkers`, `Autoscaled` and the labels decide
[where pods run](where-pods-run.md). `RunsCIJobs` and `IsolatesJobs` belong to
[runner clusters](runner-capacity.md#which-nodes-have-the-settings-for-ci-jobs). `VerifiesKubelets` is explained under
[who verifies a kubelet's certificate](kubelet-certificates.md).

## What the kit changes from Talos's defaults

| Subject | What the node does |
|---|---|
| DNS and time | It asks Hetzner's resolvers and time servers. Sidero's discovery service is off |
| Images | It pulls `docker.io`, `factory.talos.dev`, `ghcr.io`, `public.ecr.aws`, `quay.io` and `registry.k8s.io` through the gateways' mirrors, with no public fallback |
| Network | Cilium replaces flannel and kube-proxy. etcd and the kubelet bind to the private network |
| Default route | A Cloud node routes through Hetzner's router, and the network's route carries that traffic to a gateway. A dedicated node routes through its vSwitch |
| Kubelet certificate | Each kubelet asks the cluster to sign the certificate it serves, so a client can verify it |
| Service-account tokens | They name your issuer, and keep the lifetime they state. Kubernetes's default would stretch each to a year |
| Talos API from pods | Only pods in `mitstack-node` and `kube-system` may hold a Talos identity, for the kit's node Jobs and the [daily security scan](node-report.md#the-daily-security-scan). Such an identity may hold `os:admin`, so give no app the right to create one there |
| Disk encryption | `STATE` and `EPHEMERAL` are encrypted under keys derived from the server's UUID. This protects a disk that leaves its server. It does not protect against someone who holds the Hetzner project's token |
| User volumes | Talos mounts each at `/var/mnt/<name>` |
| Logs | It sends none itself. [The Collector](telemetry.md) reads the files under `/var/log` |

A control-plane node's configuration holds every key of the cluster, but no
admin client certificate. A worker holds the public CA certificates and the
tokens it joins with.

## What a render refuses

- A cluster without secrets, a private network, an API address, a gateway or the
  gateway CA.
- A control-plane node whose issuer is missing, is not `https`, or carries a
  query or a fragment.
- A host name, a vSwitch or labels on a Cloud node, since every Cloud node would
  take them.
- A dedicated node without a host name.
- A label that replaces `mitstack.dev/subscription`, or one in Kubernetes's own
  namespaces that a kubelet may not set. The two topology labels are allowed.
- A vSwitch address outside the cluster's network, or the subnet's first two
  addresses.

Every render is also validated against Talos's own schema.

## The order a new cluster applies its manifests

Talos applies every namespace, then every custom resource definition, then the
rest by name. One create that fails ends the pass, and Talos tries again later.
A webhook that cannot answer yet would therefore hold back everything after the
object it refuses. `applyOrder` in `components/order.go` prevents that:

1. Cilium and Istio come first, since most pods start only once both run.
2. The node report follows, so the platform hears from a cluster whose other
   parts never start.
3. Then come the components, policies, keys and volumes that wait on no webhook.
4. The objects a webhook validates come after the webhook.
5. A manifest added later goes to the end, where it changes no earlier name.

`TalosName` puts the place before the name, as in `00-cilium`. It panics on a
manifest without a place, so give a new one a place there.

## Read back and render a running node's configuration

A block keeps no copy of the cluster's keys or of the choices made at creation.
Only the node holds them, so `nodeconfig.Rerender` takes the running
configuration and returns the one a release gives that node:

```go
next, err := nodeconfig.Rerender(running, "sha256:5f0c…") // the digest of the release's tools image
if errors.Is(err, nodeconfig.ErrRebootOnly) {
	return fmt.Errorf("leave this node as it runs: %w", err)
}
```

It keeps the node's keys, addresses, labels, volumes and the manifests it
applied at install, and applies nothing. It also keeps whether the node runs CI
jobs, isolates them and belongs to an autoscaled pool. A change of any of these
therefore reaches a node only when it is installed again from a new image, and
never through a rollout. The result names the release in the
annotation `mitstack.dev/machine-config`. It refuses a release or a node in
these cases:

| Refusal | When |
|---|---|
| `ErrRebootOnly` | The release changes `machine.install`, `machine.kernel`, `cluster.etcd` or a volume, which a node takes only when it boots |
| `ErrKubernetesMinorJump` | The node runs another Kubernetes minor release than the kit pins |
| An error naming the document | The node runs a document this release does not render, such as one added by hand, or lacks one the kit needs |
| An error naming the setting | The API endpoint is a host name, a taint is not the control plane's, the kubelet image comes from another registry, or a worker trusts none or several API authorities |

The tools image carries the same function as a command. It exits 3 on the first
two refusals, 2 on a wrong argument and 1 on any other:

```sh
machine-config --release sha256:5f0c… < running.yaml > next.yaml
```

[The next page](zone-rollout.md) explains how a cluster applies the result. The
code is in `nodeconfig/nodeconfig.go`, `documents.go` and `rerender.go`.
