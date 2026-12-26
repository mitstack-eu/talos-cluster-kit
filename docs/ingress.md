# How traffic from the internet reaches an app

This page is for a block author who puts an app behind the cluster's ingress. It
says where the load balancer sends traffic, which time limits apply, and what a
certificate needs. Only a cluster that
[hosts the platform](hosting-the-platform.md) runs Traefik, the ingress, and
cert-manager. Back to [the README](../README.md).

## Which nodes the load balancer targets

The ingress load balancer forwards ports 80 and 443 to Traefik's NodePorts
30080 and 30081. Its targets follow your plane's settings:

| Setting | Targets |
|---|---|
| Neither of the two below | The control-plane nodes |
| `AppsOnWorkers` with `WorkerAddresses` | Each address you name. It must lie in a vSwitch subnet of the network, as Hetzner requires of a private target |
| `AppsOnWorkers` with `IngressTargetsCloudPool` | The Cloud pool's workers, found by label |

You may set both of the last two. `Problems` reports a cluster whose pool is
empty while no worker address is named, and one with `IngressTargetsCloudPool`
but no `AppsOnWorkers`. Until a worker joins, the load balancer keeps the
control-plane targets it has.

## How Traefik knows the visitor's address

The load balancer sends the visitor's address in a PROXY protocol header.
Traefik believes that header from the load balancer's private address alone, and
drops it from any other sender. So a machine on the private network cannot pass
itself off as a visitor. The address stands in one place,
`components/render/traefik-values.yaml`, and `controlplane` reads it from the
rendered manifest.

## How long a request may take

| Entry point | Time for a whole request to arrive |
|---|---|
| HTTPS, port 443 | 15 minutes |
| HTTP, port 80 | 60 seconds, Traefik's default |

An image layer is one request, so a layer of 800 MB needs at least 0.9 MB/s. An
upload that runs past the limit ends with 502, 504 or 499, and Traefik logs
nothing about it at its `INFO` level.

**Set a limit on open requests per client in your app if it serves few at a
time.** One HTTP/2 connection can hold 250 stalled uploads open for 15 minutes.

## The address Traefik publishes

Argo CD reads an Ingress without an address as still starting, so an app behind
one would never read Healthy. `Set.PublishingIngress` therefore has Traefik
publish the ingress load balancer's public address, which `Plane.Release` takes
from Hetzner. It refuses to render with no address or with two. While the load
balancer has no address yet, `Release` returns `ErrNoIngressAddress`.

## Certificates over HTTP

An Ingress names the ClusterIssuer `letsencrypt-production`. Let's Encrypt then
checks the host name with an HTTP request on port 80, and cert-manager makes the
same request first from inside the cluster.

A gateway forwards port 80 only to the cluster's own load balancer. When the
host name points at another server that passes the check on, open port 80 in
[`Plane.GatewayEgressPorts`](gateways.md#which-outside-ports-a-gateway-forwards).

## Certificates over DNS

A block may give an app a host name of its own, with an Issuer in the app's
namespace that proves the name through a DNS record in Route 53, AWS's DNS
service. The Issuer names a service account there, and cert-manager trades that
account's token for an AWS role. See [how AWS trusts a cluster](aws-access.md).

The block must create a Role and a RoleBinding in the app's namespace that let
cert-manager request that account's token. Read cert-manager's own account from
`components.CertManagerAccount` and `components.CertManagerNamespace`. The kit
creates no such right.

The cluster's network policy lets cert-manager's controller reach Route 53, AWS's
token service in every region, and Let's Encrypt's production and staging
directories. It resolves names through the cluster's own DNS only. You can point
an Issuer at the staging directory for a trial order first.

The code is in `components/hosting/tls.yaml`, `components/hosting/flows.yaml`,
`components/hosting.go` and `controlplane/converge.go`.
