# How the gateways are kept

This page is for a block author, or whoever runs a cluster built on the kit, who
needs to know when a gateway is replaced, what the cluster loses meanwhile, and
what each refusal asks for. Back to [the README](../README.md).

A gateway is a small Cloud server beside each control-plane node. It is the only
server of the cluster with a public address, and it does four things:

- It forwards the nodes' DNS, time and HTTPS traffic, and each further port the
  block opens.
- It forwards HTTP to the cluster's own ingress load balancer.
- It serves the image mirror over TLS on the private network. The nodes pull
  every image of a mirrored registry there, with no public fallback.
- It serves the larger manifests that a new node applies.

It also records, on its own disk, every DNS and time packet the nodes send and
the addresses of each new connection. Nothing sends that record anywhere, and it
is lost with the gateway.

| Location | Address |
|---|---|
| `fsn1` | `10.0.0.2` |
| `nbg1` | `10.0.0.248` |
| `hel1` | `10.0.0.249` |

Every node trusts all three. The network's default route points at one of them.
Nothing changes a gateway after its first boot, so every change replaces it.

## When a gateway is replaced

A gateway serves when Hetzner reads it running at its address and the newest
node report since its creation read its mirror answering. On each call the plane
does at most one of these:

| What the plane finds | What it does |
|---|---|
| The default route points at a gateway that does not serve | Moves the route to one that serves |
| A gateway is stopped | Powers it back on, once |
| It is still down after that power-on, or runs past its deadline and no report reads it serving | Replaces it from the same list, when it was built from this release's list. When its successor fails too, the plane leaves it, and only a release with a new list replaces it |
| An upgrade is under way and it was built from an earlier list | Replaces it, one location at a time. The list holds the kit's own tools image, so every upgrade onto another kit release replaces each gateway |
| Its certificate lapses within 30 days, `GatewayCertRenewBefore` | Replaces it with a new key and certificate. A certificate lasts 365 days. A renewal waits while an upgrade runs |

A replacement deletes a gateway only after block-kit's redundancy guard, which
you pass as `Plane.Guard`, reads every other gateway serving in a node report
newer than the start of the replacement. Without a guard the plane removes
nothing. The successor takes the same address, and its certificate is signed by
the same gateway CA, so no node changes.

`Plane.GatewayCA` is the CA your block received from `Installed`. Keep it as a
secret: without it the plane can build no further gateway.

`Notify` receives an event for each route move, power-on, deletion, issued
certificate and gateway kept past its renewal. The plane acts only when the
block calls it, so a renewal starts at the first call after its date.

**A certificate can lapse.** The plane keeps a gateway past its renewal date, and
only sends the event, while one of these holds:

- The block passes no `GatewayCA` or no `Guard`.
- No node report lists the cluster's images.
- Hetzner can order no gateway type in that location.

## A cluster with one gateway

A plane in one location has one way out, so it builds the successor of an
upgrade or a renewal beside the running gateway:

1. The successor joins at a standby address, `10.0.0.240` or `10.0.0.241`, and
   fills its mirror while the old gateway serves.
2. Once a node report reads the successor serving, the plane moves `10.0.0.2`
   to it as an alias address and deletes the old gateway.

The nodes lose outside access only while Hetzner moves the address, which took
19 seconds in one test. A successor that never serves by its deadline is
deleted, and the old gateway stays.

**A failed only gateway is an outage.** The plane deletes it first, because it
serves nothing to build beside. The nodes then pull no image and reach nothing
outside until the successor serves, at most 77 minutes later. For a gateway that
runs past its deadline, the plane decides this only after two node reports,
received one after the other, read it not serving. A gateway that stays down
after its power-on is replaced without that second report. A cluster's first
upgrade onto a release with standby addresses is such an outage too.

## Which images a new gateway keeps

A new gateway mirrors the release's pinned list and every image that the newest
node report says the cluster runs. So a new worker can still pull an image of
the release before, or one an app deployed. It leaves out a tag that no pod
resolves to a digest, and an image from a registry outside
`components.MirroredRegistries`, which the nodes reach directly.

After a location loses its gateway, the plane waits for a report made after the
loss, so it misses no image. A plane in one location cannot wait, since a report
leaves the cluster through the gateway, and uses the newest report it has. An
image the cluster stopped running leaves the mirror at the next replacement.

## How long it may take

| Limit | Value |
|---|---|
| One image copy into the mirror | 15 minutes |
| Each read from or copy out of the tools image | 5 minutes |
| Filling the mirror and copying the files out | 1 hour |
| The TLS server's first answer | 2 minutes |
| From creation to serving, `gateway.Deadline` | 77 minutes |
| An upgrade of every gateway, `GatewayUpgradeBound` | 4 hours 36 minutes |
| User data Hetzner accepts for one server | 32,768 bytes, so the plane compresses the gateway's |

A block's own time limit for an upgrade must cover `GatewayUpgradeBound` and the
calls between its steps. Otherwise the platform calls the upgrade failed while
the plane still works on it.

A gateway whose build fails writes the stage and the error to its console and
powers itself off. It has no login, so Hetzner's web console is the only place
to read why.

## Which outside ports a gateway forwards

Set `Plane.GatewayEgressPorts` to open TCP ports beside 443, which is always
open. `[]int{80, 443}` lets nodes reach outside hosts over plain HTTP, which
runners of CI jobs often need. `gateway.Render` refuses a port outside 1 to
65535. A change of the ports replaces each gateway at the next upgrade.

A gateway never forwards to a link-local address, `169.254.0.0/16`, whichever
ports you open. This keeps a cloud's instance-metadata service out of reach.

## The causes a cluster reads unhealthy with

`Unhealthy` returns one of these, with the gateway, the reading and how the
replacement stands. List each one word for word in your block's catalogue entry.

| Cause | What happens next |
|---|---|
| `CauseGatewayDown`, still down after its power-on | The plane replaces it |
| `CauseGatewayOverdue`, past its deadline and not read serving | The plane replaces it |
| `CauseGatewayFailedAgain`, a successor that failed too | Read its console, then upgrade to a release with a new list |
| `CauseEarlierGatewayDown`, down and built from an earlier list | An upgrade replaces it |
| `CauseSingleGateway`, one gateway from before each location had one | Rebuild the cluster |

## The refusals and what to do

| Class | When | Remedy |
|---|---|---|
| `gateway-ca-unknown` | The block passed no `GatewayCA` | Pass the CA kept from `Installed`. When it is lost, unsubscribe and subscribe again |
| `gateway-images-unread` | No node report lists the cluster's images | Repair the node report first. The plane replaces no gateway until then |
| `server-unavailable` | Hetzner can order no gateway type there | Retry later. No replacement begins meanwhile |
| `gateway-labels-lost` | A plane in one location lost its gateway before the network held the cluster's identity | Unsubscribe and subscribe again |
| `gateway-lost` | A plane in three locations lost every gateway at once | Unsubscribe and subscribe again |
| `gateway-predates-zones` | The cluster has one gateway with no list label | Rebuild the cluster |
| `redundancy-below-minimum` | Another gateway is not read serving | Nothing. The next call asks again |

The identity in that table is two labels, `mitstack.dev/enrolment-sha256` and
`mitstack.dev/issuer-bucket`. The install writes them on the network. Call
`Plane.CopyIdentityStep` before any refusal of your own, so a cluster from an
earlier release, which holds them only on its gateways, keeps its outputs.

The code is in `controlplane/gateways.go`, `kept.go`, `renewal.go` and
`succession.go`, and in the `gateway` package.
