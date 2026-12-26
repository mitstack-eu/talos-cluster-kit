# How calls between pods prove who makes them

This page is for a block author who writes network policies, and for anyone whose
pod's calls are refused. Every cluster runs Istio in ambient mode, a service
mesh that adds no container to your pods. Back to [the README](../README.md).

## What the mesh does with a call

Each node runs ztunnel, a proxy that wraps every TCP call between two pods in
mutual TLS. Both ends show a workload identity, a certificate that names the
pod's service account, such as `spiffe://cluster.local/ns/app-shop/sa/default`.
istiod issues it for 24 hours, and ztunnel renews it halfway.

Every pod is in the mesh, whatever its labels, except those on the host network
and those in `kube-system`, `istio-system` and `kyverno`. A pod refuses any call
without an identity.

## What a network policy must allow

Cilium, the cluster's network, still decides which pods may talk. It sees a call
inside the mesh as port 15008 only. **A Cilium policy that admits a call between
two pods must admit port 15008 beside the port you mean.**

Cilium then cannot tell the listed ports apart. Where that matters, add an Istio
AuthorizationPolicy, which says who may reach which port. The kit does so for
[the ports of a database](isolation.md#who-may-reach-an-apps-database).

## Who may call without an identity

The API server and a visitor from the internet hold no identity. A
PeerAuthentication opens one port to them, and Cilium still decides who reaches
it:

| Where | Port |
|---|---|
| The CloudNativePG operator's webhook | 9443 |
| cert-manager's webhook | 10250 |
| trust-manager's webhook | 6443 |
| External Secrets' webhook | 10250 |
| Traefik | 8000 and 8443 |

All but the first exist only on a cluster that hosts the platform.
`mitstack-require-strict-mtls` refuses any further exception.

## How the node report checks the mesh

A small target pod in the namespace `mitstack-mesh-probe` answers on port 8080.
Every five minutes the [node report](node-report.md) calls it from inside the
mesh, and a second CronJob calls it from outside. The report's `mesh` member
then holds four results:

| Result | Passes when |
|---|---|
| `callFromInside` | The call from inside gets its answer |
| `workloadIdentity` | The certificate on port 15008 names the target's service account and is valid now |
| `plainCallFromOutside` | The target closed a plain call without an answer |
| `unadmittedCallFromOutside` | A call to a port that no policy admits timed out, which is how Cilium drops a call |

The last two also need the first two, so a target that is down never reads as
refusing. A failed result carries a `reason`. It also fails when the outside
probe's result is missing or older than 15 minutes.

The report does not check that istiod signed the certificate.

## Read the certificate a pod holds

The ztunnel on the pod's node lists each certificate with its serial number and
expiry. For a pod `shop-0` in `app-shop`:

```bash
node=$(kubectl -n app-shop get pod shop-0 -o jsonpath='{.spec.nodeName}')
ztunnel=$(kubectl -n istio-system get pod -l app=ztunnel --field-selector "spec.nodeName=$node" -o name)
kubectl -n istio-system port-forward "$ztunnel" 15000:15000 & forward=$!
sleep 2
curl -s localhost:15000/config_dump | jq '.certificates'
kill "$forward"
```

## When istiod is away

A new pod waits for its identity while no istiod answers. Pods that already run
keep theirs until it expires.
[Where pods run](where-pods-run.md#which-parts-run-more-than-once) says when a
cluster runs two.

The manifests are in `components/istio/` and `components/mesh/`, and the probe's
scripts in `report/scripts/`.
