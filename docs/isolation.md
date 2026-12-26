# What a cluster refuses to run

This page is for a block author whose app's pods land on a cluster built with
the kit, and for anyone whose pod was refused. It lists each rule, what a pod
needs to pass it, and where the rules do not apply. Back to
[the README](../README.md).

Every cluster runs Kyverno, an admission controller: the API server asks it
about each object before storing it. A refusal's message opens with the name of
the policy that refused.

## The rules and how to pass them

| Policy | What your pod needs |
|---|---|
| `mitstack-require-app-label` | A `mitstack.dev/app` label with a value |
| `mitstack-require-mesh` | Neither the host network nor the annotation `sidecar.istio.io/status`, since both leave [the mesh](mesh.md) |
| `mitstack-disallow-host-path` | No volume that mounts a path of the node |
| `mitstack-require-resource-limits` | A CPU and a memory limit on every container and init container, also in a Deployment's template |
| `mitstack-restrict-image-registries` | An image from one of the registries in the policy file |
| `mitstack-require-image-digest` | An image reference that ends in `@sha256:` and the digest. A tag may stand before it |
| `mitstack-verify-image-signatures` | A signature, when the block passed [a signer list](image-signatures.md) |

Two more policies act on other objects:

- `mitstack-generate-default-deny` gives every namespace a network policy that
  blocks all connections until the app's own policies allow them. Kyverno puts
  it back when someone edits or deletes it.
- `mitstack-require-strict-mtls` refuses a PeerAuthentication, Istio's rule for
  which calls a pod takes, that lets a call in without a workload identity.

Cilium also drops every connection from a pod to `169.254.169.254`, Hetzner's
metadata service, which would give the pod its server's data. No app policy can
open that address.

The registry rule admits every image under `ghcr.io/mitstack-eu/` and in one
Amazon registry that its policy file names. Any other image your app needs has
to be copied to one of those first. The rule also admits Harbor's address on a cluster that
[runs Harbor](harbor.md), and a few exact images that operators start in an
app's namespace, such as Postgres 16, PgBouncer and one pinned `busybox`. The
policy file `components/admission/policies/mitstack-restrict-image-registries.yaml`
names them. Another tag or digest of the same image is refused.

A rule about a pod also judges the Deployment, StatefulSet, DaemonSet, Job,
CronJob or ReplicaSet that would make it, so you see the refusal when you apply
that object.

## Debug containers follow the same rules

`kubectl debug` adds a container to a running pod. The registry, digest and
signature rules judge every container of that pod again, so name the debug image
by its digest. A pod that already holds a container breaking a rule takes no
debug container.

## Where the rules do not apply

No rule covers the system namespaces: `kube-system`, `kube-public`,
`kube-node-lease`, `argocd`, `kyverno`, `cnpg-system`, `mitstack-node` and
`istio-system`. So an outage of Kyverno cannot stop a system pod.

The host path, limits and registry rules also skip the namespaces of a few
installed components. [The README's table](../README.md#which-namespaces-the-pod-policies-skip)
names all of them with the reason. A test holds that table to the policies.

## Deleting an object that breaks a newer rule

A release can add a rule that an existing object breaks. You can still delete
that object, because each policy lets through the one update that finishes a
deletion. Any other change to it is refused.

A policy in Kyverno's older `kyverno.io` API, such as a `ClusterPolicy`, is
stored but not enforced by the pinned Kyverno. Write a `ValidatingPolicy`,
`ImageValidatingPolicy` or `GeneratingPolicy` of `policies.kyverno.io` in its
place.

## Who may reach an app's database

A namespace labelled `mitstack.dev/database-slice=true` holds Postgres
instances that the CloudNativePG operator runs. These callers reach an instance:

| Caller | Port |
|---|---|
| Any namespace labelled `mitstack.dev/subscription`, which every app has | 5432 |
| The CloudNativePG operator and the node report | 8000 |
| The other instances of the same database | 8000 |
| The telemetry Collector's cluster instance | 9187 |

An app whose own repository runs a database in its own namespace can admit more
callers to that database's port 8000, but not to another app's.

## What the kit changes in the components it installs

- **Kyverno's background controller** is the kit's own build of the official
  one, `ghcr.io/mitstack-eu/talos-cluster-kit-kyverno-background-controller`. The
  official release stops watching the objects it generated after an expired
  watch, so a deleted default-deny policy could stay away. A move of the Kyverno
  chart must also move `kyverno-background-controller/Dockerfile`, or a test
  fails.
- **Cilium** runs no privileged container.
  [The README's table](../README.md#what-cilium-holds-of-each-node) lists the
  rights each container adds. Its operator reads no Secrets, so a
  `CiliumNetworkPolicy` that takes a value from a Secret gets none.
- **Argo CD** reads a CronJob as Healthy after a failed run, since a Degraded one
  would block every sync until its next good run. The failure shows in the
  CronJob's health message and in the [node report](node-report.md). A Postgres
  failover or upgrade reads as Progressing.

The policies are in `components/admission/policies/`, and the database rules in
`components/mesh/` and `components/network-policies/`.
