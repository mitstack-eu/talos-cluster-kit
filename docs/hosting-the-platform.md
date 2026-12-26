# How a cluster is built to host the platform

This page is for a block author whose cluster runs mitstack's own control plane,
or an app that needs the same parts. It covers the setting that turns this on, the
parts it adds, the keys involved and the certificates apps can check. Back to
[the README](../README.md).

A cluster hosts the platform when `Plane.Hosting` is set. It then runs the hosting
set, a group of components with a secret store, certificates, web ingress and
database backups. Choose this at the install: the keys the set starts from exist
only then.

## Turn it on

```go
plane.Hosting = &controlplane.Hosting{
	Repository:     "acme/shop-cluster",
	Recipient:      armoredPublicKey,
	GuardOnlyLabel: egressnames.GuardOnlyNamespaceLabel,
	GuardOnlyValue: egressnames.GuardOnlyNamespaceValue,
	DeployKeys:     createAndSealDeployKeys,
}
```

| Field | What to pass |
|---|---|
| `Repository` | The cluster repository, as `owner/name` |
| `Recipient` | The owner's armored OpenPGP public key. OpenBao's root token and the cluster's Talos keys leave the cluster encrypted to it |
| `GuardOnlyLabel`, `GuardOnlyValue` | The label of a namespace whose pods reach out only through the [egress guard](egress-guard.md). block-kit's `helpers/egressnames` package holds both |
| `DeployKeys` | A function the install calls once, before it creates any server |

`DeployKeys` receives the keys the install has just made: OpenBao's seal key and
the key pair of Sealed Secrets, the controller that opens encrypted Secrets kept
in Git. Your function does three things:

1. It deletes the deploy keys an earlier failed attempt left on the repository.
   Nobody holds their private halves any more.
2. It creates two deploy keys on the cluster repository, one that may write and
   one that may only read. `components.NewDeployKey` makes the key itself.
3. It seals each private half with `components.Seal` and returns both. A test can
   check the result with `components.Open`.

| Key | Namespace, name and item to seal it as |
|---|---|
| Write | `components.DeployKeyNamespace`, `DeployKeySecret`, `DeployKeyItem` |
| Read | `components.RepositoryCredentialNamespace`, `RepositoryCredentialName`, `RepositoryCredentialItem` |

An error from the function stops the install. The seal key opens every OpenBao
snapshot, so **save it, encrypted to the owner, before you return**. Without it, a
snapshot cannot be restored.

The install refuses a missing or invalid guard label before it calls the function.
Afterwards it refuses a deploy key that is not sealed to the given pair, a file
with anything beside its one SealedSecret, a repository that is not `owner/name`,
and a recipient that is not one armored public key able to encrypt.

## The parts it adds

| Component | What it does |
|---|---|
| OpenBao 2.7.3 | Keeps secrets, in three members, one on each control-plane node. See [OpenBao](openbao.md) |
| External Secrets v2.11.0 | Copies values from OpenBao into Kubernetes Secrets |
| Sealed Secrets 0.40.0 | Opens a SealedSecret with the key pair made at the install, and never renews that pair |
| cert-manager v1.21.3 | Issues and renews certificates |
| trust-manager v0.26.0 | Copies the authorities' certificates into every namespace |
| Traefik v3.7.23 | Takes web traffic on NodePorts 30080 and 30081, one pod on each node that runs apps |
| Barman Cloud Plugin v0.16.0 | Backs up Postgres clusters to object storage |

The values each chart is rendered with are in `components/render/`. The hosting
set also runs the egress guard, and [Harbor](harbor.md) can run on it.

A pod of this set, like any pod outside the
[skipped namespaces](../README.md#which-namespaces-the-pod-policies-skip), reaches
only what a policy names. `components/hosting/flows.yaml` lists every allowed
connection.

## Which certificates an app can check

The set creates two certificate authorities. Every namespace gets each one's
certificate as a ConfigMap, under the item `ca.crt`:

| ConfigMap and ClusterIssuer | What it signs |
|---|---|
| `openbao-ca` | OpenBao's server certificate |
| `mitstack-database-ca` | The certificate of a shared Postgres server |

An app connects to Postgres with `sslmode=verify-full`, and mounts the ConfigMap
to check the server:

```yaml
volumes:
  - name: authority
    configMap:
      name: mitstack-database-ca
```

The authorities' keys stay in the namespace `mitstack-trust`, where no workload
runs. A policy refuses a certificate from `openbao-ca` outside the namespace
`openbao`. It refuses one from `mitstack-database-ca` outside a namespace labelled
`mitstack.dev/database-slice: "true"`. Otherwise one app could pose as the
database of another. Only the block that creates such a namespace may set that
label.

## Back up a Postgres cluster

CloudNativePG, the Postgres operator on every cluster, backs up through the Barman
Cloud Plugin:

1. Declare an `ObjectStore` that names the bucket and the Secret with its key. Set
   a CPU and a memory limit in `instanceSidecarConfiguration.resources`, or the
   pod policies refuse the backup container.
2. Name the plugin `barman-cloud.cloudnative-pg.io` and that ObjectStore under
   `spec.plugins` of the Postgres `Cluster`.
3. Open the bucket's host in a network policy for the Postgres pods and the
   restore Job. The kit opens no route to a bucket.

**A failed backup shows only in the [node report](node-report.md).** It carries
each cluster's archiving state and the time of its last base backup. No Argo CD
Application turns unhealthy over it.

A cluster without the hosting set has no plugin. A Postgres cluster that names it
there stays in the phase "Cluster cannot proceed to reconciliation due to an
unknown plugin being required".

## Where the keys travel

Every file the gateways hand to a node is free of secrets. Each secret goes into
the node's own configuration, which already holds the cluster's keys. A
short-lived extra server at `10.0.0.251` hands the hosting set's files to the
server that builds the node image. It has no public address, serves one file to
one address over TLS, and is deleted once the image exists or the build is
overdue. [Creating a cluster](cloud-control-plane.md) shows where this fits.

The extra server exists because Hetzner accepts at most 32,768 bytes of start-up
data for a server, and these files do not fit beside the rest. A cluster with a
[signer list](image-signatures.md) or [CI runners](runner-services.md) orders one
for the same reason, also when it does not host mitstack.

Talos creates each of these objects once. A new seal key or key pair therefore
never reaches a running cluster by rendering again, only through OpenBao's and
Sealed Secrets' own rotation.

## Where the cluster's Talos keys are kept

The Talos secrets bundle holds the cluster's certificate authorities, tokens and
encryption keys. **A rebuild needs it**, so the cluster commits it to its
repository as `talos-secrets.asc`, readable only with the owner's private key.

Two CronJobs in `mitstack-node` do this, each every 15 minutes.
`mitstack-talos-secrets-seal` reads and encrypts the bundle, and
`mitstack-talos-secrets-push` commits it. Neither does anything once the file is
there. A failed run shows in the node report, and the next run tries again.

A block on the [robot cluster module](operator-module.md) reads such a cluster as
not present until the repository holds each of its five recovery files. It then
returns their contents, still encrypted to the owner where they are secret, as the
outputs `openbaoSealKey`, `sealedSecretsKey`, `sealedSecretsCertificate`,
`openbaoInit` and `talosSecrets`.

The code is in `controlplane/hosting.go`, `components/hosting.go` and
`talossecrets/`.
