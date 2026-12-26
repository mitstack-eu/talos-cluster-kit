# How to change a policy and prove it

Kyverno checks each new object against the kit's policies and refuses what breaks one.
[What a cluster refuses](isolation.md) lists the rules. This page is for a maintainer
who changes one of them. Back to [the README](../README.md).

## Change a policy

The policies are in `components/admission/policies/`. The signature policy is the
template `components/admission/mitstack-verify-image-signatures.yaml`.

1. Change the policy and its case under `components/admission/tests/`.
2. Did you change the kinds a policy matches or generates? Then give Kyverno's
   controllers the right to read them in `components/render/kyverno-values.yaml`.
   Without it the policy never becomes ready, and its status names the missing right.
3. Render the components, because three policies have a generated variant for
   [CI runners](runner-services.md):

   ```bash
   scripts/render-components.sh
   ```

4. If you changed a policy whose test reads a recorded file, record it again as below.
5. Run the cases with the Kyverno CLI v1.20.0, the release CI installs. They need the
   network, since some read real signatures from `ghcr.io`:

   ```bash
   kyverno test components/admission/tests
   ```

The rule on image registries names seven exact images that operators start in an app's
namespace. When one of them moves to a new version, change the policy too. A test reads
the seven from the manifests that pin them and fails when the lists differ.

## Record a test file again

The Kyverno CLI accepts a file only when it holds policies and nothing else. Some cases
therefore read a recorded copy of what the kit renders. A Go test fails when that copy
is out of date, and its `-update` flag writes it again:

| Case | Command, from the repository root |
|---|---|
| `mitstack-generate-database-peers` | `go test -count=1 -run '^TestMesh_RendersTheDatabasePeersGeneratorTheKyvernoTestReads$' ./components/ -update` |
| `mitstack-verify-image-signatures` | `go test -count=1 -run '^TestSignaturePolicy_RendersThePolicyAndTheEgressLimitTheKyvernoTestsRead$' . -update` |
| `mitstack-verify-image-signatures-private-registry` | `go test -count=1 -run '^TestSignaturePolicy_RendersForAPrivateRegistryThePolicyLoginCopiesAndEgressLimitTheKyvernoTestsRead$' . -update` |

Read the changed lines before you commit them. The flag records whatever the kit
renders, right or wrong.

## What the cases cover

| Case | What it judges |
|---|---|
| One per policy, under the policy's name | Objects that pass and objects that are refused |
| `report-admission-fixtures` | The objects the [node report](node-report.md) tries. Five break one rule each. Pod Security refuses the sixth, so no policy may |
| `kube-app-deploy` | An app's Deployment, and a Job on the pinned helper image and on four wrong forms of it |
| `cloudnative-pg` | The Postgres pods an operator starts, with their backup container |
| `acme-http01-solver` | The pod that answers a certificate authority's check |

CI runs the signature policy three more times:

| Run | What it proves |
|---|---|
| With only the hosts open that the policy's own network limit names | The limit is wide enough to check a signature |
| With Sigstore out of reach | New pods of the listed repositories are refused |
| On pods in `mitstack-node` and `kube-system` | The policy leaves them alone |

## What no test shows

**Known gap: a signature in a private registry.** The Kyverno CLI reads a login only
from objects inside the case, and CI has no private registry. Only a cluster with
External Secrets and a registry that refuses anonymous reads shows it.

**Known gap: debug containers.** Two rules have a second policy that judges a
[debug container](isolation.md#debug-containers-follow-the-same-rules) added to a
running pod. The CLI can test such a request since v1.20.0, but no case does yet. A Go
test only holds the second policy equal to the first. To see one refused, use a local
test cluster. `kind create cluster` also makes it the current cluster of `kubectl`:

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

The `kubectl debug` command must fail with a message that opens
`mitstack-require-image-digest:`.
