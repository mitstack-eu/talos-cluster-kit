# How to let a cluster run only signed images

This page is for a block author who wants a cluster to refuse an image that the
right build pipeline did not sign. It covers the list you pass, its limits, and
the login a private registry needs. Back to [the README](../README.md).

The kit checks keyless signatures: the pipeline signs with a short-lived
certificate from Sigstore, a public signing service, that names the pipeline. No
key has to be kept.

## Pass the list

Fill `Plane.Signers` with one `components.Signer` per repository. A block on the
robot cluster module gives the same list in the param `signers`, where a comma
separates the entries and `|` the fields:

| Field | What it holds |
|---|---|
| Repository | The exact image repository, without a tag, digest or pattern |
| Issuer | The CI provider's address in the certificate, such as `https://token.actions.githubusercontent.com` |
| Subject | The pipeline in the certificate, such as `https://github.com/acme/shop/.github/workflows/build.yml@refs/heads/main` |
| Pull Secret | Only for a private registry: the Secret with its login, as `namespace/name` |

```text
ghcr.io/acme/shop-web|https://token.actions.githubusercontent.com|https://github.com/acme/shop/.github/workflows/build.yml@refs/heads/main
```

Name a workflow that only your trusted pipeline can run. The check reads the
issuer and the subject alone. Another repository that calls the same reusable
workflow at the same branch gets the same subject, and would pass.

Every upgrade carries the whole list. **An empty list, or a request without
`signers`, takes the policy away, and the cluster then checks no signature.** An
image of a repository outside the list passes on its digest alone.

## Which registries it reads

| Registry | Login |
|---|---|
| `ghcr.io` | None, so the repository must be public. The kit cannot check that, and a private one is refused |
| Amazon ECR, a private registry | The entry's pull Secret, only on a cluster that hosts the platform |
| Harbor on the same cluster | `harbor/harbor-pull-account`, once Harbor is on |

`SignaturePolicy` refuses any other registry, a repository named twice and a
pull Secret that does not fit its registry. It also refuses a list with:

- more than 8 entries or more than 2 different pull Secrets
- a repository or an issuer longer than 128 characters
- a subject longer than 256 characters
- a pull Secret whose namespace or name is longer than 63 characters, or holds
  anything but lowercase letters, digits and hyphens

The robot cluster module answers these with the class `invalid-param`, names the
entry, and changes nothing. The upgrade's dry run gives the same refusal. While
the subscription keeps such a list, the cluster's health reads unknown with the
same reason.

## Give Kyverno the login of a private registry

Kyverno reads logins from its own namespace only. External Secrets therefore
copies the pull Secret there every 15 minutes, as the service account
`mitstack-signature-logins`. Your block must let that account read the Secret:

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

Until that right exists, Kyverno refuses every image of the entry. After you
grant it, the copy appears at External Secrets' next retry, which comes later
the longer the read has failed.

Renew the pull Secret at least 15 minutes before its login expires. With an
expired login, Kyverno refuses each new pod whose image it has not checked
within the last hour.

## When Sigstore cannot be reached

Kyverno refuses new pods of the listed repositories until
`tuf-repo-cdn.sigstore.dev` answers again. Running pods go on, and other images
are admitted.

The policy also limits where Kyverno may connect: the API server, the cluster's
DNS, Sigstore, and the hosts of the listed registries. The code is
`components/signers.go`, and `components/admission/tests/` holds the cases.
