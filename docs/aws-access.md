# How AWS trusts a cluster's tokens

This page is for a block author whose pods call AWS, for example to pull an
image from a private registry, without a stored AWS key. Back to
[the README](../README.md).

A pod can show AWS a short-lived token that Kubernetes issues for its service
account. AWS accepts the token when two things hold:

- The AWS account has an IAM OIDC provider for the cluster's issuer, the URL
  that every token names.
- AWS can read two public files at that URL: a description of the issuer, and
  the public keys that check a token's signature.

The API server serves both files on the private network only, so they must be
published elsewhere:

1. Pass a public `https` URL as `Cluster.ServiceAccountIssuer`, without a query
   or a fragment. `Render` refuses any other. The `controlplane` package mints
   one for each cluster, an address in an S3 bucket with the subscription's id
   as its path, and returns it among the plane's outputs.
2. The [node report](node-report.md) carries the cluster's public keys to the
   platform.
3. The platform publishes both files at that URL.

The platform keeps the first set of keys a cluster reports. It takes another set
only with a token signed by a key it already holds. The signing key comes from
the cluster's own secrets, so the keys stay the same for the cluster's life.

The code is in `nodeconfig/nodeconfig.go`, `controlplane/identity.go` and
`report/scripts/report.sh`.
