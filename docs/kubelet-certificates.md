# Who verifies a kubelet's certificate

This page is for you when `kubectl logs` fails on a node, or when a cluster's
health names a kubelet whose certificate is not verified. The kubelet is the agent
that runs a node's pods. Back to [the README](../README.md).

## How a kubelet gets its certificate

Each kubelet asks the cluster to sign its certificate. The approver,
`kubelet-serving-cert-approver` in `kube-system`, approves a request that a node
makes in its own name, and the controller manager signs it. The approver does not
check that every address in the request belongs to that node.

Until its request is approved, a kubelet serves no certificate at all. `kubectl
logs`, `exec` and `port-forward` then fail on that node, and the
[Collector](telemetry.md) reads none of its metrics.

## When the API server starts checking

An API server that checks certificates cannot reach a kubelet whose certificate
does not verify. The kit therefore turns the check on in this order:

1. The [node report](node-report.md) calls every kubelet and records the result as
   `kubeletServing`.
2. When every node reads `verified`, `Read.EveryKubeletVerified` is true, and the
   next [rollout Job](zone-rollout.md) gives each API server the argument
   `--kubelet-certificate-authority`. The node does not reboot.
3. The Job waits up to 300 seconds until that API server runs with the argument
   and is ready. Otherwise it fails, names the node, and leaves the next node
   alone.

A node that has the check carries the annotation
`mitstack.dev/verifies-kubelets: "true"`. It keeps the check when a kubelet later
fails to verify, until the node takes another release.

A cluster can need two passes. When some kubelet is not verified after the first,
the second one runs at the next subscribe or upgrade. Until then, a status read
names the API servers that do not check yet.

## What to do about an unverified kubelet

| What the report reads | What it means | What to do |
|---|---|---|
| Unverified, with curl's exit 35 | The handshake failed, most often because the certificate request was never approved | Check that the approver runs and that the node's request was approved |
| Unverified, with curl's exit 60 | Another authority signed the certificate | Check which certificate the kubelet serves |
| `null` | The call never reached the kubelet, so nothing is known of its certificate | Read the report pod's log, which names the node and curl's error |

For the first two, the cluster's health gives the cause
`controlplane.CauseKubeletUnverified`. A block's entry in mitstack's catalogue must
list that cause word for word. A `null` gives no cause, but it keeps the check from being
turned on.

The code is in `noderollout/`, `nodeconfig/rerender.go` and `report/members.go`.
