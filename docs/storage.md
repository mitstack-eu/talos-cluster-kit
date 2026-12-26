# Where an app's volume keeps its data

This page is for anyone whose app asks a cluster for disk space. Back to
[the README](../README.md).

A volume claim is an app's request for disk space. Every cluster serves claims
from one storage class, `local-path`, which is the default. Each volume is a
directory on the disk of the node that first ran a pod with the claim. This
means:

- **The data is lost when that node's machine is lost or replaced.** Keep copies
  on other nodes, as a Postgres cluster of three instances does.
- Every later pod with the claim runs on the same node, and waits while that node
  is away.
- Deleting the claim deletes the data.
- The size you ask for is not enforced, and resizing changes nothing. One claim
  can fill the disk that the node's images and logs share.

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data
  namespace: app-shop
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 10Gi
```

[How a worker is replaced](node-replacement.md) says what happens to a claim whose
node goes.

Rancher's local path provisioner serves the class from the namespace
`local-path-storage`. Its service account can start pods there with access to a
node's disk, so treat a right to use that account as a right over every node.
`components/local-path-provisioner/` holds its manifests.
