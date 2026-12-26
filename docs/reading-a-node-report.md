# How to read a node report

This page helps you answer a question about a cluster from its reports alone,
without access to the cluster. [What the node report carries](node-report.md)
lists every field. Back to [the README](../README.md).

## Fetch the reports

A member of the organisation that owns the cluster fetches the newest reports
from mitstack's API, newest first. You need an API token from the console's
Settings page and the id of the cluster's subscription, its record on mitstack.
Put the API's address in `MITSTACK_API` and the token in `MITSTACK_API_TOKEN`:

```bash
curl -sf -H "Authorization: Bearer $MITSTACK_API_TOKEN" \
  "$MITSTACK_API/v1/subscriptions/sub_0123456789ab/node-reports" > reports.json
```

A cluster reports every five minutes, and the platform keeps a limited number.
Save the reports from before a change while they are still there.

## Find why a deploy failed

1. Find the Application under `argocd.applications`. Its `revision` is the commit
   Argo CD last compared. Judge the health only when that is your commit. `null`
   means that there is none to judge, as for an Application with several sources.
2. Read `operation`, the last sync. Its `message` is Argo CD's reason while the
   sync has not succeeded.
3. Look through `resources` for an object whose `health` is not `Healthy`, and
   read its `message`. A `health` of `null` means Argo CD has no health check for
   that object.
4. Find the pod under `pods`. A waiting container gives its `reason` and
   `message`, such as an image that cannot be pulled. A pod with `unschedulable`
   gives the scheduler's `schedulingMessage`.

A failed Job of the kit gives the end of its log as `message` on its container.
A runner pod's failed container gives it under `lastFailure`.

A CronJob reads as Healthy whatever its last run did. Look in `scheduledJobs` for
`failedSinceSuccess`, which names the failed Job, the time and the reason.

## See whether a node rebooted

A node gets a new `bootID` at each boot. This compares the oldest and the newest
report you saved:

```bash
jq '(.reports | last) as $before | .reports[0] as $after
  | {before: $before.receivedAt, after: $after.receivedAt, nodes: [$after.body.nodes[]
    | . as $node | ($before.body.nodes[] | select(.name == $node.name) | .bootID) as $was
    | {name, rebooted: (if $was == null or .bootID == null then null else $was != .bootID end)}]}' reports.json
```

It says something about an upgrade only when `before` is earlier than its start
and `after` later than its end. `null` means that a report lists no boot ID, and
a node in only one of the two is left out.

## See what still works while a node or a zone is off

Compare a report from before the loss, one during it and one after. These members
exist on a cluster that runs OpenBao:

| Question | Where to look | What a working service shows |
|---|---|---|
| Does each OpenBao member serve secrets? | `openbao.members[].knownValue.sha256` | The same hash on each unsealed member |
| Does External Secrets refresh? | `serviceProbe.externalSecrets[].refreshedAt` | A time at most about 5 minutes before the report |
| Does cert-manager renew? | `serviceProbe.certificates[].issuedAt` | A time at most about 15 minutes before the report |
| Does Sealed Secrets open a file? | `serviceProbe.sealedSecrets[]` | `synced` is `true` for a file you commit during the loss |
| Is each database instance up? | `cloudNativePG[].instanceStatus[]` | One `primary`, the others `replica`, each `ready` |

An empty list counts as a failed reading. A standby OpenBao member may pass the
read on to the active one, so its hash proves only that you get an answer through
it. A database instance reads `unreadable` with a reason in place of its two
replication flags when the report could not check its certificate. That is
normal for a database whose certificate comes from CloudNativePG itself, and on
a cluster that does not host the platform.

To test Sealed Secrets, seal a made-up value with `kubeseal` for the namespace
`mitstack-service-probe`, under a name you have not used. Commit it to the cluster
repository while the node is off, and remove it afterwards.

The report counts no database rows, so it cannot tell whether a failover lost a
write.

If someone deletes the known value, run
`bao kv metadata delete kv/probe/known` as well. OpenBao's hourly setup Job then
writes it again.

## Find a pod the mesh lost

After a reboot, a pod can run while its node's proxy does not carry its traffic.
Look at `nodeMesh[].ztunnel.notHeld`:

- A pod with `meshRedirection` `"enabled"` should be carried and is not.
- A pod with `null` there is one the mesh never carries, such as CoreDNS.

When `holdsFromRunStart` is `false`, the proxy's oldest log lines are gone, and
the list can name a pod that is carried after all.

## Check that nobody can sign in to Argo CD

The kit turns off Argo CD's `admin` account and its single sign-on, so nobody
signs in. Under `argocd.routes`, the entry for `/api/v1/settings` then reads
`"userLoginsDisabled": true`. Take only `true` as proof. The field reads `null`
when a login is on, and also when the answer could not be read.
