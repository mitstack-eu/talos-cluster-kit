# How a cluster keeps its secrets in OpenBao

This page is for whoever runs or changes the secret store of a cluster that
[hosts the platform](hosting-the-platform.md). It covers how apps read secrets, who
holds the keys, what happens to a removed app's secrets, and what to do when a Job
fails. Back to [the README](../README.md).

OpenBao runs as three members, one on each control-plane node. One is active and
answers every request. The other two hold the same data and take over when it
stops.

## How an app reads its secrets

External Secrets copies values from OpenBao into Kubernetes Secrets. A block gives
each app a `SecretStore` with this server and authority:

```yaml
provider:
  vault:
    server: https://openbao-active.openbao.svc:8200
    caProvider: {type: ConfigMap, name: openbao-ca, key: ca.crt}
```

Take the address from `components.OpenBaoActiveAddress`. It always leads to the
active member. The Service `openbao` spreads calls over all three members instead,
and the two others then log errors about tokens although each call succeeds.

| Role | Who may log in | What it may do | Login lasts |
|---|---|---|---|
| `app-secrets-reader` | The service account of that name in a namespace `app-*` | Read `kv/data/apps/<namespace>/*` | 15 minutes |
| `app-secrets-writer` | The service account of that name in a namespace `app-*` | Create, read and update there | 5 minutes |

Neither role reaches another namespace, and neither may delete. A new app needs
nothing written in OpenBao. So whoever may create a namespace named `app-*` with
such an account can reach that name's secrets. Leave that right with the block that
creates the apps' namespaces.

## Who holds the root token

The Job `mitstack-openbao-init` in `mitstack-node` sets OpenBao up when the cluster
is built. It commits the root token and the recovery key to the cluster repository
as `openbao-init.asc`. Both are encrypted to the owner's OpenPGP key, so only the
owner can read them. **That file is the only place either one is kept.**

| OpenBao | `openbao-init.asc` | What the Job does |
|---|---|---|
| Not set up | Absent | Sets it up and commits the file |
| Set up | Present | Changes nothing |
| Set up | Absent | Fails and says the root token and recovery key are lost |
| Not set up | Present | Fails first, since the file may open another store |

The Job waits and tries again when OpenBao gives no answer or answers 429, 500 or
503. It stops at 400, 403, 404 or 405, and its log names the request. When it stops
after the commit, or its pod is lost then, part of the setup may be missing. The
setup Job below then writes missing policies and roles. A missing `kv` store or
login method stays for the owner, who writes it with the root token.

## How policies and roles stay current

The CronJob `mitstack-openbao-setup` runs every hour. It writes every policy and
role that `openbaoinit/declared.json` declares and deletes those its `retired` lists
name. It leaves anything else a person wrote. To change a policy for every cluster,
change that file and release the kit.

The Job can write any policy, so a pod that runs under its account can reach every
secret. Whoever may create pods in `mitstack-node` has that reach.

## What happens to a removed app's secrets

**The setup Job deletes a removed app's secrets for good, a day after the
removal.** It does so only when all of these hold:

- The app's namespace is gone from the cluster.
- The cluster repository's default branch holds no file of the app.
- A commit on that branch removed `cluster/<namespace>-namespace.json`.
- That commit is more than 24 hours old.

To keep the secrets, revert the removal or add the app again under the same name
within that day. The day counts from the time in the commit. A commit made
yesterday and pushed straight to the branch today gets no 24 hours, while a merge
does. It also counts while Argo CD's sync is paused.

OpenBao's [snapshots](snapshots-and-etcd-recovery.md) still hold the values until
they expire. When a removed app holds a value deeper than `apps/<namespace>/<name>`,
the Job deletes nothing of that app and fails, naming it. Delete those secrets with
the root token.

## Give an earlier store the setup role

An OpenBao that a kit release before v0.172.0 set up has no role for the setup Job,
so the Job fails at its login. The owner hands it the root token once. You need the
cluster repository, this kit, Go, and gpg with the owner's private key:

1. In the clone of the cluster repository, seal the root token:

   ```bash
   awk '/^OpenBao recovery key:/{exit} NR>1' openbao-init.asc | gpg --decrypt |
     go run -C ~/talos-cluster-kit ./cmd/openbao-seal-root --certificate "$PWD/sealed-secrets.crt" > cluster/openbao-root-token.yaml
   ```

   When this fails it leaves an empty file. Delete that file and commit nothing.
2. Commit and push `cluster/openbao-root-token.yaml`.

On its next run the Job writes its role, commits a new root token to
`openbao-init.asc`, revokes the old one and removes the sealed file. Until then the
Secret `mitstack-openbao-root-token` in the cluster holds a working root token, and
whoever may read that Secret has every right in OpenBao. Do not
encrypt `openbao-init.asc` again by hand meanwhile.

| What the Job says | What to do |
|---|---|
| OpenBao refuses the login, and there is no sealed file | Do the two steps above |
| It cannot read `sealed-secrets.crt` | Restore that file in the repository |
| The token is sealed to another certificate | Seal it again with the repository's `sealed-secrets.crt` |
| Sealed Secrets has not opened the file yet | Wait for the next run |
| OpenBao refuses the sealed token, and no commit replaced it | Seal a root token OpenBao accepts |
| The new root token stopped working | Make one with `bao operator generate-root` and the recovery key in `openbao-init.asc`. **Only this one run fails**, and the next ends green, so act on it |

A run whose pod is killed while it swaps the tokens can leave an extra root token
valid that no file records.

## How the members take a new version

A release that changes OpenBao's image or settings adds the Job
`mitstack-openbao-rollout`. The StatefulSet itself replaces no pod, because its
update strategy is `OnDelete`. The Job evicts one member at a time, the outdated
standbys first and the active one last. Before each one it requires that all three
members are ready and unsealed, that exactly one is active, and that OpenBao's
disruption budget allows an eviction. It goes on only when the replaced member has
caught up with the data the active one had.

The Job allows a member 300 seconds to return and 30 seconds for every other step.
When a step takes longer or is refused, it stops and moves no other member. Its log
names the member and the reason. Argo CD tries again after 30 seconds, and later
after up to 5 minutes.

Do not delete the members' pods yourself to speed this up: OpenBao asks that no
older member ever takes over from a newer one. A change in leadership during the
run is safe, since the Job reads the members again before each eviction.

## Where the data is

Each member keeps its data on its own node, in the volume `openbao` at
`/var/mnt/openbao`. That volume is lost with the node, and the other two members
bring a new one up to date. The volume has no space of its own: it shares the
node's disk.

The code is in `openbaoinit/`, `components/openbaosetup.go` and
`rollout/scripts/openbao-rollout.sh`.
