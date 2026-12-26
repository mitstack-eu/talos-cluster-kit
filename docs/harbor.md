# How a cluster runs its own image registry

This page is for a block author who gives a cluster Harbor, a registry that
stores container images, scans them and serves them. Harbor is off by default. It
runs only on a cluster that [hosts the platform](hosting-the-platform.md). Back to
[the README](../README.md).

## Switch it on

Fill `Plane.Harbor`. The bucket fields come from the outputs of a bucket your
block requires:

```go
plane.Harbor = &components.HarborInputs{
	Host:          "registry.example.com",
	Bucket:        "registry-layers",
	Region:        "nl-ams",
	Endpoint:      "https://s3.storage.example.com",
	LeaseResource: "registry-bucket", // the requirement the bucket's key is leased from
	Pushers: []components.HarborPusher{
		{Repository: "123456789", Project: "shop"},
	},
}
```

A block on the [robot cluster module](operator-module.md) returns a
`robotcluster.HarborRequest` from `Config.Harbor` instead, with the host, the
requirement's name and the pushers. The module reads the bucket from the binding.

The kit refuses:

- a host that is no DNS name
- a bucket with only some of its four fields set
- a cluster without the hosting set
- a repository that is not a numeric GitHub id, or that is listed twice
- a project name Harbor would refuse. It takes lower-case letters and digits,
  joined one at a time by `.`, `_` or `-`, up to 255 characters

## Where the images are kept

**With a bucket,** the layers sit under `harbor/<subscription>/`, so clusters can
share one bucket. Three instances of the registry run, and a drain stops one at a
time.

**Without a bucket,** leave the four fields empty. The layers then sit in a volume
of 5 GiB on one node's disk:

- The registry runs one instance, so nobody can pull while that node is drained.
- **The images are lost with that node**, also when the kit replaces or removes it,
  and when Harbor is switched off. After the loss of a node Harbor still lists the
  images but can serve none of them until each is pushed again.
- The size is not enforced, so the images can fill the node's disk.

A bucket you bind later takes over at the next subscribe or upgrade. **The images
on the disk are not copied and their volume is deleted**, so push each one again.

Harbor's Postgres database runs three instances on the nodes' disks. The kit sets
no backup for it.

## Let a repository push

A listed GitHub repository pushes without a stored password. Its workflow must run
on a push to `main`:

1. Ask GitHub for a token whose audience is `https://<host>`, and post it to
   `https://<host>/v1/auth/jwt/login` with the role `github-<repository id>`. This
   login lasts fifteen minutes.
2. Read `/v1/harbor/creds/github-<repository id>` with that login. The answer is a
   Harbor account that may push to the repository's project for ten minutes.
3. Push to `<host>/<project>/<image>`, then post to `/v1/auth/token/revoke-self`.

Find the id with `GET https://api.github.com/repos/<owner>/<name>`. It stays the
same when the repository is renamed. A run started by any other event or on
another branch gets no login.

An hourly CronJob creates each listed project as private, with a scan of every
pushed image. Until its first run after you list a repository, step 2 fails.
Listing the first repository restarts each OpenBao member once, one at a time. An
OpenBao [without the setup role](openbao.md#give-an-earlier-store-the-setup-role)
restarts none of them until its owner has added that role.

A repository you take off the list loses its login.

## Let an app pull

Two things give an app's pods the login, and the block that owns the app's
namespace does both:

1. Label the namespace `mitstack.dev/harbor-pull: "true"`. External Secrets then
   copies the Secret `harbor-pull-account` there and refreshes it every 15 minutes.
2. List `harbor-pull-account` in the `imagePullSecrets` of the app's service
   account.

The registry rule for pods accepts Harbor's address while Harbor is on.

## What the cluster checks and renews

| Job | When | What it does |
|---|---|---|
| `mitstack-harbor-bucket-key` | Every 6 hours, with a bucket | Leases the bucket's key for 14 hours and restarts the registry on it. One failed run does no harm |
| `mitstack-harbor-pull-account` | Twice a day | Makes a new pull account that lives a day |
| `mitstack-harbor-check` | Every hour | Pushes and pulls a test image, and fails when a pull without a login works or any project is public |
| `mitstack-harbor-engine-account` | Every hour, at half past | Creates the listed projects and keeps the account that makes the push logins |

The [node report](node-report.md) carries a failed run. Only Harbor's `admin` may
create a project, and Harbor refuses a change of its settings through its API.

## When something fails

- **The library Job fails.** Harbor creates a public project named `library`,
  which the kit deletes after each sync. It leaves a `library` that holds an image
  and fails until someone deletes those images. The Application still reads
  Healthy, so look at its last sync.
- **The hourly check fails on a new cluster.** It can run before `library` is
  deleted. The next run should pass.
- **A push login answers 404 during an upgrade.** An upgrade can bring a new
  build of the plugin that makes the logins. It stops when another OpenBao member
  takes over halfway, and works again at the latest when the last member has
  restarted.
- **A standby OpenBao member restarts with exit code 2** during such an upgrade.
  OpenBao 2.7.1 and 2.7.3 crash on a standby whose plugin is stopped. When both
  standbys crash at once, OpenBao serves nothing until one is back. The crashes
  end once `mitstack-openbao-engine-settle` has succeeded.
- **The Job `mitstack-openbao-engine-settle` fails.** Read its log with
  `kubectl -n mitstack-node logs job/mitstack-openbao-engine-settle`. It names the
  OpenBao member whose plugin does not answer.

## What switching Harbor off removes

**Switching Harbor off deletes its database, so a later switch-on starts without
any project or image, even when the bucket still holds the layers.** The kit never
deletes anything in the bucket. Running pods go on, but no new pod is admitted
with an image under Harbor's address.

Whether the pull Secrets in the apps' namespaces go too has not been tested.

## Offer the registry to other blocks

A block on the module can offer Harbor as a resource. Declare it in the block's
manifest, on the same input your `Config.Harbor` reads, and set
`Config.Registry` to its name:

```yaml
resources:
  - {name: registry, type: hetzner.container-registry, when: {input: harbor, values: ["true"]}}
provides:
  - registry
```

| Output | Value |
|---|---|
| `registryHost` | Harbor's host |
| `pullSecret` | `harbor-pull-account`, the Secret in the namespace `harbor` |
| `loginMethod` | `openbao-jwt`, only with a pusher |
| `loginAddress` | `https://<host>`, only with a pusher |
| `pushPaths` | A JSON object from each repository id to its project, such as `{"123456789":"shop"}`, only with a pusher |

The registry reads as present only while the whole cluster does. The code is in
`components/harbor.go` and `operator/robotcluster/harbor.go`.
