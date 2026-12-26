# How to prove a change on a scratch cluster

A scratch cluster is a real cluster that lives for one test. This page is for a
maintainer of the kit who changes a component, a pin or a server's start-up. The
Go tests show what the kit renders. Only a cluster shows that Hetzner,
Kubernetes and the component accept it.

`cmd/scratch-cluster` builds the cluster from one commit on Hetzner Cloud, with
three control-plane nodes and one worker. It then runs the checks. A small server
beside the cluster stands in for mitstack's platform. The servers cost money until
you run the teardown.

## What you need first

Run it from a clone you may push to, on a machine with `go`, `git`, `gh`,
`docker buildx`, `ssh`, `curl` and `/dev/shm`. Use accounts kept for tests, and
put these in the environment:

| Variable | Value |
|---|---|
| `HCLOUD_SCRATCH_TOKEN` | A read and write token of a Hetzner Cloud project for tests |
| `GITHUB_SCRATCH_OWNER` | The GitHub organisation that gets the cluster's repository. It must be the one whose CI pushed the tools image. |
| `GITHUB_SCRATCH_TOKEN` | A classic token with `repo`, `delete_repo`, `read:org`, `read:packages` and `delete:packages`. It can delete any repository its owner can, so never use a production login. |
| `SCW_SCRATCH_ACCESS_KEY`, `SCW_SCRATCH_SECRET_KEY` | An API key of a Scaleway project for tests, which holds Harbor's bucket |
| `MITSTACK_EGRESS_IPV4` | Your own public IPv4 address, the only one the cluster's jump host admits |

The command names each missing or malformed value and makes nothing until all are
right.

## How to run it

Choose a label of 3 to 30 lowercase letters, digits and dashes that starts with
a letter. Everything the run makes carries it. Push the commit first. Then let CI
push the commit's tools image, the image the cluster's own Jobs run in:

```bash
label=my-change
gh workflow run ci.yml --ref "$(git branch --show-current)" -f scratch_label="$label"
```

The job `scratch tools image` prints the image's full name. Pass that to the
run, with the commit's full 40-character name:

```bash
cd cmd/scratch-cluster
go run . -label "$label" -commit "$(git rev-parse HEAD)" -tools-image "$tools_image"
```

The run waits up to 90 minutes for the cluster. Its exit status tells you the
result:

| Status | Meaning |
|---|---|
| 0 | Every check passed |
| 1 | A check or a step failed, and what was made still stands |
| 2 | The run refused before it made anything |

If the run fails, correct the cause and start it again with the same flags. It
carries on with the cluster that stands. To prove an upgrade, run again with the
same label, a newer commit and that commit's own tools image. The run keeps its
state and the cluster's keys in `~/.cache/scratch-cluster/<label>/`.

A run that is killed can leave its SSH tunnel behind. Find it with
`pgrep -af 'ssh -N'` and stop that process.

## What each flag adds

| Flag | What it adds |
|---|---|
| `-harbor-on-disk` | [Harbor](harbor.md), with its layers on the cluster's disks. Use this one to prove a push and a pull. |
| `-harbor` | Harbor with its layers in a bucket. The stand-in hands out no key for the bucket, so this run proves no push. |
| `-harbor-slow-push 90s` | One upload to Harbor that lasts at least this long. Use it with `-harbor-on-disk`. |
| `-every-location` | One worker in each of the three locations |
| `-telemetry` | A check of [the logs and metrics](telemetry.md) that arrive from each node |
| `-gateway-egress-ports 80` | A fetch from outside through the gateways. The check passes for port 80 only. |
| `-reach-hosts <file>` | [The egress guard](egress-guard.md), serving the hosts in the file |
| `-reach-hosts-next <file>` | A longer list the guard must take over while it runs. It needs `-reach-hosts`. |
| `-attack` | Calls the guard must refuse. It needs `-reach-hosts` and `-every-location`. |
| `-autoscaler` | [The cluster autoscaler](cluster-autoscaler.md). **Known gap: no run with this flag passes today.** |

The autoscaler run fails because the kit refuses the autoscaler, with
`project-shared`, while the Hetzner project holds a server the cluster does not
own. The run's own stand-in is such a server.

Some flags have a rule of their own:

- Harbor needs `-every-location` from the first start. Without it, take the cluster
  down and start again. When Harbor's certificate stays unissued, the run prints why.
  Look first for the status 429, which means that Let's Encrypt refuses more
  certificates for now.
- A file of hosts has one line for each host, `<block> <host> <port>`, and `#`
  starts a comment. The files in `cmd/scratch-cluster/testdata` are examples. A
  wildcard, an IP address and port 22 are refused.

## How to take it down

```bash
go run . -label "$label" -teardown
```

The teardown deletes everything that carries the label at Hetzner, GitHub and
Scaleway, then counts what is left. It is finished only when every count reads
zero. Until then keep the directory under `~/.cache/scratch-cluster/`, because
the delete reads the cluster's keys there, and run the command again.

It leaves alone what it cannot recognise as the run's own: a repository without
the run's two topics, a tools image that also carries another tag, and a bucket
without the run's tag. For such a bucket it fails and names it.

## What a scratch cluster does not prove

- The stand-in answers as the test wrote it. The real platform's answers stay
  unproven.
- The attack does not provoke four of the guard's refusal reasons: `stale_set`,
  `no_set`, `no_host_port` and `tunnel_host_unknown`.
- No dedicated server takes part. The rescue system of a real one and its first
  start are not covered.

A separate test runs [the install helper](robot-workers.md) against a Cloud server
that plays the dedicated one. Run it from `cmd/scratch-cluster` with the Hetzner
token and your own address in the environment:

```bash
go test ./ -run TestScratch_ -tags scratch -v -count=1 -timeout 60m
```

## Four changes you prove by hand

No command checks these on a cluster. Make each proof before the release that
carries the change, and delete what it made afterwards by its label. The steps
stand in the kit's earlier README, at a fixed commit. They were written for
mitstack's own maintainers, so use your own project and token.

| Change | What must hold before you release |
|---|---|
| [How the image server or the rescue script works](https://github.com/mitstack-eu/talos-cluster-kit/blob/30faf7962f4b34cc379d023dd8b7888879a94b1a/README.md#how-you-prove-the-image-server-and-the-fetch-on-real-hetzner-servers) | The image server answers, the image is written, and the disk shows its partitions |
| [Which proxies Traefik trusts, or the ingress load balancer's address](https://github.com/mitstack-eu/talos-cluster-kit/blob/30faf7962f4b34cc379d023dd8b7888879a94b1a/README.md#how-you-prove-traefiks-proxy-trust-on-real-hetzner-resources) | A visitor is recorded under their own address, and a forged PROXY header from a gateway is ignored |
| [A smaller set of rights for a component](https://github.com/mitstack-eu/talos-cluster-kit/blob/30faf7962f4b34cc379d023dd8b7888879a94b1a/README.md#how-you-prove-a-components-rights-on-a-real-cluster) | Each component has done its work, no log says `is forbidden`, and every policy reads ready |
| [The Talos release, or how Talos's own logs are read](https://github.com/mitstack-eu/talos-cluster-kit/blob/30faf7962f4b34cc379d023dd8b7888879a94b1a/README.md#how-you-prove-log-forwarding-on-a-real-cluster) | Each service's lines arrive, a made-up password in them reads `****`, and no node restarted |
