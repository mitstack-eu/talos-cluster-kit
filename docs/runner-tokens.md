# How the runners get their GitHub token, and how dead runners go

This page is for whoever operates a cluster with [CI runners](runner-services.md),
and for a block author who reports their health. It explains how the cluster
renews its GitHub token, what a failed renewal does, and how runners that no
longer exist leave GitHub's list. Back to [the README](../README.md).

## Where the token comes from

The kit holds no GitHub key. mitstack lends the cluster a token that lives an
hour and may only manage the organisation's own runners. The CronJob
`mitstack-runner-lease` in `mitstack-node` asks for a new one every 30 minutes,
so one failed run does no harm. The picture shows a run, and that it changes
nothing in the cluster until the answer has passed its check.

```mermaid
sequenceDiagram
    participant L as Lease Job
    participant M as mitstack
    participant K as Kubernetes API
    participant A as Runner controller
    L->>M: ask for a token,<br/>with the cluster's report token
    alt no answer, or a passing fault
        L->>M: ask again every 15 seconds,<br/>for up to 10 minutes
    else refused, or a token that fails the check
        L->>L: fail and change nothing
    else a token that ends within 65 minutes
        L->>K: write it into<br/>mitstack-runner-token
        L->>K: delete the listeners' pods
        L->>K: write it into<br/>mitstack-runner-sweep-token
        A->>K: start new listeners<br/>on the new token
    end
```

A listener, the program that waits at GitHub for jobs, keeps the token it started
with. That is why the Job deletes it. ARC, GitHub's program that starts the job
pods, makes a new one. No job's pod is touched.

Both Secrets start empty. The first run comes at the next full or half hour after
the build, and ARC keeps trying to register the runners until then.

## When a renewal fails

| What fails | What happens |
|---|---|
| mitstack gives no answer, or answers 408, 429, 500, 502, 503 or 504 | The Job asks again as the picture shows, then fails with the last status and the resource |
| mitstack answers anything else but 200 | The Job fails at once and names the status. The next run tries again |
| The answer holds no token, or an expiry that has passed or lies more than 65 minutes ahead | The Job fails and writes nothing |
| `mitstack-runner-token` refuses the change | The Job fails. The listeners keep the token they hold |
| The listeners cannot be deleted | The Job fails with "wrote the GitHub token but could not restart the listener" |
| `mitstack-runner-sweep-token` refuses the change | The Job fails. The runners use the new token, and the removal of dead runners uses the one before |

A failed run is not retried before the next half hour. The Job never prints the
token or puts it on a command line.

## Who can use the token

**Whoever holds the token can register a runner that takes jobs from any
repository of the organisation.** So these four use it, and each runs only on
control-plane nodes, where no job's pod may run:

| Pod | What it does with the token |
|---|---|
| ARC's controller | Registers the scale sets |
| Each listener | Waits for jobs |
| The lease Job | Writes it to both Secrets |
| [The node report](node-report.md) | Removes dead runners, with the copy in `mitstack-runner-sweep-token` |

A job's pod mounts no service account token, and no role of its account reads
the Secret. [Runner isolation](runner-isolation.md) says what this leaves open.

The lease Job's account may patch the two Secrets and delete pods in
`mitstack-runners`. It can read, list and create nothing. Kubernetes would let
it delete any pod of that namespace, so only the label in the Job's own call
limits the deletion to listeners.

## How dead runners are removed

ARC registers a runner at GitHub for each job and removes it afterwards. A pod
that is killed in the middle of a job, or a restart of ARC's controller, can
leave the registration behind. GitHub then lists a runner that is offline for
good. Such a runner is dead, and the runner group fills up with them.

Each node report, every five minutes, runs a sweep:

1. It finds your runner group among the organisation's first 100 groups, and
   reads up to 300 of its runners.
2. It then reads which pods and runner objects exist in `mitstack-runners`. In
   this order a runner that is only starting up is always recognised.
3. It picks each runner that is offline, has no pod and no object, and carries a
   name that ARC made for one of the three scale sets. It judges all three, also
   a size that has no scale set now.
4. It removes at most 10 of them. The next run starts further down the list, so
   10 that GitHub keeps refusing cannot block the rest.

It leaves a runner that GitHub calls busy for a later run, and stops when GitHub
limits its calls. **When any of its reads fails or makes no sense, it removes
nothing.** GitHub's answer 404 counts as removed. Nobody has proven that GitHub
never answers 404 to a token without the right to remove.

The sweep sends the token to `https://api.github.com` alone. No setting changes
that address.

### Which runners the sweep takes for its own

GitHub does not say which scale set a runner belongs to, so the sweep goes by the
group and the name: `<scale set>-runner-` and five characters out of
`bcdfghjklmnpqrstvwxz2456789`, such as `ci-runner-tlmgf`. Keep these rules:

- **Give one runner group and scale set name to one cluster only.** A second
  cluster with both would share the scale set, and its sweep could remove
  runners that the first one is starting.
- **Keep every scale set name within 50 characters**, `-medium` and `-large`
  included. Kubernetes cuts the part before the five characters to 58, so longer
  names in one group can look alike.
- Do not give a runner you register by hand such a name. `ci-runner-dev01` is
  safe, because those endings never occur. `ci-runner-gh2x4` fits, and the sweep
  removes it once it is offline.

## Read what the sweep did

The report's member `runners` has one entry for each scale set, in the order
small, medium, large:

```json
{
  "scaleSet": "ci",
  "listed": 3,
  "removed": ["ci-runner-tlmgf"],
  "unremoved": [{"id": 22, "name": "ci-runner-m4n5b", "status": 403, "message": "the message GitHub answered with"}],
  "busy": ["ci-runner-h5j6k"],
  "deferred": 1,
  "unlisted": 0
}
```

| Field | Meaning |
|---|---|
| `listed` | How many runners of the group carry this scale set's name, in any state |
| `removed` | The runners GitHub removed, or no longer knew |
| `unremoved` | The removals GitHub refused, with its message cut to 256 characters. The next run asks again. Status 403 means that the token may not remove runners |
| `busy` | Dead runners that GitHub still calls busy |
| `deferred` | How many wait for a later run, busy ones included |
| `unlisted` | How many runners of the group lie past the 300 that were read. It is the same in every entry |

An entry with `unread` in place of these gives the reason why the sweep could not
judge. An entry with `skipped` means that no token has arrived yet.

## Report it as your block's health

On the robot cluster module, `Cluster.RunnersProblem` returns a text for each
fault, or an empty text. Report your runners as unhealthy with that text. It
judges the newest report whose reads all succeeded, and names these cases:

- The runner inputs or the node reports cannot be read.
- No complete report has arrived, or the newest is more than 15 minutes old.
- The report has no `runners` member, or an entry is unreadable, names an unknown
  scale set, or has `unread`, `skipped` or no `listed`.
- `unlisted` is above zero, because a dead runner past the 300 stays listed.
- A runner read as busy in two reports 30 minutes or more apart. The sweep never
  removes it, and GitHub names no time after which it would let go.
- A runner counted as removed in an earlier report was removed again, so GitHub
  still lists it.

A refused removal and a backlog of dead runners read as healthy, because later
runs work through both.

The code is in `controlplane/scripts/cluster-tokens.sh`,
`controlplane/manifests/runner-token.yaml`, `report/scripts/report.sh`,
`report/urlguard.go` and `operator/robotcluster/runners.go`.
