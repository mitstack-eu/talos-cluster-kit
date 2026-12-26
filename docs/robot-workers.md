# Running a worker on a dedicated Hetzner server

This page is for the author of a block, a capability a person adds to their
stack on mitstack, whose cluster has one worker on a rented dedicated server.
Hetzner manages those servers through its Robot service. The module
`operator/robotcluster` installs Talos on the server, keeps it in the cluster
and gives it back.

**The install erases the server. It clears every disk's arrays and signatures,
and writes the worker's image to the disk whose serial number sorts first.**
The module takes any working server the login may use, even one in use. It
refuses only a server whose name starts with `mitstack-` and is not this
cluster's own. Tell the person to check the number, and to move their data off
the server before they name it.

## What the server and the Robot login must allow

The person names the server in the setting `robotServerNumber`. The Hetzner
connection carries the Robot login in `robot_user` and `robot_password`. A
Robot login reaches every server of its account, so the connection's field
`robot_servers` can limit it to the numbers listed there, separated by commas.

The module refuses a server it cannot use before it changes anything:

| Refusal | What it means, and what to do |
|---|---|
| `missing-param`, `invalid-param` | `robotServerNumber` is empty or is no positive whole number |
| `missing-robot-access` | The connection holds no Robot login. Add it and retry |
| `missing-robot-server-list` | The block sets `Config.RobotServerListRequired`, and `robot_servers` is empty. Add the number |
| `robot-server-not-listed` | The list does not name this server. Add it if the server belongs to this cluster |
| `server-not-found` | The account holds no server with this number |
| `server-cancelled` | The server's contract is cancelled |
| `location-unsupported` | The server stands outside `fsn1`, `nbg1` and `hel1`, where a dedicated server's private network, the vSwitch, reaches the Cloud network |
| `server-taken` | The server's name starts with `mitstack-` and is another subscription's. A server with any other name is taken |
| `firewall-unavailable` | Robot offers no firewall for this server, and the module uses no server without one |

The server must also boot by UEFI. The first step below finds that out, and the
install fails when the server boots by legacy BIOS. Switch the firmware, then
send an Update that names the server.

## How the install runs

The operator never connects to the dedicated server. A short-lived Cloud server
in the customer's own project, the helper, logs in to Hetzner's rescue system
instead. The drawing shows who calls whom, and that each answer waits in a
mailbox on mitstack until the next subscribe call takes it.

```mermaid
sequenceDiagram
    participant M as mitstack
    participant O as Operator
    participant R as Hetzner Robot
    participant H as Helper
    participant D as Dedicated server
    participant J as Cluster
    participant I as Image server
    M->>O: subscribe, again<br/>until it is done
    O->>R: name the server,<br/>set vSwitch, firewall
    O->>R: order the rescue system
    O->>M: open a mailbox
    O->>H: create it through the Cloud API
    O->>R: reset the server,<br/>admit the helper
    H->>D: read firmware, card<br/>and disks over SSH
    H->>M: put the output in the mailbox
    O->>M: take the output
    O->>H: delete it
    O->>R: put the firewall back,<br/>reset to the disk
    O->>J: commit a Job to its Git repository
    J->>I: the Job orders it<br/>at Hetzner Cloud
    O->>H: create a second one, in the same way
    H->>D: start the write<br/>over SSH
    D->>I: fetch the image over the vSwitch, checking the key
    alt written
        O->>I: delete it
        D->>J: start and join
        J->>M: list the worker in the node report
        O->>M: read the report
    else image server silent, less than an hour old
        O->>H: begin the write again on a later call
    else the helper never answers
        O->>M: read the node reports<br/>of the next 15 minutes
    else other failure
        O->>I: delete it
        O-->>M: refuse with<br/>worker-install-failed
    end
```

When the hardware read fails, the operator refuses with `worker-install-failed`
before it orders the image server, and no disk is touched.

The labels on the cluster's Hetzner network record each step, so any later call
carries on from there. **Never remove or edit those labels by hand.** Without
`mitstack.dev/worker-install`, the next subscribe takes a running worker for a
new server, starts the install again and erases its disks.

Between the two helper steps, the operator connects the
vSwitch subnet `10.0.1.0/24` to the network. It then waits until the gateway in
`fsn1` holds its address, because the image server would take that address
otherwise. A Job builds the worker's configuration, because only the
control-plane nodes hold the keys a worker joins with.

These rules keep the keys inside the customer's project:

- The helper's firewall admits nothing inbound. Outbound it allows only port 22
  of the dedicated server and the mailbox.
- The dedicated server's firewall admits only the helper's address on port 22.
  Each step uses a new SSH key, which is deleted afterwards.
- The image server has no public address. It serves the image to the worker's
  vSwitch address only.
- The rescue system checks the image server's key before it clears a disk. With
  another key, or no answer, no disk is touched.

While the cluster waits for its worker, Argo CD, Istio's control plane and
Sealed Secrets may run on the control plane. The sealed Cloud token the Job uses
leaves the repository when nothing needs it any more.

## How long each step may take

| Step | Limit |
|---|---|
| Hardware read | Looked for after 4 minutes. Three reads without an answer fail the install |
| Write | Looked for after 10 minutes |
| Image server waits for its private address | 120 seconds, `SERVE_ADDRESS_WAIT` |
| Image server fetches the image builder | 30 retries, 10 seconds apart, `SERVE_PULL_ATTEMPTS` and `SERVE_PULL_DELAY` |
| Rescue system waits for the image server | 36 retries, 10 seconds apart, `RESCUE_FETCH_ATTEMPTS` and `RESCUE_FETCH_DELAY` |
| Write begun again while the image server is silent | Until the image server is an hour old |
| Mailbox | Holds one answer of at most 4 KiB. The helper switches itself off after 20 minutes |

Robot applies a firewall or vSwitch change in its own time. Until then the
operator answers that it is waiting, and mitstack calls again. Robot also limits
the calls per hour. Past that limit the operator changes nothing until a later
call can read again.

A write whose helper never answered is recorded as lost, because it may have
landed. The next [node report](node-report.md) that lists the worker settles it.
A report that arrives 15 minutes or more after the loss and leaves the worker
out proves that the write failed.

## What to do after a failed install

A failed install leaves the rest of the cluster running. Later calls refuse with
one of these, and the operator's log gives the cause:

| Refusal | Cause |
|---|---|
| `worker-install-failed` | A read or the write failed |
| `worker-card-changed` | The network card is not the one the read found. No disk was touched |
| `worker-image-server-failed` | The Job that orders the image server failed. The refusal gives its message, and the Job stays in the repository |
| `server-limit-reached` | The project cannot hold the helper. Delete a server or ask Hetzner for a higher limit, then subscribe again |
| `server-unavailable` | Hetzner sells no server type for the helper in the dedicated server's location. Retry later. The types are the kit's own, `controlplane.ServerTypes`, so no setting changes them |

mitstack's own retries never start a failed install again. Only a new Update
does, and what it does depends on `robotServerNumber`:

- **The same number** starts the install from the first step.
- **Empty** gives the server up, if the block sets
  `Config.DedicatedServerOptional`. On another block, unsubscribe to release it.
- **Another number** is refused as `dedicated-server-changed`. Give the first
  server up, then name the other one in a next Update.

A cluster whose first subscribe never finished takes no Update. Unsubscribe it
instead.

Giving a server up removes the Job, the image server, the load balancer's target
and the vSwitch subnet, then releases the server and cancels the vSwitch. It needs
a Robot login that may use the server, and is refused without one. After a
write that may have landed, it first waits for a node report from 15 minutes
later that leaves the worker out. If the worker did join, it stays.

## Running without a dedicated server

With `Config.DedicatedServerOptional` on, an empty `robotServerNumber` makes a
cluster on Hetzner Cloud alone. `cloudPoolMin` must then be at least 1, or the
module refuses with `invalid-param`, since the apps have no other worker.

You cannot drop a server whose install finished. An empty number on such a
cluster refuses with `dedicated-server-removed`.

## What a removal leaves behind

A removal releases the server and cancels the vSwitch. It never cancels the
server's contract, so the person keeps paying Hetzner until they do.

**A released server has an open firewall:** the release replaces the worker's
rules with one that admits everything. The release erases nothing, so the disk
still holds the worker's image and its keys. It does not restart the server either,
so the worker keeps running until somebody stops it. The person should reinstall or
erase the server at once.

A removal without a usable Robot login, or without the server's number, deletes
the Cloud resources and refuses with `robot-left-in-place`. The server and its
vSwitch stay as they are. A later removal that names the server releases it.

When a finished worker loses its name, its place on the vSwitch or its firewall
rules, the next call puts them back. It cannot restore a cancelled vSwitch: the
call refuses with `vswitch-lost`, and the way back is to unsubscribe and
subscribe again. Two vSwitches of the same name refuse with
`ambiguous-vswitch`. Cancel the extra one in Robot.

This page was read from `worker.go`, `helper.go`, `workerrelease.go`,
`teardown.go` and `robotworker/scripts/rescue.sh` in `operator/robotcluster`,
from `workerimage/`, and from block-kit's `capabilities/hetzner/robot`.
