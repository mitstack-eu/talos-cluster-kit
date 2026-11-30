# Proving a node rollout on a scratch Hetzner project

This page is for anyone changing the node rollout of this kit,
talos-cluster-kit. The rollout is the Kubernetes Job that moves each node to
the kit's Talos release when a block's subscription takes an Update, a move
onto a newer release of the block. It walks a loop of
seven steps that proves a kit release's rollout on a one-node scratch cluster
in a Hetzner Cloud project of your own, before any block's cluster takes it.
The loop builds a control-plane node on the Talos release a running cluster
has today, applies the release's rollout Job, and reads the node's release
afterwards. It needs no block, no block release and no Update.

Back to [the README](../README.md). A block, a kit, a subscription and the
other workspace terms this page uses are defined in
[the workspace glossary](https://github.com/mitstack-eu/mitstack-workspace/blob/main/docs/glossary.md).

## Why the loop exists

An Update tries a kit rollout on a real cluster only after a kit release, a
block release and a pin, which costs hours a try. The loop tries the same
rollout Job on a node you own within minutes. The Job is rendered by
`cmd/scratch-rollout`, which builds the node report and the redundancy guard a
block would pass from the kit's own types, as
[the README](../README.md#how-to-run-the-rollout-on-a-scratch-cluster)
explains. The redundancy guard is block-kit's check that allows taking an etcd
member out of service only while enough others serve. The Job runs the tools image of the kit release you check out, the
container image a release publishes with `talosctl` and the rollout script. So
the loop proves a release, and the kit's own tests prove a change before it is
released.

## How the loop keeps to its own project

Every Hetzner call goes through `hcloud`, a one-line shell function step 1
defines around `curl`. It reads only `HCLOUD_SCRATCH_TOKEN` and hands the token
to `curl` on its standard input, so the token never shows in a process list or
a log. The shell holds no other Hetzner token, so no step can reach a project
that runs real clusters. A new project in your existing Hetzner account is
enough. Each resource carries the label `mitstack.dev/loop=` and the loop's
name, so the project's own listing shows what to remove.

## What you need

You need Go, `kubectl`, `jq`, `curl`, and `talosctl` at the `FROM` release
below, which Sidero Labs publishes on
[the Talos releases page](https://github.com/siderolabs/talos/releases). Clone
this repository, `https://github.com/mitstack-eu/talos-cluster-kit`, and
check out the tag of the kit release to prove. Its tree must hold
`cmd/scratch-rollout`, which `git ls-tree --name-only <tag> cmd/` lists, since
releases before the command lack it. Run every step in bash from the
checkout's root, in one shell. Step 1 sets four values, with examples you
replace:

- `loop` is a short name you choose for this loop, such as `mit-test`, which
  names and labels everything it creates.
- `FROM` is the Talos release to upgrade from, with its leading `v`, such as
  `v1.14.4`. Take the one the cluster you prepare an Update for runs, which
  `kubectl get nodes -o wide` against that cluster shows in its `OS-IMAGE`
  column as `Talos (v1.14.4)`.
- `KUBE` is the Kubernetes release that cluster runs, without its leading `v`,
  such as `1.37.1`, which its `kubectl version` prints as the server version.
- `MINE` is your workstation's public address, which step 1 reads from
  `https://api.ipify.org`.

## The steps

1. Create a Hetzner Cloud project for the loop alone, and in it an API token
   with read and write access, under Security and then API tokens. The first
   line prints `Hetzner token:` and waits. Paste the token there and press
   Enter; the shell does not echo it. The second line defines `hcloud`, a shell
   function and not Hetzner's own CLI, which takes an HTTP method, an API path
   and an optional file holding the request body. The next lines set the
   values the later steps read. `schematic` is read from the kit's pinned
   installer, as the paragraph after the block explains:

   ```bash
   read -rsp 'Hetzner token: ' HCLOUD_SCRATCH_TOKEN; echo
   hcloud() { printf 'header = "Authorization: Bearer %s"\n' "$HCLOUD_SCRATCH_TOKEN" | curl -sS -K - -X "$1" -H 'Content-Type: application/json' ${3:+--data-binary "@$3"} "https://api.hetzner.cloud/v1$2"; }
   loop=mit-test FROM=v1.14.4 KUBE=1.37.1 MINE=$(curl -fsS https://api.ipify.org)
   schematic=$(sed -n 's|^TALOS_HCLOUD_INSTALLER=factory.talos.dev/hcloud-installer/\([0-9a-f]*\):.*|\1|p' tools/tools.env)
   hcloud GET "/servers?label_selector=mitstack.dev/loop%3D$loop" | jq '.servers[].name'
   ```

   The Image Factory is Sidero Labs' service that builds Talos images, and the
   schematic is its id for the Talos image the kit installs on a Hetzner node,
   64 hexadecimal characters. The last line prints nothing on a first run. If
   it prints `"mit-test-cp-1"`, the cluster from an earlier run is still there.
   To reuse it, set `TALOSCONFIG` and `KUBECONFIG` as step 4 does and skip to
   step 6, which replaces the earlier run's Job. With no token pasted, Hetzner
   answers `"code":"unauthorized"` and the loop changes nothing.

2. Build a snapshot of `FROM`, since Hetzner offers no Talos image. A `cx23`
   server on `debian-12` writes the Image Factory's Hetzner image over its own
   disk and powers off. Save this cloud-init file as `builder.yaml`. Its
   `SCHEMATIC` and `FROM` are placeholders, which the `sed` line after it fills
   in from step 1. It runs `xz` and `dd` from memory, since the disk under them
   is overwritten:

   ```yaml
   #cloud-config
   package_update: true
   packages: [curl, xz-utils]
   runcmd:
     - - bash
       - -c
       - |
         set -eux
         d=/dev/shm/talos; mkdir -p "$d"; cd "$d"
         curl -fsSL --retry 5 -o img.xz https://factory.talos.dev/image/SCHEMATIC/FROM/hcloud-amd64.raw.xz
         xz -t img.xz
         cp /usr/bin/xz /bin/dd "$d/"
         ldd /usr/bin/xz /bin/dd | awk '$2 == "=>" {print $3} $1 ~ /^\// && NF > 1 {print $1}' | sort -u | xargs -I{} cp -L {} "$d/"
         ld="$d/ld-linux-x86-64.so.2"
         sync
         "$ld" --library-path "$d" "$d/xz" -dc img.xz | "$ld" --library-path "$d" "$d/dd" of=/dev/sda bs=4M iflag=fullblock oflag=direct conv=fsync
         echo 1 > /proc/sys/kernel/sysrq
         echo o > /proc/sysrq-trigger
   ```

   ```bash
   sed -i "s|SCHEMATIC|$schematic|; s|/FROM/|/$FROM/|" builder.yaml
   label="{\"mitstack.dev/loop\":\"$loop\"}"
   jq -n --rawfile ud builder.yaml --arg n "$loop-builder" --argjson l "$label" \
     '{name:$n, server_type:"cx23", image:"debian-12", location:"fsn1", user_data:$ud, labels:$l}' >builder.json
   created=$(hcloud POST /servers builder.json)
   jq -r '.error.code // .server.id' <<<"$created"
   builder=$(jq -r .server.id <<<"$created")
   hcloud GET "/servers/$builder" | jq -r .server.status
   ```

   The `jq -r '.error.code // .server.id'` line prints the new server's id, or
   the error code when Hetzner refused the create. A code of
   `resource_unavailable` means `fsn1` has no free `cx23` at that moment, so run
   the `created=` line and the two after it again a minute later.

   Repeat the last line a minute apart until it prints `off`, which takes
   two to five minutes. Then snapshot the server:

   ```bash
   jq -n --argjson l "$label" '{type:"snapshot", labels:$l}' >snapshot.json
   snapshot=$(hcloud POST "/servers/$builder/actions/create_image" snapshot.json | jq -r .image.id)
   hcloud GET "/images/$snapshot" | jq -r .image.status
   ```

   Repeat the last line a minute apart until it prints `available`, about two
   minutes. Then delete the builder, which the snapshot no longer needs:

   ```bash
   hcloud DELETE "/servers/$builder" | jq -r .action.status
   ```

3. Reserve the node's address and a firewall that admits your workstation, on
   TCP 50000 for `talosctl` and 6443 for `kubectl`:

   ```bash
   jq -n --arg n "$loop-cp-1" --argjson l "$label" \
     '{name:$n, type:"ipv4", assignee_type:"server", location:"fsn1", auto_delete:false, labels:$l}' >ip.json
   read -r ipid address < <(hcloud POST /primary_ips ip.json | jq -r '"\(.primary_ip.id) \(.primary_ip.ip)"')
   jq -n --arg n "$loop" --arg me "$MINE/32" --argjson l "$label" \
     '{name:$n, labels:$l, rules:[{direction:"in", protocol:"tcp", port:"50000", source_ips:[$me]},
       {direction:"in", protocol:"tcp", port:"6443", source_ips:[$me]}]}' >firewall.json
   firewall=$(hcloud POST /firewalls firewall.json | jq -r .firewall.id)
   ```

4. Write the machine configuration. Save this patch as `patch.yaml`. It puts
   the node in zone `fsn1`, since the rollout Job changes the nodes of one zone
   by that label, and lets pods in `mitstack-node`, where the Job runs, reach
   the Talos API as `os:admin`:

   ```yaml
   apiVersion: v1alpha1
   kind: KubeNodeConfig
   labels:
     topology.kubernetes.io/zone: fsn1
   ---
   apiVersion: v1alpha1
   kind: KubeTalosAPIAccessConfig
   allowedRoles:
     - os:admin
   allowedKubernetesNamespaces:
     - mitstack-node
   ```

   ```bash
   talosctl gen config "$loop" "https://$address:6443" --kubernetes-version "$KUBE" \
     --install-image "factory.talos.dev/hcloud-installer/$schematic:$FROM" \
     --additional-sans "$address" --config-patch @patch.yaml -o cluster
   export TALOSCONFIG=$PWD/cluster/talosconfig KUBECONFIG=$PWD/cluster/kubeconfig
   talosctl config endpoint "$address" && talosctl config node "$address"
   ```

5. Create the node from the snapshot, then bootstrap it:

   ```bash
   jq -n --rawfile ud cluster/controlplane.yaml --arg n "$loop-cp-1" --arg img "$snapshot" \
     --argjson ip "$ipid" --argjson fw "$firewall" --argjson l "$label" \
     '{name:$n, server_type:"cx23", image:$img, location:"fsn1", user_data:$ud, labels:$l,
       public_net:{ipv4:$ip, enable_ipv4:true, enable_ipv6:false}, firewalls:[{firewall:$fw}]}' >server.json
   hcloud POST /servers server.json | jq -r '.error.code // .server.id'
   talosctl version
   ```

   The `hcloud POST` line prints the node's server id, or an error code such as
   `resource_unavailable`, after which you run it again a minute later. Repeat
   `talosctl version` until it prints the server's `Tag: $FROM`, about
   a minute. Then:

   ```bash
   talosctl bootstrap
   talosctl health --wait-timeout 9m
   talosctl kubeconfig "$KUBECONFIG"
   kubectl get nodes -o wide
   ```

   `health` ends with every check passing within about three minutes, and the
   last line shows the node `Ready` on `Talos ($FROM)`.

6. Render the rollout Job of the checked-out release, and apply it:

   ```bash
   kubectl create namespace mitstack-node --dry-run=client -o yaml | kubectl apply -f -
   go run ./cmd/scratch-rollout -etcd-member "$loop-cp-1" >job.yaml
   kubectl delete --ignore-not-found -f job.yaml
   job=$(kubectl apply -f job.yaml -o name | grep '^job')
   kubectl -n mitstack-node wait --for=condition=complete --timeout=30m "$job"
   kubectl get nodes -o wide
   ```

   `-etcd-member` names the node, which is the cluster's one etcd member, the
   database Kubernetes keeps its state in. The rollout changes no node until a
   node report reads etcd serving. A node report is the CronJob, a Kubernetes
   job on a schedule, that reads a block's cluster and posts what it read to
   mitstack, and a scratch cluster runs none. So the command writes a stand-in
   report that lists this member serving.

   The delete line removes a Job an earlier run left under the same name, so
   the wait reads this run's Job. On a first run it finds none and prints
   nothing. The node reboots once, so the Job's pod running at that moment
   ends, and the next one finishes the node. The Kubernetes API is down while
   the node reboots, so if the wait ends with a connection error, run the wait
   line again. The wait ends with the Job complete within about five minutes.
   When the Job fails or the wait times out, `kubectl -n mitstack-node logs
   "$job"` prints the log of the Job's pod. The last line shows the node
   `Ready` on the Talos release that `TALOS_VERSION` in `tools/tools.env`
   names, with nothing in its `STATUS` column after `Ready`, so new pods may
   run on it.

   To start again from a node on `FROM`, delete the server, then run step 5
   again from its `jq -n` line, in the shell that ran steps 2 and 3, which
   still holds the snapshot, the address and the firewall:

   ```bash
   hcloud DELETE "/servers/$(hcloud GET "/servers?name=$loop-cp-1" | jq -r '.servers[0].id')"
   ```

   The address and the firewall outlive the server. Step 5 can reuse them once
   `hcloud GET "/servers?name=$loop-cp-1" | jq '.servers | length'` prints `0`.

7. Remove what the loop made, finding each resource by its label. In a new
   shell, first run the first two lines of step 1, which read the token and
   define `hcloud`, and set `loop`. Each delete prints the resource and
   `deleted`, or the error code Hetzner answered:

   ```bash
   for kind in servers primary_ips firewalls images; do
     for id in $(hcloud GET "/$kind?label_selector=mitstack.dev/loop%3D$loop" | jq -r ".${kind}[].id"); do
       echo "$kind $id $(hcloud DELETE "/$kind/$id" | jq -rs '.[0].error.code // "deleted"')"
     done
   done
   ```

   Hetzner refuses to delete the address and the firewall while the server
   still holds them, so those two lines can print `must_be_unassigned` and
   `resource_in_use`. Run the loop again a minute later. It is done when a
   further run prints nothing, since the labels then find no resource.

## Adding a worker node

The loop builds no worker node. If you add one yourself, from the
`cluster/worker.yaml` that step 4 writes, two settings differ. Talos refuses a
worker configuration that holds the `KubeTalosAPIAccessConfig` document from
`patch.yaml`, so remove that document from `cluster/worker.yaml` first.
Otherwise the worker's console, which the Hetzner Cloud Console opens for the
server, reads "the following document kinds are only allowed on control plane
machines". The firewall must also admit TCP and UDP on any port from each
node's address, or the worker never joins.
