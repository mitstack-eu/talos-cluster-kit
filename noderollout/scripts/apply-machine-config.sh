#!/usr/bin/env bash
# Gives each node of one zone the machine configuration this release renders for it, without a reboot, which moves its
# kubelet to the Kubernetes patch release the kit pins, then the Talos release the kit pins, through the installer its
# platform takes, whose upgrade reboots the node, one node at a time and the control-plane nodes first.
# A node held back from CI jobs is upgraded even on the pinned Talos, and its hold lifts once an isolated job pod
# completes on it after the reboot, or at once when the cluster's runners isolate no job.
# With VERIFY_KUBELETS=true, a control-plane node already at the release whose API server does not verify kubelets is
# given the configuration again, which has its API server verify them.
# A worker naming WORKER_CONFIG, the configuration the release's worker image holds, reads as given the release's, since
# the release renders it the same one, while its kubelet and its Talos are still judged.
# Usage: RELEASE=<the release's digest> [WORKER_CONFIG=<worker configuration's name>] ZONE=<zone> \
#        TALOS_VERSION=<vX.Y.Z> KUBERNETES_VERSION=<vX.Y.Z> INSTALLERS="<platform>=<image> ..." \
#        NODE_WAIT_SECONDS=<s> UPGRADE_WAIT_SECONDS=<s> FORWARD_LOGS=true|false VERIFY_KUBELETS=true|false \
#        ISOLATE_JOBS=true|false HOLD_TAINT=<taint key> PROBE_IMAGE=<image> PROBE_NAMESPACE=<namespace> \
#        API_NODES=<address>,... apply-machine-config.sh
# It exists because a node keeps the configuration and the Talos it was installed with until something changes them,
# and a release that changes a setting a node takes only at reboot, or a node no installer is pinned for, must stop the
# zone before any node changes.
set -euo pipefail
shopt -s inherit_errexit

annotation=mitstack.dev/machine-config
verifies_annotation=mitstack.dev/verifies-kubelets
# A node carrying the mark has been asked to upgrade to the Talos release it names and waits for a pod of the Job to
# uncordon it once it runs that release, since the reboot may end the pod that drained it.
mark=mitstack.dev/upgrading-talos
# The Job gives its pod this label, and the drain spares the pods carrying it, so a pod draining its own node lives on
# until Talos reboots the node.
rollout_label=mitstack.dev/rollout
zone_label=topology.kubernetes.io/zone
# The Job's deadline is reckoned from these waits, so the Job gives both.
node_wait=${NODE_WAIT_SECONDS:?bounds each call to a node or the API server}
upgrade_wait=${UPGRADE_WAIT_SECONDS:?bounds each wait for a node to come back from its Talos upgrade}
render_flags=(--release "${RELEASE:?names the release each node takes}")
case ${FORWARD_LOGS:?says whether each node sends its Talos service and kernel lines to the telemetry Collector} in
  true) render_flags+=(--forward-logs) ;;
  false) ;;
  *) echo "apply-machine-config: FORWARD_LOGS is $FORWARD_LOGS, neither true nor false" >&2; exit 1 ;;
esac
case ${VERIFY_KUBELETS:?says whether the API server of each control-plane node verifies the serving certificate of each kubelet} in
  true) render_flags+=(--verify-kubelets) ;;
  false) ;;
  *) echo "apply-machine-config: VERIFY_KUBELETS is $VERIFY_KUBELETS, neither true nor false" >&2; exit 1 ;;
esac
case ${ISOLATE_JOBS:?says whether the runners of the cluster isolate each CI job} in
  true | false) ;;
  *) echo "apply-machine-config: ISOLATE_JOBS is $ISOLATE_JOBS, neither true nor false" >&2; exit 1 ;;
esac
hold=${HOLD_TAINT:?names the taint that keeps CI jobs off a node until job isolation is proven on it}
probe_image=${PROBE_IMAGE:?names the image of the isolated job pod that proves a held node}
probe_namespace=${PROBE_NAMESPACE:?names the namespace of the isolated job pod that proves a held node}
api_nodes=${API_NODES:?names the addresses the plane builds its control-plane nodes at}
# Empty names no configuration, so every worker not naming the release is given it.
worker_config=${WORKER_CONFIG:-}
# The runtime class each isolated CI job's pod names, which the crun extension gives containerd.
runtime_class=crun
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() {
  echo "apply-machine-config: $*" >&2
  exit 1
}

# The quote ends the stop, which must keep it within the last 256 bytes of the log, all the node report carries.
one_line() {
  local LC_ALL=C text
  text=$(tr -s '\r\n\t ' ' ' <"$1" | sed 's/^ //; s/ $//')
  [ "${#text}" -le 200 ] || text="${text:0:96} ... ${text: -96}"
  printf '%s' "$text"
}

# The tool's error goes to the log whole first, since $work is removed on exit and the stop keeps only a quote.
failed_call() {
  local status=$1 tool=$2 what=$3 after=${4:-}
  cat "$work/call.err" >&2
  [ "$status" -ne 124 ] || fail "$what did not answer within ${node_wait}s$after"
  fail "$what failed with exit status $status$after. $tool said: \"$(one_line "$work/call.err")\""
}

# refuse exits with the code the Job's pod failure policy fails the Job on, since a retry renders the same refusal.
refuse() {
  echo "apply-machine-config: $*" >&2
  exit 3
}

# pending prints "<name> <address> <control|worker> <config> <talos> <held>" for each node of the zone not at the
# release, the Kubernetes release or the Talos release, or held back from CI jobs, the control-plane nodes first, where
# config reads "behind" or "current", config current for a node naming the release and a worker naming worker_config,
# but behind for a kubelet on another Kubernetes release since the configuration names the kubelet's, and for a
# control-plane node whose API server does not verify kubelets when VERIFY_KUBELETS is true, while one that does keeps
# doing so until the node is behind for another reason. talos reads "unproven" for a node held back from CI jobs on a
# cluster whose runners isolate them, whatever Talos it runs, since the Job proves isolation only after an upgrade it
# watched, and otherwise "behind" or "current". address reads "-" for a node that lists none, since read would take an
# empty field from the next one. held reads "upgrading" for a node marked as upgrading to the Talos release, "cordoned"
# for another unschedulable node and "free" otherwise, and a held node reads "free" even when marked, since whether the
# upgrade an earlier pod started rebooted it is unknown.
pending() {
  timeout "$node_wait" kubectl get nodes -o json >"$work/nodes.json" 2>"$work/call.err" ||
    failed_call $? kubectl "listing the nodes"
  jq -e --arg zone_label "$zone_label" --arg zone "$ZONE" \
    'any(.items[]; (.metadata.labels[$zone_label] // "") == $zone)' "$work/nodes.json" >/dev/null || fail "no node carries $zone_label=$ZONE, so no node of the zone is given $RELEASE"
  jq -r --arg annotation "$annotation" --arg release "$RELEASE" --arg zone_label "$zone_label" --arg zone "$ZONE" \
    --arg os "Talos ($TALOS_VERSION)" --arg kubernetes "$KUBERNETES_VERSION" --arg mark "$mark" --arg talos "$TALOS_VERSION" \
    --arg worker_config "$worker_config" --arg hold "$hold" --argjson isolate "$ISOLATE_JOBS" --arg verifies "$verifies_annotation" --argjson verify "$VERIFY_KUBELETS" '
    [.items[] | select((.metadata.labels[$zone_label] // "") == $zone)
      | ($isolate and any(.spec.taints[]?; .key == $hold)) as $held_back
      | (.metadata.labels | has("node-role.kubernetes.io/control-plane")) as $control
      | (.metadata.annotations[$annotation] // "") as $config | {
      name: .metadata.name,
      address: ([.status.addresses[]? | select(.type == "InternalIP") | .address | select(. != "")] | first // "-"),
      role: (if $control then "control" else "worker" end),
      config: (if ($config == $release or ($control | not) and $config != "" and $config == $worker_config) and (.status.nodeInfo.kubeletVersion // "") == $kubernetes
        and ($verify and $control and (.metadata.annotations[$verifies] // "") != "true" | not)
        then "current" else "behind" end),
      talos: (if $held_back then "unproven" elif (.status.nodeInfo.osImage // "") != $os then "behind" else "current" end),
      held: (if $held_back and (.metadata.annotations | has($mark)) then "free"
        elif (.metadata.annotations[$mark] // "") == $talos then "upgrading"
        elif (.spec.unschedulable // false) then "cordoned" else "free" end)
    }] | sort_by(.role != "control", .name)[] | select(.config == "behind" or .talos != "current")
    | "\(.name) \(.address) \(.role) \(.config) \(.talos) \(.held)"
  ' "$work/nodes.json"
}

# verifying_control_planes prints, under VERIFY_KUBELETS=true, each control-plane node of the zone whose configuration
# reads current with the kubelet authority, which pending skips, so a retry after its API server pod never read Ready
# checks it again before the next node changes.
verifying_control_planes() {
  [ "$VERIFY_KUBELETS" = true ] || return 0
  jq -r --arg zone_label "$zone_label" --arg zone "$ZONE" --arg annotation "$annotation" --arg release "$RELEASE" \
    --arg kubernetes "$KUBERNETES_VERSION" --arg verifies "$verifies_annotation" '
    [.items[] | select((.metadata.labels[$zone_label] // "") == $zone and (.metadata.labels | has("node-role.kubernetes.io/control-plane"))
      and (.metadata.annotations[$annotation] // "") == $release and (.status.nodeInfo.kubeletVersion // "") == $kubernetes
      and (.metadata.annotations[$verifies] // "") == "true") | .metadata.name] | sort[]
  ' "$work/nodes.json"
}

# finished prints each node of the zone that carries the mark and runs the Talos release, whose upgrade an earlier pod
# of the Job started and could not see through, but a node held back from CI jobs, which pending upgrades again.
finished() {
  jq -r --arg zone_label "$zone_label" --arg zone "$ZONE" --arg mark "$mark" --arg os "Talos ($TALOS_VERSION)" --arg hold "$hold" \
    --argjson isolate "$ISOLATE_JOBS" '
    .items[] | select((.metadata.labels[$zone_label] // "") == $zone and (.metadata.annotations | has($mark))
      and (.status.nodeInfo.osImage // "") == $os and (($isolate and any(.spec.taints[]?; .key == $hold)) | not)) | .metadata.name
  ' "$work/nodes.json"
}

# unheld prints each node of the zone that carries the hold while the cluster's runners isolate no job, since no
# isolated job pod could prove it and its jobs need none.
unheld() {
  [ "$ISOLATE_JOBS" = false ] || return 0
  jq -r --arg zone_label "$zone_label" --arg zone "$ZONE" --arg hold "$hold" '
    .items[] | select((.metadata.labels[$zone_label] // "") == $zone and any(.spec.taints[]?; .key == $hold)) | .metadata.name
  ' "$work/nodes.json"
}

# control_plane_addresses prints the address of every control-plane node, comma-separated as talosctl takes them, and
# fails on a node that lists none, since etcd read without its member would read healthy.
control_plane_addresses() {
  jq -r '[.items | sort_by(.metadata.name)[] | select(.metadata.labels | has("node-role.kubernetes.io/control-plane"))
    | ([.status.addresses[]? | select(.type == "InternalIP") | .address | select(. != "")] | first) as $address
    | $address // error("the control-plane node \(.metadata.name) lists no internal address to read etcd at")]
    | join(",")' "$work/nodes.json"
}

# reach_talos points a writable copy of the mounted talosconfig at the control-plane addresses the talos.default Service
# routes to, since a pod resolves that name through CoreDNS, which a drain of a sole control-plane node leaves waiting.
reach_talos() {
  local addresses
  IFS=, read -ra addresses <<<"$1"
  cat "${TALOSCONFIG:-/var/run/secrets/talos.dev/config}" >"$work/talosconfig" || fail "the Job's talosconfig cannot be read"
  export TALOSCONFIG=$work/talosconfig
  timeout "$node_wait" talosctl config endpoint "${addresses[@]}" >/dev/null 2>"$work/call.err" ||
    failed_call $? talosctl "pointing the talosconfig at $1"
}

render() {
  local name=$1 address=$2 status=0
  timeout "$node_wait" talosctl -n "$address" get machineconfig v1alpha1 -o 'jsonpath={.spec}' >"$work/$name.running" \
    2>"$work/call.err" || failed_call $? talosctl "reading the configuration $name runs"
  timeout "$node_wait" machine-config "${render_flags[@]}" <"$work/$name.running" >"$work/$name.yaml" 2>"$work/$name.err" || status=$?
  case $status in
    0) ;;
    3) refuse "$name at $address: $(cat "$work/$name.err"), so no node changes" ;;
    *) fail "rendering the configuration of $name failed: $(cat "$work/$name.err")" ;;
  esac
  rm -f "$work/$name.running"
}

# choose_installer leaves the node's installer in a file for upgrade_talos, since every node's platform is judged before
# any node of the zone changes. A node carrying the crun extension, and any worker of runners that isolate each job,
# takes its platform's crun installer, so the upgrade keeps, or adds, the runtime its job pods run under.
choose_installer() {
  local name=$1 address=$2 role=$3 platform extensions key pair carrying=""
  platform=$(timeout "$node_wait" talosctl -n "$address" get platformmetadata -o 'jsonpath={.spec.platform}' 2>"$work/call.err") ||
    failed_call $? talosctl "reading the platform of $name"
  extensions=$(timeout "$node_wait" talosctl -n "$address" get extensions -o 'jsonpath={.spec.metadata.name}' 2>"$work/call.err") ||
    failed_call $? talosctl "reading the extensions of $name"
  key=$platform
  if grep -qx crun <<<"$extensions"; then
    key=$platform+crun carrying=" with the crun extension"
  elif [ "$role" = worker ] && [ "$ISOLATE_JOBS" = true ]; then
    key=$platform+crun carrying=" as a worker of runners that isolate each job"
  fi
  for pair in $INSTALLERS; do
    if [ "${pair%%=*}" = "$key" ]; then
      printf '%s\n' "${pair#*=}" >"$work/$name.installer"
      return
    fi
  done
  refuse "$name at $address runs on the platform \"$platform\"$carrying, for which the kit pins no installer, so no node changes"
}

# etcd_healthy counts each control-plane node unhealthy until Talos's watch, which prints each field of an event on a
# line of its own, reads its etcd healthy, so a node the watch never names stops the Job after NODE_WAIT_SECONDS, and
# leaves why it does not in a file, quoting what the watch wrote to stderr.
etcd_healthy() {
  local fd pid node event healthy left read_status=0 watch_status=0
  local -A unhealthy=()
  for node in ${1//,/ }; do unhealthy[$node]=1; done
  exec {fd}< <(exec talosctl -n "$1" get service etcd --watch -o 'jsonpath={.node}{.event}{.spec.healthy}' 2>"$work/etcd-watch.err")
  pid=$!
  local deadline=$((SECONDS + node_wait))
  while [ "${#unhealthy[@]}" -gt 0 ]; do
    left=$((deadline - SECONDS))
    [ "$left" -gt 0 ] || break
    { read -r -t "$left" -u "$fd" node && read -r -t "$left" -u "$fd" event && read -r -t "$left" -u "$fd" healthy; } ||
      { read_status=$?; break; }
    if [ "$event" != destroyed ] && [ "$healthy" = true ]; then unset "unhealthy[$node]"; else unhealthy[$node]=1; fi
  done
  # A read past its timeout returns above 128; at or below it the watch ended, and its own status says whether it failed.
  if [ "$read_status" -gt 0 ] && [ "$read_status" -le 128 ]; then
    wait "$pid" || watch_status=$?
  else
    kill "$pid" 2>/dev/null || true
  fi
  exec {fd}<&-
  if [ "$watch_status" -ne 0 ]; then
    printf 'watching etcd on %s failed with status %s: %s\n' "$1" "$watch_status" "$(cat "$work/etcd-watch.err")" >"$work/etcd.reason"
    return 1
  fi
  [ "${#unhealthy[@]}" -eq 0 ] && return
  local said
  said=$(cat "$work/etcd-watch.err")
  printf 'etcd does not read healthy on %s%s\n' "$(printf '%s\n' "${!unhealthy[@]}" | sort | paste -sd,)" \
    "${said:+, and the watch reports: $said}" >"$work/etcd.reason"
  return 1
}

# budgets_back waits, within UPGRADE_WAIT_SECONDS all told, for the controller to read each disruption budget it has
# not yet read, then for each that can allow a disruption to allow one, so the previous node's pods serve again before
# the next drain, and names each that never allows one, which stops the drain of a node it keeps a pod on.
budgets_back() {
  local name=$1 deadline=$((SECONDS + upgrade_wait)) budget generation
  timeout "$node_wait" kubectl get poddisruptionbudgets -A -o json >"$work/budgets.json" 2>"$work/call.err" ||
    failed_call $? kubectl "listing the disruption budgets" ", so $name keeps its configuration and its Talos"
  jq -r '.items[] | select((.status.observedGeneration // 0) < .metadata.generation)
    | "\(.metadata.namespace)/\(.metadata.name) \(.metadata.generation)"' "$work/budgets.json" >"$work/unread"
  while read -r -u 4 budget generation; do
    budget_wait "$budget" "jsonpath={.status.observedGeneration}=$generation" "$deadline" "$name" \
      "the disruption budget $budget is not read by its controller within the ${upgrade_wait}s given to the budgets"
  done 4<"$work/unread"
  if [ -s "$work/unread" ]; then
    timeout "$node_wait" kubectl get poddisruptionbudgets -A -o json >"$work/budgets.json" 2>"$work/call.err" ||
      failed_call $? kubectl "listing the disruption budgets again" ", so $name keeps its configuration and its Talos"
  fi
  jq -r --arg name "$name" '.items[] | select((.status.observedGeneration // 0) >= .metadata.generation
      and (.status.expectedPods // 0) > 0 and (.status.desiredHealthy // 0) >= .status.expectedPods)
    | "the disruption budget \(.metadata.namespace)/\(.metadata.name) never allows a disruption, so the drain before \($name) upgrades stops the Job if it keeps a pod there"' \
    "$work/budgets.json" >&2
  jq -r '.items[] | select((.status.observedGeneration // 0) < .metadata.generation
      or (.status.desiredHealthy // 0) < (.status.expectedPods // 0))
    | "\(.metadata.namespace)/\(.metadata.name)"' "$work/budgets.json" >"$work/budgets"
  while read -r -u 4 budget; do
    budget_wait "$budget" condition=DisruptionAllowed "$deadline" "$name" \
      "the disruption budget $budget allows no disruption within the ${upgrade_wait}s given to the budgets"
  done 4<"$work/budgets"
}

# budget_wait waits until the deadline, or checks once when it has passed, for the disruption budget to meet the
# condition, taking a budget deleted meanwhile as guarding nothing, and otherwise stops the Job quoting kubectl.
budget_wait() {
  local budget=$1 condition=$2 left=$(($3 - SECONDS)) name=$4 stop=$5
  [ "$left" -gt 0 ] || left=0
  kubectl wait --for="$condition" --timeout="${left}s" -n "${budget%%/*}" "pdb/${budget#*/}" >/dev/null 2>"$work/budget.err" && return
  ! grep -q '(NotFound)' "$work/budget.err" || return 0
  fail "$stop: $(<"$work/budget.err"), so $name keeps its configuration and its Talos"
}

apply_config() {
  local name=$1 address=$2 role=$3
  timeout "$node_wait" talosctl -n "$address" apply-config --mode no-reboot --file "$work/$name.yaml" 2>"$work/call.err" ||
    failed_call $? talosctl "applying the configuration to $name"
  rm -f "$work/$name.yaml"
  kubectl wait --for="jsonpath={.metadata.annotations.mitstack\.dev/machine-config}=$RELEASE" --timeout="${node_wait}s" \
    "node/$name" >/dev/null || fail "$name does not name $RELEASE within ${node_wait}s of taking the configuration"
  kubectl wait --for="jsonpath={.status.nodeInfo.kubeletVersion}=$KUBERNETES_VERSION" --timeout="${node_wait}s" \
    "node/$name" >/dev/null || fail "$name does not run Kubernetes $KUBERNETES_VERSION within ${node_wait}s of taking the configuration"
  if [ "$role" = control ] && [ "$VERIFY_KUBELETS" = true ]; then
    kubectl wait --for="jsonpath={.metadata.annotations.mitstack\.dev/verifies-kubelets}=true" --timeout="${node_wait}s" \
      "node/$name" >/dev/null || fail "$name does not carry $verifies_annotation=true within ${node_wait}s of taking the configuration"
    api_server_verifies "$name"
  fi
}

# api_server_verifies waits until the API server pod of the control-plane node name runs with the kubelet authority and
# reads Ready, through the admin kubeconfig since the Job's own identity may not read pods. The node's annotation, and
# the old pod's Ready, can both read before the kubelet replaces that pod, so a pod counts only with both at once.
api_server_verifies() {
  local name=$1
  admin_kubeconfig
  watch_until $((SECONDS + node_wait)) runs_verifying "watching the API server pod of $name" ", so the next node keeps its configuration" \
    '{.spec.containers[?(@.name=="kube-apiserver")].command} {.status.conditions[?(@.type=="Ready")].status}' \
    --kubeconfig "$work/admin.kubeconfig" get pods -n kube-system --field-selector="metadata.name=kube-apiserver-$name" ||
    fail "the API server of $name does not run with --kubelet-certificate-authority and read Ready within ${node_wait}s, last reading: $(head -c 256 "$work/watched")"
}

# runs_verifying reads one watched API server pod: its command, then whether it reads Ready.
runs_verifying() { [[ $1 == *'"--kubelet-certificate-authority='* && $1 == *' True' ]]; }

# admin_kubeconfig fetches, once, the admin kubeconfig a control-plane node's Talos answers the Job's os:admin identity,
# the credential talosctl drains with, since the Job's Kubernetes identity may only read.
admin_kubeconfig() {
  local address
  [ ! -s "$work/admin.kubeconfig" ] || return 0
  address=$(control_plane_addresses)
  address=${address%%,*}
  timeout "$node_wait" talosctl -n "$address" kubeconfig --force "$work/admin.kubeconfig" >/dev/null 2>"$work/call.err" ||
    failed_call $? talosctl "fetching the admin kubeconfig from $address"
}

# drain cordons the node and evicts its pods but the Job's own, honouring every disruption budget, and when that fails
# leaves the node as schedulable as it was found, since nothing else uncordons it.
drain() {
  local name=$1 held=$2 status
  admin_kubeconfig
  kubectl --kubeconfig "$work/admin.kubeconfig" drain "$name" --ignore-daemonsets --delete-emptydir-data --force \
    --pod-selector="$rollout_label!=machine-config" --timeout="${node_wait}s" >/dev/null 2>"$work/call.err" ||
    { status=$?; restore "$name" "$held"; failed_call "$status" kubectl "draining $name" ", so its Talos stays as it is"; }
}

# restore undoes the drain and the mark of a node whose upgrade did not start, leaving a cordon a person set, and only
# reports a failure, since the stop that follows quotes the call that failed first.
restore() {
  local name=$1 held=$2
  if [ "$held" != cordoned ]; then
    timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" uncordon "$name" >/dev/null 2>&1 ||
      echo "apply-machine-config: $name stays cordoned, since uncordoning it failed" >&2
  fi
  timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" annotate "node/$name" "$mark-" >/dev/null 2>&1 ||
    echo "apply-machine-config: $name keeps the mark $mark, since removing it failed" >&2
}

# release uncordons a node that runs the Talos release and then removes its mark, so a pod ended between the two
# uncordons it again.
release() {
  local name=$1
  admin_kubeconfig
  timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" uncordon "$name" >/dev/null 2>"$work/call.err" ||
    failed_call $? kubectl "uncordoning $name"
  timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" annotate "node/$name" "$mark-" >/dev/null 2>"$work/call.err" ||
    failed_call $? kubectl "removing the mark $mark from $name"
}

# watch_until watches the field at path of what the kubectl arguments name until the function done accepts its value or
# the deadline passes, starting the watch again when the API server ends it, and leaves the last value in
# $work/watched. A watch kubectl ends with an error stops the Job, naming what and adding after.
watch_until() {
  local deadline=$1 done=$2 what=$3 after=$4 path=$5 value fd pid status
  shift 5
  : >"$work/watched"
  while [ "$SECONDS" -lt "$deadline" ]; do
    exec {fd}< <(exec kubectl "$@" --watch -o "jsonpath=$path{\"\\n\"}" 2>"$work/call.err")
    pid=$!
    status=0
    while :; do
      read -r -t "$((deadline > SECONDS ? deadline - SECONDS : 1))" -u "$fd" value || { status=$?; break; }
      printf '%s' "$value" >"$work/watched"
      if "$done" "$value"; then
        kill "$pid" 2>/dev/null || true
        exec {fd}<&-
        return 0
      fi
    done
    if [ "$status" -gt 128 ]; then
      kill "$pid" 2>/dev/null || true
      exec {fd}<&-
      return 1
    fi
    status=0
    wait "$pid" || status=$?
    exec {fd}<&-
    [ "$status" -eq 0 ] || failed_call "$status" kubectl "$what" "$after"
  done
  return 1
}

# rebooted reads the boot upgrade_talos read before the upgrade, through bash's dynamic scope.
rebooted() { [ -n "$1" ] && [ "$1" != "$boot" ]; }

# probe_pod prints the isolated job pod that proves job isolation on a node: the runtime class and user namespace an
# isolated CI job's pod runs in, on that node alone, completing at once.
probe_pod() {
  jq -n --arg name "isolation-check-$1" --arg namespace "$probe_namespace" --arg node "$1" --arg image "$probe_image" \
    --arg runtime_class "$runtime_class" '{
    apiVersion: "v1", kind: "Pod",
    metadata: {name: $name, namespace: $namespace},
    spec: {
      nodeName: $node, automountServiceAccountToken: false, runtimeClassName: $runtime_class, hostUsers: false, restartPolicy: "Never",
      tolerations: [{operator: "Exists"}],
      securityContext: {runAsNonRoot: true, runAsUser: 65532, seccompProfile: {type: "RuntimeDefault"}},
      containers: [{
        name: "isolation-check", image: $image, command: ["bash", "-c", "exit 0"],
        resources: {requests: {cpu: "10m", memory: "16Mi"}, limits: {memory: "64Mi"}},
        securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: ["ALL"]}}
      }]
    }
  }'
}

completed() { [ "$1" = Succeeded ] || [ "$1" = Failed ]; }

# probe_why prints what the isolated job pod's container and its last event read, for the stop that keeps the hold, the
# events read by the pod's uid so an event of an earlier pod of the same name is not quoted.
probe_why() {
  local pod=$1 selector="involvedObject.name=$1"
  if timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" get "pod/$pod" -n "$probe_namespace" -o json \
    >"$work/probe.pod" 2>"$work/call.err"; then
    jq -r '[.status.containerStatuses[]?.state | (.waiting // .terminated // empty) | .reason // empty]
      | if length > 0 then "Its container reads \(join(", "))." else empty end' "$work/probe.pod" || true
    selector="involvedObject.uid=$(jq -r '.metadata.uid // empty' "$work/probe.pod")"
  else
    echo "Reading the pod failed: $(one_line "$work/call.err")."
  fi
  if timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" get events -n "$probe_namespace" \
    --field-selector "$selector" -o json >"$work/probe.events" 2>"$work/call.err"; then
    jq -r '.items | sort_by(.lastTimestamp // .eventTime // "") | last | .message // empty
      | "Its last event reads: \(.)"' "$work/probe.events" | grep . || echo "No event names it."
  else
    echo "Reading its events failed: $(one_line "$work/call.err")."
  fi
}

# lift_hold removes the hold from a node, so CI jobs reach it.
lift_hold() {
  admin_kubeconfig
  timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" taint node "$1" "$hold-" >/dev/null 2>"$work/call.err" ||
    failed_call $? kubectl "lifting the hold $hold from $1" "$2"
}

# prove_isolation starts an isolated job pod on a node held back from CI jobs and lifts the hold once it completes, and
# otherwise refuses naming what the pod and its last event read, keeping the hold, since a retry would reboot the node
# again before it checks again.
prove_isolation() {
  local name=$1 pod=isolation-check-$1 phase outcome status=0 after=", so $1 stays held back from CI jobs"
  admin_kubeconfig
  timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" delete "pod/$pod" -n "$probe_namespace" --ignore-not-found \
    >/dev/null 2>"$work/call.err" || failed_call $? kubectl "deleting the isolated job pod an earlier pod of the Job left on $name" "$after"
  probe_pod "$name" >"$work/probe.json"
  timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" create -f "$work/probe.json" >/dev/null 2>"$work/call.err" ||
    status=$?
  case $status in
    0) ;;
    124) failed_call "$status" kubectl "starting an isolated job pod on $name" "$after" ;;
    *)
      cat "$work/call.err" >&2
      refuse "the API server refuses the isolated job pod on $name$after. kubectl said: \"$(one_line "$work/call.err")\""
      ;;
  esac
  watch_until $((SECONDS + node_wait)) completed "watching the isolated job pod on $name" "$after" '{.status.phase}' \
    --kubeconfig "$work/admin.kubeconfig" get "pod/$pod" -n "$probe_namespace" || true
  phase=$(cat "$work/watched")
  if [ "$phase" != Succeeded ]; then
    outcome="does not complete within ${node_wait}s, reading ${phase:-no phase}"
    [ "$phase" != Failed ] || outcome=fails
    probe_why "$pod" >"$work/probe.why"
    timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" delete "pod/$pod" -n "$probe_namespace" --ignore-not-found \
      >/dev/null 2>&1 || echo "apply-machine-config: the isolated job pod $pod stays on $name, since deleting it failed" >&2
    refuse "the isolated job pod on $name $outcome$after. $(one_line "$work/probe.why")"
  fi
  timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" delete "pod/$pod" -n "$probe_namespace" >/dev/null 2>"$work/call.err" ||
    failed_call $? kubectl "deleting the isolated job pod that completed on $name" "$after"
  lift_hold "$name" "$after"
  echo "apply-machine-config: an isolated job pod completed on $name after its Talos upgrade, so $name takes CI jobs"
}

# upgrade_talos waits on a marked node instead of upgrading it again, and frees it when the wait ends behind, since
# then its upgrade never started or Talos rolled it back. A node whose talos reads unproven upgrades whatever Talos it
# runs, and the Job waits to see it boot again, since a held node must run the isolated job pod on a fresh boot.
upgrade_talos() {
  local name=$1 address=$2 held=$3 talos=$4 os="Talos ($TALOS_VERSION)" installer image running boot='' status=0
  installer=$(cat "$work/$name.installer")
  if [ "$held" = upgrading ]; then
    if ! kubectl wait --for="jsonpath={.status.nodeInfo.osImage}=$os" --timeout="${upgrade_wait}s" "node/$name" >/dev/null; then
      admin_kubeconfig
      restore "$name" "$held"
      fail "$name does not run $TALOS_VERSION within ${upgrade_wait}s of the upgrade an earlier pod of the Job started, so the Job uncordons it for its next attempt"
    fi
    release "$name"
    return
  fi
  kubectl wait --for=condition=Ready --timeout="${upgrade_wait}s" "node/$name" >/dev/null ||
    fail "$name does not read Ready within ${upgrade_wait}s, so its Talos stays as it is"
  running=$(timeout "$node_wait" kubectl get "node/$name" -o 'jsonpath={.status.nodeInfo.osImage}' 2>"$work/call.err") ||
    failed_call $? kubectl "reading the Talos release of $name" ", so its Talos stays as it is"
  [ "$running" != "$os" ] || [ "$talos" = unproven ] || return 0
  if [ "$talos" = unproven ]; then
    boot=$(timeout "$node_wait" kubectl get "node/$name" -o 'jsonpath={.status.nodeInfo.bootID}' 2>"$work/call.err") ||
      failed_call $? kubectl "reading the boot of $name" ", so it stays held back from CI jobs"
    [ -n "$boot" ] || fail "the boot of $name reads empty, so it stays held back from CI jobs"
  fi
  # Talos stores a pulled image under its name and digest alone and looks the installer up by the exact name it is given,
  # so a tag beside the digest goes, and a registry's port, which precedes the last slash, stays.
  image=$installer
  if [[ $installer == *@* ]]; then
    image=${installer%@*}
    [[ ${image##*/} != *:* ]] || image=${image%:*}
    image=$image@${installer##*@}
  fi
  drain "$name" "$held"
  timeout "$node_wait" kubectl --kubeconfig "$work/admin.kubeconfig" annotate --overwrite "node/$name" "$mark=$TALOS_VERSION" \
    >/dev/null 2>"$work/call.err" ||
    { status=$?; restore "$name" "$held"; failed_call "$status" kubectl "marking $name as upgrading" ", so its Talos stays as it is"; }
  # The Job drains the node itself, since talosctl's own drain evicts this pod when it runs on the node and leaves the
  # node cordoned, and talosctl waits through the reboot only while it drains.
  timeout "$node_wait" talosctl -n "$address" upgrade --image "$image" --drain=false --wait=false >/dev/null 2>"$work/call.err" ||
    { status=$?; restore "$name" "$held"; failed_call "$status" talosctl "upgrading the Talos of $name to $installer" ", so it keeps its running release"; }
  if [ "$talos" = unproven ]; then
    watch_until $((SECONDS + upgrade_wait)) rebooted "watching the boot of $name" ", so it stays held back from CI jobs" \
      '{.status.nodeInfo.bootID}' get "node/$name" ||
      fail "$name does not boot again within ${upgrade_wait}s of its upgrade, so it stays held back from CI jobs"
  fi
  kubectl wait --for="jsonpath={.status.nodeInfo.osImage}=$os" --timeout="${upgrade_wait}s" "node/$name" >/dev/null ||
    fail "$name does not run $TALOS_VERSION within ${upgrade_wait}s of its upgrade"
  release "$name"
}

main() {
  : "${RELEASE:?names the release each node takes}"
  : "${ZONE:?names the zone whose nodes change}"
  : "${TALOS_VERSION:?names the Talos release each node takes}"
  : "${KUBERNETES_VERSION:?names the Kubernetes release the kubelet of each node runs once it takes the configuration}"
  : "${INSTALLERS:?names the installer of each platform}"
  local nodes name address role config talos held control_planes
  nodes=$(pending)
  finished >"$work/finished"
  unheld >"$work/unheld"
  verifying_control_planes >"$work/verifying"
  if [ -z "$nodes" ] && [ ! -s "$work/finished" ] && [ ! -s "$work/unheld" ] && [ ! -s "$work/verifying" ]; then
    echo "apply-machine-config: every node of $ZONE runs $RELEASE on Talos $TALOS_VERSION and Kubernetes $KUBERNETES_VERSION"
    return
  fi
  control_planes=$(control_plane_addresses) || fail "no node changes"
  [ -n "$control_planes" ] || fail "the cluster lists no control-plane node to read etcd from"
  reach_talos "$control_planes"
  # A node an earlier pod's upgrade left cordoned is uncordoned first, since on a sole control-plane node the pods its
  # drain evicted wait for it, disruption budgets among them.
  while read -r -u 3 name; do
    release "$name"
    echo "apply-machine-config: $name runs Talos $TALOS_VERSION, so the Job uncordons it"
  done 3<"$work/finished"
  while read -r -u 3 name; do
    lift_hold "$name" ""
    echo "apply-machine-config: the cluster's runners isolate no CI job, so $name takes CI jobs without an isolated job pod"
  done 3<"$work/unheld"
  while read -r -u 3 name; do
    api_server_verifies "$name"
  done 3<"$work/verifying"
  if [ -z "$nodes" ]; then
    echo "apply-machine-config: every node of $ZONE runs $RELEASE on Talos $TALOS_VERSION and Kubernetes $KUBERNETES_VERSION"
    return
  fi
  render_flags+=(--api-nodes "$control_planes,$api_nodes")
  while read -r -u 3 name address role config talos held; do
    [ "$address" != - ] || fail "$name lists no internal address to reach its Talos API at"
    [ "$config" = current ] || render "$name" "$address"
    [ "$talos" = current ] || choose_installer "$name" "$address" "$role"
  done 3<<<"$nodes"
  while read -r -u 3 name address role config talos held; do
    budgets_back "$name"
    etcd_healthy "$control_planes" ||
      fail "$(cat "$work/etcd.reason"), so $name keeps its configuration and its Talos"
    [ "$config" = current ] || apply_config "$name" "$address" "$role"
    [ "$talos" = current ] || upgrade_talos "$name" "$address" "$held" "$talos"
    kubectl wait --for=condition=Ready --timeout="${node_wait}s" "node/$name" >/dev/null ||
      fail "$name does not read Ready within ${node_wait}s of naming $RELEASE on Talos $TALOS_VERSION"
    [ "$talos" != unproven ] || prove_isolation "$name"
    echo "apply-machine-config: the $role node $name runs $RELEASE on Talos $TALOS_VERSION"
  done 3<<<"$nodes"
}

main "$@"
