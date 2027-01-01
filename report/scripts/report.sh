#!/usr/bin/env bash
# Posts the node report: nodes with their zone and region labels, taints and unschedulable flag, etcd members with their
# health and the leader, each node's addresses with their types and its STATE and EPHEMERAL encryption, whether each
# node runs the control plane, whether its API server verifies kubelets and whether its kubelet serves a certificate the
# cluster's authority in KUBELET_CA_FILE signs for the node's address, with curl's reason when curl refuses the certificate
# or the handshake fails and nothing when no call reaches the kubelet, what the command of each node's kube-apiserver
# mirror pod sets service-account-extend-token-expiration to and whether it sets kubelet-certificate-authority, Argo CD's health
# of each Application and each object it applied, what each Argo CD route answers a caller without a session, Argo CD's
# Services, Ingresses and pod images, every Ingress with its class, the hostnames its rules name and the addresses its status holds, CloudNativePG's
# objects with each cluster's primary, archiving and last backup, each instance pod's role label and readiness, whether
# it is the primary and whether its WAL receiver streams as its instance manager answers, the plugins it finds and each ObjectStore's recovery windows,
# each CronJob a block labels with its last success and newest failure since, every pod's node, phase,
# controller's kind, whether no node can take it, its start and mesh redirection, and container states
# with the message of each failed container in the newest failed pod of each Job the kit renders, the last failed exit
# of each runner pod's containers with an init container's message, and the restarts and
# newest start of each container of Traefik, istio-cni and ztunnel, what each node's Traefik answers each Ingress host
# through its NodePort and at its pod's address, the pods each node's ztunnel holds by its current run's lines and each
# running pod off the host network they do not, with the lines of each istio-cni and ztunnel container's current and
# previous run, each
# image reference the pods and the workloads' pod templates name, each OpenBao member's seal state, the active one and the
# SHA-256 of the known value each serves, each claim with its size and the default storage classes, every Service's type, each default-deny NetworkPolicy,
# the objects labelled mitstack.dev/subscription, the API server's key set, the mesh probe's
# results, the outside probe's reading of each gateway's mirror, whether a TLS connection to Let's Encrypt's ACME API
# opens through the network's default route, each repository credential Argo CD's SealedSecrets declare with each
# AppProject's source repositories, the API server's answer to a dry run of each admission fixture, the security scan's
# last runs, newest Job with its events and kept summaries, and a checks member naming each check of the platform's
# verdict, signed with a token the API server mints for the body through block-kit's token-request.sh in
# REPORT_PROOF_SCRIPT.
# With RUNNERS_ORGANIZATION set, it also removes each idle runner of each scale set RUNNER_SCALE_SETS names in the runner
# group RUNNER_GROUP that GitHub lists offline with no pod or EphemeralRunner behind it in RUNNERS_NAMESPACE, with the
# leased token in RUNNER_TOKEN_FILE, and its runners member names each removal and each refusal in one entry for each
# scale set.
# Each Application names its applied objects by resourcesDigest, the SHA-256 of the list's exact bytes, and the report
# sends each list the platform's answer wants to LISTS_URL under the report token, in posts of at most 1 MiB. A list
# past the 256 KiB the platform takes in one is named by no digest and logged. A platform that does not answer a post of
# no list to LISTS_URL with what it stored and refused gets each list inline instead, and a body past its limit leaves
# out one list at a time, first those of the Applications whose names start with ARGOCD_COMPONENT_PREFIX, then any
# other, each the largest first.
# A body past the platform's limit leaves out the mesh's oldest lines, then the start and mesh redirection of each pod
# outside the watched DaemonSets, and last curl's message in each Traefik answer.
# With READ_SEALING_CERTIFICATE=true, its sealingCertificate member is the Sealed Secrets controller's public certificate,
# or its sealingCertificateUnread member says why the read gave none.
# With SERVICE_PROBE_NAMESPACE set, its serviceProbe member says when External Secrets last refreshed each secret there,
# when cert-manager last issued each certificate and whether Sealed Secrets opened each sealed file.
# When a read, the body or the token request fails or times out, it posts an unsigned report whose error names it
# instead, then exits non-zero. Once a report is posted, it leaves the etcd members, each kubelet's certificate, each
# database instance's answer, Traefik's answers, the gateways and the runner sweep in the ConfigMap
# mitstack-node-readings, from which the state watcher tells them as facts, since only this run can read them. Once a report is posted, it gives its own CronJob's finished Jobs without a TTL the
# one-day TTL, and exits non-zero when it cannot, or when the platform did not store a list it wanted.
# Usage: REPORT_URL=<https url> LISTS_URL=<https url> SUBSCRIPTION_ID=<id> HOST_IP=<this pod's node> REPORT_PROOF_SCRIPT=<script> MESH_PROBE_URL=<target's url> MESH_PROBE_ANSWER=<its answer> MESH_PROBE_IDENTITY=<its SPIFFE id> MESH_PROBE_CONFIGMAP=<namespace/name> OPENBAO_MEMBERS="<name>=<https url> ..." OPENBAO_CA_FILE=<pem> KNOWN_VALUE_ROLE=<role> KNOWN_VALUE_PATH=<path in kv> [ACCOUNT_TOKEN_FILE=<file>] [SERVICE_PROBE_NAMESPACE=<namespace>] [DATABASE_CA_FILE=<pem>] [KUBELET_CA_FILE=<pem>] ARGOCD_URL=<https url> GATEWAYS="<address> ..." EGRESS_URL=<https url> [POD_NAMESPACE=mitstack-node] [REPORT_TOKEN_FILE=/var/run/mitstack/token] [REPORT_READ_SECONDS=21] [RUNNERS_ORGANIZATION=<org> RUNNER_GROUP=<name> RUNNER_SCALE_SETS="<name> ..." RUNNERS_NAMESPACE=<namespace> RUNNER_TOKEN_FILE=<file> GITHUB_API_URL=<https url>] [READ_SEALING_CERTIFICATE=true] [ARGOCD_COMPONENT_PREFIX=component-] report.sh
# It exists so the platform sees a cluster it never dials into, as ADR 0072 requires, with os:reader and no Secret right.
set -euo pipefail

# Nine limits of 21 seconds, the token request's 5, each with a 5-second kill grace, and the post's 20 make 264, which
# leaves 16 seconds of the Job's activeDeadlineSeconds of 280 for the tools to start. The workload, Argo CD,
# default-deny, credential, ObjectStore, scan, OpenBao state, service probe, etcd status, kubelet and egress reads and the
# post of no list run beside them,
# each within one limit, and OpenBao's login and the read of its known value, the mesh probe's call and the read of its outside result, which holds each gateway's reading, the admission
# fixtures' read and their dry runs, and the pod and Ingress reads with the instance managers' calls, each within two,
# the pod and Ingress reads with Traefik's calls within two and 5 seconds, the pod and Ingress reads with the mesh log
# reads within two, and the runner sweep within five, all after the node read.
limit=${REPORT_READ_SECONDS:-21}
post_seconds=20
# The run's budget, the sum above, of which the post may spend what the reads leave by posting again every post_pause
# seconds after no answer or a passing refusal, starting no attempt that could end past it.
budget=$((9 * (limit + 5) + 5 + 5 + post_seconds))
post_pause=5
# The TTL step after the post starts only while its question and its patch, each with its kill grace, fit what is left of
# the budget.
ttl_seconds=5
readonly readings_configmap=mitstack-node-readings report_cronjob=mitstack-node-report day_long_ttl='{"spec":{"ttlSecondsAfterFinished":86400}}'
# The sweep's fourteen GitHub calls at most, one list of groups, three pages and ten removals, of five seconds each fit its five limits.
runners_per_page=100
runner_pages_max=3
runner_removals_max=10
github_call_seconds=5
# ARC 0.15 names each runner by Kubernetes' generateName, which cuts the prefix <scale set>-runner- to 58 characters
# and adds five drawn from these.
generated_name_prefix_max=58
generated_name_suffix_length=5
generated_name_chars=bcdfghjklmnpqrstvwxz2456789
# The outside probe writes every five minutes, so a result three runs old means it stopped.
mesh_probe_max_age=900
# The report dry-runs the admission fixtures in the probe namespace, and reads what the security scan last kept.
probe_namespace=mitstack-admission-probe
scans_configmap=kube-system/mitstack-security-scans
scan_cronjob=mitstack-security-scan
# The report keeps the newest twenty events of the newest scan Job and its pods, since a failing Job repeats an event.
scan_events_kept=20
# CloudNativePG finds a plugin only by a Service in the namespace its operator runs in.
cnpg_namespace=cnpg-system
# An instance manager's status answer carries its whole pod, so a bound well above one pod's size caps what is read.
instance_status_max_bytes=1048576
# The report calls Traefik's DaemonSet at the NodePort the ingress load balancer sends HTTPS to, which ADR 0076 fixes, with
# the PROXY header the load balancer sends, within the gateway probe's 5 seconds. The control plane package, which sets
# that NodePort, imports this one, so the port is typed here rather than read from it.
traefik_daemonset=traefik/traefik
traefik_node_port=30081
traefik_call_seconds=5
# The report checks each kubelet's serving certificate against the authority that signs the API server's, which every
# pod's service account carries.
kubelet_ca_file=${KUBELET_CA_FILE:-/var/run/secrets/kubernetes.io/serviceaccount/ca.crt}
kubelet_call_seconds=5
# curl exits 60 when it refuses the peer's certificate, and 35 when the handshake fails, as it does against a kubelet
# whose serving certificate request was never approved, since it has no certificate to serve. Any other failure, such
# as 7 for a closed port or 28 for a timeout, says nothing of the certificate, so the kubelet reads unread.
curl_refused_certificate=60
curl_failed_handshake=35
# At most this many entries, each a node and a host, are called at a time, and none is called once the calls have run
# one limit.
traefik_entries_at_once=16
# The containers of these DaemonSets' pods carry their restarts and newest start, which tell whether a node's mesh
# started before its Traefik.
restart_watched_daemonsets="traefik/traefik istio-system/istio-cni-node istio-system/ztunnel"
# ztunnel's own lines are its only record of the pods it holds, since istio-cni sets a pod's redirection annotation
# once.
ztunnel_daemonset=istio-system/ztunnel
mesh_log_daemonsets="istio-system/istio-cni-node $ztunnel_daemonset"
# The kubelet rotates a container's log at 10 MiB by default and serves only the newest file, so this bound reads it whole.
mesh_log_max_bytes=16777216
# No body holds more than 256 KiB, so only the newest 256 KiB of a run's lines are kept.
mesh_lines_max_bytes=262144
# The platform stores one Application's list up to 256 KiB, and takes at most 1 MiB in one post of lists.
list_max_bytes=262144
lists_post_max_bytes=1048576
# At most this many logs are read at a time, and none once the reads have run one limit.
mesh_reads_at_once=8
# Kinds as kubectl --show-kind names them, as blocks name their objects; never secret, as the report holds no Secret right.
subscription_kinds=(namespace serviceaccount service resourcequota limitrange deployment.apps
  ingress.networking.k8s.io networkpolicy.networking.k8s.io role.rbac.authorization.k8s.io
  rolebinding.rbac.authorization.k8s.io application.argoproj.io appproject.argoproj.io
  externalsecret.external-secrets.io)
# Argo CD answers userinfo and settings without a session by design, and every other route goes through its authenticator.
argocd_routes=(/api/v1/session/userinfo /api/v1/account /api/v1/applications /api/v1/applicationsets /api/v1/certificates
  /api/v1/clusters /api/v1/gpgkeys /api/v1/notifications/services /api/v1/notifications/templates
  /api/v1/notifications/triggers /api/v1/projects /api/v1/repocreds /api/v1/repositories /api/v1/settings
  /api/v1/settings/plugins /api/v1/write-repocreds /api/v1/write-repositories)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() {
  echo "report: $*" >&2
  exit 1
}

limited() {
  timeout -k 5 "$@"
}

# read_into NAME OUT SECONDS COMMAND... runs one read limited to SECONDS and reports it as failed when it does not exit 0.
read_into() {
  local name=$1 out=$2 status=0
  shift 2
  limited "$@" > "$out" 2> "$work/read.err" || status=$?
  [ "$status" -eq 0 ] || report_failure "$name" "$status"
}

collect() {
  local mesh_reads cluster_reads argocd_reads etcd_reads egress_reads lists_route_reads kubelet_reads
  # The Applications are read before the nodes, so a Job Argo CD reads completed finished before the nodes are read.
  read_into "kubectl get applications" "$work/applications.json" "$limit" kubectl get applications.argoproj.io -n argocd -o json
  read_into "kubectl get nodes" "$work/nodes.json" "$limit" kubectl get nodes -o json --show-managed-fields
  read_kubelets & kubelet_reads=$!
  read_mesh & mesh_reads=$!
  read_egress & egress_reads=$!
  probe_lists_route & lists_route_reads=$!
  read_cluster & cluster_reads=$!
  read_argocd & argocd_reads=$!
  read_into "kubectl get --raw /openid/v1/jwks" "$work/jwks.json" "$limit" kubectl get --raw /openid/v1/jwks
  read_into "talosctl etcd members" "$work/members.txt" "$limit" talosctl -n "$HOST_IP" etcd members
  read_etcd_status & etcd_reads=$!
  read_system_volumes
  read_beside cloudnative-pg kubectl get clusters.postgresql.cnpg.io,databases.postgresql.cnpg.io,databaseroles.postgresql.cnpg.io -A -o json
  read_beside storage-and-services kubectl get persistentvolumeclaims,storageclasses.storage.k8s.io,services -A -o json
  read_subscription_resources
  wait "$mesh_reads" "$cluster_reads" "$argocd_reads" "$etcd_reads" "$egress_reads" "$lists_route_reads" "$kubelet_reads"
  openbao_members > "$work/openbao.json"
}

read_kubelets() {
  local i=0 kept name address port dir=$work/kubelets
  mkdir "$dir"
  : > "$work/kubelets.json"
  # The fields are split on the unit separator, which, unlike a tab, keeps an empty field in its place.
  while IFS=$'\x1f' read -r name address port; do
    kubelet_call "$dir/$i" "$name" "$address" "$port" &
    i=$((i + 1))
  done < <(jq -r '.items[] | [.metadata.name, ([.status.addresses[]? | select(.type == "InternalIP") | .address][0] // ""),
      (.status.daemonEndpoints.kubeletEndpoint.Port // 0 | tostring)] | join("\u001f")' "$work/nodes.json" 2> /dev/null || true)
  wait
  for ((kept = 0; kept < i; kept++)); do
    cat "$dir/$kept.json" 2> /dev/null || true
  done > "$work/kubelets.json"
}

# kubelet_call OUT NAME ADDRESS PORT reads verified when curl exits 0, whatever the kubelet answers an anonymous caller,
# and writes no reading when no call reaches the kubelet, so a kubelet the report could not call never reads verified.
# -q reads no ~/.curlrc.
kubelet_call() {
  local out=$1 name=$2 address=$3 port=$4 ended=0
  if [ -z "$address" ] || [ "$port" = 0 ]; then
    echo "report: $name names no kubelet address and port to call, so its kubelet reads unread" >&2
    return 0
  fi
  [[ $address != *:* ]] || address="[$address]"
  limited "$limit" curl -q -sS --proto '=https' --cacert "$kubelet_ca_file" --max-time "$kubelet_call_seconds" -o /dev/null \
    "https://$address:$port/healthz" 2> "$out.err" || ended=$?
  if [ "$ended" != 0 ] && [ "$ended" != "$curl_refused_certificate" ] && [ "$ended" != "$curl_failed_handshake" ]; then
    echo "report: the call to $name's kubelet ended with curl's exit $ended, so its kubelet reads unread: $(head -c 256 "$out.err")" >&2
    return 0
  fi
  jq -c -n --arg name "$name" --argjson ended "$ended" --rawfile stderr "$out.err" '{name: $name, kubeletServing: (
    if $ended == 0 then {verified: true}
    else {verified: false, error: {exitStatus: $ended, message: ($stderr | rtrimstr("\n") | .[0:256])}} end)}' > "$out.json"
}

# probe_lists_route posts no list to LISTS_URL, so the body sends each list apart only when the platform answers as one
# with the lists route, and on any other answer carries each list inline as far as the platform's limit allows.
probe_lists_route() {
  printf 'Authorization: Bearer %s\n' "$token" > "$work/probe-headers" || return 0
  read_beside lists-route curl -q -sS --proto '=https' --tlsv1.2 --connect-timeout 5 --max-time 5 -X POST \
    -H @"$work/probe-headers" -H 'Content-Type: application/json' --data-binary '{"lists":[]}' \
    -o "$work/lists-route.json" -w '%{http_code}' "$LISTS_URL"
}

# lists_route sets lists_apart to whether the platform answered the post of no list as one with the lists route, and
# otherwise logs curl's exit status, its first 256 bytes of error and, on a 200, the answer's first 256 bytes.
lists_route() {
  local status detail said
  lists_apart=false
  if [ ! -f "$work/lists-route.status" ]; then
    echo "report: the run could not post no list to the platform, so the report carries each list inline as far as the platform's limit allows"
    return
  fi
  status=$(cat "$work/lists-route.out" 2> /dev/null) || status=
  if [ "$status" = 200 ] &&
    jq -e '(.stored | type) == "array" and (.refused | type) == "array"' "$work/lists-route.json" > /dev/null 2>&1; then
    lists_apart=true
    return
  fi
  echo "report: the platform answers a post of no list with HTTP ${status:-000}, so the report carries each list inline as far as the platform's limit allows"
  detail="report: the post of no list ended with curl exit status $(cat "$work/lists-route.status")"
  said=$(head -c 256 "$work/lists-route.err" 2> /dev/null | tr '\n' ' ') || said=
  [ -z "${said// /}" ] || detail+=", and curl said: ${said% }"
  [ "$status" != 200 ] || detail+=", and the platform answered: $(head -c 256 "$work/lists-route.json" 2> /dev/null | tr '\n' ' ')"
  echo "$detail"
}

# read_egress opens a TLS connection to EGRESS_URL. -q reads no ~/.curlrc, and without --fail any answer over a verified
# connection counts.
read_egress() {
  read_beside egress curl -q -sS --proto '=https' --max-time 5 -o /dev/null "$EGRESS_URL"
}

# read_cluster makes the one Ingress read that argocd.ingresses, ingresses and the Traefik calls share. A cluster without
# the Barman Cloud plugin does not serve the ObjectStore kind, and OpenBao answers its seal-state calls without a token.
read_cluster() {
  local member
  sweep_runners &
  {
    read_beside pods kubectl get pods -A -o json &
    read_beside ingresses kubectl get ingresses.networking.k8s.io -A -o json &
    wait
    read_instance_status &
    read_traefik_answers &
    read_mesh_logs &
    wait
  } &
  read_beside workloads kubectl get deployments.apps,statefulsets.apps,daemonsets.apps,jobs.batch,cronjobs.batch -A -o json &
  read_beside default-deny kubectl get networkpolicies.networking.k8s.io -A --field-selector metadata.name=mitstack-default-deny -o json &
  read_beside sealed-secrets kubectl get sealedsecrets.bitnami.com -n argocd -o json &
  read_sealing_certificate &
  read_autoscaler_status &
  read_copy_subjects &
  read_service_probe &
  read_beside app-projects kubectl get appprojects.argoproj.io -n argocd -o json &
  read_beside object-stores kubectl get objectstores.barmancloud.cnpg.io -A -o json &
  read_beside security-scans kubectl get configmap "${scans_configmap#*/}" -n "${scans_configmap%%/*}" -o json &
  read_beside security-scan-cronjob kubectl get cronjob.batch "$scan_cronjob" -n "${scans_configmap%%/*}" -o json &
  read_beside security-scan-events kubectl get events -n "${scans_configmap%%/*}" -o json &
  read_admission &
  mkdir "$work/openbao"
  for member in $OPENBAO_MEMBERS; do
    read_beside "openbao/${member%%=*}.seal-status" curl -sS --fail --proto '=https' --cacert "$OPENBAO_CA_FILE" \
      --max-time 5 "${member#*=}/v1/sys/seal-status" &
    read_beside "openbao/${member%%=*}.leader" curl -sS --fail --proto '=https' --cacert "$OPENBAO_CA_FILE" \
      --max-time 5 "${member#*=}/v1/sys/leader" &
    read_known_value "${member%%=*}" "${member#*=}" &
  done
  wait
}

# read_known_value logs in to one OpenBao member as the pod's own account and keeps the SHA-256 of the value it serves,
# or the read that failed. Each token passes through a file, since a command line shows in the node's process list.
read_known_value() {
  local name=openbao/$1.known-value url=$2 file=$work/openbao/$1.known-value read=auth/kubernetes/login hash=
  if known_value_login "$name" "$url/v1/$read" && read=kv/data/$KNOWN_VALUE_PATH && kept "$name" curl -q -sS --fail --proto '=https' \
    --cacert "$OPENBAO_CA_FILE" --max-time 5 -H @"$file.headers" "$url/v1/$read"; then
    hash=$(jq -ej '.data.data.value | strings' "$file.out" 2> /dev/null | sha256sum) || hash=
  fi
  jq -c -n --arg read "$read" --arg hash "${hash%% *}" --argjson status "$(cat "$file.status")" --rawfile stderr "$file.err" '
    if $hash != "" then {sha256: $hash}
    else {error: {read: $read, exitStatus: $status,
      stderr: (if $status == 0 then "the answer holds no known value" else $stderr[-512:] end)}} end' > "$file.json"
}

# known_value_login logs in at the URL $2 under the name $1 and leaves the token it gets in that name's header file.
known_value_login() {
  local name=$1 url=$2 file=$work/$1
  # shellcheck disable=SC2016 # jq expands its own arguments
  kept "$name" jq -c -n --arg role "$KNOWN_VALUE_ROLE" \
    --rawfile jwt "${ACCOUNT_TOKEN_FILE:-/var/run/secrets/kubernetes.io/serviceaccount/token}" \
    '{role: $role, jwt: ($jwt | rtrimstr("\n"))}' || return 1
  mv "$file.out" "$file.login"
  kept "$name" curl -q -sS --fail --proto '=https' --cacert "$OPENBAO_CA_FILE" --max-time 5 \
    -H 'Content-Type: application/json' --data-binary @"$file.login" "$url" || return 1
  mv "$file.out" "$file.answer"
  kept "$name" jq -r '"X-Vault-Token: " + ((.auth.client_token | strings) // error("the answer holds no client token"))' \
    "$file.answer" || return 1
  mv "$file.out" "$file.headers"
}

# kept makes one read as read_beside does, and fails when the read did.
kept() {
  read_beside "$@"
  [ "$(cat "$work/$1.status")" = 0 ]
}

# read_sealing_certificate reads the Sealed Secrets controller's public certificate through the API server's Service
# proxy, only when READ_SEALING_CERTIFICATE asks, and the body carries it only when it is one PEM certificate alone.
# The proxy name carries the Service's port name, since the API server finds no endpoint for an empty one.
read_sealing_certificate() {
  : > "$work/sealing-certificate.out"
  : > "$work/sealing-certificate.err"
  printf 0 > "$work/sealing-certificate.status"
  [ "${READ_SEALING_CERTIFICATE:-}" = true ] || return 0
  read_beside sealing-certificate kubectl get --raw /api/v1/namespaces/kube-system/services/http:sealed-secrets-controller:http/proxy/v1/cert.pem
}

# read_autoscaler_status reads the cluster autoscaler's status, only when READ_AUTOSCALER_STATUS asks, and the body
# carries it only when the read exits 0 with a status of at most 32 KiB.
read_autoscaler_status() {
  : > "$work/autoscaler-status.out"
  printf 1 > "$work/autoscaler-status.status"
  [ "${READ_AUTOSCALER_STATUS:-}" = true ] || return 0
  read_beside autoscaler-status kubectl get configmap cluster-autoscaler-status --namespace kube-system --output 'jsonpath={.data.status}'
}

# read_copy_subjects maps each block's copies to the account they run as, only when READ_COPY_SUBJECTS asks, and passes
# each account it leaves out on to the report's own log.
read_copy_subjects() {
  : > "$work/copy-subjects.out"
  : > "$work/copy-subjects.err"
  printf 1 > "$work/copy-subjects.status"
  [ "${READ_COPY_SUBJECTS:-}" = true ] || return 0
  read_beside copy-subjects egress-report copy-subjects
  cat "$work/copy-subjects.err" >&2
}

# read_service_probe reads the objects of SERVICE_PROBE_NAMESPACE, only when it names one.
read_service_probe() {
  : > "$work/service-probe.out"
  : > "$work/service-probe.err"
  printf 0 > "$work/service-probe.status"
  [ -n "${SERVICE_PROBE_NAMESPACE:-}" ] || return 0
  read_beside service-probe kubectl get externalsecrets.external-secrets.io,certificates.cert-manager.io,sealedsecrets.bitnami.com \
    -n "$SERVICE_PROBE_NAMESPACE" -o json
}

# sweep_runners removes nothing once a read fails, since it then cannot tell a dead runner from one ARC still holds.
sweep_runners() {
  : > "$work/runners.json"
  [ -n "${RUNNERS_ORGANIZATION:-}" ] || return 0
  sweep_reading unread "the runner sweep ended before it finished, and the report log holds why"
  : "${RUNNER_SCALE_SETS:?names the runner scale sets the sweep removes runners of}" "${RUNNER_TOKEN_FILE:?names the file of the leased GitHub token}"
  : "${RUNNER_GROUP:?names the runner group the scale set registers in}" "${RUNNERS_NAMESPACE:?names the namespace ARC runs the runners in}"
  : "${GITHUB_API_URL:?names the GitHub API}"
  if [ ! -s "$RUNNER_TOKEN_FILE" ]; then
    sweep_reading skipped "no runner token is leased yet, so the sweep waits for the lease job's first run"
    return 0
  fi
  github_token=$(cat "$RUNNER_TOKEN_FILE")
  printf 'Authorization: Bearer %s\nAccept: application/vnd.github+json\nX-GitHub-Api-Version: 2022-11-28\n' \
    "$github_token" > "$work/github-headers"
  find_runner_group || return 0
  list_runners || return 0
  read_runner_holds || return 0
  remove_stale_runners
}

# sweep_reading KEY TEXT writes a runners member holding, for each scale set, its name and, under KEY, why the sweep
# removed nothing.
sweep_reading() {
  jq -c -n --arg scale_sets "${RUNNER_SCALE_SETS:-}" --arg key "$1" --arg text "$2" \
    '[$scale_sets | splits(" +") | select(. != "") | {scaleSet: ., ($key): $text}]' \
    > "$work/runners.next" && mv "$work/runners.next" "$work/runners.json"
}

# github_call METHOD PATH OUT prints GitHub's HTTP status, or 000, keeping the answer in OUT and its headers in
# OUT.headers, with the token in a header file so it never shows on the command line.
github_call() {
  local status
  rm -f "$3" "$3.headers"
  status=$(curl -q -sS --proto '=https' --max-time "$github_call_seconds" -X "$1" -H @"$work/github-headers" \
    -D "$3.headers" -o "$3" -w '%{http_code}' "$GITHUB_API_URL$2") || status=000
  touch "$3" "$3.headers"
  printf '%s' "$status"
}

# rate_limited ANSWER is true when GitHub answered with a rate limit, a 429 or a 403 with Retry-After or no request left.
rate_limited() {
  grep -qE '^HTTP/[0-9.]+ 429' "$1.headers" || { grep -qE '^HTTP/[0-9.]+ 403' "$1.headers" &&
    grep -qiE '^(retry-after:|x-ratelimit-remaining:[[:space:]]*0[[:space:]]*$)' "$1.headers"; }
}

# github_failure WHAT STATUS ANSWER names how GitHub answered the call for WHAT, with its message cut to 256 characters.
github_failure() {
  if [ "$2" = 000 ]; then
    printf 'GitHub gave no answer to %s, and the report log holds curl'"'"'s error' "$1"
    return 0
  fi
  printf 'GitHub answered %s to %s: %s' "$2" "$1" "$(jq -r '.message // empty | tostring | .[0:256]' "$3" 2> /dev/null || true)"
}

# find_runner_group sets runner_group_id to the id of RUNNER_GROUP, since a same-named scale set in another group is not ours.
find_runner_group() {
  local status
  status=$(github_call GET "/orgs/$RUNNERS_ORGANIZATION/actions/runner-groups?per_page=$runners_per_page" "$work/runner-groups.json")
  if [ "$status" != 200 ]; then
    sweep_reading unread "$(github_failure "the list of the org's runner groups" "$status" "$work/runner-groups.json")"
    return 1
  fi
  if ! runner_group_id=$(jq -r --arg name "$RUNNER_GROUP" 'if (.runner_groups | type) == "array" then
      first(.runner_groups[] | select(.name == $name and (.id | type) == "number") | .id) // empty else error end' \
      "$work/runner-groups.json" 2> /dev/null); then
    sweep_reading unread "GitHub answered 200 to the list of the org's runner groups with no runner_groups array"
    return 1
  fi
  [ -n "$runner_group_id" ] && return 0
  sweep_reading unread "GitHub lists no runner group named $RUNNER_GROUP among the org's first $runners_per_page runner groups"
  return 1
}

# list_runners keeps each runner of the runner group GitHub lists, one per line, reading pages until one holds fewer than a
# page or runner_pages_max pages are read.
list_runners() {
  local page status
  : > "$work/github-runners.jsonl"
  for ((page = 1; page <= runner_pages_max; page++)); do
    status=$(github_call GET "/orgs/$RUNNERS_ORGANIZATION/actions/runner-groups/$runner_group_id/runners?per_page=$runners_per_page&page=$page" "$work/runners-page.json")
    if [ "$status" != 200 ]; then
      sweep_reading unread "$(github_failure "the list of the runner group's runners" "$status" "$work/runners-page.json")"
      return 1
    fi
    if ! jq -n -c 'input | if (.runners | type) == "array" and (.total_count | type) == "number" then .runners[] else error end' \
        "$work/runners-page.json" >> "$work/github-runners.jsonl" 2> /dev/null; then
      sweep_reading unread "GitHub answered 200 to the list of the runner group's runners with no runners array or no numeric total_count"
      return 1
    fi
    [ "$(jq '.runners | length' "$work/runners-page.json")" -eq "$runners_per_page" ] || return 0
  done
}

# read_runner_holds runs after GitHub's list, since ARC creates a runner's same-named EphemeralRunner before it registers the runner.
read_runner_holds() {
  local status
  read_beside runner-holds kubectl get pods,ephemeralrunners.actions.github.com -n "$RUNNERS_NAMESPACE" -o json
  status=$(cat "$work/runner-holds.status")
  if [ "$status" != 0 ]; then
    sweep_reading unread "the read of the pods and EphemeralRunners in $RUNNERS_NAMESPACE ended with exit status $status: $(scrubbed "$work/runner-holds.err" | tail -c 256)"
    return 1
  fi
  jq -n -r 'input | if .kind == "List" and all(.items[]; .metadata.name | type == "string") then .items[].metadata.name else error end' \
    "$work/runner-holds.out" > "$work/runner-holds.names" 2> /dev/null && return 0
  sweep_reading unread "kubectl exited 0, and its output is not the pods and EphemeralRunners in $RUNNERS_NAMESPACE"
  return 1
}

# remove_stale_runners skips a busy runner, removes one at a time and stops at a rate limit, since GitHub refuses a
# runner holding a job and asks clients to call one at a time and to stop calling once limited.
remove_stale_runners() {
  local runner picked=() scale_set prefix patterns=()
  for scale_set in $RUNNER_SCALE_SETS; do
    prefix=$scale_set-runner-
    patterns+=("$scale_set" "^${prefix:0:generated_name_prefix_max}[$generated_name_chars]{$generated_name_suffix_length}\$")
  done
  # The first line counts what the sweep read of each scale set, and each line after it is a runner to remove. The
  # removal cap holds across every scale set, and its start moves on by the cap every five minutes, so runners GitHub
  # keeps refusing cannot starve the rest.
  if ! jq -c -n --rawfile held "$work/runner-holds.names" --argjson most "$runner_removals_max" \
      --argjson run "$(($(date +%s) / 300))" --args '
      ($held | split("\n")) as $names
      | [inputs] as $all
      | [range(0; $ARGS.positional | length; 2) as $i | {scaleSet: $ARGS.positional[$i], pattern: $ARGS.positional[$i + 1]}
        | .pattern as $pattern | .listed = [$all[] | select((.name | type) == "string" and (.name | test($pattern)))]] as $sets
      | [$sets[] | .scaleSet as $set | .listed[] | select(.status == "offline" and (.id | type) == "number" and (.name | IN($names[]) | not))
        | if (.busy | type) == "boolean" then . + {scaleSet: $set} else error("GitHub lists the offline runner \(.name) with a busy that is neither true nor false") end] as $stale
      | [$stale[] | select(.busy | not) | {id, name, scaleSet}] as $idle | ($idle | length) as $n
      | {read: ($all | length), sets: [$sets[] | .scaleSet as $set | {scaleSet: $set, listed: (.listed | length),
          idle: ([$idle[] | select(.scaleSet == $set)] | length), busy: [$stale[] | select(.scaleSet == $set and .busy) | .name]}]},
        if $n == 0 then empty else (($run * $most) % $n) as $start | ($idle[$start:] + $idle[:$start])[:$most][] end' \
      "${patterns[@]}" < "$work/github-runners.jsonl" > "$work/sweep.jsonl" 2> "$work/sweep.err"; then
    sweep_reading unread "jq could not pick the runners to remove: $(tail -c 256 "$work/sweep.err")"
    return 0
  fi
  mapfile -t picked < "$work/sweep.jsonl"
  : > "$work/removals.jsonl"
  for runner in "${picked[@]:1}"; do
    remove_runner "$runner" >> "$work/removals.jsonl"
    if rate_limited "$work/removal.answer"; then break; fi
  done
  # GitHub answers 404 for a runner it no longer lists, as when ARC removed it after the list.
  jq -c -n --argjson sweep "${picked[0]}" --slurpfile removals "$work/removals.jsonl" \
    --slurpfile page "$work/runners-page.json" '
    def gone: .status == 204 or .status == 404;
    [$sweep.sets[] | .scaleSet as $set | [$removals[] | select(.scaleSet == $set) | del(.scaleSet)] as $asked | {
      scaleSet: $set,
      listed: .listed,
      removed: [$asked[] | select(gone) | .name],
      unremoved: [$asked[] | select(gone | not)],
      busy: .busy,
      deferred: ((.busy | length) + .idle - ($asked | length)),
      unlisted: ([$page[0].total_count - $sweep.read, 0] | max)
    }]' > "$work/runners.next" && mv "$work/runners.next" "$work/runners.json"
}

# remove_runner RUNNER asks GitHub to remove one runner and prints it with GitHub's status and message.
remove_runner() {
  local id status
  id=$(jq -r .id <<< "$1")
  status=$(github_call DELETE "/orgs/$RUNNERS_ORGANIZATION/actions/runners/$id" "$work/removal.answer")
  jq -c -n --argjson runner "$1" --arg code "$status" \
    --arg message "$(jq -r '.message // empty | tostring | .[0:256]' "$work/removal.answer" 2> /dev/null || true)" \
    '($code | tonumber) as $status | $runner + {status: $status, message: (if $status == 0 then "GitHub gave no answer" else $message end)}'
}

# read_instance_status asks each CloudNativePG instance pod's instance manager for its status, and leaves its status file
# 0 only once the pod list was read and parsed and each instance's answer was kept.
read_instance_status() {
  local i=0 called instance scheme target dir=$work/instances
  mkdir "$dir"
  : > "$work/instance-status.json"
  printf 1 > "$work/instance-status.status"
  [ "$(cat "$work/pods.status")" = 0 ] || return 0
  jq -r '.items[] | select(.metadata.labels["cnpg.io/podRole"] == "instance")
    | ([.spec.containers[]? | select(.name == "postgres")][0] // {}) as $postgres
    | ([$postgres.ports[]? | select(.name == "status") | .containerPort][0] // null) as $port
    | (if ($postgres.command // []) | index("--status-port-tls") then "https" else "http" end) as $scheme
    | [({namespace: .metadata.namespace, cluster: (.metadata.labels["cnpg.io/cluster"] // null), name: .metadata.name,
        role: (.metadata.labels["cnpg.io/instanceRole"] // null),
        ready: ([.status.conditions[]? | select(.type == "Ready") | .status == "True"] | any)} | tojson),
      $scheme, (if .status.podIP and $port
        then "\(.metadata.labels["cnpg.io/cluster"])-rw.\(.metadata.namespace).svc:\($port):\(.status.podIP)" else "" end)] | @tsv' \
    "$work/pods.out" > "$dir/instances" 2> /dev/null || return 0
  while IFS=$'\t' read -r instance scheme target; do
    instance_status "$dir/$i" "$instance" "$scheme" "$target" &
    i=$((i + 1))
  done < "$dir/instances"
  wait
  for ((called = 0; called < i; called++)); do
    [ -s "$dir/$called.json" ] || return 0
    cat "$dir/$called.json"
  done >> "$work/instance-status.json"
  printf 0 > "$work/instance-status.status"
}

# instance_status calls the status route at the pod's IP under its Cluster's read-write Service name, since the database
# CA signs a certificate for a Cluster's Services and never for a pod's IP, and two namespaces may each hold a Cluster of
# one name; -q reads no ~/.curlrc that could add a credential.
instance_status() {
  local out=$1 instance=$2 scheme=$3 target=$4 host port code ended=0 reason=
  host=${target%%:*}
  port=${target#*:}
  port=${port%%:*}
  if [ -z "$target" ]; then
    reason="the pod has no IP and status port to call"
  elif [ "$scheme" != https ]; then
    reason="the instance manager serves its status without TLS"
  elif [ ! -s "${DATABASE_CA_FILE:-}" ]; then
    reason="the report holds no database CA to check the certificate with"
  fi
  if [ -n "$reason" ]; then
    jq -c -n --argjson instance "$instance" --arg reason "$reason" '$instance + {unreadable: $reason}' > "$out.json"
    return 0
  fi
  code=$(limited "$limit" curl -q -s --proto '=https' --cacert "$DATABASE_CA_FILE" --resolve "$target" --connect-timeout 2 \
    --max-time 5 --max-filesize "$instance_status_max_bytes" -o "$out.body" -w '%{http_code}' "https://$host:$port/pg/status") ||
    ended=$?
  [ -f "$out.body" ] || : > "$out.body"
  jq -c -n --argjson instance "$instance" --argjson ended "$ended" --arg code "${code:-0}" --arg host "$host" \
    --rawfile answer "$out.body" '
    ((try ($answer | fromjson) catch null) | if type == "object" then . else {} end) as $a
    | $instance + if $ended == 124 or $ended == 28 then {unreadable: "the call timed out"}
      elif $ended == 60 then {unreadable: "the certificate is not one the database CA signed for \($host)"}
      elif $ended != 0 then {unreadable: "curl exit \($ended)"}
      elif $code != "200" then {unreadable: "HTTP \($code)"}
      elif ($a.isPrimary | type) != "boolean" or ($a.isWalReceiverActive | type) != "boolean" then
        {unreadable: "the answer names no isPrimary or isWalReceiverActive"}
      else {isPrimary: $a.isPrimary, isWalReceiverActive: $a.isWalReceiverActive} end' > "$out.json"
}

# read_traefik_answers calls each Ingress host on each node that runs a pod of Traefik's DaemonSet, through the node's
# NodePort and at the address of the node's running Traefik pod before any other, so each answer names the Traefik that
# gave it. It leaves its status file 0 only once the pods and Ingresses were read and parsed and each entry kept both
# answers. A host that is not a plain DNS name, such as a wildcard, is not called.
read_traefik_answers() {
  local i=0 kept running=0 started ran_out='' entry node_target node_reason pod_target pod_reason dir=$work/traefik
  local late="the report's time for these calls ran out"
  started=$(date +%s)
  mkdir "$dir"
  : > "$work/traefik-answers.json"
  printf 1 > "$work/traefik-answers.status"
  [ "$(cat "$work/pods.status")" = 0 ] && [ "$(cat "$work/ingresses.status")" = 0 ] || return 0
  # The fields are split on the unit separator, which, unlike a tab, keeps an empty field in its place.
  jq -r -n --arg daemonset "$traefik_daemonset" --argjson node_port "$traefik_node_port" --slurpfile nodes "$work/nodes.json" \
    --slurpfile pods "$work/pods.out" --slurpfile ingresses "$work/ingresses.out" '
    def call($host; $port; $address; $no_address; $no_port):
      if $address == null then ["", $no_address] elif $port == null then ["", $no_port]
      else ["\($host):\($port):\(if $address | contains(":") then "[\($address)]" else $address end)", ""] end;
    ($daemonset | split("/")) as [$namespace, $name]
    | ([$nodes[0].items[] | {key: .metadata.name, value: [.status.addresses[]? | select(.type == "InternalIP") | .address][0]}]
      | from_entries) as $internal
    | ([$ingresses[0].items[].spec.rules[]?.host // empty | select(test("^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$"))] | unique) as $hosts
    | [$pods[0].items[] | select(.metadata.namespace == $namespace and .spec.nodeName != null
        and any(.metadata.ownerReferences[]?; .controller == true and .kind == "DaemonSet" and .name == $name))
      | {node: .spec.nodeName, name: .metadata.name, address: (.status.podIP // null), running: (.status.phase == "Running"),
        port: [.spec.containers[]?.ports[]? | select(.name == "websecure") | .containerPort][0]}]
    | group_by(.node)[] | sort_by([(.running | not), .address == null, .name])[0] as $pod | $hosts[] as $host
    | [({node: $pod.node, address: $internal[$pod.node], host: $host, pod: {name: $pod.name, address: $pod.address}} | tojson)]
      + call($host; $node_port; $internal[$pod.node]; "the node has no InternalIP to call"; null)
      + call($host; $pod.port; $pod.address; "the pod has no address to call"; "the pod names no websecure port to call")
    | join("\u001f")' > "$dir/entries" 2> "$dir/entries.err" \
    || { echo "report: no Traefik call was made: $(head -c 512 "$dir/entries.err")" >&2; return 0; }
  # Entries up to the cap start with no wait between them, so the time is read before the first and after each wait.
  traefik_time_left "$started" || ran_out=1
  while IFS=$'\x1f' read -r entry node_target node_reason pod_target pod_reason; do
    if [ -z "$ran_out" ] && [ "$running" -eq "$traefik_entries_at_once" ]; then
      wait -n || true
      running=$((running - 1))
      traefik_time_left "$started" || ran_out=1
    fi
    if [ -z "$ran_out" ]; then
      traefik_entry "$dir/$i" "$entry" "$node_target" "$node_reason" "$pod_target" "$pod_reason" &
      running=$((running + 1))
    else
      traefik_entry "$dir/$i" "$entry" "" "$late" "" "$late" &
    fi
    i=$((i + 1))
  done < "$dir/entries"
  wait
  for ((kept = 0; kept < i; kept++)); do
    [ -s "$dir/$kept.json" ] || { echo "report: Traefik call entry $kept kept no answer, so ingressAnswers is null" >&2; return 0; }
    cat "$dir/$kept.json"
  done >> "$work/traefik-answers.json"
  printf 0 > "$work/traefik-answers.status"
}

# traefik_time_left STARTED succeeds while less than one limit has passed since the epoch second STARTED.
traefik_time_left() {
  [ $(($(date +%s) - $1)) -lt "$limit" ]
}

# traefik_entry OUT ENTRY NODE_TARGET NODE_REASON POD_TARGET POD_REASON
traefik_entry() {
  local out=$1
  traefik_call "$out.node-port" "$3" "$4" &
  traefik_call "$out.pod-address" "$5" "$6" &
  wait
  jq -c -n --argjson entry "$2" --slurpfile node_port "$out.node-port" --slurpfile pod_address "$out.pod-address" '
    $entry + {nodePort: ($node_port[0] // error("the node port call kept no answer")),
      podAddress: ($pod_address[0] // error("the pod address call kept no answer"))}' > "$out.json"
}

# traefik_call OUT TARGET REASON calls https://<host>:<port>/ at the address TARGET's --resolve form names, keeping its
# HTTP status or curl's exit status and message, or REASON when TARGET is empty, so no call ever looks the host up. -q
# reads no ~/.curlrc, and the certificate is checked, so a status is Traefik's answer over a verified connection.
traefik_call() {
  local out=$1 target=$2 host port code ended=0
  if [ -z "$target" ]; then
    jq -c -n --arg message "$3" '{error: {exitStatus: null, message: $message}}' > "$out"
    return 0
  fi
  host=${target%%:*}
  port=${target#*:}
  port=${port%%:*}
  code=$(limited "$limit" curl -q -sS --proto '=https' --haproxy-protocol --resolve "$target" \
    --max-time "$traefik_call_seconds" -o /dev/null -w '%{http_code}' "https://$host:$port/" 2> "$out.err") || ended=$?
  jq -c -n --argjson ended "$ended" --arg code "${code:-}" --rawfile stderr "$out.err" '
    if $ended == 0 and ($code | test("^[1-5][0-9][0-9]$")) then {status: ($code | tonumber)}
    elif $ended == 0 then {error: {exitStatus: 0, message: "curl exited 0 with no HTTP status"}}
    else {error: {exitStatus: $ended, message: ($stderr | rtrimstr("\n") | .[0:256])}} end' > "$out"
}

# read_mesh_logs reads each mesh DaemonSet container's current run, and its previous one after a restart, through the
# pods/log right in istio-system, and writes status 0 only once every run kept its lines or how its read ended.
read_mesh_logs() {
  local i=0 kept running=0 started left node namespace pod container run holds dir=$work/mesh-logs
  started=$(date +%s)
  mkdir "$dir"
  : > "$work/mesh-logs.json"
  printf 1 > "$work/mesh-logs.status"
  [ "$(cat "$work/pods.status")" = 0 ] || return 0
  jq -r --arg daemonsets "$mesh_log_daemonsets" --arg ztunnel "$ztunnel_daemonset" '
    .items[] | select(.spec.nodeName != null) | . as $pod
    | [.metadata.ownerReferences[]? | select(.controller == true and .kind == "DaemonSet")
      | "\($pod.metadata.namespace)/\(.name)"][0] as $daemonset
    | select(any($daemonsets | split(" ")[]; . == $daemonset))
    | .spec.containers[]?.name as $container
    | ([$pod.status.containerStatuses[]? | select(.name == $container) | .restartCount // 0][0] // 0) as $restarts
    | ("current", if $restarts > 0 then "previous" else empty end) as $run
    | [$pod.spec.nodeName, $pod.metadata.namespace, $pod.metadata.name, $container, $run,
      if $daemonset == $ztunnel and $run == "current" then "holds" else "" end]
    | join("\u001f")' "$work/pods.out" > "$dir/reads" 2> "$dir/reads.err" \
    || { echo "report: no mesh log was read: $(head -c 512 "$dir/reads.err")" >&2; return 0; }
  # Reads up to the cap start with no wait between them, so the time is read before the first and after each wait.
  left=$((limit - $(date +%s) + started))
  while IFS=$'\x1f' read -r node namespace pod container run holds; do
    if [ "$left" -gt 0 ] && [ "$running" -eq "$mesh_reads_at_once" ]; then
      wait -n || true
      running=$((running - 1))
      left=$((limit - $(date +%s) + started))
    fi
    if [ "$left" -gt 0 ]; then
      mesh_log "$dir/$i" "$node" "$namespace" "$pod" "$container" "$run" "$holds" "$left" &
      running=$((running + 1))
    else
      mesh_log "$dir/$i" "$node" "$namespace" "$pod" "$container" "$run" "" ""
    fi
    i=$((i + 1))
  done < "$dir/reads"
  wait
  for ((kept = 0; kept < i; kept++)); do
    [ -s "$dir/$kept.json" ] || {
      echo "report: the mesh log read $(sed -n "$((kept + 1))p" "$dir/reads" | tr '\037' ' ') kept nothing, so nodeMesh is null" >&2
      return 0
    }
    cat "$dir/$kept.json"
  done >> "$work/mesh-logs.json"
  printf 0 > "$work/mesh-logs.status"
}

# mesh_log OUT NODE NAMESPACE POD CONTAINER RUN HOLDS SECONDS writes one run's newest 256 KiB of lines and the count left
# out, or how its read ended or that no SECONDS were left, and with HOLDS the pods all its lines say ztunnel holds.
mesh_log() {
  local out=$1 seconds=$8 ended=0 query kept=$1.log total size
  local names=(--arg node "$2" --arg pod "$4" --arg container "$5" --arg run "$6")
  if [ -z "$seconds" ]; then
    jq -c -n "${names[@]}" --arg message "the report's time for these reads ran out" \
      '{$node, $pod, $container, $run, error: {exitStatus: null, $message}}' > "$out.json"
    return 0
  fi
  query="container=$5&limitBytes=$mesh_log_max_bytes"
  [ "$6" = current ] || query="previous=true&$query"
  limited "$seconds" kubectl get --raw "/api/v1/namespaces/$3/pods/$4/log?$query" > "$out.log" 2> "$out.err" || ended=$?
  if [ "$ended" -ne 0 ]; then
    jq -c -n "${names[@]}" --argjson ended "$ended" --rawfile stderr "$out.err" \
      '{$node, $pod, $container, $run, error: {exitStatus: $ended, message: ($stderr | rtrimstr("\n") | .[0:256])}}' > "$out.json"
    return 0
  fi
  total=$(grep -a -c '' "$out.log") || [ "$?" -eq 1 ]
  size=$(wc -c < "$out.log")
  # The byte before the kept ones is dropped with the first line, which is whole only when that byte ends a line.
  if [ "$size" -gt "$mesh_lines_max_bytes" ]; then
    tail -c "$((mesh_lines_max_bytes + 1))" "$out.log" | tail -n +2 > "$out.kept"
    kept=$out.kept
  fi
  : > "$out.holds"
  if [ -n "$7" ]; then
    { grep -a -E $'\tinpod::|\tztunnel\tversion: ' "$out.log" || [ "$?" -eq 1 ]; } | mesh_holds > "$out.holds"
  fi
  jq -c -n "${names[@]}" --rawfile lines "$kept" --argjson total "$total" --slurpfile holds "$out.holds" '
    ($lines | rtrimstr("\n") | split("\n")) as $kept
    | {$node, $pod, $container, $run, lines: $kept, linesLeftOut: ($total - ($kept | length))}
      + if $holds == [] then {} else {holds: $holds[0]} end' > "$out.json"
  # A full log can take 16 MiB of the pod's scratch volume, and every run is read before the body is built.
  rm -f "$out.log" "$out.kept"
}

# mesh_holds prints whether ztunnel's lines on stdin start at its run's start, and by uid each pod received and not since
# deleted, failing to start with no unfailed retry since, or left out of a new stream's snapshot.
mesh_holds() {
  jq -R -s -c '
    def field($key): (.[4] // "" | capture("(^| )\($key)=(\"(?<q>[^\"]*)\"|(?<b>[^ \"]+))")? | .q // .b) // null;
    [split("\n")[] | select(. != "") | split("\t")] as $lines
    | {fromRunStart: any($lines[]; .[2] == "ztunnel" and (.[3] // "" | startswith("version: "))),
      held: (reduce ($lines[] | select(.[2] // "" | startswith("inpod::"))) as $line ({held: {}, pending: {}, snapshot: null};
        ($line | field("uid")) as $uid | ($line[3] // "") as $message
        | if $message == "handling new stream" then .snapshot = {}
          elif $message == "received snapshot sent" then
            if .snapshot == null then . else .snapshot as $kept | .held |= with_entries(select($kept[.key])) | .snapshot = null end
          elif $uid == null then .
          elif $message == "pod received, starting proxy" then
            .held[$uid] = {namespace: ($line | field("namespace")), name: ($line | field("name"))}
            | if .snapshot == null then . else .snapshot[$uid] = true end
          elif $message | startswith("pod keep received") then if .snapshot == null then . else .snapshot[$uid] = true end
          elif $message == "pod delete request, shutting down proxy" then
            del(.held[$uid], .pending[$uid]) | if .snapshot == null then . else del(.snapshot[$uid]) end
          elif ($message | startswith("failed to start proxy")) or ($message | startswith("retrying workload failed")) then
            if .held[$uid] == null then . else .pending[$uid] = .held[$uid] | del(.held[$uid]) end
          elif $message == "retrying workload" and .pending[$uid] != null then .held[$uid] = .pending[$uid] | del(.pending[$uid])
          else . end) | .held)}'
}

# read_admission reads the probe namespace's fixtures and has the API server dry-run each one named for a rule, all at
# the same time, so each answer is the admission chain's verdict on that fixture and nothing is created.
read_admission() {
  local rule dir=$work/fixtures
  mkdir "$dir"
  : > "$work/admission.json"
  read_beside admission-fixtures kubectl get configmap admission-fixtures -n "$probe_namespace" -o json
  [ "$(cat "$work/admission-fixtures.status")" = 0 ] || return 0
  jq -r '.data // {} | keys[] | select(test("^[a-z0-9-]+$"))' "$work/admission-fixtures.out" > "$dir/rules" 2> /dev/null || return 0
  while read -r rule; do
    jq -j --arg rule "$rule" '.data[$rule]' "$work/admission-fixtures.out" > "$dir/$rule.yaml"
    dry_run "$dir/$rule" &
  done < "$dir/rules"
  wait
  while read -r rule; do
    jq -c -n --arg rule "$rule" --rawfile fixture "$dir/$rule.yaml" --rawfile answer "$dir/$rule.answer" \
      --argjson status "$(cat "$dir/$rule.status")" \
      '{rule: $rule, fixture: $fixture[0:4096], exitStatus: $status, message: $answer[0:2048]}' >> "$work/admission.json"
  done < "$dir/rules"
}

# dry_run PATH sends PATH.yaml to the API server as a server-side dry run, keeping its answer and exit status beside it.
dry_run() {
  local status=0
  limited "$limit" kubectl create --dry-run=server -n "$probe_namespace" -f "$1.yaml" > "$1.answer" 2>&1 || status=$?
  printf '%s' "$status" > "$1.status"
}

# read_etcd_status asks each etcd member's node for that member's status through the Talos API. talosctl prints a row
# for each node that answers and exits non-zero naming each node that does not.
read_etcd_status() {
  local nodes
  nodes=$(awk 'NR > 1 && NF { split($4, urls, ","); sub("^https://", "", urls[1]); sub(":[0-9]+$", "", urls[1]); print urls[1] }' \
    "$work/members.txt" | paste -sd, -) || nodes=
  read_beside etcd-status talosctl -n "$nodes" etcd status
}

read_argocd() {
  local i
  mkdir "$work/routes"
  for i in "${!argocd_routes[@]}"; do
    argocd_route "$i" &
  done
  wait
  for i in "${!argocd_routes[@]}"; do
    cat "$work/routes/$i.json"
  done > "$work/routes.json"
}

# argocd_route INDEX asks one route as a caller without a session, with a GET that sends no credential, cookie or body and
# follows no redirect, and keeps its status, its size and one boolean of the two answers Argo CD gives without a session:
# userinfo's loggedIn, and settings' userLoginsDisabled, which reads true once no account can sign in. -q reads no ~/.curlrc
# that could add a credential. -k accepts the certificate Argo CD signs for itself, since the request carries nothing
# to steal and no text of the answer leaves the pod.
argocd_route() {
  local path=${argocd_routes[$1]} out=$work/routes/$1 status ended=0
  status=$(curl -q -s -k --proto '=https' --connect-timeout 1 --max-time 5 --max-filesize 65536 -o "$out.body" \
    -w '%{http_code}' "$ARGOCD_URL$path") || ended=$?
  [ -f "$out.body" ] || : > "$out.body"
  jq -c -n --arg path "$path" --arg code "${status:-0}" --argjson ended "$ended" \
    --argjson bytes "$(wc -c < "$out.body")" --rawfile body "$out.body" '
    ($code | tonumber) as $status |
    def kept_boolean($name):
      if $status != 200 then null
      else try ($body | fromjson | .[$name] | if type == "boolean" then . else null end) catch null end;
    if $ended != 0 then {path: $path, status: 0, bytes: 0, error: "curl exit \($ended)"}
    else {path: $path, status: $status, bytes: $bytes}
      + if $path == "/api/v1/session/userinfo" then {loggedIn: kept_boolean("loggedIn")}
        elif $path == "/api/v1/settings" then {userLoginsDisabled: kept_boolean("userLoginsDisabled")}
        else {} end
    end' > "$out.json"
}

# openbao_members prints one entry per OpenBao member: its seal state, whether it is active and the known value's hash, or
# each read that failed.
openbao_members() {
  local member name dir=$work/openbao
  for member in $OPENBAO_MEMBERS; do
    name=${member%%=*}
    jq -c -n --arg name "$name" \
      --rawfile seal "$dir/$name.seal-status.out" --rawfile seal_err "$dir/$name.seal-status.err" \
      --argjson seal_status "$(cat "$dir/$name.seal-status.status")" \
      --rawfile leader "$dir/$name.leader.out" --rawfile leader_err "$dir/$name.leader.err" \
      --argjson leader_status "$(cat "$dir/$name.leader.status")" \
      --slurpfile known "$dir/$name.known-value.json" '
      def failed($read; $status; $stderr): {read: $read, exitStatus: $status, stderr: $stderr[-512:]};
      def unread: {name: $name, initialized: null, sealed: null, active: null};
      ((try ($seal | fromjson) catch null) | if type == "object" then . else {} end) as $s
      | ((try ($leader | fromjson) catch null) | if type == "object" then . else {} end) as $l
      | (if $seal_status != 0 then unread + {error: failed("sys/seal-status"; $seal_status; $seal_err)}
        elif ($s.sealed | type) != "boolean" then unread + {error: failed("sys/seal-status"; 0; "the answer names no seal state")}
        else {name: $name, initialized: $s.initialized, sealed: $s.sealed}
          + if $leader_status != 0 then {active: null, error: failed("sys/leader"; $leader_status; $leader_err)}
            elif ($l.is_self | type) != "boolean" then {active: null, error: failed("sys/leader"; 0; "the answer names no is_self")}
            else {active: $l.is_self} end
        end) + {knownValue: $known[0]}'
  done
}

# read_mesh calls the mesh probe's target from inside the mesh, where the report runs, and reads what the outside
# probe last wrote of its own calls.
read_mesh() {
  read_beside mesh-inside curl -sS --proto '=http' --max-time 5 "$MESH_PROBE_URL"
  read_beside mesh-outside kubectl get configmap "${MESH_PROBE_CONFIGMAP#*/}" -n "${MESH_PROBE_CONFIGMAP%%/*}" -o json
}

# read_beside NAME COMMAND... keeps the read's output, stderr and exit status, so a failed read is reported beside the
# others in a full report.
read_beside() {
  local name=$1 status=0
  shift
  limited "$limit" "$@" > "$work/$name.out" 2> "$work/$name.err" || status=$?
  printf '%s' "$status" > "$work/$name.status"
}

# read_system_volumes reads every node's volume statuses through the Talos API and slurps talosctl's stream of objects
# into one array.
read_system_volumes() {
  local nodes
  nodes=$(jq -r '[.items[].status.addresses[]? | select(.type == "InternalIP") | .address] | join(",")' "$work/nodes.json") || nodes=
  read_beside system-volumes talosctl -n "$nodes" get volumestatus -o json
  jq -s . "$work/system-volumes.out" > "$work/system-volumes.json" 2> /dev/null || true
}

# read_subscription_resources reads each kind on its own, all of them within one time limit, and keeps a kind only when
# its read exits 0 with a list, so a read that fails or is cut short leaves its kind out of the report.
read_subscription_resources() {
  local kind
  mkdir "$work/kinds"
  # shellcheck disable=SC2016 # the inner script expands its own arguments
  limited "$limit" bash -c 'dir=$1; shift; for kind; do
      kubectl get "$kind" -A -l mitstack.dev/subscription -o json > "$dir/$kind.read" && mv "$dir/$kind.read" "$dir/$kind.json"
    done' _ "$work/kinds" "${subscription_kinds[@]}" || true
  : > "$work/subscription-resources.json"
  for kind in "${subscription_kinds[@]}"; do
    [ -f "$work/kinds/$kind.json" ] || continue
    if jq -c --arg kind "$kind" '{kind: $kind, objects: [.items[] | {
        namespace: (.metadata.namespace // null), kind: $kind, name: .metadata.name,
        subscription: .metadata.labels["mitstack.dev/subscription"]
      }]}' "$work/kinds/$kind.json" > "$work/kind.read" 2>/dev/null; then
      cat "$work/kind.read" >> "$work/subscription-resources.json"
    fi
  done
}

# scrubbed FILE prints FILE with no NUL and no line that holds the report token, or the runner token inside the sweep's
# subshell, which alone reads it, or looks like a bearer token or a JWT.
scrubbed() {
  tr -d '\000' < "$1" \
    | { grep -avF -- "$token" || true; } \
    | { grep -avF -- "${github_token:-$token}" || true; } \
    | { grep -avE '[Bb]earer|eyJ[A-Za-z0-9_-]+\.' || true; }
}

# report_failure NAME STATUS posts a report whose error names the read, how it ended and the last 1 KiB of its
# stderr, keeping no NUL and no line that holds the report token or looks like a bearer token or a JWT.
report_failure() {
  local name=$1 status=$2
  scrubbed "$work/read.err" | tail -c 1024 > "$work/read.tail"
  cat "$work/read.tail" >&2
  rm -f "$work/proof"
  jq -n \
    --arg subscription "$SUBSCRIPTION_ID" \
    --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --arg read "$name" \
    --argjson status "$status" \
    --rawfile stderr "$work/read.tail" '{
      subscriptionId: $subscription,
      reportedAt: $at,
      error: ({read: $read, stderr: $stderr} + if $status == 124 then {timedOut: true} else {exitStatus: $status} end)
    }' > "$work/body.json"
  post
  fail "$name ended with status $status, and the report names it"
}

# body prints the report on one line and measures it as posted once name_lists swaps each list for its digest; a member
# line is NODE ID HOSTNAME PEER-URLS CLIENT-URLS LEARNER, and a status line's cells, split at talosctl's padding of three
# spaces, are NODE MEMBER DB-SIZE IN-USE LEADER RAFT-INDEX RAFT-TERM RAFT-APPLIED-INDEX LEARNER PROTOCOL STORAGE ERRORS.
body() {
  limited "$limit" jq -c -n \
    --arg subscription "$SUBSCRIPTION_ID" \
    --argjson lists_apart "$lists_apart" \
    --arg component_prefix "${ARGOCD_COMPONENT_PREFIX:-}" \
    --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --slurpfile nodes "$work/nodes.json" \
    --slurpfile kubelets "$work/kubelets.json" \
    --slurpfile applications "$work/applications.json" \
    --slurpfile jwks "$work/jwks.json" \
    --rawfile members "$work/members.txt" \
    --rawfile etcd_status "$work/etcd-status.out" \
    --rawfile etcd_status_err "$work/etcd-status.err" \
    --argjson etcd_status_status "$(cat "$work/etcd-status.status")" \
    --rawfile pods "$work/pods.out" \
    --rawfile pods_err "$work/pods.err" \
    --argjson pods_status "$(cat "$work/pods.status")" \
    --rawfile workloads "$work/workloads.out" \
    --rawfile workloads_err "$work/workloads.err" \
    --argjson workloads_status "$(cat "$work/workloads.status")" \
    --slurpfile routes "$work/routes.json" \
    --rawfile ingresses "$work/ingresses.out" \
    --rawfile ingresses_err "$work/ingresses.err" \
    --argjson ingresses_status "$(cat "$work/ingresses.status")" \
    --rawfile default_deny "$work/default-deny.out" \
    --rawfile default_deny_err "$work/default-deny.err" \
    --argjson default_deny_status "$(cat "$work/default-deny.status")" \
    --slurpfile openbao "$work/openbao.json" \
    --arg service_probe_namespace "${SERVICE_PROBE_NAMESPACE:-}" \
    --rawfile service_probe "$work/service-probe.out" \
    --rawfile service_probe_err "$work/service-probe.err" \
    --argjson service_probe_status "$(cat "$work/service-probe.status")" \
    --rawfile cnpg "$work/cloudnative-pg.out" \
    --rawfile cnpg_err "$work/cloudnative-pg.err" \
    --argjson cnpg_status "$(cat "$work/cloudnative-pg.status")" \
    --arg cnpg_namespace "$cnpg_namespace" \
    --slurpfile instance_status "$work/instance-status.json" \
    --argjson instance_status_status "$(cat "$work/instance-status.status")" \
    --slurpfile traefik_answers "$work/traefik-answers.json" \
    --argjson traefik_answers_status "$(cat "$work/traefik-answers.status")" \
    --slurpfile mesh_logs "$work/mesh-logs.json" \
    --argjson mesh_logs_status "$(cat "$work/mesh-logs.status")" \
    --arg ztunnel_daemonset "$ztunnel_daemonset" \
    --arg restart_watched "$restart_watched_daemonsets" \
    --rawfile object_stores "$work/object-stores.out" \
    --rawfile object_stores_err "$work/object-stores.err" \
    --argjson object_stores_status "$(cat "$work/object-stores.status")" \
    --rawfile storage "$work/storage-and-services.out" \
    --rawfile storage_err "$work/storage-and-services.err" \
    --argjson storage_status "$(cat "$work/storage-and-services.status")" \
    --rawfile volumes "$work/system-volumes.json" \
    --rawfile volumes_err "$work/system-volumes.err" \
    --argjson volumes_status "$(cat "$work/system-volumes.status")" \
    --arg made_at "$made_at" \
    --slurpfile kinds "$work/subscription-resources.json" \
    --rawfile mesh_inside "$work/mesh-inside.out" \
    --rawfile mesh_inside_err "$work/mesh-inside.err" \
    --argjson mesh_inside_status "$(cat "$work/mesh-inside.status")" \
    --rawfile mesh_outside "$work/mesh-outside.out" \
    --rawfile mesh_outside_err "$work/mesh-outside.err" \
    --argjson mesh_outside_status "$(cat "$work/mesh-outside.status")" \
    --arg mesh_answer "$MESH_PROBE_ANSWER" \
    --arg mesh_identity "$MESH_PROBE_IDENTITY" \
    --arg mesh_configmap "$MESH_PROBE_CONFIGMAP" \
    --argjson mesh_max_age "$mesh_probe_max_age" \
    --arg gateways "$GATEWAYS" \
    --arg egress_url "$EGRESS_URL" \
    --rawfile egress_err "$work/egress.err" \
    --argjson egress_status "$(cat "$work/egress.status")" \
    --rawfile sealed "$work/sealed-secrets.out" \
    --rawfile sealed_err "$work/sealed-secrets.err" \
    --argjson sealed_status "$(cat "$work/sealed-secrets.status")" \
    --rawfile projects "$work/app-projects.out" \
    --rawfile projects_err "$work/app-projects.err" \
    --argjson projects_status "$(cat "$work/app-projects.status")" \
    --slurpfile admission "$work/admission.json" \
    --rawfile fixtures_err "$work/admission-fixtures.err" \
    --argjson fixtures_status "$(cat "$work/admission-fixtures.status")" \
    --rawfile scans "$work/security-scans.out" \
    --rawfile scans_err "$work/security-scans.err" \
    --argjson scans_status "$(cat "$work/security-scans.status")" \
    --arg scans_configmap "$scans_configmap" \
    --rawfile scan_job "$work/security-scan-cronjob.out" \
    --rawfile scan_job_err "$work/security-scan-cronjob.err" \
    --argjson scan_job_status "$(cat "$work/security-scan-cronjob.status")" \
    --arg scan_cronjob "$scan_cronjob" \
    --argjson scan_events_kept "$scan_events_kept" \
    --rawfile scan_events "$work/security-scan-events.out" \
    --rawfile scan_events_err "$work/security-scan-events.err" \
    --argjson scan_events_status "$(cat "$work/security-scan-events.status")" \
    --slurpfile runners "$work/runners.json" \
    --arg runners_namespace "${RUNNERS_NAMESPACE:-}" \
    --rawfile sealing_certificate "$work/sealing-certificate.out" \
    --rawfile sealing_certificate_err "$work/sealing-certificate.err" \
    --argjson sealing_certificate_status "$(cat "$work/sealing-certificate.status")" \
    --arg sealing_certificate_asked "${READ_SEALING_CERTIFICATE:-}" \
    --rawfile autoscaler_status "$work/autoscaler-status.out" \
    --argjson autoscaler_status_code "$(cat "$work/autoscaler-status.status")" \
    --rawfile copy_subjects "$work/copy-subjects.out" \
    --argjson copy_subjects_code "$(cat "$work/copy-subjects.status")" \
    --from-file /dev/stdin <<'JQ'
    # posted_bytes is the size of the body as posted, where on a platform with the lists route name_lists replaces each
    # Application's list with its digest, which takes as many bytes as this placeholder.
    def posted_bytes: if ($lists_apart | not) or (.argocd.applications | type) != "array" then . else
        .argocd.applications |= map(if .resources == null then . else del(.resources) | .resourcesDigest = ("sha256:" + "0" * 64) end) end
      | tojson | utf8bytelength;
    # applied_within_limit leaves out one Application's list at a time, whole, until the body fits: first each
    # component's, then any other, each the largest first, so an app's own Application keeps its list longest.
    def applied_within_limit: . as $body
      | [.argocd.applications | to_entries[] | select(.value.resources != null)
          | {at: .key, component: ($component_prefix != "" and ((.value.name // "") | startswith($component_prefix))),
             bytes: (.value.resources | tojson | utf8bytelength)}]
      | sort_by([(.component | not), -.bytes])
      | reduce .[] as $list ($body;
          if posted_bytes < 256 * 1024 then . else del(.argocd.applications[$list.at].resources) end);
    def talos_version: (.status.nodeInfo.osImage // "") | (try capture("^Talos \\((?<v>[^)]+)\\)").v catch null);
    def ready: [.status.conditions[]? | select(.type == "Ready") | .status == "True"] | any;
    # Each message the report carries from a controller is cut to 256 characters, so its size has a bound.
    def at_most_256: if type == "string" then .[0:256] else . end;
    # condition is the Cluster's condition of one type as CloudNativePG wrote it, or null while the Cluster holds none.
    def condition($type): [.status.conditions[]? | select(.type == $type)
      | {status, reason: (.reason // null), message: (.message // null | at_most_256)}] | .[0];
    # instance_status is what the instance manager of each of the Cluster's instance pods answered, by pod name, or null
    # when the pods could not be read or an instance's answer could not be kept.
    def instance_status: .metadata as $cluster
      | if $instance_status_status != 0 then null
        else [$instance_status[] | select(.namespace == $cluster.namespace and .cluster == $cluster.name)
          | del(.namespace, .cluster)] | sort_by(.name) end;
    def cloudnative_pg: {
      namespace: .metadata.namespace, kind: .kind, name: .metadata.name,
      subscription: (.metadata.labels["mitstack.dev/subscription"] // null)
    } + if .kind == "Cluster" then
      {phase: .status.phase, instances: .status.instances, readyInstances: .status.readyInstances,
        currentPrimary: (.status.currentPrimary // null),
        continuousArchiving: condition("ContinuousArchiving"), lastBackup: condition("LastBackupSucceeded"),
        instanceStatus: instance_status}
    else
      {applied: .status.applied, message: (.status.message // null | at_most_256)}
    end;
    def cloudnative_pg_plugins: [.items[] | select(.kind == "Service" and .metadata.namespace == $cnpg_namespace)
      | .metadata.labels["cnpg.io/pluginName"] // empty] | unique;
    # CloudNativePG sets no backup time on a Cluster that backs up through a plugin, so the times come from the
    # ObjectStore, one window per server that writes to it.
    def object_store: {
      namespace: .metadata.namespace, kind: .kind, name: .metadata.name,
      subscription: (.metadata.labels["mitstack.dev/subscription"] // null),
      recoveryWindows: (.status.serverRecoveryWindow // {} | map_values({
        firstRecoverabilityPoint: (.firstRecoverabilityPoint // null),
        lastSuccessfulBackupTime: (.lastSuccessfulBackupTime // null),
        lastFailedBackupTime: (.lastFailedBackupTime // null)
      }))
    };
    # A message is cut to 256 bytes, never inside a character.
    def at_most_256_bytes: if type == "string" and utf8bytelength > 256 then .[0:256] | until(utf8bytelength <= 256; .[0:-1]) else . end;
    def scheduled_failure: [.status.conditions[]? | select(.type == "Failed" and .status == "True")
      | {at: (.lastTransitionTime // null), reason: (.reason // null), message: (.message // null | at_most_256_bytes)}] | .[0];
    def scheduled_owner: .metadata.namespace as $ns | [.metadata.ownerReferences[]? | select(.kind == "CronJob") | "\($ns)/\(.name)"] | .[0];
    def scheduled_jobs:
      [.items[] | select(.kind == "CronJob" and .metadata.labels["mitstack.dev/subscription"] != null)] as $crons
      | [.items[] | select(.kind == "Job") | {owner: scheduled_owner, name: .metadata.name, failure: scheduled_failure}] as $jobs
      | {cut: (($crons | length) > 100), found: ($crons | length),
        cronJobs: [$crons | sort_by([.metadata.namespace, .metadata.name]) | .[0:100][] | "\(.metadata.namespace)/\(.metadata.name)" as $key
          | (.status.lastSuccessfulTime // null) as $ok
          | ([$jobs[] | select(.owner == $key and .failure != null and ($ok == null or .failure.at > $ok))] | sort_by([.failure.at, .name]) | last) as $f
          | {namespace: .metadata.namespace, name: .metadata.name, subscription: .metadata.labels["mitstack.dev/subscription"],
            schedule: (.spec.schedule // null), suspended: (.spec.suspend // false),
            lastScheduleTime: (.status.lastScheduleTime // null), lastSuccessfulTime: $ok}
            + if $f == null then {} else {failedSinceSuccess: {job: $f.name, at: $f.failure.at, reason: $f.failure.reason, message: $f.failure.message}} end]};
    # zone_label_managers are the field managers whose entry in managedFields holds the zone label.
    def zone_label_managers: [.metadata.managedFields[]?
      | select(.fieldsV1["f:metadata"]["f:labels"]["f:topology.kubernetes.io/zone"] != null)
      | {manager, operation, time}];
    def storage: {
      claims: [.items[] | select(.kind == "PersistentVolumeClaim") | {
        namespace: .metadata.namespace, name: .metadata.name,
        storageClass: (.spec.storageClassName // null), phase: (.status.phase // null),
        requestedSize: (.spec.resources.requests.storage // null), capacity: (.status.capacity.storage // null)
      }],
      defaultStorageClasses: [.items[] | select(.kind == "StorageClass")
        | select(.metadata.annotations["storageclass.kubernetes.io/is-default-class"] == "true") | .metadata.name]
    };
    # A container carries its state with the reason Kubernetes gives, and the message only while it waits, since a
    # terminated container's message is whatever the app wrote; failed_message adds it for a kit Job's own pod.
    def container: (.state // {}) as $s | {name: .name}
      + if $s.waiting then
          {state: "waiting", reason: ($s.waiting.reason // null), message: ($s.waiting.message // null | at_most_256)}
        elif $s.terminated then {state: "terminated", reason: ($s.terminated.reason // null)}
        elif $s.running then {state: "running"}
        else {state: null} end;
    # A kit Job's script writes only its own refusal, which FallbackToLogsOnError makes a failed container's message.
    # last_256_bytes keeps a message's end, where a script says why it failed, and never cuts inside a character.
    def last_256_bytes: if type == "string" and utf8bytelength > 256 then .[-256:] | until(utf8bytelength <= 256; .[1:]) else . end;
    def failed_message: .state.terminated as $t
      | if $t != null and ($t.exitCode // 0) != 0 then {message: ($t.message // null | last_256_bytes)} else {} end;
    # A runner pod's container whose current run, or else its previous one, exited non-zero carries that exit. Its message
    # rides along only for a container the kit wrote, an init container, since the job writes the runner container's.
    def failed_exit: [.state.terminated // .lastState.terminated | select(. != null and (.exitCode // 0) != 0)] | .[0];
    def job_container_failure: failed_exit as $t
      | if $t == null then {} else {lastFailure: {exitCode: $t.exitCode, reason: ($t.reason // null), finishedAt: ($t.finishedAt // null)}} end;
    def kit_container_failure: failed_exit as $t | job_container_failure
      | if $t == null then . else .lastFailure.message = ($t.message // null | last_256_bytes) end;
    # An app may run ARC in its own namespace, so only the kit's runners namespace holds the kit's runner pods.
    def runs_a_job: .metadata.namespace == $runners_namespace
      and any(.metadata.ownerReferences[]?; .controller == true and .kind == "EphemeralRunner");
    def qualified_name: "\(.metadata.namespace)/\(.metadata.name)";
    def restarts: {restartCount: (.restartCount // null), startedAt: (.state.running.startedAt // .state.terminated.startedAt // null)};
    # restarts_watched is whether the pod's controller is a DaemonSet whose containers carry their restarts.
    def restarts_watched: .metadata.namespace as $ns
      | [.metadata.ownerReferences[]? | select(.controller == true and .kind == "DaemonSet") | "\($ns)/\(.name)"][0] as $daemonset
      | $daemonset != null and any($restart_watched | split(" ")[]; . == $daemonset);
    # kit_jobs names each Job the kit labels as its own, and none when the workload read failed.
    def kit_jobs: if $workloads_status != 0 then {} else
      try ([$workloads | fromjson | .items[]
        | select(.kind == "Job" and .metadata.labels["mitstack.dev/rendered-by"] == "talos-cluster-kit")
        | {key: qualified_name, value: true}] | from_entries) catch {} end;
    def job_of: .metadata.namespace as $ns | [.metadata.ownerReferences[]? | select(.kind == "Job") | "\($ns)/\(.name)"] | .[0];
    # newest_failed($jobs) names the newest failed pod of each of $jobs, the greater name on a tie.
    def newest_failed($jobs): [.items[] | select(.status.phase == "Failed")
      | {job: job_of, at: .metadata.creationTimestamp, name: .metadata.name, key: qualified_name} | select(.job != null and $jobs[.job])]
      | group_by(.job) | map(sort_by([.at, .name]) | last | {key, value: true}) | from_entries;
    # placement is what a pod asks of a node and the taints it tolerates there, so the operator can tell whether a member
    # it would add could take the pod.
    def placement: {nodeSelector: (.spec.nodeSelector // null),
      nodeSelectorTerms: (.spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms // null),
      tolerations: (.spec.tolerations // null)};
    # The Pending phase cannot stand in for unscheduled, since a pod already placed and pulling its images is Pending too.
    def unscheduled: [.status.conditions[]? | select(.type == "PodScheduled" and .status == "False" and .reason == "Unschedulable")] | .[0];
    # requests is the CPU and memory each container asks, which the operator sums for a waiting pod as the scheduler does.
    def requests: def asks: {resources: {requests: ((.resources.requests // {}) | with_entries(select(.key == "cpu" or .key == "memory")))}};
      {initContainers: [.spec.initContainers[]? | {restartPolicy: (.restartPolicy // null)} + asks], containers: [.spec.containers[]? | asks]};
    def pod($carried): $carried[qualified_name] as $carries | restarts_watched as $restarts | placement as $placement
      | requests as $requests | runs_a_job as $runner | unscheduled as $unscheduled | ready as $ready
      | def entry: container + (if $carries then failed_message else {} end) + if $restarts then restarts else {} end; {
      namespace: .metadata.namespace, name: .metadata.name, node: (.spec.nodeName // null), phase: (.status.phase // null),
      ownerKind: ([.metadata.ownerReferences[]? | select(.controller == true) | .kind] | .[0])}
      + (if any(.metadata.ownerReferences[]?; .controller == true and (.kind == "ReplicaSet" or .kind == "StatefulSet")) then {ready: $ready}
        + (if .metadata.deletionTimestamp then {terminating: true} else {} end) else {} end) + {
      unschedulable: ($unscheduled != null),
      startedAt: (.status.startTime // null),
      meshRedirection: (.metadata.annotations["ambient.istio.io/redirection"] // null),
      containers: [((.status.initContainerStatuses // [])[] | entry + if $runner then kit_container_failure else {} end),
        ((.status.containerStatuses // [])[] | entry + if $runner then job_container_failure else {} end)]
    } | if .unschedulable then . + {placement: $placement, requests: $requests, schedulingMessage: ($unscheduled.message // null | at_most_256)}
      else . end;
    # node_mesh is, for each node, its newest ztunnel, a running one before any other, with the pods its lines hold and
    # each running pod off the host network they do not, null where its lines were not read, beside each mesh run's
    # lines or failed read.
    def node_mesh: if $pods_status != 0 or $mesh_logs_status != 0 then null else
      ($ztunnel_daemonset | split("/")) as [$namespace, $name]
      | try (($pods | fromjson | .items) as $items
      | [$nodes[0].items[].metadata.name as $node
        | [$items[] | select(.spec.nodeName == $node)] as $on
        | [$mesh_logs[] | select(.node == $node)] as $runs
        | ([$on[] | select(.metadata.namespace == $namespace
            and any(.metadata.ownerReferences[]?; .controller == true and .kind == "DaemonSet" and .name == $name))]
          | sort_by([.status.phase == "Running", .status.startTime // ""]) | last) as $ztunnel
        | ([$runs[] | select(.pod == $ztunnel.metadata.name and .holds != null) | .holds][0]) as $holds
        | {node: $node,
          ztunnel: (if $ztunnel == null then null
            elif $holds == null then {pod: $ztunnel.metadata.name, holdsFromRunStart: null, holds: null, notHeld: null}
            else {pod: $ztunnel.metadata.name, holdsFromRunStart: $holds.fromRunStart,
              holds: ([$holds.held[]] | sort_by([.namespace, .name])),
              notHeld: ([$on[] | select(.status.phase == "Running" and .spec.hostNetwork != true and $holds.held[.metadata.uid // ""] == null)
                | {namespace: .metadata.namespace, name: .metadata.name,
                  meshRedirection: (.metadata.annotations["ambient.istio.io/redirection"] // null)}] | sort_by([.namespace, .name]))} end),
          logs: ($runs | sort_by([.pod, .container, .run == "current"]) | map(del(.node, .holds)))}])
      catch null end;
    # newest_within($bytes) keeps the newest lines whose JSON, each with its comma, fits in $bytes.
    def newest_within($bytes): . as $lines
      | (reduce range(length - 1; -1; -1) as $i ({left: $bytes, from: length};
          if .from == $i + 1 and ($lines[$i] | tojson | utf8bytelength + 1) <= .left
          then .left -= ($lines[$i] | tojson | utf8bytelength + 1) | .from = $i else . end)) as $kept
      | $lines[$kept.from:];
    # mesh_lines_within_limit shares the room the body leaves below 256 KiB among the runs, a smaller run keeping all its
    # lines and the rest an equal share, each the newest lines its share holds, and counts those left out.
    def mesh_lines_within_limit: . as $body | [.nodeMesh | paths(type == "object" and has("lines")) | ["nodeMesh"] + .] as $runs
      | (reduce $runs[] as $run (.; setpath($run + ["lines"]; [])) | posted_bytes) as $bare
      | [$runs[] as $run | {run: $run, size: (getpath($run).lines | map(tojson | utf8bytelength + 1) | add // 0)}]
      | sort_by(.size) | to_entries
      # A count of left-out lines grows by at most eight digits.
      | reduce .[] as {key: $k, value: $r} ({body: $body, left: (256 * 1024 - 1 - $bare - 8 * ($runs | length))};
          ((.left / (($runs | length) - $k)) | floor | if . < 0 then 0 else . end) as $share
          | (if $r.size < $share then $r.size else $share end) as $given
          | .body |= setpath($r.run; getpath($r.run) | (.lines | newest_within($given)) as $kept
              | .linesLeftOut += ((.lines | length) - ($kept | length)) | .lines = $kept)
          | .left -= $given)
      | .body;
    def etcd_status_rows: [$etcd_status | split("\n") | .[1:][] | sub("\\s+$"; "") | select(test("\\S"))
      | [splits("\\s{2,}")] | {member: .[1], leader: .[4], errors: (.[11] // "")}];
    # etcd is each member with whether its node answered with no error, the leader the answers name, and the status
    # read's failure, so a member whose node is down reads unhealthy beside the read that names it.
    def etcd: etcd_status_rows as $rows | {
      members: [$members | split("\n") | .[1:][] | select(test("\\S")) | [splits("\\s+")] | {
        id: .[1], hostname: .[2], peerURLs: (.[3] | split(",")), learner: (.[5] == "true")
      } | .id as $id | . + {healthy: ([$rows[] | select(.member == $id and .errors == "")] != [])}],
      leader: ([$rows[] | .leader | select(test("^0+$") | not)] | .[0]),
      statusError: (if $etcd_status_status == 0 then null else {exitStatus: $etcd_status_status, stderr: $etcd_status_err[-1024:]} end)
    };
    def services: [.items[] | select(.kind == "Service") | {namespace: .metadata.namespace, name: .metadata.name, type: (.spec.type // null)}];
    def default_deny_policy: {
      namespace: .metadata.namespace, name: .metadata.name,
      podSelector: (.spec.podSelector // {}), policyTypes: (.spec.policyTypes // []),
      ingressRules: (.spec.ingress // [] | length), egressRules: (.spec.egress // [] | length),
      managedBy: (.metadata.labels["app.kubernetes.io/managed-by"] // null)
    };
    def system_volume: {
      node: .node, name: .metadata.id, phase: .spec.phase,
      encryptionProvider: (.spec.encryptionProvider // "none"),
      encryptionKeys: (.spec.configuredEncryptionKeys // []),
      lockedToState: (.spec.encryptionLockedToState // false)
    };
    # beside(status; stderr; refusal; read) is a read_beside read's result, or how it failed.
    def beside($status; $stderr; $refusal; read):
      if $status != 0 then {exitStatus: $status, stderr: $stderr[-1024:]}
      else try read catch {exitStatus: 0, stderr: $refusal}
      end;
    # A refresh or an issue that happened again shows in its time, and a controller that answered a sealed file in its
    # Synced condition. No data leaves the cluster.
    def service_probe: (.items | group_by(.kind) | map({key: .[0].kind, value: .}) | from_entries) as $of | {
      externalSecrets: [$of.ExternalSecret[]? | {name: .metadata.name, refreshedAt: .status.refreshTime, ready: ready}],
      certificates: [$of.Certificate[]? | {name: .metadata.name, issuedAt: .status.notBefore, renewalAt: .status.renewalTime,
        revision: .status.revision, ready: ready}],
      sealedSecrets: [$of.SealedSecret[]? | (.status.conditions // [] | map(select(.type == "Synced"))[0]) as $synced
        | {name: .metadata.name, createdAt: .metadata.creationTimestamp, generation: .metadata.generation,
          observedGeneration: .status.observedGeneration}
          + if $synced.status == "True" then {synced: true, syncedAt: $synced.lastUpdateTime} else {synced: false, syncedAt: null} end]};
    # Of an Ingress's status only each address leaves the cluster, and its class is cut and its hosts are not, since
    # Kubernetes bounds a host's length and no annotation's.
    def ingress: {
      namespace: .metadata.namespace, name: .metadata.name,
      class: (.spec.ingressClassName // .metadata.annotations["kubernetes.io/ingress.class"] // null | at_most_256),
      hosts: ([.spec.rules[]?.host // empty] | unique),
      status: {loadBalancer: {ingress: [.status.loadBalancer.ingress[]? | {ip, hostname} | with_entries(select(.value != null))]}}
    };
    def ingresses(read): beside($ingresses_status; $ingresses_err; "kubectl exited 0, and its output is not the Ingresses this report reads";
      $ingresses | fromjson | read);
    def named_digest: (capture("@(?<d>sha256:[0-9a-f]{64})$").d // null);
    def containers: (.containers // []) + (.initContainers // []);
    # pod_images names each container's image with its own digest, or else the one the pod's status reports it runs by.
    def pod_images: ([(.status.containerStatuses // []) + (.status.initContainerStatuses // []) | .[]
        | {key: .name, value: ((.imageID // "") | named_digest)}] | from_entries) as $ran
      | .spec | containers | .[] | {image, digest: ((.image | named_digest) // $ran[.name])};
    def template_images: (if .kind == "CronJob" then .spec.jobTemplate.spec.template else .spec.template end).spec
      | containers | .[] | {image, digest: (.image | named_digest)};
    # images lists each reference once, and a template's reference with no digest only when no pod resolves it.
    def images($refs): ([$refs[] | select(.digest != null) | .image] | unique) as $resolved
      | [$refs[] | select(.digest != null or (.image as $i | any($resolved[]; . == $i) | not))] | unique;
    def image_list:
      beside($pods_status; $pods_err; "kubectl exited 0, and its output is not the pods this report reads";
        $pods | fromjson | [.items[] | pod_images]) as $ran
      | beside($workloads_status; $workloads_err; "kubectl exited 0, and its output is not the workloads this report reads";
        $workloads | fromjson | [.items[] | template_images]) as $templated
      | if ($ran | type) != "array" then $ran + {read: "pods"}
        elif ($templated | type) != "array" then $templated + {read: "workloads"}
        else images($ran + $templated) end;
    # Only identity, sync and health leave the cluster, so no Secret's contents do. Health is left out when Argo CD
    # keeps it off the Application, so a reader never takes an unread health for none. The kit's Argo CD reads a CronJob as
    # Healthy after a failed run and says so in its message alone, so a Healthy CronJob's message leaves too.
    def applied($health_inline):
      {group: (.group // ""), kind: .kind, namespace: (.namespace // null), name: .name, sync: (.status // "Unknown")}
      + if $health_inline | not then {}
        elif .health.status == null or (.health.status == "Healthy" and (.kind != "CronJob" or (.health.message // "") == ""))
        then {health: (.health.status // null)}
        else {health: .health.status, message: (.health.message // null | at_most_256)} end;
    # The phase of Argo CD's last sync of an Application, with its message unless it succeeded, or null before its first.
    def last_sync: if . == null then null
      else {phase, message: (if .phase == "Succeeded" then null else .message // null | at_most_256 end)} end;
    # A kind is listed whole or not at all, and 1000 objects keep the body inside the platform's 256 KiB.
    def subscription_resources:
      reduce $kinds[] as $read ({objects: [], kinds: []};
        if (.objects | length) + ($read.objects | length) <= 1000 then
          .objects += $read.objects | .kinds += [$read.kind]
        else . end);
    def failed($reason): {passed: false, reason: $reason};
    def call_from_inside:
      if $mesh_inside_status != 0 then
        failed("the call from inside the mesh ended with curl exit status \($mesh_inside_status): \($mesh_inside_err[-512:])")
      elif $mesh_inside != $mesh_answer then
        failed("the target answered \($mesh_inside[0:256] | tojson) where it serves \($mesh_answer | tojson)")
      else {passed: true} end;
    # outside_probe is what the outside probe last wrote, or an error naming why the report has nothing it can judge.
    def outside_probe:
      if $mesh_outside_status != 0 then
        {error: "reading the ConfigMap \($mesh_configmap) ended with exit status \($mesh_outside_status): \($mesh_outside_err[-512:])"}
      else (try ($mesh_outside | fromjson | .data.result | fromjson) catch null) as $probe
        | (try (($at | fromdateiso8601) - ($probe.probedAt | fromdateiso8601)) catch null) as $age
        | if ($probe | type) != "object" then {error: "the ConfigMap \($mesh_configmap) holds no result the outside probe wrote"}
          elif $age == null then {error: "the outside probe's result in \($mesh_configmap) names no time it was made"}
          elif $age > $mesh_max_age then
            {error: "the outside probe last wrote at \($probe.probedAt), over \($mesh_max_age / 60) minutes before this report"}
          elif $age < -60 then {error: "the outside probe's result in \($mesh_configmap) names \($probe.probedAt), after this report"}
          else $probe end
      end;
    # judged turns a stored result whose shape breaks a judgement into a failed result, so the member never goes missing.
    def judged(f): try f catch failed("the outside probe's result in \($mesh_configmap) cannot be judged: \(tostring)");
    def workload_identity($probe):
      ($probe.handshake.certificate // null) as $cert
      | ($probe.probedAt // null) as $probed
      | ($cert.identities // []) as $names
      | if $probe.error then failed($probe.error)
        elif $cert == null then
          failed("no workload certificate came back from port 15008: openssl s_client ended with exit status \($probe.handshake.exitStatus): \($probe.handshake.stderr)")
        elif ($names | index($mesh_identity)) == null then
          failed("the certificate on port 15008 names \($names | if . == [] then "no identity" else join(", ") end), not \($mesh_identity)")
        elif (try (($probed | fromdateiso8601) as $t | $t < ($cert.notBefore | fromdateiso8601) or $t > ($cert.notAfter | fromdateiso8601))
            catch true) then
          failed("the certificate on port 15008 holds from \($cert.notBefore) to \($cert.notAfter), which leaves out \($probed)")
        else {passed: true, identity: $mesh_identity, serial: $cert.serial, notBefore: $cert.notBefore, notAfter: $cert.notAfter} end
      | . + {probedAt: $probed};
    # A plain call passes only when the target took the connection and closed it unanswered, curl's 52 or 56, while
    # ztunnel held the target's certificate on 15008 and the target answered the report, so a target that is down or
    # unreachable never reads as refused.
    def plain_call_from_outside($probe; $identity; $inside):
      ($probe.plainCall // {}) as $call
      | if $probe.error then failed($probe.error)
        elif $call.exitStatus == 0 then failed("the target answered a call that carried no workload identity: \($call.answer | tojson)")
        elif [52, 56] | index($call.exitStatus) | not then
          failed("the plain call never reached the target: curl ended with exit status \($call.exitStatus): \($call.stderr)")
        elif $identity.passed | not then
          failed("the target closed the plain call, and no workload certificate shows the mesh holds it: \($identity.reason)")
        elif $inside.passed | not then
          failed("the target closed the plain call, but it did not answer the report either, so it may be down: \($inside.reason)")
        else {passed: true, curlExitStatus: $call.exitStatus, stderr: $call.stderr} end
      | . + {probedAt: ($probe.probedAt // null)};
    # A call to a port no policy admits passes only when its connection timed out, since Cilium drops it without an answer,
    # and a name lookup that gets no answer ends in curl's 28 too. The same run's admitted calls must reach the target and
    # the target must answer the report, so a target that is down or unreachable never reads as dropped.
    def unadmitted_call_from_outside($probe; $identity; $inside):
      ($probe.unadmittedCall // null) as $call
      | ($probe.plainCall // {}) as $plain
      | if $probe.error then failed($probe.error)
        elif $call == null then failed("the outside probe's result in \($mesh_configmap) holds no call to a port no policy admits")
        elif $call.exitStatus != 28 then
          failed("the call to port \($call.port), which no policy admits, ended with curl exit status \($call.exitStatus) where a policy drop times out with 28: \($call.stderr)")
        elif $call.stderr | test("Connection timed out after") | not then
          failed("the call to port \($call.port) timed out, but curl reported no connection timeout, which is how a call Cilium drops ends: \($call.stderr)")
        elif [0, 52, 56] | index($plain.exitStatus) | not then
          failed("the call to port \($call.port) timed out, but the plain call, which a policy admits, did not reach the target either: curl ended with exit status \($plain.exitStatus): \($plain.stderr)")
        elif $identity.passed | not then
          failed("the call to port \($call.port) timed out, but no workload certificate shows the target up: \($identity.reason)")
        elif $inside.passed | not then
          failed("the call to port \($call.port) timed out, but the target did not answer the report either, so it may be down: \($inside.reason)")
        else {passed: true, port: $call.port, curlExitStatus: $call.exitStatus, stderr: $call.stderr} end
      | . + {probedAt: ($probe.probedAt // null)};
    # A sealed credential's template names the Secret it unseals into, its Argo CD type and its plain project and URL.
    def repository_credential: (.spec.template // {}) as $t | ($t.metadata.labels["argocd.argoproj.io/secret-type"] // null) as $type
      | select($type != null)
      | {name: ($t.metadata.name // .metadata.name), secretType: $type, project: ($t.data.project // ""), url: ($t.data.url // "")};
    # newest_scan_job is the scan CronJob's newest Job with its counts and conditions, or null while it owns none.
    def newest_scan_job:
      beside($workloads_status; $workloads_err; "kubectl exited 0, and its output is not the workloads this report reads";
        [$workloads | fromjson | .items[] | select(.kind == "Job" and any(.metadata.ownerReferences[]?; .kind == "CronJob" and .name == $scan_cronjob))]
        | sort_by(.metadata.creationTimestamp) | last
        | if . == null then null else {name: .metadata.name, createdAt: .metadata.creationTimestamp, startedAt: (.status.startTime // null),
            active: (.status.active // 0), succeeded: (.status.succeeded // 0), failed: (.status.failed // 0),
            conditions: [.status.conditions[]? | {type, status, reason: (.reason // null), message: (.message // null | at_most_256)}]} end);
    # scan_job_events are the newest events of that Job and of its pods, whose names start with the Job's, since a Job that
    # creates no pod says why only in an event.
    def scan_job_events($job):
      beside($scan_events_status; $scan_events_err; "kubectl exited 0, and its output is not the events this report reads";
        [$scan_events | fromjson | .items[] | select($job.name != null and (.involvedObject.name as $n | $n == $job.name or ($n | startswith("\($job.name)-"))))
          | {kind: .involvedObject.kind, name: .involvedObject.name, type, reason, message: (.message // null | at_most_256), count: (.count // null),
            lastSeenAt: (.series.lastObservedTime // .lastTimestamp // .eventTime // .metadata.creationTimestamp)}]
        | sort_by(.lastSeenAt | sub("\\.[0-9]+Z$"; "Z")) | reverse | .[0:$scan_events_kept]);
    # runner is when the scan CronJob last started a scan and when one last succeeded, or why the report could not read it.
    def runner:
      if $scan_job_status != 0 then {exitStatus: $scan_job_status, output: $scan_job_err[-512:]}
      else (try ($scan_job | fromjson | .status // {}) catch null) as $s
        | if ($s | type) != "object" then {exitStatus: 0, output: "kubectl exited 0, and its output is not the scan CronJob"}
          else newest_scan_job as $job | {exitStatus: 0, output: ("the CronJob \($scans_configmap | split("/")[0])/\($scan_cronjob) "
            + (if $s.lastScheduleTime then "last started a scan at \($s.lastScheduleTime)" else "has started no scan yet" end)
            + (if $s.lastSuccessfulTime then ", and one last succeeded at \($s.lastSuccessfulTime)" else ", and none has succeeded yet" end)),
            job: $job, events: scan_job_events($job)}
          end
      end;
    # kept is one summary the scan kept, while it is one JSON object within the 16 KiB the report carries of it.
    def kept($data; $key): $data[$key] as $v
      | if $v == null then null
        elif ($v | utf8bytelength) > 16384 then {unreadable: "the kept \($key) summary is \($v | utf8bytelength) bytes, over the 16384 the report carries"}
        else (try ($v | fromjson) catch null) as $o
          | if ($o | type) == "object" then $o else {unreadable: "the kept \($key) summary is not one JSON object"} end
        end;
    def security_scans:
      if $scans_status != 0 then
        {unreadable: "reading the ConfigMap \($scans_configmap) ended with exit status \($scans_status): \($scans_err[-512:])"}
      else (try ($scans | fromjson | .data // {}) catch null) as $data
        | if ($data | type) != "object" then {unreadable: "kubectl exited 0, and its output is not the ConfigMap \($scans_configmap)"}
          else {runner: runner, lastRun: kept($data; "last-run"), kubeBench: kept($data; "kube-bench"), kubescape: kept($data; "kubescape")}
          end
      end;
    def connection_words($read):
      if $read.connection == "answered" then "the mirror answered HTTP \($read.httpCode)"
      else ({closed: "nothing took the connection to the mirror's port", reset: "the connection was reset or closed before the mirror answered",
          "tls-failure": "the TLS handshake with the mirror failed", "timed-out": "the connection timed out"}[$read.connection]
          // "the outside probe read the connection as \($read.connection)")
        + ": curl ended with exit status \($read.exitStatus): \($read.stderr)"
      end;
    # gateway_readings is the reading of each gateway in the result of the outside probe, with the time it was taken.
    def gateway_readings($probe):
      [$gateways | splits(" +") | select(. != "") | sub("@.*$"; "")] as $addresses
      | try [$addresses[] as $address
          | if $probe.error then {address: $address, passed: false, reason: $probe.error}
            else ([$probe.gateways[]? | select(.address == $address)] | first) as $read
            | if $read == null then
                {address: $address, passed: false,
                  reason: "the outside probe's result in \($mesh_configmap) holds no reading of the gateway at \($address)"}
              elif $read.connection == "served" then {address: $address, passed: true, connection: "served", probedAt: $probe.probedAt}
              else {address: $address, passed: false, connection: $read.connection, probedAt: $probe.probedAt,
                reason: connection_words($read)} end
            end]
        catch (tostring as $e | [$addresses[] | {address: ., passed: false,
          reason: "the outside probe's result in \($mesh_configmap) cannot be judged: \($e)"}]);
    def mesh:
      outside_probe as $probe | call_from_inside as $inside | judged(workload_identity($probe)) as $identity | {
        callFromInside: $inside,
        plainCallFromOutside: judged(plain_call_from_outside($probe; $identity; $inside)),
        unadmittedCallFromOutside: judged(unadmitted_call_from_outside($probe; $identity; $inside)),
        workloadIdentity: $identity
      };
    # api_server_flag($argv; $flag) is the value the last --$flag in $argv sets, "true" for the bare flag, or null.
    def api_server_flag($argv; $flag):
      [$argv[] | select(. == "--\($flag)" or startswith("--\($flag)=")) | if contains("=") then sub("^[^=]*="; "") else "true" end]
      | last;
    # api_servers holds, by node, the two arguments of its kube-apiserver mirror pod's command a reader judges the API
    # server's tokens and kubelet calls by, and is empty when the pods are unread.
    def api_servers:
      if $pods_status != 0 then {} else
        try ($pods | fromjson | [.items[] | select(.metadata.namespace == "kube-system" and .spec.nodeName != null
            and (.metadata.annotations // {} | has("kubernetes.io/config.mirror")))
          | .spec.nodeName as $node | .spec.containers[] | select(.name == "kube-apiserver")
          | [(.command // [])[], (.args // [])[]] as $argv
          | {key: $node, value: {
              serviceAccountExtendTokenExpiration: api_server_flag($argv; "service-account-extend-token-expiration"),
              kubeletCertificateAuthority: (api_server_flag($argv; "kubelet-certificate-authority") != null)}}]
          | from_entries)
        catch {}
      end;
    api_servers as $api_servers | subscription_resources as $listed | {
      subscriptionId: $subscription,
      reportedAt: $at,
      madeAt: $made_at,
      nodes: [$nodes[0].items[] | {
        name: .metadata.name,
        ready: ready,
        talosVersion: talos_version,
        kubeletVersion: .status.nodeInfo.kubeletVersion,
        bootID: (.status.nodeInfo.bootID | if . == "" then null else . end),
        internalIP: ([.status.addresses[]? | select(.type == "InternalIP") | .address] | first),
        addresses: [.status.addresses[]? | {type, address}],
        allocatable: .status.allocatable,
        zone: (.metadata.labels["topology.kubernetes.io/zone"] // null),
        region: (.metadata.labels["topology.kubernetes.io/region"] // null),
        zoneLabelManagers: zone_label_managers,
        taints: [.spec.taints[]? | {key, value: (.value // null), effect}],
        unschedulable: (.spec.unschedulable // false),
        machineConfig: (.metadata.annotations["mitstack.dev/machine-config"] // null),
        serverCreatedAt: (.metadata.annotations["mitstack.dev/server-created"] // null),
        controlPlane: (.metadata.labels // {} | has("node-role.kubernetes.io/control-plane")),
        verifiesKubelets: ((.metadata.annotations["mitstack.dev/verifies-kubelets"] // "") == "true"),
        kubeletServing: (.metadata.name as $name | [$kubelets[] | select(.name == $name) | .kubeletServing] | first // null),
        apiServer: ($api_servers[.metadata.name] // null),
        extensions: [.metadata.labels // {} | keys[] | select(startswith("extensions.talos.dev/")) | ltrimstr("extensions.talos.dev/")]
      }],
      etcd: etcd,
      systemVolumes: beside($volumes_status; $volumes_err;
        "talosctl exited 0, and its output is not the volume statuses this report reads";
        $volumes | fromjson | [.[] | select(.metadata.id == "STATE" or .metadata.id == "EPHEMERAL") | system_volume]
          | if . == [] then error("no STATE or EPHEMERAL") else . end),
      argocd: {
        applications: [$applications[0].items[] | ((.status.resourceHealthSource // "") == "") as $health_inline | {
          name: .metadata.name,
          health: (.status.health.status // "Unknown"),
          sync: (.status.sync.status // "Unknown"),
          revision: .status.sync.revision,
          operation: (.status.operationState // null | last_sync),
          resources: [.status.resources[]? | applied($health_inline)]
        }],
        routes: $routes,
        services: beside($storage_status; $storage_err;
          "kubectl exited 0, and its output is not the claims, storage classes and Services this report reads";
          $storage | fromjson | [services[] | select(.namespace == "argocd") | {name, type}]),
        ingresses: ingresses([.items[] | select(.metadata.namespace == "argocd") | {name: .metadata.name}])
      },
      kubernetes: {argocdPods: beside($pods_status; $pods_err; "kubectl exited 0, and its output is not the pods this report reads";
        $pods | fromjson | [.items[] | select(.metadata.namespace == "argocd")
          | {name: .metadata.name, containers: [.spec.containers[] | {image}]}])},
      cloudNativePG: beside($cnpg_status; $cnpg_err;
        "kubectl exited 0, and its output is not the CloudNativePG objects this report reads";
        $cnpg | fromjson | [.items[] | cloudnative_pg]),
      cloudNativePGPlugins: beside($storage_status; $storage_err;
        "kubectl exited 0, and its output is not the claims, storage classes and Services this report reads";
        $storage | fromjson | cloudnative_pg_plugins),
      cloudNativePGObjectStores: beside($object_stores_status; $object_stores_err;
        "kubectl exited 0, and its output is not the ObjectStores this report reads";
        $object_stores | fromjson | [.items[] | object_store]),
      scheduledJobs: beside($workloads_status; $workloads_err; "kubectl exited 0, and its output is not the workloads this report reads";
        $workloads | fromjson | scheduled_jobs),
      pods: beside($pods_status; $pods_err; "kubectl exited 0, and its output is not the pods this report reads";
        $pods | fromjson | newest_failed(kit_jobs) as $carried | [.items[] | pod($carried)]),
      # ingressAnswers is null when the pods or Ingresses could not be read, or an entry could not be kept.
      ingressAnswers: (if $traefik_answers_status != 0 then null else $traefik_answers end),
      nodeMesh: node_mesh,
      images: image_list,
      openbao: {members: $openbao, leader: ([$openbao[] | select(.active == true) | .name] | .[0])},
      serviceProbe: beside($service_probe_status; $service_probe_err; "kubectl exited 0, and its output is not the service probe's objects";
        $service_probe | fromjson | service_probe),
      storage: beside($storage_status; $storage_err;
        "kubectl exited 0, and its output is not the claims, storage classes and Services this report reads";
        $storage | fromjson | storage),
      services: beside($storage_status; $storage_err;
        "kubectl exited 0, and its output is not the claims, storage classes and Services this report reads";
        $storage | fromjson | services),
      ingresses: ingresses([.items[] | ingress]),
      defaultDenyPolicies: beside($default_deny_status; $default_deny_err;
        "kubectl exited 0, and its output is not the default-deny NetworkPolicies this report reads";
        $default_deny | fromjson | [.items[] | default_deny_policy]),
      subscriptionResources: $listed.objects,
      subscriptionResourceKinds: $listed.kinds,
      repositorySecrets: beside($sealed_status; $sealed_err; "kubectl exited 0, and its output is not Argo CD's SealedSecrets";
        $sealed | fromjson | [.items[] | repository_credential]),
      appProjects: beside($projects_status; $projects_err; "kubectl exited 0, and its output is not Argo CD's AppProjects";
        $projects | fromjson | [.items[] | {name: .metadata.name, sourceRepos: (.spec.sourceRepos // [])}]),
      admission: beside($fixtures_status; $fixtures_err; "kubectl exited 0, and its output is not the admission fixtures"; $admission),
      securityScans: security_scans,
      jwks: $jwks[0],
      mesh: mesh,
      gateways: gateway_readings(outside_probe),
      egress: (if $egress_status == 0 then {passed: true}
        else failed("the TLS connection to \($egress_url) ended with curl exit status \($egress_status): \($egress_err[-512:])") end),
      checks: {contract: "node-report/v1", names: ["routes", "exposure", "credentials", "version", "advisories", "admission",
        "default-deny", "cis-benchmark", "nsa-scan"]}
    } + (if $runners == [] then {} else {runners: $runners[0]} end)
      + (if $sealing_certificate | test("^-----BEGIN CERTIFICATE-----\n[A-Za-z0-9+/=\n]+-----END CERTIFICATE-----\n?$")
          then {sealingCertificate: $sealing_certificate}
        elif $sealing_certificate_asked != "true" then {}
        elif $sealing_certificate_status != 0 then {sealingCertificateUnread:
          "the read of the controller's certificate ended with exit status \($sealing_certificate_status): \($sealing_certificate_err | rtrimstr("\n") | .[-512:])"}
        else {sealingCertificateUnread: "kubectl exited 0, and its answer is not one PEM certificate alone"} end)
      + ($autoscaler_status | rtrimstr("\n") | if $autoscaler_status_code == 0 and length > 0 and utf8bytelength <= 32768
          then {autoscalerStatus: .} else {} end)
      + (if $copy_subjects_code != 0 then {} else try ($copy_subjects | fromjson
          | if type == "object" and all(.[]; type == "string") then {copySubjects: .} else {} end) catch {} end)
    | if $service_probe_namespace == "" then del(.serviceProbe) else . end
    # The mesh's oldest lines go first, before any reading the platform judges.
    | if posted_bytes < 256 * 1024 or (.nodeMesh | type) != "array" then . else mesh_lines_within_limit end
    # A body still past the limit keeps the start and mesh redirection of the watched DaemonSets' pods alone, and every
    # other pod leaves both keys out, so no observer reads a left-out value as null. No observer reads either key of
    # another pod.
    | if posted_bytes < 256 * 1024 or (.pods | type) != "array" then .
      else (try ($pods | fromjson | [.items[] | select(restarts_watched) | {key: qualified_name, value: true}] | from_entries)
          catch {}) as $watched
        | .pods |= map(if $watched["\(.namespace)/\(.name)"] then . else del(.startedAt, .meshRedirection) end) end
    | if $lists_apart or posted_bytes < 256 * 1024 or (.argocd.applications | type) != "array" then . else applied_within_limit end
    # A body past the limit even then leaves curl's message out of each Traefik answer and keeps its exit status, which
    # still names the kind of failure. A reason the report gives itself has a null exit status and stays.
    | if posted_bytes < 256 * 1024 or (.ingressAnswers | type) != "array" then .
      else .ingressAnswers |= map((.nodePort, .podAddress) |= if .error.exitStatus != null then del(.error.message) else . end) end
JQ
}

sign() {
  read_into "kubectl create token" "$work/proof" 5 bash -c "$REPORT_PROOF_SCRIPT" token-request.sh \
    "$work/body.json" "$REPORT_URL" "${POD_NAMESPACE:-mitstack-node}" mitstack-node-report
  [ -s "$work/proof" ] || { echo "the proof script exited 0 and printed no proof" >> "$work/read.err"; report_failure "kubectl create token" 0; }
}

post() {
  local status retry=(--retry 0) window=$((budget - post_seconds - post_pause - (SECONDS - report_started)))
  [ "$window" -lt 1 ] ||
    retry=(--retry "$((window / post_pause + 1))" --retry-all-errors --retry-delay "$post_pause" --retry-max-time "$window")
  printf 'Authorization: Bearer %s\n' "$token" > "$work/headers"
  [ ! -s "$work/proof" ] || printf 'Mitstack-Report-Proof: %s\n' "$(cat "$work/proof")" >> "$work/headers"
  rm -f "$work/post.out"
  status=$(curl -sS --proto '=https' --tlsv1.2 --connect-timeout 5 --max-time "$post_seconds" "${retry[@]}" \
    -X POST -H @"$work/headers" -H 'Content-Type: application/json' \
    --data-binary @"$work/body.json" -o "$work/post.out" -w '%{http_code}' \
    "$REPORT_URL") || status=000
  case $status in
    2[0-9][0-9]) echo "report: the platform took the report" ;;
    *) fail "the platform did not take the report: HTTP $status" ;;
  esac
  report_status=$status
}

# name_lists writes body.json from body.full.json, on a platform with the lists route with each Application's applied
# objects replaced by resourcesDigest, keeping each list in $work/lists under its digest's hex for send_lists and naming
# none past list_max_bytes, and on any other platform as it is.
name_lists() {
  local list bytes digest i=0 names digests=()
  mkdir -p "$work/lists" || return
  jq -r '.argocd | objects | .applications | arrays | .[] | .name // ""' "$work/body.full.json" > "$work/list-names" || return
  if [ "$lists_apart" != true ]; then
    cp "$work/body.full.json" "$work/body.json"
    return
  fi
  jq -c '.argocd | objects | .applications | arrays | .[] | .resources // null' "$work/body.full.json" > "$work/lists.jsonl" || return
  mapfile -t names < "$work/list-names" || return
  while IFS= read -r list; do
    digest=null
    if [ "$list" != null ]; then
      printf '%s' "$list" > "$work/list" || return
      bytes=$(wc -c < "$work/list") || return
      if [ "$bytes" -le "$list_max_bytes" ]; then
        digest=$(sha256sum < "$work/list") || return
        digest=${digest%% *}
        mv "$work/list" "$work/lists/$digest" || return
        digest="\"sha256:$digest\""
      else
        echo "report: the applied objects of ${names[i]} take $bytes bytes, past the $list_max_bytes the platform takes in one list, so the report names none"
      fi
    fi
    digests+=("$digest")
    i=$((i + 1))
  done < "$work/lists.jsonl"
  printf '%s\n' "${digests[@]}" | jq -s . > "$work/digests.json" || return
  jq -c --slurpfile digests "$work/digests.json" '
    if (.argocd | type) != "object" or (.argocd.applications | type) != "array" then . else
      .argocd.applications |= [to_entries[] | $digests[0][.key] as $digest | .value
        | if .resources == null then . elif $digest == null then del(.resources)
          else del(.resources) | .resourcesDigest = $digest end] end' "$work/body.full.json" > "$work/body.json"
}

# leave_readings leaves the state watcher what only this run can read. A run that cannot has still told the platform
# everything, so it says why and goes on, and the watcher's facts read as unknown once the last readings are too old.
leave_readings() {
  local status=0 reason
  if [ $((budget - (SECONDS - report_started))) -lt $((ttl_seconds + 5)) ]; then
    echo "report: too little of the run's budget is left to leave its readings for the state watcher" >&2
    return 0
  fi
  jq '{data: {readings: ({madeAt, etcd, ingressAnswers, gateways, nodes: [.nodes[] | {name, bootID, kubeletServing}],
      cloudNativePG: [.cloudNativePG | arrays | .[] | select(.kind == "Cluster") | {namespace, kind, name, instanceStatus}]}
      + (if has("runners") then {runners} else {} end) | tojson)}}' \
    "$work/body.full.json" > "$work/readings-patch.json" 2> "$work/readings.err" || status=$?
  if [ "$status" -eq 0 ]; then
    limited "$ttl_seconds" kubectl patch configmap "$readings_configmap" -n "${POD_NAMESPACE:-mitstack-node}" --type merge \
      --patch-file "$work/readings-patch.json" > /dev/null 2> "$work/readings.err" || status=$?
  fi
  case $status in
    0) return 0 ;;
    124 | 137) reason="the call ran out of its $ttl_seconds seconds" ;;
    *) reason=$(scrubbed "$work/readings.err" | tail -c 512) ;;
  esac
  echo "report: could not leave its readings for the state watcher: $reason" >&2
}

# send_lists sends each list the platform's answer to the report wants, once, in posts of at most
# lists_post_max_bytes, and sets lists_unsent when the platform did not store one, so main exits non-zero after the
# TTL step. A platform without the lists route wants none, whatever it answers, and so does a 200 with no listsWanted.
send_lists() {
  local digest file bytes wanted batch=() batch_bytes=0
  lists_unsent=0
  [ "$lists_apart" = true ] && [ "$report_status" != 204 ] || return 0
  if [ "$report_status" != 200 ] || ! wanted=$(jq -r 'if type != "object" then error("no object")
    elif has("listsWanted") | not then empty elif (.listsWanted | type) == "array" then .listsWanted[] else error("no listsWanted") end' "$work/post.out" 2> /dev/null | sort -u); then
    echo "report: the platform's answer to the report does not name the lists it wants as JSON" >&2
    lists_unsent=1
    return 0
  fi
  [ -n "$wanted" ] || return 0
  mapfile -t wanted <<< "$wanted"
  for digest in "${wanted[@]}"; do
    file=$work/lists/${digest#sha256:}
    if ! [[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || [ ! -f "$file" ]; then
      echo "report: the platform wants the list $digest, which this report does not name" >&2
      lists_unsent=1
      continue
    fi
    if ! bytes=$(wc -c < "$file"); then
      echo "report: could not size the list $digest" >&2
      lists_unsent=1
      continue
    fi
    # The post wraps its lists in {"lists":[...]}, 12 bytes, with a comma between two.
    if [ "${#batch[@]}" -gt 0 ] && [ $((12 + batch_bytes + ${#batch[@]} + bytes)) -gt "$lists_post_max_bytes" ]; then
      send_batch "${batch[@]}"
      batch=() batch_bytes=0
    fi
    batch+=("$file")
    batch_bytes=$((batch_bytes + bytes))
  done
  [ "${#batch[@]}" -eq 0 ] || send_batch "${batch[@]}"
  [ "$lists_unsent" -ne 0 ] || echo "report: the platform stored each list it wanted"
}

# send_batch FILE... posts the lists in FILE... under the report token within what the run's budget leaves after the
# TTL step's share, trying three times at most, and logs each list the platform refused or left unanswered.
send_batch() {
  local file first=1 status left attempt answered refusals refusal reason
  if ! (
    printf '{"lists":['
    for file; do
      [ "$first" -eq 1 ] || printf ','
      first=0
      cat "$file" || exit
    done
    printf ']}'
  ) > "$work/lists-post.json"; then
    echo "report: could not write the post of the lists the platform wants" >&2
    lists_unsent=1
    return 0
  fi
  left=$((budget - (SECONDS - report_started) - 2 * (ttl_seconds + 5)))
  attempt=$(((left - 2) / 3))
  [ "$attempt" -le "$post_seconds" ] || attempt=$post_seconds
  if [ "$attempt" -lt 1 ]; then
    echo "report: too little of the run's budget is left to send the lists the platform wants, so the next report sends them" >&2
    lists_unsent=1
    return 0
  fi
  if ! printf 'Authorization: Bearer %s\n' "$token" > "$work/lists-headers" || ! rm -f "$work/lists-answer.json"; then
    echo "report: could not write the headers of the post of the lists the platform wants" >&2
    lists_unsent=1
    return 0
  fi
  status=$(curl -sS --proto '=https' --tlsv1.2 --connect-timeout 5 --max-time "$attempt" \
    --retry 2 --retry-connrefused --retry-delay 1 --retry-max-time "$left" \
    -X POST -H @"$work/lists-headers" -H 'Content-Type: application/json' \
    --data-binary @"$work/lists-post.json" -o "$work/lists-answer.json" -w '%{http_code}' \
    "$LISTS_URL") || status=000
  if [ "$status" != 200 ]; then
    reason=$(head -c 512 "$work/lists-answer.json" 2> /dev/null | tr '\r\n' '  ' | sed 's/ *$//') || reason=
    echo "report: the platform did not take the lists: HTTP $status${reason:+: $reason}" >&2
    lists_unsent=1
    return 0
  fi
  if ! answered=$(jq -r 'if (.stored | type) == "array" and (.refused | type) == "array"
      then (.stored[] | strings), (.refused[] | objects | .digest | strings) else error("no stored or refused") end' \
      "$work/lists-answer.json" 2> /dev/null) ||
    ! refusals=$(jq -r '.refused[] | objects | "\(.digest): \(.reason | tostring | gsub("[\r\n]"; " "))"' "$work/lists-answer.json"); then
    echo "report: the platform's answer to the lists does not name what it stored and refused as JSON arrays" >&2
    lists_unsent=1
    return 0
  fi
  while IFS= read -r refusal; do
    [ -n "$refusal" ] || continue
    echo "report: the platform refused the list $refusal" >&2
    lists_unsent=1
  done <<< "$refusals"
  for file; do
    grep -Fxq "sha256:${file##*/}" <<< "$answered" && continue
    echo "report: the platform's answer to the lists neither stores nor refuses the list sha256:${file##*/}" >&2
    lists_unsent=1
  done
}

main() {
  report_started=$SECONDS
  : "${REPORT_URL:?names the report endpoint of the platform}" "${LISTS_URL:?names the platform endpoint that takes the lists}" "${SUBSCRIPTION_ID:?names the subscription}" "${HOST_IP:?names the node this pod runs on}"
  : "${MESH_PROBE_URL:?names the target of the mesh probe}" "${MESH_PROBE_ANSWER:?names what the target answers}"
  : "${MESH_PROBE_IDENTITY:?names the SPIFFE identity of the target}" "${MESH_PROBE_CONFIGMAP:?names the ConfigMap of the outside probe}"
  : "${OPENBAO_MEMBERS?names each OpenBao member and its URL, or none on a cluster that runs no OpenBao}" "${OPENBAO_CA_FILE:?names the authority that signs the OpenBao certificate}"
  : "${KNOWN_VALUE_ROLE:?names the OpenBao role that reads the known value}" "${KNOWN_VALUE_PATH:?names where OpenBao holds it}"
  : "${ARGOCD_URL:?names the URL of the Argo CD server}" "${EGRESS_URL:?names where the egress reading opens a TLS connection}"
  : "${GATEWAYS?names the address of each gateway}"
  local token_file=${REPORT_TOKEN_FILE:-/var/run/mitstack/token} status=0
  [ -s "$token_file" ] || fail "no report token at $token_file"
  token=$(cat "$token_file")
  made_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  collect
  lists_route
  body > "$work/body.full.json" 2> "$work/read.err" || status=$?
  [ "$status" -ne 0 ] || name_lists 2>> "$work/read.err" || status=$?
  [ "$status" -eq 0 ] || report_failure body "$status"
  sign
  post
  leave_readings
  send_lists
  set_day_long_ttl
  [ "$lists_unsent" -eq 0 ] || exit 1
}

# set_day_long_ttl gives each finished Job of the report's own CronJob without a TTL the one-day TTL its template
# sets, found in the workload read the report already made, so a run an older release left goes a day after it
# finished, as a new run does.
set_day_long_ttl() {
  local namespace=${POD_NAMESPACE:-mitstack-node} names status=0
  [ "$(cat "$work/workloads.status")" = 0 ] ||
    fail "could not read the Jobs of $report_cronjob in $namespace, so none gained the one-day TTL: $(scrubbed "$work/workloads.err" | tail -c 512)"
  names=$(jq -r --arg namespace "$namespace" --arg owner "$report_cronjob" '.items[]
    | select(.kind == "Job" and .metadata.namespace == $namespace
      and any(.metadata.ownerReferences[]?; .kind == "CronJob" and .name == $owner and .controller == true)
      and .spec.ttlSecondsAfterFinished == null
      and any(.status.conditions[]?; (.type == "Complete" or .type == "Failed") and .status == "True"))
    | .metadata.name' "$work/workloads.out") ||
    fail "could not read the Jobs of $report_cronjob in $namespace, so none gained the one-day TTL: the workload read holds no list of them"
  [ -n "$names" ] || return 0
  names=${names//$'\n'/ }
  if [ $((budget - (SECONDS - report_started))) -lt $((2 * (ttl_seconds + 5))) ]; then
    echo "report: too little of the run's budget is left to give $names the one-day TTL, so a later run does"
    return 0
  fi
  # The right to patch arrives in its own manifest, which can land after this script's update, so a run asks first.
  limited "$ttl_seconds" kubectl auth can-i patch jobs.batch --namespace "$namespace" \
    > "$work/ttl-right.out" 2> "$work/ttl-right.err" || status=$?
  local answer cannot_ask="could not ask whether this run may patch the Jobs in $namespace, so none gained the one-day TTL"
  answer=$(cat "$work/ttl-right.out")
  case $status:$answer in
    0:yes) ;;
    124:* | 137:*) fail "$cannot_ask: the call ran out of its $ttl_seconds seconds" ;;
    1:no | "1:no "*)
      echo "report: this run may not yet patch the Jobs in $namespace, so $names gain the one-day TTL on a later run"
      return 0
      ;;
    *)
      [ -s "$work/ttl-right.err" ] || cp "$work/ttl-right.out" "$work/ttl-right.err"
      fail "$cannot_ask: $(scrubbed "$work/ttl-right.err" | tail -c 512)"
      ;;
  esac
  # shellcheck disable=SC2086 # each name is one word
  limited "$ttl_seconds" kubectl patch jobs.batch --namespace "$namespace" --type merge --patch "$day_long_ttl" $names \
    > /dev/null 2> "$work/ttl.err" || status=$?
  case $status in
    0) echo "report: gave $names the one-day TTL" ;;
    124 | 137) fail "could not set the one-day TTL on $names in $namespace: the call ran out of its $ttl_seconds seconds" ;;
    *) fail "could not set the one-day TTL on $names in $namespace: $(scrubbed "$work/ttl.err" | tail -c 512)" ;;
  esac
}

[ $# -eq 0 ] || fail "report.sh takes no argument, not $*"
main
