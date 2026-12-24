#!/usr/bin/env bash
# Renders the component set every Talos cluster starts with into
# components/: Cilium from its chart, the CRD of Cilium's cluster-wide policy
# from Cilium's source, Argo CD, Kyverno and the local path provisioner from
# their charts, and Istio's ambient mesh from its base, istiod, cni and
# ztunnel charts. It renders the hosting set's seven charts too: OpenBao,
# cert-manager, trust-manager, External Secrets, Sealed Secrets, Traefik and
# CloudNativePG's Barman Cloud plugin. It renders Harbor, which a cluster runs
# once its configuration switches it on. It renders the runner services' ARC
# controller from its chart, and the runner variant of each pod policy that
# skips local-path-storage, which skips mitstack-runners beside it.
# It renders the redis-ha chart, which Argo CD's chart ships, twice: for
# Argo CD's Redis over three zones, and for Harbor's.
# It ends each document whose last value is a block scalar with a comment line,
# since Talos trims every document before it decodes it and would otherwise cut
# that value's final line break. It drops an empty labels or annotations map
# from each document's metadata, since the API server stores none. It gives
# each workload's pods but a DaemonSet's a required node affinity refusing a
# burst member of the Cloud pool, so removing an idle burst member moves none.
# Argo CD's and istiod's pods, which tolerate the control-plane taint so a new
# cluster's first worker can be ordered, also prefer a node without that label.
# It narrows the three wildcards of istiod's ClusterRole to names the render
# holds, since no value of the istiod chart narrows them.
# With --check it fails when a committed file differs from a fresh render or
# names an image by anything but a digest.
# Usage: scripts/render-components.sh [--check]
#   HELM names the helm binary, helm on PATH by default; CI pins v3.18.6.
# It exists so the manifests a node applies are reviewable bytes that come
# from one pinned chart or file, each checked against a published sha256.
set -euo pipefail

readonly cilium_version=1.19.9
readonly cilium_chart_sha256=b54b1bae91bd87bcf9f19672e7f23304156697596332e6c64a53b62143b2b251
readonly cilium_chart_url="https://helm.cilium.io/cilium-${cilium_version}.tgz"
readonly cilium_crd_sha256=ae742b7ad66ddb4af752b6ae9787f2d3bc4597e3f29df80417967767f9bf2a79
readonly cilium_crd_url="https://raw.githubusercontent.com/cilium/cilium/v${cilium_version}/pkg/k8s/apis/cilium.io/client/crds/v2/ciliumclusterwidenetworkpolicies.yaml"

readonly argocd_chart_version=10.10.5
readonly argocd_chart_sha256=ba6447eeed42bc41d1f0527721047b236304e97669a7b6286d02be4a1644ba7a
readonly argocd_chart_url="https://github.com/argoproj/argo-helm/releases/download/argo-cd-${argocd_chart_version}/argo-cd-${argocd_chart_version}.tgz"

# Argo CD's single Redis, and the servers and proxies of Argo CD's and Harbor's three, run these images.
readonly redis_repository=public.ecr.aws/docker/library/redis
readonly redis_tag=8.2.13-alpine@sha256:c2f846a0f0768d6b8049518442de3de14b71e07e12a1450fcb2573602ac0dcf3
readonly haproxy_repository=public.ecr.aws/docker/library/haproxy
readonly haproxy_tag=3.4.10-alpine@sha256:eb760ad68bff4bef110822057c299adf13919dcf21bcd4883e16516e8c7f9388

readonly kyverno_chart_version=3.10.0
readonly kyverno_chart_sha256=55961392dc0821eb367323f0e9585c061dd4407ef7ada921bd56ea1642c2a301
readonly kyverno_chart_url="https://kyverno.github.io/kyverno/kyverno-${kyverno_chart_version}.tgz"

# The project publishes no chart repository, so the chart comes from the source archive of the commit its v0.0.37 tag
# names, whose contents GitHub keeps the same for a commit id.
readonly local_path_version=0.0.37
readonly local_path_commit=49b2be8e26d6d34c9afaa21fa33108d2e82f8955
readonly local_path_archive_sha256=2b95efae90cd01de97dd9809739d24b0ad2ccaded6e86e308f71733b690b3de8
readonly local_path_archive_url="https://github.com/rancher/local-path-provisioner/archive/${local_path_commit}.tar.gz"

readonly istio_version=1.32.1
# Istio and ARC publish their charts on GitHub's registry, where each chart's layer digest is the sha256 its pin names.
readonly istio_chart_registry=oci://ghcr.io/istio/release/charts
# Each Istio chart is chart, file and the sha256 Istio publishes for its archive, in the order a node applies them.
readonly istio_charts=(
  "base istio-base 0e0086f92ce212d2ec0268eaefbc79ffab0b794efe2b52fb649f4ec915814ff7"
  "istiod istiod 2ce2c49f69991fb6aa613fb3d1fafe573ef73ee48793d2cba1878c97c3c28ee9"
  "cni istio-cni 299898c14e92ce3c7bd5b43e1a460c8b42416907ce9ede9d5df222a350aa19dc"
  "ztunnel ztunnel cf276b10e39295c686bb48f961dc84273f8d563934d17dde281d317bc6bc8a34"
)

# Each hosting chart is name, version, the sha256 its repository's index.yaml publishes, URL, namespace, and whether
# the render creates that namespace.
readonly hosting_charts=(
  "openbao 0.30.2 53a55a9e53e28656b8d4b1264a549116267391eb2652735a855cd94fec461c9f https://github.com/openbao/openbao-helm/releases/download/openbao-0.30.2/openbao-0.30.2.tgz openbao create"
  "cert-manager v1.21.2 73a56e1728edd6c99f1f31082618c3259d279a76b7ebd3d4bdc5475c2442d34a https://charts.jetstack.io/charts/cert-manager-v1.21.2.tgz cert-manager create"
  "trust-manager v0.25.0 b271163e34fdf5c0894e56e568f3616c0db3a02d7ea5a8f9bcfd42f9f3e111f0 https://charts.jetstack.io/charts/trust-manager-v0.25.0.tgz cert-manager -"
  "external-secrets 2.11.0 8199b42fe80b871c6a86233a80bb14f599fd6e1e6462c1216d836577f845e161 https://github.com/external-secrets/external-secrets/releases/download/helm-chart-2.11.0/external-secrets-2.11.0.tgz external-secrets create"
  "sealed-secrets 2.20.0 6092d219c697f3c9ae3a386ba24bfdd86877c5e2fc8892e2af8a810145b990ef https://github.com/bitnami/sealed-secrets/releases/download/helm-v2.20.0/sealed-secrets-2.20.0.tgz kube-system -"
  "traefik 41.6.1 1e65d46bae0ba0baef460a1d82686b50f156372865a3d7d8a85b51c3855b2ef9 https://traefik.github.io/charts/traefik/traefik-41.6.1.tgz traefik create"
  "plugin-barman-cloud 0.9.0 7fb78e89f25c18737e5649ae3c5e840065052f89757d541eaf310a1706ebd7dd https://github.com/cloudnative-pg/charts/releases/download/plugin-barman-cloud-v0.9.0/plugin-barman-cloud-0.9.0.tgz cnpg-system -"
  "harbor 1.19.4 759872bbabaf05524268096b9d551a480d3f6814d13ed08723036e2673859182 https://helm.goharbor.io/harbor-1.19.4.tgz harbor -"
)

readonly arc_chart_version=0.15.1
readonly arc_chart_sha256=248807b8ff55fd1a5cc7bb5250558092a162637cfb875ba041eddeeaa51cd747
readonly arc_chart=oci://ghcr.io/actions/actions-runner-controller-charts/gha-runner-scale-set-controller
readonly runners_namespace=mitstack-runners
# The pod policies that skip local-path-storage, whose runner variants skip the runners' namespace too.
readonly runner_policies=(mitstack-disallow-host-path mitstack-require-resource-limits mitstack-restrict-image-registries)

root=$(cd "$(dirname "$0")/.." && pwd)
readonly root
# shellcheck source=tools/tools.env
. "$root/tools/tools.env"
# The kube version the charts' capability checks see, the release tools.env pins.
readonly kube_version=${KUBERNETES_VERSION#v}
# shellcheck source=scripts/lib/burst-placement.sh
. "$root/scripts/lib/burst-placement.sh"
# shellcheck source=scripts/lib/digests.sh
. "$root/scripts/lib/digests.sh"
# shellcheck source=scripts/lib/empty-maps.sh
. "$root/scripts/lib/empty-maps.sh"
# shellcheck source=scripts/lib/fetch.sh
. "$root/scripts/lib/fetch.sh"
# shellcheck source=scripts/lib/istiod-role.sh
. "$root/scripts/lib/istiod-role.sh"
helm=${HELM:-helm}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

usage() {
  echo "usage: $0 [--check]" >&2
  exit 2
}

# header <source> prints the two lines that open every rendered file.
header() {
  printf '# Generated by scripts/render-components.sh from %s.\n' "$1"
  printf '# Edit components/render/ or the script and render again, never this file.\n'
}

render_cilium() {
  fetch "$cilium_chart_url" "$cilium_chart_sha256" "$work/cilium.tgz"
  {
    header "the cilium ${cilium_version} chart"
    "$helm" template cilium "$work/cilium.tgz" \
      --namespace kube-system \
      --kube-version "$kube_version" \
      --values "$root/components/render/cilium-values.yaml"
  } > "$work/cilium.yaml"
}

render_cilium_crd() {
  fetch "$cilium_crd_url" "$cilium_crd_sha256" "$work/crd.yaml"
  {
    header "Cilium v${cilium_version}'s CiliumClusterwideNetworkPolicy CRD"
    cat "$work/crd.yaml"
  } > "$work/policy-crd.yaml"
}

# render_argocd prepends the namespace, since the chart creates none.
render_argocd() {
  fetch "$argocd_chart_url" "$argocd_chart_sha256" "$work/argocd.tgz"
  {
    header "the argo-cd ${argocd_chart_version} chart"
    printf -- '---\napiVersion: v1\nkind: Namespace\nmetadata:\n  name: argocd\n'
    "$helm" template argocd "$work/argocd.tgz" \
      --namespace argocd \
      --kube-version "$kube_version" \
      --set "redis.image.repository=$redis_repository,redis.image.tag=$redis_tag" \
      --values "$root/components/render/argocd-values.yaml"
  } > "$work/argocd.yaml"
}

# render_redis <release> renders the three Redis servers of argocd or harbor, by the redis-ha chart in the archive of
# Argo CD's chart, which render_argocd fetches.
render_redis() {
  local chart="argo-cd/charts/redis-ha" version
  tar -xzf "$work/argocd.tgz" -C "$work" "$chart"
  version=$("$helm" show chart "$work/$chart" | awk '$1 == "version:" { print $2 }')
  {
    header "the redis-ha ${version} chart of the argo-cd ${argocd_chart_version} chart"
    "$helm" template "$1" "$work/$chart" \
      --namespace "$1" \
      --kube-version "$kube_version" \
      --skip-tests \
      --values "$root/components/render/redis-ha-values.yaml" \
      --values "$root/components/render/$1-redis-values.yaml" \
      --set "image.repository=$redis_repository,image.tag=$redis_tag" \
      --set "haproxy.image.repository=$haproxy_repository,haproxy.image.tag=$haproxy_tag"
  } > "$work/$1-redis.yaml"
}

# render_kyverno prepends the namespace, since the chart creates none, and
# leaves out the chart's tests, which pull an image by tag alone. Its header
# names the Kyverno release the chart ships, which the kit's own build of the
# background controller must be built from.
render_kyverno() {
  fetch "$kyverno_chart_url" "$kyverno_chart_sha256" "$work/kyverno.tgz"
  local release
  release=$("$helm" show chart "$work/kyverno.tgz" | awk '$1 == "appVersion:" { print $2 }')
  [[ -n $release ]] || { echo "render-components: the kyverno chart names no appVersion" >&2; return 1; }
  {
    header "the kyverno ${kyverno_chart_version} chart of Kyverno ${release}"
    printf -- '---\napiVersion: v1\nkind: Namespace\nmetadata:\n  name: kyverno\n'
    "$helm" template kyverno "$work/kyverno.tgz" \
      --namespace kyverno \
      --kube-version "$kube_version" \
      --skip-tests \
      --values "$root/components/render/kyverno-values.yaml"
  } > "$work/kyverno.yaml"
}

render_local_path() {
  local chart="local-path-provisioner-${local_path_commit}/deploy/chart/local-path-provisioner"
  fetch "$local_path_archive_url" "$local_path_archive_sha256" "$work/local-path-provisioner.tar.gz"
  tar -xzf "$work/local-path-provisioner.tar.gz" -C "$work" "$chart"
  {
    header "the local-path-provisioner ${local_path_version} chart"
    "$helm" template local-path-provisioner "$work/$chart" \
      --namespace local-path-storage \
      --kube-version "$kube_version" \
      --values "$root/components/render/local-path-provisioner-values.yaml"
  } > "$work/local-path-provisioner.yaml"
}

# pull_oci_chart <reference> <version> <sha256> <dest> pulls one pinned chart from a registry; helm's error names its
# reference on failure.
pull_oci_chart() {
  local dir="$work/pull-${1##*/}"
  mkdir "$dir"
  "$helm" pull "$1" --version "$2" --destination "$dir"
  mv "$dir/${1##*/}-$2.tgz" "$4"
  check_pin "$3" "$4"
}

# render_istio_chart <chart> <file> <sha256> renders one Istio chart into istio-system. The base chart comes first and
# creates the namespace at the privileged Pod Security level, since ztunnel and the CNI agent change each pod's network.
render_istio_chart() {
  pull_oci_chart "$istio_chart_registry/$1" "$istio_version" "$3" "$work/$2.tgz"
  {
    header "the istio $1 ${istio_version} chart"
    if [ "$1" = base ]; then
      printf -- '---\napiVersion: v1\nkind: Namespace\nmetadata:\n  name: istio-system\n  labels:\n    pod-security.kubernetes.io/enforce: privileged\n'
    fi
    "$helm" template "$2" "$work/$2.tgz" \
      --namespace istio-system \
      --kube-version "$kube_version" \
      --values "$root/components/render/$2-values.yaml"
  } > "$work/$2.yaml"
}

# render_hosting_chart <name> <version> <sha256> <url> <namespace> <create|-> renders one hosting chart with the CRDs in
# its crds/ folder, which helm template leaves out by default, and without its tests, which Talos would run as
# ordinary pods.
render_hosting_chart() {
  fetch "$4" "$3" "$work/$1.tgz"
  {
    header "the $1 $2 chart"
    if [ "$6" = create ]; then
      printf -- '---\napiVersion: v1\nkind: Namespace\nmetadata:\n  name: %s\n' "$5"
    fi
    "$helm" template "$1" "$work/$1.tgz" \
      --include-crds \
      --namespace "$5" \
      --kube-version "$kube_version" \
      --skip-tests \
      --values "$root/components/render/$1-values.yaml"
  } > "$work/$1.yaml"
}

# render_arc_controller renders ARC's controller with the resource definitions in its crds/ folder into the runners'
# namespace, which components/runners/runners.yaml creates.
render_arc_controller() {
  pull_oci_chart "$arc_chart" "$arc_chart_version" "$arc_chart_sha256" "$work/arc.tgz"
  {
    header "the gha-runner-scale-set-controller ${arc_chart_version} chart"
    "$helm" template arc "$work/arc.tgz" \
      --include-crds \
      --namespace "$runners_namespace" \
      --kube-version "$kube_version" \
      --skip-tests \
      --values "$root/components/render/gha-runner-scale-set-controller-values.yaml"
  } > "$work/gha-runner-scale-set-controller.yaml"
}

# render_runner_policy <policy> writes the policy with the runners' namespace after local-path-storage in each list of
# namespaces it skips, and fails when the policy holds no such list, so the base policy stays the one source.
render_runner_policy() {
  local base="$root/components/admission/policies/$1.yaml" lists
  lists=$(grep -c -E '^ *values: \[.*, local-path-storage\]$' "$base" || true)
  if [ "$lists" -eq 0 ]; then
    echo "render-components: $base skips no local-path-storage, so its runner variant has no list to add $runners_namespace to" >&2
    return 1
  fi
  {
    printf '# Generated by scripts/render-components.sh from components/admission/policies/%s.yaml, skipping %s too.\n' "$1" "$runners_namespace"
    printf '# Edit that policy or the script and render again, never this file.\n'
    sed -E "s/^( *values: \[.*, local-path-storage)\]$/\1, $runners_namespace]/" "$base"
  } > "$work/runner-$1.yaml"
}

readonly block_scalar_end='# Talos trims each document before it decodes it, so this line keeps the value above whole.'

# end_block_scalars <file> adds block_scalar_end after each document that ends inside a block scalar, which starts at a
# line ending in | or > with any indicators and runs while each line holding text is indented deeper.
end_block_scalars() {
  awk -v end_line="$block_scalar_end" '
    function indent(line) { match(line, /^ */); return RLENGTH }
    function end_document() { if (in_block) print end_line; in_block = 0 }
    /^---([ \t]|$)/ { end_document(); print; next }
    {
      if (in_block && $0 !~ /^[ \t]*$/ && indent($0) <= block_indent) in_block = 0
      if (!in_block && $0 ~ /(^[ \t]*|[-:][ \t]+)[|>][-+0-9]*[ \t]*$/) { in_block = 1; block_indent = indent($0) }
      print
    }
    END { end_document() }
  ' "$1" > "$1.ended"
  mv "$1.ended" "$1"
}

# compare <fresh> <committed> fails when the committed file differs from the fresh render.
compare() {
  if ! diff -q "$2" "$1" > /dev/null; then
    echo "render-components: $2 differs from a fresh render; run scripts/render-components.sh and commit the result" >&2
    return 1
  fi
  echo "render-components: $2 matches a fresh render"
}

main() {
  local check=false
  case ${1-} in
    "") ;;
    --check) check=true ;;
    *) usage ;;
  esac

  render_cilium
  render_cilium_crd
  render_argocd
  render_redis argocd
  render_redis harbor
  render_kyverno
  render_local_path
  render_arc_controller
  refuse_undigested "$work/cilium.yaml" render-components
  refuse_undigested "$work/argocd.yaml" render-components
  refuse_undigested "$work/argocd-redis.yaml" render-components
  refuse_undigested "$work/harbor-redis.yaml" render-components
  refuse_undigested "$work/kyverno.yaml" render-components
  refuse_undigested "$work/local-path-provisioner.yaml" render-components
  refuse_undigested "$work/gha-runner-scale-set-controller.yaml" render-components

  local pairs=("cilium.yaml:components/cilium/cilium.yaml" "policy-crd.yaml:components/cilium/policy-crd.yaml" "argocd.yaml:components/argocd/argocd.yaml" "argocd-redis.yaml:components/argocd/redis-ha.yaml" "harbor-redis.yaml:components/harbor/redis.yaml" "kyverno.yaml:components/kyverno/kyverno.yaml" "local-path-provisioner.yaml:components/local-path-provisioner/local-path-provisioner.yaml" "gha-runner-scale-set-controller.yaml:components/gha-runner-scale-set-controller/gha-runner-scale-set-controller.yaml")
  local chart name file version sha256 url namespace create
  for chart in "${istio_charts[@]}"; do
    read -r name file sha256 <<< "$chart"
    render_istio_chart "$name" "$file" "$sha256"
    refuse_undigested "$work/$file.yaml" render-components
    pairs+=("$file.yaml:components/istio/$file.yaml")
  done
  narrow_istiod_role "$work/istiod.yaml" "$work/istio-base.yaml"
  for chart in "${hosting_charts[@]}"; do
    read -r name version sha256 url namespace create <<< "$chart"
    render_hosting_chart "$name" "$version" "$sha256" "$url" "$namespace" "$create"
    refuse_undigested "$work/$name.yaml" render-components
    pairs+=("$name.yaml:components/$name/$name.yaml")
  done
  local pair failed=0
  for pair in "${pairs[@]}"; do
    drop_empty_metadata_maps "$work/${pair%%:*}"
    end_block_scalars "$work/${pair%%:*}"
    case "${pair%%:*}" in
      argocd.yaml | argocd-redis.yaml | istiod.yaml) keep_off_burst_nodes_preferring_workers "$work/${pair%%:*}" ;;
      *) keep_off_burst_nodes "$work/${pair%%:*}" ;;
    esac
  done
  local policy
  for policy in "${runner_policies[@]}"; do
    render_runner_policy "$policy"
    pairs+=("runner-$policy.yaml:components/runners/policies/$policy.yaml")
  done
  for pair in "${pairs[@]}"; do
    if $check; then
      compare "$work/${pair%%:*}" "$root/${pair#*:}" || failed=1
    else
      mkdir -p "$(dirname "$root/${pair#*:}")"
      cp "$work/${pair%%:*}" "$root/${pair#*:}"
      echo "render-components: wrote ${pair#*:}"
    fi
  done
  return "$failed"
}

main "$@"
