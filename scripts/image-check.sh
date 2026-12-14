#!/usr/bin/env bash
# Checks an image the Go template built from the kit, before the template pushes it: the tools image carries each
# Job's script as the repository holds it, runs each command, and passes the suites that run it as a cluster does, and
# the runner image passes the check of each tool on its list. Every check runs even after one fails, so one run
# reports them all, and any failure fails the image gate.
#
# Usage: scripts/image-check.sh <image>
#
# The Go template's image gate runs it from the repository's root as its extra-check, with the image it built.
set -uo pipefail

image="${1:?usage: scripts/image-check.sh <image>}"
failed=0

fail() {
  echo "image-check: $*" >&2
  failed=1
}

in_image() {
  docker run --rm "$image" "$@" || fail "$* failed in $image"
}

suite() {
  local tags="$1" run="$2" tools="$3" runner="$4"
  TOOLS_IMAGE="$tools" RUNNER_IMAGE="$runner" go test -tags "$tags" -count=1 -run "$run" . || fail "the $run suite failed on $image"
}

case "${image%%:*}" in
  */talos-cluster-kit-tools)
    for script in report/scripts/report.sh topology/scripts/label-nodes.sh report/scripts/mesh-probe.sh \
      report/scripts/security-scan.sh rollout/scripts/handover.sh rollout/scripts/openbao-rollout.sh \
      controlplane/scripts/cluster-tokens.sh; do
      docker run --rm "$image" cat "/usr/local/lib/mitstack/$(basename "$script")" | cmp - "$script" ||
        fail "$image carries another $(basename "$script") than $script"
    done
    in_image bash --version
    in_image jq --version
    in_image curl --version
    in_image gpg --version
    in_image openssl version
    in_image talosctl version --client --short
    in_image kubectl version --client
    in_image kube-bench version
    in_image ls /usr/local/lib/mitstack/kube-bench/cfg/cis-1.10/master.yaml /usr/local/lib/mitstack/kube-bench/cfg/config.yaml
    in_image kubescape version
    in_image jq -e .settings.postureControlInputs /usr/local/lib/mitstack/kubescape/default_config_inputs > /dev/null
    # The scripts write their ConfigMaps through the kube-apiserver and etcd the kit pins for Talos, which enforce the
    # RBAC the kit renders, the pinned Collector ships a log line on the node copy's rendered configuration, and a
    # gateway copies its tools and served manifests out of the image.
    suite apiserver '^TestAPIServer_' "$image" ""
    suite apiserver,collector '^TestCollector_' "$image" ""
    suite toolsimage '^TestToolsImage_' "$image" ""
    ;;
  */talos-cluster-kit-runner)
    suite runnerimage '^TestRunnerImage_' "" "$image"
    ;;
  *)
    echo "image-check: the kit holds no check for $image" >&2
    exit 1
    ;;
esac

exit "$failed"
