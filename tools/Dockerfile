# Each binary is checked against its sha256 pin: talosctl and kubectl against tools.env, which the gateway checks them
# against once it copies them out, and jq against jq.env, the file the report's tests fetch the same jq by. coreutils
# replaces busybox's timeout, which exits 143 on a timeout where the node report reads GNU timeout's 124. ssh refuses to
# run for a uid with no passwd entry, so the image names the uid every non-root container runs as. It names uid and gid
# 60 etcd too, the user and group Talos runs etcd as, since kube-bench reads the owner of etcd's directory by name. The
# image carries the node report's, its outside mesh probe's, the security scan's, the topology labeller's and the
# cluster tokens' scripts, since a node's machine configuration has no room for them inside the builder's user data, and
# the script each component's handover Job runs and the one OpenBao's rollout Job runs, and OpenBao's Harbor engine,
# which each OpenBao member copies into its plugin directory while a repository pushes to Harbor. The security scan's
# kube-bench with its own cis-1.10 config, kubescape and the NSA framework with its default inputs are checked against
# scan.env. The image carries every manifest a gateway serves at its repository path under the scripts' directory, since
# a gateway copies talosctl, kubectl and those manifests out of it. It builds from the repository's root: docker build
# -f tools/Dockerfile .
#
# machine-config renders a running node's configuration inside the cluster, since only the nodes hold the cluster's
# keys. It builds from the kit's own source with the Go release go.mod's toolchain line names, as a test holds it. The
# build needs the components package's Go source and every manifest it embeds, so the build context lets the whole
# components directory in. The image takes that directory from this stage once its Go source is deleted, so it carries
# every manifest of it, the gateways serving a subset. The same stage builds package-cache, which runs the runner
# services' Go and npm caches and sweeps the image cache's disk, and process-list, which writes each control-plane
# component's command line from Talos's process list for the security scan's kube-bench, and worker-image, which renders
# a Cloud pool's worker builder from a control-plane node's keys and orders it, so it takes the control plane's packages,
# and route-keeper, which moves the cluster's default route off a lost gateway from inside the cluster,
# and push-listener, which has Argo CD read a repository as soon as the platform tells of a commit to it,
# and egress-report, which maps each block's copies to their account for the node report and writes the egress guard's
# policy, deny list and token. egress-report is a module of its own, since it decides by block-kit's names and rules and
# the kit's root module takes nothing of block-kit, and it builds against the kit's source beside it. The stage builds
# run-with-lease too, which runs a controller with no election of its own under a Lease. It is a module of its own, since
# it takes client-go, and the pods of other images copy its binary out of this one. So does each OpenBao member with
# harbor-engine, OpenBao's Harbor secrets engine, a module of its own since it takes OpenBao's plugin SDK. No hash of it
# is pinned here: the Jobs that register it with OpenBao read the hash from this image's own copy. state-watcher, which
# tells the platform how each resource of the cluster does, is a module of its own too, since it takes client-go and
# block-kit's sender.
FROM docker.io/library/golang:1.27.5-alpine@sha256:116c17d8c68fa18fe4d06e6701246279c4640780f2b45d91282fa33b3bc8e3b1 AS machine-config

WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/egress-report/go.mod cmd/egress-report/go.sum cmd/egress-report/
COPY cmd/run-with-lease/go.mod cmd/run-with-lease/go.sum cmd/run-with-lease/
COPY cmd/harbor-engine/go.mod cmd/harbor-engine/go.sum cmd/harbor-engine/
COPY cmd/state-watcher/go.mod cmd/state-watcher/go.sum cmd/state-watcher/
RUN go mod download && go mod download -C cmd/egress-report && go mod download -C cmd/run-with-lease && go mod download -C cmd/harbor-engine && go mod download -C cmd/state-watcher
COPY cmd/run-with-lease/ cmd/run-with-lease/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -C cmd/run-with-lease -trimpath -ldflags="-s -w" -o /run-with-lease .
COPY cmd/harbor-engine/ cmd/harbor-engine/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -C cmd/harbor-engine -trimpath -ldflags="-s -w" -o /vault-plugin-secrets-harbor .
COPY cmd/state-watcher/ cmd/state-watcher/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -C cmd/state-watcher -trimpath -ldflags="-s -w" -o /state-watcher .
COPY cmd/machine-config/ cmd/machine-config/
COPY components/ components/
COPY internal/ internal/
COPY nodeconfig/ nodeconfig/
COPY openbaoinit/ openbaoinit/
COPY talossecrets/ talossecrets/
COPY tools/tools.go tools/tools.env tools/jq.env tools/scan.env tools/crun.env tools/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags="-s -w" -o /machine-config ./cmd/machine-config
COPY cmd/package-cache/ cmd/package-cache/
COPY packagecache/ packagecache/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags="-s -w" -o /package-cache ./cmd/package-cache
COPY cmd/process-list/ cmd/process-list/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags="-s -w" -o /process-list ./cmd/process-list
COPY controlplane/ controlplane/
COPY etcd/ etcd/
COPY gateway/ gateway/
COPY image/ image/
COPY mirror/ mirror/
COPY noderollout/ noderollout/
COPY redundant/ redundant/
COPY report/ report/
COPY rollout/ rollout/
COPY serve/ serve/
COPY topology/ topology/
COPY workerimage/ workerimage/
COPY cmd/worker-image/ cmd/worker-image/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags="-s -w" -o /worker-image ./cmd/worker-image
COPY routekeeper/ routekeeper/
COPY cmd/route-keeper/ cmd/route-keeper/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags="-s -w" -o /route-keeper ./cmd/route-keeper
COPY cmd/push-listener/ cmd/push-listener/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags="-s -w" -o /push-listener ./cmd/push-listener
COPY cmd/egress-report/ cmd/egress-report/
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -C cmd/egress-report -trimpath -ldflags="-s -w" -o /egress-report .
RUN find components -name "*.go" -delete

FROM docker.io/library/alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f

COPY tools/tools.env tools/jq.env tools/scan.env /tmp/

# The base's own packages lag Alpine's security fixes, so each one moves to its fixed release first.
RUN apk upgrade --no-cache \
 && apk add --no-cache bash ca-certificates coreutils curl git gpg openssh-client openssl \
 && . /tmp/tools.env \
 && . /tmp/jq.env \
 && curl -fsSL --proto '=https' -o /usr/local/bin/talosctl "https://github.com/siderolabs/talos/releases/download/${TALOS_VERSION}/talosctl-linux-amd64" \
 && echo "${TALOSCTL_SHA256}  /usr/local/bin/talosctl" | sha256sum -c - \
 && curl -fsSL --proto '=https' -o /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBERNETES_VERSION}/bin/linux/amd64/kubectl" \
 && echo "${KUBECTL_SHA256}  /usr/local/bin/kubectl" | sha256sum -c - \
 && curl -fsSL --proto '=https' -o /usr/local/bin/jq "https://github.com/jqlang/jq/releases/download/${JQ_VERSION}/jq-linux-amd64" \
 && echo "${JQ_SHA256}  /usr/local/bin/jq" | sha256sum -c - \
 && chmod 0755 /usr/local/bin/talosctl /usr/local/bin/kubectl /usr/local/bin/jq \
 && . /tmp/scan.env \
 && curl -fsSL --proto '=https' -o /tmp/kube-bench.tar.gz "https://github.com/aquasecurity/kube-bench/releases/download/${KUBE_BENCH_VERSION}/kube-bench_${KUBE_BENCH_VERSION#v}_linux_amd64.tar.gz" \
 && echo "${KUBE_BENCH_SHA256}  /tmp/kube-bench.tar.gz" | sha256sum -c - \
 && mkdir -p /usr/local/lib/mitstack/kube-bench /usr/local/lib/mitstack/kubescape \
 && tar -xzf /tmp/kube-bench.tar.gz -C /usr/local/lib/mitstack/kube-bench kube-bench cfg/config.yaml \
    cfg/cis-1.10/controlplane.yaml cfg/cis-1.10/etcd.yaml cfg/cis-1.10/master.yaml \
    cfg/cis-1.10/node.yaml cfg/cis-1.10/policies.yaml \
 && mv /usr/local/lib/mitstack/kube-bench/kube-bench /usr/local/bin/kube-bench \
 && curl -fsSL --proto '=https' -o /usr/local/bin/kubescape "https://github.com/kubescape/kubescape/releases/download/${KUBESCAPE_VERSION}/kubescape_${KUBESCAPE_VERSION#v}_linux_amd64" \
 && echo "${KUBESCAPE_SHA256}  /usr/local/bin/kubescape" | sha256sum -c - \
 && curl -fsSL --proto '=https' -o /usr/local/lib/mitstack/kubescape/nsa "https://github.com/kubescape/regolibrary/releases/download/${KUBESCAPE_CONTROLS_VERSION}/nsa" \
 && echo "${NSA_FRAMEWORK_SHA256}  /usr/local/lib/mitstack/kubescape/nsa" | sha256sum -c - \
 && curl -fsSL --proto '=https' -o /usr/local/lib/mitstack/kubescape/default_config_inputs "https://github.com/kubescape/regolibrary/releases/download/${KUBESCAPE_CONTROLS_VERSION}/default_config_inputs" \
 && echo "${NSA_CONFIG_INPUTS_SHA256}  /usr/local/lib/mitstack/kubescape/default_config_inputs" | sha256sum -c - \
 && chmod 0755 /usr/local/bin/kube-bench /usr/local/bin/kubescape \
 && rm /tmp/tools.env /tmp/jq.env /tmp/scan.env /tmp/kube-bench.tar.gz \
 && addgroup -g 65532 mitstack \
 && adduser -D -H -h /tmp -s /sbin/nologin -G mitstack -u 65532 mitstack \
 && addgroup -g 60 etcd \
 && adduser -D -H -h /var/lib/etcd -s /sbin/nologin -G etcd -u 60 etcd

COPY report/scripts/report.sh report/scripts/mesh-probe.sh report/scripts/security-scan.sh topology/scripts/label-nodes.sh topology/scripts/label-joined.sh topology/scripts/retire-workers.sh topology/scripts/rank-groups.sh controlplane/scripts/cluster-tokens.sh rollout/scripts/handover.sh rollout/scripts/openbao-rollout.sh /usr/local/lib/mitstack/
COPY tools/kube-bench-talos.yaml /usr/local/lib/mitstack/kube-bench/cfg/cis-1.10/config.yaml
COPY --from=machine-config /src/components/ /usr/local/lib/mitstack/components/
COPY --from=machine-config /machine-config /usr/local/bin/machine-config
COPY --from=machine-config /package-cache /usr/local/bin/package-cache
COPY --from=machine-config /process-list /usr/local/bin/process-list
COPY --from=machine-config /worker-image /usr/local/bin/worker-image
COPY --from=machine-config /route-keeper /usr/local/bin/route-keeper
COPY --from=machine-config /push-listener /usr/local/bin/push-listener
COPY --from=machine-config /egress-report /usr/local/bin/egress-report
COPY --from=machine-config /run-with-lease /usr/local/bin/run-with-lease
COPY --from=machine-config /state-watcher /usr/local/bin/state-watcher
COPY --from=machine-config /vault-plugin-secrets-harbor /usr/local/lib/mitstack/vault-plugin-secrets-harbor

USER 65532:65532
