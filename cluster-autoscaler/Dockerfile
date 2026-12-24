# The cluster autoscaler whose Hetzner scale-up returns once each create is accepted, which no release carries: the
# binary builds from the release tag with the patches, after the provider's tests pass, and replaces the official one.
FROM docker.io/library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d AS build

ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOTOOLCHAIN=local
RUN apk add --no-cache git
COPY *.patch /tmp/patches/
WORKDIR /src
RUN git init -q . \
 && git fetch -q --depth 1 https://github.com/kubernetes/autoscaler tag cluster-autoscaler-1.37.0 \
 && git checkout -q cluster-autoscaler-1.37.0 \
 && test "$(git rev-parse HEAD)" = 186ce11da81c3e160381bd265382ec588ab2543b \
 && git apply /tmp/patches/*.patch \
 && cd cluster-autoscaler \
 && go test ./cloudprovider/hetzner/ \
 && go build -ldflags "-s -X k8s.io/autoscaler/cluster-autoscaler/version.ClusterAutoscalerVersion=1.37.0" \
      -o /cluster-autoscaler .

FROM registry.k8s.io/autoscaling/cluster-autoscaler:v1.37.0@sha256:bad6629616b9544dc5e358ee030f6d1d4047192e484d2e15bffb0c9fcd90b949
COPY --from=build /cluster-autoscaler /cluster-autoscaler
USER 65532
