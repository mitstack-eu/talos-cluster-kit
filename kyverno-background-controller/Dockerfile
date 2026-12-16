# Kyverno's background controller with the generate watcher fix of kyverno/kyverno#19058, which no release carries yet:
# the binary builds from the release tag with the patches and Kyverno's release flags, and replaces the official one.
# Go is the lowest patch release whose standard library the image scan passes.
FROM docker.io/library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d AS build

ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOTOOLCHAIN=local
RUN apk add --no-cache git
COPY *.patch /tmp/patches/
WORKDIR /src
# Go stamps the module with the checked-out tag, as v1.20.0+dirty once the patches apply, so the build checks it out.
RUN git init -q . \
 && git fetch -q --depth 1 https://github.com/kyverno/kyverno tag v1.20.0 \
 && git checkout -q v1.20.0 \
 && test "$(git rev-parse HEAD)" = f666af06e9bd310c7e730f1523c0430e90371a89 \
 && git apply /tmp/patches/*.patch \
 && go build -trimpath -ldflags "-s -w -X github.com/kyverno/kyverno/pkg/version.BuildVersion=v1.20.0" \
      -o /background-controller ./cmd/background-controller

FROM ghcr.io/kyverno/background-controller:v1.20.0@sha256:c72df38320a48fc9de10f9d23d087a117853bb08207b7f60f6d1e8457fb3ddb7
COPY --from=build /background-controller /ko-app/background-controller
USER 65532
