# The image every runner pool built on the kit runs its jobs in: actions-runner, pinned by its digest, plus each
# package tools.txt names at its pinned version. The job runs as actions-runner's own user, so the image switches to
# root only to install. It builds from its own directory: docker build runner
FROM ghcr.io/actions/actions-runner:2.338.2@sha256:6d0b2d80d80f143f77dcb676e50920100bbb547e39e883454d57f45ab8c31300

SHELL ["/bin/bash", "-o", "pipefail", "-c"]
USER root
COPY tools.txt /tmp/tools.txt
RUN apt-get update \
 && grep -v -e '^[[:space:]]*#' -e '^[[:space:]]*$' /tmp/tools.txt | cut -d '|' -f 1 | xargs apt-get install -y --no-install-recommends \
 && rm -rf /var/lib/apt/lists/* /tmp/tools.txt
USER runner
