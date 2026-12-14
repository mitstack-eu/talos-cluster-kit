# The image every runner pool built on the kit runs its jobs in: actions-runner, pinned by its digest, plus each
# package tools.txt names at its pinned version and the AWS CLI release awscli.env pins. The job runs as
# actions-runner's own user, so the image switches to root only to install. It builds from its own directory:
# docker build runner
FROM ghcr.io/actions/actions-runner:2.339.0@sha256:10b27a808cadac719f97ba54e0aad3f97de2809fae33a9d7c0e7173147952359

SHELL ["/bin/bash", "-o", "pipefail", "-c"]
USER root
COPY tools.txt /tmp/tools.txt
# The base's Ubuntu packages lag the archive's security fixes, so each one moves to its fixed release first.
RUN apt-get update \
 && apt-get upgrade -y --no-install-recommends \
 && grep -v -e '^[[:space:]]*#' -e '^[[:space:]]*$' /tmp/tools.txt | cut -d '|' -f 1 | xargs apt-get install -y --no-install-recommends \
 && rm -rf /var/lib/apt/lists/* /tmp/tools.txt
# Ubuntu 24.04's archive has no awscli package, so the CLI comes from AWS's own installer, checked against its SHA-256.
COPY awscli.env /tmp/awscli.env
RUN . /tmp/awscli.env \
 && curl -fsSL --proto '=https' -o /tmp/awscli.zip "https://awscli.amazonaws.com/awscli-exe-linux-x86_64-${AWSCLI_VERSION}.zip" \
 && echo "${AWSCLI_SHA256}  /tmp/awscli.zip" | sha256sum -c - \
 && unzip -q /tmp/awscli.zip -d /tmp/awscli \
 && /tmp/awscli/aws/install \
 && rm -rf /tmp/awscli.zip /tmp/awscli /tmp/awscli.env
USER runner
