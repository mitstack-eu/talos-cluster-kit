# What is in the image a CI job runs in

This page is for someone who writes workflows for a cluster's
[CI runners](runner-services.md), and for whoever adds or updates a tool in the
image. It says which tools a job finds, how a release pins them, and how to
change them. Back to [the README](../README.md).

## The tools a job finds

The image is GitHub's own `actions-runner` image, pinned by digest, with these
tools added. The image upgrades GitHub's Ubuntu packages first, for their
security fixes. It installs as root, and a job runs as the user `runner`.

| Tool | Pinned in | What it is for |
|---|---|---|
| `python3-yaml` | `runner/tools.txt` | Python steps that read YAML |
| `gcc` and `libc6-dev` | `runner/tools.txt` | Jobs that run `go test -race`. The job brings its own Go |
| `docker-compose-v2` | `runner/tools.txt` | Jobs that run `docker compose` |
| AWS CLI version 2 | `runner/awscli.env` | Jobs that call AWS |
| GitHub CLI, `gh` | `runner/gh.env` | Jobs that call GitHub |

The last two come from their makers' own downloads, because Ubuntu 24.04 has no
`awscli` package and keeps an old `gh`. The build checks each download against
its pinned SHA-256 and stops when they differ.

## Add a tool from Ubuntu's archive

1. Add one line to `runner/tools.txt`: the package with its version, a command
   that succeeds once the package works, and the job that needs it. A bar
   separates them. The command is everything between the first bar and the last,
   so it may hold a bar of its own:

   ```text
   gcc=4:13.2.0-7ubuntu1 | echo 'int main(void){return 0;}' | gcc -x c -c -o /dev/null - | any job that runs go test -race
   ```

2. Build the image and run its tests. Each line's command runs in the image as
   the user `runner`:

   ```bash
   docker build -t runner-under-test runner
   RUNNER_IMAGE=runner-under-test go test -tags runnerimage -run '^TestRunnerImage_RunsTheCheck' .
   ```

3. Open a pull request. Once it is merged, the next release of the kit carries
   the tool.

Two pins end in `*`, because Ubuntu's archive keeps only the newest update of a
package. `libc6-dev` may move within its glibc release, and Compose within its
version. **When Ubuntu moves to a newer Compose, the build stops until you change
the pin.**

## Update the AWS CLI

1. Download the installer of the new version and its signature:
   `https://awscli.amazonaws.com/awscli-exe-linux-x86_64-<version>.zip`, and the
   same address with `.sig` behind it.
2. Import AWS's public key from
   [the AWS installation guide](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html).
   Check that its fingerprint is
   `FB5D B77F D5C1 18B8 0511 ADA8 A631 0ACC 4672 475C`.
3. Run `gpg --verify` on the signature and the installer. Stop when it does not
   report a good signature.
4. Write the version and the installer's SHA-256 into `runner/awscli.env`.

## Update the GitHub CLI

1. Download the release, check that GitHub's own build made it, and read its
   SHA-256. Set `new` to the version without the leading `v`:

   ```bash
   gh release download "v$new" -R cli/cli -p "gh_${new}_linux_amd64.tar.gz"
   gh attestation verify "gh_${new}_linux_amd64.tar.gz" -R cli/cli
   sha256sum "gh_${new}_linux_amd64.tar.gz"
   ```

2. Stop when the second command fails. Otherwise write the version and the
   SHA-256 into `runner/gh.env`.

## How a release pins the image

CI builds the image and tests it with `scripts/image-check.sh`. A push to main
also pushes it to `ghcr.io/mitstack-eu/talos-cluster-kit-runner`, tagged with the
commit and signed. [The release](ci-and-releases.md) checks that signature and
writes the image's tag and digest into the constant `components.RunnerImage`, so
a cluster on that release runs exactly that image.

On main the constant holds `unreleased`, and the kit refuses to render runners
with it. Build your block from a release of the kit.

The package on `ghcr.io` must be public. **The first release that pins a new
package fails** until someone makes the package public and runs the release job
again.

The code is in `runner/`, `scripts/image-check.sh`, `runnerimage_test.go` and
`components/runners.go`.
