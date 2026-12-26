# What CI checks and how a release is made

This page is for a maintainer whose pull request is red, or who releases the kit. The
workflow is `.github/workflows/ci.yml`. It runs on every pull request, every push to
`main`, and by hand. Back to [the README](../README.md).

## From a push to a release

The picture shows which job waits for which. Nothing is released until `security`
has seen every check pass.

```mermaid
flowchart TD
    Start("Push to main") -->|starts| Scans["rendered settings,<br/>installed images"]
    Start -->|starts| Others["test, components,<br/>two patched images"]
    Scans -->|finish before| Go["go"]
    Go -->|passes to| Security{{"security"}}
    Scans -->|pass to| Security
    Others -->|pass to| Security
    Security -->|if all passed, starts| Release["release"]
    Go -->|pushes two images to| Registry("ghcr.io")
    Release -->|checks and publishes images in| Registry
    Release -->|pushes three tags to| Repo("The repository")
    Release -->|if it passed, starts| Record["record delivery"]
    Record -->|moves the tag<br/>board-synced in| Repo
    Record -->|records issues on| Board["mitstack's board"]
```

On a pull request the same checks run, and nothing is pushed.

## What each check wants

Branch protection requires two checks, `security` and `pr key gate`. The first needs
all the others.

| Check | What fails it |
|---|---|
| `rendered settings` | A setting a cluster would get that Trivy, a security scanner, rates high or critical. A finding that another project's chart already has is listed and stops nothing. A rendered file Trivy did not read also fails it. It does not judge a pod inside a custom resource, such as a CI runner's |
| `installed images` | A new or raised image of another project with a finding that a released version fixes. A finding the image it replaces already had is listed and stops nothing. An image that cannot be pulled also fails it, and is missing from the report |
| `go` | A build, lint, test, coverage or security finding in any Go module, or a tools or runner image that fails [its tests](testing-the-kit.md) |
| `test` | An added sleep or polling loop, or a failed Docker test |
| `components` | A committed component that differs from a fresh render, a failed [policy case](changing-a-policy.md), or a shellcheck finding |
| `kyverno background controller image`, `cluster autoscaler image` | A patched image that does not build, or that has a finding a released version fixes |
| `pr key gate` | A title or commits without an issue key |

The remedies that are not obvious:

- **A finding that must stay** needs an entry in `security/exceptions.yaml` with the
  rule, the file, a reason, a link as proof and an expiry date within a year. The proof
  is another project's page, not mitstack's own. `security_exceptions_test.go` lists the
  reviewed exceptions, so add yours there too. Any other file or comment that silences a
  scanner fails the run.
- **An added wait.** Use the signal instead of the sleep. `checkpolls` names the file
  and line. A reviewer judges the waits that `checkpolls -help` says it cannot see.
- **`installed images` warns that it has no base list.** It then counts every image as
  new, so an old finding can fail it. It lists nothing that no released version fixes,
  so an empty list is no proof of a clean image.
- **The `go` tests run on four machines** with a limit of 45 minutes each, because the
  robot cluster module's tests do not fit on one. The check list shows
  `go / build and test 1` to `4`, and `go / coverage` judges them together.

`go` is block-kit's shared workflow for Go repositories, called at a release tag. It
runs `scripts/image-check.sh` on each image before it pushes one.

## Run a check yourself

These run from the repository root. [Testing the kit](testing-the-kit.md) has the Go and
Docker tests.

| Check | Command |
|---|---|
| Components match a fresh render | `scripts/render-components.sh --check` |
| Policy cases | `kyverno test components/admission/tests` |
| Sleeps and polling loops a branch adds | `cd ci && go tool checkpolls -base <commit>` |
| The images a cluster may pull | `go run ./cmd/installed-images` |
| The settings a cluster would get, written to an empty directory | `go run ./cmd/rendered-manifests <directory>` |
| One script | `shellcheck -x <file>` |

The two `go run` commands scan nothing. CI hands their output to block-kit's scan
scripts.

## The key a pull request must name

The title and at least one commit each name an issue on mitstack's board. Two forms
count:

| Form | Effect after the merge |
|---|---|
| `MIT-123: fix the thing` | Records the issue as delivered |
| `Fix the thing (refs MIT-123)` | Names the issue and records nothing |

The job `record delivery` records it after a push to `main`. A contributor without access to that board asks a maintainer to file the issue.

## What a release does

A release starts when `main` receives a version in `.github/version` that has no tag.
With an existing tag the job says so and stops.

1. It publishes each patched image that is not in the registry yet, or whose signature
   does not verify: it builds, scans, pushes and signs it. The log prints
   `already published:` or `pushed and signed`, with the image's digest. If it cannot
   tell whether the image exists, the job fails.
2. It takes the digests of the tools and runner images that `go` pushed for this commit.
3. It verifies every signature. The tools and runner images must be signed by the
   shared workflow, in a run of this repository on `main`. The patched images must be
   signed by this repository's own workflow on `main`.
4. It pulls every image without a login, as a cluster's gateway does. **Each package
   must be public**, or the release fails. A new package starts private, so make it
   public by hand.
5. It writes the digests into `tools.Image` and `components.RunnerImage`, tests both
   values, and commits them on top of your commit.
6. It pushes the tags `vX.Y.Z`, `operator/vX.Y.Z` and `operator/robotcluster/vX.Y.Z` in
   one step, so all three land or none does.

That commit carries the tags and never reaches `main`, where both images keep the
version `unreleased`. This is why a block requires a release and never a commit of
`main`, as [the operator module](operator-module.md#which-versions-to-require) says.

If a release fails, correct the cause and run the job again. An image it already
published stays and is used.

## Publish a patched image

The kit builds two programs itself, with a fix the official release does not have:
[Kyverno's background controller](isolation.md#what-the-kit-changes-in-the-components-it-installs)
and [the cluster autoscaler](cluster-autoscaler.md). A changed image reaches a cluster
in two pull requests, because its digest exists only after the first.

1. Change the Dockerfile or a patch in `kyverno-background-controller/` or
   `cluster-autoscaler/`, raise `.github/version` and merge. You can build and scan it
   yourself first:

   ```bash
   scripts/patched-image.sh build cluster-autoscaler autoscaler:test
   ```

   Name the patches in order from `0001-` with no gap. Each starts with
   `From <full commit SHA>` and `Subject:`, and carries no `Signed-off-by:` line, because
   the kit is public.

2. Take the image's name and digest from the release job's log.
3. Open a second pull request that names it. For Kyverno that is
   `components/render/kyverno-values.yaml`, followed by a
   [render](component-set.md#update-a-component). For the autoscaler it is
   `AutoscalerImage` in `components/autoscaler.go`.
4. Prove that commit on a [scratch cluster](scratch-cluster.md) and release it.

The image's tag is the official release it is built on, with the first 12 characters of
its directory's committed state. `scripts/patched-image.sh tag <directory>` prints it.
Any change to the directory therefore makes a new image.

## Publish a tools image for a test

A run by hand with `scratch_label` pushes the commit's tools image, unsigned, for a
scratch cluster. The label has 3 to 30 lowercase letters, digits and dashes and starts
with a letter. [The scratch cluster page](scratch-cluster.md#how-to-run-it) has the
command.
