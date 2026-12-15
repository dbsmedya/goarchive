# GitHub Actions Workflows

Pull requests run checks. A push to `main` also publishes a development image.
Only the operator tags a release.

## Workflows

### 1. CI (`ci.yml`)
CI runs on pushes to `main` and pull requests into `main` or `dev/goarchive-3.1`.
Merging into the development branch does not start another CI run.

- **Check** uses the Go toolchain in `go.mod`. It runs `make check` and a separate step
  that builds with an injected version and invokes both version commands.
- **Changed paths** decides when **Logger on Windows** runs. That job has three test
  steps for logger and control, the control client, and credential files. The close probe
  skips on Windows. See [Unit tests](../../tests/README.md#unit-tests) for the path rules
  and [GitHub Windows](../../tests/README.md#github-windows) for the expected skips.

CI needs no database. [The gate](../../tests/README.md#overview) also exercises real servers.

### 2. Release (`release.yml`)

A pushed `v*` tag starts the binary builds and GitHub release.
See [How to Release a New Version](#how-to-release-a-new-version).

### 3. Docker (`docker.yml`)

The workflow builds Linux images for amd64 and arm64.

- A pull request into `main` builds without publishing. On amd64,
  [the image test](../../tests/scripts/image-run-test.sh) checks the default uid (65532),
  `--version`, reading `archiver.yaml` and writing in `/work` as an arbitrary user.
  It also checks the refusal when control needs a socket directory and the user has no home.
- A push to `main` publishes a development build to GitHub Container Registry.
  A push to `dev/goarchive-3.1` starts no Docker run.
- A pushed `v*` tag publishes the [release image](#docker-images).

### Verification workflows

CI pins MySQL Shell 26.10.0 separately from the server images. Since 26.7 each new
[Shell release](https://dev.mysql.com/doc/relnotes/mysql-shell/26.10/en/) supersedes the
previous one for supported servers. Update `MYSQLSH_DEB` in all verification workflows together.

### 4. Matrix verify (`matrix-verify.yml`)
**Triggers:** a pull request into `main` (the dev→main PR), on its head SHA, and each new push to
that PR, which cancels the earlier run. For an ad hoc run, a push to a `verify/**` branch or
`workflow_dispatch`. Never a merge or a tag.

[The environment matrix](../../tests/README.md#the-full-matrix-runs-on-github) checks one commit.
- **Matrix:** one job per row of `tests/envmatrix/rows.tsv`, at most 14 at once.
- **Summary:** one table of every row's verdict (`tests/envmatrix/gh-summary.sh`), on the run page
  and as the `summary-matrix` artifact. It is red when any job did not succeed, when any row is
  not OK or is missing, and when the run holds a gate.


### 5. Gate verify (`gate-verify.yml`)
**Triggers:** a pull request into `main` (the dev→main PR), on its head SHA, and each new push to
that PR, which cancels the earlier run. For an ad hoc run, a push to a `verify-gate/**` branch or
`workflow_dispatch`. Never a merge or a tag.

[Gate verify](../../tests/README.md#the-full-matrix-runs-on-github) checks each supported image.
- **Integration and E2E:** the plain gate runs on the six
  [pinned MySQL and Percona images](../../tests/README.md#the-full-matrix-runs-on-github)
  (`GA_ESTATE_IMAGE`), two jobs per image, up to twelve at once. The two parts are `run-gate.sh --part integration` (estate,
  static checks, unit, integration) and `--part e2e` (estate, `e2e`, `e2e-examples`). The e2e job
  installs `netcat-openbsd` and `socat` first: E2E 20 sends the control socket's documented lines
  with `nc -U` and `socat`, and fails when a tool is missing.
- **The group estate (GRG-1):** the same two parts as two more jobs, `integration-group` and `e2e-group`, on
  `TOPOLOGY=group` (job `env`) with `tests/dot.env.group` copied to `tests/.env.group`, on one image per
  series (`mysql` 8.0.40, 8.4.11 and 9.7.1, the plain jobs' own pins; the library's evidence covers both
  vendors for the facts), six more jobs in all, each with a 90-minute limit (the part takes about ten minutes
  locally). Their artifacts are `gate-group-integration-<n>` and `gate-group-e2e-<n>`. The integration stage runs
  one package at a time on [the group estate](../../tests/README.md#the-group-estate).
- **Server version** runs after each gate part, even on failure.
  It reads the source version from the container its topology names
  (`ESTATE_SOURCE` in `tests/scripts/topology.sh`, db1 or gr1). On failure the job also captures
  container logs and state before uploading evidence.
- **Summary:** one table of both parts of every gate (`tests/envmatrix/gh-summary.sh`), on the
  run page and as the `summary-gate` artifact. It wants the six plain gates and the three group gates
  (`gh-summary.sh … 0 6 3`), each counted apart. It is red when any job did not succeed, when any
  image lacks a part or a part is not certified (one run record for the target SHA, on a clean
  tree, `PASS` with both exits 0, naming its part, with its completion marker and summary), and
  when the run holds a matrix row.


### 6. Percona verify (`percona-verify.yml`)

Run it by hand on the pull request into `main` of each major release (x.y.0), on its
head SHA, beside *Gate verify* and *Matrix verify*. Prereleases and patch releases do not need it. Use `workflow_dispatch` with the full commit SHA
or push `verify-percona/<sha7>` for the first run before the workflow reaches `main`.
Pull requests do not trigger it.

The target job selects the SHA. The two group jobs from *Gate verify* run on the
[three Percona images pinned for the plain gate](../../tests/README.md#the-full-matrix-runs-on-github).
Keep both workflows' Percona pins in sync. Each part runs up to three jobs at once,
with 90 minutes per job and the same evidence and failure diagnostics as *Gate verify*.
The eighth job publishes `summary-percona`. It requires successful jobs and both parts
of all three group gates (`gh-summary.sh … 0 0 3`). Plain gates and matrix rows fail the run.

**Concurrency** is separate for each workflow. A new push to a pull request cancels the
earlier run of that workflow for the PR. Pushes to verification branches and dispatches
are grouped by target SHA. The branch filters `verify/**`, `verify-gate/**` and
`verify-percona/**` are disjoint. A push uses the workflow file at the pushed commit.

## How to Release a New Version

The operator pushes the tag after verification. A `v*` tag starts **Release** and **Docker**
independently. Neither runs tests on a tag. Both strip the leading `v` to get the version.

Release builds Linux and macOS binaries for amd64 and arm64, plus Windows amd64.
It builds in `$RUNNER_TEMP/dist` outside the checkout so earlier outputs cannot mark later
builds as modified. Before creating checksums or publishing, it checks all five binaries
with `go version -m`. Each must record the tagged commit in `vcs.revision` and
`vcs.modified=false`. A failed check stops the GitHub release.

The workflow publishes the five binaries and `checksums.txt` with SHA-256 hashes.
GitHub generates the release notes. A hyphen in the version marks a prerelease.
See [Install a Release Binary](../../INSTALL.md#install-a-release-binary) for asset names
and checksum verification.

## Required Secrets

The workflows use the `GITHUB_TOKEN` supplied by GitHub.

## Docker Images

Use `ghcr.io/dbsmedya/goarchive:<version>` without the tag's leading `v`.
A stable release also gets `<major>.<minor>`. Only a stable `v3.*` tag updates `latest`.
The `main` image and a tagged image built from the same commit can share a `sha-` alias.
See [INSTALL.md](../../INSTALL.md) for version selection and run commands.
