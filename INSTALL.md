# Installation Guide

How to install GoArchive from a release binary, the published image, or source, and how to
build it.

## Table of Contents

- [Prerequisites](#prerequisites)
- [Install a Release Binary](#install-a-release-binary)
- [Run the Published Image](#run-the-published-image)
- [Installation from Source](#installation-from-source)
- [Building with Make](#building-with-make)
- [Docker Build](#docker-build)
- [Running Tests](#running-tests)
- [Configuration](#configuration)
- [Troubleshooting](#troubleshooting)

## Prerequisites

### Required

- **Go** and **MySQL** — supported versions are listed under
  [Supported versions](docs/README_OPERATIONS.md#supported-versions) in the operations reference,
  the single source of truth for both
- **Git**: For building from source
- **Network**: access to the source and destination databases, and to every replica listed in
  `replication.servers` when the replication gate is enabled

### Optional

- **Docker**: For the published image or a local image build
- **Make**: For using the provided Makefile targets
- **govulncheck**: For vulnerability scanning

## Install a Release Binary

Each release on the [Releases page](https://github.com/dbsmedya/goarchive/releases) publishes
binaries named `goarchive-<version>-<os>-<arch>` (linux and darwin for amd64 and arm64, and
windows-amd64 with an `.exe` suffix) and a `checksums.txt`. Its tag is `v<version>`. Replace
`<version>` and the platform below with the release and platform you want:

```bash
# With the GitHub CLI
gh release download v<version> -R dbsmedya/goarchive \
  -p checksums.txt -p 'goarchive-<version>-linux-amd64'

# Or with curl
curl -fsSLO https://github.com/dbsmedya/goarchive/releases/download/v<version>/checksums.txt
curl -fsSLO https://github.com/dbsmedya/goarchive/releases/download/v<version>/goarchive-<version>-linux-amd64

# Verify, then run
shasum -a 256 -c checksums.txt --ignore-missing
chmod +x goarchive-<version>-linux-amd64
./goarchive-<version>-linux-amd64 --version
```

## Run the Published Image

Each release is also published as `ghcr.io/dbsmedya/goarchive:<version>`, tagged with the release
version without the leading `v`. Stable releases also get `<major>.<minor>`.
`latest` points to the last stable 3.x release pushed. Prereleases never update it.
Branch tags are development builds, and `sha-` tags are commit aliases that can point to either a
release or a branch build. Use a version tag:

```bash
docker run --rm ghcr.io/dbsmedya/goarchive:<version> --version

# With a config file mounted
docker run --rm -v "$(pwd)/archiver.yaml:/work/archiver.yaml" \
  ghcr.io/dbsmedya/goarchive:<version> -c /work/archiver.yaml plan --job archive_old_orders
```

The image runs as UID 65532 from `/work`, a directory any user can write. On a Linux host, a
mounted file keeps its host owner and mode, so a config readable by you alone (`chmod 600`, the
usual mode for a file holding passwords) needs `--user "$(id -u):$(id -g)"` too, or a
group-readable mode; a host directory mounted over `/work` keeps its own permissions, not the
image's. With the default logging (JSON to stdout), every line goes to `docker logs`
as one JSON object; an error also prints one `Error:` line on stderr. A foreground `docker run`
returns goarchive's exit code (0 done, 1 failed, 2 usage, 3 stopped, 4 another run holds the work; the
control client adds 5 to 9);
for a detached container, read the number `docker wait <name>` prints, not `docker wait`'s own
exit status. `docker stop` stops a run gracefully if the batch in flight finishes before Docker's
deadline: set `docker stop --time` (compose: `stop_grace_period`) above one batch's duration. A stop
during a replication hold ends the hold without waiting for the replicas, though it may wait for one
replica check in progress
([Output and exit codes](docs/README_OPERATIONS.md#output-and-exit-codes)).
To use [runtime control](docs/README_RUNTIME_CONTROL.md#runtime-control) in the image, set a socket
directory in the file: the image's user has no home directory, so it has no default one, and a run with
control enabled and no `socket_dir` is refused, naming it. Use the directory `/work/control`, which the
run creates private to the user the container runs as, and talk to the run from inside the container:

```bash
# archiver.yaml: control.enabled: true, control.socket_dir: /work/control
docker exec <container> goarchive control /work/control/<job>.sock status
```

On a Linux host, a log file is created with mode `0600`, owned by the user the container runs as
([log files](docs/README_CONFIGURATION.md#logging)). To write one to a mounted directory and
read it as yourself, run the container as yourself. Create the directory first: Docker creates
a missing one as root's, where your user cannot write.

```bash
mkdir -p logs
# archiver.yaml: logging.output: /logs/goarchive.log
docker run --rm --user "$(id -u):$(id -g)" -v "$(pwd)/archiver.yaml:/work/archiver.yaml" \
  -v "$(pwd)/logs:/logs" ghcr.io/dbsmedya/goarchive:<version> -c /work/archiver.yaml archive --job archive_old_orders
```

To keep a password out of the config file, write it to a file of its own and name that file with
[`password_file`](docs/README_CONFIGURATION.md#where-the-user-and-password-come-from), beside the
block's `user`. On a Linux host, give the file mode `0600` and run the container as yourself, so
its user can read the file and no one else can:

```bash
# archiver.yaml: destination.user: archiver, destination.password_file: /run/secrets/destination_password
docker run --rm --user "$(id -u):$(id -g)" -v "$(pwd)/archiver.yaml:/work/archiver.yaml" \
  -v "$(pwd)/destination_password:/run/secrets/destination_password:ro" \
  ghcr.io/dbsmedya/goarchive:<version> -c /work/archiver.yaml validate --job archive_old_orders
```

## Installation from Source

Building from source needs Go 1.26 or later. `go.mod` declares `go 1.26.0` and
`toolchain go1.26.8`. Releases, the image and `make` use go1.26.8: the Makefile exports the
toolchain line as `GOTOOLCHAIN` for every recipe, the Dockerfile builds on `golang:1.26.8-alpine`,
and CI reads the same line. A plain `go build` uses a newer local Go. With `GOTOOLCHAIN=auto`, a
local Go older than go1.26.8 fetches go1.26.8.

### 1. Clone the Repository

```bash
git clone https://github.com/dbsmedya/goarchive.git
cd goarchive
```

### 2. Install Dependencies

```bash
go mod download
go mod verify
```

### 3. Build the Binary

```bash
go build -o goarchive ./cmd/goarchive

# Optional: put it on your PATH (or move it to $HOME/.local/bin without sudo)
sudo mv goarchive /usr/local/bin/
```

### 4. Verify Installation

```bash
goarchive --version   # or ./goarchive --version if you did not move it
```

## Building with Make

The project includes a Makefile with convenient build targets.

### Build Targets

```bash
# Build binary with version info (recommended)
make build

# Quick development build (no version injection)
make dev

# Install to $GOPATH/bin
make install

# Build linux and darwin binaries (amd64, arm64) in bin/; published releases also include windows-amd64
make release

# Clean build artifacts
make clean
```

### Development Utilities

```bash
# Format Go code
make fmt

# Run golangci-lint (version pinned in the Makefile; no install needed)
make lint

# Check for vulnerabilities (requires govulncheck)
make vulncheck

# Show version info without building
make version

# Show all available targets
make help
```

### Build Output

By default, the binary is built to `bin/goarchive` with version information injected:

- Version: on a tagged commit, the tag without its leading `v` (`<version>`, as a published binary
  reports it); otherwise the `Makefile`'s `RELEASE_VERSION`
- Commit: Short git commit hash

## Docker Build

To build the image from a checkout instead of using the published one. Without
`--build-arg VERSION`, the binary reports version `dev`:

```bash
docker build --build-arg VERSION=<version> --build-arg COMMIT=$(git rev-parse --short HEAD) \
  -t goarchive:<version> .
docker run --rm goarchive:<version> --version
```

## Running Tests

See [tests/README.md](tests/README.md) for running every test layer.

## Configuration

After installation, create a configuration file to define your archive jobs.

### 1. Copy the Example Configuration

```bash
cp configs/archiver.yaml.example archiver.yaml
```

### 2. Edit the Configuration

Update the `archiver.yaml` file with your database credentials and archive jobs. Every option is
described in [Configuration](docs/README_CONFIGURATION.md).

### 3. Validate Configuration

```bash
goarchive validate -c archiver.yaml   # or ./goarchive if you did not move it
```

## Troubleshooting

### "go: command not found"

Install Go from https://golang.org/dl/ or use your package manager.

### "cannot find package" during build

Re-run step 2 of [Installation from Source](#2-install-dependencies), or `go mod tidy`.

### Docker build fails

Check that the Docker daemon is running (`docker info`), then retry the build with `--no-cache`.
