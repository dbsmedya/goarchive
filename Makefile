# MySQL Archiver - Build Configuration
# Edit VERSION below when releasing a new version

# Version configuration - EDIT RELEASE_VERSION below when releasing
# Or override per-build with: make build VERSION=1.2.3
RELEASE_VERSION := 3.1.0-beta.2
# Use the exact git tag when building from a tagged release commit, without its
# leading v, so a tagged build reports what a published binary reports; otherwise
# fall back to the pinned RELEASE_VERSION above.
VERSION := $(patsubst v%,%,$(shell git describe --tags --exact-match 2>/dev/null || echo "$(RELEASE_VERSION)"))

# Git commit hash (auto-detected, or 'unknown' if not in git repo)
COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")

# Build time (auto-detected)
BUILD_TIME := $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")

# Binary name
BINARY_NAME := goarchive

# Package path for ldflags
PACKAGE_PATH := github.com/dbsmedya/goarchive/v3/cmd/goarchive/cmd

# Linker flags for version injection
LDFLAGS := -X '$(PACKAGE_PATH).Version=$(VERSION)' \
           -X '$(PACKAGE_PATH).Commit=$(COMMIT)'

# Go build flags
GOFLAGS := -trimpath

# Go release: exactly the one go.mod's toolchain line pins, for every recipe and every
# script a recipe runs (the gate included). A GOTOOLCHAIN from the caller does not override it.
GO_MOD := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))go.mod
GO_TOOLCHAIN := $(shell sed -n 's/^toolchain //p' '$(GO_MOD)')
ifeq ($(strip $(GO_TOOLCHAIN)),)
$(error go.mod has no toolchain line; the Makefile builds only with the release it pins)
endif
override GOTOOLCHAIN := $(GO_TOOLCHAIN)
export GOTOOLCHAIN

# Default target
.PHONY: all
all: build

# Build the binary with version info
.PHONY: build
build:
	@echo "Building $(BINARY_NAME) version $(VERSION) (commit: $(COMMIT))..."
	go build $(GOFLAGS) -ldflags "$(LDFLAGS)" -o bin/$(BINARY_NAME) ./cmd/goarchive
	@echo "Build complete: bin/$(BINARY_NAME)"

# Install to $GOPATH/bin
.PHONY: install
install:
	@echo "Installing $(BINARY_NAME) version $(VERSION)..."
	go install $(GOFLAGS) -ldflags "$(LDFLAGS)" ./cmd/goarchive

# Run all tests (excludes integration tests)
.PHONY: test
test:
	go test -v ./...

# Run unit tests only (excludes integration tests), with race detection
.PHONY: test-unit
test-unit:
	go test -v -short -race ./...

# Clean build artifacts
.PHONY: clean
clean:
	rm -rf bin/
	go clean ./...

# Show version info without building
.PHONY: version
version:
	@echo "Version: $(VERSION)"
	@echo "Commit:  $(COMMIT)"
	@echo "Package: $(PACKAGE_PATH)"
	@echo "Go:      $$(go version)"

# New Tagging target
.PHONY: tag
tag:
	@if [ -z "$(V)" ]; then echo "Error: V is not set. Use 'make tag V=1.0.0'"; exit 1; fi
	@if [ -n "$$(git status --short)" ]; then echo "Error: Working directory is dirty. Commit first."; exit 1; fi
	git tag -a v$(V) -m "Release version $(V)"
	@echo "Tagged v$(V). Now run 'make release' to build binaries."

# Build for multiple platforms (release builds)
.PHONY: release
release: clean
	@echo "Building release binaries for version $(VERSION)..."
	# Linux AMD64
	GOOS=linux GOARCH=amd64 go build $(GOFLAGS) -ldflags "$(LDFLAGS) -s -w" \
		-o bin/$(BINARY_NAME)-$(VERSION)-linux-amd64 ./cmd/goarchive
	# Linux ARM64
	GOOS=linux GOARCH=arm64 go build $(GOFLAGS) -ldflags "$(LDFLAGS) -s -w" \
		-o bin/$(BINARY_NAME)-$(VERSION)-linux-arm64 ./cmd/goarchive
	# Darwin AMD64
	GOOS=darwin GOARCH=amd64 go build $(GOFLAGS) -ldflags "$(LDFLAGS) -s -w" \
		-o bin/$(BINARY_NAME)-$(VERSION)-darwin-amd64 ./cmd/goarchive
	# Darwin ARM64
	GOOS=darwin GOARCH=arm64 go build $(GOFLAGS) -ldflags "$(LDFLAGS) -s -w" \
		-o bin/$(BINARY_NAME)-$(VERSION)-darwin-arm64 ./cmd/goarchive
	@echo "Release binaries built in bin/"

# Development build (no version injection, faster)
.PHONY: dev
dev:
	go build -o bin/$(BINARY_NAME) ./cmd/goarchive

# Format code (write changes)
.PHONY: fmt
fmt:
	gofmt -w .

# Check formatting (CI style - fails if unformatted)
.PHONY: fmt-check
fmt-check:
	@if [ -n "$$(gofmt -l .)" ]; then \
		echo "The following files are not formatted:"; \
		gofmt -l .; \
		exit 1; \
	fi; \
	echo "All files are properly formatted"

# Run go vet (CI version - basic checks)
.PHONY: vet
vet:
	go vet ./...

# Run go vet with all checks (stricter)
.PHONY: vet-all
vet-all:
	go vet -all ./...

# Run linter at a pinned version (no local install needed)
GOLANGCI_LINT_VERSION := v2.11.4
.PHONY: lint
lint:
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...

# Run the gate's non-database stages, in gate order, plus build. This is what CI runs.
.PHONY: check
check: fmt-check vet lint consumer-policy deadcode test-unit build
	@echo "All checks passed!"

# Full CI pipeline simulation
.PHONY: github-release
github-release: clean check
	@echo "Building release binaries..."
	$(MAKE) release
	@echo ""
	@echo "✅ All CI checks passed and release binaries built!"
	@echo "Binaries available in: bin/"

# Check for vulnerabilities (requires govulncheck)
.PHONY: vulncheck
vulncheck:
	govulncheck ./...

# Dead-code guard version (golang.org/x/tools/cmd/deadcode)
DEADCODE_VERSION := v0.48.0

# Fail if the production binary carries unreachable functions
.PHONY: deadcode
deadcode: ## Fail if the production binary carries unreachable functions
	@out=$$(go run golang.org/x/tools/cmd/deadcode@$(DEADCODE_VERSION) ./cmd/goarchive) || { \
		echo "deadcode: tool execution failed (exit $$?)"; exit 1; }; \
	if [ -n "$$out" ]; then \
		echo "$$out"; \
		echo "deadcode: production-unreachable functions found (see issue #9)"; \
		exit 1; \
	fi; \
	echo "deadcode: clean"

.PHONY: consumer-policy
consumer-policy: ## Enforce production-query and unit wire-format boundaries
	@go test ./tests/harness/ -run '^TestConsumerPolicy' -count=1 \
		&& echo "consumer-policy: clean"

# Run the integration tests against the local test estate (db1 source, db2 destination).
# Load the estate's connection settings first: set -a; source tests/.env; set +a
# With TOPOLOGY=group (the environment or the command line, and tests/.env.group loaded) the packages run one at a time, as
# tests/README.md, The group estate, says they must: the group tests change state every package writes to.
.PHONY: test-integration
test-integration:
	@if [ -z "$$TEST_SOURCE_HOST" ] || [ -z "$$TEST_DEST_HOST" ]; then \
		echo "test-integration requires a loaded environment. Run 'set -a; source tests/.env$(if $(filter group,$(TOPOLOGY)),.group); set +a'"; exit 2; \
	fi
ifeq ($(TOPOLOGY),group)
	go test -p 1 -tags=integration ./internal/... ./cmd/... -count=1
else
	go test -tags=integration ./internal/... ./cmd/... -count=1
endif

# The environment matrix (tests/envmatrix, M7-8): the integration suites under one changed
# MySQL environment at a time, on throwaway containers. ROWS="a b" runs some rows only.
.PHONY: env-matrix
env-matrix:
	tests/envmatrix/run-matrix.sh $(ROWS)

# The test estate has two topologies: plain (db1 to db3, the default) and group (a Group Replication
# primary, two more members, a plain destination and an asynchronous replica; tests/README.md -> The group
# estate). TOPOLOGY=group selects the second for the four targets below, for the E2E harness's setup and
# for the runners. tests/scripts/estate.sh does the work, and refuses to bring one estate up while the
# other is running.
TOPOLOGY ?= plain
export TOPOLOGY

# Start test databases (Docker)
.PHONY: test-up
test-up:
	@echo "Starting test databases with Docker ($(TOPOLOGY) estate)..."
	@bash tests/scripts/estate.sh up
	@echo ""
	@echo "Wait for the databases to be ready. If the estate is empty, seed Sakila first."
	@echo "  TOPOLOGY=$(TOPOLOGY) bash tests/scripts/run-tests.sh --setup --skip-docker"
	@echo "Load the environment in your shell before running integration tests."
	@echo "  set -a; source tests/.env$(if $(filter group,$(TOPOLOGY)),.group); set +a"
	@echo "  make test-integration TOPOLOGY=$(TOPOLOGY)"

# Stop test databases (their data volumes are kept)
.PHONY: test-down
test-down:
	@echo "Stopping test databases ($(TOPOLOGY) estate)..."
	@bash tests/scripts/estate.sh down

# Show test database status
.PHONY: test-status
test-status:
	@echo "Test database status ($(TOPOLOGY) estate):"
	@bash tests/scripts/estate.sh status

# Destroy and rebuild the test databases from scratch. Use when a killed test run
# has left orphaned state that `test-down` cannot clear — `test-down` stops the
# containers but the data lives in a Docker named volume and survives.
#
# The `-v` is the whole point: it removes the db1_data/db2_data/db3_data volumes.
# (Before 2026-07-28 the datadir was a host bind mount and this target used
# `rm -rf tests/docker_files/dbdata`. See tests/compose.yml for why it moved.)
.PHONY: test-reset
test-reset:
	@rm -f tests/.e2e-ready
	@echo "Destroying test database state ($(TOPOLOGY) estate)..."
	@bash tests/scripts/estate.sh reset
	@echo "Containers restarted with empty data directories."
	@echo "Once the databases are ready, reload Sakila without another reset."
	@echo "  TOPOLOGY=$(TOPOLOGY) bash tests/scripts/run-tests.sh --setup --skip-docker"

# The whole E2E procedure, in the only order that is correct. Use this one.
# Slow by design: it destroys the estate, rebuilds it, then runs. On either estate (TOPOLOGY=group
# for the group's): the configs take their ports from the estate's env file.
.PHONY: e2e
e2e:
	@$(MAKE) test-reset
	@$(MAKE) e2e-setup
	@$(MAKE) e2e-tests-must-run-after-setup

# The bare test run. Named for its precondition: it refuses unless `make e2e-setup`
# seeded the estate, so a run starts from rebuilt containers and inherits no
# MySQL-level state. Each test reloads Sakila itself (reset_source_database in
# tests/e2e/lib/estate.sh; measured in tests/scripts/require-e2e-seed.sh's header).
.PHONY: e2e-tests-must-run-after-setup
e2e-tests-must-run-after-setup:
	@bash tests/scripts/require-e2e-seed.sh
	@bash tests/scripts/run-tests.sh --sakila --skip-docker

# Bootstrap the estate: docker up, Sakila load, schema dump, archive schema.
# Seeds only — it does not run any test. Writes the marker the E2E targets
# require.
.PHONY: e2e-setup
e2e-setup:
	@rm -f tests/.e2e-ready
	@bash tests/scripts/run-tests.sh --setup
	@touch tests/.e2e-ready

# Run the validation-demonstration tests (02, 10, 11, 12, 18, 19). These are EXPECTED to
# fail validation with documented error categories -- success here means the
# failures still match the documented expectations (tests/e2e/validation/README.md).
.PHONY: e2e-examples
e2e-examples:
	@bash tests/scripts/require-e2e-seed.sh
	@bash tests/scripts/run-tests.sh --sakila-examples --skip-docker

# Refuse to proceed against a dead test estate. A killed run leaves the
# containers Exited (137), and every later step then fails with "Can't connect
# to MySQL server" -- indistinguishable from a real failure.
.PHONY: require-estate
require-estate:
	@bash tests/scripts/require-containers-up.sh

# THE FULL VERIFICATION GATE, in the only order that is correct. Use this one.
#
# The ordering, the per-stage exit-code checks and the closing summary all live
# in the script -- see its header for why they cannot safely live in recipe
# lines here (short version: `cmd | tee` returns tee's status, so collecting
# output in make would hide a failing stage).
#
# Requires credentials: set -a; source tests/.env; set +a
.PHONY: gate
gate:
	@bash tests/scripts/run-gate.sh

# Help target
.PHONY: help
help:
	@echo "MySQL Archiver - Build Targets"
	@echo ""
	@echo "  make build              - Build binary with version info (bin/goarchive)"
	@echo "  make install            - Install to \$$GOPATH/bin"
	@echo "  make dev                - Quick dev build (no version injection)"
	@echo "  make test               - Run all tests"
	@echo "  make test-unit          - Run unit tests only, with race detection"
	@echo "  make test-integration   - Run integration tests on a seeded estate with its environment loaded"
	@echo "  make check              - Run what CI runs (fmt-check, vet, lint, consumer-policy, deadcode, test-unit, build)"
	@echo "  make github-release     - Full CI pipeline + release build"
	@echo "  make vet                - Run go vet (CI style)"
	@echo "  make vet-all            - Run go vet with all checks (stricter)"
	@echo "  make lint               - Run golangci-lint $(GOLANGCI_LINT_VERSION)"
	@echo "  make fmt                - Format Go code"
	@echo "  make fmt-check          - Check formatting (CI style)"
	@echo "  make release            - Build binaries for all platforms"
	@echo "  make clean              - Remove build artifacts"
	@echo "  make version            - Show current version settings"
	@echo "  make test-up            - Start test databases (Docker)"
	@echo "  make test-down          - Stop test databases"
	@echo "  make test-status        - Show test database status"
	@echo "  make test-reset         - Destroy and rebuild test DBs (clears orphaned state)"
	@echo "                            (these four take TOPOLOGY=group: the Group Replication estate, tests/README.md)"
	@echo "  make e2e                - Full E2E: test-reset, e2e-setup, then the tests. USE THIS"
	@echo "  make e2e-setup          - Step 2 only: bootstrap docker + Sakila and seed the estate"
	@echo "  make e2e-tests-must-run-after-setup - Step 3 only: the tests (refuses unless seeded)"
	@echo "  make e2e-examples       - Validation demos 02, 10, 11, 12, 18, 19 (validate must fail)"
	@echo "  make gate               - THE FULL VERIFICATION GATE, in the correct order. USE THIS"
	@echo "  make require-estate     - Fail early if the test databases are unreachable"
	@echo "  make help               - Show this help"
	@echo ""
	@echo "Integration tests on a new plain estate"
	@echo "  1. test -f tests/.env || cp tests/dot.env tests/.env"
	@echo "  2. make test-up             # Wait for the databases to be ready."
	@echo "  3. bash tests/scripts/run-tests.sh --setup --skip-docker"
	@echo "  4. set -a; source tests/.env; set +a"
	@echo "  5. make test-integration"
	@echo "  6. make test-down           # Stop databases when done."
	@echo ""
	@echo "Current version: $(VERSION) ($(COMMIT))"
