SHELL := /bin/bash
GO ?= go
PNPM ?= pnpm
BACKEND := backend
FRONTEND := frontend
# sing-box build tags: uTLS/REALITY (anytls/vless-reality clients), QUIC
# (hysteria/tuic) and WireGuard outbounds. Single source of truth is
# backend/deploy/singbox-tags.txt (Dockerfile defaults and CI mirror it;
# scripts/ci/check-build-config.sh enforces they stay equal). naive outbound
# needs cronet/cgo, so it is intentionally not in the static build.
SINGBOX_TAGS ?= $(shell tr -d '\r\n' < backend/deploy/singbox-tags.txt)
NODE_VERSION ?= $(shell tr -d '\r\n' < $(FRONTEND)/.nvmrc)
GO_VERSION ?= $(shell sed -nE 's/^go ([0-9]+)\.([0-9]+).*/\1.\2/p' $(BACKEND)/go.mod | head -n1)
# Go toolchain the API generator runs under. oapi-codegen's embedded
# flate-compressed spec differs across Go toolchains, so it is pinned to the
# backend/go.mod directive instead of a second hardcoded version (a patch-less
# directive pins the minor version).
GO_TOOLCHAIN ?= go$(shell sed -nE 's/^go ([0-9]+\.[0-9]+)(\.[0-9]+)?.*/\1\2/p' $(BACKEND)/go.mod | head -n1)

# Image build/publish settings (override on the make command line).
IMAGE ?= proxy-pool
TAG ?= dev
VERSION ?= dev
COMMIT ?= $(shell git rev-parse HEAD 2>/dev/null)
DATE ?= $(shell git show -s --format=%cI HEAD 2>/dev/null)
SOURCE_URL ?= https://github.com/guicaiyue/proxy-pool
PLATFORMS ?= linux/amd64
LOAD ?= 1
PUSH ?= 0
EXTRA_TAGS ?=
CACHE_FROM ?=
CACHE_TO ?=
# Local Go module proxy is forwarded into the image build (empty keeps Go's
# default proxy.golang.org); override with `GOPROXY=... make image`.
GOPROXY ?= $(shell go env GOPROXY 2>/dev/null || true)

.PHONY: check check-go check-web check-api gen-api e2e build build-web build-backend clean \
	check-build-config check-skill image image-smoke

check: check-go check-web check-api

check-go:
	cd $(BACKEND) && test -z "$$(gofmt -l .)" && go vet ./... && golangci-lint run && go run ./tools/archtest && go test -race -count=1 -short ./...

check-web:
	cd $(FRONTEND) && $(PNPM) check

# check-api is read-only. The generator writes to stdout and `cmp` reads the
# checked-in file, so local edits are never overwritten and the git index is
# never consulted -- an unstaged-but-correct api/gen/api.gen.go passes.
# CI calls check-go and check-api as separate steps, so it still generates once.
check-api:
	@set -euo pipefail; \
	cd $(BACKEND); \
	if ! GOTOOLCHAIN=$(GO_TOOLCHAIN) go tool oapi-codegen -config api/oapi-codegen.yaml api/openapi.yaml | cmp - api/gen/api.gen.go; then \
		echo "check-api: the generated output does not match api/gen/api.gen.go, or generation failed (see the message above)." >&2; \
		echo "check-api: if the contract change is intended run 'make gen-api'; if backend/api/openapi.yaml is missing or invalid fix it first." >&2; \
		exit 1; \
	fi; \
	echo "check-api: api/gen/api.gen.go matches the generator output (read-only)"

# Regenerate the API types into the working tree.
gen-api:
	cd $(BACKEND) && GOTOOLCHAIN=$(GO_TOOLCHAIN) go tool oapi-codegen -config api/oapi-codegen.yaml -o api/gen/api.gen.go api/openapi.yaml

e2e:
	cd $(BACKEND) && CGO_ENABLED=1 go test -tags e2e -race -count=1 -timeout 120s ./tests/e2e

build-web:
	cd $(FRONTEND) && $(PNPM) install --frozen-lockfile && $(PNPM) build:web

build-backend:
	cd $(BACKEND) && CGO_ENABLED=0 go build -trimpath -tags "$(SINGBOX_TAGS)" -o bin/poold ./cmd/poold

build: build-web
	rm -rf $(BACKEND)/internal/web/dist
	mkdir -p $(BACKEND)/internal/web/dist
	cp -R $(FRONTEND)/apps/console/dist/. $(BACKEND)/internal/web/dist/
	touch $(BACKEND)/internal/web/dist/.gitkeep
	$(MAKE) build-backend

clean:
	rm -rf $(BACKEND)/bin $(BACKEND)/internal/web/dist
	mkdir -p $(BACKEND)/internal/web/dist
	touch $(BACKEND)/internal/web/dist/.gitkeep

# Verify build configuration has a single source (read-only).
check-build-config:
	bash scripts/ci/check-build-config.sh

# Agent skill regression tests (scripts/ci/test_skill_pp.py).
check-skill:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ci/test_skill_pp.py

# Build a local image from the repository root (Dockerfile in backend/deploy).
# PUSH=1 pushes instead of loading; LOAD=1 requires a single platform.
image:
	@set -euo pipefail; \
	if [ "$(PUSH)" = "1" ] && [ "$(LOAD)" = "1" ]; then \
		echo "error: PUSH=1 and LOAD=1 cannot be used together" >&2; exit 1; \
	fi; \
	if [ -z "$(IMAGE)" ] || [ -z "$(TAG)" ]; then \
		echo "error: IMAGE and TAG must be non-empty" >&2; exit 1; \
	fi; \
	if [ -z "$(COMMIT)" ]; then \
		echo "error: COMMIT is empty (run in a git checkout or pass COMMIT=<40-char sha>)" >&2; exit 1; \
	fi; \
	if [ -z "$(DATE)" ]; then \
		echo "error: DATE is empty (run in a git checkout or pass DATE=<commit date>)" >&2; exit 1; \
	fi; \
	if [ "$(LOAD)" = "1" ]; then \
		case "$(PLATFORMS)" in *,*) echo "error: LOAD=1 does not support multiple platforms ($(PLATFORMS)); use a single PLATFORMS value or PUSH=1" >&2; exit 1;; esac; \
	fi; \
	args=(buildx build -f backend/deploy/Dockerfile -t "$(IMAGE):$(TAG)"); \
	for t in $(EXTRA_TAGS); do args+=(-t "$(IMAGE):$$t"); done; \
	args+=(--platform "$(PLATFORMS)"); \
	args+=(--build-arg "VERSION=$(VERSION)" --build-arg "COMMIT=$(COMMIT)" --build-arg "DATE=$(DATE)" --build-arg "SOURCE_URL=$(SOURCE_URL)" --build-arg "NODE_VERSION=$(NODE_VERSION)" --build-arg "GO_VERSION=$(GO_VERSION)" --build-arg "SINGBOX_TAGS=$(SINGBOX_TAGS)" --build-arg "GOPROXY=$(GOPROXY)"); \
	if [ -n "$(CACHE_FROM)" ]; then args+=(--cache-from "$(CACHE_FROM)"); fi; \
	if [ -n "$(CACHE_TO)" ]; then args+=(--cache-to "$(CACHE_TO)"); fi; \
	args+=(--provenance=false --sbom=false); \
	if [ "$(PUSH)" = "1" ]; then args+=(--push); elif [ "$(LOAD)" = "1" ]; then args+=(--load); fi; \
	args+=(.); \
	printf '+ docker'; for a in "$${args[@]}"; do printf ' %q' "$$a"; done; printf '\n'; \
	docker "$${args[@]}"

# Exercise the locally built image (health/auth/version/OCI labels).
image-smoke:
	IMAGE="$(IMAGE):$(TAG)" VERSION="$(VERSION)" COMMIT="$(COMMIT)" DATE="$(DATE)" SOURCE_URL="$(SOURCE_URL)" bash scripts/ci/image-smoke.sh
