# syntax=docker/dockerfile:1
#
# Multi-stage build for poold. Build context is the repository root:
#   docker build -f backend/deploy/Dockerfile -t proxy-pool:dev .
# The final image is distroless/static (no shell, no libc) running as nonroot
# with a statically linked Go binary and the embedded frontend.
#
# Defaults below mirror the single sources in the repository
# (frontend/.nvmrc, backend/go.mod, backend/deploy/singbox-tags.txt); the
# Makefile `image` target passes them explicitly as build args and
# scripts/ci/check-build-config.sh keeps the defaults in sync.

ARG NODE_VERSION=24
ARG GO_VERSION=1.26
ARG SINGBOX_TAGS=with_quic,with_utls,with_wireguard

# ---- 1. Frontend: pnpm build -> frontend/apps/console/dist ----
FROM node:${NODE_VERSION}-bookworm-slim AS web
ENV COREPACK_ENABLE_DOWNLOAD_PROMPT=0 CI=true
WORKDIR /src/frontend
# Copy the lockfile and every workspace manifest first so the install layer is
# cached independently of application sources.
COPY frontend/package.json frontend/pnpm-lock.yaml frontend/pnpm-workspace.yaml frontend/.npmrc ./
COPY frontend/apps/console/package.json ./apps/console/package.json
COPY frontend/packages/api-client/package.json ./packages/api-client/package.json
COPY frontend/packages/config/package.json ./packages/config/package.json
COPY frontend/packages/ui/package.json ./packages/ui/package.json
RUN corepack enable
RUN pnpm install --frozen-lockfile
COPY frontend/ ./
RUN pnpm build:web

# ---- 2. Backend: embed the built frontend and compile statically ----
FROM golang:${GO_VERSION}-bookworm AS build
ARG VERSION=dev
ARG COMMIT=
ARG DATE=
ARG SOURCE_URL=https://github.com/guicaiyue/proxy-pool
ARG TARGETOS=linux
ARG TARGETARCH=amd64
# Redeclare so the build stage actually sees the value (global ARGs before the
# first FROM are only available to FROM lines unless re-declared here).
ARG SINGBOX_TAGS
# Optional module proxy override (empty keeps Go's default proxy.golang.org).
ARG GOPROXY=
WORKDIR /src/backend
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/*
COPY backend/go.mod backend/go.sum ./
RUN go mod download
COPY backend/ ./
# Replace the checked-in dist placeholder (.gitkeep) with the built console.
RUN rm -rf ./internal/web/dist && mkdir -p ./internal/web/dist
COPY --from=web /src/frontend/apps/console/dist/ ./internal/web/dist/
RUN set -eux; \
    FILE_TAGS="$(tr -d '\r\n' < ./deploy/singbox-tags.txt)"; \
    if [ -z "$FILE_TAGS" ]; then echo "error: backend/deploy/singbox-tags.txt is empty" >&2; exit 1; fi; \
    TAGS="${SINGBOX_TAGS:-}"; \
    if [ -n "$TAGS" ] && [ "$TAGS" != "$FILE_TAGS" ]; then \
      echo "error: SINGBOX_TAGS build arg '$TAGS' != backend/deploy/singbox-tags.txt '$FILE_TAGS'" >&2; exit 1; \
    fi; \
    TAGS="${TAGS:-$FILE_TAGS}"; \
    echo "sing-box build tags: $TAGS"; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -tags "$TAGS" \
      -ldflags "-s -w -X github.com/guicaiyue/proxy-pool/backend/internal/buildinfo.Version=${VERSION} -X github.com/guicaiyue/proxy-pool/backend/internal/buildinfo.Commit=${COMMIT} -X github.com/guicaiyue/proxy-pool/backend/internal/buildinfo.Date=${DATE}" \
      -o /out/poold ./cmd/poold
# /data is created with the nonroot owner so a fresh named volume inherits it.
RUN mkdir -p /out/data && chown 65532:65532 /out/data

# ---- 3. Runtime: distroless static, ca-certs, tzdata, nonroot ----
FROM gcr.io/distroless/static-debian12:nonroot
# Re-declare in the final stage so the OCI labels below see the real values.
ARG VERSION=dev
ARG COMMIT=
ARG DATE=
ARG SOURCE_URL=https://github.com/guicaiyue/proxy-pool
LABEL org.opencontainers.image.source="${SOURCE_URL}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.created="${DATE}"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=build /out/poold /usr/local/bin/poold
COPY --from=build --chown=65532:65532 /out/data /data
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    TZ=UTC \
    POOL_LISTEN_ADDR=0.0.0.0:8080 \
    POOL_DATA_DIR=/data \
    POOL_LOG_LEVEL=info
WORKDIR /data
USER nonroot:nonroot
VOLUME ["/data"]
EXPOSE 8080
# `poold -healthcheck` performs GET /healthz locally; no shell/curl needed.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["/usr/local/bin/poold", "-healthcheck"]
ENTRYPOINT ["/usr/local/bin/poold"]
