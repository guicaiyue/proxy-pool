#!/usr/bin/env bash
# Smoke-test a locally built proxy-pool image:
#   - starts it with the production-like read-only/non-root constraints
#   - polls /healthz, checks /readyz, auth (401 without token, 200 with token)
#   - checks `poold --version` and OCI image labels
# Inputs (environment): IMAGE (repo:tag), VERSION, COMMIT, DATE, SOURCE_URL.
# Never prints the admin token.
set -Eeuo pipefail

IMAGE="${IMAGE:-}"
VERSION="${VERSION:-}"
COMMIT="${COMMIT:-}"
DATE="${DATE:-}"
SOURCE_URL="${SOURCE_URL:-}"

CONTAINER=""
VOLUME=""
WORKDIR=""

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if [ -n "$CONTAINER" ]; then
    docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
    CONTAINER=""
  fi
  if [ -n "$VOLUME" ]; then
    docker volume rm -f "$VOLUME" >/dev/null 2>&1 || true
    VOLUME=""
  fi
  if [ -n "$WORKDIR" ]; then
    rm -rf "$WORKDIR" 2>/dev/null || true
    WORKDIR=""
  fi
  exit "$rc"
}
trap cleanup EXIT INT TERM

fail() {
  echo "image-smoke: FAIL: $*" >&2
  exit 1
}

for required in IMAGE VERSION COMMIT DATE; do
  if [ -z "${!required:-}" ]; then
    fail "missing required input: $required (set via environment or 'make image-smoke')"
  fi
done

command -v docker >/dev/null 2>&1 || fail "docker CLI not found in PATH"
command -v curl >/dev/null 2>&1 || fail "curl not found in PATH"
if ! docker info >/dev/null 2>&1; then
  fail "Docker daemon is not reachable"
fi
if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  fail "local image '$IMAGE' not found; build it first with 'make image'"
fi

if command -v openssl >/dev/null 2>&1; then
  TOKEN="$(openssl rand -hex 32)"
else
  TOKEN="$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')"
fi
[ -n "$TOKEN" ] || fail "could not generate admin token"

random_hex() {
  od -An -N4 -tx1 /dev/urandom | tr -d ' \n'
}

CONTAINER="proxy-pool-smoke-$$-$(random_hex)"
VOLUME="proxy-pool-smoke-data-$$-$(random_hex)"
WORKDIR="$(mktemp -d)"

docker volume create "$VOLUME" >/dev/null

echo "image-smoke: starting $IMAGE (container $CONTAINER)"
CONTAINER_ID="$(docker run -d --name "$CONTAINER" \
  --read-only \
  --tmpfs /tmp \
  --cap-drop ALL \
  --security-opt no-new-privileges:true \
  --user 65532:65532 \
  -e POOL_ADMIN_TOKEN="$TOKEN" \
  -v "$VOLUME:/data" \
  -p 127.0.0.1::8080 \
  "$IMAGE")"

PORT_LINE="$(docker port "$CONTAINER_ID" 8080/tcp | head -n1 || true)"
HOST_PORT="${PORT_LINE##*:}"
if ! [[ "$HOST_PORT" =~ ^[0-9]+$ ]]; then
  docker logs "$CONTAINER_ID" >&2 || true
  fail "could not determine published host port (got '$PORT_LINE')"
fi
BASE_URL="http://127.0.0.1:${HOST_PORT}"

http_code() {
  # $1 = curl arg for authorization header (empty for none), $2 = path
  local auth_header="$1" path="$2"
  if [ -n "$auth_header" ]; then
    curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
      -H "Authorization: ${auth_header}" "${BASE_URL}${path}" 2>/dev/null || true
  else
    curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
      "${BASE_URL}${path}" 2>/dev/null || true
  fi
}

echo "image-smoke: waiting for /healthz on 127.0.0.1:${HOST_PORT} (up to 30s)"
DEADLINE=$((SECONDS + 30))
HEALTHY=0
while [ "$SECONDS" -lt "$DEADLINE" ]; do
  RUNNING="$(docker inspect -f '{{.State.Running}}' "$CONTAINER_ID" 2>/dev/null || echo false)"
  if [ "$RUNNING" != "true" ]; then
    echo "image-smoke: container exited during startup; logs:" >&2
    docker logs "$CONTAINER_ID" >&2 || true
    fail "container did not stay running"
  fi
  CODE="$(http_code "" /healthz)"
  if [ "$CODE" = "200" ]; then
    HEALTHY=1
    break
  fi
  sleep 0.5
done
if [ "$HEALTHY" -ne 1 ]; then
  echo "image-smoke: container logs:" >&2
  docker logs "$CONTAINER_ID" >&2 || true
  fail "/healthz did not return 200 within 30s"
fi
echo "image-smoke: /healthz -> 200"

CODE="$(http_code "" /readyz)"
[ "$CODE" = "200" ] || fail "/readyz expected 200, got '$CODE'"
echo "image-smoke: /readyz -> 200"

CODE="$(http_code "" /api/v1/status)"
[ "$CODE" = "401" ] || fail "/api/v1/status without token expected 401, got '$CODE'"
echo "image-smoke: /api/v1/status (no auth) -> 401"

CODE="$(http_code "Bearer ${TOKEN}" /api/v1/status)"
[ "$CODE" = "200" ] || fail "/api/v1/status with token expected 200, got '$CODE'"
echo "image-smoke: /api/v1/status (bearer) -> 200"

VERSION_OUTPUT="$(docker run --rm "$IMAGE" --version 2>&1)"
EXPECTED_VERSION_PREFIX="poold ${VERSION} (commit ${COMMIT},"
if ! printf '%s\n' "$VERSION_OUTPUT" | grep -Fq "$EXPECTED_VERSION_PREFIX"; then
  fail "--version output '$VERSION_OUTPUT' does not contain 'poold ${VERSION} (commit ${COMMIT},'"
fi
echo "image-smoke: --version ok: $VERSION_OUTPUT"

label_value() {
  docker image inspect "$IMAGE" --format "{{ index .Config.Labels \"org.opencontainers.image.$1\" }}"
}

GOT="$(label_value version)"
[ "$GOT" = "$VERSION" ] || fail "label org.opencontainers.image.version='$GOT', expected '$VERSION'"
GOT="$(label_value revision)"
[ "$GOT" = "$COMMIT" ] || fail "label org.opencontainers.image.revision='$GOT', expected '$COMMIT'"
GOT="$(label_value created)"
[ "$GOT" = "$DATE" ] || fail "label org.opencontainers.image.created='$GOT', expected '$DATE'"
if [ -n "$SOURCE_URL" ]; then
  GOT="$(label_value source)"
  [ "$GOT" = "$SOURCE_URL" ] || fail "label org.opencontainers.image.source='$GOT', expected '$SOURCE_URL'"
  echo "image-smoke: OCI labels ok (version/revision/created/source)"
else
  echo "image-smoke: SOURCE_URL empty; skipping org.opencontainers.image.source assertion"
  echo "image-smoke: OCI labels ok (version/revision/created; source skipped)"
fi

echo "image-smoke: ok $IMAGE"
