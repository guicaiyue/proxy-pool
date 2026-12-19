#!/usr/bin/env bash
# Read-only check that build configuration has a single source of truth.
# Covers: backend/deploy/singbox-tags.txt, frontend/.nvmrc, backend/go.mod,
# frontend/package.json and .github/workflows/ci.yml vs Dockerfile/Makefile.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd -- "$SCRIPT_DIR/../.." && pwd)"
cd "$ROOT_DIR"

TAGS_FILE="backend/deploy/singbox-tags.txt"
DOCKERFILE="backend/deploy/Dockerfile"
MAKEFILE="Makefile"
NVMRC="frontend/.nvmrc"
PKG="frontend/package.json"
GOMOD="backend/go.mod"
CI=".github/workflows/ci.yml"

checks=0
failures=0
pass() { checks=$((checks + 1)); printf 'ok   %s\n' "$*"; }
fail() { checks=$((checks + 1)); failures=$((failures + 1)); printf 'FAIL %s\n' "$*" >&2; }

# ---------------------------------------------------------------- singbox tags
expected_tags=""
if [ ! -f "$TAGS_FILE" ]; then
  fail "$TAGS_FILE: missing"
else
  line_count="$(awk 'END { print NR }' "$TAGS_FILE")"
  raw_tags="$(cat "$TAGS_FILE")"
  if [ -z "$raw_tags" ]; then
    fail "$TAGS_FILE: empty"
  elif [ "$line_count" -ne 1 ]; then
    fail "$TAGS_FILE: expected exactly one line, found $line_count line(s)"
  elif ! [[ "$raw_tags" =~ ^[a-z0-9_]+(,[a-z0-9_]+)*$ ]]; then
    fail "$TAGS_FILE: invalid format '$raw_tags' (expected comma-separated [a-z0-9_]+ terms, no spaces)"
  else
    IFS=',' read -r -a tag_array <<<"$raw_tags"
    declare -A seen_tags=()
    duplicate=""
    for tag in "${tag_array[@]}"; do
      if [ -n "${seen_tags[$tag]:-}" ]; then
        duplicate="$tag"
      fi
      seen_tags[$tag]=1
    done
    if [ -n "$duplicate" ]; then
      fail "$TAGS_FILE: duplicate build tag '$duplicate'"
    else
      expected_tags="$raw_tags"
      pass "$TAGS_FILE: single line, unique tags '$raw_tags'"
    fi
  fi
fi

if grep -Fq "$TAGS_FILE" "$MAKEFILE" 2>/dev/null; then
  pass "$MAKEFILE references $TAGS_FILE"
else
  fail "$MAKEFILE: does not reference $TAGS_FILE"
fi

if [ ! -f "$DOCKERFILE" ]; then
  fail "$DOCKERFILE: missing"
else
  mapfile -t tags_defaults < <(sed -nE 's/^[[:space:]]*ARG[[:space:]]+SINGBOX_TAGS=([^[:space:]]+).*/\1/p' "$DOCKERFILE")
  if [ "${#tags_defaults[@]}" -eq 0 ]; then
    fail "$DOCKERFILE: no default ARG SINGBOX_TAGS=... found"
  else
    tags_default_ok=1
    for value in "${tags_defaults[@]}"; do
      if [ "$value" != "$expected_tags" ]; then
        tags_default_ok=0
        fail "$DOCKERFILE: ARG SINGBOX_TAGS default '$value' != $TAGS_FILE '$expected_tags'"
      fi
    done
    if [ "$tags_default_ok" -eq 1 ] && [ -n "$expected_tags" ]; then
      pass "$DOCKERFILE ARG SINGBOX_TAGS default matches $TAGS_FILE"
    fi
  fi

  build_start="$(grep -inE '^[[:space:]]*FROM[[:space:]].*[[:space:]]AS[[:space:]]+build([[:space:]]|$)' "$DOCKERFILE" | head -n1 | cut -d: -f1 || true)"
  if [ -z "$build_start" ]; then
    fail "$DOCKERFILE: no 'FROM ... AS build' stage found"
  else
    build_end="$(awk -v start="$build_start" 'NR > start && toupper($1) == "FROM" { print NR; exit }' "$DOCKERFILE")"
    if [ -z "$build_end" ]; then
      build_end="$(awk 'END { print NR }' "$DOCKERFILE")"
    fi
    if sed -n "${build_start},${build_end}p" "$DOCKERFILE" | grep -Eq '^[[:space:]]*ARG[[:space:]]+SINGBOX_TAGS([[:space:]]|=|$)'; then
      pass "$DOCKERFILE re-declares ARG SINGBOX_TAGS in the build stage"
    else
      fail "$DOCKERFILE: build stage does not re-declare ARG SINGBOX_TAGS (build arg would be empty)"
    fi
  fi
fi

# ---------------------------------------------------------------- node version
node_expected=""
if [ ! -f "$NVMRC" ]; then
  fail "$NVMRC: missing"
else
  nvmrc_lines="$(awk 'END { print NR }' "$NVMRC")"
  nvmrc_raw="$(tr -d '\r\n' < "$NVMRC")"
  if [ "$nvmrc_lines" -ne 1 ] || ! [[ "$nvmrc_raw" =~ ^[0-9]+$ ]]; then
    fail "$NVMRC: expected a single numeric version line, got '$nvmrc_raw'"
  else
    node_expected="$nvmrc_raw"
    pass "$NVMRC: Node $node_expected"
  fi
fi

if [ -f "$DOCKERFILE" ] && [ -f "$NVMRC" ]; then
  docker_node="$(sed -nE 's/^[[:space:]]*ARG[[:space:]]+NODE_VERSION=([^[:space:]]+).*/\1/p' "$DOCKERFILE" | head -n1)"
  if [ -z "$docker_node" ]; then
    fail "$DOCKERFILE: ARG NODE_VERSION default missing"
  elif [ -n "$node_expected" ] && [ "$docker_node" = "$node_expected" ]; then
    pass "$DOCKERFILE ARG NODE_VERSION=$docker_node matches $NVMRC"
  else
    fail "$DOCKERFILE: ARG NODE_VERSION='$docker_node' != $NVMRC '$node_expected'"
  fi
fi

if [ -f "$CI" ]; then
  if grep -Eq "^[[:space:]]*node-version-file:[[:space:]]*['\"]?frontend/\.nvmrc['\"]?[[:space:]]*$" "$CI"; then
    pass "$CI uses node-version-file: frontend/.nvmrc"
  else
    fail "$CI: missing 'node-version-file: frontend/.nvmrc'"
  fi
else
  fail "$CI: missing"
fi

# ---------------------------------------------------------------- go version
go_expected=""
if [ ! -f "$GOMOD" ]; then
  fail "$GOMOD: missing"
else
  go_directive="$(awk '$1 == "go" { print $2; exit }' "$GOMOD")"
  if ! [[ "$go_directive" =~ ^[0-9]+\.[0-9]+(\.[0-9]+)?$ ]]; then
    fail "$GOMOD: cannot parse go directive '$go_directive'"
  else
    go_expected="$(printf '%s' "$go_directive" | awk -F. '{ print $1 "." $2 }')"
    pass "$GOMOD go directive $go_directive normalized to $go_expected"
  fi
fi

if [ -f "$DOCKERFILE" ] && [ -n "$go_expected" ]; then
  docker_go="$(sed -nE 's/^[[:space:]]*ARG[[:space:]]+GO_VERSION=([^[:space:]]+).*/\1/p' "$DOCKERFILE" | head -n1)"
  if [ -z "$docker_go" ]; then
    fail "$DOCKERFILE: ARG GO_VERSION default missing"
  elif [ "$docker_go" = "$go_expected" ]; then
    pass "$DOCKERFILE ARG GO_VERSION=$docker_go matches $GOMOD"
  else
    fail "$DOCKERFILE: ARG GO_VERSION='$docker_go' != normalized $GOMOD '$go_expected'"
  fi
fi

if [ -f "$CI" ]; then
  if grep -Eq "^[[:space:]]*go-version-file:[[:space:]]*['\"]?backend/go\.mod['\"]?[[:space:]]*$" "$CI"; then
    pass "$CI uses go-version-file: backend/go.mod"
  else
    fail "$CI: missing 'go-version-file: backend/go.mod'"
  fi
fi

# ---------------------------------------------------------------- pnpm version
pnpm_expected=""
if [ ! -f "$PKG" ]; then
  fail "$PKG: missing"
else
  package_manager="$(sed -nE 's/.*"packageManager"[[:space:]]*:[[:space:]]*"([^"]+)".*/\1/p' "$PKG" | head -n1)"
  if [[ "$package_manager" =~ ^pnpm@(.+)$ ]]; then
    pnpm_expected="${BASH_REMATCH[1]}"
    pass "$PKG packageManager pins pnpm@$pnpm_expected"
  else
    fail "$PKG: packageManager not in pnpm@<version> form (got '$package_manager')"
  fi
fi

if [ -f "$CI" ]; then
  pnpm_block="$(awk '
    /uses:[[:space:]]*pnpm\/action-setup@/ {
      inblock = 1
      indent = match($0, /[^ ]/) - 1
      print
      next
    }
    inblock {
      if ($0 ~ /^[[:space:]]*$/) { next }
      cur = match($0, /[^ ]/) - 1
      if (cur <= indent) { inblock = 0; next }
      print
    }
  ' "$CI")"
  if [ -z "$pnpm_block" ]; then
    fail "$CI: pnpm/action-setup step not found"
  elif printf '%s\n' "$pnpm_block" | grep -Eq '^[[:space:]]*package_json_file:'; then
    pnpm_file="$(printf '%s\n' "$pnpm_block" | sed -nE "s/^[[:space:]]*package_json_file:[[:space:]]*['\"]?([^'\"[:space:]]+)['\"]?.*/\1/p" | head -n1)"
    if [ "$pnpm_file" = "frontend/package.json" ]; then
      pass "$CI pnpm/action-setup uses package_json_file: frontend/package.json"
    else
      fail "$CI: pnpm/action-setup package_json_file='$pnpm_file' (expected frontend/package.json)"
    fi
  elif printf '%s\n' "$pnpm_block" | grep -Eq '^[[:space:]]*version:'; then
    pnpm_ci="$(printf '%s\n' "$pnpm_block" | sed -nE "s/^[[:space:]]*version:[[:space:]]*['\"]?([^'\"[:space:]]+)['\"]?.*/\1/p" | head -n1)"
    if [ -n "$pnpm_expected" ] && [ "$pnpm_ci" = "$pnpm_expected" ]; then
      pass "$CI pnpm/action-setup version $pnpm_ci matches $PKG"
    else
      fail "$CI: pnpm/action-setup version='$pnpm_ci' != $PKG '$pnpm_expected'"
    fi
  else
    fail "$CI: pnpm/action-setup must declare version or package_json_file matching $PKG"
  fi
fi

# ---------------------------------------------------------------- workflows / image config
if [ -f ".github/workflows/backend.yml" ] || [ -f ".github/workflows/web.yml" ]; then
  fail ".github/workflows: old backend.yml/web.yml still present (merged into ci.yml)"
else
  pass ".github/workflows: old backend.yml/web.yml removed"
fi

if [ -f "$CI" ]; then
  if grep -Eq '^[[:space:]]*(paths|paths-ignore):' "$CI"; then
    fail "$CI: still contains a paths/paths-ignore filter"
  else
    pass "$CI: no paths/paths-ignore filters"
  fi
else
  fail "$CI: missing"
fi

if [ -f "$DOCKERFILE" ]; then
  if grep -Eq '^[[:space:]]*ARG[[:space:]]+DATE([[:space:]]|=|$)' "$DOCKERFILE"; then
    pass "$DOCKERFILE declares ARG DATE"
  else
    fail "$DOCKERFILE: ARG DATE missing"
  fi
  label_ok=1
  for label in source revision version created; do
    if grep -Fq "org.opencontainers.image.$label" "$DOCKERFILE"; then
      :
    else
      label_ok=0
      fail "$DOCKERFILE: OCI label org.opencontainers.image.$label missing"
    fi
  done
  if [ "$label_ok" -eq 1 ]; then
    pass "$DOCKERFILE has OCI labels source/revision/version/created"
  fi

  # Every current workspace package.json (root + apps/* + packages/*) must be
  # copied individually before `pnpm install` so Docker layer caching works.
  shopt -s nullglob
  workspaces=(frontend/apps/*/package.json frontend/packages/*/package.json)
  shopt -u nullglob
  manifest_fail=0
  if [ -f "frontend/package.json" ]; then
    if grep -Fq 'frontend/package.json' "$DOCKERFILE"; then :; else manifest_fail=1; fail "$DOCKERFILE: does not COPY frontend/package.json"; fi
  fi
  for manifest in "${workspaces[@]}"; do
    rel="${manifest#frontend/}"
    if grep -Fq "COPY frontend/$rel ./$rel" "$DOCKERFILE"; then
      :
    else
      manifest_fail=1
      fail "$DOCKERFILE: does not COPY frontend/$rel -> ./$rel"
    fi
  done
  for extra in frontend/pnpm-lock.yaml frontend/pnpm-workspace.yaml frontend/.npmrc; do
    if [ ! -f "$extra" ]; then
      manifest_fail=1
      fail "$extra: missing from repository"
    elif ! grep -Fq "$extra" "$DOCKERFILE"; then
      manifest_fail=1
      fail "$DOCKERFILE: does not COPY $extra"
    fi
  done
  if [ "$manifest_fail" -eq 0 ]; then
    pass "$DOCKERFILE web stage copies lockfile + $((${#workspaces[@]} + 1)) workspace manifests"
  fi
fi

printf '\n'
if [ "$failures" -ne 0 ]; then
  printf 'check-build-config: FAILED (%d failed, %d checks)\n' "$failures" "$checks" >&2
  exit 1
fi
printf 'check-build-config: ok (%d checks)\n' "$checks"
