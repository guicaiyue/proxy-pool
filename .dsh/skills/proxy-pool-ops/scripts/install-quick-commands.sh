#!/usr/bin/env bash
# Install the proxy-pool quick commands as symlinks to the single scripts/pp.
# It never copies the implementation and never edits shell rc files or config.
set -euo pipefail

SELF="$(readlink -f "${BASH_SOURCE[0]}")"
SCRIPT_DIR="$(dirname "$SELF")"
PP="$SCRIPT_DIR/pp"

NAMES=(
  pp
  pp-status
  pp-nodes
  pp-node
  pp-node-probe
  pp-node-profile
  pp-chains
  pp-chain
  pp-chain-add
  pp-chain-probe
  pp-chain-candidates
  pp-ports
  pp-port
  pp-port-add
  pp-port-probe
  pp-port-candidates
  pp-categories
  pp-operation
)

usage() {
  cat <<'EOF'
Usage: install-quick-commands.sh [--dir DIR] [--uninstall] [-h|--help]

Create symlinks for the proxy-pool quick commands in DIR
(default: $HOME/.local/bin). Every link points at this skill's single
scripts/pp; no implementation is copied.

Options:
  --dir DIR      Link directory (default: $HOME/.local/bin)
  --uninstall    Remove only symlinks that point at this skill's pp
  -h, --help     Show this help

This script does not modify shell rc files, tokens, or configuration.
Ensure DIR is on PATH after installing, for example:
  export PATH="$HOME/.local/bin:$PATH"
EOF
}

die() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}

TARGET_DIR=""
UNINSTALL=0

while [ $# -gt 0 ]; do
  case "$1" in
    --dir)
      [ $# -ge 2 ] || die "--dir requires a value"
      [ -n "$2" ] || die "--dir requires a non-empty value"
      TARGET_DIR="$2"
      shift 2
      ;;
    --dir=*)
      TARGET_DIR="${1#--dir=}"
      [ -n "$TARGET_DIR" ] || die "--dir requires a non-empty value"
      shift
      ;;
    --uninstall)
      UNINSTALL=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      printf 'error: unknown argument: %s\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [ -z "$TARGET_DIR" ]; then
  if [ -z "${HOME:-}" ]; then
    die "cannot determine a target directory; use --dir DIR"
  fi
  TARGET_DIR="$HOME/.local/bin"
fi

[ -f "$PP" ] || die "cannot find pp next to this installer: $PP"

if [ "$UNINSTALL" -eq 1 ]; then
  removed=0
  skipped=0
  for name in "${NAMES[@]}"; do
    dest="$TARGET_DIR/$name"
    if [ -L "$dest" ]; then
      target="$(readlink -f "$dest" 2>/dev/null || true)"
      if [ "$target" = "$PP" ]; then
        rm -f "$dest"
        printf 'removed %s\n' "$dest"
        removed=$((removed + 1))
      else
        printf 'skip %s (symlink points elsewhere)\n' "$dest" >&2
        skipped=$((skipped + 1))
      fi
    elif [ -e "$dest" ]; then
      printf 'skip %s (not a symlink)\n' "$dest" >&2
      skipped=$((skipped + 1))
    fi
  done
  printf 'removed %d link(s); skipped %d\n' "$removed" "$skipped"
  exit 0
fi

mkdir -p "$TARGET_DIR"

conflicts=0
for name in "${NAMES[@]}"; do
  dest="$TARGET_DIR/$name"
  if [ -L "$dest" ]; then
    target="$(readlink -f "$dest" 2>/dev/null || true)"
    if [ "$target" = "$PP" ]; then
      continue
    fi
    printf 'error: %s already exists and points to %s (not this pp)\n' "$dest" "${target:-<unresolvable>}" >&2
    conflicts=$((conflicts + 1))
  elif [ -e "$dest" ]; then
    printf 'error: %s already exists and is not a symlink\n' "$dest" >&2
    conflicts=$((conflicts + 1))
  fi
done

if [ "$conflicts" -ne 0 ]; then
  die "refusing to overwrite existing paths; nothing was changed"
fi

created=0
kept=0
for name in "${NAMES[@]}"; do
  dest="$TARGET_DIR/$name"
  if [ -L "$dest" ]; then
    kept=$((kept + 1))
  else
    ln -s "$PP" "$dest"
    created=$((created + 1))
  fi
done

printf 'installed %d quick command(s) in %s (%d already present)\n' "$created" "$TARGET_DIR" "$kept"

case ":${PATH:-}:" in
  *":$TARGET_DIR:"*) ;;
  *) printf 'ensure this directory is on PATH: export PATH="%s:$PATH"\n' "$TARGET_DIR" ;;
esac
