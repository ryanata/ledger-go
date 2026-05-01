#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <spec.tla> [config.cfg]" >&2
  exit 2
fi
SPEC="$1"
CFG="${2:-}"

if ! command -v java >/dev/null; then
  echo "java not found; install OpenJDK 11+ to run TLC" >&2
  exit 1
fi

TLA_TOOLS_JAR="${TLA_TOOLS_JAR:-$HOME/.local/share/tla2tools.jar}"
if [[ ! -f "$TLA_TOOLS_JAR" ]]; then
  mkdir -p "$(dirname "$TLA_TOOLS_JAR")"
  echo "downloading tla2tools.jar -> $TLA_TOOLS_JAR" >&2
  curl -sSLf -o "$TLA_TOOLS_JAR" \
    https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
fi

cd "$(dirname "$SPEC")"
SPEC_FILE="$(basename "$SPEC")"
if [[ -n "$CFG" ]]; then
  CFG_FILE="$(basename "$CFG")"
  exec java -cp "$TLA_TOOLS_JAR" tlc2.TLC -workers auto -config "$CFG_FILE" "$SPEC_FILE"
else
  exec java -cp "$TLA_TOOLS_JAR" tlc2.TLC -workers auto "$SPEC_FILE"
fi
