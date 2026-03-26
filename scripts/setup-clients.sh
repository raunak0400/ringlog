#!/usr/bin/env bash
# Build or install every client the matrix drives, at the versions pinned in
# conformance/PINS.md, into $RINGLOG_DATA. Safe to re-run.
set -euo pipefail
. "$(dirname "$0")/env.sh"
EXE=""; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe";; esac

# Package caches can be kept off a small system disk: point RINGLOG_TOOL_CACHE at a
# roomy directory and uv and npm cache under it (unless they are already told where).
if [ -n "${RINGLOG_TOOL_CACHE:-}" ]; then
  export UV_CACHE_DIR="${UV_CACHE_DIR:-$RINGLOG_TOOL_CACHE/uv-cache}"
  export UV_PYTHON_INSTALL_DIR="${UV_PYTHON_INSTALL_DIR:-$RINGLOG_TOOL_CACHE/uv-python}"
  export npm_config_cache="${npm_config_cache:-$RINGLOG_TOOL_CACHE/npm-cache}"
fi

echo "== Go drivers and runner"
mkdir -p "$RINGLOG_DATA/bin"
(cd "$REPO_ROOT/matrix" &&
  go build -o "$RINGLOG_DATA/bin/franz-driver$EXE" ./clients/franz &&
  go build -o "$RINGLOG_DATA/bin/sarama-driver$EXE" ./clients/sarama &&
  go build -o "$RINGLOG_DATA/bin/rl-matrix$EXE" ./runner)

echo "== Python clients"
for c in confluent kafkapython; do
  venv="$RINGLOG_DATA/venvs/$c"
  [ -d "$venv" ] || uv venv --quiet "$venv"
  uv pip install --quiet --python "$venv" -r "$REPO_ROOT/matrix/clients/$c/requirements.txt"
done

echo "== KafkaJS"
node_dir="$RINGLOG_DATA/node/kafkajs"
mkdir -p "$node_dir"
cp "$REPO_ROOT/matrix/clients/kafkajs/package.json" "$REPO_ROOT/matrix/clients/kafkajs/package-lock.json" "$node_dir/"
(cd "$node_dir" && npm ci --silent --no-audit --no-fund)

echo "clients ready under $RINGLOG_DATA"
