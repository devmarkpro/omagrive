#!/bin/bash
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
qmllint_bin=""
if [ -x /usr/lib/qt6/bin/qmllint ]; then
  qmllint_bin="/usr/lib/qt6/bin/qmllint"
elif command -v qmllint >/dev/null 2>&1; then
  qmllint_bin="$(command -v qmllint)"
else
  echo "qmllint not found (expected /usr/lib/qt6/bin/qmllint or qmllint on PATH)" >&2
  exit 1
fi

shopt -s nullglob
qml_files=("$root"/src/*.qml)
if [ "${#qml_files[@]}" -eq 0 ]; then
  echo "No QML files found under src/" >&2
  exit 1
fi

lint_args=(--unqualified disable)
if "$qmllint_bin" --help 2>&1 | grep -q -- '--max-warnings'; then
  lint_args+=(--max-warnings 0)
fi

set +e
output="$("$qmllint_bin" "${lint_args[@]}" "${qml_files[@]}" 2>&1)"
status=$?
set -e

if [ "$status" -ne 0 ]; then
  echo "$output" >&2
  exit "$status"
fi

diagnostics="$(printf '%s\n' "$output" | grep -E '^(Warning|Error):' || true)"
if [ -n "$diagnostics" ]; then
  echo "Unexpected qmllint diagnostics:" >&2
  echo "$output" >&2
  exit 1
fi
