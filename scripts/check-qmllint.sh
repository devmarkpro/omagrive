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

set +e
output="$("$qmllint_bin" --unqualified disable "${qml_files[@]}" 2>&1)"
status=$?
set -e

if [ "$status" -ne 0 ]; then
  echo "$output" >&2
  exit "$status"
fi

# Filter out the known Qt 6 starter warning on Qt.application.layoutDirection
# documented by omarchy-make-app (works at runtime).
unexpected="$(printf '%s\n' "$output" | grep -E '^(Warning|Error):' | grep -v 'Member "layoutDirection" not found on type "QQmlApplication"' || true)"
if [ -n "$unexpected" ]; then
  echo "Unexpected qmllint diagnostics:" >&2
  echo "$unexpected" >&2
  exit 1
fi
