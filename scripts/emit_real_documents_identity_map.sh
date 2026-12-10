#!/usr/bin/env bash
# Emit the real-documents identity-map/v1 manager map from SEC adviser records.
set -euo pipefail

out_dir="${1:?usage: scripts/emit_real_documents_identity_map.sh <output-dir>}"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if [[ -n "${PYTHON:-}" ]]; then
  python_bin="${PYTHON}"
elif command -v python >/dev/null 2>&1; then
  python_bin="python"
elif command -v python3 >/dev/null 2>&1; then
  python_bin="python3"
else
  echo "emit_real_documents_identity_map.sh: neither python nor python3 found on PATH" >&2
  exit 127
fi

"${python_bin}" "${repo_root}/scripts/emit_reference_run.py" --real-documents "${out_dir}"
