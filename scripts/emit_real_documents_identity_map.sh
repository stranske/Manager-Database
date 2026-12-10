#!/usr/bin/env bash
# Emit the real-documents identity-map/v1 manager map from SEC adviser records.
set -euo pipefail

out_dir="${1:?usage: scripts/emit_real_documents_identity_map.sh <output-dir>}"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

python "${repo_root}/scripts/emit_reference_run.py" --real-documents "${out_dir}"
