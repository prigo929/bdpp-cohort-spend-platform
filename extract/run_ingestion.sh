#!/usr/bin/env bash
set -euo pipefail

# Atomic 2-phase daily ingestion:
# 1. Extract from PostgreSQL into landed/ and record pending watermark
# 2. Upload landed CSVs as Parquet into MinIO raw zone
# 3. Promote pending watermark -> committed only after MinIO upload succeeds

RUN_DATE="${1:-$(date +%Y-%m-%d)}"
if [[ $# -gt 0 ]]; then
  shift
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

PYTHON_BIN="${PYTHON_BIN:-python3}"
if [[ -x "${REPO_ROOT}/.venv/bin/python" ]]; then
  PYTHON_BIN="${REPO_ROOT}/.venv/bin/python"
fi

"${PYTHON_BIN}" extract/extract.py --run-date "${RUN_DATE}" "$@" && \
  RUN_DATE="${RUN_DATE}" duckdb < extract/minio.sql && \
  "${PYTHON_BIN}" extract/extract.py --commit --run-date "${RUN_DATE}"
