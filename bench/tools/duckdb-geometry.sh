#!/bin/bash
# Wrapper: DuckDB two-pass OSM PBF -> (id, geometry) GeoParquet sidecars.
# Env: DUCKDB_MEMORY_LIMIT (default 24GB), DUCKDB_TEMP_DIRECTORY,
# BENCH_PHASES_JSON. The spatial extension must already be installed so the
# benchmark cannot hide a network fetch in its timed window.
set -euo pipefail
INPUT="$1"; OUTDIR="$2"; WORKERS="$3"

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

args=(
    --pbf "$INPUT"
    --output "$OUTDIR"
    --threads "$WORKERS"
    --memory-limit "${DUCKDB_MEMORY_LIMIT:-24GB}"
)
if [[ -n "${DUCKDB_TEMP_DIRECTORY:-}" ]]; then
    args+=(--temp-directory "$DUCKDB_TEMP_DIRECTORY")
fi

exec uv run --quiet --script "$DIR/../geometry/duckdb_generate.py" "${args[@]}"
