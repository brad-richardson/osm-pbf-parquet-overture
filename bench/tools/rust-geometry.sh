#!/bin/bash
# Purpose-built Rust node/way and experimental relation geometry output.
# Env: OSM_PBF_GEOMETRY_BIN, RUST_GEOMETRY_NODE_BACKEND,
# RUST_GEOMETRY_NODE_MEMORY_MB, RUST_GEOMETRY_EXPECTED_NODES,
# RUST_GEOMETRY_NODE_SCRATCH_DIR, RUST_GEOMETRY_NODE_SCRATCH_LIMIT_GB,
# RUST_GEOMETRY_KEEP_NODE_INDEX, RUST_GEOMETRY_NODE_INDEX_REPORT_ONLY,
# RUST_GEOMETRY_PROFILE, RUST_GEOMETRY_EXPERIMENTAL_RELATION_TOPOLOGY,
# RUST_GEOMETRY_RELATION_SCRATCH_DIR,
# RUST_GEOMETRY_RELATION_SCRATCH_LIMIT_GB,
# RUST_GEOMETRY_KEEP_RELATION_STORE, RUST_GEOMETRY_OUTPUT_LAYOUT,
# RUST_GEOMETRY_SPATIAL_BUCKETS, RUST_GEOMETRY_SPATIAL_BUFFER_MB,
# RUST_GEOMETRY_SPATIAL_CUT_STRATEGY, RUST_GEOMETRY_SPATIAL_DENSITY_BINS,
# RUST_GEOMETRY_SPATIAL_ACTIVE_WRITERS,
# RUST_GEOMETRY_COMPRESSION, RUST_GEOMETRY_INPUT_BUFFER_SIZE_MB,
# RUST_GEOMETRY_RECORD_BATCH_TARGET_MB, RUST_GEOMETRY_MAX_ROW_GROUP_COUNT,
# RUST_GEOMETRY_FILE_TARGET_MB,
# BENCH_PHASES_JSON.
set -euo pipefail

INPUT="$1"
OUTDIR="$2"
WORKERS="$3"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN="${OSM_PBF_GEOMETRY_BIN:-$DIR/../../target/release/osm-pbf-geometry}"
NODE_BACKEND="${RUST_GEOMETRY_NODE_BACKEND:-sparse}"

args=(
    --input "$INPUT"
    --output "$OUTDIR"
    --worker-threads "$WORKERS"
    --node-backend "$NODE_BACKEND"
    --profile "${RUST_GEOMETRY_PROFILE:-complete}"
    --output-layout "${RUST_GEOMETRY_OUTPUT_LAYOUT:-sidecar}"
    --compression "${RUST_GEOMETRY_COMPRESSION:-3}"
    --input-buffer-size-mb "${RUST_GEOMETRY_INPUT_BUFFER_SIZE_MB:-16}"
    --record-batch-target-mb "${RUST_GEOMETRY_RECORD_BATCH_TARGET_MB:-64}"
    --file-target-mb "${RUST_GEOMETRY_FILE_TARGET_MB:-500}"
)
if [[ -n "${RUST_GEOMETRY_MAX_ROW_GROUP_COUNT:-}" ]]; then
    args+=(--max-row-group-count "$RUST_GEOMETRY_MAX_ROW_GROUP_COUNT")
fi
if [[ "${RUST_GEOMETRY_OUTPUT_LAYOUT:-sidecar}" == "inline-spatial" ]]; then
    args+=(
        --spatial-buckets "${RUST_GEOMETRY_SPATIAL_BUCKETS:-4}"
        --spatial-buffer-mb "${RUST_GEOMETRY_SPATIAL_BUFFER_MB:-256}"
        --spatial-cut-strategy "${RUST_GEOMETRY_SPATIAL_CUT_STRATEGY:-equal}"
        --spatial-density-bins "${RUST_GEOMETRY_SPATIAL_DENSITY_BINS:-65536}"
        --spatial-active-writers "${RUST_GEOMETRY_SPATIAL_ACTIVE_WRITERS:-4}"
    )
fi
if [[ "$NODE_BACKEND" == "mmap-rank" ]]; then
    : "${RUST_GEOMETRY_NODE_SCRATCH_DIR:?RUST_GEOMETRY_NODE_SCRATCH_DIR is required for mmap-rank}"
    args+=(
        --node-scratch-dir "$RUST_GEOMETRY_NODE_SCRATCH_DIR"
        --node-scratch-limit-gb "${RUST_GEOMETRY_NODE_SCRATCH_LIMIT_GB:-128}"
    )
    if [[ "${RUST_GEOMETRY_KEEP_NODE_INDEX:-0}" == "1" ]]; then
        args+=(--keep-node-index)
    fi
else
    args+=(--node-memory-mb "${RUST_GEOMETRY_NODE_MEMORY_MB:-4096}")
    if [[ -n "${RUST_GEOMETRY_EXPECTED_NODES:-}" ]]; then
        args+=(--expected-nodes "$RUST_GEOMETRY_EXPECTED_NODES")
    fi
fi
if [[ "${RUST_GEOMETRY_NODE_INDEX_REPORT_ONLY:-0}" == "1" ]]; then
    args+=(--node-index-report-only)
fi
if [[ "${RUST_GEOMETRY_EXPERIMENTAL_RELATION_TOPOLOGY:-0}" == "1" ]]; then
    : "${RUST_GEOMETRY_RELATION_SCRATCH_DIR:?RUST_GEOMETRY_RELATION_SCRATCH_DIR is required for experimental relation topology}"
    args+=(
        --experimental-relation-topology
        --relation-scratch-dir "$RUST_GEOMETRY_RELATION_SCRATCH_DIR"
        --relation-scratch-limit-gb "${RUST_GEOMETRY_RELATION_SCRATCH_LIMIT_GB:-128}"
    )
    if [[ "${RUST_GEOMETRY_KEEP_RELATION_STORE:-0}" == "1" ]]; then
        args+=(--keep-relation-store)
    fi
fi

exec "$BIN" "${args[@]}"
