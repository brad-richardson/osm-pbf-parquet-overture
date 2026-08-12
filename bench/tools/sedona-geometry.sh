#!/bin/bash
# Wrapper: the Overture/Sedona node+way geometry rules -> GeoParquet sidecars.
# This is a correctness reference, not an assertion that single-node Spark is
# the desired production implementation.
# Env: JAVA_HOME; optional SPARK_DRIVER_MEMORY, SEDONA_PACKAGE, SEDONA_JAR,
# SEDONA_MAX_PARTITION_BYTES, SPARK_LOCAL_DIRS, BENCH_PHASES_JSON.
set -euo pipefail
INPUT="$1"; OUTDIR="$2"; WORKERS="$3"

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export SPARK_LOCAL_DIRS="${SPARK_LOCAL_DIRS:-${TMPDIR:-/tmp}}"

exec uv run --quiet \
    --with "apache-sedona[spark]==1.9.0" \
    --with "pyspark==4.0.1" \
    --with "pandas==3.0.5" \
    python "$DIR/sedona_job.py" "$INPUT" "$OUTDIR" "$WORKERS" geometry
