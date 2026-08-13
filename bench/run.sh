#!/bin/bash
# Multi-tool OSM PBF transcode benchmark driver.
#
# Usage:
#   bench/run.sh --input /path/to/x.osm.pbf --output /scratch/bench-out \
#       [--tools osm-pbf-parquet,rust-geometry,duckdb,osm-parquetizer,osm2orc] \
#       [--workers 8] [--nice 10] [--cpuset 0-7] [--label mylabel] \
#       [--validate | --validate-geometry \
#        --geometry-reference sedona-geometry \
#        --geometry-max-rows 5000000]
#
# Tool locations are read from bench/config.env (see config.env.example).
# Results land in bench/results/<label>/: per-tool time+iostat logs and
# summary.tsv. Each tool writes to <output>/<tool>/.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Per-tool cgroup accounting needs write access to the cgroup.procs of the
# common ancestor of the source and destination cgroups, which a login or SSH
# session scope does not have; re-exec under user@<uid>.service, which systemd
# delegates to us (see README.md). The probe separates "no usable user manager"
# — fall through to the rusage fallback — from a benchmark failure.
if [[ -z "${BENCH_IN_USER_SCOPE:-}" ]] \
    && ! grep -qF "user@$(id -u).service" /proc/self/cgroup \
    && command -v systemd-run >/dev/null 2>&1 \
    && systemd-run --user --scope --quiet --same-dir -- true 2>/dev/null; then
    export BENCH_IN_USER_SCOPE=1
    exec systemd-run --user --scope --quiet --same-dir -- "$BENCH_DIR/run.sh" "$@"
fi

[[ -f "$BENCH_DIR/config.env" ]] && source "$BENCH_DIR/config.env"

TOOLS="osm-pbf-parquet,duckdb,osm-parquetizer,osm2orc"
WORKERS=8
NICENESS=10
CPUSET=""
LABEL="$(date +%Y%m%d-%H%M%S)"
INPUT="" OUTPUT="" VALIDATE=0 VALIDATE_GEOMETRY=0
GEOMETRY_REFERENCE="sedona-geometry"
GEOMETRY_MAX_ROWS=5000000
GEOMETRY_ALLOW_LARGE=0
GEOMETRY_VALIDATOR_TEMP_DIRECTORY=""
GEOMETRY_VALIDATOR_MEMORY_LIMIT="${GEOMETRY_VALIDATOR_MEMORY_LIMIT:-8GB}"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --input) INPUT="$2"; shift 2 ;;
        --output) OUTPUT="$2"; shift 2 ;;
        --tools) TOOLS="$2"; shift 2 ;;
        --workers) WORKERS="$2"; shift 2 ;;
        --nice) NICENESS="$2"; shift 2 ;;
        --cpuset) CPUSET="$2"; shift 2 ;;
        --label) LABEL="$2"; shift 2 ;;
        --validate) VALIDATE=1; shift ;;
        --validate-geometry) VALIDATE_GEOMETRY=1; shift ;;
        --geometry-reference) GEOMETRY_REFERENCE="$2"; shift 2 ;;
        --geometry-max-rows) GEOMETRY_MAX_ROWS="$2"; shift 2 ;;
        --geometry-allow-large) GEOMETRY_ALLOW_LARGE=1; shift ;;
        --geometry-validator-temp-directory)
            GEOMETRY_VALIDATOR_TEMP_DIRECTORY="$2"; shift 2 ;;
        --geometry-validator-memory-limit)
            GEOMETRY_VALIDATOR_MEMORY_LIMIT="$2"; shift 2 ;;
        *) echo "unknown arg: $1" >&2; exit 2 ;;
    esac
done
[[ -n "$INPUT" && -n "$OUTPUT" ]] || { echo "--input and --output are required" >&2; exit 2; }
[[ -f "$INPUT" ]] || { echo "input not found: $INPUT" >&2; exit 2; }
if [[ $VALIDATE -eq 1 && $VALIDATE_GEOMETRY -eq 1 ]]; then
    echo "--validate and --validate-geometry target different schemas" >&2
    exit 2
fi
if [[ $VALIDATE_GEOMETRY -eq 1 \
    && ",$TOOLS," != *",$GEOMETRY_REFERENCE,"* ]]; then
    echo "geometry reference $GEOMETRY_REFERENCE is not present in --tools" >&2
    exit 2
fi
if [[ $GEOMETRY_ALLOW_LARGE -eq 1 && -z "$GEOMETRY_VALIDATOR_TEMP_DIRECTORY" ]]; then
    echo "--geometry-allow-large requires --geometry-validator-temp-directory" >&2
    exit 2
fi
# Wrappers resolve paths from other directories (e.g. symlink targets), so
# a relative --input must be absolutized here
INPUT="$(realpath "$INPUT")"

# Build outside the timed window: with OSM_PBF_PARQUET_BIN unset the wrapper
# builds from this repo, and a cold cargo build would be charged to the run
if [[ ",$TOOLS," == *",osm-pbf-parquet,"* && -z "${OSM_PBF_PARQUET_BIN:-}" ]]; then
    cargo build --release --quiet -p osm-pbf-parquet --manifest-path "$BENCH_DIR/../Cargo.toml"
fi
if [[ ",$TOOLS," == *",rust-geometry,"* && -z "${OSM_PBF_GEOMETRY_BIN:-}" ]]; then
    cargo build --release --quiet -p osm-pbf-parquet \
        --bin osm-pbf-geometry --manifest-path "$BENCH_DIR/../Cargo.toml"
fi

RESULTS="$BENCH_DIR/results/$LABEL"
mkdir -p "$RESULTS" "$OUTPUT"

# Map a path to its parent block device for iostat (resolves partitions and
# LVM/dm to the physical parent where possible).
device_for_path() {
    local src dev
    src=$(df -P "$1" | awk 'NR==2 {print $1}')
    dev=$(lsblk -no pkname "$src" 2>/dev/null | head -1)
    if [[ -z "$dev" ]]; then
        dev=$(basename "$src")
    fi
    echo "$dev"
}

IN_DEV=$(device_for_path "$(dirname "$INPUT")")
OUT_DEV=$(device_for_path "$OUTPUT")
echo "input device: $IN_DEV, output device: $OUT_DEV"

# Record what actually produced these numbers. Wrappers resolve their binary
# from config.env or fall back to PATH, so a summary alone does not say which
# build was measured. Probed here rather than in the wrappers to keep it out of
# the timed window.
java_version() {
    local java="${JAVA_HOME:+$JAVA_HOME/bin/}java"
    command -v "$java" >/dev/null 2>&1 || { echo "java not found"; return; }
    "$java" -version 2>&1 | head -1
}

tool_version() { # tool -> "<resolved> | <version>"
    case "$1" in
        osm-pbf-parquet)
            local bin="${OSM_PBF_PARQUET_BIN:-$BENCH_DIR/../target/release/osm-pbf-parquet}"
            echo "$bin | $("$bin" --version 2>&1 | head -1)" ;;
        rust-geometry)
            local bin="${OSM_PBF_GEOMETRY_BIN:-$BENCH_DIR/../target/release/osm-pbf-geometry}"
            echo "$bin | $("$bin" --version 2>&1 | head -1) | output_layout=inline-id, node_backend=${RUST_GEOMETRY_NODE_BACKEND:-sparse}, node_memory_mb=${RUST_GEOMETRY_NODE_MEMORY_MB:-4096}, expected_nodes=${RUST_GEOMETRY_EXPECTED_NODES:-auto}, node_scratch_limit_gib=${RUST_GEOMETRY_NODE_SCRATCH_LIMIT_GB:-128}, relation_topology=${RUST_GEOMETRY_RELATION_TOPOLOGY:-0}" ;;
        duckdb|duckdb-s3)
            local bin="${DUCKDB_BIN:-duckdb}"
            echo "$bin | $("$bin" -csv -noheader -c 'select version();' 2>/dev/null || echo unknown)" ;;
        duckdb-geometry)
            echo "uv | duckdb==$(grep -o 'duckdb==[0-9.]*' \
                "$BENCH_DIR/geometry/duckdb_generate.py" | head -1 | cut -d= -f3)" ;;
        sedona|sedona-s3|sedona-geometry)
            # pinned in the wrapper's uv invocation
            local wrapper="$BENCH_DIR/tools/$1.sh"
            local source="${SEDONA_JAR:-${SEDONA_PACKAGE:-wrapper-maven-pin}}"
            echo "uv | $(grep -o 'apache-sedona\[spark\]==[0-9.]*' "$wrapper" | head -1), \
$(grep -o 'pyspark==[0-9.]*' "$wrapper" | head -1), \
$(grep -o 'pandas==[0-9.]*' "$wrapper" | head -1) | source=$source" ;;
        osm2orc)     echo "${OSM2ORC_BIN:-unset} | $(java_version)" ;;
        osm-parquetizer) echo "${PARQUETIZER_JAR:-unset} | $(java_version)" ;;
        *)           echo "unknown" ;;
    esac
}

for tool in ${TOOLS//,/ }; do
    printf '%s\t%s\n' "$tool" "$(tool_version "$tool")"
done > "$RESULTS/versions.txt"
echo "tool versions -> $RESULTS/versions.txt"

SUMMARY="$RESULTS/summary.tsv"
echo -e "tool\twall_s\tuser_s\tsys_s\tcpu_pct\tmax_rss_mb\tout_bytes\tout_files\tin_dev_r_mbps\tout_dev_w_mbps" > "$SUMMARY"
RUN_FAILED=0

extract_time_stat() { # file, label
    grep -F "$2" "$1" | head -1 | sed 's/.*: //'
}

hms_to_s() { # h:mm:ss or m:ss.xx -> seconds
    awk -F: '{ if (NF==3) print $1*3600+$2*60+$3; else print $1*60+$2 }' <<<"$1"
}

for tool in ${TOOLS//,/ }; do
    wrapper="$BENCH_DIR/tools/$tool.sh"
    if [[ ! -x "$wrapper" ]]; then
        echo "SKIP $tool: no wrapper $wrapper" >&2
        RUN_FAILED=1
        continue
    fi
    outdir="$OUTPUT/$tool"
    rm -rf "$outdir"; mkdir -p "$outdir"
    rm -f "$RESULTS/$tool.phases.json"

    echo "=== $tool (workers=$WORKERS nice=$NICENESS) ==="
    # -y skips the since-boot first report, which would bias the averages
    iostat -y -x 5 -d "$IN_DEV" "$OUT_DEV" > "$RESULTS/$tool.iostat" 2>&1 &
    IOSTAT_PID=$!

    TASKSET=()
    [[ -n "$CPUSET" ]] && TASKSET=(taskset -c "$CPUSET")
    # Run inside a fresh cgroup so CPU is counted even for children that
    # exit unreaped (py4j kills the Spark JVM before wait(), so rusage
    # from /usr/bin/time misses all of Sedona's JVM time)
    CG="/sys/fs/cgroup/user.slice/user-$(id -u).slice/user@$(id -u).service/bench-$tool-$$"
    mkdir "$CG" 2>/dev/null || CG=""
    # Poll peak anonymous memory from the cgroup (RSS-equivalent, excludes
    # page cache) — rusage max_rss misses unreaped children like Sedona's JVM
    MEMPOLL_PID=""
    rm -f "$RESULTS/$tool.peak_anon" "$RESULTS/$tool.cgroup_failed"
    if [[ -n "$CG" ]]; then
        (
            m=0
            while [[ -e "$CG/memory.stat" ]]; do
                a=$(awk '$1=="anon" {print $2}' "$CG/memory.stat" 2>/dev/null)
                if [[ -n "${a:-}" && "$a" -gt "$m" ]]; then
                    m=$a
                    echo "$m" > "$RESULTS/$tool.peak_anon"
                fi
                sleep 2
            done
        ) &
        MEMPOLL_PID=$!
    fi
    set +e
    (
        # Migration can fail even when mkdir succeeded: the kernel also needs
        # write access to the source/destination common ancestor's
        # cgroup.procs, which an SSH session scope doesn't have. Record the
        # failure so the empty cgroup's stats aren't trusted below.
        if [[ -n "$CG" ]] && ! echo $BASHPID > "$CG/cgroup.procs" 2>/dev/null; then
            touch "$RESULTS/$tool.cgroup_failed"
        fi
        export BENCH_PHASES_JSON="$RESULTS/$tool.phases.json"
        exec /usr/bin/time -v "${TASKSET[@]}" nice -n "$NICENESS" \
            "$wrapper" "$INPUT" "$outdir" "$WORKERS" > "$RESULTS/$tool.log" 2>&1
    )
    rc=$?
    cg_user="" cg_sys=""
    if [[ -n "$CG" ]]; then
        if [[ -e "$RESULTS/$tool.cgroup_failed" ]]; then
            echo "WARN: cgroup migration failed for $tool; CPU and memory fall back to rusage" >&2
        else
            cg_user=$(awk '$1=="user_usec" {printf "%.2f", $2/1e6}' "$CG/cpu.stat")
            cg_sys=$(awk '$1=="system_usec" {printf "%.2f", $2/1e6}' "$CG/cpu.stat")
        fi
        for _ in 1 2 3 4 5; do rmdir "$CG" 2>/dev/null && break; sleep 0.5; done
        [[ -d "$CG" ]] && echo "WARN: cgroup $CG not removed (processes still inside?)" >&2
    fi
    # Kill the poller rather than waiting out its loop: if the cgroup could
    # not be removed the loop never ends and a bare wait would hang the run.
    # The peak file is written incrementally, so killing loses nothing.
    if [[ -n "$MEMPOLL_PID" ]]; then
        kill "$MEMPOLL_PID" 2>/dev/null || true
        wait "$MEMPOLL_PID" 2>/dev/null || true
    fi
    set -e
    kill "$IOSTAT_PID" 2>/dev/null || true
    wait "$IOSTAT_PID" 2>/dev/null || true

    if [[ $rc -ne 0 ]]; then
        echo "FAIL $tool rc=$rc (see $RESULTS/$tool.log)"
        echo -e "$tool\tFAIL\t-\t-\t-\t-\t-\t-\t-\t-" >> "$SUMMARY"
        RUN_FAILED=1
        continue
    fi

    wall=$(hms_to_s "$(extract_time_stat "$RESULTS/$tool.log" 'Elapsed (wall clock)')")
    # Prefer cgroup accounting (captures unreaped children); rusage fallback
    user=${cg_user:-$(extract_time_stat "$RESULTS/$tool.log" 'User time (seconds)')}
    sys=${cg_sys:-$(extract_time_stat "$RESULTS/$tool.log" 'System time (seconds)')}
    if [[ -n "$cg_user" ]]; then
        cpu=$(awk -v u="$cg_user" -v s="$cg_sys" -v w="$wall" 'BEGIN {printf "%.0f", (u+s)*100/w}')
    else
        cpu=$(extract_time_stat "$RESULTS/$tool.log" 'Percent of CPU' | tr -d '%')
    fi
    rss_kb=$(extract_time_stat "$RESULTS/$tool.log" 'Maximum resident set size')
    # Prefer cgroup peak-anon when it exceeds rusage (unreaped-children case);
    # take the max since the 2s poller can undersample short spikes
    if [[ -s "$RESULTS/$tool.peak_anon" ]]; then
        cg_anon_kb=$(( $(cat "$RESULTS/$tool.peak_anon") / 1024 ))
        [[ $cg_anon_kb -gt ${rss_kb:-0} ]] && rss_kb=$cg_anon_kb
    fi
    out_bytes=$(du -sb "$outdir" | cut -f1)
    out_files=$(find "$outdir" -type f | wc -l)
    # iostat: column 3 is rkB/s, column 9 is wkB/s (sysstat 12.x -x layout)
    in_r=$(awk -v d="$IN_DEV" '$1==d {n++; s+=$3} END {if (n) printf "%.0f", s/n/1024; else print "-"}' "$RESULTS/$tool.iostat")
    out_w=$(awk -v d="$OUT_DEV" '$1==d {n++; s+=$9} END {if (n) printf "%.0f", s/n/1024; else print "-"}' "$RESULTS/$tool.iostat")

    echo -e "$tool\t$wall\t$user\t$sys\t$cpu\t$((rss_kb / 1024))\t$out_bytes\t$out_files\t$in_r\t$out_w" >> "$SUMMARY"
    column -t "$SUMMARY" | tail -1
done

echo
echo "=== summary ($RESULTS/summary.tsv) ==="
column -t "$SUMMARY"

if [[ $VALIDATE -eq 1 ]]; then
    echo
    echo "=== accuracy comparison ==="
    if ! "$BENCH_DIR/validate.py" --base "$OUTPUT" --tools "$TOOLS" \
        | tee "$RESULTS/validation.txt"; then
        RUN_FAILED=1
    fi
fi

if [[ $VALIDATE_GEOMETRY -eq 1 ]]; then
    echo
    echo "=== geometry comparison (reference=$GEOMETRY_REFERENCE) ==="
    geometry_validator_args=(
        --threads "$WORKERS"
        --max-rows "$GEOMETRY_MAX_ROWS"
        --memory-limit "$GEOMETRY_VALIDATOR_MEMORY_LIMIT"
    )
    if [[ -n "$GEOMETRY_VALIDATOR_TEMP_DIRECTORY" ]]; then
        geometry_validator_args+=(
            --temp-directory "$GEOMETRY_VALIDATOR_TEMP_DIRECTORY"
        )
    fi
    if [[ $GEOMETRY_ALLOW_LARGE -eq 1 ]]; then
        geometry_validator_args+=(--allow-large)
    fi
    geometry_candidates=0
    for tool in ${TOOLS//,/ }; do
        [[ "$tool" == "$GEOMETRY_REFERENCE" ]] && continue
        geometry_candidates=$((geometry_candidates + 1))
        echo "--- $tool ---"
        if ! "$BENCH_DIR/validate_geometry.py" \
            --candidate "$OUTPUT/$tool" \
            --reference "$OUTPUT/$GEOMETRY_REFERENCE" \
            "${geometry_validator_args[@]}" \
            --json "$RESULTS/$tool.geometry.json" \
            2>&1 | tee "$RESULTS/$tool.geometry.txt"; then
            RUN_FAILED=1
        fi
    done
    if [[ $geometry_candidates -eq 0 ]]; then
        echo "no geometry candidate remains after excluding $GEOMETRY_REFERENCE" >&2
        RUN_FAILED=1
    fi
fi

if [[ $RUN_FAILED -ne 0 ]]; then
    exit 1
fi
