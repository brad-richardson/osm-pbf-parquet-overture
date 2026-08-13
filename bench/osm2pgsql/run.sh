#!/bin/bash
# Reproducible Docker-based osm2pgsql/PostGIS geometry benchmark.
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INPUT=""
WORK_DIR=""
MODE="oneshot"
WORKERS=12
CPUSET="0-11"
OSM2PGSQL_IMAGE="iboates/osm2pgsql:2.3.1@sha256:25ad3e2c316f4c582f188c88d50bdae4b7d67671ade99c9a7539d2c2a2c0a670"
POSTGIS_IMAGE="postgis/postgis:17-3.5@sha256:0a23a2b5e4fbd9b4c6980d20ee80dd6b63dec52669379c75a506db58a4116708"

usage() {
    cat <<'EOF'
Usage: bench/osm2pgsql/run.sh --input FILE [options]

Options:
  --work-dir DIR       New, empty result directory (default: /mnt/scratch/osm2pgsql-<timestamp>)
  --mode MODE          oneshot or slim (default: oneshot)
  --workers N          osm2pgsql --number-processes value (default: 12)
  --cpuset LIST        Shared Docker CPU set for importer and PostgreSQL (default: 0-11)
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --input) INPUT="$2"; shift 2 ;;
        --work-dir) WORK_DIR="$2"; shift 2 ;;
        --mode) MODE="$2"; shift 2 ;;
        --workers) WORKERS="$2"; shift 2 ;;
        --cpuset) CPUSET="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

[[ -n "$INPUT" ]] || { echo "--input is required" >&2; exit 2; }
[[ -f "$INPUT" ]] || { echo "input not found: $INPUT" >&2; exit 2; }
[[ "$MODE" == "oneshot" || "$MODE" == "slim" ]] || {
    echo "--mode must be oneshot or slim" >&2
    exit 2
}
[[ "$WORKERS" =~ ^[1-9][0-9]*$ ]] || { echo "invalid --workers" >&2; exit 2; }
command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
docker compose version >/dev/null

INPUT="$(realpath "$INPUT")"
if [[ -z "$WORK_DIR" ]]; then
    WORK_DIR="/mnt/scratch/osm2pgsql-$(date -u +%Y%m%d-%H%M%S)"
else
    WORK_DIR="$(realpath -m "$WORK_DIR")"
fi
if [[ -e "$WORK_DIR" && -n "$(find "$WORK_DIR" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    echo "work directory is not empty: $WORK_DIR" >&2
    exit 2
fi

mkdir -p "$WORK_DIR/pgdata" "$WORK_DIR/results"
chmod 0777 "$WORK_DIR/results"
RESULTS="$WORK_DIR/results"
PROJECT="osm2pgsql-bench-$$"
IMPORT_NAME="$PROJECT-import"

export OSM2PGSQL_INPUT="$INPUT"
export OSM2PGSQL_WORK_DIR="$WORK_DIR"
export OSM2PGSQL_PGDATA="$WORK_DIR/pgdata"
export OSM2PGSQL_BENCH_DIR="$DIR"
export OSM2PGSQL_CPUSET="$CPUSET"
export OSM2PGSQL_IMAGE POSTGIS_IMAGE
COMPOSE=(docker compose --project-name "$PROJECT" --file "$DIR/compose.yaml")

cleanup() {
    touch "$RESULTS/release" 2>/dev/null || true
    docker rm -f "$IMPORT_NAME" >/dev/null 2>&1 || true
    "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM

cgroup_for_container() {
    local pid relative
    pid=$(docker inspect --format '{{.State.Pid}}' "$1")
    relative=$(awk -F: '$1 == "0" { print $3 }' "/proc/$pid/cgroup")
    printf '/sys/fs/cgroup%s\n' "$relative"
}

stat_value() {
    local file="$1" key="$2"
    awk -v key="$key" '$1 == key { print $2; found=1 } END { if (!found) print 0 }' "$file"
}

memory_anon_shmem() {
    local anon shmem
    anon=$(stat_value "$1/memory.stat" anon)
    shmem=$(stat_value "$1/memory.stat" shmem)
    printf '%s\n' $((anon + shmem))
}

memory_current() {
    cat "$1/memory.current"
}

memory_working_set() {
    local current inactive_file
    current=$(memory_current "$1")
    inactive_file=$(stat_value "$1/memory.stat" inactive_file)
    if (( inactive_file < current )); then
        printf '%s\n' $((current - inactive_file))
    else
        printf '0\n'
    fi
}

work_bytes_live() {
    local pgdata_bytes other_bytes
    # pg_wal files can be recycled while du is walking the live cluster. GNU
    # du still emits its partial total in that race, so suppress the transient
    # diagnostic and let the next five-second sample correct any undercount.
    pgdata_bytes=$("${COMPOSE[@]}" exec -T postgis sh -c \
        'du -s -B1 /var/lib/postgresql/data 2>/dev/null || true' \
        | awk 'NR == 1 { value=$1 } END { print value+0 }')
    other_bytes=$(du -s -B1 --exclude=pgdata "$WORK_DIR" | awk '{print $1}')
    printf '%s\n' $((pgdata_bytes + other_bytes))
}

echo "Starting isolated PostgreSQL/PostGIS service in $WORK_DIR"
"${COMPOSE[@]}" config > "$RESULTS/compose.resolved.yaml"
"${COMPOSE[@]}" up -d --wait postgis > "$RESULTS/postgis-start.log" 2>&1
POSTGIS_ID=$("${COMPOSE[@]}" ps -q postgis)
POSTGIS_CGROUP=$(cgroup_for_container "$POSTGIS_ID")

# The postgis image initializes extensions in a temporary server and then
# performs one fast shutdown before exec'ing the final server. Compose can see
# the temporary server's health check and return too early, so require the
# container's PID 1 to be postgres and a successful extension query together.
for _ in $(seq 1 300); do
    if [[ "$(docker exec "$POSTGIS_ID" sh -c 'tr "\\0" " " </proc/1/cmdline' 2>/dev/null || true)" == postgres* ]] \
        && "${COMPOSE[@]}" exec -T postgis psql -v ON_ERROR_STOP=1 -U osm -d osm -Atqc \
            'SELECT postgis_version();' >/dev/null 2>&1; then
        break
    fi
    sleep 0.1
done
if [[ "$(docker exec "$POSTGIS_ID" sh -c 'tr "\\0" " " </proc/1/cmdline' 2>/dev/null || true)" != postgres* ]]; then
    echo "timed out waiting for the final PostgreSQL server" >&2
    exit 1
fi

{
    printf 'input\t%s\n' "$INPUT"
    printf 'input_sha256\t%s\n' "$(sha256sum "$INPUT" | awk '{print $1}')"
    printf 'mode\t%s\nworkers\t%s\ncpuset\t%s\n' "$MODE" "$WORKERS" "$CPUSET"
    printf 'osm2pgsql_image\t%s\n' "$OSM2PGSQL_IMAGE"
    printf 'osm2pgsql_image_id\t%s\n' "$(docker image inspect "$OSM2PGSQL_IMAGE" --format '{{.Id}}')"
    printf 'postgis_image\t%s\n' "$POSTGIS_IMAGE"
    printf 'postgis_image_id\t%s\n' "$(docker image inspect "$POSTGIS_IMAGE" --format '{{.Id}}')"
    docker run --rm "$OSM2PGSQL_IMAGE" --version 2>&1 | sed 's/^/osm2pgsql_version\t/'
    "${COMPOSE[@]}" exec -T postgis psql -v ON_ERROR_STOP=1 -U osm -d osm -Atc \
        "SELECT 'postgres_version' || E'\\t' || version(); SELECT 'postgis_version' || E'\\t' || postgis_full_version();"
} > "$RESULTS/versions.tsv"

"${COMPOSE[@]}" exec -T postgis psql -v ON_ERROR_STOP=1 -U osm -d osm -Atc \
    "SELECT concat_ws(E'\\t', name, setting, coalesce(unit, '')) FROM pg_settings WHERE name IN ('shared_buffers','work_mem','maintenance_work_mem','autovacuum','autovacuum_work_mem','wal_level','max_wal_senders','checkpoint_timeout','max_wal_size','checkpoint_completion_target','random_page_cost','jit','fsync','synchronous_commit','full_page_writes') ORDER BY name;" \
    > "$RESULTS/postgres-settings.tsv"

# The headline Rust and comparison-tool measurements use a warm local input.
# Populate the same host page cache before starting either timed cgroup.
prewarm_started_ns=$(date +%s%N)
dd if="$INPUT" of=/dev/null bs=16M iflag=fullblock status=none
prewarm_finished_ns=$(date +%s%N)
awk -v bytes="$(stat -c %s "$INPUT")" -v start="$prewarm_started_ns" -v finish="$prewarm_finished_ns" \
    'BEGIN { print "bytes\twall_s"; printf "%s\t%.3f\n", bytes, (finish-start)/1000000000 }' \
    > "$RESULTS/input-prewarm.tsv"

args=(
    --create
    --database osm
    --username osm
    --host postgis
    --port 5432
    --output flex
    --style /bench/geometry.lua
    --number-processes "$WORKERS"
    --log-progress false
)
if [[ "$MODE" == "slim" ]]; then
    # Each parallel index build can consume maintenance_work_mem. Keep the
    # updateable middle-table builds sequential so PostgreSQL's 12 GiB memory
    # limit remains a meaningful whole-container bound.
    args+=(--slim --flat-nodes /work/flat-nodes.bin --cache 0 --disable-parallel-indexing)
fi
args+=(/data/input.osm.pbf)
printf '%q ' osm2pgsql "${args[@]}" > "$RESULTS/command.txt"
printf '\n' >> "$RESULTS/command.txt"

rm -f "$RESULTS"/{ready,start,started_monotonic_s,finished_monotonic_s,import.status,done,release}
IMPORT_ID=$("${COMPOSE[@]}" run -d --name "$IMPORT_NAME" osm2pgsql "${args[@]}")
for _ in $(seq 1 300); do
    [[ -e "$RESULTS/ready" ]] && break
    if [[ "$(docker inspect --format '{{.State.Running}}' "$IMPORT_ID")" != "true" ]]; then
        echo "import container exited before becoming ready" >&2
        docker logs "$IMPORT_ID" >&2 || true
        exit 1
    fi
    sleep 0.1
done
[[ -e "$RESULTS/ready" ]] || { echo "timed out waiting for importer" >&2; exit 1; }

IMPORT_CGROUP=$(cgroup_for_container "$IMPORT_ID")
db_user_start=$(stat_value "$POSTGIS_CGROUP/cpu.stat" user_usec)
db_sys_start=$(stat_value "$POSTGIS_CGROUP/cpu.stat" system_usec)
import_user_start=$(stat_value "$IMPORT_CGROUP/cpu.stat" user_usec)
import_sys_start=$(stat_value "$IMPORT_CGROUP/cpu.stat" system_usec)

printf 'unix_s\tdb_anon_shmem_bytes\timport_anon_shmem_bytes\tdb_working_set_bytes\timport_working_set_bytes\tdb_current_bytes\timport_current_bytes\twork_bytes\n' \
    > "$RESULTS/memory-samples.tsv"
peak_anon_shmem=0
peak_working_set=0
peak_current=0
peak_work=0
sample_number=0
disk=$(work_bytes_live)
touch "$RESULTS/start"

while [[ ! -e "$RESULTS/done" ]]; do
    db_anon_shmem=$(memory_anon_shmem "$POSTGIS_CGROUP")
    import_anon_shmem=$(memory_anon_shmem "$IMPORT_CGROUP")
    db_working_set=$(memory_working_set "$POSTGIS_CGROUP")
    import_working_set=$(memory_working_set "$IMPORT_CGROUP")
    db_current=$(memory_current "$POSTGIS_CGROUP")
    import_current=$(memory_current "$IMPORT_CGROUP")
    if (( sample_number % 5 == 0 )); then
        disk=$(work_bytes_live)
    fi
    combined_anon_shmem=$((db_anon_shmem + import_anon_shmem))
    combined_working_set=$((db_working_set + import_working_set))
    combined_current=$((db_current + import_current))
    (( combined_anon_shmem > peak_anon_shmem )) && peak_anon_shmem=$combined_anon_shmem
    (( combined_working_set > peak_working_set )) && peak_working_set=$combined_working_set
    (( combined_current > peak_current )) && peak_current=$combined_current
    (( disk > peak_work )) && peak_work=$disk
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$(date +%s)" "$db_anon_shmem" "$import_anon_shmem" \
        "$db_working_set" "$import_working_set" "$db_current" "$import_current" "$disk" \
        >> "$RESULTS/memory-samples.tsv"
    sample_number=$((sample_number + 1))
    if [[ "$(docker inspect --format '{{.State.Running}}' "$IMPORT_ID")" != "true" ]]; then
        echo "import container exited without recording completion" >&2
        exit 1
    fi
    sleep 1
done

# Capture one final sample and exact CPU counters while both cgroups still exist.
db_anon_shmem=$(memory_anon_shmem "$POSTGIS_CGROUP")
import_anon_shmem=$(memory_anon_shmem "$IMPORT_CGROUP")
db_working_set=$(memory_working_set "$POSTGIS_CGROUP")
import_working_set=$(memory_working_set "$IMPORT_CGROUP")
db_current=$(memory_current "$POSTGIS_CGROUP")
import_current=$(memory_current "$IMPORT_CGROUP")
disk=$(work_bytes_live)
combined_anon_shmem=$((db_anon_shmem + import_anon_shmem))
combined_working_set=$((db_working_set + import_working_set))
combined_current=$((db_current + import_current))
(( combined_anon_shmem > peak_anon_shmem )) && peak_anon_shmem=$combined_anon_shmem
(( combined_working_set > peak_working_set )) && peak_working_set=$combined_working_set
(( combined_current > peak_current )) && peak_current=$combined_current
(( disk > peak_work )) && peak_work=$disk

db_user_end=$(stat_value "$POSTGIS_CGROUP/cpu.stat" user_usec)
db_sys_end=$(stat_value "$POSTGIS_CGROUP/cpu.stat" system_usec)
import_user_end=$(stat_value "$IMPORT_CGROUP/cpu.stat" user_usec)
import_sys_end=$(stat_value "$IMPORT_CGROUP/cpu.stat" system_usec)
started_monotonic_s=$(cat "$RESULTS/started_monotonic_s")
finished_monotonic_s=$(cat "$RESULTS/finished_monotonic_s")
status=$(cat "$RESULTS/import.status")
wall_s=$(awk -v start="$started_monotonic_s" -v finish="$finished_monotonic_s" \
    'BEGIN { printf "%.3f", finish - start }')
user_us=$((db_user_end - db_user_start + import_user_end - import_user_start))
sys_us=$((db_sys_end - db_sys_start + import_sys_end - import_sys_start))

touch "$RESULTS/release"
docker wait "$IMPORT_ID" > "$RESULTS/docker-wait.status"
docker logs "$IMPORT_ID" > "$RESULTS/container.log" 2>&1 || true

"${COMPOSE[@]}" exec -T postgis psql -v ON_ERROR_STOP=1 -U osm -d osm -At -F $'\t' <<'SQL' \
    > "$RESULTS/postgres-stats-before-checkpoint.tsv"
SELECT 'wal_bytes', wal_bytes::text FROM pg_stat_wal;
SELECT 'wal_records', wal_records::text FROM pg_stat_wal;
SELECT 'wal_fpi', wal_fpi::text FROM pg_stat_wal;
SELECT 'wal_directory_bytes', coalesce(sum(size), 0)::text FROM pg_ls_waldir();
SELECT 'buffers_checkpoint', buffers_written::text FROM pg_stat_checkpointer;
SQL
checkpoint_started_ns=$(date +%s%N)
"${COMPOSE[@]}" exec -T postgis psql -v ON_ERROR_STOP=1 -U osm -d osm -c \
    'CHECKPOINT;' > "$RESULTS/checkpoint.log"
checkpoint_finished_ns=$(date +%s%N)
checkpoint_wall_s=$(awk -v start="$checkpoint_started_ns" -v finish="$checkpoint_finished_ns" \
    'BEGIN { printf "%.3f", (finish - start) / 1000000000 }')

if [[ "$status" -eq 0 ]]; then
    "${COMPOSE[@]}" exec -T postgis psql -U osm -d osm -At -F $'\t' <<'SQL' \
        > "$RESULTS/counts.tsv"
SELECT 'table', 'rows', 'non_null_geometry', 'null_geometry', 'untagged_rows';
SELECT 'nodes', count(*), count(geom), count(*) - count(geom), count(*) FILTER (WHERE tags = '{}'::jsonb) FROM bench_nodes
UNION ALL
SELECT 'ways', count(*), count(geom), count(*) - count(geom), count(*) FILTER (WHERE tags = '{}'::jsonb) FROM bench_ways
UNION ALL
SELECT 'relations', count(*), count(geom), count(*) - count(geom), count(*) FILTER (WHERE tags = '{}'::jsonb) FROM bench_relations;
SQL
    "${COMPOSE[@]}" exec -T postgis psql -U osm -d osm -At -F $'\t' <<'SQL' \
        > "$RESULTS/geometry-types.tsv"
SELECT 'table', 'geometry_type', 'rows';
SELECT 'ways', coalesce(ST_GeometryType(geom), 'NULL'), count(*) FROM bench_ways GROUP BY 2
UNION ALL
SELECT 'relations', coalesce(ST_GeometryType(geom), 'NULL'), count(*) FROM bench_relations GROUP BY 2
ORDER BY 1, 2;
SQL
    "${COMPOSE[@]}" exec -T postgis psql -U osm -d osm -At -F $'\t' <<'SQL' \
        > "$RESULTS/table-sizes.tsv"
SELECT 'object', 'heap_bytes', 'index_bytes', 'total_with_toast_bytes';
SELECT relname, pg_relation_size(oid), pg_indexes_size(oid), pg_total_relation_size(oid)
FROM pg_class
WHERE relname IN ('bench_nodes', 'bench_ways', 'bench_relations')
UNION ALL
SELECT 'database', pg_database_size(current_database()), 0, pg_database_size(current_database())
ORDER BY 1;
SQL
    "${COMPOSE[@]}" exec -T postgis psql -U osm -d osm -At -F $'\t' <<'SQL' \
        > "$RESULTS/indexes.tsv"
SELECT 'table', 'index', 'definition';
SELECT tablename, indexname, indexdef
FROM pg_indexes
WHERE schemaname = 'public'
ORDER BY 1, 2;
SQL
    "${COMPOSE[@]}" exec -T postgis psql -U osm -d osm -At -F $'\t' <<'SQL' \
        > "$RESULTS/all-table-sizes.tsv"
SELECT 'object', 'heap_bytes', 'index_bytes', 'total_with_toast_bytes';
SELECT relname, pg_relation_size(oid), pg_indexes_size(oid), pg_total_relation_size(oid)
FROM pg_class
WHERE relnamespace = 'public'::regnamespace
  AND relkind IN ('r', 'm', 'p')
ORDER BY 1;
SQL
fi

"${COMPOSE[@]}" logs --no-color postgis > "$RESULTS/postgis.log" 2>&1 || true
final_work=$(work_bytes_live)
(( final_work > peak_work )) && peak_work=$final_work
"${COMPOSE[@]}" down --remove-orphans > "$RESULTS/postgis-stop.log" 2>&1
trap - EXIT INT TERM

user_s=$(awk -v n="$user_us" 'BEGIN { printf "%.3f", n / 1000000 }')
sys_s=$(awk -v n="$sys_us" 'BEGIN { printf "%.3f", n / 1000000 }')
cpu_s=$(awk -v u="$user_us" -v s="$sys_us" 'BEGIN { printf "%.3f", (u+s) / 1000000 }')
avg_cores=$(awk -v u="$user_us" -v s="$sys_us" -v w="$wall_s" \
    'BEGIN { if (w == 0) print "0.00"; else printf "%.2f", (u+s) / 1000000 / w }')
peak_anon_shmem_mib=$(awk -v n="$peak_anon_shmem" 'BEGIN { printf "%.1f", n / 1048576 }')
peak_working_set_mib=$(awk -v n="$peak_working_set" 'BEGIN { printf "%.1f", n / 1048576 }')
peak_current_mib=$(awk -v n="$peak_current" 'BEGIN { printf "%.1f", n / 1048576 }')
peak_work_gib=$(awk -v n="$peak_work" 'BEGIN { printf "%.2f", n / 1073741824 }')
final_work_gib=$(awk -v n="$final_work" 'BEGIN { printf "%.2f", n / 1073741824 }')

printf 'mode\tworkers\tcpuset\twall_s\tcheckpoint_wall_s\tuser_s\tsys_s\tcpu_s\tavg_cpu_cores\tpeak_anon_shmem_mib\tpeak_working_set_mib\tpeak_cgroup_mib\tpeak_work_gib\tfinal_work_gib\tstatus\n' \
    > "$RESULTS/summary.tsv"
printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$MODE" "$WORKERS" "$CPUSET" "$wall_s" "$checkpoint_wall_s" "$user_s" "$sys_s" "$cpu_s" "$avg_cores" \
    "$peak_anon_shmem_mib" "$peak_working_set_mib" "$peak_current_mib" "$peak_work_gib" "$final_work_gib" "$status" \
    >> "$RESULTS/summary.tsv"

cat "$RESULTS/summary.tsv"
echo "Results and retained PostgreSQL data: $WORK_DIR"
exit "$status"
