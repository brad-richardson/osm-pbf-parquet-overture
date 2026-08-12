#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
"""Build node and way GeoParquet geometry sidecars with DuckDB.

This is an experimental, deliberately small projection: every input node and
way becomes one ``(id, geometry)`` row under ``type=node`` or ``type=way``.
It can either read an OSM PBF directly (two PBF scans) or consume this repo's
existing raw Parquet output (one node scan and one way scan).

Way semantics intentionally mirror Overture's Sedona implementation.  They
are documented in ``bench/geometry/README.md`` and pinned by the fixture smoke
test. Relations and invalid-polygon repair are out of scope for this first
experiment; invalid initial rings retain the right Polygon type, but their
winding is not claimed to be byte-identical to JTS in every degenerate case.
"""

from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import shutil
import tempfile
import time

import duckdb


GEOMETRY_RULES = "overture-tf-data-platform-ddb5b13b-node-way-v1"


AREA_PREDICATE = """
(
       tags['aeroway'] IS NOT NULL
    OR tags['amenity'] IS NOT NULL
    OR (tags['boundary'] IS NOT NULL AND tags['boundary'] <> 'place')
    OR tags['building'] IS NOT NULL
    OR tags['building:part'] IS NOT NULL
    OR tags['golf'] IS NOT NULL
    OR tags['harbour'] IS NOT NULL
    OR tags['historic'] IS NOT NULL
    OR tags['landuse'] IS NOT NULL
    OR (tags['leisure'] IS NOT NULL AND tags['leisure'] <> 'track')
    OR tags['man_made'] IS NOT NULL
    OR tags['military'] IS NOT NULL
    OR tags['natural'] IS NOT NULL
    OR tags['office'] IS NOT NULL
    OR tags['place'] IS NOT NULL
    OR tags['power'] IS NOT NULL
    OR tags['public_transport'] IS NOT NULL
    OR tags['shop'] IS NOT NULL
    OR tags['sport'] IS NOT NULL
    OR tags['tourism'] IS NOT NULL
    OR tags['water'] IS NOT NULL
    OR tags['waterway'] IS NOT NULL
    OR tags['wetland'] IS NOT NULL
    OR tags['area'] IS NOT NULL
    OR len(list_filter(map_keys(tags), lambda key: starts_with(key, 'area:'))) > 0
)
AND (tags['area'] IS NULL OR tags['area'] <> 'no')
"""


def quote(value: str | Path) -> str:
    """Return a DuckDB SQL string literal."""
    return "'" + str(value).replace("'", "''") + "'"


def parse_size(value: str) -> str:
    """Reject strings that are not simple DuckDB byte-size literals."""
    stripped = value.strip()
    number = stripped
    for suffix in ("TB", "GB", "MB", "KB", "B"):
        if stripped.upper().endswith(suffix):
            number = stripped[: -len(suffix)]
            break
    try:
        parsed = float(number)
        if not math.isfinite(parsed) or parsed <= 0:
            raise ValueError
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"expected a positive byte size such as 24GB, got {value!r}"
        ) from error
    return stripped


def sources(args: argparse.Namespace) -> tuple[str, str, int]:
    if args.pbf is not None:
        pbf = args.pbf.resolve()
        if not pbf.is_file():
            raise SystemExit(f"input PBF does not exist: {pbf}")
        table = f"ST_ReadOSM({quote(pbf)})"
        nodes = f"SELECT id, lon, lat FROM {table} WHERE kind = 'node'"
        ways = f"SELECT id, tags, refs FROM {table} WHERE kind = 'way'"
        return nodes, ways, 2

    raw = args.parquet.resolve()
    node_glob = raw / "type=node" / "*.parquet"
    way_glob = raw / "type=way" / "*.parquet"
    if not list((raw / "type=node").glob("*.parquet")):
        raise SystemExit(f"no node Parquet files found at {node_glob}")
    if not list((raw / "type=way").glob("*.parquet")):
        raise SystemExit(f"no way Parquet files found at {way_glob}")
    nodes = f"SELECT id, lon, lat FROM read_parquet({quote(node_glob)})"
    ways = f"""
        SELECT id, tags, list_transform(nds, lambda node: node.ref) AS refs
        FROM read_parquet({quote(way_glob)})
    """
    return nodes, ways, 1


def copy_options(args: argparse.Namespace) -> str:
    compression = "UNCOMPRESSED" if args.compression == 0 else "ZSTD"
    level = "" if args.compression == 0 else f", COMPRESSION_LEVEL {args.compression}"
    return f"""
        FORMAT PARQUET,
        COMPRESSION {compression}{level},
        PER_THREAD_OUTPUT true,
        FILE_SIZE_BYTES {quote(args.file_target)},
        ROW_GROUP_SIZE_BYTES {quote(args.row_group_target)},
        RETURN_STATS true
    """


def way_query(way_source: str) -> str:
    # The coordinate list is assembled before geometry construction so that
    # adjacent duplicate *coordinates* can be removed exactly like the Sedona
    # LAG filter. ST_RemoveRepeatedPoints is not equivalent for a two-point
    # degenerate line: GEOS retains both endpoints while Overture emits null.
    return f"""
        WITH ways AS (
            {way_source}
        ), located AS (
            SELECT
                ways.id,
                ways.tags,
                list(
                    struct_pack(x_e7 := nodes.lon_e7, y_e7 := nodes.lat_e7)
                    ORDER BY refs.ref_position
                ) FILTER (WHERE nodes.id IS NOT NULL) AS coordinates
            FROM ways
            LEFT JOIN UNNEST(ways.refs) WITH ORDINALITY
                AS refs(node_id, ref_position) ON true
            LEFT JOIN geometry_nodes AS nodes ON nodes.id = refs.node_id
            GROUP BY ways.id, ways.tags
        ), deduplicated AS (
            SELECT
                id,
                tags,
                CASE
                    WHEN coordinates IS NULL THEN []
                    ELSE list_filter(
                        coordinates,
                        lambda point, position:
                            position = 1 OR point != coordinates[position - 1]
                    )
                END AS coordinates
            FROM located
        ), lines AS (
            SELECT
                id,
                tags,
                coordinates,
                len(coordinates) AS point_count,
                CASE
                    WHEN len(coordinates) > 1 THEN ST_MakeLine(
                        list_transform(
                            coordinates,
                            lambda point: ST_Point(
                                point.x_e7 / 10000000.0,
                                point.y_e7 / 10000000.0
                            )
                        )
                    )
                    ELSE NULL::GEOMETRY
                END AS line,
                list_sum(
                    list_transform(
                        range(1, len(coordinates) + 1),
                        lambda position:
                              CAST(coordinates[position].x_e7 AS HUGEINT)
                            * CAST(coordinates[
                                CASE
                                    WHEN position = len(coordinates) THEN 1
                                    ELSE position + 1
                                END
                              ].y_e7 AS HUGEINT)
                            - CAST(coordinates[
                                CASE
                                    WHEN position = len(coordinates) THEN 1
                                    ELSE position + 1
                                END
                              ].x_e7 AS HUGEINT)
                            * CAST(coordinates[position].y_e7 AS HUGEINT)
                    )
                ) AS signed_twice_area
            FROM deduplicated
        )
        SELECT
            id,
            CASE
                WHEN line IS NOT NULL
                 AND point_count > 3
                 AND ST_IsClosed(line)
                 AND ({AREA_PREDICATE})
                THEN ST_MakePolygon(
                    CASE
                        WHEN signed_twice_area < 0 THEN ST_Reverse(line)
                        ELSE line
                    END
                )
                ELSE line
            END AS geometry
        FROM lines
    """


def copy(con: duckdb.DuckDBPyConnection, query: str, destination: Path, options: str):
    return con.execute(
        f"COPY ({query}) TO {quote(destination)} ({options})"
    ).fetchall()


def rows_written(stats: list[tuple]) -> int:
    # RETURN_STATS columns currently begin (filename, count, ...). Keep this
    # tolerant of an empty input or future extra columns.
    return sum(int(row[1]) for row in stats if len(row) > 1 and row[1] is not None)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--pbf", type=Path, help="read OSM directly with ST_ReadOSM")
    source.add_argument(
        "--parquet",
        type=Path,
        help="read an osm-pbf-parquet output root",
    )
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--threads", type=int, default=os.cpu_count() or 1)
    parser.add_argument(
        "--memory-limit",
        type=parse_size,
        default=os.environ.get("DUCKDB_MEMORY_LIMIT", "24GB"),
    )
    parser.add_argument(
        "--temp-directory",
        type=Path,
        default=os.environ.get("DUCKDB_TEMP_DIRECTORY"),
        help="DuckDB spill directory (default: a temporary directory)",
    )
    parser.add_argument("--keep-temp", action="store_true")
    parser.add_argument("--compression", type=int, choices=range(0, 23), default=3)
    parser.add_argument("--file-target", type=parse_size, default="500MB")
    parser.add_argument("--row-group-target", type=parse_size, default="128MB")
    parser.add_argument(
        "--phases-json",
        type=Path,
        default=os.environ.get("BENCH_PHASES_JSON"),
        help="optional structured phase telemetry output",
    )
    args = parser.parse_args()

    if args.threads <= 0:
        parser.error("--threads must be greater than zero")

    output = args.output.resolve()
    existing = list(output.glob("type=*/*.parquet")) if output.exists() else []
    if existing:
        raise SystemExit(
            f"output already contains Parquet files; refusing to overwrite: {existing[0]}"
        )
    output.mkdir(parents=True, exist_ok=True)
    node_output = output / "type=node"
    way_output = output / "type=way"

    own_temp = args.temp_directory is None
    if own_temp:
        temp_directory = Path(tempfile.mkdtemp(prefix="osm-geometry-duckdb-"))
    else:
        temp_directory = args.temp_directory.resolve()
        temp_directory.mkdir(parents=True, exist_ok=True)

    node_source, way_source, input_passes = sources(args)
    phases: list[dict] = []
    started = time.monotonic()
    con = duckdb.connect()
    try:
        # INSTALL is intentionally omitted: benchmark setup should preinstall
        # extensions, and a supposedly local run must never fetch implicitly.
        con.execute("LOAD spatial")
        con.execute(f"SET threads = {args.threads}")
        con.execute(f"SET memory_limit = {quote(args.memory_limit)}")
        con.execute(f"SET temp_directory = {quote(temp_directory)}")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET enable_geoparquet_conversion = true")

        phase_start = time.monotonic()
        con.execute(f"""
            CREATE TEMP TABLE geometry_nodes AS
            SELECT
                id,
                -- JTS PrecisionModel uses Java Math.round: exact negative
                -- half-ties round toward positive infinity. DuckDB round()
                -- instead rounds them away from zero.
                CAST(floor(lon * 10000000.0 + 0.5) AS BIGINT) AS lon_e7,
                CAST(floor(lat * 10000000.0 + 0.5) AS BIGINT) AS lat_e7
            FROM ({node_source})
        """)
        node_count = con.execute("SELECT count(*) FROM geometry_nodes").fetchone()[0]
        phases.append(
            {
                "name": "node_stage",
                "measurement": "exclusive",
                "wall_s": time.monotonic() - phase_start,
                "counters": {"nodes": node_count},
            }
        )

        options = copy_options(args)
        phase_start = time.monotonic()
        node_stats = copy(
            con,
            """
                SELECT
                    id,
                    CASE
                        WHEN lon_e7 IS NULL OR lat_e7 IS NULL THEN NULL::GEOMETRY
                        ELSE ST_Point(
                            lon_e7 / 10000000.0,
                            lat_e7 / 10000000.0
                        )
                    END AS geometry
                FROM geometry_nodes
            """,
            node_output,
            options,
        )
        phases.append(
            {
                "name": "node_geometry_write",
                "measurement": "fused",
                "wall_s": time.monotonic() - phase_start,
                "counters": {"rows": rows_written(node_stats)},
            }
        )

        phase_start = time.monotonic()
        way_stats = copy(con, way_query(way_source), way_output, options)
        phases.append(
            {
                "name": "way_scan_join_geometry_write",
                "measurement": "fused",
                "wall_s": time.monotonic() - phase_start,
                "counters": {"rows": rows_written(way_stats)},
            }
        )
    finally:
        con.close()
        if own_temp and not args.keep_temp:
            shutil.rmtree(temp_directory, ignore_errors=True)

    result = {
        "tool": "duckdb-geometry",
        "duckdb_version": duckdb.__version__,
        "geometry_rules": GEOMETRY_RULES,
        "source": "pbf" if args.pbf is not None else "parquet",
        "input_passes": input_passes,
        "memory_limit": args.memory_limit,
        "temp_directory": str(temp_directory),
        "phases": phases,
        "total_wall_s": time.monotonic() - started,
    }
    print(json.dumps(result, indent=2))
    if args.phases_json is not None:
        args.phases_json.parent.mkdir(parents=True, exist_ok=True)
        args.phases_json.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
