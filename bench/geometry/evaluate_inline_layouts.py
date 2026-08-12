#!/usr/bin/env python3
"""Compare ID-ordered and spatially ordered inline OSM GeoParquet layouts.

This is deliberately a layout benchmark, not another geometry oracle.  It
requires the two roots to contain the same inline rows, checks WKB and physical
spatial bounds equality by ``(type, id)``, and then measures how the layout
changes file and row-group pruning for reproducible windows derived from the
data envelope.

The script uses a DuckDB CLI rather than installing Python packages.  It never
loads the spatial extension: GeoParquet conversion is disabled so geometry is
read as the WKB BLOB that was actually written.  Exact correctness remains the
default for regional extracts.  ``--correctness-mode scalable`` avoids a full
keyed join: it scans each layout independently for order-independent global
fingerprints and joins only a deterministic hash sample.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from typing import Any


RAW_COLUMNS = [
    "id",
    "tags",
    "lat",
    "lon",
    "nds",
    "members",
    "changeset",
    "timestamp",
    "uid",
    "user",
    "version",
    "visible",
]
NON_POINT_INLINE_COLUMNS = RAW_COLUMNS + ["geometry", "bbox"]
POINT_INLINE_COLUMNS = RAW_COLUMNS + ["geometry"]
STRUCT_BBOX_PATHS = {
    "xmin": ["bbox", "xmin"],
    "ymin": ["bbox", "ymin"],
    "xmax": ["bbox", "xmax"],
    "ymax": ["bbox", "ymax"],
}
HASH_SPACE = 1 << 64
DEFAULT_SAMPLE_SEED = 0x6A09E667F3BCC909


def inline_columns(osm_type: str) -> list[str]:
    return POINT_INLINE_COLUMNS if osm_type == "node" else NON_POINT_INLINE_COLUMNS


def bbox_paths(osm_type: str) -> dict[str, list[str]]:
    if osm_type == "node":
        return {}
    return STRUCT_BBOX_PATHS


def bbox_projection(osm_type: str) -> str:
    if osm_type == "node":
        return "struct_pack(xmin := lon, ymin := lat, xmax := lon, ymax := lat)"
    return "bbox"


def quote(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def numeric(value: Any) -> int | float | None:
    if value is None or isinstance(value, (int, float)):
        return value
    try:
        return int(value)
    except (TypeError, ValueError):
        return float(value)


def finite_float(value: Any) -> float | None:
    if value is None:
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def path_list(paths: list[Path]) -> str:
    return "[" + ", ".join(quote(path.resolve()) for path in paths) + "]"


def elapsed_seconds(value: str) -> float:
    fields = value.strip().split(":")
    if len(fields) == 3:
        hours, minutes, seconds = fields
        return int(hours) * 3600 + int(minutes) * 60 + float(seconds)
    if len(fields) == 2:
        minutes, seconds = fields
        return int(minutes) * 60 + float(seconds)
    return float(value)


def parse_gnu_time(path: Path | None) -> dict[str, Any] | None:
    if path is None:
        return None
    text = path.read_text()

    def field(label: str) -> str | None:
        match = re.search(rf"^\s*{re.escape(label)}:\s*(.+?)\s*$", text, re.MULTILINE)
        return match.group(1) if match else None

    user = field("User time (seconds)")
    system = field("System time (seconds)")
    wall = field("Elapsed (wall clock) time (h:mm:ss or m:ss)")
    rss = field("Maximum resident set size (kbytes)")
    status = field("Exit status")
    command_match = re.search(
        r'^\s*Command being timed: "(.*)"\s*$', text, re.MULTILINE
    )
    if not all((user, system, wall, rss, status)):
        raise ValueError(f"{path} is not GNU /usr/bin/time -v output")
    return {
        "path": str(path.resolve()),
        "command": command_match.group(1) if command_match else None,
        "user_s": float(user),
        "system_s": float(system),
        "cpu_s": float(user) + float(system),
        "wall_s": elapsed_seconds(wall),
        "max_rss_kib": int(rss),
        "exit_status": int(status),
    }


def read_json(path: Path | None) -> dict[str, Any] | None:
    if path is None:
        return None
    value = json.loads(path.read_text())
    if not isinstance(value, dict):
        raise ValueError(f"{path} does not contain a JSON object")
    return value


@dataclass
class DuckDB:
    executable: Path
    threads: int
    memory_limit: str
    temp_directory: Path

    def settings(self) -> str:
        return " ".join(
            [
                f"SET threads={self.threads};",
                f"SET memory_limit={quote(self.memory_limit)};",
                f"SET temp_directory={quote(self.temp_directory)};",
                "SET preserve_insertion_order=false;",
                "SET enable_geoparquet_conversion=false;",
            ]
        )

    def query(self, sql: str) -> list[dict[str, Any]]:
        completed = subprocess.run(
            [str(self.executable), "-json", "-c", self.settings() + " " + sql],
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        if completed.returncode != 0:
            raise RuntimeError(
                f"DuckDB failed ({completed.returncode})\n"
                f"stderr:\n{completed.stderr}\nSQL:\n{sql}"
            )
        try:
            value = json.loads(completed.stdout)
        except json.JSONDecodeError as error:
            raise RuntimeError(
                f"DuckDB did not return JSON: {error}\n"
                f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
            ) from error
        if not isinstance(value, list):
            raise RuntimeError(f"unexpected DuckDB JSON result: {value!r}")
        return value

    def profiled_query(
        self, sql: str, profile_path: Path
    ) -> tuple[dict[str, Any], dict[str, Any], float]:
        statement = (
            self.settings()
            + " PRAGMA enable_profiling='json';"
            + f" PRAGMA profiling_output={quote(profile_path)};"
            + " "
            + sql
        )
        started = time.perf_counter()
        completed = subprocess.run(
            [str(self.executable), "-json", "-c", statement],
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        process_wall = time.perf_counter() - started
        if completed.returncode != 0:
            raise RuntimeError(
                f"profiled DuckDB query failed ({completed.returncode})\n"
                f"stderr:\n{completed.stderr}\nSQL:\n{sql}"
            )
        rows = json.loads(completed.stdout)
        if len(rows) != 1:
            raise RuntimeError(f"expected one aggregate result, got {rows!r}")
        profile = json.loads(profile_path.read_text())
        return rows[0], profile, process_wall


def resolve_duckdb(value: str | None) -> Path:
    candidate = value or os.environ.get("DUCKDB_BIN") or "duckdb"
    resolved = shutil.which(candidate)
    if resolved is None:
        path = Path(candidate)
        if path.is_file() and os.access(path, os.X_OK):
            resolved = str(path)
    if resolved is None:
        raise ValueError("DuckDB CLI not found; pass --duckdb or set DUCKDB_BIN")
    return Path(resolved).resolve()


def parquet_files(root: Path, osm_type: str) -> list[Path]:
    directory = root / f"type={osm_type}"
    files = sorted(directory.rglob("*.parquet"))
    if not files:
        raise ValueError(f"no Parquet files below {directory}")
    return files


def describe(db: DuckDB, files: list[Path]) -> list[dict[str, Any]]:
    return db.query(
        "DESCRIBE SELECT * FROM read_parquet("
        + path_list(files)
        + ", hive_partitioning=false, union_by_name=false);"
    )


def validate_schema(schema: list[dict[str, Any]], osm_type: str) -> list[str]:
    failures: list[str] = []
    names = [row["column_name"] for row in schema]
    expected = inline_columns(osm_type)
    if names != expected:
        failures.append(f"columns are {names!r}, expected {expected!r}")
        return failures
    types = {row["column_name"]: row["column_type"] for row in schema}
    if types["id"] != "BIGINT":
        failures.append(f"id type is {types['id']}, expected BIGINT")
    if types["geometry"] not in {"BLOB", "BINARY", "BYTEA"}:
        failures.append(
            "geometry type with GeoParquet conversion disabled is "
            f"{types['geometry']}, expected BLOB"
        )
    if osm_type != "node":
        bbox_type = types["bbox"].replace('"', "").lower()
        for name in STRUCT_BBOX_PATHS:
            if name not in bbox_type or "double" not in bbox_type:
                failures.append(
                    f"bbox type is missing {name} DOUBLE: {types['bbox']}"
                )
                break
    return failures


def file_metadata(db: DuckDB, files: list[Path]) -> list[dict[str, Any]]:
    rows = db.query(
        "SELECT file_name, num_rows, num_row_groups, file_size_bytes "
        f"FROM parquet_file_metadata({path_list(files)}) ORDER BY file_name;"
    )
    for row in rows:
        for key in ("num_rows", "num_row_groups", "file_size_bytes"):
            row[key] = int(numeric(row[key]))
    return rows


def spatial_lane_summary(files: list[dict[str, Any]]) -> dict[str, Any] | None:
    lanes: dict[str, dict[str, int]] = {}
    unmatched: list[str] = []
    for item in files:
        stem = Path(item["file_name"]).name
        bucket = re.search(r"_b(\d+)_\d+(?:\.zstd)?\.parquet$", stem)
        overflow = re.search(r"_overflow_\d+(?:\.zstd)?\.parquet$", stem)
        if bucket:
            lane = f"bucket_{int(bucket.group(1)):03d}"
        elif overflow:
            lane = "overflow"
        else:
            unmatched.append(stem)
            continue
        aggregate = lanes.setdefault(lane, {"files": 0, "rows": 0, "bytes": 0})
        aggregate["files"] += 1
        aggregate["rows"] += item["num_rows"]
        aggregate["bytes"] += item["file_size_bytes"]
    if not lanes:
        return None
    bucket_rows = [
        item["rows"] for lane, item in lanes.items() if lane.startswith("bucket_")
    ]
    total_rows = sum(item["rows"] for item in lanes.values())
    overflow = lanes.get("overflow", {"files": 0, "rows": 0, "bytes": 0})
    return {
        "nonempty_buckets": len(bucket_rows),
        "bucket_rows": {
            "min": min(bucket_rows) if bucket_rows else None,
            "median": statistics.median(bucket_rows) if bucket_rows else None,
            "max": max(bucket_rows) if bucket_rows else None,
        },
        "overflow": {
            **overflow,
            "row_fraction": overflow["rows"] / total_rows if total_rows else None,
        },
        "unmatched_filenames": unmatched,
        "lanes": lanes,
    }


def geo_metadata(
    db: DuckDB, files: list[Path], osm_type: str
) -> tuple[list[dict[str, Any]], list[str]]:
    rows = db.query(
        "SELECT file_name, decode(value) AS geo "
        f"FROM parquet_kv_metadata({path_list(files)}) "
        "WHERE decode(key) = 'geo' ORDER BY file_name;"
    )
    expected_files = {str(path.resolve()) for path in files}
    seen: set[str] = set()
    parsed: list[dict[str, Any]] = []
    failures: list[str] = []
    for row in rows:
        name = row["file_name"]
        if name in seen:
            failures.append(f"duplicate geo metadata in {name}")
            continue
        seen.add(name)
        try:
            value = json.loads(row["geo"])
        except (TypeError, json.JSONDecodeError) as error:
            failures.append(f"invalid geo JSON in {name}: {error}")
            continue
        column = value.get("columns", {}).get("geometry", {})
        if value.get("version") != "1.1.0":
            failures.append(f"{name}: GeoParquet version is not 1.1.0")
        if value.get("primary_column") != "geometry":
            failures.append(f"{name}: primary_column is not geometry")
        if column.get("encoding") != "WKB":
            failures.append(f"{name}: geometry encoding is not WKB")
        covering = column.get("covering", {}).get("bbox", {})
        if osm_type == "node" and covering:
            failures.append(
                f"{name}: node lon/lat must not claim an exact geometry covering"
            )
        for bound, path in bbox_paths(osm_type).items():
            if covering.get(bound) != path:
                failures.append(
                    f"{name}: covering {bound} is {covering.get(bound)!r}, "
                    f"expected {path!r}"
                )
        bbox = column.get("bbox")
        if bbox is not None:
            if (
                not isinstance(bbox, list)
                or len(bbox) != 4
                or any(finite_float(item) is None for item in bbox)
                or float(bbox[0]) > float(bbox[2])
                or float(bbox[1]) > float(bbox[3])
            ):
                failures.append(f"{name}: invalid file bbox {bbox!r}")
                bbox = None
        parsed.append(
            {
                "file_name": name,
                "bbox": None if bbox is None else [float(item) for item in bbox],
                "geometry_types": column.get("geometry_types", []),
            }
        )
    missing = sorted(expected_files - seen)
    if missing:
        failures.append(f"{len(missing)} file(s) lack geo metadata")
    unexpected = sorted(seen - expected_files)
    if unexpected:
        failures.append(f"geo metadata named {len(unexpected)} unexpected file(s)")
    return parsed, failures


def envelope(geo: list[dict[str, Any]]) -> list[float] | None:
    boxes = [item["bbox"] for item in geo if item["bbox"] is not None]
    if not boxes:
        return None
    return [
        min(item[0] for item in boxes),
        min(item[1] for item in boxes),
        max(item[2] for item in boxes),
        max(item[3] for item in boxes),
    ]


def row_group_metadata(
    db: DuckDB, files: list[Path], osm_type: str
) -> list[dict[str, Any]]:
    # DuckDB 1.5.5 renders parquet-rs nested physical paths with a comma;
    # accept dot notation too for other table-function/producer combinations.
    if osm_type == "node":
        xmin_paths = "'lon'"
        ymin_paths = "'lat'"
        xmax_paths = "'lon'"
        ymax_paths = "'lat'"
        validity_paths = "'lon'"
    else:
        xmin_paths = "'bbox.xmin', 'bbox, xmin'"
        ymin_paths = "'bbox.ymin', 'bbox, ymin'"
        xmax_paths = "'bbox.xmax', 'bbox, xmax'"
        ymax_paths = "'bbox.ymax', 'bbox, ymax'"
        validity_paths = xmin_paths
    rows = db.query(f"""
        WITH metadata AS (
            SELECT *
            FROM parquet_metadata({path_list(files)})
        )
        SELECT
            file_name,
            row_group_id,
            max(row_group_num_rows) AS rows,
            max(row_group_compressed_bytes) AS compressed_bytes,
            max(try_cast(stats_min_value AS DOUBLE))
                FILTER (path_in_schema IN ({xmin_paths})) AS xmin,
            max(try_cast(stats_min_value AS DOUBLE))
                FILTER (path_in_schema IN ({ymin_paths})) AS ymin,
            max(try_cast(stats_max_value AS DOUBLE))
                FILTER (path_in_schema IN ({xmax_paths})) AS xmax,
            max(try_cast(stats_max_value AS DOUBLE))
                FILTER (path_in_schema IN ({ymax_paths})) AS ymax,
            max(stats_null_count)
                FILTER (path_in_schema IN ({validity_paths})) AS bbox_nulls,
            max(num_values)
                FILTER (path_in_schema IN ({validity_paths})) AS bbox_values,
            max(try_cast(stats_min_value AS BIGINT))
                FILTER (path_in_schema = 'id') AS id_min,
            max(try_cast(stats_max_value AS BIGINT))
                FILTER (path_in_schema = 'id') AS id_max
        FROM metadata
        GROUP BY file_name, row_group_id
        ORDER BY file_name, row_group_id;
    """)
    for row in rows:
        for key in (
            "row_group_id",
            "rows",
            "compressed_bytes",
            "bbox_nulls",
            "bbox_values",
            "id_min",
            "id_max",
        ):
            row[key] = numeric(row[key])
        for key in ("xmin", "ymin", "xmax", "ymax"):
            row[key] = finite_float(row[key])
    return rows


def row_group_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    sizes = [int(row["rows"]) for row in rows]
    compressed = [int(row["compressed_bytes"]) for row in rows]
    missing_bbox_stats = sum(
        1
        for row in rows
        if not (
            row["bbox_nulls"] == row["bbox_values"]
            or all(row[key] is not None for key in ("xmin", "ymin", "xmax", "ymax"))
        )
    )
    nonempty_areas = [
        max(0.0, row["xmax"] - row["xmin"])
        * max(0.0, row["ymax"] - row["ymin"])
        for row in rows
        if all(row[key] is not None for key in ("xmin", "ymin", "xmax", "ymax"))
    ]
    ordered_ranges = 0
    comparable_ranges = 0
    for previous, current in zip(rows, rows[1:]):
        if previous["id_max"] is not None and current["id_min"] is not None:
            comparable_ranges += 1
            ordered_ranges += int(previous["id_max"] <= current["id_min"])
    return {
        "row_groups": len(rows),
        "rows": sum(sizes),
        "compressed_bytes": sum(compressed),
        "rows_per_group": {
            "min": min(sizes),
            "median": statistics.median(sizes),
            "max": max(sizes),
        },
        "row_group_bbox_area_deg2": None
        if not nonempty_areas
        else {
            "min": min(nonempty_areas),
            "median": statistics.median(nonempty_areas),
            "max": max(nonempty_areas),
        },
        "missing_bbox_statistics": missing_bbox_stats,
        "adjacent_nonoverlapping_id_ranges": {
            "matching": ordered_ranges,
            "comparable": comparable_ranges,
            "fraction": None
            if comparable_ranges == 0
            else ordered_ranges / comparable_ranges,
        },
    }


def windows_for_envelope(bounds: list[float]) -> list[dict[str, Any]]:
    xmin, ymin, xmax, ymax = bounds
    if not (xmin < xmax and ymin < ymax):
        raise ValueError(f"dataset envelope has no area: {bounds!r}")
    dx = (xmax - xmin) / 4.0
    dy = (ymax - ymin) / 4.0
    windows = []
    for row in range(4):
        for column in range(4):
            windows.append(
                {
                    "name": f"r{row}c{column}",
                    "row": row,
                    "column": column,
                    "bbox": [
                        xmin + column * dx,
                        ymin + row * dy,
                        xmin + (column + 1) * dx,
                        ymin + (row + 1) * dy,
                    ],
                    "timed": row in (1, 2) and column in (1, 2),
                }
            )
    return windows


def pruning_for_window(
    groups: list[dict[str, Any]], window: list[float]
) -> dict[str, Any]:
    wxmin, wymin, wxmax, wymax = window
    candidates: list[dict[str, Any]] = []
    unknown = 0
    for group in groups:
        if group["bbox_nulls"] == group["bbox_values"]:
            continue
        if not all(
            group[key] is not None for key in ("xmin", "ymin", "xmax", "ymax")
        ):
            unknown += 1
            candidates.append(group)
            continue
        if not (
            group["xmax"] < wxmin
            or group["xmin"] > wxmax
            or group["ymax"] < wymin
            or group["ymin"] > wymax
        ):
            candidates.append(group)
    total_rows = sum(int(group["rows"]) for group in groups)
    total_bytes = sum(int(group["compressed_bytes"]) for group in groups)
    candidate_rows = sum(int(group["rows"]) for group in candidates)
    candidate_bytes = sum(int(group["compressed_bytes"]) for group in candidates)
    return {
        "candidate_files": len({group["file_name"] for group in candidates}),
        "total_files": len({group["file_name"] for group in groups}),
        "candidate_row_groups": len(candidates),
        "total_row_groups": len(groups),
        "candidate_rows": candidate_rows,
        "total_rows": total_rows,
        "candidate_compressed_bytes": candidate_bytes,
        "total_compressed_bytes": total_bytes,
        "candidate_row_fraction": candidate_rows / total_rows if total_rows else None,
        "candidate_compressed_byte_fraction": candidate_bytes / total_bytes
        if total_bytes
        else None,
        "candidate_groups_with_unknown_bbox_statistics": unknown,
    }


def scan_metrics(profile: dict[str, Any]) -> dict[str, Any]:
    scans: list[dict[str, Any]] = []

    def visit(node: dict[str, Any]) -> None:
        if node.get("operator_type") == "TABLE_SCAN" or "PARQUET" in str(
            node.get("operator_name", "")
        ).upper():
            scans.append(node)
        for child in node.get("children", []):
            visit(child)

    visit(profile)
    return {
        "profile_latency_s": numeric(profile.get("latency")),
        "profile_cpu_s": numeric(profile.get("cpu_time")),
        "total_bytes_read": numeric(profile.get("total_bytes_read")),
        "peak_buffer_memory_bytes": numeric(profile.get("system_peak_buffer_memory")),
        "peak_temp_bytes": numeric(profile.get("system_peak_temp_dir_size")),
        "scan_operator_rows_scanned": sum(
            int(numeric(node.get("operator_rows_scanned")) or 0) for node in scans
        ),
        "scan_operator_cardinality": sum(
            int(numeric(node.get("operator_cardinality")) or 0) for node in scans
        ),
        "scan_extra_info": [node.get("extra_info", {}) for node in scans],
    }


def spatial_query_sql(
    files: list[Path], bounds: list[float], osm_type: str
) -> str:
    xmin, ymin, xmax, ymax = (format(value, ".17g") for value in bounds)
    if osm_type == "node":
        predicate = (
            f"lon >= {xmin} AND lon <= {xmax} "
            f"AND lat >= {ymin} AND lat <= {ymax}"
        )
    else:
        predicate = (
            f"bbox.xmax >= {xmin} AND bbox.xmin <= {xmax} "
            f"AND bbox.ymax >= {ymin} AND bbox.ymin <= {ymax}"
        )
    return f"""
        SELECT
            count(*) AS feature_count,
            coalesce(sum(octet_length(geometry)), 0) AS geometry_bytes,
            coalesce(sum(id::HUGEINT), 0) AS id_sum
        FROM read_parquet(
            {path_list(files)},
            hive_partitioning=false,
            union_by_name=false
        )
        WHERE {predicate};
    """


def summarize_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    keys = [
        "process_wall_s",
        "profile_latency_s",
        "profile_cpu_s",
        "total_bytes_read",
        "peak_buffer_memory_bytes",
        "peak_temp_bytes",
        "scan_operator_rows_scanned",
        "scan_operator_cardinality",
    ]
    summary: dict[str, Any] = {"runs": runs}
    for key in keys:
        values = [run[key] for run in runs if run.get(key) is not None]
        summary[f"median_{key}"] = statistics.median(values) if values else None
    return summary


def profile_queries(
    db: DuckDB,
    layouts: dict[str, dict[str, list[Path]]],
    osm_types: list[str],
    windows: list[dict[str, Any]],
    repetitions: int,
    profile_directory: Path,
) -> tuple[dict[str, Any], list[str]]:
    result: dict[str, Any] = {layout: {} for layout in layouts}
    failures: list[str] = []
    for osm_type in osm_types:
        for window in (item for item in windows if item["timed"]):
            per_layout: dict[str, list[dict[str, Any]]] = {
                layout: [] for layout in layouts
            }
            expected_result: dict[str, Any] | None = None
            for repetition in range(repetitions):
                order = list(layouts)
                if repetition % 2:
                    order.reverse()
                for layout in order:
                    profile_path = (
                        profile_directory
                        / f"{osm_type}-{window['name']}-{layout}-{repetition}.json"
                    )
                    row, profile, process_wall = db.profiled_query(
                        spatial_query_sql(
                            layouts[layout][osm_type], window["bbox"], osm_type
                        ),
                        profile_path,
                    )
                    normalized_result = {
                        key: numeric(value) for key, value in row.items()
                    }
                    if expected_result is None:
                        expected_result = normalized_result
                    elif normalized_result != expected_result:
                        failures.append(
                            "timed query result differs for "
                            f"{osm_type}/{window['name']}: "
                            f"{normalized_result!r} != {expected_result!r}"
                        )
                    metrics = scan_metrics(profile)
                    metrics.update(
                        {
                            "repetition": repetition,
                            "process_wall_s": process_wall,
                            "result": normalized_result,
                        }
                    )
                    per_layout[layout].append(metrics)
            for layout, runs in per_layout.items():
                result[layout].setdefault(osm_type, {})[
                    window["name"]
                ] = summarize_runs(runs)
    return result, failures


def fingerprint_signature(
    db: DuckDB,
    files: list[Path],
    osm_type: str,
    *,
    include_unique_ids: bool,
) -> dict[str, Any]:
    columns = ", ".join(inline_columns(osm_type))
    fingerprint_expr = f"hash({columns})"
    bounds = bbox_projection(osm_type)
    unique_ids = "count(DISTINCT id) AS unique_ids," if include_unique_ids else ""
    row = db.query(f"""
        SELECT
            count(*) AS rows,
            {unique_ids}
            count(*) FILTER (WHERE geometry IS NULL) AS null_geometries,
            bit_xor(hash(id)) AS id_xor,
            sum(hash(id)::HUGEINT) AS id_sum,
            bit_xor(hash(id, geometry)) AS keyed_geometry_xor,
            sum(hash(id, geometry)::HUGEINT) AS keyed_geometry_sum,
            bit_xor(hash(id, {bounds})) AS keyed_bounds_xor,
            sum(hash(id, {bounds})::HUGEINT) AS keyed_bounds_sum,
            bit_xor({fingerprint_expr}) AS all_columns_xor,
            sum(({fingerprint_expr})::HUGEINT) AS all_columns_sum
        FROM read_parquet(
            {path_list(files)},
            hive_partitioning=false,
            union_by_name=false
        );
    """)[0]
    return {key: numeric(value) for key, value in row.items()}


def exact_keyed_comparison(
    db: DuckDB, id_files: list[Path], spatial_files: list[Path], osm_type: str
) -> dict[str, int]:
    bounds = bbox_projection(osm_type)
    exact = db.query(f"""
        WITH id_layout AS (
            SELECT id, geometry, {bounds} AS bounds, true AS id_present
            FROM read_parquet(
                {path_list(id_files)},
                hive_partitioning=false,
                union_by_name=false
            )
        ), spatial_layout AS (
            SELECT id, geometry, {bounds} AS bounds, true AS spatial_present
            FROM read_parquet(
                {path_list(spatial_files)},
                hive_partitioning=false,
                union_by_name=false
            )
        )
        SELECT
            count(*) FILTER (WHERE id_present IS NULL) AS missing_from_id,
            count(*) FILTER (WHERE spatial_present IS NULL) AS missing_from_spatial,
            count(*) FILTER (
                WHERE id_present AND spatial_present
                  AND id_layout.geometry IS DISTINCT FROM spatial_layout.geometry
            ) AS geometry_mismatches,
            count(*) FILTER (
                WHERE id_present AND spatial_present
                  AND id_layout.bounds IS DISTINCT FROM spatial_layout.bounds
            ) AS spatial_bounds_mismatches
        FROM id_layout
        FULL OUTER JOIN spatial_layout USING (id);
    """)[0]
    return {key: int(numeric(value)) for key, value in exact.items()}


def sample_plan(row_count: int, target_rows: int, seed: int) -> dict[str, Any]:
    if row_count < 0:
        raise ValueError("sample row count cannot be negative")
    if target_rows <= 0:
        raise ValueError("sample target must be positive")
    if not 0 <= seed < HASH_SPACE:
        raise ValueError("sample seed must be an unsigned 64-bit integer")
    if row_count == 0 or target_rows >= row_count:
        return {
            "target_rows": target_rows,
            "seed": seed,
            "threshold_exclusive": None,
            "expected_fraction": 1.0,
            "predicate": "true",
        }
    threshold = max(1, target_rows * HASH_SPACE // row_count)
    return {
        "target_rows": target_rows,
        "seed": seed,
        "threshold_exclusive": threshold,
        "expected_fraction": threshold / HASH_SPACE,
        "predicate": (
            f"hash(id, {seed}::UBIGINT) < "
            f"{threshold}::UHUGEINT"
        ),
    }


def packed_raw_columns() -> str:
    # Explicit field names make the exact comparison independent of DuckDB's
    # display names for unnamed ROW values.  Geometry and derived/physical
    # bounds are compared separately as well as in the global fingerprint.
    return "struct_pack(" + ", ".join(
        f"raw_{column} := {column}"
        for column in RAW_COLUMNS
        if column != "id"
    ) + ")"


def sampled_keyed_comparison(
    db: DuckDB,
    id_files: list[Path],
    spatial_files: list[Path],
    osm_type: str,
    plan: dict[str, Any],
) -> dict[str, Any]:
    bounds = bbox_projection(osm_type)
    raw = packed_raw_columns()
    predicate = plan["predicate"]
    row = db.query(f"""
        WITH id_layout AS MATERIALIZED (
            SELECT
                id,
                {raw} AS raw_columns,
                geometry,
                {bounds} AS bounds,
                true AS id_present
            FROM read_parquet(
                {path_list(id_files)},
                hive_partitioning=false,
                union_by_name=false
            )
            WHERE {predicate}
        ), spatial_layout AS MATERIALIZED (
            SELECT
                id,
                {raw} AS raw_columns,
                geometry,
                {bounds} AS bounds,
                true AS spatial_present
            FROM read_parquet(
                {path_list(spatial_files)},
                hive_partitioning=false,
                union_by_name=false
            )
            WHERE {predicate}
        )
        SELECT
            (SELECT count(*) FROM id_layout) AS id_sample_rows,
            (SELECT count(DISTINCT id) FROM id_layout) AS id_sample_unique_ids,
            (SELECT count(*) FROM spatial_layout) AS spatial_sample_rows,
            (SELECT count(DISTINCT id) FROM spatial_layout)
                AS spatial_sample_unique_ids,
            count(*) FILTER (WHERE id_present IS NULL) AS missing_from_id,
            count(*) FILTER (WHERE spatial_present IS NULL) AS missing_from_spatial,
            count(*) FILTER (
                WHERE id_present AND spatial_present
                  AND id_layout.geometry IS DISTINCT FROM spatial_layout.geometry
            ) AS geometry_mismatches,
            count(*) FILTER (
                WHERE id_present AND spatial_present
                  AND id_layout.bounds IS DISTINCT FROM spatial_layout.bounds
            ) AS spatial_bounds_mismatches,
            count(*) FILTER (
                WHERE id_present AND spatial_present
                  AND id_layout.raw_columns
                      IS DISTINCT FROM spatial_layout.raw_columns
            ) AS raw_column_mismatches
        FROM id_layout
        FULL OUTER JOIN spatial_layout USING (id);
    """)[0]
    comparison = {key: int(numeric(value)) for key, value in row.items()}
    return {
        key: value for key, value in plan.items() if key != "predicate"
    } | {"comparison": comparison}


def correctness(
    db: DuckDB,
    id_files: list[Path],
    spatial_files: list[Path],
    osm_type: str,
    *,
    mode: str = "exact",
    sample_rows: int = 100_000,
    sample_seed: int = DEFAULT_SAMPLE_SEED,
) -> dict[str, Any]:
    include_unique_ids = mode == "exact"
    id_signature = fingerprint_signature(
        db, id_files, osm_type, include_unique_ids=include_unique_ids
    )
    spatial_signature = fingerprint_signature(
        db, spatial_files, osm_type, include_unique_ids=include_unique_ids
    )
    signatures_match = id_signature == spatial_signature

    common = {
        "mode": mode,
        "fingerprint": {
            "algorithm": "DuckDB hash + commutative bit_xor and HUGEINT sum",
            "scope": (
                "global per-type ID, keyed WKB, keyed bounds, and all physical "
                "columns; probabilistic collision detection"
            ),
        },
        "id_signature": id_signature,
        "spatial_signature": spatial_signature,
        "signatures_match": signatures_match,
    }
    if mode == "exact":
        exact = exact_keyed_comparison(db, id_files, spatial_files, osm_type)
        return common | {
            "global_uniqueness_checked": True,
            "exact_keyed_comparison": exact,
            "match": signatures_match
            and id_signature["rows"] == id_signature["unique_ids"]
            and spatial_signature["rows"] == spatial_signature["unique_ids"]
            and not any(exact.values()),
        }
    if mode != "scalable":
        raise ValueError(f"unsupported correctness mode: {mode}")

    plan = sample_plan(
        max(int(id_signature["rows"]), int(spatial_signature["rows"])),
        sample_rows,
        sample_seed,
    )
    sample = sampled_keyed_comparison(
        db, id_files, spatial_files, osm_type, plan
    )
    comparison = sample["comparison"]
    sample_unique = (
        comparison["id_sample_rows"] == comparison["id_sample_unique_ids"]
        and comparison["spatial_sample_rows"]
        == comparison["spatial_sample_unique_ids"]
    )
    mismatch_keys = [
        "missing_from_id",
        "missing_from_spatial",
        "geometry_mismatches",
        "spatial_bounds_mismatches",
        "raw_column_mismatches",
    ]
    return common | {
        "global_uniqueness_checked": False,
        "sampled_keyed_comparison": sample,
        "sample_uniqueness_checked": True,
        "match": signatures_match
        and sample_unique
        and not any(comparison[key] for key in mismatch_keys),
    }


def layout_partition_report(
    db: DuckDB, files: list[Path], osm_type: str
) -> tuple[dict[str, Any], list[str], list[dict[str, Any]]]:
    schema = describe(db, files)
    failures = validate_schema(schema, osm_type)
    parquet_files_metadata = file_metadata(db, files)
    geo, geo_failures = geo_metadata(db, files, osm_type)
    failures.extend(geo_failures)
    groups = row_group_metadata(db, files, osm_type)
    filesystem_bytes = sum(path.stat().st_size for path in files)
    report = {
        "files": len(files),
        "filesystem_bytes": filesystem_bytes,
        "parquet_file_bytes": sum(
            row["file_size_bytes"] for row in parquet_files_metadata
        ),
        "rows": sum(row["num_rows"] for row in parquet_files_metadata),
        "row_groups": sum(row["num_row_groups"] for row in parquet_files_metadata),
        "spatial_lanes": spatial_lane_summary(parquet_files_metadata),
        "schema": schema,
        "geo_metadata": {
            "files_with_bbox": sum(item["bbox"] is not None for item in geo),
            "envelope": envelope(geo),
            "geometry_types": sorted(
                {value for item in geo for value in item["geometry_types"]}
            ),
        },
        "row_group_layout": row_group_summary(groups),
    }
    return report, failures, groups


def aggregate_envelope(
    reports: dict[str, dict[str, dict[str, Any]]], layout: str, osm_types: list[str]
) -> list[float] | None:
    boxes = [
        reports[layout][osm_type]["geo_metadata"]["envelope"]
        for osm_type in osm_types
        if reports[layout][osm_type]["geo_metadata"]["envelope"] is not None
    ]
    if not boxes:
        return None
    return [
        min(item[0] for item in boxes),
        min(item[1] for item in boxes),
        max(item[2] for item in boxes),
        max(item[3] for item in boxes),
    ]


def layout_totals(
    reports: dict[str, dict[str, dict[str, Any]]],
    layout: str,
    osm_types: list[str],
) -> dict[str, int]:
    keys = [
        "files",
        "filesystem_bytes",
        "parquet_file_bytes",
        "rows",
        "row_groups",
    ]
    return {
        key: sum(int(reports[layout][osm_type][key]) for osm_type in osm_types)
        for key in keys
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--id-root", required=True, type=Path)
    parser.add_argument("--spatial-root", required=True, type=Path)
    parser.add_argument(
        "--type",
        dest="osm_types",
        action="append",
        choices=["node", "way", "relation"],
        help="partition to compare; repeat as needed (default: node and way)",
    )
    parser.add_argument("--duckdb", help="DuckDB CLI (default: $DUCKDB_BIN or PATH)")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--memory-limit", default="8GB")
    parser.add_argument(
        "--temp-directory",
        type=Path,
        help="DuckDB spill parent (default: a unique child below /tmp)",
    )
    parser.add_argument("--query-repetitions", type=int, default=3)
    parser.add_argument(
        "--skip-timed-queries",
        action="store_true",
        help="validate metadata/correctness without running the bbox scan benchmark",
    )
    parser.add_argument(
        "--correctness-mode",
        choices=["exact", "scalable"],
        default="exact",
        help=(
            "exact performs the historical full keyed join (default); scalable "
            "uses global fingerprints plus a bounded deterministic sample join"
        ),
    )
    parser.add_argument(
        "--correctness-sample-rows",
        type=int,
        default=100_000,
        help="expected keyed sample rows per type in scalable mode",
    )
    parser.add_argument(
        "--correctness-sample-seed",
        type=int,
        default=DEFAULT_SAMPLE_SEED,
        help="unsigned 64-bit seed for scalable deterministic ID sampling",
    )
    parser.add_argument("--id-time", type=Path, help="GNU /usr/bin/time -v output")
    parser.add_argument(
        "--spatial-time", type=Path, help="GNU /usr/bin/time -v output"
    )
    parser.add_argument("--id-phases", type=Path, help="inline-ID phase telemetry JSON")
    parser.add_argument(
        "--spatial-phases", type=Path, help="inline-spatial phase telemetry JSON"
    )
    parser.add_argument("--json", type=Path, help="write the complete report here")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.threads <= 0 or args.query_repetitions <= 0:
        raise ValueError("--threads and --query-repetitions must be positive")
    if args.correctness_sample_rows <= 0:
        raise ValueError("--correctness-sample-rows must be positive")
    if not 0 <= args.correctness_sample_seed < HASH_SPACE:
        raise ValueError(
            "--correctness-sample-seed must be an unsigned 64-bit integer"
        )
    id_root = args.id_root.resolve()
    spatial_root = args.spatial_root.resolve()
    if id_root == spatial_root:
        raise ValueError("--id-root and --spatial-root must differ")
    osm_types = args.osm_types or ["node", "way"]
    layouts = {
        "inline_id": {
            osm_type: parquet_files(id_root, osm_type) for osm_type in osm_types
        },
        "inline_spatial": {
            osm_type: parquet_files(spatial_root, osm_type) for osm_type in osm_types
        },
    }
    duckdb_path = resolve_duckdb(args.duckdb)

    owned_temp: tempfile.TemporaryDirectory[str] | None = None
    if args.temp_directory is None:
        owned_temp = tempfile.TemporaryDirectory(prefix="osm-inline-layout-duckdb.")
        temp_directory = Path(owned_temp.name)
    else:
        temp_directory = args.temp_directory.resolve()
        temp_directory.mkdir(parents=True, exist_ok=True)
    profile_directory = temp_directory / "profiles"
    profile_directory.mkdir(exist_ok=True)
    db = DuckDB(duckdb_path, args.threads, args.memory_limit, temp_directory)

    version = db.query("SELECT version() AS version;")[0]["version"]
    failures: list[str] = []
    layout_reports: dict[str, dict[str, dict[str, Any]]] = {
        layout: {} for layout in layouts
    }
    row_groups: dict[str, dict[str, list[dict[str, Any]]]] = {
        layout: {} for layout in layouts
    }
    for layout in layouts:
        for osm_type in osm_types:
            report, partition_failures, groups = layout_partition_report(
                db, layouts[layout][osm_type], osm_type
            )
            layout_reports[layout][osm_type] = report
            row_groups[layout][osm_type] = groups
            failures.extend(
                f"{layout}/type={osm_type}: {failure}"
                for failure in partition_failures
            )

    for osm_type in osm_types:
        id_schema = layout_reports["inline_id"][osm_type]["schema"]
        spatial_schema = layout_reports["inline_spatial"][osm_type]["schema"]
        if id_schema != spatial_schema:
            failures.append(f"type={osm_type}: layouts have different schemas")

    id_envelope = aggregate_envelope(layout_reports, "inline_id", osm_types)
    spatial_envelope = aggregate_envelope(
        layout_reports, "inline_spatial", osm_types
    )
    if id_envelope is None:
        raise ValueError("inline ID layout has no non-null geometry file bbox")
    if id_envelope != spatial_envelope:
        failures.append(
            f"layout envelopes differ: {id_envelope!r} != {spatial_envelope!r}"
        )
    windows = windows_for_envelope(id_envelope)

    pruning: dict[str, dict[str, dict[str, Any]]] = {
        layout: {} for layout in layouts
    }
    for layout in layouts:
        for osm_type in osm_types:
            pruning[layout][osm_type] = {
                window["name"]: pruning_for_window(
                    row_groups[layout][osm_type], window["bbox"]
                )
                for window in windows
            }

    timed_queries, query_failures = ({layout: {} for layout in layouts}, [])
    if not args.skip_timed_queries:
        timed_queries, query_failures = profile_queries(
            db,
            layouts,
            osm_types,
            windows,
            args.query_repetitions,
            profile_directory,
        )
    failures.extend(query_failures)

    comparisons: dict[str, Any] = {}
    for osm_type in osm_types:
        comparison = correctness(
            db,
            layouts["inline_id"][osm_type],
            layouts["inline_spatial"][osm_type],
            osm_type,
            mode=args.correctness_mode,
            sample_rows=args.correctness_sample_rows,
            sample_seed=args.correctness_sample_seed,
        )
        comparisons[osm_type] = comparison
        if not comparison["match"]:
            failures.append(f"type={osm_type}: keyed inline rows do not match")

    report = {
        "benchmark": "osm-inline-id-vs-spatial-layout-v1",
        "duckdb": {"path": str(duckdb_path), "version": version},
        "settings": {
            "threads": args.threads,
            "memory_limit": args.memory_limit,
            "query_repetitions": args.query_repetitions,
            "skip_timed_queries": args.skip_timed_queries,
            "correctness_mode": args.correctness_mode,
            "correctness_sample_rows": args.correctness_sample_rows,
            "correctness_sample_seed": args.correctness_sample_seed,
            "query_cache_note": (
                "Timed bbox queries were skipped."
                if args.skip_timed_queries
                else (
                    "Parquet footers were read before timing; data queries are "
                    "interleaved between layouts and later repetitions may benefit "
                    "from the OS cache."
                )
            ),
        },
        "roots": {
            "inline_id": str(id_root),
            "inline_spatial": str(spatial_root),
        },
        "writer_resources": {
            "inline_id": parse_gnu_time(args.id_time),
            "inline_spatial": parse_gnu_time(args.spatial_time),
        },
        "writer_phase_telemetry": {
            "inline_id": read_json(args.id_phases),
            "inline_spatial": read_json(args.spatial_phases),
        },
        "dataset_envelope": id_envelope,
        "grid": {
            "definition": (
                "4x4 equal coordinate-width cells over the actual "
                "file-bbox envelope"
            ),
            "windows": windows,
            "timed_windows": [window["name"] for window in windows if window["timed"]],
        },
        "layout_totals": {
            layout: layout_totals(layout_reports, layout, osm_types)
            for layout in layouts
        },
        "layouts": layout_reports,
        "correctness": comparisons,
        "metadata_pruning": pruning,
        "timed_bbox_queries": timed_queries,
        "failures": failures,
        "match": not failures,
    }

    rendered = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(rendered)
    else:
        sys.stdout.write(rendered)

    print(
        f"inline layout comparison: {'MATCH' if not failures else 'MISMATCH'}; "
        f"envelope={id_envelope}; timed windows="
        + (
            "skipped"
            if args.skip_timed_queries
            else ",".join(
                window["name"] for window in windows if window["timed"]
            )
        ),
        file=sys.stderr,
    )
    for osm_type in osm_types:
        id_report = layout_reports["inline_id"][osm_type]
        spatial_report = layout_reports["inline_spatial"][osm_type]
        id_fractions = [
            pruning["inline_id"][osm_type][window["name"]][
                "candidate_compressed_byte_fraction"
            ]
            for window in windows
        ]
        spatial_fractions = [
            pruning["inline_spatial"][osm_type][window["name"]][
                "candidate_compressed_byte_fraction"
            ]
            for window in windows
        ]
        print(
            f"type={osm_type}: rows={id_report['rows']:,}; "
            f"files {id_report['files']} -> {spatial_report['files']}; "
            f"median 4x4 candidate bytes "
            f"{statistics.median(id_fractions):.3f} -> "
            f"{statistics.median(spatial_fractions):.3f}",
            file=sys.stderr,
        )
    if args.json:
        print(f"report: {args.json.resolve()}", file=sys.stderr)
    if owned_temp is not None:
        owned_temp.cleanup()
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
