#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5", "numpy==2.4.2", "pyarrow==25.0.0"]
# ///
"""Compare nullable Polygon/MultiPolygon GeoParquet relation geometry.

Both roots must contain ``type=relation/*.parquet`` files. The reference has
exactly an int64 ``id`` and binary-WKB ``geometry`` column; the candidate may
also carry the production inline raw columns. Exact top-level geometry
type and topological equality are correctness gates.  Component/ring/point
counts and normalized/reserialized WKB are diagnostics because valid relation
builders can legitimately order equivalent rings and components differently.
"""

from __future__ import annotations

import argparse
from collections import Counter
import json
import math
import os
from pathlib import Path
import platform
import struct
import sys
import tempfile
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


RELATION_TYPES = {"Polygon", "MultiPolygon"}
DUCKDB_TO_GEOPARQUET = {
    "POLYGON": "Polygon",
    "MULTIPOLYGON": "MultiPolygon",
}


def is_wkb_binary_arrow_type(data_type: pa.DataType) -> bool:
    """Accept Parquet BYTE_ARRAY exposed as binary or GeoArrow WKB extension."""

    if isinstance(data_type, pa.ExtensionType):
        if data_type.extension_name != "geoarrow.wkb":
            return False
        data_type = data_type.storage_type
    return pa.types.is_binary(data_type)


def quote(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def parquet_files(root: Path) -> list[Path]:
    relation_dir = root / "type=relation"
    files = sorted(relation_dir.glob("*.parquet"))
    if not files:
        raise ValueError(f"no relation Parquet files below {root}")
    return files


def list_literal(paths: list[Path]) -> str:
    return "[" + ", ".join(quote(path.resolve()) for path in paths) + "]"


def _parse_wkb_geometry(
    data: memoryview, offset: int, depth: int = 0
) -> tuple[int, int] | None:
    """Return ``(end_offset, base_type)`` for structurally valid simple WKB."""

    if depth > 64 or offset + 5 > len(data):
        return None
    byte_order = data[offset]
    if byte_order not in (0, 1):
        return None
    endian = "<" if byte_order == 1 else ">"
    raw_type = struct.unpack_from(f"{endian}I", data, offset + 1)[0]
    offset += 5

    ewkb_z = bool(raw_type & 0x80000000)
    ewkb_m = bool(raw_type & 0x40000000)
    ewkb_srid = bool(raw_type & 0x20000000)
    type_code = raw_type & 0x1FFFFFFF
    iso_dimension = type_code // 1000
    if iso_dimension in (1, 2, 3):
        if ewkb_z or ewkb_m:
            return None
        base_type = type_code % 1000
        has_z = iso_dimension in (1, 3)
        has_m = iso_dimension in (2, 3)
    else:
        base_type = type_code
        has_z = ewkb_z
        has_m = ewkb_m
    if base_type not in range(1, 8):
        return None
    if ewkb_srid:
        if offset + 4 > len(data):
            return None
        offset += 4
    coordinate_bytes = (2 + int(has_z) + int(has_m)) * 8

    if base_type == 1:  # Point
        end = offset + coordinate_bytes
        return (end, base_type) if end <= len(data) else None

    if offset + 4 > len(data):
        return None
    count = struct.unpack_from(f"{endian}I", data, offset)[0]
    offset += 4
    if base_type == 2:  # LineString
        end = offset + count * coordinate_bytes
        return (end, base_type) if end <= len(data) else None
    if base_type == 3:  # Polygon
        if count > (len(data) - offset) // 4:
            return None
        for _ in range(count):
            if offset + 4 > len(data):
                return None
            point_count = struct.unpack_from(f"{endian}I", data, offset)[0]
            offset += 4
            offset += point_count * coordinate_bytes
            if offset > len(data):
                return None
        return offset, base_type

    # MultiPoint, MultiLineString, MultiPolygon, or GeometryCollection.
    if count > (len(data) - offset) // 5:
        return None
    expected_child = {4: 1, 5: 2, 6: 3}.get(base_type)
    for _ in range(count):
        child = _parse_wkb_geometry(data, offset, depth + 1)
        if child is None:
            return None
        offset, child_type = child
        if expected_child is not None and child_type != expected_child:
            return None
    return offset, base_type


def structurally_valid_wkb(value: bytes | None) -> bool | None:
    if value is None:
        return None
    data = memoryview(value)
    result = _parse_wkb_geometry(data, 0)
    return result is not None and result[0] == len(data)


def structurally_valid_wkb_arrow(values: pa.ChunkedArray) -> pa.Array:
    return pa.array(
        [structurally_valid_wkb(value.as_py()) for value in values],
        type=pa.bool_(),
    )


def _wkb_type_and_dimensions(raw_type: int) -> tuple[int, int, bool] | None:
    """Return ``(base_type, coordinate_dimension, has_srid)``."""

    ewkb_z = bool(raw_type & 0x80000000)
    ewkb_m = bool(raw_type & 0x40000000)
    ewkb_srid = bool(raw_type & 0x20000000)
    type_code = raw_type & 0x1FFFFFFF
    iso_dimension = type_code // 1000
    if iso_dimension in (1, 2, 3):
        if ewkb_z or ewkb_m:
            return None
        base_type = type_code % 1000
        dimension = 2 + int(iso_dimension in (1, 3)) + int(
            iso_dimension in (2, 3)
        )
    else:
        base_type = type_code
        dimension = 2 + int(ewkb_z) + int(ewkb_m)
    if base_type not in range(1, 8):
        return None
    return base_type, dimension, ewkb_srid


def _round_e7(value: float) -> int:
    # This deliberately matches the SQL expression used by the original
    # orientation query: floor(value * 1e7 + 0.5), including negatives.
    return int(np.floor(value * 10000000.0 + 0.5))


def _read_ring_stats(
    data: memoryview, offset: int, endian: str, count: int, dimension: int
) -> tuple[int, int] | None:
    """Return ``(end, translated E7 area2)`` without unbounded intermediates."""

    coordinate_bytes = dimension * 8
    if count > (len(data) - offset) // coordinate_bytes:
        return None
    origin_x: int | None = None
    origin_y: int | None = None
    previous_x: int | None = None
    previous_y: int | None = None
    area2 = 0
    for _ in range(count):
        try:
            x, y = struct.unpack_from(f"{endian}dd", data, offset)
        except struct.error:
            return None
        offset += coordinate_bytes
        # Keep a single bad ordinate from raising out of the Arrow UDF and
        # poisoning the whole vector. A null stats result is a hard gate.
        if not math.isfinite(x) or not math.isfinite(y):
            return None
        current_x, current_y = _round_e7(x), _round_e7(y)
        if origin_x is None:
            origin_x, origin_y = current_x, current_y
        elif previous_x is not None and previous_y is not None:
            area2 += (previous_x - origin_x) * (current_y - origin_y)
            area2 -= (current_x - origin_x) * (previous_y - origin_y)
        previous_x, previous_y = current_x, current_y
    return offset, area2


def _polygon_stats_wkb(
    data: memoryview, offset: int, depth: int = 0
) -> tuple[int, int, int, int, int, float, int, int, int] | None:
    """Return structure, E7 area, and exterior/interior winding counts."""

    if depth > 64 or offset + 5 > len(data):
        return None
    byte_order = data[offset]
    if byte_order not in (0, 1):
        return None
    endian = "<" if byte_order == 1 else ">"
    try:
        raw_type = struct.unpack_from(f"{endian}I", data, offset + 1)[0]
    except struct.error:
        return None
    offset += 5
    type_info = _wkb_type_and_dimensions(raw_type)
    if type_info is None:
        return None
    base_type, dimension, has_srid = type_info
    if has_srid:
        if offset + 4 > len(data):
            return None
        offset += 4
    if base_type in (1, 2):
        end = offset + (1 if base_type == 1 else 0) * dimension * 8
        if base_type == 2:
            if offset + 4 > len(data):
                return None
            count = struct.unpack_from(f"{endian}I", data, offset)[0]
            end = offset + 4 + count * dimension * 8
        return (end, base_type, 0, 0, 0, 0.0, 0, 0, 0) if end <= len(data) else None
    if offset + 4 > len(data):
        return None
    count = struct.unpack_from(f"{endian}I", data, offset)[0]
    offset += 4
    if base_type == 3:
        rings = points = 0
        hole_area = 0.0
        non_ccw = 0
        non_cw_interiors = 0
        zero_area_interiors = 0
        exterior_area = 0.0
        for ring_index in range(count):
            if offset + 4 > len(data):
                return None
            point_count = struct.unpack_from(f"{endian}I", data, offset)[0]
            offset += 4
            ring = _read_ring_stats(data, offset, endian, point_count, dimension)
            if ring is None:
                return None
            offset, area2 = ring
            ring_area = abs(area2) / 200_000_000_000_000.0
            rings += 1
            points += point_count
            if ring_index == 0:
                exterior_area = ring_area
                if point_count > 0 and area2 <= 0:
                    non_ccw = 1
            else:
                hole_area += ring_area
                if point_count > 0 and area2 > 0:
                    non_cw_interiors += 1
                elif point_count > 0 and area2 == 0:
                    zero_area_interiors += 1
        area = exterior_area - hole_area
        return (
            offset,
            base_type,
            0 if count == 0 else 1,
            rings,
            points,
            area,
            non_ccw,
            non_cw_interiors,
            zero_area_interiors,
        )
    if base_type == 6:
        components = count
        rings = points = non_ccw = non_cw_interiors = zero_area_interiors = 0
        area = 0.0
        for _ in range(count):
            child = _polygon_stats_wkb(data, offset, depth + 1)
            if child is None or child[1] != 3:
                return None
            (
                offset,
                _,
                _child_components,
                child_rings,
                child_points,
                child_area,
                child_non_ccw,
                child_non_cw_interiors,
                child_zero_area_interiors,
            ) = child
            rings += child_rings
            points += child_points
            area += child_area
            non_ccw += child_non_ccw
            non_cw_interiors += child_non_cw_interiors
            zero_area_interiors += child_zero_area_interiors
        return (
            offset,
            base_type,
            components,
            rings,
            points,
            area,
            non_ccw,
            non_cw_interiors,
            zero_area_interiors,
        )
    # MultiPoint, MultiLineString, and GeometryCollection are not relation
    # polygons.  They are left to the normal geometry-type gates.
    return None


def polygon_stats_wkb(
    value: bytes | None,
) -> tuple[int, int, int, float, int, int, int] | None:
    if value is None:
        return None
    result = _polygon_stats_wkb(memoryview(value), 0)
    if result is None or result[0] != len(value) or result[1] not in (3, 6):
        return None
    (
        _,
        _,
        components,
        rings,
        points,
        area,
        non_ccw,
        non_cw_interiors,
        zero_area_interiors,
    ) = result
    return (
        components,
        rings,
        points,
        area,
        non_ccw,
        non_cw_interiors,
        zero_area_interiors,
    )


def polygon_stats_wkb_arrow(values: pa.ChunkedArray) -> pa.Array:
    stats = [polygon_stats_wkb(value.as_py()) for value in values]
    fields = [
        pa.array([None if item is None else item[index] for item in stats], type=type_)
        for index, type_ in enumerate(
            (
                pa.int64(),
                pa.int64(),
                pa.int64(),
                pa.float64(),
                pa.int64(),
                pa.int64(),
                pa.int64(),
            )
        )
    ]
    return pa.StructArray.from_arrays(
        fields,
        [
            "component_count",
            "ring_count",
            "point_count",
            "area",
            "non_ccw_exteriors",
            "non_cw_interiors",
            "zero_area_interiors",
        ],
    )


def register_wkb_guard(con: duckdb.DuckDBPyConnection) -> None:
    con.create_function(
        "relation_wkb_is_structurally_valid",
        structurally_valid_wkb_arrow,
        [duckdb.sqltypes.BLOB],
        duckdb.sqltypes.BOOLEAN,
        type="arrow",
        null_handling="special",
    )
    con.create_function(
        "relation_wkb_polygon_stats",
        polygon_stats_wkb_arrow,
        [duckdb.sqltypes.BLOB],
        duckdb.struct_type(
            {
                "component_count": duckdb.sqltypes.BIGINT,
                "ring_count": duckdb.sqltypes.BIGINT,
                "point_count": duckdb.sqltypes.BIGINT,
                "area": duckdb.sqltypes.DOUBLE,
                "non_ccw_exteriors": duckdb.sqltypes.BIGINT,
                "non_cw_interiors": duckdb.sqltypes.BIGINT,
                "zero_area_interiors": duckdb.sqltypes.BIGINT,
            }
        ),
        type="arrow",
        null_handling="special",
    )


def inspect_metadata(
    label: str, files: list[Path]
) -> tuple[list[str], set[str], Counter[str], dict[Path, set[str]], int]:
    errors: list[str] = []
    declared_types: set[str] = set()
    declared_by_file: dict[Path, set[str]] = {}
    versions: Counter[str] = Counter()
    rows = 0

    for path in files:
        try:
            schema = pq.read_schema(path)
            parquet_metadata = pq.read_metadata(path)
        except Exception as error:  # PyArrow exception classes vary by failure.
            errors.append(f"{label}/relation: cannot read {path.name}: {error}")
            continue

        rows += parquet_metadata.num_rows
        exact_sidecar = schema.names == ["id", "geometry"]
        has_projection = "id" in schema.names and "geometry" in schema.names
        if label == "reference" and not exact_sidecar:
            errors.append(
                f"{label}/relation: physical columns are {schema.names!r}, "
                f"expected exactly ['id', 'geometry'], in {path.name}"
            )
        elif not has_projection:
            errors.append(
                f"{label}/relation: physical columns are {schema.names!r}, "
                f"expected at least id and geometry, in {path.name}"
            )
        else:
            if not pa.types.is_int64(schema.field("id").type):
                errors.append(
                    f"{label}/relation: id physical type is "
                    f"{schema.field('id').type}, expected int64, in {path.name}"
                )
            geometry_arrow_type = schema.field("geometry").type
            geometry_columns = [
                parquet_metadata.schema.column(index)
                for index in range(parquet_metadata.num_columns)
                if parquet_metadata.schema.column(index).path == "geometry"
            ]
            geometry_physical_type = (
                geometry_columns[0].physical_type
                if len(geometry_columns) == 1
                else "MISSING_OR_AMBIGUOUS"
            )
            if (
                not is_wkb_binary_arrow_type(geometry_arrow_type)
                or geometry_physical_type != "BYTE_ARRAY"
            ):
                errors.append(
                    f"{label}/relation: geometry physical type is "
                    f"{geometry_physical_type}/{geometry_arrow_type}, expected "
                    "Parquet BYTE_ARRAY exposed as binary or geoarrow.wkb, "
                    f"in {path.name}"
                )

        metadata = parquet_metadata.metadata or {}
        raw_geo = metadata.get(b"geo")
        if raw_geo is None:
            errors.append(f"{label}/relation: missing geo metadata in {path.name}")
            continue
        try:
            geo = json.loads(raw_geo)
        except (TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
            errors.append(
                f"{label}/relation: invalid geo JSON in {path.name}: {error}"
            )
            continue
        if not isinstance(geo, dict):
            errors.append(
                f"{label}/relation: geo metadata must be an object in {path.name}"
            )
            continue

        version = geo.get("version")
        versions[str(version)] += 1
        if version not in {"1.0.0", "1.1.0"}:
            errors.append(
                f"{label}/relation: unsupported GeoParquet version {version!r} "
                f"in {path.name}"
            )
        if geo.get("primary_column") != "geometry":
            errors.append(
                f"{label}/relation: primary_column is "
                f"{geo.get('primary_column')!r}, expected 'geometry', in "
                f"{path.name}"
            )
        columns = geo.get("columns")
        if not isinstance(columns, dict):
            errors.append(
                f"{label}/relation: columns metadata must be an object in "
                f"{path.name}"
            )
            continue
        geometry_column = columns.get("geometry")
        if not isinstance(geometry_column, dict):
            errors.append(
                f"{label}/relation: no columns.geometry metadata in {path.name}"
            )
            continue
        if geometry_column.get("encoding") != "WKB":
            errors.append(
                f"{label}/relation: encoding is "
                f"{geometry_column.get('encoding')!r}, expected 'WKB', in "
                f"{path.name}"
            )
        if "crs" in geometry_column:
            crs = geometry_column["crs"]
            raw_crs_id = crs.get("id") if isinstance(crs, dict) else None
            crs_id = raw_crs_id if isinstance(raw_crs_id, dict) else {}
            if not (
                crs_id.get("authority") == "OGC" and crs_id.get("code") == "CRS84"
            ):
                errors.append(
                    f"{label}/relation: CRS is {crs!r}, expected omitted "
                    f"(GeoParquet's OGC:CRS84 default) or explicit OGC:CRS84, "
                    f"in {path.name}"
                )

        geometry_types = geometry_column.get("geometry_types")
        if not isinstance(geometry_types, list):
            errors.append(
                f"{label}/relation: geometry_types is not a list in {path.name}"
            )
            continue
        file_types: set[str] = set()
        for geometry_type in geometry_types:
            if not isinstance(geometry_type, str):
                errors.append(
                    f"{label}/relation: geometry_type must be a string, got "
                    f"{geometry_type!r} in {path.name}"
                )
                continue
            if geometry_type not in RELATION_TYPES:
                errors.append(
                    f"{label}/relation: geometry_type {geometry_type!r} is not "
                    f"an allowed 2D relation type in {path.name}"
                )
            declared_types.add(geometry_type)
            file_types.add(geometry_type)
        declared_by_file[path] = file_types

    return errors, declared_types, versions, declared_by_file, rows


def create_view(
    con: duckdb.DuckDBPyConnection, name: str, paths: list[Path]
) -> None:
    source = (
        f"read_parquet({list_literal(paths)}, "
        "hive_partitioning = false, union_by_name = true)"
    )
    schema = con.execute(f"DESCRIBE SELECT id, geometry FROM {source}").fetchall()
    columns = {row[0]: row[1] for row in schema}
    if "id" not in columns or "geometry" not in columns:
        raise ValueError(f"{name} must contain id and geometry columns")
    geometry_type = columns["geometry"].upper()
    if geometry_type not in {"BLOB", "BYTEA", "BINARY"}:
        raise ValueError(
            f"{name}.geometry has unsupported DuckDB type {columns['geometry']}; "
            "expected physical binary WKB"
        )
    # DuckDB's TRY() currently nulls a complete vector when one WKB in that
    # vector is malformed.  Guard structurally in an Arrow UDF, materialize
    # the accepted subset, and only then invoke the native parser.  The row
    # key preserves duplicate/null IDs for the explicit pre-join checks.
    con.execute(f"""
        CREATE TEMP TABLE {name}_raw AS
        SELECT
            row_number() OVER () AS _row_key,
            id,
            geometry,
            geometry IS NULL AS raw_null,
            relation_wkb_is_structurally_valid(geometry) AS valid_wkb
        FROM {source}
    """)
    con.execute(f"""
        CREATE TEMP TABLE {name}_parsed AS
        SELECT _row_key, ST_GeomFromWKB(geometry) AS geom
        FROM {name}_raw
        WHERE coalesce(valid_wkb, false)
    """)
    con.execute(f"""
        CREATE TEMP VIEW {name} AS
        SELECT
            raw.id,
            raw.geometry,
            raw.raw_null,
            NOT raw.raw_null AND NOT coalesce(raw.valid_wkb, false) AS malformed,
            parsed.geom
        FROM {name}_raw AS raw
        LEFT JOIN {name}_parsed AS parsed USING (_row_key)
    """)


def drop_relation_view(con: duckdb.DuckDBPyConnection, name: str) -> None:
    con.execute(f"DROP VIEW IF EXISTS {name}")
    con.execute(f"DROP TABLE IF EXISTS {name}_parsed")
    con.execute(f"DROP TABLE IF EXISTS {name}_raw")


def scalar(con: duckdb.DuckDBPyConnection, sql: str) -> Any:
    return con.execute(sql).fetchone()[0]


def actual_types(con: duckdb.DuckDBPyConnection, view: str) -> set[str]:
    rows = con.execute(f"""
        SELECT DISTINCT CAST(ST_GeometryType(geom) AS VARCHAR)
        FROM {view}
        WHERE geom IS NOT NULL
    """).fetchall()
    return {DUCKDB_TO_GEOPARQUET.get(row[0], row[0]) for row in rows}


def validate_file_types(
    con: duckdb.DuckDBPyConnection,
    label: str,
    declared_by_file: dict[Path, set[str]],
) -> list[str]:
    errors: list[str] = []
    for index, (path, declared) in enumerate(declared_by_file.items()):
        view = f"metadata_{label}_{index}"
        try:
            create_view(con, view, [path])
            actual = actual_types(con, view)
        except Exception as error:
            errors.append(
                f"{label}/relation: cannot validate declared types in "
                f"{path.name}: {error}"
            )
            continue
        finally:
            drop_relation_view(con, view)
        if declared != actual:
            errors.append(
                f"{label}/relation: {path.name} declares geometry_types "
                f"{sorted(declared)} != its actual types {sorted(actual)}"
            )
    return errors


def create_structure_table(con: duckdb.DuckDBPyConnection, side: str) -> None:
    """Build compact per-relation structure and exterior-winding diagnostics."""

    # Do not explode rings or vertices in SQL. The largest Maine relation has
    # about 421,000 positions; carrying its full ring value through one row per
    # position caused DuckDB to retain more than 8 GB. This Arrow UDF scans one
    # raw WKB value at a time and returns only five scalars.
    con.execute(f"""
        CREATE TEMP TABLE {side}_structure_raw AS
        SELECT
            id,
            relation_wkb_polygon_stats(geometry) AS stats
        FROM {side}_relation
        WHERE geom IS NOT NULL
          AND CAST(ST_GeometryType(geom) AS VARCHAR)
              IN ('POLYGON', 'MULTIPOLYGON')
    """)
    con.execute(f"""
        CREATE TEMP TABLE {side}_structure AS
        SELECT
            id,
            stats.component_count AS component_count,
            stats.ring_count AS ring_count,
            stats.point_count AS point_count,
            stats.area AS area,
            stats.non_ccw_exteriors AS non_ccw_exteriors,
            stats.non_cw_interiors AS non_cw_interiors,
            stats.zero_area_interiors AS zero_area_interiors
        FROM {side}_structure_raw
    """)
    con.execute(f"DROP TABLE {side}_structure_raw")


def duplicate_result(
    con: duckdb.DuckDBPyConnection,
    duplicate_candidate: int,
    duplicate_reference: int,
    null_id_candidate: int,
    null_id_reference: int,
    max_examples: int,
    reference_superset: bool,
) -> dict[str, Any]:
    examples: list[dict[str, Any]] = []
    for side in ("candidate", "reference"):
        rows = con.execute(f"""
            SELECT id, count(*)
            FROM {side}_relation
            GROUP BY id
            HAVING id IS NULL OR count(*) > 1
            ORDER BY id NULLS FIRST
            LIMIT {max_examples}
        """).fetchall()
        for relation_id, count in rows:
            examples.append(
                {
                    "id": relation_id,
                    "side": side,
                    "reasons": [
                        "null_id" if relation_id is None else "duplicate_id"
                    ],
                    "rows": count,
                }
            )
    return {
        "metrics": {
            "duplicate_candidate": duplicate_candidate,
            "duplicate_reference": duplicate_reference,
            "null_id_candidate": null_id_candidate,
            "null_id_reference": null_id_reference,
        },
        "type_matrix": [],
        "examples": examples[:max_examples],
        "comparison_skipped": "IDs must be unique and non-null before joining",
        # Both exit paths must emit the same JSON keys so report consumers can
        # read one schema regardless of which path produced the report.
        "coverage_mode": (
            "candidate_subset_of_reference" if reference_superset else "exact"
        ),
    }


def example_reasons(
    row: dict[str, Any], reference_superset: bool
) -> tuple[list[str], list[str]]:
    gates: list[str] = []
    diagnostics: list[str] = []
    if not row["candidate_present"]:
        if reference_superset:
            diagnostics.append("reference_only")
        else:
            gates.append("missing_candidate")
    if not row["reference_present"]:
        gates.append("extra_candidate")
    for side in ("candidate", "reference"):
        if row[f"{side}_malformed"]:
            gates.append(f"malformed_{side}_wkb")
        if row[f"{side}_type"] not in (None, "POLYGON", "MULTIPOLYGON"):
            gates.append(f"unexpected_{side}_type")
        if row[f"{side}_has_z"]:
            gates.append(f"z_{side}")
        if row[f"{side}_has_m"]:
            gates.append(f"m_{side}")
        if row[f"{side}_empty"]:
            gates.append(f"empty_{side}")
        if row[f"{side}_valid"] is False:
            gates.append(f"invalid_{side}")
        if (row[f"{side}_non_ccw_exteriors"] or 0) > 0:
            gates.append(f"non_ccw_exterior_{side}")
        if (row[f"{side}_non_cw_interiors"] or 0) > 0:
            gates.append(f"non_cw_interior_{side}")
        if (row[f"{side}_zero_area_interiors"] or 0) > 0:
            gates.append(f"zero_area_interior_{side}")
        if (
            row[f"{side}_type"] in ("POLYGON", "MULTIPOLYGON")
            and row[f"{side}_component_count"] is None
        ):
            gates.append(f"wkb_stats_failed_{side}")
    if row["candidate_present"] and row["reference_present"]:
        if row["candidate_null"] != row["reference_null"]:
            gates.append("null_mismatch")
        if (
            row["candidate_type"] is not None
            and row["reference_type"] is not None
            and row["candidate_type"] != row["reference_type"]
        ):
            gates.append("top_level_type_mismatch")
        if row["topology_equal"] is False:
            gates.append("topology_mismatch")
        for field in ("component_count", "ring_count", "point_count"):
            if row[f"candidate_{field}"] != row[f"reference_{field}"]:
                diagnostics.append(f"{field}_mismatch")
        if row["reserialized_equal"] is False:
            diagnostics.append("reserialized_wkb_mismatch")
        if row["normalized_equal"] is False:
            diagnostics.append("normalized_wkb_mismatch")
    return gates, diagnostics


def compare_relations(
    con: duckdb.DuckDBPyConnection,
    max_examples: int,
    reference_superset: bool,
    tolerance: float,
) -> dict[str, Any]:
    duplicate_candidate = scalar(
        con, "SELECT count(*) - count(DISTINCT id) FROM candidate_relation"
    )
    duplicate_reference = scalar(
        con, "SELECT count(*) - count(DISTINCT id) FROM reference_relation"
    )
    null_id_candidate = scalar(
        con,
        "SELECT count(*) FILTER (WHERE id IS NULL) FROM candidate_relation",
    )
    null_id_reference = scalar(
        con,
        "SELECT count(*) FILTER (WHERE id IS NULL) FROM reference_relation",
    )
    if any(
        (
            duplicate_candidate,
            duplicate_reference,
            null_id_candidate,
            null_id_reference,
        )
    ):
        return duplicate_result(
            con,
            duplicate_candidate,
            duplicate_reference,
            null_id_candidate,
            null_id_reference,
            max_examples,
            reference_superset,
        )

    for side in ("candidate", "reference"):
        create_structure_table(con, side)

    con.execute("""
        CREATE TEMP TABLE comparison_relation AS
        SELECT
            coalesce(candidate.id, reference.id) AS id,
            candidate.id IS NOT NULL AS candidate_present,
            reference.id IS NOT NULL AS reference_present,
            candidate.raw_null AS candidate_null,
            reference.raw_null AS reference_null,
            candidate.malformed AS candidate_malformed,
            reference.malformed AS reference_malformed,
            candidate.geom AS candidate_geometry,
            reference.geom AS reference_geometry,
            CAST(ST_GeometryType(candidate.geom) AS VARCHAR) AS candidate_type,
            CAST(ST_GeometryType(reference.geom) AS VARCHAR) AS reference_type
        FROM candidate_relation AS candidate
        FULL OUTER JOIN reference_relation AS reference USING (id)
    """)
    # The joined comparison owns the parsed geometries from this point. Drop
    # duplicate raw WKB and parsed source tables before GEOS validity/equality
    # work so the configured memory limit has useful headroom.
    for side in ("candidate", "reference"):
        drop_relation_view(con, f"{side}_relation")

    aggregate = con.execute("""
        SELECT
            count(*) AS ids,
            count(*) FILTER (
                WHERE NOT candidate_present AND reference_present
            ) AS missing_candidate,
            count(*) FILTER (
                WHERE candidate_present AND NOT reference_present
            ) AS extra_candidate,
            count(*) FILTER (
                WHERE coalesce(candidate_malformed, false)
            ) AS malformed_candidate,
            count(*) FILTER (
                WHERE coalesce(reference_malformed, false)
            ) AS malformed_reference,
            count(*) FILTER (
                WHERE candidate_present AND reference_present
                  AND candidate_null IS DISTINCT FROM reference_null
            ) AS null_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND candidate_type NOT IN ('POLYGON', 'MULTIPOLYGON')
            ) AS unexpected_candidate_type,
            count(*) FILTER (
                WHERE reference_geometry IS NOT NULL
                  AND reference_type NOT IN ('POLYGON', 'MULTIPOLYGON')
            ) AS unexpected_reference_type,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND candidate_type IS DISTINCT FROM reference_type
            ) AS type_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL AND ST_HasZ(candidate_geometry)
            ) AS z_candidate,
            count(*) FILTER (
                WHERE reference_geometry IS NOT NULL AND ST_HasZ(reference_geometry)
            ) AS z_reference,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL AND ST_HasM(candidate_geometry)
            ) AS m_candidate,
            count(*) FILTER (
                WHERE reference_geometry IS NOT NULL AND ST_HasM(reference_geometry)
            ) AS m_reference,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND ST_IsEmpty(candidate_geometry)
            ) AS empty_candidate,
            count(*) FILTER (
                WHERE reference_geometry IS NOT NULL
                  AND ST_IsEmpty(reference_geometry)
            ) AS empty_reference,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND TRY(ST_IsValid(candidate_geometry)) IS DISTINCT FROM true
            ) AS invalid_candidate,
            count(*) FILTER (
                WHERE reference_geometry IS NOT NULL
                  AND TRY(ST_IsValid(reference_geometry)) IS DISTINCT FROM true
            ) AS invalid_reference,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND TRY(ST_IsValid(candidate_geometry))
                      IS DISTINCT FROM TRY(ST_IsValid(reference_geometry))
            ) AS validity_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND candidate_type = reference_type
                  AND candidate_type IN ('POLYGON', 'MULTIPOLYGON')
                  AND TRY(ST_Equals(candidate_geometry, reference_geometry))
                      IS DISTINCT FROM true
            ) AS topology_mismatch,
            -- Mutual eps-containment is exactly "Hausdorff distance <= eps":
            -- no point of either geometry lies further than eps from the
            -- other. At eps = 0 ST_Buffer is a no-op and this degenerates to
            -- the strict test above, so the default changes nothing.
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND candidate_type = reference_type
                  AND candidate_type IN ('POLYGON', 'MULTIPOLYGON')
                  AND TRY(ST_Equals(candidate_geometry, reference_geometry))
                      IS DISTINCT FROM true
                  AND COALESCE(
                          TRY(
                              ST_Covers(
                                  ST_Buffer(candidate_geometry, ?),
                                  reference_geometry
                              )
                              AND ST_Covers(
                                  ST_Buffer(reference_geometry, ?),
                                  candidate_geometry
                              )
                          ),
                          false
                      ) IS DISTINCT FROM true
            ) AS tolerance_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND ST_AsWKB(candidate_geometry)
                      IS DISTINCT FROM ST_AsWKB(reference_geometry)
            ) AS reserialized_wkb_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND TRY(ST_AsWKB(ST_Normalize(candidate_geometry)))
                      IS DISTINCT FROM TRY(ST_AsWKB(ST_Normalize(reference_geometry)))
            ) AS normalized_wkb_mismatch
        FROM comparison_relation
    """, [tolerance, tolerance]).fetchone()
    names = [description[0] for description in con.description]
    metrics = dict(zip(names, aggregate))
    metrics.update(
        {
            "duplicate_candidate": duplicate_candidate,
            "duplicate_reference": duplicate_reference,
            "null_id_candidate": null_id_candidate,
            "null_id_reference": null_id_reference,
        }
    )

    for side in ("candidate", "reference"):
        metrics[f"null_{side}_geometry"] = scalar(
            con,
            f"SELECT count(*) FROM comparison_relation "
            f"WHERE {side}_present AND {side}_null",
        )
        metrics[f"wkb_stats_failed_{side}"] = scalar(
            con,
            f"SELECT count(*) FROM {side}_structure "
            "WHERE component_count IS NULL",
        )
        metrics[f"non_ccw_exteriors_{side}"] = scalar(
            con,
            f"SELECT coalesce(sum(non_ccw_exteriors), 0) "
            f"FROM {side}_structure",
        )
        metrics[f"relations_with_non_ccw_exteriors_{side}"] = scalar(
            con,
            f"SELECT count(*) FROM {side}_structure "
            "WHERE non_ccw_exteriors > 0",
        )
        metrics[f"non_cw_interiors_{side}"] = scalar(
            con,
            f"SELECT coalesce(sum(non_cw_interiors), 0) "
            f"FROM {side}_structure",
        )
        metrics[f"relations_with_non_cw_interiors_{side}"] = scalar(
            con,
            f"SELECT count(*) FROM {side}_structure "
            "WHERE non_cw_interiors > 0",
        )
        metrics[f"zero_area_interiors_{side}"] = scalar(
            con,
            f"SELECT coalesce(sum(zero_area_interiors), 0) "
            f"FROM {side}_structure",
        )
        metrics[f"relations_with_zero_area_interiors_{side}"] = scalar(
            con,
            f"SELECT count(*) FROM {side}_structure "
            "WHERE zero_area_interiors > 0",
        )

    structure = con.execute("""
        SELECT
            count(*) FILTER (
                WHERE comparison.candidate_present
                  AND comparison.reference_present
                  AND candidate.component_count
                      IS DISTINCT FROM reference.component_count
            ) AS component_count_mismatch,
            count(*) FILTER (
                WHERE comparison.candidate_present
                  AND comparison.reference_present
                  AND candidate.ring_count IS DISTINCT FROM reference.ring_count
            ) AS ring_count_mismatch,
            count(*) FILTER (
                WHERE comparison.candidate_present
                  AND comparison.reference_present
                  AND candidate.point_count IS DISTINCT FROM reference.point_count
            ) AS point_count_mismatch,
            sum(candidate.area) FILTER (
                WHERE comparison.candidate_present
            ) AS candidate_area_total,
            sum(reference.area) FILTER (
                WHERE comparison.reference_present
            ) AS reference_area_total,
            sum(candidate.area) FILTER (
                WHERE comparison.candidate_present
                  AND comparison.reference_present
            ) AS candidate_compared_area_total,
            sum(reference.area) FILTER (
                WHERE comparison.candidate_present
                  AND comparison.reference_present
            ) AS reference_compared_area_total,
            sum(reference.area) FILTER (
                WHERE NOT comparison.candidate_present
                  AND comparison.reference_present
            ) AS reference_only_area_total,
            sum(abs(candidate.area - reference.area)) FILTER (
                WHERE candidate.area IS NOT NULL AND reference.area IS NOT NULL
            ) AS area_abs_delta_sum,
            avg(abs(candidate.area - reference.area)) FILTER (
                WHERE candidate.area IS NOT NULL AND reference.area IS NOT NULL
            ) AS area_abs_delta_mean,
            max(abs(candidate.area - reference.area)) FILTER (
                WHERE candidate.area IS NOT NULL AND reference.area IS NOT NULL
            ) AS area_abs_delta_max,
            max(
                abs(candidate.area - reference.area)
                / greatest(abs(candidate.area), abs(reference.area))
            ) FILTER (
                WHERE candidate.area IS NOT NULL
                  AND reference.area IS NOT NULL
                  AND greatest(abs(candidate.area), abs(reference.area)) > 0
            ) AS area_relative_delta_max
        FROM comparison_relation AS comparison
        LEFT JOIN candidate_structure AS candidate USING (id)
        LEFT JOIN reference_structure AS reference USING (id)
        WHERE comparison.candidate_geometry IS NOT NULL
           OR comparison.reference_geometry IS NOT NULL
    """).fetchone()
    names = [description[0] for description in con.description]
    metrics.update(dict(zip(names, structure)))

    matrix = [
        {"candidate": row[0], "reference": row[1], "count": row[2]}
        for row in con.execute("""
            SELECT
                CASE
                    WHEN NOT candidate_present THEN 'MISSING'
                    WHEN candidate_null THEN 'NULL'
                    WHEN candidate_malformed THEN 'MALFORMED'
                    ELSE candidate_type
                END AS candidate_state,
                CASE
                    WHEN NOT reference_present THEN 'MISSING'
                    WHEN reference_null THEN 'NULL'
                    WHEN reference_malformed THEN 'MALFORMED'
                    ELSE reference_type
                END AS reference_state,
                count(*)
            FROM comparison_relation
            GROUP BY candidate_state, reference_state
            ORDER BY candidate_state, reference_state
        """).fetchall()
    ]

    reference_only_is_gate = "NOT candidate_present OR" if not reference_superset else ""
    example_rows = con.execute(f"""
        SELECT
            comparison.id,
            candidate_present,
            reference_present,
            coalesce(candidate_null, false) AS candidate_null,
            coalesce(reference_null, false) AS reference_null,
            coalesce(candidate_malformed, false) AS candidate_malformed,
            coalesce(reference_malformed, false) AS reference_malformed,
            candidate_type,
            reference_type,
            CASE WHEN candidate_geometry IS NOT NULL
                 THEN ST_HasZ(candidate_geometry) END AS candidate_has_z,
            CASE WHEN reference_geometry IS NOT NULL
                 THEN ST_HasZ(reference_geometry) END AS reference_has_z,
            CASE WHEN candidate_geometry IS NOT NULL
                 THEN ST_HasM(candidate_geometry) END AS candidate_has_m,
            CASE WHEN reference_geometry IS NOT NULL
                 THEN ST_HasM(reference_geometry) END AS reference_has_m,
            CASE WHEN candidate_geometry IS NOT NULL
                 THEN ST_IsEmpty(candidate_geometry) END AS candidate_empty,
            CASE WHEN reference_geometry IS NOT NULL
                 THEN ST_IsEmpty(reference_geometry) END AS reference_empty,
            CASE WHEN candidate_geometry IS NOT NULL
                 THEN TRY(ST_IsValid(candidate_geometry)) END AS candidate_valid,
            CASE WHEN reference_geometry IS NOT NULL
                 THEN TRY(ST_IsValid(reference_geometry)) END AS reference_valid,
            coalesce(candidate_structure.non_ccw_exteriors, 0)
                AS candidate_non_ccw_exteriors,
            coalesce(reference_structure.non_ccw_exteriors, 0)
                AS reference_non_ccw_exteriors,
            coalesce(candidate_structure.non_cw_interiors, 0)
                AS candidate_non_cw_interiors,
            coalesce(reference_structure.non_cw_interiors, 0)
                AS reference_non_cw_interiors,
            coalesce(candidate_structure.zero_area_interiors, 0)
                AS candidate_zero_area_interiors,
            coalesce(reference_structure.zero_area_interiors, 0)
                AS reference_zero_area_interiors,
            candidate_structure.component_count AS candidate_component_count,
            reference_structure.component_count AS reference_component_count,
            candidate_structure.ring_count AS candidate_ring_count,
            reference_structure.ring_count AS reference_ring_count,
            candidate_structure.point_count AS candidate_point_count,
            reference_structure.point_count AS reference_point_count,
            candidate_structure.area AS candidate_area,
            reference_structure.area AS reference_area,
            CASE
                WHEN candidate_geometry IS NOT NULL
                 AND reference_geometry IS NOT NULL
                 AND candidate_type = reference_type
                 AND candidate_type IN ('POLYGON', 'MULTIPOLYGON')
                THEN TRY(ST_Equals(candidate_geometry, reference_geometry))
            END AS topology_equal,
            CASE
                WHEN candidate_geometry IS NOT NULL
                 AND reference_geometry IS NOT NULL
                THEN ST_AsWKB(candidate_geometry) = ST_AsWKB(reference_geometry)
            END AS reserialized_equal,
            CASE
                WHEN candidate_geometry IS NOT NULL
                 AND reference_geometry IS NOT NULL
                THEN TRY(ST_AsWKB(ST_Normalize(candidate_geometry)))
                     = TRY(ST_AsWKB(ST_Normalize(reference_geometry)))
            END AS normalized_equal,
            left(TRY(ST_AsText(candidate_geometry)), 500) AS candidate_wkt,
            left(TRY(ST_AsText(reference_geometry)), 500) AS reference_wkt
        FROM comparison_relation AS comparison
        LEFT JOIN candidate_structure USING (id)
        LEFT JOIN reference_structure USING (id)
        WHERE NOT candidate_present
           OR NOT reference_present
           OR coalesce(candidate_malformed, false)
           OR coalesce(reference_malformed, false)
           OR candidate_null IS DISTINCT FROM reference_null
           OR candidate_type IS DISTINCT FROM reference_type
           OR (
                candidate_geometry IS NOT NULL
            AND (
                   ST_HasZ(candidate_geometry)
                OR ST_HasM(candidate_geometry)
                OR ST_IsEmpty(candidate_geometry)
                OR TRY(ST_IsValid(candidate_geometry)) IS DISTINCT FROM true
            )
           )
           OR (
                reference_geometry IS NOT NULL
            AND (
                   ST_HasZ(reference_geometry)
                OR ST_HasM(reference_geometry)
                OR ST_IsEmpty(reference_geometry)
                OR TRY(ST_IsValid(reference_geometry)) IS DISTINCT FROM true
            )
           )
           OR coalesce(candidate_structure.non_ccw_exteriors, 0) > 0
           OR coalesce(reference_structure.non_ccw_exteriors, 0) > 0
           OR coalesce(candidate_structure.non_cw_interiors, 0) > 0
           OR coalesce(reference_structure.non_cw_interiors, 0) > 0
           OR coalesce(candidate_structure.zero_area_interiors, 0) > 0
           OR coalesce(reference_structure.zero_area_interiors, 0) > 0
           OR (
                candidate_type IN ('POLYGON', 'MULTIPOLYGON')
            AND candidate_structure.component_count IS NULL
           )
           OR (
                reference_type IN ('POLYGON', 'MULTIPOLYGON')
            AND reference_structure.component_count IS NULL
           )
           OR (
                candidate_geometry IS NOT NULL
            AND reference_geometry IS NOT NULL
            AND candidate_type = reference_type
            AND candidate_type IN ('POLYGON', 'MULTIPOLYGON')
            AND TRY(ST_Equals(candidate_geometry, reference_geometry))
                IS DISTINCT FROM true
           )
           OR candidate_structure.component_count
                IS DISTINCT FROM reference_structure.component_count
           OR candidate_structure.ring_count
                IS DISTINCT FROM reference_structure.ring_count
           OR candidate_structure.point_count
                IS DISTINCT FROM reference_structure.point_count
           OR (
                candidate_geometry IS NOT NULL
            AND reference_geometry IS NOT NULL
            AND (
                   ST_AsWKB(candidate_geometry)
                       IS DISTINCT FROM ST_AsWKB(reference_geometry)
                OR TRY(ST_AsWKB(ST_Normalize(candidate_geometry)))
                       IS DISTINCT FROM
                   TRY(ST_AsWKB(ST_Normalize(reference_geometry)))
            )
           )
        ORDER BY
            CASE WHEN
                   {reference_only_is_gate}
                   NOT reference_present
                OR coalesce(candidate_malformed, false)
                OR coalesce(reference_malformed, false)
                OR (
                     candidate_present
                 AND reference_present
                 AND candidate_null IS DISTINCT FROM reference_null
                )
                OR (
                     candidate_geometry IS NOT NULL
                 AND reference_geometry IS NOT NULL
                 AND candidate_type IS DISTINCT FROM reference_type
                )
                OR coalesce(candidate_structure.non_ccw_exteriors, 0) > 0
                OR coalesce(reference_structure.non_ccw_exteriors, 0) > 0
                OR coalesce(candidate_structure.non_cw_interiors, 0) > 0
                OR coalesce(reference_structure.non_cw_interiors, 0) > 0
                OR coalesce(candidate_structure.zero_area_interiors, 0) > 0
                OR coalesce(reference_structure.zero_area_interiors, 0) > 0
                OR (
                     candidate_type IN ('POLYGON', 'MULTIPOLYGON')
                 AND candidate_structure.component_count IS NULL
                )
                OR (
                     reference_type IN ('POLYGON', 'MULTIPOLYGON')
                 AND reference_structure.component_count IS NULL
                )
                OR (
                     candidate_geometry IS NOT NULL
                 AND (
                        ST_HasZ(candidate_geometry)
                     OR ST_HasM(candidate_geometry)
                     OR ST_IsEmpty(candidate_geometry)
                     OR TRY(ST_IsValid(candidate_geometry)) IS DISTINCT FROM true
                 )
                )
                OR (
                     reference_geometry IS NOT NULL
                 AND (
                        ST_HasZ(reference_geometry)
                     OR ST_HasM(reference_geometry)
                     OR ST_IsEmpty(reference_geometry)
                     OR TRY(ST_IsValid(reference_geometry)) IS DISTINCT FROM true
                 )
                )
                OR (
                     candidate_geometry IS NOT NULL
                 AND reference_geometry IS NOT NULL
                 AND candidate_type = reference_type
                 AND candidate_type IN ('POLYGON', 'MULTIPOLYGON')
                 AND TRY(ST_Equals(candidate_geometry, reference_geometry))
                     IS DISTINCT FROM true
                )
            THEN 0 ELSE 1 END,
            comparison.id
        LIMIT {max_examples}
    """).fetchall()
    column_names = [description[0] for description in con.description]
    examples: list[dict[str, Any]] = []
    for values in example_rows:
        example = dict(zip(column_names, values))
        gates, diagnostics = example_reasons(example, reference_superset)
        example["gate_failures"] = gates
        example["diagnostics"] = diagnostics
        examples.append(example)

    return {
        "metrics": metrics,
        "type_matrix": matrix,
        "examples": examples,
        "comparison_skipped": None,
        "coverage_mode": (
            "candidate_subset_of_reference" if reference_superset else "exact"
        ),
    }


def write_report(path: Path | None, report: dict[str, Any]) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--threads", type=int, default=6)
    parser.add_argument("--max-examples", type=int, default=10)
    parser.add_argument(
        "--memory-limit",
        default=os.environ.get("RELATION_VALIDATOR_MEMORY_LIMIT", "8GB"),
        help="DuckDB memory limit (default: 8GB)",
    )
    parser.add_argument(
        "--temp-directory",
        type=Path,
        help="DuckDB spill directory for the full relation join",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=5_000_000,
        help="maximum rows on either side before refusing (default: 5m)",
    )
    parser.add_argument(
        "--allow-large",
        action="store_true",
        help="override --max-rows; requires an explicit spill directory",
    )
    parser.add_argument(
        "--reference-superset",
        action="store_true",
        help=(
            "require every candidate ID in the reference but allow and report "
            "reference-only rows (for filtered candidate profiles)"
        ),
    )
    parser.add_argument(
        "--geometry-tolerance",
        type=float,
        default=0.0,
        metavar="DEGREES",
        help=(
            "accept geometries whose Hausdorff distance is at most this many "
            "degrees instead of requiring ST_Equals; 0 (the default) keeps the "
            "strict contract. 1e-7 is the E7 grid Overture publishes on, so a "
            "difference below it is not representable in the output"
        ),
    )
    parser.add_argument("--json", type=Path, help="machine-readable report path")
    args = parser.parse_args()

    if args.threads <= 0:
        parser.error("--threads must be greater than zero")
    if args.geometry_tolerance < 0:
        parser.error("--geometry-tolerance must not be negative")
    if args.max_examples < 0:
        parser.error("--max-examples must be non-negative")
    if args.max_rows <= 0:
        parser.error("--max-rows must be greater than zero")
    if args.allow_large and args.temp_directory is None:
        parser.error("--allow-large requires an explicit --temp-directory")

    roots = {
        "candidate": args.candidate.resolve(),
        "reference": args.reference.resolve(),
    }
    setup_errors: list[str] = []
    files: dict[str, list[Path]] = {}
    metadata: dict[str, Any] = {}
    declared_by_file: dict[str, dict[Path, set[str]]] = {}
    row_counts: dict[str, int] = {}
    metadata_errors: list[str] = []

    for label, root in roots.items():
        try:
            files[label] = parquet_files(root)
        except ValueError as error:
            setup_errors.append(str(error))
            continue
        errors, declared, versions, per_file, rows = inspect_metadata(
            label, files[label]
        )
        metadata_errors.extend(errors)
        declared_by_file[label] = per_file
        row_counts[label] = rows
        metadata[label] = {
            "declared_types": sorted(declared),
            "versions": dict(versions),
            "files": len(files[label]),
        }

    if not setup_errors and not args.allow_large and max(row_counts.values()) > args.max_rows:
        largest = max(row_counts, key=row_counts.get)
        setup_errors.append(
            f"refusing full relation join for {row_counts[largest]:,} {largest} "
            f"rows (limit {args.max_rows:,}); use --allow-large with explicit "
            "memory and spill settings"
        )

    owned_temp: tempfile.TemporaryDirectory[str] | None = None
    if args.temp_directory is None:
        owned_temp = tempfile.TemporaryDirectory(prefix="osm-relation-validator-")
        temp_directory = Path(owned_temp.name)
    else:
        temp_directory = args.temp_directory.resolve()
        temp_directory.mkdir(parents=True, exist_ok=True)

    comparison: dict[str, Any] = {
        "metrics": {},
        "type_matrix": [],
        "examples": [],
        "comparison_skipped": "input setup failed",
    }
    actual: dict[str, list[str]] = {}
    if not setup_errors:
        con = duckdb.connect()
        try:
            con.execute("LOAD spatial")
            con.execute(f"SET threads = {args.threads}")
            con.execute(f"SET memory_limit = {quote(args.memory_limit)}")
            con.execute(f"SET temp_directory = {quote(temp_directory)}")
            con.execute("SET preserve_insertion_order = false")
            # Parse the physical WKB ourselves.  This keeps comparison usable
            # when the GeoParquet JSON is absent or malformed.
            con.execute("SET enable_geoparquet_conversion = false")
            register_wkb_guard(con)
            for label in roots:
                try:
                    create_view(con, f"{label}_relation", files[label])
                    actual[label] = sorted(
                        actual_types(con, f"{label}_relation")
                    )
                except Exception as error:
                    setup_errors.append(f"{label}/relation: {error}")

            if not setup_errors:
                for label in roots:
                    metadata_errors.extend(
                        validate_file_types(
                            con, label, declared_by_file.get(label, {})
                        )
                    )
                    declared = set(metadata[label]["declared_types"])
                    actual_set = set(actual[label])
                    if declared != actual_set:
                        metadata_errors.append(
                            f"{label}/relation: declared geometry_types "
                            f"{sorted(declared)} != actual {sorted(actual_set)}"
                        )
                comparison = compare_relations(
                    con,
                    args.max_examples,
                    args.reference_superset,
                    args.geometry_tolerance,
                )
        except Exception as error:
            setup_errors.append(f"comparison failed safely: {error}")
        finally:
            con.close()

    gate_metrics = {
        "extra_candidate",
        "malformed_candidate",
        "malformed_reference",
        "null_mismatch",
        "unexpected_candidate_type",
        "unexpected_reference_type",
        "type_mismatch",
        "z_candidate",
        "z_reference",
        "m_candidate",
        "m_reference",
        "empty_candidate",
        "empty_reference",
        "invalid_candidate",
        "invalid_reference",
        "validity_mismatch",
        "duplicate_candidate",
        "duplicate_reference",
        "null_id_candidate",
        "null_id_reference",
        "non_ccw_exteriors_candidate",
        "non_ccw_exteriors_reference",
        "non_cw_interiors_candidate",
        "non_cw_interiors_reference",
        "zero_area_interiors_candidate",
        "zero_area_interiors_reference",
        "wkb_stats_failed_candidate",
        "wkb_stats_failed_reference",
    }
    if not args.reference_superset:
        gate_metrics.add("missing_candidate")
    # A tolerance of zero makes tolerance_mismatch identical to
    # topology_mismatch, so gating the former is the strict contract; a
    # positive tolerance accepts differences no larger than that distance.
    gate_metrics.add("tolerance_mismatch" if args.geometry_tolerance else "topology_mismatch")
    failures = [*setup_errors, *metadata_errors]
    for metric, value in comparison["metrics"].items():
        if metric in gate_metrics and value not in (0, None):
            failures.append(f"relation: {metric}={value}")

    report = {
        "status": "match" if not failures else "mismatch",
        "geometry_equality": (
            "st_equals"
            if not args.geometry_tolerance
            else f"hausdorff<={args.geometry_tolerance:g}deg"
        ),
        "validator": {
            "python_version": platform.python_version(),
            "duckdb_version": duckdb.__version__,
            "numpy_version": np.__version__,
            "pyarrow_version": pa.__version__,
            "threads": args.threads,
            "memory_limit": args.memory_limit,
            "temp_directory": str(temp_directory),
            "temporary_directory_owned": owned_temp is not None,
            "max_rows": args.max_rows,
            "allow_large": args.allow_large,
            "reference_superset": args.reference_superset,
        },
        "row_counts": row_counts,
        "metadata": metadata,
        "actual_types": actual,
        "metadata_errors": metadata_errors,
        "setup_errors": setup_errors,
        "comparison": comparison,
        "failures": failures,
    }

    print(f"relation geometry comparison: {report['status'].upper()}")
    for row in comparison["type_matrix"]:
        print(
            f"type {row['candidate']:>12} -> {row['reference']:<12} "
            f"{row['count']}"
        )
    for metric, value in comparison["metrics"].items():
        print(f"{metric}: {value}")
    if comparison["examples"]:
        print("examples/diagnostics:")
        for example in comparison["examples"]:
            print(f"  {json.dumps(example, sort_keys=True)}")
    if failures:
        print("\nFailures:")
        for failure in failures:
            print(f"- {failure}")
    print(
        "\nHard gates: metadata/schema, IDs/coverage/null state, valid non-empty "
        "2D Polygon versus MultiPolygon type, CCW exteriors, clockwise "
        "nondegenerate interiors, and ST_Equals."
    )
    if args.reference_superset:
        print(
            "Coverage mode: every candidate ID must exist in the reference; "
            "reference-only IDs are diagnostic."
        )
    print(
        "Diagnostics only: component/ring/point counts, planar CRS84 areas, "
        "and reserialized/normalized WKB."
    )

    write_report(args.json, report)
    if owned_temp is not None:
        owned_temp.cleanup()
    sys.exit(0 if not failures else 1)


if __name__ == "__main__":
    main()
