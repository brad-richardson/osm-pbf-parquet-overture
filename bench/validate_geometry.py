#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5", "pyarrow==25.0.0"]
# ///
"""Type-aware equality check for node/way GeoParquet geometry.

The reference is a strict two-column sidecar. The candidate may be that same
shape or the production inline schema; only its ``id`` and binary-WKB
``geometry`` columns participate in the comparison.

The validator deliberately does not reduce equality to ST_Equals: reversed
LineStrings, extra collinear vertices, and Polygon/MultiPolygon type changes
can all be topologically equal while violating OSM way semantics.
"""

from __future__ import annotations

import argparse
from collections import Counter
import json
import math
import os
from pathlib import Path
import sys
import tempfile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


GEOPARQUET_TYPES = {
    "Point",
    "LineString",
    "Polygon",
    "MultiPoint",
    "MultiLineString",
    "MultiPolygon",
    "GeometryCollection",
}
DUCKDB_TO_GEOPARQUET = {name.upper(): name for name in GEOPARQUET_TYPES}


def quote(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def parquet_files(root: Path, osm_type: str) -> list[Path]:
    files = sorted((root / f"type={osm_type}").glob("*.parquet"))
    if not files:
        raise SystemExit(f"no {osm_type} Parquet files below {root}")
    return files


def list_literal(paths: list[Path]) -> str:
    return "[" + ", ".join(quote(path.resolve()) for path in paths) + "]"


def inspect_metadata(label: str, osm_type: str, files: list[Path]):
    errors: list[str] = []
    declared_types: set[str] = set()
    declared_by_file: dict[Path, set[str]] = {}
    versions: Counter[str] = Counter()
    for path in files:
        schema = pq.read_schema(path)
        physical_columns = schema.names
        exact_sidecar = physical_columns == ["id", "geometry"]
        has_projection = "id" in physical_columns and "geometry" in physical_columns
        if label == "reference" and not exact_sidecar:
            errors.append(
                f"{label}/{osm_type}: physical columns are {physical_columns!r}, "
                f"expected exactly ['id', 'geometry'], in {path.name}"
            )
        elif not has_projection:
            errors.append(
                f"{label}/{osm_type}: physical columns are {physical_columns!r}, "
                f"expected at least id and geometry, in {path.name}"
            )
        else:
            if not pa.types.is_int64(schema.field("id").type):
                errors.append(
                    f"{label}/{osm_type}: id physical type is "
                    f"{schema.field('id').type}, expected int64, in {path.name}"
                )
            if not pa.types.is_binary(schema.field("geometry").type):
                errors.append(
                    f"{label}/{osm_type}: geometry physical type is "
                    f"{schema.field('geometry').type}, expected binary WKB, "
                    f"in {path.name}"
                )
        metadata = pq.read_metadata(path).metadata or {}
        raw = metadata.get(b"geo")
        if raw is None:
            errors.append(f"{label}/{osm_type}: missing geo metadata in {path.name}")
            continue
        try:
            geo = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            errors.append(f"{label}/{osm_type}: invalid geo JSON in {path.name}: {error}")
            continue
        if not isinstance(geo, dict):
            errors.append(
                f"{label}/{osm_type}: geo metadata must be an object in {path.name}"
            )
            continue

        version = geo.get("version")
        versions[str(version)] += 1
        if version not in {"1.0.0", "1.1.0"}:
            errors.append(
                f"{label}/{osm_type}: unsupported GeoParquet version {version!r} "
                f"in {path.name}"
            )
        primary = geo.get("primary_column")
        if primary != "geometry":
            errors.append(
                f"{label}/{osm_type}: primary_column is {primary!r}, expected "
                f"'geometry', in {path.name}"
            )
        columns = geo.get("columns")
        if not isinstance(columns, dict):
            errors.append(
                f"{label}/{osm_type}: columns metadata must be an object in "
                f"{path.name}"
            )
            continue
        column = columns.get("geometry")
        if not isinstance(column, dict):
            errors.append(
                f"{label}/{osm_type}: no columns.geometry metadata in {path.name}"
            )
            continue
        if column.get("encoding") != "WKB":
            errors.append(
                f"{label}/{osm_type}: encoding is {column.get('encoding')!r}, "
                f"expected 'WKB', in {path.name}"
            )
        if "crs" in column:
            crs = column["crs"]
            raw_crs_id = crs.get("id") if isinstance(crs, dict) else None
            crs_id = raw_crs_id if isinstance(raw_crs_id, dict) else {}
            is_crs84 = (
                crs_id.get("authority") == "OGC" and crs_id.get("code") == "CRS84"
            )
            if not is_crs84:
                errors.append(
                    f"{label}/{osm_type}: CRS is {crs!r}, expected omitted "
                    f"(GeoParquet's OGC:CRS84 default) or explicit OGC:CRS84, "
                    f"in {path.name}"
                )
        geometry_types = column.get("geometry_types")
        if not isinstance(geometry_types, list):
            errors.append(
                f"{label}/{osm_type}: geometry_types is not a list in {path.name}"
            )
            continue
        file_types: set[str] = set()
        for geometry_type in geometry_types:
            if not isinstance(geometry_type, str):
                errors.append(
                    f"{label}/{osm_type}: geometry_type must be a string, got "
                    f"{geometry_type!r} in {path.name}"
                )
                continue
            # This intentionally rejects all-uppercase spellings. GeoParquet's
            # accepted values are case-sensitive title-case names.
            base_type = geometry_type.removesuffix(" Z").removesuffix(" M")
            if base_type not in GEOPARQUET_TYPES:
                errors.append(
                    f"{label}/{osm_type}: invalid geometry_type "
                    f"{geometry_type!r} in {path.name}"
                )
            declared_types.add(geometry_type)
            file_types.add(geometry_type)
        declared_by_file[path] = file_types
    return errors, declared_types, versions, declared_by_file


def create_view(
    con: duckdb.DuckDBPyConnection,
    name: str,
    paths: list[Path],
) -> None:
    source = (
        f"read_parquet({list_literal(paths)}, "
        "hive_partitioning = false, union_by_name = true)"
    )
    schema = con.execute(f"DESCRIBE SELECT id, geometry FROM {source}").fetchall()
    columns = {row[0]: row[1] for row in schema}
    if "id" not in columns or "geometry" not in columns:
        raise SystemExit(f"{name} must contain id and geometry columns")
    geometry_type = columns["geometry"].upper()
    if geometry_type not in {"BLOB", "BYTEA", "BINARY"}:
        raise SystemExit(
            f"{name}.geometry has unsupported DuckDB type {columns['geometry']}; "
            "expected physical binary WKB"
        )
    parsed = "TRY(ST_GeomFromWKB(geometry))"
    malformed = "geometry IS NOT NULL AND TRY(ST_GeomFromWKB(geometry)) IS NULL"
    con.execute(f"""
        CREATE TEMP VIEW {name} AS
        SELECT
            id,
            geometry IS NULL AS raw_null,
            {malformed} AS malformed,
            {parsed} AS geom
        FROM {source}
    """)


def scalar(con: duckdb.DuckDBPyConnection, sql: str):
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
    osm_type: str,
    declared_by_file: dict[Path, set[str]],
) -> list[str]:
    errors = []
    for index, (path, declared) in enumerate(declared_by_file.items()):
        view = f"metadata_{label}_{osm_type}_{index}"
        create_view(con, view, [path])
        actual = actual_types(con, view)
        con.execute(f"DROP VIEW {view}")
        if declared != actual:
            errors.append(
                f"{label}/{osm_type}: {path.name} declares geometry_types "
                f"{sorted(declared)} != its actual types {sorted(actual)}"
            )
    return errors


def compare_type(
    con: duckdb.DuckDBPyConnection,
    osm_type: str,
    atol: float,
    max_examples: int,
) -> dict:
    candidate = f"candidate_{osm_type}"
    reference = f"reference_{osm_type}"
    duplicate_candidate = scalar(
        con,
        f"SELECT count(*) - count(DISTINCT id) FROM {candidate}",
    )
    duplicate_reference = scalar(
        con,
        f"SELECT count(*) - count(DISTINCT id) FROM {reference}",
    )
    null_id_candidate = scalar(
        con, f"SELECT count(*) FILTER (WHERE id IS NULL) FROM {candidate}"
    )
    null_id_reference = scalar(
        con, f"SELECT count(*) FILTER (WHERE id IS NULL) FROM {reference}"
    )
    if any(
        (
            duplicate_candidate,
            duplicate_reference,
            null_id_candidate,
            null_id_reference,
        )
    ):
        # Do not let invalid duplicate IDs turn the full join below into a
        # Cartesian explosion. Coverage/geometry comparison is intentionally
        # skipped until uniqueness is repaired.
        examples = []
        for side, view in (("candidate", candidate), ("reference", reference)):
            for row in con.execute(f"""
                SELECT id, count(*)
                FROM {view}
                GROUP BY id
                HAVING id IS NULL OR count(*) > 1
                ORDER BY id NULLS FIRST
                LIMIT {max_examples}
            """).fetchall():
                examples.append(
                    {
                        "id": row[0],
                        "side": side,
                        "reason": "null_id" if row[0] is None else "duplicate_id",
                        "rows": row[1],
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
        }

    table = f"comparison_{osm_type}"
    con.execute(f"""
        CREATE TEMP TABLE {table} AS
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
        FROM {candidate} AS candidate
        FULL OUTER JOIN {reference} AS reference USING (id)
    """)

    aggregate = con.execute(f"""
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
                  AND reference_geometry IS NOT NULL
                  AND candidate_type IS DISTINCT FROM reference_type
            ) AS type_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND ST_HasZ(candidate_geometry)
                      IS DISTINCT FROM ST_HasZ(reference_geometry)
            ) AS z_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND ST_HasZ(candidate_geometry)
            ) AS z_candidate,
            count(*) FILTER (
                WHERE reference_geometry IS NOT NULL
                  AND ST_HasZ(reference_geometry)
            ) AS z_reference,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND ST_HasM(candidate_geometry)
                      IS DISTINCT FROM ST_HasM(reference_geometry)
            ) AS m_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND ST_HasM(candidate_geometry)
            ) AS m_candidate,
            count(*) FILTER (
                WHERE reference_geometry IS NOT NULL
                  AND ST_HasM(reference_geometry)
            ) AS m_reference,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND ST_IsEmpty(candidate_geometry)
                      IS DISTINCT FROM ST_IsEmpty(reference_geometry)
            ) AS empty_mismatch,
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
                  AND reference_geometry IS NOT NULL
                  AND ST_NPoints(candidate_geometry)
                      IS DISTINCT FROM ST_NPoints(reference_geometry)
            ) AS point_count_mismatch,
            count(*) FILTER (
                WHERE candidate_type = 'POLYGON'
                  AND reference_type = 'POLYGON'
                  AND ST_NumInteriorRings(candidate_geometry)
                      IS DISTINCT FROM ST_NumInteriorRings(reference_geometry)
            ) AS interior_ring_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND TRY(ST_IsValid(candidate_geometry))
                      IS DISTINCT FROM TRY(ST_IsValid(reference_geometry))
            ) AS validity_mismatch,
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
            ) AS normalized_wkb_mismatch,
            count(*) FILTER (
                WHERE candidate_geometry IS NOT NULL
                  AND reference_geometry IS NOT NULL
                  AND TRY(ST_Equals(candidate_geometry, reference_geometry))
                      IS DISTINCT FROM true
            ) AS topology_mismatch
        FROM {table}
    """).fetchone()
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

    expected = "candidate_type = 'POINT'" if osm_type == "node" else (
        "candidate_type IN ('LINESTRING', 'POLYGON')"
    )
    metrics["unexpected_candidate_type"] = scalar(
        con,
        f"""
            SELECT count(*) FROM {table}
            WHERE candidate_geometry IS NOT NULL AND NOT ({expected})
        """,
    )
    expected = "reference_type = 'POINT'" if osm_type == "node" else (
        "reference_type IN ('LINESTRING', 'POLYGON')"
    )
    metrics["unexpected_reference_type"] = scalar(
        con,
        f"""
            SELECT count(*) FROM {table}
            WHERE reference_geometry IS NOT NULL AND NOT ({expected})
        """,
    )
    if osm_type == "node":
        metrics["null_candidate_geometry"] = scalar(
            con,
            f"SELECT count(*) FROM {table} WHERE candidate_present AND candidate_null",
        )
        metrics["null_reference_geometry"] = scalar(
            con,
            f"SELECT count(*) FROM {table} WHERE reference_present AND reference_null",
        )
    else:
        for side in ("candidate", "reference"):
            metrics[f"short_{side}_linestring"] = scalar(
                con,
                f"""
                    SELECT count(*) FROM {table}
                    WHERE {side}_type = 'LINESTRING'
                      AND ST_NPoints({side}_geometry) < 2
                """,
            )
            metrics[f"short_{side}_polygon"] = scalar(
                con,
                f"""
                    SELECT count(*) FROM {table}
                    WHERE {side}_type = 'POLYGON'
                      AND ST_NPoints({side}_geometry) < 4
                """,
            )
            metrics[f"interior_rings_{side}"] = scalar(
                con,
                f"""
                    SELECT count(*) FROM {table}
                    WHERE {side}_type = 'POLYGON'
                      AND ST_NumInteriorRings({side}_geometry) != 0
                """,
            )
            # Initial way polygons are explicitly forced CCW. Restrict this
            # independent contract check to valid polygons; winding for the
            # deliberately retained invalid construction-stage cases is not
            # a reliable geometric predicate.
            metrics[f"clockwise_{side}_polygon"] = scalar(
                con,
                f"""
                    WITH rings AS (
                        SELECT
                            id,
                            ST_ExteriorRing({side}_geometry) AS ring
                        FROM {table}
                        WHERE {side}_type = 'POLYGON'
                          AND TRY(ST_IsValid({side}_geometry))
                    ), edges AS (
                        SELECT
                            id,
                            CAST(floor(
                                ST_X(ST_PointN(ring, position::INTEGER))
                                * 10000000.0 + 0.5
                            ) AS HUGEINT) AS x,
                            CAST(floor(
                                ST_Y(ST_PointN(ring, position::INTEGER))
                                * 10000000.0 + 0.5
                            ) AS HUGEINT) AS y,
                            CAST(floor(
                                ST_X(ST_PointN(
                                    ring,
                                    CASE
                                        WHEN position = ST_NPoints(ring) THEN 1
                                        ELSE position + 1
                                    END::INTEGER
                                )) * 10000000.0 + 0.5
                            ) AS HUGEINT) AS next_x,
                            CAST(floor(
                                ST_Y(ST_PointN(
                                    ring,
                                    CASE
                                        WHEN position = ST_NPoints(ring) THEN 1
                                        ELSE position + 1
                                    END::INTEGER
                                )) * 10000000.0 + 0.5
                            ) AS HUGEINT) AS next_y
                        FROM rings,
                        LATERAL range(
                            1, ST_NPoints(ring) + 1
                        ) AS positions(position)
                    ), signed_areas AS (
                        SELECT id, sum(x * next_y - next_x * y) AS area2
                        FROM edges
                        GROUP BY id
                    )
                    SELECT count(*) FROM signed_areas WHERE area2 <= 0
                """,
            )

    point_row = con.execute(f"""
        SELECT
            count(*) FILTER (
                WHERE abs(ST_X(candidate_geometry) - ST_X(reference_geometry)) > {atol}
                   OR abs(ST_Y(candidate_geometry) - ST_Y(reference_geometry)) > {atol}
            ),
            max(abs(ST_X(candidate_geometry) - ST_X(reference_geometry))),
            max(abs(ST_Y(candidate_geometry) - ST_Y(reference_geometry)))
        FROM {table}
        WHERE candidate_type = 'POINT' AND reference_type = 'POINT'
    """).fetchone()
    metrics["point_coordinate_mismatch"] = point_row[0]
    metrics["point_max_dx"] = point_row[1]
    metrics["point_max_dy"] = point_row[2]

    line_row = con.execute(f"""
        WITH differences AS (
            SELECT
                comparison.id,
                abs(
                    ST_X(ST_PointN(candidate_geometry, position::INTEGER))
                    - ST_X(ST_PointN(reference_geometry, position::INTEGER))
                ) AS dx,
                abs(
                    ST_Y(ST_PointN(candidate_geometry, position::INTEGER))
                    - ST_Y(ST_PointN(reference_geometry, position::INTEGER))
                ) AS dy
            FROM {table} AS comparison,
            LATERAL range(
                1,
                least(
                    ST_NPoints(candidate_geometry),
                    ST_NPoints(reference_geometry)
                ) + 1
            ) AS positions(position)
            WHERE candidate_type = 'LINESTRING'
              AND reference_type = 'LINESTRING'
        )
        SELECT
            count(DISTINCT id) FILTER (WHERE dx > {atol} OR dy > {atol}),
            max(dx),
            max(dy)
        FROM differences
    """).fetchone()
    metrics["line_coordinate_mismatch"] = line_row[0]
    metrics["line_max_dx"] = line_row[1]
    metrics["line_max_dy"] = line_row[2]

    # A valid way Polygon has one exterior ring at this stage. Align the rings
    # cyclically at their lexicographically smallest E7 vertex before comparing
    # original coordinates. Independently calling ST_Normalize is unstable
    # under tolerance: a sub-atol perturbation can change its chosen start and
    # make every subsequent vertex appear displaced. Valid simple rings have
    # unique vertices apart from closure, and the independent CCW gate fixes
    # orientation. Invalid-ring ordering is explicitly out of contract here.
    polygon_row = con.execute(f"""
        WITH rings AS (
            SELECT
                id,
                ST_ExteriorRing(candidate_geometry) AS candidate_ring,
                ST_ExteriorRing(reference_geometry) AS reference_ring
            FROM {table}
            WHERE candidate_type = 'POLYGON' AND reference_type = 'POLYGON'
              AND TRY(ST_IsValid(candidate_geometry))
              AND TRY(ST_IsValid(reference_geometry))
        ), candidate_vertices AS (
            SELECT
                id,
                candidate_ring,
                position,
                CAST(floor(
                    ST_X(ST_PointN(candidate_ring, position::INTEGER))
                    * 10000000.0 + 0.5
                ) AS BIGINT) AS x_e7,
                CAST(floor(
                    ST_Y(ST_PointN(candidate_ring, position::INTEGER))
                    * 10000000.0 + 0.5
                ) AS BIGINT) AS y_e7
            FROM rings,
            LATERAL range(
                1, ST_NPoints(candidate_ring)
            ) AS positions(position)
        ), candidate_starts AS (
            SELECT
                id,
                first(candidate_ring) AS ring,
                count(*) AS vertex_count,
                first(position ORDER BY x_e7, y_e7, position) AS start_position
            FROM candidate_vertices
            GROUP BY id
        ), reference_vertices AS (
            SELECT
                id,
                reference_ring,
                position,
                CAST(floor(
                    ST_X(ST_PointN(reference_ring, position::INTEGER))
                    * 10000000.0 + 0.5
                ) AS BIGINT) AS x_e7,
                CAST(floor(
                    ST_Y(ST_PointN(reference_ring, position::INTEGER))
                    * 10000000.0 + 0.5
                ) AS BIGINT) AS y_e7
            FROM rings,
            LATERAL range(
                1, ST_NPoints(reference_ring)
            ) AS positions(position)
        ), reference_starts AS (
            SELECT
                id,
                first(reference_ring) AS ring,
                count(*) AS vertex_count,
                first(position ORDER BY x_e7, y_e7, position) AS start_position
            FROM reference_vertices
            GROUP BY id
        ), differences AS (
            SELECT
                candidate.id,
                abs(
                    ST_X(ST_PointN(
                        candidate.ring,
                        (
                            (candidate.start_position - 1 + cyclic_offset)
                            % candidate.vertex_count + 1
                        )::INTEGER
                    ))
                    - ST_X(ST_PointN(
                        reference.ring,
                        (
                            (reference.start_position - 1 + cyclic_offset)
                            % reference.vertex_count + 1
                        )::INTEGER
                    ))
                ) AS dx,
                abs(
                    ST_Y(ST_PointN(
                        candidate.ring,
                        (
                            (candidate.start_position - 1 + cyclic_offset)
                            % candidate.vertex_count + 1
                        )::INTEGER
                    ))
                    - ST_Y(ST_PointN(
                        reference.ring,
                        (
                            (reference.start_position - 1 + cyclic_offset)
                            % reference.vertex_count + 1
                        )::INTEGER
                    ))
                ) AS dy
            FROM candidate_starts AS candidate
            JOIN reference_starts AS reference USING (id),
            LATERAL range(
                0,
                least(candidate.vertex_count, reference.vertex_count)
            ) AS offsets(cyclic_offset)
        )
        SELECT
            count(DISTINCT id) FILTER (WHERE dx > {atol} OR dy > {atol}),
            max(dx),
            max(dy)
        FROM differences
    """).fetchone()
    metrics["polygon_coordinate_mismatch"] = polygon_row[0]
    metrics["polygon_max_dx"] = polygon_row[1]
    metrics["polygon_max_dy"] = polygon_row[2]

    matrix = [
        {
            "candidate": row[0] or "NULL/MISSING",
            "reference": row[1] or "NULL/MISSING",
            "count": row[2],
        }
        for row in con.execute(f"""
            SELECT candidate_type, reference_type, count(*)
            FROM {table}
            GROUP BY candidate_type, reference_type
            ORDER BY candidate_type, reference_type
        """).fetchall()
    ]

    if osm_type == "node":
        independent_contract_failures = """
               OR (candidate_present AND candidate_null)
               OR (reference_present AND reference_null)
               OR (candidate_type IS NOT NULL AND candidate_type != 'POINT')
               OR (reference_type IS NOT NULL AND reference_type != 'POINT')
        """
    else:
        independent_contract_failures = """
               OR (
                    candidate_type = 'LINESTRING'
                AND ST_NPoints(candidate_geometry) < 2
               )
               OR (
                    reference_type = 'LINESTRING'
                AND ST_NPoints(reference_geometry) < 2
               )
               OR (
                    candidate_type = 'POLYGON'
                AND (
                       ST_NPoints(candidate_geometry) < 4
                    OR ST_NumInteriorRings(candidate_geometry) != 0
                )
               )
               OR (
                    reference_type = 'POLYGON'
                AND (
                       ST_NPoints(reference_geometry) < 4
                    OR ST_NumInteriorRings(reference_geometry) != 0
                )
               )
               OR (
                    candidate_type IS NOT NULL
                AND candidate_type NOT IN ('LINESTRING', 'POLYGON')
               )
               OR (
                    reference_type IS NOT NULL
                AND reference_type NOT IN ('LINESTRING', 'POLYGON')
               )
        """

    examples = [
        {
            "id": row[0],
            "candidate_type": row[1],
            "reference_type": row[2],
            "candidate_wkt": row[3],
            "reference_wkt": row[4],
        }
        for row in con.execute(f"""
            SELECT
                id,
                candidate_type,
                reference_type,
                left(ST_AsText(candidate_geometry), 500),
                left(ST_AsText(reference_geometry), 500)
            FROM {table}
            WHERE NOT candidate_present
               OR NOT reference_present
               OR coalesce(candidate_malformed, false)
               OR coalesce(reference_malformed, false)
               OR candidate_null IS DISTINCT FROM reference_null
               OR candidate_type IS DISTINCT FROM reference_type
               {independent_contract_failures}
               OR (
                    candidate_geometry IS NOT NULL
                AND (
                       ST_HasZ(candidate_geometry)
                    OR ST_HasM(candidate_geometry)
                    OR ST_IsEmpty(candidate_geometry)
                )
               )
               OR (
                    reference_geometry IS NOT NULL
                AND (
                       ST_HasZ(reference_geometry)
                    OR ST_HasM(reference_geometry)
                    OR ST_IsEmpty(reference_geometry)
                )
               )
               OR (
                    candidate_geometry IS NOT NULL
                AND reference_geometry IS NOT NULL
                AND (
                       ST_NPoints(candidate_geometry)
                           IS DISTINCT FROM ST_NPoints(reference_geometry)
                    OR TRY(ST_IsValid(candidate_geometry))
                           IS DISTINCT FROM TRY(ST_IsValid(reference_geometry))
                    OR ST_AsWKB(candidate_geometry)
                           IS DISTINCT FROM ST_AsWKB(reference_geometry)
                )
               )
            ORDER BY
                CASE WHEN
                       NOT candidate_present
                    OR NOT reference_present
                    OR coalesce(candidate_malformed, false)
                    OR coalesce(reference_malformed, false)
                    OR candidate_null IS DISTINCT FROM reference_null
                    OR candidate_type IS DISTINCT FROM reference_type
                    {independent_contract_failures}
                    OR (
                         candidate_geometry IS NOT NULL
                     AND (
                            ST_HasZ(candidate_geometry)
                         OR ST_HasM(candidate_geometry)
                         OR ST_IsEmpty(candidate_geometry)
                     )
                    )
                    OR (
                         reference_geometry IS NOT NULL
                     AND (
                            ST_HasZ(reference_geometry)
                         OR ST_HasM(reference_geometry)
                         OR ST_IsEmpty(reference_geometry)
                     )
                    )
                    OR (
                         candidate_geometry IS NOT NULL
                     AND reference_geometry IS NOT NULL
                     AND (
                            ST_NPoints(candidate_geometry)
                                IS DISTINCT FROM ST_NPoints(reference_geometry)
                         OR TRY(ST_IsValid(candidate_geometry))
                                IS DISTINCT FROM TRY(ST_IsValid(reference_geometry))
                         OR (
                                candidate_type = 'LINESTRING'
                            AND ST_AsWKB(candidate_geometry)
                                IS DISTINCT FROM ST_AsWKB(reference_geometry)
                         )
                     )
                    )
                THEN 0 ELSE 1 END,
                id
            LIMIT {max_examples}
        """).fetchall()
    ]
    result = {"metrics": metrics, "type_matrix": matrix, "examples": examples}
    con.execute(f"DROP TABLE {table}")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--coord-atol", type=float, default=1e-9)
    parser.add_argument("--threads", type=int, default=6)
    parser.add_argument("--max-examples", type=int, default=10)
    parser.add_argument(
        "--memory-limit",
        default=os.environ.get("GEOMETRY_VALIDATOR_MEMORY_LIMIT", "8GB"),
        help="DuckDB memory limit (default: 8GB)",
    )
    parser.add_argument(
        "--temp-directory",
        type=Path,
        help="DuckDB spill directory for the extract-scale full join",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=5_000_000,
        help="maximum node+way rows on either side before refusing (default: 5m)",
    )
    parser.add_argument(
        "--allow-large",
        action="store_true",
        help="override --max-rows; this is not a sampled planet validator",
    )
    parser.add_argument("--json", type=Path, help="optional machine-readable report")
    args = parser.parse_args()
    if not math.isfinite(args.coord_atol) or args.coord_atol < 0:
        parser.error("--coord-atol must be finite and non-negative")
    if args.threads <= 0:
        parser.error("--threads must be greater than zero")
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
    files = {
        (label, osm_type): parquet_files(root, osm_type)
        for label, root in roots.items()
        for osm_type in ("node", "way")
    }
    row_counts = {
        f"{label}_{osm_type}": sum(
            pq.read_metadata(path).num_rows for path in files[(label, osm_type)]
        )
        for label in roots
        for osm_type in ("node", "way")
    }
    side_rows = {
        label: sum(row_counts[f"{label}_{osm_type}"] for osm_type in ("node", "way"))
        for label in roots
    }
    if not args.allow_large and max(side_rows.values()) > args.max_rows:
        largest_label = max(side_rows, key=side_rows.get)
        raise SystemExit(
            f"refusing full geometry join for {side_rows[largest_label]:,} "
            f"{largest_label} rows (limit {args.max_rows:,}); use a sampled/global "
            "fingerprint validator for planet, or --allow-large with explicit "
            "memory and spill settings"
        )

    metadata_errors: list[str] = []
    metadata = {}
    declared_by_file = {}
    for label in roots:
        for osm_type in ("node", "way"):
            errors, declared, versions, per_file = inspect_metadata(
                label, osm_type, files[(label, osm_type)]
            )
            metadata_errors.extend(errors)
            declared_by_file[(label, osm_type)] = per_file
            metadata[f"{label}_{osm_type}"] = {
                "declared_types": sorted(declared),
                "versions": dict(versions),
                "files": len(files[(label, osm_type)]),
            }

    owned_temp = None
    if args.temp_directory is None:
        owned_temp = tempfile.TemporaryDirectory(prefix="osm-geometry-validator-")
        temp_directory = Path(owned_temp.name)
    else:
        temp_directory = args.temp_directory.resolve()
        temp_directory.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("LOAD spatial")
    con.execute(f"SET threads = {args.threads}")
    con.execute(f"SET memory_limit = {quote(args.memory_limit)}")
    con.execute(f"SET temp_directory = {quote(temp_directory)}")
    # Parse the physical WKB ourselves. DuckDB's GeoParquet conversion would
    # hand back an already-decoded GEOMETRY column and hide malformed WKB
    # behind a raw exception instead of the reported malformed_* metrics.
    con.execute("SET enable_geoparquet_conversion = false")
    comparisons = {}
    actual = {}
    try:
        for label in roots:
            for osm_type in ("node", "way"):
                view = f"{label}_{osm_type}"
                create_view(con, view, files[(label, osm_type)])
                actual[f"{label}_{osm_type}"] = sorted(actual_types(con, view))

        for label in roots:
            for osm_type in ("node", "way"):
                metadata_errors.extend(
                    validate_file_types(
                        con,
                        label,
                        osm_type,
                        declared_by_file[(label, osm_type)],
                    )
                )

        for key, actual_types_for_key in actual.items():
            declared = set(metadata[key]["declared_types"])
            actual_set = set(actual_types_for_key)
            if declared != actual_set:
                metadata_errors.append(
                    f"{key.replace('_', '/', 1)}: declared geometry_types "
                    f"{sorted(declared)} != actual {sorted(actual_set)}"
                )

        for osm_type in ("node", "way"):
            comparisons[osm_type] = compare_type(
                con, osm_type, args.coord_atol, args.max_examples
            )
    finally:
        con.close()
        if owned_temp is not None:
            owned_temp.cleanup()

    gate_metrics = {
        "missing_candidate",
        "extra_candidate",
        "malformed_candidate",
        "malformed_reference",
        "null_mismatch",
        "type_mismatch",
        "z_mismatch",
        "z_candidate",
        "z_reference",
        "m_mismatch",
        "m_candidate",
        "m_reference",
        "empty_mismatch",
        "empty_candidate",
        "empty_reference",
        "point_count_mismatch",
        "interior_ring_mismatch",
        "validity_mismatch",
        "duplicate_candidate",
        "duplicate_reference",
        "null_id_candidate",
        "null_id_reference",
        "unexpected_candidate_type",
        "unexpected_reference_type",
        "null_candidate_geometry",
        "null_reference_geometry",
        "point_coordinate_mismatch",
        "line_coordinate_mismatch",
        "polygon_coordinate_mismatch",
        "short_candidate_linestring",
        "short_reference_linestring",
        "short_candidate_polygon",
        "short_reference_polygon",
        "interior_rings_candidate",
        "interior_rings_reference",
        "clockwise_candidate_polygon",
        "clockwise_reference_polygon",
    }
    failures = list(metadata_errors)
    for osm_type, comparison in comparisons.items():
        for metric, value in comparison["metrics"].items():
            if metric in gate_metrics and value not in (0, None):
                failures.append(f"{osm_type}: {metric}={value}")

    report = {
        "status": "match" if not failures else "mismatch",
        "validator": {
            "duckdb_version": duckdb.__version__,
            "pyarrow_version": pa.__version__,
            "threads": args.threads,
            "memory_limit": args.memory_limit,
            "temp_directory": str(temp_directory),
            "temporary_directory_owned": owned_temp is not None,
            "max_rows": args.max_rows,
            "allow_large": args.allow_large,
        },
        "coord_atol": args.coord_atol,
        "row_counts": row_counts,
        "metadata": metadata,
        "actual_types": actual,
        "metadata_errors": metadata_errors,
        "comparisons": comparisons,
        "failures": failures,
    }

    print(f"geometry comparison: {report['status'].upper()}")
    for osm_type in ("node", "way"):
        print(f"\n== {osm_type} ==")
        for row in comparisons[osm_type]["type_matrix"]:
            print(
                f"type {row['candidate']:>12} -> {row['reference']:<12} "
                f"{row['count']}"
            )
        for metric, value in comparisons[osm_type]["metrics"].items():
            if metric.endswith(("_dx", "_dy")):
                continue
            print(f"{metric}: {value}")
        if comparisons[osm_type]["examples"]:
            print("examples/diagnostics:")
            for example in comparisons[osm_type]["examples"]:
                print(f"  {json.dumps(example, sort_keys=True)}")
    if failures:
        print("\nFailures:")
        for failure in failures:
            print(f"- {failure}")
    print(
        "\nDiagnostics only: reserialized/normalized WKB and topology mismatch "
        "counts are not equality gates; ordered coordinates and exact types are."
    )

    if args.json is not None:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps(report, indent=2) + "\n")
    sys.exit(0 if not failures else 1)


if __name__ == "__main__":
    main()
