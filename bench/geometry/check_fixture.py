#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
"""Check a generated sidecar against bench/fixtures/geometry-expected.json."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb


TYPE_NAMES = {
    "POINT": "Point",
    "LINESTRING": "LineString",
    "POLYGON": "Polygon",
}


def require(condition: bool, details) -> None:
    if not condition:
        raise SystemExit(f"geometry fixture mismatch: {details}")


def assert_coordinates(
    actual: dict[str, list[list[float]]],
    expected: dict[str, list[list[float]]],
) -> None:
    require(actual.keys() == expected.keys(), (actual.keys(), expected.keys()))
    for osm_id, expected_points in expected.items():
        actual_points = actual[osm_id]
        require(
            len(actual_points) == len(expected_points),
            (osm_id, actual_points, expected_points),
        )
        for actual_point, expected_point in zip(actual_points, expected_points):
            require(len(actual_point) == 2, (osm_id, actual_point))
            require(
                abs(actual_point[0] - expected_point[0]) <= 1e-12,
                (osm_id, actual_point, expected_point),
            )
            require(
                abs(actual_point[1] - expected_point[1]) <= 1e-12,
                (osm_id, actual_point, expected_point),
            )


def quote(value: Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--expected",
        type=Path,
        default=Path(__file__).parents[1] / "fixtures" / "geometry-expected.json",
    )
    args = parser.parse_args()
    expected = json.loads(args.expected.read_text())
    output = args.output.resolve()

    con = duckdb.connect()
    con.execute("LOAD spatial")
    con.execute("SET enable_geoparquet_conversion = true")
    node_glob = output / "type=node" / "*.parquet"
    way_glob = output / "type=way" / "*.parquet"

    node_rows = con.execute(f"""
        SELECT
            id,
            CAST(ST_GeometryType(geometry) AS VARCHAR),
            ST_X(geometry),
            ST_Y(geometry)
        FROM read_parquet({quote(node_glob)})
        ORDER BY id
    """).fetchall()
    require(len(node_rows) == expected["nodes"]["count"], (node_rows, expected))
    require(
        sorted({TYPE_NAMES[row[1]] for row in node_rows})
        == expected["nodes"]["geometry_types"],
        node_rows,
    )
    actual_node_coordinates = {
        str(row[0]): [[row[2], row[3]]] for row in node_rows
    }
    expected_node_coordinates = {
        osm_id: [point]
        for osm_id, point in expected["nodes"]["coordinates"].items()
    }
    assert_coordinates(actual_node_coordinates, expected_node_coordinates)

    rows = con.execute(f"""
        SELECT
            id,
            CAST(ST_GeometryType(geometry) AS VARCHAR),
            ST_NPoints(geometry)
        FROM read_parquet({quote(way_glob)})
        ORDER BY id
    """).fetchall()
    require(len(rows) == expected["ways"]["count"], rows)
    actual_types = {
        str(row[0]): None if row[1] is None else TYPE_NAMES[row[1]] for row in rows
    }
    actual_point_counts = {str(row[0]): row[2] for row in rows}
    require(actual_types == expected["ways"]["types"], actual_types)
    require(
        actual_point_counts == expected["ways"]["point_counts"],
        actual_point_counts,
    )

    way_coordinate_rows = con.execute(f"""
        WITH paths AS (
            SELECT
                id,
                CASE
                    WHEN CAST(ST_GeometryType(geometry) AS VARCHAR) = 'POLYGON'
                    THEN ST_ExteriorRing(geometry)
                    ELSE geometry
                END AS path
            FROM read_parquet({quote(way_glob)})
            WHERE geometry IS NOT NULL
        ), vertices AS (
            SELECT
                id,
                position,
                ST_X(ST_PointN(path, position::INTEGER)) AS x,
                ST_Y(ST_PointN(path, position::INTEGER)) AS y
            FROM paths,
            LATERAL range(1, ST_NPoints(path) + 1) positions(position)
        )
        SELECT id, list([x, y] ORDER BY position)
        FROM vertices
        GROUP BY id
        ORDER BY id
    """).fetchall()
    all_way_coordinates = {str(row[0]): row[1] for row in way_coordinate_rows}
    invalid_ids = {str(osm_id) for osm_id in expected["ways"]["invalid_polygon_ids"]}
    actual_way_coordinates = {
        osm_id: points
        for osm_id, points in all_way_coordinates.items()
        if osm_id not in invalid_ids
    }
    assert_coordinates(actual_way_coordinates, expected["ways"]["coordinates"])

    ccw_ids = [
        row[0]
        for row in con.execute(f"""
            WITH polygons AS (
                SELECT id, ST_ExteriorRing(geometry) AS ring
                FROM read_parquet({quote(way_glob)})
                WHERE CAST(ST_GeometryType(geometry) AS VARCHAR) = 'POLYGON'
                  AND ST_IsValid(geometry)
            ), edges AS (
                SELECT
                    id,
                    ST_PointN(ring, position::INTEGER) AS point,
                    ST_PointN(
                        ring,
                        CASE
                            WHEN position = ST_NPoints(ring) THEN 1
                            ELSE position + 1
                        END::INTEGER
                    ) AS next_point
                FROM polygons,
                LATERAL range(1, ST_NPoints(ring) + 1) positions(position)
            )
            SELECT id
            FROM edges
            GROUP BY id
            HAVING sum(
                ST_X(point) * ST_Y(next_point)
                - ST_X(next_point) * ST_Y(point)
            ) > 0
            ORDER BY id
        """).fetchall()
    ]
    require(ccw_ids == expected["ways"]["ccw_polygon_ids"], ccw_ids)

    invalid_ids = [
        row[0]
        for row in con.execute(f"""
            SELECT id
            FROM read_parquet({quote(way_glob)})
            WHERE geometry IS NOT NULL AND NOT ST_IsValid(geometry)
            ORDER BY id
        """).fetchall()
    ]
    require(invalid_ids == expected["ways"]["invalid_polygon_ids"], invalid_ids)
    print("geometry fixture: match")


if __name__ == "__main__":
    main()
