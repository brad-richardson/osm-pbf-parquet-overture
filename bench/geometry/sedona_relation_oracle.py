#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "apache-sedona[spark]==1.9.0",
#     "pyspark==4.0.1",
#     "pandas==3.0.5",
# ]
# ///
"""Sedona relation-geometry oracle for the pinned Overture implementation.

Usage: sedona_relation_oracle.py <input> <output-root>

This is a direct, fixture-sized translation of tf-data-platform's
``omf/omf/utilities/osm_geometry.py`` at commit
``ddb5b13bc6fa870948de886a322db3d756976e84``. It preserves ``_merge_lines``,
the 700-ring two-stage symmetric-difference fold, E7 precision reduction, the
final MakeValid/ForcePolygonCCW, and the 30 MB output simplification guard.

The engine is deliberately not hidden: set ``SEDONA_JAR`` to a local shaded
jar. Sedona 1.9 can read ``ORACLE_INPUT_FORMAT=osmpbf`` directly. Sedona 1.6.1,
the version pinned by the source checkout, has no OSM PBF data source; first
decode the PBF to the same raw schema and use ``ORACLE_INPUT_FORMAT=parquet``.
The script header pins the 1.9 client; the 1.6.1 run still needs its own
interpreter, so invoke this file with that Python instead of executing it.
"""

from __future__ import annotations

import os
from pathlib import Path
import sys

import pyspark.sql.types as T
from sedona.spark import SedonaContext


OVERTURE_COMMIT = "ddb5b13bc6fa870948de886a322db3d756976e84"
MAXIMUM_RELATION_GEOMETRY_SIZE = 30_000_000
HUGE_GEOMETRY_SIMPLIFICATION_FACTOR = 0.000001


def _get_all_cycles(line):
    """Copy of the pinned Overture cycle splitter."""

    results = []
    while True:
        unique_elements = set(line)
        if (
            len(line) - len(unique_elements) == 1
            and len(line) > 3
            and line[0] == line[-1]
        ):
            results.append(line)
            break
        visited = {}
        for i, node in enumerate(line):
            if node in visited:
                start_index = visited[node]
                if i - start_index > 2:
                    results.append(line[start_index : i + 1])
                    line[start_index:i] = []
                    break
            else:
                visited[node] = i
        else:
            break
    return results


def _merge_lines(multi_line):
    """Copy of the pinned Overture line-stitching UDF."""

    if multi_line[:15] != "MULTILINESTRING":
        return []
    multi_line = multi_line[18:-2]
    all_lines = [line.split(", ") for line in multi_line.split("), (")]
    merged_lines = [
        line for line in all_lines if len(line) > 3 and line[0] == line[-1]
    ]
    lines = [line for line in all_lines if line[0] != line[-1]]
    while lines:
        current_line = lines.pop()
        while True:
            for target in lines:
                if current_line[-1] == target[0]:
                    current_line.extend(target[1:])
                    lines.remove(target)
                    break
                if current_line[-1] == target[-1]:
                    current_line.extend(target[::-1][1:])
                    lines.remove(target)
                    break
            else:
                break
        if len(current_line) > 3 and current_line[0] == current_line[-1]:
            merged_lines.append(current_line)
        else:
            return []
    if not merged_lines:
        return []
    result_lines = []
    for line in merged_lines:
        if len(line) - len(set(line)) == 1:
            result_lines.append(line)
        else:
            result_lines.extend(_get_all_cycles(line))
    return [f"POLYGON(({','.join(line)}))" for line in result_lines]


def aggregate_polygons_query():
    """Return the pinned Overture JTS symmetric-difference fold."""

    return """
        aggregate(
            slice(collect_list(geom), 2, cardinality(collect_list(geom)) - 1),
            IF(
                ST_IsValid(element_at(collect_list(geom), 1)),
                element_at(collect_list(geom), 1),
                ST_Buffer(ST_MakeValid(element_at(collect_list(geom), 1)), 0)
            ),
            (acc, x) -> ST_SymDifference(
                ST_ReducePrecision(
                    ST_MakeValid(
                        IF(
                            ST_GeometryType(acc) = 'ST_GeometryCollection',
                            ST_CollectionExtract(acc, 3),
                            acc
                        )
                    ),
                    7
                ),
                IF(ST_IsValid(x), x, ST_Buffer(ST_MakeValid(x), 0))
            )
        ) AS geom
    """


if len(sys.argv) != 3:
    raise SystemExit("usage: sedona_relation_oracle.py <input> <output-root>")
input_path, output_root = sys.argv[1:3]
sedona_jar = os.environ.get("SEDONA_JAR")
if not sedona_jar:
    raise SystemExit("SEDONA_JAR must point at a local shaded Sedona jar")
jar = Path(sedona_jar).resolve()
if not jar.is_file():
    raise SystemExit(f"SEDONA_JAR does not exist: {jar}")
workers = int(os.environ.get("ORACLE_WORKERS", "2"))
driver_memory = os.environ.get("SPARK_DRIVER_MEMORY", "2g")
shuffle_partitions = os.environ.get("ORACLE_SHUFFLE_PARTITIONS", str(workers))
spark = (
    SedonaContext.builder()
    .master(f"local[{workers}]")
    .config("spark.driver.memory", driver_memory)
    .config("spark.jars", str(jar))
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", shuffle_partitions)
    .config("spark.sql.parquet.compression.codec", "zstd")
    .config("spark.local.dir", os.environ.get("SPARK_LOCAL_DIRS", "/tmp"))
    .getOrCreate()
)
sedona = SedonaContext.create(spark)
sedona.sparkContext.setLogLevel("ERROR")

input_format = os.environ.get("ORACLE_INPUT_FORMAT", "osmpbf")
sedona.read.format(input_format).load(input_path).createOrReplaceTempView(
    "osm_input"
)
sedona.sql("""
    SELECT
        id,
        ST_ReducePrecision(
            ST_Point(location.longitude, location.latitude),
            7
        ) AS geom
    FROM osm_input
    WHERE kind = 'node'
""").createOrReplaceTempView("geometry_nodes")
sedona.sql("""
    SELECT id, refs
    FROM osm_input
    WHERE kind = 'way'
""").createOrReplaceTempView("geometry_ways")
sedona.sql("""
    SELECT
        ways.id,
        IF(
            located.node_geom IS NOT NULL
            AND cardinality(located.node_geom) > 1,
            ST_LineFromMultiPoint(ST_Collect(located.node_geom.geom)),
            NULL
        ) AS geom
    FROM geometry_ways AS ways
    LEFT OUTER JOIN (
        SELECT
            id,
            sort_array(collect_list(struct(node_pos, geom))) AS node_geom
        FROM (
            SELECT
                refs.id,
                refs.node_pos,
                nodes.geom,
                LAG(nodes.geom, 1) OVER (
                    PARTITION BY refs.id ORDER BY refs.node_pos
                ) AS prev_node_geom
            FROM (
                SELECT id, posexplode(refs) AS (node_pos, node_id)
                FROM geometry_ways
            ) AS refs
            JOIN geometry_nodes AS nodes ON refs.node_id = nodes.id
        )
        WHERE geom != prev_node_geom OR prev_node_geom IS NULL
        GROUP BY id
    ) AS located ON ways.id = located.id
""").createOrReplaceTempView("geometry_way_lines")

# Sedona's OSM PBF reader and the raw Parquet stage expose relation members as
# three aligned arrays. Overture's update tables instead use an array of
# structs; this is the equivalent projection for the source schema here.
sedona.sql("""
    SELECT
        id,
        tags,
        transform(
            arrays_zip(refs, ref_roles, ref_types),
            x -> named_struct(
                'ref', x.refs,
                'role', x.ref_roles,
                'type', lower(x.ref_types)
            )
        ) AS members
    FROM osm_input
    WHERE kind = 'relation'
      AND tags['type'] IN ('boundary', 'multipolygon')
""").createOrReplaceTempView("geometry_relations")

sedona.udf.register("merge_lines", _merge_lines, T.ArrayType(T.StringType()))
sedona.sql("""
    SELECT
        id,
        merge_lines(ST_AsText(ST_Collect(way_geom.geom))) AS polygons
    FROM (
        SELECT
            mapping.id,
            sort_array(collect_list(struct(
                mapping.pos,
                IF(
                    ST_GeometryType(lines.geom) = 'ST_Polygon',
                    ST_ExteriorRing(lines.geom),
                    lines.geom
                ) AS geom
            ))) AS way_geom
        FROM (
            SELECT id, member.ref AS way_id, MIN(pos) AS pos
            FROM (
                SELECT id, posexplode(members) AS (pos, member)
                FROM geometry_relations
            )
            WHERE member.type = 'way'
              AND COALESCE(member.role, '') != 'subarea'
            GROUP BY id, member.ref
        ) mapping
        JOIN geometry_way_lines lines ON mapping.way_id = lines.id
        WHERE lines.geom IS NOT NULL
        GROUP BY mapping.id
    )
""").createOrReplaceTempView("relation_member_polygons")

fold = aggregate_polygons_query()
sedona.sql(f"""
    SELECT id, {fold}
    FROM (
        SELECT id, group_no, {fold}
        FROM (
            SELECT
                id,
                ST_ReducePrecision(
                    ST_MakeValid(ST_GeomFromText(polygon)),
                    7
                ) AS geom,
                pos DIV 700 AS group_no
            FROM (
                SELECT id, posexplode(polygons) AS (pos, polygon)
                FROM relation_member_polygons
                WHERE CARDINALITY(polygons) > 0
            )
        )
        GROUP BY id, group_no
    )
    GROUP BY id
""").createOrReplaceTempView("relation_folded")

raw_result = sedona.sql("""
    SELECT
        relations.id,
        IF(
            ST_IsEmpty(folded.geom),
            NULL,
            ST_ForcePolygonCCW(ST_MakeValid(folded.geom))
        ) AS geometry
    FROM geometry_relations relations
    LEFT OUTER JOIN relation_folded folded ON relations.id = folded.id
""")
raw_result.createOrReplaceTempView("relation_raw_result")
result = sedona.sql(f"""
    SELECT
        id,
        IF(
            LENGTH(ST_AsBinary(geometry)) < {MAXIMUM_RELATION_GEOMETRY_SIZE},
            geometry,
            ST_SimplifyPreserveTopology(
                geometry,
                {HUGE_GEOMETRY_SIMPLIFICATION_FACTOR}
            )
        ) AS geometry
    FROM relation_raw_result
""")
result.createOrReplaceTempView("relation_result")

diagnostics = sedona.sql("""
    SELECT
        relations.id,
        relations.tags['name'] AS name,
        CASE WHEN geometry IS NULL
            THEN NULL ELSE ST_GeometryType(geometry)
        END AS geometry_type,
        CASE WHEN geometry IS NULL
            THEN NULL ELSE ST_IsValid(geometry)
        END AS valid,
        CASE WHEN geometry IS NULL
            THEN NULL ELSE ST_Area(geometry)
        END AS area,
        CASE WHEN geometry IS NULL
            THEN NULL ELSE ST_NumGeometries(geometry)
        END AS components,
        CASE WHEN geometry IS NULL
            THEN NULL ELSE ST_AsText(geometry)
        END AS wkt
    FROM geometry_relations relations
    JOIN relation_result result ON relations.id = result.id
    ORDER BY relations.id
""")
if os.environ.get("ORACLE_DIAGNOSTICS", "1") != "0":
    diagnostics.show(100, truncate=False)

(
    result.write.format("geoparquet")
    .option("geoparquet.crs", "")
    .option("geoparquet.covering.mode", "legacy")
    .mode("overwrite")
    .save(f"{output_root.rstrip('/')}/type=relation")
)
sedona.stop()
