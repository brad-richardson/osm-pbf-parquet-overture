"""Sedona single-node OSM PBF -> Parquet or geometry sidecar job.

Usage: sedona_job.py <input.osm.pbf> <outdir> <workers> [raw|geometry]
<outdir> may be a local path or an s3a:// URL. An s3a:// output adds the
hadoop-aws package and points fs.s3a at the bench MinIO endpoint
(defaults below, env-overridable); local output is unchanged.
Env: SPARK_DRIVER_MEMORY (default 24g), SEDONA_PACKAGE (maven coordinate),
SEDONA_JAR (optional local shaded jar; avoids Ivy/Maven resolution),
SEDONA_MAX_PARTITION_BYTES (default 128MB), HADOOP_AWS_PACKAGE,
BENCH_S3_ENDPOINT, BENCH_S3_ACCESS_KEY, BENCH_S3_SECRET_KEY, BENCH_S3_REGION,
BENCH_PHASES_JSON (optional geometry phase telemetry path).
"""
import json
import os
from pathlib import Path
import sys
import time

from sedona.spark import SedonaContext
from pyspark import StorageLevel

inp, outdir, workers = sys.argv[1], sys.argv[2], int(sys.argv[3])
mode = sys.argv[4] if len(sys.argv) > 4 else "raw"
if mode not in {"raw", "geometry"}:
    raise SystemExit(f"unknown mode {mode!r}; expected raw or geometry")
driver_mem = os.environ.get("SPARK_DRIVER_MEMORY", "24g")
package = os.environ.get(
    "SEDONA_PACKAGE", "org.apache.sedona:sedona-spark-shaded-4.0_2.13:1.9.0"
)
sedona_jar = os.environ.get("SEDONA_JAR")
if sedona_jar and not Path(sedona_jar).is_file():
    raise SystemExit(f"SEDONA_JAR does not exist: {sedona_jar}")
packages = [] if sedona_jar else [package]
s3a_confs = {}
if outdir.startswith("s3a://"):
    # pyspark 4.0.1 bundles Hadoop 3.4.x client jars; hadoop-aws must match.
    packages.append(
        os.environ.get("HADOOP_AWS_PACKAGE", "org.apache.hadoop:hadoop-aws:3.4.1")
    )
    s3a_confs = {
        "spark.hadoop.fs.s3a.endpoint": os.environ.get(
            "BENCH_S3_ENDPOINT", "http://127.0.0.1:9102"
        ),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.access.key": os.environ.get(
            "BENCH_S3_ACCESS_KEY", "bench"
        ),
        "spark.hadoop.fs.s3a.secret.key": os.environ.get(
            "BENCH_S3_SECRET_KEY", "benchsecret123"
        ),
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        # AWS SDK v2 (Hadoop 3.4.x) wants an explicit region with a
        # custom endpoint.
        "spark.hadoop.fs.s3a.endpoint.region": os.environ.get(
            "BENCH_S3_REGION", "us-east-1"
        ),
    }

builder = (
    SedonaContext.builder()
    .master(f"local[{workers}]")
    .config("spark.driver.memory", driver_mem)
    # Read+write is one stage, so this sets split count, task parallelism and
    # output file count together. Default matches Spark's own 128MB.
    .config(
        "spark.sql.files.maxPartitionBytes",
        os.environ.get("SEDONA_MAX_PARTITION_BYTES", "134217728"),
    )
    .config("spark.sql.parquet.compression.codec", "zstd")
    .config("spark.io.compression.zstd.level", "3")
    .config("parquet.compression.codec.zstd.level", "3")
    .config("spark.local.dir", os.environ.get("SPARK_LOCAL_DIRS", "/tmp"))
)
if sedona_jar:
    builder = builder.config("spark.jars", str(Path(sedona_jar).resolve()))
if packages:
    builder = builder.config("spark.jars.packages", ",".join(packages))
for key, value in s3a_confs.items():
    builder = builder.config(key, value)
config = builder.getOrCreate()
sedona = SedonaContext.create(config)

df = sedona.read.format("osmpbf").load(inp)
if mode == "raw":
    df.write.partitionBy("kind").parquet(outdir, mode="overwrite")
    raise SystemExit(0)

# This is a runnable reference translation of the node/way stages in
# tf-data-platform's omf.utilities.osm_geometry. Keep its rule set literal:
# the purpose of this job is to catch semantic drift in faster candidates.
df.createOrReplaceTempView("osm_input")

phases = []
total_started = time.monotonic()
phase_started = time.monotonic()
nodes = sedona.sql("""
    SELECT
        id,
        ST_ReducePrecision(
            ST_Point(location.longitude, location.latitude),
            7
        ) AS geom
    FROM osm_input
    WHERE kind = 'node'
""").persist(StorageLevel.MEMORY_AND_DISK)
node_count = nodes.count()
nodes.createOrReplaceTempView("geometry_nodes")
phases.append(
    {
        "name": "node_stage",
        "measurement": "exclusive",
        "wall_s": time.monotonic() - phase_started,
        "counters": {"nodes": node_count},
    }
)

phase_started = time.monotonic()
(
    nodes.selectExpr("id", "geom AS geometry")
    .write.format("geoparquet")
    # Omit CRS so GeoParquet's defined OGC:CRS84 default applies. Sedona's
    # SRID-0 default is an explicit `crs: null`, meaning unknown instead.
    .option("geoparquet.crs", "")
    # Sedona 1.9 otherwise adds a physical geometry_bbox covering column.
    # Keep the benchmark projection exactly (id, geometry); covering belongs
    # in a separate production-layout comparison.
    .option("geoparquet.covering.mode", "legacy")
    .mode("overwrite")
    .save(f"{outdir.rstrip('/')}/type=node")
)
phases.append(
    {
        "name": "node_geometry_write",
        "measurement": "exclusive",
        "wall_s": time.monotonic() - phase_started,
        "counters": {"rows": node_count},
    }
)

sedona.sql("""
    SELECT id, tags, refs
    FROM osm_input
    WHERE kind = 'way'
""").createOrReplaceTempView("geometry_ways")

sedona.sql("""
    SELECT
        ways.id,
        ways.tags,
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

way_geometries = sedona.sql("""
    SELECT
        id,
        IF(
            geom IS NOT NULL
            AND ST_NumPoints(geom) > 3
            AND ST_IsClosed(geom)
            AND (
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
                OR aggregate(
                    transform(map_keys(tags), key -> position('area:', key) = 1),
                    FALSE,
                    (accumulator, value) -> accumulator OR value
                )
            )
            AND (tags['area'] IS NULL OR tags['area'] <> 'no'),
            ST_ForcePolygonCCW(ST_MakePolygon(geom)),
            geom
        ) AS geometry
    FROM geometry_way_lines
""")

phase_started = time.monotonic()
(
    way_geometries.write.format("geoparquet")
    .option("geoparquet.crs", "")
    .option("geoparquet.covering.mode", "legacy")
    .mode("overwrite")
    .save(f"{outdir.rstrip('/')}/type=way")
)
phases.append(
    {
        "name": "way_scan_join_geometry_write",
        "measurement": "fused",
        "wall_s": time.monotonic() - phase_started,
        # Counting here would recompute the full uncached way join. The outer
        # benchmark and correctness validator get the row count from output.
        "counters": {},
    }
)
nodes.unpersist()

result = {
    "tool": "overture-sedona-geometry-reference",
    "geometry_rules": "overture-tf-data-platform-ddb5b13b-node-way-v1",
    "input_passes": 2,
    "phases": phases,
    "total_wall_s": time.monotonic() - total_started,
}
print(json.dumps(result, indent=2))
if phases_path := os.environ.get("BENCH_PHASES_JSON"):
    path = Path(phases_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2) + "\n")
