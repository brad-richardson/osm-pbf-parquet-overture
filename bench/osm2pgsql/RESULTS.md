# Same-input Poland baseline (2026-08-13)

The Docker harness was measured on the same warm
`bench/data/poland-bbox.osm.pbf` used by the Rust, QuackOSM, and Osmium
comparisons. The input is 3,466,217,929 bytes with SHA-256
`2fa0d7976c8291e6907bc4bffa7c0e9eda21d3ee613e443b6e561d04c3969bae`.
Both containers shared CPU set `0-11`; osm2pgsql received
`--number-processes=12`. PostgreSQL initialization was outside timing, while
osm2pgsql's final postprocessing and `ANALYZE` were inside it. The forced
checkpoint and exact validation scans were timed outside the import.

The measured images are fixed by full digest:

- `iboates/osm2pgsql:2.3.1@sha256:25ad3e2c316f4c582f188c88d50bdae4b7d67671ade99c9a7539d2c2a2c0a670`
- `postgis/postgis:17-3.5@sha256:0a23a2b5e4fbd9b4c6980d20ee80dd6b63dec52669379c75a506db58a4116708`

The embedded versions are osm2pgsql 2.3.1, PostgreSQL 17.5, and PostGIS 3.5.2.
Durability remained enabled. The output tables deliberately had no spatial
indexes or clustering; the comparison measures geometry construction and a
durable database load, not preparation of a query-serving schema.

## One-shot result

| measurement | result |
|---|---:|
| import wall | 819.420s |
| forced checkpoint after import | 4.086s |
| combined importer + PostgreSQL CPU | 1,229.359s |
| average CPU cores | 1.50 |
| peak anonymous + shared memory | 4,117.9 MiB |
| peak Docker-style working set | 4,535.4 MiB |
| peak total cgroup memory, including charged page cache | 15,662.0 MiB |
| final and peak allocated work directory | 50.40 GiB |
| PostgreSQL database size | 43,331,464,339 bytes |
| live WAL directory before forced checkpoint | 10,737,418,240 bytes |
| WAL generated | 34,508,003,474 bytes |

The one-shot mode used osm2pgsql's in-memory middle and is not updateable.
Its 50.40 GiB work directory is retained product state rather than temporary
scratch: about 40.35 GiB is the database and almost all of the remaining
space is PostgreSQL's recycled 10 GiB WAL window.

## Coverage and geometry diagnostics

Both implementations publish exactly 385,547,031 source-object rows. The
osm2pgsql counts are:

| partition | rows | non-null geometry | null geometry | untagged rows |
|---|---:|---:|---:|---:|
| nodes | 340,508,438 | 340,508,438 | 0 | 324,974,605 |
| ways | 44,495,932 | 44,494,690 | 1,242 | 706,780 |
| relations | 542,661 | 348,266 | 194,395 | 14 |

| partition | geometry type | rows |
|---|---|---:|
| ways | LineString | 12,997,191 |
| ways | Polygon | 31,497,499 |
| ways | null | 1,242 |
| relations | Polygon | 323,451 |
| relations | MultiPolygon | 24,815 |
| relations | null | 194,395 |

The current Rust result has 659 null ways and 194,226 null relations, with
12,997,516 LineStrings, 31,497,757 way Polygons, 323,454 relation Polygons,
and 24,981 relation MultiPolygons. These small differences are diagnostics of
libosmium/PostGIS versus the Rust ring/overlay validity and repair semantics;
neither implementation is being treated as the other's correctness oracle.

## Product-level comparison

| product | rows | wall | CPU | peak memory | retained product | extra local work |
|---|---:|---:|---:|---:|---:|---:|
| Rust complete GeoParquet | 385,547,031 | **164.31s** | **434.27s** | 6.21 GiB max RSS | **17.991 GB** | **5.006 GB** |
| osm2pgsql one-shot | 385,547,031 | 819.42s | 1,229.36s | **4.43 GiB working set** | 43.331 GB database | 10.0 GiB retained WAL/system state |

On this configuration osm2pgsql took 4.99 times the wall time and 2.83 times
the CPU. Its logical database was 2.41 times the compressed Parquet output
despite storing a lighter row schema. Memory is not an exact apples-to-apples
metric: Rust reports process max RSS, while the container result is the
simultaneous database-plus-importer cgroup working set. The accompanying
anonymous and total-cgroup peaks keep that distinction visible.

The schemas and storage engines are intentionally different. Rust retains raw
metadata, refs, members, bbox, deterministic partitions, GeoParquet metadata,
and compressed columnar output. This Flex schema retains automatic OSM id,
JSONB tags, and geometry in a durable PostgreSQL heap. EPSG:4326 coordinates
numerically align with the Rust CRS84 values but do not carry the same axis-
order metadata contract. osm2pgsql relation assembly also has its own role,
nested-member, extract-completeness, and invalid-geometry behavior.

Full machine-readable output and the retained database are under
`/mnt/scratch/osm2pgsql-poland-oneshot-20260813` on the benchmark host.

## Updateable slim feasibility probe: stopped

The same input was started with `--slim`, a flat-node file, `--cache 0`, and
sequential middle-index creation. It was intentionally stopped after 3,841
seconds (64m01s) because the updateable path was already outside the useful
latency and storage envelope. This is an aborted feasibility probe, not a
completed benchmark: no final CPU counters, checkpoint, exact validation, or
database-size result is claimed.

osm2pgsql had completed its input stage before the stop:

| phase | wall | throughput |
|---|---:|---:|
| nodes, 340,508,438 | 603s | 565k/s |
| ways, 44,495,932 | 2,747s | 16k/s |
| relations, 542,661 | 339s | 2k/s |
| complete input stage | 3,689s | — |

It then spent about 152 seconds beginning the retained middle-table and output
id indexes before termination. Thus the 45m47s way phase—not serial index
construction—was the dominant cost. The globally distributed maximum OSM node
id made the flat-node file 112,557,623,224 bytes apparent and 112,557,654,016
bytes allocated (104.83 GiB). It is dense rather than a cheap sparse regional
index.

The 3,651 one-second samples reached 167.87 GiB allocated work, 5,189.8 MiB
anonymous plus shared memory, a 38,366.8 MiB combined Docker-style working set,
and 49,151.9 MiB total cgroup memory including charged page cache. Both
containers had zero swap and zero OOM events. The high working-set and total-
cgroup peaks were bounded file cache under explicit 36 GiB importer and 12 GiB
PostgreSQL limits, not unbounded anonymous growth.

The decision is to keep the reproducible slim mode for targeted update tests,
but not position its initial Poland build as a relevant competitor to either
the 164.31-second Rust rebuild or the 819.42-second one-shot PostGIS baseline.
The compact probe log and samples remain under
`/mnt/scratch/osm2pgsql-poland-slim-20260813/results`; the incomplete database
and flat-node file were removed after recording these measurements.
