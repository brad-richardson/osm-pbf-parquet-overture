# OSM geometry feasibility experiment

This branch proves that complete node, way, and depth-zero relation geometry
can be generated from a type-sorted OSM PBF on one bounded machine. It is an
archived feasibility result, not a proposed extension to the default
`osm-pbf-parquet` product. The main project remains a fast raw PBF-to-Parquet
transcoder.

The chronological lab notebook and every removed experiment remain available
in Git history. This document describes only the final implementation,
correctness contract, reproducible checks, and decision-grade measurements.

## Output contract

`osm-pbf-geometry` emits every raw source row, partitioned by element type,
with nullable geometry and bbox columns appended:

```text
type=node/*.parquet      raw columns + Point WKB
type=way/*.parquet       raw columns + LineString/Polygon WKB + bbox
type=relation/*.parquet  raw columns + Polygon/MultiPolygon WKB + bbox
```

There is one dataset contract and no feature filter or sidecar mode. Every
node and way receives geometry when its resolved coordinates permit it. Every
relation row remains present; only `type=boundary|multipolygon` relations are
topology candidates, and ordinary relations have null geometry. Direct member
way linework is private scratch and is never published.

Writers emit GeoParquet 1.1 metadata. CRS is omitted, invoking GeoParquet's
OGC:CRS84 default. Geometry is little-endian, two-dimensional WKB. Node points
reuse the existing `lon` and `lat` columns for bounds; ways and relations carry
a row-level bbox covering.

The input must advertise `Sort.Type_then_ID`. The implementation relies on the
node, way, relation phase boundary and rejects an input that merely happens to
be ordered without declaring it.

## Run

```bash
cargo build --release --bin osm-pbf-geometry

target/release/osm-pbf-geometry \
  --input planet.osm.pbf \
  --output /output/osm-with-geometry \
  --node-backend mmap-rank \
  --node-scratch-dir /local/nvme/osm-node-index \
  --relation-scratch-dir /local/nvme/osm-relation-store \
  --worker-threads 12 \
  --decode-concurrency 8
```

`mmap-rank` is the planet backend. It uses a sharded presence bitmap, rank
prefixes, and packed E7 coordinates. The sparse backend remains useful for
regional extracts. Both scratch options name existing parent directories; the
tool creates unique children and removes only those children after a successful
run unless a keep flag is supplied.

The default scratch limits are hard bounds rather than preallocations. For the
measured planet, the node index used 82.07 GiB and retained relation-way data
used 12.07 GiB. Input, output, and scratch should be placed on storage suited
to their access patterns.

## Geometry semantics

Coordinates are reduced to signed integer E7 using JTS fixed-precision tie
behavior. Missing way nodes are discarded as in the pinned Sedona inner join,
then adjacent duplicate coordinates are removed.

A way becomes a polygon only when it is closed, has more than three resolved
points, is not `area=no`, and matches the pinned Overture area-tag policy.
Otherwise at least two points produce a LineString; shorter results are null.
Polygon exteriors are forced counterclockwise with exact integer shoelace
arithmetic. LineString direction is preserved.

Relation topology follows the pinned Overture depth-zero contract:

- select exact `type=boundary|multipolygon` roots;
- use direct way members only;
- exclude exact lowercase `subarea` roles;
- keep the first occurrence of a repeated way ID;
- ignore node and nested-relation members;
- greedily stitch line ends, reversing a candidate when required;
- reject a relation when any open component cannot close;
- split cycles and fold rings in deterministic groups of 700.

Ring repair and polygon XOR use `i_overlay` 8.0.0 on the integer E7 grid.
Output boundaries are rechecked for counterclockwise exteriors and clockwise
holes before WKB serialization. This backend is deterministic but is not
JTS/Sedona byte-exact: validity repair, noding, and component ordering may
differ while representing equivalent E7 geometry.

## Bounded architecture

The PBF has no footer index. A bounded tail prescan discovers selected
relation roots and their direct member-way IDs. The forward pass then:

1. writes node rows while constructing the coordinate index;
2. freezes that index at the way boundary;
3. resolves and encodes way geometry in parallel;
4. stores coordinates only for required relation-member ways;
5. streams every relation through a 1,024-row sliding reorder window.

The prescan retains dependency IDs, not complete relation roots. Relation
workers consume owned coordinate vectors from the frozen store without a
second hash map, sort, deduplication, or line copy. Output order is independent
of worker count.

Rayon is the sole geometry CPU executor. `--worker-threads=N` includes the
ordered coordinator and bounds decode, Parquet encode/compression, way
resolution, and relation topology to N workers total. A single-thread Tokio
runtime handles asynchronous object-store orchestration. Its two bounded
blocking helpers are I/O waiters for filesystem/DNS internals, not another CPU
pool.

Ordinary ways scan their resolved-reference slice twice and allocate only the
final WKB. Relation-member ways alone retain a coordinate vector. The writer
specializes Arrow builders per Hive partition and schedules Parquet fields by
measured preceding-batch cost while keeping node encoding at four lanes.

## Correctness checks

The reviewable fixture is `bench/fixtures/geometry.osm`. With Osmium installed:

```bash
work=/tmp/osm-geometry-fixture
mkdir -p "$work/scratch"

osmium sort bench/fixtures/geometry.osm \
  -o "$work/geometry.osm.pbf"

target/release/osm-pbf-geometry \
  --input "$work/geometry.osm.pbf" \
  --output "$work/rust" \
  --relation-scratch-dir "$work/scratch"

bench/geometry/check_fixture.py "$work/rust"
```

`bench/fixtures/relation_geometry.osm` isolates closed, reversed, stitched,
duplicate-member, `subarea`, missing-way, dangling-line, and multipolygon
outcomes. `sedona_relation_oracle.py` implements the pinned Overture reference;
`validate_relations.py` checks row coverage, null state, top-level type,
validity, winding, and equivalence at E7 precision.

```bash
python bench/geometry/sedona_relation_oracle.py \
  "$work/relation_geometry.osm.pbf" \
  "$work/sedona-relations"

UV_OFFLINE=1 bench/geometry/validate_relations.py \
  --candidate "$work/rust" \
  --reference "$work/sedona-relations" \
  --geometry-tolerance 1e-7 \
  --json "$work/relation-validation.json"
```

Rust tests cover E7 rounding, WKB, bounds, polygon selection and winding,
node-index limits and cleanup, relation-store integrity, ring assembly,
overlay behavior, Arrow/Parquet parity, file rotation, sliding-scheduler error
draining, and byte determinism across worker/decode widths.

## Decision-grade measurements

All headline runs used the 2026-08-03 OSM planet or extracts derived from it,
zstd level 3, 64 MiB Arrow batches, and 500 MiB file targets. The benchmark
host was a 20-core Intel Core Ultra 7 265K with 62 GiB RAM. Poland measurements
used a strict 12-worker CPU budget and warm local input.

### Poland

Input identity:

- 3,466,217,929-byte type-sorted PBF;
- SHA-256 `2fa0d7976c8291e6907bc4bffa7c0e9eda21d3ee613e443b6e561d04c3969bae`;
- 340,508,438 nodes, 44,495,932 ways, and 542,661 relations.

The clean current configuration completed in 164.31 seconds external wall,
434.27 CPU-seconds, and 6.21 GiB max RSS. It emitted 385,547,031 rows into 35
files totaling 17,990,628,111 bytes and used 5.006 GB of transient local
scratch beyond output.

The measured decode/Parquet matrix selected decode width eight and four node
Parquet lanes. Width six had no repeatable wall improvement and created more
jobs and CPU work. Zstd level one reduced CPU by 9.4% but enlarged output by
6.5% and regressed end-to-end wall time, so level three remained preferable on
this storage shape.

### Full planet closure

Revision `6f2cf5e` completed the first full topology run in 9,233.15 seconds
(2:33:53) with 18,603.58 CPU-seconds, 32,564,888 KiB process max RSS, a 37.23
GiB cgroup peak, and no swap:

| phase | wall | input/emitted rows |
|---|---:|---:|
| dependency prescan | 0:23 | 9,023,168 selected roots |
| nodes | 23:51 | 10,779,418,287 |
| ways | 59:55 | 1,208,776,747 |
| relations | 1:09:44 | 14,609,866 |

All source rows were emitted. Of 9,023,168 selected relation roots, 9,015,650
produced geometry. The 7,518 null selected roots reconciled exactly to 3,384
unclosed-linework, 4,103 no-closed-ring, and 31 overlay-empty outcomes. No
selected relation was missing member-way geometry.

The final dataset was 511.44 GiB (549.15 GB) across 1,023 GeoParquet files.
The validated output contained 9,015,650 non-null and 5,594,216 null relation
geometries. Later Poland work improved scheduling and allocation but was not
rerun on the full planet, so this planet result is a feasibility closure rather
than a latest-code performance claim.

### Same-input product comparisons

These runs illuminate architecture; they are not output-parity claims:

| tool/product | rows | wall | CPU | peak memory | retained output/work |
|---|---:|---:|---:|---:|---:|
| Rust complete raw + geometry | 385,547,031 | **164.31s** | 434.27s | **6.21 GiB** | 17.991 GB + 5.006 GB scratch |
| QuackOSM 0.18.1 tagged features | 58,957,092 | 407.51s | 3,270.56s | 17.83 GiB | 7.235 GB + 56.032 GB scratch |
| Osmium 1.16 `--keep-untagged` stream | 417,027,685 | 258.74s | **343.14s** | 8.38 GiB | no retained output |
| osm2pgsql/PostGIS non-slim | 385,547,031 | 819.42s | 1,229.36s | 4.43 GiB combined working set | 43.331 GB DB / 50.40 GiB tree |

QuackOSM publishes tagged features rather than every raw row and omits raw
metadata/refs/members. Osmium streamed text into `wc`, could duplicate eligible
ways as line and polygon, omitted ordinary relations, and paid no durable
output cost. The PostGIS Flex schema stored only ID, JSONB tags, and geometry;
it paid durable heap/WAL ingestion but had no spatial indexes or clustering.
See `bench/osm2pgsql/RESULTS.md` for exact container settings and geometry
diagnostics.

## Conclusions and limits

The experiment answered its technical question: a deterministic, bounded,
single-host full-planet geometry build is feasible without Spark, DuckDB,
PostGIS, Python, or GEOS in the runtime path.

It did not establish that geometry belongs in the core transcoder. Compared
with raw transcoding, this path introduces an opinionated derived-data
contract, much larger output, type-order and local-scratch requirements, a
geometry compatibility obligation, and no incremental-update model. Its most
plausible uses are full reset/backfill, disaster recovery, or a separately
owned complete-OSM GeoParquet product.

Direct S3 output was not canaried at planet scale. The current object-store
implementation and telemetry support it, but deployment behavior—multipart
upload concurrency, retries, backpressure, and total cloud cost—remains an
explicit productionization gate rather than an unresolved local performance
experiment.

No further micro-optimization is recommended without a named adopter and a
specific job this implementation would replace. If adopted, the geometry tool
should become a sibling package or project with its own lifecycle, not another
runtime mode of the raw transcoder.
