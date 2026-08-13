# Node, way, and relation geometry experiment

This directory is the correctness and performance laboratory behind the
purpose-built Rust geometry path. The current `osm-pbf-geometry` production
surface deliberately has one output contract: existing raw OSM columns with
nullable geometry and bbox appended, partitioned by raw element type:

```text
type=node/*.parquet      raw columns + Point WKB
type=way/*.parquet       raw columns + LineString/Polygon WKB nullable + bbox
type=relation/*.parquet  raw columns + Polygon/MultiPolygon WKB nullable + bbox
```

Node, way, and relation output contains every raw row; there is no
feature-selection profile. Selected `type=boundary|multipolygon` roots receive
Polygon/MultiPolygon geometry while every other relation row remains present
with null geometry. Direct
relation-member way coordinates are private local scratch and are never
published as `type=relation_way`.

Every writer emits real GeoParquet metadata and omits `crs`, invoking
GeoParquet's OGC:CRS84 default. The Sedona
reference sets this writer option explicitly; its SRID-0 default would emit
`crs: null`, which means unknown rather than longitude/latitude CRS84.

The binary reads a `Sort.Type_then_ID` PBF once, stores node coordinates in the
selected sparse or mmap-rank backend, writes node Points, freezes the index at
the first way, resolves and encodes ways in parallel without globally exploding
refs, then streams the relation suffix in fixed-size ordered chunks. A
dependency-only tail prescan identifies the way linework to retain; selected
roots are reconstructed from the forward stream
instead of being retained by the prescan. DuckDB, Spark, GEOS, and Python are
not in its production path.

```bash
cargo build --release --bin osm-pbf-geometry
target/release/osm-pbf-geometry \
  --input extract.osm.pbf \
  --output osm-with-geometry \
  --node-memory-mb 4096 \
  --relation-scratch-dir /local/nvme/osm-relation-scratch
```

### Bounded relation topology

Selected relations have `type=boundary|multipolygon`. Only their direct way
members are dependencies; exact lowercase `subarea` is excluded, repeated way
refs retain their first member position, and node/relation members are ignored
with counters. Nested-relation expansion depth is exactly zero, matching the
current Overture/Sedona path.

The PBF has no footer index. Relation mode starts up to 1 GiB from EOF,
resynchronizes to two validated PBF blob frames, and widens backward until it
observes data preceding the relation section. Small regional extracts are
prescanned in full; on a type-sorted planet this is intended to touch only the
relation tail plus a small part of the way section. The forward pass still
retains every node coordinate because every way is part of the public output.

Provide an explicit local scratch parent:

```bash
target/release/osm-pbf-geometry \
  --input relation-complete-extract.osm.pbf \
  --output osm-with-relations \
  --relation-scratch-dir /local/nvme/osm-relation-scratch \
  --relation-scratch-limit-gb 128
```

The forward way pass writes required E7 LineStrings into a bounded local mmap
store, then selected roots are stitched and folded with `i_overlay` 8.0.0 on
an integer E7 grid. The fold order and two-level groups of 700 are
deterministic. Before telemetry and WKB serialization, the backend uses an
exact `i128` E7 shoelace sum to enforce counterclockwise exteriors and clockwise
holes; this output-boundary check does not rely solely on `i_overlay`'s stated
contour-direction contract. This is deliberately labeled **not JTS/Sedona exact**:
`i_overlay` repair and integer noding can differ from Sedona/JTS MakeValid,
precision reduction, buffering, and symmetric difference. Keep
`--keep-relation-store` only when the frozen scratch artifact is itself under
investigation; otherwise its unique child is removed after telemetry.

The prescan retains only the sorted, deduplicated dependency way IDs and its
counters. The forward relation suffix reconstructs at most 1,024 owned raw roots
at a time, computes selected topology with an indexed ordered collect, and
writes selected and ordinary rows in original ID order. Peak root/WKB memory is
therefore bounded by one decoded PBF block plus one 1,024-row chunk rather than
the total relation count. The integration fixture crosses 19 such boundaries,
mixes 10,000 selected with 10,000 ordinary rows, forces Parquet file rotation,
and requires byte-identical output at one and eight topology workers.

Compare the inline relation partition with the Sedona GeoParquet reference
using the relation-specific topology validator. The candidate may contain the
wide inline schema; the reference remains the strict `id + geometry` oracle:

```bash
bench/geometry/validate_relations.py \
  --candidate /tmp/maine-rust \
  --reference /tmp/maine-sedona \
  --reference-superset \
  --memory-limit 8GB \
  --temp-directory /tmp/relation-validator-spill \
  --json /tmp/maine-relation-comparison.json
```

The default requires identical ID coverage. `--reference-superset` remains
available for historical filtered candidates: every candidate ID must still
exist in the reference, while reference-only IDs are reported as a diagnostic.
Both modes require the reference's strict `id + nullable WKB` physical schema,
the candidate's int64 `id` plus binary-WKB `geometry` projection, valid
GeoParquet metadata, unique IDs, candidate coverage, null/malformed/empty/Z/M
state, exact top-level Polygon versus MultiPolygon type, validity, CCW
exteriors, clockwise nondegenerate interiors, and `ST_Equals`.
Component/ring/point counts, planar CRS84 area deltas, normalized WKB, and
reserialized WKB remain diagnostics because equivalent relation builders can
order rings and components differently.

Like the node/way validator, it defaults to five million rows per side and an
8 GB DuckDB memory limit. Larger runs require both `--allow-large` and an
explicit spill directory. Its pinned script environment is DuckDB 1.5.5,
NumPy 2.4.2, and PyArrow 25.0.0 on Python 3.11 or newer.
Structure, E7 winding, and area diagnostics scan one raw WKB value at a time
through a bounded Arrow UDF. They do not `ST_Dump` vertices into SQL rows;
doing so duplicates a 421,000-position Maine ring across its exploded rows and
exceeded an 8 GB DuckDB limit. Non-finite ordinates and raw-stat parse failures
become row-level hard failures rather than aborting an Arrow vector.

The former Base filter, sidecar layout, dependency-only report, and node-index
report remain represented by the benchmark code and historical results below,
but they are no longer runtime branches of `osm-pbf-geometry`.

The input must advertise `Sort.Type_then_ID`, not merely happen to be ordered.
This makes the one-pass dependency assumption testable. `osmium sort` adds the
feature when preparing a regional input. The node-memory option is a hard
index-heap ceiling including rehash peaks, while allocation grows only with
observed nodes. `--expected-nodes` avoids growth when a trusted exact census
is already available and makes that census the run's hard node limit.

`geometry.rs` remains the dependency-free E7/WKB kernel. Nodes use a stack
`[u8; 21]` WKB value. Ordinary ways scan the resolved-ref slice twice and
allocate only their final WKB; only relation-member ways retain a coordinate
vector for scratch. The regional packed hash index is deliberately not
presented as the planet backend.

The remainder of this document is a chronological experiment log. Commands
containing removed options such as `--profile` or `--output-layout` describe the
historical build that produced their measurements; they are intentionally not
the current CLI reference.

## Pinned semantics

The reference is the node/way portion of Overture's Sedona implementation in
`omf.utilities.osm_geometry`, translated without broadening its area rules:

The local reference checkout used for this experiment was
`OvertureMaps/tf-data-platform` commit `ddb5b13b`; executable comparisons used
Sedona 1.9.0 / Spark 4.0.1, DuckDB 1.5.5, Osmium 1.16.0, and QuackOSM
0.17.1/0.18.1.
That checkout's `save_geo_parquet_osm` writes WKB with Spark's ordinary
Parquet writer but does not attach a GeoParquet `geo` footer. This experiment
uses its geometry semantics, then exercises DuckDB's and Sedona's actual
GeoParquet writers for the sidecar contract.

| Element | Geometry |
| --- | --- |
| node | `Point(jts_e7(lon), jts_e7(lat))` |
| way with fewer than two resolved, adjacent-coordinate-deduplicated points | null |
| qualifying closed way with more than three points | `Polygon`, exterior forced CCW |
| every other way | `LineString`, original direction retained |

Way refs are resolved by an inner join. A missing node is discarded; a way
can therefore become a shorter LineString or null. Adjacent duplicate
**coordinates** are removed after that join, including distinct node IDs at
the same coordinate.

`jts_e7` means Sedona/JTS fixed-precision rounding to seven decimal places.
Its exact negative half-ties round toward positive infinity
(`-0.00000005 -> 0`), unlike DuckDB's and Rust's default round functions. The
DuckDB query and Rust kernel implement the JTS behavior explicitly so an
unusual fine-granularity PBF does not create a silent coordinate mismatch.

The polygon key set is:

```text
aeroway amenity building building:part golf harbour historic landuse
man_made military natural office place power public_transport shop sport
tourism water waterway wetland area area:*
```

`boundary` qualifies except for `boundary=place`; `leisure` qualifies except
for `leisure=track`; `area=no` overrides every qualifying key. Closure by
itself does not imply Polygon.

This is the initial construction stage. Overture later applies `ST_MakeValid`
to invalid way polygons, which can widen the type to MultiPolygon or
GeometryCollection. That repair, relations, and complex multipolygons are
intentionally deferred. The fixture includes a self-crossing way so the
boundary is visible rather than accidental.

For invalid or degenerate initial rings, only the Polygon type is part of this
experiment's compatibility contract. Sedona/JTS chooses winding with its
highest-cap orientation algorithm; the DuckDB and Rust kernels use exact E7
signed area. They agree on valid rings but can reverse different invalid
rings, so invalid-ring raw WKB/order remains diagnostic until MakeValid is in
scope.

## Run the fixture locally

The fixture is XML so expected cases remain reviewable. Build its PBF with
Osmium, then run the two implementations:

```bash
work=$(mktemp -d)
osmium sort bench/fixtures/geometry.osm -o "$work/geometry.osm.pbf"

target/release/osm-pbf-geometry \
  --input "$work/geometry.osm.pbf" \
  --output "$work/rust" \
  --node-memory-mb 64 \
  --relation-scratch-dir "$work"

bench/tools/duckdb-geometry.sh \
  "$work/geometry.osm.pbf" "$work/duckdb" 4

UV_OFFLINE=1 bench/tools/sedona-geometry.sh \
  "$work/geometry.osm.pbf" "$work/sedona" 4

bench/geometry/check_fixture.py "$work/duckdb"
bench/geometry/check_fixture.py "$work/sedona"
bench/geometry/check_fixture.py "$work/rust"

bench/validate_geometry.py \
  --candidate "$work/rust" \
  --reference "$work/sedona"
```

### Relation topology fixture and Sedona oracle

`bench/fixtures/relation_geometry.osm` isolates eight relation outcomes:
one closed outer, the same outer stitched from open ways, a hole, disjoint
shells, a dangling member, a missing member beside a complete shell, a
missing-only relation, and a self-crossing bowtie. Every row is a boundary or
multipolygon, so the current complete production path selects all eight.

The expected Overture/JTS result is exact at this fixture's integer-degree
coordinates:

| ID | case | geometry | area | components |
| ---: | --- | --- | ---: | ---: |
| 3000 | closed outer | Polygon | 16 | 1 |
| 3001 | stitched outer | Polygon | 16 | 1 |
| 3002 | hole | Polygon with one interior ring | 15 | 1 |
| 3003 | disjoint shells | MultiPolygon | 32 | 2 |
| 3004 | dangling member | null | | |
| 3005 | missing member beside complete shell | Polygon | 16 | 1 |
| 3006 | missing member only | null | | |
| 3007 | bowtie repaired into two triangles | MultiPolygon | 8 | 2 |

The dangling case is intentionally strict: Overture's `_merge_lines` returns
no rings when any joined open component cannot close, even when other members
already form a complete ring. A missing member behaves differently because
the way join removes it before `_merge_lines`; it is ignored if another shell
survives, while a missing-only relation remains null. Member roles affect only
exact `subarea` exclusion. Outer/inner containment is produced by symmetric
difference, not by role-directed shell/hole construction.

Create the type-sorted fixture PBF and run the Rust relation path:

```bash
relation_work=$(mktemp -d)
osmium cat \
  --output-header=sorting=Type_then_ID \
  -o "$relation_work/relation_geometry.osm.pbf" \
  bench/fixtures/relation_geometry.osm

target/release/osm-pbf-geometry \
  --input "$relation_work/relation_geometry.osm.pbf" \
  --output "$relation_work/rust" \
  --node-memory-mb 64 \
  --relation-scratch-dir "$relation_work"
```

`bench/geometry/sedona_relation_oracle.py` is a narrow executable translation
of relation construction in tf-data-platform commit `ddb5b13b`; it writes all
`type=boundary|multipolygon` rows, including nulls. The source checkout pins
Sedona 1.6.1 / Spark 3.5 / JTS 1.19.0. The benchmark's newer direct-PBF lane is
Sedona 1.9.0 / Spark 4.0.1 / JTS 1.20.0. Keep the code commit and engine profile
separate when recording a result.

Sedona 1.9 includes the `osmpbf` source, so it can run directly. Point
`SEDONA_JAR` at the matching local shaded jar to keep Spark from consulting
Ivy/Maven:

```bash
JAVA_HOME=/path/to/jdk17 \
SEDONA_JAR=/path/to/sedona-spark-shaded-4.0_2.13-1.9.0.jar \
UV_OFFLINE=1 \
ORACLE_WORKERS=4 \
uv run --quiet \
  --with 'apache-sedona[spark]==1.9.0' \
  --with 'pyspark==4.0.1' \
  --with 'pandas==3.0.5' \
  python bench/geometry/sedona_relation_oracle.py \
    "$relation_work/relation_geometry.osm.pbf" \
    "$relation_work/sedona-1.9"

UV_OFFLINE=1 bench/geometry/validate_relations.py \
  --candidate "$relation_work/rust" \
  --reference "$relation_work/sedona-1.9"
```

Sedona 1.6.1 has no `osmpbf` source. Decode once to the raw aligned-array
schema with the 1.9 reader, then run all node/way/relation geometry and JTS
topology under the pinned 1.6.1 engine:

```bash
JAVA_HOME=/path/to/jdk17 \
SEDONA_JAR=/path/to/sedona-spark-shaded-4.0_2.13-1.9.0.jar \
UV_OFFLINE=1 \
bench/tools/sedona.sh \
  "$relation_work/relation_geometry.osm.pbf" \
  "$relation_work/raw" 4

JAVA_HOME=/path/to/jdk17 \
SEDONA_JAR=/path/to/sedona-spark-shaded-3.5_2.12-1.6.1.jar \
ORACLE_INPUT_FORMAT=parquet \
ORACLE_WORKERS=4 \
SPARK_DRIVER_MEMORY=2g \
/path/to/python-with-sedona-1.6.1-and-pyspark-3.5 \
  bench/geometry/sedona_relation_oracle.py \
  "$relation_work/raw" \
  "$relation_work/sedona-1.6"
```

The eight cases produce the same nulls, exact top-level types, component
counts, areas, topology, and displayed WKT under both engine profiles. That
does not prove JTS 1.19 and 1.20 are interchangeable for arbitrary invalid
planet relations; it makes the fixture oracle stable while preserving engine
provenance. The Rust-versus-Sedona fixture validator reports `MATCH`: all
null, type, validity, winding, component/ring/point-count, normalized-geometry,
and topology checks agree. Five raw-WKB differences are diagnostic-only ring
start/component-order differences.

`UV_OFFLINE=1` is recommended after the pinned Python dependencies have been
cached. For an enforceably local Sedona run, also set `SEDONA_JAR` to the
cached shaded jar; uv's offline flag does not disable Spark's separate Ivy
resolver. The DuckDB spatial extension must also already be installed: the
generator uses `LOAD spatial`, never `INSTALL spatial`, so a timed/local-only
run cannot silently fetch it.

The fixture currently produces seven Points and eleven ways: seven
LineStrings, three Polygons, and one null. DuckDB 1.5.5 and Sedona 1.9.0 match
on row coverage, nulls, exact types, point counts, ordered coordinates,
validity, normalized geometry, and reserialized WKB.

### Local extract smoke result

One warm-cache, eight-worker run against the local, gitignored 933,096-byte
`test/test.osm.pbf` (SHA-256
`a74253c9149f426b63e5763680af16bb14d346b8b98681dd1ce470ccb88032d2`)
produced the following. This is a smoke result, not a rankable benchmark: it
has one repetition, does not control host caches, and Spark startup dominates
an input this small.

| | DuckDB 1.5.5 | Sedona 1.9.0 |
| --- | ---: | ---: |
| process wall time | 0.28 s | 8.36 s |
| tool-reported geometry phases | 0.202 s | 3.480 s |
| node Points | 136,976 | 136,976 |
| way LineStrings | 2,439 | 2,439 |
| way Polygons | 13,122 | 13,122 |
| Parquet bytes | 3,943,453 | 3,940,023 |
| Parquet files | 10 | 2 |

The full validator reported zero coverage, null, type, point-count, validity,
ordered-coordinate, normalized-WKB, topology, or reserialized-WKB mismatches.
Resident-memory numbers are deliberately omitted: the simple process sampler
did not include Sedona's child JVM, so presenting them together would be
misleading.

### Maine regional result

The purpose-built Rust path was then run against a full-resolution Maine
extract from the local 2026-08-03 planet. The boundary is the 2025 Census
TIGER/Line state polygon (`STATEFP=23`), transformed from EPSG:4269 to
EPSG:4326; the unsimplified exterior has 18,934 positions. `osmium extract
--strategy complete_ways --option relations=false` produced a
`Sort.Type_then_ID` PBF with this reproducible identity:

```text
boundary archive:
https://www2.census.gov/geo/tiger/TIGER2025/STATE/tl_2025_us_state.zip
sha256 59a220888a8d9be8117c4fcd38f542bd02d81abf0d198c78113595ad540dd957
source planet: 94,197,298,196 bytes; replication 2026-08-03T00:00:02Z
```

```text
95,044,615 bytes
sha256 406b7cca632e96d393e3c19728757966944c81063701aa12fc43026368f4ad75
12,401,341 nodes; 731,770 ways; 0 relations; 0 missing way refs
```

This is an exploratory single warm-cache run, not a multi-repetition ranking.
The host was an Intel Core Ultra 7 265K, Linux 7.0, and local ext4 on NVMe;
all outputs used zstd level 3. DuckDB and Sedona received eight workers. The
current Rust loop intentionally preserves block order and is still serial, so
its eight-worker CLI setting only sizes the Tokio runtime and it used one CPU
core.

| implementation | rows | wall | CPU (user+sys) | max RSS | output |
| --- | ---: | ---: | ---: | ---: | ---: |
| purpose-built Rust | 13,133,111 | **7.10 s** | **7.19 s** | **714 MiB** | 326.09 MB |
| DuckDB 1.5.5, two PBF scans | 13,133,111 | 6.29 s | 35.42 s | 7,724 MiB | 350.91 MB |
| Sedona 1.9.0 / Spark 4.0.1 | 13,133,111 | 22.04 s | not captured | not captured | 350.38 MB |

Sedona's process figure includes JVM startup; its internal geometry stages
reported 16.96 seconds. `/usr/bin/time` did not retain the killed child JVM's
resource usage, so fake launcher-only CPU/RSS numbers are intentionally not in
the table. Rust was 13% slower in wall time than eight-thread DuckDB, while
using 4.9x less CPU and 10.8x less peak RSS. That makes ordered parallel decode
and way construction the obvious next performance experiment; it is not
evidence that the serial prototype is already fully optimized.

Rust's phase counters were 4.30 seconds for node index + Point output and 2.77
seconds for way lookup + output. The node table held 12.40 million globally
sparse IDs in a 256 MiB allocation and resolved 13,301,172 way refs. Maine's
maximum node ID is 14,069,260,467, so a dense regional array would still be
112.55 GB despite only 0.088% occupancy.

The full type-aware Rust-versus-Sedona comparison reported `MATCH`: zero row
coverage, null, exact-type, point-count, coordinate-order, validity, winding,
normalized-WKB, topology, or reserialized-WKB mismatches. It is also a useful
warning about validation design: the exhaustive 13.13-million-row comparison
took 59.48 seconds, peaked at 9.2 GiB RSS, and wrote roughly 29.5 GB while
exploding vertices. A deterministic sampled/global-fingerprint mode is still
needed before planet validation.

### Inline layout experiment

The next experiment removed the permanent sidecar from the main write path.
`--output-layout inline-id` appends nullable WKB `geometry` while each raw OSM
row is already in memory. Nodes retain their existing `lon` and `lat` columns
for physical pruning and avoid redundant bbox doubles. They are not declared
as an exact GeoParquet covering: E7 reduction differed from the decoded Maine
coordinate by one floating-point ULP on 7,166,852 rows. Ways and relations
additionally carry a physical `bbox` struct, whose paths are declared in each
GeoParquet 1.1 footer.
The public rows therefore need no later join or wide-table rewrite.
Experimental relations retain their complete raw member list; intermediate
relation-member LineStrings remain only in local scratch and are not published
as `type=relation_way`.

> **Removed 2026-08-12.** The `inline-spatial` layout described in this section
> is no longer part of the tool. Its measurements are kept here because they are
> what justified the decision: read-optimized output is out of scope for a
> write-path geometry builder. Everything below about `--output-layout
> inline-spatial`, `--spatial-*` flags, and `evaluate_inline_layouts.py`
> documents a removed code path and is retained only as a lab record.

`--output-layout inline-spatial` was a deliberately bounded alternative. It
normalizes a 64-bit Hilbert key to the input header bbox, routes rows into a
small number of contiguous key ranges, and sorts only the rows held in a
fixed-size buffer. Missing geometry, centers outside the header bbox, and
oversized extents use an explicit overflow lane. This is coarse lane routing
plus chunk-local sorting, not an unbounded global sort. These options reproduce
the Maine comparison:

```bash
target/release/osm-pbf-geometry \
  --input /tmp/osm-geometry-maine-benchmark/maine-complete-ways.osm.pbf \
  --output /tmp/osm-geometry-maine-inline/inline-id-point-compact-v3 \
  --output-layout inline-id \
  --profile complete --worker-threads 8 \
  --expected-nodes 12401341 --max-row-group-count 100000

target/release/osm-pbf-geometry \
  --input /tmp/osm-geometry-maine-benchmark/maine-complete-ways.osm.pbf \
  --output /tmp/osm-geometry-maine-inline/inline-spatial-64-point-compact-v3 \
  --output-layout inline-spatial \
  --spatial-buckets 64 --spatial-buffer-mb 256 \
  --profile complete --worker-threads 8 \
  --expected-nodes 12401341 --max-row-group-count 100000
```

Both are sequential same-build, warm-cache runs over the exact 13,133,111-row
primary Maine input above, with zstd level 3. `evaluate_inline_layouts.py`
exactly compared every keyed WKB and physical spatial bounds and also compared
order-independent sum/XOR fingerprints of every physical column. It found zero
missing IDs, geometry changes, or spatial-bound changes, and the all-column
fingerprints matched. Both runs recorded zero filesystem input after cache
warmup.

The default evaluator mode retains that exhaustive keyed join for regional
extracts. For Poland/planet-scale output, use the bounded correctness mode and
skip the optional bbox timing sweep:

```bash
python3 bench/geometry/evaluate_inline_layouts.py \
  --id-root /data/poland-inline-id \
  --spatial-root /data/poland-inline-spatial \
  --type node --type way \
  --duckdb /opt/duckdb \
  --threads 8 --memory-limit 8GB \
  --temp-directory /local-nvme/inline-evaluator \
  --correctness-mode scalable \
  --correctness-sample-rows 100000 \
  --skip-timed-queries \
  --json /data/poland-inline-comparison.json
```

That mode independently scans each layout for per-type row/null counts and
order-independent sum/XOR fingerprints of IDs, keyed WKB, keyed spatial
bounds, and every physical column. It then performs an exact full-column,
WKB, and bounds join only for a deterministic ID-hash sample (100,000 expected
rows per type above). It never constructs the full cross-layout keyed join or
global distinct-ID hash table. The global fingerprints are probabilistic and
global uniqueness is explicitly reported as unchecked; sampled uniqueness is
checked exactly. Use the default `--correctness-mode exact` when exhaustive
key coverage is required and the input is small enough.

| inline layout | wall | CPU | max RSS | output | files / row groups |
| --- | ---: | ---: | ---: | ---: | ---: |
| ID order | **11.55 s** | **11.79 s** | **589 MiB** | **552.40 MB** | **2 / 133** |
| 64 Hilbert ranges | 22.90 s | 22.94 s | 1,461 MiB | 590.60 MB | 102 / 206 |

The compact Point choice matters. A deliberately naive first run duplicated
longitude into `xmin`/`xmax` and latitude into `ymin`/`ymax` for every Point;
those columns alone compressed to 412 MB. Reusing the physical `lon`/`lat`
columns for pruning removed them and cut the
ID-order output from 964.43 MB to 552.40 MB and wall time from 15.03 to 11.55
seconds. Keeping no redundant node bbox should be the Point representation
regardless of the final row layout.

For a direct physical-boundary comparison, the current parallel raw writer
took 0.85 seconds / 5.63 CPU-seconds, peaked at 1,494 MiB, and wrote 202.12 MB;
the current serial two-column geometry sidecar took 7.61 seconds / 7.77
CPU-seconds, peaked at 511 MiB, and wrote 326.20 MB. Running both sequentially
therefore took 8.46 seconds, 13.40 CPU-seconds, at most 1,494 MiB, produced 17
files totaling 528.31 MB, and read the PBF twice. Inline ID order is currently
37% slower in wall time, but uses 12% less CPU, 2.54x less peak memory, emits
only two files, and reads the PBF once. Its 24.08 MB (4.6%) size premium over
raw plus sidecar is essentially the useful way bbox covering. The remaining
wall-time gap reflects the ordered serial geometry loop versus the mature
parallel raw writer, not a required second dataset or join. Inline ID order is
therefore the better architecture candidate, but not yet the faster
implementation. It streams directly to the configured object store through
the ordinary file-rotation path.

Spatial layout did buy real read locality. Across a 4x4 grid over the actual
Maine geometry envelope, the median row-group candidate compressed-byte
fraction fell from 98.4% to 7.27% for nodes and from 100% to 8.48% for ways.
On four central bbox windows, median warm DuckDB process time fell from
109.6 ms to 46.7 ms for nodes (2.35x) and from 83.0 ms to 39.3 ms for ways
(2.11x). That benefit does not justify this first writer as a default: write
time nearly doubled, RSS rose 2.48x, output grew 6.9%, and 100 extra files
were created.

Equal Hilbert-key ranges were also a poor load balancer. Only 51 of 64 node
buckets and 49 of 64 way buckets were nonempty. Nonempty node buckets ranged
from 1 to 1,421,219 rows (median 217,643); way buckets ranged from 4 to 105,232
(median 8,483). The overflow lane held 5,425 nodes (0.0437%) and 20 ways
(0.00273%). Every overflow center was outside the PBF header bbox—none hit the
size or missing-geometry policy—which usefully exposes that a
dependency-complete extract can extend beyond its declared extraction bounds.

The follow-up implemented both pieces: an exact-profile node-prefix prescan
weights 65,536 Hilbert histogram cells by estimated inline bytes, and a global
owned-row budget feeds a deterministic bounded pool of Arrow/Parquet writers.
It also exposed a fundamental direct-object-store constraint. Parquet objects
are immutable; evicting a lane must finish its current object, and it cannot be
resumed later. On Maine, `64` density-weighted buckets, a `256 MiB` row budget,
and only `4` active writers produced **792 files** from 841 lane flushes: 792
opens, 784 evictions, and just 49 reuses. Median file size was 0.51 MB (p90
1.79 MB, p99 3.60 MB, maximum 3.69 MB), nowhere near the 500 MiB target. The
run took 25.81 seconds and peaked at 722 MiB RSS. This configuration is an
explicitly rejected experiment; scaling it to Poland would create thousands
of tiny immutable objects.

The supported next experiment therefore keeps ordinary Hilbert buckets no
greater than active writers. For Poland use four density-weighted ranges and
four writers:

```bash
target/release/osm-pbf-geometry \
  --input poland-type-sorted.osm.pbf \
  --output poland-inline-spatial-density-4 \
  --output-layout inline-spatial \
  --spatial-cut-strategy node-density \
  --spatial-density-bins 65536 \
  --spatial-buckets 4 \
  --spatial-active-writers 4 \
  --spatial-buffer-mb 256 \
  --profile complete --worker-threads 8
```

The overflow lane is separate and may cause a small number of final evictions;
telemetry reports it explicitly. The CLI warns when active writers are fewer
than ordinary buckets and emits `ordinary_lane_eviction_risk=true`. Supporting
dozens of logical ranges with few live writers would require a different
architecture: local chunk spooling followed by compaction, contiguous logical
ranges grouped into fewer physical output lanes, or a custom resumable Parquet
row-group/object writer. The earlier machine-readable layout report remains at
`/tmp/osm-geometry-maine-inline/layout-comparison-point-compact-v3.json` on the
benchmark host.

A fresh `4/4` Maine canary on the same 13,133,111-row complete input produced
10 files totaling 574.69 MB: one file for each of four ordinary buckets plus
one overflow file for both nodes and ways. Overall median file size was 57.56
MB; ordinary node files were 84.62–88.18 MB and ordinary way files were
55.38–58.49 MB. The only two evictions were the final overflow-lane opens;
telemetry recorded 10 opens, 64 reuses, 74 flushes, and 64 capacity flushes.
The clean warm-cache run took 26.10 seconds / 26.32 CPU-seconds and peaked at
818 MiB RSS. Its density prescan took 1.83 seconds and consumed 70,718,391
logical PBF bytes. The 256 MiB approximate retained-row budget peaked four
bytes below its limit; the sampled Arrow pending, Parquet encoder, and encoded
row-group high waters were 64.0 MiB, 41.0 MiB, and 31.6 MiB respectively.

`evaluate_inline_layouts.py` exhaustively compared it with the retained
inline-ID output: all 12,401,341 nodes and 731,770 ways were unique and present,
with zero missing IDs, WKB changes, or physical-bounds changes. The independent
sum/XOR fingerprints over every physical column also matched. Four-way node
density cuts balanced ordinary node buckets to 3.04–3.16 million rows. Median
4x4-window candidate compressed-byte fractions improved from 98.2% to 22.2%
for nodes and from 100% to 49.0% for ways—less pruning than 64 logical ranges,
but without its file explosion.

### Poland-scale results

The regional design was then exercised on the pinned Geofabrik Poland extract
dated 2026-08-11. The 2,084,492,732-byte PBF contains 240,829,091 nodes,
33,389,375 ways, and 283,034 relations and declares `Sort.Type_then_ID`. Its
SHA-256 is
`05807d33ba64fac97d801b4aa3fcffb24a13464928dc2c2563c39fe6e0b77b80`.
The complete node/way lanes stop at the first relation group; the raw comparison
used an exact 2,061,142,213-byte prefix ending after the last way blob.

All Rust rows below use zstd level 3, 64 MiB record batches, at most 100,000
rows per row group, 500 MiB file targets, and the same geometry rules. These
are single sequential runs, so the six-second sparse/mmap wall difference is
not rankable independently of cache and storage order. The output equality and
large memory/phase differences are much stronger signals.

| complete node/way layout | wall | CPU | max RSS | output | files |
| --- | ---: | ---: | ---: | ---: | ---: |
| inline ID, sparse node table | 282.29 s | 285.60 s | 8.36 GiB | 12.198 GB | 23 |
| inline ID, mmap-rank node index | **288.20 s** | **208.71 s** | **3.84 GiB** | 12.198 GB | 23 |
| inline spatial, density `4/4`, mmap-rank | 540.97 s | 527.32 s | 4.19 GiB | 12.561 GB | 30 |
| raw Parquet + narrow sidecar, sparse | **241.30 s** | 336.80 s | 8.34 GiB | **10.978 GB** | 29 |

The sparse and mmap-rank inline-ID roots contain 23 pairwise byte-identical
Parquet files. Mmap-rank cut peak RSS by 54% and CPU by 27% while total wall
was effectively tied. Its 53 occupied ID shards were 3,816,600,872 logical
bytes and 3,526,049,792 allocated bytes. Index construction was faster
(104.01 versus 166.97 seconds), while random way lookup was slower (184.08
versus 114.97 seconds). This is the clearest result of the Poland run:
**mmap-rank is the preferred regional node backend**, subject to measuring its
page-fault behavior on the target NVMe/device.

Raw plus sidecar remains the fastest write-only lane, but it reads the PBF
twice and does not include the later join/materialization. Against the same
sparse node backend, inline ID was 17% slower in wall time but used 15% less
CPU, had nearly identical peak memory, emitted six fewer files, and carried
the public geometry and way bbox in one directly usable dataset. Its 11.1%
size premium is largely the physical way covering and different column
grouping. This makes inline ID the stronger architecture even though its
current ordered writer is not yet the fastest implementation.

The density-weighted spatial run used exactly the supported four-bucket/four-
writer configuration above. The 33.22-second node-prefix histogram prescan
selected four nonempty cuts. Ordinary node buckets held 59.93–60.34 million
rows and way buckets 8.05–8.58 million rows, so the density proxy balanced both
types reasonably well. Only 28,015 nodes and 484 ways entered the overflow
lane. The global 256 MiB retained-row budget was reached without exceeding
it; writer telemetry reported 10 opens, 1,482 reuses, two overflow-induced
evictions, and 30 final objects.

`evaluate_inline_layouts.py --correctness-mode scalable` independently scanned
both Poland roots. Per-type sum/XOR fingerprints matched for every physical
column, ID, keyed WKB, and keyed bbox. The exact deterministic sample then
compared 100,615 nodes and 99,659 ways with zero missing IDs, duplicate sampled
IDs, raw-column changes, WKB changes, or bbox changes. This is bounded strong
evidence rather than an exhaustive 274-million-row keyed proof; global
uniqueness and hash collisions remain the explicit limitations of scalable
mode.

Across the fixed 4x4 grid, median candidate compressed-byte fractions fell
from 99.2% to 13.6% for nodes and from 100% to 19.3% for ways. Three warm
DuckDB repetitions on each of four central windows reduced median process
time from 1.509 to 0.549 seconds for nodes (2.75x) and from 1.011 to 0.374
seconds for ways (2.70x). That read benefit cost 88% more write wall time,
153% more CPU, 9% more peak RSS, 3.0% more output bytes, and seven extra files
than mmap inline ID. Four-lane spatial was therefore judged a viable optional
read-optimized product but never the default write path, and it has since been
removed from the tool as out of scope. The 64-lane direct-object-store design
was rejected outright.

The same run also measured two non-apples-to-apples reference lanes. The
successful command used the environment's installed QuackOSM 0.17.1 (the
earlier log incorrectly labeled it 0.18.1 at commit `70220ab`) and emitted its
normal tagged-feature product: 43,482,364 rows in 309.46 seconds, using
1,972.36 CPU-seconds and 16.98 GiB RSS. Its one
5.039 GB GeoParquet file contains 10,276,347 Points, 8,968,216 LineStrings,
24,237,758 Polygon/MultiPolygon relation-or-way rows, and 43 geometry
collections. After out-of-memory exceptions it reduced way grouping first to
16 million and then to 4 million rows per group. This demonstrates a capable
product extractor, not complete OSM-row or sidecar parity; its GeoParquet
footer also retains upper-case geometry type spellings.

Finally, a relation-complete Poland extract from the 2026-08-03 local planet
was processed with `overture-base@ddb5b13b`, mmap-rank, and the experimental
pure-Rust relation backend. It emitted 5,580,918 nodes, 8,641,307 ways, and
97,904 relations in 134.61 seconds / 133.98 CPU-seconds, peaked at 4.42 GiB,
and wrote 2.438 GB in six files. Relations were 90,400 Polygons, 7,485
MultiPolygons, and 19 nulls; 418,444 unique direct member ways were retained
and 140 nested relation members were intentionally ignored at depth zero.
This is a different-date, dependency-complete Base workload and should not be
combined numerically with the Geofabrik complete-row lanes. Its topology
engine remains the measured non-JTS-exact `i_overlay` experiment described
below.

The Poland artifacts and machine-readable reports are under
`/tmp/osm-geometry-poland-260811` on the benchmark host. In particular,
`results/inline-spatial-comparison-timed.json` contains the fingerprints,
sample comparison, row-group pruning, resource telemetry, and per-window
profiles.

A relation-ready inline-ID smoke test used the corrected eight-worker Base
topology build on `maine-smart.osm.pbf`. It emitted 93,977 nodes, 176,323 ways,
and 6,768 relations (one null), with no public `relation_way` partition. Exact
`(id, WKB)` comparison against the corresponding sidecar build found zero
missing, extra, or changed values for all three public types. The inline run
took 17.84 seconds wall / 29.83 CPU-seconds and 617 MiB maximum RSS. Its
134.69 MB output was smaller than the prior four-sidecar set's 147.18 MB even
while carrying raw columns, because it did not publish the 33.00 MB temporary
relation-member LineString artifact. The retained raw relation rows include
the complete original member list, not only the topology-selected direct ways.

A relation-ready `osmium extract --strategy smart --option
types=multipolygon,boundary` lane contained 13,444,893 nodes, 743,734 ways,
10,982 relations, and ran through the current nodes+ways Rust path in 8.04
seconds. Its 8,322 Overture-eligible relations reference only 47,306 unique
ways (3.47 million node-ref occurrences), which strengthens the case for a
selective relation-member line store rather than retaining every way geometry.
Completing `type=boundary` relations also pulls some very large members outside
Maine, so this is a dependency-complete Maine workload rather than a strictly
spatially clipped output corpus.

The baked-in Base profile was subsequently measured on that same
relation-ready input. The extract is only 103.7 MB, so its dependency prescan
reads the whole file rather than exercising the planet tail-range shortcut.
Both rows below are same-build, warm-cache, serial Rust runs with a 1 GiB node
index budget; `complete` reads the PBF once and `overture-base` reads it twice.

| Rust profile | public node rows | public way rows | relation-way rows | wall | CPU | max RSS | output |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| complete | 13,444,893 | 743,734 | 0 | 7.70 s | 7.79 s | 740 MiB | 354.44 MB |
| overture-base@ddb5b13b | 93,977 | 176,323 | 35,455 | **5.98 s** | **6.00 s** | **504 MiB** | **110.71 MB** |

The Base run selected 6,768 relation roots, ignored four nested relation
members at depth zero, and resolved every one of its 35,455 unique direct
member ways. Its public ways were 74,251 LineStrings and 102,072 Polygons; the
relation-way partition contained only LineStrings. It performed 8.03 million
node lookups instead of 14.36 million. Despite the additional 1.05-second
prescan, it was 22% faster overall and wrote 69% fewer bytes. The full packed
node index remains 256 MiB in both profiles, which is the next memory target.

The experimental relation topology stage was then run on the same workload.
The serial run took 29.26 seconds wall / 28.99 CPU-seconds and 511 MiB maximum
RSS; 22.93 seconds were relation topology. The eight-worker run took 17.25
seconds wall / 29.17 CPU-seconds and 557 MiB maximum RSS; 11.20 seconds were
relation topology. Its four sidecar files had exactly the same SHA-256 hashes
as the serial run. A post-winding-fix serial/eight-worker rerun also produced
four pairwise-identical SHA-256 hashes (the relation hash changed, as expected,
from reversing the affected holes). Regenerating the same input after that
guard took 17.33 seconds wall / 29.24 CPU-seconds and 576 MiB maximum RSS;
11.23 seconds were relation topology, and the output was 147.18 MB. The
relation mmap store used 20.49 MB of scratch and was removed normally. The
output contains 6,768 relation rows: one null, 5,702 Polygons, and 1,065
MultiPolygons. Gulf of Maine relation 13,663,366 was the dominant straggler at
7.72 seconds in the corrected eight-worker run.

For independent topology comparison, a dependency-complete 24,036,167-byte
PBF contains 3,321,566 nodes, 47,306 ways, and all 8,322
`type=boundary|multipolygon` relations. The Sedona oracle builds all 8,322;
`validate_relations.py --reference-superset` then checks only the 6,768 Rust
candidate IDs and reports the remaining 1,554 as a selection-policy
diagnostic. A candidate-ID DuckDB comparison against Sedona 1.9.0/JTS 1.20.0
found zero candidate IDs absent from the reference and zero null, exact-type,
malformed-WKB, validity, or component-count mismatches. Both sides agreed on
the single null. Strict `ST_Equals` differed for 176 non-null rows: 144
Polygons and 32 MultiPolygons.
The raw-WKB winding gate also found 11 strictly counterclockwise interior
rings across eight otherwise valid Rust relations (including three holes in
relation 331,880), while Sedona had none. `IntOverlayOptions::ogc()` documents
CCW exteriors and CW holes, but `i_overlay` 8.0.0 did not uphold that contract
for these complex outputs. The backend now enforces every final contour with
an overflow-safe E7 `i128` shoelace sum before both stats and serialization;
zero-area output contours are rejected. This changes only ring traversal and
WKB bytes for those eight relations, not their topology or geometry type.
A fixed-build Maine regeneration confirmed that claim: exactly eight relation
WKB values changed (IDs 331880, 2176999, 17483766, 18020945, 18321246,
18565840, 18960789, and 21078653), with zero old-versus-fixed `ST_Equals`,
type, or null-state changes. The validator then reported zero non-CCW
exteriors, zero non-CW interiors, and zero zero-area interiors on all 6,768
candidate rows; the independently measured 176 Sedona topology differences
were unchanged.
Of those, 175 differed in point count, consistent with different noding and
collinear-vertex retention between integer `i_overlay` and JTS. The combined
two-sided difference area summed to 6.562382e-11 square degrees and was at
most 5.958364e-11 for one row; 172 of 176 were at or below 1e-15. Reducing
only the final Sedona result to an E7 grid left 175 mismatches; reducing both
results with the same GEOS operation left 174. Output quantization therefore
does not close the overlay-engine gap. This is a measured semantic gap, not an
exact-JTS claim. Mismatch frequency rose with relation member count and
included both relations with more than 700 members.

The bounded relation validator first caught 11 misoriented holes in eight Rust
relations; the final contour-orientation fix removed all of them. Its final
exhaustive run took 32.40 seconds wall, peaked at approximately 1.27 GiB RSS,
and used no material spill under an 8 GB limit. Coverage, nulls, physical and
geometry types, malformed/empty/Z/M state, validity, component/ring counts,
and exterior/interior/zero-area winding gates were all clean. The only hard
failure was the known 176-row `ST_Equals` gap. The final machine-readable
report and timing record are `/tmp/osm-maine-validator-winding-v3.json` and
`/tmp/osm-maine-validator-winding-v3.time` on the benchmark host.

Running the same 8,322-row geometry SQL against raw Parquet with Sedona 1.6.1
/ Spark 3.5.9 / JTS 1.19.0 took 7:13 wall. The source checkout declares Spark
3.5.0; 3.5.9 was the cached local patch release used for this run. The child
JVM was observed at 6.30 GiB RSS during the large-boundary straggler;
`/usr/bin/time`
reported only the 65 MiB Python launcher and is not a valid JVM peak. Its
result and the Sedona 1.9.0 / JTS 1.20.0 result had zero ID, null, type,
validity, component-count, point-count, area, WKT, reserialized-WKB, or
topology differences. The 176 Rust differences are therefore unchanged
against the source-pinned engine profile.

QuackOSM 0.18.1 at commit `70220ab` was also measured on the same primary PBF,
but it is a separate product lane, not an apples-to-apples sidecar competitor.
After its metadata-tag exclusions it emitted 1,358,625 tagged features with
tags—649,208 Points, 357,276 LineStrings, and 352,141 Polygons—in 11.19 seconds,
using 32.75 CPU-seconds, 1,980 MiB RSS, 477.5 MB peak scratch, and a 183.62 MB
output. It intentionally omitted 11,752,133 nodes and 22,353 ways. Its footer
also uses upper-case geometry type names, which do not match GeoParquet's
case-sensitive spellings.

### DuckDB source modes

The benchmark wrapper uses two direct PBF scans:

```bash
bench/geometry/duckdb_generate.py \
  --pbf extract.osm.pbf \
  --output geometry-sidecar \
  --threads 8 \
  --memory-limit 24GB \
  --temp-directory /fast-scratch/duckdb
```

To measure the proposed post-transcode sidecar path instead:

```bash
bench/geometry/duckdb_generate.py \
  --parquet raw-parquet-root \
  --output geometry-sidecar \
  --threads 8 \
  --memory-limit 24GB \
  --temp-directory /fast-scratch/duckdb
```

The latter scans the existing node and way Parquet partitions once each. It
does not merge geometry back into the wide rows; that join can remain a query
or a later controlled rewrite.

The generator writes optional phase telemetry to `BENCH_PHASES_JSON`. The
way scan, join, coordinate assembly, geometry encoding, and Parquet write are
fused, so their times are not falsely presented as additive sub-phases.

## Equality policy

`ST_Equals` is a diagnostic, not the correctness definition:

- a reversed LineString is topologically equal but changes OSM direction;
- extra repeated or collinear vertices can be topologically equal;
- a Polygon and a one-part MultiPolygon can be topologically equal;
- `ST_Distance = 0` can hold for the wrong geometry type.

`validate_geometry.py` therefore checks, in order: GeoParquet metadata, unique
IDs and row coverage, null/malformed/empty state, exact 2D geometry type,
validity and structure, point count, and type-aware coordinates. LineStrings
are compared point-by-point in their original order. Polygon exterior rings
are cyclically aligned at their lexicographically smallest E7 vertex before
pointwise comparison, avoiding unstable start choices under a coordinate
tolerance; valid-ring CCW orientation is gated separately. Invalid-ring order
is diagnostic-only. Reserialized WKB, normalized WKB, and topological equality
are reported separately as diagnostics.

Use the full comparison on fixtures and extracts. A planet run needs a
deterministic sampled row join plus global type/count/fingerprint checks; a
full DuckDB comparison itself has a large spill surface. That sampled/global
mode is not implemented here: the validator defaults to refusing more than
five million rows per side. `--allow-large` is only an explicit escape hatch
for a deliberately provisioned full join; `--memory-limit` and
`--temp-directory` bound its DuckDB resources.

## Sidecar viability and the planet-scale question

The sidecar is a sound **data boundary**. It is narrow, independently
replaceable, direct-to-S3 friendly, and avoids rewriting roughly 193 GB of
current raw Parquet just to iterate on geometry. It does not solve the hard
part: every way still needs random access to the global node coordinate set.

It also postpones rather than abolishes a physical merge. Parquet files are
immutable, so adding the column later means rewriting the wide files. For an
extract, DuckDB can expose a joined view or `COPY` the join directly to S3.
For a planet, do not ask one generic query to hash-join both complete datasets
under a 256 GB ceiling. Keep node and way partitions separate and, if a merged
artifact becomes necessary, repartition both sides by the same deterministic
ID bucket and stream one bounded bucket at a time from S3 to S3. GeoParquet
metadata must be generated again on those merged files; it is not safely
inherited through an arbitrary query.

That makes the sidecar an excellent experimental and optional-consumer shape,
but probably not the final write path if every downstream row eventually
requires geometry. Once semantics and indexing are settled, emitting geometry
inline from the purpose-built converter avoids storing duplicate IDs and
paying for a later wide-table rewrite. Node Point WKB alone is 21 bytes per
row, or 226.4 GB before Parquet compression for this planet, so a permanent
second dataset is not free.

The local 2026-08-03 planet used by the existing benchmark makes the choices
concrete:

| Item | Value |
| --- | ---: |
| PBF | 94,197,298,196 bytes |
| nodes | 10,779,418,287 |
| ways | 1,208,776,747 |
| maximum node ID | 14,069,411,737 |
| node-ID occupancy | 76.616% |
| dense packed coordinate index (`8 * (max_id + 1)`) | 112.555 GB |
| presence/rank + packed coordinates estimate | 88.214 GB |
| sorted `(id, coordinate)` pairs | 172.471 GB |

A normal hash map is not credible here: the 16-byte key/value payload alone
is 172 GB. A tightly packed 87.5%-load open-address table is about 209 GB;
std/hashbrown's likely next-power-of-two allocation is roughly 292 GB before
the rest of the process, beyond a 256 GB task-memory ceiling. DuckDB is much
better than that as an experiment, but its generic relational plan still has
a difficult planet shape:

- `ST_ReadOSM` does not push down the node/way kind filter, so the direct mode
  parses the 94.2 GB PBF twice;
- an uncompressed `(id, lat, lon)` node stage is 258.7 GB before hash/spill
  overhead;
- exploding each way ref creates at least `(way_id, node_id, ordinal)` and
  then coordinates, roughly 24 to 40 bytes per ref before hash/sort overhead;
- direct S3 input/output does not replace the local random-access spill area.

So the current recommendation is precise rather than a generic “single node
bad”:

1. **Do not build the planet production path as this DuckDB sidecar join.**
   Keep it as the executable oracle and extract-scale baseline.
2. **Do keep the sidecar contract.** It isolates geometry work and can be
   joined at query time or merged later without coupling the experiment to a
   wide-table rewrite.
3. **Benchmark a purpose-built Rust single-host path before choosing a
   distributed shuffle.** The planet is explicitly sorted by type then ID.
   A phase-aware reader can consume nodes, freeze a packed local index at the
   node/way boundary, then continue through ways in one physical PBF read.
   Node Points and way geometries can still stream straight to S3; only the
   89–113 GB coordinate index needs local NVMe/scratch.

The initial 88.214 GB rank estimate assumed 8 bytes per present coordinate, a
one-bit-per-ID presence vector, and one 64-bit cumulative rank sample per 512
IDs. The implemented format instead uses fixed `2^28`-ID shard files, a 4 KiB
header, one presence bit per ID, one little-endian `u32` rank prefix per 512
IDs, and packed 8-byte coordinates. It can be measured without writing Point
GeoParquet:

```bash
target/release/osm-pbf-geometry \
  --input planet.osm.pbf \
  --node-backend mmap-rank \
  --node-scratch-dir /fast-local-nvme/osm-node-rank \
  --node-scratch-limit-gb 128 \
  --node-index-report-only
```

On the local 2026-08-03 planet, the final implementation indexed all
10,779,418,287 nodes in 855.80 seconds (14m16s), used 88,125,314,440 logical
bytes (82.073 GiB) across 53 occupied shards, and peaked at 112.4 MiB RSS.
`/usr/bin/time` recorded 640.36 user seconds, 35.76 system seconds, and 88.10 GB
of filesystem writes. The unique run child was removed automatically after
telemetry; `--keep-node-index` instead leaves a completion-marked index that
can be reopened read-only. This validates the size and memory model. The
remaining planet-scale uncertainty is cold random way lookup throughput, not
whether the index fits the 128 GiB scratch envelope.

The backend is intentionally not the regional default. Maine's globally
sparse node IDs touched all 53 current planet ID shards, so its same-output
Base run used 2.00 GB scratch and 1.32 GiB RSS versus the sparse backend's
256 MiB table and 504 MiB RSS. It nevertheless produced byte-identical node,
way, and relation-way Parquet and completed in 5.30 seconds versus 5.98
seconds. Fixed ID shards are the planet layout; the packed hash remains the
right extract layout.

That specialized path avoids global ref explosion and regrouping: it keeps a
way's refs nested, performs 8-byte coordinate lookups, builds WKB immediately,
and writes the row. Its real uncertainty is page-cache behavior during random
way lookups when the index is larger than RAM—not geometry arithmetic.

The measurements that decide dense versus rank-compressed versus distributed
are:

- full-planet index build wall/CPU, allocated bytes, writeback stalls;
- a captured way-ref lookup trace, cold and warm, including unique pages and
  device read/IOPS, with original order versus per-block sort/dedup;
- end-to-end PBF bytes read, refs/s, WKB bytes, peak RSS, scratch peak and
  spill reads/writes;
- local-index-on-separate-NVMe versus same-device output, plus direct-S3
  output;
- correctness gates from this validator before ranking any timing.

The existing 256 GB Fargate task-memory ceiling is therefore a deployment
constraint, not proof that a fast single-host tool is impossible. The local
index is disk/scratch, not equivalent RSS: available Fargate ephemeral storage
and safety margin must be checked separately. A dense mmap/file-backed index
is about 105 GiB on this planet and a rank-packed design about 82 GiB; both
warrant a real trace benchmark on suitable NVMe before infrastructure or
architecture is chosen.

## Other reference implementations

- **Osmium:** excellent for node-location indexing and raw geometry checks.
  `osmium export` is not automatically one row per OSM element: a tagged
  closed way may emit both its LineString and a separate area MultiPolygon.
  Use `-n` to retain untagged objects and an explicit mutually-exclusive
  export config before treating it as a row-level reference. The checked-in
  `osmium-overture-way-rules.json` makes the area/line rules mutually
  exclusive:

  ```bash
  osmium export -n -e \
    -c bench/geometry/osmium-overture-way-rules.json \
    -f geojsonseq -o osmium.geojsonseq extract.osm.pbf
  ```

  Even with those rules it is not an exact Overture oracle: Osmium represents
  closed way areas as MultiPolygon, omits the fixture's partially resolved way
  instead of shortening it, and omits invalid/degenerate geometries (unless
  `-e`/`-E` is used to surface/stop on the error).
- **QuackOSM 0.17.1/0.18.1:** rounds to seven decimals, resolves ordered refs,
  removes repeats, and produces Polygon for a closed building. Its feature
  filtering and polygon-rule JSON differ from Overture, so coverage/type
  differences can be intentional. On this fixture it omitted every untagged
  node/way, treated `boundary=place` and `leisure=track` as Polygon, and made
  the self-crossing way a valid MultiPolygon. It also wrote upper-case
  `geometry_types` names, which are not the case-sensitive GeoParquet
  spellings.
- **DuckDB spatial:** useful both as the generator prototype and as a WKB/
  metadata inspection engine. Version 1.5.5 currently writes GeoParquet 1.0.0
  metadata with WKB, exact title-case types, and file bbox; omitted CRS
  correctly defaults to OGC:CRS84 (`x=longitude`, `y=latitude`).
- **Sedona:** `bench/tools/sedona-geometry.sh` is the executable reference for
  the pinned Overture rules and writes its geometry column with Sedona's
  GeoParquet writer. Its CRS and covering options make the physical output
  conform to the common two-column sidecar contract above.

## Where the single-host run actually spends its time (2026-08-12)

The overnight session closed by naming "ordered parallel PBF decode and way
construction" as the strongest next optimization, on the evidence that the
core used about one CPU regardless of `--worker-threads`. That reading of
the symptom was right and the diagnosis was wrong. Decode is not the
bottleneck, and neither is way construction.

Input: `bench/data/maine-bbox.osm.pbf`, a `--strategy simple` bbox extract
of `-71.1,42.9,-66.9,47.5` from `planet-260803.osm.pbf`, 145,903,128 bytes,
17,784,225 nodes, 1,168,853 ways, 15,791 relations, header advertising
`Sort.Type_then_ID`. Machine: 20 cores, 62 GiB RAM, warm page cache, sidecar
layout, `complete` profile, zstd 3 unless stated.

Decode concurrency, all outputs byte-identical:

| run | wall | CPU | max RSS |
|---|---:|---:|---:|
| sequential decode (previous binary) | 11.63 s | 102% | 1.16 GiB |
| `--decode-concurrency 2` | 11.56 s | 109% | 1.18 GiB |
| `--decode-concurrency 4` | 11.15 s | 118% | 1.20 GiB |
| `--decode-concurrency 8` | 10.75 s | 130% | 1.23 GiB |
| `--decode-concurrency 12` | 10.53 s | 124% | 1.25 GiB |

9% at best, and that is the ceiling rather than a tuning failure: the new
`blob_decode_micros` counter puts decode at 1.09 s of the 11.63 s run, so
removing all of it could not have bought more. Decode was under 10% of the
loop the whole time.

Decomposing the rest:

| measurement | wall | note |
|---|---:|---|
| `--node-index-report-only` | 3.98 s | decode plus node index, no writing, no ways |
| full run, `--decode-concurrency 8` | 10.92 s | node phase 7.23 s, way phase 3.64 s |
| same, `--expected-nodes 17784225` | 10.47 s | removes all 25 index growths |
| same, `--compression 0` | 8.49 s | |
| both | 8.09 s | |

So the ~11 s divides roughly into: node index build 3.9 s, Parquet encode
and compression 2.4 s, Arrow row building and WKB encode about 3.3 s, way
ref resolution about 1.4 s, decode 1.1 s. Preallocating the node index is
worth only 0.45 s despite eliminating 25 rehashes, which is a smaller effect
than the sizing discussion implied.

Compression level, same run:

| level | wall | output |
|---|---:|---:|
| 0 | 8.35 s | 753 MB |
| 1 | 9.51 s | 472 MB |
| 3 (default) | 10.74 s | 455 MB |
| 6 | 14.17 s | 425 MB |

Level 1 gives back 1.2 s for 3.7% more bytes. The default is not changed
here, but for a throughput-oriented run it is the better trade.

**The next optimization is the writer, not the reader.** Parquet encoding
and compression are about 2.4 s of serial work on the critical path, and
they depend on nothing the following blocks need. Moving `flush_batch` onto
a bounded background queue would overlap them with node indexing and ref
resolution. That is worth more than everything decode parallelism could
have offered, and it is the reason CPU stays near one core.

## The relation gap under a tolerance contract (2026-08-12)

The overnight session left the relation path experimental because 176 of
6,767 Maine relations failed strict `ST_Equals` against Sedona. This
reproduces that gap on a fresh input and tests whether a tolerance-based
contract closes it.

Input `bench/data/maine-bbox.osm.pbf`. Candidate: this tool, `overture-base`
profile with `--relation-topology`, 9,537 relation rows. Oracle:
`bench/geometry/sedona_relation_oracle.py` on Sedona 1.9.0 / Spark 4.0.1 /
JDK 17, 11,662 rows (it applies no Base tag filter, so it is a superset and
the comparison runs `--reference-superset`). 9,497 rows are comparable on
both sides.

Strict `ST_Equals` fails for **249 of 9,497 rows, 2.6%** — the same rate as
the session's 176 of 6,767. Everything else is already clean:

| gate | result |
|---|---:|
| top-level type mismatch | 0 |
| component count mismatch | 0 |
| invalid candidate / reference | 0 / 0 |
| validity mismatch | 0 |
| CCW exterior / CW interior violations | 0 |
| point count differs | 1,048 |
| `ST_Equals` fails | 249 |

Note that 1,048 rows differ in point count while only 249 fail `ST_Equals`:
most extra vertices are collinear and topologically irrelevant, which is
exactly what `ST_Equals` is for. Symmetric-difference area across the 249:
maximum 1.97e-9 square degrees, total 8.75e-9.

The contract under test is Hausdorff distance: the two geometries agree if
no point of either lies further than EPS from the other, implemented as
mutual EPS-containment. Sweeping EPS over the 249 failures:

| EPS (degrees) | accepted | still failing |
|---|---:|---:|
| 1e-11 | 233 | 16 |
| 1e-10 | 233 | 16 |
| 1e-9 | 233 | 16 |
| 1e-8 | 233 | 16 |
| **1e-7** | **249** | **0** |
| 1e-6 | 249 | 0 |

**The gap closes completely at 1e-7 and not before.** That is not a tuned
threshold: 1e-7 is the E7 grid the coordinates live on and that Overture
publishes, so a disagreement smaller than it cannot be represented in the
output at all. Every one of the 249 disagreements is sub-grid.

The gate is not vacuous. Comparing each geometry against a known
displacement of itself, at EPS = 1e-7 it accepts 1e-9, 5e-8 and 9e-8 for all
300 sampled rows and rejects 1.5e-7, 5e-7 and 1e-5 for all 300. It cuts
where it says it does.

Running the validator end to end:

    validate_relations.py --candidate <rust> --reference <sedona> \
        --reference-superset                       -> mismatch, topology_mismatch=249
    validate_relations.py ... --geometry-tolerance 1e-7  -> match, tolerance_mismatch=0

`ST_Equals` remains reported in both modes, so adopting the tolerance
contract does not hide the gap; it states what the gap is.

**Recommendation.** Promote the relation path from experimental on the
tolerance contract, not on `ST_Equals`. The honest claim is "relation
geometry agrees with Sedona to within the published coordinate precision,
with identical type, component count, validity and ring orientation" — not
"byte-identical to JTS", which integer overlay will never be. Chasing exact
JTS parity would mean adopting JTS noding semantics wholesale, which is the
dependency this tool exists to remove.

### Promoted off experimental (2026-08-12)

On the strength of the measurement above, relation topology is no longer an
experiment. `--experimental-relation-topology` became `--relation-topology`;
the compatibility alias was later removed when the production surface was
collapsed. Recorded invocations using the old spelling are historical.

The stated correctness contract for relation geometry is now:

> identical geometry type, component count, validity and ring orientation,
> and agreement with Sedona to within 1e-7 degrees, the E7 precision the
> coordinates are published at.

It is deliberately not `ST_Equals`. Integer overlay and JTS node
intersections differently, and matching JTS bit-for-bit would mean adopting
JTS noding semantics, which is the dependency this tool exists to remove.
`validate_relations.py --geometry-tolerance 1e-7` is the gate; the strict
`ST_Equals` count stays reported so the difference remains visible.

At the time of this measurement, planet scale was not claimed because relation
assembly retained selected roots after the tail prescan. The bounded
same-stream relation phase described later has since removed that scale limit;
a full planet topology run is still unmeasured.

## Poland baseline, and why Maine ranks optimizations wrong (2026-08-12)

Input: `bench/data/poland-bbox.osm.pbf`, a `--strategy simple` bbox extract of
`14.1,49.0,24.2,54.9`, 3,466,217,929 bytes, 340,508,438 nodes, 44,495,932
ways, 542,661 relations. Inline ID layout, `complete` profile, zstd 3,
`--decode-concurrency 8`, 20 cores, warm cache. Both runs produced 16,357 MB
of output.

| backend | wall | CPU | CPU% | off-CPU | max RSS | node phase | way phase | way share |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sparse | 377.4 s | 442.8 s | 117% | — | 12.42 GiB | 227.8 s | 149.2 s | 39.5% |
| mmap-rank | 354.5 s | 321.9 s | 91% | 32.6 s | 5.36 GiB | 160.5 s | 193.7 s | **54.6%** |

Three results, none of which Maine shows.

**mmap-rank wins outright at this scale.** It is faster in wall time despite
being slower in the way phase, because its node phase is 30% faster: a
sequential append beats an open-addressed hash table that rehashes its way up
to 12 GiB. It also uses 27% less CPU and 57% less memory. The regional
recommendation from the overnight session holds, and now holds on wall time
too, not just RSS.

**The way-phase cost is I/O, and the fault counters prove it.** mmap-rank
took **401,151 major (I/O) page faults** against sparse's **0**, with 5.2x
the voluntary context switches (471,350 vs 90,571). The 32.6 seconds of
off-CPU time is the process blocked on random reads into the mmap'd index.
That is not work a faster loop can remove; only raising queue depth can, and
the only way to raise queue depth is concurrent lookups.

**Sparse cannot reach planet.** 12.42 GiB for 340.5M nodes is 39.2 bytes per
node, which extrapolates to **422 GB** for the planet's 10,779,418,287 nodes
— well past the 256 GB AWS Batch ceiling this design targets. mmap-rank's
resident set is bounded by page cache rather than node count. The choice of
planet backend is now measured rather than argued.

**Maine ranked this wrong.** There the way phase is 33% of wall and the whole
run is CPU-bound; here it is 55% and a third of its cost is stall. An
optimization ranked on Maine is ranked on the wrong workload. The ceiling for
parallelizing the way phase is 354.5 s down to about 165 s, so roughly 2.1x,
of which the first 32.6 s is pure stall recovery.

## Planet attempt, killed at 43 minutes (2026-08-12)

Planet `overture-base`, inline ID layout, mmap-rank, `--decode-concurrency 8`,
index on the root NVMe and output on a separate SSD. Killed deliberately once
the projection was clear. What it produced is more useful than finishing would
have been.

| phase | wall | CPU | CPU share | stalled |
|---|---:|---:|---:|---:|
| relation tail prescan | 165 s | — | — | — |
| node phase | 1,012 s | ~1,012 s | ~100% | ~0% |
| way phase (partial) | 1,408 s | 343 s | **24%** | **76%** |

Totals at kill: 43:04 wall, 1,520 CPU-s, 31.3 GiB peak RSS, **8,938,755 major
page faults**, 104.7 GB read, 99.2 GB written.

**It completed two stages cleanly.** The relation tail prescan selected
6,642,575 Base roots over 31,761,276 unique member ways, reproducing the
overnight session's planet census to the digit — an independent confirmation
that dependency selection is deterministic across code changes. The node phase
indexed all 10,779,418,287 coordinates in 16m52s, producing the 82.1 GiB
index, at ~100% of one core.

**The way phase is where it failed, and the failure is specific.** 76% of its
wall time is spent not on a CPU. Major faults are 8.94M against Poland's
401,151 on the same code — 22x — because Poland's 2.6 GB index fits in this
machine's 62 GB of RAM and the planet's 82.1 GiB does not. Extrapolating from
the highest way ID written (132,590,320 of roughly 1.4e9), the way phase was
on track for **about 4.1 hours**, and the run for 4.5.

**Correction: this machine is not the pathological case.** An earlier draft of
this section argued the deploy target has 256 GB of RAM and would hold the
82 GiB index resident. That is wrong. 256 GB is the *disk* limit on Fargate and
Batch; the memory configuration is 32 vCPU / 64 GB, possibly 64/128. So the
target has roughly the same memory as this 62 GB box, and the index does not
fit there either. The fault regime measured here is the regime the deploy sees,
which is why it is worth engineering against rather than explaining away.

One handicap is real: this run wrote 99.2 GB locally through the same page
cache it needed for the index, while the target streams output to S3 and never
caches it. That inflates the local numbers but does not change the diagnosis.

Poland is the "index resident" regime: 439,019,699 ref lookups, 401,151
faults (0.09%), 91% CPU. Scaling that way phase to the planet's ~1.06e9 ways
gives **77 minutes single-threaded** — CPU-bound, on one core of twenty.

So the honest reading is not "planet is out of reach" but "planet is out of
reach on a 62 GB box with a full-node index, and nothing in the pipeline is
parallel yet."

## Hiding page-fault latency: what worked and what didn't (2026-08-12)

The planet kill left one diagnosis: the way phase is latency-bound at queue
depth one. The drive was 97% idle while 76% of way-phase wall time was spent
off-CPU. Three attempts to fix that, measured under a cgroup harness that
reproduces the planet fault regime on Poland in 15 minutes instead of 4.5
hours:

```
systemd-run --user --scope -p MemoryMax=6G -p MemorySwapMax=0 <run>
```

At 6G the Poland fault rate is 0.819% of refs against the planet's 0.902% —
close enough that conclusions transfer, and cheap enough to iterate on.

### Sorted synchronous touch: no effect

Walking each block's refs in ascending node order before resolving them, so the
kernel sees sequential access. Wall +0.2%, faults −0.2%, CPU +4.9%.

The fault count being *identical* is the whole result. Sorting changes when
pages are touched, not which, so there was never any thrash for it to remove —
these are compulsory misses. And a synchronous touch still blocks on one I/O at
a time, so the kernel's readahead heuristic, which fires on sequential
streaming, never engaged on sparse-ascending access. Reverted.

### Asynchronous MADV_WILLNEED: 40-46% off the way phase

Same offsets, same sort, but handed to `madvise(MADV_WILLNEED)` as coalesced
ranges (gaps up to 64 KiB merged) instead of touched. The presence bitmap and
rank samples stay resident, so computing a coordinate's byte offset is nearly
free; only the coordinate read faults.

Two controlled same-session A/Bs on Poland at the 6G cap:

| | run A base | run A pf | run B base | run B pf |
|---|---:|---:|---:|---:|
| wall | 890.1s | 597.7s | 912.9s | 555.0s |
| way phase | 714.0s | 437.3s | 739.9s | 399.8s |
| major faults | 3,498,118 | 1,638,731 | 3,498,030 | 1,652,707 |
| CPU | 369.7s | 380.9s | 368.0s | 376.0s |

Way-phase reduction: **38.7%** and **46.0%**. Quote the range, not a point.
The baselines agree to 0.003% on fault count, so the spread lives entirely in
the prefetch leg, whose timing depends on how well readahead overlaps and is
therefore far more sensitive to machine state than a fault-bound baseline.

Roughly half the faults disappear, at ~2-3% more CPU. Coalescing is doing real
work: one advised range serves many lookups that were previously separate
faults.

### Lookahead distance: actively harmful

If readahead needs time to land, advising N blocks ahead should beat advising
the block about to be processed. It does not. Sweep at the 6G cap, all four
runs doing identical work (44,495,932 ways, 194,910 missing refs, 372,912,339
refs advised):

| lead | wall | major faults | way phase |
|---:|---:|---:|---:|
| **0** | **7:47** | **1,646,530** | **318.4s** |
| 2 | 9:55 | 1,681,874 | 423.5s |
| 6 | 9:28 | 1,729,092 | 420.5s |
| 16 | 10:21 | 1,826,605 | 456.0s |

Faults *rise* with lead, 1.65M -> 1.83M. That is the signature of advising too
far ahead under memory pressure: pages are read in, then reclaimed before
anything touches them, so the I/O is paid for and the fault happens anyway. At
a 6G cap there is no headroom to park speculative pages. Advising the block you
are about to consume is optimal because nothing can evict it in between. The
lookahead machinery was reverted; only the flag's absence is kept.

Note the lead-0 leg ran a 318.4s way phase, faster than either A/B prefetch
leg at a nearly identical fault count. Same-session comparisons are sound;
cross-session absolute times are not.

### Parallel ref resolution: 74% off the way phase

The frozen index is immutable and `get` takes `&self`, so a block's lookups are
independent. Resolving them across cores puts many faults in flight at once,
which raises queue depth for *every* lookup rather than only the ones madvise
can predict. Same 6G cap, same session:

| config | wall | CPU | major faults | way phase |
|---|---:|---:|---:|---:|
| baseline | 912.9s | 368s | 3,498,030 | 739.9s |
| prefetch | 555.0s | 376s | 1,652,707 | 399.8s |
| **parallel** | **347.0s** | 402s | 3,292,738 | **189.4s** |
| par+pf | 584.8s | 429s | 1,555,007 | 421.1s |

Way phase **-74.4%**, wall **-62.0%**. All four emit identical statistics and
Maine is byte-identical across seq/par/par+pf. CPU now exceeds wall (402s vs
347s), so the pipeline is above one core for the first time.

**Faults fall only 5.9%.** Parallelism does not avoid faults, it overlaps them
-- the queue-depth hypothesis confirmed as directly as it can be.

**Combining is worse than either alone, and this is the most useful result in
the section.** `par+pf` takes the *fewest faults of any configuration* (1.55M,
-56%) and is still 2.2x slower on the way phase than `parallel` at 3.29M
faults. Fault count is not the objective function; stall time is. Most of this
investigation implicitly treated them as interchangeable. The madvise pre-pass
is serial per block, so against a resolve four times faster it lands on the
critical path, and its pages compete for the same capped memory as the
resolver's working set.

## Index pruning is dead, settled by the consuming code (2026-08-12)

Repeatedly floated: prune the node index to nodes some way references, so the
planet index shrinks enough to stay resident. Two independent findings kill it.

**Measured demand.** `osm-node-demand` counts distinct way-referenced node IDs
with a presence bitmap. Poland: 340,508,438 nodes, 329,828,318 referenced,
**96.86%**. Pruning saves 3.1% -- on the planet, 82 GiB to 79.5 GiB, which does
not change whether it fits in 64 GB. The index is dominated by the coordinate
array (8 bytes/node); the presence bitmap and rank samples are 36% of Poland's
index but only ~2% of the planet's, so there is nothing else to reclaim.

**The consumers need every way anyway.** In `tf-data-platform` at ddb5b13b,
`omf/omf/utilities/osm_geometry.py` is the stage this tool replaces, and
`build_linestring_for_ways` reads `FROM {ways_data}` with no `WHERE`: every way
gets geometry. The long tag list in `build_ways_geometry_from_linestring`
(building, landuse, natural, waterway, amenity, ...) only chooses polygon vs
linestring; it selects nothing. Relations *are* filtered, to
`tags['type'] IN ('boundary','multipolygon')`, which this tool already matches.

So production is the Complete profile, and an earlier hope -- that the narrow
`overture-base` census (6,642,575 roots over 31,761,276 member ways, ~3.5% of
planet ways) meant a tiny needed set -- was measuring one theme, not a viable
consumer.

Consumers of the internal OSM tables: `osm_checks` (26 files, heaviest),
`overture_transportation` (6), `overture_buildings`, `overture_divisions`,
`omf`, and the `airflow/dags/osm` orchestration. Transportation is decisive on
its own: `osm_nodes_to_connectors.py` consumes raw OSM **nodes** to derive
connectors from nodes shared between ways, so the node table is a published
product, not an intermediate. Its way predicate is `ALLOWED_HIGHWAY_TAG_VALUES`
(25 values) union any `railway` union `route=ferry`, linestrings only.

## Relation roots were the planet completion blocker (2026-08-12, resolved 2026-08-13)

This section records the failure analysis that motivated the bounded relation
phase. The production path now implements that phase: dependency discovery
retains no roots, the ordered forward stream emits every raw relation row, and
only one fixed 256-row topology chunk is owned at a time.

**First, a scoping correction.** The killed planet run ran with
`relation_topology: false`, so it retained nothing and produced no relation
geometry. Its 4.5 h projection, 8.94M faults, and 31.3 GiB peak RSS are all
**nodes + ways only**. That peak RSS is mostly resident pages of the mmapped
node index -- mapped file pages count toward RSS -- which is expected and
evictable. Relations did not contribute to any of it.

So relation geometry has never been attempted at planet scale, and it is not
optional: boundary and multipolygon relations are how divisions are built and
how land/water polygons that exist only as multipolygons are produced.

**Where the memory is.** `--relation-topology` switches the prescan from
`dependencies_only` to `SelectedRelations` (`geometry_pipeline.rs:640`), which
retains a `Vec<SelectedRelation>`: id, info, `tags: Vec<(String,String)>`, the
complete raw member list, `way_members`, and counters. About 1.6 KB per root
once heap strings are counted. At the planet's 6,642,575 selected roots that is
**~10.5 GB nominal, 12-16 GB realistic RSS** after Vec growth slack and
fragmentation across ~10^8 small allocations.

**Why it is worse than the number suggests.** It is *anonymous* memory, so the
kernel cannot reclaim it; under pressure it evicts node-index pages instead, or
OOM-kills. The 82 GiB index does not fit in 64 GB and survives entirely on
cached pages, so retained roots directly shrink the cache that the way phase
depends on. And the roots are populated by the prescan, which runs first, and
not read until the relation phase, which runs last -- peak residency coincides
exactly with the phases that most need cache, holding data nothing will touch
for another hour.

Not the problem: member way linework is already fully on disk in
`RelationWayStore`, mmapped and shared across topology workers. Only root
metadata stayed in RAM.

**Implemented shape.** `BasePrescan.start_offset` proves the dependency scan
covers the complete relation tail, but production retains only its sorted,
deduplicated way-ID set. The normal forward reader is no longer stopped at the
first relation: it freezes the node/relation-way stores and continues through
the same owned block and all later blocks, rebuilding selected roots in bounded
chunks. That avoids both an all-root heap and a third tail read. No root spool
or new on-disk format is needed. The `OwnedInlineRow::from_relation` versus
`from_selected_relation` missing-user mismatch was fixed and has an integration
assertion: both selected and ordinary rows encode absent users as non-null empty
strings.

Free win already applied: `required_way_ids` held ~512 MB with ~254 MB pure
slack, because `dedup()` moves the length but never the capacity.

**Verification completed.**
`relation_topology_output_bytes_do_not_depend_on_workers`
(`tests/geometry_pipeline.rs`) now writes 20,000 interleaved rows: 10,000 real
multipolygon roots and 10,000 ordinary relations. It crosses 78 fixed chunks,
forces more than one relation Parquet file, asserts the exact ascending ID
sequence, and compares one-worker and eight-worker datasets byte for byte. The
small fixture separately checks a valid root, a dangling selected root, and an
ordinary relation plus topology-row/null-row telemetry.

## Writer pipeline plus per-way encode: way phase -81% (2026-08-12)

Two changes measured together on Poland, same 6G cgroup harness.

**Writer pipeline.** `AsyncArrowWriter::write` is async in name only: parquet
59.1 runs Arrow leaf encoding, page assembly, statistics, and zstd compression
synchronously inside it, then awaits only to push serialized bytes. All of that
sat on the single ordered driver future. Each finished batch now goes to a
blocking task with the writer *moved* into it, exactly one encode in flight.
Depth one is load-bearing: rotation is decided from `bytes_written() +
in_progress_size()` after a batch lands, so a second concurrent batch could
have its rotation decided before an earlier one was written, moving file
boundaries.

**Per-way encode.** The fan-out unit moved from one ref to one way, so WKB
serialization, the polygonal tag scan, the i128 winding shoelace, and the
bounds pass came off the driver too. Previously each block alternated between a
parallel phase stalled on faults with cores idle and a sequential phase CPU-busy
with the drive idle; fusing them lets encode CPU cover the stalls.

| config | wall | CPU | faults | node | way |
|---|---:|---:|---:|---:|---:|
| baseline (start of day) | 912.9s | 368s | 3,498,030 | 172.6s | 739.9s |
| parallel resolve only | 347.0s | 402s | 3,292,738 | -- | 189.4s |
| final, sequential | 783.9s | 370s | 3,991,156 | 106.2s | 677.2s |
| **final, parallel** | **258.8s** | 426s | 4,868,038 | 120.9s | **137.5s** |
| final, parallel, uncapped | 198.7s | 359s | 287,968 | 105.6s | 92.6s |

**Way phase -81.4%, wall -71.6%.**

Three things worth carrying forward:

**Fault count and stall time have fully decoupled.** The winning configuration
takes **39% more** major faults than the baseline it beats by 72% of wall.
Combined with the earlier `par+pf` result -- fewest faults of any config, 2.2x
slower than the best -- fault count is now demonstrated twice to be the wrong
objective. Tune on time.

**The node-phase gain is mostly the writer; the original planet-transfer
conclusion became obsolete.** Sequential node phase fell 172.6s -> 106.2s
(-38.5%) with per-way encode inactive, so that is the writer pipeline plus the
shard fsync removal. This benchmark was recorded while the planned planet run
still used `overture-base`, where nearly every node would have been filtered
and the writer would have been idle. The production consolidation later
removed that profile. The closure run below emits all 10.779B planet nodes and
spends 52.2 seconds of its node phase waiting for node encodes, so the premise
behind the old transfer conclusion no longer applies.

**Parallel resolve should default on.** Uncapped, with the index resident and
287,968 faults, the way phase is still 92.6s against 244.5s sequential. That is
CPU parallelism from per-way encode, not fault overlap, so it pays in both
regimes. (The sequential uncapped figure predates the writer pipeline, so it
mixes two changes; direction is unambiguous, split is not.)

**Still serial.** CPU 426s against a 258.8s wall is 1.65 cores of ~20. The
ordered driver remains the shape of the problem.

## Node-only bounded column encoding and one production lane (2026-08-13)

The follow-up split Parquet's wide inline row group by top-level Arrow field.
Encoding those fields concurrently was a clear node-phase win: driver wait fell
from roughly 48-50 seconds to 1-2 seconds, and measured node time improved
17-24% under the 6 GiB Poland cap and 52% uncapped. Enabling the same fan-out
for ways was neutral uncapped and 5-30% slower under the cap because concurrent
encoder buffers displaced mmap node-index pages. The production choice is
therefore node-only fan-out; way and relation Parquet encode remain width one.

Width four matched wider trials because the heaviest field dominates. The
writer now groups fields into at most four Tokio blocking lanes, caps the whole
runtime blocking pool at `--worker-threads`, and uses one lane when the worker
limit is one. The integration determinism fixture compares those serial and
parallel paths byte-for-byte while forcing both row-group boundaries and file
rotation. A lower-level oracle also compares widths one and four directly with
Arrow's stock `AsyncArrowWriter` across a batch that splits row groups.

The same consolidation removed experimental choices from the production
binary. `osm-pbf-geometry` now always emits complete inline node, way, and
relation rows and always uses the measured parallel way implementation. The
sidecar layout, Overture Base feature profile, sorted-ref prefetch, serial-way
switch, dependency-only report, and node-index-only report are no longer CLI
branches. Their modules and measurements remain available as
benchmark/reference material. Sparse versus mmap-rank, the relation-topology
enhancement, and the real memory, scratch, compression, decode, and
file-shaping controls remain.

A final controlled Poland run before enabling the bounded relation suffix used
the same 6 GiB/no-swap systemd scope, mmap-rank index, 12 workers, decode width
8, and default batch/file sizes as the executor experiments. It completed in
239.64 seconds (239.22 seconds internal), with a 4,968,644 KiB peak RSS,
3,760,467 major faults, a 89.42-second node phase, and a 149.80-second way
phase. The 16 GiB node/way output hash remained
`af6327df0c893800d6f9afcd1cae7f843d0e3fbf9ac0dcc6a103000b33482634`.
Against the all-partition Tokio sample it was 14.6% faster with 34% fewer major
faults and roughly 10% lower RSS; against the width-four all-partition Rayon
sample it was 6.3% faster with 14.4% fewer faults and 8.8% lower RSS. This
closes the node-only writer choice rather than merely selecting it from a noisy
uncapped run.

## One geometry pool, deliberately separate from Tokio (2026-08-13; superseded below)

The remaining executor split was measured before attempting another
unification. Two release binaries kept Tokio at 12 runtime/blocking threads and
changed only the synchronous geometry pool from one to 12 workers. On two
ABBA-style warm Maine samples, widening the geometry pool changed the way phase
from a 3.375-second mean to 3.313 seconds (-1.8%) and total time from 9.026 to
8.990 seconds (-0.4%). It cost about one extra CPU-second and doubled voluntary
context switches. Maine is a resident sparse-index/writer-heavy workload, so
this is evidence that pool overhead is small there, not evidence that the
parallel path is unnecessary.

The mixed relation fixture isolates the other pool consumer: 10,000 real
topology roots interleaved with 10,000 ordinary rows, identical 12-thread Tokio
configuration, two samples per width. Twelve geometry workers reduced mean
relation time from 55.1 ms to 38.8 ms (-29.5%) and total time from 118.2 ms to
104.0 ms (-12.0%). Outputs were byte-identical. More importantly, the capped
Poland mmap-rank measurements above already show that parallel random lookups
and per-way encoding are load-bearing at production scale; serializing that
work is not viable.

Rayon and Tokio also own different data shapes here. Decode and Parquet jobs
move owned blobs or row groups into Tokio's `'static` blocking tasks. Way
resolution and topology are indexed fork/join operations over borrowed decoded
blocks, mutable positional buffers, and frozen mmap views. Moving those jobs to
Tokio would first require copying/owning the block projections or a larger Arc
refactor, increasing the capped path's working set merely to exchange one
scheduler for another. No measurement justifies that change. The production
consolidation instead reuses one explicitly sized Rayon pool for both sequential
geometry phases, reports its width separately in telemetry, and keeps the
Tokio blocking pool bounded at the same configured width.

## Production-complete topology closure (2026-08-13)

Revision `6f2cf5e` was exercised first on the Poland bbox and then on the full
2026-08-03 planet. Both runs used the now-single production surface: complete
inline node, way, and relation rows, node-only width-four Parquet column
encoding, the parallel way implementation, mmap-rank, and relation topology.
Both used 12 workers, decode width eight, zstd level three, 64 MiB record
batches, and 500 MiB target files.

The capped Poland closure ran with `MemoryMax=6G`, swap disabled, and the same
local input used by the earlier experiments. It completed in 207.15 seconds
internally (207.51 seconds externally), with a 4,934,008 KiB process peak RSS,
zero swaps, and a 6 GiB cgroup peak including mmap/page cache. The complete
phase split was 17.04 seconds of dependency prescan, 57.86 seconds for nodes,
88.20 seconds for ways, and 44.05 seconds for relations. It emitted all
340,508,438 nodes, 44,495,932 ways, and 542,661 relations. Of 349,615 selected
topology roots, 348,435 produced geometry; the other 1,180 reconcile exactly to
1,127 unclosed-linework and 53 no-closed-ring outcomes. The 9,873 missing
required ways are outside this bbox extract and remain explicit in telemetry.
All 35 files carry GeoParquet metadata, relation IDs are unique, and the
node-plus-way byte hash remains
`af6327df0c893800d6f9afcd1cae7f843d0e3fbf9ac0dcc6a103000b33482634`.

The planet canary read the 94,197,298,196-byte PBF from local SSD, wrote to a
separate HDD, and ran under `MemoryMax=48G` with swap disabled. It completed
successfully in 9,233.15 seconds (2:33:53):

| phase | wall | input rows | emitted rows |
|---|---:|---:|---:|
| relation dependency prescan | 0:23 | 9,023,168 selected roots | -- |
| node index and write | 23:51 | 10,779,418,287 | 10,779,418,287 |
| way lookup and write | 59:55 | 1,208,776,747 | 1,208,776,747 |
| relation topology and write | 1:09:44 | 14,609,866 | 14,609,866 |

`/usr/bin/time` reported 16,202.60 user seconds, 2,400.98 system seconds,
201% average CPU, 32,564,888 KiB maximum process RSS, and no swap. The observed
cgroup peak was 39,973,892,096 bytes (37.23 GiB), comfortably below the 48 GiB
cap, with no cgroup OOM/high/max events. The mmap-rank node index was 82.07 GiB;
the disk-backed relation-way store retained all 38,416,025 required ways in
12.07 GiB. Both temporary stores removed their run directories on success.

The way phase resolved 12,845,276,209 refs with no missing nodes and captured
every required relation-member way. Its 59:55 result is roughly 4.1x faster
than the old serial-way planet projection. Writer wait was not the remaining
bottleneck: the node, way, and relation ordered drivers waited 52.2, 14.0, and
0.34 seconds respectively for encodes.

All 14,609,866 relation IDs were scanned and are distinct. The 9,023,168
selected roots produced 9,015,650 non-null geometries. Their 7,518 nulls
reconcile to 3,384 unclosed-linework outcomes, 4,103 no-closed-ring outcomes,
and 31 cases where assembled rings reached i-overlay but yielded no geometry.
The other 5,586,698 null geometries are the deliberately raw, unselected
relations. No selected relation was missing a member-way geometry. The slowest
root, relation 6,535,292 (Tongass National Forest), took 23.47 seconds but is a
legitimate outlier: 27,528 member ways become an 18,344-polygon, 1,913,905-point,
30.9 MB WKB multipolygon.

The final 511.44 GiB (549.15 GB) dataset contains 1,023 Parquet files: 549 node
files with 10,779,418,287 rows, 423 way files with 1,208,776,747 rows, and 51 relation
files with 14,609,866 rows. Every file has GeoParquet metadata. A full scan of
the relation geometry column reproduced exactly 9,015,650 non-null and
5,594,216 null rows. The run logs and phase JSON remain under
`/mnt/scratch/osm-planet-canary-20260813-6f2cf5e`; the validated output remains
under `/mnt/12tb-wd/osm-planet-canary-20260813-6f2cf5e-output`.

This closes the node-only writer choice, the parallel-way default, and the
bounded relation stream. The executor conclusion made from this run was
subsequently revisited: Rayon can accept the already-owned decode and Parquet
jobs as well as borrowed fork/join work, so keeping N-wide CPU capacity in both
Tokio and Rayon was not required. The shared-executor result is recorded below.

The next production-surface change should make relation topology unconditional
and remove the raw-only relation branch and `--relation-topology` decision. The
only reason to retain that semantic fork was uncertainty about full-planet
feasibility; this run removes it. Keep sparse versus mmap-rank and the resource
and file-shaping controls because they represent real workload or deployment
differences, not alternate dataset semantics.

After that collapse, instrument the now-dominant relation phase before changing
its algorithm: report lookup/decode, ring-assembly, overlay/WKB, and
phase-scoped CPU/fault/I/O time, and add an explicit overlay-empty null counter
for the 31 cases above. Those measurements can decide between a larger or
depth-two bounded topology chunk, relation-store lookup work, and overlay
changes. A direct object-store canary is the remaining deployment validation,
but it should follow rather than drive the local geometry algorithm.

## One shared geometry CPU executor (2026-08-13)

The split-pool conclusion above answered the wrong question. Borrowed way and
relation data does require Rayon-style scoped fork/join, but owned PBF blobs and
Parquet column groups do not require Tokio's blocking pool. A dedicated Rayon
pool can run both shapes: `install` for borrowed work and `spawn_fifo` plus a
oneshot result for owned work.

Production now creates one `CpuExecutor` at `--worker-threads=N`. Forward and
relation-prescan PBF decode, Parquet page assembly/Zstd, way lookup/encoding,
and relation topology all use those same N Rayon workers. The CLI hosts a
single-thread Tokio reactor and the ordered coordinator inside one of those
workers with `ThreadPool::install`; the remaining N-1 workers accept owned
decode/Parquet jobs while nested fork/join can still expand across all N.
Tokio retains two blocking helpers for object-store filesystem and DNS
internals, but geometry-owned CPU jobs never use that blocking pool.

`--worker-threads` therefore includes the ordered coordinator and is the hard
width of the geometry CPU executor. Tokio does not create a separate scheduler
thread. Object-store blocking-I/O helpers still exist outside the CPU budget;
they wait on files/DNS and are not an alternate geometry compute pool.

Telemetry reports the Tokio widths, CPU width, peak concurrently running owned
jobs, and aggregate task count/queue/run time for decode and Parquet. A contract
test runs borrowed fork/join and owned jobs together and verifies that both use
only the configured `geometry-cpu-*` worker set. Existing determinism tests still
compare output across worker/decode widths and Parquet lane widths.

The first Maine ABBA isolated scheduler consolidation while leaving the
relation prescan sequential. Dual pools averaged 13.748 seconds internally;
the shared pool averaged 13.695 seconds (-0.4%) and 26.73 versus 27.31 user CPU
seconds (-2.1%). The output trees were byte-identical. Closing the remaining
contract gap then put relation-prescan decode on the shared executor too. Two
warm final runs averaged 0.591 seconds for the prescan versus 1.467 seconds in
the dual-pool pair (-59.7%), and 12.773 seconds total (-7.1%). Total CPU was
roughly flat (+0.9% user plus system): the gain is decompression parallelism,
not less work.

The production-shaped Poland scheduler A/B ran consecutively under the same
6 GiB/no-swap scope, with mmap-rank, 12 workers, decode width eight, and
relation topology:

| executor | prescan | node | way | relation | total | user CPU | max RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| dual CPU pools | 18.811s | 61.652s | 88.840s | 44.486s | 213.798s | 430.91s | 4,955,480 KiB |
| one shared CPU pool | 18.289s | 59.994s | 87.371s | 44.443s | 210.108s | 420.76s | 4,962,684 KiB |

That is -1.7% wall and -2.4% user CPU with effectively unchanged RSS. The
shared run accumulated only 5.29 seconds of queue wait across 48,195 decode
jobs (0.110 ms/job) and 0.71 seconds across 5,718 Parquet jobs (0.124 ms/job),
so sharing did not create a material queue. A later final-binary Poland run put
the prescan at 9.042 seconds, but its node/way input was cold after a 32 GiB
bytewise output comparison, so its total is not a valid A/B. It is useful only
as a transfer check for the prescan direction. Both the scheduler-only and
final output trees compared byte-for-byte with the dual-pool output, including
all 340,508,438 nodes, 44,495,932 ways, and 542,661 relations.

### Performance levers left open

The shared-executor work exposed or confirmed these next targets:

1. **Measure the relation phase before changing its chunking.** Planet relations
   remain the dominant 69:44 phase. Split lookup/coordinate decode, ring
   assembly, overlay, and WKB time; add the missing overlay-empty counter; and
   record phase-scoped faults/I/O. That decides whether larger chunks help hide
   stragglers or merely raise WKB memory.
2. **Remove a full relation-linework copy and redundant indexing.**
   `build_relation_geometry` decodes every member way into a
   `HashMap<i64, Vec<CoordinateE7>>`; `assemble_relation_rings` then copies every
   line again with `to_vec`, re-sorts member positions, and re-deduplicates IDs
   that `SelectedRelation::from_relation` already ordered and deduplicated. An
   owned, prefiltered assembly entry point can remove the second coordinate
   copy plus one hash map/set and sort while preserving the generic oracle API.
3. **Stop allocating a coordinate vector per ordinary way.** The parallel way
   path resolves into a fresh `Vec`, then allocates WKB, for every one of the
   planet's 1.209 billion ways. A per-worker scratch vector or a two-pass encoder
   over the resolved slice can eliminate the coordinate allocation for the
   overwhelming majority of ways; only relation-member ways need retained
   coordinates. A per-block packed WKB arena could also replace one WKB heap
   allocation per way.
4. **Instrument the ordered Arrow-row coordinator.** Raw tag/string/list append
   and batch finalization remain on the driver by design and can overlap the N
   workers, so they are the main CPU work not represented by executor task
   telemetry. Measure append versus `finish`/batch assembly before adding
   reserve hints, builder reuse, or a more invasive row-construction pipeline.
5. **Validate direct object-store output.** The fixed Tokio I/O widths and
   object-store buffering have now been separated from CPU scheduling, but the
   full production result is still local-disk evidence. An S3 canary should
   check upload concurrency, backpressure, retries, and whether the single
   reactor remains sufficient before making that constant configurable.

## Runtime boundary and performance-lever closure (2026-08-13)

The remaining production semantic fork is gone. Relation dependency prescan,
relation-way scratch capture, and depth-zero topology now always run; the
`--relation-topology` flag and raw-only relation writer branch were removed.
The scratch parent is therefore required. Sparse versus mmap-rank remains a
deployment/resource choice, not a dataset-semantics choice.

Rayon is the sole geometry CPU executor. A naive switch from Tokio's two-thread
runtime to `new_current_thread` regressed an otherwise identical Maine ABBA by
7.5% because the driver could enter long synchronous sections before the
spawned writer was first polled. The production fix is an explicit first-poll
handshake for each writer batch plus a yield at decoded-block boundaries. The
CLI now runs that one-thread Tokio reactor/coordinator inside one ordinary
Rayon worker using `ThreadPool::install`. That avoids both a second scheduler
thread and Rayon's registry-leaking `use_current_thread` mode: coordinator,
decode, Parquet, ways, and relations all share the configured N workers.

Two warm Maine A/B pairs against the prior two-thread Tokio/N-worker model were
noise-equivalent: the prior model averaged 12.566 seconds internally and the
single-reactor model 12.617 seconds (+0.4%). Output trees were byte-identical.
The new model's peak owned tasks was 11 at `--worker-threads=12`, direct evidence
that the active coordinator consumes the twelfth slot. Writer spawn-to-first-
poll maxima fell from roughly 100-220 microseconds to 3-9 microseconds. Tokio's
two object-store blocking helpers remain outside this CPU width because local
files have no portable async API; they are I/O waiters, not a compute pool.

Poland made the accounting tradeoff visible where Maine did not. A production-
shaped A-B-A compared the strict 12-worker model with the previous two-reactor-
thread plus 12-Rayon-worker model, which could execute 13 geometry/coordinator
CPU threads despite `--worker-threads=12`:

| runtime ownership | prescan | node | way | relation | internal total | external total | CPU | max RSS |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| prior effective N+1 | 7.469s | 51.374s | 78.816s | 31.578s | 169.239s | 169.60s | 440.83s | 6.37 GiB |
| strict N, two-run mean | 6.723s | 60.256s | 80.242s | 31.674s | 178.900s | 179.29s | 440.04s | 6.34 GiB |

Strict accounting is 5.7% slower in wall time, while CPU is down 0.2% and RSS
is down 0.4%. Almost all of the wall difference is the node phase (+17.3%);
way is +1.8% and relation is +0.3%. Phase CPU remains effectively unchanged,
so the strict model is not doing more work: the ordered coordinator now
correctly occupies one of the 12 slots while node decode and Parquet compete
for the other 11. Both strict samples emitted byte-identical output to the
prior model, and peak owned work was exactly 11. The strict model remains the
production choice because the configured worker count is now a truthful
resource contract rather than a throughput hint with a hidden extra CPU.

No additional concurrency dependency improves this boundary today.
`tokio-rayon` implements the same Rayon-spawn/oneshot bridge already provided
by `CpuExecutor`, but without this pipeline's class telemetry and error
context. Crossbeam's bounded MPMC channels would become useful if local and
cloud output were deliberately split behind a long-lived I/O actor; adding
that actor now would duplicate the object-store path without addressing a
measured bottleneck. Direct `std::thread` workers would recreate a subset of
Rayon's scheduling, and an io_uring runtime would require a separate Linux-
specific local-file implementation while leaving S3 on the existing async
stack. Keep these as future architectural options, not production dependencies.

The four local performance levers above are now implemented:

1. Relation telemetry separates lookup/decode, greedy assembly, and
   overlay/WKB aggregate worker time; bounded-chunk build, ordered write, and
   relation snapshot wall time; overlay-empty outcomes; and phase-scoped
   process CPU, I/O bytes, and Linux major faults.
2. Production relation assembly consumes decoded owned coordinate vectors
   directly. It no longer builds a temporary hash map, clones every line,
   sorts positions, or repeats deduplication already performed by the selected
   relation snapshot. The general callback API remains as the test oracle.
3. Ordinary ways now scan the resolved-ref slice twice and allocate only the
   final WKB. Only direct relation-member ways retain a coordinate vector for
   the scratch store (plus the single mixed node/way transition block).
4. Per-partition writer telemetry now separates sampled Arrow row append,
   batch finish/assembly, spawn-to-first-poll delay, Parquet encode, serial row
   group assembly, object-store drain, commit, driver-visible backpressure,
   close, and encoder memory. These spans overlap and are deliberately not
   presented as additive phase components.

The combined allocation changes preserved byte identity against the prior
shared-executor binary on Maine. A two-run ABBA averaged 13.02 seconds before
and 12.87 seconds after (-1.1%), with user CPU down 0.7% and peak RSS down about
4%. The phase telemetry then exposed a bounded-chunk barrier around long-tail
relations. Raising the relation window from 256 to 1,024 rows reduced Maine's
three-run mean relation phase from 3.37 to 2.78 seconds (-17.2%) and total wall
from 12.98 to 12.78 seconds (-1.5%), with effectively unchanged CPU and RSS.
All 15,791 relation IDs and nullable WKB values matched exactly; physical
Parquet bytes changed because the larger window changes deterministic batch
boundaries.

A cold production-shaped Poland confirmation emitted the known 340,508,438
nodes, 44,495,932 ways, and 542,661 relations. Its node and way phases are not a
valid warm A/B, but relation topology completed in 31.686 seconds versus 44.443
seconds in the prior shared-executor run (-28.7%). Of 86.72 process CPU-seconds
in that phase, aggregate worker time was 72.67 seconds in overlay/WKB, 1.09 in
ring assembly, and 0.56 in relation-store lookup/decode; chunk-build wall was
28.05 of 31.69 seconds. This makes overlay scheduling/algorithm work the next
relation priority. Relation row conversion and lookup indexing are no longer
credible first-order targets.

The same Poland telemetry shows the next whole-pipeline priority: the way phase
spent 32.88 seconds in parallel ref lookup/root encoding, 61.24 seconds in the
ordered coordinator, and 26.43 seconds of that coordinator wall waiting for a
writer whose Parquet jobs accumulated 74.76 seconds. Before changing geometry
again, investigate the wide Arrow/Parquet way path: builder reserve/reuse,
nested-column encoding balance, and row-group memory. Direct S3 validation is
the only item above intentionally deferred.

The strict worker-budget Poland A-B-A refines that order. First recover node
decode/coordinator/Parquet overlap without adding capacity outside N; the node
phase alone accounts for nearly all of the strict-budget wall cost. Second,
keep the way Arrow/Parquet investigation: the final strict samples still spent
37.78-42.81 seconds of ordered-driver time waiting for a writer whose encode
span was about 75 seconds. Third, attack relation overlay scheduling and its
long tail; owned assembly and lookup are now sub-second aggregate components.
The deferred direct-S3 canary remains fourth.

### Same-input QuackOSM product comparison

The earlier QuackOSM result used a smaller Geofabrik Poland file and was not a
useful current throughput comparison. A fresh run used the exact
3,466,217,929-byte `poland-bbox.osm.pbf` above and genuinely pinned QuackOSM
0.18.1 source revision `70220ab`. Both tools received 12 CPU workers, zstd
level three, source-order/unsorted feature output, and warm local input.
QuackOSM used 100,000-row Parquet groups and a 24 GB DuckDB memory limit; Rust
used 64 MiB Arrow batches, its default file-bounded row groups, the complete
production contract, and the strict total-12-worker runtime.

| product | published rows | wall | CPU | max RSS | final output | peak scratch |
|---|---:|---:|---:|---:|---:|---:|
| complete raw rows + geometry | 385,547,031 | **176.99s** | **438.84s** | **6.50 GiB** | ~17.99 GB | **5.006 GB** |
| QuackOSM tagged features | 58,957,092 | 407.51s | 3,270.56s | 17.83 GiB | 7.235 GB | 56.032 GB |

QuackOSM emitted 14,927,309 tagged nodes, 43,681,860 tagged ways, and 347,923
tagged relations. Its schema is `feature_id`, tags map, and finished geometry;
untagged dependency objects are consumed but not published. Rust emitted every
340,508,438 node, 44,495,932 way, and 542,661 relation with the raw OSM columns,
refs/members, metadata, nullable geometry, and non-point bbox. Consequently
this is an architecture/product comparison, not output parity or a geometry-
correctness result.

Even with 6.54 times fewer result rows, QuackOSM took 2.30 times the wall time,
7.45 times the CPU, 2.74 times the process RSS, and 11.2 times the scratch.
It hit its configured memory limit at the initial and 16-million-way grouping
sizes, successfully retried filtered ways at four million rows per group, then
retried required relation ways at one million. Peak scratch was sampled once
per second as allocated filesystem blocks and excludes the final output file.
The Rust scratch number is the simultaneous mmap-rank node index plus frozen
relation-way store reported by the pipeline itself.

For capacity planning, Rust therefore needs approximately 5.01 GB (4.66 GiB)
of transient local space beyond its output. If the 3.47 GB input must also be
staged on that filesystem, budget 8.47 GB beyond output; the configured 128
GiB scratch limits are ceilings, not preallocations. Local object-store writes
stage only the active object before rename rather than duplicating the whole
output tree. The unique node/relation run children are removed after successful
telemetry unless their respective keep flags are set.

## Partition-aware Arrow, measured Parquet balance, and sliding topology

The next four optimizations were implemented together on 2026-08-13, while
retaining the strict 12-worker CPU contract:

1. `OSMArrowBuilder::for_partition` no longer appends values that are
   structurally impossible in a Hive partition. Node batches synthesize empty
   `nds` and `members`; way batches synthesize null `lat`/`lon` and empty
   `members`; relation batches synthesize null `lat`/`lon` and empty `nds`.
   Tests compare every Arrow `ArrayData`, schema metadata, reuse across
   multiple `finish` calls, and exact Parquet bytes against the generic
   builder.
2. The Parquet writer now reports encode CPU, close CPU, peak encoder memory,
   and peak encoded-size estimate for each of the 14 top-level fields. Node
   batches still use only four jobs, but fields are sorted by the preceding
   batch's measured CPU cost and greedily packed into the lightest bundle.
   This removes the fixed round-robin tail without increasing the worker
   budget or task count. A stable first-batch seed is replaced by measurements
   after every encode.
3. Decode and Parquet admission were measured as one shared-Rayon-pool
   configuration problem rather than as independent thread pools. Production
   remains decode width eight and node Parquet width four; neither a second
   scheduler nor hidden workers were added.
4. Relation topology now uses a bounded 1,024-row sliding reorder window.
   Each selected root is admitted individually; completion behind an early
   straggler continues, while emission remains strictly source/ID ordered.
   Raw relation rows occupy their exact ordinal in the same queue. Width one
   runs inline, worker panics become ordinary pipeline errors, and every live
   result is drained before mmap cleanup on an error path.

The first per-field Poland profile made the imbalance concrete. Node encode
worker CPU was led by `geometry` (27.56s), `lat` (15.28s), `lon` (15.05s),
`user` (8.09s), and `tags` (8.06s). Way encode was led by `geometry` (34.62s),
`nds` (13.11s), `tags` (11.29s), and `bbox` (7.14s). These are overlapping
worker-CPU sums, not exclusive wall phases. Per-field timers run only once per
batch/field, not in the row append loop.

On Maine, the measured-cost four-bundle encoder produced byte-identical node,
way, and relation files and reduced two warm internal totals to 12.195s and
12.184s (12.190s mean), versus 12.474s for the immediately preceding sliding-
relation build (-2.3%). The node encode span fell from 2.196s to a 2.118s mean.
The sliding relation scheduler itself improved the relation phase from a
2.785s fixed-1,024-barrier mean to 2.519s (-9.5%), oldest-result wait from
2.374s to 2.047s (-13.8%), and total wall by 1.8%. Its peak pending count was
exactly 1,024 and repeated outputs were physically byte-identical.

### Poland decode/column-width matrix

The full matrix used the exact Poland input, mmap-rank, 12 total CPU workers,
64 MiB batches, zstd 3, and one output tree at a time. Values below are external
wall seconds. The host showed material writeback and mmap-fault service
variance across sequential 18 GB output trees; the raw factorial is retained
as a diagnostic rather than treated as a precision ranking.

| node Parquet jobs | decode 4 | decode 8 | decode 12 |
|---:|---:|---:|---:|
| 2 | 191.71s | 172.19s | 184.37s |
| 4 | 217.50s | **164.31s** | 171.51s |
| 6 | 205.90s | 163.50s | 170.26s |

The mechanism is clearer than the noisy totals. At decode eight, width two
left 7.55s of node-writer backpressure and took 50.51s in node encode; width
four left 0.24s and took 32.89s. A paired width-six repeat took 171.02s after
its 163.50s sample, submitted 8,387 Parquet jobs instead of 5,717, and used
about six more node-phase CPU-seconds in the direct pair. It therefore showed
no repeatable production gain over width four. At width four, a synced decode-
12 repeat took 171.51s and 444.56 CPU-seconds versus decode eight's 164.31s and
434.27 CPU-seconds, despite fewer way mmap faults. Decode eight remains the
measured admission point.

One further width-four/decode-eight repeat encountered a whole-host slowdown:
197.67s external, 459.29 CPU-seconds, with node and way phase CPU both elevated.
It is preserved in the raw records rather than silently averaged into a config
claim. This is why the chosen sample is described as the clean representative,
not a low-variance population estimate.

Against the previous clean strict-budget sample, that representative comparison
is:

| measurement | previous | current clean representative | change |
|---|---:|---:|---:|
| external wall | 176.99s | **164.31s** | -7.2% |
| process CPU | 438.84s | **434.27s** | -1.0% |
| max RSS | 6.50 GiB | **6.21 GiB** | -4.4% |
| internal total | 176.607s | **163.922s** | -7.2% |
| node phase | 57.391s | **49.195s** | -14.3% |
| relation phase | 31.846s | **25.687s** | -19.3% |
| node writer encode span | 41.059s | **32.894s** | -19.9% |

The current run emitted the known 385,547,031 rows into 35 files totaling
17,990,628,111 bytes. Every zstd-3 matrix cell had the same file paths and byte
sizes; the Maine A/B additionally checked every file SHA-256. Compact matrix
JSON, `time -v` records, logs, and manifests are retained under
`/tmp/geometry-pol-dw-matrix-20260813`; all large output trees were deleted.

Zstd level one was also tested on the winning admission configuration. It cut
CPU from 434.27s to 393.28s (-9.4%) and way-writer backpressure from 39.53s to
11.69s, but output grew from 17,990,628,111 to 19,158,202,133 bytes (+6.5%),
way mmap faults rose from 364,314 to 429,046, and external wall regressed from
164.31s to 184.11s. On this mmap-rank/storage shape, zstd 3 remains the better
end-to-end default.

The field profile also sharpens the next local experiment. Way `geometry` is a
single 34.6-CPU-second, roughly 205 MiB encoder and therefore cannot benefit
from top-level field repacking. The most promising bounded test is a second way
field lane paired with a 32 MiB batch, measuring whether halving the geometry
working set avoids the page-fault regression seen in earlier indiscriminate
widening. A geometry-only zstd-1 column override is another narrower test: it
may retain most of the codec CPU reduction without making every column larger.
Relation overlay/WKB remains the dominant relation algorithm cost. The direct
S3 canary is still deliberately outstanding.

### Same-input Osmium geometry baseline

Osmium 1.16.0 was run against the same 3,466,217,929-byte Poland PBF as an
independent C++ geometry reference. The core command was:

```bash
TMPDIR=/tmp/osmium-poland-geometry-baseline-20260813/scratch \
LC_ALL=C osmium export --verbose --no-progress \
  --output-format=pg --add-unique-id=type_id --index-type=flex_mem \
  bench/data/poland-bbox.osm.pbf | wc -l
```

The second Poland run added `--keep-untagged`. `time -v` wrapped `osmium`; the
shell used `pipefail`, and every status was zero.

| product/run | streamed rows | wall | CPU | max RSS | local scratch |
|---|---:|---:|---:|---:|---:|
| Rust complete Parquet, current clean sample | 385,547,031 | **164.31s** | 434.27s | **6.21 GiB** | 5.006 GB |
| Osmium tagged export | 91,346,946 | 200.02s | **287.74s** | 8.36 GiB | 0 |
| Osmium `--keep-untagged` | 417,027,685 | 258.74s | 343.14s | 8.38 GiB | 0 |

This is intentionally not labeled output parity. Osmium streamed PostgreSQL
text containing hex WKB and JSON tags into `wc`; it paid geometry and text
serialization/pipe transfer but no Parquet, zstd, durable output, or final
file size. Its default configuration can emit an eligible closed way as both a
line and an area. `--keep-untagged` retains valid node/way features but still
does not publish ordinary relations. Invalid geometries are omitted by default:
the tagged and keep-untagged runs reported 7,507 and 7,849 errors respectively.
Osmium's `flex_mem` index kept scratch empty, reported about 5,195 MBytes for
node locations, and reported internal peak memory of 13,911/13,975 MBytes;
those internal counters are not the same metric as OS max RSS. Both runs read
the PBF twice and averaged only about 1.3-1.4 CPU cores. Full raw records,
including the Maine validation run, remain in
`/tmp/osmium-poland-geometry-baseline-20260813`.

### Same-input osm2pgsql/PostGIS baseline

A Docker-only Flex import used pinned osm2pgsql 2.3.1, PostgreSQL 17.5, and
PostGIS 3.5.2 images on the same warm Poland PBF and shared 12-CPU set. It
published the same 385,547,031 source-object rows as Rust into three durable
tables containing automatic OSM id, JSONB tags, and nullable EPSG:4326
geometry. Spatial indexes and clustering were disabled, so this is geometry
construction plus durable heap/WAL ingestion, not a query-ready database.

| product/run | rows | wall | CPU | peak memory | retained product/work |
|---|---:|---:|---:|---:|---:|
| Rust complete GeoParquet | 385,547,031 | **164.31s** | **434.27s** | 6.21 GiB max RSS | 17.991 GB output + 5.006 GB scratch |
| osm2pgsql non-slim one-shot | 385,547,031 | 819.42s | 1,229.36s | **4.43 GiB combined working set** | 43.331 GB database / 50.40 GiB work tree |

The one-shot PostGIS load took 4.99 times the Rust wall and 2.83 times its CPU.
Its forced post-import checkpoint added 4.09 seconds. The 50.40 GiB tree
included a 10 GiB recycled WAL window; 34.51 GB of WAL was generated during
the load. Memory metrics are not identical: Rust reports process max RSS,
whereas osm2pgsql reports the simultaneous database-plus-importer cgroup
working set. Its peak anonymous-plus-shared memory was 4.02 GiB and total
cgroup memory including page cache was 15.30 GiB.

An updateable `--slim` probe was stopped after 64m01s. The input stage itself
had finished at 61m29s: nodes took 10m03s, ways 45m47s, and relations 5m39s;
update-index construction had only just begun. A dense 112.56 GB flat-node
file and retained middle pushed allocated work to 167.87 GiB before the stop.
This is a feasibility rejection, not a completed benchmark. It shows that
updateability is not a cheap switch for this globally-ID'd bbox extract and is
not a useful target-audience comparison to the complete Rust rebuild.

Exact image digests, configuration, geometry diagnostics, table/WAL sizes,
and the stopped slim probe are documented in
[`bench/osm2pgsql/RESULTS.md`](../osm2pgsql/RESULTS.md). The schemas and
geometry engines differ: the PostGIS table omits raw metadata, refs, members,
bbox, Parquet compression, and partitioning, while libosmium uses different
missing-member, ring, and validity/repair semantics. Treat this as a product-
architecture baseline, not a geometry correctness oracle.
