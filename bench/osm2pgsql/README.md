# Docker osm2pgsql/PostGIS geometry benchmark

This harness measures osm2pgsql 2.3.1 against PostgreSQL 17.5/PostGIS 3.5
without installing either tool on the host. Both images are pinned by digest.
The database and all retained work live under the supplied work directory,
which should normally be on `/mnt/scratch`.

```bash
bench/osm2pgsql/run.sh \
  --input bench/data/poland-bbox.osm.pbf \
  --work-dir /mnt/scratch/osm2pgsql-poland-oneshot \
  --mode oneshot \
  --workers 12 \
  --cpuset 0-11
```

`oneshot` uses osm2pgsql's non-slim in-memory middle. `slim` instead retains
the updateable PostgreSQL middle and a flat-node file. Slim's middle-table
indexes are built sequentially so concurrent 4 GiB maintenance-memory budgets
cannot exceed the PostgreSQL container limit:

```bash
bench/osm2pgsql/run.sh \
  --input bench/data/poland-bbox.osm.pbf \
  --work-dir /mnt/scratch/osm2pgsql-poland-slim \
  --mode slim \
  --workers 12 \
  --cpuset 0-11
```

The Flex configuration emits one row for every node, way, and relation,
including untagged objects. Rows contain the automatic OSM id, JSONB tags,
and nullable EPSG:4326 geometry. Way line-versus-polygon selection mirrors the
area-tag rules documented for `osm-pbf-geometry`; boundary and multipolygon
relations request osm2pgsql's multipolygon assembler, while ordinary relation
rows carry null geometry. Spatial indexes and geometry clustering are disabled.

This remains a benchmark comparison, not a schema-equivalence test. The Rust
output additionally retains raw metadata, way refs, relation members, bbox
coverings, Parquet compression, GeoParquet metadata, and deterministic file
partitioning. osm2pgsql writes an online database with JSONB tags and uses its
own libosmium geometry validity/repair semantics.

PostgreSQL follows osm2pgsql's published tuning guidance, scaled for this
64 GiB host. Durability remains enabled (`fsync=on`, `full_page_writes=on`);
image startup and database initialization are outside the timed import. The
input is read once immediately before timing to match the warm local-input
policy used by the headline Rust and comparison-tool measurements. Autovacuum
is disabled during the measured bulk create so it cannot begin a concurrent
heap scan; osm2pgsql's explicit final `ANALYZE` remains in the timed work.
Enable autovacuum before retaining a slim database for ongoing updates or
queries. Importer and database share one cpuset, so `0-11` provides a hard
combined 12-core ceiling even though PostgreSQL uses separate backend
processes.

The result directory contains:

- `summary.tsv`: wall time; combined importer+database CPU; peak anonymous plus
  shared memory, Docker-style working set, and total cgroup memory (including
  charged page cache); peak/final allocated work-directory bytes.
- `counts.tsv` and `geometry-types.tsv`: exact post-import row counts.
- `table-sizes.tsv`: output-relation and whole-database sizes;
  `all-table-sizes.tsv` also exposes retained slim-middle storage.
- `memory-samples.tsv`: one-second container cgroup samples.
- `indexes.tsv`: every user-table index, including the updateable middle in
  slim mode.
- `versions.tsv`, resolved Compose configuration, PostgreSQL settings, command,
  and complete importer/database logs.

The runner never deletes an existing non-empty work directory and leaves the
PostgreSQL data behind for inspection. Removing that retained directory is a
separate, explicit cleanup step.
