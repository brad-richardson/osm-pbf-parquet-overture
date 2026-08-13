//! Synthetic PBF generation for tests that need more data than the golden
//! fixtures carry — file rotation, for one, cannot be reached by a 650 byte
//! fixture at the smallest legal `--file-target-mb`.
//!
//! Output is written fresh into `CARGO_TARGET_TMPDIR` on every run, so no
//! binary fixture is committed and the size is a parameter rather than a
//! property of a checked-in file.

// Each integration-test file compiles this module as a separate crate and
// intentionally uses only the fixture builder relevant to that test.
#![allow(dead_code)]

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use osmpbf::osmformat::relation::MemberType;
use osmpbf::{fileformat, osmformat};
use protobuf::{EnumOrUnknown, Message};

/// Elements per `PrimitiveBlock`, matching what real PBF writers emit.
const NODES_PER_BLOCK: u64 = 8000;

/// Deterministic PRNG. Coordinates need genuine entropy: sequential values
/// would delta-encode to almost nothing, so a compressed run would not
/// reproduce the estimate-vs-actual size gap that file rotation depends on.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 16
    }
}

/// Writes `node_count` dense nodes with ids `1..=node_count` and pseudo-random
/// coordinates. Tags and metadata are omitted: `keys_vals` may be empty (the
/// decoder's tag loop simply yields nothing) and `DenseInfo` is optional.
///
/// Returns the path to the generated `.osm.pbf`.
pub fn write_dense_node_pbf(label: &str, node_count: u64) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{label}.osm.pbf"));
    let file = File::create(&path).expect("failed to create fixture");
    let mut out = BufWriter::new(file);

    write_blob(&mut out, "OSMHeader", header_block());
    let mut first_id = 1u64;
    while first_id <= node_count {
        let count = NODES_PER_BLOCK.min(node_count - first_id + 1);
        write_blob(&mut out, "OSMData", dense_block(first_id, count));
        first_id += count;
    }

    out.flush().expect("failed to flush fixture");
    path
}

/// Writes a tiny type-sorted dependency chain for the inline geometry binary:
/// four nodes, one open way, one closed forest way, and one relation.
pub fn write_geometry_pbf(label: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{label}.osm.pbf"));
    let file = File::create(&path).expect("failed to create fixture");
    let mut out = BufWriter::new(file);

    write_blob(&mut out, "OSMHeader", header_block());
    write_blob(&mut out, "OSMData", dense_block(1, 4));
    write_blob(&mut out, "OSMData", geometry_way_block());
    write_blob(&mut out, "OSMData", relation_barrier_block());
    out.flush().expect("failed to flush fixture");
    path
}

/// Writes the same shape as [`write_geometry_pbf`] but with enough nodes to
/// cross record-batch and output-file thresholds.
///
/// The small fixture fits in a single batch and a single file, so it cannot
/// observe batch or file rotation at all. Determinism tests need an input
/// where those boundaries actually occur, otherwise they pass vacuously.
pub fn write_large_geometry_pbf(label: &str, blocks: u64, nodes_per_block: u64) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{label}.osm.pbf"));
    let file = File::create(&path).expect("failed to create fixture");
    let mut out = BufWriter::new(file);

    write_blob(&mut out, "OSMHeader", header_block());
    // Ways reference node IDs 1-4, so the extra nodes follow them in ID order.
    write_blob(&mut out, "OSMData", dense_block(1, 4));
    for block in 0..blocks {
        write_blob(
            &mut out,
            "OSMData",
            dense_block(5 + block * nodes_per_block, nodes_per_block),
        );
    }
    write_blob(&mut out, "OSMData", geometry_way_block());
    // Several way blocks, so the way fan-out runs repeatedly and crosses block
    // boundaries rather than being one two-element batch.
    let max_node_id = 4 + blocks as i64 * nodes_per_block as i64;
    for way_block in 0..4i64 {
        write_blob(
            &mut out,
            "OSMData",
            many_ways_block(100 + way_block * 5_000, 5_000, max_node_id),
        );
    }
    write_blob(&mut out, "OSMData", relation_barrier_block());
    out.flush().expect("failed to flush fixture");
    path
}

/// Writes two selected Base multipolygon relations and one ordinary raw
/// relation over explicit square coordinates. Relation 100 closes from four
/// direct ways; relation 101 has only one open member and must therefore be
/// emitted with null geometry; relation 102 is not a topology root and proves
/// that the relation stream still preserves non-geometry rows.
pub fn write_relation_topology_pbf(label: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{label}.osm.pbf"));
    let file = File::create(&path).expect("failed to create fixture");
    let mut out = BufWriter::new(file);

    write_blob(&mut out, "OSMHeader", header_block());
    write_blob(&mut out, "OSMData", relation_topology_node_block());
    write_blob(&mut out, "OSMData", relation_topology_way_block());
    write_blob(&mut out, "OSMData", relation_topology_relation_block());
    out.flush().expect("failed to flush fixture");
    path
}

fn header_block() -> Vec<u8> {
    let mut block = osmformat::HeaderBlock::new();
    let mut bbox = osmformat::HeaderBBox::new();
    bbox.set_left(-180_000_000_000);
    bbox.set_right(180_000_000_000);
    bbox.set_top(-90_000_000_000);
    bbox.set_bottom(90_000_000_000);
    block.bbox = protobuf::MessageField::some(bbox);
    block.required_features.push("OsmSchema-V0.6".into());
    block.required_features.push("DenseNodes".into());
    block.optional_features.push("Sort.Type_then_ID".into());
    block
        .write_to_bytes()
        .expect("failed to encode HeaderBlock")
}

/// A way block dense enough to exercise the parallel way path.
///
/// The two-way block this replaces could not fail: a fan-out over two items in
/// one block never crosses a block boundary, never exercises the per-way cursor
/// against a filtered way, and never resolves a missing ref. This builds
/// `count` ways spanning several blocks' worth of node IDs, and deliberately
/// mixes the shapes the way branch distinguishes:
///
/// - untagged open ways (LineString)
/// - closed tagged ways (Polygon, which also forces CCW winding)
/// - ways whose refs are unresolvable, so `missing_way_refs` is non-zero
/// - degenerate ways of a single ref, which resolve to null geometry
fn many_ways_block(first_way_id: i64, count: i64, max_node_id: i64) -> Vec<u8> {
    let mut group = osmformat::PrimitiveGroup::new();
    for index in 0..count {
        let mut way = osmformat::Way::new();
        way.set_id(first_way_id + index);
        match index % 4 {
            0 => {
                // Open LineString over four real, widely separated nodes.
                let base = (index * 37) % (max_node_id - 8) + 1;
                way.refs.extend([base, 3, 5, 7]);
            }
            1 => {
                // Closed ring with a polygonal tag, so it becomes a Polygon.
                let base = (index * 53) % (max_node_id - 8) + 1;
                way.refs.extend([base, 2, 3, -5]);
                way.keys.push(1);
                way.vals.push(2);
            }
            2 => {
                // References node IDs beyond the fixture, so these are missing.
                way.refs.extend([max_node_id + 1000 + index, 1, 1]);
            }
            _ => {
                // Single ref: resolves to fewer than two points, so null.
                way.refs.push((index * 11) % (max_node_id - 1) + 1);
            }
        }
        group.ways.push(way);
    }

    let mut stringtable = osmformat::StringTable::new();
    stringtable.s.extend([
        Vec::new().into(),
        b"landuse".to_vec().into(),
        b"forest".to_vec().into(),
    ]);

    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block.write_to_bytes().expect("failed to encode way block")
}

fn geometry_way_block() -> Vec<u8> {
    let mut open = osmformat::Way::new();
    open.set_id(10);
    open.refs.extend([1, 1]); // node IDs 1, 2

    let mut polygon = osmformat::Way::new();
    polygon.set_id(11);
    polygon.refs.extend([1, 1, 1, 1, -3]); // node IDs 1, 2, 3, 4, 1
    polygon.keys.push(1);
    polygon.vals.push(2);

    let mut group = osmformat::PrimitiveGroup::new();
    group.ways.extend([open, polygon]);

    let mut stringtable = osmformat::StringTable::new();
    stringtable.s.extend([
        Vec::new().into(),
        b"landuse".to_vec().into(),
        b"forest".to_vec().into(),
    ]);

    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block
        .write_to_bytes()
        .expect("failed to encode way PrimitiveBlock")
}

/// Writes a relation-topology fixture large enough for the determinism test to
/// mean something.
///
/// The small relation fixture it complements cannot fail: with
/// `RELATION_TOPOLOGY_CHUNK_ROWS = 256` there is exactly one chunk, so
/// chunk ordering is unobservable. It passes against an implementation that
/// reverses chunk order or drops every chunk after the first.
///
/// This builds `relations` independent squares -- four nodes and four edge ways
/// each -- with one multipolygon and one ordinary relation per square, so ring
/// assembly does real work while selected and raw rows stay interleaved across
/// many chunk and output-file boundaries.
pub fn write_large_relation_topology_pbf(label: &str, relations: i64) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{label}.osm.pbf"));
    let file = File::create(&path).expect("failed to create fixture");
    let mut out = BufWriter::new(file);

    write_blob(&mut out, "OSMHeader", header_block());
    let per_block = 500i64;
    let mut start = 0i64;
    while start < relations {
        let end = (start + per_block).min(relations);
        write_blob(&mut out, "OSMData", square_node_block(start, end));
        start = end;
    }
    let mut start = 0i64;
    while start < relations {
        let end = (start + per_block).min(relations);
        write_blob(&mut out, "OSMData", square_way_block(start, end));
        start = end;
    }
    let mut start = 0i64;
    while start < relations {
        let end = (start + per_block).min(relations);
        write_blob(&mut out, "OSMData", square_relation_block(start, end));
        start = end;
    }
    out.flush().expect("failed to flush fixture");
    path
}

/// Four corner nodes per square, laid out on a grid so every relation has a
/// distinct geometry rather than a repeated one.
fn square_node_block(first: i64, end: i64) -> Vec<u8> {
    let mut group = osmformat::PrimitiveGroup::new();
    for square in first..end {
        let base = square * 4 + 1;
        let lon = (square % 1_000) * 20_000;
        let lat = (square / 1_000) * 20_000;
        for (offset, (dx, dy)) in [(0, 0), (10_000, 0), (10_000, 10_000), (0, 10_000)]
            .into_iter()
            .enumerate()
        {
            let mut node = osmformat::Node::new();
            node.set_id(base + offset as i64);
            node.set_lon(lon + dx);
            node.set_lat(lat + dy);
            group.nodes.push(node);
        }
    }

    let mut stringtable = osmformat::StringTable::new();
    stringtable.s.push(Vec::new().into());
    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block.set_granularity(100);
    block
        .write_to_bytes()
        .expect("failed to encode square node block")
}

/// The four edges of each square, as two-node ways. Refs are delta encoded.
fn square_way_block(first: i64, end: i64) -> Vec<u8> {
    let mut group = osmformat::PrimitiveGroup::new();
    for square in first..end {
        let base = square * 4 + 1;
        let way_base = square * 4 + 10;
        for edge in 0..4i64 {
            let mut way = osmformat::Way::new();
            way.set_id(way_base + edge);
            if edge == 3 {
                // Closes the ring: last corner back to the first.
                way.refs.extend([base + 3, -3]);
            } else {
                way.refs.extend([base + edge, 1]);
            }
            group.ways.push(way);
        }
    }

    let mut stringtable = osmformat::StringTable::new();
    stringtable.s.push(Vec::new().into());
    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block
        .write_to_bytes()
        .expect("failed to encode square way block")
}

/// One `type=multipolygon` relation and one ordinary relation per square.
fn square_relation_block(first: i64, end: i64) -> Vec<u8> {
    let mut group = osmformat::PrimitiveGroup::new();
    for square in first..end {
        let way_base = square * 4 + 10;
        let mut relation = osmformat::Relation::new();
        relation.set_id(1_000 + square * 2);
        relation.keys.extend([1, 3]);
        relation.vals.extend([2, 4]);
        relation.memids.extend([way_base, 1, 1, 1]);
        relation.types.extend([
            EnumOrUnknown::new(MemberType::WAY),
            EnumOrUnknown::new(MemberType::WAY),
            EnumOrUnknown::new(MemberType::WAY),
            EnumOrUnknown::new(MemberType::WAY),
        ]);
        relation.roles_sid.extend([5, 5, 5, 5]);
        group.relations.push(relation);

        let mut raw = osmformat::Relation::new();
        raw.set_id(1_001 + square * 2);
        raw.keys.push(1);
        raw.vals.push(6);
        group.relations.push(raw);
    }

    let mut stringtable = osmformat::StringTable::new();
    for value in [
        "",
        "type",
        "multipolygon",
        "natural",
        "water",
        "outer",
        "route",
    ] {
        stringtable.s.push(value.as_bytes().to_vec().into());
    }
    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block
        .write_to_bytes()
        .expect("failed to encode square relation block")
}

fn relation_topology_node_block() -> Vec<u8> {
    let mut group = osmformat::PrimitiveGroup::new();
    for (id, lon, lat) in [
        (1, 0, 0),
        (2, 10_000_000, 0),
        (3, 10_000_000, 10_000_000),
        (4, 0, 10_000_000),
    ] {
        let mut node = osmformat::Node::new();
        node.set_id(id);
        node.set_lon(lon);
        node.set_lat(lat);
        group.nodes.push(node);
    }

    let mut stringtable = osmformat::StringTable::new();
    stringtable.s.push(Vec::new().into());
    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block.set_granularity(100);
    block
        .write_to_bytes()
        .expect("failed to encode relation-topology node block")
}

fn relation_topology_way_block() -> Vec<u8> {
    let mut group = osmformat::PrimitiveGroup::new();
    for (id, refs) in [
        (10, [1, 1]),  // 1 -> 2
        (11, [2, 1]),  // 2 -> 3
        (12, [3, 1]),  // 3 -> 4
        (13, [4, -3]), // 4 -> 1
    ] {
        let mut way = osmformat::Way::new();
        way.set_id(id);
        way.refs.extend(refs);
        group.ways.push(way);
    }

    let mut stringtable = osmformat::StringTable::new();
    stringtable.s.push(Vec::new().into());
    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block
        .write_to_bytes()
        .expect("failed to encode relation-topology way block")
}

fn relation_topology_relation_block() -> Vec<u8> {
    let mut valid = osmformat::Relation::new();
    valid.set_id(100);
    valid.keys.extend([1, 3]);
    valid.vals.extend([2, 4]);
    valid.memids.extend([10, 1, 1, 1]);
    valid.types.extend([
        EnumOrUnknown::new(MemberType::WAY),
        EnumOrUnknown::new(MemberType::WAY),
        EnumOrUnknown::new(MemberType::WAY),
        EnumOrUnknown::new(MemberType::WAY),
    ]);
    valid.roles_sid.extend([5, 5, 5, 5]);

    let mut dangling = osmformat::Relation::new();
    dangling.set_id(101);
    dangling.keys.extend([1, 3]);
    dangling.vals.extend([2, 4]);
    dangling.memids.push(10);
    dangling.types.push(EnumOrUnknown::new(MemberType::WAY));
    dangling.roles_sid.push(5);

    let mut raw = osmformat::Relation::new();
    raw.set_id(102);
    raw.keys.push(1);
    raw.vals.push(6);
    raw.memids.push(1);
    raw.types.push(EnumOrUnknown::new(MemberType::NODE));
    raw.roles_sid.push(7);

    let mut group = osmformat::PrimitiveGroup::new();
    group.relations.extend([valid, dangling, raw]);
    let mut stringtable = osmformat::StringTable::new();
    for value in [
        "",
        "type",
        "multipolygon",
        "natural",
        "water",
        "outer",
        "route",
        "label",
    ] {
        stringtable.s.push(value.as_bytes().to_vec().into());
    }
    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block
        .write_to_bytes()
        .expect("failed to encode relation-topology relation block")
}

fn relation_barrier_block() -> Vec<u8> {
    let mut relation = osmformat::Relation::new();
    relation.set_id(20);
    relation.keys.extend([1, 3]);
    relation.vals.extend([2, 4]);
    // Direct way 10 is a relation dependency; way 11 is excluded by the
    // exact lowercase subarea role. The nested relation is ignored at depth 0.
    relation.memids.extend([10, 1, 88]);
    relation.types.extend([
        EnumOrUnknown::new(MemberType::WAY),
        EnumOrUnknown::new(MemberType::WAY),
        EnumOrUnknown::new(MemberType::RELATION),
    ]);
    relation.roles_sid.extend([5, 6, 5]);
    let mut group = osmformat::PrimitiveGroup::new();
    group.relations.push(relation);

    let mut stringtable = osmformat::StringTable::new();
    for value in [
        "",
        "type",
        "multipolygon",
        "natural",
        "water",
        "outer",
        "subarea",
    ] {
        stringtable.s.push(value.as_bytes().to_vec().into());
    }
    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block
        .write_to_bytes()
        .expect("failed to encode relation PrimitiveBlock")
}

fn dense_block(first_id: u64, count: u64) -> Vec<u8> {
    // Seeded per block so the file is reproducible regardless of block size.
    let mut rng = Lcg(first_id.wrapping_mul(0x9E37_79B9_7F4A_7C15));

    let mut dense = osmformat::DenseNodes::new();
    let (mut prev_id, mut prev_lat, mut prev_lon) = (0i64, 0i64, 0i64);
    for offset in 0..count {
        let id = (first_id + offset) as i64;
        // granularity 100 => degrees = value * 1e-7
        let lat = (rng.next() % 1_700_000_000) as i64 - 850_000_000;
        let lon = (rng.next() % 3_600_000_000) as i64 - 1_800_000_000;

        dense.id.push(id - prev_id);
        dense.lat.push(lat - prev_lat);
        dense.lon.push(lon - prev_lon);
        (prev_id, prev_lat, prev_lon) = (id, lat, lon);
    }

    let mut group = osmformat::PrimitiveGroup::new();
    group.dense = protobuf::MessageField::some(dense);

    // Index 0 of the string table is required to be empty.
    let mut stringtable = osmformat::StringTable::new();
    stringtable.s.push(Vec::new().into());

    let mut block = osmformat::PrimitiveBlock::new();
    block.stringtable = protobuf::MessageField::some(stringtable);
    block.primitivegroup.push(group);
    block.set_granularity(100);
    block
        .write_to_bytes()
        .expect("failed to encode PrimitiveBlock")
}

/// A PBF is a sequence of (big-endian u32 header length, BlobHeader, Blob).
/// Blobs are written uncompressed via the `raw` field, which the reader
/// accepts directly.
fn write_blob<W: Write>(out: &mut W, blob_type: &str, payload: Vec<u8>) {
    let mut blob = fileformat::Blob::new();
    blob.set_raw(payload.into());
    let blob_bytes = blob.write_to_bytes().expect("failed to encode Blob");

    let mut header = fileformat::BlobHeader::new();
    header.set_type(blob_type.into());
    header.set_datasize(blob_bytes.len() as i32);
    let header_bytes = header
        .write_to_bytes()
        .expect("failed to encode BlobHeader");

    out.write_all(&(header_bytes.len() as u32).to_be_bytes())
        .expect("failed to write blob header length");
    out.write_all(&header_bytes)
        .expect("failed to write header");
    out.write_all(&blob_bytes).expect("failed to write blob");
}
