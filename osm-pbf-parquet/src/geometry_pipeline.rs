//! Streaming inline geometry generation for type-sorted OSM PBFs.
//!
//! This path is intentionally separate from the wide raw-Parquet transcode.
//! It reads a `Sort.Type_then_ID` PBF once: node coordinates are indexed before
//! ways and every raw node/way row is emitted immediately with geometry. Every
//! raw relation row follows in a bounded same-stream suffix. The topology
//! opt-in first range-reads that suffix for only the direct member-way
//! dependency set, keeps required linework in local scratch during the forward
//! way phase, then assembles selected `type=boundary|multipolygon` rows in fixed
//! chunks with the pure-Rust `i_overlay` backend. That backend is deterministic
//! and agrees with Sedona to within the published E7 precision, but is not
//! byte-identical to JTS.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Instant;

use clap::{Parser, ValueEnum};
use futures_util::StreamExt;
use log::info;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use osmpbf::{AsyncBlobReader, BlobDecode, Element, PrimitiveBlock};
use rayon::prelude::*;
use url::Url;

use crate::cpu_executor::{CpuExecutor, CpuTaskClass};
use crate::error::{OsmPbfParquetError, OsmPbfParquetResult};
use crate::geo_wkb::ParsedGeometry;
use crate::geometry::{
    CoordinateE7, EncodedWayGeometry, WayGeometryType, encode_coordinate_point_wkb,
    encode_resolved_way_wkb, point_digest, relation_way_linestring_is_publishable,
    resolve_way_coordinates,
};
use crate::geometry_input::GeometryInput;
use crate::inline_geometry::{InlineGeometryOptions, InlineGeometryWriter, OwnedInlineRow};
use crate::mmap_rank_node_location::{
    MmapRankConfig, MmapRankNodeLocationStore, ScratchPersistence,
};
use crate::node_location::{DuplicatePolicy, NodeLocationStore, SparseNodeLocationStore};
use crate::osm_arrow::OSMType;
use crate::relation_prescan::{
    RelationDependencySelection, RelationPrescanResult, RelationTailPrescan, SelectedRelation,
    is_boundary_or_multipolygon,
};
use crate::relation_topology::{
    NullRelationGeometryReason, OVERTURE_RELATION_XOR_GROUP_SIZE, RelationRingAssemblyStats,
    RelationRingOutcome, RelationWayMemberRef, assemble_relation_rings,
};
use crate::relation_topology_i_overlay::{
    IOverlayRelationTopologyBackend, IOverlayRelationTopologyStats, RelationPolygonGeometryType,
};
use crate::relation_way_store::{
    FrozenRelationWayStore, RelationWayInput, RelationWayLookup, RelationWayStore,
    RelationWayStoreConfig,
};
const BYTES_IN_MB: usize = 1024 * 1024;
const INITIAL_RELATION_TAIL_WINDOW_BYTES: u64 = 1024 * 1024 * 1024;
const BYTES_IN_GIB: u64 = 1024 * 1024 * 1024;
/// Caps owned roots and WKB retained between parallel relation topology and
/// the sequential writer. The no-topology path writes raw rows directly.
const RELATION_TOPOLOGY_CHUNK_ROWS: usize = 256;
/// More lanes did not improve the measured node encode because the heaviest
/// field dominates. Keep the encoder working set bounded even on large hosts.
const NODE_COLUMN_ENCODE_THREADS: usize = 4;
const SLOW_RELATION_MICROS: u64 = 100_000;

/// CLI and library configuration for the dedicated geometry binary.
#[derive(Parser, Clone, Debug)]
#[command(
    version,
    about = "Build GeoParquet geometry outputs from a type-sorted OSM PBF"
)]
pub struct GeometryArgs {
    /// Path to an input PBF. S3 URIs and filesystem paths are supported.
    #[arg(short, long)]
    pub input: String,

    /// Output root for inline raw OSM rows plus geometry and bbox.
    #[arg(short, long, default_value = "./geometry")]
    pub output: String,

    /// Zstd compression level, 1-22, or 0 for no compression.
    #[arg(long, default_value_t = 3)]
    pub compression: u8,

    /// Width of the one shared CPU worker pool used for PBF decode, Parquet
    /// encode/compression, way construction, and relation topology. Tokio's
    /// small async/I/O pools are sized independently and do not run those jobs.
    #[arg(long)]
    pub worker_threads: Option<usize>,

    /// Blobs decoded concurrently ahead of the ordered element loop. Decode
    /// is decompression plus protobuf parsing and does not touch the node
    /// index, so it parallelizes while element processing stays strictly
    /// ordered. Each blob in flight holds one decompressed block, so this
    /// trades memory for throughput. 1 decodes inline.
    #[arg(long, default_value_t = 4)]
    pub decode_concurrency: usize,

    /// Input object-store read buffer size.
    #[arg(long, default_value_t = 16)]
    pub input_buffer_size_mb: usize,

    /// Approximate Arrow record-batch target size per output partition.
    #[arg(long, default_value_t = 64)]
    pub record_batch_target_mb: usize,

    /// Maximum number of rows in a Parquet row group.
    #[arg(long)]
    pub max_row_group_count: Option<usize>,

    /// Approximate target size for each output Parquet file.
    #[arg(long, default_value_t = 500)]
    pub file_target_mb: usize,

    /// Hard heap budget for the regional sparse node-coordinate index,
    /// including the old and new tables that coexist briefly during growth.
    /// Allocation grows with observed nodes and never preallocates this amount.
    #[arg(long, default_value_t = 4096)]
    pub node_memory_mb: usize,

    /// Optional exact node census. This preallocates once and becomes the
    /// hard entry limit, avoiding both growth work and transient rehash memory.
    #[arg(long, default_value_t = 0)]
    pub expected_nodes: usize,

    /// Node-coordinate index implementation. Sparse is extract-oriented;
    /// mmap-rank is the local-NVMe planet path.
    #[arg(long, value_enum, default_value_t = NodeBackend::Sparse)]
    pub node_backend: NodeBackend,

    /// Existing local directory under which mmap-rank creates one unique run
    /// child. The supplied directory itself is never removed.
    #[arg(long)]
    pub node_scratch_dir: Option<std::path::PathBuf>,

    /// Hard mmap-rank scratch limit in binary GiB (1 GiB = 2^30 bytes).
    #[arg(long, default_value_t = 128)]
    pub node_scratch_limit_gb: u64,

    /// Keep the mmap-rank run child and completion marker after the process.
    /// The default removes only that unique child on drop.
    #[arg(long)]
    pub keep_node_index: bool,

    /// Assemble `type=boundary|multipolygon` relations into Polygon/MultiPolygon
    /// geometry with deterministic pure-Rust i_overlay topology.
    ///
    /// Geometry agrees with Sedona to within the published E7 coordinate
    /// precision, with identical geometry type, component count, validity and
    /// ring orientation; it is not byte-identical to JTS, and integer overlay
    /// never will be. See bench/geometry/README.md for the measurement.
    ///
    /// All relation rows are emitted either way. Without this flag their
    /// geometry is null; with it, selected topology roots are rebuilt from the
    /// same forward stream in fixed-size chunks.
    #[arg(long)]
    pub relation_topology: bool,

    /// Existing local directory under which the relation backend creates one
    /// unique relation-way store child.
    #[arg(long)]
    pub relation_scratch_dir: Option<PathBuf>,

    /// Hard local relation-way scratch limit in binary GiB (1 GiB = 2^30 bytes).
    #[arg(long, default_value_t = 128)]
    pub relation_scratch_limit_gb: u64,

    /// Keep the frozen relation-way store after the process. By default only
    /// its unique run child is removed after telemetry is written.
    #[arg(long)]
    pub keep_relation_store: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum NodeBackend {
    #[default]
    Sparse,
    MmapRank,
}

impl GeometryArgs {
    pub fn validate(&self) -> OsmPbfParquetResult<()> {
        if !self.input.ends_with(".pbf") && !self.input.ends_with(".osm.pbf") {
            return Err(OsmPbfParquetError::InvalidArgument(
                "input must end with .pbf or .osm.pbf".to_string(),
            ));
        }
        validate_scheme(&self.input)?;
        validate_scheme(&self.output)?;
        if self.relation_topology {
            if self.relation_scratch_dir.is_none() {
                return Err(OsmPbfParquetError::InvalidArgument(
                    "--relation-scratch-dir is required for --relation-topology".to_string(),
                ));
            }
            if self.relation_scratch_limit_gb == 0 {
                return Err(OsmPbfParquetError::InvalidArgument(
                    "--relation-scratch-limit-gb must be greater than zero".to_string(),
                ));
            }
            self.relation_scratch_limit_bytes()?;
        } else if self.relation_scratch_dir.is_some() || self.keep_relation_store {
            return Err(OsmPbfParquetError::InvalidArgument(
                "--relation-scratch-dir and --keep-relation-store require --relation-topology"
                    .to_string(),
            ));
        }
        if self.compression > 22 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "compression must be between 0 and 22".to_string(),
            ));
        }
        if self.get_worker_threads() == 0
            || self.input_buffer_size_mb == 0
            || self.record_batch_target_mb == 0
            || self.file_target_mb == 0
            || self.max_row_group_count == Some(0)
            || self.decode_concurrency == 0
        {
            return Err(OsmPbfParquetError::InvalidArgument(
                "worker, decode, buffer, batch, file, and row-group limits must be greater than zero"
                    .to_string(),
            ));
        }
        match self.node_backend {
            NodeBackend::Sparse => {
                if self.node_memory_mb == 0 {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "--node-memory-mb must be greater than zero for the sparse backend"
                            .to_string(),
                    ));
                }
                if self.node_scratch_dir.is_some() || self.keep_node_index {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "--node-scratch-dir and --keep-node-index require --node-backend mmap-rank"
                            .to_string(),
                    ));
                }
                let node_memory_bytes = self.node_memory_bytes()?;
                if self.expected_nodes > 0 {
                    let required_bytes =
                        SparseNodeLocationStore::table_bytes_for_entries(self.expected_nodes)
                            .map_err(|error| {
                                OsmPbfParquetError::InvalidArgument(error.to_string())
                            })?;
                    if required_bytes > node_memory_bytes {
                        return Err(OsmPbfParquetError::InvalidArgument(format!(
                            "the exact {0}-node index needs {required_bytes} bytes, exceeding the {1} MiB node-memory budget",
                            self.expected_nodes, self.node_memory_mb
                        )));
                    }
                }
            }
            NodeBackend::MmapRank => {
                if self.node_scratch_dir.is_none() {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "--node-scratch-dir is required for --node-backend mmap-rank".to_string(),
                    ));
                }
                if self.node_scratch_limit_gb == 0 {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "--node-scratch-limit-gb must be greater than zero".to_string(),
                    ));
                }
                if self.expected_nodes != 0 {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "--expected-nodes is specific to --node-backend sparse".to_string(),
                    ));
                }
                self.node_scratch_limit_bytes()?;
            }
        }
        Ok(())
    }

    fn node_memory_bytes(&self) -> OsmPbfParquetResult<usize> {
        self.node_memory_mb.checked_mul(BYTES_IN_MB).ok_or_else(|| {
            OsmPbfParquetError::InvalidArgument(
                "node_memory_mb is too large for this platform".to_string(),
            )
        })
    }

    fn node_scratch_limit_bytes(&self) -> OsmPbfParquetResult<u64> {
        self.node_scratch_limit_gb
            .checked_mul(BYTES_IN_GIB)
            .ok_or_else(|| {
                OsmPbfParquetError::InvalidArgument(
                    "node_scratch_limit_gb is too large".to_string(),
                )
            })
    }

    fn relation_scratch_limit_bytes(&self) -> OsmPbfParquetResult<u64> {
        self.relation_scratch_limit_gb
            .checked_mul(BYTES_IN_GIB)
            .ok_or_else(|| {
                OsmPbfParquetError::InvalidArgument(
                    "relation_scratch_limit_gb is too large".to_string(),
                )
            })
    }

    pub fn get_worker_threads(&self) -> usize {
        self.worker_threads.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1)
        })
    }

    pub fn node_column_encode_threads(&self) -> usize {
        NODE_COLUMN_ENCODE_THREADS.min(self.get_worker_threads())
    }
}

#[derive(Debug, Default)]
pub struct GeometryRunStats {
    pub blobs: u64,
    pub nodes: u64,
    pub emitted_nodes: u64,
    pub null_nodes: u64,
    pub ways: u64,
    pub emitted_ways: u64,
    pub relation_member_ways: u64,
    pub missing_relation_member_ways: u64,
    pub null_relation_member_ways: u64,
    pub null_ways: u64,
    pub line_strings: u64,
    pub polygons: u64,
    pub input_way_refs: u64,
    pub way_refs: u64,
    pub missing_way_refs: u64,
    pub relations: u64,
    pub selected_relations: u64,
    pub relation_member_occurrences: u64,
    pub relation_member_way_ids: u64,
    pub ignored_relation_members: u64,
    pub excluded_subarea_members: u64,
    pub relation_prescan_micros: u64,
    pub relation_prescan_start_offset: u64,
    pub relation_prescan_bytes: u64,
    pub emitted_relations: u64,
    pub relation_topology_rows: u64,
    pub null_relations: u64,
    pub relation_polygons: u64,
    pub relation_multipolygons: u64,
    pub relation_input_lines: u64,
    pub relation_missing_way_geometries: u64,
    pub relation_line_joins: u64,
    pub relation_reversed_line_joins: u64,
    pub relation_rings: u64,
    pub relation_null_unclosed_linework: u64,
    pub relation_null_no_closed_rings: u64,
    pub relation_topology_ring_repairs: u64,
    pub relation_topology_first_level_groups: u64,
    pub relation_topology_first_level_xors: u64,
    pub relation_topology_second_level_xors: u64,
    pub relation_topology_output_polygons: u64,
    pub relation_topology_output_rings: u64,
    pub relation_topology_output_vertices: u64,
    pub relation_topology_wkb_bytes: u64,
    pub cpu_worker_threads: u64,
    pub cpu_peak_owned_tasks: u64,
    pub cpu_decode_tasks: u64,
    pub cpu_decode_queue_micros: u64,
    pub cpu_decode_run_micros: u64,
    pub cpu_parquet_tasks: u64,
    pub cpu_parquet_queue_micros: u64,
    pub cpu_parquet_run_micros: u64,
    pub relation_topology_chunk_rows: u64,
    pub relation_topology_slowest_relation_id: Option<i64>,
    pub relation_topology_slowest_relation_micros: u64,
    pub relation_topology_relations_ge_100ms: u64,
    pub relation_store_required_ways: u64,
    pub relation_store_present_ways: u64,
    pub relation_store_null_ways: u64,
    pub relation_store_missing_ways: u64,
    pub relation_store_coordinates: u64,
    pub relation_store_index_file_bytes: u64,
    pub relation_store_coordinate_file_bytes: u64,
    pub relation_store_logical_file_bytes: u64,
    pub relation_store_peak_logical_file_bytes: u64,
    pub relation_store_path: Option<PathBuf>,
    pub node_index_entries: u64,
    pub node_index_entry_capacity: u64,
    pub node_index_allocated_bytes: u64,
    pub node_index_logical_file_bytes: u64,
    pub node_index_peak_logical_file_bytes: u64,
    pub node_index_growths: u32,
    pub node_index_path: Option<std::path::PathBuf>,
    pub node_phase_micros: u64,
    pub way_phase_micros: u64,
    pub relation_phase_micros: u64,
    /// Wall time inside `Blob::decode`: decompression plus protobuf parsing.
    pub blob_decode_micros: u64,
    /// Wall time turning decoded blocks into indexed coordinates and rows.
    pub block_process_micros: u64,
    pub total_micros: u64,
    node_index_cleanup: Option<NodeIndexCleanup>,
    relation_store_cleanup: Option<RelationStoreCleanup>,
}

#[derive(Debug)]
struct NodeIndexCleanup {
    path: std::path::PathBuf,
}

impl Drop for NodeIndexCleanup {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.path) {
            log::warn!(
                "failed to clean mmap-rank node index {} after telemetry: {error}",
                self.path.display()
            );
        }
    }
}

#[derive(Debug)]
struct RelationStoreCleanup {
    path: PathBuf,
}

impl Drop for RelationStoreCleanup {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.path) {
            log::warn!(
                "failed to clean relation-way store {} after telemetry: {error}",
                self.path.display()
            );
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Nodes,
    Ways,
    Relations,
}

struct RelationPrescan {
    result: RelationPrescanResult,
    start_offset: u64,
    bytes_read: u64,
    elapsed_micros: u64,
}

/// One block's way, prepared off the ordered loop.
///
/// `emit_relation_input` is decided in an ordered pre-pass because it advances a
/// monotone cursor; everything else here is a pure function of the way and the
/// frozen index, so it is computed in parallel.
struct PreparedWay {
    refs_start: usize,
    refs_len: usize,
    emit_relation_input: bool,
    missing: u64,
    /// Resolved points, retained only when the relation path still needs them.
    points: Vec<CoordinateE7>,
    root_geometry: Option<EncodedWayGeometry>,
}

struct GeometryBlockState<'a> {
    phase: &'a mut Phase,
    /// Every ref of every way in the block, concatenated in element order.
    resolve_refs: &'a mut Vec<i64>,
    /// Coordinates for `resolve_refs`, index for index.
    resolved: &'a mut Vec<Option<CoordinateE7>>,
    /// One entry per way in the block, in element order.
    prepared_ways: &'a mut Vec<PreparedWay>,
    /// Shared CPU pool the way fan-out runs on. Decode and Parquet jobs use
    /// these same workers instead of independent N-wide scheduler pools.
    cpu_pool: &'a rayon::ThreadPool,
    node_store: &'a mut dyn NodeLocationStore,
    node_writer: &'a mut Option<InlineGeometryWriter>,
    way_writer: &'a mut InlineGeometryWriter,
    relation_way_store: Option<&'a mut RelationWayStore>,
    relation_dependencies: Option<&'a RelationDependencySelection>,
    relation_dependency_cursor: &'a mut usize,
    last_way_id: &'a mut Option<i64>,
    stats: &'a mut GeometryRunStats,
    started: Instant,
}

/// A decoded blob that owns its contents.
///
/// `BlobDecode` borrows its blob for the `Unknown` variant alone, which is
/// what stops a decoded block from leaving the thread that produced it.
/// Copying that one string frees the rest to be decoded off the ordered path.
enum OwnedBlobDecode {
    Header(Box<osmpbf::HeaderBlock>),
    Data(PrimitiveBlock),
    Unknown(String),
}

/// Decompress and parse one blob, reporting the CPU time it took.
fn decode_owned_blob(blob: osmpbf::Blob) -> OsmPbfParquetResult<(OwnedBlobDecode, u64)> {
    let started = Instant::now();
    let decoded = match blob
        .decode()
        .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?
    {
        BlobDecode::OsmHeader(header) => OwnedBlobDecode::Header(header),
        BlobDecode::OsmData(block) => OwnedBlobDecode::Data(block),
        BlobDecode::Unknown(kind) => OwnedBlobDecode::Unknown(kind.to_string()),
    };
    Ok((decoded, started.elapsed().as_micros() as u64))
}

/// Build inline GeoParquet geometry without materializing way refs in a query
/// engine. Geometry is attached while each raw OSM row is already in memory.
pub async fn geometry_driver(args: GeometryArgs) -> OsmPbfParquetResult<GeometryRunStats> {
    args.validate()?;
    let started = Instant::now();
    ensure_output_empty(&args.output).await?;
    let cpu_executor = CpuExecutor::new(args.get_worker_threads())?;

    let input = GeometryInput::open(
        &args.input,
        args.input_buffer_size_mb.saturating_mul(BYTES_IN_MB),
    )
    .await?;
    let relation_prescan = if args.relation_topology {
        Some(prescan_relations(&input, &cpu_executor, args.decode_concurrency).await?)
    } else {
        None
    };
    let mut stats = GeometryRunStats::default();
    if let Some(prescan) = relation_prescan.as_ref() {
        record_relation_prescan_stats(&mut stats, prescan);
    }
    stats.cpu_worker_threads = cpu_executor.worker_threads() as u64;
    let forward_started = Instant::now();

    let reader = input.reader().await?;
    let mut blob_reader = AsyncBlobReader::new(reader);
    let blob_stream = blob_reader.stream();
    // `buffered` keeps results in blob order while allowing `decode_concurrency`
    // decodes to run at once, so element processing still sees the exact input
    // sequence that Sort.Type_then_ID promises.
    let decode_executor = cpu_executor.clone();
    let stream = blob_stream
        .map(move |blob| {
            let cpu_executor = decode_executor.clone();
            async move {
                let blob =
                    blob.map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
                cpu_executor
                    .run(CpuTaskClass::Decode, move || decode_owned_blob(blob))
                    .await?
            }
        })
        .buffered(args.decode_concurrency);
    futures_util::pin_mut!(stream);

    let mut node_store = create_node_store(&args)?;
    if let Some(path) = node_store.backing_path() {
        info!("mmap-rank node index path: {}", path.display());
    }
    let (created_relation_way_store, mut relation_store_cleanup) =
        create_relation_way_store(&args, relation_prescan.as_ref())?;
    // Declare the mmap-owning store after its cleanup guard so error unwinding
    // closes mappings before attempting to remove their directory.
    let mut relation_way_store = created_relation_way_store;
    if let Some(store) = relation_way_store.as_ref() {
        info!("relation-way store path: {}", store.directory().display());
    }

    let inline_options = |partition: OSMType| InlineGeometryOptions {
        output: args.output.clone(),
        file_stem: partition.as_str().to_string(),
        // Only the node partition. Nodes stream straight through, so Parquet
        // encode is what the pipeline waits on and widening it shortens the
        // phase. Ways and relations are instead bound by random reads of the
        // node index, where the extra concurrent encoder memory costs more in
        // major faults than it saves.
        column_encode_threads: if partition == OSMType::Node {
            args.node_column_encode_threads()
        } else {
            1
        },
        partition,
        compression: args.compression,
        target_record_batch_bytes: args.record_batch_target_mb * BYTES_IN_MB,
        target_file_bytes: args.file_target_mb * BYTES_IN_MB,
        max_row_group_rows: args.max_row_group_count,
        flush_row_group_after_batch: false,
        object_store_buffer_bytes: 10 * BYTES_IN_MB,
        object_store_max_concurrency: 8,
    };
    let mut node_writer = Some(InlineGeometryWriter::new(
        inline_options(OSMType::Node),
        cpu_executor.clone(),
    )?);
    let mut way_writer =
        InlineGeometryWriter::new(inline_options(OSMType::Way), cpu_executor.clone())?;
    // Raw relation rows are part of the complete inline contract even when
    // topology is disabled. In that mode their geometry is null; enabling
    // topology fills selected boundary/multipolygon roots in the same stream.
    let mut relation_writer =
        InlineGeometryWriter::new(inline_options(OSMType::Relation), cpu_executor.clone())?;

    let mut saw_header = false;
    let mut phase = Phase::Nodes;
    let mut relation_dependency_cursor = 0usize;
    let mut last_way_id = None;
    let mut resolve_refs: Vec<i64> = Vec::new();
    let mut resolved: Vec<Option<CoordinateE7>> = Vec::new();
    let mut prepared_ways: Vec<PreparedWay> = Vec::new();
    let mut pending_relations = Vec::with_capacity(RELATION_TOPOLOGY_CHUNK_ROWS);
    let mut last_relation_id = None;
    let mut relation_started = None;
    if args.relation_topology {
        stats.relation_topology_chunk_rows = RELATION_TOPOLOGY_CHUNK_ROWS as u64;
    }

    while let Some(decoded) = stream.next().await {
        let (decoded, decode_micros) = decoded?;
        stats.blobs += 1;
        stats.blob_decode_micros += decode_micros;
        let process_started = Instant::now();
        match decoded {
            OwnedBlobDecode::Header(header) => {
                if saw_header {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "input contains more than one OSM header".to_string(),
                    ));
                }
                saw_header = true;
                require_type_sorted(&header)?;
            }
            OwnedBlobDecode::Data(block) => {
                if !saw_header {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "OSM data appeared before its header".to_string(),
                    ));
                }
                if phase != Phase::Relations {
                    let reached_relations = process_geometry_block(
                        &block,
                        GeometryBlockState {
                            phase: &mut phase,
                            resolve_refs: &mut resolve_refs,
                            resolved: &mut resolved,
                            prepared_ways: &mut prepared_ways,
                            cpu_pool: cpu_executor.pool(),
                            node_store: node_store.as_mut(),
                            node_writer: &mut node_writer,
                            way_writer: &mut way_writer,
                            relation_way_store: relation_way_store.as_mut(),
                            relation_dependencies: relation_prescan
                                .as_ref()
                                .map(|prescan| &prescan.result.dependencies),
                            relation_dependency_cursor: &mut relation_dependency_cursor,
                            last_way_id: &mut last_way_id,
                            stats: &mut stats,
                            started: forward_started,
                        },
                    )
                    .await?;
                    if reached_relations {
                        // All ways in this transition block were consumed
                        // before `process_geometry_block` returned. Freeze the
                        // indexes once, then consume the relation suffix from
                        // this same owned block rather than discarding it and
                        // range-reading the tail again.
                        phase = Phase::Relations;
                        if let Some(mut writer) = node_writer.take() {
                            writer.finish().await?;
                        }
                        way_writer.finish().await?;
                        node_store.freeze()?;
                        if let Some(store) = relation_way_store.as_mut() {
                            store.freeze()?;
                            record_relation_way_store_stats(&mut stats, store);
                        }
                        record_node_index_stats(&mut stats, node_store.as_ref());
                        stats.missing_relation_member_ways = stats
                            .relation_member_way_ids
                            .saturating_sub(stats.relation_member_ways);
                        let forward_micros = forward_started.elapsed().as_micros() as u64;
                        if stats.node_phase_micros == 0 {
                            stats.node_phase_micros = forward_micros;
                        } else {
                            stats.way_phase_micros =
                                forward_micros.saturating_sub(stats.node_phase_micros);
                        }
                        relation_started = Some(Instant::now());
                        process_relation_block(
                            &block,
                            true,
                            &mut pending_relations,
                            relation_way_store.as_ref(),
                            &mut relation_writer,
                            &mut stats,
                            cpu_executor.pool(),
                            args.relation_topology,
                            &mut last_relation_id,
                        )
                        .await?;
                    }
                } else {
                    process_relation_block(
                        &block,
                        false,
                        &mut pending_relations,
                        relation_way_store.as_ref(),
                        &mut relation_writer,
                        &mut stats,
                        cpu_executor.pool(),
                        args.relation_topology,
                        &mut last_relation_id,
                    )
                    .await?;
                }
            }
            OwnedBlobDecode::Unknown(kind) => {
                return Err(OsmPbfParquetError::UnknownBlobType(kind));
            }
        }
        stats.block_process_micros += process_started.elapsed().as_micros() as u64;
    }

    if phase != Phase::Relations {
        if let Some(mut writer) = node_writer.take() {
            writer.finish().await?;
        }
        way_writer.finish().await?;
        node_store.freeze()?;
        if let Some(store) = relation_way_store.as_mut() {
            store.freeze()?;
            record_relation_way_store_stats(&mut stats, store);
        }
        record_node_index_stats(&mut stats, node_store.as_ref());
        stats.missing_relation_member_ways = stats
            .relation_member_way_ids
            .saturating_sub(stats.relation_member_ways);
        let forward_micros = forward_started.elapsed().as_micros() as u64;
        if stats.node_phase_micros == 0 {
            stats.node_phase_micros = forward_micros;
        } else {
            stats.way_phase_micros = forward_micros.saturating_sub(stats.node_phase_micros);
        }
    }

    write_relation_chunk(
        std::mem::take(&mut pending_relations),
        relation_way_store.as_ref(),
        &mut relation_writer,
        &mut stats,
        cpu_executor.pool(),
    )
    .await?;
    relation_writer.finish().await?;
    if let Some(relation_started) = relation_started {
        stats.relation_phase_micros = relation_started.elapsed().as_micros() as u64;
    }
    if args.relation_topology && stats.relation_topology_rows != stats.selected_relations {
        return Err(OsmPbfParquetError::InvalidArgument(format!(
            "relation stream rebuilt {} topology roots but the dependency prescan selected {}",
            stats.relation_topology_rows, stats.selected_relations
        )));
    }
    if stats.relations != stats.emitted_relations {
        return Err(OsmPbfParquetError::InvalidArgument(format!(
            "relation stream read {} rows but emitted {}",
            stats.relations, stats.emitted_relations
        )));
    }

    drop(relation_way_store.take());
    record_cpu_executor_stats(&mut stats, &cpu_executor);
    stats.total_micros = started.elapsed().as_micros() as u64;
    info!("geometry output complete: {stats:?}");
    defer_node_index_cleanup(&mut stats, node_store.as_mut());
    stats.relation_store_cleanup = relation_store_cleanup.take();
    Ok(stats)
}

fn record_relation_prescan_stats(stats: &mut GeometryRunStats, prescan: &RelationPrescan) {
    let dependency_stats = prescan.result.dependencies.stats;
    stats.selected_relations = dependency_stats.roots_selected;
    stats.relation_member_occurrences = dependency_stats.direct_way_member_occurrences;
    stats.relation_member_way_ids = dependency_stats.unique_way_dependencies;
    stats.ignored_relation_members = dependency_stats.relation_members_ignored;
    stats.excluded_subarea_members = dependency_stats.subarea_way_members_skipped;
    stats.relation_prescan_micros = prescan.elapsed_micros;
    stats.relation_prescan_start_offset = prescan.start_offset;
    stats.relation_prescan_bytes = prescan.bytes_read;
}

fn create_relation_way_store(
    args: &GeometryArgs,
    prescan: Option<&RelationPrescan>,
) -> OsmPbfParquetResult<(Option<RelationWayStore>, Option<RelationStoreCleanup>)> {
    if !args.relation_topology {
        return Ok((None, None));
    }

    let dependencies = &prescan
        .expect("validated relation topology has a relation prescan")
        .result
        .dependencies;
    // Keep the store alive past the driver return so the binary can emit its
    // final telemetry. The private cleanup guard removes it when stats drop;
    // on any earlier error the local guard performs the same cleanup.
    let config = RelationWayStoreConfig::new(
        args.relation_scratch_dir
            .as_ref()
            .expect("validated relation scratch directory"),
        args.relation_scratch_limit_bytes()?,
    )
    .with_persistence(ScratchPersistence::Keep);
    let store = RelationWayStore::create(config, &dependencies.required_way_ids)?;
    let cleanup = (!args.keep_relation_store).then(|| RelationStoreCleanup {
        path: store.directory().to_path_buf(),
    });
    Ok((Some(store), cleanup))
}

fn record_relation_way_store_stats(stats: &mut GeometryRunStats, store: &RelationWayStore) {
    let store_stats = store.stats();
    stats.relation_store_required_ways = store_stats.required_ways;
    stats.relation_store_present_ways = store_stats.present_ways;
    stats.relation_store_null_ways = store_stats.null_ways;
    stats.relation_store_missing_ways = store_stats.missing_ways;
    stats.relation_store_coordinates = store_stats.coordinates;
    stats.relation_store_index_file_bytes = store_stats.index_file_bytes;
    stats.relation_store_coordinate_file_bytes = store_stats.coordinate_file_bytes;
    stats.relation_store_logical_file_bytes = store_stats.logical_file_bytes;
    stats.relation_store_peak_logical_file_bytes = store_stats.peak_logical_file_bytes;
    stats.relation_store_path = Some(store.directory().to_path_buf());
}

enum PendingRelationRow {
    Raw(OwnedInlineRow),
    Selected(SelectedRelation),
}

/// Consume one decoded block after the forward pass reaches its relation
/// suffix. The transition block may contain leading nodes or ways already
/// handled by `process_geometry_block`; every later block must contain only
/// relations under the advertised type-sort contract.
#[allow(clippy::too_many_arguments)]
async fn process_relation_block(
    block: &PrimitiveBlock,
    allow_leading_non_relations: bool,
    pending: &mut Vec<PendingRelationRow>,
    store: Option<&RelationWayStore>,
    writer: &mut InlineGeometryWriter,
    stats: &mut GeometryRunStats,
    pool: &rayon::ThreadPool,
    topology: bool,
    last_relation_id: &mut Option<i64>,
) -> OsmPbfParquetResult<()> {
    let mut entered_relations = !allow_leading_non_relations;
    for element in block.elements() {
        match element {
            Element::Node(_) | Element::DenseNode(_) => {
                if entered_relations {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "PBF violates Sort.Type_then_ID: found node after entering the relation phase"
                            .to_string(),
                    ));
                }
            }
            Element::Way(_) => {
                if entered_relations {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "PBF violates Sort.Type_then_ID: found way after entering the relation phase"
                            .to_string(),
                    ));
                }
            }
            Element::Relation(relation) => {
                entered_relations = true;
                if last_relation_id.is_some_and(|previous| relation.id() <= previous) {
                    return Err(OsmPbfParquetError::InvalidArgument(format!(
                        "relation {} did not follow the strictly increasing ID order promised by Sort.Type_then_ID",
                        relation.id()
                    )));
                }
                *last_relation_id = Some(relation.id());
                stats.relations += 1;
                if !topology {
                    writer.add_relation(&relation, None)?;
                    stats.emitted_relations += 1;
                    stats.null_relations += 1;
                } else if is_boundary_or_multipolygon(&relation) {
                    pending.push(PendingRelationRow::Selected(
                        SelectedRelation::from_relation(&relation)?,
                    ));
                } else {
                    pending.push(PendingRelationRow::Raw(OwnedInlineRow::from_relation(
                        &relation, None,
                    )?));
                }
                if pending.len() == RELATION_TOPOLOGY_CHUNK_ROWS {
                    write_relation_chunk(std::mem::take(pending), store, writer, stats, pool)
                        .await?;
                }
            }
        }
    }
    if !topology {
        writer.cycle().await?;
    }
    Ok(())
}

/// Build selected geometry in parallel while keeping all raw relation rows in
/// source order. At most one fixed-size chunk of owned roots and WKB is live.
async fn write_relation_chunk(
    rows: Vec<PendingRelationRow>,
    store: Option<&RelationWayStore>,
    writer: &mut InlineGeometryWriter,
    stats: &mut GeometryRunStats,
    pool: &rayon::ThreadPool,
) -> OsmPbfParquetResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let frozen_store = store
        .expect("relation topology has a relation-way store")
        .frozen_view()?;
    // `par_iter` is indexed, so collect preserves input order. Raw rows do no
    // pool work but keep their positions beside selected roots.
    let built = pool.install(|| {
        rows.par_iter()
            .map(|row| match row {
                PendingRelationRow::Selected(relation) => {
                    build_relation_geometry(relation, frozen_store, pool).map(Some)
                }
                PendingRelationRow::Raw(_) => Ok(None),
            })
            .collect::<OsmPbfParquetResult<Vec<_>>>()
    })?;

    for (row, built) in rows.into_iter().zip(built) {
        let owned = match (row, built) {
            (PendingRelationRow::Selected(relation), Some(built)) => {
                record_built_relation_stats(stats, &built);
                stats.null_relations += u64::from(built.geometry.is_none());
                OwnedInlineRow::from_selected_relation(&relation, built.geometry)?
            }
            (PendingRelationRow::Raw(row), None) => {
                stats.null_relations += 1;
                row
            }
            _ => unreachable!("topology output stays aligned with relation rows"),
        };
        writer.add_owned(owned)?;
        stats.emitted_relations += 1;
    }
    writer.cycle().await?;
    Ok(())
}

#[derive(Debug)]
struct BuiltRelationGeometry {
    relation_id: i64,
    geometry: Option<Vec<u8>>,
    geometry_type: Option<RelationPolygonGeometryType>,
    null_reason: Option<NullRelationGeometryReason>,
    assembly_stats: RelationRingAssemblyStats,
    topology_stats: IOverlayRelationTopologyStats,
    elapsed_micros: u64,
}

fn build_relation_geometry(
    relation: &SelectedRelation,
    store: FrozenRelationWayStore<'_>,
    pool: &rayon::ThreadPool,
) -> OsmPbfParquetResult<BuiltRelationGeometry> {
    let started = Instant::now();
    let mut linework = HashMap::with_capacity(relation.way_members.len());
    for member in &relation.way_members {
        match store.lookup_way(member.id)? {
            Some(RelationWayLookup::Coordinates(range)) => {
                let mut coordinates = Vec::with_capacity(range.len());
                range.decode_into(&mut coordinates)?;
                linework.insert(member.id, coordinates);
            }
            Some(RelationWayLookup::Missing | RelationWayLookup::Null) | None => {}
        }
    }

    let assembly = assemble_relation_rings(
        relation.id,
        relation
            .way_members
            .iter()
            .map(|member| RelationWayMemberRef {
                way_id: member.id,
                position: member.position,
                role: Some(member.role.as_str()),
            }),
        |way_id| linework.get(&way_id).map(Vec::as_slice),
    )?;
    let assembly_stats = assembly.stats;

    let (geometry, geometry_type, null_reason, topology_stats) = match assembly.outcome {
        RelationRingOutcome::Null(reason) => (
            None,
            None,
            Some(reason),
            IOverlayRelationTopologyStats::default(),
        ),
        RelationRingOutcome::Rings(rings) => {
            let result = if rings.len() > OVERTURE_RELATION_XOR_GROUP_SIZE {
                IOverlayRelationTopologyBackend.build_parallel_first_level(&rings, pool)
            } else {
                IOverlayRelationTopologyBackend.build(&rings)
            }?;
            let geometry_type = result
                .geometry
                .as_ref()
                .map(|geometry| geometry.geometry_type);
            (
                result.geometry.map(|geometry| geometry.wkb),
                geometry_type,
                None,
                result.stats,
            )
        }
    };

    Ok(BuiltRelationGeometry {
        relation_id: relation.id,
        geometry,
        geometry_type,
        null_reason,
        assembly_stats,
        topology_stats,
        elapsed_micros: started.elapsed().as_micros() as u64,
    })
}

fn record_built_relation_stats(stats: &mut GeometryRunStats, built: &BuiltRelationGeometry) {
    let assembly = built.assembly_stats;
    stats.relation_input_lines += assembly.input_lines as u64;
    stats.relation_missing_way_geometries += assembly.missing_way_geometries as u64;
    stats.relation_line_joins += assembly.joins as u64;
    stats.relation_reversed_line_joins += assembly.reversed_joins as u64;
    stats.relation_rings += assembly.rings_emitted as u64;

    match built.null_reason {
        Some(NullRelationGeometryReason::NoClosedRings) => {
            stats.relation_null_no_closed_rings += 1;
        }
        Some(NullRelationGeometryReason::UnclosedLinework) => {
            stats.relation_null_unclosed_linework += 1;
        }
        None => {}
    }

    let topology = built.topology_stats;
    stats.relation_topology_ring_repairs += topology.ring_repair_operations as u64;
    stats.relation_topology_first_level_groups += topology.first_level_groups as u64;
    stats.relation_topology_first_level_xors += topology.first_level_xor_operations as u64;
    stats.relation_topology_second_level_xors += topology.second_level_xor_operations as u64;
    stats.relation_topology_output_polygons += topology.output_polygons as u64;
    stats.relation_topology_output_rings += topology.output_rings as u64;
    stats.relation_topology_output_vertices += topology.output_vertices as u64;
    stats.relation_topology_wkb_bytes += topology.output_wkb_bytes as u64;

    match built.geometry_type {
        Some(RelationPolygonGeometryType::Polygon) => stats.relation_polygons += 1,
        Some(RelationPolygonGeometryType::MultiPolygon) => stats.relation_multipolygons += 1,
        None => {}
    }
    stats.relation_topology_rows += 1;
    stats.relation_topology_relations_ge_100ms +=
        u64::from(built.elapsed_micros >= SLOW_RELATION_MICROS);
    if stats.relation_topology_slowest_relation_id.is_none()
        || built.elapsed_micros > stats.relation_topology_slowest_relation_micros
    {
        stats.relation_topology_slowest_relation_id = Some(built.relation_id);
        stats.relation_topology_slowest_relation_micros = built.elapsed_micros;
    }
}

async fn prescan_relations(
    input: &GeometryInput,
    cpu_executor: &CpuExecutor,
    decode_concurrency: usize,
) -> OsmPbfParquetResult<RelationPrescan> {
    let started = Instant::now();
    let object_size = input.object_size();
    let mut tail_window = INITIAL_RELATION_TAIL_WINDOW_BYTES.min(object_size);
    let mut bytes_read = 0u64;

    loop {
        let search_start = object_size.saturating_sub(tail_window);
        let (start_offset, resync_bytes) = if search_start == 0 {
            (0, 0)
        } else {
            input.resynchronize_after(search_start).await?
        };
        bytes_read = bytes_read
            .saturating_add(resync_bytes)
            .saturating_add(object_size.saturating_sub(start_offset));

        let result =
            scan_relation_range(input, start_offset, cpu_executor, decode_concurrency).await?;
        let reached_pre_relation_data =
            result.stream.leading_nodes > 0 || result.stream.leading_ways > 0;
        if start_offset == 0 || reached_pre_relation_data {
            info!(
                "relation prescan complete from byte {start_offset}: {} selected roots, {} unique member ways, depth 0",
                result.dependencies.stats.roots_selected,
                result.dependencies.stats.unique_way_dependencies
            );
            return Ok(RelationPrescan {
                result,
                start_offset,
                bytes_read,
                elapsed_micros: started.elapsed().as_micros() as u64,
            });
        }

        if tail_window == object_size {
            return Err(OsmPbfParquetError::InvalidArgument(
                "relation-tail prescan could not prove that every relation was included"
                    .to_string(),
            ));
        }
        tail_window = tail_window.saturating_mul(2).min(object_size);
        info!(
            "relation-tail window contained only relations; widening backward to {tail_window} bytes"
        );
    }
}

async fn scan_relation_range(
    input: &GeometryInput,
    start_offset: u64,
    cpu_executor: &CpuExecutor,
    decode_concurrency: usize,
) -> OsmPbfParquetResult<RelationPrescanResult> {
    // The forward stream reconstructs selected roots one bounded chunk at a
    // time. The prescan retains only the global member-way dependency set, so
    // millions of relation tags and member lists never sit in anonymous RAM
    // throughout the node and way phases.
    let mut prescan = RelationTailPrescan::dependencies_only(is_boundary_or_multipolygon);

    if start_offset != 0 {
        let reader = input.reader().await?;
        let mut blob_reader = AsyncBlobReader::new(reader);
        let stream = blob_reader.stream();
        futures_util::pin_mut!(stream);
        let blob = stream
            .next()
            .await
            .ok_or_else(|| {
                OsmPbfParquetError::InvalidArgument("input ended before its OSM header".to_string())
            })?
            .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
        let (decoded, _) = cpu_executor
            .run(CpuTaskClass::Decode, move || decode_owned_blob(blob))
            .await??;
        cpu_executor
            .pool()
            .install(|| visit_prescan_blob(&mut prescan, decoded))?;
    }

    let reader = input.reader_at(start_offset).await?;
    let mut blob_reader = AsyncBlobReader::new(reader);
    let decode_executor = cpu_executor.clone();
    let stream = blob_reader
        .stream()
        .map(move |blob| {
            let cpu_executor = decode_executor.clone();
            async move {
                let blob =
                    blob.map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
                cpu_executor
                    .run(CpuTaskClass::Decode, move || decode_owned_blob(blob))
                    .await?
            }
        })
        .buffered(decode_concurrency);
    futures_util::pin_mut!(stream);
    while let Some(decoded) = stream.next().await {
        let (decoded, _) = decoded?;
        cpu_executor
            .pool()
            .install(|| visit_prescan_blob(&mut prescan, decoded))?;
    }
    prescan.finish()
}

fn visit_prescan_blob<P>(
    prescan: &mut RelationTailPrescan<P>,
    decoded: OwnedBlobDecode,
) -> OsmPbfParquetResult<()>
where
    P: for<'a> FnMut(&osmpbf::Relation<'a>) -> bool,
{
    match decoded {
        OwnedBlobDecode::Header(header) => prescan.visit_header(&header),
        OwnedBlobDecode::Data(block) => prescan.visit_block(&block),
        OwnedBlobDecode::Unknown(kind) => Err(OsmPbfParquetError::UnknownBlobType(kind)),
    }
}

fn require_type_sorted(header: &osmpbf::HeaderBlock) -> OsmPbfParquetResult<()> {
    let sorted = header
        .required_features()
        .iter()
        .chain(header.optional_features())
        .any(|feature| &**feature == "Sort.Type_then_ID");
    if !sorted {
        return Err(OsmPbfParquetError::InvalidArgument(
            "geometry generation requires a PBF advertising Sort.Type_then_ID; sort the input or use a future two-pass backend"
                .to_string(),
        ));
    }
    Ok(())
}

fn record_node_index_stats(stats: &mut GeometryRunStats, store: &dyn NodeLocationStore) {
    let index_stats = store.stats();
    stats.node_index_entries = index_stats.entries as u64;
    stats.node_index_entry_capacity = index_stats.entry_capacity as u64;
    stats.node_index_allocated_bytes = index_stats.allocated_bytes as u64;
    stats.node_index_logical_file_bytes = index_stats.logical_file_bytes;
    stats.node_index_peak_logical_file_bytes = index_stats.peak_logical_file_bytes;
    stats.node_index_growths = index_stats.growths;
    stats.node_index_path = store.backing_path().map(PathBuf::from);
}

fn record_cpu_executor_stats(stats: &mut GeometryRunStats, executor: &CpuExecutor) {
    let executor_stats = executor.stats();
    stats.cpu_worker_threads = executor_stats.worker_threads as u64;
    stats.cpu_peak_owned_tasks = executor_stats.peak_owned_tasks as u64;
    stats.cpu_decode_tasks = executor_stats.decode.tasks;
    stats.cpu_decode_queue_micros = executor_stats.decode.queue_micros;
    stats.cpu_decode_run_micros = executor_stats.decode.run_micros;
    stats.cpu_parquet_tasks = executor_stats.parquet.tasks;
    stats.cpu_parquet_queue_micros = executor_stats.parquet.queue_micros;
    stats.cpu_parquet_run_micros = executor_stats.parquet.run_micros;
}

fn defer_node_index_cleanup(stats: &mut GeometryRunStats, store: &mut dyn NodeLocationStore) {
    stats.node_index_cleanup = store.defer_cleanup().map(|path| NodeIndexCleanup { path });
}

fn create_node_store(args: &GeometryArgs) -> OsmPbfParquetResult<Box<dyn NodeLocationStore>> {
    if args.node_backend == NodeBackend::MmapRank {
        let persistence = if args.keep_node_index {
            ScratchPersistence::Keep
        } else {
            ScratchPersistence::DeleteOnDrop
        };
        let config = MmapRankConfig::new(
            args.node_scratch_dir
                .as_ref()
                .expect("validated mmap-rank scratch directory"),
            args.node_scratch_limit_bytes()?,
        )
        .with_duplicate_policy(DuplicatePolicy::Reject)
        .with_persistence(persistence);
        let store = MmapRankNodeLocationStore::create(config)?;
        return Ok(Box::new(store));
    }

    let budget = args.node_memory_bytes()?;
    let store = if args.expected_nodes > 0 {
        let required_bytes = SparseNodeLocationStore::table_bytes_for_entries(args.expected_nodes)?;
        if required_bytes > budget {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "the exact {0}-node index needs {required_bytes} bytes, exceeding the {1} MiB node-memory budget",
                args.expected_nodes, args.node_memory_mb
            )));
        }
        let store = SparseNodeLocationStore::with_capacity(
            args.expected_nodes,
            args.expected_nodes,
            DuplicatePolicy::Reject,
        )?;
        debug_assert_eq!(store.allocated_bytes(), required_bytes);
        store
    } else {
        // Growing an open-address table temporarily holds the old table plus
        // its 2x replacement. Limiting steady-state table bytes to 2/3 of the
        // CLI budget keeps that 1.5x rehash peak within the advertised cap.
        let growth_safe_table_budget = budget / 3 * 2;
        SparseNodeLocationStore::with_memory_budget(
            0,
            growth_safe_table_budget,
            DuplicatePolicy::Reject,
        )?
    };
    Ok(Box::new(store))
}

async fn process_geometry_block(
    block: &PrimitiveBlock,
    state: GeometryBlockState<'_>,
) -> OsmPbfParquetResult<bool> {
    let GeometryBlockState {
        phase,
        resolve_refs,
        resolved,
        prepared_ways,
        cpu_pool,
        node_store,
        node_writer,
        way_writer,
        mut relation_way_store,
        relation_dependencies,
        relation_dependency_cursor,
        last_way_id,
        stats,
        started,
    } = state;

    // Resolve the whole block's refs across cores. The index is frozen and
    // `get` is `&self`, so these lookups are independent; each one that misses
    // is its own outstanding read, which is how the queue depth rises. Results
    // are written positionally, so this is order-preserving and the sequential
    // loop below consumes them by offset. Decided once, here, and never re-read
    // from `phase`: the transition block
    // enters with phase Nodes and flips to Ways partway through its own element
    // loop, so testing the phase again below would consume a buffer this pass
    // never filled.
    let block_was_resolved = *phase == Phase::Ways;
    if block_was_resolved {
        resolve_refs.clear();
        prepared_ways.clear();
        // Ordered pre-pass. `take_sorted_dependency` walks a monotone cursor
        // over the sorted required-way list, so it cannot run in parallel or out
        // of order; it is cheap, and doing it here lets the expensive work below
        // know whether a way's resolved points must survive root encoding.
        for element in block.elements() {
            if let Element::Way(way) = element {
                let start = resolve_refs.len();
                resolve_refs.extend(way.refs());
                let emit_relation_input = relation_dependencies.is_some_and(|dependencies| {
                    take_sorted_dependency(
                        &dependencies.required_way_ids,
                        relation_dependency_cursor,
                        way.id(),
                    )
                });
                prepared_ways.push(PreparedWay {
                    refs_start: start,
                    refs_len: resolve_refs.len() - start,
                    emit_relation_input,
                    missing: 0,
                    points: Vec::new(),
                    root_geometry: None,
                });
            }
        }
        resolved.clear();
        resolved.resize(resolve_refs.len(), None);
        let store: &dyn NodeLocationStore = &*node_store;
        let pool = cpu_pool;
        // Both fan-outs share one `install` so the block makes a single
        // transition onto the pool rather than two.
        pool.install(|| {
            resolve_refs
                .par_iter()
                .zip(resolved.par_iter_mut())
                .for_each(|(&node_id, slot)| {
                    *slot = store.get(node_id);
                });

            // Second fan-out, this time one task per way rather than one per ref, so
            // WKB serialization, the polygonal tag scan, the winding shoelace, and
            // the bounds pass all come off the ordered loop too. Indexed by
            // construction, so element order is untouched.
            let ways: Vec<_> = block
                .elements()
                .filter_map(|element| match element {
                    Element::Way(way) => Some(way),
                    _ => None,
                })
                .collect();
            prepared_ways
                .par_iter_mut()
                .zip(ways.par_iter())
                .for_each(|(prepared, way)| {
                    let slice =
                        &resolved[prepared.refs_start..prepared.refs_start + prepared.refs_len];
                    prepared.missing = slice.iter().filter(|slot| slot.is_none()).count() as u64;
                    let points = resolve_way_coordinates(slice.iter().copied());
                    // Root encoding consumes the points and may reverse them to
                    // force CCW winding, so only clone when the relation path also
                    // needs an unmutated copy.
                    if prepared.emit_relation_input {
                        prepared.root_geometry =
                            encode_resolved_way_wkb(points.clone(), way.tags());
                        prepared.points = points;
                    } else {
                        prepared.root_geometry = encode_resolved_way_wkb(points, way.tags());
                    }
                });
        });
    }
    // Ordinal of the current way within `prepared_ways`. Advances for every way
    // seen so it stays aligned with element order.
    let mut resolve_cursor = 0usize;

    for element in block.elements() {
        match element {
            Element::Node(node) => {
                require_node_phase(*phase, node.id())?;
                let wkb = prepare_node(node.id(), node.lon(), node.lat(), node_store, stats)?;
                node_writer
                    .as_mut()
                    .expect("node writer remains open during node phase")
                    .add_node(
                        &node,
                        wkb.as_ref().map(|(wkb, _)| wkb.as_slice()),
                        wkb.as_ref().map(|(_, digest)| *digest),
                    )?;
            }
            Element::DenseNode(node) => {
                require_node_phase(*phase, node.id())?;
                let wkb = prepare_node(node.id(), node.lon(), node.lat(), node_store, stats)?;
                node_writer
                    .as_mut()
                    .expect("node writer remains open during node phase")
                    .add_dense_node(
                        &node,
                        wkb.as_ref().map(|(wkb, _)| wkb.as_slice()),
                        wkb.as_ref().map(|(_, digest)| *digest),
                    )?;
            }
            Element::Way(way) => {
                if last_way_id.is_some_and(|previous| way.id() <= previous) {
                    return Err(OsmPbfParquetError::InvalidArgument(format!(
                        "way {} did not follow the strictly increasing ID order promised by Sort.Type_then_ID",
                        way.id()
                    )));
                }
                *last_way_id = Some(way.id());
                if *phase == Phase::Nodes {
                    *phase = Phase::Ways;
                    node_store.freeze()?;
                    if let Some(mut writer) = node_writer.take() {
                        writer.finish().await?;
                    }
                    stats.node_phase_micros = started.elapsed().as_micros() as u64;
                    let index_stats = node_store.stats();
                    info!(
                        "node phase complete: {} coordinates, {} MiB index",
                        index_stats.entries,
                        index_stats.allocated_bytes / BYTES_IN_MB
                    );
                }

                stats.ways += 1;
                stats.input_way_refs += way.refs().len() as u64;
                // The prepared entry, when the parallel pass ran, already holds
                // this way's dependency decision, resolved points, and encoded
                // root geometry. Its ordinal advances for every way so it stays
                // aligned with element order.
                let prepared = block_was_resolved.then(|| {
                    let index = resolve_cursor;
                    resolve_cursor += 1;
                    &mut prepared_ways[index]
                });

                let emit_relation_input = match prepared.as_ref() {
                    Some(prepared) => prepared.emit_relation_input,
                    None => relation_dependencies.is_some_and(|dependencies| {
                        take_sorted_dependency(
                            &dependencies.required_way_ids,
                            relation_dependency_cursor,
                            way.id(),
                        )
                    }),
                };

                stats.way_refs += way.refs().len() as u64;
                let (points, prepared_root) = match prepared {
                    Some(prepared) => {
                        stats.missing_way_refs += prepared.missing;
                        (
                            std::mem::take(&mut prepared.points),
                            Some(prepared.root_geometry.take()),
                        )
                    }
                    None => {
                        let mut missing = 0u64;
                        let coordinates = way.refs().map(|node_id| {
                            let coordinate = node_store.get(node_id);
                            missing += u64::from(coordinate.is_none());
                            coordinate
                        });
                        let points = resolve_way_coordinates(coordinates);
                        stats.missing_way_refs += missing;
                        (points, None)
                    }
                };

                if emit_relation_input {
                    // Relation-member linework is an internal packed-coordinate
                    // store, never a published partition.
                    let publishable = relation_way_linestring_is_publishable(&points);
                    if let Some(store) = relation_way_store.as_deref_mut() {
                        let input = if publishable {
                            RelationWayInput::Coordinates(&points)
                        } else {
                            RelationWayInput::Null
                        };
                        store.append(way.id(), input)?;
                    }
                    stats.relation_member_ways += 1;
                    if !publishable {
                        stats.null_relation_member_ways += 1;
                    }
                }

                let geometry = match prepared_root {
                    Some(geometry) => geometry,
                    None => encode_resolved_way_wkb(points, way.tags()),
                };
                stats.emitted_ways += 1;
                match geometry {
                    Some(geometry) => {
                        match geometry.geometry_type {
                            WayGeometryType::LineString => stats.line_strings += 1,
                            WayGeometryType::Polygon => stats.polygons += 1,
                        }
                        way_writer.add_way(&way, Some(&geometry.wkb), Some(geometry.digest()))?;
                    }
                    None => {
                        stats.null_ways += 1;
                        way_writer.add_way(&way, None, None)?;
                    }
                }
            }
            Element::Relation(_) => {
                // The sorted-input precondition makes every remaining element
                // a relation. Return at the transition so the same owned block
                // can be replayed into the bounded relation writer.
                return Ok(true);
            }
        }
    }

    if let Some(writer) = node_writer.as_mut() {
        writer.cycle().await?;
    }
    way_writer.cycle().await?;
    Ok(false)
}

fn take_sorted_dependency(required: &[i64], cursor: &mut usize, way_id: i64) -> bool {
    while required
        .get(*cursor)
        .is_some_and(|required_id| *required_id < way_id)
    {
        *cursor += 1;
    }
    let matches = required
        .get(*cursor)
        .is_some_and(|required_id| *required_id == way_id);
    *cursor += usize::from(matches);
    matches
}

fn require_node_phase(phase: Phase, node_id: i64) -> OsmPbfParquetResult<()> {
    if phase != Phase::Nodes {
        return Err(OsmPbfParquetError::InvalidArgument(format!(
            "node {node_id} appeared after the way phase began despite Sort.Type_then_ID"
        )));
    }
    Ok(())
}

fn prepare_node(
    id: i64,
    lon: f64,
    lat: f64,
    store: &mut dyn NodeLocationStore,
    stats: &mut GeometryRunStats,
) -> OsmPbfParquetResult<Option<([u8; 21], ParsedGeometry)>> {
    let coordinate = CoordinateE7::from_degrees(lon, lat);
    if let Some(coordinate) = coordinate {
        store.insert(id, coordinate)?;
    }
    stats.nodes += 1;
    let wkb = coordinate.map(|coordinate| {
        (
            encode_coordinate_point_wkb(coordinate),
            point_digest(coordinate),
        )
    });
    stats.emitted_nodes += 1;
    stats.null_nodes += u64::from(wkb.is_none());
    Ok(wkb)
}

async fn ensure_output_empty(output: &str) -> OsmPbfParquetResult<()> {
    if let Ok(url) = Url::parse(output) {
        let store = AmazonS3Builder::from_env().with_url(url.clone()).build()?;
        let prefix = Path::parse(url.path().trim_start_matches('/'))?;
        let mut objects = store.list(Some(&prefix));
        if let Some(object) = objects.next().await {
            let object = object?;
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "geometry output {output:?} is not empty (found {:?})",
                object.location
            )));
        }
        return Ok(());
    }

    let path = std::path::Path::new(output);
    if !path.exists() {
        return Ok(());
    }
    if !path.is_dir() {
        return Err(OsmPbfParquetError::InvalidArgument(format!(
            "geometry output {output:?} exists and is not a directory"
        )));
    }
    if let Some(entry) = std::fs::read_dir(path)?.next() {
        let entry = entry?;
        return Err(OsmPbfParquetError::InvalidArgument(format!(
            "geometry output {output:?} is not empty (found {:?})",
            entry.file_name()
        )));
    }
    Ok(())
}

fn validate_scheme(path: &str) -> OsmPbfParquetResult<()> {
    if path.contains("://") {
        let url = Url::parse(path).map_err(|_| {
            OsmPbfParquetError::InvalidArgument(format!(
                "invalid URL '{path}', only s3:// and local paths are supported"
            ))
        })?;
        if url.scheme() != "s3" {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "unsupported URL scheme '{}', only s3:// and local paths are supported",
                url.scheme()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::take_sorted_dependency;

    #[test]
    fn sorted_dependency_cursor_is_a_linear_merge() {
        let required = [-3, 10, 12, 99];
        let mut cursor = 0;
        let matches: Vec<_> = [1, 10, 11, 12, 100]
            .into_iter()
            .map(|way_id| take_sorted_dependency(&required, &mut cursor, way_id))
            .collect();

        assert_eq!(matches, [false, true, false, true, false]);
        assert_eq!(cursor, required.len());
    }
}
