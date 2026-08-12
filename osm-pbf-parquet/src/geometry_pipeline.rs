//! Streaming geometry generation for sidecar and inline output layouts.
//!
//! This path is intentionally separate from the wide raw-Parquet transcode.
//! Complete mode reads a `Sort.Type_then_ID` PBF once: node coordinates are
//! indexed before ways and every node/way geometry is emitted immediately.
//! Overture Base mode first range-reads the relation tail to select direct
//! member-way dependencies, then performs the same forward stream while
//! filtering public roots. Sidecar output publishes relation-member ways as a
//! separate raw LineString partition; inline output keeps that intermediate
//! local. An explicit Overture-Base-only experiment can also
//! retain those roots, persist their resolved linework in local scratch, and
//! assemble relation Polygon/MultiPolygon rows with the pure-Rust `i_overlay`
//! backend. That backend is deterministic but is not JTS/Sedona exact.
//!
//! The first retained-root implementation is intentionally region-scale: it
//! keeps selected relation tags and members in memory after the tail prescan.
//! A planet run needs a separate root spool before this becomes its topology
//! architecture.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Instant;

use clap::{Parser, ValueEnum};
use futures_util::StreamExt;
use log::{info, warn};
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use osmpbf::{AsyncBlobReader, BlobDecode, Element, PrimitiveBlock, Relation};
use rayon::prelude::*;
use sysinfo::{CpuRefreshKind, RefreshKind, System};
use url::Url;

use crate::error::{OsmPbfParquetError, OsmPbfParquetResult};
use crate::geometry::{
    CoordinateE7, WayGeometryType, encode_coordinate_point_wkb, encode_relation_way_linestring_wkb,
    encode_resolved_way_wkb, resolve_way_coordinates,
};
use crate::geometry_input::GeometryInput;
use crate::geometry_sidecar::{GeometryPartition, GeometrySidecarOptions, GeometrySidecarWriter};
use crate::inline_geometry::{
    InlineGeometryOptions, InlineGeometryOutputTarget, InlineGeometryWriter, OwnedInlineRow,
    estimated_inline_dense_node_bytes, estimated_inline_node_bytes,
};
use crate::mmap_rank_node_location::{
    MmapRankConfig, MmapRankNodeLocationStore, ScratchPersistence,
};
use crate::node_location::{DuplicatePolicy, NodeLocationStore, SparseNodeLocationStore};
use crate::osm_arrow::OSMType;
use crate::overture_base_filter::{BaseElementKind, is_tight_base_root_candidate};
use crate::relation_prescan::{
    RelationDependencySelection, RelationPrescanResult, RelationTailPrescan, SelectedRelation,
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
use crate::spatial_layout::{
    BoundedSpatialBuffer, Crs84BoundsE7, DensityWeightedCuts, HilbertHistogram,
    MAX_DENSITY_HISTOGRAM_BINS, OverflowPolicy, SpatialLane, SpatialLayout, SpatialLayoutStats,
    hilbert_key_in_domain,
};

const BYTES_IN_MB: usize = 1024 * 1024;
const INITIAL_RELATION_TAIL_WINDOW_BYTES: u64 = 1024 * 1024 * 1024;
const BYTES_IN_GIB: u64 = 1024 * 1024 * 1024;
/// Caps WKB retained between parallel topology and the sequential writer.
const RELATION_TOPOLOGY_CHUNK_RELATIONS: usize = 256;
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

    /// Output root. Base mode also writes type=relation_way; the experimental
    /// topology opt-in additionally writes type=relation.
    #[arg(short, long, default_value = "./geometry")]
    pub output: String,

    /// Published row layout. Sidecar writes only id+geometry; inline modes
    /// append geometry+bbox to the existing raw OSM columns. Spatial mode
    /// performs a bounded Hilbert-key reorder within coarse output buckets.
    #[arg(long, value_enum, default_value_t = GeometryOutputLayout::Sidecar)]
    pub output_layout: GeometryOutputLayout,

    /// Number of coarse Hilbert ranges for `--output-layout inline-spatial`.
    /// The supported direct-stream experiment keeps this equal to active
    /// writers; more logical lanes force immutable-file eviction churn.
    #[arg(long, default_value_t = 4)]
    pub spatial_buckets: usize,

    /// Total approximate heap budget for owned rows awaiting bounded spatial
    /// sorting, divided across the coarse buckets and overflow lane.
    #[arg(long, default_value_t = 256)]
    pub spatial_buffer_mb: usize,

    /// Coarse Hilbert cut planner. `node-density` performs one lightweight
    /// node-prefix prescan and weights bins by the exact inline row estimator.
    #[arg(long, value_enum, default_value_t = SpatialCutStrategy::Equal)]
    pub spatial_cut_strategy: SpatialCutStrategy,

    /// Power-of-two Hilbert histogram bins for `node-density` cuts.
    #[arg(long, default_value_t = 65_536)]
    pub spatial_density_bins: usize,

    /// Maximum live Arrow/Parquet lane writers in spatial output. For direct
    /// object-store streaming, set this equal to `--spatial-buckets`.
    #[arg(long, default_value_t = 4)]
    pub spatial_active_writers: usize,

    /// Geometry working set to emit. `overture-base` is pinned in the binary
    /// and includes direct relation-member way dependencies without following
    /// nested relations.
    #[arg(long, value_enum, default_value_t = GeometryProfile::Complete)]
    pub profile: GeometryProfile,

    /// Run only the Overture Base relation dependency prescan. No geometry or
    /// output directory is created. Intended for scope and range-I/O audits.
    #[arg(long)]
    pub dependency_report_only: bool,

    /// Build and freeze only the selected node index, create no geometry
    /// output, and stop at the first way. Mutually exclusive with the relation
    /// dependency report.
    #[arg(long)]
    pub node_index_report_only: bool,

    /// Zstd compression level, 1-22, or 0 for no compression.
    #[arg(long, default_value_t = 3)]
    pub compression: u8,

    /// Tokio runtime and experimental relation-topology worker count. PBF
    /// decode and node/way construction still preserve block order.
    #[arg(long)]
    pub worker_threads: Option<usize>,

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

    /// EXPERIMENTAL, REGION-SCALE: assemble selected Overture Base relations
    /// with deterministic pure-Rust i_overlay topology. This is not JTS/Sedona
    /// exact and currently retains selected roots in memory.
    #[arg(long)]
    pub experimental_relation_topology: bool,

    /// Existing local directory under which the experimental relation backend
    /// creates one unique relation-way store child.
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

/// Baked-in geometry working-set profiles.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum GeometryProfile {
    /// Emit every node and way, matching the original sidecar experiment.
    #[default]
    Complete,
    /// Emit rule-anchored Overture Base root candidates pinned to
    /// tf-data-platform ddb5b13b, plus direct relation-member way inputs.
    OvertureBase,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum GeometryOutputLayout {
    /// Narrow `(id, geometry)` reference/consumer sidecars.
    #[default]
    Sidecar,
    /// Existing raw OSM columns followed by geometry and bbox, in input ID
    /// order, streamed directly to the final files.
    InlineId,
    /// The inline schema, routed into coarse Hilbert ranges and sorted in
    /// bounded chunks within each range.
    InlineSpatial,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum SpatialCutStrategy {
    #[default]
    Equal,
    NodeDensity,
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
        if self.dependency_report_only && self.profile != GeometryProfile::OvertureBase {
            return Err(OsmPbfParquetError::InvalidArgument(
                "--dependency-report-only requires --profile overture-base".to_string(),
            ));
        }
        if self.dependency_report_only && self.node_index_report_only {
            return Err(OsmPbfParquetError::InvalidArgument(
                "--dependency-report-only and --node-index-report-only are mutually exclusive"
                    .to_string(),
            ));
        }
        if self.experimental_relation_topology {
            if self.profile != GeometryProfile::OvertureBase {
                return Err(OsmPbfParquetError::InvalidArgument(
                    "--experimental-relation-topology requires --profile overture-base".to_string(),
                ));
            }
            if self.dependency_report_only || self.node_index_report_only {
                return Err(OsmPbfParquetError::InvalidArgument(
                    "--experimental-relation-topology writes geometry and cannot be combined with a report-only mode"
                        .to_string(),
                ));
            }
            if self.relation_scratch_dir.is_none() {
                return Err(OsmPbfParquetError::InvalidArgument(
                    "--relation-scratch-dir is required for --experimental-relation-topology"
                        .to_string(),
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
                "--relation-scratch-dir and --keep-relation-store require --experimental-relation-topology"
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
            || self.spatial_buckets == 0
            || self.spatial_buffer_mb == 0
            || self.spatial_density_bins == 0
            || self.spatial_active_writers == 0
        {
            return Err(OsmPbfParquetError::InvalidArgument(
                "worker, buffer, batch, file, row-group, and spatial limits must be greater than zero"
                    .to_string(),
            ));
        }
        if !self.spatial_buckets.is_power_of_two() || self.spatial_buckets > 256 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "--spatial-buckets must be a power of two no greater than 256".to_string(),
            ));
        }
        if !self.spatial_density_bins.is_power_of_two()
            || self.spatial_density_bins > MAX_DENSITY_HISTOGRAM_BINS
        {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "--spatial-density-bins must be a power of two no greater than {MAX_DENSITY_HISTOGRAM_BINS}"
            )));
        }
        if self.spatial_active_writers > self.spatial_buckets + 1 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "--spatial-active-writers cannot exceed spatial buckets plus the overflow lane"
                    .to_string(),
            ));
        }
        if self.output_layout != GeometryOutputLayout::InlineSpatial
            && self.spatial_cut_strategy != SpatialCutStrategy::Equal
        {
            return Err(OsmPbfParquetError::InvalidArgument(
                "--spatial-cut-strategy node-density requires --output-layout inline-spatial"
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
            let system = System::new_with_specifics(
                RefreshKind::nothing().with_cpu(CpuRefreshKind::nothing()),
            );
            system.cpus().len().max(1)
        })
    }
}

#[derive(Debug, Default)]
pub struct GeometryRunStats {
    pub blobs: u64,
    pub nodes: u64,
    pub emitted_nodes: u64,
    pub filtered_nodes: u64,
    pub null_nodes: u64,
    pub ways: u64,
    pub emitted_ways: u64,
    pub filtered_ways: u64,
    pub relation_member_ways: u64,
    pub missing_relation_member_ways: u64,
    pub null_relation_member_ways: u64,
    pub null_ways: u64,
    pub line_strings: u64,
    pub polygons: u64,
    pub input_way_refs: u64,
    pub way_refs: u64,
    pub missing_way_refs: u64,
    pub selected_relations: u64,
    pub relation_member_occurrences: u64,
    pub relation_member_way_ids: u64,
    pub ignored_relation_members: u64,
    pub excluded_subarea_members: u64,
    pub relation_prescan_micros: u64,
    pub relation_prescan_start_offset: u64,
    pub relation_prescan_bytes: u64,
    pub emitted_relations: u64,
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
    pub relation_topology_worker_threads: u64,
    pub relation_topology_chunk_relations: u64,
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
    pub stopped_at_ways: bool,
    pub stopped_at_relations: bool,
    pub node_phase_micros: u64,
    pub way_phase_micros: u64,
    pub relation_phase_micros: u64,
    pub spatial_density_prescan_micros: u64,
    /// Logical framed PBF bytes consumed; excludes object-store prefetch.
    pub spatial_density_prescan_logical_bytes: u64,
    pub spatial_density_prescan_nodes: u64,
    pub spatial_density_prescan_emitted_nodes: u64,
    pub spatial_density_prescan_weight: u64,
    pub spatial_density_histogram_saturated: bool,
    pub spatial_density_effective_buckets: u64,
    pub spatial_density_fell_back_to_equal_ranges: bool,
    pub spatial_buffer_peak_rows: u64,
    pub spatial_buffer_peak_bytes: u64,
    pub spatial_buffer_flushes: u64,
    pub spatial_buffer_capacity_flushes: u64,
    pub spatial_buffer_oversized_rows: u64,
    pub spatial_writer_peak_active: u64,
    pub spatial_writer_opens: u64,
    pub spatial_writer_reuses: u64,
    pub spatial_writer_evictions: u64,
    pub spatial_writer_files: u64,
    pub spatial_writer_peak_arrow_pending_bytes: u64,
    pub spatial_writer_peak_parquet_bytes: u64,
    pub spatial_writer_peak_encoded_row_group_bytes: u64,
    pub spatial_writer_estimated_multipart_buffer_bytes: u64,
    pub spatial_overflow_rows: u64,
    pub spatial_overflow_bytes: u64,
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
}

struct BasePrescan {
    result: RelationPrescanResult,
    start_offset: u64,
    bytes_read: u64,
    elapsed_micros: u64,
}

struct SpatialDensityPlan {
    cuts: DensityWeightedCuts,
    elapsed_micros: u64,
    logical_bytes: u64,
    input_nodes: u64,
    emitted_nodes: u64,
    emitted_weight: u64,
}

async fn prescan_node_density(
    args: &GeometryArgs,
    input: &GeometryInput,
    domain: Crs84BoundsE7,
) -> OsmPbfParquetResult<SpatialDensityPlan> {
    let started = Instant::now();
    let reader = input.reader().await?;
    let mut blob_reader = AsyncBlobReader::new_at(reader, osmpbf::ByteOffset(0));
    let mut histogram = HilbertHistogram::new(args.spatial_density_bins)
        .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
    let mut input_nodes = 0u64;
    let mut emitted_nodes = 0u64;
    let mut emitted_weight = 0u64;
    let mut logical_bytes = 0u64;
    let mut saw_header = false;
    let mut reached_ways = false;

    while !reached_ways {
        let next = {
            let stream = blob_reader.stream();
            futures_util::pin_mut!(stream);
            stream.next().await
        };
        let Some(blob) = next else { break };
        let blob = blob.map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
        match blob
            .decode()
            .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?
        {
            BlobDecode::OsmHeader(header) => {
                if saw_header {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "input contains more than one OSM header".to_string(),
                    ));
                }
                saw_header = true;
                require_type_sorted(&header)?;
            }
            BlobDecode::OsmData(block) => {
                if !saw_header {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "OSM data appeared before its header".to_string(),
                    ));
                }
                for element in block.elements() {
                    let (coordinate, weight) = match element {
                        Element::Node(node) => {
                            input_nodes = input_nodes.saturating_add(1);
                            let emit = args.profile == GeometryProfile::Complete
                                || is_tight_base_root_candidate(BaseElementKind::Node, node.tags());
                            if !emit {
                                continue;
                            }
                            let coordinate = CoordinateE7::from_degrees(node.lon(), node.lat());
                            let geometry_bytes = usize::from(coordinate.is_some()) * 21;
                            (
                                coordinate,
                                estimated_inline_node_bytes(&node, geometry_bytes),
                            )
                        }
                        Element::DenseNode(node) => {
                            input_nodes = input_nodes.saturating_add(1);
                            let emit = args.profile == GeometryProfile::Complete
                                || is_tight_base_root_candidate(BaseElementKind::Node, node.tags());
                            if !emit {
                                continue;
                            }
                            let coordinate = CoordinateE7::from_degrees(node.lon(), node.lat());
                            let geometry_bytes = usize::from(coordinate.is_some()) * 21;
                            (
                                coordinate,
                                estimated_inline_dense_node_bytes(&node, geometry_bytes),
                            )
                        }
                        Element::Way(_) | Element::Relation(_) => {
                            reached_ways = true;
                            break;
                        }
                    };
                    emitted_nodes = emitted_nodes.saturating_add(1);
                    emitted_weight = emitted_weight.saturating_add(weight as u64);
                    if let Some(coordinate) = coordinate
                        && let Some(key) = hilbert_key_in_domain(coordinate, domain)
                    {
                        histogram.record(key, weight as u64);
                    }
                }
            }
            BlobDecode::Unknown(kind) => {
                return Err(OsmPbfParquetError::UnknownBlobType(kind.to_string()));
            }
        }
        logical_bytes = blob_reader
            .byte_offset()
            .map_or(logical_bytes, |offset| offset.0);
    }
    if !saw_header {
        return Err(OsmPbfParquetError::InvalidArgument(
            "input ended without an OSM header".to_string(),
        ));
    }
    let cuts = DensityWeightedCuts::from_histogram(&histogram, args.spatial_buckets as u32)
        .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
    Ok(SpatialDensityPlan {
        cuts,
        elapsed_micros: started.elapsed().as_micros() as u64,
        logical_bytes,
        input_nodes,
        emitted_nodes,
        emitted_weight,
    })
}

struct GeometryBlockState<'a> {
    phase: &'a mut Phase,
    node_store: &'a mut dyn NodeLocationStore,
    node_writer: &'a mut Option<GeometryOutputWriter>,
    way_writer: &'a mut GeometryOutputWriter,
    relation_way_writer: Option<&'a mut GeometrySidecarWriter>,
    relation_way_store: Option<&'a mut RelationWayStore>,
    profile: GeometryProfile,
    relation_dependencies: Option<&'a RelationDependencySelection>,
    relation_dependency_cursor: &'a mut usize,
    last_way_id: &'a mut Option<i64>,
    stats: &'a mut GeometryRunStats,
    started: Instant,
}

struct SpatialOutputWriter {
    layout: SpatialLayout,
    buffers: Vec<BoundedSpatialBuffer<OwnedInlineRow>>,
    writer_options: Vec<InlineGeometryOptions>,
    output_target: InlineGeometryOutputTarget,
    active_writers: Vec<Option<ActiveSpatialWriter>>,
    next_file_numbers: Vec<u64>,
    writer_limit: usize,
    buffered_rows: usize,
    buffered_bytes: usize,
    max_buffer_rows: usize,
    max_buffer_bytes: usize,
    access_clock: u64,
    stats: SpatialLayoutStats,
    telemetry: SpatialWriterTelemetry,
}

struct ActiveSpatialWriter {
    writer: InlineGeometryWriter,
    last_used: u64,
}

#[derive(Clone, Debug, Default)]
struct SpatialWriterTelemetry {
    peak_buffered_rows: usize,
    peak_buffered_bytes: usize,
    flushes: u64,
    capacity_flushes: u64,
    oversized_rows: u64,
    peak_active_writers: usize,
    writer_opens: u64,
    writer_reuses: u64,
    writer_evictions: u64,
    output_files: u64,
    peak_arrow_pending_bytes: usize,
    peak_parquet_memory_bytes: usize,
    peak_encoded_row_group_bytes: usize,
    overflow_rows: u64,
    overflow_bytes: u64,
}

enum GeometryOutputWriter {
    Sidecar(Box<GeometrySidecarWriter>),
    Inline(Box<InlineGeometryWriter>),
    Spatial(Box<SpatialOutputWriter>),
}

impl GeometryOutputWriter {
    async fn cycle(&mut self) -> OsmPbfParquetResult<()> {
        match self {
            Self::Sidecar(writer) => writer.cycle().await,
            Self::Inline(writer) => writer.cycle().await,
            // Spatial rows are flushed only when their explicit bounded
            // buffers fill; an input-block boundary does not imply a sort
            // boundary.
            Self::Spatial(_) => Ok(()),
        }
    }

    async fn finish(&mut self, stats: &mut GeometryRunStats) -> OsmPbfParquetResult<()> {
        match self {
            Self::Sidecar(writer) => writer.finish().await,
            Self::Inline(writer) => writer.finish().await,
            Self::Spatial(writer) => {
                writer.finish().await?;
                writer.record_run_stats(stats);
                Ok(())
            }
        }
    }
}

impl SpatialOutputWriter {
    fn new(
        args: &GeometryArgs,
        partition: OSMType,
        domain: Crs84BoundsE7,
        weighted_cuts: Option<DensityWeightedCuts>,
        output_target: InlineGeometryOutputTarget,
    ) -> OsmPbfParquetResult<Self> {
        // Extract-sized features should stay in ordinary lanes, while global
        // completions get their own file. The thresholds are deliberately
        // wider than Maine and can be revisited with the planet trace.
        let policy = OverflowPolicy::new(60 * 10_000_000, 30 * 10_000_000)
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
        let layout = weighted_cuts
            .map_or_else(
                || SpatialLayout::with_domain(args.spatial_buckets as u32, domain, policy),
                |cuts| SpatialLayout::with_cuts(domain, policy, cuts),
            )
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
        let lane_count = args.spatial_buckets + 1;
        let total_buffer_bytes =
            args.spatial_buffer_mb
                .checked_mul(BYTES_IN_MB)
                .ok_or_else(|| {
                    OsmPbfParquetError::InvalidArgument(
                        "spatial_buffer_mb is too large for this platform".to_string(),
                    )
                })?;
        let max_rows = NonZeroUsize::new(usize::MAX).expect("constant is nonzero");
        let max_bytes = NonZeroUsize::new(total_buffer_bytes).expect("validated nonzero");
        let make_options = |file_stem: String| InlineGeometryOptions {
            output: args.output.clone(),
            partition: partition.clone(),
            compression: args.compression,
            target_record_batch_bytes: args.record_batch_target_mb * BYTES_IN_MB,
            target_file_bytes: args.file_target_mb * BYTES_IN_MB,
            max_row_group_rows: args.max_row_group_count,
            flush_row_group_after_batch: true,
            object_store_buffer_bytes: 10 * BYTES_IN_MB,
            object_store_max_concurrency: 2,
            file_stem,
        };
        let buffers = (0..lane_count)
            .map(|_| BoundedSpatialBuffer::new(max_rows, max_bytes))
            .collect();
        let mut writer_options = (0..args.spatial_buckets)
            .map(|bucket| make_options(format!("{}_b{bucket:03}", partition.as_str())))
            .collect::<Vec<_>>();
        writer_options.push(make_options(format!("{}_overflow", partition.as_str())));
        Ok(Self {
            stats: SpatialLayoutStats::for_layout(&layout),
            layout,
            buffers,
            writer_options,
            output_target,
            active_writers: (0..lane_count).map(|_| None).collect(),
            next_file_numbers: vec![0; lane_count],
            writer_limit: args.spatial_active_writers,
            buffered_rows: 0,
            buffered_bytes: 0,
            max_buffer_rows: usize::MAX,
            max_buffer_bytes: total_buffer_bytes,
            access_clock: 0,
            telemetry: SpatialWriterTelemetry::default(),
        })
    }

    async fn add(&mut self, row: OwnedInlineRow) -> OsmPbfParquetResult<()> {
        let placement = match row.bounds_e7() {
            Some(bounds) => {
                let bounds = Crs84BoundsE7::new(bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax)
                    .ok_or_else(|| {
                        OsmPbfParquetError::InvalidArgument(format!(
                            "inline row {} has invalid E7 bounds",
                            row.id()
                        ))
                    })?;
                self.layout.place_bounds(row.id(), bounds)
            }
            None => self.layout.place_missing(row.id()),
        };
        let approximate_bytes = conservative_spatial_row_bytes(&row);
        self.stats
            .record(placement, row.estimated_bytes() as u64)
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
        let lane = match placement.lane {
            SpatialLane::Bucket(bucket) => bucket as usize,
            SpatialLane::Overflow(_) => {
                self.telemetry.overflow_rows = self.telemetry.overflow_rows.saturating_add(1);
                self.telemetry.overflow_bytes = self
                    .telemetry
                    .overflow_bytes
                    .saturating_add(approximate_bytes as u64);
                self.buffers.len() - 1
            }
        };
        if approximate_bytes > self.max_buffer_bytes || 1 > self.max_buffer_rows {
            self.telemetry.oversized_rows = self.telemetry.oversized_rows.saturating_add(1);
            self.write_rows(
                lane,
                vec![crate::spatial_layout::BufferedSpatialRow {
                    placement,
                    approximate_bytes,
                    value: row,
                }],
            )
            .await?;
            return Ok(());
        }
        while self.buffered_bytes.saturating_add(approximate_bytes) > self.max_buffer_bytes
            || self.buffered_rows == self.max_buffer_rows
        {
            let victim = self.largest_nonempty_buffer().ok_or_else(|| {
                OsmPbfParquetError::InvalidArgument(
                    "spatial buffer could not free capacity for an admissible row".to_string(),
                )
            })?;
            self.telemetry.capacity_flushes = self.telemetry.capacity_flushes.saturating_add(1);
            self.flush_lane(victim).await?;
        }
        self.buffers[lane]
            .try_push(placement, approximate_bytes, row)
            .map_err(|_| {
                OsmPbfParquetError::InvalidArgument(
                    "spatial lane rejected a row admitted by global accounting".to_string(),
                )
            })?;
        self.buffered_rows += 1;
        self.buffered_bytes += approximate_bytes;
        self.telemetry.peak_buffered_rows =
            self.telemetry.peak_buffered_rows.max(self.buffered_rows);
        self.telemetry.peak_buffered_bytes =
            self.telemetry.peak_buffered_bytes.max(self.buffered_bytes);
        Ok(())
    }

    fn largest_nonempty_buffer(&self) -> Option<usize> {
        self.buffers
            .iter()
            .enumerate()
            .filter(|(_, buffer)| !buffer.is_empty())
            .max_by_key(|(index, buffer)| {
                (
                    buffer.approximate_bytes(),
                    buffer.len(),
                    std::cmp::Reverse(*index),
                )
            })
            .map(|(index, _)| index)
    }

    async fn flush_lane(&mut self, lane: usize) -> OsmPbfParquetResult<()> {
        let rows = self.buffers[lane].take_sorted();
        if rows.is_empty() {
            return Ok(());
        }
        let bytes = rows.iter().fold(0usize, |total, row| {
            total.saturating_add(row.approximate_bytes)
        });
        self.buffered_rows = self.buffered_rows.saturating_sub(rows.len());
        self.buffered_bytes = self.buffered_bytes.saturating_sub(bytes);
        self.write_rows(lane, rows).await
    }

    async fn write_rows(
        &mut self,
        lane: usize,
        rows: Vec<crate::spatial_layout::BufferedSpatialRow<OwnedInlineRow>>,
    ) -> OsmPbfParquetResult<()> {
        self.ensure_writer(lane).await?;
        for row in rows {
            let pending_bytes = {
                let active = self.active_writers[lane]
                    .as_mut()
                    .expect("ensure_writer opens the requested lane");
                active.writer.add_owned(row.value)?;
                active.writer.pending_approximate_bytes()
            };
            self.telemetry.peak_arrow_pending_bytes =
                self.telemetry.peak_arrow_pending_bytes.max(pending_bytes);
            self.active_writers[lane]
                .as_mut()
                .expect("requested writer remains active")
                .writer
                .cycle()
                .await?;
            self.record_active_writer_peaks(lane);
        }
        self.active_writers[lane]
            .as_mut()
            .expect("requested writer remains active")
            .writer
            .flush()
            .await?;
        self.record_active_writer_peaks(lane);
        self.telemetry.flushes = self.telemetry.flushes.saturating_add(1);
        Ok(())
    }

    fn record_active_writer_peaks(&mut self, lane: usize) {
        let active = self.active_writers[lane]
            .as_ref()
            .expect("requested writer remains active");
        self.telemetry.peak_parquet_memory_bytes = self
            .telemetry
            .peak_parquet_memory_bytes
            .max(active.writer.peak_parquet_memory_bytes());
        self.telemetry.peak_encoded_row_group_bytes = self
            .telemetry
            .peak_encoded_row_group_bytes
            .max(active.writer.peak_in_progress_parquet_bytes());
    }

    async fn ensure_writer(&mut self, lane: usize) -> OsmPbfParquetResult<()> {
        self.access_clock = self.access_clock.saturating_add(1);
        if let Some(active) = self.active_writers[lane].as_mut() {
            active.last_used = self.access_clock;
            self.telemetry.writer_reuses = self.telemetry.writer_reuses.saturating_add(1);
            return Ok(());
        }
        if self.active_writer_count() >= self.writer_limit {
            let victim = self
                .active_writers
                .iter()
                .enumerate()
                .filter_map(|(index, active)| {
                    active.as_ref().map(|active| (active.last_used, index))
                })
                .min()
                .map(|(_, index)| index)
                .expect("a full nonzero writer pool has an eviction victim");
            self.close_writer(victim).await?;
            self.telemetry.writer_evictions = self.telemetry.writer_evictions.saturating_add(1);
        }
        let writer = InlineGeometryWriter::with_output_target_at(
            self.writer_options[lane].clone(),
            self.output_target.clone(),
            self.next_file_numbers[lane],
        )?;
        self.active_writers[lane] = Some(ActiveSpatialWriter {
            writer,
            last_used: self.access_clock,
        });
        self.telemetry.writer_opens = self.telemetry.writer_opens.saturating_add(1);
        self.telemetry.peak_active_writers = self
            .telemetry
            .peak_active_writers
            .max(self.active_writer_count());
        Ok(())
    }

    async fn close_writer(&mut self, lane: usize) -> OsmPbfParquetResult<()> {
        let Some(mut active) = self.active_writers[lane].take() else {
            return Ok(());
        };
        active.writer.finish().await?;
        let next = active.writer.next_file_number();
        self.telemetry.output_files = self
            .telemetry
            .output_files
            .saturating_add(next.saturating_sub(self.next_file_numbers[lane]));
        self.next_file_numbers[lane] = next;
        Ok(())
    }

    async fn finish(&mut self) -> OsmPbfParquetResult<()> {
        for index in 0..self.buffers.len() {
            self.flush_lane(index).await?;
        }
        for index in 0..self.active_writers.len() {
            self.close_writer(index).await?;
        }
        Ok(())
    }

    fn active_writer_count(&self) -> usize {
        self.active_writers
            .iter()
            .filter(|writer| writer.is_some())
            .count()
    }

    fn record_run_stats(&self, stats: &mut GeometryRunStats) {
        stats.spatial_buffer_peak_rows = stats
            .spatial_buffer_peak_rows
            .max(self.telemetry.peak_buffered_rows as u64);
        stats.spatial_buffer_peak_bytes = stats
            .spatial_buffer_peak_bytes
            .max(self.telemetry.peak_buffered_bytes as u64);
        stats.spatial_buffer_flushes = stats
            .spatial_buffer_flushes
            .saturating_add(self.telemetry.flushes);
        stats.spatial_buffer_capacity_flushes = stats
            .spatial_buffer_capacity_flushes
            .saturating_add(self.telemetry.capacity_flushes);
        stats.spatial_buffer_oversized_rows = stats
            .spatial_buffer_oversized_rows
            .saturating_add(self.telemetry.oversized_rows);
        stats.spatial_writer_peak_active = stats
            .spatial_writer_peak_active
            .max(self.telemetry.peak_active_writers as u64);
        stats.spatial_writer_opens = stats
            .spatial_writer_opens
            .saturating_add(self.telemetry.writer_opens);
        stats.spatial_writer_reuses = stats
            .spatial_writer_reuses
            .saturating_add(self.telemetry.writer_reuses);
        stats.spatial_writer_evictions = stats
            .spatial_writer_evictions
            .saturating_add(self.telemetry.writer_evictions);
        stats.spatial_writer_files = stats
            .spatial_writer_files
            .saturating_add(self.telemetry.output_files);
        stats.spatial_writer_peak_arrow_pending_bytes = stats
            .spatial_writer_peak_arrow_pending_bytes
            .max(self.telemetry.peak_arrow_pending_bytes as u64);
        stats.spatial_writer_peak_parquet_bytes = stats
            .spatial_writer_peak_parquet_bytes
            .max(self.telemetry.peak_parquet_memory_bytes as u64);
        stats.spatial_writer_peak_encoded_row_group_bytes = stats
            .spatial_writer_peak_encoded_row_group_bytes
            .max(self.telemetry.peak_encoded_row_group_bytes as u64);
        let multipart_baseline = self.writer_options.first().map_or(0, |options| {
            options
                .estimated_multipart_buffer_bytes()
                .saturating_mul(self.writer_limit)
        });
        stats.spatial_writer_estimated_multipart_buffer_bytes = stats
            .spatial_writer_estimated_multipart_buffer_bytes
            .max(multipart_baseline as u64);
        stats.spatial_overflow_rows = stats
            .spatial_overflow_rows
            .saturating_add(self.telemetry.overflow_rows);
        stats.spatial_overflow_bytes = stats
            .spatial_overflow_bytes
            .saturating_add(self.telemetry.overflow_bytes);
    }
}

fn conservative_spatial_row_bytes(row: &OwnedInlineRow) -> usize {
    row.estimated_bytes().saturating_add(std::mem::size_of::<
        crate::spatial_layout::BufferedSpatialRow<OwnedInlineRow>,
    >())
}

/// Build valid GeoParquet geometry output without materializing way refs in a
/// query engine. Inline layouts attach geometry to the raw row while it is
/// already in memory; sidecar remains the narrow comparison/reference layout.
pub async fn geometry_sidecar_driver(args: GeometryArgs) -> OsmPbfParquetResult<GeometryRunStats> {
    args.validate()?;
    if args.output_layout == GeometryOutputLayout::InlineSpatial
        && args.spatial_active_writers < args.spatial_buckets
    {
        warn!(
            "experimental spatial writer pool has {} active slots for {} immutable output lanes; interleaved input can finalize many files below the {} MiB target",
            args.spatial_active_writers, args.spatial_buckets, args.file_target_mb
        );
    }
    let started = Instant::now();
    if !args.dependency_report_only && !args.node_index_report_only {
        ensure_output_empty(&args.output).await?;
    }

    let input = GeometryInput::open(
        &args.input,
        args.input_buffer_size_mb.saturating_mul(BYTES_IN_MB),
    )
    .await?;
    let spatial_domain = if args.output_layout == GeometryOutputLayout::InlineSpatial {
        Some(read_spatial_domain(&input).await?)
    } else {
        None
    };
    if args.node_index_report_only {
        return node_index_report(&args, &input, started).await;
    }
    let spatial_density_plan = if args.output_layout == GeometryOutputLayout::InlineSpatial
        && args.spatial_cut_strategy == SpatialCutStrategy::NodeDensity
    {
        Some(
            prescan_node_density(
                &args,
                &input,
                spatial_domain.expect("spatial output read its header domain"),
            )
            .await?,
        )
    } else {
        None
    };
    let base_prescan = if args.profile == GeometryProfile::OvertureBase {
        Some(prescan_base_relations(&input, args.experimental_relation_topology).await?)
    } else {
        None
    };
    let mut stats = GeometryRunStats::default();
    if let Some(plan) = spatial_density_plan.as_ref() {
        stats.spatial_density_prescan_micros = plan.elapsed_micros;
        stats.spatial_density_prescan_logical_bytes = plan.logical_bytes;
        stats.spatial_density_prescan_nodes = plan.input_nodes;
        stats.spatial_density_prescan_emitted_nodes = plan.emitted_nodes;
        stats.spatial_density_prescan_weight = plan.emitted_weight;
        stats.spatial_density_histogram_saturated = plan.cuts.histogram_counters_saturated();
        stats.spatial_density_effective_buckets = plan.cuts.effective_nonempty_buckets() as u64;
        stats.spatial_density_fell_back_to_equal_ranges = plan.cuts.fell_back_to_equal_ranges();
    }
    if let Some(prescan) = base_prescan.as_ref() {
        record_base_prescan_stats(&mut stats, prescan);
    }
    if args.dependency_report_only {
        stats.total_micros = started.elapsed().as_micros() as u64;
        info!("geometry dependency report complete: {stats:?}");
        return Ok(stats);
    }
    let forward_started = Instant::now();

    let reader = input.reader().await?;
    let mut blob_reader = AsyncBlobReader::new(reader);
    let stream = blob_reader.stream();
    futures_util::pin_mut!(stream);

    let mut node_store = create_node_store(&args)?;
    if let Some(path) = node_store.backing_path() {
        info!("mmap-rank node index path: {}", path.display());
    }
    let (created_relation_way_store, mut relation_store_cleanup) =
        create_relation_way_store(&args, base_prescan.as_ref())?;
    // Declare the mmap-owning store after its cleanup guard so error unwinding
    // closes mappings before attempting to remove their directory.
    let mut relation_way_store = created_relation_way_store;
    if let Some(store) = relation_way_store.as_ref() {
        info!(
            "experimental non-JTS-exact relation-way store path: {}",
            store.directory().display()
        );
    }

    let common_options = |partition| GeometrySidecarOptions {
        output: args.output.clone(),
        partition,
        compression: args.compression,
        target_record_batch_bytes: args.record_batch_target_mb * BYTES_IN_MB,
        target_file_bytes: args.file_target_mb * BYTES_IN_MB,
        max_row_group_rows: args.max_row_group_count,
    };
    let inline_options = |partition: OSMType| InlineGeometryOptions {
        output: args.output.clone(),
        file_stem: partition.as_str().to_string(),
        partition,
        compression: args.compression,
        target_record_batch_bytes: args.record_batch_target_mb * BYTES_IN_MB,
        target_file_bytes: args.file_target_mb * BYTES_IN_MB,
        max_row_group_rows: args.max_row_group_count,
        flush_row_group_after_batch: false,
        object_store_buffer_bytes: 10 * BYTES_IN_MB,
        object_store_max_concurrency: 8,
    };
    // All spatial lane writers share one parsed object-store client and prefix.
    // Reopening a logical lane must not rebuild an S3 client on every eviction.
    let spatial_output_target = (args.output_layout == GeometryOutputLayout::InlineSpatial)
        .then(|| InlineGeometryOutputTarget::from_output(&args.output))
        .transpose()?;
    let mut node_writer = Some(match args.output_layout {
        GeometryOutputLayout::Sidecar => GeometryOutputWriter::Sidecar(Box::new(
            GeometrySidecarWriter::new(common_options(GeometryPartition::Node))?,
        )),
        GeometryOutputLayout::InlineId => GeometryOutputWriter::Inline(Box::new(
            InlineGeometryWriter::new(inline_options(OSMType::Node))?,
        )),
        GeometryOutputLayout::InlineSpatial => {
            GeometryOutputWriter::Spatial(Box::new(SpatialOutputWriter::new(
                &args,
                OSMType::Node,
                spatial_domain.expect("spatial output read its header domain"),
                spatial_density_plan.as_ref().map(|plan| plan.cuts.clone()),
                spatial_output_target
                    .as_ref()
                    .expect("spatial output creates a shared target")
                    .clone(),
            )?))
        }
    });
    let mut way_writer = match args.output_layout {
        GeometryOutputLayout::Sidecar => GeometryOutputWriter::Sidecar(Box::new(
            GeometrySidecarWriter::new(common_options(GeometryPartition::Way))?,
        )),
        GeometryOutputLayout::InlineId => GeometryOutputWriter::Inline(Box::new(
            InlineGeometryWriter::new(inline_options(OSMType::Way))?,
        )),
        GeometryOutputLayout::InlineSpatial => {
            GeometryOutputWriter::Spatial(Box::new(SpatialOutputWriter::new(
                &args,
                OSMType::Way,
                spatial_domain.expect("spatial output read its header domain"),
                spatial_density_plan.as_ref().map(|plan| plan.cuts.clone()),
                spatial_output_target
                    .as_ref()
                    .expect("spatial output creates a shared target")
                    .clone(),
            )?))
        }
    };
    // Relation-member lines are an observable reference artifact only in
    // sidecar mode. Inline mode keeps them solely in the bounded local store.
    let mut relation_way_writer = (args.output_layout == GeometryOutputLayout::Sidecar)
        .then_some(base_prescan.as_ref())
        .flatten()
        .map(|_| GeometrySidecarWriter::new(common_options(GeometryPartition::RelationWay)))
        .transpose()?;
    let mut relation_writer = args
        .experimental_relation_topology
        .then(|| match args.output_layout {
            GeometryOutputLayout::Sidecar => {
                GeometrySidecarWriter::new(common_options(GeometryPartition::Relation))
                    .map(Box::new)
                    .map(GeometryOutputWriter::Sidecar)
            }
            GeometryOutputLayout::InlineId => {
                InlineGeometryWriter::new(inline_options(OSMType::Relation))
                    .map(Box::new)
                    .map(GeometryOutputWriter::Inline)
            }
            GeometryOutputLayout::InlineSpatial => SpatialOutputWriter::new(
                &args,
                OSMType::Relation,
                spatial_domain.expect("spatial output read its header domain"),
                spatial_density_plan.as_ref().map(|plan| plan.cuts.clone()),
                spatial_output_target
                    .as_ref()
                    .expect("spatial output creates a shared target")
                    .clone(),
            )
            .map(Box::new)
            .map(GeometryOutputWriter::Spatial),
        })
        .transpose()?;

    let mut saw_header = false;
    let mut phase = Phase::Nodes;
    let mut relation_dependency_cursor = 0usize;
    let mut last_way_id = None;

    while let Some(blob) = stream.next().await {
        let blob = blob.map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
        stats.blobs += 1;
        match blob
            .decode()
            .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?
        {
            BlobDecode::OsmHeader(header) => {
                if saw_header {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "input contains more than one OSM header".to_string(),
                    ));
                }
                saw_header = true;
                require_type_sorted(&header)?;
            }
            BlobDecode::OsmData(block) => {
                if !saw_header {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "OSM data appeared before its header".to_string(),
                    ));
                }
                let reached_relations = process_geometry_block(
                    &block,
                    GeometryBlockState {
                        phase: &mut phase,
                        node_store: node_store.as_mut(),
                        node_writer: &mut node_writer,
                        way_writer: &mut way_writer,
                        relation_way_writer: relation_way_writer.as_mut(),
                        relation_way_store: relation_way_store.as_mut(),
                        profile: args.profile,
                        relation_dependencies: base_prescan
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
                    stats.stopped_at_relations = true;
                    break;
                }
            }
            BlobDecode::Unknown(kind) => {
                return Err(OsmPbfParquetError::UnknownBlobType(kind.to_string()));
            }
        }
    }

    if let Some(mut writer) = node_writer.take() {
        writer.finish(&mut stats).await?;
    }
    way_writer.finish(&mut stats).await?;
    if let Some(writer) = relation_way_writer.as_mut() {
        writer.finish().await?;
    }

    node_store
        .freeze()
        .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
    if let Some(store) = relation_way_store.as_mut() {
        store
            .freeze()
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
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

    if args.experimental_relation_topology {
        let relation_started = Instant::now();
        let prescan = base_prescan
            .as_ref()
            .expect("validated experimental relation topology has a Base prescan");
        let store = relation_way_store
            .as_ref()
            .expect("experimental relation topology has a relation-way store");
        let writer = relation_writer
            .as_mut()
            .expect("experimental relation topology has a relation writer");
        write_relation_geometries(
            &prescan.result.dependencies.relations,
            store,
            writer,
            &mut stats,
            args.get_worker_threads(),
        )
        .await?;
        writer.finish(&mut stats).await?;
        stats.relation_phase_micros = relation_started.elapsed().as_micros() as u64;
    }

    drop(relation_way_store.take());
    stats.total_micros = started.elapsed().as_micros() as u64;
    info!("geometry output complete: {stats:?}");
    defer_node_index_cleanup(&mut stats, node_store.as_mut());
    stats.relation_store_cleanup = relation_store_cleanup.take();
    Ok(stats)
}

fn record_base_prescan_stats(stats: &mut GeometryRunStats, prescan: &BasePrescan) {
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
    prescan: Option<&BasePrescan>,
) -> OsmPbfParquetResult<(Option<RelationWayStore>, Option<RelationStoreCleanup>)> {
    if !args.experimental_relation_topology {
        return Ok((None, None));
    }

    let dependencies = &prescan
        .expect("validated experimental relation topology has a Base prescan")
        .result
        .dependencies;
    // Keep the store alive past the driver return so the binary can emit its
    // final telemetry. The private cleanup guard removes it when stats drop;
    // on any earlier error the local guard performs the same cleanup.
    let config = RelationWayStoreConfig::new(
        args.relation_scratch_dir
            .as_ref()
            .expect("validated experimental relation scratch directory"),
        args.relation_scratch_limit_bytes()?,
    )
    .with_persistence(ScratchPersistence::Keep);
    let store = RelationWayStore::create(config, &dependencies.required_way_ids)
        .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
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

async fn write_relation_geometries(
    relations: &[SelectedRelation],
    store: &RelationWayStore,
    writer: &mut GeometryOutputWriter,
    stats: &mut GeometryRunStats,
    worker_threads: usize,
) -> OsmPbfParquetResult<()> {
    let frozen_store = store
        .frozen_view()
        .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(worker_threads)
        .thread_name(|index| format!("relation-topology-{index}"))
        .build()
        .map_err(|error| {
            OsmPbfParquetError::InvalidArgument(format!(
                "could not create relation topology worker pool: {error}"
            ))
        })?;
    stats.relation_topology_worker_threads = pool.current_num_threads() as u64;
    stats.relation_topology_chunk_relations = RELATION_TOPOLOGY_CHUNK_RELATIONS as u64;

    for (chunk_index, chunk) in relations
        .chunks(RELATION_TOPOLOGY_CHUNK_RELATIONS)
        .enumerate()
    {
        // `par_iter` is indexed, so collecting preserves prescan order even
        // though individual relations complete out of order. Only this one
        // bounded chunk of owned WKB waits for the sequential writer.
        let built = pool.install(|| {
            chunk
                .par_iter()
                .map(|relation| build_relation_geometry(relation, frozen_store, &pool))
                .collect::<OsmPbfParquetResult<Vec<_>>>()
        })?;

        for (index_in_chunk, built) in built.into_iter().enumerate() {
            let relation_index = chunk_index * RELATION_TOPOLOGY_CHUNK_RELATIONS + index_in_chunk;
            record_built_relation_stats(stats, &built);
            match writer {
                GeometryOutputWriter::Sidecar(writer) => {
                    writer.add(built.relation_id, built.geometry.as_deref())?;
                }
                GeometryOutputWriter::Inline(writer) => {
                    let relation = &relations[relation_index];
                    writer.add_owned(OwnedInlineRow::from_selected_relation(
                        relation,
                        built.geometry,
                    )?)?;
                }
                GeometryOutputWriter::Spatial(writer) => {
                    let relation = &relations[relation_index];
                    writer
                        .add(OwnedInlineRow::from_selected_relation(
                            relation,
                            built.geometry,
                        )?)
                        .await?;
                }
            }
            if relation_index % 4096 == 4095 {
                writer.cycle().await?;
            }
        }
    }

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
        match store
            .lookup_way(member.id)
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?
        {
            Some(RelationWayLookup::Coordinates(range)) => {
                let mut coordinates = Vec::with_capacity(range.len());
                range
                    .decode_into(&mut coordinates)
                    .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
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
    )
    .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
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
            }
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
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
    stats.emitted_relations += 1;
    stats.null_relations += u64::from(built.geometry.is_none());
    stats.relation_topology_relations_ge_100ms +=
        u64::from(built.elapsed_micros >= SLOW_RELATION_MICROS);
    if stats.relation_topology_slowest_relation_id.is_none()
        || built.elapsed_micros > stats.relation_topology_slowest_relation_micros
    {
        stats.relation_topology_slowest_relation_id = Some(built.relation_id);
        stats.relation_topology_slowest_relation_micros = built.elapsed_micros;
    }
}

fn is_overture_base_relation(relation: &Relation<'_>) -> bool {
    is_tight_base_root_candidate(BaseElementKind::Relation, relation.tags())
}

async fn prescan_base_relations(
    input: &GeometryInput,
    retain_selected_relations: bool,
) -> OsmPbfParquetResult<BasePrescan> {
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

        let result = scan_relation_range(input, start_offset, retain_selected_relations).await?;
        let reached_pre_relation_data =
            result.stream.leading_nodes > 0 || result.stream.leading_ways > 0;
        if start_offset == 0 || reached_pre_relation_data {
            info!(
                "Base relation prescan complete from byte {start_offset}: {} selected roots, {} unique member ways, depth 0",
                result.dependencies.stats.roots_selected,
                result.dependencies.stats.unique_way_dependencies
            );
            return Ok(BasePrescan {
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
    retain_selected_relations: bool,
) -> OsmPbfParquetResult<RelationPrescanResult> {
    let predicate = is_overture_base_relation as for<'a> fn(&Relation<'a>) -> bool;
    let mut prescan = if retain_selected_relations {
        RelationTailPrescan::new(predicate)
    } else {
        RelationTailPrescan::dependencies_only(predicate)
    };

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
        let decoded = blob
            .decode()
            .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
        prescan.visit_decoded(decoded)?;
    }

    let reader = input.reader_at(start_offset).await?;
    let mut blob_reader = AsyncBlobReader::new(reader);
    let stream = blob_reader.stream();
    futures_util::pin_mut!(stream);
    while let Some(blob) = stream.next().await {
        let blob = blob.map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
        let decoded = blob
            .decode()
            .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
        prescan.visit_decoded(decoded)?;
    }
    prescan.finish()
}

async fn node_index_report(
    args: &GeometryArgs,
    input: &GeometryInput,
    started: Instant,
) -> OsmPbfParquetResult<GeometryRunStats> {
    let reader = input.reader().await?;
    let mut blob_reader = AsyncBlobReader::new(reader);
    let stream = blob_reader.stream();
    futures_util::pin_mut!(stream);
    let mut node_store = create_node_store(args)?;
    if let Some(path) = node_store.backing_path() {
        info!("mmap-rank node index path: {}", path.display());
    }
    let mut stats = GeometryRunStats::default();
    let mut saw_header = false;
    let mut reached_way = false;

    'blobs: while let Some(blob) = stream.next().await {
        let blob = blob.map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
        stats.blobs += 1;
        match blob
            .decode()
            .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?
        {
            BlobDecode::OsmHeader(header) => {
                if saw_header {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "input contains more than one OSM header".to_string(),
                    ));
                }
                saw_header = true;
                require_type_sorted(&header)?;
            }
            BlobDecode::OsmData(block) => {
                if !saw_header {
                    return Err(OsmPbfParquetError::InvalidArgument(
                        "OSM data appeared before its header".to_string(),
                    ));
                }
                for element in block.elements() {
                    match element {
                        Element::Node(node) => {
                            index_node(node.id(), node.lon(), node.lat(), node_store.as_mut())?;
                            stats.nodes += 1;
                        }
                        Element::DenseNode(node) => {
                            index_node(node.id(), node.lon(), node.lat(), node_store.as_mut())?;
                            stats.nodes += 1;
                        }
                        Element::Way(_) => {
                            reached_way = true;
                            break 'blobs;
                        }
                        Element::Relation(_) => break 'blobs,
                    }
                }
            }
            BlobDecode::Unknown(kind) => {
                return Err(OsmPbfParquetError::UnknownBlobType(kind.to_string()));
            }
        }
    }
    if !saw_header {
        return Err(OsmPbfParquetError::InvalidArgument(
            "input ended without an OSM header".to_string(),
        ));
    }
    node_store
        .freeze()
        .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
    stats.node_phase_micros = started.elapsed().as_micros() as u64;
    stats.total_micros = stats.node_phase_micros;
    stats.stopped_at_ways = reached_way;
    record_node_index_stats(&mut stats, node_store.as_ref());
    info!("node index report complete: {stats:?}");
    defer_node_index_cleanup(&mut stats, node_store.as_mut());
    Ok(stats)
}

async fn read_spatial_domain(input: &GeometryInput) -> OsmPbfParquetResult<Crs84BoundsE7> {
    let reader = input.reader().await?;
    let mut blob_reader = AsyncBlobReader::new(reader);
    let stream = blob_reader.stream();
    futures_util::pin_mut!(stream);
    let blob = stream
        .next()
        .await
        .ok_or_else(|| {
            OsmPbfParquetError::InvalidArgument(
                "inline spatial output requires a non-empty PBF".to_string(),
            )
        })?
        .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
    let header = match blob
        .decode()
        .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?
    {
        BlobDecode::OsmHeader(header) => header,
        _ => {
            return Err(OsmPbfParquetError::InvalidArgument(
                "inline spatial output requires an OSM header as the first PBF blob".to_string(),
            ));
        }
    };
    require_type_sorted(&header)?;
    let bbox = header.bbox().ok_or_else(|| {
        OsmPbfParquetError::InvalidArgument(
            "inline spatial output requires extract bounds in the PBF header".to_string(),
        )
    })?;
    let south = bbox.top.min(bbox.bottom);
    let north = bbox.top.max(bbox.bottom);
    let west_south = CoordinateE7::from_degrees(bbox.left, south).ok_or_else(|| {
        OsmPbfParquetError::InvalidArgument(
            "PBF header contains invalid west/south spatial bounds".to_string(),
        )
    })?;
    let east_north = CoordinateE7::from_degrees(bbox.right, north).ok_or_else(|| {
        OsmPbfParquetError::InvalidArgument(
            "PBF header contains invalid east/north spatial bounds".to_string(),
        )
    })?;
    Crs84BoundsE7::new(
        west_south.longitude_e7(),
        west_south.latitude_e7(),
        east_north.longitude_e7(),
        east_north.latitude_e7(),
    )
    .ok_or_else(|| {
        OsmPbfParquetError::InvalidArgument(
            "PBF header contains an invalid or zero-area spatial domain".to_string(),
        )
    })
}

fn require_type_sorted(header: &osmpbf::HeaderBlock) -> OsmPbfParquetResult<()> {
    let sorted = header
        .required_features()
        .iter()
        .chain(header.optional_features())
        .any(|feature| &**feature == "Sort.Type_then_ID");
    if !sorted {
        return Err(OsmPbfParquetError::InvalidArgument(
            "geometry sidecar generation requires a PBF advertising Sort.Type_then_ID; sort the input or use a future two-pass backend"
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

fn defer_node_index_cleanup(stats: &mut GeometryRunStats, store: &mut dyn NodeLocationStore) {
    stats.node_index_cleanup = store.defer_cleanup().map(|path| NodeIndexCleanup { path });
}

fn index_node(
    id: i64,
    lon: f64,
    lat: f64,
    store: &mut dyn NodeLocationStore,
) -> OsmPbfParquetResult<()> {
    if let Some(coordinate) = CoordinateE7::from_degrees(lon, lat) {
        store
            .insert(id, coordinate)
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
    }
    Ok(())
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
        return MmapRankNodeLocationStore::create(config)
            .map(|store| Box::new(store) as Box<dyn NodeLocationStore>)
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()));
    }

    let budget = args.node_memory_bytes()?;
    let store = if args.expected_nodes > 0 {
        let required_bytes = SparseNodeLocationStore::table_bytes_for_entries(args.expected_nodes)
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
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
        )
        .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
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
        )
        .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?
    };
    Ok(Box::new(store))
}

async fn process_geometry_block(
    block: &PrimitiveBlock,
    state: GeometryBlockState<'_>,
) -> OsmPbfParquetResult<bool> {
    let GeometryBlockState {
        phase,
        node_store,
        node_writer,
        way_writer,
        mut relation_way_writer,
        mut relation_way_store,
        profile,
        relation_dependencies,
        relation_dependency_cursor,
        last_way_id,
        stats,
        started,
    } = state;
    for element in block.elements() {
        match element {
            Element::Node(node) => {
                require_node_phase(*phase, node.id())?;
                let emit = profile == GeometryProfile::Complete
                    || is_tight_base_root_candidate(BaseElementKind::Node, node.tags());
                let wkb = prepare_node(node.id(), node.lon(), node.lat(), emit, node_store, stats)?;
                if emit {
                    let writer = node_writer
                        .as_mut()
                        .expect("node writer remains open during node phase");
                    match writer {
                        GeometryOutputWriter::Sidecar(writer) => {
                            writer.add(node.id(), wkb.as_ref().map(<[u8; 21]>::as_slice))?;
                        }
                        GeometryOutputWriter::Inline(writer) => {
                            writer.add_node(&node, wkb.as_ref().map(<[u8; 21]>::as_slice))?
                        }
                        GeometryOutputWriter::Spatial(writer) => {
                            writer
                                .add(OwnedInlineRow::from_node(&node, wkb.map(Vec::from))?)
                                .await?;
                        }
                    }
                }
            }
            Element::DenseNode(node) => {
                require_node_phase(*phase, node.id())?;
                let emit = profile == GeometryProfile::Complete
                    || is_tight_base_root_candidate(BaseElementKind::Node, node.tags());
                let wkb = prepare_node(node.id(), node.lon(), node.lat(), emit, node_store, stats)?;
                if emit {
                    let writer = node_writer
                        .as_mut()
                        .expect("node writer remains open during node phase");
                    match writer {
                        GeometryOutputWriter::Sidecar(writer) => {
                            writer.add(node.id(), wkb.as_ref().map(<[u8; 21]>::as_slice))?;
                        }
                        GeometryOutputWriter::Inline(writer) => {
                            writer.add_dense_node(&node, wkb.as_ref().map(<[u8; 21]>::as_slice))?
                        }
                        GeometryOutputWriter::Spatial(writer) => {
                            writer
                                .add(OwnedInlineRow::from_dense_node(&node, wkb.map(Vec::from))?)
                                .await?;
                        }
                    }
                }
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
                    node_store
                        .freeze()
                        .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
                    if let Some(mut writer) = node_writer.take() {
                        writer.finish(stats).await?;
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
                let emit_root = profile == GeometryProfile::Complete
                    || is_tight_base_root_candidate(BaseElementKind::Way, way.tags());
                let emit_relation_input = relation_dependencies.is_some_and(|dependencies| {
                    take_sorted_dependency(
                        &dependencies.required_way_ids,
                        relation_dependency_cursor,
                        way.id(),
                    )
                });
                if !emit_root && !emit_relation_input {
                    stats.filtered_ways += 1;
                    continue;
                }

                let mut missing = 0u64;
                let refs = way.refs();
                stats.way_refs += refs.len() as u64;
                let coordinates = refs.map(|node_id| {
                    let coordinate = node_store.get(node_id);
                    missing += u64::from(coordinate.is_none());
                    coordinate
                });
                let points = resolve_way_coordinates(coordinates);
                stats.missing_way_refs += missing;

                if emit_relation_input {
                    let geometry = encode_relation_way_linestring_wkb(&points);
                    if let Some(store) = relation_way_store.as_deref_mut() {
                        let input = if geometry.is_some() {
                            RelationWayInput::Coordinates(&points)
                        } else {
                            RelationWayInput::Null
                        };
                        store.append(way.id(), input).map_err(|error| {
                            OsmPbfParquetError::InvalidArgument(error.to_string())
                        })?;
                    }
                    stats.relation_member_ways += 1;
                    match geometry {
                        Some(geometry) => {
                            if let Some(writer) = relation_way_writer.as_deref_mut() {
                                writer.add(way.id(), Some(&geometry.wkb))?;
                            }
                        }
                        None => {
                            stats.null_relation_member_ways += 1;
                            if let Some(writer) = relation_way_writer.as_deref_mut() {
                                writer.add(way.id(), None)?;
                            }
                        }
                    }
                }

                if emit_root {
                    let geometry = encode_resolved_way_wkb(points, way.tags());
                    stats.emitted_ways += 1;
                    match geometry {
                        Some(geometry) => {
                            match geometry.geometry_type {
                                WayGeometryType::LineString => stats.line_strings += 1,
                                WayGeometryType::Polygon => stats.polygons += 1,
                            }
                            match way_writer {
                                GeometryOutputWriter::Sidecar(writer) => {
                                    writer.add(way.id(), Some(&geometry.wkb))?;
                                }
                                GeometryOutputWriter::Inline(writer) => {
                                    writer.add_way(&way, Some(&geometry.wkb))?;
                                }
                                GeometryOutputWriter::Spatial(writer) => {
                                    writer
                                        .add(OwnedInlineRow::from_way(&way, Some(geometry.wkb))?)
                                        .await?;
                                }
                            }
                        }
                        None => {
                            stats.null_ways += 1;
                            match way_writer {
                                GeometryOutputWriter::Sidecar(writer) => {
                                    writer.add(way.id(), None)?;
                                }
                                GeometryOutputWriter::Inline(writer) => {
                                    writer.add_way(&way, None)?;
                                }
                                GeometryOutputWriter::Spatial(writer) => {
                                    writer.add(OwnedInlineRow::from_way(&way, None)?).await?;
                                }
                            }
                        }
                    }
                }
            }
            Element::Relation(_) => {
                // The sorted-input precondition makes every remaining element
                // a relation, which is outside this nodes+ways milestone.
                return Ok(true);
            }
        }
    }

    if let Some(writer) = node_writer.as_mut() {
        writer.cycle().await?;
    }
    way_writer.cycle().await?;
    if let Some(writer) = relation_way_writer {
        writer.cycle().await?;
    }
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
    emit: bool,
    store: &mut dyn NodeLocationStore,
    stats: &mut GeometryRunStats,
) -> OsmPbfParquetResult<Option<[u8; 21]>> {
    let coordinate = CoordinateE7::from_degrees(lon, lat);
    if let Some(coordinate) = coordinate {
        store
            .insert(id, coordinate)
            .map_err(|error| OsmPbfParquetError::InvalidArgument(error.to_string()))?;
    }
    stats.nodes += 1;
    if emit {
        let wkb = coordinate.map(encode_coordinate_point_wkb);
        stats.emitted_nodes += 1;
        stats.null_nodes += u64::from(wkb.is_none());
        Ok(wkb)
    } else {
        stats.filtered_nodes += 1;
        Ok(None)
    }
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
    use std::num::NonZeroUsize;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::geometry::CoordinateE7;
    use crate::inline_geometry::{InlineGeometryOutputTarget, OwnedInlineMetadata, OwnedInlineRow};
    use crate::osm_arrow::OSMType;
    use crate::spatial_layout::{
        BoundedSpatialBuffer, BufferedSpatialRow, Crs84BoundsE7, OverflowPolicy, SpatialLane,
        SpatialLayout,
    };
    use clap::Parser;

    use super::{
        GeometryArgs, SpatialOutputWriter, conservative_spatial_row_bytes, take_sorted_dependency,
    };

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

    #[test]
    fn global_capacity_victim_is_largest_then_rows_then_lowest_lane() {
        let layout = SpatialLayout::new(3, OverflowPolicy::allow_all()).unwrap();
        let max_rows = NonZeroUsize::new(100).unwrap();
        let max_bytes = NonZeroUsize::new(1000).unwrap();
        let mut buffers = (0..3)
            .map(|_| BoundedSpatialBuffer::new(max_rows, max_bytes))
            .collect::<Vec<_>>();
        let point = CoordinateE7::from_e7(0, 0).unwrap();
        buffers[0]
            .try_push(layout.place_point(1, point), 100, ())
            .unwrap();
        buffers[1]
            .try_push(layout.place_point(2, point), 60, ())
            .unwrap();
        buffers[1]
            .try_push(layout.place_point(3, point), 40, ())
            .unwrap();
        buffers[2]
            .try_push(layout.place_point(4, point), 99, ())
            .unwrap();

        let victim = buffers
            .iter()
            .enumerate()
            .filter(|(_, buffer)| !buffer.is_empty())
            .max_by_key(|(index, buffer)| {
                (
                    buffer.approximate_bytes(),
                    buffer.len(),
                    std::cmp::Reverse(*index),
                )
            })
            .map(|(index, _)| index);
        assert_eq!(victim, Some(1));

        buffers[1].take_sorted();
        buffers[1]
            .try_push(layout.place_point(5, point), 100, ())
            .unwrap();
        assert_eq!(
            buffers
                .iter()
                .enumerate()
                .max_by_key(|(index, buffer)| {
                    (
                        buffer.approximate_bytes(),
                        buffer.len(),
                        std::cmp::Reverse(*index),
                    )
                })
                .map(|(index, _)| index),
            Some(0)
        );
    }

    #[test]
    fn spatial_retained_weight_includes_owned_and_buffer_wrapper_headroom() {
        let coordinate = CoordinateE7::from_e7(0, 0).unwrap();
        let row = OwnedInlineRow::from_parts(
            1,
            OSMType::Node,
            Vec::new(),
            Some(0.0),
            Some(0.0),
            Vec::new(),
            Vec::new(),
            OwnedInlineMetadata::default(),
            Some(crate::geometry::encode_coordinate_point_wkb(coordinate).to_vec()),
        )
        .unwrap();
        assert_eq!(row.estimated_bytes(), 213);
        assert!(conservative_spatial_row_bytes(&row) >= 213 + std::mem::size_of_val(&row));
    }

    #[test]
    fn wrapped_extract_domain_is_accepted_by_density_keying() {
        let domain = Crs84BoundsE7::new(1_700_000_000, -100, -1_700_000_000, 100).unwrap();
        let layout = SpatialLayout::with_domain(4, domain, OverflowPolicy::allow_all()).unwrap();
        assert!(
            !layout
                .place_point(1, CoordinateE7::from_e7(1_800_000_000, 0).unwrap())
                .lane
                .is_overflow()
        );
    }

    #[test]
    fn writer_pool_reopens_same_lane_after_intervening_eviction_without_overwrite() {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let unique = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos();
                let output = std::env::temp_dir().join(format!(
                    "osm-pbf-parquet-spatial-reopen-{}-{unique}",
                    std::process::id()
                ));
                let output_string = output.to_string_lossy().into_owned();
                let args = GeometryArgs::try_parse_from([
                    "osm-pbf-geometry",
                    "--input",
                    "unused.osm.pbf",
                    "--output",
                    output_string.as_str(),
                    "--output-layout",
                    "inline-spatial",
                    "--spatial-buckets",
                    "2",
                    "--spatial-active-writers",
                    "1",
                    "--spatial-buffer-mb",
                    "1",
                ])
                .unwrap();
                let domain =
                    Crs84BoundsE7::new(-1_800_000_000, -900_000_000, 1_800_000_000, 900_000_000)
                        .unwrap();
                let target = InlineGeometryOutputTarget::from_output(&output_string).unwrap();
                let mut writer =
                    SpatialOutputWriter::new(&args, OSMType::Node, domain, None, target).unwrap();

                let candidate_coordinates = [
                    (-1_700_000_000, -800_000_000),
                    (-1_700_000_000, 800_000_000),
                    (0, 0),
                    (1_700_000_000, -800_000_000),
                    (1_700_000_000, 800_000_000),
                ];
                let placements = [0_u32, 1].map(|wanted| {
                    candidate_coordinates
                        .iter()
                        .find_map(|&(lon, lat)| {
                            let coordinate = CoordinateE7::from_e7(lon, lat).unwrap();
                            let placement =
                                writer.layout.place_point(i64::from(wanted), coordinate);
                            (placement.lane == SpatialLane::Bucket(wanted))
                                .then_some((coordinate, placement))
                        })
                        .expect("global two-bucket layout has a candidate in each lane")
                });
                let make_row =
                    |id: i64,
                     coordinate: CoordinateE7,
                     placement: crate::spatial_layout::SpatialPlacement| {
                        let row = OwnedInlineRow::from_parts(
                            id,
                            OSMType::Node,
                            Vec::new(),
                            Some(coordinate.latitude_e7() as f64 / 10_000_000.0),
                            Some(coordinate.longitude_e7() as f64 / 10_000_000.0),
                            Vec::new(),
                            Vec::new(),
                            OwnedInlineMetadata::default(),
                            Some(crate::geometry::encode_coordinate_point_wkb(coordinate).to_vec()),
                        )
                        .unwrap();
                        BufferedSpatialRow {
                            placement,
                            approximate_bytes: conservative_spatial_row_bytes(&row),
                            value: row,
                        }
                    };

                writer
                    .write_rows(0, vec![make_row(10, placements[0].0, placements[0].1)])
                    .await
                    .unwrap();
                writer
                    .write_rows(1, vec![make_row(20, placements[1].0, placements[1].1)])
                    .await
                    .unwrap();
                writer
                    .write_rows(0, vec![make_row(30, placements[0].0, placements[0].1)])
                    .await
                    .unwrap();
                writer.finish().await.unwrap();

                assert_eq!(writer.telemetry.writer_opens, 3);
                assert_eq!(writer.telemetry.writer_evictions, 2);
                assert_eq!(writer.telemetry.output_files, 3);
                let partition = output.join("type=node");
                assert!(partition.join("node_b000_0000.zstd.parquet").is_file());
                assert!(partition.join("node_b000_0001.zstd.parquet").is_file());
                assert!(partition.join("node_b001_0000.zstd.parquet").is_file());
                std::fs::remove_dir_all(&output).unwrap();
            });
    }
}
