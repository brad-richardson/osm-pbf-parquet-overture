//! Streaming GeoParquet writer for raw OSM rows with inline geometry.
//!
//! This is the wide-output counterpart to `geometry_sidecar`: every emitted
//! row preserves the existing raw OSM Arrow schema and appends nullable WKB.
//! Ways and relations also append a nullable row-level bounding box. Points
//! retain only their existing `lon` and `lat` columns, avoiding redundant
//! doubles per node. Engines can use those columns' ordinary Parquet
//! statistics for spatial pruning without decoding WKB. They are deliberately
//! not declared as the GeoParquet covering: E7 precision reduction can differ
//! from the decoded coordinate by one floating-point ULP.

use std::cmp::Reverse;
use std::path::absolute;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::builder::{BinaryBuilder, Float64Builder};
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use futures::future::join_all;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::buffered::BufWriter;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use osmpbf::{DenseNode, Node, RelMemberType, Relation, Way};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, ArrowWriterOptions,
    compute_leaves,
};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::ColumnPath;
use tokio::io::AsyncWriteExt;
use tokio::sync::oneshot;
use url::Url;

use log::info;

use crate::cpu_executor::{CpuExecutor, CpuTaskClass};
use crate::error::{OsmPbfParquetError, OsmPbfParquetResult};
use crate::geo_wkb::{Bounds, GeometrySummary, ParsedGeometry, parse_wkb};
use crate::osm_arrow::{OSMArrowBuilder, OSMType, cached_osm_schema};
use crate::relation_prescan::{SelectedRelation, SelectedRelationMemberType};

const DEFAULT_RECORD_BATCH_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_FILE_BYTES: usize = 500 * 1024 * 1024;
const DEFAULT_OBJECT_STORE_BUFFER_BYTES: usize = 10 * 1024 * 1024;
const DEFAULT_OBJECT_STORE_MAX_CONCURRENCY: usize = 8;
const ROW_APPEND_SAMPLE_INTERVAL: u64 = 4096;

/// Output and batching controls for one raw-OSM Hive partition.
#[derive(Clone, Debug)]
pub struct InlineGeometryOptions {
    pub output: String,
    pub partition: OSMType,
    pub compression: u8,
    pub target_record_batch_bytes: usize,
    pub target_file_bytes: usize,
    pub max_row_group_rows: Option<usize>,
    /// Force each Arrow record batch to a completed Parquet row group. Spatial
    /// multiplexers enable this to bound encoder memory per active lane.
    pub flush_row_group_after_batch: bool,
    /// Maximum number of shared CPU-executor tasks used to encode one row
    /// group's leaf columns. One is the serial reference path. Wider encoding
    /// is worthwhile while nodes stream straight through, but each lane holds
    /// encoder buffers, so callers should keep this small and leave it at one
    /// for page-cache-bound partitions such as ways.
    pub column_encode_threads: usize,
    /// Multipart part/buffer size retained by the direct object-store writer.
    pub object_store_buffer_bytes: usize,
    /// Maximum in-flight multipart parts for one active output object.
    pub object_store_max_concurrency: usize,
    /// Filename stem within `type=<partition>`. Spatial lanes must use unique
    /// stems, for example `way_b003` or `way_overflow`.
    pub file_stem: String,
}

impl InlineGeometryOptions {
    pub fn new(output: impl Into<String>, partition: OSMType, compression: u8) -> Self {
        let file_stem = partition.as_str().to_string();
        Self {
            output: output.into(),
            partition,
            compression,
            target_record_batch_bytes: DEFAULT_RECORD_BATCH_BYTES,
            target_file_bytes: DEFAULT_FILE_BYTES,
            max_row_group_rows: None,
            flush_row_group_after_batch: false,
            column_encode_threads: 1,
            object_store_buffer_bytes: DEFAULT_OBJECT_STORE_BUFFER_BYTES,
            object_store_max_concurrency: DEFAULT_OBJECT_STORE_MAX_CONCURRENCY,
            file_stem,
        }
    }

    pub fn with_file_stem(mut self, file_stem: impl Into<String>) -> Self {
        self.file_stem = file_stem.into();
        self
    }

    fn validate(&self) -> OsmPbfParquetResult<()> {
        if self.compression > 22 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "inline geometry compression must be between 0 and 22".to_string(),
            ));
        }
        if self.target_record_batch_bytes == 0 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "inline geometry record batch target must be greater than 0".to_string(),
            ));
        }
        if self.target_file_bytes == 0 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "inline geometry file target must be greater than 0".to_string(),
            ));
        }
        if self.max_row_group_rows == Some(0) {
            return Err(OsmPbfParquetError::InvalidArgument(
                "inline geometry max row group rows must be greater than 0".to_string(),
            ));
        }
        if self.column_encode_threads == 0 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "inline geometry column encode threads must be greater than 0".to_string(),
            ));
        }
        if self.object_store_buffer_bytes == 0 || self.object_store_max_concurrency == 0 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "inline geometry object-store buffer and concurrency must be greater than zero"
                    .to_string(),
            ));
        }
        if self.file_stem.is_empty()
            || !self
                .file_stem
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
        {
            return Err(OsmPbfParquetError::InvalidArgument(
                "inline geometry filename stem must contain only ASCII letters, digits, '.', '-', or '_'"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

/// Owned raw relation member suitable for buffering outside a PBF block.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedInlineMember {
    pub osm_type: OSMType,
    pub id: i64,
    pub role: Option<String>,
}

/// Owned raw OSM metadata suitable for buffering outside a PBF block.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OwnedInlineMetadata {
    pub changeset: Option<i64>,
    pub timestamp_ms: Option<i64>,
    pub uid: Option<i32>,
    pub user: Option<String>,
    pub version: Option<i32>,
    pub visible: Option<bool>,
}

/// Degree-coordinate bounds parsed from the row's WKB.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct InlineBounds {
    pub xmin: f64,
    pub ymin: f64,
    pub xmax: f64,
    pub ymax: f64,
}

/// A raw OSM row plus geometry that owns everything borrowed from its PBF
/// block. Constructing it validates WKB and calculates bounds exactly once.
#[derive(Clone, Debug)]
pub struct OwnedInlineRow {
    id: i64,
    osm_type: OSMType,
    tags: Vec<(String, String)>,
    lat: Option<f64>,
    lon: Option<f64>,
    node_refs: Vec<i64>,
    members: Vec<OwnedInlineMember>,
    metadata: OwnedInlineMetadata,
    geometry: Option<Vec<u8>>,
    parsed_geometry: Option<ParsedGeometry>,
    estimated_bytes: usize,
}

impl OwnedInlineRow {
    /// Build an owned row from a generic raw-OSM snapshot.
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts(
        id: i64,
        osm_type: OSMType,
        tags: Vec<(String, String)>,
        lat: Option<f64>,
        lon: Option<f64>,
        node_refs: Vec<i64>,
        members: Vec<OwnedInlineMember>,
        metadata: OwnedInlineMetadata,
        geometry: Option<Vec<u8>>,
    ) -> OsmPbfParquetResult<Self> {
        let parsed_geometry = geometry.as_deref().map(parse_wkb).transpose()?;
        let estimated_bytes = estimate_owned_row_bytes(&tags, &node_refs, &members, &metadata)
            .saturating_add(geometry.as_ref().map_or(0, Vec::len));
        Ok(Self {
            id,
            osm_type,
            tags,
            lat,
            lon,
            node_refs,
            members,
            metadata,
            geometry,
            parsed_geometry,
            estimated_bytes,
        })
    }

    pub fn from_relation(
        relation: &Relation<'_>,
        geometry: Option<Vec<u8>>,
    ) -> OsmPbfParquetResult<Self> {
        let info = relation.info();
        let user = info.user().unwrap_or(Ok("")).unwrap_or("");
        let members = relation
            .members()
            .map(|member| OwnedInlineMember {
                osm_type: match member.member_type {
                    RelMemberType::Node => OSMType::Node,
                    RelMemberType::Way => OSMType::Way,
                    RelMemberType::Relation => OSMType::Relation,
                },
                id: member.member_id,
                role: member.role().ok().map(str::to_owned),
            })
            .collect();
        Self::from_parts(
            relation.id(),
            OSMType::Relation,
            owned_tags(relation.tags()),
            None,
            None,
            Vec::new(),
            members,
            OwnedInlineMetadata {
                changeset: info.changeset(),
                timestamp_ms: info.milli_timestamp(),
                uid: info.uid(),
                user: Some(user.to_owned()),
                version: info.version(),
                visible: Some(info.visible()),
            },
            geometry,
        )
    }

    /// Build from one bounded relation-assembly projection while preserving
    /// its complete original raw member list. Topology uses the separate
    /// filtered/deduplicated `way_members` projection. Missing users follow
    /// the ordinary raw writer's representation (`Some("")`) so selected and
    /// unselected rows have one schema-level value contract.
    pub fn from_selected_relation(
        relation: &SelectedRelation,
        geometry: Option<Vec<u8>>,
    ) -> OsmPbfParquetResult<Self> {
        Self::from_parts(
            relation.id,
            OSMType::Relation,
            relation.tags.clone(),
            None,
            None,
            Vec::new(),
            relation
                .members
                .iter()
                .map(|member| OwnedInlineMember {
                    osm_type: match member.member_type {
                        SelectedRelationMemberType::Node => OSMType::Node,
                        SelectedRelationMemberType::Way => OSMType::Way,
                        SelectedRelationMemberType::Relation => OSMType::Relation,
                    },
                    id: member.id,
                    role: Some(member.role.clone()),
                })
                .collect(),
            OwnedInlineMetadata {
                changeset: relation.info.changeset,
                timestamp_ms: relation.info.timestamp_millis,
                uid: relation.info.uid,
                user: Some(relation.info.user.clone().unwrap_or_default()),
                version: relation.info.version,
                visible: Some(relation.info.visible),
            },
            geometry,
        )
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn osm_type(&self) -> OSMType {
        self.osm_type.clone()
    }

    pub fn bounds(&self) -> Option<InlineBounds> {
        self.parsed_geometry
            .and_then(|parsed| parsed.bounds)
            .map(Into::into)
    }
}

fn owned_tags<'a>(tags: impl IntoIterator<Item = (&'a str, &'a str)>) -> Vec<(String, String)> {
    tags.into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

fn estimate_owned_row_bytes(
    tags: &[(String, String)],
    node_refs: &[i64],
    members: &[OwnedInlineMember],
    metadata: &OwnedInlineMetadata,
) -> usize {
    let tag_bytes = tags.iter().fold(0usize, |total, (key, value)| {
        total.saturating_add(key.len()).saturating_add(value.len())
    });
    let member_bytes = members.iter().fold(0usize, |total, member| {
        total
            .saturating_add(24)
            .saturating_add(member.role.as_ref().map_or(0, String::len))
    });
    192usize
        .saturating_add(tag_bytes)
        .saturating_add(node_refs.len().saturating_mul(8))
        .saturating_add(member_bytes)
        .saturating_add(metadata.user.as_ref().map_or(0, String::len))
}

#[derive(Clone)]
pub(crate) struct InlineGeometryOutputTarget {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
}

impl InlineGeometryOutputTarget {
    pub(crate) fn from_output(output: &str) -> OsmPbfParquetResult<Self> {
        if output.contains("://") {
            let url = Url::parse(output).map_err(|error| {
                OsmPbfParquetError::InvalidArgument(format!(
                    "invalid inline geometry output URL {output:?}: {error}"
                ))
            })?;
            if url.scheme() != "s3" {
                return Err(OsmPbfParquetError::InvalidArgument(format!(
                    "unsupported inline geometry output scheme {:?}; only s3:// and local paths are supported",
                    url.scheme()
                )));
            }
            let store = AmazonS3Builder::from_env().with_url(url.clone()).build()?;
            let prefix = Path::parse(url.path().trim_start_matches('/'))?;
            Ok(Self {
                store: Arc::new(store),
                prefix,
            })
        } else {
            let absolute_path = absolute(output)?;
            let prefix = Path::from_absolute_path(absolute_path)?;
            Ok(Self {
                store: Arc::new(LocalFileSystem::new()),
                prefix,
            })
        }
    }
}

/// One open Parquet object whose leaf columns are encoded concurrently.
///
/// Stable top-level schema order used by per-field Parquet telemetry.
///
/// Node and way schemas use a prefix of this list through `geometry`; way and
/// relation schemas also include `bbox`. Keeping one fixed array avoids maps
/// and allocation in the writer hot path.
pub const INLINE_PARQUET_FIELD_NAMES: [&str; 14] = [
    "id",
    "tags",
    "lat",
    "lon",
    "nds",
    "members",
    "changeset",
    "timestamp",
    "uid",
    "user",
    "version",
    "visible",
    "geometry",
    "bbox",
];

pub const INLINE_PARQUET_FIELD_COUNT: usize = INLINE_PARQUET_FIELD_NAMES.len();

// Seed the first batch with the stable cost shape seen across complete OSM
// extracts. Every later batch replaces these weights with its own observed
// field CPU times, so scheduling adapts to the actual data and codec.
const INITIAL_PARQUET_FIELD_ENCODE_WEIGHTS: [u64; INLINE_PARQUET_FIELD_COUNT] = [
    150, 400, 850, 1_000, 20, 20, 140, 160, 190, 370, 180, 60, 1_500, 200,
];

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ParquetFieldStats {
    encode_micros: [u64; INLINE_PARQUET_FIELD_COUNT],
    close_micros: [u64; INLINE_PARQUET_FIELD_COUNT],
    peak_memory_bytes: [usize; INLINE_PARQUET_FIELD_COUNT],
    peak_in_progress_bytes: [usize; INLINE_PARQUET_FIELD_COUNT],
}

impl ParquetFieldStats {
    fn merge(&mut self, other: Self) {
        for ordinal in 0..INLINE_PARQUET_FIELD_COUNT {
            self.encode_micros[ordinal] =
                self.encode_micros[ordinal].saturating_add(other.encode_micros[ordinal]);
            self.close_micros[ordinal] =
                self.close_micros[ordinal].saturating_add(other.close_micros[ordinal]);
            self.peak_memory_bytes[ordinal] =
                self.peak_memory_bytes[ordinal].max(other.peak_memory_bytes[ordinal]);
            self.peak_in_progress_bytes[ordinal] =
                self.peak_in_progress_bytes[ordinal].max(other.peak_in_progress_bytes[ordinal]);
        }
    }
}

/// This is `AsyncArrowWriter` unrolled. That writer only exposes whole-batch
/// `write`, which walks every leaf column on the calling thread; the wide
/// inline schema makes that walk the pipeline's critical path. Splitting it is
/// the entire reason this type exists.
///
/// Everything else here is a deliberate transcription of `ArrowWriter`: the
/// row-group row-count split, the post-write flush test, and the drain of the
/// in-memory buffer into the object store all have to match it exactly, or row
/// groups land on different boundaries and the output bytes change.
///
/// Encoded bytes are unaffected by the fan-out. A leaf's byte stream is a pure
/// function of the values written to it, in order, plus the writer properties;
/// concurrency changes neither, and row groups are still assembled in schema
/// order by [`Self::flush_row_group`].
struct ParallelParquetFile {
    /// Parquet writer over an in-memory buffer that is drained to `sink` after
    /// every batch. `AsyncArrowWriter` is itself an `ArrowWriter<Vec<u8>>` plus
    /// that same drain step.
    writer: SerializedFileWriter<Vec<u8>>,
    factory: ArrowRowGroupWriterFactory,
    schema: Arc<Schema>,
    /// One writer per Parquet leaf for the row group currently accumulating
    /// batches, or `None` between row groups.
    in_progress: Option<Vec<ArrowColumnWriter>>,
    buffered_rows: usize,
    max_row_group_rows: Option<usize>,
    sink: BufWriter,
    column_encode_threads: usize,
    cpu_executor: CpuExecutor,
    field_encode_weights: [u64; INLINE_PARQUET_FIELD_COUNT],
    unreported_row_group_assembly_micros: u64,
    unreported_field_stats: ParquetFieldStats,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ParallelParquetCloseStats {
    row_group_assembly_micros: u64,
    object_store_drain_micros: u64,
    object_store_commit_micros: u64,
    field_stats: ParquetFieldStats,
}

impl ParallelParquetFile {
    fn try_new(
        sink: BufWriter,
        schema: Arc<Schema>,
        properties: WriterProperties,
        column_encode_threads: usize,
        cpu_executor: CpuExecutor,
    ) -> OsmPbfParquetResult<Self> {
        // The byte-bounded row group split consults the encoder's running size
        // estimate mid-batch, which this type does not reproduce. Nothing sets
        // it, so refuse rather than silently pick different boundaries.
        if properties.max_row_group_bytes().is_some() {
            return Err(OsmPbfParquetError::InvalidArgument(
                "inline geometry writer does not implement byte-bounded row groups".to_string(),
            ));
        }
        let max_row_group_rows = properties.max_row_group_row_count();
        let options = ArrowWriterOptions::new().with_properties(properties);
        // Going through `ArrowWriter` rather than `SerializedFileWriter`
        // directly is what embeds the encoded Arrow schema in the file
        // metadata, which readers use to recover the exact Arrow types.
        let (writer, factory) =
            ArrowWriter::try_new_with_options(Vec::new(), Arc::clone(&schema), options)?
                .into_serialized_writer()?;
        Ok(Self {
            writer,
            factory,
            schema,
            in_progress: None,
            buffered_rows: 0,
            max_row_group_rows,
            sink,
            column_encode_threads,
            cpu_executor,
            field_encode_weights: INITIAL_PARQUET_FIELD_ENCODE_WEIGHTS,
            unreported_row_group_assembly_micros: 0,
            unreported_field_stats: ParquetFieldStats::default(),
        })
    }

    /// Bytes handed to the object store so far, excluding the in-progress row
    /// group. Matches `AsyncArrowWriter::bytes_written`.
    fn bytes_written(&self) -> usize {
        self.writer.bytes_written()
    }

    fn memory_size(&self) -> usize {
        self.in_progress.as_ref().map_or(0, |writers| {
            writers.iter().map(ArrowColumnWriter::memory_size).sum()
        })
    }

    fn in_progress_size(&self) -> usize {
        self.in_progress.as_ref().map_or(0, |writers| {
            writers
                .iter()
                .map(ArrowColumnWriter::get_estimated_total_bytes)
                .sum()
        })
    }

    /// Encode one batch, completing a row group whenever one fills.
    ///
    /// Mirrors `ArrowWriter::write`'s row-count split: a batch that would
    /// overshoot the limit is cut at exactly the boundary so the first piece
    /// fills the current row group and the remainder starts the next. That
    /// recursion is a loop here because this is an async fn.
    async fn write_batch(&mut self, batch: &RecordBatch) -> OsmPbfParquetResult<()> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            if self.in_progress.is_none() {
                let row_group_index = self.writer.flushed_row_groups().len();
                self.in_progress = Some(self.factory.create_column_writers(row_group_index)?);
                self.buffered_rows = 0;
            }
            let remaining = batch.num_rows() - offset;
            let rows = match self.max_row_group_rows {
                // `buffered_rows < max_rows` holds because the flush below runs
                // the moment they are equal, so this always takes at least one
                // row and the loop makes progress.
                Some(max_rows) => remaining.min(max_rows - self.buffered_rows),
                None => remaining,
            };

            let writers = self
                .in_progress
                .take()
                .expect("row group column writers were created above");
            let encoded = encode_batch_columns(
                writers,
                &self.schema,
                &batch.slice(offset, rows),
                self.column_encode_threads,
                &self.cpu_executor,
                &self.field_encode_weights,
            )
            .await?;
            for (weight, measured) in self
                .field_encode_weights
                .iter_mut()
                .zip(encoded.field_stats.encode_micros)
            {
                if measured != 0 {
                    *weight = measured;
                }
            }
            self.unreported_field_stats.merge(encoded.field_stats);
            self.in_progress = Some(encoded.writers);
            self.buffered_rows += rows;
            offset += rows;

            if self
                .max_row_group_rows
                .is_some_and(|max_rows| self.buffered_rows >= max_rows)
            {
                self.flush_row_group().await?;
            }
        }
        Ok(())
    }

    /// Close the in-progress column writers and append them as a row group.
    ///
    /// Closing flushes each column's final page and its dictionary, so it is
    /// encode work too and fans out the same way.
    async fn flush_row_group(&mut self) -> OsmPbfParquetResult<()> {
        let Some(writers) = self.in_progress.take() else {
            return Ok(());
        };
        let closed = close_column_writers(
            writers,
            &self.schema,
            self.column_encode_threads,
            &self.cpu_executor,
        )
        .await?;
        self.unreported_field_stats.merge(closed.field_stats);

        let assembly_started = Instant::now();
        let mut row_group = self.writer.next_row_group()?;
        for chunk in closed.chunks {
            chunk.append_to_row_group(&mut row_group)?;
        }
        row_group.close()?;
        self.unreported_row_group_assembly_micros = self
            .unreported_row_group_assembly_micros
            .saturating_add(elapsed_micros(assembly_started));
        self.buffered_rows = 0;
        Ok(())
    }

    /// Hand everything the Parquet writer has emitted to the object store.
    async fn drain(&mut self) -> OsmPbfParquetResult<u64> {
        let buffer = std::mem::take(self.writer.inner_mut());
        if buffer.is_empty() {
            return Ok(0);
        }
        let started = Instant::now();
        self.sink.write_all(&buffer).await?;
        Ok(elapsed_micros(started))
    }

    fn take_row_group_assembly_micros(&mut self) -> u64 {
        std::mem::take(&mut self.unreported_row_group_assembly_micros)
    }

    fn take_field_stats(&mut self) -> ParquetFieldStats {
        std::mem::take(&mut self.unreported_field_stats)
    }

    async fn close(
        mut self,
        geo_metadata: KeyValue,
    ) -> OsmPbfParquetResult<ParallelParquetCloseStats> {
        self.writer.append_key_value_metadata(geo_metadata);
        self.flush_row_group().await?;
        self.writer.finish()?;
        let object_store_drain_micros = self.drain().await?;
        let commit_started = Instant::now();
        self.sink.shutdown().await?;
        let object_store_commit_micros = elapsed_micros(commit_started);
        Ok(ParallelParquetCloseStats {
            row_group_assembly_micros: self.take_row_group_assembly_micros(),
            object_store_drain_micros,
            object_store_commit_micros,
            field_stats: self.take_field_stats(),
        })
    }
}

/// Number of Parquet leaf columns one top-level Arrow field expands to.
///
/// Mirrors the walk `ArrowColumnWriterFactory` makes over the same types. It is
/// used only to chunk the column writers, and every chunk is checked against
/// the leaves actually computed for its field, so a wrong count fails the batch
/// instead of quietly writing a column into the wrong leaf.
fn leaf_column_count(data_type: &DataType) -> usize {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => leaf_column_count(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .map(|field| leaf_column_count(field.data_type()))
            .sum(),
        _ => 1,
    }
}

/// Encode one top-level Arrow field into the leaf writers beneath it.
///
/// Levels are computed here rather than for the whole batch up front. They are
/// a per-row expansion of the column, so computing them one field at a time
/// keeps only one field's worth live.
fn encode_field(
    field: &Field,
    column: &ArrayRef,
    mut writers: Vec<ArrowColumnWriter>,
) -> parquet::errors::Result<Vec<ArrowColumnWriter>> {
    let leaves = compute_leaves(field, column)?;
    // A short group means `leaf_column_count` disagrees with the writer
    // factory's own walk of these types. Fail rather than quietly encode a
    // column into the wrong leaf.
    if leaves.len() != writers.len() {
        return Err(ParquetError::General(format!(
            "inline geometry field {} produced {} leaves for {} column writers",
            field.name(),
            leaves.len(),
            writers.len()
        )));
    }
    for (writer, leaf) in writers.iter_mut().zip(leaves) {
        writer.write(&leaf)?;
    }
    Ok(writers)
}

struct EncodedField {
    ordinal: usize,
    writers: Vec<ArrowColumnWriter>,
    encode_micros: u64,
    memory_bytes: usize,
    in_progress_bytes: usize,
}

struct EncodedColumns {
    writers: Vec<ArrowColumnWriter>,
    field_stats: ParquetFieldStats,
}

impl EncodedColumns {
    fn from_fields(mut fields: Vec<EncodedField>) -> Self {
        fields.sort_unstable_by_key(|field| field.ordinal);
        let mut field_stats = ParquetFieldStats::default();
        let mut writers = Vec::new();
        for field in fields {
            field_stats.encode_micros[field.ordinal] =
                field_stats.encode_micros[field.ordinal].saturating_add(field.encode_micros);
            field_stats.peak_memory_bytes[field.ordinal] =
                field_stats.peak_memory_bytes[field.ordinal].max(field.memory_bytes);
            field_stats.peak_in_progress_bytes[field.ordinal] =
                field_stats.peak_in_progress_bytes[field.ordinal].max(field.in_progress_bytes);
            writers.extend(field.writers);
        }
        Self {
            writers,
            field_stats,
        }
    }
}

fn encode_timed_field(
    ordinal: usize,
    field: Arc<Field>,
    column: ArrayRef,
    writers: Vec<ArrowColumnWriter>,
) -> parquet::errors::Result<EncodedField> {
    let started = Instant::now();
    let writers = encode_field(&field, &column, writers)?;
    let encode_micros = elapsed_micros(started);
    let memory_bytes = writers.iter().map(ArrowColumnWriter::memory_size).sum();
    let in_progress_bytes = writers
        .iter()
        .map(ArrowColumnWriter::get_estimated_total_bytes)
        .sum();
    Ok(EncodedField {
        ordinal,
        writers,
        encode_micros,
        memory_bytes,
        in_progress_bytes,
    })
}

fn validate_telemetry_schema(schema: &Schema) -> OsmPbfParquetResult<()> {
    if schema.fields().len() > INLINE_PARQUET_FIELD_COUNT {
        return Err(OsmPbfParquetError::InvalidArgument(format!(
            "inline geometry schema has {} fields but telemetry supports {INLINE_PARQUET_FIELD_COUNT}",
            schema.fields().len()
        )));
    }
    for (ordinal, field) in schema.fields().iter().enumerate() {
        if field.name() != INLINE_PARQUET_FIELD_NAMES[ordinal] {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "inline geometry field {ordinal} is named {:?}, expected {:?}",
                field.name(),
                INLINE_PARQUET_FIELD_NAMES[ordinal]
            )));
        }
    }
    Ok(())
}

/// Encode one batch into a row group's leaf writers.
///
/// Either way the work leaves the ordered driver future. `threads` bounds the
/// number of jobs submitted to the one shared CPU executor; writers are
/// reassembled in schema order and each leaf sees its values in batch order, so
/// the encoded bytes are the same at every width and match what
/// `ArrowRowGroupWriter::write` would have produced. The useful width is bounded
/// by the field count and the heaviest column.
async fn encode_batch_columns(
    writers: Vec<ArrowColumnWriter>,
    schema: &Schema,
    batch: &RecordBatch,
    threads: usize,
    cpu_executor: &CpuExecutor,
    field_encode_weights: &[u64; INLINE_PARQUET_FIELD_COUNT],
) -> OsmPbfParquetResult<EncodedColumns> {
    validate_telemetry_schema(schema)?;
    let mut remaining = writers.into_iter();
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (ordinal, (field, column)) in schema.fields().iter().zip(batch.columns()).enumerate() {
        let group = remaining
            .by_ref()
            .take(leaf_column_count(field.data_type()))
            .collect::<Vec<_>>();
        columns.push((ordinal, Arc::clone(field), Arc::clone(column), group));
    }
    let unclaimed = remaining.count();
    if unclaimed != 0 {
        return Err(OsmPbfParquetError::InvalidArgument(format!(
            "inline geometry schema left {unclaimed} column writers unclaimed"
        )));
    }

    if threads == 0 {
        return Err(OsmPbfParquetError::InvalidArgument(
            "column_encode_threads must be greater than zero".to_string(),
        ));
    }
    if threads == 1 || columns.len() <= 1 {
        let encoded = cpu_executor
            .run(
                CpuTaskClass::Parquet,
                move || -> parquet::errors::Result<Vec<EncodedField>> {
                    let mut encoded = Vec::new();
                    for (ordinal, field, column, group) in columns {
                        encoded.push(encode_timed_field(ordinal, field, column, group)?);
                    }
                    Ok(encoded)
                },
            )
            .await??;
        return Ok(EncodedColumns::from_fields(encoded));
    }

    // Longest-processing-time-first is the work-conserving scheduler's key:
    // start expensive fields before short ones so the final lane tail is the
    // smallest possible. Weights come from the preceding batch after a
    // first-batch seed and never affect schema-order reassembly.
    columns.sort_unstable_by_key(|column| (Reverse(field_encode_weights[column.0]), column.0));

    // Greedily place the next-heaviest field onto the lightest lane. Fixed
    // round-robin made the slow geometry field share a lane with otherwise
    // useful work, leaving the other lanes idle at every batch tail. Four
    // balanced bundles preserve the low submission overhead of the original
    // implementation while adapting to the observed codec/data costs.
    let lane_count = threads.min(columns.len());
    let mut lanes: Vec<Vec<_>> = (0..lane_count).map(|_| Vec::new()).collect();
    let mut lane_weights = vec![0u64; lane_count];
    for column in columns {
        let lane = lane_weights
            .iter()
            .enumerate()
            .min_by_key(|(ordinal, weight)| (**weight, *ordinal))
            .map(|(ordinal, _)| ordinal)
            .expect("column encoding has at least one lane");
        lane_weights[lane] = lane_weights[lane].saturating_add(field_encode_weights[column.0]);
        lanes[lane].push(column);
    }
    let tasks = lanes
        .into_iter()
        .map(|lane| {
            let cpu_executor = cpu_executor.clone();
            async move {
                cpu_executor
                    .run(
                        CpuTaskClass::Parquet,
                        move || -> parquet::errors::Result<Vec<_>> {
                            lane.into_iter()
                                .map(|(ordinal, field, column, group)| {
                                    encode_timed_field(ordinal, field, column, group)
                                })
                                .collect()
                        },
                    )
                    .await
            }
        })
        .collect::<Vec<_>>();
    let mut encoded_fields = Vec::new();
    let mut failure = None;
    for task in join_all(tasks).await {
        match task? {
            Ok(fields) => encoded_fields.extend(fields),
            // Await the rest regardless so no task is left detached, then
            // report the first failure.
            Err(error) => failure = failure.or(Some(error)),
        }
    }
    match failure {
        Some(error) => Err(error.into()),
        None => Ok(EncodedColumns::from_fields(encoded_fields)),
    }
}

/// Close leaf writers with the same bounded scheduling used for field encode.
struct ClosedLeaf {
    leaf_ordinal: usize,
    field_ordinal: usize,
    close_micros: u64,
    chunk: ArrowColumnChunk,
}

struct ClosedColumns {
    chunks: Vec<ArrowColumnChunk>,
    field_stats: ParquetFieldStats,
}

fn close_timed_leaf(
    leaf_ordinal: usize,
    field_ordinal: usize,
    writer: ArrowColumnWriter,
) -> parquet::errors::Result<ClosedLeaf> {
    let started = Instant::now();
    let chunk = writer.close()?;
    Ok(ClosedLeaf {
        leaf_ordinal,
        field_ordinal,
        close_micros: elapsed_micros(started),
        chunk,
    })
}

async fn close_column_writers(
    writers: Vec<ArrowColumnWriter>,
    schema: &Schema,
    threads: usize,
    cpu_executor: &CpuExecutor,
) -> OsmPbfParquetResult<ClosedColumns> {
    validate_telemetry_schema(schema)?;
    if threads == 0 {
        return Err(OsmPbfParquetError::InvalidArgument(
            "column_encode_threads must be greater than zero".to_string(),
        ));
    }

    let mut field_ordinals = Vec::new();
    for (field_ordinal, field) in schema.fields().iter().enumerate() {
        field_ordinals.extend(std::iter::repeat_n(
            field_ordinal,
            leaf_column_count(field.data_type()),
        ));
    }
    if field_ordinals.len() != writers.len() {
        return Err(OsmPbfParquetError::InvalidArgument(format!(
            "inline geometry schema describes {} leaf writers but row group has {}",
            field_ordinals.len(),
            writers.len()
        )));
    }

    let lane_count = threads.min(writers.len()).max(1);
    let mut lanes: Vec<Vec<_>> = (0..lane_count).map(|_| Vec::new()).collect();
    for (leaf_ordinal, (writer, field_ordinal)) in
        writers.into_iter().zip(field_ordinals).enumerate()
    {
        lanes[leaf_ordinal % lane_count].push((leaf_ordinal, field_ordinal, writer));
    }
    let tasks = lanes
        .into_iter()
        .map(|lane| {
            let cpu_executor = cpu_executor.clone();
            async move {
                cpu_executor
                    .run(
                        CpuTaskClass::Parquet,
                        move || -> parquet::errors::Result<Vec<_>> {
                            lane.into_iter()
                                .map(|(leaf_ordinal, field_ordinal, writer)| {
                                    close_timed_leaf(leaf_ordinal, field_ordinal, writer)
                                })
                                .collect()
                        },
                    )
                    .await
            }
        })
        .collect::<Vec<_>>();
    let mut closed_leaves = Vec::new();
    let mut failure = None;
    for task in join_all(tasks).await {
        match task? {
            Ok(lane) => closed_leaves.extend(lane),
            Err(error) => failure = failure.or(Some(error)),
        }
    }
    if let Some(error) = failure {
        return Err(error.into());
    }
    closed_leaves.sort_unstable_by_key(|closed| closed.leaf_ordinal);
    let mut field_stats = ParquetFieldStats::default();
    let mut chunks = Vec::with_capacity(closed_leaves.len());
    for closed in closed_leaves {
        field_stats.close_micros[closed.field_ordinal] =
            field_stats.close_micros[closed.field_ordinal].saturating_add(closed.close_micros);
        chunks.push(closed.chunk);
    }
    Ok(ClosedColumns {
        chunks,
        field_stats,
    })
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct InlineGeometryWriterStats {
    /// Non-empty Arrow record batches successfully constructed.
    pub batches: u64,
    /// Successfully appended rows, whether or not their batch has flushed yet.
    pub rows: u64,
    /// Rows whose synchronous Arrow append path was timed. Sampling avoids a
    /// clock read on every hot-path row; this is an observed subset, not an
    /// extrapolated total.
    pub row_append_sampled_rows: u64,
    /// Observed append time for the sampled rows only.
    pub row_append_sample_nanos: u64,
    pub row_append_sample_max_nanos: u64,
    /// Caller-thread time finishing Arrow builders and constructing batches.
    /// This can overlap the preceding batch's background encode and drain.
    pub batch_build_micros: u64,
    /// Sum of delay from `tokio::spawn` submission until each batch task is
    /// first polled. This is orchestration latency, not CPU-executor queueing.
    pub writer_task_schedule_wait_micros: u64,
    /// Longest scheduling delay observed for one background batch task.
    pub writer_task_schedule_wait_max_micros: u64,
    /// Background-task wall time in Parquet column encode and row-group write.
    /// This can overlap driver work and therefore is not additive with wall
    /// time or [`Self::driver_wait_micros`].
    pub encode_await_micros: u64,
    /// Serial time attaching completed column chunks to Parquet row groups.
    /// It is a subset of either `encode_await_micros` or `close_micros`.
    pub row_group_assembly_micros: u64,
    /// Background-task wall time draining completed batch bytes into the
    /// object-store buffer, including the final drain during file close.
    pub object_store_drain_micros: u64,
    /// Object-store sink shutdown/commit time during file close. It is also a
    /// subset of `close_micros`.
    pub object_store_commit_micros: u64,
    /// Caller wall time awaiting a previously submitted background batch.
    /// This is the unhidden tail of encode/drain, not total background time.
    pub driver_wait_micros: u64,
    /// Caller wall time closing files, including final row-group encode,
    /// footer creation, final object-store drain, and sink shutdown.
    pub close_micros: u64,
    /// Summed worker CPU time spent encoding each top-level Arrow field, in
    /// [`INLINE_PARQUET_FIELD_NAMES`] order. Lanes overlap, so these values are
    /// not additive with writer wall time.
    pub parquet_field_encode_micros: [u64; INLINE_PARQUET_FIELD_COUNT],
    /// Summed worker CPU time closing each field's Parquet leaf writers.
    pub parquet_field_close_micros: [u64; INLINE_PARQUET_FIELD_COUNT],
    /// Largest encoder memory footprint observed for each field after a batch.
    pub parquet_field_peak_memory_bytes: [usize; INLINE_PARQUET_FIELD_COUNT],
    /// Largest encoded-size estimate observed for each field after a batch.
    pub parquet_field_peak_in_progress_bytes: [usize; INLINE_PARQUET_FIELD_COUNT],
    pub peak_parquet_memory_bytes: usize,
    pub peak_in_progress_parquet_bytes: usize,
}

impl InlineGeometryWriterStats {
    fn merge_parquet_field_stats(&mut self, fields: ParquetFieldStats) {
        for ordinal in 0..INLINE_PARQUET_FIELD_COUNT {
            self.parquet_field_encode_micros[ordinal] = self.parquet_field_encode_micros[ordinal]
                .saturating_add(fields.encode_micros[ordinal]);
            self.parquet_field_close_micros[ordinal] = self.parquet_field_close_micros[ordinal]
                .saturating_add(fields.close_micros[ordinal]);
            self.parquet_field_peak_memory_bytes[ordinal] = self.parquet_field_peak_memory_bytes
                [ordinal]
                .max(fields.peak_memory_bytes[ordinal]);
            self.parquet_field_peak_in_progress_bytes[ordinal] = self
                .parquet_field_peak_in_progress_bytes[ordinal]
                .max(fields.peak_in_progress_bytes[ordinal]);
        }
    }
}

struct ActiveFile {
    file: ParallelParquetFile,
    summary: GeometrySummary,
}

struct PendingWriteResult {
    active: ActiveFile,
    writer_task_schedule_wait_micros: u64,
    encode_await_micros: u64,
    row_group_assembly_micros: u64,
    object_store_drain_micros: u64,
    field_stats: ParquetFieldStats,
}

/// Asynchronous raw-OSM + geometry Parquet sink with synchronous row input.
pub struct InlineGeometryWriter {
    options: InlineGeometryOptions,
    cpu_executor: CpuExecutor,
    target: InlineGeometryOutputTarget,
    next_file_number: u64,
    osm: Box<OSMArrowBuilder>,
    geometries: BinaryBuilder,
    bboxes: Option<BboxBuilder>,
    pending_summary: GeometrySummary,
    pending_bytes: usize,
    pending_rows: usize,
    active_file: Option<ActiveFile>,
    /// The single batch whose encode is in flight, if any.
    pending_write: Option<tokio::task::JoinHandle<OsmPbfParquetResult<PendingWriteResult>>>,
    stats: InlineGeometryWriterStats,
    closed: bool,
}

impl InlineGeometryWriter {
    /// Create a local-filesystem or direct-S3 writer.
    pub fn new(
        options: InlineGeometryOptions,
        cpu_executor: CpuExecutor,
    ) -> OsmPbfParquetResult<Self> {
        Self::new_at(options, cpu_executor, 0)
    }

    /// Create a writer whose first object uses `next_file_number`.
    ///
    /// A bounded writer multiplexer can close and later reopen a logical lane
    /// without overwriting objects already streamed to its final store.
    pub fn new_at(
        options: InlineGeometryOptions,
        cpu_executor: CpuExecutor,
        next_file_number: u64,
    ) -> OsmPbfParquetResult<Self> {
        options.validate()?;
        let target = InlineGeometryOutputTarget::from_output(&options.output)?;
        Ok(Self::from_target(
            options,
            cpu_executor,
            target,
            next_file_number,
        ))
    }

    /// Create a writer over an existing object store.
    pub fn with_object_store(
        options: InlineGeometryOptions,
        cpu_executor: CpuExecutor,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> OsmPbfParquetResult<Self> {
        Self::with_object_store_at(options, cpu_executor, store, prefix, 0)
    }

    pub fn with_object_store_at(
        options: InlineGeometryOptions,
        cpu_executor: CpuExecutor,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        next_file_number: u64,
    ) -> OsmPbfParquetResult<Self> {
        options.validate()?;
        Ok(Self::from_target(
            options,
            cpu_executor,
            InlineGeometryOutputTarget { store, prefix },
            next_file_number,
        ))
    }

    fn from_target(
        options: InlineGeometryOptions,
        cpu_executor: CpuExecutor,
        target: InlineGeometryOutputTarget,
        next_file_number: u64,
    ) -> Self {
        let bboxes = (options.partition != OSMType::Node).then(BboxBuilder::default);
        let osm = Box::new(OSMArrowBuilder::for_partition(options.partition.clone()));
        Self {
            options,
            cpu_executor,
            target,
            next_file_number,
            osm,
            geometries: BinaryBuilder::new(),
            bboxes,
            pending_summary: GeometrySummary::default(),
            pending_bytes: 0,
            pending_rows: 0,
            active_file: None,
            pending_write: None,
            stats: InlineGeometryWriterStats::default(),
            closed: false,
        }
    }

    pub fn next_file_number(&self) -> u64 {
        self.next_file_number
    }

    pub fn pending_rows(&self) -> usize {
        self.pending_rows
    }

    pub fn has_active_file(&self) -> bool {
        self.active_file.is_some()
    }

    /// Parquet encoder bytes retained by the currently open file.
    ///
    /// This is the library's reported in-progress size rather than process RSS;
    /// it is useful for explicit writer-pool telemetry and cap validation.
    pub fn in_progress_parquet_bytes(&self) -> usize {
        self.active_file
            .as_ref()
            .map_or(0, |active| active.file.in_progress_size())
    }

    pub fn parquet_memory_bytes(&self) -> usize {
        self.active_file
            .as_ref()
            .map_or(0, |active| active.file.memory_size())
    }

    /// Compatibility accessor for caller time blocked on pending batch tasks.
    pub fn pending_wait_micros(&self) -> u64 {
        self.stats.driver_wait_micros
    }

    /// High-water mark sampled after each completed background batch task.
    pub fn peak_parquet_memory_bytes(&self) -> usize {
        self.stats.peak_parquet_memory_bytes
    }

    /// High-water estimate of one encoded row group's size before it is
    /// flushed to the async object-store sink.
    pub fn peak_in_progress_parquet_bytes(&self) -> usize {
        self.stats.peak_in_progress_parquet_bytes
    }

    pub(crate) fn stats(&self) -> InlineGeometryWriterStats {
        self.stats
    }

    /// Add an ordinary (non-dense) node and its already-built geometry.
    pub(crate) fn add_node(
        &mut self,
        node: &Node<'_>,
        geometry: Option<&[u8]>,
        parsed: Option<ParsedGeometry>,
    ) -> OsmPbfParquetResult<()> {
        let info = node.info();
        let user = info.user().unwrap_or(Ok("")).unwrap_or("");
        self.append_parsed_row(
            node.id(),
            OSMType::Node,
            node.tags(),
            Some(node.lat()),
            Some(node.lon()),
            std::iter::empty(),
            std::iter::empty(),
            info.changeset(),
            info.milli_timestamp(),
            info.uid(),
            Some(user),
            info.version(),
            Some(info.visible()),
            geometry,
            parsed,
        )
    }

    /// Add a dense node and its already-built geometry.
    pub(crate) fn add_dense_node(
        &mut self,
        node: &DenseNode<'_>,
        geometry: Option<&[u8]>,
        parsed: Option<ParsedGeometry>,
    ) -> OsmPbfParquetResult<()> {
        let info = node.info();
        let user = info.map(|info| info.user().unwrap_or(""));
        self.append_parsed_row(
            node.id(),
            OSMType::Node,
            node.tags(),
            Some(node.lat()),
            Some(node.lon()),
            std::iter::empty(),
            std::iter::empty(),
            info.map(|info| info.changeset()),
            info.map(|info| info.milli_timestamp()),
            info.map(|info| info.uid()),
            user,
            info.map(|info| info.version()),
            info.map(|info| info.visible()),
            geometry,
            parsed,
        )
    }

    /// Add a way and its already-built geometry.
    pub(crate) fn add_way(
        &mut self,
        way: &Way<'_>,
        geometry: Option<&[u8]>,
        parsed: Option<ParsedGeometry>,
    ) -> OsmPbfParquetResult<()> {
        let info = way.info();
        let user = info.user().unwrap_or(Ok("")).unwrap_or("");
        self.append_parsed_row(
            way.id(),
            OSMType::Way,
            way.tags(),
            None,
            None,
            way.refs(),
            std::iter::empty(),
            info.changeset(),
            info.milli_timestamp(),
            info.uid(),
            Some(user),
            info.version(),
            Some(info.visible()),
            geometry,
            parsed,
        )
    }

    /// Add a relation and its already-built geometry.
    pub fn add_relation(
        &mut self,
        relation: &Relation<'_>,
        geometry: Option<&[u8]>,
    ) -> OsmPbfParquetResult<()> {
        let info = relation.info();
        let user = info.user().unwrap_or(Ok("")).unwrap_or("");
        let members = relation.members().map(|member| {
            let osm_type = match member.member_type {
                RelMemberType::Node => OSMType::Node,
                RelMemberType::Way => OSMType::Way,
                RelMemberType::Relation => OSMType::Relation,
            };
            (osm_type, member.member_id, member.role().ok())
        });
        self.add_row(
            relation.id(),
            OSMType::Relation,
            relation.tags(),
            None,
            None,
            std::iter::empty(),
            members,
            info.changeset(),
            info.milli_timestamp(),
            info.uid(),
            Some(user),
            info.version(),
            Some(info.visible()),
            geometry,
        )
    }

    /// Consume a buffered row without reparsing its WKB.
    pub fn add_owned(&mut self, row: OwnedInlineRow) -> OsmPbfParquetResult<()> {
        if self.closed {
            return Err(OsmPbfParquetError::WriterClosed);
        }
        if row.osm_type != self.options.partition {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "cannot add {} row {} to {} inline partition",
                row.osm_type, row.id, self.options.partition
            )));
        }
        let OwnedInlineRow {
            id,
            osm_type,
            tags,
            lat,
            lon,
            node_refs,
            members,
            metadata,
            geometry,
            parsed_geometry,
            estimated_bytes,
        } = row;
        let append_sample_started = self.row_append_sample_started();
        self.osm.append_row(
            id,
            osm_type,
            tags.iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
            lat,
            lon,
            node_refs.iter().copied(),
            members
                .iter()
                .map(|member| (member.osm_type.clone(), member.id, member.role.as_deref())),
            metadata.changeset,
            metadata.timestamp_ms,
            metadata.uid,
            metadata.user.as_deref(),
            metadata.version,
            metadata.visible,
        );
        match &geometry {
            Some(wkb) => self.geometries.append_value(wkb),
            None => self.geometries.append_null(),
        }
        if let Some(bboxes) = self.bboxes.as_mut() {
            bboxes.append(parsed_geometry.and_then(|parsed| parsed.bounds));
        }
        if let Some(parsed) = parsed_geometry {
            self.pending_summary.add(parsed);
        }
        self.pending_bytes = self.pending_bytes.saturating_add(estimated_bytes);
        self.pending_rows += 1;
        self.stats.rows = self.stats.rows.saturating_add(1);
        self.record_row_append_sample(append_sample_started);
        Ok(())
    }

    /// Append one raw OSM row plus nullable, two-dimensional OGC WKB.
    ///
    /// Geometry is validated before any Arrow builder changes, so malformed
    /// WKB cannot leave the columns at different lengths.
    #[allow(clippy::too_many_arguments)]
    pub fn add_row<'a, T, N, M>(
        &mut self,
        id: i64,
        osm_type: OSMType,
        tags: T,
        lat: Option<f64>,
        lon: Option<f64>,
        nodes: N,
        members: M,
        changeset: Option<i64>,
        timestamp_ms: Option<i64>,
        uid: Option<i32>,
        user: Option<&str>,
        version: Option<i32>,
        visible: Option<bool>,
        geometry: Option<&[u8]>,
    ) -> OsmPbfParquetResult<()>
    where
        T: IntoIterator<Item = (&'a str, &'a str)>,
        N: IntoIterator<Item = i64>,
        M: IntoIterator<Item = (OSMType, i64, Option<&'a str>)>,
    {
        let parsed = geometry.map(parse_wkb).transpose()?;
        self.append_parsed_row(
            id,
            osm_type,
            tags,
            lat,
            lon,
            nodes,
            members,
            changeset,
            timestamp_ms,
            uid,
            user,
            version,
            visible,
            geometry,
            parsed,
        )
    }

    /// Append a row whose geometry digest the caller already knows.
    ///
    /// See [`GeometrySidecarWriter::add_parsed`]: the pipeline produced this
    /// WKB and should not pay to parse it back.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn append_parsed_row<'a, T, N, M>(
        &mut self,
        id: i64,
        osm_type: OSMType,
        tags: T,
        lat: Option<f64>,
        lon: Option<f64>,
        nodes: N,
        members: M,
        changeset: Option<i64>,
        timestamp_ms: Option<i64>,
        uid: Option<i32>,
        user: Option<&str>,
        version: Option<i32>,
        visible: Option<bool>,
        geometry: Option<&[u8]>,
        parsed: Option<ParsedGeometry>,
    ) -> OsmPbfParquetResult<()>
    where
        T: IntoIterator<Item = (&'a str, &'a str)>,
        N: IntoIterator<Item = i64>,
        M: IntoIterator<Item = (OSMType, i64, Option<&'a str>)>,
    {
        if self.closed {
            return Err(OsmPbfParquetError::WriterClosed);
        }
        if osm_type != self.options.partition {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "cannot add {osm_type} row {id} to {} inline partition",
                self.options.partition
            )));
        }
        let append_sample_started = self.row_append_sample_started();
        let raw_bytes = self.osm.append_row(
            id,
            osm_type,
            tags,
            lat,
            lon,
            nodes,
            members,
            changeset,
            timestamp_ms,
            uid,
            user,
            version,
            visible,
        );
        match geometry {
            Some(wkb) => self.geometries.append_value(wkb),
            None => self.geometries.append_null(),
        }
        if let Some(bboxes) = self.bboxes.as_mut() {
            bboxes.append(parsed.and_then(|parsed| parsed.bounds));
        }
        if let Some(parsed) = parsed {
            self.pending_summary.add(parsed);
        }

        self.pending_bytes = self.pending_bytes.saturating_add(
            raw_bytes
                .saturating_add(48)
                .saturating_add(geometry.map_or(0, <[u8]>::len)),
        );
        self.pending_rows += 1;
        self.stats.rows = self.stats.rows.saturating_add(1);
        self.record_row_append_sample(append_sample_started);
        Ok(())
    }

    fn row_append_sample_started(&self) -> Option<Instant> {
        self.stats
            .rows
            .is_multiple_of(ROW_APPEND_SAMPLE_INTERVAL)
            .then(Instant::now)
    }

    fn record_row_append_sample(&mut self, started: Option<Instant>) {
        let Some(started) = started else {
            return;
        };
        let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.stats.row_append_sampled_rows = self.stats.row_append_sampled_rows.saturating_add(1);
        self.stats.row_append_sample_nanos =
            self.stats.row_append_sample_nanos.saturating_add(nanos);
        self.stats.row_append_sample_max_nanos = self.stats.row_append_sample_max_nanos.max(nanos);
    }

    /// Flush the pending batch when it has reached its configured target.
    pub async fn cycle(&mut self) -> OsmPbfParquetResult<()> {
        if self.closed {
            return Err(OsmPbfParquetError::WriterClosed);
        }
        if self.pending_bytes >= self.options.target_record_batch_bytes {
            self.flush_batch().await?;
        }
        Ok(())
    }

    /// Flush pending rows regardless of their size.
    pub async fn flush(&mut self) -> OsmPbfParquetResult<()> {
        if self.closed {
            return Err(OsmPbfParquetError::WriterClosed);
        }
        self.flush_batch().await
    }

    /// Finish the partition. An empty writer creates no object.
    pub async fn finish(&mut self) -> OsmPbfParquetResult<()> {
        if self.closed {
            return Err(OsmPbfParquetError::WriterClosed);
        }
        self.flush_batch().await?;
        self.join_pending_write().await?;
        info!(
            "{} writer: driver blocked {} ms waiting on encode",
            self.options.partition.as_str(),
            self.stats.driver_wait_micros / 1000
        );
        self.closed = true;
        self.close_active_file().await
    }

    fn next_path(&mut self) -> Path {
        let partition = self.options.partition.as_str();
        let compression_stem = if self.options.compression == 0 {
            ""
        } else {
            ".zstd"
        };
        let filename = format!(
            "{}_{:04}{}.parquet",
            self.options.file_stem, self.next_file_number, compression_stem
        );
        self.next_file_number += 1;
        self.target
            .prefix
            .clone()
            .join(format!("type={partition}"))
            .join(filename)
    }

    fn open_active_file(&mut self) -> OsmPbfParquetResult<()> {
        let path = self.next_path();
        let sink = BufWriter::with_capacity(
            Arc::clone(&self.target.store),
            path,
            self.options.object_store_buffer_bytes,
        )
        .with_max_concurrency(self.options.object_store_max_concurrency);
        let file = ParallelParquetFile::try_new(
            sink,
            inline_geometry_schema(&self.options.partition),
            writer_properties(&self.options)?,
            self.options.column_encode_threads,
            self.cpu_executor.clone(),
        )?;
        self.active_file = Some(ActiveFile {
            file,
            summary: GeometrySummary::default(),
        });
        Ok(())
    }

    /// Wait for the in-flight batch, then apply its telemetry and rotation.
    ///
    /// Rotation is deferred to here rather than decided at submit time, so a
    /// batch is still written to exactly the file it would have gone to
    /// sequentially: the previous batch's rotation completes before the next is
    /// ever submitted.
    async fn join_pending_write(&mut self) -> OsmPbfParquetResult<()> {
        let Some(handle) = self.pending_write.take() else {
            return Ok(());
        };
        let waited = Instant::now();
        let joined = handle.await;
        self.stats.driver_wait_micros = self
            .stats
            .driver_wait_micros
            .saturating_add(elapsed_micros(waited));
        let completed = joined??;
        self.stats.writer_task_schedule_wait_micros = self
            .stats
            .writer_task_schedule_wait_micros
            .saturating_add(completed.writer_task_schedule_wait_micros);
        self.stats.writer_task_schedule_wait_max_micros = self
            .stats
            .writer_task_schedule_wait_max_micros
            .max(completed.writer_task_schedule_wait_micros);
        self.stats.encode_await_micros = self
            .stats
            .encode_await_micros
            .saturating_add(completed.encode_await_micros);
        self.stats.row_group_assembly_micros = self
            .stats
            .row_group_assembly_micros
            .saturating_add(completed.row_group_assembly_micros);
        self.stats.object_store_drain_micros = self
            .stats
            .object_store_drain_micros
            .saturating_add(completed.object_store_drain_micros);
        self.stats.merge_parquet_field_stats(completed.field_stats);
        let active = completed.active;
        self.stats.peak_parquet_memory_bytes = self
            .stats
            .peak_parquet_memory_bytes
            .max(active.file.memory_size());
        self.stats.peak_in_progress_parquet_bytes = self
            .stats
            .peak_in_progress_parquet_bytes
            .max(active.file.in_progress_size());
        let file_bytes = active.file.bytes_written() + active.file.in_progress_size();
        self.active_file = Some(active);
        if file_bytes >= self.options.target_file_bytes {
            self.close_active_file().await?;
        }
        Ok(())
    }

    async fn flush_batch(&mut self) -> OsmPbfParquetResult<()> {
        if self.pending_rows == 0 {
            return Ok(());
        }

        // Build the batch first: it reads only the builders, so it overlaps the
        // encode of the batch before it.
        let batch_started = Instant::now();
        let raw = self.osm.finish()?;
        debug_assert_eq!(raw.num_rows(), self.pending_rows);
        let mut columns = raw.columns().to_vec();
        columns.push(Arc::new(self.geometries.finish()) as ArrayRef);
        if let Some(bboxes) = self.bboxes.as_mut() {
            columns.push(Arc::new(bboxes.finish()?) as ArrayRef);
        }
        let batch = RecordBatch::try_new(inline_geometry_schema(&self.options.partition), columns)?;
        self.stats.batch_build_micros = self
            .stats
            .batch_build_micros
            .saturating_add(elapsed_micros(batch_started));
        self.stats.batches = self.stats.batches.saturating_add(1);
        let summary = std::mem::take(&mut self.pending_summary);
        self.pending_bytes = 0;
        self.pending_rows = 0;

        // Exactly one encode is in flight at a time. Depth beyond one would let
        // a later batch's rotation be decided before an earlier one landed,
        // which moves file boundaries and therefore output bytes.
        self.join_pending_write().await?;
        if self.active_file.is_none() {
            self.open_active_file()?;
        }
        let mut active = self
            .active_file
            .take()
            .ok_or(OsmPbfParquetError::WriterClosed)?;
        active.summary.merge(summary);

        // Arrow encoding, page assembly, and zstd are all synchronous CPU work,
        // and `write_batch` hands each field's share to the shared CPU executor.
        // This spawn is only the async orchestrator that awaits those jobs and
        // drains encoded bytes, so it belongs on the Tokio I/O runtime. Keeping
        // it off the ordered driver lets the next batch's rows be constructed
        // while the current batch is encoded.
        let flush_row_group = self.options.flush_row_group_after_batch;
        let task_submitted = Instant::now();
        let (task_started, task_started_rx) = oneshot::channel();
        self.pending_write = Some(tokio::spawn(async move {
            let writer_task_schedule_wait_micros = elapsed_micros(task_submitted);
            let _ = task_started.send(());
            let encode_started = Instant::now();
            active.file.write_batch(&batch).await?;
            if flush_row_group {
                active.file.flush_row_group().await?;
            }
            let encode_await_micros = elapsed_micros(encode_started);
            let row_group_assembly_micros = active.file.take_row_group_assembly_micros();
            let object_store_drain_micros = active.file.drain().await?;
            let field_stats = active.file.take_field_stats();
            OsmPbfParquetResult::Ok(PendingWriteResult {
                active,
                writer_task_schedule_wait_micros,
                encode_await_micros,
                row_group_assembly_micros,
                object_store_drain_micros,
                field_stats,
            })
        }));
        // `tokio::spawn` does not poll synchronously. Wait only for the first
        // poll so the I/O orchestrator can submit Parquet work to Rayon before
        // the ordered coordinator enters another synchronous block.
        if task_started_rx.await.is_err() {
            self.join_pending_write().await?;
            return Err(OsmPbfParquetError::InvalidArgument(
                "writer task ended before its first poll".to_string(),
            ));
        }
        Ok(())
    }

    async fn close_active_file(&mut self) -> OsmPbfParquetResult<()> {
        let Some(active) = self.active_file.take() else {
            return Ok(());
        };
        let geo_metadata = KeyValue::new(
            "geo".to_string(),
            active
                .summary
                .geoparquet_metadata(self.options.partition != OSMType::Node),
        );
        let close_started = Instant::now();
        let result = active.file.close(geo_metadata).await;
        self.stats.close_micros = self
            .stats
            .close_micros
            .saturating_add(elapsed_micros(close_started));
        let close = result?;
        self.stats.row_group_assembly_micros = self
            .stats
            .row_group_assembly_micros
            .saturating_add(close.row_group_assembly_micros);
        self.stats.object_store_drain_micros = self
            .stats
            .object_store_drain_micros
            .saturating_add(close.object_store_drain_micros);
        self.stats.object_store_commit_micros = self
            .stats
            .object_store_commit_micros
            .saturating_add(close.object_store_commit_micros);
        self.stats.merge_parquet_field_stats(close.field_stats);
        Ok(())
    }
}

fn elapsed_micros(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn bbox_fields() -> Fields {
    Fields::from(vec![
        Field::new("xmin", DataType::Float64, false),
        Field::new("ymin", DataType::Float64, false),
        Field::new("xmax", DataType::Float64, false),
        Field::new("ymax", DataType::Float64, false),
    ])
}

fn inline_geometry_schema(partition: &OSMType) -> Arc<Schema> {
    let mut fields = cached_osm_schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields.push(Field::new("geometry", DataType::Binary, true));
    if *partition != OSMType::Node {
        fields.push(Field::new("bbox", DataType::Struct(bbox_fields()), true));
    }
    Arc::new(Schema::new(fields))
}

#[derive(Default)]
struct BboxBuilder {
    xmin: Float64Builder,
    ymin: Float64Builder,
    xmax: Float64Builder,
    ymax: Float64Builder,
    valid: Vec<bool>,
}

impl BboxBuilder {
    fn append(&mut self, bounds: Option<Bounds>) {
        let is_valid = bounds.is_some();
        let bounds = bounds.unwrap_or(Bounds::point(0.0, 0.0));
        self.xmin.append_value(bounds.min_x);
        self.ymin.append_value(bounds.min_y);
        self.xmax.append_value(bounds.max_x);
        self.ymax.append_value(bounds.max_y);
        self.valid.push(is_valid);
    }

    fn finish(&mut self) -> OsmPbfParquetResult<StructArray> {
        let valid = std::mem::take(&mut self.valid);
        StructArray::try_new(
            bbox_fields(),
            vec![
                Arc::new(self.xmin.finish()) as ArrayRef,
                Arc::new(self.ymin.finish()) as ArrayRef,
                Arc::new(self.xmax.finish()) as ArrayRef,
                Arc::new(self.ymax.finish()) as ArrayRef,
            ],
            Some(NullBuffer::from(valid)),
        )
        .map_err(Into::into)
    }
}

/// Split a dotted column reference into Parquet path parts.
///
/// `ColumnPath::from(&str)` takes the whole string as a single part, so a
/// nested reference like `nds.list.item.ref` silently matches no column and
/// the override is discarded. `sink.rs` already splits; these writers did not.
fn column_path(column: &str) -> ColumnPath {
    ColumnPath::new(column.split('.').map(String::from).collect())
}

fn writer_properties(options: &InlineGeometryOptions) -> OsmPbfParquetResult<WriterProperties> {
    let id = ColumnPath::from("id");
    let geometry = ColumnPath::from("geometry");
    let mut builder = WriterProperties::builder()
        .set_write_batch_size(8192)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_column_dictionary_enabled(id.clone(), false)
        .set_column_encoding(id, Encoding::DELTA_BINARY_PACKED)
        .set_column_dictionary_enabled(geometry.clone(), false)
        .set_column_statistics_enabled(geometry, EnabledStatistics::None);

    for column in [
        "lat",
        "lon",
        "nds.list.item.ref",
        "members.list.item.ref",
        "changeset",
        "timestamp",
    ] {
        builder = builder.set_column_dictionary_enabled(column_path(column), false);
    }
    if options.partition != OSMType::Node {
        for column in ["bbox.xmin", "bbox.ymin", "bbox.xmax", "bbox.ymax"] {
            builder = builder.set_column_dictionary_enabled(column_path(column), false);
        }
    }

    builder = if options.compression == 0 {
        builder.set_compression(Compression::UNCOMPRESSED)
    } else {
        builder.set_compression(Compression::ZSTD(ZstdLevel::try_new(i32::from(
            options.compression,
        ))?))
    };
    if let Some(max_rows) = options.max_row_group_rows {
        builder = builder.set_max_row_group_row_count(Some(max_rows));
    }
    Ok(builder.build())
}

impl From<Bounds> for InlineBounds {
    fn from(bounds: Bounds) -> Self {
        Self {
            xmin: bounds.min_x,
            ymin: bounds.min_y,
            xmax: bounds.max_x,
            ymax: bounds.max_y,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow_array::{Array, BinaryArray, Float64Array, Int64Array, RecordBatchReader};
    use bytes::Bytes;
    use futures_util::StreamExt;
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::async_writer::AsyncArrowWriter;

    use super::*;

    fn point(x: f64, y: f64) -> Vec<u8> {
        let mut wkb = vec![1];
        wkb.extend_from_slice(&1u32.to_le_bytes());
        wkb.extend_from_slice(&x.to_le_bytes());
        wkb.extend_from_slice(&y.to_le_bytes());
        wkb
    }

    fn linestring(points: &[(f64, f64)]) -> Vec<u8> {
        let mut wkb = vec![1];
        wkb.extend_from_slice(&2u32.to_le_bytes());
        wkb.extend_from_slice(&(points.len() as u32).to_le_bytes());
        for (x, y) in points {
            wkb.extend_from_slice(&x.to_le_bytes());
            wkb.extend_from_slice(&y.to_le_bytes());
        }
        wkb
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    fn cpu_executor() -> CpuExecutor {
        CpuExecutor::new(4).unwrap()
    }

    fn options(partition: OSMType) -> InlineGeometryOptions {
        let mut options = InlineGeometryOptions::new("ignored", partition, 3);
        options.target_record_batch_bytes = 1;
        options.target_file_bytes = usize::MAX;
        options
    }

    fn row(id: i64, osm_type: OSMType, geometry: Option<Vec<u8>>) -> OwnedInlineRow {
        OwnedInlineRow::from_parts(
            id,
            osm_type,
            vec![("highway".to_string(), "service".to_string())],
            None,
            None,
            vec![10, 11],
            Vec::new(),
            OwnedInlineMetadata {
                changeset: Some(100),
                timestamp_ms: Some(1_700_000_000_000),
                uid: Some(20),
                user: Some("mapper".to_string()),
                version: Some(3),
                visible: Some(true),
            },
            geometry,
        )
        .unwrap()
    }

    async fn object_bytes(store: &Arc<InMemory>, path: &str) -> Bytes {
        store
            .get(&Path::from(path))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
    }

    fn way_batch(ids: &[i64]) -> RecordBatch {
        let store = Arc::new(InMemory::new());
        let mut builder = InlineGeometryWriter::with_object_store(
            options(OSMType::Way),
            cpu_executor(),
            store,
            Path::from("unused"),
        )
        .unwrap();
        for &id in ids {
            let geometry = (id % 3 != 0).then(|| {
                linestring(&[
                    (-70.0 + id as f64 / 10_000.0, 43.0),
                    (-67.0, 47.0 + id as f64 / 10_000.0),
                ])
            });
            builder.add_owned(row(id, OSMType::Way, geometry)).unwrap();
        }

        let raw = builder.osm.finish().unwrap();
        let mut columns = raw.columns().to_vec();
        columns.push(Arc::new(builder.geometries.finish()) as ArrayRef);
        columns.push(Arc::new(builder.bboxes.as_mut().unwrap().finish().unwrap()) as ArrayRef);
        RecordBatch::try_new(inline_geometry_schema(&OSMType::Way), columns).unwrap()
    }

    #[test]
    fn bounded_column_writer_matches_stock_arrow_bytes() {
        runtime().block_on(async {
            // These batch sizes cross the four-row limit twice. Matching only
            // one batch would miss the most delicate part of the transcription:
            // Arrow's split of a batch between the current and next row group.
            let batches = [way_batch(&[1, 2, 3]), way_batch(&[4, 5, 6, 7, 8])];
            let mut writer_options = options(OSMType::Way);
            writer_options.max_row_group_rows = Some(4);
            let schema = inline_geometry_schema(&OSMType::Way);
            let metadata = || KeyValue::new("test-oracle".to_string(), "same".to_string());

            let reference_store = Arc::new(InMemory::new());
            let reference_path = Path::from("reference.parquet");
            let reference_sink = BufWriter::with_capacity(
                reference_store.clone(),
                reference_path.clone(),
                1024 * 1024,
            )
            .with_max_concurrency(1);
            let mut reference = AsyncArrowWriter::try_new(
                reference_sink,
                Arc::clone(&schema),
                Some(writer_properties(&writer_options).unwrap()),
            )
            .unwrap();
            for batch in &batches {
                reference.write(batch).await.unwrap();
            }
            reference.append_key_value_metadata(metadata());
            reference.close().await.unwrap();
            let reference_bytes = object_bytes(&reference_store, reference_path.as_ref()).await;

            for width in [1, 4] {
                let store = Arc::new(InMemory::new());
                let path = Path::from(format!("bounded-{width}.parquet"));
                let sink = BufWriter::with_capacity(store.clone(), path.clone(), 1024 * 1024)
                    .with_max_concurrency(1);
                let mut bounded = ParallelParquetFile::try_new(
                    sink,
                    Arc::clone(&schema),
                    writer_properties(&writer_options).unwrap(),
                    width,
                    cpu_executor(),
                )
                .unwrap();
                for batch in &batches {
                    bounded.write_batch(batch).await.unwrap();
                    bounded.drain().await.unwrap();
                }
                let close_stats = bounded.close(metadata()).await.unwrap();
                assert!(
                    close_stats.field_stats.encode_micros.iter().sum::<u64>() > 0,
                    "field encode telemetry should observe worker CPU"
                );
                assert!(
                    close_stats.field_stats.peak_memory_bytes[12] > 0,
                    "geometry encoder memory should be attributed to geometry"
                );
                assert!(
                    close_stats.field_stats.peak_in_progress_bytes[13] > 0,
                    "bbox encoder bytes should be attributed to bbox"
                );
                let bytes = object_bytes(&store, path.as_ref()).await;
                assert_eq!(
                    bytes, reference_bytes,
                    "column encode width {width} diverged from AsyncArrowWriter"
                );
            }
        });
    }

    fn geo_metadata(bytes: Bytes) -> String {
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .find(|entry| entry.key == "geo")
            .unwrap()
            .value
            .clone()
            .unwrap()
    }

    #[test]
    fn owned_row_exposes_once_parsed_degree_bounds() {
        let geometry = linestring(&[(-69.1234567, 43.7654321), (-68.0, 45.0)]);
        let row = row(7, OSMType::Way, Some(geometry));
        assert_eq!(row.id(), 7);
        assert_eq!(row.osm_type(), OSMType::Way);
        assert_eq!(
            row.bounds(),
            Some(InlineBounds {
                xmin: -69.1234567,
                ymin: 43.7654321,
                xmax: -68.0,
                ymax: 45.0,
            })
        );
    }

    #[test]
    fn writer_flush_first_polls_task_before_returning() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = InlineGeometryWriter::with_object_store(
                options(OSMType::Node),
                cpu_executor(),
                store,
                Path::from("telemetry"),
            )
            .unwrap();
            writer
                .add_owned(
                    OwnedInlineRow::from_parts(
                        1,
                        OSMType::Node,
                        Vec::new(),
                        Some(43.0),
                        Some(-70.0),
                        Vec::new(),
                        Vec::new(),
                        OwnedInlineMetadata::default(),
                        Some(point(-70.0, 43.0)),
                    )
                    .unwrap(),
                )
                .unwrap();
            let flush_started = Instant::now();
            writer.flush().await.unwrap();
            let flush_micros = elapsed_micros(flush_started);

            // Blocking after `flush` must not become spawn-to-first-poll delay:
            // `flush` handshakes with the spawned task before it returns.
            std::thread::sleep(Duration::from_millis(3));
            writer.finish().await.unwrap();

            let stats = writer.stats();
            assert_eq!(stats.rows, 1);
            assert_eq!(stats.batches, 1);
            assert!(stats.writer_task_schedule_wait_max_micros <= flush_micros);
            assert!(
                stats.writer_task_schedule_wait_max_micros
                    <= stats.writer_task_schedule_wait_micros
            );
            assert_eq!(writer.pending_wait_micros(), stats.driver_wait_micros);
        });
    }

    #[test]
    fn writes_raw_columns_geometry_bbox_and_covering_metadata() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = InlineGeometryWriter::with_object_store(
                options(OSMType::Way),
                cpu_executor(),
                store.clone(),
                Path::from("wide"),
            )
            .unwrap();
            let line = linestring(&[(-70.0, 43.0), (-67.0, 47.0)]);
            writer
                .add_owned(row(10, OSMType::Way, Some(line.clone())))
                .unwrap();
            writer
                .add_owned(row(11, OSMType::Way, None))
                .unwrap();
            writer.finish().await.unwrap();
            let stats = writer.stats();
            assert_eq!(stats.rows, 2);
            assert_eq!(stats.batches, 1);
            assert_eq!(writer.pending_wait_micros(), stats.driver_wait_micros);
            assert_eq!(
                writer.peak_parquet_memory_bytes(),
                stats.peak_parquet_memory_bytes
            );
            assert_eq!(
                writer.peak_in_progress_parquet_bytes(),
                stats.peak_in_progress_parquet_bytes
            );
            assert!(stats.peak_parquet_memory_bytes > 0);
            assert!(stats.peak_in_progress_parquet_bytes > 0);
            assert!(
                stats.writer_task_schedule_wait_max_micros
                    <= stats.writer_task_schedule_wait_micros
            );

            let bytes = object_bytes(&store, "wide/type=way/way_0000.zstd.parquet").await;
            assert_eq!(
                geo_metadata(bytes.clone()),
                "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"LineString\"],\"bbox\":[-70,43,-67,47],\"covering\":{\"bbox\":{\"xmin\":[\"bbox\",\"xmin\"],\"ymin\":[\"bbox\",\"ymin\"],\"xmax\":[\"bbox\",\"xmax\"],\"ymax\":[\"bbox\",\"ymax\"]}}}}}"
            );

            let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            let schema = reader.schema();
            assert_eq!(schema.fields().len(), cached_osm_schema().fields().len() + 2);
            assert_eq!(schema.field(12), &Field::new("geometry", DataType::Binary, true));
            assert_eq!(
                schema.field(13),
                &Field::new("bbox", DataType::Struct(bbox_fields()), true)
            );
            let batch = reader.next().unwrap().unwrap();
            assert_eq!(batch.num_rows(), 2);
            assert_eq!(
                batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap(),
                &Int64Array::from(vec![10, 11])
            );
            let geometries = batch
                .column(12)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            assert_eq!(geometries.value(0), line);
            assert!(geometries.is_null(1));
            let bboxes = batch
                .column(13)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert!(!bboxes.is_null(0));
            assert!(bboxes.is_null(1));
            assert_eq!(
                bboxes
                    .column_by_name("xmin")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(0),
                -70.0
            );
        });
    }

    #[test]
    fn reopened_writer_continues_file_numbers_without_overwriting() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let prefix = Path::from("wide");
            let mut first = InlineGeometryWriter::with_object_store_at(
                options(OSMType::Way),
                cpu_executor(),
                store.clone(),
                prefix.clone(),
                7,
            )
            .unwrap();
            first
                .add_owned(row(
                    10,
                    OSMType::Way,
                    Some(linestring(&[(0.0, 0.0), (1.0, 1.0)])),
                ))
                .unwrap();
            first.finish().await.unwrap();
            assert_eq!(first.next_file_number(), 8);
            assert!(!first.has_active_file());

            let mut second = InlineGeometryWriter::with_object_store_at(
                options(OSMType::Way),
                cpu_executor(),
                store.clone(),
                prefix,
                first.next_file_number(),
            )
            .unwrap();
            second
                .add_owned(row(
                    11,
                    OSMType::Way,
                    Some(linestring(&[(1.0, 1.0), (2.0, 2.0)])),
                ))
                .unwrap();
            second.finish().await.unwrap();
            assert_eq!(second.next_file_number(), 9);

            object_bytes(&store, "wide/type=way/way_0007.zstd.parquet").await;
            object_bytes(&store, "wide/type=way/way_0008.zstd.parquet").await;
        });
    }

    #[test]
    fn nodes_omit_redundant_bbox_and_covering_columns() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = InlineGeometryWriter::with_object_store(
                options(OSMType::Node),
                cpu_executor(),
                store.clone(),
                Path::from("wide"),
            )
            .unwrap();
            writer
                .add_owned(
                    OwnedInlineRow::from_parts(
                        1,
                        OSMType::Node,
                        Vec::new(),
                        Some(43.0),
                        Some(-70.0),
                        Vec::new(),
                        Vec::new(),
                        OwnedInlineMetadata::default(),
                        Some(point(-70.0, 43.0)),
                    )
                    .unwrap(),
                )
                .unwrap();
            writer.finish().await.unwrap();

            let bytes = object_bytes(&store, "wide/type=node/node_0000.zstd.parquet").await;
            assert_eq!(
                geo_metadata(bytes.clone()),
                "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"],\"bbox\":[-70,43,-70,43]}}}"
            );
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(
                reader.schema().fields().len(),
                cached_osm_schema().fields().len() + 1
            );
            assert!(reader.schema().field_with_name("bbox").is_err());
        });
    }

    #[test]
    fn nodes_can_retain_a_null_geometry_without_a_covering_claim() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = InlineGeometryWriter::with_object_store(
                options(OSMType::Node),
                cpu_executor(),
                store.clone(),
                Path::from("wide"),
            )
            .unwrap();
            let row = OwnedInlineRow::from_parts(
                1,
                OSMType::Node,
                Vec::new(),
                Some(43.0),
                Some(-70.0),
                Vec::new(),
                Vec::new(),
                OwnedInlineMetadata::default(),
                None,
            )
            .unwrap();
            writer.add_owned(row).unwrap();
            writer.finish().await.unwrap();

            let bytes = object_bytes(&store, "wide/type=node/node_0000.zstd.parquet").await;
            assert_eq!(
                geo_metadata(bytes),
                "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[]}}}"
            );
        });
    }

    #[test]
    fn lane_stems_rotate_without_filename_collisions() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut lane_options = options(OSMType::Node).with_file_stem("node_b003");
            lane_options.target_file_bytes = 1;
            let mut writer = InlineGeometryWriter::with_object_store(
                lane_options,
                cpu_executor(),
                store.clone(),
                Path::from("wide"),
            )
            .unwrap();
            writer
                .add_owned(
                    OwnedInlineRow::from_parts(
                        1,
                        OSMType::Node,
                        Vec::new(),
                        Some(43.0),
                        Some(-70.0),
                        Vec::new(),
                        Vec::new(),
                        OwnedInlineMetadata::default(),
                        Some(point(-70.0, 43.0)),
                    )
                    .unwrap(),
                )
                .unwrap();
            writer.cycle().await.unwrap();
            writer
                .add_owned(
                    OwnedInlineRow::from_parts(
                        2,
                        OSMType::Node,
                        Vec::new(),
                        Some(47.0),
                        Some(-66.0),
                        Vec::new(),
                        Vec::new(),
                        OwnedInlineMetadata::default(),
                        Some(point(-66.0, 47.0)),
                    )
                    .unwrap(),
                )
                .unwrap();
            writer.finish().await.unwrap();
            let stats = writer.stats();
            assert_eq!(stats.rows, 2);
            assert_eq!(stats.batches, 2);
            assert!(
                stats.writer_task_schedule_wait_max_micros
                    <= stats.writer_task_schedule_wait_micros
            );

            for number in [0, 1] {
                let path = Path::from(format!("wide/type=node/node_b003_{number:04}.zstd.parquet"));
                assert!(store.head(&path).await.is_ok());
            }
        });
    }

    #[test]
    fn malformed_owned_geometry_and_invalid_lane_stem_are_rejected() {
        assert!(
            OwnedInlineRow::from_parts(
                1,
                OSMType::Node,
                Vec::new(),
                None,
                None,
                Vec::new(),
                Vec::new(),
                OwnedInlineMetadata::default(),
                Some(vec![1, 1, 0]),
            )
            .is_err()
        );

        let invalid_stem_options = options(OSMType::Node).with_file_stem("../escape");
        let store = Arc::new(InMemory::new());
        assert!(
            InlineGeometryWriter::with_object_store(
                invalid_stem_options,
                cpu_executor(),
                store,
                Path::from("wide")
            )
            .is_err()
        );

        let mut options = options(OSMType::Node);
        options.column_encode_threads = 0;
        let store = Arc::new(InMemory::new());
        assert!(
            InlineGeometryWriter::with_object_store(
                options,
                cpu_executor(),
                store,
                Path::from("wide"),
            )
            .is_err()
        );
    }

    #[test]
    fn empty_writer_creates_no_object_and_finish_is_terminal() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = InlineGeometryWriter::with_object_store(
                options(OSMType::Node),
                cpu_executor(),
                store.clone(),
                Path::from("wide"),
            )
            .unwrap();
            writer.finish().await.unwrap();
            assert_eq!(writer.stats(), InlineGeometryWriterStats::default());
            assert!(
                writer
                    .add_owned(
                        OwnedInlineRow::from_parts(
                            1,
                            OSMType::Node,
                            Vec::new(),
                            None,
                            None,
                            Vec::new(),
                            Vec::new(),
                            OwnedInlineMetadata::default(),
                            None,
                        )
                        .unwrap()
                    )
                    .is_err()
            );
            assert!(store.list(Some(&Path::from("wide"))).next().await.is_none());
        });
    }
}
