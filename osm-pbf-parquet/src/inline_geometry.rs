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

use std::path::absolute;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, Float64Builder};
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::buffered::BufWriter;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use osmpbf::{DenseNode, Node, RelMemberType, Relation, Way};
use parquet::arrow::async_writer::AsyncArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use url::Url;

use crate::error::{OsmPbfParquetError, OsmPbfParquetResult};
use crate::geometry::CoordinateE7;
use crate::osm_arrow::{OSMArrowBuilder, OSMType, cached_osm_schema};
use crate::relation_prescan::{SelectedRelation, SelectedRelationMemberType};

const DEFAULT_RECORD_BATCH_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_FILE_BYTES: usize = 500 * 1024 * 1024;
const DEFAULT_OBJECT_STORE_BUFFER_BYTES: usize = 10 * 1024 * 1024;
const DEFAULT_OBJECT_STORE_MAX_CONCURRENCY: usize = 8;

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
            object_store_buffer_bytes: DEFAULT_OBJECT_STORE_BUFFER_BYTES,
            object_store_max_concurrency: DEFAULT_OBJECT_STORE_MAX_CONCURRENCY,
            file_stem,
        }
    }

    pub fn with_file_stem(mut self, file_stem: impl Into<String>) -> Self {
        self.file_stem = file_stem.into();
        self
    }

    /// Baseline multipart buffering implied by the configured part size and
    /// concurrency. This is not a hard heap cap: one encoded Parquet write can
    /// transiently enqueue a payload larger than a single part.
    pub fn estimated_multipart_buffer_bytes(&self) -> usize {
        self.object_store_buffer_bytes
            .saturating_mul(self.object_store_max_concurrency.saturating_add(1))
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

/// E7 bounds for integer-only spatial routing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InlineBoundsE7 {
    pub xmin: i32,
    pub ymin: i32,
    pub xmax: i32,
    pub ymax: i32,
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

    pub fn from_node(node: &Node<'_>, geometry: Option<Vec<u8>>) -> OsmPbfParquetResult<Self> {
        let info = node.info();
        let user = info.user().unwrap_or(Ok("")).unwrap_or("");
        Self::from_parts(
            node.id(),
            OSMType::Node,
            owned_tags(node.tags()),
            Some(node.lat()),
            Some(node.lon()),
            Vec::new(),
            Vec::new(),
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

    pub fn from_dense_node(
        node: &DenseNode<'_>,
        geometry: Option<Vec<u8>>,
    ) -> OsmPbfParquetResult<Self> {
        let info = node.info();
        let user = info.map(|info| info.user().unwrap_or("").to_owned());
        Self::from_parts(
            node.id(),
            OSMType::Node,
            owned_tags(node.tags()),
            Some(node.lat()),
            Some(node.lon()),
            Vec::new(),
            Vec::new(),
            OwnedInlineMetadata {
                changeset: info.map(|info| info.changeset()),
                timestamp_ms: info.map(|info| info.milli_timestamp()),
                uid: info.map(|info| info.uid()),
                user,
                version: info.map(|info| info.version()),
                visible: info.map(|info| info.visible()),
            },
            geometry,
        )
    }

    pub fn from_way(way: &Way<'_>, geometry: Option<Vec<u8>>) -> OsmPbfParquetResult<Self> {
        let info = way.info();
        let user = info.user().unwrap_or(Ok("")).unwrap_or("");
        Self::from_parts(
            way.id(),
            OSMType::Way,
            owned_tags(way.tags()),
            None,
            None,
            way.refs().collect(),
            Vec::new(),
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

    /// Build from the retained relation-assembly projection while preserving
    /// its complete original raw member list. Topology uses the separate
    /// filtered/deduplicated `way_members` projection.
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
                user: relation.info.user.clone(),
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

    pub fn bounds_e7(&self) -> Option<InlineBoundsE7> {
        let bounds = self.parsed_geometry.and_then(|parsed| parsed.bounds)?;
        let min = CoordinateE7::from_degrees(bounds.min_x, bounds.min_y)?;
        let max = CoordinateE7::from_degrees(bounds.max_x, bounds.max_y)?;
        Some(InlineBoundsE7 {
            xmin: min.longitude_e7(),
            ymin: min.latitude_e7(),
            xmax: max.longitude_e7(),
            ymax: max.latitude_e7(),
        })
    }

    pub fn estimated_bytes(&self) -> usize {
        self.estimated_bytes
    }
}

fn owned_tags<'a>(tags: impl IntoIterator<Item = (&'a str, &'a str)>) -> Vec<(String, String)> {
    tags.into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

/// Match [`OwnedInlineRow::estimated_bytes`] for an ordinary node without
/// allocating its owned tags or metadata during a density-planning pass.
pub fn estimated_inline_node_bytes(node: &Node<'_>, geometry_bytes: usize) -> usize {
    let info = node.info();
    let user = info.user().unwrap_or(Ok("")).unwrap_or("");
    estimate_borrowed_node_bytes(node.tags(), user.len(), geometry_bytes)
}

/// Match [`OwnedInlineRow::estimated_bytes`] for a dense node without
/// allocating its owned tags or metadata during a density-planning pass.
pub fn estimated_inline_dense_node_bytes(node: &DenseNode<'_>, geometry_bytes: usize) -> usize {
    let user_bytes = node
        .info()
        .map_or(0, |info| info.user().unwrap_or("").len());
    estimate_borrowed_node_bytes(node.tags(), user_bytes, geometry_bytes)
}

fn estimate_borrowed_node_bytes<'a>(
    tags: impl IntoIterator<Item = (&'a str, &'a str)>,
    user_bytes: usize,
    geometry_bytes: usize,
) -> usize {
    tags.into_iter()
        .fold(192usize, |total, (key, value)| {
            total.saturating_add(key.len()).saturating_add(value.len())
        })
        .saturating_add(user_bytes)
        .saturating_add(geometry_bytes)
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

struct ActiveFile {
    writer: AsyncArrowWriter<BufWriter>,
    summary: GeometrySummary,
}

/// Asynchronous raw-OSM + geometry Parquet sink with synchronous row input.
pub struct InlineGeometryWriter {
    options: InlineGeometryOptions,
    target: InlineGeometryOutputTarget,
    next_file_number: u64,
    osm: Box<OSMArrowBuilder>,
    geometries: BinaryBuilder,
    bboxes: Option<BboxBuilder>,
    pending_summary: GeometrySummary,
    pending_bytes: usize,
    pending_rows: usize,
    active_file: Option<ActiveFile>,
    peak_parquet_memory_bytes: usize,
    peak_in_progress_parquet_bytes: usize,
    closed: bool,
}

impl InlineGeometryWriter {
    /// Create a local-filesystem or direct-S3 writer.
    pub fn new(options: InlineGeometryOptions) -> OsmPbfParquetResult<Self> {
        Self::new_at(options, 0)
    }

    /// Create a writer whose first object uses `next_file_number`.
    ///
    /// A bounded writer multiplexer can close and later reopen a logical lane
    /// without overwriting objects already streamed to its final store.
    pub fn new_at(
        options: InlineGeometryOptions,
        next_file_number: u64,
    ) -> OsmPbfParquetResult<Self> {
        options.validate()?;
        let target = InlineGeometryOutputTarget::from_output(&options.output)?;
        Ok(Self::from_target(options, target, next_file_number))
    }

    /// Create a writer over an existing object store.
    pub fn with_object_store(
        options: InlineGeometryOptions,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> OsmPbfParquetResult<Self> {
        Self::with_object_store_at(options, store, prefix, 0)
    }

    pub fn with_object_store_at(
        options: InlineGeometryOptions,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        next_file_number: u64,
    ) -> OsmPbfParquetResult<Self> {
        options.validate()?;
        Ok(Self::from_target(
            options,
            InlineGeometryOutputTarget { store, prefix },
            next_file_number,
        ))
    }

    /// Create a writer sharing a previously parsed output-store client.
    pub(crate) fn with_output_target_at(
        options: InlineGeometryOptions,
        target: InlineGeometryOutputTarget,
        next_file_number: u64,
    ) -> OsmPbfParquetResult<Self> {
        options.validate()?;
        Ok(Self::from_target(options, target, next_file_number))
    }

    fn from_target(
        options: InlineGeometryOptions,
        target: InlineGeometryOutputTarget,
        next_file_number: u64,
    ) -> Self {
        let bboxes = (options.partition != OSMType::Node).then(BboxBuilder::default);
        Self {
            options,
            target,
            next_file_number,
            osm: Box::new(OSMArrowBuilder::new()),
            geometries: BinaryBuilder::new(),
            bboxes,
            pending_summary: GeometrySummary::default(),
            pending_bytes: 0,
            pending_rows: 0,
            active_file: None,
            peak_parquet_memory_bytes: 0,
            peak_in_progress_parquet_bytes: 0,
            closed: false,
        }
    }

    pub fn next_file_number(&self) -> u64 {
        self.next_file_number
    }

    pub fn pending_rows(&self) -> usize {
        self.pending_rows
    }

    pub fn pending_approximate_bytes(&self) -> usize {
        self.pending_bytes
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
            .map_or(0, |active| active.writer.in_progress_size())
    }

    pub fn parquet_memory_bytes(&self) -> usize {
        self.active_file
            .as_ref()
            .map_or(0, |active| active.writer.memory_size())
    }

    /// High-water mark sampled immediately after a batch is encoded and before
    /// an explicitly bounded row-group flush releases its encoder buffers.
    pub fn peak_parquet_memory_bytes(&self) -> usize {
        self.peak_parquet_memory_bytes
    }

    /// High-water estimate of one encoded row group's size before it is
    /// flushed to the async object-store sink.
    pub fn peak_in_progress_parquet_bytes(&self) -> usize {
        self.peak_in_progress_parquet_bytes
    }

    /// Add an ordinary (non-dense) node and its already-built geometry.
    pub fn add_node(
        &mut self,
        node: &Node<'_>,
        geometry: Option<&[u8]>,
    ) -> OsmPbfParquetResult<()> {
        let info = node.info();
        let user = info.user().unwrap_or(Ok("")).unwrap_or("");
        self.add_row(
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
        )
    }

    /// Add a dense node and its already-built geometry.
    pub fn add_dense_node(
        &mut self,
        node: &DenseNode<'_>,
        geometry: Option<&[u8]>,
    ) -> OsmPbfParquetResult<()> {
        let info = node.info();
        let user = info.map(|info| info.user().unwrap_or(""));
        self.add_row(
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
        )
    }

    /// Add a way and its already-built geometry.
    pub fn add_way(&mut self, way: &Way<'_>, geometry: Option<&[u8]>) -> OsmPbfParquetResult<()> {
        let info = way.info();
        let user = info.user().unwrap_or(Ok("")).unwrap_or("");
        self.add_row(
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
        if self.closed {
            return Err(OsmPbfParquetError::WriterClosed);
        }
        if osm_type != self.options.partition {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "cannot add {osm_type} row {id} to {} inline partition",
                self.options.partition
            )));
        }
        let parsed = geometry.map(parse_wkb).transpose()?;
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
        Ok(())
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
        let buffer = BufWriter::with_capacity(
            Arc::clone(&self.target.store),
            path,
            self.options.object_store_buffer_bytes,
        )
        .with_max_concurrency(self.options.object_store_max_concurrency);
        let writer = AsyncArrowWriter::try_new(
            buffer,
            inline_geometry_schema(&self.options.partition),
            Some(writer_properties(&self.options)?),
        )?;
        self.active_file = Some(ActiveFile {
            writer,
            summary: GeometrySummary::default(),
        });
        Ok(())
    }

    async fn flush_batch(&mut self) -> OsmPbfParquetResult<()> {
        if self.pending_rows == 0 {
            return Ok(());
        }
        if self.active_file.is_none() {
            self.open_active_file()?;
        }

        let raw = self.osm.finish()?;
        debug_assert_eq!(raw.num_rows(), self.pending_rows);
        let mut columns = raw.columns().to_vec();
        columns.push(Arc::new(self.geometries.finish()) as ArrayRef);
        if let Some(bboxes) = self.bboxes.as_mut() {
            columns.push(Arc::new(bboxes.finish()?) as ArrayRef);
        }
        let batch = RecordBatch::try_new(inline_geometry_schema(&self.options.partition), columns)?;

        let active = self
            .active_file
            .as_mut()
            .ok_or(OsmPbfParquetError::WriterClosed)?;
        active.writer.write(&batch).await?;
        self.peak_parquet_memory_bytes = self
            .peak_parquet_memory_bytes
            .max(active.writer.memory_size());
        self.peak_in_progress_parquet_bytes = self
            .peak_in_progress_parquet_bytes
            .max(active.writer.in_progress_size());
        if self.options.flush_row_group_after_batch {
            active.writer.flush().await?;
        }
        active
            .summary
            .merge(std::mem::take(&mut self.pending_summary));
        self.pending_bytes = 0;
        self.pending_rows = 0;

        let file_bytes = active.writer.bytes_written() + active.writer.in_progress_size();
        if file_bytes >= self.options.target_file_bytes {
            self.close_active_file().await?;
        }
        Ok(())
    }

    async fn close_active_file(&mut self) -> OsmPbfParquetResult<()> {
        let Some(mut active) = self.active_file.take() else {
            return Ok(());
        };
        active.writer.append_key_value_metadata(KeyValue::new(
            "geo".to_string(),
            active.summary.geoparquet_metadata(&self.options.partition),
        ));
        active.writer.close().await?;
        Ok(())
    }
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
        builder = builder.set_column_dictionary_enabled(ColumnPath::from(column), false);
    }
    if options.partition != OSMType::Node {
        for column in ["bbox.xmin", "bbox.ymin", "bbox.xmax", "bbox.ymax"] {
            builder = builder.set_column_dictionary_enabled(ColumnPath::from(column), false);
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GeometryType {
    Point,
    LineString,
    Polygon,
    MultiPoint,
    MultiLineString,
    MultiPolygon,
    GeometryCollection,
}

impl GeometryType {
    fn from_code(code: u32) -> OsmPbfParquetResult<Self> {
        match code {
            1 => Ok(Self::Point),
            2 => Ok(Self::LineString),
            3 => Ok(Self::Polygon),
            4 => Ok(Self::MultiPoint),
            5 => Ok(Self::MultiLineString),
            6 => Ok(Self::MultiPolygon),
            7 => Ok(Self::GeometryCollection),
            _ => Err(invalid_wkb(format!(
                "unsupported geometry type {code}; expected two-dimensional OGC WKB"
            ))),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Point => "Point",
            Self::LineString => "LineString",
            Self::Polygon => "Polygon",
            Self::MultiPoint => "MultiPoint",
            Self::MultiLineString => "MultiLineString",
            Self::MultiPolygon => "MultiPolygon",
            Self::GeometryCollection => "GeometryCollection",
        }
    }

    fn bit(self) -> u8 {
        1 << (self as u8)
    }
}

const GEOMETRY_TYPES: [GeometryType; 7] = [
    GeometryType::Point,
    GeometryType::LineString,
    GeometryType::Polygon,
    GeometryType::MultiPoint,
    GeometryType::MultiLineString,
    GeometryType::MultiPolygon,
    GeometryType::GeometryCollection,
];

#[derive(Clone, Copy, Debug, PartialEq)]
struct Bounds {
    min_x: f64,
    min_y: f64,
    max_x: f64,
    max_y: f64,
}

impl Bounds {
    fn point(x: f64, y: f64) -> Self {
        Self {
            min_x: x,
            min_y: y,
            max_x: x,
            max_y: y,
        }
    }

    fn add(&mut self, x: f64, y: f64) {
        self.min_x = self.min_x.min(x);
        self.min_y = self.min_y.min(y);
        self.max_x = self.max_x.max(x);
        self.max_y = self.max_y.max(y);
    }

    fn merge(&mut self, other: Self) {
        self.add(other.min_x, other.min_y);
        self.add(other.max_x, other.max_y);
    }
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

#[derive(Clone, Copy, Debug)]
struct ParsedGeometry {
    geometry_type: GeometryType,
    bounds: Option<Bounds>,
}

#[derive(Default)]
struct GeometrySummary {
    type_bits: u8,
    bounds: Option<Bounds>,
}

impl GeometrySummary {
    fn add(&mut self, parsed: ParsedGeometry) {
        self.type_bits |= parsed.geometry_type.bit();
        if let Some(bounds) = parsed.bounds {
            match &mut self.bounds {
                Some(current) => current.merge(bounds),
                None => self.bounds = Some(bounds),
            }
        }
    }

    fn merge(&mut self, other: Self) {
        self.type_bits |= other.type_bits;
        if let Some(bounds) = other.bounds {
            match &mut self.bounds {
                Some(current) => current.merge(bounds),
                None => self.bounds = Some(bounds),
            }
        }
    }

    fn geoparquet_metadata(&self, partition: &OSMType) -> String {
        let geometry_types = GEOMETRY_TYPES
            .iter()
            .copied()
            .filter(|geometry_type| self.type_bits & geometry_type.bit() != 0)
            .map(|geometry_type| format!("\"{}\"", geometry_type.name()))
            .collect::<Vec<_>>()
            .join(",");
        let mut metadata = format!(
            "{{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{{\"geometry\":{{\"encoding\":\"WKB\",\"geometry_types\":[{geometry_types}]"
        );
        if let Some(bounds) = self.bounds {
            metadata.push_str(&format!(
                ",\"bbox\":[{},{},{},{}]",
                bounds.min_x, bounds.min_y, bounds.max_x, bounds.max_y
            ));
        }
        if *partition == OSMType::Node {
            metadata.push_str("}}}");
        } else {
            metadata.push_str(
                ",\"covering\":{\"bbox\":{\"xmin\":[\"bbox\",\"xmin\"],\"ymin\":[\"bbox\",\"ymin\"],\"xmax\":[\"bbox\",\"xmax\"],\"ymax\":[\"bbox\",\"ymax\"]}}}}}",
            );
        }
        metadata
    }
}

#[derive(Clone, Copy)]
enum Endian {
    Little,
    Big,
}

struct WkbCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> WkbCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.offset)
    }

    fn read_exact<const N: usize>(&mut self) -> OsmPbfParquetResult<[u8; N]> {
        let end = self
            .offset
            .checked_add(N)
            .ok_or_else(|| invalid_wkb("byte offset overflow"))?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| invalid_wkb("truncated geometry"))?;
        self.offset = end;
        Ok(bytes.try_into().expect("slice length was checked"))
    }

    fn read_endian(&mut self) -> OsmPbfParquetResult<Endian> {
        match self.read_exact::<1>()?[0] {
            0 => Ok(Endian::Big),
            1 => Ok(Endian::Little),
            byte => Err(invalid_wkb(format!("invalid byte-order marker {byte}"))),
        }
    }

    fn read_u32(&mut self, endian: Endian) -> OsmPbfParquetResult<u32> {
        let bytes = self.read_exact::<4>()?;
        Ok(match endian {
            Endian::Little => u32::from_le_bytes(bytes),
            Endian::Big => u32::from_be_bytes(bytes),
        })
    }

    fn read_f64(&mut self, endian: Endian) -> OsmPbfParquetResult<f64> {
        let bytes = self.read_exact::<8>()?;
        Ok(match endian {
            Endian::Little => f64::from_le_bytes(bytes),
            Endian::Big => f64::from_be_bytes(bytes),
        })
    }

    fn read_coordinate(
        &mut self,
        endian: Endian,
        bounds: &mut Option<Bounds>,
    ) -> OsmPbfParquetResult<()> {
        let x = self.read_f64(endian)?;
        let y = self.read_f64(endian)?;
        if x.is_nan() && y.is_nan() {
            return Ok(());
        }
        if !x.is_finite() || !y.is_finite() {
            return Err(invalid_wkb("coordinate is not finite"));
        }
        match bounds {
            Some(current) => current.add(x, y),
            None => *bounds = Some(Bounds::point(x, y)),
        }
        Ok(())
    }

    fn read_coordinates(
        &mut self,
        endian: Endian,
        count: u32,
        bounds: &mut Option<Bounds>,
    ) -> OsmPbfParquetResult<()> {
        let byte_count = usize::try_from(count)
            .expect("u32 fits usize")
            .checked_mul(16)
            .ok_or_else(|| invalid_wkb("coordinate byte count overflow"))?;
        if self.remaining() < byte_count {
            return Err(invalid_wkb("truncated coordinate sequence"));
        }
        for _ in 0..count {
            self.read_coordinate(endian, bounds)?;
        }
        Ok(())
    }

    fn read_geometry(&mut self, depth: usize) -> OsmPbfParquetResult<ParsedGeometry> {
        if depth > 64 {
            return Err(invalid_wkb("geometry nesting exceeds 64 levels"));
        }
        let endian = self.read_endian()?;
        let geometry_type = GeometryType::from_code(self.read_u32(endian)?)?;
        let mut bounds = None;
        match geometry_type {
            GeometryType::Point => self.read_coordinate(endian, &mut bounds)?,
            GeometryType::LineString => {
                let count = self.read_u32(endian)?;
                self.read_coordinates(endian, count, &mut bounds)?;
            }
            GeometryType::Polygon => {
                let ring_count = self.read_u32(endian)?;
                if usize::try_from(ring_count).expect("u32 fits usize") > self.remaining() / 4 {
                    return Err(invalid_wkb("truncated polygon rings"));
                }
                for _ in 0..ring_count {
                    let count = self.read_u32(endian)?;
                    self.read_coordinates(endian, count, &mut bounds)?;
                }
            }
            GeometryType::MultiPoint
            | GeometryType::MultiLineString
            | GeometryType::MultiPolygon
            | GeometryType::GeometryCollection => {
                let count = self.read_u32(endian)?;
                if usize::try_from(count).expect("u32 fits usize") > self.remaining() / 5 {
                    return Err(invalid_wkb("truncated collection members"));
                }
                let required_member_type = match geometry_type {
                    GeometryType::MultiPoint => Some(GeometryType::Point),
                    GeometryType::MultiLineString => Some(GeometryType::LineString),
                    GeometryType::MultiPolygon => Some(GeometryType::Polygon),
                    GeometryType::GeometryCollection => None,
                    _ => unreachable!(),
                };
                for _ in 0..count {
                    let member = self.read_geometry(depth + 1)?;
                    if required_member_type.is_some()
                        && required_member_type != Some(member.geometry_type)
                    {
                        return Err(invalid_wkb(format!(
                            "{} contains a {} member",
                            geometry_type.name(),
                            member.geometry_type.name()
                        )));
                    }
                    if let Some(member_bounds) = member.bounds {
                        match &mut bounds {
                            Some(current) => current.merge(member_bounds),
                            None => bounds = Some(member_bounds),
                        }
                    }
                }
            }
        }
        Ok(ParsedGeometry {
            geometry_type,
            bounds,
        })
    }
}

fn parse_wkb(bytes: &[u8]) -> OsmPbfParquetResult<ParsedGeometry> {
    let mut cursor = WkbCursor::new(bytes);
    let parsed = cursor.read_geometry(0)?;
    if cursor.remaining() != 0 {
        return Err(invalid_wkb(format!(
            "{} trailing bytes after geometry",
            cursor.remaining()
        )));
    }
    Ok(parsed)
}

fn invalid_wkb(message: impl Into<String>) -> OsmPbfParquetError {
    OsmPbfParquetError::InvalidArgument(format!("invalid geometry WKB: {}", message.into()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, BinaryArray, Float64Array, Int64Array, RecordBatchReader};
    use bytes::Bytes;
    use futures_util::StreamExt;
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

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
    fn owned_row_exposes_once_parsed_degree_and_e7_bounds() {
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
        assert_eq!(
            row.bounds_e7(),
            Some(InlineBoundsE7 {
                xmin: -691_234_567,
                ymin: 437_654_321,
                xmax: -680_000_000,
                ymax: 450_000_000,
            })
        );
        assert!(row.estimated_bytes() > 100);
    }

    #[test]
    fn borrowed_node_density_estimator_matches_owned_row_metric() {
        // The integration fixture exercises real ordinary and dense node
        // constructors. Keep the arithmetic contract visible here too.
        let tags = [("name", "abc"), ("highway", "crossing")];
        let expected = 192
            + tags
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>()
            + "mapper".len()
            + 21;
        assert_eq!(
            estimate_borrowed_node_bytes(tags, "mapper".len(), 21),
            expected
        );
    }

    #[test]
    fn writes_raw_columns_geometry_bbox_and_covering_metadata() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = InlineGeometryWriter::with_object_store(
                options(OSMType::Way),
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
            assert!(writer.peak_parquet_memory_bytes() > 0);
            assert!(writer.peak_in_progress_parquet_bytes() > 0);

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

        let options = options(OSMType::Node).with_file_stem("../escape");
        let store = Arc::new(InMemory::new());
        assert!(
            InlineGeometryWriter::with_object_store(options, store, Path::from("wide")).is_err()
        );
    }

    #[test]
    fn empty_writer_creates_no_object_and_finish_is_terminal() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = InlineGeometryWriter::with_object_store(
                options(OSMType::Node),
                store.clone(),
                Path::from("wide"),
            )
            .unwrap();
            writer.finish().await.unwrap();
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
