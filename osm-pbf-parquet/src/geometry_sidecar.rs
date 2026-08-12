//! Streaming GeoParquet writer for `(id, geometry)` sidecars.
//!
//! The writer deliberately knows nothing about OSM decoding or geometry
//! construction. Callers provide nullable, two-dimensional OGC WKB and this
//! module batches it into type-partitioned Parquet files. Each file's
//! GeoParquet metadata is computed from the WKB actually written to that file,
//! which keeps metadata correct when files rotate between heterogeneous ways.

use std::path::absolute;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, Int64Builder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::buffered::BufWriter;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use parquet::arrow::async_writer::AsyncArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use url::Url;

use crate::error::{OsmPbfParquetError, OsmPbfParquetResult};

const DEFAULT_RECORD_BATCH_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_FILE_BYTES: usize = 500 * 1024 * 1024;

/// Hive partition written by a [`GeometrySidecarWriter`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GeometryPartition {
    Node,
    Way,
    /// Raw LineStrings for ways needed only as relation-assembly inputs.
    RelationWay,
    Relation,
}

impl GeometryPartition {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Way => "way",
            Self::RelationWay => "relation_way",
            Self::Relation => "relation",
        }
    }
}

/// Output and batching controls for a geometry sidecar partition.
#[derive(Clone, Debug)]
pub struct GeometrySidecarOptions {
    pub output: String,
    pub partition: GeometryPartition,
    pub compression: u8,
    pub target_record_batch_bytes: usize,
    pub target_file_bytes: usize,
    pub max_row_group_rows: Option<usize>,
}

impl GeometrySidecarOptions {
    pub fn new(output: impl Into<String>, partition: GeometryPartition, compression: u8) -> Self {
        Self {
            output: output.into(),
            partition,
            compression,
            target_record_batch_bytes: DEFAULT_RECORD_BATCH_BYTES,
            target_file_bytes: DEFAULT_FILE_BYTES,
            max_row_group_rows: None,
        }
    }

    fn validate(&self) -> OsmPbfParquetResult<()> {
        if self.compression > 22 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "geometry sidecar compression must be between 0 and 22".to_string(),
            ));
        }
        if self.target_record_batch_bytes == 0 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "geometry sidecar record batch target must be greater than 0".to_string(),
            ));
        }
        if self.target_file_bytes == 0 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "geometry sidecar file target must be greater than 0".to_string(),
            ));
        }
        if self.max_row_group_rows == Some(0) {
            return Err(OsmPbfParquetError::InvalidArgument(
                "geometry sidecar max row group rows must be greater than 0".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
struct OutputTarget {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
}

impl OutputTarget {
    fn from_output(output: &str) -> OsmPbfParquetResult<Self> {
        if output.contains("://") {
            let url = Url::parse(output).map_err(|error| {
                OsmPbfParquetError::InvalidArgument(format!(
                    "invalid geometry sidecar output URL {output:?}: {error}"
                ))
            })?;
            if url.scheme() != "s3" {
                return Err(OsmPbfParquetError::InvalidArgument(format!(
                    "unsupported geometry sidecar output scheme {:?}; only s3:// and local paths are supported",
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

/// Asynchronous Parquet sink with synchronous row ingestion.
///
/// [`Self::add`] only updates Arrow builders. Call [`Self::cycle`] at natural
/// input boundaries (for example after each decoded PBF block) to write a
/// batch when it reaches its configured target. [`Self::finish`] flushes the
/// final batch and closes the current object. An empty writer creates no file.
pub struct GeometrySidecarWriter {
    options: GeometrySidecarOptions,
    target: OutputTarget,
    next_file_number: u64,
    ids: Int64Builder,
    geometries: BinaryBuilder,
    pending_summary: GeometrySummary,
    pending_bytes: usize,
    pending_rows: usize,
    active_file: Option<ActiveFile>,
    closed: bool,
}

impl GeometrySidecarWriter {
    /// Create a local-filesystem or direct-S3 writer from `options.output`.
    pub fn new(options: GeometrySidecarOptions) -> OsmPbfParquetResult<Self> {
        options.validate()?;
        let target = OutputTarget::from_output(&options.output)?;
        Ok(Self::from_target(options, target))
    }

    /// Create a writer over an existing object store.
    ///
    /// This is useful for embedding, tests, and object-store configurations
    /// that are not expressible through an `s3://` URL plus environment.
    pub fn with_object_store(
        options: GeometrySidecarOptions,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> OsmPbfParquetResult<Self> {
        options.validate()?;
        Ok(Self::from_target(options, OutputTarget { store, prefix }))
    }

    fn from_target(options: GeometrySidecarOptions, target: OutputTarget) -> Self {
        Self {
            options,
            target,
            next_file_number: 0,
            ids: Int64Builder::new(),
            geometries: BinaryBuilder::new(),
            pending_summary: GeometrySummary::default(),
            pending_bytes: 0,
            pending_rows: 0,
            active_file: None,
            closed: false,
        }
    }

    /// Add one sidecar row.
    ///
    /// Non-null values are checked as complete two-dimensional OGC WKB while
    /// their top-level type and bounds are collected for file metadata.
    pub fn add(&mut self, id: i64, geometry: Option<&[u8]>) -> OsmPbfParquetResult<()> {
        if self.closed {
            return Err(OsmPbfParquetError::WriterClosed);
        }

        let parsed = geometry.map(parse_wkb).transpose()?;
        self.ids.append_value(id);
        match geometry {
            Some(wkb) => self.geometries.append_value(wkb),
            None => self.geometries.append_null(),
        }
        if let Some(parsed) = parsed {
            self.pending_summary.add(parsed);
        }

        // Includes Arrow offsets/validity and enough fixed overhead that the
        // target is conservative without walking builder buffers.
        self.pending_bytes = self
            .pending_bytes
            .saturating_add(16 + geometry.map_or(0, <[u8]>::len));
        self.pending_rows += 1;
        Ok(())
    }

    /// Flush the pending batch when it has reached its byte target.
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

    /// Finish the partition. Calling this twice is an error.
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
            partition, self.next_file_number, compression_stem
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
        let buffer = BufWriter::new(Arc::clone(&self.target.store), path);
        let writer = AsyncArrowWriter::try_new(
            buffer,
            geometry_sidecar_schema(),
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

        let batch = RecordBatch::try_new(
            geometry_sidecar_schema(),
            vec![
                Arc::new(self.ids.finish()) as ArrayRef,
                Arc::new(self.geometries.finish()) as ArrayRef,
            ],
        )?;
        let active = self
            .active_file
            .as_mut()
            .ok_or(OsmPbfParquetError::WriterClosed)?;
        active.writer.write(&batch).await?;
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
            active.summary.geoparquet_metadata(),
        ));
        active.writer.close().await?;
        Ok(())
    }
}

fn geometry_sidecar_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("geometry", DataType::Binary, true),
    ]))
}

fn writer_properties(options: &GeometrySidecarOptions) -> OsmPbfParquetResult<WriterProperties> {
    let id = ColumnPath::from("id");
    let geometry = ColumnPath::from("geometry");
    let mut builder = WriterProperties::builder()
        .set_write_batch_size(8192)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_column_dictionary_enabled(id.clone(), false)
        .set_column_encoding(id, Encoding::DELTA_BINARY_PACKED)
        .set_column_dictionary_enabled(geometry.clone(), false)
        // WKB min/max is neither spatially useful nor cheap in file footers.
        .set_column_statistics_enabled(geometry, EnabledStatistics::None);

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

#[derive(Clone, Copy, Debug)]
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

    fn geoparquet_metadata(&self) -> String {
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
        // An omitted `crs` is normatively OGC:CRS84 in GeoParquet. This is
        // smaller and less ambiguous than embedding a hand-maintained PROJJSON.
        metadata.push_str("}}}");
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
            // WKB represents an empty Point with two NaNs.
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

    use arrow_array::{Array, BinaryArray, Int64Array, RecordBatchReader};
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

    fn polygon(points: &[(f64, f64)]) -> Vec<u8> {
        let mut wkb = vec![1];
        wkb.extend_from_slice(&3u32.to_le_bytes());
        wkb.extend_from_slice(&1u32.to_le_bytes());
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

    fn options(partition: GeometryPartition) -> GeometrySidecarOptions {
        let mut options = GeometrySidecarOptions::new("ignored", partition, 3);
        options.target_record_batch_bytes = 1;
        options.target_file_bytes = usize::MAX;
        options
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
    fn writes_exact_schema_rows_and_geoparquet_metadata() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = GeometrySidecarWriter::with_object_store(
                options(GeometryPartition::Way),
                store.clone(),
                Path::from("sidecar"),
            )
            .unwrap();
            let line = linestring(&[(-69.0, 44.0), (-68.0, 45.0)]);
            let area = polygon(&[
                (-70.0, 43.0),
                (-67.0, 43.0),
                (-67.0, 47.0),
                (-70.0, 43.0),
            ]);
            writer.add(10, Some(&line)).unwrap();
            writer.add(11, None).unwrap();
            writer.add(12, Some(&area)).unwrap();
            writer.finish().await.unwrap();

            let bytes = object_bytes(&store, "sidecar/type=way/way_0000.zstd.parquet").await;
            assert_eq!(
                geo_metadata(bytes.clone()),
                "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"LineString\",\"Polygon\"],\"bbox\":[-70,43,-67,47]}}}"
            );

            let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            let schema = reader.schema();
            assert_eq!(schema.fields().len(), 2);
            assert_eq!(schema.field(0), &Field::new("id", DataType::Int64, false));
            assert_eq!(
                schema.field(1),
                &Field::new("geometry", DataType::Binary, true)
            );
            let batch = reader.next().unwrap().unwrap();
            assert_eq!(batch.num_rows(), 3);
            assert_eq!(
                batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap(),
                &Int64Array::from(vec![10, 11, 12])
            );
            let geometries = batch
                .column(1)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            assert!(!geometries.is_null(0));
            assert!(geometries.is_null(1));
            assert!(!geometries.is_null(2));
        });
    }

    #[test]
    fn rotation_tracks_types_and_bbox_per_file() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut options = options(GeometryPartition::Node);
            options.target_file_bytes = 1;
            let mut writer = GeometrySidecarWriter::with_object_store(
                options,
                store.clone(),
                Path::from("geometry"),
            )
            .unwrap();

            let first = point(-70.0, 43.0);
            writer.add(1, Some(&first)).unwrap();
            writer.cycle().await.unwrap();
            let second = point(-66.0, 47.0);
            writer.add(2, Some(&second)).unwrap();
            writer.finish().await.unwrap();

            let first = object_bytes(&store, "geometry/type=node/node_0000.zstd.parquet").await;
            let second = object_bytes(&store, "geometry/type=node/node_0001.zstd.parquet").await;
            assert!(
                geo_metadata(first)
                    .contains("\"geometry_types\":[\"Point\"],\"bbox\":[-70,43,-70,43]")
            );
            assert!(
                geo_metadata(second)
                    .contains("\"geometry_types\":[\"Point\"],\"bbox\":[-66,47,-66,47]")
            );
        });
    }

    #[test]
    fn null_only_file_has_no_bbox_and_empty_geometry_types() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = GeometrySidecarWriter::with_object_store(
                options(GeometryPartition::Way),
                store.clone(),
                Path::from("geometry"),
            )
            .unwrap();
            writer.add(99, None).unwrap();
            writer.finish().await.unwrap();
            let bytes = object_bytes(&store, "geometry/type=way/way_0000.zstd.parquet").await;
            let metadata = geo_metadata(bytes);
            assert!(metadata.contains("\"geometry_types\":[]"));
            assert!(!metadata.contains("\"bbox\""));
        });
    }

    #[test]
    fn rejects_malformed_or_non_2d_wkb_without_adding_a_row() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = GeometrySidecarWriter::with_object_store(
                options(GeometryPartition::Node),
                store.clone(),
                Path::from("geometry"),
            )
            .unwrap();
            assert!(writer.add(1, Some(&[1, 1, 0])).is_err());
            let mut point_z = vec![1];
            point_z.extend_from_slice(&1001u32.to_le_bytes());
            assert!(writer.add(2, Some(&point_z)).is_err());
            writer.add(3, None).unwrap();
            writer.finish().await.unwrap();
            let bytes = object_bytes(&store, "geometry/type=node/node_0000.zstd.parquet").await;
            let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(reader.next().unwrap().unwrap().num_rows(), 1);
        });
    }

    #[test]
    fn empty_writer_creates_no_object_and_finish_is_terminal() {
        runtime().block_on(async {
            let store = Arc::new(InMemory::new());
            let mut writer = GeometrySidecarWriter::with_object_store(
                options(GeometryPartition::Node),
                store.clone(),
                Path::from("geometry"),
            )
            .unwrap();
            writer.finish().await.unwrap();
            assert!(matches!(
                writer.add(1, None),
                Err(OsmPbfParquetError::WriterClosed)
            ));
            assert!(
                store
                    .list(Some(&Path::from("geometry")))
                    .next()
                    .await
                    .is_none()
            );
        });
    }
}
