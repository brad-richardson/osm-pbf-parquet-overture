use std::fmt;
use std::sync::{Arc, LazyLock};

use arrow_array::builder::ArrayBuilder;
use arrow_array::builder::{
    BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, MapBuilder, MapFieldNames,
    StringBuilder, TimestampMillisecondBuilder,
};
use arrow_array::{Array, ArrayRef, Float64Array, ListArray, RecordBatch, StructArray};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::ArrowError;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum OSMType {
    Node,
    Way,
    Relation,
}

impl OSMType {
    pub fn as_str(&self) -> &'static str {
        match self {
            OSMType::Node => "node",
            OSMType::Way => "way",
            OSMType::Relation => "relation",
        }
    }
}

impl fmt::Display for OSMType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

static OSM_SCHEMA: LazyLock<Arc<Schema>> = LazyLock::new(|| Arc::new(osm_arrow_schema()));

pub fn osm_arrow_schema() -> Schema {
    // Derived from this schema:
    // `id` BIGINT,
    // `tags` MAP<STRING, STRING>,
    // `lat` DOUBLE,
    // `lon` DOUBLE,
    // `nds` ARRAY<STRUCT<ref: BIGINT>>,
    // `members` ARRAY<STRUCT<type: STRING, ref: BIGINT, role: STRING>>,
    // `changeset` BIGINT,
    // `timestamp` TIMESTAMP,
    // `uid` BIGINT,
    // `user` STRING,
    // `version` BIGINT,
    // `visible` BOOLEAN

    // TODO - add type field when not writing with partitions
    // `type` STRING
    // Field::new("type", DataType::Utf8, false)

    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "tags",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("keys", DataType::Utf8, false),
                        Field::new("values", DataType::Utf8, true),
                    ])),
                    false,
                )),
                false,
            ),
            true,
        ),
        Field::new("lat", DataType::Float64, true),
        Field::new("lon", DataType::Float64, true),
        Field::new(
            "nds",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(Fields::from(vec![Field::new("ref", DataType::Int64, true)])),
                true,
            ))),
            true,
        ),
        Field::new(
            "members",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(Fields::from(vec![
                    Field::new("type", DataType::Utf8, true),
                    Field::new("ref", DataType::Int64, true),
                    Field::new("role", DataType::Utf8, true),
                ])),
                true,
            ))),
            true,
        ),
        Field::new("changeset", DataType::Int64, true),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new("uid", DataType::Int32, true),
        Field::new("user", DataType::Utf8, true),
        Field::new("version", DataType::Int32, true),
        Field::new("visible", DataType::Boolean, true),
    ])
}

pub fn cached_osm_schema() -> Arc<Schema> {
    OSM_SCHEMA.clone()
}

pub struct OSMArrowBuilder {
    buffer_lat_lon: bool,
    buffer_nodes: bool,
    buffer_members: bool,
    id_builder: Int64Builder,
    tags_builder: MapBuilder<StringBuilder, StringBuilder>,
    lat_builder: Float64Builder,
    lon_builder: Float64Builder,
    // `nds` and `members` list columns are built from typed child builders
    // plus manually-tracked offsets. This avoids the per-element dynamic
    // downcast that `ListBuilder<StructBuilder>::field_builder` performs.
    nodes_ref_builder: Int64Builder,
    nodes_offsets: Vec<i32>,
    members_type_builder: StringBuilder,
    members_ref_builder: Int64Builder,
    members_role_builder: StringBuilder,
    members_offsets: Vec<i32>,
    changeset_builder: Int64Builder,
    timestamp_builder: TimestampMillisecondBuilder,
    uid_builder: Int32Builder,
    user_builder: StringBuilder,
    version_builder: Int32Builder,
    visible_builder: BooleanBuilder,
}

impl Default for OSMArrowBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl OSMArrowBuilder {
    /// Construct the fully generic raw-OSM builder.
    ///
    /// Every column is populated from every [`Self::append_row`] call. Use
    /// [`Self::for_partition`] when every row belongs to one Hive partition.
    pub fn new() -> Self {
        Self::with_buffered_columns(true, true, true)
    }

    /// Construct a builder specialized for one raw-OSM partition.
    ///
    /// OSM's row shape makes several fields structurally constant:
    ///
    /// * nodes have empty `nds` and `members` lists;
    /// * ways have null `lat`/`lon` and empty `members` lists;
    /// * relations have null `lat`/`lon` and empty `nds` lists.
    ///
    /// Those columns are synthesized at [`Self::finish`] with the exact same
    /// nullable field types, all-valid list containers, and empty child values
    /// as the generic builder. Callers must still pass rows of the configured
    /// partition; impossible field iterators are deliberately not consumed.
    pub fn for_partition(partition: OSMType) -> Self {
        match partition {
            OSMType::Node => Self::with_buffered_columns(true, false, false),
            OSMType::Way => Self::with_buffered_columns(false, true, false),
            OSMType::Relation => Self::with_buffered_columns(false, false, true),
        }
    }

    fn with_buffered_columns(
        buffer_lat_lon: bool,
        buffer_nodes: bool,
        buffer_members: bool,
    ) -> Self {
        OSMArrowBuilder {
            buffer_lat_lon,
            buffer_nodes,
            buffer_members,
            id_builder: Int64Builder::new(),
            // Field names pinned explicitly: MapBuilder's defaults changed
            // from keys/values to key/value in arrow 59.2
            tags_builder: MapBuilder::new(
                Some(MapFieldNames {
                    entry: "entries".to_string(),
                    key: "keys".to_string(),
                    value: "values".to_string(),
                }),
                StringBuilder::new(),
                StringBuilder::new(),
            ),
            lat_builder: Float64Builder::new(),
            lon_builder: Float64Builder::new(),
            nodes_ref_builder: Int64Builder::new(),
            nodes_offsets: vec![0],
            members_type_builder: StringBuilder::new(),
            members_ref_builder: Int64Builder::new(),
            members_role_builder: StringBuilder::new(),
            members_offsets: vec![0],
            changeset_builder: Int64Builder::new(),
            timestamp_builder: TimestampMillisecondBuilder::new(),
            uid_builder: Int32Builder::new(),
            user_builder: StringBuilder::new(),
            version_builder: Int32Builder::new(),
            visible_builder: BooleanBuilder::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn append_row<'a, T, N, M>(
        &mut self,
        id: i64,
        _type_: OSMType,
        tags_iter: T,
        lat: Option<f64>,
        lon: Option<f64>,
        nodes_iter: N,
        members_iter: M,
        changeset: Option<i64>,
        timestamp_ms: Option<i64>,
        uid: Option<i32>,
        user: Option<&str>,
        version: Option<i32>,
        visible: Option<bool>,
    ) -> usize
    where
        T: IntoIterator<Item = (&'a str, &'a str)>,
        N: IntoIterator<Item = i64>,
        M: IntoIterator<Item = (OSMType, i64, Option<&'a str>)>,
    {
        // Track approximate size of inserted data, starting with known constant sizes
        let mut est_size_bytes = 64usize;

        self.id_builder.append_value(id);

        for (key, value) in tags_iter {
            est_size_bytes += key.len() + value.len();
            self.tags_builder.keys().append_value(key);
            self.tags_builder.values().append_value(value);
        }
        let _ = self.tags_builder.append(true);

        if self.buffer_lat_lon {
            self.lat_builder.append_option(lat);
            self.lon_builder.append_option(lon);
        }

        if self.buffer_nodes {
            for node_id in nodes_iter {
                est_size_bytes += 8usize;
                self.nodes_ref_builder.append_value(node_id);
            }
            self.nodes_offsets.push(self.nodes_ref_builder.len() as i32);
        }

        if self.buffer_members {
            for (osm_type, ref_, role) in members_iter {
                // Rough size to avoid unwrapping, role should be fairly short.
                est_size_bytes += 10usize;
                self.members_type_builder.append_value(osm_type.as_str());
                self.members_ref_builder.append_value(ref_);
                self.members_role_builder.append_option(role);
            }
            self.members_offsets
                .push(self.members_ref_builder.len() as i32);
        }

        self.changeset_builder.append_option(changeset);
        self.timestamp_builder.append_option(timestamp_ms);
        self.uid_builder.append_option(uid);
        self.user_builder.append_option(user);
        self.version_builder.append_option(version);
        self.visible_builder.append_option(visible);

        est_size_bytes
    }

    pub fn finish(&mut self) -> Result<RecordBatch, ArrowError> {
        // `id` is present for every row and is finished only after the
        // synthesized columns have used its length.
        let row_count = self.id_builder.len();
        let nodes_struct = StructArray::try_new(
            Fields::from(vec![Field::new("ref", DataType::Int64, true)]),
            vec![Arc::new(self.nodes_ref_builder.finish()) as ArrayRef],
            None,
        )?;
        let nodes_offsets = if self.buffer_nodes {
            std::mem::replace(&mut self.nodes_offsets, vec![0])
        } else {
            debug_assert_eq!(self.nodes_offsets, [0]);
            vec![0; row_count + 1]
        };
        let nodes_array = ListArray::try_new(
            Arc::new(Field::new("item", nodes_struct.data_type().clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(nodes_offsets)),
            Arc::new(nodes_struct),
            None,
        )?;

        let members_struct = StructArray::try_new(
            Fields::from(vec![
                Field::new("type", DataType::Utf8, true),
                Field::new("ref", DataType::Int64, true),
                Field::new("role", DataType::Utf8, true),
            ]),
            vec![
                Arc::new(self.members_type_builder.finish()) as ArrayRef,
                Arc::new(self.members_ref_builder.finish()) as ArrayRef,
                Arc::new(self.members_role_builder.finish()) as ArrayRef,
            ],
            None,
        )?;
        let members_offsets = if self.buffer_members {
            std::mem::replace(&mut self.members_offsets, vec![0])
        } else {
            debug_assert_eq!(self.members_offsets, [0]);
            vec![0; row_count + 1]
        };
        let members_array = ListArray::try_new(
            Arc::new(Field::new("item", members_struct.data_type().clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(members_offsets)),
            Arc::new(members_struct),
            None,
        )?;

        let (lat, lon): (ArrayRef, ArrayRef) = if self.buffer_lat_lon {
            (
                Arc::new(self.lat_builder.finish()),
                Arc::new(self.lon_builder.finish()),
            )
        } else {
            debug_assert_eq!(self.lat_builder.len(), 0);
            debug_assert_eq!(self.lon_builder.len(), 0);
            (
                Arc::new(Float64Array::new_null(row_count)),
                Arc::new(Float64Array::new_null(row_count)),
            )
        };

        let array_refs: Vec<ArrayRef> = vec![
            Arc::new(self.id_builder.finish()),
            Arc::new(self.tags_builder.finish()),
            lat,
            lon,
            Arc::new(nodes_array),
            Arc::new(members_array),
            Arc::new(self.changeset_builder.finish()),
            Arc::new(self.timestamp_builder.finish()),
            Arc::new(self.uid_builder.finish()),
            Arc::new(self.user_builder.finish()),
            Arc::new(self.version_builder.finish()),
            Arc::new(self.visible_builder.finish()),
        ];

        RecordBatch::try_new(cached_osm_schema(), array_refs)
    }
}

#[cfg(test)]
mod tests {
    use parquet::arrow::ArrowWriter;

    use super::*;

    fn append_fixture(builder: &mut OSMArrowBuilder, partition: &OSMType) -> Vec<usize> {
        match partition {
            OSMType::Node => vec![
                builder.append_row(
                    1,
                    OSMType::Node,
                    [("name", "one"), ("natural", "peak")],
                    Some(43.125),
                    Some(-70.25),
                    std::iter::empty(),
                    std::iter::empty(),
                    Some(11),
                    Some(1_700_000_000_001),
                    Some(21),
                    Some("alice"),
                    Some(3),
                    Some(true),
                ),
                builder.append_row(
                    2,
                    OSMType::Node,
                    std::iter::empty(),
                    Some(-12.5),
                    Some(179.75),
                    std::iter::empty(),
                    std::iter::empty(),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
            ],
            OSMType::Way => vec![
                builder.append_row(
                    10,
                    OSMType::Way,
                    [("highway", "service")],
                    None,
                    None,
                    [1, 2, 3],
                    std::iter::empty(),
                    Some(12),
                    Some(1_700_000_000_002),
                    Some(22),
                    Some("bob"),
                    Some(4),
                    Some(false),
                ),
                builder.append_row(
                    11,
                    OSMType::Way,
                    std::iter::empty(),
                    None,
                    None,
                    std::iter::empty(),
                    std::iter::empty(),
                    None,
                    None,
                    None,
                    Some(""),
                    Some(1),
                    Some(true),
                ),
            ],
            OSMType::Relation => vec![
                builder.append_row(
                    20,
                    OSMType::Relation,
                    [("type", "multipolygon"), ("name", "coast")],
                    None,
                    None,
                    std::iter::empty(),
                    [
                        (OSMType::Way, 10, Some("outer")),
                        (OSMType::Way, 11, None),
                        (OSMType::Relation, 19, Some("subarea")),
                    ],
                    Some(13),
                    Some(1_700_000_000_003),
                    Some(23),
                    Some("carol"),
                    Some(5),
                    Some(true),
                ),
                builder.append_row(
                    21,
                    OSMType::Relation,
                    std::iter::empty(),
                    None,
                    None,
                    std::iter::empty(),
                    std::iter::empty(),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
            ],
        }
    }

    fn parquet_bytes(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        {
            let mut writer =
                ArrowWriter::try_new(&mut bytes, batch.schema(), None).expect("valid schema");
            writer.write(batch).expect("valid batch");
            writer.close().expect("valid parquet footer");
        }
        bytes
    }

    fn assert_partition_parity(partition: OSMType) {
        let mut generic = OSMArrowBuilder::new();
        let mut specialized = OSMArrowBuilder::for_partition(partition.clone());

        // Exercise builder reset too: synthesis must use only the number of
        // rows appended since the most recent finish.
        for _ in 0..2 {
            assert_eq!(
                append_fixture(&mut specialized, &partition),
                append_fixture(&mut generic, &partition),
                "estimated batch sizes changed for {partition}"
            );
            let generic_batch = generic.finish().unwrap();
            let specialized_batch = specialized.finish().unwrap();

            assert_eq!(specialized_batch.schema(), generic_batch.schema());
            assert_eq!(specialized_batch, generic_batch);
            for (specialized, generic) in specialized_batch
                .columns()
                .iter()
                .zip(generic_batch.columns())
            {
                assert_eq!(specialized.to_data(), generic.to_data());
            }
            assert_eq!(
                parquet_bytes(&specialized_batch),
                parquet_bytes(&generic_batch),
                "serialized bytes changed for {partition}"
            );
        }
    }

    #[test]
    fn partition_specialization_preserves_node_arrays_and_bytes() {
        assert_partition_parity(OSMType::Node);
    }

    #[test]
    fn partition_specialization_preserves_way_arrays_and_bytes() {
        assert_partition_parity(OSMType::Way);
    }

    #[test]
    fn partition_specialization_preserves_relation_arrays_and_bytes() {
        assert_partition_parity(OSMType::Relation);
    }
}
