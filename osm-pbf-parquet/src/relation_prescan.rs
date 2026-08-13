//! Relation-tail dependency selection for relation geometry generation.
//!
//! A caller supplies a predicate for the relation roots it wants to build. The
//! prescan keeps owned root metadata and ordered direct way members, while also
//! producing a sorted, deduplicated set of way IDs for the subsequent forward
//! node/way pass. Relation members are deliberately not followed: this models
//! the current Overture/Sedona depth-zero behavior.
//!
//! This module consumes already-decoded PBF blobs. Locating the first relation
//! blob is a separate concern: an object-store range must start at a trusted PBF
//! blob boundary and the original header must be decoded separately. See
//! [`RelationTailPlan`] for that contract.

use std::collections::HashSet;

use osmpbf::{BlobDecode, Element, HeaderBlock, PrimitiveBlock, RelMemberType, Relation};

use crate::error::{OsmPbfParquetError, OsmPbfParquetResult};

const TYPE_SORT_FEATURE: &str = "Sort.Type_then_ID";

/// The relation traversal depth implemented by this selector.
pub const RELATION_MEMBER_DEPTH: u8 = 0;

/// Trusted byte ranges used to read an original header and a relation tail.
///
/// `tail_blob_start` must be the first byte of a PBF blob framing record (the
/// big-endian four-byte `BlobHeader` length), not an arbitrary byte that happens
/// to decode. The arithmetic validation performed here cannot establish that
/// fact. Obtain the offset from the producer, a persisted blob index, or a
/// boundary-aware scan of the same immutable object.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RelationTailPlan {
    pub object_size: u64,
    pub header_blob_end: u64,
    pub tail_blob_start: u64,
}

impl RelationTailPlan {
    pub fn new(
        object_size: u64,
        header_blob_end: u64,
        tail_blob_start: u64,
    ) -> OsmPbfParquetResult<Self> {
        if header_blob_end == 0 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "relation-tail header range must not be empty".to_string(),
            ));
        }
        if header_blob_end > tail_blob_start || tail_blob_start > object_size {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "invalid relation-tail ranges: header ends at {header_blob_end}, tail starts at {tail_blob_start}, object size is {object_size}"
            )));
        }
        Ok(Self {
            object_size,
            header_blob_end,
            tail_blob_start,
        })
    }

    pub fn header_range(&self) -> std::ops::Range<u64> {
        0..self.header_blob_end
    }

    pub fn tail_range(&self) -> std::ops::Range<u64> {
        self.tail_blob_start..self.object_size
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RelationInfoSnapshot {
    pub version: Option<i32>,
    pub timestamp_millis: Option<i64>,
    pub changeset: Option<i64>,
    pub uid: Option<i32>,
    pub user: Option<String>,
    pub visible: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectWayMember {
    /// Absolute OSM way ID.
    pub id: i64,
    /// Original zero-based position in the relation member list.
    pub position: usize,
    /// Exact, case-sensitive OSM member role.
    pub role: String,
}

/// Owned raw member retained for inline relation output.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SelectedRelationMemberType {
    Node,
    Way,
    Relation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedRelationMember {
    pub member_type: SelectedRelationMemberType,
    pub id: i64,
    pub role: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedRelation {
    pub id: i64,
    pub info: RelationInfoSnapshot,
    pub tags: Vec<(String, String)>,
    /// Complete raw member list in source order. This is separate from
    /// `way_members`: topology intentionally applies the current Overture
    /// depth-zero/subarea/dedup policy, while inline output preserves the
    /// original relation row.
    pub members: Vec<SelectedRelationMember>,
    /// Included direct way members in original order. Repeated way IDs are
    /// collapsed to their first eligible position, matching Overture's
    /// `GROUP BY (relation id, way ref), MIN(pos)` assembly input.
    pub way_members: Vec<DirectWayMember>,
    pub ignored_node_members: u64,
    pub ignored_relation_members: u64,
}

impl SelectedRelation {
    /// Snapshot one already-selected relation for bounded, same-stream
    /// topology construction.
    ///
    /// The dependency prescan deliberately retains no roots. When the ordered
    /// forward reader reaches the relation section, this reconstructs exactly
    /// the topology projection for one relation while also retaining its raw
    /// columns for inline output. The projection must stay byte-for-byte
    /// equivalent to the retained selector path; a unit test compares them.
    pub fn from_relation(relation: &Relation<'_>) -> OsmPbfParquetResult<Self> {
        let mut members = Vec::new();
        let mut way_members = Vec::new();
        let mut selected_way_ids = HashSet::new();
        let mut ignored_node_members = 0u64;
        let mut ignored_relation_members = 0u64;

        for (position, member) in relation.members().enumerate() {
            let role = member
                .role()
                .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
            let member_type = match member.member_type {
                RelMemberType::Node => {
                    ignored_node_members += 1;
                    SelectedRelationMemberType::Node
                }
                RelMemberType::Relation => {
                    ignored_relation_members += 1;
                    SelectedRelationMemberType::Relation
                }
                RelMemberType::Way => SelectedRelationMemberType::Way,
            };
            members.push(SelectedRelationMember {
                member_type,
                id: member.member_id,
                role: role.to_owned(),
            });

            if member.member_type == RelMemberType::Way
                && role != "subarea"
                && selected_way_ids.insert(member.member_id)
            {
                way_members.push(DirectWayMember {
                    id: member.member_id,
                    position,
                    role: role.to_owned(),
                });
            }
        }

        let info = relation.info();
        let user = match info.user() {
            Some(user) => Some(
                user.map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?
                    .to_owned(),
            ),
            None => None,
        };
        Ok(Self {
            id: relation.id(),
            info: RelationInfoSnapshot {
                version: info.version(),
                timestamp_millis: info.milli_timestamp(),
                changeset: info.changeset(),
                uid: info.uid(),
                user,
                visible: info.visible(),
            },
            tags: relation
                .tags()
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .collect(),
            members,
            way_members,
            ignored_node_members,
            ignored_relation_members,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RelationDependencyStats {
    pub relations_seen: u64,
    pub roots_selected: u64,
    pub roots_rejected: u64,
    pub selected_members_seen: u64,
    /// Non-`subarea` direct way occurrences, before per-root deduplication.
    pub direct_way_member_occurrences: u64,
    /// Direct way members retained after per-root way-ID deduplication.
    pub direct_way_members_selected: u64,
    pub duplicate_way_members_skipped: u64,
    pub subarea_way_members_skipped: u64,
    pub node_members_ignored: u64,
    pub relation_members_ignored: u64,
    pub roots_with_nested_relations: u64,
    pub roots_without_way_members: u64,
    pub unique_way_dependencies: u64,
    /// Always [`RELATION_MEMBER_DEPTH`]; included to make reports explicit.
    pub relation_member_depth: u8,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RelationDependencySelection {
    pub relations: Vec<SelectedRelation>,
    /// Sorted and deduplicated across all selected roots.
    pub required_way_ids: Vec<i64>,
    pub stats: RelationDependencyStats,
}

/// Whether selected relation rows are retained after dependency extraction.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RelationRetention {
    /// Keep tags, metadata, and ordered direct members for later assembly.
    #[default]
    SelectedRelations,
    /// Keep only the global way dependency set and aggregate statistics.
    DependenciesOnly,
}

/// Collect dependencies from relations selected by `predicate`.
///
/// The callback sees the zero-copy `osmpbf::Relation`, so a caller can apply
/// the complete Overture Base classification without first copying every tag.
pub struct RelationDependencySelector<P> {
    predicate: P,
    retention: RelationRetention,
    relations: Vec<SelectedRelation>,
    required_way_ids: Vec<i64>,
    stats: RelationDependencyStats,
}

impl<P> RelationDependencySelector<P>
where
    P: for<'a> FnMut(&Relation<'a>) -> bool,
{
    pub fn new(predicate: P) -> Self {
        Self::with_retention(predicate, RelationRetention::SelectedRelations)
    }

    /// Build the low-memory first-stage selector. Selected relation rows are
    /// not retained; [`RelationDependencySelection::relations`] will be empty.
    pub fn dependencies_only(predicate: P) -> Self {
        Self::with_retention(predicate, RelationRetention::DependenciesOnly)
    }

    pub fn with_retention(predicate: P, retention: RelationRetention) -> Self {
        Self {
            predicate,
            retention,
            relations: Vec::new(),
            required_way_ids: Vec::new(),
            stats: RelationDependencyStats {
                relation_member_depth: RELATION_MEMBER_DEPTH,
                ..RelationDependencyStats::default()
            },
        }
    }

    /// Inspect one relation. Returns whether the predicate selected it.
    pub fn consider(&mut self, relation: &Relation<'_>) -> OsmPbfParquetResult<bool> {
        self.stats.relations_seen += 1;
        if !(self.predicate)(relation) {
            self.stats.roots_rejected += 1;
            return Ok(false);
        }

        self.stats.roots_selected += 1;
        let retain_relation = self.retention == RelationRetention::SelectedRelations;
        let mut way_members = retain_relation.then(Vec::new);
        let mut members = retain_relation.then(Vec::new);
        let mut selected_way_ids = HashSet::new();
        let mut ignored_node_members = 0u64;
        let mut ignored_relation_members = 0u64;
        for (position, member) in relation.members().enumerate() {
            self.stats.selected_members_seen += 1;
            let role = member
                .role()
                .map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?;
            if let Some(members) = &mut members {
                let member_type = match member.member_type {
                    RelMemberType::Node => SelectedRelationMemberType::Node,
                    RelMemberType::Way => SelectedRelationMemberType::Way,
                    RelMemberType::Relation => SelectedRelationMemberType::Relation,
                };
                members.push(SelectedRelationMember {
                    member_type,
                    id: member.member_id,
                    role: role.to_owned(),
                });
            }
            match member.member_type {
                RelMemberType::Node => {
                    ignored_node_members += 1;
                    self.stats.node_members_ignored += 1;
                }
                RelMemberType::Relation => {
                    ignored_relation_members += 1;
                    self.stats.relation_members_ignored += 1;
                }
                RelMemberType::Way => {
                    // Match the current Overture expression exactly: only the
                    // lowercase role `subarea` is excluded.
                    if role == "subarea" {
                        self.stats.subarea_way_members_skipped += 1;
                        continue;
                    }
                    self.stats.direct_way_member_occurrences += 1;
                    if !selected_way_ids.insert(member.member_id) {
                        self.stats.duplicate_way_members_skipped += 1;
                        continue;
                    }
                    self.stats.direct_way_members_selected += 1;
                    self.required_way_ids.push(member.member_id);
                    if let Some(way_members) = &mut way_members {
                        way_members.push(DirectWayMember {
                            id: member.member_id,
                            position,
                            role: role.to_owned(),
                        });
                    }
                }
            }
        }

        if ignored_relation_members > 0 {
            self.stats.roots_with_nested_relations += 1;
        }
        if selected_way_ids.is_empty() {
            self.stats.roots_without_way_members += 1;
        }
        if let Some(way_members) = way_members {
            let members = members.expect("retained relations retain their raw members");
            let info = relation.info();
            let user = match info.user() {
                Some(user) => Some(
                    user.map_err(|error| OsmPbfParquetError::BlobDecode(error.to_string()))?
                        .to_owned(),
                ),
                None => None,
            };
            let info = RelationInfoSnapshot {
                version: info.version(),
                timestamp_millis: info.milli_timestamp(),
                changeset: info.changeset(),
                uid: info.uid(),
                user,
                visible: info.visible(),
            };
            let tags = relation
                .tags()
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .collect();
            self.relations.push(SelectedRelation {
                id: relation.id(),
                info,
                tags,
                members,
                way_members,
                ignored_node_members,
                ignored_relation_members,
            });
        }
        Ok(true)
    }

    pub fn finish(mut self) -> RelationDependencySelection {
        self.required_way_ids.sort_unstable();
        self.required_way_ids.dedup();
        // `dedup` moves the length but never the capacity, and this vector is
        // live for the whole run. The planet pushes roughly 36M member way IDs,
        // which lands in a 67M-element buffer: about 512 MB held, half of it
        // slack that nothing will ever use again.
        self.required_way_ids.shrink_to_fit();
        self.stats.unique_way_dependencies = self.required_way_ids.len() as u64;
        RelationDependencySelection {
            relations: self.relations,
            required_way_ids: self.required_way_ids,
            stats: self.stats,
        }
    }
}

/// A useful reference predicate for OSM area-relation geometry.
///
/// Overture Base can provide a stricter feature-selection callback; this only
/// mirrors the geometry builder's `type=boundary|multipolygon` gate.
pub fn is_boundary_or_multipolygon(relation: &Relation<'_>) -> bool {
    relation
        .tags()
        .any(|(key, value)| key == "type" && (value == "boundary" || value == "multipolygon"))
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RelationTailStreamStats {
    pub data_blobs: u64,
    /// Non-relation elements allowed before the first relation. A nonzero
    /// value normally means the chosen transition blob contains mixed groups.
    pub leading_nodes: u64,
    pub leading_ways: u64,
    pub relations: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RelationPrescanResult {
    pub dependencies: RelationDependencySelection,
    pub stream: RelationTailStreamStats,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StreamPhase {
    Nodes,
    Ways,
    Relations,
}

/// Validates and consumes either a full type-sorted stream or separately fed
/// original-header and tail streams.
pub struct RelationTailPrescan<P> {
    selector: RelationDependencySelector<P>,
    saw_header: bool,
    saw_data: bool,
    phase: StreamPhase,
    stream_stats: RelationTailStreamStats,
}

impl<P> RelationTailPrescan<P>
where
    P: for<'a> FnMut(&Relation<'a>) -> bool,
{
    pub fn new(predicate: P) -> Self {
        Self::with_selector(RelationDependencySelector::new(predicate))
    }

    /// Build a prescan that returns only way dependencies and counters.
    pub fn dependencies_only(predicate: P) -> Self {
        Self::with_selector(RelationDependencySelector::dependencies_only(predicate))
    }

    fn with_selector(selector: RelationDependencySelector<P>) -> Self {
        Self {
            selector,
            saw_header: false,
            saw_data: false,
            phase: StreamPhase::Nodes,
            stream_stats: RelationTailStreamStats::default(),
        }
    }

    /// Feed a decoded blob. For ranged object-store input, feed the original
    /// header blob first, then feed decoded blobs from the trusted tail range.
    pub fn visit_decoded(&mut self, decoded: BlobDecode<'_>) -> OsmPbfParquetResult<()> {
        match decoded {
            BlobDecode::OsmHeader(header) => self.visit_header(&header),
            BlobDecode::OsmData(block) => self.visit_block(&block),
            BlobDecode::Unknown(kind) => Err(OsmPbfParquetError::UnknownBlobType(kind.to_owned())),
        }
    }

    pub fn visit_header(&mut self, header: &HeaderBlock) -> OsmPbfParquetResult<()> {
        if self.saw_header || self.saw_data {
            return Err(OsmPbfParquetError::InvalidArgument(
                "relation prescan requires exactly one OSM header before data".to_string(),
            ));
        }
        let sorted = header
            .required_features()
            .iter()
            .chain(header.optional_features())
            .any(|feature| &**feature == TYPE_SORT_FEATURE);
        if !sorted {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "relation-tail prescan requires a PBF advertising {TYPE_SORT_FEATURE}"
            )));
        }
        self.saw_header = true;
        Ok(())
    }

    pub fn visit_block(&mut self, block: &PrimitiveBlock) -> OsmPbfParquetResult<()> {
        if !self.saw_header {
            return Err(OsmPbfParquetError::InvalidArgument(
                "OSM data appeared before its header in relation prescan".to_string(),
            ));
        }
        self.saw_data = true;
        self.stream_stats.data_blobs += 1;
        for element in block.elements() {
            match element {
                Element::Node(_) | Element::DenseNode(_) => {
                    if self.phase != StreamPhase::Nodes {
                        return Err(type_order_error("node", self.phase));
                    }
                    self.stream_stats.leading_nodes += 1;
                }
                Element::Way(_) => {
                    if self.phase == StreamPhase::Relations {
                        return Err(type_order_error("way", self.phase));
                    }
                    self.phase = StreamPhase::Ways;
                    self.stream_stats.leading_ways += 1;
                }
                Element::Relation(relation) => {
                    self.phase = StreamPhase::Relations;
                    self.stream_stats.relations += 1;
                    self.selector.consider(&relation)?;
                }
            }
        }
        Ok(())
    }

    pub fn finish(self) -> OsmPbfParquetResult<RelationPrescanResult> {
        if !self.saw_header {
            return Err(OsmPbfParquetError::InvalidArgument(
                "relation prescan ended without an OSM header".to_string(),
            ));
        }
        Ok(RelationPrescanResult {
            dependencies: self.selector.finish(),
            stream: self.stream_stats,
        })
    }
}

fn type_order_error(kind: &str, phase: StreamPhase) -> OsmPbfParquetError {
    OsmPbfParquetError::InvalidArgument(format!(
        "PBF violates Sort.Type_then_ID: found {kind} after entering the {phase:?} phase"
    ))
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use osmpbf::osmformat::relation::MemberType;
    use osmpbf::{BlobReader, fileformat, osmformat};
    use protobuf::{EnumOrUnknown, Message, MessageField};

    use super::*;

    #[test]
    fn selects_direct_ways_and_ignores_nested_relations_at_depth_zero() {
        let bytes = pbf(
            true,
            vec![relation_block(vec![
                relation(
                    100,
                    "boundary",
                    &[
                        (10, MemberType::WAY, "outer"),
                        (11, MemberType::WAY, "subarea"),
                        (200, MemberType::RELATION, "subarea"),
                        (12, MemberType::NODE, "label"),
                        (10, MemberType::WAY, "OUTER"),
                        (13, MemberType::WAY, "Subarea"),
                    ],
                ),
                relation(101, "route", &[(99, MemberType::WAY, "")]),
            ])],
        );

        let mut prescan = RelationTailPrescan::new(is_boundary_or_multipolygon);
        for blob in BlobReader::new(Cursor::new(bytes)) {
            let blob = blob.unwrap();
            prescan.visit_decoded(blob.decode().unwrap()).unwrap();
        }
        let result = prescan.finish().unwrap();

        assert_eq!(result.dependencies.required_way_ids, vec![10, 13]);
        assert_eq!(result.dependencies.relations.len(), 1);
        let root = &result.dependencies.relations[0];
        assert_eq!(root.id, 100);
        assert_eq!(root.way_members.len(), 2);
        assert_eq!(root.way_members[0].position, 0);
        assert_eq!(root.way_members[0].role, "outer");
        assert_eq!(root.way_members[1].position, 5);
        assert_eq!(root.way_members[1].role, "Subarea");
        assert_eq!(root.ignored_node_members, 1);
        assert_eq!(root.ignored_relation_members, 1);

        let stats = result.dependencies.stats;
        assert_eq!(stats.relations_seen, 2);
        assert_eq!(stats.roots_selected, 1);
        assert_eq!(stats.roots_rejected, 1);
        assert_eq!(stats.direct_way_member_occurrences, 3);
        assert_eq!(stats.direct_way_members_selected, 2);
        assert_eq!(stats.duplicate_way_members_skipped, 1);
        assert_eq!(stats.subarea_way_members_skipped, 1);
        assert_eq!(stats.relation_members_ignored, 1);
        assert_eq!(stats.roots_with_nested_relations, 1);
        assert_eq!(stats.relation_member_depth, 0);
    }

    #[test]
    fn dependencies_only_skips_relation_retention_but_keeps_results_and_stats() {
        let bytes = pbf(
            true,
            vec![relation_block(vec![
                relation(
                    100,
                    "boundary",
                    &[
                        (10, MemberType::WAY, "outer"),
                        (10, MemberType::WAY, "OUTER"),
                        (11, MemberType::WAY, "subarea"),
                        (200, MemberType::RELATION, ""),
                    ],
                ),
                relation(101, "route", &[(99, MemberType::WAY, "")]),
            ])],
        );

        let full = scan_bytes(
            bytes.clone(),
            RelationTailPrescan::new(is_boundary_or_multipolygon),
        );
        let dependencies_only = scan_bytes(
            bytes,
            RelationTailPrescan::dependencies_only(is_boundary_or_multipolygon),
        );

        assert_eq!(full.dependencies.relations.len(), 1);
        assert!(dependencies_only.dependencies.relations.is_empty());
        assert_eq!(
            dependencies_only.dependencies.required_way_ids,
            full.dependencies.required_way_ids
        );
        assert_eq!(
            dependencies_only.dependencies.stats,
            full.dependencies.stats
        );
        assert_eq!(dependencies_only.stream, full.stream);
    }

    #[test]
    fn same_stream_snapshot_matches_the_retained_prescan_projection() {
        let payload = relation_block(vec![relation(
            100,
            "boundary",
            &[
                (10, MemberType::WAY, "outer"),
                (11, MemberType::WAY, "subarea"),
                (200, MemberType::RELATION, "subarea"),
                (12, MemberType::NODE, "label"),
                (10, MemberType::WAY, "OUTER"),
                (13, MemberType::WAY, "Subarea"),
            ],
        )]);
        let block = decode_data_block(payload);
        let relation = block
            .elements()
            .find_map(|element| match element {
                Element::Relation(relation) => Some(relation),
                _ => None,
            })
            .expect("fixture relation");
        let streamed = SelectedRelation::from_relation(&relation).unwrap();

        let mut selector = RelationDependencySelector::new(|_: &Relation<'_>| true);
        selector.consider(&relation).unwrap();
        let retained = selector.finish().relations.pop().unwrap();
        assert_eq!(streamed, retained);
    }

    #[test]
    fn accepts_a_mixed_transition_block_but_rejects_elements_after_relations() {
        let mut prescan = RelationTailPrescan::new(|_: &Relation<'_>| true);
        feed_header(&mut prescan, true).unwrap();
        prescan
            .visit_block(&decode_data_block(mixed_way_relation_block()))
            .unwrap();
        assert_eq!(prescan.stream_stats.leading_ways, 1);
        assert_eq!(prescan.stream_stats.relations, 1);

        let error = prescan
            .visit_block(&decode_data_block(way_block(999)))
            .unwrap_err();
        assert!(error.to_string().contains("found way after"));
    }

    #[test]
    fn requires_type_sorted_header() {
        let mut prescan = RelationTailPrescan::new(|_: &Relation<'_>| true);
        let error = feed_header(&mut prescan, false).unwrap_err();
        assert!(error.to_string().contains(TYPE_SORT_FEATURE));
    }

    #[test]
    fn tail_plan_checks_arithmetic_but_documents_trusted_boundary() {
        let plan = RelationTailPlan::new(1_000, 187, 800).unwrap();
        assert_eq!(plan.header_range(), 0..187);
        assert_eq!(plan.tail_range(), 800..1_000);
        assert!(RelationTailPlan::new(1_000, 801, 800).is_err());
        assert!(RelationTailPlan::new(1_000, 187, 1_001).is_err());
    }

    fn feed_header<P>(prescan: &mut RelationTailPrescan<P>, sorted: bool) -> OsmPbfParquetResult<()>
    where
        P: for<'a> FnMut(&Relation<'a>) -> bool,
    {
        let bytes = pbf(sorted, vec![]);
        let blob = BlobReader::new(Cursor::new(bytes)).next().unwrap().unwrap();
        prescan.visit_decoded(blob.decode().unwrap())
    }

    fn scan_bytes<P>(bytes: Vec<u8>, mut prescan: RelationTailPrescan<P>) -> RelationPrescanResult
    where
        P: for<'a> FnMut(&Relation<'a>) -> bool,
    {
        for blob in BlobReader::new(Cursor::new(bytes)) {
            let blob = blob.unwrap();
            prescan.visit_decoded(blob.decode().unwrap()).unwrap();
        }
        prescan.finish().unwrap()
    }

    fn decode_data_block(payload: Vec<u8>) -> PrimitiveBlock {
        let bytes = framed_blob("OSMData", payload);
        let blob = BlobReader::new(Cursor::new(bytes)).next().unwrap().unwrap();
        blob.to_primitiveblock().unwrap()
    }

    fn pbf(sorted: bool, blocks: Vec<Vec<u8>>) -> Vec<u8> {
        let mut header = osmformat::HeaderBlock::new();
        header.required_features.push("OsmSchema-V0.6".into());
        if sorted {
            header.optional_features.push(TYPE_SORT_FEATURE.into());
        }
        let mut out = framed_blob("OSMHeader", header.write_to_bytes().unwrap());
        for block in blocks {
            out.extend(framed_blob("OSMData", block));
        }
        out
    }

    fn framed_blob(kind: &str, payload: Vec<u8>) -> Vec<u8> {
        let mut blob = fileformat::Blob::new();
        blob.set_raw(payload.into());
        let blob = blob.write_to_bytes().unwrap();
        let mut header = fileformat::BlobHeader::new();
        header.set_type(kind.into());
        header.set_datasize(blob.len() as i32);
        let header = header.write_to_bytes().unwrap();
        let mut out = Vec::new();
        out.extend((header.len() as u32).to_be_bytes());
        out.extend(header);
        out.extend(blob);
        out
    }

    fn relation(
        id: i64,
        relation_type: &str,
        members: &[(i64, MemberType, &str)],
    ) -> osmformat::Relation {
        let mut relation = osmformat::Relation::new();
        relation.set_id(id);
        relation.keys.push(1);
        relation
            .vals
            .push(if relation_type == "boundary" { 2 } else { 3 });
        let mut previous = 0;
        for (member_id, member_type, role) in members {
            relation.memids.push(*member_id - previous);
            previous = *member_id;
            relation.types.push(EnumOrUnknown::new(*member_type));
            relation.roles_sid.push(role_index(role));
        }
        relation
    }

    fn relation_block(relations: Vec<osmformat::Relation>) -> Vec<u8> {
        let mut group = osmformat::PrimitiveGroup::new();
        group.relations = relations;
        block(vec![group])
    }

    fn way_block(id: i64) -> Vec<u8> {
        let mut way = osmformat::Way::new();
        way.set_id(id);
        let mut group = osmformat::PrimitiveGroup::new();
        group.ways.push(way);
        block(vec![group])
    }

    fn mixed_way_relation_block() -> Vec<u8> {
        let mut way = osmformat::Way::new();
        way.set_id(50);
        let mut way_group = osmformat::PrimitiveGroup::new();
        way_group.ways.push(way);
        let mut relation_group = osmformat::PrimitiveGroup::new();
        relation_group
            .relations
            .push(relation(100, "boundary", &[(50, MemberType::WAY, "outer")]));
        block(vec![way_group, relation_group])
    }

    fn block(groups: Vec<osmformat::PrimitiveGroup>) -> Vec<u8> {
        let mut strings = osmformat::StringTable::new();
        for value in [
            "", "type", "boundary", "route", "outer", "subarea", "label", "OUTER", "Subarea",
        ] {
            strings.s.push(value.as_bytes().to_vec().into());
        }
        let mut block = osmformat::PrimitiveBlock::new();
        block.stringtable = MessageField::some(strings);
        block.primitivegroup = groups;
        block.write_to_bytes().unwrap()
    }

    fn role_index(role: &str) -> i32 {
        match role {
            "" => 0,
            "outer" => 4,
            "subarea" => 5,
            "label" => 6,
            "OUTER" => 7,
            "Subarea" => 8,
            other => panic!("missing role in test string table: {other}"),
        }
    }
}
