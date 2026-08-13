//! Deterministic relation-member stitching before polygon topology.
//!
//! This is the dependency-free half of Overture's current full-build relation
//! geometry path. It mirrors the member mapping and Python `merge_lines` UDF in
//! `tf-data-platform` at commit
//! `ddb5b13bc6fa870948de886a322db3d756976e84`:
//!
//! * consider direct way members only;
//! * discard the exact, case-sensitive role `subarea` (a missing role is empty);
//! * deduplicate a way within a root at its first eligible member position;
//! * ignore ways whose raw LineString geometry is null;
//! * sort by original position and apply the same deliberately greedy stitch;
//! * split closed walks into cycles in the same discovery order.
//!
//! Coordinates stay on the OSM E7 grid throughout this stage. Member roles
//! such as `outer` and `inner` do not affect ring construction. In the reference
//! implementation their meaning emerges later by making each ring valid and
//! folding the polygons with symmetric difference (XOR).
//!
//! That later operation is intentionally not approximated here. Exact parity
//! requires a robust topology engine with JTS-compatible `MakeValid`, precision
//! reduction, polygon extraction, zero-width buffering, symmetric difference,
//! and final counter-clockwise normalization. In particular, the reference:
//!
//! 1. parses every emitted ring as a Polygon, applies `MakeValid`, then reduces
//!    precision to seven decimal places;
//! 2. divides rings by emitted position into groups of 700 and folds each group
//!    with symmetric difference, repairing invalid operands with
//!    `Buffer(MakeValid(x), 0)` and repairing/reducing the accumulator before
//!    each subsequent operation (extracting polygonal components when it is a
//!    GeometryCollection);
//! 3. applies that same fold to the group results; and
//! 4. turns an empty result into null, otherwise applies final `MakeValid` and
//!    `ForcePolygonCCW`.
//!
//! Spark's `collect_list` in both folds has no explicit positional sort, so even
//! the reference does not state a stable post-shuffle operand order. Choosing a
//! topology engine—and whether reproducibility or incidental Spark fold order
//! is the compatibility target—is a deployment decision, not a stitching
//! detail.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::error::Error;
use std::fmt;

use crate::geometry::CoordinateE7;

/// Overture's distributed polygon fold groups rings in chunks of this size.
///
/// A topology backend that targets exact full-build behavior must preserve the
/// two-level, 700-ring fold rather than assuming XOR associativity in finite
/// precision.
pub const OVERTURE_RELATION_XOR_GROUP_SIZE: usize = 700;

/// Decimal precision used at the polygon-topology boundary.
pub const OVERTURE_RELATION_PRECISION_DIGITS: u8 = 7;

/// One direct relation-way occurrence before role filtering and deduplication.
///
/// `role == None` models Spark's null member role. The reference coalesces it
/// to the empty string, so it is eligible. Geometry is deliberately supplied
/// by a separate way-ID lookup to model the relation-way store join and to
/// make duplicate-way behavior unambiguous.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RelationWayMemberRef<'a> {
    pub way_id: i64,
    pub position: usize,
    pub role: Option<&'a str>,
}

/// One already-filtered relation-way lookup result with owned coordinates.
///
/// Values passed to [`assemble_prefiltered_relation_rings`] must be in source
/// member order, must exclude `subarea`, and must contain each way ID at most
/// once. `None` represents a missing way or null relation-way geometry. This
/// form lets the geometry pipeline transfer decoded store values directly
/// into ring assembly without another lookup, sort, deduplication, or copy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedRelationWayLine {
    pub way_id: i64,
    pub coordinates: Option<Vec<CoordinateE7>>,
}

/// One ring produced by the reference-compatible greedy stitch/cycle split.
///
/// The first and last coordinates are equal and there are at least four
/// coordinates. Orientation is intentionally unchanged at this stage.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RelationRing {
    pub coordinates: Vec<CoordinateE7>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NullRelationGeometryReason {
    /// No eligible resolved member line formed a ring.
    NoClosedRings,
    /// At least one open component could not be closed by the greedy stitch.
    ///
    /// This invalidates the whole relation in the reference UDF, including any
    /// otherwise valid rings found before the dangling component.
    UnclosedLinework,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RelationRingOutcome {
    Rings(Vec<RelationRing>),
    Null(NullRelationGeometryReason),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RelationRingAssemblyStats {
    /// Direct way occurrences presented to this stage, including `subarea`.
    pub direct_way_member_occurrences: usize,
    pub subarea_members_skipped: usize,
    /// Repeated eligible way IDs discarded after sorting by member position.
    pub duplicate_way_members_skipped: usize,
    /// Unique eligible way IDs with no non-null relation-way geometry.
    pub missing_way_geometries: usize,
    /// Non-null raw LineStrings consumed after filtering and deduplication.
    pub input_lines: usize,
    /// Closed input lines, including too-short closed lines.
    pub input_closed_lines: usize,
    pub input_open_lines: usize,
    /// Closed inputs with at most three coordinates, ignored by the reference.
    pub short_closed_lines_skipped: usize,
    pub joins: usize,
    pub reversed_joins: usize,
    pub rings_emitted: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RelationRingAssembly {
    pub relation_id: i64,
    pub outcome: RelationRingOutcome,
    pub stats: RelationRingAssemblyStats,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RelationTopologyError {
    /// The current relation-way producer writes null for fewer than two points,
    /// so a non-null value this short violates the relation-way contract.
    WayLineTooShort {
        relation_id: i64,
        way_id: i64,
        point_count: usize,
    },
}

impl fmt::Display for RelationTopologyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WayLineTooShort {
                relation_id,
                way_id,
                point_count,
            } => write!(
                formatter,
                "relation {relation_id} way {way_id} has a non-null LineString with only {point_count} point(s)"
            ),
        }
    }
}

impl Error for RelationTopologyError {}

/// Assemble E7 rings using Overture's current direct-member semantics.
///
/// `line_for_way` models the lookup into the retained relation-way store. It
/// is invoked once for each unique, eligible way ID, in ascending member
/// position. `None` is ignored exactly like a missing row or null geometry in
/// the reference join.
///
/// This function intentionally reproduces a consequential limitation of the
/// Python UDF: an open chain is extended only at its end. It never prepends a
/// candidate at the chain's start, and one unclosed component makes the whole
/// result null.
pub fn assemble_relation_rings<'line, 'role, M, F>(
    relation_id: i64,
    members: M,
    mut line_for_way: F,
) -> Result<RelationRingAssembly, RelationTopologyError>
where
    M: IntoIterator<Item = RelationWayMemberRef<'role>>,
    F: FnMut(i64) -> Option<&'line [CoordinateE7]>,
{
    let mut stats = RelationRingAssemblyStats::default();
    let mut eligible = Vec::new();
    for member in members {
        stats.direct_way_member_occurrences += 1;
        if member.role == Some("subarea") {
            stats.subarea_members_skipped += 1;
        } else {
            eligible.push(member);
        }
    }

    // `GROUP BY id, member.ref; MIN(pos)` followed by `sort_array`.
    eligible.sort_by_key(|member| member.position);
    let mut seen_way_ids = HashSet::with_capacity(eligible.len());
    let mut lines = Vec::with_capacity(eligible.len());
    for member in eligible {
        if !seen_way_ids.insert(member.way_id) {
            stats.duplicate_way_members_skipped += 1;
            continue;
        }
        let Some(points) = line_for_way(member.way_id) else {
            stats.missing_way_geometries += 1;
            continue;
        };
        if points.len() < 2 {
            return Err(RelationTopologyError::WayLineTooShort {
                relation_id,
                way_id: member.way_id,
                point_count: points.len(),
            });
        }
        stats.input_lines += 1;
        lines.push(points.to_vec());
    }

    Ok(assemble_owned_relation_lines(relation_id, lines, stats))
}

/// Assemble rings from owned relation-way lines that are already selected.
///
/// The caller owns the selection contract: entries are in original member
/// order, exact-role `subarea` entries have been removed, and duplicate way IDs
/// have been collapsed to their first eligible occurrence. Missing and null
/// way geometries remain explicit as `coordinates: None` so assembly statistics
/// and null/error behavior match [`assemble_relation_rings`].
///
/// Unlike the general API, this path consumes decoded coordinates directly.
/// It performs no member sort, deduplication, ID lookup, or coordinate clone.
pub fn assemble_prefiltered_relation_rings(
    relation_id: i64,
    lines: Vec<OwnedRelationWayLine>,
) -> Result<RelationRingAssembly, RelationTopologyError> {
    let mut stats = RelationRingAssemblyStats {
        direct_way_member_occurrences: lines.len(),
        ..RelationRingAssemblyStats::default()
    };
    let mut owned_lines = Vec::with_capacity(lines.len());
    for line in lines {
        let Some(coordinates) = line.coordinates else {
            stats.missing_way_geometries += 1;
            continue;
        };
        if coordinates.len() < 2 {
            return Err(RelationTopologyError::WayLineTooShort {
                relation_id,
                way_id: line.way_id,
                point_count: coordinates.len(),
            });
        }
        stats.input_lines += 1;
        owned_lines.push(coordinates);
    }

    Ok(assemble_owned_relation_lines(
        relation_id,
        owned_lines,
        stats,
    ))
}

fn assemble_owned_relation_lines(
    relation_id: i64,
    lines: Vec<Vec<CoordinateE7>>,
    mut stats: RelationRingAssemblyStats,
) -> RelationRingAssembly {
    let mut merged_lines = Vec::new();
    let mut open_lines = Vec::new();
    for line in lines {
        if line.first() == line.last() {
            stats.input_closed_lines += 1;
            if line.len() > 3 {
                merged_lines.push(line);
            } else {
                stats.short_closed_lines_skipped += 1;
            }
        } else {
            stats.input_open_lines += 1;
            open_lines.push(line);
        }
    }

    // Match `_merge_lines`: seed from the end (highest remaining member
    // position), then join the lowest-positioned line that shares the open
    // chain's end.
    //
    // The reference rescans the whole candidate list per join, which is
    // quadratic in member count; the Gulf of Maine relation alone carries
    // 5,121 ways. An endpoint index picks the same line in log time: an open
    // line has distinct first and last points, so it can match the chain end
    // in only one orientation, and taking the lowest surviving index
    // reproduces the reference's ascending scan exactly. Consumed lines are
    // tombstoned rather than removed so surviving indices keep their original
    // relative order.
    let mut open_lines: Vec<Option<Vec<CoordinateE7>>> = open_lines.into_iter().map(Some).collect();
    let mut endpoints: HashMap<u64, BTreeSet<usize>> = HashMap::new();
    for (index, line) in open_lines.iter().enumerate() {
        let line = line.as_ref().expect("every line starts unconsumed");
        register_endpoints(&mut endpoints, line, index);
    }

    for seed in (0..open_lines.len()).rev() {
        let Some(mut current_line) = open_lines[seed].take() else {
            continue;
        };
        unregister_endpoints(&mut endpoints, &current_line, seed);

        loop {
            let current_end = *current_line
                .last()
                .expect("non-null relation-way lines have at least two points");
            let Some(target_index) = endpoints
                .get(&current_end.pack())
                .and_then(|indices| indices.iter().next().copied())
            else {
                break;
            };
            let target = open_lines[target_index]
                .take()
                .expect("the endpoint index only holds unconsumed lines");
            unregister_endpoints(&mut endpoints, &target, target_index);

            if target.first() == Some(&current_end) {
                current_line.extend(target.iter().skip(1).copied());
            } else {
                current_line.extend(target.iter().rev().skip(1).copied());
                stats.reversed_joins += 1;
            }
            stats.joins += 1;
        }

        if current_line.len() > 3 && current_line.first() == current_line.last() {
            merged_lines.push(current_line);
        } else {
            return RelationRingAssembly {
                relation_id,
                outcome: RelationRingOutcome::Null(NullRelationGeometryReason::UnclosedLinework),
                stats,
            };
        }
    }

    let mut rings = Vec::new();
    let mut distinct = HashSet::new();
    for line in merged_lines {
        distinct.clear();
        distinct.extend(line.iter().map(|coordinate| coordinate.pack()));
        let unique_count = distinct.len();
        if line.len() - unique_count == 1 {
            rings.push(RelationRing { coordinates: line });
        } else {
            rings.extend(
                split_cycles(line)
                    .into_iter()
                    .map(|coordinates| RelationRing { coordinates }),
            );
        }
    }
    stats.rings_emitted = rings.len();

    let outcome = if rings.is_empty() {
        RelationRingOutcome::Null(NullRelationGeometryReason::NoClosedRings)
    } else {
        RelationRingOutcome::Rings(rings)
    };
    RelationRingAssembly {
        relation_id,
        outcome,
        stats,
    }
}

/// Register both ends of an open line so the stitch can find it by endpoint.
///
/// Open lines have distinct first and last points, so the two keys differ.
fn register_endpoints(
    endpoints: &mut HashMap<u64, BTreeSet<usize>>,
    line: &[CoordinateE7],
    index: usize,
) {
    for endpoint in endpoint_keys(line) {
        endpoints.entry(endpoint).or_default().insert(index);
    }
}

/// Withdraw a line from the endpoint index once it has been consumed.
fn unregister_endpoints(
    endpoints: &mut HashMap<u64, BTreeSet<usize>>,
    line: &[CoordinateE7],
    index: usize,
) {
    for endpoint in endpoint_keys(line) {
        if let Some(indices) = endpoints.get_mut(&endpoint) {
            indices.remove(&index);
            if indices.is_empty() {
                endpoints.remove(&endpoint);
            }
        }
    }
}

fn endpoint_keys(line: &[CoordinateE7]) -> impl Iterator<Item = u64> {
    let first = line.first().copied();
    let last = line.last().copied();
    [first, last].into_iter().flatten().map(CoordinateE7::pack)
}

/// Decode the exact 2D WKB LineString contract written by `relation_way`.
///
/// Both standard WKB byte orders are accepted for convenient fixture and
/// interoperability testing. EWKB flags, dimensions, SRIDs, trailing bytes,
/// and fewer than two points are rejected. Coordinates are quantized back to
/// E7, so all subsequent endpoint comparisons use the same precision model as
/// the producer and Overture's `ST_ReducePrecision(..., 7)` boundary.
pub fn decode_relation_way_linestring_wkb(
    wkb: &[u8],
) -> Result<Vec<CoordinateE7>, RelationWayWkbError> {
    if wkb.len() < 9 {
        return Err(RelationWayWkbError::TooShort { actual: wkb.len() });
    }
    let byte_order = match wkb[0] {
        0 => ByteOrder::Big,
        1 => ByteOrder::Little,
        value => return Err(RelationWayWkbError::InvalidByteOrder(value)),
    };
    let geometry_type = read_u32(&wkb[1..5], byte_order);
    if geometry_type != 2 {
        return Err(RelationWayWkbError::WrongGeometryType(geometry_type));
    }
    let point_count = read_u32(&wkb[5..9], byte_order);
    if point_count < 2 {
        return Err(RelationWayWkbError::TooFewPoints(point_count));
    }
    let expected = usize::try_from(point_count)
        .ok()
        .and_then(|count| count.checked_mul(16))
        .and_then(|coordinate_bytes| 9usize.checked_add(coordinate_bytes))
        .ok_or(RelationWayWkbError::SizeOverflow(point_count))?;
    if wkb.len() != expected {
        return Err(RelationWayWkbError::LengthMismatch {
            expected,
            actual: wkb.len(),
        });
    }

    let mut points = Vec::with_capacity(point_count as usize);
    for (index, coordinate) in wkb[9..].chunks_exact(16).enumerate() {
        let longitude = read_f64(&coordinate[..8], byte_order);
        let latitude = read_f64(&coordinate[8..], byte_order);
        let Some(coordinate) = CoordinateE7::from_degrees(longitude, latitude) else {
            return Err(RelationWayWkbError::InvalidCoordinate { index });
        };
        points.push(coordinate);
    }
    Ok(points)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelationWayWkbError {
    TooShort { actual: usize },
    InvalidByteOrder(u8),
    WrongGeometryType(u32),
    TooFewPoints(u32),
    SizeOverflow(u32),
    LengthMismatch { expected: usize, actual: usize },
    InvalidCoordinate { index: usize },
}

impl fmt::Display for RelationWayWkbError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooShort { actual } => write!(
                formatter,
                "relation-way WKB is {actual} bytes; a LineString header needs at least 9"
            ),
            Self::InvalidByteOrder(value) => {
                write!(formatter, "invalid WKB byte-order marker {value}")
            }
            Self::WrongGeometryType(value) => {
                write!(
                    formatter,
                    "expected 2D WKB LineString type 2, found {value}"
                )
            }
            Self::TooFewPoints(value) => {
                write!(
                    formatter,
                    "relation-way LineString has only {value} point(s)"
                )
            }
            Self::SizeOverflow(value) => {
                write!(
                    formatter,
                    "WKB point count {value} overflows the platform size"
                )
            }
            Self::LengthMismatch { expected, actual } => write!(
                formatter,
                "relation-way WKB length mismatch: expected {expected} bytes, found {actual}"
            ),
            Self::InvalidCoordinate { index } => write!(
                formatter,
                "relation-way WKB coordinate {index} is non-finite or outside CRS84"
            ),
        }
    }
}

impl Error for RelationWayWkbError {}

#[derive(Clone, Copy)]
enum ByteOrder {
    Big,
    Little,
}

fn read_u32(bytes: &[u8], byte_order: ByteOrder) -> u32 {
    let bytes: [u8; 4] = bytes.try_into().expect("caller supplies four bytes");
    match byte_order {
        ByteOrder::Big => u32::from_be_bytes(bytes),
        ByteOrder::Little => u32::from_le_bytes(bytes),
    }
}

fn read_f64(bytes: &[u8], byte_order: ByteOrder) -> f64 {
    let bytes: [u8; 8] = bytes.try_into().expect("caller supplies eight bytes");
    match byte_order {
        ByteOrder::Big => f64::from_be_bytes(bytes),
        ByteOrder::Little => f64::from_le_bytes(bytes),
    }
}

/// Port of `_get_all_cycles`, including its handling of short repeats and its
/// destructive extraction order.
fn split_cycles(mut line: Vec<CoordinateE7>) -> Vec<Vec<CoordinateE7>> {
    let mut results = Vec::new();
    loop {
        let unique_count = line
            .iter()
            .map(|coordinate| coordinate.pack())
            .collect::<HashSet<_>>()
            .len();
        if line.len() - unique_count == 1 && line.len() > 3 && line.first() == line.last() {
            results.push(line);
            break;
        }

        let mut visited = HashMap::new();
        let mut extracted = None;
        for (index, coordinate) in line.iter().enumerate() {
            let key = coordinate.pack();
            if let Some(&start_index) = visited.get(&key) {
                if index - start_index > 2 {
                    extracted = Some((start_index, index));
                    break;
                }
            } else {
                visited.insert(key, index);
            }
        }
        let Some((start_index, end_index)) = extracted else {
            break;
        };
        results.push(line[start_index..=end_index].to_vec());
        // Python: `line[start_index:end_index] = []`. Keep the repeated end
        // coordinate as the junction for the remaining walk.
        line.drain(start_index..end_index);
    }
    results
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::encode_relation_way_linestring_wkb;

    fn c(lon: i32, lat: i32) -> CoordinateE7 {
        CoordinateE7::from_e7(lon, lat).unwrap()
    }

    fn member<'a>(way_id: i64, position: usize, role: Option<&'a str>) -> RelationWayMemberRef<'a> {
        RelationWayMemberRef {
            way_id,
            position,
            role,
        }
    }

    fn rings(assembly: &RelationRingAssembly) -> &[RelationRing] {
        match &assembly.outcome {
            RelationRingOutcome::Rings(rings) => rings,
            RelationRingOutcome::Null(reason) => panic!("expected rings, got {reason:?}"),
        }
    }

    fn assert_prefiltered_parity(relation_id: i64, lines: Vec<(i64, Option<Vec<CoordinateE7>>)>) {
        let members: Vec<_> = lines
            .iter()
            .enumerate()
            .map(|(position, (way_id, _))| member(*way_id, position, Some("outer")))
            .collect();
        let general = assemble_relation_rings(relation_id, members, |way_id| {
            lines
                .iter()
                .find(|(candidate, _)| *candidate == way_id)
                .and_then(|(_, coordinates)| coordinates.as_deref())
        });
        let prefiltered = assemble_prefiltered_relation_rings(
            relation_id,
            lines
                .into_iter()
                .map(|(way_id, coordinates)| OwnedRelationWayLine {
                    way_id,
                    coordinates,
                })
                .collect(),
        );

        assert_eq!(prefiltered, general);
    }

    #[test]
    fn owned_prefiltered_closed_line_matches_general_assembly() {
        let square = vec![c(0, 0), c(10, 0), c(10, 10), c(0, 0)];
        assert_prefiltered_parity(200, vec![(1, Some(square))]);
    }

    #[test]
    fn owned_prefiltered_stitch_and_reverse_matches_general_assembly() {
        let a = c(0, 0);
        let b = c(10, 0);
        let c0 = c(10, 10);
        let d = c(0, 10);
        assert_prefiltered_parity(
            201,
            vec![
                (10, Some(vec![a, b])),
                (11, Some(vec![c0, b])),
                (12, Some(vec![c0, d])),
                (13, Some(vec![d, a])),
            ],
        );
    }

    #[test]
    fn owned_prefiltered_missing_line_matches_general_assembly() {
        let square = vec![c(0, 0), c(10, 0), c(10, 10), c(0, 0)];
        assert_prefiltered_parity(202, vec![(1, Some(square)), (2, None)]);
    }

    #[test]
    fn owned_prefiltered_dangling_line_matches_general_assembly() {
        let a = c(0, 0);
        let b = c(10, 0);
        let c0 = c(20, 0);
        let square = vec![c(0, 10), c(10, 10), c(10, 20), c(0, 10)];
        assert_prefiltered_parity(
            203,
            vec![
                (1, Some(square)),
                (2, Some(vec![a, b])),
                (3, Some(vec![b, c0])),
            ],
        );
    }

    #[test]
    fn owned_prefiltered_cycle_split_matches_general_assembly() {
        let a = c(0, 0);
        let b = c(10, 0);
        let c0 = c(5, 10);
        let d = c(-10, 0);
        let e = c(-5, 10);
        let figure_eight = vec![a, b, c0, a, d, e, a];
        assert_prefiltered_parity(204, vec![(1, Some(figure_eight))]);
    }

    #[test]
    fn owned_prefiltered_short_line_error_matches_general_assembly() {
        assert_prefiltered_parity(205, vec![(9, Some(vec![c(0, 0)]))]);
    }

    #[test]
    fn greedy_stitch_seeds_last_and_reverses_only_matching_target_ends() {
        let a = c(0, 0);
        let b = c(10, 0);
        let c0 = c(10, 10);
        let d = c(0, 10);
        let lines = HashMap::from([
            (10, vec![a, b]),
            (11, vec![c0, b]),
            (12, vec![c0, d]),
            (13, vec![d, a]),
        ]);
        let assembly = assemble_relation_rings(
            100,
            [
                member(10, 0, Some("outer")),
                member(11, 1, Some("inner")),
                member(12, 2, None),
                member(13, 3, Some("anything")),
            ],
            |id| lines.get(&id).map(Vec::as_slice),
        )
        .unwrap();

        assert_eq!(rings(&assembly)[0].coordinates, vec![d, a, b, c0, d]);
        assert_eq!(assembly.stats.joins, 3);
        assert_eq!(assembly.stats.reversed_joins, 1);
    }

    #[test]
    fn it_does_not_prepend_and_one_dangling_chain_discards_closed_rings() {
        let a = c(0, 0);
        let b = c(10, 0);
        let c0 = c(20, 0);
        let square = vec![c(0, 10), c(10, 10), c(10, 20), c(0, 10)];
        let lines = HashMap::from([(1, square), (2, vec![a, b]), (3, vec![b, c0])]);
        let assembly = assemble_relation_rings(
            101,
            [
                member(1, 0, Some("outer")),
                member(2, 1, Some("outer")),
                member(3, 2, Some("outer")),
            ],
            |id| lines.get(&id).map(Vec::as_slice),
        )
        .unwrap();

        // The highest-position B->C line is the seed. A->B could close the
        // component only by prepending, which the Python reference never does.
        assert_eq!(
            assembly.outcome,
            RelationRingOutcome::Null(NullRelationGeometryReason::UnclosedLinework)
        );
    }

    #[test]
    fn role_filter_precedes_first_position_dedup_and_missing_ways_are_ignored() {
        let first = vec![c(0, 0), c(10, 0), c(10, 10), c(0, 0)];
        let second = vec![c(20, 0), c(30, 0), c(30, 10), c(20, 0)];
        let lines = HashMap::from([(10, first.clone()), (20, second.clone())]);
        let mut lookups = Vec::new();
        let assembly = assemble_relation_rings(
            102,
            [
                member(10, 9, Some("outer")),
                member(20, 5, Some("Subarea")),
                member(10, 2, Some("outer")),
                member(10, 0, Some("subarea")),
                member(30, 3, None),
            ],
            |id| {
                lookups.push(id);
                lines.get(&id).map(Vec::as_slice)
            },
        )
        .unwrap();

        // Exact lowercase subarea is removed before MIN(pos); the duplicate
        // way then resolves once at position 2. `Subarea` and null are eligible.
        assert_eq!(lookups, vec![10, 30, 20]);
        assert_eq!(
            rings(&assembly)
                .iter()
                .map(|ring| ring.coordinates.clone())
                .collect::<Vec<_>>(),
            vec![first, second]
        );
        assert_eq!(assembly.stats.subarea_members_skipped, 1);
        assert_eq!(assembly.stats.duplicate_way_members_skipped, 1);
        assert_eq!(assembly.stats.missing_way_geometries, 1);
    }

    #[test]
    fn short_closed_lines_are_ignored_like_the_python_udf() {
        let short = vec![c(0, 0), c(10, 0), c(0, 0)];
        let assembly =
            assemble_relation_rings(103, [member(1, 0, None)], |_| Some(&short)).unwrap();
        assert_eq!(
            assembly.outcome,
            RelationRingOutcome::Null(NullRelationGeometryReason::NoClosedRings)
        );
        assert_eq!(assembly.stats.short_closed_lines_skipped, 1);
    }

    #[test]
    fn self_touching_closed_walk_splits_cycles_in_discovery_order() {
        let a = c(0, 0);
        let b = c(10, 0);
        let c0 = c(5, 10);
        let d = c(-10, 0);
        let e = c(-5, 10);
        let figure_eight = vec![a, b, c0, a, d, e, a];
        let assembly =
            assemble_relation_rings(104, [member(1, 0, Some("outer"))], |_| Some(&figure_eight))
                .unwrap();
        assert_eq!(
            rings(&assembly)
                .iter()
                .map(|ring| ring.coordinates.clone())
                .collect::<Vec<_>>(),
            vec![vec![a, b, c0, a], vec![a, d, e, a]]
        );
    }

    #[test]
    fn invalid_non_null_relation_way_line_is_an_error() {
        let one = [c(0, 0)];
        assert_eq!(
            assemble_relation_rings(105, [member(9, 0, None)], |_| Some(&one)),
            Err(RelationTopologyError::WayLineTooShort {
                relation_id: 105,
                way_id: 9,
                point_count: 1,
            })
        );
    }

    #[test]
    fn relation_way_wkb_roundtrips_at_e7() {
        let points = vec![c(-691_234_568, 447_654_321), c(-691_234_560, 447_654_329)];
        let wkb = encode_relation_way_linestring_wkb(&points).unwrap().wkb;
        assert_eq!(decode_relation_way_linestring_wkb(&wkb).unwrap(), points);
    }

    #[test]
    fn decoder_accepts_big_endian_and_rejects_non_linestring_contracts() {
        let mut big = vec![0];
        big.extend_from_slice(&2u32.to_be_bytes());
        big.extend_from_slice(&2u32.to_be_bytes());
        for (lon, lat) in [(1.0f64, 2.0f64), (3.0, 4.0)] {
            big.extend_from_slice(&lon.to_be_bytes());
            big.extend_from_slice(&lat.to_be_bytes());
        }
        assert_eq!(
            decode_relation_way_linestring_wkb(&big).unwrap(),
            vec![c(10_000_000, 20_000_000), c(30_000_000, 40_000_000)]
        );

        let mut point = big.clone();
        point[1..5].copy_from_slice(&1u32.to_be_bytes());
        assert_eq!(
            decode_relation_way_linestring_wkb(&point),
            Err(RelationWayWkbError::WrongGeometryType(1))
        );
        assert_eq!(
            decode_relation_way_linestring_wkb(&big[..big.len() - 1]),
            Err(RelationWayWkbError::LengthMismatch {
                expected: big.len(),
                actual: big.len() - 1,
            })
        );
    }

    #[test]
    fn decoder_rejects_bad_markers_counts_and_coordinates() {
        assert_eq!(
            decode_relation_way_linestring_wkb(&[7; 9]),
            Err(RelationWayWkbError::InvalidByteOrder(7))
        );

        let mut empty = vec![1];
        empty.extend_from_slice(&2u32.to_le_bytes());
        empty.extend_from_slice(&0u32.to_le_bytes());
        assert_eq!(
            decode_relation_way_linestring_wkb(&empty),
            Err(RelationWayWkbError::TooFewPoints(0))
        );

        let mut invalid = vec![1];
        invalid.extend_from_slice(&2u32.to_le_bytes());
        invalid.extend_from_slice(&2u32.to_le_bytes());
        for (lon, lat) in [(f64::NAN, 0.0f64), (0.0, 0.0)] {
            invalid.extend_from_slice(&lon.to_le_bytes());
            invalid.extend_from_slice(&lat.to_le_bytes());
        }
        assert_eq!(
            decode_relation_way_linestring_wkb(&invalid),
            Err(RelationWayWkbError::InvalidCoordinate { index: 0 })
        );
    }

    /// The stitch and ring derivation exactly as the Overture UDF expresses
    /// them: rescan every remaining line from the start on each join. Kept as
    /// a test oracle so the endpoint-indexed implementation cannot drift.
    fn reference_rings(
        lines: Vec<Vec<CoordinateE7>>,
    ) -> (Option<Vec<Vec<CoordinateE7>>>, usize, usize) {
        let mut merged = Vec::new();
        let mut open_lines = Vec::new();
        for line in lines {
            if line.first() == line.last() {
                if line.len() > 3 {
                    merged.push(line);
                }
            } else {
                open_lines.push(line);
            }
        }

        let (mut joins, mut reversed) = (0usize, 0usize);
        while let Some(mut current_line) = open_lines.pop() {
            loop {
                let current_end = *current_line.last().unwrap();
                let found = open_lines.iter().enumerate().find_map(|(index, target)| {
                    if target.first() == Some(&current_end) {
                        Some((index, false))
                    } else if target.last() == Some(&current_end) {
                        Some((index, true))
                    } else {
                        None
                    }
                });
                let Some((target_index, reverse)) = found else {
                    break;
                };
                let target = open_lines.remove(target_index);
                if reverse {
                    current_line.extend(target.iter().rev().skip(1).copied());
                    reversed += 1;
                } else {
                    current_line.extend(target.iter().skip(1).copied());
                }
                joins += 1;
            }
            if current_line.len() > 3 && current_line.first() == current_line.last() {
                merged.push(current_line);
            } else {
                return (None, joins, reversed);
            }
        }

        let mut rings = Vec::new();
        for line in merged {
            let unique_count = line
                .iter()
                .map(|coordinate| coordinate.pack())
                .collect::<HashSet<_>>()
                .len();
            if line.len() - unique_count == 1 {
                rings.push(line);
            } else {
                rings.extend(split_cycles(line));
            }
        }
        (Some(rings), joins, reversed)
    }

    #[test]
    fn the_endpoint_index_reproduces_the_reference_stitch_exactly() {
        // Coordinates come from a deliberately small pool so that three or
        // more line ends routinely meet at one vertex. That is the only
        // situation in which "lowest surviving index" is distinguishable from
        // any other choice, and it is exactly what touching rings produce.
        let mut state = 0x2545_F491_4F6C_DD1Du64;
        let mut next = move |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };

        let pool: Vec<CoordinateE7> = (0..7)
            .map(|vertex| CoordinateE7::from_e7(vertex * 1_000, vertex * 2_000).unwrap())
            .collect();

        let mut closed_cases = 0;
        let mut split_cases = 0;
        for case in 0..12_000 {
            let line_count = 2 + next(6);
            let mut lines: Vec<Vec<CoordinateE7>> = Vec::new();
            for _ in 0..line_count {
                let point_count = 2 + next(4);
                let mut line: Vec<CoordinateE7> =
                    (0..point_count).map(|_| pool[next(pool.len())]).collect();
                // Reject adjacent duplicates: upstream way geometry never has
                // them, and they are not what this stage is being tested for.
                line.dedup();
                if line.len() >= 2 {
                    lines.push(line);
                }
            }
            if lines.len() < 2 {
                continue;
            }

            let members: Vec<RelationWayMemberRef<'_>> = (0..lines.len())
                .map(|index| RelationWayMemberRef {
                    way_id: index as i64,
                    position: index,
                    role: None,
                })
                .collect();
            let borrowed = lines.clone();
            let assembly = assemble_relation_rings(1, members, |way_id| {
                borrowed.get(way_id as usize).map(Vec::as_slice)
            })
            .expect("every generated line has at least two points");

            let (expected, joins, reversed) = reference_rings(lines);
            match (expected, assembly.outcome) {
                (None, RelationRingOutcome::Null(reason)) => {
                    assert_eq!(
                        reason,
                        NullRelationGeometryReason::UnclosedLinework,
                        "case {case}"
                    );
                }
                (Some(expected), RelationRingOutcome::Null(reason)) if expected.is_empty() => {
                    assert_eq!(
                        reason,
                        NullRelationGeometryReason::NoClosedRings,
                        "case {case}"
                    );
                }
                (Some(expected), RelationRingOutcome::Rings(rings)) => {
                    closed_cases += 1;
                    let actual: Vec<Vec<CoordinateE7>> =
                        rings.into_iter().map(|ring| ring.coordinates).collect();
                    if actual.len() > 1 {
                        split_cases += 1;
                    }
                    assert_eq!(actual, expected, "ring coordinates diverged in case {case}");
                    assert_eq!(assembly.stats.joins, joins, "join count, case {case}");
                    assert_eq!(
                        assembly.stats.reversed_joins, reversed,
                        "reversed joins, case {case}"
                    );
                }
                (expected, actual) => {
                    panic!("case {case} disagreed: reference {expected:?} vs {actual:?}")
                }
            }
        }

        // Guard the guard: a generator that stopped producing closed linework
        // would make every assertion above vacuous.
        assert!(closed_cases > 200, "only {closed_cases} cases closed");
        assert!(split_cases > 10, "only {split_cases} cases split cycles");
    }
}
