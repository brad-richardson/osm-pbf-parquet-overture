//! Experimental pure-Rust polygon topology for assembled OSM relation rings.
//!
//! This backend deliberately starts after [`crate::relation_topology`] has
//! reproduced Overture's direct-member selection and greedy ring stitching. It
//! uses an integer E7 grid and `i_overlay`'s OGC extraction to repair each ring,
//! then applies pairwise XOR in emitted-ring order. The fold has the same
//! two-level shape as Overture's current full build: consecutive groups of 700
//! rings are reduced first, then those group results are reduced in group order.
//!
//! This is an experiment, not a JTS/Sedona compatibility claim. `i_overlay`
//! nodes intersections on the integer grid, has its own repair/extraction
//! rules, and can therefore differ in coordinates, polygon structure, or even
//! topology from `ST_MakeValid` plus `ST_SymDifference`. Pairwise order and the
//! 700-ring boundary are intentionally fixed because integer noding makes XOR
//! observably non-associative for some inputs.

use std::error::Error;
use std::fmt;

use i_overlay::core::fill_rule::FillRule;
use i_overlay::core::overlay::{IntOverlayOptions, Overlay, ShapeType};
use i_overlay::core::overlay_rule::OverlayRule;
use i_overlay::i_float::int::point::IntPoint;
use i_overlay::i_shape::int::shape::IntShapes;
use rayon::prelude::*;

use crate::relation_topology::{OVERTURE_RELATION_XOR_GROUP_SIZE, RelationRing};

const E7_SCALE: f64 = 10_000_000.0;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IOverlayRelationTopologyBackend;

impl IOverlayRelationTopologyBackend {
    pub const CRATE_NAME: &'static str = "i_overlay";
    pub const CRATE_VERSION: &'static str = "8.0.0";
    pub const COORDINATE_TYPE: &'static str = "i64 E7";
    pub const FILL_RULE: &'static str = "EvenOdd";
    pub const OGC_EXTRACTION: bool = true;
    pub const JTS_EXACT: bool = false;

    pub fn build(
        self,
        rings: &[RelationRing],
    ) -> Result<IOverlayRelationTopologyResult, IOverlayRelationTopologyError> {
        build_relation_polygon_i_overlay(rings)
    }

    /// Build with independent first-level 700-ring groups scheduled on the
    /// current Rayon pool. Each group fold and the second-level fold remain
    /// sequential and group results are collected in input order, so this is
    /// byte-for-byte equivalent to [`Self::build`].
    pub fn build_parallel_first_level(
        self,
        rings: &[RelationRing],
        pool: &rayon::ThreadPool,
    ) -> Result<IOverlayRelationTopologyResult, IOverlayRelationTopologyError> {
        build_relation_polygon_i_overlay_parallel_first_level(rings, pool)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelationPolygonGeometryType {
    Polygon,
    MultiPolygon,
}

impl RelationPolygonGeometryType {
    pub fn geoparquet_name(self) -> &'static str {
        match self {
            Self::Polygon => "Polygon",
            Self::MultiPolygon => "MultiPolygon",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct EncodedRelationPolygonGeometry {
    pub geometry_type: RelationPolygonGeometryType,
    pub polygon_count: usize,
    pub ring_count: usize,
    /// Output contour vertices before WKB repeats each closing coordinate.
    pub vertex_count: usize,
    pub wkb: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IOverlayRelationTopologyStats {
    pub input_rings: usize,
    /// Includes the repeated closer supplied by the ring-stitching stage.
    pub input_points: usize,
    /// One `OverlayRule::Subject` operation per input ring.
    pub ring_repair_operations: usize,
    pub rings_repaired_to_empty: usize,
    pub first_level_groups: usize,
    pub first_level_xor_operations: usize,
    pub second_level_xor_operations: usize,
    pub output_polygons: usize,
    pub output_rings: usize,
    /// Output contour vertices before WKB closers are added.
    pub output_vertices: usize,
    /// Net signed twice-area in E7 squared units. OGC output orientation makes
    /// exterior contributions positive and hole contributions negative.
    pub output_signed_twice_area_e14: i128,
    pub output_wkb_bytes: usize,
}

impl IOverlayRelationTopologyStats {
    pub fn total_xor_operations(self) -> usize {
        self.first_level_xor_operations + self.second_level_xor_operations
    }

    pub fn total_overlay_operations(self) -> usize {
        self.ring_repair_operations + self.total_xor_operations()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct IOverlayRelationTopologyResult {
    /// `None` is the backend's null geometry result, including empty input and
    /// rings whose repaired/XOR result has no polygonal area.
    pub geometry: Option<EncodedRelationPolygonGeometry>,
    pub stats: IOverlayRelationTopologyStats,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IOverlayRelationTopologyError {
    InputRingTooShort {
        ring_index: usize,
        point_count: usize,
    },
    InputRingNotClosed {
        ring_index: usize,
    },
    OutputContourTooShort {
        polygon_index: usize,
        ring_index: usize,
        point_count: usize,
    },
    OutputContourZeroArea {
        polygon_index: usize,
        ring_index: usize,
    },
    WkbCountOverflow {
        item: &'static str,
        count: usize,
    },
}

impl fmt::Display for IOverlayRelationTopologyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InputRingTooShort {
                ring_index,
                point_count,
            } => write!(
                formatter,
                "relation ring {ring_index} has {point_count} points; a closed ring needs at least 4"
            ),
            Self::InputRingNotClosed { ring_index } => {
                write!(
                    formatter,
                    "relation ring {ring_index} is not explicitly closed"
                )
            }
            Self::OutputContourTooShort {
                polygon_index,
                ring_index,
                point_count,
            } => write!(
                formatter,
                "i_overlay polygon {polygon_index} ring {ring_index} has only {point_count} vertices"
            ),
            Self::OutputContourZeroArea {
                polygon_index,
                ring_index,
            } => write!(
                formatter,
                "i_overlay polygon {polygon_index} ring {ring_index} has zero signed area"
            ),
            Self::WkbCountOverflow { item, count } => {
                write!(formatter, "WKB {item} count {count} exceeds u32::MAX")
            }
        }
    }
}

impl Error for IOverlayRelationTopologyError {}

/// Repair and XOR stitched relation rings with the experimental pure-Rust
/// backend, returning little-endian 2D WKB or null when the result is empty.
pub fn build_relation_polygon_i_overlay(
    rings: &[RelationRing],
) -> Result<IOverlayRelationTopologyResult, IOverlayRelationTopologyError> {
    let (shapes, stats) = build_shapes(rings)?;
    finish_result(shapes, stats)
}

/// Parallelize only independent first-level 700-ring folds on the current
/// Rayon pool while preserving every specified operand and output order.
pub fn build_relation_polygon_i_overlay_parallel_first_level(
    rings: &[RelationRing],
    pool: &rayon::ThreadPool,
) -> Result<IOverlayRelationTopologyResult, IOverlayRelationTopologyError> {
    let (shapes, stats) = build_shapes_parallel_first_level(rings, pool)?;
    finish_result(shapes, stats)
}

fn finish_result(
    mut shapes: IntShapes<i64>,
    mut stats: IOverlayRelationTopologyStats,
) -> Result<IOverlayRelationTopologyResult, IOverlayRelationTopologyError> {
    if shapes.is_empty() {
        return Ok(IOverlayRelationTopologyResult {
            geometry: None,
            stats,
        });
    }

    // `IntOverlayOptions::ogc()` documents CCW exteriors and CW holes, but the
    // 8.0.0 OGC extractor can still emit a minority of interior contours in
    // the exterior direction for complex real-world overlays. Treat winding
    // as an output-boundary invariant instead of relying on that contract.
    // i128 keeps the shoelace sum exact across the full legal CRS84 E7 range.
    enforce_ogc_winding(&mut shapes)?;

    stats.output_polygons = shapes.len();
    stats.output_rings = shapes.iter().map(Vec::len).sum();
    stats.output_vertices = shapes
        .iter()
        .flat_map(|shape| shape.iter())
        .map(Vec::len)
        .sum();
    stats.output_signed_twice_area_e14 = signed_twice_area(&shapes);

    let geometry = encode_shapes_wkb(&shapes)?;
    stats.output_wkb_bytes = geometry.wkb.len();
    Ok(IOverlayRelationTopologyResult {
        geometry: Some(geometry),
        stats,
    })
}

fn build_shapes(
    rings: &[RelationRing],
) -> Result<(IntShapes<i64>, IOverlayRelationTopologyStats), IOverlayRelationTopologyError> {
    let stats = initial_stats_and_validate(rings)?;
    let group_results = rings
        .chunks(OVERTURE_RELATION_XOR_GROUP_SIZE)
        .map(fold_first_level_group)
        .collect();
    Ok(fold_second_level(group_results, stats))
}

fn build_shapes_parallel_first_level(
    rings: &[RelationRing],
    pool: &rayon::ThreadPool,
) -> Result<(IntShapes<i64>, IOverlayRelationTopologyStats), IOverlayRelationTopologyError> {
    let stats = initial_stats_and_validate(rings)?;
    // `par_chunks` is indexed: the Vec retains emitted group order even when a
    // later group finishes first. If called from a topology worker this nests
    // on that same dedicated pool rather than creating another thread set.
    let group_results = pool.install(|| {
        rings
            .par_chunks(OVERTURE_RELATION_XOR_GROUP_SIZE)
            .map(fold_first_level_group)
            .collect()
    });
    Ok(fold_second_level(group_results, stats))
}

fn initial_stats_and_validate(
    rings: &[RelationRing],
) -> Result<IOverlayRelationTopologyStats, IOverlayRelationTopologyError> {
    let stats = IOverlayRelationTopologyStats {
        input_rings: rings.len(),
        input_points: rings.iter().map(|ring| ring.coordinates.len()).sum(),
        ..IOverlayRelationTopologyStats::default()
    };
    validate_rings(rings)?;
    Ok(stats)
}

fn fold_first_level_group(
    group: &[RelationRing],
) -> (IntShapes<i64>, IOverlayRelationTopologyStats) {
    let mut stats = IOverlayRelationTopologyStats {
        first_level_groups: 1,
        ..IOverlayRelationTopologyStats::default()
    };
    let mut group_iter = group.iter();
    let Some(first) = group_iter.next() else {
        return (Vec::new(), IOverlayRelationTopologyStats::default());
    };
    let mut accumulator = repair_ring(first, &mut stats);
    for ring in group_iter {
        let operand = repair_ring(ring, &mut stats);
        accumulator = xor_shapes(&accumulator, &operand);
        stats.first_level_xor_operations += 1;
    }
    (accumulator, stats)
}

fn fold_second_level(
    group_results: Vec<(IntShapes<i64>, IOverlayRelationTopologyStats)>,
    mut stats: IOverlayRelationTopologyStats,
) -> (IntShapes<i64>, IOverlayRelationTopologyStats) {
    let mut groups = group_results.into_iter();
    let Some((mut accumulator, first_stats)) = groups.next() else {
        return (Vec::new(), stats);
    };
    add_first_level_stats(&mut stats, first_stats);
    for (group, group_stats) in groups {
        add_first_level_stats(&mut stats, group_stats);
        accumulator = xor_shapes(&accumulator, &group);
        stats.second_level_xor_operations += 1;
    }
    (accumulator, stats)
}

fn add_first_level_stats(
    total: &mut IOverlayRelationTopologyStats,
    group: IOverlayRelationTopologyStats,
) {
    total.ring_repair_operations += group.ring_repair_operations;
    total.rings_repaired_to_empty += group.rings_repaired_to_empty;
    total.first_level_groups += group.first_level_groups;
    total.first_level_xor_operations += group.first_level_xor_operations;
}

fn validate_rings(rings: &[RelationRing]) -> Result<(), IOverlayRelationTopologyError> {
    for (ring_index, ring) in rings.iter().enumerate() {
        if ring.coordinates.len() < 4 {
            return Err(IOverlayRelationTopologyError::InputRingTooShort {
                ring_index,
                point_count: ring.coordinates.len(),
            });
        }
        if ring.coordinates.first() != ring.coordinates.last() {
            return Err(IOverlayRelationTopologyError::InputRingNotClosed { ring_index });
        }
    }
    Ok(())
}

fn repair_ring(ring: &RelationRing, stats: &mut IOverlayRelationTopologyStats) -> IntShapes<i64> {
    // i_overlay closes contours implicitly. Supplying the stitcher's repeated
    // endpoint would add a zero-length final segment, so strip exactly one.
    let contour = ring.coordinates[..ring.coordinates.len() - 1]
        .iter()
        .map(|coordinate| {
            IntPoint::new(
                i64::from(coordinate.longitude_e7()),
                i64::from(coordinate.latitude_e7()),
            )
        })
        .collect::<Vec<_>>();

    let mut overlay =
        Overlay::<i64>::new_custom(contour.len(), IntOverlayOptions::ogc(), Default::default());
    overlay.add_contour(&contour, ShapeType::Subject);
    let repaired = overlay.overlay(OverlayRule::Subject, FillRule::EvenOdd);
    stats.ring_repair_operations += 1;
    if repaired.is_empty() {
        stats.rings_repaired_to_empty += 1;
    }
    repaired
}

fn xor_shapes(left: &IntShapes<i64>, right: &IntShapes<i64>) -> IntShapes<i64> {
    let mut overlay = Overlay::<i64>::with_shapes_options(
        left,
        right,
        IntOverlayOptions::ogc(),
        Default::default(),
    );
    overlay.overlay(OverlayRule::Xor, FillRule::EvenOdd)
}

fn encode_shapes_wkb(
    shapes: &IntShapes<i64>,
) -> Result<EncodedRelationPolygonGeometry, IOverlayRelationTopologyError> {
    let geometry_type = if shapes.len() == 1 {
        RelationPolygonGeometryType::Polygon
    } else {
        RelationPolygonGeometryType::MultiPolygon
    };
    let polygon_count = shapes.len();
    let ring_count = shapes.iter().map(Vec::len).sum();
    let vertex_count = shapes
        .iter()
        .flat_map(|shape| shape.iter())
        .map(Vec::len)
        .sum();
    let mut wkb = Vec::new();

    match geometry_type {
        RelationPolygonGeometryType::Polygon => {
            write_polygon_wkb(&mut wkb, &shapes[0], 0)?;
        }
        RelationPolygonGeometryType::MultiPolygon => {
            write_wkb_header(&mut wkb, 6);
            write_wkb_count(&mut wkb, "polygon", polygon_count)?;
            for (polygon_index, shape) in shapes.iter().enumerate() {
                write_polygon_wkb(&mut wkb, shape, polygon_index)?;
            }
        }
    }

    Ok(EncodedRelationPolygonGeometry {
        geometry_type,
        polygon_count,
        ring_count,
        vertex_count,
        wkb,
    })
}

fn write_polygon_wkb(
    wkb: &mut Vec<u8>,
    shape: &[Vec<IntPoint<i64>>],
    polygon_index: usize,
) -> Result<(), IOverlayRelationTopologyError> {
    write_wkb_header(wkb, 3);
    write_wkb_count(wkb, "ring", shape.len())?;
    for (ring_index, contour) in shape.iter().enumerate() {
        if contour.len() < 3 {
            return Err(IOverlayRelationTopologyError::OutputContourTooShort {
                polygon_index,
                ring_index,
                point_count: contour.len(),
            });
        }
        let explicitly_closed = contour.first() == contour.last();
        let point_count = contour.len() + usize::from(!explicitly_closed);
        write_wkb_count(wkb, "ring point", point_count)?;
        for point in contour {
            write_wkb_coordinate(wkb, point);
        }
        if !explicitly_closed {
            write_wkb_coordinate(wkb, &contour[0]);
        }
    }
    Ok(())
}

fn write_wkb_header(wkb: &mut Vec<u8>, geometry_type: u32) {
    wkb.push(1);
    wkb.extend_from_slice(&geometry_type.to_le_bytes());
}

fn write_wkb_count(
    wkb: &mut Vec<u8>,
    item: &'static str,
    count: usize,
) -> Result<(), IOverlayRelationTopologyError> {
    let count = u32::try_from(count)
        .map_err(|_| IOverlayRelationTopologyError::WkbCountOverflow { item, count })?;
    wkb.extend_from_slice(&count.to_le_bytes());
    Ok(())
}

fn write_wkb_coordinate(wkb: &mut Vec<u8>, point: &IntPoint<i64>) {
    let longitude = point.x as f64 / E7_SCALE;
    let latitude = point.y as f64 / E7_SCALE;
    wkb.extend_from_slice(&longitude.to_le_bytes());
    wkb.extend_from_slice(&latitude.to_le_bytes());
}

fn signed_twice_area(shapes: &IntShapes<i64>) -> i128 {
    shapes
        .iter()
        .flat_map(|shape| shape.iter())
        .map(|contour| contour_signed_twice_area(contour))
        .sum()
}

fn enforce_ogc_winding(shapes: &mut IntShapes<i64>) -> Result<(), IOverlayRelationTopologyError> {
    for (polygon_index, shape) in shapes.iter_mut().enumerate() {
        for (ring_index, contour) in shape.iter_mut().enumerate() {
            let area = contour_signed_twice_area(contour);
            if area == 0 {
                return Err(IOverlayRelationTopologyError::OutputContourZeroArea {
                    polygon_index,
                    ring_index,
                });
            }
            let wants_counterclockwise = ring_index == 0;
            if (wants_counterclockwise && area < 0) || (!wants_counterclockwise && area > 0) {
                contour.reverse();
            }
        }
    }
    Ok(())
}

fn contour_signed_twice_area(contour: &[IntPoint<i64>]) -> i128 {
    contour
        .iter()
        .zip(contour.iter().cycle().skip(1))
        .map(|(point, next)| {
            i128::from(point.x) * i128::from(next.y) - i128::from(next.x) * i128::from(point.y)
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::CoordinateE7;

    fn ring(points: &[(i32, i32)]) -> RelationRing {
        let mut coordinates = points
            .iter()
            .map(|&(longitude, latitude)| CoordinateE7::from_e7(longitude, latitude).unwrap())
            .collect::<Vec<_>>();
        if coordinates.first() != coordinates.last() {
            coordinates.push(coordinates[0]);
        }
        RelationRing { coordinates }
    }

    fn geometry(result: &IOverlayRelationTopologyResult) -> &EncodedRelationPolygonGeometry {
        result
            .geometry
            .as_ref()
            .expect("expected non-null geometry")
    }

    #[test]
    fn empty_input_returns_null_without_overlay_work() {
        let result = IOverlayRelationTopologyBackend.build(&[]).unwrap();
        assert!(result.geometry.is_none());
        assert_eq!(result.stats, IOverlayRelationTopologyStats::default());
        assert_eq!(IOverlayRelationTopologyBackend::CRATE_VERSION, "8.0.0");
    }

    #[test]
    fn zero_area_repair_returns_null_with_work_accounted() {
        let collinear = ring(&[(0, 0), (10, 0), (20, 0)]);
        let result = build_relation_polygon_i_overlay(&[collinear]).unwrap();

        assert!(result.geometry.is_none());
        assert_eq!(result.stats.input_rings, 1);
        assert_eq!(result.stats.ring_repair_operations, 1);
        assert_eq!(result.stats.rings_repaired_to_empty, 1);
        assert_eq!(result.stats.first_level_groups, 1);
        assert_eq!(result.stats.output_wkb_bytes, 0);
    }

    #[test]
    fn bowtie_is_repaired_to_two_triangles_but_not_claimed_as_jts_parity() {
        let bowtie = ring(&[(0, 0), (0, 10), (10, 0), (10, 10)]);
        let result = build_relation_polygon_i_overlay(&[bowtie]).unwrap();
        let geometry = geometry(&result);

        assert_eq!(
            geometry.geometry_type,
            RelationPolygonGeometryType::MultiPolygon
        );
        assert_eq!(geometry.polygon_count, 2);
        assert_eq!(geometry.ring_count, 2);
        assert_eq!(result.stats.ring_repair_operations, 1);
        assert_eq!(result.stats.total_xor_operations(), 0);
        assert_eq!(result.stats.output_signed_twice_area_e14, 100);
        assert_wkb_contract(geometry);
    }

    #[test]
    fn xor_assigns_a_contained_ring_as_a_hole_without_using_member_roles() {
        let outer = ring(&[(0, 0), (100, 0), (100, 100), (0, 100)]);
        let inner = ring(&[(25, 25), (75, 25), (75, 75), (25, 75)]);
        let result = build_relation_polygon_i_overlay(&[outer, inner]).unwrap();
        let geometry = geometry(&result);

        assert_eq!(geometry.geometry_type, RelationPolygonGeometryType::Polygon);
        assert_eq!(geometry.polygon_count, 1);
        assert_eq!(geometry.ring_count, 2);
        assert_eq!(result.stats.output_signed_twice_area_e14, 15_000);
        assert_eq!(result.stats.first_level_xor_operations, 1);
        assert_eq!(result.stats.second_level_xor_operations, 0);
        assert_wkb_contract(geometry);
    }

    #[test]
    fn final_output_boundary_enforces_ogc_winding_before_stats_and_wkb() {
        // Model the i_overlay 8.0.0 lapse seen on Maine relation 331880: the
        // shape hierarchy is right, but both the exterior and hole arrive in
        // the opposite direction from the documented output contract.
        let shapes = vec![vec![
            vec![
                IntPoint::new(0, 0),
                IntPoint::new(0, 10),
                IntPoint::new(10, 10),
                IntPoint::new(10, 0),
            ],
            vec![
                IntPoint::new(2, 2),
                IntPoint::new(8, 2),
                IntPoint::new(8, 8),
                IntPoint::new(2, 8),
            ],
        ]];

        assert_eq!(contour_signed_twice_area(&shapes[0][0]), -200);
        assert_eq!(contour_signed_twice_area(&shapes[0][1]), 72);

        let result = finish_result(shapes, IOverlayRelationTopologyStats::default()).unwrap();
        let geometry = geometry(&result);

        assert_eq!(result.stats.output_signed_twice_area_e14, 128);
        assert_wkb_contract(geometry);
    }

    #[test]
    fn final_output_boundary_rejects_a_zero_area_contour() {
        let shapes = vec![vec![vec![
            IntPoint::new(0, 0),
            IntPoint::new(1, 0),
            IntPoint::new(2, 0),
        ]]];

        assert_eq!(
            finish_result(shapes, IOverlayRelationTopologyStats::default()),
            Err(IOverlayRelationTopologyError::OutputContourZeroArea {
                polygon_index: 0,
                ring_index: 0,
            })
        );
    }

    #[test]
    fn disjoint_rings_serialize_as_little_endian_multipolygon() {
        let left = ring(&[(0, 0), (10, 0), (10, 10), (0, 10)]);
        let right = ring(&[(20, 0), (30, 0), (30, 10), (20, 10)]);
        let result = build_relation_polygon_i_overlay(&[left, right]).unwrap();
        let geometry = geometry(&result);

        assert_eq!(
            geometry.geometry_type,
            RelationPolygonGeometryType::MultiPolygon
        );
        assert_eq!(geometry.polygon_count, 2);
        assert_eq!(geometry.ring_count, 2);
        assert_eq!(geometry.wkb[0], 1);
        assert_eq!(read_u32(&geometry.wkb, 1), 6);
        assert_eq!(result.stats.output_signed_twice_area_e14, 400);
        assert_wkb_contract(geometry);
    }

    #[test]
    fn i64_overlay_covers_full_legal_crs84_e7_bounds() {
        let globe = ring(&[
            (-1_800_000_000, -900_000_000),
            (1_800_000_000, -900_000_000),
            (1_800_000_000, 900_000_000),
            (-1_800_000_000, 900_000_000),
        ]);
        let inset = ring(&[
            (-1_700_000_000, -800_000_000),
            (1_700_000_000, -800_000_000),
            (1_700_000_000, 800_000_000),
            (-1_700_000_000, 800_000_000),
        ]);
        let (shapes, stats) = build_shapes(&[globe, inset]).unwrap();

        assert_eq!(shapes.len(), 1);
        assert_eq!(shapes[0].len(), 2);
        assert_eq!(signed_twice_area(&shapes), 2_080_000_000_000_000_000);
        assert_eq!(stats.total_overlay_operations(), 3);
        assert!(shapes.iter().flatten().flatten().all(|point| {
            (-1_800_000_000..=1_800_000_000).contains(&point.x)
                && (-900_000_000..=900_000_000).contains(&point.y)
        }));
    }

    #[test]
    fn staged_three_triangle_xor_differs_from_one_pass_even_odd_repair() {
        // Found deterministically by the local topology evaluation harness.
        // Integer intersection rounding makes this a concrete warning against
        // replacing the specified fold with one n-ary parity operation.
        let triangles = [
            ring(&[(7, -15), (0, 2), (15, 5)]),
            ring(&[(-3, 15), (15, 1), (-8, 6)]),
            ring(&[(0, -13), (7, 6), (4, -6)]),
        ];
        let (staged, stats) = build_shapes(&triangles).unwrap();
        let one_pass = repair_all_at_once_for_test(&triangles);
        let difference = xor_shapes(&staged, &one_pass);

        assert_eq!(staged.len(), 5);
        assert_eq!(one_pass.len(), 4);
        assert!(!difference.is_empty());
        assert_eq!(stats.first_level_groups, 1);
        assert_eq!(stats.first_level_xor_operations, 2);
        assert_eq!(stats.second_level_xor_operations, 0);
    }

    #[test]
    fn fixed_700_ring_boundary_uses_two_fold_levels() {
        let disjoint = [
            ring(&[(0, 0), (10, 0), (10, 10), (0, 10)]),
            ring(&[(20, 0), (30, 0), (30, 10), (20, 10)]),
            ring(&[(40, 0), (50, 0), (50, 10), (40, 10)]),
        ];
        // Three distinct operands keep both 700-ring group results and the
        // second-level XOR nontrivial without growing an enormous accumulator.
        let rings = (0..OVERTURE_RELATION_XOR_GROUP_SIZE + 1)
            .map(|index| disjoint[index % disjoint.len()].clone())
            .collect::<Vec<_>>();
        let result = build_relation_polygon_i_overlay(&rings).unwrap();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let parallel =
            build_relation_polygon_i_overlay_parallel_first_level(&rings, &pool).unwrap();

        assert!(result.geometry.is_some());
        assert_eq!(result.stats.ring_repair_operations, 701);
        assert_eq!(result.stats.first_level_groups, 2);
        assert_eq!(result.stats.first_level_xor_operations, 699);
        assert_eq!(result.stats.second_level_xor_operations, 1);
        assert_eq!(result.stats.total_xor_operations(), 700);
        assert_eq!(
            parallel, result,
            "parallel first-level groups changed WKB bytes or operation stats"
        );
    }

    #[test]
    fn rejects_broken_ring_contract_before_overlay() {
        let short = RelationRing {
            coordinates: vec![
                CoordinateE7::from_e7(0, 0).unwrap(),
                CoordinateE7::from_e7(1, 0).unwrap(),
                CoordinateE7::from_e7(0, 0).unwrap(),
            ],
        };
        assert_eq!(
            build_relation_polygon_i_overlay(&[short]),
            Err(IOverlayRelationTopologyError::InputRingTooShort {
                ring_index: 0,
                point_count: 3,
            })
        );

        let open = RelationRing {
            coordinates: vec![
                CoordinateE7::from_e7(0, 0).unwrap(),
                CoordinateE7::from_e7(1, 0).unwrap(),
                CoordinateE7::from_e7(1, 1).unwrap(),
                CoordinateE7::from_e7(0, 1).unwrap(),
            ],
        };
        assert_eq!(
            build_relation_polygon_i_overlay(&[open]),
            Err(IOverlayRelationTopologyError::InputRingNotClosed { ring_index: 0 })
        );
    }

    fn repair_all_at_once_for_test(rings: &[RelationRing]) -> IntShapes<i64> {
        let contours = rings
            .iter()
            .map(|ring| {
                ring.coordinates[..ring.coordinates.len() - 1]
                    .iter()
                    .map(|coordinate| {
                        IntPoint::new(
                            i64::from(coordinate.longitude_e7()),
                            i64::from(coordinate.latitude_e7()),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let capacity = contours.iter().map(Vec::len).sum();
        let mut overlay =
            Overlay::<i64>::new_custom(capacity, IntOverlayOptions::ogc(), Default::default());
        overlay.add_contours(&contours, ShapeType::Subject);
        overlay.overlay(OverlayRule::Subject, FillRule::EvenOdd)
    }

    fn read_u32(bytes: &[u8], offset: usize) -> u32 {
        u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
    }

    fn assert_wkb_contract(geometry: &EncodedRelationPolygonGeometry) {
        let mut offset = 0;
        let polygons = match geometry.geometry_type {
            RelationPolygonGeometryType::Polygon => 1,
            RelationPolygonGeometryType::MultiPolygon => {
                assert_eq!(geometry.wkb[offset], 1);
                assert_eq!(read_u32(&geometry.wkb, offset + 1), 6);
                let count = read_u32(&geometry.wkb, offset + 5) as usize;
                offset += 9;
                count
            }
        };
        assert_eq!(polygons, geometry.polygon_count);

        let mut rings = 0;
        let mut vertices = 0;
        for _ in 0..polygons {
            assert_eq!(geometry.wkb[offset], 1);
            assert_eq!(read_u32(&geometry.wkb, offset + 1), 3);
            let ring_count = read_u32(&geometry.wkb, offset + 5) as usize;
            offset += 9;
            rings += ring_count;
            for ring_index in 0..ring_count {
                let point_count = read_u32(&geometry.wkb, offset) as usize;
                offset += 4;
                assert!(point_count >= 4);
                let points = (0..point_count)
                    .map(|point_index| {
                        let point_offset = offset + point_index * 16;
                        let longitude = f64::from_le_bytes(
                            geometry.wkb[point_offset..point_offset + 8]
                                .try_into()
                                .unwrap(),
                        );
                        let latitude = f64::from_le_bytes(
                            geometry.wkb[point_offset + 8..point_offset + 16]
                                .try_into()
                                .unwrap(),
                        );
                        IntPoint::new(
                            (longitude * E7_SCALE).round() as i64,
                            (latitude * E7_SCALE).round() as i64,
                        )
                    })
                    .collect::<Vec<_>>();
                assert_eq!(points.first(), points.last());
                let area = contour_signed_twice_area(&points);
                if ring_index == 0 {
                    assert!(area > 0, "exterior WKB ring must be counterclockwise");
                } else {
                    assert!(area < 0, "interior WKB ring must be clockwise");
                }
                vertices += point_count - 1;
                offset += point_count * 16;
            }
        }
        assert_eq!(offset, geometry.wkb.len());
        assert_eq!(rings, geometry.ring_count);
        assert_eq!(vertices, geometry.vertex_count);
    }
}
