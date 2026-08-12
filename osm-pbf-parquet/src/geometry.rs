//! Node/way geometry semantics shared by geometry experiments.
//!
//! This module deliberately has no Arrow, Parquet, GEOS, or database
//! dependency. A future phase-aware PBF pipeline can feed it packed node
//! coordinates and write the returned WKB immediately. For valid OSM
//! geometries the rules mirror the current Overture/Sedona node and initial-way
//! construction stages; relation assembly and invalid-polygon repair are
//! separate concerns.

/// OSM coordinates quantized to the seven decimal places used by Overture.
///
/// Both valid longitude and latitude ranges fit in `i32` at this scale. The
/// packed node index can therefore store one coordinate in exactly eight
/// bytes without floating-point ambiguity.
use crate::geo_wkb::{Bounds, GeometryType, ParsedGeometry};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinateE7 {
    lon: i32,
    lat: i32,
}

impl CoordinateE7 {
    const SCALE: f64 = 10_000_000.0;
    const VALID_BIT: u64 = 1 << 63;
    const LON_OFFSET: i64 = 1_800_000_000;
    const LAT_OFFSET: i64 = 900_000_000;

    pub fn from_e7(lon: i32, lat: i32) -> Option<Self> {
        if !(-1_800_000_000..=1_800_000_000).contains(&lon)
            || !(-900_000_000..=900_000_000).contains(&lat)
        {
            return None;
        }
        Some(Self { lon, lat })
    }

    pub fn from_degrees(lon: f64, lat: f64) -> Option<Self> {
        if !lon.is_finite()
            || !lat.is_finite()
            || !(-180.0..=180.0).contains(&lon)
            || !(-90.0..=90.0).contains(&lat)
        {
            return None;
        }
        Self::from_e7(
            // JTS PrecisionModel delegates to Java Math.round, whose exact
            // negative half-ties go toward positive infinity. Rust's
            // f64::round goes away from zero and would differ on PBFs with
            // finer-than-E7 granularity.
            (lon * Self::SCALE + 0.5).floor() as i32,
            (lat * Self::SCALE + 0.5).floor() as i32,
        )
    }

    pub fn longitude_e7(self) -> i32 {
        self.lon
    }

    pub fn latitude_e7(self) -> i32 {
        self.lat
    }

    pub fn longitude(self) -> f64 {
        f64::from(self.lon) / Self::SCALE
    }

    pub fn latitude(self) -> f64 {
        f64::from(self.lat) / Self::SCALE
    }

    /// Pack a valid coordinate into one non-zero `u64` for a dense node index.
    /// Zero remains the missing-node sentinel.
    pub fn pack(self) -> u64 {
        let lon = (i64::from(self.lon) + Self::LON_OFFSET) as u64;
        let lat = (i64::from(self.lat) + Self::LAT_OFFSET) as u64;
        Self::VALID_BIT | (lat << 32) | lon
    }

    pub fn unpack(packed: u64) -> Option<Self> {
        if packed & Self::VALID_BIT == 0 {
            return None;
        }
        let lon = (packed & u64::from(u32::MAX)) as i64 - Self::LON_OFFSET;
        let lat = ((packed & !Self::VALID_BIT) >> 32) as i64 - Self::LAT_OFFSET;
        Self::from_e7(i32::try_from(lon).ok()?, i32::try_from(lat).ok()?)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WayGeometryType {
    LineString,
    Polygon,
}

impl WayGeometryType {
    pub fn geoparquet_name(self) -> &'static str {
        match self {
            Self::LineString => "LineString",
            Self::Polygon => "Polygon",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct EncodedWayGeometry {
    pub geometry_type: WayGeometryType,
    pub point_count: usize,
    pub wkb: Vec<u8>,
    /// Degree-space bounds of `wkb`, derived from the same coordinates it was
    /// written from. Byte-for-byte equal to parsing `wkb` back, because the
    /// encoder writes exactly these `f64` values and min/max is exact.
    pub(crate) bounds: Option<Bounds>,
}

impl EncodedWayGeometry {
    /// What a writer would otherwise recover by re-parsing `wkb`.
    pub(crate) fn digest(&self) -> ParsedGeometry {
        ParsedGeometry {
            geometry_type: match self.geometry_type {
                WayGeometryType::LineString => GeometryType::LineString,
                WayGeometryType::Polygon => GeometryType::Polygon,
            },
            bounds: self.bounds,
        }
    }
}

/// The digest of a Point WKB, which is fully determined by its coordinate.
pub(crate) fn point_digest(coordinate: CoordinateE7) -> ParsedGeometry {
    ParsedGeometry {
        geometry_type: GeometryType::Point,
        bounds: Some(Bounds::point(coordinate.longitude(), coordinate.latitude())),
    }
}

/// Bounds over the degree values the encoders write for `points`.
fn degree_bounds(points: &[CoordinateE7]) -> Option<Bounds> {
    let mut points = points.iter();
    let first = points.next()?;
    let mut bounds = Bounds::point(first.longitude(), first.latitude());
    for point in points {
        bounds.add(point.longitude(), point.latitude());
    }
    Some(bounds)
}

/// Encode a 2D little-endian WKB Point after Overture's 7dp quantization.
/// Invalid/non-finite coordinates return null-equivalent `None`.
pub fn encode_node_wkb(lon: f64, lat: f64) -> Option<Vec<u8>> {
    let coordinate = CoordinateE7::from_degrees(lon, lat)?;
    Some(encode_coordinate_point_wkb(coordinate).to_vec())
}

/// Encode an already-quantized coordinate as a stack-sized WKB Point.
///
/// The streaming pipeline uses this form to avoid a heap allocation for every
/// node while retaining [`encode_node_wkb`] as the convenient checked API.
pub fn encode_coordinate_point_wkb(coordinate: CoordinateE7) -> [u8; 21] {
    let mut wkb = [0u8; 21];
    wkb[0] = 1; // little endian
    wkb[1..5].copy_from_slice(&1u32.to_le_bytes());
    wkb[5..13].copy_from_slice(&coordinate.longitude().to_le_bytes());
    wkb[13..21].copy_from_slice(&coordinate.latitude().to_le_bytes());
    wkb
}

/// Resolve Overture-compatible initial way geometry from ordered coordinates.
///
/// `None` coordinates model unresolved refs and are discarded, matching the
/// reference inner join. Adjacent duplicate coordinates are then removed. A
/// way with fewer than two remaining points has null geometry.
///
/// Valid Polygon rings are forced counter-clockwise with exact E7 shoelace
/// arithmetic. JTS uses a different cap-orientation algorithm for invalid or
/// degenerate rings, so their ring order is deliberately not an exact-byte
/// compatibility promise at this construction stage.
pub fn encode_way_wkb<'a, C, P, T>(coordinates: C, tags: T) -> Option<EncodedWayGeometry>
where
    C: IntoIterator<Item = P>,
    P: Into<Option<CoordinateE7>>,
    T: IntoIterator<Item = (&'a str, &'a str)>,
{
    encode_resolved_way_wkb(resolve_way_coordinates(coordinates), tags)
}

/// Apply Overture's way-ref join semantics without encoding geometry.
///
/// Unresolved coordinates are discarded and adjacent equal coordinates are
/// collapsed. Keeping this operation separate lets relation inputs reuse the
/// exact resolved LineString while a public way may independently become a
/// Polygon.
pub fn resolve_way_coordinates<C, P>(coordinates: C) -> Vec<CoordinateE7>
where
    C: IntoIterator<Item = P>,
    P: Into<Option<CoordinateE7>>,
{
    // The ref count is known at every call site, so let the iterator hand over
    // its lower bound rather than replaying the doubling ladder per way.
    let coordinates = coordinates.into_iter();
    let mut points = Vec::with_capacity(coordinates.size_hint().0);
    for coordinate in coordinates {
        let Some(coordinate) = coordinate.into() else {
            continue;
        };
        if points.last() != Some(&coordinate) {
            points.push(coordinate);
        }
    }
    points
}

/// Encode a way from coordinates already resolved and adjacent-deduplicated
/// by [`resolve_way_coordinates`].
pub fn encode_resolved_way_wkb<'a, T>(
    mut points: Vec<CoordinateE7>,
    tags: T,
) -> Option<EncodedWayGeometry>
where
    T: IntoIterator<Item = (&'a str, &'a str)>,
{
    if points.len() <= 1 {
        return None;
    }

    let is_polygon =
        points.len() > 3 && points.first() == points.last() && tags_are_polygonal(tags);
    let geometry_type = if is_polygon {
        force_counter_clockwise(&mut points);
        WayGeometryType::Polygon
    } else {
        WayGeometryType::LineString
    };
    let wkb = match geometry_type {
        WayGeometryType::LineString => encode_linestring(&points),
        WayGeometryType::Polygon => encode_polygon(&points),
    };
    Some(EncodedWayGeometry {
        geometry_type,
        point_count: points.len(),
        bounds: degree_bounds(&points),
        wkb,
    })
}

/// Whether [`encode_relation_way_linestring_wkb`] would return geometry.
///
/// Callers that only need the null/non-null distinction, such as the inline
/// layouts that never publish a `type=relation_way` partition, use this to
/// avoid encoding WKB they would immediately drop.
pub fn relation_way_linestring_is_publishable(points: &[CoordinateE7]) -> bool {
    points.len() > 1
}

/// Encode the raw resolved LineString consumed by Overture relation assembly.
///
/// This deliberately ignores area tags: the planet relation path consumes
/// the pre-polygonized way LineString, even when the same way is emitted as a
/// Polygon in the ordinary way partition.
pub fn encode_relation_way_linestring_wkb(points: &[CoordinateE7]) -> Option<EncodedWayGeometry> {
    if !relation_way_linestring_is_publishable(points) {
        return None;
    }
    Some(EncodedWayGeometry {
        geometry_type: WayGeometryType::LineString,
        point_count: points.len(),
        bounds: degree_bounds(points),
        wkb: encode_linestring(points),
    })
}

fn tags_are_polygonal<'a, T>(tags: T) -> bool
where
    T: IntoIterator<Item = (&'a str, &'a str)>,
{
    let mut qualifies = false;
    let mut area_no = false;
    for (key, value) in tags {
        if key == "area" && value == "no" {
            area_no = true;
        }
        qualifies |= match key {
            "boundary" => value != "place",
            "leisure" => value != "track",
            "aeroway" | "amenity" | "building" | "building:part" | "golf" | "harbour"
            | "historic" | "landuse" | "man_made" | "military" | "natural" | "office" | "place"
            | "power" | "public_transport" | "shop" | "sport" | "tourism" | "water"
            | "waterway" | "wetland" | "area" => true,
            _ => key.starts_with("area:"),
        };
    }
    qualifies && !area_no
}

fn force_counter_clockwise(points: &mut [CoordinateE7]) {
    // Integer shoelace arithmetic avoids cancellation at large longitude/
    // latitude offsets. i128 leaves ample room even for extremely large ways.
    let signed_twice_area: i128 = points
        .iter()
        .zip(points.iter().cycle().skip(1))
        .map(|(point, next)| {
            i128::from(point.lon) * i128::from(next.lat)
                - i128::from(next.lon) * i128::from(point.lat)
        })
        .sum();
    if signed_twice_area < 0 {
        points.reverse();
    }
}

fn encode_linestring(points: &[CoordinateE7]) -> Vec<u8> {
    let mut wkb = Vec::with_capacity(9 + 16 * points.len());
    write_header(&mut wkb, 2);
    write_count(&mut wkb, points.len());
    for &point in points {
        write_coordinate(&mut wkb, point);
    }
    wkb
}

fn encode_polygon(points: &[CoordinateE7]) -> Vec<u8> {
    let mut wkb = Vec::with_capacity(13 + 16 * points.len());
    write_header(&mut wkb, 3);
    // Initial OSM way polygons have one exterior ring and no holes.
    wkb.extend_from_slice(&1u32.to_le_bytes());
    write_count(&mut wkb, points.len());
    for &point in points {
        write_coordinate(&mut wkb, point);
    }
    wkb
}

fn write_header(wkb: &mut Vec<u8>, geometry_type: u32) {
    wkb.push(1); // little endian
    wkb.extend_from_slice(&geometry_type.to_le_bytes());
}

fn write_count(wkb: &mut Vec<u8>, count: usize) {
    let count = u32::try_from(count).expect("a WKB geometry cannot exceed u32::MAX points");
    wkb.extend_from_slice(&count.to_le_bytes());
}

fn write_coordinate(wkb: &mut Vec<u8>, coordinate: CoordinateE7) {
    wkb.extend_from_slice(&coordinate.longitude().to_le_bytes());
    wkb.extend_from_slice(&coordinate.latitude().to_le_bytes());
}

#[cfg(test)]
mod tests {

    #[test]
    fn encoder_digests_match_parsing_the_wkb_back() {
        // The writers trust these digests instead of re-parsing, so a
        // disagreement would silently corrupt GeoParquet bbox columns and the
        // footer geometry_types/bbox metadata.
        use crate::geo_wkb::parse_wkb;

        let coordinates = [
            (0, 0),
            (-1_800_000_000, -900_000_000),
            (1_800_000_000, 900_000_000),
            (-691_234_567, 437_654_321),
            (1, -1),
        ];
        for (lon, lat) in coordinates {
            let point = CoordinateE7::from_e7(lon, lat).unwrap();
            let wkb = encode_coordinate_point_wkb(point);
            assert_eq!(
                point_digest(point),
                parse_wkb(&wkb).unwrap(),
                "point digest for ({lon}, {lat})"
            );
        }

        let square = [
            CoordinateE7::from_e7(0, 0).unwrap(),
            CoordinateE7::from_e7(10_000_000, 0).unwrap(),
            CoordinateE7::from_e7(10_000_000, 10_000_000).unwrap(),
            CoordinateE7::from_e7(0, 10_000_000).unwrap(),
            CoordinateE7::from_e7(0, 0).unwrap(),
        ];
        // Clockwise, so the polygon path also exercises CCW reversal, which
        // reorders coordinates without changing their extent.
        let clockwise = [
            CoordinateE7::from_e7(0, 0).unwrap(),
            CoordinateE7::from_e7(0, 10_000_000).unwrap(),
            CoordinateE7::from_e7(10_000_000, 10_000_000).unwrap(),
            CoordinateE7::from_e7(10_000_000, 0).unwrap(),
            CoordinateE7::from_e7(0, 0).unwrap(),
        ];
        let open = &square[..3];

        for (label, points, tags) in [
            (
                "closed area way",
                square.to_vec(),
                vec![("building", "yes")],
            ),
            (
                "clockwise area way",
                clockwise.to_vec(),
                vec![("building", "yes")],
            ),
            ("closed untagged way", square.to_vec(), vec![]),
            ("open way", open.to_vec(), vec![("highway", "path")]),
        ] {
            let encoded = encode_resolved_way_wkb(points, tags).expect("way encodes");
            assert_eq!(
                encoded.digest(),
                parse_wkb(&encoded.wkb).unwrap(),
                "{label} digest"
            );
        }

        let relation_line =
            encode_relation_way_linestring_wkb(&square).expect("relation member encodes");
        assert_eq!(
            relation_line.digest(),
            parse_wkb(&relation_line.wkb).unwrap(),
            "relation member digest"
        );
    }

    #[test]
    fn the_publishable_predicate_agrees_with_the_relation_way_encoder() {
        // The way loop uses the predicate to skip encoding WKB it would drop.
        // If the two ever disagree, relation-member null accounting silently
        // stops matching the published type=relation_way partition.
        let a = CoordinateE7::from_e7(10, 20).unwrap();
        let b = CoordinateE7::from_e7(30, 40).unwrap();
        for points in [vec![], vec![a], vec![a, b], vec![a, b, a]] {
            assert_eq!(
                relation_way_linestring_is_publishable(&points),
                encode_relation_way_linestring_wkb(&points).is_some(),
                "disagreement for {} points",
                points.len()
            );
        }
    }
    use super::*;

    fn coordinate(lon: f64, lat: f64) -> CoordinateE7 {
        CoordinateE7::from_degrees(lon, lat).unwrap()
    }

    fn geometry_type(wkb: &[u8]) -> u32 {
        u32::from_le_bytes(wkb[1..5].try_into().unwrap())
    }

    fn point_count(wkb: &[u8]) -> u32 {
        let offset = if geometry_type(wkb) == 3 { 9 } else { 5 };
        u32::from_le_bytes(wkb[offset..offset + 4].try_into().unwrap())
    }

    fn read_points(wkb: &[u8]) -> Vec<(f64, f64)> {
        let offset = if geometry_type(wkb) == 3 { 13 } else { 9 };
        wkb[offset..]
            .chunks_exact(16)
            .map(|bytes| {
                (
                    f64::from_le_bytes(bytes[..8].try_into().unwrap()),
                    f64::from_le_bytes(bytes[8..].try_into().unwrap()),
                )
            })
            .collect()
    }

    #[test]
    fn point_is_little_endian_lon_lat_at_seven_decimals() {
        let wkb = encode_node_wkb(11.62840177902, 52.12240315616).unwrap();
        assert_eq!(wkb.len(), 21);
        assert_eq!(geometry_type(&wkb), 1);
        assert_eq!(
            (
                f64::from_le_bytes(wkb[5..13].try_into().unwrap()),
                f64::from_le_bytes(wkb[13..21].try_into().unwrap()),
            ),
            (11.6284018, 52.1224032)
        );
    }

    #[test]
    fn prequantized_point_matches_checked_encoder() {
        let coordinate = coordinate(-69.12345678, 44.76543214);
        assert_eq!(
            encode_coordinate_point_wkb(coordinate).as_slice(),
            encode_node_wkb(-69.12345678, 44.76543214)
                .unwrap()
                .as_slice()
        );
    }

    #[test]
    fn seven_decimal_half_ties_match_jts() {
        assert_eq!(coordinate(-0.00000005, -0.00000015).lon, 0);
        assert_eq!(coordinate(-0.00000005, -0.00000015).lat, -1);
        assert_eq!(coordinate(0.00000005, 0.00000015).lon, 1);
        assert_eq!(coordinate(0.00000005, 0.00000015).lat, 2);
    }

    #[test]
    fn open_area_way_stays_linestring() {
        let geometry = encode_way_wkb(
            [
                coordinate(0.0, 0.0),
                coordinate(1.0, 0.0),
                coordinate(1.0, 1.0),
            ],
            [("building", "yes")],
        )
        .unwrap();
        assert_eq!(geometry.geometry_type, WayGeometryType::LineString);
        assert_eq!(geometry_type(&geometry.wkb), 2);
        assert_eq!(point_count(&geometry.wkb), 3);
    }

    #[test]
    fn clockwise_area_way_becomes_ccw_polygon() {
        let points = [
            coordinate(0.0, 0.0),
            coordinate(0.0, 1.0),
            coordinate(1.0, 1.0),
            coordinate(1.0, 0.0),
            coordinate(0.0, 0.0),
        ];
        let geometry = encode_way_wkb(points, [("building", "yes")]).unwrap();
        assert_eq!(geometry.geometry_type, WayGeometryType::Polygon);
        assert_eq!(geometry_type(&geometry.wkb), 3);
        assert_eq!(point_count(&geometry.wkb), 5);
        assert_eq!(
            read_points(&geometry.wkb),
            vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0),]
        );

        let relation_geometry = encode_relation_way_linestring_wkb(&points).unwrap();
        assert_eq!(relation_geometry.geometry_type, WayGeometryType::LineString);
        assert_eq!(geometry_type(&relation_geometry.wkb), 2);
        assert_eq!(
            read_points(&relation_geometry.wkb),
            points
                .iter()
                .map(|point| { (point.longitude(), point.latitude()) })
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn closure_without_area_tag_stays_linestring() {
        let geometry = encode_way_wkb(
            [
                coordinate(0.0, 0.0),
                coordinate(1.0, 0.0),
                coordinate(1.0, 1.0),
                coordinate(0.0, 0.0),
            ],
            [("highway", "residential")],
        )
        .unwrap();
        assert_eq!(geometry.geometry_type, WayGeometryType::LineString);
    }

    #[test]
    fn area_no_overrides_other_polygon_tags() {
        let points = [
            coordinate(0.0, 0.0),
            coordinate(1.0, 0.0),
            coordinate(1.0, 1.0),
            coordinate(0.0, 0.0),
        ];
        let geometry = encode_way_wkb(points, [("building", "yes"), ("area", "no")]).unwrap();
        assert_eq!(geometry.geometry_type, WayGeometryType::LineString);
    }

    #[test]
    fn overture_tag_exceptions_and_area_prefix_are_exact() {
        let ring = [
            coordinate(0.0, 0.0),
            coordinate(1.0, 0.0),
            coordinate(1.0, 1.0),
            coordinate(0.0, 0.0),
        ];
        for (tags, expected) in [
            (vec![("boundary", "place")], WayGeometryType::LineString),
            (
                vec![("boundary", "administrative")],
                WayGeometryType::Polygon,
            ),
            (vec![("leisure", "track")], WayGeometryType::LineString),
            (vec![("sport", "track")], WayGeometryType::Polygon),
            (vec![("area:highway", "yes")], WayGeometryType::Polygon),
        ] {
            assert_eq!(encode_way_wkb(ring, tags).unwrap().geometry_type, expected);
        }
    }

    #[test]
    fn missing_refs_and_adjacent_equal_coordinates_are_removed_first() {
        let a = coordinate(0.0, 0.0);
        let b = coordinate(1.0, 0.0);
        let geometry = encode_way_wkb([Some(a), None, Some(a), Some(b)], []).unwrap();
        assert_eq!(geometry.point_count, 2);
        assert_eq!(read_points(&geometry.wkb), vec![(0.0, 0.0), (1.0, 0.0)]);
        assert!(encode_way_wkb([Some(a), None, Some(a)], []).is_none());
    }

    #[test]
    fn non_adjacent_repeated_coordinate_is_preserved() {
        let a = coordinate(0.0, 0.0);
        let b = coordinate(1.0, 0.0);
        let geometry = encode_way_wkb([a, b, a], []).unwrap();
        assert_eq!(geometry.point_count, 3);
    }

    #[test]
    fn rejects_coordinates_outside_crs84() {
        assert!(encode_node_wkb(f64::NAN, 0.0).is_none());
        assert!(encode_node_wkb(180.0000001, 0.0).is_none());
        assert!(encode_node_wkb(0.0, -90.0000001).is_none());
    }

    #[test]
    fn packed_coordinate_roundtrips_and_zero_means_missing() {
        assert_eq!(std::mem::size_of::<CoordinateE7>(), 8);
        assert_eq!(CoordinateE7::unpack(0), None);
        assert_eq!(CoordinateE7::from_e7(1_800_000_001, 0), None);
        assert_eq!(CoordinateE7::from_e7(0, -900_000_001), None);
        for point in [
            coordinate(-180.0, -90.0),
            coordinate(0.0, 0.0),
            coordinate(180.0, 90.0),
            coordinate(11.6284017, 52.1224031),
        ] {
            assert_ne!(point.pack(), 0);
            assert_eq!(CoordinateE7::unpack(point.pack()), Some(point));
        }
    }
}
