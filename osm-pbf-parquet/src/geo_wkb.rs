//! Shared WKB validation, bounds, and GeoParquet metadata for the geometry
//! writers.
//!
//! Both output layouts must agree byte-for-byte on what counts as valid 2D
//! WKB, on the bounds derived from it, and on the GeoParquet 1.1 metadata
//! written into the file footer. Keeping one implementation is what makes
//! "the sidecar and inline files describe the same geometry" checkable.

use crate::error::{OsmPbfParquetError, OsmPbfParquetResult};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GeometryType {
    Point,
    LineString,
    Polygon,
    MultiPoint,
    MultiLineString,
    MultiPolygon,
    GeometryCollection,
}

impl GeometryType {
    pub(crate) fn from_code(code: u32) -> OsmPbfParquetResult<Self> {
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

    pub(crate) fn name(self) -> &'static str {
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

    pub(crate) fn bit(self) -> u8 {
        1 << (self as u8)
    }
}

pub(crate) const GEOMETRY_TYPES: [GeometryType; 7] = [
    GeometryType::Point,
    GeometryType::LineString,
    GeometryType::Polygon,
    GeometryType::MultiPoint,
    GeometryType::MultiLineString,
    GeometryType::MultiPolygon,
    GeometryType::GeometryCollection,
];

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Bounds {
    pub(crate) min_x: f64,
    pub(crate) min_y: f64,
    pub(crate) max_x: f64,
    pub(crate) max_y: f64,
}

impl Bounds {
    pub(crate) fn point(x: f64, y: f64) -> Self {
        Self {
            min_x: x,
            min_y: y,
            max_x: x,
            max_y: y,
        }
    }

    pub(crate) fn add(&mut self, x: f64, y: f64) {
        self.min_x = self.min_x.min(x);
        self.min_y = self.min_y.min(y);
        self.max_x = self.max_x.max(x);
        self.max_y = self.max_y.max(y);
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.add(other.min_x, other.min_y);
        self.add(other.max_x, other.max_y);
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct ParsedGeometry {
    pub(crate) geometry_type: GeometryType,
    pub(crate) bounds: Option<Bounds>,
}

#[derive(Default)]
pub(crate) struct GeometrySummary {
    type_bits: u8,
    pub(crate) bounds: Option<Bounds>,
}

impl GeometrySummary {
    pub(crate) fn add(&mut self, parsed: ParsedGeometry) {
        self.type_bits |= parsed.geometry_type.bit();
        if let Some(bounds) = parsed.bounds {
            match &mut self.bounds {
                Some(current) => current.merge(bounds),
                None => self.bounds = Some(bounds),
            }
        }
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.type_bits |= other.type_bits;
        if let Some(bounds) = other.bounds {
            match &mut self.bounds {
                Some(current) => current.merge(bounds),
                None => self.bounds = Some(bounds),
            }
        }
    }

    /// `covering` advertises the physical bbox columns as an exact covering.
    /// Node partitions omit it: their lon/lat statistics can differ from the
    /// WKB by one E7 ULP, which an exact covering claim would misreport.
    pub(crate) fn geoparquet_metadata(&self, covering: bool) -> String {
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
        if !covering {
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
pub(crate) enum Endian {
    Little,
    Big,
}

pub(crate) struct WkbCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> WkbCursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.offset)
    }

    pub(crate) fn read_exact<const N: usize>(&mut self) -> OsmPbfParquetResult<[u8; N]> {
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

    pub(crate) fn read_endian(&mut self) -> OsmPbfParquetResult<Endian> {
        match self.read_exact::<1>()?[0] {
            0 => Ok(Endian::Big),
            1 => Ok(Endian::Little),
            byte => Err(invalid_wkb(format!("invalid byte-order marker {byte}"))),
        }
    }

    pub(crate) fn read_u32(&mut self, endian: Endian) -> OsmPbfParquetResult<u32> {
        let bytes = self.read_exact::<4>()?;
        Ok(match endian {
            Endian::Little => u32::from_le_bytes(bytes),
            Endian::Big => u32::from_be_bytes(bytes),
        })
    }

    pub(crate) fn read_f64(&mut self, endian: Endian) -> OsmPbfParquetResult<f64> {
        let bytes = self.read_exact::<8>()?;
        Ok(match endian {
            Endian::Little => f64::from_le_bytes(bytes),
            Endian::Big => f64::from_be_bytes(bytes),
        })
    }

    pub(crate) fn read_coordinate(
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

    pub(crate) fn read_coordinates(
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

    pub(crate) fn read_geometry(&mut self, depth: usize) -> OsmPbfParquetResult<ParsedGeometry> {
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

pub(crate) fn parse_wkb(bytes: &[u8]) -> OsmPbfParquetResult<ParsedGeometry> {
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

pub(crate) fn invalid_wkb(message: impl Into<String>) -> OsmPbfParquetError {
    OsmPbfParquetError::InvalidArgument(format!("invalid geometry WKB: {}", message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Little-endian WKB header for `code`, optionally flagged Z and/or M.
    fn header(code: u32, has_z: bool, has_m: bool) -> Vec<u8> {
        let mut code = code;
        if has_z {
            code += 1000;
        }
        if has_m {
            code += 2000;
        }
        let mut wkb = vec![1u8];
        wkb.extend_from_slice(&code.to_le_bytes());
        wkb
    }

    fn point(x: f64, y: f64) -> Vec<u8> {
        let mut wkb = header(1, false, false);
        wkb.extend_from_slice(&x.to_le_bytes());
        wkb.extend_from_slice(&y.to_le_bytes());
        wkb
    }

    fn linestring(points: &[(f64, f64)]) -> Vec<u8> {
        let mut wkb = header(2, false, false);
        wkb.extend_from_slice(&(points.len() as u32).to_le_bytes());
        for (x, y) in points {
            wkb.extend_from_slice(&x.to_le_bytes());
            wkb.extend_from_slice(&y.to_le_bytes());
        }
        wkb
    }

    #[test]
    fn bounds_span_every_vertex_of_a_linestring() {
        let parsed = parse_wkb(&linestring(&[(1.0, 5.0), (-3.0, 2.0), (0.5, 9.0)])).unwrap();
        assert_eq!(parsed.geometry_type, GeometryType::LineString);
        let bounds = parsed.bounds.expect("non-empty linestring has bounds");
        assert_eq!(bounds.min_x, -3.0);
        assert_eq!(bounds.min_y, 2.0);
        assert_eq!(bounds.max_x, 1.0);
        assert_eq!(bounds.max_y, 9.0);
    }

    #[test]
    fn big_endian_and_little_endian_agree() {
        let little = parse_wkb(&point(3.5, -7.25)).unwrap();
        let mut big = vec![0u8];
        big.extend_from_slice(&1u32.to_be_bytes());
        big.extend_from_slice(&3.5f64.to_be_bytes());
        big.extend_from_slice(&(-7.25f64).to_be_bytes());
        assert_eq!(parse_wkb(&big).unwrap().bounds, little.bounds);
    }

    #[test]
    fn empty_point_is_valid_but_contributes_no_bounds() {
        let parsed = parse_wkb(&point(f64::NAN, f64::NAN)).unwrap();
        assert_eq!(parsed.geometry_type, GeometryType::Point);
        assert!(parsed.bounds.is_none());
    }

    #[test]
    fn non_finite_and_half_empty_coordinates_are_rejected() {
        for (x, y) in [
            (f64::NAN, 1.0),
            (1.0, f64::NAN),
            (f64::INFINITY, 1.0),
            (1.0, f64::NEG_INFINITY),
        ] {
            assert!(parse_wkb(&point(x, y)).is_err(), "accepted ({x}, {y})");
        }
    }

    #[test]
    fn z_and_m_dimensions_are_rejected() {
        for (has_z, has_m) in [(true, false), (false, true), (true, true)] {
            let mut wkb = header(1, has_z, has_m);
            wkb.extend_from_slice(&[0u8; 24]);
            assert!(parse_wkb(&wkb).is_err(), "accepted z={has_z} m={has_m}");
        }
    }

    #[test]
    fn truncated_trailing_and_malformed_framing_are_rejected() {
        let full = linestring(&[(1.0, 2.0), (3.0, 4.0)]);
        assert!(
            parse_wkb(&full[..full.len() - 1]).is_err(),
            "accepted truncation"
        );

        let mut trailing = full.clone();
        trailing.push(0);
        assert!(parse_wkb(&trailing).is_err(), "accepted trailing bytes");

        let mut bad_endian = full.clone();
        bad_endian[0] = 2;
        assert!(parse_wkb(&bad_endian).is_err(), "accepted byte order 2");

        assert!(parse_wkb(&[]).is_err(), "accepted empty input");
        assert!(
            parse_wkb(&header(9, false, false)).is_err(),
            "accepted type 9"
        );
    }

    #[test]
    fn metadata_lists_only_observed_types_and_gates_the_covering_claim() {
        let mut summary = GeometrySummary::default();
        summary.add(parse_wkb(&point(1.0, 2.0)).unwrap());
        summary.add(parse_wkb(&linestring(&[(0.0, 0.0), (4.0, 8.0)])).unwrap());

        let without = summary.geoparquet_metadata(false);
        assert!(without.contains(r#""geometry_types":["Point","LineString"]"#));
        assert!(without.contains(r#""bbox":[0,0,4,8]"#));
        assert!(!without.contains("covering"));

        let with = summary.geoparquet_metadata(true);
        assert!(with.contains(r#""covering":{"bbox":{"xmin":["bbox","xmin"]"#));
    }

    #[test]
    fn an_empty_summary_claims_no_types_and_no_bbox() {
        let metadata = GeometrySummary::default().geoparquet_metadata(false);
        assert!(metadata.contains(r#""geometry_types":[]"#));
        assert!(!metadata.contains("bbox"));
    }
}
