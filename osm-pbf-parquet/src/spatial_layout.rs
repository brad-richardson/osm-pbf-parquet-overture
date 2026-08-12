//! Deterministic, bounded helpers for arranging completed CRS84 geometries.
//!
//! This module is intentionally independent of Arrow, Parquet, and the PBF
//! pipeline. Geometry construction should remain in OSM ID order, where node
//! lookups are efficient. Once a Point or geometry bounding box is known, the
//! helpers here provide a locality-preserving key, a coarse output lane, and a
//! bounded buffer that can be drained in stable `(key, id)` order.
//!
//! # Quantization
//!
//! Inputs are integer E7 CRS84 coordinates. In the default global domain,
//! longitude `+180` is canonicalized to `-180`, so the two representations of
//! the antimeridian share a key. Each axis is then mapped to an unsigned 32-bit
//! grid using integer floor division:
//!
//! ```text
//! x = floor((canonical_lon_e7 + 180e7) * 2^32 / 360e7)
//! y = floor((lat_e7           +  90e7) * 2^32 / 180e7)
//! ```
//!
//! A regional domain uses the same formula with its west/south origin and
//! longitude/latitude span in the numerator and denominator. Coordinates
//! outside that domain are not clamped. Inclusive east/north endpoints are
//! clamped from `2^32` to `2^32 - 1`.
//! A dependency-free order-32 Hilbert transform interleaves neither axis and
//! consumes all 64 output bits. Equal-width lanes use
//! `floor(key * lane_count / 2^64)`, evaluated in `u128`.

use std::cmp::Ordering;
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::num::{NonZeroU32, NonZeroUsize};
use std::vec::Drain;

use crate::geometry::CoordinateE7;

pub const E7_PER_DEGREE: i64 = 10_000_000;
pub const MIN_LONGITUDE_E7: i32 = -1_800_000_000;
pub const MAX_LONGITUDE_E7: i32 = 1_800_000_000;
pub const MIN_LATITUDE_E7: i32 = -900_000_000;
pub const MAX_LATITUDE_E7: i32 = 900_000_000;
pub const FULL_LONGITUDE_SPAN_E7: u64 = 3_600_000_000;
pub const FULL_LATITUDE_SPAN_E7: u64 = 1_800_000_000;

/// A CRS84 bounding box represented without losing OSM's E7 precision.
///
/// `west <= east` denotes the ordinary interval. `west > east` explicitly
/// denotes the shorter or longer eastward interval crossing the
/// antimeridian; for example, `170 .. -170` has a 20-degree longitude span.
/// The special ordinary interval `-180 .. +180` is the full world.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Crs84BoundsE7 {
    west: i32,
    south: i32,
    east: i32,
    north: i32,
}

impl Crs84BoundsE7 {
    pub fn new(west: i32, south: i32, east: i32, north: i32) -> Option<Self> {
        if !(MIN_LONGITUDE_E7..=MAX_LONGITUDE_E7).contains(&west)
            || !(MIN_LONGITUDE_E7..=MAX_LONGITUDE_E7).contains(&east)
            || !(MIN_LATITUDE_E7..=MAX_LATITUDE_E7).contains(&south)
            || !(MIN_LATITUDE_E7..=MAX_LATITUDE_E7).contains(&north)
            || south > north
        {
            return None;
        }
        Some(Self {
            west,
            south,
            east,
            north,
        })
    }

    pub fn west(self) -> i32 {
        self.west
    }

    pub fn south(self) -> i32 {
        self.south
    }

    pub fn east(self) -> i32 {
        self.east
    }

    pub fn north(self) -> i32 {
        self.north
    }

    pub fn crosses_antimeridian(self) -> bool {
        self.west > self.east
    }

    pub fn longitude_span_e7(self) -> u64 {
        if self.crosses_antimeridian() {
            (i64::from(MAX_LONGITUDE_E7) - i64::from(self.west) + i64::from(self.east)
                - i64::from(MIN_LONGITUDE_E7)) as u64
        } else {
            (i64::from(self.east) - i64::from(self.west)) as u64
        }
    }

    pub fn latitude_span_e7(self) -> u64 {
        (i64::from(self.north) - i64::from(self.south)) as u64
    }

    /// Return the E7 midpoint of the represented longitude arc and latitude.
    ///
    /// A mathematical half-E7 tie is rounded toward the west/south endpoint
    /// (`floor(span / 2)`). A wrapped midpoint is normalized back into the
    /// valid CRS84 longitude range.
    pub fn center(self) -> CoordinateE7 {
        let mut longitude = i64::from(self.west) + (self.longitude_span_e7() / 2) as i64;
        if longitude > i64::from(MAX_LONGITUDE_E7) {
            longitude -= FULL_LONGITUDE_SPAN_E7 as i64;
        }
        let latitude = i64::from(self.south) + (self.latitude_span_e7() / 2) as i64;
        CoordinateE7::from_e7(longitude as i32, latitude as i32)
            .expect("a validated CRS84 bounding-box midpoint remains valid")
    }
}

/// Maximum bounding-box spans allowed in ordinary spatial lanes.
///
/// Small antimeridian-wrapped bounds are handled normally. Only their spans,
/// not the fact that they wrap, determine whether they enter the overflow
/// lane. This keeps features near the seam spatially local while isolating
/// continental/global features chosen by the caller.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OverflowPolicy {
    max_longitude_span_e7: u64,
    max_latitude_span_e7: u64,
}

impl OverflowPolicy {
    pub fn new(
        max_longitude_span_e7: u64,
        max_latitude_span_e7: u64,
    ) -> Result<Self, SpatialLayoutConfigError> {
        if max_longitude_span_e7 > FULL_LONGITUDE_SPAN_E7 {
            return Err(SpatialLayoutConfigError::LongitudeSpanOutOfRange {
                value: max_longitude_span_e7,
            });
        }
        if max_latitude_span_e7 > FULL_LATITUDE_SPAN_E7 {
            return Err(SpatialLayoutConfigError::LatitudeSpanOutOfRange {
                value: max_latitude_span_e7,
            });
        }
        Ok(Self {
            max_longitude_span_e7,
            max_latitude_span_e7,
        })
    }

    /// A policy useful when the caller wants sorting but no global lane.
    pub const fn allow_all() -> Self {
        Self {
            max_longitude_span_e7: FULL_LONGITUDE_SPAN_E7,
            max_latitude_span_e7: FULL_LATITUDE_SPAN_E7,
        }
    }

    pub fn max_longitude_span_e7(self) -> u64 {
        self.max_longitude_span_e7
    }

    pub fn max_latitude_span_e7(self) -> u64 {
        self.max_latitude_span_e7
    }

    fn overflow_reason(self, bounds: Crs84BoundsE7) -> Option<OverflowReason> {
        match (
            bounds.longitude_span_e7() > self.max_longitude_span_e7,
            bounds.latitude_span_e7() > self.max_latitude_span_e7,
        ) {
            (false, false) => None,
            (true, false) => Some(OverflowReason::LongitudeSpan),
            (false, true) => Some(OverflowReason::LatitudeSpan),
            (true, true) => Some(OverflowReason::LongitudeAndLatitudeSpan),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpatialLayoutConfigError {
    ZeroBuckets,
    ZeroLongitudeDomainSpan,
    ZeroLatitudeDomainSpan,
    LongitudeSpanOutOfRange { value: u64 },
    LatitudeSpanOutOfRange { value: u64 },
}

impl Display for SpatialLayoutConfigError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroBuckets => formatter.write_str("spatial bucket count must be non-zero"),
            Self::ZeroLongitudeDomainSpan => {
                formatter.write_str("spatial domain longitude span must be non-zero")
            }
            Self::ZeroLatitudeDomainSpan => {
                formatter.write_str("spatial domain latitude span must be non-zero")
            }
            Self::LongitudeSpanOutOfRange { value } => write!(
                formatter,
                "maximum longitude span {value} exceeds {FULL_LONGITUDE_SPAN_E7} E7"
            ),
            Self::LatitudeSpanOutOfRange { value } => write!(
                formatter,
                "maximum latitude span {value} exceeds {FULL_LATITUDE_SPAN_E7} E7"
            ),
        }
    }
}

impl Error for SpatialLayoutConfigError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OverflowReason {
    OutsideDomain,
    MissingBounds,
    LongitudeSpan,
    LatitudeSpan,
    LongitudeAndLatitudeSpan,
}

impl OverflowReason {
    const fn index(self) -> usize {
        match self {
            Self::OutsideDomain => 0,
            Self::MissingBounds => 1,
            Self::LongitudeSpan => 2,
            Self::LatitudeSpan => 3,
            Self::LongitudeAndLatitudeSpan => 4,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpatialLane {
    Bucket(u32),
    Overflow(OverflowReason),
}

impl SpatialLane {
    pub fn bucket(self) -> Option<u32> {
        match self {
            Self::Bucket(bucket) => Some(bucket),
            Self::Overflow(_) => None,
        }
    }

    pub fn is_overflow(self) -> bool {
        matches!(self, Self::Overflow(_))
    }
}

/// Total ordering used inside one bounded output buffer.
///
/// Signed ID ordering intentionally supports temporary negative OSM IDs. For
/// duplicate `(key, id)` pairs, [`BoundedSpatialBuffer::drain_sorted`] retains
/// insertion order.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SpatialSortKey {
    pub hilbert: u64,
    pub id: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpatialSource {
    Point,
    Bounds {
        crosses_antimeridian: bool,
    },
    /// A null geometry without a real routing coordinate. Its placement
    /// center is the domain center and is only a deterministic sort anchor.
    MissingBounds,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpatialPlacement {
    pub lane: SpatialLane,
    pub sort_key: SpatialSortKey,
    pub center: CoordinateE7,
    pub source: SpatialSource,
}

#[derive(Clone, Debug)]
pub struct SpatialLayout {
    bucket_count: NonZeroU32,
    domain: Crs84BoundsE7,
    overflow_policy: OverflowPolicy,
    weighted_cuts: Option<DensityWeightedCuts>,
}

impl SpatialLayout {
    pub fn new(
        bucket_count: u32,
        overflow_policy: OverflowPolicy,
    ) -> Result<Self, SpatialLayoutConfigError> {
        Self::with_domain(
            bucket_count,
            Crs84BoundsE7::new(
                MIN_LONGITUDE_E7,
                MIN_LATITUDE_E7,
                MAX_LONGITUDE_E7,
                MAX_LATITUDE_E7,
            )
            .expect("the full CRS84 domain is valid"),
            overflow_policy,
        )
    }

    /// Construct a layout whose Hilbert grid is normalized to `domain`.
    ///
    /// A regional domain should normally be the extract header bounds. This
    /// spreads its occupied area over all buckets instead of concentrating it
    /// in one small interval of the global Hilbert curve. Completed features
    /// whose routing center is outside the domain enter the
    /// [`OverflowReason::OutsideDomain`] lane; they are never clamped to a
    /// domain edge.
    pub fn with_domain(
        bucket_count: u32,
        domain: Crs84BoundsE7,
        overflow_policy: OverflowPolicy,
    ) -> Result<Self, SpatialLayoutConfigError> {
        if domain.longitude_span_e7() == 0 {
            return Err(SpatialLayoutConfigError::ZeroLongitudeDomainSpan);
        }
        if domain.latitude_span_e7() == 0 {
            return Err(SpatialLayoutConfigError::ZeroLatitudeDomainSpan);
        }
        Ok(Self {
            bucket_count: NonZeroU32::new(bucket_count)
                .ok_or(SpatialLayoutConfigError::ZeroBuckets)?,
            domain,
            overflow_policy,
            weighted_cuts: None,
        })
    }

    /// Construct a regional layout using precomputed density-weighted cuts.
    ///
    /// The cuts and all placements must use the same domain. This constructor
    /// deliberately takes the domain separately: a reusable cut plan contains
    /// only Hilbert-space information and no CRS interpretation.
    pub fn with_cuts(
        domain: Crs84BoundsE7,
        overflow_policy: OverflowPolicy,
        weighted_cuts: DensityWeightedCuts,
    ) -> Result<Self, SpatialLayoutConfigError> {
        if domain.longitude_span_e7() == 0 {
            return Err(SpatialLayoutConfigError::ZeroLongitudeDomainSpan);
        }
        if domain.latitude_span_e7() == 0 {
            return Err(SpatialLayoutConfigError::ZeroLatitudeDomainSpan);
        }
        Ok(Self {
            bucket_count: weighted_cuts.bucket_count(),
            domain,
            overflow_policy,
            weighted_cuts: Some(weighted_cuts),
        })
    }

    pub fn bucket_count(&self) -> NonZeroU32 {
        self.bucket_count
    }

    pub fn overflow_policy(&self) -> OverflowPolicy {
        self.overflow_policy
    }

    pub fn domain(&self) -> Crs84BoundsE7 {
        self.domain
    }

    pub fn bucket_for_key(&self, key: u64) -> u32 {
        self.weighted_cuts.as_ref().map_or_else(
            || bucket_for_key(key, self.bucket_count),
            |cuts| cuts.bucket_for_key(key),
        )
    }

    pub fn weighted_cuts(&self) -> Option<&DensityWeightedCuts> {
        self.weighted_cuts.as_ref()
    }

    pub fn place_point(&self, id: i64, coordinate: CoordinateE7) -> SpatialPlacement {
        self.place(id, coordinate, SpatialSource::Point, None)
    }

    pub fn place_bounds(&self, id: i64, bounds: Crs84BoundsE7) -> SpatialPlacement {
        self.place(
            id,
            bounds.center(),
            SpatialSource::Bounds {
                crosses_antimeridian: bounds.crosses_antimeridian(),
            },
            self.overflow_policy.overflow_reason(bounds),
        )
    }

    /// Route a null geometry or row whose bounds could not be constructed.
    ///
    /// Missing geometries share the normalized domain-center Hilbert key and
    /// are consequently ordered by signed OSM ID in their dedicated overflow
    /// lane. The returned `center` is synthetic and must not be published as a
    /// geometry centroid.
    pub fn place_missing(&self, id: i64) -> SpatialPlacement {
        self.place(
            id,
            self.domain.center(),
            SpatialSource::MissingBounds,
            Some(OverflowReason::MissingBounds),
        )
    }

    fn place(
        &self,
        id: i64,
        center: CoordinateE7,
        source: SpatialSource,
        overflow_reason: Option<OverflowReason>,
    ) -> SpatialPlacement {
        let domain_key = hilbert_key_in_domain(center, self.domain);
        // Keep a deterministic global key even in the overflow lane. That
        // gives its writer a useful stable order without pretending an
        // out-of-domain coordinate lies on the regional domain boundary.
        let hilbert = domain_key.unwrap_or_else(|| hilbert_key(center));
        let lane = if domain_key.is_none() {
            SpatialLane::Overflow(OverflowReason::OutsideDomain)
        } else {
            overflow_reason.map_or_else(
                || SpatialLane::Bucket(self.bucket_for_key(hilbert)),
                SpatialLane::Overflow,
            )
        };
        SpatialPlacement {
            lane,
            sort_key: SpatialSortKey { hilbert, id },
            center,
            source,
        }
    }
}

/// Return an equal-Hilbert-range bucket without modulo striping.
pub fn bucket_for_key(key: u64, bucket_count: NonZeroU32) -> u32 {
    (((u128::from(key) * u128::from(bucket_count.get())) >> 64) as u32).min(bucket_count.get() - 1)
}

pub const MAX_DENSITY_HISTOGRAM_BINS: usize = 1 << 20;

/// Fixed-memory Hilbert density sketch used to plan coarse output ranges.
///
/// Each key contributes a caller-selected weight, normally the same
/// approximate owned-row byte count used by the bounded writer. Bin boundaries
/// span the full `u64` key domain uniformly. Counters saturate rather than wrap;
/// cut construction sums bins in `u128` so the aggregate can exceed `u64`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HilbertHistogram {
    weights: Vec<u64>,
    rows: u64,
    total_weight: u64,
    counters_saturated: bool,
}

impl HilbertHistogram {
    pub fn new(bin_count: usize) -> Result<Self, DensityCutError> {
        if bin_count == 0 {
            return Err(DensityCutError::ZeroHistogramBins);
        }
        if !bin_count.is_power_of_two() {
            return Err(DensityCutError::HistogramBinsNotPowerOfTwo { bin_count });
        }
        if bin_count > MAX_DENSITY_HISTOGRAM_BINS {
            return Err(DensityCutError::TooManyHistogramBins {
                bin_count,
                maximum: MAX_DENSITY_HISTOGRAM_BINS,
            });
        }
        Ok(Self {
            weights: vec![0; bin_count],
            rows: 0,
            total_weight: 0,
            counters_saturated: false,
        })
    }

    pub fn bin_count(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.weights.len()).expect("a histogram always has bins")
    }

    pub fn weights(&self) -> &[u64] {
        &self.weights
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn total_weight(&self) -> u64 {
        self.total_weight
    }

    pub fn counters_saturated(&self) -> bool {
        self.counters_saturated
    }

    pub fn record(&mut self, key: u64, weight: u64) {
        let index = histogram_bin_for_key(key, self.bin_count());
        add_saturating(
            &mut self.weights[index],
            weight,
            &mut self.counters_saturated,
        );
        add_saturating(&mut self.rows, 1, &mut self.counters_saturated);
        add_saturating(&mut self.total_weight, weight, &mut self.counters_saturated);
    }

    fn exact_total_weight(&self) -> u128 {
        self.weights.iter().map(|weight| u128::from(*weight)).sum()
    }
}

fn histogram_bin_for_key(key: u64, bin_count: NonZeroUsize) -> usize {
    ((u128::from(key) * bin_count.get() as u128) >> 64) as usize
}

/// Deterministic bin-aligned Hilbert quantile cuts.
///
/// `bucket_starts[0]` is always zero. Repeated starts are permitted when one
/// histogram cell contains several quantiles; those intentionally describe
/// empty logical buckets rather than inventing precision the sketch does not
/// have. An empty/zero-weight histogram produces exact equal-range starts and
/// records `fell_back_to_equal_ranges`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DensityWeightedCuts {
    bucket_starts: Vec<u64>,
    planned_bucket_weights: Vec<u128>,
    histogram_bins: usize,
    histogram_rows: u64,
    histogram_total_weight: u128,
    histogram_counters_saturated: bool,
    fell_back_to_equal_ranges: bool,
}

impl DensityWeightedCuts {
    pub fn from_histogram(
        histogram: &HilbertHistogram,
        bucket_count: u32,
    ) -> Result<Self, DensityCutError> {
        let bucket_count = NonZeroU32::new(bucket_count).ok_or(DensityCutError::ZeroBuckets)?;
        let total_weight = histogram.exact_total_weight();
        let fell_back_to_equal_ranges = total_weight == 0;
        let bucket_starts = if fell_back_to_equal_ranges {
            equal_bucket_starts(bucket_count)
        } else {
            weighted_bucket_starts(histogram.weights(), total_weight, bucket_count)
        };
        let mut planned_bucket_weights = vec![0u128; bucket_count.get() as usize];
        for (index, weight) in histogram.weights().iter().enumerate() {
            if *weight == 0 {
                continue;
            }
            let key = histogram_bin_start(index, histogram.bin_count());
            let bucket = bucket_for_starts(key, &bucket_starts);
            planned_bucket_weights[bucket as usize] += u128::from(*weight);
        }
        Ok(Self {
            bucket_starts,
            planned_bucket_weights,
            histogram_bins: histogram.weights().len(),
            histogram_rows: histogram.rows(),
            histogram_total_weight: total_weight,
            histogram_counters_saturated: histogram.counters_saturated(),
            fell_back_to_equal_ranges,
        })
    }

    pub fn bucket_count(&self) -> NonZeroU32 {
        NonZeroU32::new(self.bucket_starts.len() as u32)
            .expect("density cuts always contain the first bucket")
    }

    pub fn bucket_starts(&self) -> &[u64] {
        &self.bucket_starts
    }

    pub fn planned_bucket_weights(&self) -> &[u128] {
        &self.planned_bucket_weights
    }

    pub fn histogram_bins(&self) -> usize {
        self.histogram_bins
    }

    pub fn histogram_rows(&self) -> u64 {
        self.histogram_rows
    }

    pub fn histogram_total_weight(&self) -> u128 {
        self.histogram_total_weight
    }

    pub fn histogram_counters_saturated(&self) -> bool {
        self.histogram_counters_saturated
    }

    pub fn fell_back_to_equal_ranges(&self) -> bool {
        self.fell_back_to_equal_ranges
    }

    pub fn effective_nonempty_buckets(&self) -> usize {
        self.planned_bucket_weights
            .iter()
            .filter(|weight| **weight != 0)
            .count()
    }

    pub fn bucket_for_key(&self, key: u64) -> u32 {
        bucket_for_starts(key, &self.bucket_starts)
    }
}

fn equal_bucket_starts(bucket_count: NonZeroU32) -> Vec<u64> {
    let count = u128::from(bucket_count.get());
    (0..bucket_count.get())
        .map(|bucket| {
            // ceil(bucket * 2^64 / count) gives the exact inverse boundary of
            // floor(key * count / 2^64), including non-power-of-two counts.
            let numerator = u128::from(bucket) << 64;
            numerator.div_ceil(count) as u64
        })
        .collect()
}

fn weighted_bucket_starts(
    weights: &[u64],
    total_weight: u128,
    bucket_count: NonZeroU32,
) -> Vec<u64> {
    let count = u128::from(bucket_count.get());
    let mut starts = Vec::with_capacity(bucket_count.get() as usize);
    starts.push(0);
    let mut cumulative = 0u128;
    let mut bin = 0usize;
    for bucket in 1..bucket_count.get() {
        let target = (total_weight * u128::from(bucket)).div_ceil(count);
        while bin < weights.len() && cumulative < target {
            cumulative += u128::from(weights[bin]);
            bin += 1;
        }
        let boundary_bin = if bin == weights.len() {
            // There is no representable exclusive upper bound beyond the last
            // cell. Its start is the least-surprising deterministic cut.
            bin.saturating_sub(1)
        } else {
            bin
        };
        starts.push(histogram_bin_start(
            boundary_bin,
            NonZeroUsize::new(weights.len()).expect("validated histogram bins"),
        ));
    }
    debug_assert!(starts.windows(2).all(|pair| pair[0] <= pair[1]));
    starts
}

fn histogram_bin_start(index: usize, bin_count: NonZeroUsize) -> u64 {
    (((index as u128) << 64) / bin_count.get() as u128) as u64
}

fn bucket_for_starts(key: u64, starts: &[u64]) -> u32 {
    debug_assert_eq!(starts.first(), Some(&0));
    starts
        .partition_point(|start| *start <= key)
        .saturating_sub(1) as u32
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DensityCutError {
    ZeroBuckets,
    ZeroHistogramBins,
    HistogramBinsNotPowerOfTwo { bin_count: usize },
    TooManyHistogramBins { bin_count: usize, maximum: usize },
}

impl Display for DensityCutError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroBuckets => formatter.write_str("density cut bucket count must be non-zero"),
            Self::ZeroHistogramBins => {
                formatter.write_str("Hilbert density histogram must contain at least one bin")
            }
            Self::HistogramBinsNotPowerOfTwo { bin_count } => write!(
                formatter,
                "Hilbert density histogram bin count {bin_count} is not a power of two"
            ),
            Self::TooManyHistogramBins { bin_count, maximum } => write!(
                formatter,
                "Hilbert density histogram bin count {bin_count} exceeds {maximum}"
            ),
        }
    }
}

impl Error for DensityCutError {}

/// Compute the order-32 Hilbert key for a valid E7 CRS84 coordinate.
pub fn hilbert_key(coordinate: CoordinateE7) -> u64 {
    let x = quantize_longitude(coordinate.longitude_e7());
    let y = quantize_latitude(coordinate.latitude_e7());
    hilbert_index(x, y, 32)
}

/// Compute an order-32 Hilbert key normalized to a regional CRS84 domain.
///
/// Returns `None` rather than clamping when the coordinate is outside the
/// domain. The domain must have non-zero longitude and latitude spans; callers
/// normally obtain one from [`SpatialLayout::domain`].
pub fn hilbert_key_in_domain(coordinate: CoordinateE7, domain: Crs84BoundsE7) -> Option<u64> {
    let longitude_span = domain.longitude_span_e7();
    let latitude_span = domain.latitude_span_e7();
    if longitude_span == 0 || latitude_span == 0 {
        return None;
    }

    let longitude_offset = longitude_offset_in_domain(coordinate.longitude_e7(), domain)?;
    let latitude = coordinate.latitude_e7();
    if !(domain.south..=domain.north).contains(&latitude) {
        return None;
    }
    let latitude_offset = (i64::from(latitude) - i64::from(domain.south)) as u64;
    let x = quantize_domain_offset(longitude_offset, longitude_span);
    let y = quantize_domain_offset(latitude_offset, latitude_span);
    Some(hilbert_index(x, y, 32))
}

fn longitude_offset_in_domain(longitude_e7: i32, domain: Crs84BoundsE7) -> Option<u64> {
    let span = domain.longitude_span_e7();
    // CRS84's -180 and +180 are the same meridian. Measuring the eastward
    // distance modulo a full turn makes both representations behave alike for
    // global, wrapped, and seam-adjacent regional domains.
    let offset = (i64::from(longitude_e7) - i64::from(domain.west))
        .rem_euclid(FULL_LONGITUDE_SPAN_E7 as i64) as u64;
    (offset <= span).then_some(offset)
}

fn quantize_domain_offset(offset: u64, span: u64) -> u32 {
    debug_assert!(offset <= span);
    debug_assert_ne!(span, 0);
    (((u128::from(offset)) << 32) / u128::from(span)).min(u128::from(u32::MAX)) as u32
}

fn quantize_longitude(longitude_e7: i32) -> u32 {
    let canonical = if longitude_e7 == MAX_LONGITUDE_E7 {
        MIN_LONGITUDE_E7
    } else {
        longitude_e7
    };
    let offset = (i64::from(canonical) - i64::from(MIN_LONGITUDE_E7)) as u64;
    (((u128::from(offset)) << 32) / u128::from(FULL_LONGITUDE_SPAN_E7)) as u32
}

fn quantize_latitude(latitude_e7: i32) -> u32 {
    let offset = (i64::from(latitude_e7) - i64::from(MIN_LATITUDE_E7)) as u64;
    let scaled = ((u128::from(offset)) << 32) / u128::from(FULL_LATITUDE_SPAN_E7);
    scaled.min(u128::from(u32::MAX)) as u32
}

fn hilbert_index(x: u32, y: u32, bits: u32) -> u64 {
    debug_assert!((1..=32).contains(&bits));
    let side = 1u64 << bits;
    let mut x = u64::from(x);
    let mut y = u64::from(y);
    let mut distance = 0u64;
    let mut scale = side >> 1;

    while scale != 0 {
        let rx = u64::from((x & scale) != 0);
        let ry = u64::from((y & scale) != 0);
        distance += scale * scale * ((3 * rx) ^ ry);

        if ry == 0 {
            if rx == 1 {
                x = side - 1 - x;
                y = side - 1 - y;
            }
            std::mem::swap(&mut x, &mut y);
        }
        scale >>= 1;
    }
    distance
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SpatialLaneStats {
    pub rows: u64,
    pub approximate_bytes: u64,
}

impl SpatialLaneStats {
    fn add(&mut self, rows: u64, approximate_bytes: u64) -> bool {
        let mut saturated = false;
        (self.rows, saturated) = saturating_add_with_flag(self.rows, rows, saturated);
        (self.approximate_bytes, saturated) =
            saturating_add_with_flag(self.approximate_bytes, approximate_bytes, saturated);
        saturated
    }
}

/// Mergeable routing statistics; counters saturate instead of wrapping.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SpatialLayoutStats {
    buckets: Vec<SpatialLaneStats>,
    overflow: [SpatialLaneStats; 5],
    pub total_rows: u64,
    pub total_approximate_bytes: u64,
    pub point_rows: u64,
    pub bounds_rows: u64,
    pub missing_bounds_rows: u64,
    pub antimeridian_wrapped_bounds: u64,
    pub counters_saturated: bool,
}

impl SpatialLayoutStats {
    pub fn new(bucket_count: NonZeroU32) -> Self {
        Self {
            buckets: vec![SpatialLaneStats::default(); bucket_count.get() as usize],
            overflow: [SpatialLaneStats::default(); 5],
            total_rows: 0,
            total_approximate_bytes: 0,
            point_rows: 0,
            bounds_rows: 0,
            missing_bounds_rows: 0,
            antimeridian_wrapped_bounds: 0,
            counters_saturated: false,
        }
    }

    pub fn for_layout(layout: &SpatialLayout) -> Self {
        Self::new(layout.bucket_count())
    }

    pub fn buckets(&self) -> &[SpatialLaneStats] {
        &self.buckets
    }

    pub fn overflow(&self, reason: OverflowReason) -> SpatialLaneStats {
        self.overflow[reason.index()]
    }

    pub fn record(
        &mut self,
        placement: SpatialPlacement,
        approximate_bytes: u64,
    ) -> Result<(), SpatialStatsError> {
        let lane_saturated = match placement.lane {
            SpatialLane::Bucket(bucket) => {
                let bucket_count = self.buckets.len() as u32;
                let stats = self.buckets.get_mut(bucket as usize).ok_or(
                    SpatialStatsError::BucketOutOfRange {
                        bucket,
                        bucket_count,
                    },
                )?;
                stats.add(1, approximate_bytes)
            }
            SpatialLane::Overflow(reason) => {
                self.overflow[reason.index()].add(1, approximate_bytes)
            }
        };
        self.counters_saturated |= lane_saturated;
        self.add_total(approximate_bytes);
        match placement.source {
            SpatialSource::Point => {
                add_saturating(&mut self.point_rows, 1, &mut self.counters_saturated)
            }
            SpatialSource::Bounds {
                crosses_antimeridian,
            } => {
                add_saturating(&mut self.bounds_rows, 1, &mut self.counters_saturated);
                if crosses_antimeridian {
                    add_saturating(
                        &mut self.antimeridian_wrapped_bounds,
                        1,
                        &mut self.counters_saturated,
                    );
                }
            }
            SpatialSource::MissingBounds => add_saturating(
                &mut self.missing_bounds_rows,
                1,
                &mut self.counters_saturated,
            ),
        }
        Ok(())
    }

    pub fn merge(&mut self, other: &Self) -> Result<(), SpatialStatsError> {
        if self.buckets.len() != other.buckets.len() {
            return Err(SpatialStatsError::BucketCountMismatch {
                expected: self.buckets.len() as u32,
                actual: other.buckets.len() as u32,
            });
        }
        for (target, source) in self.buckets.iter_mut().zip(&other.buckets) {
            self.counters_saturated |= target.add(source.rows, source.approximate_bytes);
        }
        for (target, source) in self.overflow.iter_mut().zip(&other.overflow) {
            self.counters_saturated |= target.add(source.rows, source.approximate_bytes);
        }
        add_saturating(
            &mut self.total_rows,
            other.total_rows,
            &mut self.counters_saturated,
        );
        add_saturating(
            &mut self.total_approximate_bytes,
            other.total_approximate_bytes,
            &mut self.counters_saturated,
        );
        add_saturating(
            &mut self.point_rows,
            other.point_rows,
            &mut self.counters_saturated,
        );
        add_saturating(
            &mut self.bounds_rows,
            other.bounds_rows,
            &mut self.counters_saturated,
        );
        add_saturating(
            &mut self.missing_bounds_rows,
            other.missing_bounds_rows,
            &mut self.counters_saturated,
        );
        add_saturating(
            &mut self.antimeridian_wrapped_bounds,
            other.antimeridian_wrapped_bounds,
            &mut self.counters_saturated,
        );
        self.counters_saturated |= other.counters_saturated;
        Ok(())
    }

    fn add_total(&mut self, approximate_bytes: u64) {
        add_saturating(&mut self.total_rows, 1, &mut self.counters_saturated);
        add_saturating(
            &mut self.total_approximate_bytes,
            approximate_bytes,
            &mut self.counters_saturated,
        );
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpatialStatsError {
    BucketOutOfRange { bucket: u32, bucket_count: u32 },
    BucketCountMismatch { expected: u32, actual: u32 },
}

impl Display for SpatialStatsError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::BucketOutOfRange {
                bucket,
                bucket_count,
            } => write!(
                formatter,
                "spatial bucket {bucket} is outside bucket count {bucket_count}"
            ),
            Self::BucketCountMismatch { expected, actual } => write!(
                formatter,
                "cannot merge spatial stats with {actual} buckets into {expected} buckets"
            ),
        }
    }
}

impl Error for SpatialStatsError {}

fn saturating_add_with_flag(left: u64, right: u64, saturated: bool) -> (u64, bool) {
    match left.checked_add(right) {
        Some(value) => (value, saturated),
        None => (u64::MAX, true),
    }
}

fn add_saturating(target: &mut u64, value: u64, saturated: &mut bool) {
    (*target, *saturated) = saturating_add_with_flag(*target, value, *saturated);
}

#[derive(Debug)]
pub struct BufferedSpatialRow<T> {
    pub placement: SpatialPlacement,
    pub approximate_bytes: usize,
    pub value: T,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpatialBufferFullReason {
    RowCapacity,
    ApproximateByteCapacity,
}

#[derive(Debug)]
pub struct RejectedSpatialRow<T> {
    pub reason: SpatialBufferFullReason,
    pub row: BufferedSpatialRow<T>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SpatialBufferStats {
    pub accepted_rows: u64,
    pub accepted_approximate_bytes: u64,
    pub rejected_rows: u64,
    pub rejected_approximate_bytes: u64,
    pub drains: u64,
    pub high_water_rows: usize,
    pub high_water_approximate_bytes: usize,
    pub counters_saturated: bool,
}

/// An owned-row buffer bounded by both count and caller-supplied weight.
///
/// The weight normally approximates retained row bytes; it need not equal the
/// eventual Parquet size. A rejected row is returned intact so the caller can
/// flush and retry it. The buffer never admits an oversized row temporarily.
#[derive(Debug)]
pub struct BoundedSpatialBuffer<T> {
    max_rows: NonZeroUsize,
    max_approximate_bytes: NonZeroUsize,
    approximate_bytes: usize,
    rows: Vec<BufferedSpatialRow<T>>,
    stats: SpatialBufferStats,
}

impl<T> BoundedSpatialBuffer<T> {
    pub fn new(max_rows: NonZeroUsize, max_approximate_bytes: NonZeroUsize) -> Self {
        Self {
            max_rows,
            max_approximate_bytes,
            approximate_bytes: 0,
            rows: Vec::new(),
            stats: SpatialBufferStats::default(),
        }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn approximate_bytes(&self) -> usize {
        self.approximate_bytes
    }

    pub fn stats(&self) -> SpatialBufferStats {
        self.stats
    }

    pub fn try_push(
        &mut self,
        placement: SpatialPlacement,
        approximate_bytes: usize,
        value: T,
    ) -> Result<(), RejectedSpatialRow<T>> {
        let row = BufferedSpatialRow {
            placement,
            approximate_bytes,
            value,
        };
        if self.rows.len() >= self.max_rows.get() {
            self.record_rejection(approximate_bytes);
            return Err(RejectedSpatialRow {
                reason: SpatialBufferFullReason::RowCapacity,
                row,
            });
        }
        let Some(next_bytes) = self.approximate_bytes.checked_add(approximate_bytes) else {
            self.record_rejection(approximate_bytes);
            return Err(RejectedSpatialRow {
                reason: SpatialBufferFullReason::ApproximateByteCapacity,
                row,
            });
        };
        if next_bytes > self.max_approximate_bytes.get() {
            self.record_rejection(approximate_bytes);
            return Err(RejectedSpatialRow {
                reason: SpatialBufferFullReason::ApproximateByteCapacity,
                row,
            });
        }

        self.approximate_bytes = next_bytes;
        self.rows.push(row);
        add_saturating(
            &mut self.stats.accepted_rows,
            1,
            &mut self.stats.counters_saturated,
        );
        add_saturating(
            &mut self.stats.accepted_approximate_bytes,
            approximate_bytes as u64,
            &mut self.stats.counters_saturated,
        );
        self.stats.high_water_rows = self.stats.high_water_rows.max(self.rows.len());
        self.stats.high_water_approximate_bytes = self
            .stats
            .high_water_approximate_bytes
            .max(self.approximate_bytes);
        Ok(())
    }

    /// Stably sort by `(Hilbert key, signed OSM ID)` and drain all owned rows.
    pub fn drain_sorted(&mut self) -> Drain<'_, BufferedSpatialRow<T>> {
        self.rows.sort_by(|left, right| {
            let ordering = left.placement.sort_key.cmp(&right.placement.sort_key);
            if ordering == Ordering::Equal {
                // `slice::sort_by` is stable. Making the equal case explicit
                // documents that duplicate keys retain deterministic input
                // order when their producer is deterministic.
                Ordering::Equal
            } else {
                ordering
            }
        });
        self.approximate_bytes = 0;
        if !self.rows.is_empty() {
            add_saturating(
                &mut self.stats.drains,
                1,
                &mut self.stats.counters_saturated,
            );
        }
        self.rows.drain(..)
    }

    /// Stably sort and transfer the backing allocation to the caller.
    ///
    /// Unlike collecting [`Self::drain_sorted`], this does not retain the old
    /// pointer array while a writer owns the drained batch, which makes global
    /// spatial-buffer accounting closer to the actual heap high-water mark.
    pub fn take_sorted(&mut self) -> Vec<BufferedSpatialRow<T>> {
        self.rows.sort_by_key(|row| row.placement.sort_key);
        self.approximate_bytes = 0;
        if !self.rows.is_empty() {
            add_saturating(
                &mut self.stats.drains,
                1,
                &mut self.stats.counters_saturated,
            );
        }
        std::mem::take(&mut self.rows)
    }

    fn record_rejection(&mut self, approximate_bytes: usize) {
        add_saturating(
            &mut self.stats.rejected_rows,
            1,
            &mut self.stats.counters_saturated,
        );
        add_saturating(
            &mut self.stats.rejected_approximate_bytes,
            approximate_bytes as u64,
            &mut self.stats.counters_saturated,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn coordinate(longitude_e7: i32, latitude_e7: i32) -> CoordinateE7 {
        CoordinateE7::from_e7(longitude_e7, latitude_e7).unwrap()
    }

    fn regional_policy() -> OverflowPolicy {
        OverflowPolicy::new((60 * E7_PER_DEGREE) as u64, (30 * E7_PER_DEGREE) as u64).unwrap()
    }

    #[test]
    fn quantization_is_exact_at_crs84_bounds_and_canonicalizes_the_seam() {
        assert_eq!(quantize_longitude(MIN_LONGITUDE_E7), 0);
        assert_eq!(quantize_longitude(MAX_LONGITUDE_E7), 0);
        assert_eq!(quantize_longitude(0), 1 << 31);
        assert_eq!(quantize_latitude(MIN_LATITUDE_E7), 0);
        assert_eq!(quantize_latitude(0), 1 << 31);
        assert_eq!(quantize_latitude(MAX_LATITUDE_E7), u32::MAX);

        assert_eq!(
            hilbert_key(coordinate(MIN_LONGITUDE_E7, 0)),
            hilbert_key(coordinate(MAX_LONGITUDE_E7, 0))
        );
    }

    #[test]
    fn small_hilbert_curve_is_complete_and_neighbor_continuous() {
        let mut cells = Vec::new();
        for x in 0..4 {
            for y in 0..4 {
                cells.push((hilbert_index(x, y, 2), x, y));
            }
        }
        cells.sort_unstable();
        assert_eq!(
            cells.iter().map(|cell| cell.0).collect::<Vec<_>>(),
            (0..16).collect::<Vec<_>>()
        );
        for pair in cells.windows(2) {
            let dx = i32::abs(pair[0].1 as i32 - pair[1].1 as i32);
            let dy = i32::abs(pair[0].2 as i32 - pair[1].2 as i32);
            assert_eq!(dx + dy, 1);
        }
    }

    #[test]
    fn hilbert_quadrants_are_contiguous_not_modulo_striped() {
        let quarter = 1u64 << 62;
        assert!(hilbert_index(0, 0, 32) < quarter);
        assert!((quarter..2 * quarter).contains(&hilbert_index(0, u32::MAX, 32)));
        assert!((2 * quarter..3 * quarter).contains(&hilbert_index(u32::MAX, u32::MAX, 32)));
        assert!(hilbert_index(u32::MAX, 0, 32) >= 3 * quarter);
    }

    #[test]
    fn equal_range_bucket_boundaries_cover_the_full_u64_domain() {
        let count = NonZeroU32::new(4).unwrap();
        assert_eq!(bucket_for_key(0, count), 0);
        assert_eq!(bucket_for_key((1u64 << 62) - 1, count), 0);
        assert_eq!(bucket_for_key(1u64 << 62, count), 1);
        assert_eq!(bucket_for_key(1u64 << 63, count), 2);
        assert_eq!(bucket_for_key(u64::MAX, count), 3);
    }

    #[test]
    fn uniform_density_produces_quarter_cuts_and_balanced_planned_weight() {
        let mut histogram = HilbertHistogram::new(16).unwrap();
        for bin in 0..16 {
            histogram.record(histogram_bin_start(bin, histogram.bin_count()), 1);
        }
        let cuts = DensityWeightedCuts::from_histogram(&histogram, 4).unwrap();
        assert_eq!(
            cuts.bucket_starts(),
            &[0, 1u64 << 62, 1u64 << 63, 3u64 << 62]
        );
        assert_eq!(cuts.planned_bucket_weights(), &[4, 4, 4, 4]);
        assert_eq!(cuts.effective_nonempty_buckets(), 4);
        assert!(!cuts.fell_back_to_equal_ranges());
        assert_eq!(cuts.bucket_for_key(u64::MAX), 3);
    }

    #[test]
    fn hot_histogram_cell_yields_deterministic_empty_logical_buckets() {
        let mut histogram = HilbertHistogram::new(8).unwrap();
        histogram.record(0, 100);
        histogram.record(1u64 << 63, 1);
        let cuts = DensityWeightedCuts::from_histogram(&histogram, 4).unwrap();
        assert_eq!(
            cuts.bucket_starts(),
            &[0, 1u64 << 61, 1u64 << 61, 1u64 << 61]
        );
        assert_eq!(cuts.planned_bucket_weights(), &[100, 0, 0, 1]);
        assert_eq!(cuts.effective_nonempty_buckets(), 2);
    }

    #[test]
    fn empty_density_falls_back_to_exact_equal_ranges() {
        let histogram = HilbertHistogram::new(16).unwrap();
        let cuts = DensityWeightedCuts::from_histogram(&histogram, 3).unwrap();
        assert!(cuts.fell_back_to_equal_ranges());
        assert_eq!(cuts.histogram_total_weight(), 0);
        assert_eq!(
            cuts.bucket_starts(),
            equal_bucket_starts(NonZeroU32::new(3).unwrap())
        );
        for key in [0, 1, u64::MAX / 3, u64::MAX / 2, u64::MAX] {
            assert_eq!(
                cuts.bucket_for_key(key),
                bucket_for_key(key, NonZeroU32::new(3).unwrap())
            );
        }
    }

    #[test]
    fn histogram_saturates_public_counters_without_wrapping_cut_math() {
        let mut histogram = HilbertHistogram::new(2).unwrap();
        histogram.record(0, u64::MAX);
        histogram.record(u64::MAX, u64::MAX);
        assert_eq!(histogram.total_weight(), u64::MAX);
        assert!(histogram.counters_saturated());
        let cuts = DensityWeightedCuts::from_histogram(&histogram, 2).unwrap();
        assert_eq!(cuts.histogram_total_weight(), 2 * u128::from(u64::MAX));
        assert_eq!(cuts.planned_bucket_weights(), &[u128::from(u64::MAX); 2]);
    }

    #[test]
    fn layout_with_density_cuts_routes_using_the_planned_boundaries() {
        let mut histogram = HilbertHistogram::new(4).unwrap();
        histogram.record(0, 1);
        histogram.record(1u64 << 62, 1);
        histogram.record(1u64 << 63, 10);
        histogram.record(3u64 << 62, 10);
        let cuts = DensityWeightedCuts::from_histogram(&histogram, 2).unwrap();
        let domain = Crs84BoundsE7::new(
            MIN_LONGITUDE_E7,
            MIN_LATITUDE_E7,
            MAX_LONGITUDE_E7,
            MAX_LATITUDE_E7,
        )
        .unwrap();
        let layout = SpatialLayout::with_cuts(domain, OverflowPolicy::allow_all(), cuts).unwrap();
        assert_eq!(layout.bucket_count().get(), 2);
        assert!(layout.weighted_cuts().is_some());
        for key in [0, 1u64 << 62, 1u64 << 63, 3u64 << 62, u64::MAX] {
            assert_eq!(
                layout.bucket_for_key(key),
                layout.weighted_cuts().unwrap().bucket_for_key(key)
            );
        }
    }

    #[test]
    fn wrapped_bounds_use_the_eastward_arc_and_keep_small_seam_features_local() {
        let bounds = Crs84BoundsE7::new(
            170 * E7_PER_DEGREE as i32,
            -E7_PER_DEGREE as i32,
            -170 * E7_PER_DEGREE as i32,
            E7_PER_DEGREE as i32,
        )
        .unwrap();
        assert!(bounds.crosses_antimeridian());
        assert_eq!(bounds.longitude_span_e7(), (20 * E7_PER_DEGREE) as u64);
        assert_eq!(bounds.center(), coordinate(MAX_LONGITUDE_E7, 0));

        let layout = SpatialLayout::new(64, regional_policy()).unwrap();
        let placement = layout.place_bounds(7, bounds);
        assert!(!placement.lane.is_overflow());
        assert_eq!(
            placement.sort_key.hilbert,
            hilbert_key(coordinate(MIN_LONGITUDE_E7, 0))
        );
        assert_eq!(
            placement.source,
            SpatialSource::Bounds {
                crosses_antimeridian: true
            }
        );
    }

    #[test]
    fn large_or_global_bounds_enter_reasoned_overflow_lanes() {
        let layout = SpatialLayout::new(8, regional_policy()).unwrap();
        let longitude_only = Crs84BoundsE7::new(
            -40 * E7_PER_DEGREE as i32,
            0,
            40 * E7_PER_DEGREE as i32,
            10 * E7_PER_DEGREE as i32,
        )
        .unwrap();
        assert_eq!(
            layout.place_bounds(1, longitude_only).lane,
            SpatialLane::Overflow(OverflowReason::LongitudeSpan)
        );

        let world = Crs84BoundsE7::new(
            MIN_LONGITUDE_E7,
            MIN_LATITUDE_E7,
            MAX_LONGITUDE_E7,
            MAX_LATITUDE_E7,
        )
        .unwrap();
        assert_eq!(
            layout.place_bounds(2, world).lane,
            SpatialLane::Overflow(OverflowReason::LongitudeAndLatitudeSpan)
        );
    }

    #[test]
    fn span_threshold_is_inclusive() {
        let policy =
            OverflowPolicy::new((20 * E7_PER_DEGREE) as u64, (10 * E7_PER_DEGREE) as u64).unwrap();
        let layout = SpatialLayout::new(4, policy).unwrap();
        let accepted = Crs84BoundsE7::new(
            170 * E7_PER_DEGREE as i32,
            0,
            -170 * E7_PER_DEGREE as i32,
            10 * E7_PER_DEGREE as i32,
        )
        .unwrap();
        assert!(!layout.place_bounds(1, accepted).lane.is_overflow());

        let rejected = Crs84BoundsE7::new(
            169 * E7_PER_DEGREE as i32,
            0,
            -170 * E7_PER_DEGREE as i32,
            10 * E7_PER_DEGREE as i32,
        )
        .unwrap();
        assert_eq!(
            layout.place_bounds(2, rejected).lane,
            SpatialLane::Overflow(OverflowReason::LongitudeSpan)
        );
    }

    #[test]
    fn placements_are_deterministic() {
        let layout = SpatialLayout::new(37, OverflowPolicy::allow_all()).unwrap();
        let point = coordinate(-691_234_567, 447_654_321);
        let expected = layout.place_point(123, point);
        for _ in 0..100 {
            assert_eq!(layout.place_point(123, point), expected);
        }
    }

    #[test]
    fn default_layout_key_matches_global_domain_key() {
        let layout = SpatialLayout::new(17, OverflowPolicy::allow_all()).unwrap();
        let point = coordinate(-691_234_567, 447_654_321);
        let placement = layout.place_point(1, point);
        assert_eq!(placement.sort_key.hilbert, hilbert_key(point));
        assert_eq!(
            placement.sort_key.hilbert,
            hilbert_key_in_domain(point, layout.domain()).unwrap()
        );
    }

    #[test]
    fn regional_domain_spreads_a_regular_grid_evenly_over_hilbert_quarters() {
        let domain = Crs84BoundsE7::new(
            -72 * E7_PER_DEGREE as i32,
            44 * E7_PER_DEGREE as i32,
            -68 * E7_PER_DEGREE as i32,
            48 * E7_PER_DEGREE as i32,
        )
        .unwrap();
        let layout = SpatialLayout::with_domain(4, domain, OverflowPolicy::allow_all()).unwrap();
        let mut counts = [0usize; 4];
        for x in 0..4 {
            for y in 0..4 {
                let longitude = -72 * E7_PER_DEGREE + (2 * x + 1) * E7_PER_DEGREE / 2;
                let latitude = 44 * E7_PER_DEGREE + (2 * y + 1) * E7_PER_DEGREE / 2;
                let placement =
                    layout.place_point(4 * y + x, coordinate(longitude as i32, latitude as i32));
                counts[placement.lane.bucket().unwrap() as usize] += 1;
            }
        }
        assert_eq!(counts, [4, 4, 4, 4]);
    }

    #[test]
    fn regional_domain_routes_dependency_coordinates_outside_it_to_overflow() {
        let domain = Crs84BoundsE7::new(
            -72 * E7_PER_DEGREE as i32,
            44 * E7_PER_DEGREE as i32,
            -68 * E7_PER_DEGREE as i32,
            48 * E7_PER_DEGREE as i32,
        )
        .unwrap();
        let layout = SpatialLayout::with_domain(8, domain, OverflowPolicy::allow_all()).unwrap();
        let edge = layout.place_point(
            1,
            coordinate(-72 * E7_PER_DEGREE as i32, 44 * E7_PER_DEGREE as i32),
        );
        assert_eq!(edge.lane, SpatialLane::Bucket(0));

        let outside = coordinate(-72 * E7_PER_DEGREE as i32 - 1, 44 * E7_PER_DEGREE as i32);
        let placement = layout.place_point(2, outside);
        assert_eq!(
            placement.lane,
            SpatialLane::Overflow(OverflowReason::OutsideDomain)
        );
        assert_eq!(placement.sort_key.hilbert, hilbert_key(outside));
        assert_eq!(hilbert_key_in_domain(outside, domain), None);
    }

    #[test]
    fn missing_geometry_has_a_dedicated_deterministic_lane_and_id_order() {
        let layout = SpatialLayout::new(8, OverflowPolicy::allow_all()).unwrap();
        let first = layout.place_missing(-2);
        let second = layout.place_missing(3);
        assert_eq!(
            first.lane,
            SpatialLane::Overflow(OverflowReason::MissingBounds)
        );
        assert_eq!(first.source, SpatialSource::MissingBounds);
        assert_eq!(first.center, coordinate(0, 0));
        assert_eq!(first.sort_key.hilbert, second.sort_key.hilbert);
        assert!(first.sort_key < second.sort_key);

        let mut stats = SpatialLayoutStats::for_layout(&layout);
        stats.record(first, 7).unwrap();
        assert_eq!(stats.missing_bounds_rows, 1);
        assert_eq!(
            stats.overflow(OverflowReason::MissingBounds),
            SpatialLaneStats {
                rows: 1,
                approximate_bytes: 7
            }
        );
    }

    #[test]
    fn wrapped_regional_domain_accepts_both_antimeridian_representations() {
        let domain = Crs84BoundsE7::new(
            170 * E7_PER_DEGREE as i32,
            -10 * E7_PER_DEGREE as i32,
            -170 * E7_PER_DEGREE as i32,
            10 * E7_PER_DEGREE as i32,
        )
        .unwrap();
        let west_seam = coordinate(MIN_LONGITUDE_E7, 0);
        let east_seam = coordinate(MAX_LONGITUDE_E7, 0);
        assert_eq!(
            hilbert_key_in_domain(west_seam, domain),
            hilbert_key_in_domain(east_seam, domain)
        );
        assert_eq!(hilbert_key_in_domain(coordinate(0, 0), domain), None);

        let seam_adjacent = Crs84BoundsE7::new(
            MIN_LONGITUDE_E7,
            -10 * E7_PER_DEGREE as i32,
            -170 * E7_PER_DEGREE as i32,
            10 * E7_PER_DEGREE as i32,
        )
        .unwrap();
        assert_eq!(
            hilbert_key_in_domain(west_seam, seam_adjacent),
            hilbert_key_in_domain(east_seam, seam_adjacent)
        );
    }

    #[test]
    fn regional_domain_must_have_area() {
        let zero_width = Crs84BoundsE7::new(0, 0, 0, 1).unwrap();
        assert_eq!(
            SpatialLayout::with_domain(1, zero_width, OverflowPolicy::allow_all()).unwrap_err(),
            SpatialLayoutConfigError::ZeroLongitudeDomainSpan
        );
        let zero_height = Crs84BoundsE7::new(0, 0, 1, 0).unwrap();
        assert_eq!(
            SpatialLayout::with_domain(1, zero_height, OverflowPolicy::allow_all()).unwrap_err(),
            SpatialLayoutConfigError::ZeroLatitudeDomainSpan
        );
    }

    #[test]
    fn layout_stats_track_lanes_sources_weights_and_merge() {
        let layout = SpatialLayout::new(4, regional_policy()).unwrap();
        let mut left = SpatialLayoutStats::for_layout(&layout);
        let point = layout.place_point(1, coordinate(0, 0));
        left.record(point, 10).unwrap();

        let wrapped = Crs84BoundsE7::new(
            170 * E7_PER_DEGREE as i32,
            0,
            -170 * E7_PER_DEGREE as i32,
            E7_PER_DEGREE as i32,
        )
        .unwrap();
        let mut right = SpatialLayoutStats::for_layout(&layout);
        right.record(layout.place_bounds(2, wrapped), 20).unwrap();
        let world = Crs84BoundsE7::new(
            MIN_LONGITUDE_E7,
            MIN_LATITUDE_E7,
            MAX_LONGITUDE_E7,
            MAX_LATITUDE_E7,
        )
        .unwrap();
        right.record(layout.place_bounds(3, world), 30).unwrap();

        left.merge(&right).unwrap();
        assert_eq!(left.total_rows, 3);
        assert_eq!(left.total_approximate_bytes, 60);
        assert_eq!(left.point_rows, 1);
        assert_eq!(left.bounds_rows, 2);
        assert_eq!(left.antimeridian_wrapped_bounds, 1);
        assert_eq!(
            left.overflow(OverflowReason::LongitudeAndLatitudeSpan),
            SpatialLaneStats {
                rows: 1,
                approximate_bytes: 30
            }
        );
        assert_eq!(
            left.buckets().iter().map(|stats| stats.rows).sum::<u64>(),
            2
        );
    }

    #[test]
    fn bounded_buffer_rejects_before_growth_and_stably_drains_by_key_then_id() {
        let layout = SpatialLayout::new(1, OverflowPolicy::allow_all()).unwrap();
        let location = coordinate(0, 0);
        let mut buffer = BoundedSpatialBuffer::new(
            NonZeroUsize::new(3).unwrap(),
            NonZeroUsize::new(12).unwrap(),
        );
        buffer
            .try_push(layout.place_point(2, location), 4, "id-2")
            .unwrap();
        buffer
            .try_push(layout.place_point(1, location), 4, "id-1-first")
            .unwrap();
        buffer
            .try_push(layout.place_point(1, location), 4, "id-1-second")
            .unwrap();
        let rejected = buffer
            .try_push(layout.place_point(3, location), 1, "rejected")
            .unwrap_err();
        assert_eq!(rejected.reason, SpatialBufferFullReason::RowCapacity);
        assert_eq!(rejected.row.value, "rejected");
        assert_eq!(buffer.approximate_bytes(), 12);

        let values = buffer
            .drain_sorted()
            .map(|row| row.value)
            .collect::<Vec<_>>();
        assert_eq!(values, ["id-1-first", "id-1-second", "id-2"]);
        assert_eq!(buffer.approximate_bytes(), 0);
        assert!(buffer.is_empty());
        assert_eq!(buffer.stats().high_water_rows, 3);
        assert_eq!(buffer.stats().high_water_approximate_bytes, 12);
        assert_eq!(buffer.stats().rejected_rows, 1);
        assert_eq!(buffer.stats().drains, 1);
    }

    #[test]
    fn bounded_buffer_enforces_weight_independently_of_rows() {
        let layout = SpatialLayout::new(1, OverflowPolicy::allow_all()).unwrap();
        let mut buffer = BoundedSpatialBuffer::new(
            NonZeroUsize::new(10).unwrap(),
            NonZeroUsize::new(5).unwrap(),
        );
        buffer
            .try_push(layout.place_point(1, coordinate(0, 0)), 4, 1)
            .unwrap();
        let rejected = buffer
            .try_push(layout.place_point(2, coordinate(0, 0)), 2, 2)
            .unwrap_err();
        assert_eq!(
            rejected.reason,
            SpatialBufferFullReason::ApproximateByteCapacity
        );
        assert_eq!(buffer.len(), 1);
        assert_eq!(buffer.approximate_bytes(), 4);
    }

    #[test]
    fn take_sorted_transfers_rows_and_resets_accounting() {
        let layout = SpatialLayout::new(1, OverflowPolicy::allow_all()).unwrap();
        let mut buffer = BoundedSpatialBuffer::new(
            NonZeroUsize::new(10).unwrap(),
            NonZeroUsize::new(100).unwrap(),
        );
        buffer
            .try_push(layout.place_point(2, coordinate(0, 0)), 5, "two")
            .unwrap();
        buffer
            .try_push(layout.place_point(1, coordinate(0, 0)), 7, "one")
            .unwrap();
        let rows = buffer.take_sorted();
        assert_eq!(
            rows.into_iter().map(|row| row.value).collect::<Vec<_>>(),
            ["one", "two"]
        );
        assert!(buffer.is_empty());
        assert_eq!(buffer.approximate_bytes(), 0);
        assert_eq!(buffer.stats().drains, 1);
    }
}
