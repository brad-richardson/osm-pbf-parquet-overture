//! Local file-backed storage for direct relation-way linework.
//!
//! The relation prescan produces a sorted, unique list of required way IDs.
//! This store persists that list and aligns one eight-byte location record to
//! every ordinal. During the forward way pass, callers append only the required
//! ways they actually encounter; gaps remain pre-zeroed and therefore require
//! neither one call nor one write per missing way.
//!
//! Each location record uses its high 40 bits for the starting coordinate
//! ordinal and its low 24 bits for count/state:
//!
//! * `0`: missing way (including an untouched gap);
//! * `1`: explicitly resolved null LineString;
//! * `2..=0x00ff_ffff`: a present line with that many coordinates.
//!
//! This permits 16,777,215 coordinates in one way and 2^40 coordinates across
//! the store (an 8 TiB coordinate file). Both are well above practical OSM and
//! configured scratch limits. The index costs exactly eight bytes per required
//! way for records. Reopenable random lookup also persists the sorted IDs at a
//! separate eight bytes per way.

use std::error::Error;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use memmap2::{Mmap, MmapMut, MmapOptions};

use crate::geometry::CoordinateE7;
use crate::mmap_rank_node_location::ScratchPersistence;

const HEADER_BYTES: u64 = 4096;
const PAGE_BYTES: u64 = 4096;
const COMPLETE_BYTES: u64 = 16;
const FORMAT_VERSION: u32 = 1;
const INDEX_MAGIC: &[u8; 8] = b"OSMRWAY1";
const COMPLETE_MAGIC: &[u8; 8] = b"OSMWDONE";
const INDEX_FILE: &str = "index.rwi";
const COORDINATE_FILE: &str = "coordinates.rwc";
const COMPLETE_FILE: &str = "COMPLETE";

const HEADER_VERSION: usize = 8;
const HEADER_STATE: usize = 12;
const HEADER_REQUIRED_WAYS: usize = 16;
const HEADER_IDS_OFFSET: usize = 24;
const HEADER_RECORDS_OFFSET: usize = 32;
const HEADER_INDEX_BYTES: usize = 40;
const HEADER_COORDINATE_COUNT: usize = 48;
const HEADER_PRESENT_WAYS: usize = 56;
const HEADER_NULL_WAYS: usize = 64;
const HEADER_APPEND_CALLS: usize = 72;
const HEADER_COORDINATE_BYTES: usize = 80;

const STATE_BUILDING: u32 = 0;
const STATE_FROZEN: u32 = 1;
const RECORD_COUNT_BITS: u32 = 24;
const RECORD_COUNT_MASK: u64 = (1u64 << RECORD_COUNT_BITS) - 1;
const MAX_WAY_COORDINATES: usize = RECORD_COUNT_MASK as usize;
const MAX_TOTAL_COORDINATES: u64 = 1u64 << (64 - RECORD_COUNT_BITS);

static NEXT_RUN_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RelationWayStoreConfig {
    pub scratch_parent: PathBuf,
    pub max_disk_bytes: u64,
    pub persistence: ScratchPersistence,
}

impl RelationWayStoreConfig {
    pub fn new(scratch_parent: impl Into<PathBuf>, max_disk_bytes: u64) -> Self {
        Self {
            scratch_parent: scratch_parent.into(),
            max_disk_bytes,
            persistence: ScratchPersistence::DeleteOnDrop,
        }
    }

    pub fn with_persistence(mut self, persistence: ScratchPersistence) -> Self {
        self.persistence = persistence;
        self
    }
}

#[derive(Clone, Copy, Debug)]
pub enum RelationWayInput<'a> {
    /// Explicitly record a missing dependency. Skipped dependencies have the
    /// same persisted state without requiring this call.
    Missing,
    /// The way was found but its resolved LineString geometry is null.
    Null,
    /// At least two resolved, adjacent-deduplicated E7 coordinates.
    Coordinates(&'a [CoordinateE7]),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RelationWayStoreStats {
    pub required_ways: u64,
    pub append_calls: u64,
    pub missing_ways: u64,
    pub null_ways: u64,
    pub present_ways: u64,
    pub coordinates: u64,
    pub index_file_bytes: u64,
    pub coordinate_file_bytes: u64,
    pub logical_file_bytes: u64,
    pub peak_logical_file_bytes: u64,
    pub frozen: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RelationWayStoreError {
    RequiredWayIdsNotStrictlyIncreasing {
        ordinal: usize,
        previous: i64,
        way_id: i64,
    },
    CapacityTooLarge {
        required_ways: usize,
    },
    ScratchLimitExceeded {
        limit_bytes: u64,
        required_bytes: u64,
    },
    InputOutOfOrder {
        previous: i64,
        way_id: i64,
    },
    WayNotRequired {
        way_id: i64,
    },
    WayLineTooShort {
        way_id: i64,
        point_count: usize,
    },
    WayLineTooLong {
        way_id: i64,
        point_count: usize,
        max_points: usize,
    },
    CoordinateCapacityExceeded {
        current: u64,
        additional: u64,
        max: u64,
    },
    StoreFrozen,
    StoreNotFrozen,
    OrdinalOutOfBounds {
        ordinal: usize,
        required_ways: usize,
    },
    Storage {
        operation: &'static str,
        path: PathBuf,
        message: String,
    },
    CorruptIndex {
        path: PathBuf,
        message: String,
    },
}

impl fmt::Display for RelationWayStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RequiredWayIdsNotStrictlyIncreasing {
                ordinal,
                previous,
                way_id,
            } => write!(
                formatter,
                "required way IDs must be strictly increasing: ordinal {ordinal} has {way_id} after {previous}"
            ),
            Self::CapacityTooLarge { required_ways } => write!(
                formatter,
                "relation-way index for {required_ways} required ways is too large"
            ),
            Self::ScratchLimitExceeded {
                limit_bytes,
                required_bytes,
            } => write!(
                formatter,
                "relation-way scratch limit of {limit_bytes} bytes is smaller than required {required_bytes} bytes"
            ),
            Self::InputOutOfOrder { previous, way_id } => write!(
                formatter,
                "relation-way inputs must be strictly increasing: {way_id} followed {previous}"
            ),
            Self::WayNotRequired { way_id } => {
                write!(
                    formatter,
                    "way {way_id} is not in the required dependency set"
                )
            }
            Self::WayLineTooShort {
                way_id,
                point_count,
            } => write!(
                formatter,
                "way {way_id} has {point_count} coordinate(s); use the explicit null state for fewer than two"
            ),
            Self::WayLineTooLong {
                way_id,
                point_count,
                max_points,
            } => write!(
                formatter,
                "way {way_id} has {point_count} coordinates, exceeding the packed-record limit of {max_points}"
            ),
            Self::CoordinateCapacityExceeded {
                current,
                additional,
                max,
            } => write!(
                formatter,
                "relation-way coordinate count {current} + {additional} exceeds packed-record capacity {max}"
            ),
            Self::StoreFrozen => write!(formatter, "relation-way store is already frozen"),
            Self::StoreNotFrozen => write!(formatter, "relation-way store is not frozen"),
            Self::OrdinalOutOfBounds {
                ordinal,
                required_ways,
            } => write!(
                formatter,
                "relation-way ordinal {ordinal} is outside {required_ways} required ways"
            ),
            Self::Storage {
                operation,
                path,
                message,
            } => write!(
                formatter,
                "relation-way {operation} failed for {}: {message}",
                path.display()
            ),
            Self::CorruptIndex { path, message } => write!(
                formatter,
                "invalid relation-way index {}: {message}",
                path.display()
            ),
        }
    }
}

impl Error for RelationWayStoreError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct StoreLayout {
    required_ways: u64,
    ids_offset: u64,
    records_offset: u64,
    index_bytes: u64,
}

impl StoreLayout {
    fn new(required_ways: usize) -> Result<Self, RelationWayStoreError> {
        let required_ways_u64 = u64::try_from(required_ways)
            .map_err(|_| RelationWayStoreError::CapacityTooLarge { required_ways })?;
        let ids_bytes = required_ways_u64
            .checked_mul(8)
            .ok_or(RelationWayStoreError::CapacityTooLarge { required_ways })?;
        let ids_offset = HEADER_BYTES;
        let records_offset = align_up(
            ids_offset
                .checked_add(ids_bytes)
                .ok_or(RelationWayStoreError::CapacityTooLarge { required_ways })?,
            PAGE_BYTES,
        )
        .ok_or(RelationWayStoreError::CapacityTooLarge { required_ways })?;
        let index_bytes = records_offset
            .checked_add(
                required_ways_u64
                    .checked_mul(8)
                    .ok_or(RelationWayStoreError::CapacityTooLarge { required_ways })?,
            )
            .ok_or(RelationWayStoreError::CapacityTooLarge { required_ways })?;
        usize::try_from(index_bytes)
            .map_err(|_| RelationWayStoreError::CapacityTooLarge { required_ways })?;
        Ok(Self {
            required_ways: required_ways_u64,
            ids_offset,
            records_offset,
            index_bytes,
        })
    }
}

/// A zero-copy view of packed coordinates in the read-only coordinate mmap.
#[derive(Clone, Copy, Debug)]
pub struct PackedCoordinateRange<'a> {
    bytes: &'a [u8],
    path: &'a Path,
}

impl PackedCoordinateRange<'_> {
    pub fn len(&self) -> usize {
        self.bytes.len() / 8
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    pub fn get(&self, index: usize) -> Result<Option<CoordinateE7>, RelationWayStoreError> {
        if index >= self.len() {
            return Ok(None);
        }
        let packed = read_u64(self.bytes, index * 8);
        CoordinateE7::unpack(packed).map(Some).ok_or_else(|| {
            corrupt(
                self.path,
                format!("coordinate {index} contains invalid packed E7 value {packed:#x}"),
            )
        })
    }

    /// Clear `output`, decode this range, and append coordinates in order.
    pub fn decode_into(&self, output: &mut Vec<CoordinateE7>) -> Result<(), RelationWayStoreError> {
        output.clear();
        output.reserve(self.len());
        for index in 0..self.len() {
            output.push(
                self.get(index)?
                    .expect("the loop index is within the coordinate range"),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub enum RelationWayLookup<'a> {
    Missing,
    Null,
    Coordinates(PackedCoordinateRange<'a>),
}

/// Immutable, cheaply copyable lookup handle for a frozen relation-way store.
///
/// Constructing this view proves the store has completed its mutable build
/// phase. It contains only shared references to read-only mmaps, so one view
/// can be copied into multiple relation-topology workers without sharing any
/// mutable store state.
#[derive(Clone, Copy, Debug)]
pub struct FrozenRelationWayStore<'a> {
    index: &'a [u8],
    coordinates: Option<&'a [u8]>,
    index_path: &'a Path,
    coordinate_path: &'a Path,
    layout: StoreLayout,
}

impl<'a> FrozenRelationWayStore<'a> {
    /// Random lookup by way ID. `Ok(None)` means the ID was never required;
    /// `Ok(Some(Missing))` means it was required but unavailable.
    pub fn lookup_way(
        &self,
        way_id: i64,
    ) -> Result<Option<RelationWayLookup<'a>>, RelationWayStoreError> {
        let Some(ordinal) = self.find_required(way_id) else {
            return Ok(None);
        };
        self.lookup_ordinal(ordinal).map(Some)
    }

    /// Lookup by the ordinal in the prescan's sorted dependency set.
    pub fn lookup_ordinal(
        &self,
        ordinal: usize,
    ) -> Result<RelationWayLookup<'a>, RelationWayStoreError> {
        if ordinal >= self.layout.required_ways as usize {
            return Err(RelationWayStoreError::OrdinalOutOfBounds {
                ordinal,
                required_ways: self.layout.required_ways as usize,
            });
        }
        let record = read_u64(
            self.index,
            self.layout.records_offset as usize + ordinal * 8,
        );
        match record {
            0 => Ok(RelationWayLookup::Missing),
            1 => Ok(RelationWayLookup::Null),
            _ => {
                let (coordinate_ordinal, count) = unpack_record(record);
                let byte_start = coordinate_ordinal
                    .checked_mul(8)
                    .ok_or_else(|| corrupt(self.index_path, "coordinate byte offset overflow"))?;
                let byte_len = u64::from(count)
                    .checked_mul(8)
                    .ok_or_else(|| corrupt(self.index_path, "coordinate byte length overflow"))?;
                let byte_end = byte_start
                    .checked_add(byte_len)
                    .ok_or_else(|| corrupt(self.index_path, "coordinate range overflow"))?;
                let coordinates = self.coordinates.ok_or_else(|| {
                    corrupt(
                        self.coordinate_path,
                        "present record exists but coordinate file is empty",
                    )
                })?;
                let range = coordinates
                    .get(byte_start as usize..byte_end as usize)
                    .ok_or_else(|| {
                        corrupt(
                            self.coordinate_path,
                            format!(
                                "record references byte range {byte_start}..{byte_end} outside {} bytes",
                                coordinates.len()
                            ),
                        )
                    })?;
                Ok(RelationWayLookup::Coordinates(PackedCoordinateRange {
                    bytes: range,
                    path: self.coordinate_path,
                }))
            }
        }
    }

    pub fn way_id_at(&self, ordinal: usize) -> Option<i64> {
        (ordinal < self.layout.required_ways as usize)
            .then(|| read_i64(self.index, self.layout.ids_offset as usize + ordinal * 8))
    }

    fn find_required(&self, way_id: i64) -> Option<usize> {
        let mut low = 0usize;
        let mut high = self.layout.required_ways as usize;
        while low < high {
            let middle = low + (high - low) / 2;
            let candidate = read_i64(self.index, self.layout.ids_offset as usize + middle * 8);
            match candidate.cmp(&way_id) {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => return Some(middle),
            }
        }
        None
    }
}

/// Sequential builder and frozen random-access relation-way store.
pub struct RelationWayStore {
    root: PathBuf,
    index_path: PathBuf,
    coordinate_path: PathBuf,
    persistence: ScratchPersistence,
    max_disk_bytes: u64,
    layout: StoreLayout,
    index_file: Option<File>,
    mutable_index: Option<MmapMut>,
    frozen_index: Option<Mmap>,
    coordinate_writer: Option<BufWriter<File>>,
    frozen_coordinates: Option<Mmap>,
    next_search_ordinal: usize,
    last_input_way_id: Option<i64>,
    append_calls: u64,
    null_ways: u64,
    present_ways: u64,
    coordinate_count: u64,
    logical_file_bytes: u64,
    peak_logical_file_bytes: u64,
}

impl RelationWayStore {
    pub fn create(
        config: RelationWayStoreConfig,
        required_way_ids: &[i64],
    ) -> Result<Self, RelationWayStoreError> {
        validate_required_ids(required_way_ids)?;
        let layout = StoreLayout::new(required_way_ids.len())?;
        let reserved_completion_size = layout.index_bytes.checked_add(COMPLETE_BYTES).ok_or(
            RelationWayStoreError::CapacityTooLarge {
                required_ways: required_way_ids.len(),
            },
        )?;
        if reserved_completion_size > config.max_disk_bytes {
            return Err(RelationWayStoreError::ScratchLimitExceeded {
                limit_bytes: config.max_disk_bytes,
                required_bytes: reserved_completion_size,
            });
        }

        fs::create_dir_all(&config.scratch_parent).map_err(|error| {
            storage_error("create scratch parent", &config.scratch_parent, error)
        })?;
        let root = create_unique_child(&config.scratch_parent)?;
        let result = Self::create_in_child(config, required_way_ids, layout, root.clone());
        if result.is_err() {
            let _ = fs::remove_dir_all(root);
        }
        result
    }

    fn create_in_child(
        config: RelationWayStoreConfig,
        required_way_ids: &[i64],
        layout: StoreLayout,
        root: PathBuf,
    ) -> Result<Self, RelationWayStoreError> {
        let index_path = root.join(INDEX_FILE);
        let coordinate_path = root.join(COORDINATE_FILE);
        let index_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&index_path)
            .map_err(|error| storage_error("create index", &index_path, error))?;
        index_file
            .set_len(layout.index_bytes)
            .map_err(|error| storage_error("size index", &index_path, error))?;
        let mut mutable_index = unsafe {
            // SAFETY: the store owns this newly created file and never shrinks
            // it while this exact-length mutable mapping is alive.
            MmapOptions::new()
                .len(layout.index_bytes as usize)
                .map_mut(&index_file)
        }
        .map_err(|error| storage_error("map mutable index", &index_path, error))?;
        initialize_header(&mut mutable_index, layout);
        for (ordinal, way_id) in required_way_ids.iter().copied().enumerate() {
            write_i64(
                &mut mutable_index,
                layout.ids_offset as usize + ordinal * 8,
                way_id,
            );
        }
        mutable_index
            .flush()
            .map_err(|error| storage_error("flush initial index", &index_path, error))?;
        #[cfg(unix)]
        let _ = mutable_index.advise(memmap2::Advice::Sequential);

        let coordinate_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&coordinate_path)
            .map_err(|error| storage_error("create coordinate file", &coordinate_path, error))?;
        let coordinate_writer = BufWriter::with_capacity(1024 * 1024, coordinate_file);

        Ok(Self {
            root,
            index_path,
            coordinate_path,
            persistence: config.persistence,
            max_disk_bytes: config.max_disk_bytes,
            layout,
            index_file: Some(index_file),
            mutable_index: Some(mutable_index),
            frozen_index: None,
            coordinate_writer: Some(coordinate_writer),
            frozen_coordinates: None,
            next_search_ordinal: 0,
            last_input_way_id: None,
            append_calls: 0,
            null_ways: 0,
            present_ways: 0,
            coordinate_count: 0,
            logical_file_bytes: layout.index_bytes,
            peak_logical_file_bytes: layout.index_bytes,
        })
    }

    /// Open an immutable index retained with [`ScratchPersistence::Keep`].
    /// Reopened stores never delete the supplied directory.
    pub fn open_frozen(root: impl Into<PathBuf>) -> Result<Self, RelationWayStoreError> {
        let root = root.into();
        validate_completion_marker(&root.join(COMPLETE_FILE))?;
        let index_path = root.join(INDEX_FILE);
        let coordinate_path = root.join(COORDINATE_FILE);
        let index_file = File::open(&index_path)
            .map_err(|error| storage_error("open index", &index_path, error))?;
        let index_bytes = index_file
            .metadata()
            .map_err(|error| storage_error("stat index", &index_path, error))?
            .len();
        if index_bytes < HEADER_BYTES {
            return Err(corrupt(&index_path, "file is shorter than its header"));
        }
        let frozen_index = unsafe {
            // SAFETY: retained index files are immutable by contract while a
            // reopened store exists; this mapping is read-only.
            MmapOptions::new().map(&index_file)
        }
        .map_err(|error| storage_error("map frozen index", &index_path, error))?;
        let (layout, header) = validate_index_header(&index_path, &frozen_index, index_bytes)?;

        let coordinate_file = File::open(&coordinate_path)
            .map_err(|error| storage_error("open coordinate file", &coordinate_path, error))?;
        let coordinate_bytes = coordinate_file
            .metadata()
            .map_err(|error| storage_error("stat coordinate file", &coordinate_path, error))?
            .len();
        if coordinate_bytes != header.coordinate_bytes {
            return Err(corrupt(
                &coordinate_path,
                format!(
                    "file has {coordinate_bytes} bytes but index declares {}",
                    header.coordinate_bytes
                ),
            ));
        }
        let frozen_coordinates = if coordinate_bytes == 0 {
            None
        } else {
            Some(
                unsafe {
                    // SAFETY: same retained-index immutability contract as the
                    // index mmap; the mapping is read-only and exact-length.
                    MmapOptions::new().map(&coordinate_file)
                }
                .map_err(|error| {
                    storage_error("map frozen coordinates", &coordinate_path, error)
                })?,
            )
        };
        validate_ids(&index_path, &frozen_index, layout)?;
        validate_records(
            &index_path,
            &frozen_index,
            layout,
            header.coordinate_count,
            header.present_ways,
            header.null_ways,
        )?;
        #[cfg(unix)]
        {
            let _ = frozen_index.advise(memmap2::Advice::Random);
            if let Some(coordinates) = &frozen_coordinates {
                let _ = coordinates.advise(memmap2::Advice::Random);
            }
        }
        let logical_file_bytes = index_bytes
            .saturating_add(coordinate_bytes)
            .saturating_add(COMPLETE_BYTES);
        Ok(Self {
            root,
            index_path,
            coordinate_path,
            persistence: ScratchPersistence::Keep,
            max_disk_bytes: logical_file_bytes,
            layout,
            index_file: None,
            mutable_index: None,
            frozen_index: Some(frozen_index),
            coordinate_writer: None,
            frozen_coordinates,
            next_search_ordinal: layout.required_ways as usize,
            last_input_way_id: None,
            append_calls: header.append_calls,
            null_ways: header.null_ways,
            present_ways: header.present_ways,
            coordinate_count: header.coordinate_count,
            logical_file_bytes,
            peak_logical_file_bytes: logical_file_bytes,
        })
    }

    pub fn directory(&self) -> &Path {
        &self.root
    }

    pub fn is_frozen(&self) -> bool {
        self.frozen_index.is_some()
    }

    /// Append one required way. `way_id` values must be strictly increasing,
    /// but may skip any number of required IDs; skipped records stay Missing.
    pub fn append(
        &mut self,
        way_id: i64,
        input: RelationWayInput<'_>,
    ) -> Result<usize, RelationWayStoreError> {
        if self.is_frozen() {
            return Err(RelationWayStoreError::StoreFrozen);
        }
        if let Some(previous) = self.last_input_way_id
            && way_id <= previous
        {
            return Err(RelationWayStoreError::InputOutOfOrder { previous, way_id });
        }
        let ordinal = self
            .find_required_from(self.next_search_ordinal, way_id)
            .ok_or(RelationWayStoreError::WayNotRequired { way_id })?;

        let record = match input {
            RelationWayInput::Missing => 0,
            RelationWayInput::Null => 1,
            RelationWayInput::Coordinates(coordinates) => {
                if coordinates.len() < 2 {
                    return Err(RelationWayStoreError::WayLineTooShort {
                        way_id,
                        point_count: coordinates.len(),
                    });
                }
                if coordinates.len() > MAX_WAY_COORDINATES {
                    return Err(RelationWayStoreError::WayLineTooLong {
                        way_id,
                        point_count: coordinates.len(),
                        max_points: MAX_WAY_COORDINATES,
                    });
                }
                let additional = coordinates.len() as u64;
                let next_coordinate_count = self.coordinate_count.checked_add(additional).ok_or(
                    RelationWayStoreError::CoordinateCapacityExceeded {
                        current: self.coordinate_count,
                        additional,
                        max: MAX_TOTAL_COORDINATES,
                    },
                )?;
                if next_coordinate_count > MAX_TOTAL_COORDINATES {
                    return Err(RelationWayStoreError::CoordinateCapacityExceeded {
                        current: self.coordinate_count,
                        additional,
                        max: MAX_TOTAL_COORDINATES,
                    });
                }
                let coordinate_bytes = next_coordinate_count.checked_mul(8).ok_or(
                    RelationWayStoreError::CoordinateCapacityExceeded {
                        current: self.coordinate_count,
                        additional,
                        max: MAX_TOTAL_COORDINATES,
                    },
                )?;
                let required_bytes = self
                    .layout
                    .index_bytes
                    .checked_add(coordinate_bytes)
                    .and_then(|bytes| bytes.checked_add(COMPLETE_BYTES))
                    .ok_or(RelationWayStoreError::ScratchLimitExceeded {
                        limit_bytes: self.max_disk_bytes,
                        required_bytes: u64::MAX,
                    })?;
                if required_bytes > self.max_disk_bytes {
                    return Err(RelationWayStoreError::ScratchLimitExceeded {
                        limit_bytes: self.max_disk_bytes,
                        required_bytes,
                    });
                }
                let writer = self
                    .coordinate_writer
                    .as_mut()
                    .expect("building store retains its coordinate writer");
                for coordinate in coordinates {
                    writer
                        .write_all(&coordinate.pack().to_le_bytes())
                        .map_err(|error| {
                            storage_error("append coordinates", &self.coordinate_path, error)
                        })?;
                }
                let record = pack_record(self.coordinate_count, coordinates.len() as u32);
                self.coordinate_count = next_coordinate_count;
                self.present_ways += 1;
                self.logical_file_bytes = self.layout.index_bytes + coordinate_bytes;
                self.peak_logical_file_bytes =
                    self.peak_logical_file_bytes.max(self.logical_file_bytes);
                record
            }
        };

        if matches!(input, RelationWayInput::Null) {
            self.null_ways += 1;
        }
        let record_offset = self.layout.records_offset as usize + ordinal * 8;
        write_u64(
            self.mutable_index
                .as_mut()
                .expect("building store retains its mutable index"),
            record_offset,
            record,
        );
        self.append_calls += 1;
        self.last_input_way_id = Some(way_id);
        self.next_search_ordinal = ordinal + 1;
        Ok(ordinal)
    }

    /// Flush builders, validate coordinate ranges, and remap both files
    /// read-only. Calling this more than once is harmless.
    pub fn freeze(&mut self) -> Result<(), RelationWayStoreError> {
        if self.is_frozen() {
            return Ok(());
        }
        let mutable_index = self
            .mutable_index
            .as_mut()
            .expect("building store retains its mutable index");
        validate_records(
            &self.index_path,
            mutable_index,
            self.layout,
            self.coordinate_count,
            self.present_ways,
            self.null_ways,
        )?;
        let coordinate_bytes = self.coordinate_count.checked_mul(8).ok_or(
            RelationWayStoreError::CoordinateCapacityExceeded {
                current: self.coordinate_count,
                additional: 0,
                max: MAX_TOTAL_COORDINATES,
            },
        )?;
        write_u32(mutable_index, HEADER_STATE, STATE_FROZEN);
        write_u64(
            mutable_index,
            HEADER_COORDINATE_COUNT,
            self.coordinate_count,
        );
        write_u64(mutable_index, HEADER_PRESENT_WAYS, self.present_ways);
        write_u64(mutable_index, HEADER_NULL_WAYS, self.null_ways);
        write_u64(mutable_index, HEADER_APPEND_CALLS, self.append_calls);
        write_u64(mutable_index, HEADER_COORDINATE_BYTES, coordinate_bytes);

        let writer = self
            .coordinate_writer
            .as_mut()
            .expect("building store retains its coordinate writer");
        writer
            .flush()
            .map_err(|error| storage_error("flush coordinates", &self.coordinate_path, error))?;
        writer
            .get_ref()
            .sync_all()
            .map_err(|error| storage_error("sync coordinates", &self.coordinate_path, error))?;
        mutable_index
            .flush()
            .map_err(|error| storage_error("flush index", &self.index_path, error))?;
        self.index_file
            .as_ref()
            .expect("building store retains its index file")
            .sync_all()
            .map_err(|error| storage_error("sync index", &self.index_path, error))?;

        self.coordinate_writer.take();
        self.mutable_index.take();
        let index_file = self
            .index_file
            .take()
            .expect("building store retains its index file");
        let frozen_index = unsafe {
            // SAFETY: builders are closed, the file is no longer mutated, and
            // this is a read-only exact-file mapping.
            MmapOptions::new().map(&index_file)
        }
        .map_err(|error| storage_error("map frozen index", &self.index_path, error))?;
        let frozen_coordinates = if coordinate_bytes == 0 {
            None
        } else {
            let file = File::open(&self.coordinate_path).map_err(|error| {
                storage_error("open frozen coordinates", &self.coordinate_path, error)
            })?;
            Some(
                unsafe {
                    // SAFETY: the coordinate writer is closed and the mapping
                    // is read-only for the rest of this store's lifetime.
                    MmapOptions::new().map(&file)
                }
                .map_err(|error| {
                    storage_error("map frozen coordinates", &self.coordinate_path, error)
                })?,
            )
        };
        write_completion_marker(&self.root.join(COMPLETE_FILE))?;
        self.logical_file_bytes = self
            .layout
            .index_bytes
            .saturating_add(coordinate_bytes)
            .saturating_add(COMPLETE_BYTES);
        self.peak_logical_file_bytes = self.peak_logical_file_bytes.max(self.logical_file_bytes);
        #[cfg(unix)]
        {
            let _ = frozen_index.advise(memmap2::Advice::Random);
            if let Some(coordinates) = &frozen_coordinates {
                let _ = coordinates.advise(memmap2::Advice::Random);
            }
        }
        self.frozen_index = Some(frozen_index);
        self.frozen_coordinates = frozen_coordinates;
        Ok(())
    }

    /// Random lookup by way ID. `Ok(None)` means the ID was never required;
    /// `Ok(Some(Missing))` means it was required but unavailable.
    pub fn lookup_way(
        &self,
        way_id: i64,
    ) -> Result<Option<RelationWayLookup<'_>>, RelationWayStoreError> {
        self.frozen_view()?.lookup_way(way_id)
    }

    /// Lookup by prescan ordinal, avoiding an ID binary search when the caller
    /// already carries the monotonic dependency cursor.
    pub fn lookup_ordinal(
        &self,
        ordinal: usize,
    ) -> Result<RelationWayLookup<'_>, RelationWayStoreError> {
        self.frozen_view()?.lookup_ordinal(ordinal)
    }

    /// Borrow the completed read-only index for concurrent topology lookup.
    pub fn frozen_view(&self) -> Result<FrozenRelationWayStore<'_>, RelationWayStoreError> {
        self.require_frozen()?;
        Ok(FrozenRelationWayStore {
            index: self
                .frozen_index
                .as_deref()
                .expect("frozen store has a frozen index"),
            coordinates: self.frozen_coordinates.as_deref(),
            index_path: &self.index_path,
            coordinate_path: &self.coordinate_path,
            layout: self.layout,
        })
    }

    pub fn way_id_at(&self, ordinal: usize) -> Option<i64> {
        if ordinal >= self.layout.required_ways as usize {
            return None;
        }
        let bytes: &[u8] = if let Some(index) = &self.frozen_index {
            index
        } else if let Some(index) = &self.mutable_index {
            index
        } else {
            return None;
        };
        Some(read_i64(
            bytes,
            self.layout.ids_offset as usize + ordinal * 8,
        ))
    }

    pub fn stats(&self) -> RelationWayStoreStats {
        RelationWayStoreStats {
            required_ways: self.layout.required_ways,
            append_calls: self.append_calls,
            missing_ways: self
                .layout
                .required_ways
                .saturating_sub(self.null_ways)
                .saturating_sub(self.present_ways),
            null_ways: self.null_ways,
            present_ways: self.present_ways,
            coordinates: self.coordinate_count,
            index_file_bytes: self.layout.index_bytes,
            coordinate_file_bytes: self.coordinate_count.saturating_mul(8),
            logical_file_bytes: self.logical_file_bytes,
            peak_logical_file_bytes: self.peak_logical_file_bytes,
            frozen: self.is_frozen(),
        }
    }

    fn require_frozen(&self) -> Result<(), RelationWayStoreError> {
        if self.is_frozen() {
            Ok(())
        } else {
            Err(RelationWayStoreError::StoreNotFrozen)
        }
    }

    fn find_required_from(&self, mut low: usize, way_id: i64) -> Option<usize> {
        let bytes: &[u8] = if let Some(index) = &self.frozen_index {
            index
        } else {
            self.mutable_index.as_ref()?
        };
        let mut high = self.layout.required_ways as usize;
        while low < high {
            let middle = low + (high - low) / 2;
            let candidate = read_i64(bytes, self.layout.ids_offset as usize + middle * 8);
            match candidate.cmp(&way_id) {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => return Some(middle),
            }
        }
        None
    }
}

impl Drop for RelationWayStore {
    fn drop(&mut self) {
        self.coordinate_writer.take();
        self.mutable_index.take();
        self.frozen_index.take();
        self.frozen_coordinates.take();
        self.index_file.take();
        if self.persistence == ScratchPersistence::DeleteOnDrop {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct HeaderValues {
    coordinate_count: u64,
    present_ways: u64,
    null_ways: u64,
    append_calls: u64,
    coordinate_bytes: u64,
}

fn validate_required_ids(required_way_ids: &[i64]) -> Result<(), RelationWayStoreError> {
    for (index, pair) in required_way_ids.windows(2).enumerate() {
        if pair[1] <= pair[0] {
            return Err(RelationWayStoreError::RequiredWayIdsNotStrictlyIncreasing {
                ordinal: index + 1,
                previous: pair[0],
                way_id: pair[1],
            });
        }
    }
    Ok(())
}

fn initialize_header(bytes: &mut [u8], layout: StoreLayout) {
    bytes[..8].copy_from_slice(INDEX_MAGIC);
    write_u32(bytes, HEADER_VERSION, FORMAT_VERSION);
    write_u32(bytes, HEADER_STATE, STATE_BUILDING);
    write_u64(bytes, HEADER_REQUIRED_WAYS, layout.required_ways);
    write_u64(bytes, HEADER_IDS_OFFSET, layout.ids_offset);
    write_u64(bytes, HEADER_RECORDS_OFFSET, layout.records_offset);
    write_u64(bytes, HEADER_INDEX_BYTES, layout.index_bytes);
    write_u64(bytes, HEADER_COORDINATE_COUNT, 0);
    write_u64(bytes, HEADER_PRESENT_WAYS, 0);
    write_u64(bytes, HEADER_NULL_WAYS, 0);
    write_u64(bytes, HEADER_APPEND_CALLS, 0);
    write_u64(bytes, HEADER_COORDINATE_BYTES, 0);
}

fn validate_index_header(
    path: &Path,
    bytes: &[u8],
    actual_index_bytes: u64,
) -> Result<(StoreLayout, HeaderValues), RelationWayStoreError> {
    if bytes.get(..8) != Some(INDEX_MAGIC.as_slice()) {
        return Err(corrupt(path, "wrong file magic"));
    }
    if read_u32(bytes, HEADER_VERSION) != FORMAT_VERSION {
        return Err(corrupt(path, "unsupported format version"));
    }
    if read_u32(bytes, HEADER_STATE) != STATE_FROZEN {
        return Err(corrupt(path, "index header is not frozen"));
    }
    let required_ways_u64 = read_u64(bytes, HEADER_REQUIRED_WAYS);
    let required_ways = usize::try_from(required_ways_u64)
        .map_err(|_| corrupt(path, "required-way count does not fit this platform"))?;
    let layout = StoreLayout::new(required_ways)?;
    if layout.required_ways != required_ways_u64
        || read_u64(bytes, HEADER_IDS_OFFSET) != layout.ids_offset
        || read_u64(bytes, HEADER_RECORDS_OFFSET) != layout.records_offset
        || read_u64(bytes, HEADER_INDEX_BYTES) != layout.index_bytes
        || actual_index_bytes != layout.index_bytes
        || bytes.len() != layout.index_bytes as usize
    {
        return Err(corrupt(
            path,
            "header layout or file length is inconsistent",
        ));
    }
    let coordinate_count = read_u64(bytes, HEADER_COORDINATE_COUNT);
    let coordinate_bytes = read_u64(bytes, HEADER_COORDINATE_BYTES);
    if coordinate_count > MAX_TOTAL_COORDINATES
        || coordinate_count.checked_mul(8) != Some(coordinate_bytes)
    {
        return Err(corrupt(
            path,
            "coordinate count and byte length are inconsistent",
        ));
    }
    Ok((
        layout,
        HeaderValues {
            coordinate_count,
            present_ways: read_u64(bytes, HEADER_PRESENT_WAYS),
            null_ways: read_u64(bytes, HEADER_NULL_WAYS),
            append_calls: read_u64(bytes, HEADER_APPEND_CALLS),
            coordinate_bytes,
        },
    ))
}

fn validate_ids(
    path: &Path,
    bytes: &[u8],
    layout: StoreLayout,
) -> Result<(), RelationWayStoreError> {
    let required_ways = layout.required_ways as usize;
    if required_ways < 2 {
        return Ok(());
    }
    let mut previous = read_i64(bytes, layout.ids_offset as usize);
    for ordinal in 1..required_ways {
        let way_id = read_i64(bytes, layout.ids_offset as usize + ordinal * 8);
        if way_id <= previous {
            return Err(corrupt(
                path,
                format!(
                    "way IDs are not strictly increasing at ordinal {ordinal}: {way_id} after {previous}"
                ),
            ));
        }
        previous = way_id;
    }
    Ok(())
}

fn validate_records(
    path: &Path,
    bytes: &[u8],
    layout: StoreLayout,
    expected_coordinates: u64,
    expected_present: u64,
    expected_null: u64,
) -> Result<(), RelationWayStoreError> {
    let mut next_coordinate = 0u64;
    let mut present = 0u64;
    let mut null = 0u64;
    for ordinal in 0..layout.required_ways as usize {
        let record = read_u64(bytes, layout.records_offset as usize + ordinal * 8);
        match record {
            0 => {}
            1 => null += 1,
            _ => {
                let (coordinate_ordinal, count) = unpack_record(record);
                if count < 2 {
                    return Err(corrupt(
                        path,
                        format!("ordinal {ordinal} has invalid record state {record:#x}"),
                    ));
                }
                if coordinate_ordinal != next_coordinate {
                    return Err(corrupt(
                        path,
                        format!(
                            "ordinal {ordinal} starts at coordinate {coordinate_ordinal}, expected {next_coordinate}"
                        ),
                    ));
                }
                next_coordinate = next_coordinate
                    .checked_add(u64::from(count))
                    .ok_or_else(|| corrupt(path, "coordinate count overflow"))?;
                present += 1;
            }
        }
    }
    if next_coordinate != expected_coordinates
        || present != expected_present
        || null != expected_null
    {
        return Err(corrupt(
            path,
            format!(
                "record totals are coordinates={next_coordinate}, present={present}, null={null}; expected coordinates={expected_coordinates}, present={expected_present}, null={expected_null}"
            ),
        ));
    }
    Ok(())
}

fn pack_record(coordinate_ordinal: u64, count: u32) -> u64 {
    debug_assert!(coordinate_ordinal < MAX_TOTAL_COORDINATES);
    debug_assert!((2..=RECORD_COUNT_MASK as u32).contains(&count));
    (coordinate_ordinal << RECORD_COUNT_BITS) | u64::from(count)
}

fn unpack_record(record: u64) -> (u64, u32) {
    (
        record >> RECORD_COUNT_BITS,
        (record & RECORD_COUNT_MASK) as u32,
    )
}

fn write_completion_marker(path: &Path) -> Result<(), RelationWayStoreError> {
    let mut marker = [0u8; COMPLETE_BYTES as usize];
    marker[..8].copy_from_slice(COMPLETE_MAGIC);
    marker[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| storage_error("create completion marker", path, error))?;
    file.write_all(&marker)
        .map_err(|error| storage_error("write completion marker", path, error))?;
    file.sync_all()
        .map_err(|error| storage_error("sync completion marker", path, error))
}

fn validate_completion_marker(path: &Path) -> Result<(), RelationWayStoreError> {
    let marker =
        fs::read(path).map_err(|error| storage_error("read completion marker", path, error))?;
    if marker.len() != COMPLETE_BYTES as usize
        || marker.get(..8) != Some(COMPLETE_MAGIC.as_slice())
        || read_u32(&marker, 8) != FORMAT_VERSION
    {
        return Err(corrupt(path, "invalid completion marker"));
    }
    Ok(())
}

fn create_unique_child(parent: &Path) -> Result<PathBuf, RelationWayStoreError> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    for _ in 0..1024 {
        let sequence = NEXT_RUN_ID.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!(
            "osm-relation-way-{}-{timestamp}-{sequence}",
            std::process::id()
        ));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(storage_error("create run directory", &path, error)),
        }
    }
    Err(RelationWayStoreError::Storage {
        operation: "create unique run directory",
        path: parent.to_path_buf(),
        message: "exhausted unique name attempts".to_string(),
    })
}

fn align_up(value: u64, alignment: u64) -> Option<u64> {
    value
        .checked_add(alignment - 1)
        .map(|value| value / alignment * alignment)
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("checked layout"),
    )
}

fn write_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("checked layout"),
    )
}

fn write_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn read_i64(bytes: &[u8], offset: usize) -> i64 {
    i64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("checked layout"),
    )
}

fn write_i64(bytes: &mut [u8], offset: usize, value: i64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn storage_error(
    operation: &'static str,
    path: &Path,
    error: std::io::Error,
) -> RelationWayStoreError {
    RelationWayStoreError::Storage {
        operation,
        path: path.to_path_buf(),
        message: error.to_string(),
    }
}

fn corrupt(path: &Path, message: impl Into<String>) -> RelationWayStoreError {
    RelationWayStoreError::CorruptIndex {
        path: path.to_path_buf(),
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static NEXT_TEST: AtomicU64 = AtomicU64::new(0);

    fn coordinate(value: i32) -> CoordinateE7 {
        CoordinateE7::from_e7(value, -value).unwrap()
    }

    fn test_parent(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "osm-relation-way-test-{label}-{}-{}",
            std::process::id(),
            NEXT_TEST.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn config(parent: &Path) -> RelationWayStoreConfig {
        RelationWayStoreConfig::new(parent, 1024 * 1024)
    }

    fn decode(lookup: RelationWayLookup<'_>) -> Option<Vec<CoordinateE7>> {
        match lookup {
            RelationWayLookup::Missing | RelationWayLookup::Null => None,
            RelationWayLookup::Coordinates(range) => {
                let mut coordinates = Vec::new();
                range.decode_into(&mut coordinates).unwrap();
                Some(coordinates)
            }
        }
    }

    #[test]
    fn sparse_appends_leave_gaps_missing_and_preserve_nulls_and_coordinates() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<FrozenRelationWayStore<'static>>();

        let parent = test_parent("states");
        let required = [-10, 10, 20, 30, 40, 50];
        let mut store = RelationWayStore::create(config(&parent), &required).unwrap();
        assert_eq!(store.append(-10, RelationWayInput::Missing).unwrap(), 0);
        let first = [coordinate(1), coordinate(2), coordinate(3)];
        assert_eq!(
            store
                .append(20, RelationWayInput::Coordinates(&first))
                .unwrap(),
            2
        );
        assert_eq!(store.append(40, RelationWayInput::Null).unwrap(), 4);
        let second = [coordinate(4), coordinate(5)];
        assert_eq!(
            store
                .append(50, RelationWayInput::Coordinates(&second))
                .unwrap(),
            5
        );
        assert!(matches!(
            store.lookup_way(20),
            Err(RelationWayStoreError::StoreNotFrozen)
        ));
        store.freeze().unwrap();

        assert!(matches!(
            store.lookup_way(-10).unwrap(),
            Some(RelationWayLookup::Missing)
        ));
        assert!(matches!(
            store.lookup_way(10).unwrap(),
            Some(RelationWayLookup::Missing)
        ));
        assert_eq!(
            decode(store.lookup_way(20).unwrap().unwrap()),
            Some(first.to_vec())
        );
        assert!(matches!(
            store.lookup_ordinal(3).unwrap(),
            RelationWayLookup::Missing
        ));
        assert!(matches!(
            store.lookup_way(40).unwrap(),
            Some(RelationWayLookup::Null)
        ));
        assert_eq!(
            decode(store.lookup_ordinal(5).unwrap()),
            Some(second.to_vec())
        );
        assert!(store.lookup_way(35).unwrap().is_none());
        assert_eq!(store.way_id_at(2), Some(20));
        assert_eq!(store.way_id_at(6), None);

        let stats = store.stats();
        assert_eq!(stats.required_ways, 6);
        assert_eq!(stats.append_calls, 4);
        assert_eq!(stats.missing_ways, 3);
        assert_eq!(stats.null_ways, 1);
        assert_eq!(stats.present_ways, 2);
        assert_eq!(stats.coordinates, 5);
        assert_eq!(stats.coordinate_file_bytes, 40);
        assert!(stats.frozen);
        drop(store);
        assert!(parent.exists());
        fs::remove_dir(&parent).unwrap();
    }

    #[test]
    fn validates_required_ids_input_order_and_line_contract() {
        let parent = test_parent("contracts");
        assert!(matches!(
            RelationWayStore::create(config(&parent), &[1, 1, 2]),
            Err(RelationWayStoreError::RequiredWayIdsNotStrictlyIncreasing { .. })
        ));

        let mut store = RelationWayStore::create(config(&parent), &[10, 20, 30]).unwrap();
        assert!(matches!(
            store.append(15, RelationWayInput::Null),
            Err(RelationWayStoreError::WayNotRequired { way_id: 15 })
        ));
        store.append(20, RelationWayInput::Null).unwrap();
        assert!(matches!(
            store.append(10, RelationWayInput::Null),
            Err(RelationWayStoreError::InputOutOfOrder { .. })
        ));
        assert!(matches!(
            store.append(30, RelationWayInput::Coordinates(&[coordinate(1)])),
            Err(RelationWayStoreError::WayLineTooShort { .. })
        ));
        store.freeze().unwrap();
        assert!(matches!(
            store.append(30, RelationWayInput::Null),
            Err(RelationWayStoreError::StoreFrozen)
        ));
        drop(store);
        fs::remove_dir(&parent).unwrap();
    }

    #[test]
    fn hard_scratch_limit_covers_fixed_index_coordinates_and_marker() {
        let parent = test_parent("budget");
        let layout = StoreLayout::new(2).unwrap();
        assert!(matches!(
            RelationWayStore::create(
                RelationWayStoreConfig::new(&parent, layout.index_bytes + COMPLETE_BYTES - 1),
                &[1, 2]
            ),
            Err(RelationWayStoreError::ScratchLimitExceeded { .. })
        ));

        let max_disk_bytes = layout.index_bytes + COMPLETE_BYTES + 16;
        let mut store = RelationWayStore::create(
            RelationWayStoreConfig::new(&parent, max_disk_bytes),
            &[1, 2],
        )
        .unwrap();
        store
            .append(
                1,
                RelationWayInput::Coordinates(&[coordinate(1), coordinate(2)]),
            )
            .unwrap();
        assert!(matches!(
            store.append(
                2,
                RelationWayInput::Coordinates(&[coordinate(3), coordinate(4)])
            ),
            Err(RelationWayStoreError::ScratchLimitExceeded { .. })
        ));
        store.freeze().unwrap();
        assert_eq!(store.stats().logical_file_bytes, max_disk_bytes);
        drop(store);
        fs::remove_dir(&parent).unwrap();
    }

    #[test]
    fn delete_policy_removes_only_the_unique_child() {
        let parent = test_parent("delete");
        let store = RelationWayStore::create(config(&parent), &[1]).unwrap();
        let child = store.directory().to_path_buf();
        assert!(child.starts_with(&parent));
        drop(store);
        assert!(!child.exists());
        assert!(parent.exists());
        fs::remove_dir(&parent).unwrap();
    }

    #[test]
    fn kept_store_reopens_with_the_same_states_and_stats() {
        let parent = test_parent("keep");
        let mut store = RelationWayStore::create(
            config(&parent).with_persistence(ScratchPersistence::Keep),
            &[10, 20, 30],
        )
        .unwrap();
        let points = [coordinate(7), coordinate(8)];
        store
            .append(10, RelationWayInput::Coordinates(&points))
            .unwrap();
        store.append(30, RelationWayInput::Null).unwrap();
        store.freeze().unwrap();
        let child = store.directory().to_path_buf();
        let stats = store.stats();
        drop(store);

        let reopened = RelationWayStore::open_frozen(&child).unwrap();
        assert_eq!(
            decode(reopened.lookup_ordinal(0).unwrap()),
            Some(points.to_vec())
        );
        assert!(matches!(
            reopened.lookup_ordinal(1).unwrap(),
            RelationWayLookup::Missing
        ));
        assert!(matches!(
            reopened.lookup_ordinal(2).unwrap(),
            RelationWayLookup::Null
        ));
        assert_eq!(reopened.stats(), stats);
        drop(reopened);
        fs::remove_dir_all(&child).unwrap();
        fs::remove_dir(&parent).unwrap();
    }
}
