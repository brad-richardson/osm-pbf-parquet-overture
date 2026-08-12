//! Bounded node-coordinate storage for regional geometry generation.
//!
//! A regional extract retains globally sparse OSM node IDs, so indexing a
//! coordinate directly by its ID can allocate close to planet-scale storage.
//! [`SparseNodeLocationStore`] instead uses an open-addressed hash table. Each
//! table slot is one `i64` ID and one packed `u64` [`CoordinateE7`], or 16
//! bytes excluding the two `Vec` allocation headers. A zero packed coordinate
//! marks an empty slot; every valid coordinate has its high bit set, so all
//! `i64` IDs (including zero and negative IDs) remain available as keys.
//!
//! The [`NodeLocationStore`] interface intentionally exposes batch lookup into
//! caller-owned storage. This keeps way resolution allocation-free and leaves
//! room for a future dense/memory-mapped implementation to coalesce reads.

use std::error::Error;
use std::fmt;
use std::mem::size_of;
use std::path::{Path, PathBuf};

use crate::geometry::CoordinateE7;

const LOAD_NUMERATOR: usize = 7;
const LOAD_DENOMINATOR: usize = 8;
const BYTES_PER_SLOT: usize = size_of::<i64>() + size_of::<u64>();

/// Behavior when a node ID is inserted more than once.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DuplicatePolicy {
    /// Treat any duplicate ID as malformed input, even when coordinates match.
    #[default]
    Reject,
    /// Retain the coordinate from the first occurrence.
    KeepFirst,
    /// Replace the existing coordinate with the most recently inserted value.
    Replace,
}

/// Result of a successful insertion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InsertOutcome {
    Inserted,
    KeptExisting,
    Replaced,
}

/// Aggregate result for an ordered batch lookup.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LookupSummary {
    pub requested: usize,
    pub found: usize,
    pub missing: usize,
}

/// Backend-neutral storage statistics.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct NodeLocationStats {
    /// Number of distinct node IDs currently stored.
    pub entries: usize,
    /// Number of entries the current allocation can accept without growing.
    pub entry_capacity: usize,
    /// Configured hard ceiling on distinct node IDs.
    pub max_entries: usize,
    /// Addressable slots in the current backend allocation.
    pub storage_slots: usize,
    /// Heap/file bytes currently reserved for slots, excluding small headers.
    pub allocated_bytes: usize,
    /// Maximum slot bytes permitted by this store's configured ceiling.
    pub max_allocated_bytes: usize,
    /// Occupied slots divided by addressable slots.
    pub load_factor: f64,
    /// Duplicate insert attempts observed, including rejected attempts.
    pub duplicate_inserts: u64,
    /// Duplicate inserts which replaced the existing coordinate.
    pub replacements: u64,
    /// Number of table growth operations after construction.
    pub growths: u32,
    /// Logical bytes in local backing files. Heap-only stores report zero.
    pub logical_file_bytes: u64,
    /// Peak logical backing-file bytes observed during this store's lifetime.
    pub peak_logical_file_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NodeLocationError {
    InvalidCapacity {
        expected_entries: usize,
        max_entries: usize,
    },
    CapacityTooLarge {
        max_entries: usize,
    },
    CapacityExceeded {
        max_entries: usize,
        node_id: i64,
    },
    AllocationFailed {
        slots: usize,
    },
    DuplicateNode {
        node_id: i64,
        existing: CoordinateE7,
        incoming: CoordinateE7,
    },
    OutputLengthMismatch {
        ids: usize,
        output: usize,
    },
    NegativeNodeId {
        node_id: i64,
    },
    OutOfOrderNode {
        previous: i64,
        node_id: i64,
    },
    StoreFrozen,
    InvalidShardBits {
        shard_bits: u8,
    },
    ScratchLimitExceeded {
        limit_bytes: u64,
        required_bytes: u64,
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

impl fmt::Display for NodeLocationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCapacity {
                expected_entries,
                max_entries,
            } => write!(
                formatter,
                "expected entry count {expected_entries} exceeds maximum {max_entries}"
            ),
            Self::CapacityTooLarge { max_entries } => {
                write!(formatter, "node-store capacity {max_entries} is too large")
            }
            Self::CapacityExceeded {
                max_entries,
                node_id,
            } => write!(
                formatter,
                "node-store limit of {max_entries} distinct IDs exceeded by node {node_id}"
            ),
            Self::AllocationFailed { slots } => {
                write!(
                    formatter,
                    "failed to allocate node store with {slots} slots"
                )
            }
            Self::DuplicateNode {
                node_id,
                existing,
                incoming,
            } => write!(
                formatter,
                "duplicate node {node_id}: existing coordinate {existing:?}, incoming {incoming:?}"
            ),
            Self::OutputLengthMismatch { ids, output } => write!(
                formatter,
                "batch lookup has {ids} IDs but {output} output slots"
            ),
            Self::NegativeNodeId { node_id } => {
                write!(
                    formatter,
                    "mmap-rank node store does not support negative ID {node_id}"
                )
            }
            Self::OutOfOrderNode { previous, node_id } => write!(
                formatter,
                "mmap-rank node IDs must be sorted: {node_id} followed {previous}"
            ),
            Self::StoreFrozen => write!(formatter, "node store is already frozen"),
            Self::InvalidShardBits { shard_bits } => write!(
                formatter,
                "mmap-rank shard bits must be between 9 and 31, got {shard_bits}"
            ),
            Self::ScratchLimitExceeded {
                limit_bytes,
                required_bytes,
            } => write!(
                formatter,
                "mmap-rank scratch limit of {limit_bytes} bytes is smaller than required {required_bytes} bytes"
            ),
            Self::Storage {
                operation,
                path,
                message,
            } => write!(
                formatter,
                "mmap-rank {operation} failed for {}: {message}",
                path.display()
            ),
            Self::CorruptIndex { path, message } => write!(
                formatter,
                "invalid mmap-rank index {}: {message}",
                path.display()
            ),
        }
    }
}

impl Error for NodeLocationError {}

/// Common API for regional sparse and future planet-scale dense stores.
pub trait NodeLocationStore: Send + Sync {
    fn insert(
        &mut self,
        node_id: i64,
        coordinate: CoordinateE7,
    ) -> Result<InsertOutcome, NodeLocationError>;

    fn get(&self, node_id: i64) -> Option<CoordinateE7>;

    /// Queue asynchronous readahead for `node_ids` if the backend can.
    ///
    /// Purely advisory: it must not change what [`Self::get`] returns. The
    /// in-RAM backend has nothing to prefetch and ignores it.
    fn prefetch(&self, node_ids: &[i64]) {
        let _ = node_ids;
    }

    fn stats(&self) -> NodeLocationStats;

    /// Finish a sequential build and make lookups available. Heap stores are
    /// already readable and use this default no-op implementation.
    fn freeze(&mut self) -> Result<(), NodeLocationError> {
        Ok(())
    }

    /// Exact local backing directory, when the backend uses one.
    fn backing_path(&self) -> Option<&Path> {
        None
    }

    /// Transfer delete-on-drop cleanup to the caller so backing files can
    /// outlive the store through final telemetry. Persistent and heap stores
    /// return `None`.
    fn defer_cleanup(&mut self) -> Option<PathBuf> {
        None
    }

    fn len(&self) -> usize {
        self.stats().entries
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Resolve IDs in input order into caller-owned output storage.
    ///
    /// Implementations may override this to sort/coalesce physical reads. The
    /// output order must always match `node_ids`, and missing IDs remain
    /// `None`, matching the geometry kernel's unresolved-reference input.
    fn get_many_into(
        &self,
        node_ids: &[i64],
        output: &mut [Option<CoordinateE7>],
    ) -> Result<LookupSummary, NodeLocationError> {
        if node_ids.len() != output.len() {
            return Err(NodeLocationError::OutputLengthMismatch {
                ids: node_ids.len(),
                output: output.len(),
            });
        }

        let mut found = 0;
        for (&node_id, slot) in node_ids.iter().zip(output.iter_mut()) {
            *slot = self.get(node_id);
            found += usize::from(slot.is_some());
        }
        Ok(LookupSummary {
            requested: node_ids.len(),
            found,
            missing: node_ids.len() - found,
        })
    }
}

/// A bounded, dependency-free node store for regional extracts.
///
/// The table grows geometrically and never exceeds `max_entries` distinct
/// nodes. It uses a maximum 87.5% load factor. Pass a close census-derived
/// `expected_entries` value to allocate once and avoid rehashing.
pub struct SparseNodeLocationStore {
    keys: Vec<i64>,
    packed_coordinates: Vec<u64>,
    entries: usize,
    max_entries: usize,
    max_slots: usize,
    duplicate_policy: DuplicatePolicy,
    duplicate_inserts: u64,
    replacements: u64,
    growths: u32,
}

impl SparseNodeLocationStore {
    /// Construct an initially empty store with a hard distinct-node ceiling.
    pub fn new(
        max_entries: usize,
        duplicate_policy: DuplicatePolicy,
    ) -> Result<Self, NodeLocationError> {
        Self::with_capacity(0, max_entries, duplicate_policy)
    }

    /// Construct a bounded store and preallocate for `expected_entries`.
    pub fn with_capacity(
        expected_entries: usize,
        max_entries: usize,
        duplicate_policy: DuplicatePolicy,
    ) -> Result<Self, NodeLocationError> {
        if expected_entries > max_entries {
            return Err(NodeLocationError::InvalidCapacity {
                expected_entries,
                max_entries,
            });
        }
        let max_slots = slots_for_entries(max_entries)?;
        let initial_slots = slots_for_entries(expected_entries)?;
        let (keys, packed_coordinates) = allocate_table(initial_slots)?;
        Ok(Self {
            keys,
            packed_coordinates,
            entries: 0,
            max_entries,
            max_slots,
            duplicate_policy,
            duplicate_inserts: 0,
            replacements: 0,
            growths: 0,
        })
    }

    /// Construct a store whose steady-state slot arrays fit in a byte ceiling.
    ///
    /// The ceiling covers the two current table arrays, not the small
    /// `Vec`/store headers. Growth temporarily holds the old arrays alongside
    /// their 2x replacement, peaking at 1.5x the new steady-state table. A
    /// caller advertising a hard index-heap budget must reserve that headroom.
    /// The usable entry count is derived from the largest power-of-two table
    /// fitting in the supplied ceiling and the 7/8 load limit.
    pub fn with_memory_budget(
        expected_entries: usize,
        max_heap_bytes: usize,
        duplicate_policy: DuplicatePolicy,
    ) -> Result<Self, NodeLocationError> {
        let available_slots = max_heap_bytes / BYTES_PER_SLOT;
        let max_slots = floor_power_of_two(available_slots);
        let max_entries = entries_for_slots(max_slots);
        Self::with_capacity(expected_entries, max_entries, duplicate_policy)
    }

    pub fn duplicate_policy(&self) -> DuplicatePolicy {
        self.duplicate_policy
    }

    pub fn max_entries(&self) -> usize {
        self.max_entries
    }

    pub fn allocated_bytes(&self) -> usize {
        // Both arrays are allocated to identical slot counts. Using capacity
        // rather than length keeps this honest if an allocator rounds upward.
        self.keys.capacity() * size_of::<i64>()
            + self.packed_coordinates.capacity() * size_of::<u64>()
    }

    /// Steady-state table bytes required to hold `entries` at the configured
    /// load factor, without allocating the table.
    pub fn table_bytes_for_entries(entries: usize) -> Result<usize, NodeLocationError> {
        slots_for_entries(entries)?
            .checked_mul(BYTES_PER_SLOT)
            .ok_or(NodeLocationError::CapacityTooLarge {
                max_entries: entries,
            })
    }

    fn locate(&self, node_id: i64) -> Slot {
        if self.packed_coordinates.is_empty() {
            return Slot::Unavailable;
        }
        let mask = self.packed_coordinates.len() - 1;
        let mut index = hash_node_id(node_id) as usize & mask;
        loop {
            let packed = self.packed_coordinates[index];
            if packed == 0 {
                return Slot::Vacant(index);
            }
            if self.keys[index] == node_id {
                return Slot::Occupied(index);
            }
            index = (index + 1) & mask;
        }
    }

    fn grow(&mut self) -> Result<(), NodeLocationError> {
        let current_slots = self.packed_coordinates.len();
        let next_slots = if current_slots == 0 {
            2.min(self.max_slots)
        } else {
            current_slots
                .checked_mul(2)
                .unwrap_or(self.max_slots)
                .min(self.max_slots)
        };
        if next_slots <= current_slots {
            return Err(NodeLocationError::CapacityTooLarge {
                max_entries: self.max_entries,
            });
        }

        let (mut keys, mut packed_coordinates) = allocate_table(next_slots)?;
        for (&node_id, &packed) in self.keys.iter().zip(&self.packed_coordinates) {
            if packed != 0 {
                insert_packed(&mut keys, &mut packed_coordinates, node_id, packed);
            }
        }
        self.keys = keys;
        self.packed_coordinates = packed_coordinates;
        self.growths += 1;
        Ok(())
    }

    fn ensure_room_for_new_entry(&mut self, node_id: i64) -> Result<(), NodeLocationError> {
        if self.entries >= self.max_entries {
            return Err(NodeLocationError::CapacityExceeded {
                max_entries: self.max_entries,
                node_id,
            });
        }
        let slots = self.packed_coordinates.len();
        if slots == 0 || self.entries + 1 > entries_for_slots(slots) {
            self.grow()?;
        }
        Ok(())
    }
}

impl NodeLocationStore for SparseNodeLocationStore {
    fn insert(
        &mut self,
        node_id: i64,
        coordinate: CoordinateE7,
    ) -> Result<InsertOutcome, NodeLocationError> {
        if let Slot::Occupied(index) = self.locate(node_id) {
            self.duplicate_inserts += 1;
            let existing = CoordinateE7::unpack(self.packed_coordinates[index])
                .expect("occupied node-store slot must contain a valid coordinate");
            return match self.duplicate_policy {
                DuplicatePolicy::Reject => Err(NodeLocationError::DuplicateNode {
                    node_id,
                    existing,
                    incoming: coordinate,
                }),
                DuplicatePolicy::KeepFirst => Ok(InsertOutcome::KeptExisting),
                DuplicatePolicy::Replace => {
                    self.packed_coordinates[index] = coordinate.pack();
                    self.replacements += 1;
                    Ok(InsertOutcome::Replaced)
                }
            };
        }

        self.ensure_room_for_new_entry(node_id)?;
        let Slot::Vacant(index) = self.locate(node_id) else {
            unreachable!("a grown table must contain a vacant slot for a new node")
        };
        self.keys[index] = node_id;
        self.packed_coordinates[index] = coordinate.pack();
        self.entries += 1;
        Ok(InsertOutcome::Inserted)
    }

    fn get(&self, node_id: i64) -> Option<CoordinateE7> {
        let Slot::Occupied(index) = self.locate(node_id) else {
            return None;
        };
        CoordinateE7::unpack(self.packed_coordinates[index])
    }

    fn stats(&self) -> NodeLocationStats {
        let storage_slots = self.packed_coordinates.len();
        NodeLocationStats {
            entries: self.entries,
            entry_capacity: entries_for_slots(storage_slots).min(self.max_entries),
            max_entries: self.max_entries,
            storage_slots,
            allocated_bytes: self.allocated_bytes(),
            max_allocated_bytes: self.max_slots.saturating_mul(BYTES_PER_SLOT),
            load_factor: if storage_slots == 0 {
                0.0
            } else {
                self.entries as f64 / storage_slots as f64
            },
            duplicate_inserts: self.duplicate_inserts,
            replacements: self.replacements,
            growths: self.growths,
            logical_file_bytes: 0,
            peak_logical_file_bytes: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Slot {
    Unavailable,
    Vacant(usize),
    Occupied(usize),
}

fn allocate_table(slots: usize) -> Result<(Vec<i64>, Vec<u64>), NodeLocationError> {
    let mut keys = Vec::new();
    keys.try_reserve_exact(slots)
        .map_err(|_| NodeLocationError::AllocationFailed { slots })?;
    keys.resize(slots, 0);

    let mut packed_coordinates = Vec::new();
    packed_coordinates
        .try_reserve_exact(slots)
        .map_err(|_| NodeLocationError::AllocationFailed { slots })?;
    packed_coordinates.resize(slots, 0);
    Ok((keys, packed_coordinates))
}

fn slots_for_entries(entries: usize) -> Result<usize, NodeLocationError> {
    if entries == 0 {
        return Ok(0);
    }
    let minimum_slots = entries
        .checked_mul(LOAD_DENOMINATOR)
        .and_then(|value| value.checked_add(LOAD_NUMERATOR - 1))
        .map(|value| value / LOAD_NUMERATOR)
        .ok_or(NodeLocationError::CapacityTooLarge {
            max_entries: entries,
        })?;
    let slots =
        minimum_slots
            .checked_next_power_of_two()
            .ok_or(NodeLocationError::CapacityTooLarge {
                max_entries: entries,
            })?;
    if slots > isize::MAX as usize / size_of::<u64>() {
        return Err(NodeLocationError::CapacityTooLarge {
            max_entries: entries,
        });
    }
    Ok(slots)
}

fn entries_for_slots(slots: usize) -> usize {
    slots / LOAD_DENOMINATOR * LOAD_NUMERATOR
        + slots % LOAD_DENOMINATOR * LOAD_NUMERATOR / LOAD_DENOMINATOR
}

fn floor_power_of_two(value: usize) -> usize {
    if value == 0 {
        0
    } else {
        1usize << (usize::BITS - 1 - value.leading_zeros())
    }
}

fn insert_packed(keys: &mut [i64], coordinates: &mut [u64], node_id: i64, packed: u64) {
    let mask = coordinates.len() - 1;
    let mut index = hash_node_id(node_id) as usize & mask;
    while coordinates[index] != 0 {
        index = (index + 1) & mask;
    }
    keys[index] = node_id;
    coordinates[index] = packed;
}

/// SplitMix64 finalizer: fast, deterministic, and robust for sequential IDs.
fn hash_node_id(node_id: i64) -> u64 {
    let mut value = node_id as u64;
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn coordinate(value: i32) -> CoordinateE7 {
        CoordinateE7::from_e7(value, -value).unwrap()
    }

    #[test]
    fn supports_every_id_sign_without_a_key_sentinel() {
        let mut store =
            SparseNodeLocationStore::with_capacity(5, 5, DuplicatePolicy::Reject).unwrap();
        let ids = [i64::MIN, -17, 0, 23, i64::MAX];
        for (index, &node_id) in ids.iter().enumerate() {
            assert_eq!(
                store.insert(node_id, coordinate(index as i32 + 1)),
                Ok(InsertOutcome::Inserted)
            );
        }
        for (index, &node_id) in ids.iter().enumerate() {
            assert_eq!(store.get(node_id), Some(coordinate(index as i32 + 1)));
        }
        assert_eq!(store.get(42), None);
    }

    #[test]
    fn duplicate_policies_are_explicit() {
        let first = coordinate(1);
        let second = coordinate(2);

        let mut reject = SparseNodeLocationStore::new(1, DuplicatePolicy::Reject).unwrap();
        reject.insert(-1, first).unwrap();
        assert_eq!(
            reject.insert(-1, second),
            Err(NodeLocationError::DuplicateNode {
                node_id: -1,
                existing: first,
                incoming: second,
            })
        );
        assert_eq!(reject.get(-1), Some(first));
        assert_eq!(reject.stats().duplicate_inserts, 1);

        let mut keep = SparseNodeLocationStore::new(1, DuplicatePolicy::KeepFirst).unwrap();
        keep.insert(1, first).unwrap();
        assert_eq!(keep.insert(1, second), Ok(InsertOutcome::KeptExisting));
        assert_eq!(keep.get(1), Some(first));

        let mut replace = SparseNodeLocationStore::new(1, DuplicatePolicy::Replace).unwrap();
        replace.insert(1, first).unwrap();
        assert_eq!(replace.insert(1, second), Ok(InsertOutcome::Replaced));
        assert_eq!(replace.get(1), Some(second));
        assert_eq!(replace.stats().replacements, 1);
    }

    #[test]
    fn capacity_is_hard_but_duplicates_still_follow_policy() {
        let mut store = SparseNodeLocationStore::new(2, DuplicatePolicy::Replace).unwrap();
        store.insert(1, coordinate(1)).unwrap();
        store.insert(2, coordinate(2)).unwrap();
        assert_eq!(
            store.insert(3, coordinate(3)),
            Err(NodeLocationError::CapacityExceeded {
                max_entries: 2,
                node_id: 3,
            })
        );
        assert_eq!(store.insert(2, coordinate(4)), Ok(InsertOutcome::Replaced));
        assert_eq!(store.get(2), Some(coordinate(4)));
        assert_eq!(store.len(), 2);
    }

    #[test]
    fn batch_lookup_preserves_order_and_reports_missing_ids() {
        let mut store = SparseNodeLocationStore::new(3, DuplicatePolicy::Reject).unwrap();
        store.insert(10, coordinate(1)).unwrap();
        store.insert(-20, coordinate(2)).unwrap();
        let ids = [-20, 404, 10, -20];
        let mut output = [None; 4];
        assert_eq!(
            store.get_many_into(&ids, &mut output),
            Ok(LookupSummary {
                requested: 4,
                found: 3,
                missing: 1,
            })
        );
        assert_eq!(
            output,
            [
                Some(coordinate(2)),
                None,
                Some(coordinate(1)),
                Some(coordinate(2))
            ]
        );

        let mut short_output = [None; 1];
        assert_eq!(
            store.get_many_into(&ids, &mut short_output),
            Err(NodeLocationError::OutputLengthMismatch { ids: 4, output: 1 })
        );
    }

    #[test]
    fn growth_preserves_entries_and_respects_memory_model() {
        let max_entries = 10_000;
        let mut store = SparseNodeLocationStore::new(max_entries, DuplicatePolicy::Reject).unwrap();
        for index in 0..max_entries {
            let node_id = (index as i64).wrapping_mul(1_000_003) - 5_000_000_000;
            store.insert(node_id, coordinate(index as i32)).unwrap();
        }
        for index in 0..max_entries {
            let node_id = (index as i64).wrapping_mul(1_000_003) - 5_000_000_000;
            assert_eq!(store.get(node_id), Some(coordinate(index as i32)));
        }

        let stats = store.stats();
        assert_eq!(stats.entries, max_entries);
        assert!(stats.growths > 1);
        assert!(stats.load_factor <= 0.875);
        assert!(stats.allocated_bytes <= stats.max_allocated_bytes);
        assert_eq!(stats.allocated_bytes, stats.storage_slots * BYTES_PER_SLOT);
    }

    #[test]
    fn memory_budget_derives_a_power_of_two_table_ceiling() {
        // 16 slots * 16 bytes/slot, with 14 entries at the 7/8 load limit.
        assert_eq!(
            SparseNodeLocationStore::table_bytes_for_entries(14),
            Ok(16 * BYTES_PER_SLOT)
        );
        let mut store = SparseNodeLocationStore::with_memory_budget(
            0,
            16 * BYTES_PER_SLOT + (BYTES_PER_SLOT - 1),
            DuplicatePolicy::Reject,
        )
        .unwrap();
        assert_eq!(store.max_entries(), 14);
        for index in 0..14 {
            store.insert(index, coordinate(index as i32)).unwrap();
        }
        let stats = store.stats();
        assert_eq!(stats.storage_slots, 16);
        assert_eq!(stats.max_allocated_bytes, 16 * BYTES_PER_SLOT);
    }

    #[test]
    fn invalid_and_zero_capacities_are_reported_without_panicking() {
        assert!(matches!(
            SparseNodeLocationStore::with_capacity(2, 1, DuplicatePolicy::Reject),
            Err(NodeLocationError::InvalidCapacity { .. })
        ));

        let mut empty = SparseNodeLocationStore::new(0, DuplicatePolicy::Reject).unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.stats().allocated_bytes, 0);
        assert!(matches!(
            empty.insert(1, coordinate(1)),
            Err(NodeLocationError::CapacityExceeded { .. })
        ));
    }
}
