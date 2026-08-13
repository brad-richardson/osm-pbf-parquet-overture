//! Fixed ID-sharded, presence-plus-rank node-coordinate storage.
//!
//! The production layout uses 2^28 possible IDs per occupied shard. Each shard
//! has a one-bit presence map, a cumulative rank every 512 IDs, and one packed
//! [`CoordinateE7`] per present ID. Sorted inserts append coordinates in rank
//! order; after [`NodeLocationStore::freeze`], lookups use read-only mmaps.
//!
//! Only one shard's metadata is mutably mapped during construction. Frozen
//! pages are clean file-backed pages, so the OS/cgroup can evict them under
//! pressure. The supplied scratch parent is never deleted: the store creates a
//! unique child and applies [`ScratchPersistence`] only to that child.

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use memmap2::{Advice, Mmap, MmapMut, MmapOptions};

use crate::geometry::CoordinateE7;
use crate::node_location::{
    DuplicatePolicy, InsertOutcome, NodeLocationError, NodeLocationStats, NodeLocationStore,
};

pub const DEFAULT_SHARD_BITS: u8 = 28;
pub const IDS_PER_RANK_BLOCK: u64 = 512;

const MIN_SHARD_BITS: u8 = 9;
// u32 rank prefixes can represent every possible population through 2^31.
const MAX_SHARD_BITS: u8 = 31;
const HEADER_BYTES: u64 = 4096;
const PAGE_BYTES: u64 = 4096;
const FORMAT_VERSION: u32 = 1;
const FILE_MAGIC: &[u8; 8] = b"OSMRNK01";
const COMPLETE_MAGIC: &[u8; 8] = b"OSMRDONE";
const COMPLETE_BYTES: u64 = 16;
const SHARD_EXTENSION: &str = "rnloc";
const COMPLETE_FILE: &str = "COMPLETE";

const HEADER_VERSION: usize = 8;
const HEADER_SHARD_BITS: usize = 12;
const HEADER_SHARD_INDEX: usize = 16;
const HEADER_ENTRY_COUNT: usize = 24;
const HEADER_PRESENCE_OFFSET: usize = 32;
const HEADER_PRESENCE_BYTES: usize = 40;
const HEADER_RANK_OFFSET: usize = 48;
const HEADER_RANK_ENTRIES: usize = 56;
const HEADER_COORDINATE_OFFSET: usize = 64;
const HEADER_FILE_BYTES: usize = 72;

static NEXT_RUN_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ScratchPersistence {
    /// Delete the unique run child on drop. The supplied parent is retained.
    #[default]
    DeleteOnDrop,
    /// Retain the completed child directory for inspection or reopening.
    Keep,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MmapRankConfig {
    pub scratch_parent: PathBuf,
    pub max_disk_bytes: u64,
    pub shard_bits: u8,
    pub duplicate_policy: DuplicatePolicy,
    pub persistence: ScratchPersistence,
}

impl MmapRankConfig {
    pub fn new(scratch_parent: impl Into<PathBuf>, max_disk_bytes: u64) -> Self {
        Self {
            scratch_parent: scratch_parent.into(),
            max_disk_bytes,
            shard_bits: DEFAULT_SHARD_BITS,
            duplicate_policy: DuplicatePolicy::Reject,
            persistence: ScratchPersistence::DeleteOnDrop,
        }
    }

    pub fn with_shard_bits(mut self, shard_bits: u8) -> Self {
        self.shard_bits = shard_bits;
        self
    }

    pub fn with_duplicate_policy(mut self, duplicate_policy: DuplicatePolicy) -> Self {
        self.duplicate_policy = duplicate_policy;
        self
    }

    pub fn with_persistence(mut self, persistence: ScratchPersistence) -> Self {
        self.persistence = persistence;
        self
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ShardLayout {
    ids: u64,
    presence_offset: u64,
    presence_bytes: u64,
    rank_offset: u64,
    rank_entries: u64,
    coordinate_offset: u64,
}

impl ShardLayout {
    fn new(shard_bits: u8) -> Result<Self, NodeLocationError> {
        if !(MIN_SHARD_BITS..=MAX_SHARD_BITS).contains(&shard_bits) {
            return Err(NodeLocationError::InvalidShardBits { shard_bits });
        }
        let ids = 1u64 << shard_bits;
        let presence_offset = HEADER_BYTES;
        let presence_bytes = ids / 8;
        let rank_offset = presence_offset + presence_bytes;
        let rank_entries = ids / IDS_PER_RANK_BLOCK + 1;
        let rank_bytes = rank_entries
            .checked_mul(4)
            .ok_or(NodeLocationError::InvalidShardBits { shard_bits })?;
        let coordinate_offset = align_up(
            rank_offset
                .checked_add(rank_bytes)
                .ok_or(NodeLocationError::InvalidShardBits { shard_bits })?,
            PAGE_BYTES,
        )
        .ok_or(NodeLocationError::InvalidShardBits { shard_bits })?;
        usize::try_from(coordinate_offset)
            .map_err(|_| NodeLocationError::InvalidShardBits { shard_bits })?;
        Ok(Self {
            ids,
            presence_offset,
            presence_bytes,
            rank_offset,
            rank_entries,
            coordinate_offset,
        })
    }

    fn file_bytes(&self, entries: u64) -> Result<u64, NodeLocationError> {
        self.coordinate_offset
            .checked_add(
                entries
                    .checked_mul(8)
                    .ok_or(NodeLocationError::CapacityTooLarge {
                        max_entries: usize::MAX,
                    })?,
            )
            .ok_or(NodeLocationError::CapacityTooLarge {
                max_entries: usize::MAX,
            })
    }
}

struct MutableShard {
    index: u64,
    path: PathBuf,
    layout: ShardLayout,
    metadata: MmapMut,
    coordinates: BufWriter<File>,
    entries: u64,
    last_coordinate: Option<CoordinateE7>,
}

impl MutableShard {
    fn create(path: PathBuf, index: u64, layout: ShardLayout) -> Result<Self, NodeLocationError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|error| storage_error("create shard", &path, error))?;
        file.set_len(layout.coordinate_offset)
            .map_err(|error| storage_error("size shard metadata", &path, error))?;
        let mut metadata = unsafe {
            // SAFETY: this store owns the new file, keeps it at least as large
            // as this fixed metadata mapping, and does not truncate it until
            // after the map is dropped.
            MmapOptions::new()
                .len(layout.coordinate_offset as usize)
                .map_mut(&file)
        }
        .map_err(|error| storage_error("map shard metadata", &path, error))?;
        initialize_header(&mut metadata, layout, index, 0, layout.coordinate_offset);
        #[cfg(unix)]
        let _ = metadata.advise(memmap2::Advice::Sequential);

        let mut coordinates = BufWriter::with_capacity(1024 * 1024, file);
        coordinates
            .seek(SeekFrom::Start(layout.coordinate_offset))
            .map_err(|error| storage_error("seek coordinate stream", &path, error))?;
        Ok(Self {
            index,
            path,
            layout,
            metadata,
            coordinates,
            entries: 0,
            last_coordinate: None,
        })
    }

    fn insert(&mut self, local_id: u64, coordinate: CoordinateE7) -> Result<(), NodeLocationError> {
        let word_index = local_id / 64;
        let bit_index = local_id % 64;
        let offset = self.layout.presence_offset + word_index * 8;
        let mut word = read_u64(&self.metadata, offset as usize);
        debug_assert_eq!(word & (1u64 << bit_index), 0);
        word |= 1u64 << bit_index;
        write_u64(&mut self.metadata, offset as usize, word);
        self.coordinates
            .write_all(&coordinate.pack().to_le_bytes())
            .map_err(|error| storage_error("append coordinate", &self.path, error))?;
        self.entries += 1;
        self.last_coordinate = Some(coordinate);
        Ok(())
    }

    fn replace_last(&mut self, coordinate: CoordinateE7) -> Result<(), NodeLocationError> {
        self.coordinates
            .flush()
            .map_err(|error| storage_error("flush coordinate stream", &self.path, error))?;
        let offset = self.layout.coordinate_offset + (self.entries - 1) * 8;
        self.coordinates
            .seek(SeekFrom::Start(offset))
            .and_then(|_| self.coordinates.write_all(&coordinate.pack().to_le_bytes()))
            .and_then(|_| self.coordinates.seek(SeekFrom::End(0)).map(|_| ()))
            .map_err(|error| storage_error("replace coordinate", &self.path, error))?;
        self.last_coordinate = Some(coordinate);
        Ok(())
    }

    /// Seal this shard. `durable` forces the shard's bytes to the device before
    /// returning; it is only worth its cost when the index is being kept.
    fn finish(mut self, durable: bool) -> Result<CompletedShard, NodeLocationError> {
        self.coordinates
            .flush()
            .map_err(|error| storage_error("flush coordinates", &self.path, error))?;

        let blocks = self.layout.rank_entries - 1;
        let mut prefix = 0u64;
        for block in 0..blocks {
            let rank_offset = self.layout.rank_offset + block * 4;
            let rank = u32::try_from(prefix).map_err(|_| NodeLocationError::CorruptIndex {
                path: self.path.clone(),
                message: "rank exceeds u32 within a 2^32-ID shard".to_string(),
            })?;
            write_u32(&mut self.metadata, rank_offset as usize, rank);
            let first_word = block * (IDS_PER_RANK_BLOCK / 64);
            for word in first_word..first_word + IDS_PER_RANK_BLOCK / 64 {
                let offset = self.layout.presence_offset + word * 8;
                prefix += u64::from(read_u64(&self.metadata, offset as usize).count_ones());
            }
        }
        if prefix != self.entries {
            return Err(NodeLocationError::CorruptIndex {
                path: self.path.clone(),
                message: format!(
                    "presence bitmap contains {prefix} entries but {} coordinates were written",
                    self.entries
                ),
            });
        }
        let sentinel = u32::try_from(prefix).map_err(|_| NodeLocationError::CorruptIndex {
            path: self.path.clone(),
            message: "final rank exceeds u32".to_string(),
        })?;
        write_u32(
            &mut self.metadata,
            (self.layout.rank_offset + blocks * 4) as usize,
            sentinel,
        );

        let file_bytes = self.layout.file_bytes(self.entries)?;
        initialize_header(
            &mut self.metadata,
            self.layout,
            self.index,
            self.entries,
            file_bytes,
        );
        // Sealing a shard sits directly between the last node of this shard and
        // the first node of the next, so anything synchronous here stalls the
        // node stream. Neither durability call is needed to read the index back:
        // `FrozenShard::open` reopens through the page cache, which is coherent
        // with `write(2)` and with a dropped `MmapMut`, and the COMPLETE marker
        // is only written once every shard has finished. Forcing bytes to the
        // device therefore only buys survival of a machine crash, which matters
        // solely for an index the caller asked to keep -- a scratch index is
        // rebuilt from the PBF instead.
        if durable {
            self.metadata
                .flush()
                .map_err(|error| storage_error("flush shard metadata", &self.path, error))?;
        } else {
            self.metadata
                .flush_async()
                .map_err(|error| storage_error("flush shard metadata", &self.path, error))?;
        }
        self.coordinates
            .get_ref()
            .set_len(file_bytes)
            .map_err(|error| storage_error("finalize shard size", &self.path, error))?;
        if durable {
            self.coordinates
                .get_ref()
                .sync_all()
                .map_err(|error| storage_error("sync shard", &self.path, error))?;
        }
        drop(self.metadata);
        drop(self.coordinates);
        Ok(CompletedShard {
            index: self.index,
            path: self.path,
            entries: self.entries,
            file_bytes,
        })
    }
}

struct CompletedShard {
    index: u64,
    path: PathBuf,
    entries: u64,
    file_bytes: u64,
}

struct FrozenShard {
    index: u64,
    layout: ShardLayout,
    entries: u64,
    file_bytes: u64,
    mmap: Mmap,
}

impl FrozenShard {
    fn open(path: &Path, expected_bits: u8) -> Result<Self, NodeLocationError> {
        let file = File::open(path).map_err(|error| storage_error("open shard", path, error))?;
        let file_bytes = file
            .metadata()
            .map_err(|error| storage_error("stat shard", path, error))?
            .len();
        if file_bytes < HEADER_BYTES {
            return Err(corrupt(path, "file is shorter than its header"));
        }
        let mmap = unsafe {
            // SAFETY: the index contract requires retained shard files to be
            // immutable for the lifetime of the store. The mapping is read-only.
            MmapOptions::new().map(&file)
        }
        .map_err(|error| storage_error("map frozen shard", path, error))?;
        if mmap.get(..8) != Some(FILE_MAGIC.as_slice()) {
            return Err(corrupt(path, "wrong file magic"));
        }
        if read_u32(&mmap, HEADER_VERSION) != FORMAT_VERSION {
            return Err(corrupt(path, "unsupported format version"));
        }
        let shard_bits = mmap[HEADER_SHARD_BITS];
        if shard_bits != expected_bits {
            return Err(corrupt(path, "shard width differs from completion marker"));
        }
        let layout = ShardLayout::new(shard_bits)?;
        let index = read_u64(&mmap, HEADER_SHARD_INDEX);
        let entries = read_u64(&mmap, HEADER_ENTRY_COUNT);
        let expected_file_bytes = layout.file_bytes(entries)?;
        if read_u64(&mmap, HEADER_PRESENCE_OFFSET) != layout.presence_offset
            || read_u64(&mmap, HEADER_PRESENCE_BYTES) != layout.presence_bytes
            || read_u64(&mmap, HEADER_RANK_OFFSET) != layout.rank_offset
            || read_u64(&mmap, HEADER_RANK_ENTRIES) != layout.rank_entries
            || read_u64(&mmap, HEADER_COORDINATE_OFFSET) != layout.coordinate_offset
            || read_u64(&mmap, HEADER_FILE_BYTES) != expected_file_bytes
            || file_bytes != expected_file_bytes
        {
            return Err(corrupt(
                path,
                "header layout or file length is inconsistent",
            ));
        }
        let sentinel = read_u32(
            &mmap,
            (layout.rank_offset + (layout.rank_entries - 1) * 4) as usize,
        );
        if u64::from(sentinel) != entries {
            return Err(corrupt(path, "rank sentinel differs from entry count"));
        }
        #[cfg(unix)]
        let _ = mmap.advise(memmap2::Advice::Random);
        Ok(Self {
            index,
            layout,
            entries,
            file_bytes,
            mmap,
        })
    }

    /// Byte offset of this node's packed coordinate, without reading it.
    fn coordinate_byte_offset(&self, local_id: u64) -> Option<u64> {
        debug_assert!(local_id < self.layout.ids);
        let word_index = local_id / 64;
        let bit_index = local_id % 64;
        let word = read_u64(
            &self.mmap,
            (self.layout.presence_offset + word_index * 8) as usize,
        );
        let bit = 1u64 << bit_index;
        if word & bit == 0 {
            return None;
        }

        let block = local_id / IDS_PER_RANK_BLOCK;
        let mut rank = u64::from(read_u32(
            &self.mmap,
            (self.layout.rank_offset + block * 4) as usize,
        ));
        let first_word = block * (IDS_PER_RANK_BLOCK / 64);
        for prior_word in first_word..word_index {
            rank += u64::from(
                read_u64(
                    &self.mmap,
                    (self.layout.presence_offset + prior_word * 8) as usize,
                )
                .count_ones(),
            );
        }
        let lower_mask = bit - 1;
        rank += u64::from((word & lower_mask).count_ones());
        debug_assert!(rank < self.entries);
        Some(self.layout.coordinate_offset + rank * 8)
    }

    /// Queue asynchronous readahead for the coordinates of `local_ids`.
    ///
    /// The bitmap and rank samples are small enough to stay cached, so
    /// resolving an ID to its coordinate offset is nearly free; it is the
    /// coordinate read that faults. Issuing `MADV_WILLNEED` over the offsets a
    /// block will need lets the drive work on many of them at once instead of
    /// one blocking fault at a time, which is the whole difference between
    /// queue depth one and queue depth many.
    fn prefetch(&self, local_ids: &[u64], scratch: &mut Vec<u64>) {
        scratch.clear();
        scratch.extend(
            local_ids
                .iter()
                .filter_map(|&local_id| self.coordinate_byte_offset(local_id)),
        );
        if scratch.is_empty() {
            return;
        }
        scratch.sort_unstable();

        // Coalesce so a run of nearby coordinates becomes one advise call.
        // Merging across small gaps reads a little extra rather than issuing
        // thousands of page-sized requests.
        const MERGE_GAP_BYTES: u64 = 64 * 1024;
        let (mut start, mut end) = (scratch[0], scratch[0] + 8);
        for &offset in &scratch[1..] {
            if offset <= end.saturating_add(MERGE_GAP_BYTES) {
                end = offset + 8;
            } else {
                let _ = self.advise_will_need(start, end);
                (start, end) = (offset, offset + 8);
            }
        }
        let _ = self.advise_will_need(start, end);
    }

    fn advise_will_need(&self, start: u64, end: u64) -> std::io::Result<()> {
        let start = start as usize;
        let len = (end - start as u64) as usize;
        let len = len.min(self.mmap.len().saturating_sub(start));
        if len == 0 {
            return Ok(());
        }
        self.mmap.advise_range(Advice::WillNeed, start, len)
    }

    fn get(&self, local_id: u64) -> Option<CoordinateE7> {
        let offset = self.coordinate_byte_offset(local_id)?;
        CoordinateE7::unpack(read_u64(&self.mmap, offset as usize))
    }
}

/// Sequential builder and frozen mmap lookup store.
pub struct MmapRankNodeLocationStore {
    root: PathBuf,
    persistence: ScratchPersistence,
    max_disk_bytes: u64,
    shard_bits: u8,
    duplicate_policy: DuplicatePolicy,
    active: Option<MutableShard>,
    completed: Vec<CompletedShard>,
    frozen: Option<Vec<FrozenShard>>,
    last_node_id: Option<i64>,
    entries: u64,
    duplicate_inserts: u64,
    replacements: u64,
    logical_file_bytes: u64,
    peak_logical_file_bytes: u64,
}

impl MmapRankNodeLocationStore {
    pub fn create(config: MmapRankConfig) -> Result<Self, NodeLocationError> {
        ShardLayout::new(config.shard_bits)?;
        if config.max_disk_bytes == 0 {
            return Err(NodeLocationError::ScratchLimitExceeded {
                limit_bytes: 0,
                required_bytes: COMPLETE_BYTES,
            });
        }
        fs::create_dir_all(&config.scratch_parent).map_err(|error| {
            storage_error("create scratch parent", &config.scratch_parent, error)
        })?;
        let root = create_unique_child(&config.scratch_parent)?;
        Ok(Self {
            root,
            persistence: config.persistence,
            max_disk_bytes: config.max_disk_bytes,
            shard_bits: config.shard_bits,
            duplicate_policy: config.duplicate_policy,
            active: None,
            completed: Vec::new(),
            frozen: None,
            last_node_id: None,
            entries: 0,
            duplicate_inserts: 0,
            replacements: 0,
            logical_file_bytes: 0,
            peak_logical_file_bytes: 0,
        })
    }

    /// Open an immutable index retained with [`ScratchPersistence::Keep`].
    /// Reopened stores never delete the supplied directory.
    pub fn open_frozen(root: impl Into<PathBuf>) -> Result<Self, NodeLocationError> {
        let root = root.into();
        let marker_path = root.join(COMPLETE_FILE);
        let marker = fs::read(&marker_path)
            .map_err(|error| storage_error("read completion marker", &marker_path, error))?;
        if marker.len() != COMPLETE_BYTES as usize
            || marker.get(..8) != Some(COMPLETE_MAGIC.as_slice())
            || read_u32(&marker, 8) != FORMAT_VERSION
        {
            return Err(corrupt(&marker_path, "invalid completion marker"));
        }
        let shard_bits = marker[12];
        ShardLayout::new(shard_bits)?;

        let mut paths = Vec::new();
        for entry in fs::read_dir(&root)
            .map_err(|error| storage_error("list retained index", &root, error))?
        {
            let entry = entry.map_err(|error| storage_error("read index entry", &root, error))?;
            let path = entry.path();
            if path.extension().and_then(|value| value.to_str()) == Some(SHARD_EXTENSION) {
                paths.push(path);
            }
        }
        let mut shards = Vec::with_capacity(paths.len());
        for path in paths {
            shards.push(FrozenShard::open(&path, shard_bits)?);
        }
        shards.sort_unstable_by_key(|shard| shard.index);
        if shards.windows(2).any(|pair| pair[0].index == pair[1].index) {
            return Err(corrupt(&root, "duplicate shard index"));
        }
        let entries = shards.iter().map(|shard| shard.entries).sum();
        let shard_bytes: u64 = shards.iter().map(|shard| shard.file_bytes).sum();
        let logical_file_bytes = shard_bytes.saturating_add(COMPLETE_BYTES);
        Ok(Self {
            root,
            persistence: ScratchPersistence::Keep,
            max_disk_bytes: logical_file_bytes,
            shard_bits,
            duplicate_policy: DuplicatePolicy::Reject,
            active: None,
            completed: Vec::new(),
            frozen: Some(shards),
            last_node_id: None,
            entries,
            duplicate_inserts: 0,
            replacements: 0,
            logical_file_bytes,
            peak_logical_file_bytes: logical_file_bytes,
        })
    }

    pub fn directory(&self) -> &Path {
        &self.root
    }

    pub fn is_frozen(&self) -> bool {
        self.frozen.is_some()
    }

    fn ensure_scratch(&self, required_bytes: u64) -> Result<(), NodeLocationError> {
        if required_bytes > self.max_disk_bytes {
            Err(NodeLocationError::ScratchLimitExceeded {
                limit_bytes: self.max_disk_bytes,
                required_bytes,
            })
        } else {
            Ok(())
        }
    }

    fn finish_active(&mut self) -> Result<(), NodeLocationError> {
        if let Some(active) = self.active.take() {
            let durable = self.persistence == ScratchPersistence::Keep;
            self.completed.push(active.finish(durable)?);
        }
        Ok(())
    }

    fn start_shard(&mut self, index: u64) -> Result<(), NodeLocationError> {
        self.finish_active()?;
        let layout = ShardLayout::new(self.shard_bits)?;
        let required = self
            .logical_file_bytes
            .checked_add(layout.coordinate_offset)
            .ok_or(NodeLocationError::ScratchLimitExceeded {
                limit_bytes: self.max_disk_bytes,
                required_bytes: u64::MAX,
            })?;
        self.ensure_scratch(required)?;
        let path = self
            .root
            .join(format!("shard-{index:016x}.{SHARD_EXTENSION}"));
        self.active = Some(MutableShard::create(path, index, layout)?);
        self.logical_file_bytes = required;
        self.peak_logical_file_bytes = self.peak_logical_file_bytes.max(required);
        Ok(())
    }

    fn write_completion_marker(&mut self) -> Result<(), NodeLocationError> {
        let required = self.logical_file_bytes.checked_add(COMPLETE_BYTES).ok_or(
            NodeLocationError::ScratchLimitExceeded {
                limit_bytes: self.max_disk_bytes,
                required_bytes: u64::MAX,
            },
        )?;
        self.ensure_scratch(required)?;
        let mut marker = [0u8; COMPLETE_BYTES as usize];
        marker[..8].copy_from_slice(COMPLETE_MAGIC);
        marker[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        marker[12] = self.shard_bits;
        let path = self.root.join(COMPLETE_FILE);
        fs::write(&path, marker)
            .map_err(|error| storage_error("write completion marker", &path, error))?;
        self.logical_file_bytes = required;
        self.peak_logical_file_bytes = self.peak_logical_file_bytes.max(required);
        Ok(())
    }
}

impl NodeLocationStore for MmapRankNodeLocationStore {
    fn insert(
        &mut self,
        node_id: i64,
        coordinate: CoordinateE7,
    ) -> Result<InsertOutcome, NodeLocationError> {
        if self.frozen.is_some() {
            return Err(NodeLocationError::StoreFrozen);
        }
        if node_id < 0 {
            return Err(NodeLocationError::NegativeNodeId { node_id });
        }
        if let Some(previous) = self.last_node_id {
            if node_id < previous {
                return Err(NodeLocationError::OutOfOrderNode { previous, node_id });
            }
            if node_id == previous {
                self.duplicate_inserts += 1;
                let active = self
                    .active
                    .as_mut()
                    .expect("a successful insertion leaves an active shard");
                let existing = active
                    .last_coordinate
                    .expect("a nonempty active shard has a last coordinate");
                return match self.duplicate_policy {
                    DuplicatePolicy::Reject => Err(NodeLocationError::DuplicateNode {
                        node_id,
                        existing,
                        incoming: coordinate,
                    }),
                    DuplicatePolicy::KeepFirst => Ok(InsertOutcome::KeptExisting),
                    DuplicatePolicy::Replace => {
                        active.replace_last(coordinate)?;
                        self.replacements += 1;
                        Ok(InsertOutcome::Replaced)
                    }
                };
            }
        }

        let unsigned_id = node_id as u64;
        let shard_index = unsigned_id >> self.shard_bits;
        if self.active.as_ref().map(|shard| shard.index) != Some(shard_index) {
            self.start_shard(shard_index)?;
        }
        let required = self.logical_file_bytes.checked_add(8).ok_or(
            NodeLocationError::ScratchLimitExceeded {
                limit_bytes: self.max_disk_bytes,
                required_bytes: u64::MAX,
            },
        )?;
        self.ensure_scratch(required)?;
        let local_mask = (1u64 << self.shard_bits) - 1;
        self.active
            .as_mut()
            .expect("the target shard was opened")
            .insert(unsigned_id & local_mask, coordinate)?;
        self.logical_file_bytes = required;
        self.peak_logical_file_bytes = self.peak_logical_file_bytes.max(required);
        self.entries += 1;
        self.last_node_id = Some(node_id);
        Ok(InsertOutcome::Inserted)
    }

    fn prefetch(&self, node_ids: &[i64]) {
        let Some(shards) = self.frozen.as_ref() else {
            return;
        };
        let local_mask = (1u64 << self.shard_bits) - 1;
        let mut locals: Vec<u64> = Vec::new();
        let mut scratch: Vec<u64> = Vec::new();
        for shard in shards {
            locals.clear();
            locals.extend(node_ids.iter().filter_map(|&node_id| {
                let unsigned = u64::try_from(node_id).ok()?;
                (unsigned >> self.shard_bits == shard.index).then_some(unsigned & local_mask)
            }));
            if !locals.is_empty() {
                shard.prefetch(&locals, &mut scratch);
            }
        }
    }

    fn get(&self, node_id: i64) -> Option<CoordinateE7> {
        let shards = self.frozen.as_ref()?;
        let unsigned_id = u64::try_from(node_id).ok()?;
        let shard_index = unsigned_id >> self.shard_bits;
        let position = usize::try_from(shard_index)
            .ok()
            .filter(|&index| {
                shards
                    .get(index)
                    .is_some_and(|shard| shard.index == shard_index)
            })
            .or_else(|| {
                shards
                    .binary_search_by_key(&shard_index, |shard| shard.index)
                    .ok()
            })?;
        let local_mask = (1u64 << self.shard_bits) - 1;
        shards[position].get(unsigned_id & local_mask)
    }

    fn stats(&self) -> NodeLocationStats {
        let occupied_shards = self.completed.len()
            + usize::from(self.active.is_some())
            + self.frozen.as_ref().map_or(0, Vec::len);
        let storage_slots =
            usize::try_from((occupied_shards as u64).saturating_mul(1u64 << self.shard_bits))
                .unwrap_or(usize::MAX);
        let entries = usize::try_from(self.entries).unwrap_or(usize::MAX);
        let max_entries = usize::try_from(self.max_disk_bytes / 8).unwrap_or(usize::MAX);
        NodeLocationStats {
            entries,
            entry_capacity: max_entries,
            max_entries,
            storage_slots,
            allocated_bytes: usize::try_from(self.logical_file_bytes).unwrap_or(usize::MAX),
            max_allocated_bytes: usize::try_from(self.max_disk_bytes).unwrap_or(usize::MAX),
            load_factor: if storage_slots == 0 {
                0.0
            } else {
                entries as f64 / storage_slots as f64
            },
            duplicate_inserts: self.duplicate_inserts,
            replacements: self.replacements,
            growths: 0,
            logical_file_bytes: self.logical_file_bytes,
            peak_logical_file_bytes: self.peak_logical_file_bytes,
        }
    }

    fn freeze(&mut self) -> Result<(), NodeLocationError> {
        if self.frozen.is_some() {
            return Ok(());
        }
        self.finish_active()?;
        let mut shards = Vec::with_capacity(self.completed.len());
        for completed in &self.completed {
            let shard = FrozenShard::open(&completed.path, self.shard_bits)?;
            debug_assert_eq!(shard.index, completed.index);
            debug_assert_eq!(shard.entries, completed.entries);
            debug_assert_eq!(shard.file_bytes, completed.file_bytes);
            shards.push(shard);
        }
        shards.sort_unstable_by_key(|shard| shard.index);
        self.write_completion_marker()?;
        self.completed.clear();
        self.frozen = Some(shards);
        Ok(())
    }

    fn backing_path(&self) -> Option<&Path> {
        Some(&self.root)
    }

    fn defer_cleanup(&mut self) -> Option<PathBuf> {
        if self.persistence == ScratchPersistence::DeleteOnDrop {
            self.persistence = ScratchPersistence::Keep;
            Some(self.root.clone())
        } else {
            None
        }
    }
}

impl Drop for MmapRankNodeLocationStore {
    fn drop(&mut self) {
        self.active.take();
        self.frozen.take();
        self.completed.clear();
        if self.persistence == ScratchPersistence::DeleteOnDrop {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

fn initialize_header(
    bytes: &mut [u8],
    layout: ShardLayout,
    shard_index: u64,
    entries: u64,
    file_bytes: u64,
) {
    bytes[..8].copy_from_slice(FILE_MAGIC);
    write_u32(bytes, HEADER_VERSION, FORMAT_VERSION);
    bytes[HEADER_SHARD_BITS] = layout.ids.trailing_zeros() as u8;
    write_u64(bytes, HEADER_SHARD_INDEX, shard_index);
    write_u64(bytes, HEADER_ENTRY_COUNT, entries);
    write_u64(bytes, HEADER_PRESENCE_OFFSET, layout.presence_offset);
    write_u64(bytes, HEADER_PRESENCE_BYTES, layout.presence_bytes);
    write_u64(bytes, HEADER_RANK_OFFSET, layout.rank_offset);
    write_u64(bytes, HEADER_RANK_ENTRIES, layout.rank_entries);
    write_u64(bytes, HEADER_COORDINATE_OFFSET, layout.coordinate_offset);
    write_u64(bytes, HEADER_FILE_BYTES, file_bytes);
}

fn create_unique_child(parent: &Path) -> Result<PathBuf, NodeLocationError> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    for _ in 0..1024 {
        let sequence = NEXT_RUN_ID.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!(
            "osm-node-rank-{}-{timestamp}-{sequence}",
            std::process::id()
        ));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(storage_error("create run directory", &path, error)),
        }
    }
    Err(NodeLocationError::Storage {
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

fn storage_error(operation: &'static str, path: &Path, error: std::io::Error) -> NodeLocationError {
    NodeLocationError::Storage {
        operation,
        path: path.to_path_buf(),
        message: error.to_string(),
    }
}

fn corrupt(path: &Path, message: impl Into<String>) -> NodeLocationError {
    NodeLocationError::CorruptIndex {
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
            "osm-rank-test-{label}-{}-{}",
            std::process::id(),
            NEXT_TEST.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn config(parent: &Path) -> MmapRankConfig {
        MmapRankConfig::new(parent, 1024 * 1024).with_shard_bits(10)
    }

    #[test]
    fn ranks_sparse_ids_across_words_blocks_and_shards() {
        let parent = test_parent("rank");
        let mut store = MmapRankNodeLocationStore::create(config(&parent)).unwrap();
        let ids = [0, 1, 63, 64, 511, 512, 1023, 1024, 1029, 2047];
        for (position, node_id) in ids.into_iter().enumerate() {
            store
                .insert(node_id, coordinate(position as i32 + 1))
                .unwrap();
        }
        assert_eq!(store.get(64), None, "lookups require an explicit freeze");
        store.freeze().unwrap();
        for (position, node_id) in ids.into_iter().enumerate() {
            assert_eq!(store.get(node_id), Some(coordinate(position as i32 + 1)));
        }
        for missing in [2, 62, 65, 510, 513, 1022, 1025, 2046, -1] {
            assert_eq!(store.get(missing), None);
        }
        assert!(store.stats().logical_file_bytes > 0);
        assert_eq!(
            store.stats().peak_logical_file_bytes,
            store.stats().logical_file_bytes
        );
        drop(store);
        assert!(parent.exists());
        fs::remove_dir(&parent).unwrap();
    }

    #[test]
    fn enforces_order_and_duplicate_policy() {
        let parent = test_parent("order");
        let mut store = MmapRankNodeLocationStore::create(
            config(&parent).with_duplicate_policy(DuplicatePolicy::Replace),
        )
        .unwrap();
        store.insert(10, coordinate(1)).unwrap();
        assert_eq!(store.insert(10, coordinate(2)), Ok(InsertOutcome::Replaced));
        assert!(matches!(
            store.insert(9, coordinate(3)),
            Err(NodeLocationError::OutOfOrderNode { .. })
        ));
        assert!(matches!(
            store.insert(-1, coordinate(3)),
            Err(NodeLocationError::NegativeNodeId { .. })
        ));
        store.freeze().unwrap();
        assert_eq!(store.get(10), Some(coordinate(2)));
        assert_eq!(store.stats().duplicate_inserts, 1);
        assert_eq!(store.stats().replacements, 1);
        assert_eq!(
            store.insert(11, coordinate(4)),
            Err(NodeLocationError::StoreFrozen)
        );
        drop(store);
        fs::remove_dir(&parent).unwrap();
    }

    #[test]
    fn scratch_budget_is_a_hard_limit() {
        let parent = test_parent("budget");
        let layout = ShardLayout::new(10).unwrap();
        let mut store = MmapRankNodeLocationStore::create(
            MmapRankConfig::new(&parent, layout.coordinate_offset - 1).with_shard_bits(10),
        )
        .unwrap();
        assert!(matches!(
            store.insert(1, coordinate(1)),
            Err(NodeLocationError::ScratchLimitExceeded { .. })
        ));
        drop(store);
        fs::remove_dir(&parent).unwrap();
    }

    #[test]
    fn delete_policy_removes_only_unique_child() {
        let parent = test_parent("delete");
        let store = MmapRankNodeLocationStore::create(config(&parent)).unwrap();
        let child = store.directory().to_path_buf();
        assert!(child.starts_with(&parent));
        drop(store);
        assert!(!child.exists());
        assert!(parent.exists());
        fs::remove_dir(&parent).unwrap();
    }

    #[test]
    fn kept_index_can_be_reopened_read_only() {
        let parent = test_parent("keep");
        let mut store = MmapRankNodeLocationStore::create(
            config(&parent).with_persistence(ScratchPersistence::Keep),
        )
        .unwrap();
        store.insert(7, coordinate(1)).unwrap();
        store.insert(1030, coordinate(2)).unwrap();
        store.freeze().unwrap();
        let child = store.directory().to_path_buf();
        let stats = store.stats();
        drop(store);
        assert!(child.join(COMPLETE_FILE).exists());

        let reopened = MmapRankNodeLocationStore::open_frozen(&child).unwrap();
        assert_eq!(reopened.get(7), Some(coordinate(1)));
        assert_eq!(reopened.get(1030), Some(coordinate(2)));
        assert_eq!(
            reopened.stats().logical_file_bytes,
            stats.logical_file_bytes
        );
        drop(reopened);
        fs::remove_dir_all(&child).unwrap();
        fs::remove_dir(&parent).unwrap();
    }
}
