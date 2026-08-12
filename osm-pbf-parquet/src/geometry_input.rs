//! Reopenable object-store input and PBF blob-boundary discovery.
//!
//! A type-sorted PBF has no footer index. Base-profile relation selection
//! therefore starts near EOF, resynchronizes to a validated blob framing
//! boundary, and widens backward until it observes a pre-relation element.
//! This module only locates framing boundaries; element-order proof belongs to
//! the relation prescan.

use std::io::SeekFrom;
use std::sync::Arc;

use object_store::aws::AmazonS3Builder;
use object_store::buffered::BufReader;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use osmpbf::fileformat;
use protobuf::Message;
use tokio::io::AsyncSeekExt;
use url::Url;

use crate::error::{OsmPbfParquetError, OsmPbfParquetResult};

const MAX_BLOB_HEADER_BYTES: usize = 64 * 1024;
const MAX_BLOB_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
const RESYNC_READ_BYTES: u64 = 128 * 1024 * 1024;

/// Immutable input object that can produce independent buffered readers.
#[derive(Clone)]
pub(crate) struct GeometryInput {
    store: Arc<dyn ObjectStore>,
    metadata: ObjectMeta,
    capacity: usize,
}

impl GeometryInput {
    pub(crate) async fn open(input: &str, capacity: usize) -> OsmPbfParquetResult<Self> {
        let (store, path): (Arc<dyn ObjectStore>, Path) = if let Ok(url) = Url::parse(input) {
            if url.scheme() != "s3" {
                return Err(OsmPbfParquetError::InvalidArgument(format!(
                    "unsupported input URL scheme {:?}; only s3:// and local paths are supported",
                    url.scheme()
                )));
            }
            let store = AmazonS3Builder::from_env().with_url(url.clone()).build()?;
            (
                Arc::new(store),
                Path::parse(url.path().trim_start_matches('/'))?,
            )
        } else {
            let store = LocalFileSystem::new();
            let path = Path::from_filesystem_path(std::path::Path::new(input))?;
            (Arc::new(store), path)
        };
        let metadata = store.head(&path).await?;
        Ok(Self {
            store,
            metadata,
            capacity,
        })
    }

    pub(crate) fn object_size(&self) -> u64 {
        self.metadata.size
    }

    pub(crate) async fn reader(&self) -> OsmPbfParquetResult<BufReader> {
        self.reader_at(0).await
    }

    pub(crate) async fn reader_at(&self, offset: u64) -> OsmPbfParquetResult<BufReader> {
        if offset > self.metadata.size {
            return Err(OsmPbfParquetError::InvalidArgument(format!(
                "input offset {offset} exceeds object size {}",
                self.metadata.size
            )));
        }
        let mut reader =
            BufReader::with_capacity(Arc::clone(&self.store), &self.metadata, self.capacity);
        if offset != 0 {
            reader.seek(SeekFrom::Start(offset)).await?;
        }
        Ok(reader)
    }

    /// Find the first validated PBF frame at or after `search_start`.
    ///
    /// The first candidate must be followed by another syntactically valid
    /// frame. This makes accidental matches in a compressed payload vanishingly
    /// unlikely while avoiding an object-sized framing scan.
    pub(crate) async fn resynchronize_after(
        &self,
        search_start: u64,
    ) -> OsmPbfParquetResult<(u64, u64)> {
        if self.metadata.size == 0 {
            return Err(OsmPbfParquetError::InvalidArgument(
                "input PBF is empty".to_string(),
            ));
        }
        let search_start = search_start.min(self.metadata.size);
        let search_end = search_start
            .saturating_add(RESYNC_READ_BYTES)
            .min(self.metadata.size);
        let bytes = self
            .store
            .get_range(&self.metadata.location, search_start..search_end)
            .await?;
        let relative = find_frame_boundary(&bytes, search_start == 0).ok_or_else(|| {
            OsmPbfParquetError::InvalidArgument(format!(
                "could not find a validated PBF blob boundary in bytes {search_start}..{search_end}"
            ))
        })?;
        Ok((search_start + relative as u64, bytes.len() as u64))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FrameHeader {
    kind: FrameKind,
    next_offset: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FrameKind {
    Header,
    Data,
}

fn frame_header_at(bytes: &[u8], offset: usize) -> Option<FrameHeader> {
    let header_len = u32::from_be_bytes(bytes.get(offset..offset + 4)?.try_into().ok()?) as usize;
    if header_len == 0 || header_len > MAX_BLOB_HEADER_BYTES {
        return None;
    }
    let header_start = offset.checked_add(4)?;
    let header_end = header_start.checked_add(header_len)?;
    let header =
        fileformat::BlobHeader::parse_from_bytes(bytes.get(header_start..header_end)?).ok()?;
    let kind = match header.type_() {
        "OSMHeader" => FrameKind::Header,
        "OSMData" => FrameKind::Data,
        _ => return None,
    };
    let payload_len = usize::try_from(header.datasize()).ok()?;
    if payload_len >= MAX_BLOB_PAYLOAD_BYTES {
        return None;
    }
    Some(FrameHeader {
        kind,
        next_offset: header_end.checked_add(payload_len)?,
    })
}

fn find_frame_boundary(bytes: &[u8], starts_at_object_zero: bool) -> Option<usize> {
    for offset in 0..bytes.len().saturating_sub(4) {
        let Some(first) = frame_header_at(bytes, offset) else {
            continue;
        };
        let valid_first_kind = first.kind == FrameKind::Data
            || (starts_at_object_zero && offset == 0 && first.kind == FrameKind::Header);
        if !valid_first_kind {
            continue;
        }
        if let Some(second) = frame_header_at(bytes, first.next_offset) {
            if first.kind == FrameKind::Header && second.kind != FrameKind::Data {
                continue;
            }
            return Some(offset);
        }
        // A well-formed one-blob header-only object is useful in error tests,
        // but accepting a lone candidate inside an arbitrary tail window would
        // weaken payload false-positive protection.
        if starts_at_object_zero
            && offset == 0
            && first.kind == FrameKind::Header
            && first.next_offset == bytes.len()
        {
            return Some(0);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    use osmpbf::{fileformat, osmformat};

    fn framed(kind: &str, payload: Vec<u8>) -> Vec<u8> {
        let mut blob = fileformat::Blob::new();
        blob.set_raw(payload.into());
        let blob = blob.write_to_bytes().unwrap();
        let mut header = fileformat::BlobHeader::new();
        header.set_type(kind.into());
        header.set_datasize(blob.len() as i32);
        let header = header.write_to_bytes().unwrap();
        let mut framed = Vec::new();
        framed.extend_from_slice(&(header.len() as u32).to_be_bytes());
        framed.extend_from_slice(&header);
        framed.extend_from_slice(&blob);
        framed
    }

    fn header() -> Vec<u8> {
        framed(
            "OSMHeader",
            osmformat::HeaderBlock::new().write_to_bytes().unwrap(),
        )
    }

    fn data() -> Vec<u8> {
        let mut strings = osmformat::StringTable::new();
        strings.s.push(Vec::new().into());
        let mut block = osmformat::PrimitiveBlock::new();
        block.stringtable = protobuf::MessageField::some(strings);
        framed("OSMData", block.write_to_bytes().unwrap())
    }

    #[test]
    fn finds_a_chained_boundary_after_arbitrary_prefix_bytes() {
        let mut bytes = vec![0x5a; 137];
        bytes.extend(data());
        bytes.extend(data());
        assert_eq!(find_frame_boundary(&bytes, false), Some(137));
    }

    #[test]
    fn finds_the_object_header_and_rejects_unvalidated_payload_candidates() {
        let mut pbf = header();
        pbf.extend(data());
        assert_eq!(find_frame_boundary(&pbf, true), Some(0));
        assert_eq!(find_frame_boundary(&data(), false), None);
    }

    #[test]
    fn rejects_invalid_sizes_and_unknown_blob_kinds() {
        assert_eq!(find_frame_boundary(&[0, 1, 0, 0], false), None);
        let mut unknown = framed("Other", Vec::new());
        unknown.extend(data());
        assert_eq!(find_frame_boundary(&unknown, true), None);
    }
}
