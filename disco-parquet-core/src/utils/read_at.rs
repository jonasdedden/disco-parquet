//! Random-access sources for Parquet files that are neither a local path nor an object store
//! object: a buffer in memory, or a seekable stream supplied by the caller.
use bytes::Bytes;
use std::fmt;
use std::io;
use std::sync::Arc;

/// Something a Parquet file can be read from at arbitrary offsets.
///
/// Every read names its own offset, so there is no shared position for concurrent readers to race
/// on: one source can back several readers of the same file at once, on different threads.
pub trait ReadAt: Send + Sync {
    /// The size of the file in bytes.
    fn size(&self) -> u64;

    /// Exactly `length` bytes starting at `offset`.
    ///
    /// # Errors
    /// When the source cannot be read, or ends before `offset + length`.
    fn bytes_at(&self, offset: u64, length: usize) -> io::Result<Bytes>;

    /// Whether the file is held in memory. Anything else is only read when its caller asks for
    /// data, as they may use it for something else, or close it, in between.
    fn in_memory(&self) -> bool {
        false
    }
}

/// A file held completely in memory. Reads slice the buffer instead of copying it.
impl ReadAt for Bytes {
    fn in_memory(&self) -> bool {
        true
    }

    fn size(&self) -> u64 {
        self.len() as u64
    }

    fn bytes_at(&self, offset: u64, length: usize) -> io::Result<Bytes> {
        usize::try_from(offset)
            .ok()
            .and_then(|start| Some(start..start.checked_add(length)?))
            .filter(|range| range.end <= self.len())
            .map(|range| self.slice(range))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!(
                        "expected {length} bytes at offset {offset}, the file has {}",
                        self.len()
                    ),
                )
            })
    }
}

/// A shared [`ReadAt`], cheap to clone.
pub type SharedReadAt = Arc<dyn ReadAt>;

impl fmt::Debug for dyn ReadAt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadAt")
            .field("size", &self.size())
            .finish_non_exhaustive()
    }
}
