//! Random-access sources for Parquet files that are neither a local path nor an object store
//! object: a buffer in memory, or a seekable stream supplied by the caller.
use bytes::Bytes;
use parquet::errors::ParquetError;
use parquet::file::reader::{ChunkReader, Length};
use std::fmt;
use std::io::{self, BufReader, Read};
use std::sync::Arc;

/// Something a Parquet file can be read from at arbitrary offsets.
///
/// Every read names its own offset, so there is no shared position for concurrent readers to race
/// on: one source can back several readers of the same file at once, on different threads.
pub trait ReadAt: Send + Sync {
    /// The size of the file in bytes.
    fn size(&self) -> u64;

    /// Read up to `buf.len()` bytes starting at `offset` into `buf`, and return how many were
    /// read. Fewer than asked for is fine; `0` means `offset` is at or past the end.
    ///
    /// # Errors
    /// When the underlying source cannot be read.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize>;

    /// Exactly `length` bytes starting at `offset`. Override where the copy can be avoided.
    ///
    /// # Errors
    /// When the source cannot be read, or ends before `offset + length`.
    fn bytes_at(&self, offset: u64, length: usize) -> io::Result<Bytes> {
        let mut buf = vec![0; length];
        let mut filled = 0;
        while filled < length {
            let read = self.read_at(offset + filled as u64, &mut buf[filled..])?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("expected {length} bytes at offset {offset}, got {filled}"),
                ));
            }
            filled += read;
        }
        Ok(buf.into())
    }
}

/// A file held completely in memory. Reads slice the buffer instead of copying it.
impl ReadAt for Bytes {
    fn size(&self) -> u64 {
        self.len() as u64
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let start = usize::try_from(offset).map_or(self.len(), |start| start.min(self.len()));
        let read = buf.len().min(self.len() - start);
        buf[..read].copy_from_slice(&self[start..start + read]);
        Ok(read)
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

/// A shared [`ReadAt`], cheap to clone, which arrow-rs' synchronous reader can read from.
#[derive(Clone)]
pub struct SharedReadAt(Arc<dyn ReadAt>);

impl SharedReadAt {
    pub fn new(source: impl ReadAt + 'static) -> Self {
        Self(Arc::new(source))
    }

    /// Share a source that the caller keeps a handle to as well.
    pub fn from_arc(source: Arc<dyn ReadAt>) -> Self {
        Self(source)
    }

    /// Exactly `length` bytes starting at `offset`, see [`ReadAt::bytes_at`].
    ///
    /// # Errors
    /// When the source cannot be read, or ends before `offset + length`.
    pub fn bytes_at(&self, offset: u64, length: usize) -> io::Result<Bytes> {
        self.0.bytes_at(offset, length)
    }
}

impl From<Bytes> for SharedReadAt {
    fn from(data: Bytes) -> Self {
        Self::new(data)
    }
}

impl fmt::Debug for SharedReadAt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedReadAt")
            .field("size", &self.0.size())
            .finish_non_exhaustive()
    }
}

impl Length for SharedReadAt {
    fn len(&self) -> u64 {
        self.0.size()
    }
}

/// How much a [`ChunkReader::get_read`] reader fetches at a time, as arrow-rs's own `File` reader
/// does.
const READ_AHEAD: usize = 8 * 1024;

impl ChunkReader for SharedReadAt {
    /// Buffered, as callers expect: arrow-rs decodes page headers through it a byte at a time,
    /// which unbuffered would be one `read_at` per byte. For a Python file-like object, that is
    /// one round trip into Python each.
    type T = BufReader<ReadAtCursor>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(BufReader::with_capacity(
            READ_AHEAD,
            ReadAtCursor {
                source: self.clone(),
                position: start,
            },
        ))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.0
            .bytes_at(start, length)
            .map_err(|err| ParquetError::External(Box::new(err)))
    }
}

/// A [`Read`] over a [`SharedReadAt`] from some offset on, with a position of its own.
pub struct ReadAtCursor {
    source: SharedReadAt,
    position: u64,
}

impl Read for ReadAtCursor {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.source.0.read_at(self.position, buf)?;
        self.position += read as u64;
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytes_are_sliced_not_copied() {
        let data = Bytes::from_static(b"0123456789");
        let source = SharedReadAt::from(data.clone());
        let slice = source.get_bytes(2, 3).unwrap();
        assert_eq!(&slice[..], b"234");
        assert_eq!(slice.as_ptr(), data[2..].as_ptr());
        assert!(source.get_bytes(8, 3).is_err());
        assert!(source.get_bytes(u64::MAX, 1).is_err());
    }

    #[test]
    fn cursors_have_their_own_position() {
        let source = SharedReadAt::from(Bytes::from_static(b"0123456789"));
        let (mut first, mut second) = (source.get_read(0).unwrap(), source.get_read(5).unwrap());
        let mut buf = [0; 3];
        first.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"012");
        second.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"567");
        first.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"345");
        let mut rest = Vec::new();
        second.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"89");
    }

    /// A source that returns at most one byte per read, as a slow stream may.
    struct Trickle(Bytes);

    impl ReadAt for Trickle {
        fn size(&self) -> u64 {
            self.0.size()
        }

        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            let end = buf.len().min(1);
            self.0.read_at(offset, &mut buf[..end])
        }
    }

    /// A source that counts its `read_at` calls.
    struct Counting(Bytes, std::sync::atomic::AtomicUsize);

    impl ReadAt for Counting {
        fn size(&self) -> u64 {
            self.0.size()
        }

        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.0.read_at(offset, buf)
        }
    }

    #[test]
    fn byte_wise_reads_are_buffered() {
        let counting = Arc::new(Counting(
            Bytes::from(vec![7; 3 * READ_AHEAD]),
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let source = SharedReadAt(Arc::clone(&counting) as Arc<dyn ReadAt>);
        let mut reader = source.get_read(10).unwrap();
        let mut byte = [0; 1];
        for _ in 0..1000 {
            reader.read_exact(&mut byte).unwrap();
        }
        assert_eq!(counting.1.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[test]
    fn short_reads_are_completed() {
        let source = SharedReadAt::new(Trickle(Bytes::from_static(b"0123456789")));
        assert_eq!(&source.get_bytes(3, 4).unwrap()[..], b"3456");
        let err = source.get_bytes(8, 4).unwrap_err();
        assert!(
            err.to_string()
                .contains("expected 4 bytes at offset 8, got 2")
        );
    }
}
