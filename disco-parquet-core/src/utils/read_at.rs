//! Random-access sources for Parquet files that are neither a local path nor an object store
//! object: a buffer in memory, or a seekable stream supplied by the caller.
use bytes::Bytes;
use parquet::errors::ParquetError;
use parquet::file::reader::{ChunkReader, Length};
use std::fmt;
use std::io::{self, Read};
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

impl ChunkReader for SharedReadAt {
    type T = ReadAtCursor;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(ReadAtCursor {
            source: self.clone(),
            position: start,
        })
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
