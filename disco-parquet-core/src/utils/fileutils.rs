/// Generic file utilities
///
/// Shall simplify replacement with these libraries in the future:
/// - `object_store` (https://docs.rs/object_store/latest/object_store/),
/// - `OpenDAL` (https://opendal.apache.org/docs/rust/opendal/), or
/// - `object_store_opendal` (https://crates.io/crates/object_store_opendal)
use bytes::Bytes;
use either::Either;
use fs_err::File;
use parquet::errors::ParquetError;
use parquet::file::reader::{ChunkReader, Length};
use std::io;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

/// Upper bound on the read-ahead used for [`ChunkReader::get_read`].
///
/// The parquet reader only uses `get_read` for small structural reads — the 8-byte footer length,
/// page headers — reading a few bytes before dropping the reader. Column chunk payloads arrive
/// through [`ChunkReader::get_bytes`], which is served exactly. Read-ahead therefore only has to
/// cover a header plus a little lookahead, and a large value is waste: with a 16 MiB buffer a page
/// header near the start of a file pulled the entire remainder of the file from the kernel.
pub const MAX_READ_AHEAD: usize = 64 * 1024;

/// Read up to `buf.len()` bytes at `offset`. May return fewer.
///
/// `pread` on Unix, `seek_read` on Windows.
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_at(file.file(), buf, offset)
    }
    #[cfg(windows)]
    {
        std::os::windows::fs::FileExt::seek_read(file.file(), buf, offset)
    }
}

/// Read exactly `buf.len()` bytes at `offset`, erroring on a short read.
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    let mut filled = 0;
    while filled < buf.len() {
        match read_at(file, &mut buf[filled..], offset + filled as u64)? {
            0 => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!(
                        "Expected to read {} bytes at offset {offset}, read only {filled}",
                        buf.len()
                    ),
                ));
            }
            read => filled += read,
        }
    }
    Ok(())
}

/// A `Read` that streams from a fixed starting offset using positioned reads.
///
/// Holds a shared descriptor rather than a private duplicate, so constructing one costs no syscall
/// and it cannot disturb another reader's position.
#[derive(Debug)]
pub struct PositionedReader {
    file: Arc<File>,
    offset: u64,
}

impl Read for PositionedReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = read_at(&self.file, buf, self.offset)?;
        self.offset += read as u64;
        Ok(read)
    }
}

/// A [`ChunkReader`] over a local file that serves every request with a positioned read.
///
/// The parquet reader asks for byte ranges at scattered offsets — footer length, footer metadata,
/// page headers, column chunks. Serving all of them from one shared descriptor means:
///
/// - no descriptor is duplicated per request, and so no `fcntl`/`close` pair per request either
/// - no `lseek`, and no shared cursor for concurrent readers to interfere with, which the
///   `ChunkReader` contract otherwise explicitly warns about
/// - `get_bytes` transfers exactly the bytes asked for, with no buffer over-fill
#[derive(Debug)]
pub struct FileReader {
    file: Arc<File>,
    /// Cached at construction: `Length::len` is called repeatedly and each call would otherwise
    /// cost a `statx`.
    len: u64,
    /// Read-ahead for `get_read`. `None` disables buffering entirely.
    read_ahead: Option<usize>,
}

impl Length for FileReader {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for FileReader {
    type T = Either<BufReader<PositionedReader>, PositionedReader>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let reader = PositionedReader {
            file: Arc::clone(&self.file),
            offset: start,
        };
        Ok(match self.read_ahead {
            Some(capacity) => Either::Left(BufReader::with_capacity(capacity, reader)),
            None => Either::Right(reader),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let mut buffer = vec![0u8; length];
        read_exact_at(&self.file, &mut buffer, start)
            .map_err(|err| ParquetError::EOF(err.to_string()))?;
        Ok(buffer.into())
    }
}

impl FileReader {
    pub fn new(path: PathBuf, file_buffer_size: Option<usize>) -> Result<Self, io::Error> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Ok(Self {
            file: Arc::new(file),
            len,
            // Clamped; see `MAX_READ_AHEAD`. Bulk reads go through `get_bytes` and are exact, so a
            // larger value here would only over-read on small structural reads.
            read_ahead: file_buffer_size.map(|size| size.min(MAX_READ_AHEAD)),
        })
    }
}

#[derive(Debug)]
pub struct FileWriter(Either<BufWriter<File>, File>);

impl Write for FileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.0.write_all(buf)
    }

    fn write_fmt(&mut self, fmt: std::fmt::Arguments<'_>) -> io::Result<()> {
        self.0.write_fmt(fmt)
    }
}

impl FileWriter {
    pub fn new(path: PathBuf, buffer_size: Option<usize>) -> Result<Self, io::Error> {
        let file = File::create(path)?;
        Ok(Self(match buffer_size {
            Some(buffer_size) => Either::Left(BufWriter::with_capacity(buffer_size, file)),
            None => Either::Right(file),
        }))
    }
}

/// Recover an object-store key from the `PathBuf` the traversal API stores it in.
///
/// Remote datasets keep their keys as `PathBuf` so that local and remote sources share one
/// listing type. Keys originate as `String`s from the object store, so this conversion cannot
/// actually fail; it returns a `Result` rather than panicking because the type system cannot say so.
pub fn key_from_path(path: &std::path::Path) -> Result<&str, crate::errors::DiscoParquetError> {
    path.to_str().ok_or_else(|| {
        crate::errors::DiscoParquetError::InvalidParameters(format!(
            "Object-store key is not valid UTF-8: {}",
            path.display()
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::{FileReader, MAX_READ_AHEAD};
    use std::path::PathBuf;

    /// Any readable file will do: construction only opens and stats the path, so the crate's own
    /// manifest saves pulling in a temp-file dependency for this.
    fn reader_with(file_buffer_size: Option<usize>) -> FileReader {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
        FileReader::new(path, file_buffer_size).unwrap()
    }

    /// Read-ahead above [`MAX_READ_AHEAD`] is waste rather than a win, because column data is
    /// fetched exactly through `get_bytes` and only small structural reads go through the buffer.
    /// Asserting the clamp here keeps the syscall-counting tests in Python free to cover just the
    /// range where the buffer size still changes something, instead of paying a full dataset read
    /// per oversized value to prove that nothing changes.
    #[test]
    fn read_ahead_is_clamped_to_the_useful_maximum() {
        assert_eq!(reader_with(None).read_ahead, None);
        assert_eq!(reader_with(Some(1)).read_ahead, Some(1));
        assert_eq!(
            reader_with(Some(MAX_READ_AHEAD - 1)).read_ahead,
            Some(MAX_READ_AHEAD - 1)
        );
        assert_eq!(
            reader_with(Some(MAX_READ_AHEAD)).read_ahead,
            Some(MAX_READ_AHEAD)
        );
        for oversized in [MAX_READ_AHEAD + 1, 1024 * 1024, 128 * 1024 * 1024] {
            assert_eq!(
                reader_with(Some(oversized)).read_ahead,
                Some(MAX_READ_AHEAD),
                "{oversized} should clamp to {MAX_READ_AHEAD}"
            );
        }
    }
}
