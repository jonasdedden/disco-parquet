/// Generic file utilities
///
/// Shall simplify replacement with these libraries in the future:
/// - `object_store` (https://docs.rs/object_store/latest/object_store/),
/// - `OpenDAL` (https://opendal.apache.org/docs/rust/opendal/), or
/// - `object_store_opendal` (https://crates.io/crates/object_store_opendal)
use bytes::Bytes;
use fs_err::File;
use parquet::errors::ParquetError;
use parquet::file::reader::{ChunkReader, Length};
use std::io;
use std::io::{BufReader, Read};
use std::path::PathBuf;
use std::sync::Arc;

/// Read-ahead used for [`ChunkReader::get_read`].
///
/// The parquet reader only uses `get_read` for small structural reads — the 8-byte footer length,
/// page headers — reading a few bytes before dropping the reader. Column chunk payloads arrive
/// through [`ChunkReader::get_bytes`], which is served exactly. Without any read-ahead, decoding a
/// page header costs a positioned read per few bytes (10× the syscalls in the IO tests); 32 bytes
/// already reaches the floor, and anything beyond a header plus a little lookahead is only
/// over-read. 8 KiB is `BufReader`'s own default and what arrow-rs uses for its `File` reader:
/// comfortably larger than a page header, even one carrying long min/max statistics, while
/// over-reading little next to pages of the default 1 MiB.
const READ_AHEAD: usize = 8 * 1024;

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
#[derive(Clone, Debug)]
pub struct FileReader {
    file: Arc<File>,
    /// Cached at construction: `Length::len` is called repeatedly and each call would otherwise
    /// cost a `statx`.
    len: u64,
}

impl Length for FileReader {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for FileReader {
    type T = BufReader<PositionedReader>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let reader = PositionedReader {
            file: Arc::clone(&self.file),
            offset: start,
        };
        Ok(BufReader::with_capacity(READ_AHEAD, reader))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let mut buffer = vec![0u8; length];
        read_exact_at(&self.file, &mut buffer, start)
            .map_err(|err| ParquetError::EOF(err.to_string()))?;
        Ok(buffer.into())
    }
}

impl FileReader {
    pub fn new(path: PathBuf) -> Result<Self, io::Error> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Ok(Self {
            file: Arc::new(file),
            len,
        })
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
