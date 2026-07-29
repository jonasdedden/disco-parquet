/// Generic file utilities
///
/// Shall simplify replacement with these libraries in the future:
/// - `object_store` (https://docs.rs/object_store/latest/object_store/),
/// - `OpenDAL` (https://opendal.apache.org/docs/rust/opendal/), or
/// - `object_store_opendal` (https://crates.io/crates/object_store_opendal)
use bytes::Bytes;
use either::Either;
use fs_err::File;
use parquet::file::reader::{ChunkReader, Length};
use std::io;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

#[derive(Debug)]
pub struct FileReader(Either<BufReader<File>, File>);

impl Length for FileReader {
    fn len(&self) -> u64 {
        self.file().file().len()
    }
}

impl ChunkReader for FileReader {
    type T = Self;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let mut reader = self.try_clone()?;
        reader.seek(SeekFrom::Start(start))?;
        Ok(reader)
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let mut buffer = Vec::with_capacity(length);
        let mut reader = self.try_clone()?;
        reader.seek(SeekFrom::Start(start))?;
        let read = reader.take(length as _).read_to_end(&mut buffer)?;

        if read != length {
            return Err(parquet::errors::ParquetError::EOF(format!(
                "Expected to read {length} bytes, read only {read}"
            )));
        }
        Ok(buffer.into())
    }
}

impl Read for FileReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }

    fn read_to_end(&mut self, buf: &mut std::vec::Vec<u8>) -> io::Result<usize> {
        self.0.read_to_end(buf)
    }

    fn read_to_string(&mut self, buf: &mut std::string::String) -> io::Result<usize> {
        self.0.read_to_string(buf)
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<()> {
        self.0.read_exact(buf)
    }
}

impl Seek for FileReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.0.seek(pos)
    }
}

impl FileReader {
    pub fn new(path: PathBuf, file_buffer_size: Option<usize>) -> Result<Self, io::Error> {
        let file = File::open(path)?;
        Ok(Self(match file_buffer_size {
            Some(buffer_size) => Either::Left(BufReader::with_capacity(buffer_size, file)),
            None => Either::Right(file),
        }))
    }

    fn file(&self) -> &File {
        match &self.0 {
            Either::Left(buf_reader) => buf_reader.get_ref(),
            Either::Right(file) => file,
        }
    }

    fn try_clone(&self) -> std::io::Result<Self> {
        match &self.0 {
            Either::Left(buf_reader) => {
                let capacity = buf_reader.capacity();
                Ok(Self(Either::Left(BufReader::with_capacity(
                    capacity,
                    buf_reader.get_ref().try_clone()?,
                ))))
            }
            Either::Right(file) => Ok(Self(Either::Right(file.try_clone()?))),
        }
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
