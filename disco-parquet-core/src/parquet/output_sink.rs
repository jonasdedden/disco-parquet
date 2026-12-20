//! Where the writers put their bytes: a local file, or an object in an object store.
//!
//! Both are plain [`Write`] sinks, so `ArrowWriter` drives them the same way. What differs is how
//! a finished file becomes visible, and what happens to an unfinished one, which is what
//! [`FinishWrite`] covers.
use crate::errors::DiscoParquetError;
use crate::utils::runtime::block_on;
use fs_err::File;
use object_store::ObjectStore;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

/// A [`Write`] sink that has to be told when the file written into it is complete.
///
/// `ArrowWriter` only knows how to write bytes and the footer; it cannot tell a sink that the file
/// is finished. For a local file there is nothing left to do then, but an object store upload only
/// becomes visible once it is explicitly completed.
pub trait FinishWrite: Write + Send {
    /// Make the fully written file durable and visible. Called once, after the footer was written.
    ///
    /// # Errors
    /// When the sink cannot complete the file, e.g. completing an object store upload failed. The
    /// file must then not be visible either.
    fn finish(self) -> Result<(), DiscoParquetError>;

    /// Whether a file that was abandoned mid-write is discarded rather than finalised.
    ///
    /// Local files keep today's behaviour of being finalised with whatever rows they received,
    /// since their partial bytes are visible either way. Object store uploads are discarded,
    /// because they only ever become visible when completed, and a partial object must not.
    fn discards_on_error(&self) -> bool {
        false
    }
}

impl FinishWrite for File {
    fn finish(self) -> Result<(), DiscoParquetError> {
        Ok(())
    }
}

impl FinishWrite for Vec<u8> {
    fn finish(self) -> Result<(), DiscoParquetError> {
        Ok(())
    }
}

/// An output file, local or in an object store.
///
/// The local variant writes straight into the file, unbuffered: arrow-rs already wraps every sink
/// in a `BufWriter` of its own (`TrackedWrite`), so a second buffer would only copy the bytes once
/// more.
pub enum OutputSink {
    Local(LocalSink),
    /// Boxed to keep the variants a similar size.
    Remote(Box<ObjectStoreSink>),
}

impl OutputSink {
    /// Create (or truncate) a local file.
    ///
    /// # Errors
    /// When the file cannot be created.
    pub fn create_local(path: impl Into<PathBuf>) -> Result<Self, DiscoParquetError> {
        let path = path.into();
        Ok(Self::Local(LocalSink {
            file: Some(File::create(&path)?),
            path,
            finished: false,
        }))
    }

    /// Upload to `path` in `store`. Nothing is visible there until [`FinishWrite::finish`].
    pub fn remote(store: Arc<dyn ObjectStore>, path: Path) -> Self {
        Self::Remote(Box::new(ObjectStoreSink::new(store, path)))
    }
}

impl Write for OutputSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Local(file) => file.write(buf),
            Self::Remote(sink) => sink.write(buf),
        }
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        match self {
            Self::Local(file) => file.write_all(buf),
            Self::Remote(sink) => sink.write_all(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Local(file) => file.flush(),
            Self::Remote(sink) => sink.flush(),
        }
    }
}

impl OutputSink {
    /// [`FinishWrite::finish`] without giving up the sink, for when it is owned by a writer that
    /// cannot hand it back (see `IndexedWriter::finish`). Writes after this fail for uploads.
    ///
    /// # Errors
    /// As [`FinishWrite::finish`].
    pub fn finish_in_place(&mut self) -> Result<(), DiscoParquetError> {
        match self {
            Self::Local(sink) => {
                sink.finished = true;
                Ok(())
            }
            Self::Remote(sink) => sink.complete(),
        }
    }
}

impl FinishWrite for OutputSink {
    fn finish(self) -> Result<(), DiscoParquetError> {
        match self {
            Self::Local(sink) => sink.finish(),
            Self::Remote(sink) => sink.finish(),
        }
    }

    fn discards_on_error(&self) -> bool {
        match self {
            Self::Local(sink) => sink.discards_on_error(),
            Self::Remote(sink) => sink.discards_on_error(),
        }
    }
}

/// A local output file that is deleted again unless it is finished.
///
/// The local counterpart of [`ObjectStoreSink`]'s abort: a file abandoned mid-write (a failed write,
/// a writer dropped without `close()`) would otherwise stay behind without a footer, and a single
/// such file makes the whole dataset directory unreadable.
pub struct LocalSink {
    /// `None` once discarded.
    file: Option<File>,
    path: PathBuf,
    finished: bool,
}

impl LocalSink {
    fn file(&mut self) -> io::Result<&mut File> {
        self.file.as_mut().ok_or_else(|| {
            io::Error::other(format!("`{}` was already discarded", self.path.display()))
        })
    }
}

impl Write for LocalSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.file()?.write(buf)
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.file()?.write_all(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file()?.flush()
    }
}

impl FinishWrite for LocalSink {
    fn finish(mut self) -> Result<(), DiscoParquetError> {
        self.finished = true;
        Ok(())
    }
}

impl Drop for LocalSink {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // Closed first: an open file cannot be removed everywhere.
        drop(self.file.take());
        if let Err(err) = fs_err::remove_file(&self.path) {
            log::warn!(
                "Failed to remove the unfinished `{}`: {err}",
                self.path.display()
            );
        }
    }
}

/// A blocking [`Write`] adapter over `object_store`'s [`BufWriter`].
///
/// Small files are buffered and uploaded with a single `PUT` on [`FinishWrite::finish`]. Once more
/// than the buffer capacity (10 MiB) was written, the upload switches to a multipart upload whose
/// parts are sent while writing continues, so memory stays bounded by the part size times the
/// number of parts in flight.
///
/// The object only becomes visible when `finish` completes the upload. Dropped unfinished — after
/// a failed write, or when the writer is abandoned — the upload is aborted, so that no parts are
/// left behind and no partial object ever appears.
pub struct ObjectStoreSink {
    /// `None` once finished or aborted.
    writer: Option<BufWriter>,
    path: Path,
}

impl ObjectStoreSink {
    pub fn new(store: Arc<dyn ObjectStore>, path: Path) -> Self {
        Self {
            writer: Some(BufWriter::new(store, path.clone())),
            path,
        }
    }

    fn writer(&mut self) -> io::Result<&mut BufWriter> {
        self.writer.as_mut().ok_or_else(|| {
            io::Error::other(format!("Upload to `{}` was already finished", self.path))
        })
    }

    /// Abort the upload, deleting any parts already uploaded. A no-op once finished or aborted.
    fn abort(&mut self) {
        if let Some(mut writer) = self.writer.take()
            && let Err(err) = block_on(writer.abort())
        {
            log::warn!("Failed to abort the upload to `{}`: {err}", self.path);
        }
    }
}

impl Write for ObjectStoreSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let writer = self.writer()?;
        block_on(writer.write(buf))
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        let writer = self.writer()?;
        block_on(writer.write_all(buf))
    }

    /// A no-op on purpose: `BufWriter` only sends data in whole parts, or on completion, and
    /// arrow-rs flushes after every footer write without meaning "complete the upload".
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl ObjectStoreSink {
    /// Complete the upload. A no-op once finished or aborted.
    fn complete(&mut self) -> Result<(), DiscoParquetError> {
        let Some(mut writer) = self.writer.take() else {
            return Ok(());
        };
        if let Err(err) = block_on(writer.shutdown()) {
            // A failed completion already aborts the multipart upload; this is only for the
            // case where it failed before getting there. Errors here are secondary to `err`.
            let _ = block_on(writer.abort());
            return Err(err.into());
        }
        Ok(())
    }
}

impl FinishWrite for ObjectStoreSink {
    fn finish(mut self) -> Result<(), DiscoParquetError> {
        self.complete()
    }

    fn discards_on_error(&self) -> bool {
        true
    }
}

impl Drop for ObjectStoreSink {
    fn drop(&mut self) {
        self.abort();
    }
}

/// The path of `relative_name` under the prefix `prefix`. `relative_name` may contain `/`.
pub(crate) fn child_path(prefix: &Path, relative_name: &str) -> Path {
    prefix
        .parts()
        .chain(Path::from(relative_name).parts())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    fn store() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    fn exists(store: &Arc<dyn ObjectStore>, path: &Path) -> bool {
        block_on(store.head(path)).is_ok()
    }

    #[test]
    fn small_object_is_only_visible_after_finish() {
        let store = store();
        let path = Path::from("a/b.bin");
        let mut sink = OutputSink::remote(Arc::clone(&store), path.clone());
        sink.write_all(b"hello").unwrap();
        sink.flush().unwrap();
        assert!(!exists(&store, &path));
        sink.finish().unwrap();
        let bytes = block_on(async { store.get(&path).await.unwrap().bytes().await.unwrap() });
        assert_eq!(bytes.as_ref(), b"hello");
    }

    #[test]
    fn multipart_object_round_trips() {
        let store = store();
        let path = Path::from("big.bin");
        let data: Vec<u8> = (0..25 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        let mut sink = OutputSink::remote(Arc::clone(&store), path.clone());
        for chunk in data.chunks(8 * 1024) {
            sink.write_all(chunk).unwrap();
        }
        assert!(!exists(&store, &path));
        sink.finish().unwrap();
        let bytes = block_on(async { store.get(&path).await.unwrap().bytes().await.unwrap() });
        assert_eq!(bytes.as_ref(), data.as_slice());
    }

    #[test]
    fn dropped_unfinished_upload_leaves_nothing() {
        let store = store();
        let path = Path::from("big.bin");
        let mut sink = OutputSink::remote(Arc::clone(&store), path.clone());
        sink.write_all(&vec![0_u8; 25 * 1024 * 1024]).unwrap();
        drop(sink);
        assert!(!exists(&store, &path));
    }

    #[test]
    fn unfinished_local_file_is_removed() {
        let path = std::env::temp_dir().join(format!(
            "disco-parquet-local-sink-{}.parquet",
            std::process::id()
        ));
        let mut sink = OutputSink::create_local(&path).unwrap();
        sink.write_all(b"PAR1").unwrap();
        drop(sink);
        assert!(!path.exists());

        let mut sink = OutputSink::create_local(&path).unwrap();
        sink.write_all(b"PAR1").unwrap();
        sink.finish().unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"PAR1");
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn child_path_joins_nested_names() {
        assert_eq!(
            child_path(&Path::from("prefix/dir"), "part-1.parquet").as_ref(),
            "prefix/dir/part-1.parquet"
        );
        assert_eq!(
            child_path(&Path::from(""), "_metadata").as_ref(),
            "_metadata"
        );
        assert_eq!(child_path(&Path::from("p"), "a/b").as_ref(), "p/a/b");
    }
}
