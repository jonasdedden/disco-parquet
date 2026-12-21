//! Where the writers put their bytes: a local file, an object in an object store, or any other
//! [`Write`] sink. `ArrowWriter` drives them all the same way; what differs is how a finished file
//! becomes visible, and what happens to an unfinished one.
use crate::errors::DiscoParquetError;
use crate::utils::runtime::block_on;
use fs_err::File;
use object_store::ObjectStore;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

/// The default of `max_concurrent_io_ops` for uploads: object_store's own default.
pub const DEFAULT_MAX_CONCURRENT_UPLOADS: NonZeroUsize = NonZeroUsize::new(8).unwrap();

/// An output file, which has to be told with [`Self::finish`] when it is complete.
pub enum OutputSink {
    /// A local file, written unbuffered (arrow-rs buffers every sink already). Deleted again
    /// unless finished: a file without a footer makes a whole dataset directory unreadable.
    Local {
        /// `None` once discarded.
        file: Option<File>,
        path: PathBuf,
        finished: bool,
    },
    /// An object store upload: a single `PUT` below 10 MiB, multipart from 10 MiB on. Visible
    /// only once finished; aborted when dropped unfinished, so no partial object ever appears.
    Remote {
        /// `None` once finished or aborted.
        writer: Option<Box<BufWriter>>,
        path: Path,
    },
    /// Any other sink, such as a caller's file object; finishing flushes it.
    Other(Box<dyn Write + Send>),
}

fn gone<'a, T>(slot: Option<&'a mut T>, path: &dyn std::fmt::Display) -> io::Result<&'a mut T> {
    slot.ok_or_else(|| io::Error::other(format!("`{path}` was already finished or discarded")))
}

impl OutputSink {
    /// Create (or truncate) a local file.
    ///
    /// # Errors
    /// When the file cannot be created.
    pub fn create_local(path: impl Into<PathBuf>) -> Result<Self, DiscoParquetError> {
        let path = path.into();
        Ok(Self::Local {
            file: Some(File::create(&path)?),
            path,
            finished: false,
        })
    }

    /// Upload to `path` in `store`, with up to `max_concurrent_io_ops` parts of 10 MiB in flight.
    /// Nothing is visible there until [`Self::finish`].
    pub fn remote(
        store: Arc<dyn ObjectStore>,
        path: Path,
        max_concurrent_io_ops: NonZeroUsize,
    ) -> Self {
        Self::Remote {
            writer: Some(Box::new(
                BufWriter::new(store, path.clone())
                    .with_max_concurrency(max_concurrent_io_ops.get()),
            )),
            path,
        }
    }

    /// Make the fully written file durable and visible. If that fails, it is not visible either.
    ///
    /// # Errors
    /// When the sink cannot complete the file, e.g. completing an upload failed.
    pub fn finish(&mut self) -> Result<(), DiscoParquetError> {
        match self {
            Self::Local { finished, .. } => *finished = true,
            Self::Remote { writer, .. } => {
                if let Some(mut upload) = writer.take() {
                    // A failed `shutdown` aborts the multipart upload itself.
                    block_on(upload.shutdown())?;
                }
            }
            Self::Other(sink) => sink.flush()?,
        }
        Ok(())
    }

    /// Whether a file abandoned mid-write is discarded rather than finalised: only uploads are,
    /// since a partial local file or file object is visible either way.
    pub const fn discards_on_error(&self) -> bool {
        matches!(self, Self::Remote { .. })
    }
}

impl Write for OutputSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Local { file, path, .. } => gone(file.as_mut(), &path.display())?.write(buf),
            Self::Remote { writer, path } => block_on(gone(writer.as_mut(), path)?.write(buf)),
            Self::Other(sink) => sink.write(buf),
        }
    }

    /// A no-op for uploads: they only send whole parts, or everything on completion, and arrow-rs
    /// flushes after every footer write without meaning "complete the upload".
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Local { file, path, .. } => gone(file.as_mut(), &path.display())?.flush(),
            Self::Remote { .. } => Ok(()),
            Self::Other(sink) => sink.flush(),
        }
    }
}

impl Drop for OutputSink {
    fn drop(&mut self) {
        match self {
            Self::Local {
                file,
                path,
                finished: false,
            } => {
                // Closed first: an open file cannot be removed everywhere.
                drop(file.take());
                if let Err(err) = fs_err::remove_file(&*path) {
                    log::warn!(
                        "Failed to remove the unfinished `{}`: {err}",
                        path.display()
                    );
                }
            }
            Self::Remote { writer, path } => {
                if let Some(mut upload) = writer.take()
                    && let Err(err) = block_on(upload.abort())
                {
                    log::warn!("Failed to abort the upload to `{path}`: {err}");
                }
            }
            _ => {}
        }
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
        let mut sink = OutputSink::remote(
            Arc::clone(&store),
            path.clone(),
            DEFAULT_MAX_CONCURRENT_UPLOADS,
        );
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
        let mut sink = OutputSink::remote(
            Arc::clone(&store),
            path.clone(),
            DEFAULT_MAX_CONCURRENT_UPLOADS,
        );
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
        let mut sink = OutputSink::remote(
            Arc::clone(&store),
            path.clone(),
            DEFAULT_MAX_CONCURRENT_UPLOADS,
        );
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
