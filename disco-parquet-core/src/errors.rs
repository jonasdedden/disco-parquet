use arrow::error::ArrowError;
use object_store::Error as ObjectStoreError;
use parquet::errors::ParquetError;
use std::io;
use std::path::{PathBuf, StripPrefixError};
use std::sync::PoisonError;
use thiserror::Error;
use tokio::task::JoinError;

#[derive(Error, Debug)]
pub enum DiscoParquetError {
    #[error("Path {0} is not a directory of parquet files")]
    InvalidParquetDatasetSource(PathBuf),
    #[error("{0} is not a single parquet file")]
    InvalidParquetFileSource(PathBuf),
    #[error("Could not read Parquet File: {0}")]
    ParquetError(#[source] ParquetError),
    #[error("IOError: {0}")]
    IOError(#[from] io::Error),
    #[error("Unable to read/write arrow data")]
    ArrowReadWriteError(#[from] ArrowError),
    #[error("Could not read file metadata: {0}")]
    CouldNotReadMetadata(PathBuf),
    #[error("Invalid file metadata: {0}")]
    InvalidMetadata(String),
    #[error("Invalid Parquet data found at {path}: {message}")]
    UnexpectedParquetDataState { path: PathBuf, message: String },
    #[error("Could not find column: {0}")]
    ColumnNotFound(String),
    #[error("Invalid parameters: {0}")]
    InvalidParameters(String),
    #[error("Poisoned lock: another thread panicked while accessing shared data")]
    PoisonError,
    #[error("StripPrefixError: {0}")]
    StripPrefixError(#[from] StripPrefixError),
    #[error("SchemaCoercionError: {message}")]
    SchemaCoercionError { message: String },
    #[error("Object store error: {0}")]
    ObjectStoreError(#[from] ObjectStoreError),
    #[error("Writer is already closed")]
    WriterClosed,
}

/// An object store failure reaches us wrapped in `ParquetError::External`, because
/// `AsyncFileReader` can only return a `ParquetError`. It is unwrapped back into
/// [`DiscoParquetError::ObjectStoreError`], so that retries can tell transient failures from
/// `NotFound` and `PermissionDenied`, and callers see it as the storage error it is.
impl From<ParquetError> for DiscoParquetError {
    fn from(err: ParquetError) -> Self {
        match err {
            ParquetError::External(inner) => match inner.downcast::<ObjectStoreError>() {
                Ok(store_err) => Self::ObjectStoreError(*store_err),
                Err(inner) => Self::ParquetError(ParquetError::External(inner)),
            },
            err => Self::ParquetError(err),
        }
    }
}

impl<T> From<PoisonError<T>> for DiscoParquetError {
    fn from(_: PoisonError<T>) -> Self {
        Self::PoisonError
    }
}

impl From<JoinError> for DiscoParquetError {
    fn from(e: JoinError) -> Self {
        Self::IOError(io::Error::other(e.to_string()))
    }
}
