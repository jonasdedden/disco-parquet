use arrow::error::ArrowError;
pub(crate) use disco_parquet_core::errors::DiscoParquetError;
use pyo3::PyResult;
use pyo3::exceptions::{
    PyFileNotFoundError, PyIOError, PyKeyError, PyPermissionError, PyRuntimeError, PyValueError,
};
use std::io::ErrorKind;

pub struct PyDiscoParquetError(DiscoParquetError);

impl From<DiscoParquetError> for PyDiscoParquetError {
    fn from(err: DiscoParquetError) -> Self {
        Self(err)
    }
}

pub trait IntoPyResult<T> {
    fn into_py(self) -> PyResult<T>;
}

impl<T> IntoPyResult<T> for Result<T, DiscoParquetError> {
    fn into_py(self) -> PyResult<T> {
        self.map_err(|e| PyDiscoParquetError(e).into())
    }
}

fn uppercase_first_letter(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        None => String::new(),
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
    }
}

impl From<PyDiscoParquetError> for pyo3::PyErr {
    fn from(err: PyDiscoParquetError) -> Self {
        match err.0 {
            DiscoParquetError::ParquetError(err) => {
                PyValueError::new_err(format!("Parquet error: {err:?}"))
            }
            // A failure of the caller's own file object: raise the exception it raised.
            DiscoParquetError::IOError(e)
                if e.get_ref()
                    .is_some_and(<dyn std::error::Error + Send + Sync>::is::<Self>) =>
            {
                e.into_inner()
                    .and_then(|inner| inner.downcast::<Self>().ok())
                    .map_or_else(|| PyIOError::new_err("I/O error"), |err| *err)
            }
            DiscoParquetError::IOError(e) => match e.kind() {
                ErrorKind::NotFound => {
                    PyFileNotFoundError::new_err(uppercase_first_letter(&format!("{e}")))
                }
                ErrorKind::PermissionDenied => {
                    PyPermissionError::new_err(uppercase_first_letter(&format!("{e}")))
                }
                _ => PyIOError::new_err(uppercase_first_letter(&format!("{e}"))),
            },
            DiscoParquetError::CouldNotReadMetadata(f) => PyValueError::new_err(format!(
                "Could not read metadata from file: {}",
                f.display()
            )),
            DiscoParquetError::InvalidMetadata(message) => PyValueError::new_err(format!(
                "Encountered unexpected error processing metadata: {message}"
            )),
            DiscoParquetError::InvalidParquetDatasetSource(path) => PyValueError::new_err(format!(
                "Path {} is not a valid directory of parquet files",
                path.display()
            )),
            DiscoParquetError::InvalidParquetFileSource(path) => PyValueError::new_err(format!(
                "Path {} is not a valid single parquet file",
                path.display()
            )),
            DiscoParquetError::UnexpectedParquetDataState { path, message } => {
                PyValueError::new_err(format!(
                    "Parquet data at {} is in an unexpected state: {}",
                    path.display(),
                    message
                ))
            }
            DiscoParquetError::ColumnNotFound(column) => {
                PyKeyError::new_err(format!("Could not find column '{column}'"))
            }
            DiscoParquetError::InvalidParameters(parameters) => {
                PyValueError::new_err(format!("Invalid parameters: {parameters}"))
            }
            DiscoParquetError::PoisonError => PyRuntimeError::new_err(
                "Poisoned lock: another thread panicked while accessing shared data",
            ),
            DiscoParquetError::StripPrefixError(err) => PyValueError::new_err(err.to_string()),
            DiscoParquetError::ArrowReadWriteError(err) => match err {
                ArrowError::CastError(message) => {
                    PyValueError::new_err(format!("Unable to cast between datatypes: {message}"))
                }
                _ => PyValueError::new_err(format!("Arrow read/write error: {err}")),
            },
            DiscoParquetError::SchemaCoercionError { message } => {
                PyValueError::new_err(format!("Schema coercion error: {message}"))
            }
            DiscoParquetError::ObjectStoreError(err) => {
                PyIOError::new_err(format!("Object store error: {err}"))
            }
            // Mirrors what Python raises for I/O on a closed file object.
            DiscoParquetError::WriterClosed => {
                PyValueError::new_err("I/O operation on closed writer")
            }
        }
    }
}
