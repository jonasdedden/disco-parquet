use crate::errors::IntoPyResult;
use crate::utils::pyarrow::PyArrow;
use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::ffi::FFI_ArrowSchema;
use arrow::ffi_stream::FFI_ArrowArrayStream;
use disco_parquet_core::errors::DiscoParquetError;
use disco_parquet_core::parquet::record_data_reader::{
    DatasetRecordBatchIterator, FileRecordBatchIterator,
};
use disco_parquet_core::parquet::schemas::coerce_record_batch_to_explicit_schema;
use pyo3::exceptions::PyValueError;
#[cfg(feature = "experimental-inspect")]
use pyo3::inspect::PyStaticExpr;
#[cfg(feature = "experimental-inspect")]
use pyo3::type_hint_identifier;
use pyo3::types::{PyCapsule, PyCapsuleMethods};
use pyo3::{
    Borrowed, Bound, FromPyObject, IntoPyObject, PyAny, PyErr, PyRef, PyResult, Python, pyclass,
    pymethods,
};
use std::convert::Infallible;
use std::sync::Arc;

/// A PyCapsule of the Arrow PyCapsule interface, typed as `typing_extensions.CapsuleType`.
///
/// `Bound<PyCapsule>` alone introspects as `types.CapsuleType`, which only exists from Python 3.13
/// on; `disco.parquet.protocols` uses the `typing_extensions` name for the same reason.
pub struct ArrowCapsule<'py>(Bound<'py, PyCapsule>);

#[cfg(feature = "experimental-inspect")]
const CAPSULE_TYPE: PyStaticExpr = type_hint_identifier!("typing_extensions", "CapsuleType");

impl<'a, 'py> FromPyObject<'a, 'py> for ArrowCapsule<'py> {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: PyStaticExpr = CAPSULE_TYPE;

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        Ok(Self(obj.extract::<Bound<'py, PyCapsule>>()?))
    }
}

impl<'py> IntoPyObject<'py> for ArrowCapsule<'py> {
    type Target = PyCapsule;
    type Output = Bound<'py, PyCapsule>;
    type Error = Infallible;

    #[cfg(feature = "experimental-inspect")]
    const OUTPUT_TYPE: PyStaticExpr = CAPSULE_TYPE;

    fn into_pyobject(self, _py: Python<'py>) -> Result<Self::Output, Self::Error> {
        Ok(self.0)
    }
}

/// A core iterator of record batches that the Python iterator classes below wrap.
trait BatchSource: Iterator<Item = Result<RecordBatch, DiscoParquetError>> + Send + 'static {
    /// The schema of the batches the iterator yields, known before the first one is pulled.
    fn batch_schema(&mut self) -> Result<SchemaRef, DiscoParquetError>;
}

impl BatchSource for FileRecordBatchIterator {
    fn batch_schema(&mut self) -> Result<SchemaRef, DiscoParquetError> {
        self.schema()
    }
}

impl BatchSource for DatasetRecordBatchIterator {
    fn batch_schema(&mut self) -> Result<SchemaRef, DiscoParquetError> {
        self.schema()
    }
}

/// The state shared by both Python iterator classes: the core iterator until it is exported as an
/// Arrow stream, and its schema once it is known.
struct BatchIteratorState<T> {
    /// `None` once `__arrow_c_stream__` has handed the iterator over to a stream.
    inner: Option<T>,
    schema: Option<SchemaRef>,
}

impl<T: BatchSource> BatchIteratorState<T> {
    const fn new(inner: T) -> Self {
        Self {
            inner: Some(inner),
            schema: None,
        }
    }

    fn active(&mut self) -> PyResult<&mut T> {
        self.inner.as_mut().ok_or_else(consumed_error)
    }

    /// Pull the next batch with the GIL released.
    ///
    /// The GIL is dropped for the duration of the (blocking) pull so that tokio worker threads,
    /// which may need to acquire it via pyo3-log, can make progress.
    fn next(&mut self, py: Python<'_>) -> PyResult<Option<PyArrow<RecordBatch>>> {
        let iter = self.active()?;
        py.detach(|| iter.next())
            .transpose()
            .into_py()
            .map(|maybe_batch| maybe_batch.map(PyArrow))
    }

    fn schema(&mut self, py: Python<'_>) -> PyResult<SchemaRef> {
        if let Some(schema) = &self.schema {
            return Ok(Arc::clone(schema));
        }
        let iter = self.active()?;
        let schema = py.detach(|| iter.batch_schema()).into_py()?;
        self.schema = Some(Arc::clone(&schema));
        Ok(schema)
    }

    fn export<'py>(
        &mut self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyCapsule>>,
    ) -> PyResult<ArrowCapsule<'py>> {
        let schema = self.schema(py)?;
        let target = requested_schema
            .map(import_schema_capsule)
            .transpose()?
            .filter(|target| **target != *schema);
        let iter = self.inner.take().ok_or_else(consumed_error)?;
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(BatchStream {
            iter,
            schema,
            target,
        });
        PyCapsule::new_with_value(py, FFI_ArrowArrayStream::new(reader), c"arrow_array_stream")
            .map(ArrowCapsule)
    }
}

fn consumed_error() -> PyErr {
    PyValueError::new_err(
        "The record batch iterator was exported with `__arrow_c_stream__`, which consumed it; \
         read the batches from the exported stream instead",
    )
}

/// Read the `arrow_schema` PyCapsule a consumer passes as `requested_schema`.
fn import_schema_capsule(capsule: &Bound<'_, PyCapsule>) -> PyResult<SchemaRef> {
    let pointer = capsule.pointer_checked(Some(c"arrow_schema"))?;
    // SAFETY: an `arrow_schema` capsule holds a valid `ArrowSchema` per the PyCapsule interface.
    // It stays owned by the capsule (we only borrow it), which outlives this call.
    let ffi_schema = unsafe { pointer.cast::<FFI_ArrowSchema>().as_ref() };
    Schema::try_from(ffi_schema)
        .map(Arc::new)
        .map_err(|err| PyValueError::new_err(format!("Invalid requested_schema: {err}")))
}

/// Whether the current thread is attached to the Python interpreter (holds the GIL).
fn attached_to_python() -> bool {
    // `PyThreadState_GetDict` is part of the stable ABI, may be called without a thread state, and
    // returns NULL (without setting an exception) exactly when the thread has none attached.
    // SAFETY: see above; the returned borrowed reference is not used.
    !unsafe { pyo3::ffi::PyThreadState_GetDict() }.is_null()
}

/// The `RecordBatchReader` behind an exported Arrow stream.
///
/// A consumer may pull from the stream on any thread, with or without the GIL. Pulling can block on
/// the tokio runtime, whose worker threads may need the GIL to log through pyo3-log, so a pull from
/// a thread holding the GIL releases it for the duration, like `__next__` does.
struct BatchStream<T> {
    iter: T,
    /// The schema of the batches the core iterator yields.
    schema: SchemaRef,
    /// The schema the consumer requested, if it differs from `schema`.
    target: Option<SchemaRef>,
}

impl<T: BatchSource> BatchStream<T> {
    fn pull(&mut self) -> Option<Result<RecordBatch, DiscoParquetError>> {
        if attached_to_python() {
            // SAFETY: the current thread is attached, which is what `assume_attached` requires.
            let py = unsafe { Python::assume_attached() };
            let iter = &mut self.iter;
            py.detach(|| iter.next())
        } else {
            self.iter.next()
        }
    }

    /// Bring `batch` into the stream's schema, or fail if it cannot be.
    fn conform(&self, batch: RecordBatch) -> Result<RecordBatch, ArrowError> {
        if let Some(target) = &self.target {
            return coerce_record_batch_to_explicit_schema(&batch, target)
                .map_err(|err| ArrowError::ExternalError(Box::new(err)));
        }
        // The stream announced `schema` up front, and the consumer interprets every array with it,
        // by position. A dataset whose files disagree would yield batches of another layout, which
        // must not be passed on as if they matched: not even the same types in another column
        // order, which would silently relabel one column's values as another's.
        let batch_schema = batch.schema();
        let matches = batch_schema.fields().len() == self.schema.fields().len()
            && batch_schema
                .fields()
                .iter()
                .zip(self.schema.fields())
                .zip(batch.columns())
                .all(|((got, announced), column)| {
                    got.name() == announced.name()
                        && got.data_type().equals_datatype(announced.data_type())
                        // Nulls must not reach a column announced as non-nullable.
                        && (announced.is_nullable() || column.null_count() == 0)
                });
        if matches {
            Ok(batch)
        } else {
            Err(ArrowError::SchemaError(format!(
                "A batch with schema {batch_schema} does not match the stream schema {}; pass \
                 `schema=` to coerce every batch to one schema",
                self.schema
            )))
        }
    }
}

impl<T: BatchSource> Iterator for BatchStream<T> {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(
            self.pull()?
                .map_err(|err| ArrowError::ExternalError(Box::new(err)))
                .and_then(|batch| self.conform(batch)),
        )
    }
}

impl<T: BatchSource> RecordBatchReader for BatchStream<T> {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.target.as_ref().unwrap_or(&self.schema))
    }
}

/// Batched iterator over pyarrow RecordBatch objects for Parquet Datasets.
///
/// Besides being a Python iterator, it implements the Arrow PyCapsule stream interface
/// (`__arrow_c_stream__`), so it can be handed directly to anything that consumes Arrow streams,
/// e.g. `pyarrow.RecordBatchReader.from_stream(...)`, `pyarrow.table(...)` or
/// `polars.from_arrow(...)`, without a Python-level loop. Exporting the stream consumes the
/// iterator: the stream yields the batches not yet pulled with `next()`, and the iterator itself
/// cannot be used anymore afterwards.
#[pyclass(unsendable, module = "disco.parquet")]
#[pyo3(name = "DatasetRecordBatchIterator")]
pub struct PyDatasetRecordBatchIterator(BatchIteratorState<DatasetRecordBatchIterator>);

impl PyDatasetRecordBatchIterator {
    pub const fn new(iterator: DatasetRecordBatchIterator) -> Self {
        Self(BatchIteratorState::new(iterator))
    }
}

#[pymethods]
impl PyDatasetRecordBatchIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<PyArrow<RecordBatch>>> {
        self.0.next(py)
    }

    /// The schema of the batches this iterator yields, after column projection and `schema=`
    /// coercion.
    ///
    /// Available before the first batch is pulled. Without `schema=`, this is the schema of the
    /// first file still to be read, which is the schema of every batch as long as the files of the
    /// dataset agree; a dataset without files has an empty schema.
    #[getter]
    fn schema(&mut self, py: Python<'_>) -> PyResult<PyArrow<Schema>> {
        self.0
            .schema(py)
            .map(|schema| PyArrow(schema.as_ref().clone()))
    }

    /// Export the remaining batches as an Arrow C stream (Arrow PyCapsule interface).
    ///
    /// This consumes the iterator: afterwards, `next()` and a second export raise `ValueError`.
    /// The stream may be read from any thread. Errors while reading are raised by the consumer of
    /// the stream, as is a batch whose layout differs from the stream schema (possible in a dataset
    /// whose files disagree and no `schema=` was given).
    ///
    /// Args:
    ///     requested_schema: An `arrow_schema` PyCapsule with the schema the consumer would like.
    ///         If it differs from `schema`, every batch is coerced to it the same way `schema=`
    ///         coerces them, and a batch that cannot be coerced is an error of the stream.
    ///
    /// Returns:
    ///     An `arrow_array_stream` PyCapsule.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &mut self,
        py: Python<'py>,
        requested_schema: Option<ArrowCapsule<'py>>,
    ) -> PyResult<ArrowCapsule<'py>> {
        self.0
            .export(py, requested_schema.as_ref().map(|capsule| &capsule.0))
    }
}

/// Batched iterator over pyarrow RecordBatch objects for Parquet Files.
///
/// Besides being a Python iterator, it implements the Arrow PyCapsule stream interface
/// (`__arrow_c_stream__`), so it can be handed directly to anything that consumes Arrow streams,
/// e.g. `pyarrow.RecordBatchReader.from_stream(...)`, `pyarrow.table(...)` or
/// `polars.from_arrow(...)`, without a Python-level loop. Exporting the stream consumes the
/// iterator: the stream yields the batches not yet pulled with `next()`, and the iterator itself
/// cannot be used anymore afterwards.
#[pyclass(unsendable, module = "disco.parquet")]
#[pyo3(name = "FileRecordBatchIterator")]
pub struct PyFileRecordBatchIterator(BatchIteratorState<FileRecordBatchIterator>);

impl PyFileRecordBatchIterator {
    pub const fn new(iterator: FileRecordBatchIterator) -> Self {
        Self(BatchIteratorState::new(iterator))
    }
}

#[pymethods]
impl PyFileRecordBatchIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<PyArrow<RecordBatch>>> {
        self.0.next(py)
    }

    /// The schema of the batches this iterator yields, after column projection and `schema=`
    /// coercion.
    ///
    /// Available before the first batch is pulled; for a remote file without `schema=` this reads
    /// the footer if it is not cached yet.
    #[getter]
    fn schema(&mut self, py: Python<'_>) -> PyResult<PyArrow<Schema>> {
        self.0
            .schema(py)
            .map(|schema| PyArrow(schema.as_ref().clone()))
    }

    /// Export the remaining batches as an Arrow C stream (Arrow PyCapsule interface).
    ///
    /// This consumes the iterator: afterwards, `next()` and a second export raise `ValueError`.
    /// The stream may be read from any thread. Errors while reading are raised by the consumer of
    /// the stream.
    ///
    /// Args:
    ///     requested_schema: An `arrow_schema` PyCapsule with the schema the consumer would like.
    ///         If it differs from `schema`, every batch is coerced to it the same way `schema=`
    ///         coerces them, and a batch that cannot be coerced is an error of the stream.
    ///
    /// Returns:
    ///     An `arrow_array_stream` PyCapsule.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &mut self,
        py: Python<'py>,
        requested_schema: Option<ArrowCapsule<'py>>,
    ) -> PyResult<ArrowCapsule<'py>> {
        self.0
            .export(py, requested_schema.as_ref().map(|capsule| &capsule.0))
    }
}
