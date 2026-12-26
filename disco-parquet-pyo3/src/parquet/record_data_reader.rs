use crate::errors::IntoPyResult;
use crate::utils::pyarrow::{BatchExporter, ExportedBatch, PyArrow};
use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::ffi::FFI_ArrowSchema;
use arrow::ffi_stream::FFI_ArrowArrayStream;
use disco_parquet_core::errors::DiscoParquetError;
use disco_parquet_core::parquet::record_data_reader::{
    BatchSource, DatasetRecordBatchIterator, FileRecordBatchIterator,
};
use disco_parquet_core::parquet::schemas::coerce_record_batch_to_explicit_schema;
use pyo3::exceptions::PyValueError;
#[cfg(feature = "experimental-inspect")]
use pyo3::inspect::PyStaticExpr;
use pyo3::sync::MutexExt;
#[cfg(feature = "experimental-inspect")]
use pyo3::type_hint_identifier;
use pyo3::types::{PyCapsule, PyCapsuleMethods};
use pyo3::{
    Borrowed, Bound, FromPyObject, IntoPyObject, PyAny, PyErr, PyRef, PyResult, Python, pyclass,
    pymethods,
};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;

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

/// How many more batches to decode ahead for a stream that waits for the GIL: about as many as it
/// takes that long to decode, so that each wait is for several.
const FURTHER: usize = 3;

/// The batches of an iterator, for threads that may hold the GIL.
struct Batches<T> {
    iter: T,
    /// The next batches.
    ready: VecDeque<Result<RecordBatch, DiscoParquetError>>,
    /// The first of them, already handed to pyarrow.
    exported: VecDeque<ExportedBatch>,
    exporter: BatchExporter,
    /// How many more batches to decode ahead once another Python thread is busy, 0 once done.
    further: usize,
}

impl<T: BatchSource> Batches<T> {
    /// The next batch, for a thread that holds the GIL. Unless it is there already, the GIL is
    /// released to wait for it: tokio workers may need it to log through pyo3-log. Getting it back
    /// can take 5 ms if another Python thread is busy.
    fn pull(&mut self, py: Python<'_>) -> Option<Result<RecordBatch, DiscoParquetError>> {
        self.ready
            .pop_front()
            .or_else(|| match self.iter.poll(false) {
                Poll::Ready(batch) => batch,
                Poll::Pending => py.detach(|| self.iter.next()),
            })
    }

    /// The next batch as a `pyarrow.RecordBatch`.
    fn next(&mut self, py: Python<'_>) -> PyResult<Option<ExportedBatch>> {
        if self.exported.is_empty() {
            let Some(batch) = self.pull(py) else {
                return Ok(None);
            };
            self.ready.push_front(batch);
            while self.exporter.busy
                && let Poll::Ready(Some(batch)) = self.iter.poll(false)
            {
                self.ready.push_back(batch);
            }
            let batches: Vec<_> = self.ready.iter().map_while(|b| b.as_ref().ok()).collect();
            let exported = self.exporter.export(py, &batches)?;
            self.exported.extend(exported);
            if self.exporter.busy && self.further > 0 {
                self.iter
                    .read_further_ahead(std::mem::take(&mut self.further));
            }
        }
        // An error comes without an exported batch.
        self.ready.pop_front().transpose().into_py()?;
        Ok(self.exported.pop_front())
    }
}

/// A Python iterator's core iterator, until `__arrow_c_stream__` hands it over to a stream.
enum State<T> {
    Active(Batches<T>),
    Exported(SchemaRef),
}

impl<T: BatchSource> State<T> {
    fn next(&mut self, py: Python<'_>) -> PyResult<Option<ExportedBatch>> {
        let Self::Active(batches) = self else {
            return Err(consumed_error());
        };
        batches.next(py)
    }

    fn schema(&mut self, py: Python<'_>) -> PyResult<SchemaRef> {
        match self {
            Self::Active(batches) => py.detach(|| batches.iter.schema()).into_py(),
            Self::Exported(schema) => Ok(Arc::clone(schema)),
        }
    }

    fn export<'py>(
        &mut self,
        py: Python<'py>,
        requested_schema: Option<ArrowCapsule<'py>>,
    ) -> PyResult<ArrowCapsule<'py>> {
        let schema = self.schema(py)?;
        let target = requested_schema
            .map(|capsule| import_schema_capsule(&capsule.0))
            .transpose()?
            .filter(|target| **target != *schema);
        let Self::Active(batches) = std::mem::replace(self, Self::Exported(Arc::clone(&schema)))
        else {
            return Err(consumed_error());
        };
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(BatchStream {
            batches,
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
/// A consumer may pull from the stream on any thread, with or without the GIL.
struct BatchStream<T> {
    batches: Batches<T>,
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
            self.batches.pull(py)
        } else {
            let ready = self.batches.ready.pop_front();
            ready.or_else(|| self.batches.iter.next())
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

/// Defines a Python batch iterator class around a core iterator. Besides being a Python iterator,
/// it implements the Arrow PyCapsule stream interface, so it can be handed to anything consuming
/// Arrow streams (`pyarrow.table(...)`, `polars.from_arrow(...)`) without a Python-level loop.
/// It may be used from any thread; exporting consumes it.
macro_rules! batch_iterator {
    ($(#[$doc:meta])* $py_name:literal, $name:ident, $inner:ty) => {
        $(#[$doc])*
        #[pyclass(frozen, module = "disco.parquet", name = $py_name)]
        pub struct $name(Mutex<State<$inner>>);

        impl $name {
            /// `ahead` is how many batches to decode ahead, if the user said so.
            pub fn new(iterator: $inner, ahead: Option<usize>) -> Self {
                Self(Mutex::new(State::Active(Batches {
                    iter: iterator,
                    ready: VecDeque::new(),
                    exported: VecDeque::new(),
                    exporter: BatchExporter::default(),
                    further: if ahead.is_none() { FURTHER } else { 0 },
                })))
            }

            /// Lock the state, detached while waiting: the holder may need the GIL to finish.
            fn state(&self, py: Python<'_>) -> MutexGuard<'_, State<$inner>> {
                self.0.lock_py_attached(py).unwrap_or_else(PoisonError::into_inner)
            }
        }

        #[pymethods]
        impl $name {
            fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
                slf
            }

            fn __next__(&self, py: Python<'_>) -> PyResult<Option<ExportedBatch>> {
                self.state(py).next(py)
            }

            /// The schema of the batches this iterator yields, after column projection and
            /// `schema=` coercion, known before the first batch is pulled. For a dataset without
            /// `schema=`, the schema of the first file still to be read (empty without files).
            #[getter]
            fn schema(&self, py: Python<'_>) -> PyResult<PyArrow<Schema>> {
                Ok(PyArrow(self.state(py).schema(py)?.as_ref().clone()))
            }

            /// Export the remaining batches as an Arrow C stream (Arrow PyCapsule interface).
            ///
            /// This consumes the iterator: afterwards, `next()` and a second export raise
            /// `ValueError`. The stream may be read from any thread. Errors while reading, and a
            /// dataset batch whose layout differs from `schema`, are raised by the consumer.
            ///
            /// Args:
            ///     requested_schema: An `arrow_schema` PyCapsule with the schema the consumer would
            ///         like. If it differs from `schema`, every batch is coerced to it as `schema=`
            ///         coerces them.
            ///
            /// Returns:
            ///     An `arrow_array_stream` PyCapsule.
            #[pyo3(signature = (requested_schema=None))]
            fn __arrow_c_stream__<'py>(
                &self,
                py: Python<'py>,
                requested_schema: Option<ArrowCapsule<'py>>,
            ) -> PyResult<ArrowCapsule<'py>> {
                self.state(py).export(py, requested_schema)
            }
        }
    };
}

batch_iterator!(
    /// Batched iterator over pyarrow RecordBatch objects for Parquet Datasets.
    "DatasetRecordBatchIterator",
    PyDatasetRecordBatchIterator,
    DatasetRecordBatchIterator
);
batch_iterator!(
    /// Batched iterator over pyarrow RecordBatch objects for Parquet Files.
    "FileRecordBatchIterator",
    PyFileRecordBatchIterator,
    FileRecordBatchIterator
);
