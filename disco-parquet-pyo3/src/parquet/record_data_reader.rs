use crate::errors::IntoPyResult;
use crate::utils::pyarrow::PyArrow;
use arrow::array::RecordBatch;
use disco_parquet_core::errors::DiscoParquetError;
use disco_parquet_core::parquet::record_data_reader::{
    DatasetRecordBatchIterator, FileRecordBatchIterator,
};
use pyo3::pyclass::boolean_struct::False;
use pyo3::{PyClass, PyRef, PyRefMut, PyResult, Python, pyclass, pymethods};

/// Opaque wrapper that makes a `*mut T` iterator pointer `Send`.
///
/// Use this ONLY if the following are guaranteed:
/// 1. **Lifetime**: the pointee must outlive any use of this wrapper — typically
///    enforced by holding a live `PyRefMut` borrow guard on the stack, which prevents
///    the Python object (and its inner Rust data) from being dropped or re-borrowed.
/// 2. **Single-threaded use**: the pointer must only be dereferenced on the originating
///    OS thread.  The `#[pyclass(unsendable)]` attribute on the enclosing iterator type
///    enforces this at the Python boundary, but callers must not circumvent it.
struct SendPtr<T> {
    ptr: *mut T,
}

unsafe impl<T> Send for SendPtr<T> {}

impl<T: Iterator> SendPtr<T> {
    fn next(&mut self) -> Option<T::Item> {
        unsafe { (*self.ptr).next() }
    }
}

/// Advance a wrapped Rust iterator with the GIL released, yielding the next pyarrow RecordBatch.
///
/// The GIL is dropped for the duration of the (blocking) pull so that tokio worker threads, which
/// may need to acquire it via pyo3-log, can make progress.
///
/// Shared by both iterator wrappers below, which differ only in the type they wrap.
fn next_batch<T>(
    slf: &mut PyRefMut<'_, T>,
    py: Python<'_>,
) -> PyResult<Option<PyArrow<RecordBatch>>>
where
    T: WrapsBatchIterator + PyClass<Frozen = False>,
{
    let mut send_ptr = SendPtr {
        ptr: slf.inner_mut(),
    };
    // SAFETY: `slf` holds a live borrow guard, keeping the Python object and the iterator inside it
    // alive for this call; `unsendable` on the pyclass prevents concurrent access from another
    // thread; and `send_ptr` never escapes the closure.
    let result = py.detach(move || send_ptr.next());
    result
        .transpose()
        .into_py()
        .map(|maybe_batch| maybe_batch.map(PyArrow))
}

/// A `#[pyclass]` wrapper around a Rust iterator of record batches.
trait WrapsBatchIterator: Sized {
    type Iter: Iterator<Item = Result<RecordBatch, DiscoParquetError>>;

    fn inner_mut(&mut self) -> *mut Self::Iter;
}

/// Batched iterator over pyarrow RecordBatch objects for Parquet Datasets.
#[pyclass(unsendable, module = "disco.parquet")]
#[pyo3(name = "DatasetRecordBatchIterator")]
pub struct PyDatasetRecordBatchIterator(pub DatasetRecordBatchIterator);

impl PyDatasetRecordBatchIterator {
    pub fn new(iterator: DatasetRecordBatchIterator) -> Self {
        Self(iterator)
    }
}

impl WrapsBatchIterator for PyDatasetRecordBatchIterator {
    type Iter = DatasetRecordBatchIterator;

    fn inner_mut(&mut self) -> *mut Self::Iter {
        &raw mut self.0
    }
}

#[pymethods]
impl PyDatasetRecordBatchIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(
        mut slf: PyRefMut<'_, Self>,
        py: Python<'_>,
    ) -> PyResult<Option<PyArrow<RecordBatch>>> {
        next_batch(&mut slf, py)
    }
}

/// Batched iterator over pyarrow RecordBatch objects for Parquet Files.
#[pyclass(unsendable, module = "disco.parquet")]
#[pyo3(name = "FileRecordBatchIterator")]
pub struct PyFileRecordBatchIterator(pub FileRecordBatchIterator);

impl PyFileRecordBatchIterator {
    pub fn new(iterator: FileRecordBatchIterator) -> Self {
        Self(iterator)
    }
}

impl WrapsBatchIterator for PyFileRecordBatchIterator {
    type Iter = FileRecordBatchIterator;

    fn inner_mut(&mut self) -> *mut Self::Iter {
        &raw mut self.0
    }
}

#[pymethods]
impl PyFileRecordBatchIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(
        mut slf: PyRefMut<'_, Self>,
        py: Python<'_>,
    ) -> PyResult<Option<PyArrow<RecordBatch>>> {
        next_batch(&mut slf, py)
    }
}
