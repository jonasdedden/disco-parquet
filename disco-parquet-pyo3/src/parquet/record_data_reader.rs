use crate::errors::IntoPyResult;
use arrow::array::RecordBatch;
use arrow::pyarrow::PyArrowType;
use disco_parquet_core::parquet::record_data_reader::{
    DatasetRecordBatchIterator, FileRecordBatchIterator,
};
use pyo3::{PyRef, PyRefMut, PyResult, Python, pyclass, pymethods};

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

/// Batched iterator over pyarrow RecordBatch objects for Parquet Datasets.
#[pyclass(unsendable)]
#[pyo3(name = "DatasetRecordBatchIterator")]
pub struct PyDatasetRecordBatchIterator(pub DatasetRecordBatchIterator);

impl PyDatasetRecordBatchIterator {
    pub fn new(iterator: DatasetRecordBatchIterator) -> Self {
        Self(iterator)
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
    ) -> PyResult<Option<PyArrowType<RecordBatch>>> {
        // Release the GIL while the iterator blocks so that tokio worker threads
        // (which may need to acquire the GIL via pyo3-log) can make progress.
        let mut send_ptr = SendPtr {
            ptr: &raw mut slf.0,
        };
        // SAFETY: `slf` keeps the PyObject alive; `unsendable` prevents concurrent
        // Python-side access; `send_ptr` is only used within this closure.
        let result = py.detach(move || send_ptr.next());
        result
            .transpose()
            .into_py()
            .map(|maybe_batch| maybe_batch.map(PyArrowType))
    }
}

/// Batched iterator over pyarrow RecordBatch objects for Parquet Files.
#[pyclass(unsendable)]
#[pyo3(name = "FileRecordBatchIterator")]
pub struct PyFileRecordBatchIterator(pub FileRecordBatchIterator);

impl PyFileRecordBatchIterator {
    pub fn new(iterator: FileRecordBatchIterator) -> Self {
        Self(iterator)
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
    ) -> PyResult<Option<PyArrowType<RecordBatch>>> {
        // Release the GIL while the iterator blocks so that tokio worker threads
        // (which may need to acquire the GIL via pyo3-log) can make progress.
        let mut send_ptr = SendPtr {
            ptr: &raw mut slf.0,
        };
        // SAFETY: `slf` keeps the PyObject alive; `unsendable` prevents concurrent
        // Python-side access; `send_ptr` is only used within this closure.
        let result = py.detach(move || send_ptr.next());
        result
            .transpose()
            .into_py()
            .map(|maybe_batch| maybe_batch.map(PyArrowType))
    }
}
