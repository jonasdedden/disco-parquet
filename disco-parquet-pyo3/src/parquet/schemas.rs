use crate::errors::IntoPyResult;
use crate::utils::pyarrow::PyArrow;
use arrow::array::{ArrayData, RecordBatch, make_array};
use arrow::datatypes::{Field, Schema};
use disco_parquet_core::parquet::schemas::{
    coerce_array_recursive, coerce_record_batch_to_explicit_schema,
};
use pyo3::{PyResult, pyfunction};

/// Cast a single RecordBatch to conform to the given target schema.
///
/// This requires the data in the RecordBatch to contain only columns which exist as, or can be
/// upcast to, columns in the target schema. Structs and list or map types will also recursively be
/// coerced.
///
/// This function should support a bit more casts than `pyarrow.RecordBatch.cast`.
#[pyfunction]
pub fn cast_record_batch(
    record_batch: PyArrow<RecordBatch>,
    schema: PyArrow<Schema>,
) -> PyResult<PyArrow<RecordBatch>> {
    coerce_record_batch_to_explicit_schema(&record_batch.0, &schema.0)
        .into_py()
        .map(PyArrow)
}

/// Cast a single Array to conform to the given target field.
///
/// This requires the data in the Array to contain only data which can be upcast to the target
/// field. Structs and list or map types will also recursively be coerced.
///
/// This function should support a bit more casts than `pyarrow.RecordBatch.cast`.
#[pyfunction]
pub fn cast_array(
    array: PyArrow<ArrayData>,
    field: PyArrow<Field>,
) -> PyResult<PyArrow<ArrayData>> {
    coerce_array_recursive(&make_array(array.0), &field.0)
        .into_py()
        .map(|array_ref| PyArrow(array_ref.to_data()))
}
