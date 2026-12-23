//! A local stand-in for [`arrow::pyarrow::PyArrowType`] that states its Python types precisely.
//!
//! arrow-rs puts `INPUT_TYPE`/`OUTPUT_TYPE` on its pyarrow conversions, and this forwards them, with
//! three corrections:
//!
//! - **Input also accepts the PyCapsule protocols.** `from_pyarrow_bound` prefers
//!   `__arrow_c_schema__` / `__arrow_c_array__` / `__arrow_c_stream__` over the pyarrow-specific
//!   path, so any object exporting them works. arrow-rs names only the pyarrow class, because
//!   neither pyarrow nor typeshed defines a `Protocol` for the capsule interface to point at. This
//!   crate does, in `python/disco/parquet/protocols.py`.
//! - **`pyarrow.Array` is parametrized.** arrow-rs names it bare, but in `pyarrow-stubs` it is
//!   `Generic` over a type variable without a default, so a bare `Array` fails `mypy --strict`
//!   (`disallow_any_generics`). This writes `Array[Scalar[DataType]]`, the widest type that is
//!   still checked, and exactly what a bare `Array` would mean if `pyarrow-stubs` gave the type
//!   variable a default the way it already does for `Field`. Once it does, this override goes.
//! - **Batches and tables cross in as few calls as possible.** Each call into pyarrow that releases
//!   the GIL waits for it afterwards, up to 5 ms if another Python thread is busy. arrow-rs wraps
//!   every batch, also those of a table, in a stream of its own, which takes two such calls.

use crate::errors::IntoPyResult;
use arrow::array::{
    Array, ArrayData, RecordBatch, RecordBatchIterator, RecordBatchReader, StructArray,
};
use arrow::datatypes::{Field, Schema};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow::pyarrow::{FromPyArrow, IntoPyArrow, Table};
use disco_parquet_core::errors::DiscoParquetError;
#[cfg(feature = "experimental-inspect")]
use pyo3::inspect::PyStaticExpr;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyAnyMethods, PyType};
use pyo3::{
    Borrowed, Bound, FromPyObject, IntoPyObject, Py, PyAny, PyErr, PyResult, Python, intern,
};

#[cfg(feature = "experimental-inspect")]
use pyo3::{type_hint_identifier, type_hint_subscript, type_hint_union};

/// The Python types an arrow-rs type converts from and to.
pub trait ArrowPyType: FromPyArrow + IntoPyArrow {
    /// Convert to the pyarrow object.
    fn export(self, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        self.into_pyarrow(py)
    }

    /// The pyarrow type accepted on input. Defaults to what arrow-rs says.
    #[cfg(feature = "experimental-inspect")]
    const PYARROW_INPUT: PyStaticExpr = <Self as FromPyArrow>::INPUT_TYPE;
    /// The pyarrow type produced on output. Defaults to what arrow-rs says.
    #[cfg(feature = "experimental-inspect")]
    const PYARROW_OUTPUT: PyStaticExpr = <Self as IntoPyArrow>::OUTPUT_TYPE;
    /// The `Protocol` in `disco.parquet.protocols` describing the PyCapsule interface that is
    /// accepted on input as well.
    #[cfg(feature = "experimental-inspect")]
    const PROTOCOL: PyStaticExpr;
}

#[cfg(feature = "experimental-inspect")]
macro_rules! protocol {
    ($name:literal) => {
        type_hint_identifier!("disco.parquet.protocols", $name)
    };
}

impl ArrowPyType for Schema {
    #[cfg(feature = "experimental-inspect")]
    const PROTOCOL: PyStaticExpr = protocol!("ArrowSchemaExportable");
}

impl ArrowPyType for Field {
    #[cfg(feature = "experimental-inspect")]
    const PROTOCOL: PyStaticExpr = protocol!("ArrowSchemaExportable");
}

impl ArrowPyType for RecordBatch {
    fn export(self, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        static CLASS: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        let mut schema = FFI_ArrowSchema::try_from(self.schema_ref().as_ref())
            .map_err(DiscoParquetError::from)
            .into_py()?;
        let mut array = FFI_ArrowArray::new(&StructArray::from(self).into_data());
        // pyarrow moves both out of these structs, which then have nothing left to release.
        CLASS.import(py, "pyarrow", "RecordBatch")?.call_method1(
            intern!(py, "_import_from_c"),
            (&raw mut array as usize, &raw mut schema as usize),
        )
    }

    #[cfg(feature = "experimental-inspect")]
    const PROTOCOL: PyStaticExpr = protocol!("ArrowArrayExportable");
}

impl ArrowPyType for Table {
    fn export(self, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        let (batches, schema) = self.into_inner();
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            batches.into_iter().map(Ok),
            schema,
        ));
        reader
            .into_pyarrow(py)?
            .call_method0(intern!(py, "read_all"))
    }

    #[cfg(feature = "experimental-inspect")]
    const PROTOCOL: PyStaticExpr = protocol!("ArrowStreamExportable");
}

/// `pyarrow.Array[pyarrow.Scalar[pyarrow.DataType]]`, see the module documentation.
#[cfg(feature = "experimental-inspect")]
const PYARROW_ARRAY: PyStaticExpr = type_hint_subscript!(
    type_hint_identifier!("pyarrow", "Array"),
    type_hint_subscript!(
        type_hint_identifier!("pyarrow", "Scalar"),
        type_hint_identifier!("pyarrow", "DataType")
    )
);

impl ArrowPyType for ArrayData {
    #[cfg(feature = "experimental-inspect")]
    const PYARROW_INPUT: PyStaticExpr = PYARROW_ARRAY;
    #[cfg(feature = "experimental-inspect")]
    const PYARROW_OUTPUT: PyStaticExpr = PYARROW_ARRAY;
    #[cfg(feature = "experimental-inspect")]
    const PROTOCOL: PyStaticExpr = protocol!("ArrowArrayExportable");
}

/// Newtype around an arrow-rs value that converts to and from Python exactly as
/// [`arrow::pyarrow::PyArrowType`] does, but with the Python types from [`ArrowPyType`].
#[derive(Debug)]
pub struct PyArrow<T>(pub T);

impl<T> From<T> for PyArrow<T> {
    fn from(value: T) -> Self {
        Self(value)
    }
}

impl<'a, 'py, T: ArrowPyType> FromPyObject<'a, 'py> for PyArrow<T> {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: PyStaticExpr = type_hint_union!(
        <T as ArrowPyType>::PYARROW_INPUT,
        <T as ArrowPyType>::PROTOCOL
    );

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        Ok(Self(T::from_pyarrow_bound(&obj)?))
    }
}

impl<'py, T: ArrowPyType> IntoPyObject<'py> for PyArrow<T> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const OUTPUT_TYPE: PyStaticExpr = <T as ArrowPyType>::PYARROW_OUTPUT;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        self.0.export(py)
    }
}
