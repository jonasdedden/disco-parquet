//! A local stand-in for [`arrow::pyarrow::PyArrowType`] that carries Python type hints.
//!
//! `PyArrowType` implements `FromPyObject`/`IntoPyObject` but leaves their `INPUT_TYPE` and
//! `OUTPUT_TYPE` associated constants at their default, `_typeshed.Incomplete`. Since every value
//! this extension exchanges with Python goes through it, that alone erases the entire public API to
//! `Any` in a generated stub file. The constants cannot be filled in from here — both the trait and
//! the type are foreign, so the orphan rule forbids it — hence this newtype.
//!
//! It is a shim. The real fix belongs in `arrow-pyarrow`; see
//! `docs/experimental-inspect-evaluation.md`.

use arrow::array::{ArrayData, RecordBatch};
use arrow::datatypes::{Field, Schema};
use arrow::pyarrow::{FromPyArrow, IntoPyArrow, Table};
#[cfg(feature = "experimental-inspect")]
use pyo3::inspect::PyStaticExpr;
use pyo3::{Borrowed, Bound, FromPyObject, IntoPyObject, PyAny, PyErr, PyResult, Python};
#[cfg(feature = "experimental-inspect")]
use pyo3::{type_hint_identifier, type_hint_union};

/// The Python types an arrow-rs type is accepted as, and produced as.
///
/// These differ: `Schema` is *returned* as a `pyarrow.Schema`, but is *accepted* from anything
/// exposing `__arrow_c_schema__`, which `arrow-pyarrow` prefers over the pyarrow-specific path.
pub trait ArrowPyType {
    /// Python type accepted when converting from Python.
    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: PyStaticExpr;
    /// Python type produced when converting to Python.
    #[cfg(feature = "experimental-inspect")]
    const OUTPUT_TYPE: PyStaticExpr;
}

/// Implements [`ArrowPyType`] for an arrow-rs type, given the pyarrow class it maps to and the
/// PyCapsule protocol that is also accepted on input.
macro_rules! arrow_py_type {
    ($rust:ty, $pyarrow:literal, $protocol:literal) => {
        impl ArrowPyType for $rust {
            #[cfg(feature = "experimental-inspect")]
            const INPUT_TYPE: PyStaticExpr = type_hint_union!(
                type_hint_identifier!("pyarrow", $pyarrow),
                type_hint_identifier!("disco.parquet.protocols", $protocol)
            );
            #[cfg(feature = "experimental-inspect")]
            const OUTPUT_TYPE: PyStaticExpr = type_hint_identifier!("pyarrow", $pyarrow);
        }
    };
}

arrow_py_type!(Schema, "Schema", "ArrowSchemaExportable");
arrow_py_type!(Field, "Field", "ArrowSchemaExportable");
arrow_py_type!(RecordBatch, "RecordBatch", "ArrowArrayExportable");
arrow_py_type!(ArrayData, "Array", "ArrowArrayExportable");
arrow_py_type!(Table, "Table", "ArrowStreamExportable");

/// Newtype around an arrow-rs value that converts to and from Python exactly as
/// [`arrow::pyarrow::PyArrowType`] does, but with the Python type recorded for introspection.
#[derive(Debug)]
pub struct PyArrow<T>(pub T);

impl<T> From<T> for PyArrow<T> {
    fn from(value: T) -> Self {
        Self(value)
    }
}

impl<'a, 'py, T: FromPyArrow + ArrowPyType> FromPyObject<'a, 'py> for PyArrow<T> {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: PyStaticExpr = <T as ArrowPyType>::INPUT_TYPE;

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        Ok(Self(T::from_pyarrow_bound(&obj)?))
    }
}

impl<'py, T: IntoPyArrow + ArrowPyType> IntoPyObject<'py> for PyArrow<T> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const OUTPUT_TYPE: PyStaticExpr = <T as ArrowPyType>::OUTPUT_TYPE;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        self.0.into_pyarrow(py)
    }
}
