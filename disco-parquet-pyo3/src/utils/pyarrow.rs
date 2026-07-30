//! A local stand-in for [`arrow::pyarrow::PyArrowType`] that widens its Python input hints.
//!
//! With arrow-rs [#10492](https://github.com/apache/arrow-rs/pull/10492), `PyArrowType` already
//! carries `INPUT_TYPE`/`OUTPUT_TYPE`, so the bulk of what this module used to do — naming the
//! pyarrow class for every arrow-rs type — is gone. What arrow-rs deliberately does *not* do is
//! name the PyCapsule protocols: those are duck-typed and neither pyarrow nor typeshed defines a
//! `Protocol` for them, so upstream declines to point at one.
//!
//! This crate does define them, in `python/disco/parquet/protocols.py`, and they are the honest
//! description of what these conversions accept. So the only thing left here is to widen the
//! *input* side to `pyarrow.Schema | ArrowSchemaExportable` and friends. The output side is
//! forwarded from arrow-rs unchanged.

use arrow::array::{ArrayData, RecordBatch};
use arrow::datatypes::{Field, Schema};
use arrow::pyarrow::{FromPyArrow, IntoPyArrow, Table};
#[cfg(feature = "experimental-inspect")]
use pyo3::inspect::PyStaticExpr;
use pyo3::{Borrowed, Bound, FromPyObject, IntoPyObject, PyAny, PyErr, PyResult, Python};
#[cfg(feature = "experimental-inspect")]
use pyo3::{type_hint_identifier, type_hint_union};

/// The PyCapsule protocol an arrow-rs type is also accepted from, on top of its pyarrow class.
pub trait ArrowPyProtocol {
    /// Name of the `Protocol` in `disco.parquet.protocols` that describes the capsule interface
    /// `arrow-pyarrow` prefers over the pyarrow-specific import path.
    #[cfg(feature = "experimental-inspect")]
    const PROTOCOL: PyStaticExpr;
}

/// Implements [`ArrowPyProtocol`] for an arrow-rs type.
macro_rules! arrow_py_protocol {
    ($rust:ty, $protocol:literal) => {
        impl ArrowPyProtocol for $rust {
            #[cfg(feature = "experimental-inspect")]
            const PROTOCOL: PyStaticExpr =
                type_hint_identifier!("disco.parquet.protocols", $protocol);
        }
    };
}

arrow_py_protocol!(Schema, "ArrowSchemaExportable");
arrow_py_protocol!(Field, "ArrowSchemaExportable");
arrow_py_protocol!(RecordBatch, "ArrowArrayExportable");
arrow_py_protocol!(ArrayData, "ArrowArrayExportable");
arrow_py_protocol!(Table, "ArrowStreamExportable");

/// Newtype around an arrow-rs value that converts to and from Python exactly as
/// [`arrow::pyarrow::PyArrowType`] does, but advertises the capsule protocols on input.
#[derive(Debug)]
pub struct PyArrow<T>(pub T);

impl<T> From<T> for PyArrow<T> {
    fn from(value: T) -> Self {
        Self(value)
    }
}

impl<'a, 'py, T: FromPyArrow + ArrowPyProtocol> FromPyObject<'a, 'py> for PyArrow<T> {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: PyStaticExpr = type_hint_union!(
        <T as FromPyArrow>::INPUT_TYPE,
        <T as ArrowPyProtocol>::PROTOCOL
    );

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        Ok(Self(T::from_pyarrow_bound(&obj)?))
    }
}

impl<'py, T: IntoPyArrow> IntoPyObject<'py> for PyArrow<T> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const OUTPUT_TYPE: PyStaticExpr = <T as IntoPyArrow>::OUTPUT_TYPE;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        self.0.into_pyarrow(py)
    }
}
