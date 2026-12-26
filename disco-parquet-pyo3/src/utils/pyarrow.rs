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
    Array, ArrayData, ArrayRef, RecordBatch, RecordBatchIterator, RecordBatchReader, StructArray,
};
use arrow::datatypes::{Field, Schema, SchemaRef};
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
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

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
        let mut schema = FFI_ArrowSchema::try_from(self.schema_ref().as_ref())
            .map_err(DiscoParquetError::from)
            .into_py()?;
        // pyarrow moves the schema out too.
        import_batch(py, self, &raw mut schema as usize)
    }

    #[cfg(feature = "experimental-inspect")]
    const PROTOCOL: PyStaticExpr = protocol!("ArrowArrayExportable");
}

/// How long an import waits at least if another thread has the GIL.
const BUSY: Duration = Duration::from_millis(1);

/// Tells whether the current thread waits for the GIL, as opposed to works: importing thousands of
/// columns takes as long.
struct Waiting {
    start: Instant,
    worked: Duration,
}

impl Waiting {
    fn start() -> Self {
        Self {
            start: Instant::now(),
            worked: thread_time(),
        }
    }

    /// Whether it mostly waited since the start. While it works, it also waits a bit for the system,
    /// such as for memory.
    fn busy(&self) -> bool {
        let worked = thread_time().saturating_sub(self.worked);
        let waited = self.start.elapsed().saturating_sub(worked);
        waited >= BUSY.max(worked)
    }
}

/// The CPU time of the current thread.
#[cfg(unix)]
fn thread_time() -> Duration {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `time` is valid for writes. It stays zero if there is no such clock.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &raw mut time) };
    let seconds = Duration::from_secs(time.tv_sec.try_into().unwrap_or_default());
    seconds + Duration::from_nanos(time.tv_nsec.try_into().unwrap_or_default())
}

/// Not known precisely enough, so that all time counts as waited.
#[cfg(not(unix))]
fn thread_time() -> Duration {
    Duration::ZERO
}

/// A `pyarrow.RecordBatch`.
pub struct ExportedBatch(Py<PyAny>);

impl<'py> IntoPyObject<'py> for ExportedBatch {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = Infallible;

    #[cfg(feature = "experimental-inspect")]
    const OUTPUT_TYPE: PyStaticExpr = <RecordBatch as ArrowPyType>::PYARROW_OUTPUT;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        Ok(self.0.into_bound(py))
    }
}

/// Hands the batches of a stream to pyarrow.
#[derive(Default)]
pub struct BatchExporter {
    /// The schema of the last batches, and what pyarrow made of it.
    schema: Option<(SchemaRef, Py<PyAny>)>,
    /// Whether the last import had to wait for the GIL, so that it pays to import several batches
    /// at once.
    pub busy: bool,
}

impl BatchExporter {
    /// `batches` as `pyarrow.RecordBatch`es, or only the first of them that have the same schema and
    /// length.
    ///
    /// Importing one releases the GIL, and getting that back can take 5 ms if another Python thread
    /// is busy. So this imports them all at once, as the columns of one batch, and takes that apart,
    /// which is mostly too fast for another thread to get the GIL. The memory of all is freed with
    /// the last one.
    pub fn export(
        &mut self,
        py: Python<'_>,
        batches: &[&RecordBatch],
    ) -> PyResult<Vec<ExportedBatch>> {
        let Some(&first) = batches.first() else {
            return Ok(Vec::new());
        };
        let schema = match &self.schema {
            Some((schema, exported)) if schema == first.schema_ref() => exported.bind(py).clone(),
            _ => {
                let exported = first.schema_ref().as_ref().clone().into_pyarrow(py)?;
                self.schema = Some((first.schema(), exported.clone().unbind()));
                exported
            }
        };
        let alike = |batch: &&&RecordBatch| {
            batch.num_rows() == first.num_rows() && batch.schema_ref() == first.schema_ref()
        };
        let count = match first.num_columns() {
            // The parts would not know their length.
            0 => 1,
            _ => batches.iter().take_while(alike).count(),
        };
        let waiting = Waiting::start();
        if count == 1 {
            let batch = import_batch(py, first.clone(), &schema)?;
            self.busy = waiting.busy();
            return Ok(vec![ExportedBatch(batch.unbind())]);
        }
        let parts = batches[..count].iter().map(|&batch| {
            let part: ArrayRef = Arc::new(StructArray::from(batch.clone()));
            ("", part)
        });
        let joined = RecordBatch::try_from_iter(parts)
            .map_err(DiscoParquetError::from)
            .into_py()?
            .export(py)?;
        self.busy = waiting.busy();
        let class = joined.get_type();
        (0..count)
            .map(|index| {
                let part = joined.call_method1(intern!(py, "column"), (index,))?;
                let columns = (0..first.num_columns())
                    .map(|column| part.call_method1(intern!(py, "field"), (column,)))
                    .collect::<PyResult<Vec<_>>>()?;
                let columns = (columns, py.None(), &schema);
                let batch = class.call_method1(intern!(py, "from_arrays"), columns)?;
                Ok(ExportedBatch(batch.unbind()))
            })
            .collect()
    }
}

/// Import `batch` with its schema as a `pyarrow.Schema` or the address of an [`FFI_ArrowSchema`].
fn import_batch<'py>(
    py: Python<'py>,
    batch: RecordBatch,
    schema: impl IntoPyObject<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    static CLASS: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).into_data());
    // pyarrow moves the array out of the struct, which then has nothing left to release.
    CLASS.import(py, "pyarrow", "RecordBatch")?.call_method1(
        intern!(py, "_import_from_c"),
        (&raw mut array as usize, schema),
    )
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
