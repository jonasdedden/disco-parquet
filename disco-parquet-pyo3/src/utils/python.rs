use crate::utils::pyarrow::PyArrow;
use arrow::array::RecordBatch;
use arrow::pyarrow::Table;
use disco_parquet_core::parquet::constants::DEFAULT_WRITER_VERSION;
use disco_parquet_core::parquet::metadata_reader::UseMetadataFileParam;
use log::warn;
use parquet::arrow::arrow_reader::RowSelectionPolicy;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterVersion};
use parquet::schema::types::ColumnPath;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::types::PyType;
// The `type_hint_*` macros recurse into themselves unqualified, so they have to be in scope by
// name; `type_hint_union!(..)` alone does not compile.
use pyo3::{Borrowed, Bound, FromPyObject, IntoPyObject, PyAny, PyErr, PyResult, pyclass};
use pyo3::{Python, pymethods};
#[cfg(feature = "experimental-inspect")]
use pyo3::{type_hint_identifier, type_hint_subscript, type_hint_union};
use std::str::FromStr;

/// Allowed compression schemes for Parquet.
///
/// Possible compression schemes are:
/// - uncompressed
/// - snappy
/// - gzip*
/// - lzo
/// - brotli*
/// - lz4
/// - zstd*
///
/// Note that there are compression schemes with need an additional "compression level". Those are
/// denoted with an asterix (gzip, brotli and zstd).
///
/// Possible compression level values are (including the interval end; default value in
/// parentheses):
/// - gzip: 0..10 (6)
/// - brotli: 0..11 (1)
/// - zstd: 1..22 (1)
#[pyclass]
#[pyo3(name = "Compression")]
pub struct PyCompression(pub Compression);

/// Python-visible name of `DEFAULT_COMPRESSION`.
///
/// Spelled out as a `const` because `Compression::to_string()` is not a `const fn`, and a
/// `#[pymodule_export] const` is the only way to get a module attribute into the generated type
/// stubs.
///
/// Drift from [`DEFAULT_COMPRESSION`](disco_parquet_core::parquet::constants::DEFAULT_COMPRESSION)
/// is caught by `tests/test_utils.py::test_concat`, which asserts that the codec recorded in a
/// file written with the default settings is the one this name resolves to.
pub const DEFAULT_COMPRESSION_NAME: &str = "SNAPPY";

// LZ4 is deprecated in the parquet standard in favour of LZ4_RAW.
// To make this clearer, the Python interface exposes "lz4" under the name "lz4_raw" and "lz4_raw"
// under the name "lz4". This is consistent with the PyArrow interface for compression, which even
// disallows using LZ4 entirely, and maps the name "LZ4" internally to the LZ4_RAW codec with no
// way to use the deprecated LZ4.
const PY_TO_RUST_CODECS: [(&str, Compression); 2] = [
    ("lz4_legacy", Compression::LZ4),
    ("lz4", Compression::LZ4_RAW),
];

#[pymethods]
impl PyCompression {
    #[new]
    #[pyo3(signature=(
        compression=None,
        compression_level=None,
    ))]
    fn try_new(compression: Option<&str>, compression_level: Option<usize>) -> PyResult<Self> {
        let compression_str = match compression {
            Some(compression) => match compression_level {
                Some(level) => format!("{compression}({level})"),
                None => compression.to_owned(),
            },
            None => "uncompressed".to_owned(),
        };
        compression_str
            .as_str()
            .try_into()
            .map_err(|err: ParquetError| PyValueError::new_err(err.to_string()))
    }

    /// Instantiate a Compression object from a string with or without compression level included.
    /// If the compression level is omitted for an algorithm that requires a compression level, the
    /// default level for that codec will be used.
    ///
    /// Args:
    ///     compression_str: String representing a compression codec and optional compression level
    ///
    /// Examples:
    ///     ```python
    ///     >>> Compression.from_string("gzip(2)")
    ///     Compression(gzip(2))
    ///     >>> Compression.from_string("gzip")
    ///     WARNING:No compression level supplied for 'gzip': choosing default level GzipLevel(6)
    ///     Compression(gzip(6))
    ///     >>> Compression.from_string("snappy")
    ///     Compression(snappy)
    ///     ```
    #[classmethod]
    fn from_string(_: &Bound<'_, PyType>, compression_str: &str) -> PyResult<Self> {
        compression_str
            .try_into()
            .map_err(|err: ParquetError| PyValueError::new_err(err.to_string()))
    }

    pub fn __str__(&self) -> String {
        format!(
            "{}{}",
            self.codec_to_string(),
            self.compression_level()
                .map_or("".to_owned(), |level| format!("({level})"))
        )
    }

    fn __repr__(&self) -> String {
        let compression_str = self.__str__();
        format!("Compression({compression_str})")
    }

    #[getter]
    pub fn compression(&self) -> String {
        self.codec_to_string()
    }

    #[getter]
    pub fn compression_level(&self) -> Option<u32> {
        self.level()
    }
}

impl PyCompression {
    fn codec_to_string(&self) -> String {
        let wrapped = self.0;
        match PY_TO_RUST_CODECS
            .iter()
            .find(|(_, rust_enum)| *rust_enum == wrapped)
            .map(|(py_name, _)| py_name)
        {
            Some(remapped_codec) => remapped_codec.to_string(),
            None => wrapped
                .to_string()
                .split('(')
                .next()
                .unwrap()
                .to_lowercase(),
        }
    }

    fn level(&self) -> Option<u32> {
        match self.0 {
            Compression::ZSTD(level) => Some(level.compression_level() as u32),
            Compression::GZIP(level) => Some(level.compression_level()),
            Compression::BROTLI(level) => Some(level.compression_level()),
            _ => None,
        }
    }
}

impl<'a, 'py> FromPyObject<'a, 'py> for PyCompression {
    type Error = PyErr;

    // A hand-rolled `FromPyObject` has to state its own type hint; the default is `Incomplete`,
    // which would erase every `compression=` argument in the generated stubs.
    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: pyo3::inspect::PyStaticExpr = type_hint_union!(
        <Self as pyo3::PyTypeInfo>::TYPE_HINT,
        type_hint_identifier!("builtins", "str")
    );

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
        if let Ok(compression) = obj.cast::<Self>() {
            Ok(Self(compression.borrow().0))
        } else if let Ok(compression_string) = obj.extract::<&str>() {
            Ok(compression_string
                .try_into()
                .map_err(|err: ParquetError| PyValueError::new_err(err.to_string()))?)
        } else {
            Err(PyTypeError::new_err(
                "Expected string or `Compression` object.",
            ))
        }
    }
}

impl TryFrom<&str> for PyCompression {
    type Error = ParquetError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        if let Some(remapped_codec) = PY_TO_RUST_CODECS
            .iter()
            .find(|(py_name, _)| *py_name == value)
            .map(|(_, rust_codec)| rust_codec)
        {
            return Ok(Self(*remapped_codec));
        }
        match value {
            "GZIP" | "gzip" => {
                warn!(
                    "No compression level supplied for 'gzip': choosing default level {:?}",
                    GzipLevel::default()
                );
                Ok(Self(Compression::GZIP(GzipLevel::default())))
            }
            "BROTLI" | "brotli" => {
                warn!(
                    "No compression level supplied for 'brotli': choosing default level {:?}",
                    BrotliLevel::default()
                );
                Ok(Self(Compression::BROTLI(BrotliLevel::default())))
            }
            "ZSTD" | "zstd" => {
                warn!(
                    "No compression level supplied for 'zstd': choosing default level {:?}",
                    ZstdLevel::default()
                );
                Ok(Self(Compression::ZSTD(ZstdLevel::default())))
            }
            _ => Ok(Self(Compression::from_str(value)?)),
        }
    }
}

#[pyclass]
#[pyo3(name = "ColumnPath")]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct PyColumnPath(pub ColumnPath);

impl<'a, 'py> FromPyObject<'a, 'py> for PyColumnPath {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: pyo3::inspect::PyStaticExpr = type_hint_union!(
        type_hint_identifier!("builtins", "str"),
        type_hint_subscript!(
            type_hint_identifier!("collections.abc", "Sequence"),
            type_hint_identifier!("builtins", "str")
        )
    );

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
        if let Ok(path) = obj.extract::<String>() {
            Ok(Self(path.into()))
        } else if let Ok(path) = obj.extract::<Vec<String>>() {
            Ok(Self(path.into()))
        } else {
            Err(PyTypeError::new_err(
                "Expected string or list of string input for column path.",
            ))
        }
    }
}

#[pymethods]
impl PyColumnPath {
    // Taking `Self` rather than `&Bound<PyAny>` so the constructor picks up the `INPUT_TYPE`
    // declared on the `FromPyObject` impl above; a `&Bound<PyAny>` argument is `Any` in the stubs.
    #[new]
    fn try_new(path: Self) -> Self {
        path
    }

    pub fn __str__(&self) -> String {
        self.0.string()
    }

    fn __repr__(&self) -> String {
        let path_str = self
            .0
            .parts()
            .iter()
            .map(|part| format!("'{part}'"))
            .collect::<Vec<String>>()
            .join(",");
        format!("ColumnPath([{path_str}])")
    }
}

/// Enum for setting which statistics (max/min/...) shall be computed for predicate pushdown
///
/// Variants:
/// - NONE: Compute no statistics.
/// - CHUNK: Compute column chunk-level statistics but not page-level.
///         Setting this option will store one set of statistics for each relevant
///         column for each row group. The more row groups written, the more
///         statistics will be stored.
/// - PAGE: Compute page-level and column chunk-level statistics.
///         Setting this option will store one set of statistics for each relevant
///         column for each page and row group. The more row groups and the more
///         pages written, the more statistics will be stored.
#[pyclass(rename_all = "UPPERCASE", from_py_object)]
#[pyo3(name = "EnabledStatistics")]
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PyEnabledStatistics {
    None,
    Chunk,
    Page,
}

impl From<PyEnabledStatistics> for EnabledStatistics {
    fn from(val: PyEnabledStatistics) -> Self {
        match val {
            PyEnabledStatistics::None => Self::None,
            PyEnabledStatistics::Chunk => Self::Chunk,
            PyEnabledStatistics::Page => Self::Page,
        }
    }
}

#[derive(FromPyObject)]
pub enum PyUseMetadataFileParam {
    PathLike(String),
    Bool(bool),
}

impl From<PyUseMetadataFileParam> for UseMetadataFileParam {
    fn from(val: PyUseMetadataFileParam) -> Self {
        match val {
            PyUseMetadataFileParam::PathLike(path) => Self::PathLike(path),
            PyUseMetadataFileParam::Bool(b) => Self::Bool(b),
        }
    }
}

pub enum PyRowGroupReadResult {
    Single(PyArrow<RecordBatch>),
    Chunks(PyArrow<Table>),
}

impl<'py> IntoPyObject<'py> for PyRowGroupReadResult {
    type Target = PyAny;

    type Output = Bound<'py, Self::Target>;

    type Error = PyErr;

    // A union rather than the two `@overload`s the hand-written stub uses: introspection has no way
    // to express that `table_batch_size` is what discriminates the two.
    #[cfg(feature = "experimental-inspect")]
    const OUTPUT_TYPE: pyo3::inspect::PyStaticExpr = type_hint_union!(
        <PyArrow<RecordBatch> as IntoPyObject<'py>>::OUTPUT_TYPE,
        <PyArrow<Table> as IntoPyObject<'py>>::OUTPUT_TYPE
    );

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, PyErr> {
        match self {
            Self::Single(batch) => batch.into_pyobject(py),
            Self::Chunks(chunks) => chunks.into_pyobject(py),
        }
    }
}

#[pyclass(name = "WriterVersion", rename_all = "UPPERCASE", from_py_object)]
#[derive(Clone)]
pub enum PyWriterVersion {
    /// Parquet format version 1.0
    V1_0,
    /// Parquet format version 2.0
    V2_0,
}

#[pymethods]
impl PyWriterVersion {
    #[staticmethod]
    fn default() -> Self {
        DEFAULT_WRITER_VERSION.into()
    }
}

impl PyWriterVersion {
    /// `const` equivalent of `Self::from(DEFAULT_WRITER_VERSION)`.
    ///
    /// `From` cannot be `const`, and the module-level `DEFAULT_WRITER_VERSION` has to be a
    /// `#[pymodule_export] const` for PyO3's introspection to describe it in the generated type
    /// stubs. Going through here rather than naming a variant directly keeps the exported value
    /// tied to the core constant.
    pub const fn from_core_default() -> Self {
        match DEFAULT_WRITER_VERSION {
            WriterVersion::PARQUET_1_0 => Self::V1_0,
            WriterVersion::PARQUET_2_0 => Self::V2_0,
        }
    }
}

impl From<PyWriterVersion> for WriterVersion {
    fn from(value: PyWriterVersion) -> Self {
        match value {
            PyWriterVersion::V1_0 => Self::PARQUET_1_0,
            PyWriterVersion::V2_0 => Self::PARQUET_2_0,
        }
    }
}

impl From<WriterVersion> for PyWriterVersion {
    fn from(value: WriterVersion) -> Self {
        match value {
            WriterVersion::PARQUET_1_0 => Self::V1_0,
            WriterVersion::PARQUET_2_0 => Self::V2_0,
        }
    }
}

/// Describes the policy for reading page indexes
#[pyclass(name = "PageIndexPolicy", rename_all = "UPPERCASE", from_py_object)]
#[derive(Clone)]
pub enum PyPageIndexPolicy {
    /// Do not read the page index.
    Skip,
    /// Read the page index if it exists, otherwise do not error.
    Optional,
    /// Require the page index to exist, and error if it does not.
    Required,
}

impl From<PyPageIndexPolicy> for PageIndexPolicy {
    fn from(value: PyPageIndexPolicy) -> Self {
        match value {
            PyPageIndexPolicy::Skip => Self::Skip,
            PyPageIndexPolicy::Optional => Self::Optional,
            PyPageIndexPolicy::Required => Self::Required,
        }
    }
}

/// Policy for picking a strategy to materialise [`RowSelection`] during execution.
///
/// Note that this is a user-provided preference, and the actual strategy used
/// may differ based on safety considerations (e.g. page skipping).
#[pyclass(name = "RowSelectionPolicy", rename_all = "UPPERCASE", from_py_object)]
#[derive(Clone)]
pub enum PyRowSelectionPolicy {
    /// Use a queue of [`RowSelector`] values
    Selectors,
    /// Use a boolean mask to materialise the selection
    Mask,
}

impl From<PyRowSelectionPolicy> for RowSelectionPolicy {
    fn from(value: PyRowSelectionPolicy) -> Self {
        match value {
            PyRowSelectionPolicy::Selectors => Self::Selectors,
            PyRowSelectionPolicy::Mask => Self::Mask,
        }
    }
}
