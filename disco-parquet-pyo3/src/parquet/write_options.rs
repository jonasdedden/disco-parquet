//! The options the writers take: compression, statistics, format version and column paths.

use disco_parquet_core::parquet::constants::DEFAULT_WRITER_VERSION;
use log::warn;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::properties::{EnabledStatistics, WriterVersion};
use parquet::schema::types::ColumnPath;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::types::PyType;
// The `type_hint_*` macros recurse into themselves unqualified, so they have to be in scope by
// name; `type_hint_union!(..)` alone does not compile.
use pyo3::pymethods;
use pyo3::{Borrowed, Bound, FromPyObject, PyAny, PyErr, PyResult, pyclass};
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
#[pyclass(module = "disco.parquet")]
#[pyo3(name = "Compression")]
pub struct PyCompression(pub Compression);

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
        let name = self.compression();
        match self.compression_level() {
            Some(level) => format!("{name}({level})"),
            None => name.to_owned(),
        }
    }

    fn __repr__(&self) -> String {
        let compression_str = self.__str__();
        format!("Compression({compression_str})")
    }

    #[getter]
    pub fn compression(&self) -> &'static str {
        match self.0 {
            Compression::UNCOMPRESSED => "uncompressed",
            Compression::SNAPPY => "snappy",
            Compression::GZIP(_) => "gzip",
            Compression::LZO => "lzo",
            Compression::BROTLI(_) => "brotli",
            Compression::ZSTD(_) => "zstd",
            // Like PyArrow, "lz4" means LZ4_RAW, not the deprecated Hadoop framing.
            Compression::LZ4_RAW => "lz4",
            Compression::LZ4 => "lz4_legacy",
        }
    }

    #[getter]
    pub fn compression_level(&self) -> Option<u32> {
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
        match value {
            "lz4_legacy" => Ok(Self(Compression::LZ4)),
            "lz4" => Ok(Self(Compression::LZ4_RAW)),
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

/// A `column_compression` key: a column name, or the path to a nested column as a sequence of
/// names. Only ever extracted from Python, never handed back to it, so it is not a Python class.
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
#[pyclass(rename_all = "UPPERCASE", from_py_object, module = "disco.parquet")]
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

#[pyclass(
    name = "WriterVersion",
    rename_all = "UPPERCASE",
    from_py_object,
    module = "disco.parquet"
)]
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
