//! The `filters=` argument of the readers: pyarrow's list-of-tuples (DNF) filter format.

use disco_parquet_core::parquet::filters::{FilterExpr, FilterOp, FilterPredicate, FilterValue};
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    IntoPyDict, PyBool, PyByteArray, PyBytes, PyFloat, PyInt, PyList, PyString, PyTuple,
};
use pyo3::{Borrowed, FromPyObject, PyErr};
#[cfg(feature = "experimental-inspect")]
use pyo3::{type_hint_identifier, type_hint_subscript, type_hint_union};

/// `datetime.date(1970, 1, 1).toordinal()`.
const UNIX_EPOCH_ORDINAL: i64 = 719_163;

/// A parsed `filters=` argument.
pub struct PyFilters(pub FilterExpr);

impl<'a, 'py> FromPyObject<'a, 'py> for PyFilters {
    type Error = PyErr;

    // `Sequence[tuple[str, str, Any]] | Sequence[Sequence[tuple[str, str, Any]]]`
    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: pyo3::inspect::PyStaticExpr = type_hint_union!(
        type_hint_subscript!(
            type_hint_identifier!("collections.abc", "Sequence"),
            type_hint_subscript!(
                type_hint_identifier!("builtins", "tuple"),
                type_hint_identifier!("builtins", "str"),
                type_hint_identifier!("builtins", "str"),
                type_hint_identifier!("typing", "Any")
            )
        ),
        type_hint_subscript!(
            type_hint_identifier!("collections.abc", "Sequence"),
            type_hint_subscript!(
                type_hint_identifier!("collections.abc", "Sequence"),
                type_hint_subscript!(
                    type_hint_identifier!("builtins", "tuple"),
                    type_hint_identifier!("builtins", "str"),
                    type_hint_identifier!("builtins", "str"),
                    type_hint_identifier!("typing", "Any")
                )
            )
        )
    );

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
        parse_filters(&obj).map(Self)
    }
}

/// Whether `obj` is a `list` or `tuple`, the containers pyarrow's filter format is built from.
fn is_sequence(obj: &Bound<'_, PyAny>) -> bool {
    obj.is_instance_of::<PyList>() || obj.is_instance_of::<PyTuple>()
}

fn malformed() -> PyErr {
    PyValueError::new_err(
        "Malformed filters: expected a non-empty list of (column, op, value) tuples, or a \
         non-empty list of such lists",
    )
}

fn parse_filters(obj: &Bound<'_, PyAny>) -> PyResult<FilterExpr> {
    let class = obj.get_type();
    if class.name()?.to_cow()? == "Expression" && class.module()?.to_cow()?.starts_with("pyarrow") {
        return Err(PyTypeError::new_err(
            "pyarrow.compute.Expression filters are not supported; pass filters in the \
             list-of-tuples (DNF) form, e.g. [('column', '>', 0)]",
        ));
    }
    if !is_sequence(obj) {
        return Err(PyTypeError::new_err(format!(
            "filters must be a list of (column, op, value) tuples or a list of such lists, not {}",
            class.name()?
        )));
    }
    let items: Vec<Bound<'_, PyAny>> = obj.try_iter()?.collect::<PyResult<_>>()?;
    let first = items.first().ok_or_else(malformed)?;
    // Like pyarrow: a first element that is itself a predicate makes the whole list one
    // conjunction; otherwise it is a disjunction of conjunctions.
    let is_conjunction = is_sequence(first)
        && first
            .get_item(0)
            .is_ok_and(|column| column.is_instance_of::<PyString>());
    let disjunction = if is_conjunction {
        vec![parse_conjunction(obj)?]
    } else {
        items
            .iter()
            .map(|conjunction| {
                if is_sequence(conjunction) {
                    parse_conjunction(conjunction)
                } else {
                    Err(malformed())
                }
            })
            .collect::<PyResult<_>>()?
    };
    FilterExpr::try_new(disjunction).map_err(|err| PyValueError::new_err(err.to_string()))
}

fn parse_conjunction(obj: &Bound<'_, PyAny>) -> PyResult<Vec<FilterPredicate>> {
    obj.try_iter()?
        .map(|predicate| parse_predicate(&predicate?))
        .collect()
}

fn parse_predicate(obj: &Bound<'_, PyAny>) -> PyResult<FilterPredicate> {
    if !is_sequence(obj) || obj.len()? != 3 {
        return Err(PyValueError::new_err(format!(
            "Malformed filters: expected a (column, op, value) tuple, got {}",
            obj.repr()?
        )));
    }
    let column: String = obj.get_item(0)?.extract().map_err(|_| {
        PyTypeError::new_err("Malformed filters: the column name of a predicate must be a str")
    })?;
    let op_obj = obj.get_item(1)?;
    let op_str: String = op_obj.extract().map_err(|_| {
        PyTypeError::new_err("Malformed filters: the operator of a predicate must be a str")
    })?;
    let op = match op_str.as_str() {
        "==" | "=" => FilterOp::Eq,
        "!=" => FilterOp::NotEq,
        "<" => FilterOp::Lt,
        "<=" => FilterOp::LtEq,
        ">" => FilterOp::Gt,
        ">=" => FilterOp::GtEq,
        "in" => FilterOp::In,
        "not in" => FilterOp::NotIn,
        other => {
            return Err(PyValueError::new_err(format!(
                "\"{other}\" is not a valid operator in predicates."
            )));
        }
    };
    let value = obj.get_item(2)?;
    let values = if matches!(op, FilterOp::In | FilterOp::NotIn) {
        if value.is_instance_of::<PyString>() || value.is_instance_of::<PyBytes>() {
            return Err(PyTypeError::new_err(format!(
                "The value of an '{op_str}' predicate on column '{column}' must be a collection \
                 of values, not a single str or bytes"
            )));
        }
        value
            .try_iter()
            .map_err(|_| {
                PyTypeError::new_err(format!(
                    "The value of an '{op_str}' predicate on column '{column}' must be an \
                     iterable of values"
                ))
            })?
            .map(|item| parse_value(&item?))
            .collect::<PyResult<_>>()?
    } else {
        vec![parse_value(&value)?]
    };
    Ok(FilterPredicate { column, op, values })
}

fn parse_value(obj: &Bound<'_, PyAny>) -> PyResult<FilterValue> {
    let py = obj.py();
    if obj.is_none() {
        return Ok(FilterValue::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        return Ok(FilterValue::Bool(obj.extract()?));
    }
    if obj.is_instance_of::<PyInt>() {
        return int_value(obj);
    }
    if obj.is_instance_of::<PyFloat>() {
        return Ok(FilterValue::Float(obj.extract()?));
    }
    if obj.is_instance_of::<PyString>() {
        return Ok(FilterValue::Str(obj.extract()?));
    }
    if obj.is_instance_of::<PyBytes>() || obj.is_instance_of::<PyByteArray>() {
        return Ok(FilterValue::Bytes(obj.extract()?));
    }
    let datetime = py.import("datetime")?;
    // `datetime` is a subclass of `date`, so it has to be checked first.
    if obj.is_instance(&datetime.getattr("datetime")?)? {
        let aware = !obj.call_method0("utcoffset")?.is_none();
        let epoch = if aware {
            datetime.getattr("datetime")?.call(
                (1970, 1, 1),
                Some(
                    &[("tzinfo", datetime.getattr("timezone")?.getattr("utc")?)]
                        .into_py_dict(py)?,
                ),
            )?
        } else {
            datetime.getattr("datetime")?.call1((1970, 1, 1))?
        };
        let delta = obj.call_method1("__sub__", (epoch,))?;
        let days: i64 = delta.getattr("days")?.extract()?;
        let seconds: i64 = delta.getattr("seconds")?.extract()?;
        let micros: i64 = delta.getattr("microseconds")?.extract()?;
        let total = days
            .checked_mul(86_400_000_000)
            .and_then(|d| d.checked_add(seconds * 1_000_000 + micros))
            .ok_or_else(|| PyOverflowError::new_err("datetime filter value out of range"))?;
        return Ok(FilterValue::Timestamp {
            micros: total,
            utc: aware,
        });
    }
    if obj.is_instance(&datetime.getattr("date")?)? {
        let ordinal: i64 = obj.call_method0("toordinal")?.extract()?;
        let days = i32::try_from(ordinal - UNIX_EPOCH_ORDINAL)
            .map_err(|_| PyOverflowError::new_err("date filter value out of range"))?;
        return Ok(FilterValue::Date(days));
    }
    // Integer-likes such as numpy integers implement `__index__`.
    if obj.hasattr("__index__")? {
        return int_value(&obj.call_method0("__index__")?);
    }
    Err(PyTypeError::new_err(format!(
        "Unsupported filter value {}: expected None, bool, int, float, str, bytes, \
         datetime.date or datetime.datetime",
        obj.repr()?
    )))
}

fn int_value(obj: &Bound<'_, PyAny>) -> PyResult<FilterValue> {
    if let Ok(value) = obj.extract::<i64>() {
        Ok(FilterValue::Int(value))
    } else if let Ok(value) = obj.extract::<u64>() {
        Ok(FilterValue::UInt(value))
    } else {
        Err(PyOverflowError::new_err(format!(
            "Integer filter value {} does not fit in 64 bits",
            obj.repr()?
        )))
    }
}
