//! Predicate pushdown for reads: filters in the disjunctive normal form (DNF) that
//! `pyarrow.parquet.read_table(filters=...)` accepts, independent of Python.
//!
//! A [`FilterExpr`] is an OR of ANDs of [`FilterPredicate`]s. It is applied in two places:
//!
//! 1. Row group pruning: the footer's min/max/null-count statistics rule out row groups that cannot
//!    hold a matching row. Pruning is conservative: whenever the statistics are missing, inexact or
//!    of a type it does not reason about, the row group is kept.
//! 2. Row filtering: an arrow-rs `RowFilter` evaluates the predicates while decoding, on just the
//!    filter columns, so the remaining columns are only decoded for matching rows.
//!
//! Semantics follow pyarrow (verified against it in the Python tests):
//!
//! - A comparison (`==`, `!=`, `<`, `<=`, `>`, `>=`) never matches a null row, and a comparison
//!   with a null literal matches nothing.
//! - `in` matches a null row only if the value set contains null; `not in` is its exact negation,
//!   so it *keeps* null rows unless the value set contains null.
//! - Floating point comparisons follow IEEE 754: NaN matches only `!=` (and `in`/`not in` treat NaN
//!   as equal to NaN, like `pyarrow.compute.is_in`).
//! - Literals are compared against the column's type *in the file*, so any `schema=` coercion of
//!   the output does not change what a filter means.

use crate::errors::DiscoParquetError;
use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array,
    RecordBatch, Scalar, StringArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow::compute::kernels::boolean::{and_kleene, not, or_kleene};
use arrow::compute::kernels::cmp;
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Float64Type, Schema, TimeUnit};
use arrow::error::ArrowError;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{ArrowPredicate, ArrowPredicateFn, RowFilter, RowSelection};
use parquet::basic::{ColumnOrder, SortOrder};
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::SchemaDescriptor;
use std::fmt;
use std::sync::Arc;

/// Microseconds in a day, for turning a date literal into a timestamp.
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// The operator of a [`FilterPredicate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    In,
    NotIn,
}

impl FilterOp {
    fn is_set_op(self) -> bool {
        matches!(self, Self::In | Self::NotIn)
    }
}

impl fmt::Display for FilterOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Eq => "==",
            Self::NotEq => "!=",
            Self::Lt => "<",
            Self::LtEq => "<=",
            Self::Gt => ">",
            Self::GtEq => ">=",
            Self::In => "in",
            Self::NotIn => "not in",
        })
    }
}

/// A literal a column is compared against.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterValue {
    Null,
    Bool(bool),
    Int(i64),
    /// An integer above `i64::MAX`.
    UInt(u64),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    /// Days since the UNIX epoch.
    Date(i32),
    /// Microseconds since the UNIX epoch. `utc` marks a timezone-aware instant (already converted
    /// to UTC), which only compares with timezone-aware columns; otherwise it is a naive wall-clock
    /// time, which only compares with naive columns (and dates), as in pyarrow.
    Timestamp {
        micros: i64,
        utc: bool,
    },
}

/// One `(column, op, value)` predicate.
///
/// For [`FilterOp::In`] and [`FilterOp::NotIn`], `values` is the value set (possibly empty);
/// for every other operator it holds exactly one value.
#[derive(Debug, Clone, PartialEq)]
pub struct FilterPredicate {
    pub column: String,
    pub op: FilterOp,
    pub values: Vec<FilterValue>,
}

/// A filter in disjunctive normal form: rows match if they match every predicate of at least one
/// conjunction.
#[derive(Debug, Clone, PartialEq)]
pub struct FilterExpr {
    disjunction: Vec<Vec<FilterPredicate>>,
}

impl FilterExpr {
    /// Build a filter from an OR of ANDs. Neither the disjunction nor any conjunction may be empty
    /// (pyarrow rejects those as malformed too).
    pub fn try_new(disjunction: Vec<Vec<FilterPredicate>>) -> Result<Self, DiscoParquetError> {
        if disjunction.is_empty() || disjunction.iter().any(Vec::is_empty) {
            return Err(DiscoParquetError::InvalidParameters(String::from(
                "Malformed filters: the filter and each of its conjunctions must be non-empty",
            )));
        }
        for predicate in disjunction.iter().flatten() {
            if !predicate.op.is_set_op() && predicate.values.len() != 1 {
                return Err(DiscoParquetError::InvalidParameters(format!(
                    "Malformed filters: '{}' on column '{}' takes exactly one value",
                    predicate.op, predicate.column
                )));
            }
        }
        Ok(Self { disjunction })
    }

    /// The conjunctions this filter is the OR of.
    pub fn disjunction(&self) -> &[Vec<FilterPredicate>] {
        &self.disjunction
    }
}

/// Cast options that fail rather than turn an unrepresentable literal into null.
const STRICT_CAST: CastOptions<'static> = CastOptions {
    safe: false,
    format_options: arrow::util::display::FormatOptions::new(),
};

/// A literal, resolved against the type of the column it is compared with.
#[derive(Debug)]
enum Literal {
    /// Matches nothing in a comparison; in a value set, it makes the set match null rows.
    Null,
    /// Compared with the column cast to `Float64`, using IEEE 754 semantics.
    Float(f64),
    /// A one-element array of `target`; the column is cast to `target` before comparing.
    Scalar { target: DataType, value: ArrayRef },
}

/// The comparison kernels a predicate is evaluated with. `InEq` is `Eq` in a value set, where NaN
/// equals NaN.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cmp {
    Eq,
    InEq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

#[derive(Debug)]
struct CompiledPredicate {
    column: String,
    /// Index of the column in the file's Arrow schema (and among the Parquet root columns).
    root: usize,
    op: FilterOp,
    /// The non-null literals.
    literals: Vec<Literal>,
    /// Whether `values` contained a null (only meaningful for `in` / `not in`; a null comparison
    /// literal is kept in `literals` as `Literal::Null`).
    null_in_set: bool,
}

/// A [`FilterExpr`] resolved against one file's schema.
#[derive(Debug)]
pub(crate) struct CompiledFilter {
    disjunction: Vec<Vec<Arc<CompiledPredicate>>>,
}

fn scalar_array(value: &FilterValue) -> Option<ArrayRef> {
    Some(match value {
        FilterValue::Bool(v) => Arc::new(BooleanArray::from(vec![*v])),
        FilterValue::Int(v) => Arc::new(Int64Array::from(vec![*v])),
        FilterValue::UInt(v) => Arc::new(UInt64Array::from(vec![*v])),
        FilterValue::Float(v) => Arc::new(Float64Array::from(vec![*v])),
        FilterValue::Str(v) => Arc::new(StringArray::from(vec![v.as_str()])),
        FilterValue::Bytes(v) => Arc::new(BinaryArray::from(vec![v.as_slice()])),
        FilterValue::Date(v) => Arc::new(Date32Array::from(vec![*v])),
        FilterValue::Timestamp { micros, utc } => {
            let array = TimestampMicrosecondArray::from(vec![*micros]);
            Arc::new(if *utc {
                array.with_timezone("UTC")
            } else {
                array
            })
        }
        FilterValue::Null => return None,
    })
}

#[allow(clippy::cast_precision_loss)]
fn as_f64(value: &FilterValue) -> Option<f64> {
    match value {
        FilterValue::Int(v) => Some(*v as f64),
        FilterValue::UInt(v) => Some(*v as f64),
        FilterValue::Float(v) => Some(*v),
        _ => None,
    }
}

/// Timestamps compare at a resolution no coarser than the literal's (microseconds), so a literal
/// with sub-second precision is never truncated to match a coarser column.
fn timestamp_target(unit: TimeUnit, tz: Option<Arc<str>>) -> DataType {
    match unit {
        TimeUnit::Second | TimeUnit::Millisecond => DataType::Timestamp(TimeUnit::Microsecond, tz),
        unit => DataType::Timestamp(unit, tz),
    }
}

/// Resolve `value` against a column of `column_type`: pick the type both are compared in and cast
/// the literal to it. Mirrors the implicit casts pyarrow allows, and errors where it errors.
fn resolve_literal(
    column: &str,
    column_type: &DataType,
    value: &FilterValue,
) -> Result<Literal, DiscoParquetError> {
    let base = match column_type {
        DataType::Dictionary(_, value_type) => value_type.as_ref(),
        other => other,
    };
    let mismatch = || {
        DiscoParquetError::InvalidParameters(format!(
            "Filter on column '{column}' of type {column_type} cannot compare with value {value:?}"
        ))
    };
    let Some(array) = scalar_array(value) else {
        return Ok(Literal::Null);
    };
    let cast_to = |target: DataType| -> Result<Literal, DiscoParquetError> {
        let value = cast_with_options(&array, &target, &STRICT_CAST).map_err(|err| {
            DiscoParquetError::InvalidParameters(format!(
                "Filter value {value:?} cannot be represented as {target} for column '{column}': {err}"
            ))
        })?;
        Ok(Literal::Scalar { target, value })
    };
    let float = || as_f64(value).map(Literal::Float).ok_or_else(mismatch);

    match (value, base) {
        (FilterValue::Bool(_), DataType::Boolean) => cast_to(DataType::Boolean),
        (FilterValue::Int(_) | FilterValue::UInt(_), t) if t.is_integer() => {
            if let Ok(literal) = cast_to(t.clone()) {
                Ok(literal)
            } else if matches!(value, FilterValue::Int(_)) && *t != DataType::UInt64 {
                // Out of the column's range (e.g. `-1` on a `uint8`): compare in a wider type, so
                // the outcome is what the numbers say rather than an error.
                cast_to(DataType::Int64)
            } else {
                float()
            }
        }
        (
            FilterValue::Int(_) | FilterValue::UInt(_),
            DataType::Decimal128(..) | DataType::Decimal256(..),
        ) => cast_to(base.clone()).or_else(|_| float()),
        (FilterValue::Int(_) | FilterValue::UInt(_) | FilterValue::Float(_), t)
            if t.is_numeric() =>
        {
            float()
        }
        (
            FilterValue::Str(_) | FilterValue::Bytes(_),
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_),
        ) => cast_to(base.clone()),
        (FilterValue::Date(_), DataType::Date32 | DataType::Date64) => cast_to(base.clone()),
        (FilterValue::Date(days), DataType::Timestamp(unit, None)) => {
            let micros = i64::from(*days) * MICROS_PER_DAY;
            let array: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![micros]));
            let target = timestamp_target(*unit, None);
            let value = cast_with_options(&array, &target, &STRICT_CAST)?;
            Ok(Literal::Scalar { target, value })
        }
        (FilterValue::Timestamp { utc: false, .. }, DataType::Timestamp(unit, None)) => {
            cast_to(timestamp_target(*unit, None))
        }
        (FilterValue::Timestamp { utc: false, .. }, DataType::Date32 | DataType::Date64) => {
            cast_to(DataType::Timestamp(TimeUnit::Microsecond, None))
        }
        (FilterValue::Timestamp { utc: true, .. }, DataType::Timestamp(unit, Some(tz))) => {
            cast_to(timestamp_target(*unit, Some(Arc::clone(tz))))
        }
        _ => Err(mismatch()),
    }
}

fn ieee(cmp: Cmp, x: f64, v: f64) -> bool {
    match cmp {
        Cmp::Eq => x == v,
        Cmp::InEq => x == v || (x.is_nan() && v.is_nan()),
        Cmp::NotEq => x != v,
        Cmp::Lt => x < v,
        Cmp::LtEq => x <= v,
        Cmp::Gt => x > v,
        Cmp::GtEq => x >= v,
    }
}

/// Compare every element of `array` with `literal`. Null elements give null.
fn compare(array: &dyn Array, cmp: Cmp, literal: &Literal) -> Result<BooleanArray, ArrowError> {
    match literal {
        Literal::Null => Ok(BooleanArray::new_null(array.len())),
        Literal::Float(v) => {
            let floats = cast_with_options(array, &DataType::Float64, &STRICT_CAST)?;
            Ok(floats
                .as_primitive::<Float64Type>()
                .iter()
                .map(|x| x.map(|x| ieee(cmp, x, *v)))
                .collect())
        }
        Literal::Scalar { target, value } => {
            let cast;
            let array = if array.data_type() == target {
                array
            } else {
                cast = cast_with_options(array, target, &STRICT_CAST)?;
                cast.as_ref()
            };
            let scalar = Scalar::new(value);
            match cmp {
                Cmp::Eq | Cmp::InEq => cmp::eq(&array, &scalar),
                Cmp::NotEq => cmp::neq(&array, &scalar),
                Cmp::Lt => cmp::lt(&array, &scalar),
                Cmp::LtEq => cmp::lt_eq(&array, &scalar),
                Cmp::Gt => cmp::gt(&array, &scalar),
                Cmp::GtEq => cmp::gt_eq(&array, &scalar),
            }
        }
    }
}

impl CompiledPredicate {
    fn comparison(&self) -> Cmp {
        match self.op {
            FilterOp::Eq => Cmp::Eq,
            FilterOp::NotEq => Cmp::NotEq,
            FilterOp::Lt => Cmp::Lt,
            FilterOp::LtEq => Cmp::LtEq,
            FilterOp::Gt => Cmp::Gt,
            FilterOp::GtEq => Cmp::GtEq,
            FilterOp::In | FilterOp::NotIn => Cmp::InEq,
        }
    }

    /// Evaluate on the column's values. Rows for which the result is null do not match.
    fn evaluate(&self, array: &dyn Array) -> Result<BooleanArray, ArrowError> {
        if !self.op.is_set_op() {
            return compare(array, self.comparison(), &self.literals[0]);
        }
        // `is_in`: null rows match exactly when the value set contains null.
        let mut matched = BooleanArray::from(vec![false; array.len()]);
        for literal in &self.literals {
            matched = or_kleene(&matched, &compare(array, Cmp::InEq, literal)?)?;
        }
        let is_in: BooleanArray = matched
            .iter()
            .map(|m| Some(m.unwrap_or(self.null_in_set)))
            .collect();
        match self.op {
            FilterOp::NotIn => not(&is_in),
            _ => Ok(is_in),
        }
    }

    fn evaluate_batch(&self, batch: &RecordBatch) -> Result<BooleanArray, ArrowError> {
        let array = batch.column_by_name(&self.column).ok_or_else(|| {
            ArrowError::SchemaError(format!("Filter column '{}' was not decoded", self.column))
        })?;
        self.evaluate(array.as_ref())
    }
}

/// Whether `data_type` has min/max statistics whose order matches the comparison kernels'.
fn prunable_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, value_type) => prunable_type(value_type),
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(..) => true,
        _ => false,
    }
}

/// The statistics of one column, for the row groups being considered.
struct ColumnStats {
    mins: ArrayRef,
    maxes: ArrayRef,
    /// Null where unknown.
    null_counts: UInt64Array,
    min_exact: BooleanArray,
    max_exact: BooleanArray,
    row_counts: Vec<u64>,
    /// Whether min/max may be used at all; null counts are always usable.
    min_max_usable: bool,
    is_float: bool,
}

impl ColumnStats {
    fn try_new(
        predicate: &CompiledPredicate,
        arrow_schema: &Schema,
        metadata: &ParquetMetaData,
        row_group_ids: &[usize],
    ) -> Result<Self, ArrowError> {
        let parquet_schema = metadata.file_metadata().schema_descr();
        let converter =
            StatisticsConverter::try_new(&predicate.column, arrow_schema, parquet_schema)
                .map_err(|err| ArrowError::ExternalError(Box::new(err)))?
                .with_missing_null_counts_as_zero(false)
                .with_column_orders(metadata.file_metadata().column_orders().map(Vec::as_slice));
        let data_type = converter.arrow_field().data_type().clone();
        let order_usable = converter.parquet_column_index().is_some_and(|idx| {
            match metadata.file_metadata().column_order(idx) {
                ColumnOrder::TYPE_DEFINED_ORDER(_) | ColumnOrder::IEEE_754_TOTAL_ORDER => true,
                // Written before column orders existed: min/max were computed as signed values.
                ColumnOrder::UNDEFINED => {
                    parquet_schema.column(idx).sort_order() == SortOrder::SIGNED
                }
                _ => false,
            }
        });
        let row_groups = || row_group_ids.iter().map(|&i| metadata.row_group(i));
        let external = |err| ArrowError::ExternalError(Box::new(err));
        Ok(Self {
            mins: converter.row_group_mins(row_groups()).map_err(external)?,
            maxes: converter.row_group_maxes(row_groups()).map_err(external)?,
            null_counts: converter
                .row_group_null_counts(row_groups())
                .map_err(external)?,
            min_exact: converter
                .row_group_is_min_value_exact(row_groups())
                .map_err(external)?,
            max_exact: converter
                .row_group_is_max_value_exact(row_groups())
                .map_err(external)?,
            row_counts: row_groups()
                .map(|rg| u64::try_from(rg.num_rows()).unwrap_or(u64::MAX))
                .collect(),
            min_max_usable: order_usable && prunable_type(&data_type),
            is_float: data_type.is_floating(),
        })
    }

    fn has_nulls(&self, i: usize) -> bool {
        !self.null_counts.is_valid(i) || self.null_counts.value(i) > 0
    }

    fn has_values(&self, i: usize) -> bool {
        !self.null_counts.is_valid(i) || self.null_counts.value(i) < self.row_counts[i]
    }

    fn exact(&self, i: usize) -> bool {
        self.min_exact.is_valid(i)
            && self.min_exact.value(i)
            && self.max_exact.is_valid(i)
            && self.max_exact.value(i)
    }
}

/// `cmp(bound, literal)` for every row group, `None` where it cannot be decided.
fn bound_cmp(bounds: &ArrayRef, cmp: Cmp, literal: &Literal) -> Vec<Option<bool>> {
    let result = match literal {
        Literal::Null => return vec![Some(false); bounds.len()],
        Literal::Float(v) => cast_with_options(bounds, &DataType::Float64, &STRICT_CAST).map(|b| {
            b.as_primitive::<Float64Type>()
                .iter()
                // A NaN bound (written by some writers) says nothing about the other values.
                .map(|x| x.filter(|x| !x.is_nan()).map(|x| ieee(cmp, x, *v)))
                .collect()
        }),
        Literal::Scalar { .. } => {
            compare(bounds.as_ref(), cmp, literal).map(|b| b.iter().collect())
        }
    };
    result.unwrap_or_else(|_| vec![None; bounds.len()])
}

impl CompiledPredicate {
    /// For each row group in `stats`, whether it may hold a matching row.
    fn may_match(&self, stats: &ColumnStats) -> Vec<bool> {
        let n = stats.row_counts.len();
        let usable = |v: Vec<Option<bool>>| -> Vec<Option<bool>> {
            if stats.min_max_usable {
                v
            } else {
                vec![None; n]
            }
        };
        // `range_may_match[i]`: some non-null value in row group i may satisfy the predicate.
        let range_may_match: Vec<bool> = match self.op {
            FilterOp::In | FilterOp::Eq => {
                let mut any = vec![false; n];
                for literal in &self.literals {
                    if self.op == FilterOp::In && matches!(literal, Literal::Float(v) if v.is_nan())
                    {
                        // `in` matches NaN with NaN, but NaN is left out of the statistics.
                        any = vec![true; n];
                        continue;
                    }
                    let lower = usable(bound_cmp(&stats.mins, Cmp::LtEq, literal));
                    let upper = usable(bound_cmp(&stats.maxes, Cmp::GtEq, literal));
                    for i in 0..n {
                        any[i] |= lower[i].unwrap_or(true) && upper[i].unwrap_or(true);
                    }
                }
                any
            }
            FilterOp::Lt | FilterOp::LtEq => {
                let cmp = self.comparison();
                usable(bound_cmp(&stats.mins, cmp, &self.literals[0]))
                    .into_iter()
                    .map(|b| b.unwrap_or(true))
                    .collect()
            }
            FilterOp::Gt | FilterOp::GtEq => {
                let cmp = self.comparison();
                usable(bound_cmp(&stats.maxes, cmp, &self.literals[0]))
                    .into_iter()
                    .map(|b| b.unwrap_or(true))
                    .collect()
            }
            FilterOp::NotEq | FilterOp::NotIn => {
                // Only a row group whose values all equal one excluded literal can be ruled out.
                // Floats are never ruled out: NaN is left out of their statistics, but `!=` keeps it.
                let mut all_excluded = vec![false; n];
                if !stats.is_float {
                    for literal in self.literals.iter().filter(|l| !matches!(l, Literal::Null)) {
                        let min_eq = usable(bound_cmp(&stats.mins, Cmp::Eq, literal));
                        let max_eq = usable(bound_cmp(&stats.maxes, Cmp::Eq, literal));
                        for i in 0..n {
                            all_excluded[i] |= stats.exact(i)
                                && min_eq[i].unwrap_or(false)
                                && max_eq[i].unwrap_or(false);
                        }
                    }
                }
                if self.op == FilterOp::NotEq && matches!(self.literals[0], Literal::Null) {
                    vec![false; n]
                } else {
                    all_excluded.into_iter().map(|excluded| !excluded).collect()
                }
            }
        };
        (0..n)
            .map(|i| {
                let values_match = stats.has_values(i) && range_may_match[i];
                let nulls_match = stats.has_nulls(i)
                    && match self.op {
                        FilterOp::In => self.null_in_set,
                        FilterOp::NotIn => !self.null_in_set,
                        _ => false,
                    };
                values_match || nulls_match
            })
            .collect()
    }
}

impl CompiledFilter {
    /// Resolve `filter` against a file's Arrow schema. Errors on an unknown column or a literal
    /// that cannot be compared with its column.
    pub(crate) fn try_new(filter: &FilterExpr, schema: &Schema) -> Result<Self, DiscoParquetError> {
        let disjunction = filter
            .disjunction
            .iter()
            .map(|conjunction| {
                conjunction
                    .iter()
                    .map(|predicate| {
                        let root = schema.index_of(&predicate.column).map_err(|_| {
                            DiscoParquetError::ColumnNotFound(predicate.column.clone())
                        })?;
                        let column_type = schema.field(root).data_type();
                        let literals = predicate
                            .values
                            .iter()
                            .filter(|v| !predicate.op.is_set_op() || **v != FilterValue::Null)
                            .map(|v| resolve_literal(&predicate.column, column_type, v))
                            .collect::<Result<Vec<_>, _>>()?;
                        Ok(Arc::new(CompiledPredicate {
                            column: predicate.column.clone(),
                            root,
                            op: predicate.op,
                            literals,
                            null_in_set: predicate.values.contains(&FilterValue::Null),
                        }))
                    })
                    .collect::<Result<Vec<_>, DiscoParquetError>>()
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { disjunction })
    }

    /// The `RowFilter` evaluating this filter while decoding.
    ///
    /// A single conjunction becomes one predicate per column comparison, so each narrows the rows
    /// the next one has to decode. A disjunction is evaluated as a whole, on all its columns.
    pub(crate) fn row_filter(&self, parquet_schema: &SchemaDescriptor) -> RowFilter {
        let predicates: Vec<Box<dyn ArrowPredicate>> = if let [conjunction] =
            self.disjunction.as_slice()
        {
            conjunction
                .iter()
                .map(|predicate| {
                    let projection = ProjectionMask::roots(parquet_schema, [predicate.root]);
                    let predicate = Arc::clone(predicate);
                    Box::new(ArrowPredicateFn::new(
                        projection,
                        move |batch: RecordBatch| predicate.evaluate_batch(&batch),
                    )) as Box<dyn ArrowPredicate>
                })
                .collect()
        } else {
            let mut roots: Vec<usize> = self.disjunction.iter().flatten().map(|p| p.root).collect();
            roots.sort_unstable();
            roots.dedup();
            let projection = ProjectionMask::roots(parquet_schema, roots);
            let disjunction = self.disjunction.clone();
            vec![Box::new(ArrowPredicateFn::new(
                projection,
                move |batch: RecordBatch| evaluate_disjunction(&disjunction, &batch),
            ))]
        };
        RowFilter::new(predicates)
    }

    /// Which of `row_group_ids` may contain a matching row, judging by the footer statistics.
    /// Never rules out a row group it is unsure about.
    pub(crate) fn prune_row_groups(
        &self,
        metadata: &ParquetMetaData,
        arrow_schema: &Schema,
        row_group_ids: &[usize],
    ) -> Vec<bool> {
        let n = row_group_ids.len();
        if row_group_ids
            .iter()
            .any(|&i| i >= metadata.num_row_groups())
        {
            // Leave reporting the invalid index to the reader.
            return vec![true; n];
        }
        let mut keep = vec![false; n];
        for conjunction in &self.disjunction {
            let mut all = vec![true; n];
            for predicate in conjunction {
                let Ok(stats) =
                    ColumnStats::try_new(predicate, arrow_schema, metadata, row_group_ids)
                else {
                    continue;
                };
                for (a, m) in all.iter_mut().zip(predicate.may_match(&stats)) {
                    *a &= m;
                }
            }
            for (k, a) in keep.iter_mut().zip(all) {
                *k |= a;
            }
        }
        keep
    }
}

fn evaluate_disjunction(
    disjunction: &[Vec<Arc<CompiledPredicate>>],
    batch: &RecordBatch,
) -> Result<BooleanArray, ArrowError> {
    let mut any: Option<BooleanArray> = None;
    for conjunction in disjunction {
        let mut all: Option<BooleanArray> = None;
        for predicate in conjunction {
            let result = predicate.evaluate_batch(batch)?;
            all = Some(match all {
                None => result,
                Some(all) => and_kleene(&all, &result)?,
            });
        }
        if let Some(all) = all {
            any = Some(match any {
                None => all,
                Some(any) => or_kleene(&any, &all)?,
            });
        }
    }
    Ok(any.unwrap_or_else(|| BooleanArray::from(vec![true; batch.num_rows()])))
}

/// Drop the parts of `selection` that cover pruned row groups, so that it still selects the same
/// rows of the row groups that are kept.
///
/// `selection` spans the concatenation of the candidate row groups (with `row_counts` rows each);
/// `keep[i]` says whether candidate `i` is still read.
pub(crate) fn splice_row_selection(
    mut selection: RowSelection,
    row_counts: &[usize],
    keep: &[bool],
) -> RowSelection {
    let mut parts = Vec::with_capacity(row_counts.len());
    for (&count, &kept) in row_counts.iter().zip(keep) {
        let head = selection.split_off(count);
        if kept {
            parts.push(head);
        }
    }
    parts.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Field;
    use parquet::arrow::arrow_reader::RowSelector;

    fn predicate(column: &str, op: FilterOp, values: Vec<FilterValue>) -> FilterPredicate {
        FilterPredicate {
            column: column.to_owned(),
            op,
            values,
        }
    }

    fn eval(column: ArrayRef, op: FilterOp, values: Vec<FilterValue>) -> Vec<Option<bool>> {
        let schema = Schema::new(vec![Field::new("c", column.data_type().clone(), true)]);
        let filter = FilterExpr::try_new(vec![vec![predicate("c", op, values)]]).unwrap();
        let compiled = CompiledFilter::try_new(&filter, &schema).unwrap();
        let batch = RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap();
        evaluate_disjunction(&compiled.disjunction, &batch)
            .unwrap()
            .iter()
            .collect()
    }

    #[test]
    fn null_semantics_match_pyarrow() {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None]));
        assert_eq!(
            eval(
                Arc::clone(&ints),
                FilterOp::NotEq,
                vec![FilterValue::Int(2)]
            ),
            vec![Some(true), Some(false), None]
        );
        assert_eq!(
            eval(
                Arc::clone(&ints),
                FilterOp::NotIn,
                vec![FilterValue::Int(2)]
            ),
            vec![Some(true), Some(false), Some(true)]
        );
        assert_eq!(
            eval(
                Arc::clone(&ints),
                FilterOp::In,
                vec![FilterValue::Int(2), FilterValue::Null]
            ),
            vec![Some(false), Some(true), Some(true)]
        );
        assert_eq!(
            eval(ints, FilterOp::Eq, vec![FilterValue::Null]),
            vec![None, None, None]
        );
    }

    #[test]
    fn out_of_range_and_float_literals() {
        let small: ArrayRef = Arc::new(arrow::array::UInt8Array::from(vec![1, 200]));
        assert_eq!(
            eval(Arc::clone(&small), FilterOp::Gt, vec![FilterValue::Int(-1)]),
            vec![Some(true), Some(true)]
        );
        assert_eq!(
            eval(small, FilterOp::Lt, vec![FilterValue::Float(1.5)]),
            vec![Some(true), Some(false)]
        );
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![1.0, f64::NAN]));
        assert_eq!(
            eval(Arc::clone(&floats), FilterOp::Gt, vec![FilterValue::Int(0)]),
            vec![Some(true), Some(false)]
        );
        assert_eq!(
            eval(floats, FilterOp::In, vec![FilterValue::Float(f64::NAN)]),
            vec![Some(false), Some(true)]
        );
    }

    #[test]
    fn type_mismatch_and_unknown_column_error() {
        let schema = Schema::new(vec![Field::new("c", DataType::Int64, true)]);
        let filter = |column: &str, value| {
            FilterExpr::try_new(vec![vec![predicate(column, FilterOp::Eq, vec![value])]]).unwrap()
        };
        assert!(matches!(
            CompiledFilter::try_new(&filter("c", FilterValue::Str("1".to_owned())), &schema),
            Err(DiscoParquetError::InvalidParameters(_))
        ));
        assert!(matches!(
            CompiledFilter::try_new(&filter("x", FilterValue::Int(1)), &schema),
            Err(DiscoParquetError::ColumnNotFound(_))
        ));
        assert!(FilterExpr::try_new(vec![]).is_err());
        assert!(FilterExpr::try_new(vec![vec![]]).is_err());
    }

    #[test]
    fn splicing_keeps_selected_positions() {
        // Three row groups of 4 rows; the selection picks row 1 of each.
        let selection = RowSelection::from(vec![
            RowSelector::skip(1),
            RowSelector::select(1),
            RowSelector::skip(3),
            RowSelector::select(1),
            RowSelector::skip(3),
            RowSelector::select(1),
        ]);
        let spliced = splice_row_selection(selection, &[4, 4, 4], &[true, false, true]);
        let selectors: Vec<RowSelector> = spliced.into();
        assert_eq!(
            selectors,
            vec![
                RowSelector::skip(1),
                RowSelector::select(1),
                RowSelector::skip(3),
                RowSelector::select(1),
            ]
        );
    }
}
