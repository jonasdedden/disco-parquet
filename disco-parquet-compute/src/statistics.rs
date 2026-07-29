use arrow::array::{Array, AsArray, GenericListArray, OffsetSizeTrait, RecordBatch};
use arrow::datatypes::DataType;
use std::collections::HashMap;
use std::ops::AddAssign;

use crate::{length_flattened, utf8_length};
use disco_parquet_core::errors::DiscoParquetError;

/// Statistics of how many lines, bytes and/or UTF-8 chars a certain column of a file or dataset is
/// estimated to have.
///
/// Examples:
///     A column consisting of
///     ```python
///     [
///         ["Hi!", None, "👮"],
///         [],
///         None,
///         ["foo", None, "bar"],
///         ["😁", "ä"],  # NFKD normalized 'ä' - U+0061 & U+0308
///     ]
///     ```
///     has
///     - `num_rows`: `5`
///     - `num_lines`: `3+0+0+3+2 = 8`
///     - `num_bytes`: `(3+0+4)+(0)+(0)+(3+0+3)+(4+3) = 20`
///     - `num_chars`: `(3+0+1)+(0)+(0)+(3+0+3)+(1+2) = 13`
#[derive(Debug, PartialEq, Default, Hash)]
pub struct Statistics {
    /// How many rows this `Statistics` object correspond to.
    pub num_rows: i64,
    /// How many lines / list items there were across `num_rows` rows, summed.
    pub num_lines: Option<i64>,
    /// How many bytes there were across `num_rows` rows, summed.
    pub num_bytes: Option<i64>,
    /// How many UTF-8 characters there were across `num_rows` rows, summed. No Unicode
    /// normalization is applied, but characters are counted as-is.
    pub num_chars: Option<i64>,
}

impl Statistics {
    pub fn new(count_lines: bool, count_bytes: bool, count_chars: bool) -> Self {
        Self {
            num_rows: 0,
            num_lines: if count_lines { Some(0) } else { None },
            num_bytes: if count_bytes { Some(0) } else { None },
            num_chars: if count_chars { Some(0) } else { None },
        }
    }

    pub fn extrapolate(&self, factor: f64) -> Self {
        Self {
            num_rows: (self.num_rows as f64 * factor).round() as i64,
            num_lines: self
                .num_lines
                .map(|num_lines| (num_lines as f64 * factor).round() as i64),
            num_bytes: self
                .num_bytes
                .map(|num_bytes| (num_bytes as f64 * factor).round() as i64),
            num_chars: self
                .num_chars
                .map(|num_chars| (num_chars as f64 * factor).round() as i64),
        }
    }
}

impl AddAssign for Statistics {
    fn add_assign(&mut self, rhs: Self) {
        self.num_rows += rhs.num_rows;
        // Handle Option<i64> fields
        if let Some(lines) = rhs.num_lines {
            self.num_lines = Some(self.num_lines.unwrap_or_default() + lines);
        }

        if let Some(bytes) = rhs.num_bytes {
            self.num_bytes = Some(self.num_bytes.unwrap_or_default() + bytes);
        }

        if let Some(chars) = rhs.num_chars {
            self.num_chars = Some(self.num_chars.unwrap_or_default() + chars);
        }
    }
}

/// Sum `measure` over the list items of every non-null row.
///
/// Deliberately goes row by row rather than measuring `list_array.values()` in one shot. Slicing a
/// list array narrows its offsets window but leaves the child values buffer whole, and a null row's
/// offset range is not guaranteed to be empty, so measuring the child array directly would count
/// values belonging to neither the slice nor any present row.
///
/// If this ever shows up in a profile, the kernel could be run once over the child array and the
/// per-element results summed only across the in-scope, non-null ranges.
fn sum_over_rows<O: OffsetSizeTrait>(
    list_array: &GenericListArray<O>,
    measure: impl Fn(&dyn Array) -> Result<i64, DiscoParquetError>,
) -> Result<i64, DiscoParquetError> {
    list_array
        .iter()
        .flatten()
        .try_fold(0i64, |total, item| Ok(total + measure(item.as_ref())?))
}

pub fn calc_statistics_impl<O: OffsetSizeTrait>(
    list_array: &GenericListArray<O>,
    count_lines: bool,
    count_bytes: bool,
    count_chars: bool,
) -> Result<Statistics, DiscoParquetError> {
    let item_data_type = list_array.values().data_type();

    // `length` on the list array itself already reports per-row item counts, which respects both
    // the slice window and row validity.
    let num_lines = if count_lines {
        Some(length_flattened(list_array)?)
    } else {
        None
    };

    let num_bytes = if count_bytes {
        if !matches!(
            item_data_type,
            DataType::Binary | DataType::LargeBinary | DataType::Utf8 | DataType::LargeUtf8
        ) {
            return Err(DiscoParquetError::ArrayTypeError {
                seen_type: item_data_type.to_string(),
                expected_type: "Binary || LargeBinary || Utf8 || LargeUtf8".to_owned(),
                reason: "Can only compute num_bytes on variable list item length types".to_owned(),
            });
        }
        Some(sum_over_rows(list_array, length_flattened)?)
    } else {
        None
    };

    let num_chars = if count_chars {
        if !matches!(item_data_type, DataType::Utf8 | DataType::LargeUtf8) {
            return Err(DiscoParquetError::ArrayTypeError {
                seen_type: item_data_type.to_string(),
                expected_type: "Utf8 || LargeUtf8".to_owned(),
                reason: "Can only compute num_chars on UTF-8 list item length types".to_owned(),
            });
        }
        Some(sum_over_rows(list_array, |item| {
            Ok(arrow::compute::sum(&utf8_length(item)?).unwrap_or_default())
        })?)
    } else {
        None
    };

    Ok(Statistics {
        num_rows: list_array.len() as i64,
        num_lines,
        num_bytes,
        num_chars,
    })
}

pub fn calc_statistics(
    array: &dyn Array,
    count_lines: bool,
    count_bytes: bool,
    count_chars: bool,
) -> Result<Statistics, DiscoParquetError> {
    let data_type = array.data_type();
    match data_type {
        DataType::List(_) => {
            calc_statistics_impl::<i32>(array.as_list(), count_lines, count_bytes, count_chars)
        }
        DataType::LargeList(_) => {
            calc_statistics_impl::<i64>(array.as_list(), count_lines, count_bytes, count_chars)
        }
        _ => Err(DiscoParquetError::ArrayTypeError {
            seen_type: data_type.to_string(),
            expected_type: "List || LargeList".to_owned(),
            reason: "Can only compute statistics on list-type arrays".to_owned(),
        }),
    }
}

/// Accumulate statistics of a given set of column names across a RecordBatch reader
pub fn accumulate_statistics<I>(
    mut iterator: I,
    column_names: &[String],
    count_lines: bool,
    count_bytes: bool,
    count_chars: bool,
) -> Result<HashMap<String, Statistics>, DiscoParquetError>
where
    I: Iterator<Item = Result<RecordBatch, DiscoParquetError>>,
{
    iterator.try_fold(
        HashMap::<String, Statistics>::new(),
        |mut acc, maybe_batch| {
            let batch = maybe_batch?;
            for column in column_names.iter() {
                let statistics = calc_statistics(
                    batch.column_by_name(column).map_or_else(
                        || Err(DiscoParquetError::ColumnNotFound(column.to_string())),
                        Ok,
                    )?,
                    count_lines,
                    count_bytes,
                    count_chars,
                )?;
                acc.entry(column.to_string())
                    .or_insert(Statistics::new(count_lines, count_bytes, count_chars))
                    .add_assign(statistics);
            }
            Ok::<_, DiscoParquetError>(acc)
        },
    )
}

/// Extrapolate aggregated statistics based on how many rows a file or dataset has in total
pub fn extrapolate_statistics(
    raw_result: &HashMap<String, Statistics>,
    total_num_rows: i64,
) -> HashMap<String, Statistics> {
    raw_result
        .iter()
        .map(|(column, statistics)| {
            let extrapolation_factor = if statistics.num_rows == 0 {
                // Nothing was measured, so there is no ratio to scale by, and every counter is
                // already zero. Dividing by zero here would reach the same result through `inf`
                // and `NaN as i64`, which is far too subtle to rely on.
                0.0
            } else {
                total_num_rows as f64 / statistics.num_rows as f64
            };
            (column.clone(), statistics.extrapolate(extrapolation_factor))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::statistics::{Statistics, calc_statistics};
    use arrow::array::{
        GenericBinaryBuilder, GenericListArray, GenericListBuilder, GenericStringBuilder,
        OffsetSizeTrait,
    };

    /// Macro to create functions for building list arrays with different value types
    /// Maybe there is a way to do this with templates and traits, but I wasn't able to find a way
    macro_rules! define_list_array_builder {
        (
        $fn_name:ident,              // Function name
        $value_type:ty,              // Type of values in inner list
        $builder_type:ty,            // Builder type for values
    ) => {
            fn $fn_name<P, I, ListOffsetType, ValueOffsetType>(
                iter: I,
            ) -> GenericListArray<ListOffsetType>
            where
                ListOffsetType: OffsetSizeTrait,
                ValueOffsetType: OffsetSizeTrait,
                P: IntoIterator<Item = Option<$value_type>>,
                I: IntoIterator<Item = Option<P>>,
            {
                let iter = iter.into_iter();
                let size_hint = iter.size_hint().0;
                let values_builder = <$builder_type>::new();
                let mut builder = GenericListBuilder::with_capacity(values_builder, size_hint);

                for i in iter {
                    match i {
                        Some(p) => {
                            for t in p {
                                builder.values().append_option(t);
                            }
                            builder.append(true);
                        }
                        None => builder.append(false),
                    }
                }
                builder.finish()
            }
        };
    }

    // Define the string list array builder function
    define_list_array_builder!(
        build_string_list_array_from_iter,
        &'static str,
        GenericStringBuilder::<ValueOffsetType>,
    );

    // Define the binary list array builder function
    define_list_array_builder!(
        build_binary_list_array_from_iter,
        &'static [u8],
        GenericBinaryBuilder::<ValueOffsetType>,
    );

    type StringLineType = Vec<Option<&'static str>>;
    type BinaryLineType = Vec<Option<&'static [u8]>>;

    fn gen_string_test_data() -> (Vec<Option<StringLineType>>, Statistics) {
        (
            vec![
                Some(vec![Some("Hi!"), None, Some("👮")]),
                Some(vec![]),
                None,
                Some(vec![Some("foo"), None, Some("bar")]),
                Some(vec![Some("😁"), Some("ä")]), // NFKD normalized 'ä' U+0061 + U+0308
            ],
            Statistics {
                num_rows: 5,         // 5 rows
                num_lines: Some(8),  // 3 + 0 + 0 + 3 + 2 = 8 list items
                num_bytes: Some(20), // (3+0+4)+(0)+(0)+(3+0+3)+(4+3) = 20 bytes
                num_chars: Some(13), // (3+0+1)+(0)+(0)+(3+0+3)+(1+2) = 13 unicode chars
            },
        )
    }

    fn gen_binary_test_data() -> (Vec<Option<BinaryLineType>>, Statistics) {
        (
            vec![
                Some(vec![Some(b"Hi!"), None, Some(b"Hey!")]),
                Some(vec![]),
                None,
                Some(vec![Some(b"foo"), None, Some(b"bar")]),
                Some(vec![Some(b"Fizz"), Some(b"Buzz")]),
            ],
            Statistics {
                num_rows: 5,         // 5 rows
                num_lines: Some(8),  // 3 + 0 + 0 + 3 + 2 = 8 list items
                num_bytes: Some(21), // (3+0+4)+(0)+(0)+(3+0+3)+(4+4) = 21 bytes
                num_chars: None,
            },
        )
    }

    #[test]
    fn test_utf8_statistics_full() {
        let (data, expected_statistics) = gen_string_test_data();
        let array = build_string_list_array_from_iter::<_, _, i32, i32>(data);

        let expected_statistics_lines = Statistics {
            num_rows: expected_statistics.num_rows,
            num_lines: expected_statistics.num_lines,
            num_bytes: None,
            num_chars: None,
        };
        assert_eq!(
            calc_statistics(&array, true, false, false).unwrap(),
            expected_statistics_lines,
        );

        let expected_statistics_bytes = Statistics {
            num_rows: expected_statistics.num_rows,
            num_lines: None,
            num_bytes: expected_statistics.num_bytes,
            num_chars: None,
        };
        assert_eq!(
            calc_statistics(&array, false, true, false).unwrap(),
            expected_statistics_bytes,
        );

        let expected_statistics_chars = Statistics {
            num_rows: expected_statistics.num_rows,
            num_lines: None,
            num_bytes: None,
            num_chars: expected_statistics.num_chars,
        };
        assert_eq!(
            calc_statistics(&array, false, false, true).unwrap(),
            expected_statistics_chars,
        );

        assert_eq!(
            calc_statistics(&array, true, true, true).unwrap(),
            expected_statistics,
        );
    }

    fn test_utf8_statistics_template<
        ListOffsetType: OffsetSizeTrait,
        StringOffsetType: OffsetSizeTrait,
    >() {
        let (data, expected_statistics) = gen_string_test_data();
        let array =
            build_string_list_array_from_iter::<_, _, ListOffsetType, StringOffsetType>(data);

        assert_eq!(
            calc_statistics(&array, true, true, true).unwrap(),
            expected_statistics,
        );
    }

    #[test]
    fn test_utf8_statistics_i32_i32() {
        test_utf8_statistics_template::<i32, i32>()
    }

    #[test]
    fn test_utf8_statistics_i32_i64() {
        test_utf8_statistics_template::<i32, i64>()
    }

    #[test]
    fn test_utf8_statistics_i64_i32() {
        test_utf8_statistics_template::<i64, i32>()
    }

    #[test]
    fn test_utf8_statistics_i64_i64() {
        test_utf8_statistics_template::<i64, i64>()
    }

    fn test_binary_statistics_template<
        ListOffsetType: OffsetSizeTrait,
        BinaryOffsetType: OffsetSizeTrait,
    >() {
        let (data, expected_statistics) = gen_binary_test_data();
        let array =
            build_binary_list_array_from_iter::<_, _, ListOffsetType, BinaryOffsetType>(data);

        assert_eq!(
            calc_statistics(&array, true, true, false).unwrap(),
            expected_statistics,
        );
    }

    /// Slicing a list array narrows its offsets window but leaves the child values buffer whole,
    /// so statistics computed from `values()` would report the totals of the *whole* array
    /// regardless of the slice.
    #[test]
    fn test_statistics_of_sliced_list_array() {
        let (data, _) = gen_string_test_data();
        let array = build_string_list_array_from_iter::<_, _, i32, i32>(data);

        // Rows 3 and 4 on their own: ["foo", None, "bar"] and ["😁", "ä"].
        let sliced = array.slice(3, 2);
        assert_eq!(
            calc_statistics(&sliced, true, true, true).unwrap(),
            Statistics {
                num_rows: 2,
                num_lines: Some(5),  // 3 + 2
                num_bytes: Some(13), // (3+0+3) + (4+3)
                num_chars: Some(9),  // (3+0+3) + (1+2)
            },
        );

        // A slice covering no rows at all must report nothing, not the whole child array.
        let empty = array.slice(1, 1);
        assert_eq!(
            calc_statistics(&empty, true, true, true).unwrap(),
            Statistics {
                num_rows: 1,
                num_lines: Some(0),
                num_bytes: Some(0),
                num_chars: Some(0),
            },
        );
    }

    #[test]
    fn test_binary_statistics_i32_i32() {
        test_binary_statistics_template::<i32, i32>()
    }

    #[test]
    fn test_binary_statistics_i32_i64() {
        test_binary_statistics_template::<i32, i64>()
    }

    #[test]
    fn test_binary_statistics_i64_i32() {
        test_binary_statistics_template::<i64, i32>()
    }

    #[test]
    fn test_binary_statistics_i64_i64() {
        test_binary_statistics_template::<i64, i64>()
    }
}
