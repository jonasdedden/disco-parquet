pub mod statistics;

use arrow::array::{Array, AsArray, PrimitiveArray};
use arrow::datatypes::{DataType, Int32Type, Int64Type};
use disco_parquet_core::errors::DiscoParquetError;

/// Compute UTF8 string lengths.
///
/// For each string in strings, emit its length in UTF8 characters. Null values emit null.
/// Tries to reproduce 'pyarrow.compute.utf8_length'
///
/// Does not exist so far in arrow::compute(::kernels), as far as I can see
pub fn utf8_length(array: &dyn Array) -> Result<PrimitiveArray<Int64Type>, DiscoParquetError> {
    let data_type = array.data_type();
    match data_type {
        DataType::Utf8 => Ok(PrimitiveArray::from_iter_values_with_nulls(
            array
                .as_string::<i32>()
                .iter()
                .map(|item| item.unwrap_or_default().chars().count() as i64),
            array.nulls().cloned(),
        )),
        DataType::LargeUtf8 => Ok(PrimitiveArray::from_iter_values_with_nulls(
            array
                .as_string::<i64>()
                .iter()
                .map(|item| item.unwrap_or_default().chars().count() as i64),
            array.nulls().cloned(),
        )),
        _ => Err(DiscoParquetError::ArrayTypeError {
            seen_type: data_type.to_string(),
            expected_type: "Utf8 || LargeUtf8".to_owned(),
            reason: "Can only compute utf8_length on Utf8-type arrays".to_owned(),
        }),
    }
}

/// For a variable length or nested array type (such as List, Utf8, Binary, ...), calculate the
/// total number of items across the array.
///
/// For example, a [[1, 2], [3]] array would have 3 items (2 + 1) in a "flattened" view.
/// A ["foo", "bar"] array would have 6 items (3 + 3) in a "flattened" view.
pub fn length_flattened(array: &dyn Array) -> Result<i64, DiscoParquetError> {
    let lengths_array = arrow::compute::kernels::length::length(array)?;
    let data_type = lengths_array.data_type();
    match data_type {
        DataType::Int32 => Ok(
            arrow::compute::sum(lengths_array.as_primitive::<Int32Type>()).unwrap_or_default()
                as i64,
        ),
        DataType::Int64 => {
            Ok(arrow::compute::sum(lengths_array.as_primitive::<Int64Type>()).unwrap_or_default())
        }
        _ => Err(DiscoParquetError::ArrayTypeError {
            seen_type: data_type.to_string(),
            expected_type: "Int32 || Int64".to_owned(),
            reason: "Result of arrow::compute::kernels::length on array had unforeseen type"
                .to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use crate::{length_flattened, utf8_length};
    use arrow::array::{GenericListArray, GenericStringArray, Int64Array, OffsetSizeTrait};
    use arrow::datatypes::Int32Type;

    fn test_string_utf8_length_template<OffsetType>()
    where
        OffsetType: OffsetSizeTrait,
    {
        let data = vec![Some("Hi!"), None, Some("👮")];
        let array: GenericStringArray<OffsetType> = GenericStringArray::from(data);

        let utf8_length_expected: Vec<Option<i64>> = vec![Some(3), None, Some(1)];
        assert_eq!(
            utf8_length(&array).unwrap(),
            Int64Array::from(utf8_length_expected)
        );
    }

    #[test]
    fn test_string_utf8_length_i32() {
        test_string_utf8_length_template::<i32>()
    }

    #[test]
    fn test_string_utf8_length_i64() {
        test_string_utf8_length_template::<i64>()
    }

    fn test_length_flattened_list_template<OffsetType>()
    where
        OffsetType: OffsetSizeTrait,
    {
        let array: GenericListArray<OffsetType> =
            GenericListArray::<OffsetType>::from_iter_primitive::<Int32Type, _, _>(vec![
                Some(vec![Some(1), Some(2), None]),
                Some(vec![Some(3)]),
                None,
            ]);

        assert_eq!(length_flattened(&array).unwrap(), 3 + 1);
    }

    #[test]
    fn test_length_flattened_list_i32() {
        test_length_flattened_list_template::<i32>()
    }

    #[test]
    fn test_length_flattened_list_i64() {
        test_length_flattened_list_template::<i64>()
    }
}
