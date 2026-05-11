use arrow::array::{
    Array, ArrayRef, AsArray, GenericListArray, LargeStringArray, MapArray, OffsetSizeTrait,
    RecordBatch, StringArray, StringViewArray, StructArray, new_null_array,
};

use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow::compute::{can_cast_types, cast, concat, take};
use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use log::warn;
use std::sync::Arc;

use crate::errors::DiscoParquetError;

/// Create an empty MapArray from an empty StructArray
fn create_empty_map_from_empty_struct(
    entries_field: &Field,
    array_nulls: Option<NullBuffer>,
) -> Result<ArrayRef, DiscoParquetError> {
    let map_entries_struct_fields = match entries_field.data_type() {
        DataType::Struct(fields) => fields.clone(),
        _ => {
            return Err(DiscoParquetError::SchemaCoercionError {
                message: format!(
                    "Map entries field for '{}' has type {:?}, but expected a Struct when creating empty array",
                    entries_field.name(),
                    entries_field.data_type()
                ),
            });
        }
    };

    let empty_columns: Vec<ArrayRef> = map_entries_struct_fields
        .iter()
        .map(|field| new_null_array(field.data_type(), 0))
        .collect();

    let empty_struct_array = StructArray::new(map_entries_struct_fields, empty_columns, None);

    let empty_offsets: OffsetBuffer<i32> =
        OffsetBuffer::new(Buffer::from_slice_ref([0i32; 1]).into());

    Ok(Arc::new(MapArray::new(
        entries_field.clone().into(),
        empty_offsets,
        empty_struct_array,
        array_nulls,
        false,
    )))
}

/// Cast the container type of List/Largelist array along with the inner datatype
/// Basically copy/pasta from arrow-rs which doesn't make this function public
fn recursively_coerce_list<I: OffsetSizeTrait, O: OffsetSizeTrait>(
    array: &GenericListArray<I>,
    field: &FieldRef,
) -> Result<ArrayRef, DiscoParquetError> {
    let values = array.values();
    let offsets = array.offsets();

    if !O::IS_LARGE && values.len() > i32::MAX as usize {
        return Err(DiscoParquetError::SchemaCoercionError {
            message: "LargeList too large to cast to List".into(),
        });
    }

    // Recursively cast values
    let values = coerce_array_recursive(values, field)?;
    let offsets: Vec<_> = offsets.iter().map(|x| O::usize_as(x.as_usize())).collect();

    // Safety: valid offsets and checked for overflow
    let offsets = unsafe { OffsetBuffer::new_unchecked(offsets.into()) };

    Ok(Arc::new(GenericListArray::<O>::new(
        Arc::clone(field),
        offsets,
        values,
        array.nulls().cloned(),
    )))
}

/// Helper function that takes a Generic list container and casts the inner datatype.
fn recursively_coerce_list_values<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    target_field: &FieldRef,
) -> Result<ArrayRef, DiscoParquetError> {
    let values = coerce_array_recursive(array.values(), target_field)?;
    Ok(Arc::new(GenericListArray::<O>::new(
        Arc::clone(target_field),
        array.offsets().clone(),
        values,
        array.nulls().cloned(),
    )))
}

/// Coerce a struct, already represented as an Array, to the target Map field
fn coerce_struct_to_map(
    source_struct_array: &StructArray,
    target_field: &Field,
) -> Result<ArrayRef, DiscoParquetError> {
    let num_rows = source_struct_array.len();
    let entries_field = match target_field.data_type() {
        DataType::Map(entries_field, _) => entries_field,
        _ => {
            return Err(DiscoParquetError::SchemaCoercionError {
                message: "Invalid map schema".to_owned(),
            });
        }
    };
    let map_entries_fields = match entries_field.data_type() {
        DataType::Struct(fields) => fields,
        other => {
            return Err(DiscoParquetError::SchemaCoercionError {
                message: format!(
                    "Map's entries field for '{}' has type {:?}, but expected a Struct",
                    entries_field.name(),
                    other
                ),
            });
        }
    };

    let [map_key_field, map_value_field] = &map_entries_fields[..] else {
        return Err(DiscoParquetError::SchemaCoercionError {
            message: format!(
                "Map's entries struct for field '{}' must have exactly two fields (key, value), but found {}",
                entries_field.name(),
                map_entries_fields.len()
            ),
        });
    };

    if !matches!(
        map_key_field.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return Err(DiscoParquetError::SchemaCoercionError {
            message: format!(
                "Map's key field for '{}' must be a string type (Utf8 or LargeUtf8), but found {:?}",
                target_field.name(),
                map_key_field.data_type()
            ),
        });
    }

    let num_struct_fields = source_struct_array.num_columns();
    if num_struct_fields == 0 {
        return create_empty_map_from_empty_struct(
            entries_field,
            source_struct_array.nulls().cloned(),
        );
    }

    let struct_field_names_str: Vec<&str> = source_struct_array
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();

    let all_map_keys: ArrayRef = {
        let all_map_keys_data: Vec<Option<&str>> = (0..num_rows)
            .flat_map(|_| struct_field_names_str.iter().copied().map(Some))
            .collect();

        match map_key_field.data_type() {
            DataType::Utf8 => Arc::new(StringArray::from_iter(all_map_keys_data)),
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from_iter(all_map_keys_data)),
            DataType::Utf8View => Arc::new(StringViewArray::from_iter(all_map_keys_data)),
            _ => {
                // This case should not be reached due to the earlier `if !matches!` check
                return Err(DiscoParquetError::SchemaCoercionError {
                    message: format!(
                        "Unsupported map key data type encountered after validation: {:?}",
                        map_key_field.data_type()
                    ),
                });
            }
        }
    };

    let coerced_column_arrays: Vec<ArrayRef> = source_struct_array
        .columns()
        .iter()
        .map(|source_sub_array_ref| coerce_array_recursive(source_sub_array_ref, map_value_field))
        .collect::<Result<Vec<ArrayRef>, DiscoParquetError>>()?;

    let interleaved_values: ArrayRef = {
        // Concatenate all coerced column arrays into a single flat array.
        // The `all_coerced_values` array will have length `num_struct_fields * num_rows`
        // and will look like [C0[0], C0[1], ..., C(num_struct_fields-1)[0], ...]
        let slice_of_coerced_refs: Vec<&dyn Array> = coerced_column_arrays
            .iter()
            .map(std::convert::AsRef::as_ref)
            .collect();
        let all_coerced_values = concat(&slice_of_coerced_refs)?;

        // Construct the indices array for `take` to achieve an interleaved order
        let interleaved_indices: Vec<u32> = (0..num_rows)
            .flat_map(|row_idx| {
                (0..num_struct_fields).map(move |col_idx| (col_idx * num_rows + row_idx) as u32)
            })
            .collect();
        let interleaved_indices_array =
            Arc::new(arrow::array::UInt32Array::from(interleaved_indices));

        // The final order is: [C0[0], C1[0], ..., C(num_struct_fields-1)[0], C0[1], C1[1], ...]
        take(
            all_coerced_values.as_ref(),
            interleaved_indices_array.as_ref(),
            None,
        )?
    };

    let offsets: OffsetBuffer<i32> = OffsetBuffer::new(
        (0..=num_rows as i32)
            .map(|i| i * (num_struct_fields as i32))
            .collect(),
    );

    let map_entries_array = StructArray::new(
        match entries_field.data_type() {
            DataType::Struct(fields) => fields.clone(),
            _ => unreachable!("Map entries field was already validated as a Struct earlier"),
        },
        vec![all_map_keys, interleaved_values],
        None,
    );

    Ok(Arc::new(MapArray::new(
        Arc::clone(entries_field),
        offsets,
        map_entries_array,
        source_struct_array.nulls().cloned(),
        false,
    )))
}

/// Coerce an arrow array recursively to match a target Field definition if it does not
/// already match.
pub fn coerce_array_recursive(
    array: &ArrayRef,
    target_field: &Field,
) -> Result<ArrayRef, DiscoParquetError> {
    let num_rows = array.len();
    let (source_dtype, target_dtype) = (array.data_type(), target_field.data_type());
    if source_dtype == target_dtype {
        return Ok(Arc::clone(array));
    }
    if can_cast_types(source_dtype, target_dtype) {
        match cast(array, target_dtype) {
            Ok(result) => return Ok(result),
            Err(err) => {
                warn!(
                    "Native casting failed unexpectedly from {source_dtype:?} to {target_dtype:?}
                    Falling back to custom implementation for datatype casting.
                    Error: {err:?}"
                );
            }
        }
    }
    match (source_dtype, target_dtype) {
        // Convert from Struct to Map
        (DataType::Struct(_), DataType::Map(_, _)) => {
            let struct_array =
                array
                    .as_struct_opt()
                    .ok_or_else(|| DiscoParquetError::SchemaCoercionError {
                        message: format!(
                            "Expected struct array for field '{}', but got {:?}",
                            target_field.name(),
                            array.data_type()
                        ),
                    })?;

            coerce_struct_to_map(struct_array, target_field)
        }
        // Convert recursively from struct to struct, handling missing fields in source struct
        (DataType::Struct(_), DataType::Struct(target_fields)) => {
            let source_struct_array =
                array
                    .as_struct_opt()
                    .ok_or_else(|| DiscoParquetError::SchemaCoercionError {
                        message: format!(
                            "Expected struct array for field '{}', but got {:?}",
                            target_field.name(),
                            array.data_type()
                        ),
                    })?;

            let mut coerced_struct_fields = Vec::with_capacity(target_fields.len());
            for target_sub_field in target_fields {
                if let Some(source_sub_array) =
                    source_struct_array.column_by_name(target_sub_field.name())
                {
                    let coerced_sub_array =
                        coerce_array_recursive(source_sub_array, target_sub_field)?;
                    coerced_struct_fields.push(coerced_sub_array);
                } else {
                    // Sub-field exists in target struct but not in source struct
                    if target_sub_field.is_nullable() {
                        let null_array = new_null_array(target_sub_field.data_type(), num_rows);
                        coerced_struct_fields.push(null_array);
                    } else {
                        return Err(DiscoParquetError::SchemaCoercionError {
                            message: format!(
                                "Non-nullable struct sub-field '{}' not found in source struct for field '{}'",
                                target_sub_field.name(),
                                target_field.name()
                            ),
                        });
                    }
                }
            }
            Ok(Arc::new(StructArray::new(
                target_fields.clone(),
                coerced_struct_fields,
                array.nulls().cloned(),
            )))
        }
        // Convert LargeList to LargeList recursively
        (DataType::LargeList(_), DataType::LargeList(target_element_field)) => {
            let large_list = array.as_list_opt::<i64>().ok_or_else(|| {
                DiscoParquetError::SchemaCoercionError {
                    message: format!(
                        "Expected large list array for field '{}', but got {:?}",
                        target_field.name(),
                        array.data_type()
                    ),
                }
            })?;
            recursively_coerce_list_values::<i64>(large_list, target_element_field)
        }
        // Convert List to List recursively
        (DataType::List(_), DataType::List(target_element_field)) => {
            let list = array.as_list_opt::<i32>().ok_or_else(|| {
                DiscoParquetError::SchemaCoercionError {
                    message: format!(
                        "Expected list array for field '{}', but got {:?}",
                        target_field.name(),
                        array.data_type()
                    ),
                }
            })?;
            recursively_coerce_list_values::<i32>(list, target_element_field)
        }
        // Convert LargeList to List recursively
        (DataType::LargeList(_), DataType::List(target_element_field)) => {
            let large_list = array.as_list_opt::<i64>().ok_or_else(|| {
                DiscoParquetError::SchemaCoercionError {
                    message: format!(
                        "Expected large list array for field '{}', but got {:?}",
                        target_field.name(),
                        array.data_type()
                    ),
                }
            })?;
            recursively_coerce_list::<i64, i32>(large_list, target_element_field)
        }
        // Convert List to LargeList recursively
        (DataType::List(_), DataType::LargeList(target_element_field)) => {
            let list = array.as_list_opt::<i32>().ok_or_else(|| {
                DiscoParquetError::SchemaCoercionError {
                    message: format!(
                        "Expected list array for field '{}', but got {:?}",
                        target_field.name(),
                        array.data_type()
                    ),
                }
            })?;
            recursively_coerce_list::<i32, i64>(list, target_element_field)
        }

        // Convert from Map to Map recursively
        (DataType::Map(_, _), DataType::Map(entries_field_for_map_type, _)) => {
            let source_map_array =
                array
                    .as_map_opt()
                    .ok_or_else(|| DiscoParquetError::SchemaCoercionError {
                        message: format!(
                            "Expected map array for field '{}', but got {:?}",
                            target_field.name(),
                            array.data_type()
                        ),
                    })?;

            let source_entries_struct_array: Arc<StructArray> =
                Arc::new(source_map_array.entries().clone());
            let source_entries_array_ref: ArrayRef = source_entries_struct_array;

            let coerced_entries: ArrayRef =
                coerce_array_recursive(&source_entries_array_ref, entries_field_for_map_type)?;

            let coerced_entries_struct = coerced_entries
                .as_struct_opt()
                .ok_or_else(|| DiscoParquetError::SchemaCoercionError {
                    message: "Coerced map entries array was not a StructArray as expected"
                        .to_owned(),
                })?
                .clone();
            Ok(Arc::new(MapArray::new(
                Arc::clone(entries_field_for_map_type),
                source_map_array.offsets().clone(),
                coerced_entries_struct,
                array.nulls().cloned(),
                false,
            )))
        }
        _ => {
            // For anything that fell through, we already know that arrow-rs cannot cast it
            Err(DiscoParquetError::SchemaCoercionError {
                message: format!("Unable to cast {source_dtype:?} to {target_dtype:?}"),
            })
        }
    }
}

/// Coerce the data in a single RecordBatch to conform to the given target schema. This requires the
/// data in the RecordBatch to contain only columns which exist as, or can be upcast to, columns in
/// the target schema. Structs and list or map types will also recursively be coerced.
pub fn coerce_record_batch_to_explicit_schema(
    batch: &RecordBatch,
    target_schema: &Schema,
) -> Result<RecordBatch, DiscoParquetError> {
    let mut coerced_arrays: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    let num_rows = batch.num_rows();

    for target_field in target_schema.fields() {
        if let Ok(array_index) = batch.schema().index_of(target_field.name()) {
            let source_array = batch.column(array_index);

            let coerced_array = coerce_array_recursive(source_array, target_field)?;
            coerced_arrays.push(coerced_array);
        } else {
            // Column exists in target_schema but not in this record batch
            if target_field.is_nullable() {
                let null_array = new_null_array(target_field.data_type(), num_rows);
                coerced_arrays.push(null_array);
            } else {
                return Err(DiscoParquetError::SchemaCoercionError {
                    message: format!(
                        "Column '{}' (non-nullable in super schema) not found in file",
                        target_field.name(),
                    ),
                });
            }
        }
    }
    Ok(RecordBatch::try_new(
        Arc::new(target_schema.clone()),
        coerced_arrays,
    )?)
}
