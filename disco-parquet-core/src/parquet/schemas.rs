use crate::errors::DiscoParquetError;
use arrow::array::{
    Array, ArrayRef, AsArray, GenericListArray, LargeStringArray, MapArray, OffsetSizeTrait,
    RecordBatch, RecordBatchOptions, StringArray, StringViewArray, StructArray, UInt32Array,
    new_empty_array, new_null_array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{can_cast_types, cast, concat, take};
use arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use log::warn;
use std::sync::Arc;

fn coercion_error(message: String) -> DiscoParquetError {
    DiscoParquetError::SchemaCoercionError { message }
}

/// Coerce the values recursively first. Arrow can then cast just the offset width, if needed.
fn coerce_list<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    field: &FieldRef,
    target: &DataType,
) -> Result<ArrayRef, DiscoParquetError> {
    let values = coerce_array_recursive(list.values(), field)?;
    let list = GenericListArray::try_new(
        Arc::clone(field),
        list.offsets().clone(),
        values,
        list.nulls().cloned(),
    )?;
    if list.data_type() == target {
        Ok(Arc::new(list))
    } else {
        Ok(cast(&list, target)?)
    }
}

/// Each struct row becomes a map whose keys are the struct field names in order.
fn coerce_struct_to_map(
    source: &StructArray,
    entries: &FieldRef,
) -> Result<ArrayRef, DiscoParquetError> {
    let DataType::Struct(fields) = entries.data_type() else {
        return Err(coercion_error("Map entries must be a struct".to_owned()));
    };
    let [key, value] = &fields[..] else {
        return Err(coercion_error(
            "Map entries must have a key and a value".to_owned(),
        ));
    };
    let width = source.num_columns();
    let rows = source.len();
    let offsets = OffsetBuffer::<i32>::try_from_repeated_length(width, rows)
        .map_err(|err| coercion_error(format!("Too many map entries: {err}")))?;
    let names = source
        .fields()
        .iter()
        .cycle()
        .take(width * rows)
        .map(|field| field.name().as_str());
    let keys: ArrayRef = match key.data_type() {
        DataType::Utf8 => Arc::new(StringArray::from_iter_values(names)),
        DataType::LargeUtf8 => Arc::new(LargeStringArray::from_iter_values(names)),
        DataType::Utf8View => Arc::new(StringViewArray::from_iter_values(names)),
        other => {
            return Err(coercion_error(format!(
                "Map keys must be strings, got {other:?}"
            )));
        }
    };

    let values = if width == 0 {
        new_empty_array(value.data_type())
    } else {
        let columns = source
            .columns()
            .iter()
            .map(|column| coerce_array_recursive(column, value))
            .collect::<Result<Vec<_>, _>>()?;
        // Transpose column-major values into map entry order. The i32 offsets above already
        // checked the number of entries, so every index fits in a u32.
        let columns: Vec<&dyn Array> = columns.iter().map(AsRef::as_ref).collect();
        let mut indices = Vec::with_capacity(width * rows);
        for row in 0..rows {
            indices.extend((0..width).map(|col| (col * rows + row) as u32));
        }
        take(
            concat(&columns)?.as_ref(),
            &UInt32Array::from(indices),
            None,
        )?
    };
    let pairs = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
    Ok(Arc::new(MapArray::try_new(
        Arc::clone(entries),
        offsets,
        pairs,
        source.nulls().cloned(),
        false,
    )?))
}

/// Record batches and nested structs both match fields by name and fill missing nullable fields.
fn coerce_field(
    source: Option<&ArrayRef>,
    field: &Field,
    rows: usize,
) -> Result<ArrayRef, DiscoParquetError> {
    match source {
        Some(array) => coerce_array_recursive(array, field),
        None if field.is_nullable() => Ok(new_null_array(field.data_type(), rows)),
        None => Err(coercion_error(format!(
            "Column '{}' (non-nullable in super schema) not found in file",
            field.name()
        ))),
    }
}

/// Prefer Arrow's native casts, falling back to recursive coercion for nested types it cannot cast.
pub fn coerce_array_recursive(
    array: &ArrayRef,
    target_field: &Field,
) -> Result<ArrayRef, DiscoParquetError> {
    let (source, target) = (array.data_type(), target_field.data_type());
    if source == target {
        return Ok(Arc::clone(array));
    }
    if can_cast_types(source, target) {
        match cast(array, target) {
            Ok(result) => return Ok(result),
            Err(err) => warn!(
                "Native cast from {source:?} to {target:?} failed: {err}; trying recursive coercion"
            ),
        }
    }
    match (source, target) {
        (DataType::Struct(_), DataType::Map(entries, _)) => {
            coerce_struct_to_map(array.as_struct(), entries)
        }
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let source = array.as_struct();
            let columns = fields
                .iter()
                .map(|field| coerce_field(source.column_by_name(field.name()), field, source.len()))
                .collect::<Result<_, _>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                columns,
                source.nulls().cloned(),
                source.len(),
            )?))
        }
        (DataType::List(_), DataType::List(field) | DataType::LargeList(field)) => {
            coerce_list(array.as_list::<i32>(), field, target)
        }
        (DataType::LargeList(_), DataType::List(field) | DataType::LargeList(field)) => {
            coerce_list(array.as_list::<i64>(), field, target)
        }
        (DataType::Map(_, _), DataType::Map(entries, sorted)) => {
            let map = array.as_map();
            let pairs: ArrayRef = Arc::new(map.entries().clone());
            let pairs = coerce_array_recursive(&pairs, entries)?;
            let pairs = pairs
                .as_struct_opt()
                .ok_or_else(|| coercion_error("Map entries must be a struct".to_owned()))?;
            Ok(Arc::new(MapArray::try_new(
                Arc::clone(entries),
                map.offsets().clone(),
                pairs.clone(),
                map.nulls().cloned(),
                *sorted,
            )?))
        }
        _ => Err(coercion_error(format!(
            "Unable to cast {source:?} to {target:?}"
        ))),
    }
}

/// Coerce a batch to the requested schema, retaining its row count even for zero columns.
pub fn coerce_record_batch_to_explicit_schema(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
) -> Result<RecordBatch, DiscoParquetError> {
    let source = batch.schema_ref();
    let columns = target_schema
        .fields()
        .iter()
        .map(|field| {
            let column = source
                .column_with_name(field.name())
                .map(|(i, _)| batch.column(i));
            coerce_field(column, field, batch.num_rows())
        })
        .collect::<Result<_, _>>()?;
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(target_schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}
