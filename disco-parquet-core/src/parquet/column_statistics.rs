//! The column chunk statistics stored in a Parquet footer, decoded the way `pyarrow` decodes them.
//!
//! These are the cheap statistics the writer put into the footer, not statistics computed by
//! scanning data. Reading them costs nothing beyond the footer, which is already in memory.
//!
//! The decoding mirrors Arrow C++'s `parquet::arrow::StatisticsAsScalars`, which is what
//! `pyarrow.parquet.Statistics.min` and `.max` are built on: the Arrow type of a value follows from
//! the column's physical and logical type alone, not from the Arrow schema a file may embed. So a
//! timestamp adjusted to UTC comes back with the time zone `"UTC"` rather than the zone it was
//! written with, and a `FLOAT16` or `UUID` column comes back as its raw fixed-size bytes.

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, StringArray, Time32MillisecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::i256;
use parquet::basic::{ConvertedType, LogicalType, SortOrder, TimeUnit, Type as PhysicalType};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;
use std::sync::Arc;

use crate::errors::DiscoParquetError;

/// The time zone a timestamp that is adjusted to UTC is decoded with, as Arrow C++ does.
const UTC: &str = "UTC";

/// The statistics of a column chunk, if the footer holds any that can be trusted.
///
/// Like Arrow C++, statistics are withheld for a column whose sort order is undefined (for example
/// `INT96` or `INTERVAL`), because their min and max cannot be interpreted. So are the deprecated
/// min and max of an unsigned column (strings, binary, unsigned integers): old writers computed
/// them with a signed comparison.
pub fn footer_statistics(column: &ColumnChunkMetaData) -> Option<&Statistics> {
    let order = column.column_descr().sort_order();
    column.statistics().filter(|statistics| match order {
        SortOrder::SIGNED | SortOrder::TOTAL_ORDER => true,
        SortOrder::UNSIGNED => !(statistics.is_min_max_deprecated() && has_min_max(statistics)),
        SortOrder::UNDEFINED | SortOrder::INT96_TIMESTAMP => false,
    })
}

/// Whether the statistics hold both a min and a max.
pub fn has_min_max(statistics: &Statistics) -> bool {
    statistics.min_bytes_opt().is_some() && statistics.max_bytes_opt().is_some()
}

/// The logical type of a column, derived from its legacy converted type if the footer has no
/// logical type, as Arrow C++ does for files written before logical types existed.
pub fn effective_logical_type(descr: &ColumnDescriptor) -> Option<LogicalType> {
    if let Some(logical_type) = descr.logical_type_ref() {
        return Some(logical_type.clone());
    }
    let timestamp = |unit| LogicalType::timestamp(true, unit);
    let time = |unit| LogicalType::time(true, unit);
    match descr.converted_type() {
        ConvertedType::UTF8 => Some(LogicalType::String),
        ConvertedType::ENUM => Some(LogicalType::Enum),
        ConvertedType::JSON => Some(LogicalType::Json),
        ConvertedType::BSON => Some(LogicalType::Bson),
        ConvertedType::DATE => Some(LogicalType::Date),
        ConvertedType::DECIMAL => Some(LogicalType::decimal(
            descr.type_scale(),
            descr.type_precision(),
        )),
        ConvertedType::TIME_MILLIS => Some(time(TimeUnit::MILLIS)),
        ConvertedType::TIME_MICROS => Some(time(TimeUnit::MICROS)),
        ConvertedType::TIMESTAMP_MILLIS => Some(timestamp(TimeUnit::MILLIS)),
        ConvertedType::TIMESTAMP_MICROS => Some(timestamp(TimeUnit::MICROS)),
        ConvertedType::INT_8 => Some(LogicalType::integer(8, true)),
        ConvertedType::INT_16 => Some(LogicalType::integer(16, true)),
        ConvertedType::INT_32 => Some(LogicalType::integer(32, true)),
        ConvertedType::INT_64 => Some(LogicalType::integer(64, true)),
        ConvertedType::UINT_8 => Some(LogicalType::integer(8, false)),
        ConvertedType::UINT_16 => Some(LogicalType::integer(16, false)),
        ConvertedType::UINT_32 => Some(LogicalType::integer(32, false)),
        ConvertedType::UINT_64 => Some(LogicalType::integer(64, false)),
        ConvertedType::NONE
        | ConvertedType::INTERVAL
        | ConvertedType::LIST
        | ConvertedType::MAP
        | ConvertedType::MAP_KEY_VALUE => None,
    }
}

/// The name of a logical type, spelled as `pyarrow.parquet.ParquetLogicalType.type` spells it.
/// `None` for a column without a logical type.
pub fn logical_type_name(logical_type: Option<&LogicalType>) -> Option<&'static str> {
    Some(match logical_type? {
        LogicalType::String => "STRING",
        LogicalType::Map => "MAP",
        LogicalType::List => "LIST",
        LogicalType::Enum => "ENUM",
        LogicalType::Decimal(_) => "DECIMAL",
        LogicalType::Date => "DATE",
        LogicalType::Time(_) => "TIME",
        LogicalType::Timestamp(_) => "TIMESTAMP",
        LogicalType::Integer(_) => "INT",
        LogicalType::Json => "JSON",
        LogicalType::Bson => "BSON",
        LogicalType::Uuid => "UUID",
        LogicalType::Float16 => "FLOAT16",
        LogicalType::Variant(_) => "VARIANT",
        LogicalType::Geometry(_) => "GEOMETRY",
        LogicalType::Geography(_) => "GEOGRAPHY",
        LogicalType::Unknown => "NULL",
        _ => "UNKNOWN",
    })
}

/// Decode one encoded statistics value (a min or a max, as stored in the footer) of the column
/// described by `descr` into a one-element Arrow array of the type Arrow C++ would give it.
///
/// # Errors
///
/// [`DiscoParquetError::InvalidMetadata`] if the bytes do not fit the column's type, or the
/// combination of physical and logical type has no Arrow equivalent (Arrow C++ refuses those too).
pub fn decode_statistics_value(
    descr: &ColumnDescriptor,
    bytes: &[u8],
) -> Result<ArrayRef, DiscoParquetError> {
    let logical_type = effective_logical_type(descr);
    let unsupported = || {
        DiscoParquetError::InvalidMetadata(format!(
            "Cannot decode the statistics of column '{}': physical type {} with logical type {:?} \
             is not supported",
            descr.path().string(),
            descr.physical_type(),
            logical_type,
        ))
    };
    let array: ArrayRef = match descr.physical_type() {
        PhysicalType::BOOLEAN => {
            let [value] = fixed_width::<1>(descr, bytes)?;
            Arc::new(BooleanArray::from(vec![value != 0]))
        }
        PhysicalType::FLOAT => Arc::new(Float32Array::from(vec![f32::from_le_bytes(fixed_width(
            descr, bytes,
        )?)])),
        PhysicalType::DOUBLE => Arc::new(Float64Array::from(vec![f64::from_le_bytes(
            fixed_width(descr, bytes)?,
        )])),
        PhysicalType::INT32 => {
            let value = i32::from_le_bytes(fixed_width(descr, bytes)?);
            // The casts reinterpret the stored bits as the logical type, as Arrow C++ does: an
            // unsigned column stores its values in a signed physical type.
            match &logical_type {
                None => Arc::new(Int32Array::from(vec![value])),
                Some(LogicalType::Integer(int)) => match (int.bit_width, int.is_signed) {
                    (8, true) => Arc::new(Int8Array::from(vec![value as i8])),
                    (16, true) => Arc::new(Int16Array::from(vec![value as i16])),
                    (32, true) => Arc::new(Int32Array::from(vec![value])),
                    (8, false) => Arc::new(UInt8Array::from(vec![value as u8])),
                    (16, false) => Arc::new(UInt16Array::from(vec![value as u16])),
                    (32, false) => Arc::new(UInt32Array::from(vec![value as u32])),
                    _ => return Err(unsupported()),
                },
                Some(LogicalType::Date) => Arc::new(Date32Array::from(vec![value])),
                Some(LogicalType::Time(time)) if time.unit == TimeUnit::MILLIS => {
                    Arc::new(Time32MillisecondArray::from(vec![value]))
                }
                Some(LogicalType::Decimal(decimal)) => {
                    decimal_array(i256::from(value), decimal.precision, decimal.scale)?
                }
                Some(_) => return Err(unsupported()),
            }
        }
        PhysicalType::INT64 => {
            let value = i64::from_le_bytes(fixed_width(descr, bytes)?);
            match &logical_type {
                None => Arc::new(Int64Array::from(vec![value])),
                Some(LogicalType::Integer(int)) => match (int.bit_width, int.is_signed) {
                    (64, true) => Arc::new(Int64Array::from(vec![value])),
                    (64, false) => Arc::new(UInt64Array::from(vec![value as u64])),
                    _ => return Err(unsupported()),
                },
                Some(LogicalType::Time(time)) => match time.unit {
                    TimeUnit::MICROS => Arc::new(Time64MicrosecondArray::from(vec![value])),
                    TimeUnit::NANOS => Arc::new(Time64NanosecondArray::from(vec![value])),
                    TimeUnit::MILLIS => return Err(unsupported()),
                },
                Some(LogicalType::Timestamp(timestamp)) => {
                    let tz = timestamp.is_adjusted_to_u_t_c.then_some(UTC);
                    match timestamp.unit {
                        TimeUnit::MILLIS => Arc::new(
                            TimestampMillisecondArray::from(vec![value]).with_timezone_opt(tz),
                        ),
                        TimeUnit::MICROS => Arc::new(
                            TimestampMicrosecondArray::from(vec![value]).with_timezone_opt(tz),
                        ),
                        TimeUnit::NANOS => Arc::new(
                            TimestampNanosecondArray::from(vec![value]).with_timezone_opt(tz),
                        ),
                    }
                }
                Some(LogicalType::Decimal(decimal)) => {
                    decimal_array(i256::from(value), decimal.precision, decimal.scale)?
                }
                Some(_) => return Err(unsupported()),
            }
        }
        physical @ (PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY) => {
            match &logical_type {
                Some(LogicalType::Decimal(decimal)) => {
                    decimal_from_be_bytes(descr, bytes, decimal.precision, decimal.scale)?
                }
                // A fixed-length column stays raw bytes whatever its logical type (`FLOAT16`,
                // `UUID`, ...), as in Arrow C++.
                _ if physical == PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                    Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::once(bytes))?)
                }
                Some(LogicalType::String) => {
                    let value = std::str::from_utf8(bytes).map_err(|err| {
                        DiscoParquetError::InvalidMetadata(format!(
                            "Statistics value of string column '{}' is not valid UTF-8: {err}",
                            descr.path().string()
                        ))
                    })?;
                    Arc::new(StringArray::from(vec![value]))
                }
                _ => Arc::new(BinaryArray::from(vec![bytes])),
            }
        }
        PhysicalType::INT96 => return Err(unsupported()),
    };
    Ok(array)
}

/// The bytes of a fixed-width value, or an error naming the column if there are not exactly `N`.
fn fixed_width<const N: usize>(
    descr: &ColumnDescriptor,
    bytes: &[u8],
) -> Result<[u8; N], DiscoParquetError> {
    bytes.try_into().map_err(|_| {
        DiscoParquetError::InvalidMetadata(format!(
            "Statistics value of column '{}' has {} bytes, but its physical type {} takes {N}",
            descr.path().string(),
            bytes.len(),
            descr.physical_type(),
        ))
    })
}

/// A decimal with the given unscaled value: 128 bits wide for a precision up to 38, as Arrow C++
/// chooses, 256 bits beyond (or if the value does not fit).
fn decimal_array(value: i256, precision: i32, scale: i32) -> Result<ArrayRef, DiscoParquetError> {
    let (precision, scale) = decimal_precision_and_scale(precision, scale)?;
    Ok(match value.to_i128() {
        Some(value) if precision <= 38 => {
            Arc::new(Decimal128Array::from(vec![value]).with_precision_and_scale(precision, scale)?)
        }
        _ => {
            Arc::new(Decimal256Array::from(vec![value]).with_precision_and_scale(precision, scale)?)
        }
    })
}

/// A decimal stored as a big-endian two's complement integer of any width up to 32 bytes.
fn decimal_from_be_bytes(
    descr: &ColumnDescriptor,
    bytes: &[u8],
    precision: i32,
    scale: i32,
) -> Result<ArrayRef, DiscoParquetError> {
    if bytes.len() > 32 {
        return Err(DiscoParquetError::InvalidMetadata(format!(
            "Statistics value of decimal column '{}' has {} bytes, more than a 256-bit decimal holds",
            descr.path().string(),
            bytes.len()
        )));
    }
    let negative = bytes.first().is_some_and(|byte| byte & 0x80 != 0);
    let mut extended = [if negative { 0xFF } else { 0x00 }; 32];
    extended[32 - bytes.len()..].copy_from_slice(bytes);
    decimal_array(i256::from_be_bytes(extended), precision, scale)
}

fn decimal_precision_and_scale(precision: i32, scale: i32) -> Result<(u8, i8), DiscoParquetError> {
    match (u8::try_from(precision), i8::try_from(scale)) {
        (Ok(precision), Ok(scale)) => Ok((precision, scale)),
        _ => Err(DiscoParquetError::InvalidMetadata(format!(
            "Decimal precision {precision} or scale {scale} is out of range"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use arrow::datatypes::{DataType, TimeUnit as ArrowTimeUnit};
    use parquet::basic::Repetition;
    use parquet::schema::types::{ColumnPath, Type};

    fn descr(
        physical: PhysicalType,
        logical: Option<LogicalType>,
        length: i32,
        precision: i32,
        scale: i32,
    ) -> ColumnDescriptor {
        let primitive = Type::primitive_type_builder("col", physical)
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(logical)
            .with_length(length)
            .with_precision(precision)
            .with_scale(scale)
            .build()
            .unwrap();
        ColumnDescriptor::new(Arc::new(primitive), 1, 0, ColumnPath::from("col"))
    }

    #[test]
    fn deprecated_min_max_of_unsigned_columns_are_withheld() {
        let stats = |deprecated, min| {
            parquet::file::statistics::Statistics::int32(min, min, None, Some(1), deprecated)
        };
        let has_statistics = |logical: Option<LogicalType>, statistics| {
            let descr = Arc::new(descr(PhysicalType::INT32, logical, -1, -1, -1));
            let column = ColumnChunkMetaData::builder(descr)
                .set_statistics(statistics)
                .build()
                .unwrap();
            footer_statistics(&column).is_some()
        };
        let unsigned = || Some(LogicalType::integer(8, false));
        assert!(!has_statistics(unsigned(), stats(true, Some(1))));
        assert!(has_statistics(unsigned(), stats(false, Some(1))));
        // Only a null count: nothing to distrust.
        assert!(has_statistics(unsigned(), stats(true, None)));
        assert!(has_statistics(None, stats(true, Some(1))));
    }

    #[test]
    fn unsigned_int32_is_reinterpreted() {
        let d = descr(
            PhysicalType::INT32,
            Some(LogicalType::integer(32, false)),
            -1,
            -1,
            -1,
        );
        let array = decode_statistics_value(&d, &(-1i32).to_le_bytes()).unwrap();
        let array = array.as_any().downcast_ref::<UInt32Array>().unwrap();
        assert_eq!(array.value(0), u32::MAX);
    }

    #[test]
    fn utc_timestamp_gets_utc_zone() {
        let d = descr(
            PhysicalType::INT64,
            Some(LogicalType::timestamp(true, TimeUnit::MICROS)),
            -1,
            -1,
            -1,
        );
        let array = decode_statistics_value(&d, &5i64.to_le_bytes()).unwrap();
        assert_eq!(
            array.data_type(),
            &DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into()))
        );
    }

    #[test]
    fn negative_fixed_len_decimal_is_sign_extended() {
        let d = descr(
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            Some(LogicalType::decimal(2, 5)),
            3,
            5,
            2,
        );
        // -456 as a 3-byte big-endian two's complement integer.
        let array = decode_statistics_value(&d, &[0xFF, 0xFE, 0x38]).unwrap();
        let array = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(array.value(0), -456);
        assert_eq!((array.precision(), array.scale()), (5, 2));
    }

    #[test]
    fn wrong_width_is_an_error() {
        let d = descr(PhysicalType::INT64, None, -1, -1, -1);
        assert!(decode_statistics_value(&d, &[1, 2, 3]).is_err());
    }

    #[test]
    fn int96_cannot_be_decoded() {
        let d = descr(PhysicalType::INT96, None, -1, -1, -1);
        assert!(decode_statistics_value(&d, &[0; 12]).is_err());
    }
}
