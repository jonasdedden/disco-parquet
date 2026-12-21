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
use parquet::basic::{ConvertedType, LogicalType, SortOrder, Type as PhysicalType};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;
use std::sync::Arc;

use crate::errors::DiscoParquetError;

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

/// The name of a logical type, spelled as `pyarrow.parquet.ParquetLogicalType.type` spells it.
/// arrow-rs fills in the converted type from the logical type for newer files too. Only
/// annotations that have no legacy equivalent (including nanoseconds) need a separate check.
pub fn logical_type_name(descr: &ColumnDescriptor) -> Option<&'static str> {
    use ConvertedType::*;
    Some(match descr.converted_type() {
        UTF8 => "STRING",
        ENUM => "ENUM",
        JSON => "JSON",
        BSON => "BSON",
        DATE => "DATE",
        DECIMAL => "DECIMAL",
        TIME_MILLIS | TIME_MICROS => "TIME",
        TIMESTAMP_MILLIS | TIMESTAMP_MICROS => "TIMESTAMP",
        INT_8 | INT_16 | INT_32 | INT_64 | UINT_8 | UINT_16 | UINT_32 | UINT_64 => "INT",
        _ => match descr.logical_type_ref()? {
            LogicalType::Time(_) => "TIME",
            LogicalType::Timestamp(_) => "TIMESTAMP",
            LogicalType::Uuid => "UUID",
            LogicalType::Float16 => "FLOAT16",
            LogicalType::Variant(_) => "VARIANT",
            LogicalType::Geometry(_) => "GEOMETRY",
            LogicalType::Geography(_) => "GEOGRAPHY",
            LogicalType::Unknown => "NULL",
            _ => "UNKNOWN",
        },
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
    use ConvertedType as C;
    use PhysicalType as P;
    let logical = descr.logical_type_ref();
    // Legacy timestamps are UTC. A modern timestamp can instead represent a local time.
    let tz = match logical {
        Some(LogicalType::Timestamp(t)) if !t.is_adjusted_to_u_t_c => None,
        _ => Some("UTC"),
    };
    let int32 = || fixed_width(descr, bytes).map(i32::from_ne_bytes);
    let int64 = || fixed_width(descr, bytes).map(i64::from_ne_bytes);
    let array: ArrayRef = match (descr.physical_type(), descr.converted_type()) {
        (P::BOOLEAN, _) => {
            let [value] = fixed_width::<1>(descr, bytes)?;
            Arc::new(BooleanArray::from(vec![value != 0]))
        }
        (P::FLOAT, _) => Arc::new(Float32Array::from(vec![f32::from_ne_bytes(fixed_width(
            descr, bytes,
        )?)])),
        (P::DOUBLE, _) => Arc::new(Float64Array::from(vec![f64::from_ne_bytes(fixed_width(
            descr, bytes,
        )?)])),
        // Statistics exposes native integers. Unsigned values use the same bits.
        (P::INT32, C::INT_8) => Arc::new(Int8Array::from(vec![int32()? as i8])),
        (P::INT32, C::INT_16) => Arc::new(Int16Array::from(vec![int32()? as i16])),
        (P::INT32, C::INT_32 | C::NONE) => Arc::new(Int32Array::from(vec![int32()?])),
        (P::INT32, C::UINT_8) => Arc::new(UInt8Array::from(vec![int32()? as u8])),
        (P::INT32, C::UINT_16) => Arc::new(UInt16Array::from(vec![int32()? as u16])),
        (P::INT32, C::UINT_32) => Arc::new(UInt32Array::from(vec![int32()? as u32])),
        (P::INT64, C::UINT_64) => Arc::new(UInt64Array::from(vec![int64()? as u64])),
        (P::INT32, C::DATE) => Arc::new(Date32Array::from(vec![int32()?])),
        (P::INT32, C::TIME_MILLIS) => Arc::new(Time32MillisecondArray::from(vec![int32()?])),
        (P::INT64, C::TIME_MICROS) => Arc::new(Time64MicrosecondArray::from(vec![int64()?])),
        (P::INT64, C::TIMESTAMP_MILLIS) => {
            Arc::new(TimestampMillisecondArray::from(vec![int64()?]).with_timezone_opt(tz))
        }
        (P::INT64, C::TIMESTAMP_MICROS) => {
            Arc::new(TimestampMicrosecondArray::from(vec![int64()?]).with_timezone_opt(tz))
        }
        (P::INT64, C::NONE) if matches!(logical, Some(LogicalType::Time(_))) => {
            Arc::new(Time64NanosecondArray::from(vec![int64()?]))
        }
        (P::INT64, C::NONE) if matches!(logical, Some(LogicalType::Timestamp(_))) => {
            Arc::new(TimestampNanosecondArray::from(vec![int64()?]).with_timezone_opt(tz))
        }
        (P::INT64, C::INT_64 | C::NONE) => Arc::new(Int64Array::from(vec![int64()?])),
        (_, C::DECIMAL) => {
            let value = match descr.physical_type() {
                P::INT32 => i256::from(int32()?),
                P::INT64 => i256::from(int64()?),
                _ => decimal_from_be_bytes(descr, bytes)?,
            };
            let (Ok(precision), Ok(scale)) = (
                u8::try_from(descr.type_precision()),
                i8::try_from(descr.type_scale()),
            ) else {
                return Err(DiscoParquetError::InvalidMetadata(
                    "Decimal precision or scale out of range".to_owned(),
                ));
            };
            decimal_array(value, precision, scale)?
        }
        // arrow-rs reads JSON as Utf8 and FLOAT16 as a number. PyArrow's footer API
        // returns bytes for both, as it does for UUID.
        (P::BYTE_ARRAY, C::UTF8) => {
            let value = std::str::from_utf8(bytes).map_err(|err| {
                DiscoParquetError::InvalidMetadata(format!(
                    "Statistics value of string column '{}' is not valid UTF-8: {err}",
                    descr.path().string()
                ))
            })?;
            Arc::new(StringArray::from_iter_values([value]))
        }
        (P::BYTE_ARRAY, _) => Arc::new(BinaryArray::from_iter_values([bytes])),
        (P::FIXED_LEN_BYTE_ARRAY, _) => {
            Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::once(bytes))?)
        }
        _ => {
            return Err(DiscoParquetError::InvalidMetadata(format!(
                "Cannot decode statistics for column '{}' of type {}",
                descr.path().string(),
                descr.physical_type()
            )));
        }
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
fn decimal_array(value: i256, precision: u8, scale: i8) -> Result<ArrayRef, DiscoParquetError> {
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
) -> Result<i256, DiscoParquetError> {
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
    Ok(i256::from_be_bytes(extended))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use arrow::datatypes::{DataType, TimeUnit as ArrowTimeUnit};
    use parquet::basic::{Repetition, TimeUnit};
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
    fn legacy_unsigned_and_timestamp_annotations() {
        let legacy = |converted| {
            let primitive = Type::primitive_type_builder("col", PhysicalType::INT64)
                .with_converted_type(converted)
                .build()
                .unwrap();
            ColumnDescriptor::new(Arc::new(primitive), 0, 0, ColumnPath::from("col"))
        };
        let unsigned = legacy(ConvertedType::UINT_64);
        assert_eq!(logical_type_name(&unsigned), Some("INT"));
        let array = decode_statistics_value(&unsigned, &(-1i64).to_ne_bytes()).unwrap();
        assert_eq!(
            array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            u64::MAX
        );
        let timestamp = legacy(ConvertedType::TIMESTAMP_MILLIS);
        assert_eq!(logical_type_name(&timestamp), Some("TIMESTAMP"));
        let array = decode_statistics_value(&timestamp, &0i64.to_ne_bytes()).unwrap();
        assert_eq!(
            array.data_type(),
            &DataType::Timestamp(ArrowTimeUnit::Millisecond, Some("UTC".into()))
        );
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
