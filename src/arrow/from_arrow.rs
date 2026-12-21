//! `ArrayRef → LogicalColumn` conversion.
//!
//! Converts an Arrow [`ArrayRef`] to a Helium [`LogicalColumn`]. Always
//! produces **recursive-shaped** variants (`Nullable`, `List`, `Struct`, etc.) —
//! never legacy flat variants. The legacy flat variants are only emitted by legacy Helium readers.
//!
//! # Null handling
//!
//! Arrow uses expanded representation (full-length buffer + null bitmap).
//! Helium `Nullable` uses compact inner storage (only non-null rows).
//! This module contracts the Arrow representation: it extracts only the valid
//! rows from the Arrow array to form the compact Helium inner column.
//!
//! A null where the target type does not allow one is an error. What Arrow stores in
//! its place, usually 0 or an empty string, must never end up in a file.

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal256Array, DictionaryArray,
    FixedSizeBinaryArray, Float16Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, ListArray, MapArray, PrimitiveArray, StringArray, StructArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array, UnionArray,
};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType as ArrowDataType, DurationMicrosecondType,
    DurationMillisecondType, DurationNanosecondType, DurationSecondType, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, UInt32Type, UnionMode,
};

use crate::core::I256;
use crate::core::coder::ColumnData;
use crate::core::error::{HeliumError, Result};
use crate::core::schema::{FieldSpec, LogicalColumn, LogicalType};

/// Convert an Arrow [`ArrayRef`] to a Helium [`LogicalColumn`].
///
/// The `hint` parameter provides the target Helium `LogicalType`, which is
/// used to guide the conversion (e.g., to distinguish `Dictionary`
/// from `Primitive` or `Utf8` values).
///
/// When `hint` is `None`, the conversion is purely Arrow-schema-driven and
/// always produces recursive-shaped output.
///
/// # Inverse direction note
///
/// The returned `LogicalColumn` is always recursive-shaped:
/// - `Nullable { present, value }`
/// - `List { offsets, values }`
pub fn from_arrow_array(array: &ArrayRef, hint: &LogicalType) -> Result<LogicalColumn> {
    from_arrow_inner(array, hint)
}

fn from_arrow_inner(array: &ArrayRef, hint: &LogicalType) -> Result<LogicalColumn> {
    // Check if the array has nulls; if so, wrap in Nullable
    // UNLESS the hint is already Nullable (then extract present from the
    // null buffer and delegate to the inner type).
    if let LogicalType::Nullable { inner } = hint {
        return from_arrow_nullable(array, inner);
    }

    if array.null_count() > 0 {
        return Err(null_err(array));
    }

    match (array.data_type(), hint) {
        // ------------------------------------------------------------------ //
        // Primitive types                                                     //
        // ------------------------------------------------------------------ //
        (ArrowDataType::Int8, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int8Array>()
                .ok_or_else(|| type_err("Int8"))?;
            Ok(LogicalColumn::Primitive(ColumnData::I8(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::Int16, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int16Array>()
                .ok_or_else(|| type_err("Int16"))?;
            Ok(LogicalColumn::Primitive(ColumnData::I16(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::Int32, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| type_err("Int32"))?;
            Ok(LogicalColumn::Primitive(ColumnData::I32(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::Int64, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| type_err("Int64"))?;
            Ok(LogicalColumn::Primitive(ColumnData::I64(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::UInt8, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .ok_or_else(|| type_err("UInt8"))?;
            Ok(LogicalColumn::Primitive(ColumnData::U8(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::UInt16, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or_else(|| type_err("UInt16"))?;
            Ok(LogicalColumn::Primitive(ColumnData::U16(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::UInt32, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| type_err("UInt32"))?;
            Ok(LogicalColumn::Primitive(ColumnData::U32(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::UInt64, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| type_err("UInt64"))?;
            Ok(LogicalColumn::Primitive(ColumnData::U64(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::Float16, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<Float16Array>()
                .ok_or_else(|| type_err("Float16"))?;
            Ok(LogicalColumn::Primitive(ColumnData::F16(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::Float32, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| type_err("Float32"))?;
            Ok(LogicalColumn::Primitive(ColumnData::F32(
                arr.values().to_vec(),
            )))
        }
        (ArrowDataType::Float64, LogicalType::Primitive { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| type_err("Float64"))?;
            Ok(LogicalColumn::Primitive(ColumnData::F64(
                arr.values().to_vec(),
            )))
        }

        // ------------------------------------------------------------------ //
        // Utf8 and Binary                                                     //
        // ------------------------------------------------------------------ //
        (ArrowDataType::Utf8, LogicalType::Utf8) => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| type_err("Utf8"))?;
            let strings: Vec<String> = (0..arr.len()).map(|i| arr.value(i).to_string()).collect();
            Ok(LogicalColumn::Utf8(strings))
        }
        (ArrowDataType::Binary, LogicalType::Binary) => {
            let arr = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| type_err("Binary"))?;
            let blobs: Vec<Vec<u8>> = (0..arr.len()).map(|i| arr.value(i).to_vec()).collect();
            Ok(LogicalColumn::Binary(blobs))
        }

        // ------------------------------------------------------------------ //
        // List                                                                //
        // ------------------------------------------------------------------ //
        (ArrowDataType::List(_), LogicalType::List { inner }) => from_arrow_list(array, inner),

        // ------------------------------------------------------------------ //
        // Map                                                                 //
        // ------------------------------------------------------------------ //
        (
            ArrowDataType::Map(_, _),
            LogicalType::Map {
                key: key_lt,
                value: val_lt,
            },
        ) => from_arrow_map(array, key_lt, val_lt),

        // ------------------------------------------------------------------ //
        // Struct                                                              //
        // ------------------------------------------------------------------ //
        (
            ArrowDataType::Struct(_),
            LogicalType::Struct {
                fields: spec_fields,
            },
        ) => from_arrow_struct(array, spec_fields),

        // ------------------------------------------------------------------ //
        // Union (dense)                                                       //
        // ------------------------------------------------------------------ //
        (ArrowDataType::Union(_, UnionMode::Dense), LogicalType::Union { variants }) => {
            from_arrow_union(array, variants)
        }

        // ------------------------------------------------------------------ //
        // Dictionary{inner} — recursive                                   //
        // ------------------------------------------------------------------ //
        (ArrowDataType::Dictionary(_, _), LogicalType::Dictionary { inner }) => {
            from_arrow_dict(array, inner)
        }

        // ------------------------------------------------------------------ //
        // Semantic types                                                       //
        // ------------------------------------------------------------------ //
        (ArrowDataType::Boolean, LogicalType::Bool) => {
            let arr = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| type_err("Boolean"))?;
            Ok(LogicalColumn::Bool(arr.values().iter().collect()))
        }

        (ArrowDataType::Decimal128(_, _), LogicalType::Decimal128 { .. }) => {
            use arrow::array::Decimal128Array;
            let arr = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(|| type_err("Decimal128"))?;
            let values: Vec<i128> = (0..arr.len()).map(|i| arr.value(i)).collect();
            Ok(LogicalColumn::Decimal128 { values })
        }

        (
            ArrowDataType::Date32,
            LogicalType::Date {
                unit: crate::core::schema::DateUnit::Days,
            },
        ) => {
            use arrow::array::Date32Array;
            let arr = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| type_err("Date32"))?;
            let values: Vec<i32> = arr.values().to_vec();
            Ok(LogicalColumn::Date32 { values })
        }

        (
            ArrowDataType::Date64,
            LogicalType::Date {
                unit: crate::core::schema::DateUnit::Millis,
            },
        ) => {
            use arrow::array::Date64Array;
            let arr = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .ok_or_else(|| type_err("Date64"))?;
            let values: Vec<i64> = arr.values().to_vec();
            Ok(LogicalColumn::Date64 { values })
        }

        (ArrowDataType::Timestamp(_, _), LogicalType::Datetime { unit, .. }) => {
            use crate::core::schema::TimeUnit;
            use arrow::array::{
                TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
                TimestampSecondArray,
            };
            let values: Vec<i64> = match unit {
                TimeUnit::Seconds => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .ok_or_else(|| type_err("TimestampSecond"))?
                    .values()
                    .to_vec(),
                TimeUnit::Millis => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .ok_or_else(|| type_err("TimestampMillisecond"))?
                    .values()
                    .to_vec(),
                TimeUnit::Micros => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| type_err("TimestampMicrosecond"))?
                    .values()
                    .to_vec(),
                TimeUnit::Nanos => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .ok_or_else(|| type_err("TimestampNanosecond"))?
                    .values()
                    .to_vec(),
            };
            Ok(LogicalColumn::Datetime { values })
        }

        (ArrowDataType::Time32(_) | ArrowDataType::Time64(_), LogicalType::Time { unit }) => {
            use crate::core::schema::TimeUnit;
            Ok(LogicalColumn::Time {
                values: match unit {
                    TimeUnit::Seconds => widened::<Time32SecondType>(array)?,
                    TimeUnit::Millis => widened::<Time32MillisecondType>(array)?,
                    TimeUnit::Micros => widened::<Time64MicrosecondType>(array)?,
                    TimeUnit::Nanos => widened::<Time64NanosecondType>(array)?,
                },
            })
        }

        (ArrowDataType::Duration(_), LogicalType::Duration { unit }) => {
            use crate::core::schema::TimeUnit;
            Ok(LogicalColumn::Duration {
                values: match unit {
                    TimeUnit::Seconds => widened::<DurationSecondType>(array)?,
                    TimeUnit::Millis => widened::<DurationMillisecondType>(array)?,
                    TimeUnit::Micros => widened::<DurationMicrosecondType>(array)?,
                    TimeUnit::Nanos => widened::<DurationNanosecondType>(array)?,
                },
            })
        }

        (ArrowDataType::Decimal256(_, _), LogicalType::Decimal256 { .. }) => {
            let arr = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or_else(|| type_err("Decimal256"))?;
            let values = arr
                .values()
                .iter()
                .map(|v| {
                    let (low, high) = v.to_parts();
                    I256::from_parts(high, low)
                })
                .collect();
            Ok(LogicalColumn::Decimal256 { values })
        }

        (ArrowDataType::FixedSizeBinary(16), LogicalType::Uuid) => {
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| type_err("FixedSizeBinary"))?;
            let values = (0..arr.len())
                .map(|row| arr.value(row).try_into().map(u128::from_be_bytes))
                .collect::<std::result::Result<_, _>>()
                .map_err(|_| type_err("FixedSizeBinary(16)"))?;
            Ok(LogicalColumn::Uuid(values))
        }

        // ------------------------------------------------------------------ //
        // Type mismatch                                                       //
        // ------------------------------------------------------------------ //
        _ => Err(HeliumError::Format(format!(
            "from_arrow_array: Arrow type {} does not match Helium hint {hint:?}",
            array.data_type()
        ))),
    }
}

// ---------------------------------------------------------------------------
// Nullable — extract present bitmap, compact inner values
// ---------------------------------------------------------------------------

fn from_arrow_nullable(array: &ArrayRef, inner_lt: &LogicalType) -> Result<LogicalColumn> {
    // The rows of a dictionary are also null if they refer to a value that is.
    let nulls = match array.data_type() {
        ArrowDataType::Dictionary(_, _) => array.logical_nulls(),
        _ => array.nulls().cloned(),
    };
    let present: Vec<bool> = match &nulls {
        Some(nulls) => nulls.iter().collect(),
        None => vec![true; array.len()],
    };

    // Build compact inner column: only the valid rows.
    if nulls.is_none_or(|n| n.null_count() == 0) {
        // No nulls: all rows present, inner column = full column
        let inner_col = from_arrow_inner(array, inner_lt)?;
        return Ok(LogicalColumn::Nullable {
            present,
            value: Box::new(inner_col),
        });
    }

    // Extract only valid rows to form compact inner.
    let compact = extract_valid_rows(array, inner_lt, &present)?;
    Ok(LogicalColumn::Nullable {
        present,
        value: Box::new(compact),
    })
}

/// Extract only the rows where `present[i] == true` from an Arrow array,
/// returning a compact LogicalColumn.
fn extract_valid_rows(
    array: &ArrayRef,
    lt: &LogicalType,
    present: &[bool],
) -> Result<LogicalColumn> {
    match (array.data_type(), lt) {
        (ArrowDataType::Int8, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int8Array>()
                .ok_or_else(|| type_err("Int8"))?;
            let v: Vec<i8> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::I8(v)))
        }
        (ArrowDataType::Int16, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int16Array>()
                .ok_or_else(|| type_err("Int16"))?;
            let v: Vec<i16> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::I16(v)))
        }
        (ArrowDataType::Int32, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| type_err("Int32"))?;
            let v: Vec<i32> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::I32(v)))
        }
        (ArrowDataType::Int64, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| type_err("Int64"))?;
            let v: Vec<i64> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::I64(v)))
        }
        (ArrowDataType::UInt8, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .ok_or_else(|| type_err("UInt8"))?;
            let v: Vec<u8> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::U8(v)))
        }
        (ArrowDataType::UInt16, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or_else(|| type_err("UInt16"))?;
            let v: Vec<u16> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::U16(v)))
        }
        (ArrowDataType::UInt32, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| type_err("UInt32"))?;
            let v: Vec<u32> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::U32(v)))
        }
        (ArrowDataType::UInt64, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| type_err("UInt64"))?;
            let v: Vec<u64> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::U64(v)))
        }
        (ArrowDataType::Float32, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| type_err("Float32"))?;
            let v: Vec<f32> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::F32(v)))
        }
        (ArrowDataType::Float64, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| type_err("Float64"))?;
            let v: Vec<f64> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i)) } else { None })
                .collect();
            Ok(LogicalColumn::Primitive(ColumnData::F64(v)))
        }
        (ArrowDataType::Utf8, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| type_err("Utf8"))?;
            let v: Vec<String> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| {
                    if p {
                        Some(arr.value(i).to_string())
                    } else {
                        None
                    }
                })
                .collect();
            Ok(LogicalColumn::Utf8(v))
        }
        (ArrowDataType::Binary, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| type_err("Binary"))?;
            let v: Vec<Vec<u8>> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(arr.value(i).to_vec()) } else { None })
                .collect();
            Ok(LogicalColumn::Binary(v))
        }
        _ => {
            // For complex types, we need to filter rows. Use a simple index-based approach.
            // Build a new array from valid rows only, then convert.
            // This is less efficient but correct for nested types.
            let valid_indices: Vec<usize> = present
                .iter()
                .enumerate()
                .filter_map(|(i, &p)| if p { Some(i) } else { None })
                .collect();
            let compact_arr = arrow::compute::take(
                array.as_ref(),
                &UInt32Array::from(valid_indices.iter().map(|&i| i as u32).collect::<Vec<_>>()),
                None,
            )
            .map_err(|e| HeliumError::Format(format!("arrow::compute::take: {e}")))?;
            from_arrow_inner(&compact_arr, lt)
        }
    }
}

// ---------------------------------------------------------------------------
// List
// ---------------------------------------------------------------------------

/// Offsets that start at 0, plus the start and length of the child values they
/// cover. A sliced Arrow array still points into the whole child array.
fn rebase_offsets(offsets: &[i32]) -> Result<(Vec<u32>, usize, usize)> {
    let too_large =
        |o: i32| HeliumError::Format(format!("Arrow offset {o} is not a valid position"));
    let first = offsets.first().copied().unwrap_or(0);
    let start = usize::try_from(first).map_err(|_| too_large(first))?;
    let rebased = offsets
        .iter()
        .map(|&o| u32::try_from(o - first).map_err(|_| too_large(o)))
        .collect::<Result<Vec<u32>>>()?;
    let len = rebased.last().map_or(0, |&o| o as usize);
    Ok((rebased, start, len))
}

fn from_arrow_list(array: &ArrayRef, inner_lt: &LogicalType) -> Result<LogicalColumn> {
    let arr = array
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| type_err("ListArray"))?;

    let (offsets, start, len) = rebase_offsets(arr.offsets())?;
    let inner_col = from_arrow_inner(&arr.values().slice(start, len), inner_lt)?;

    Ok(LogicalColumn::List {
        offsets,
        values: Box::new(inner_col),
    })
}

// ---------------------------------------------------------------------------
// Map
// ---------------------------------------------------------------------------

fn from_arrow_map(
    array: &ArrayRef,
    key_lt: &LogicalType,
    val_lt: &LogicalType,
) -> Result<LogicalColumn> {
    let arr = array
        .as_any()
        .downcast_ref::<MapArray>()
        .ok_or_else(|| type_err("MapArray"))?;

    let (offsets, start, len) = rebase_offsets(arr.offsets())?;
    let keys_col = from_arrow_inner(&arr.keys().slice(start, len), key_lt)?;
    let vals_col = from_arrow_inner(&arr.values().slice(start, len), val_lt)?;

    Ok(LogicalColumn::Map {
        offsets,
        keys: Box::new(keys_col),
        values: Box::new(vals_col),
    })
}

// ---------------------------------------------------------------------------
// Struct
// ---------------------------------------------------------------------------

fn from_arrow_struct(array: &ArrayRef, spec_fields: &[FieldSpec]) -> Result<LogicalColumn> {
    let arr = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| type_err("StructArray"))?;

    if arr.num_columns() != spec_fields.len() {
        return Err(HeliumError::Format(format!(
            "from_arrow_struct: expected {} fields but got {}",
            spec_fields.len(),
            arr.num_columns()
        )));
    }

    let mut fields = Vec::with_capacity(spec_fields.len());
    for (i, spec) in spec_fields.iter().enumerate() {
        let col_arr = arr.column(i);
        let col = from_arrow_inner(col_arr, &spec.logical_type)?;
        fields.push((spec.name.clone(), col));
    }

    Ok(LogicalColumn::Struct { fields })
}

// ---------------------------------------------------------------------------
// Union (dense)
// ---------------------------------------------------------------------------

fn from_arrow_union(
    array: &ArrayRef,
    spec_variants: &[(String, LogicalType)],
) -> Result<LogicalColumn> {
    let arr = array
        .as_any()
        .downcast_ref::<UnionArray>()
        .ok_or_else(|| type_err("UnionArray"))?;

    let n_variants = spec_variants.len();

    // Extract tags
    let type_ids = arr.type_ids();
    let tags: Vec<u8> = type_ids
        .iter()
        .map(|&t| {
            u8::try_from(t)
                .map_err(|_| HeliumError::Format(format!("Union type_id {t} doesn't fit in u8")))
        })
        .collect::<Result<_>>()?;

    // Helium stores each variant's values in row order. Arrow finds them through
    // offsets, and the children of a sliced union still hold every row.
    let offsets = arr.offsets().ok_or_else(|| type_err("dense UnionArray"))?;
    let mut variants = Vec::with_capacity(n_variants);
    for (v_idx, (v_name, v_lt)) in spec_variants.iter().enumerate() {
        let child = arr.child(v_idx as i8);
        let rows: Int32Array = type_ids
            .iter()
            .zip(offsets.iter())
            .filter(|(t, _)| usize::try_from(**t) == Ok(v_idx))
            .map(|(_, &o)| o)
            .collect::<Vec<i32>>()
            .into();
        let child = arrow::compute::take(child, &rows, None)
            .map_err(|e| HeliumError::Format(format!("reading Arrow union variant: {e}")))?;
        let col = from_arrow_inner(&child, v_lt)?;
        variants.push((v_name.clone(), col));
    }

    Ok(LogicalColumn::Union { tags, variants })
}

// ---------------------------------------------------------------------------
// Dictionary{inner} — recursive
// ---------------------------------------------------------------------------

/// Convert an Arrow `DictionaryArray<UInt32>` to a Helium recursive
/// [`LogicalColumn::Dictionary`].
///
/// The Arrow `values()` buffer becomes the Helium `dictionary` (converted
/// via [`from_arrow_inner`] with the `inner` hint), and `keys()` become
/// the `indices`.  If the Arrow key type is not UInt32 this function
/// returns a clear `HeliumError::Format("unsupported")` rather than a wrong
/// mapping.
fn from_arrow_dict(array: &ArrayRef, inner: &LogicalType) -> Result<LogicalColumn> {
    let arr = array
        .as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>()
        .ok_or_else(|| {
            HeliumError::Format(
                "Dictionary{inner}: unsupported Arrow dict key type — only UInt32 keys supported"
                    .into(),
            )
        })?;

    let mut indices: Vec<u32> = arr.keys().values().to_vec();
    let mut dict_array: ArrayRef = arr.values().clone();
    if dict_array.null_count() > 0 && !matches!(inner, LogicalType::Nullable { .. }) {
        // Leave out the null values. No row may refer to them.
        let arrow_err = |e| HeliumError::Format(format!("reading Arrow dictionary: {e}"));
        let valid = arrow::compute::is_not_null(&dict_array).map_err(arrow_err)?;
        dict_array = arrow::compute::filter(&dict_array, &valid).map_err(arrow_err)?;
        let mut next = 0;
        let new_indices: Vec<Option<u32>> = valid
            .values()
            .iter()
            .map(|valid| {
                let index = next;
                next += u32::from(valid);
                valid.then_some(index)
            })
            .collect();
        for index in &mut indices {
            *index = new_indices
                .get(*index as usize)
                .copied()
                .flatten()
                .ok_or_else(|| null_err(array))?;
        }
    }
    let dictionary = from_arrow_inner(&dict_array, inner)?;

    Ok(LogicalColumn::Dictionary {
        dictionary: Box::new(dictionary),
        indices,
    })
}

// ---------------------------------------------------------------------------
// Helper
// ---------------------------------------------------------------------------

fn null_err(array: &ArrayRef) -> HeliumError {
    HeliumError::Format(format!(
        "from_arrow: values of type {} contain nulls, but the schema does not allow nulls there",
        array.data_type()
    ))
}

/// The numbers of an array, as `i64`.
fn widened<T: ArrowPrimitiveType>(array: &ArrayRef) -> Result<Vec<i64>>
where
    T::Native: Into<i64>,
{
    let arr = array
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| type_err("a time in the unit of the schema"))?;
    Ok(arr.values().iter().map(|&v| v.into()).collect())
}

fn type_err(expected: &str) -> HeliumError {
    HeliumError::Format(format!(
        "from_arrow: expected {expected} but got a different array type"
    ))
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::to_arrow::to_arrow_array;
    use crate::core::coder::DataType as HDataType;
    use crate::core::schema::FieldSpec;

    fn roundtrip(col: LogicalColumn, lt: LogicalType) -> LogicalColumn {
        let arr = to_arrow_array(&col, &lt).unwrap();
        from_arrow_array(&arr, &lt).unwrap()
    }

    // ---------------------------------------------------------------------- //
    // 1. Primitive types — all numeric DataTypes                             //
    // ---------------------------------------------------------------------- //

    #[test]
    fn rt_primitive_i8() {
        let col = LogicalColumn::Primitive(ColumnData::I8(vec![-1, 0, 127]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::I8,
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_primitive_i16() {
        let col = LogicalColumn::Primitive(ColumnData::I16(vec![-300, 0, 300]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::I16,
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_primitive_i32() {
        let col = LogicalColumn::Primitive(ColumnData::I32(vec![i32::MIN, 0, i32::MAX]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::I32,
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_primitive_i64() {
        let col = LogicalColumn::Primitive(ColumnData::I64(vec![1, 2, 3]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::I64,
        };
        assert_eq!(
            roundtrip(col, lt),
            LogicalColumn::Primitive(ColumnData::I64(vec![1, 2, 3]))
        );
    }

    #[test]
    fn rt_primitive_u8() {
        let col = LogicalColumn::Primitive(ColumnData::U8(vec![0, 128, 255]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::U8,
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_primitive_u16() {
        let col = LogicalColumn::Primitive(ColumnData::U16(vec![0, 1000, 65535]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::U16,
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_primitive_u32() {
        let col = LogicalColumn::Primitive(ColumnData::U32(vec![0, u32::MAX / 2, u32::MAX]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::U32,
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_primitive_u64() {
        let col = LogicalColumn::Primitive(ColumnData::U64(vec![0, 1_000_000_000_000]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::U64,
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_primitive_f32() {
        let col = LogicalColumn::Primitive(ColumnData::F32(vec![0.0, 1.5, -2.5]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::F32,
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_primitive_f64() {
        let col = LogicalColumn::Primitive(ColumnData::F64(vec![0.0, 1.234_567_89]));
        let lt = LogicalType::Primitive {
            data_type: HDataType::F64,
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    // ---------------------------------------------------------------------- //
    // 2. Utf8 and Binary                                                      //
    // ---------------------------------------------------------------------- //

    #[test]
    fn rt_utf8() {
        let col = LogicalColumn::Utf8(vec!["hello".into(), "world".into(), "".into()]);
        let lt = LogicalType::Utf8;
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_binary() {
        let col = LogicalColumn::Binary(vec![vec![1, 2, 3], vec![], vec![255]]);
        let lt = LogicalType::Binary;
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    // ---------------------------------------------------------------------- //
    // 3. Nullable<Primitive/Utf8/Binary> — with and without nulls            //
    // ---------------------------------------------------------------------- //

    #[test]
    fn rt_nullable_i32_with_nulls() {
        let col = LogicalColumn::Nullable {
            present: vec![true, false, true, false, true],
            value: Box::new(LogicalColumn::Primitive(ColumnData::I32(vec![10, 30, 50]))),
        };
        let lt = LogicalType::Nullable {
            inner: Box::new(LogicalType::Primitive {
                data_type: HDataType::I32,
            }),
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_nullable_all_present() {
        let col = LogicalColumn::Nullable {
            present: vec![true, true, true],
            value: Box::new(LogicalColumn::Primitive(ColumnData::I64(vec![1, 2, 3]))),
        };
        let lt = LogicalType::Nullable {
            inner: Box::new(LogicalType::Primitive {
                data_type: HDataType::I64,
            }),
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_nullable_utf8_with_nulls() {
        let col = LogicalColumn::Nullable {
            present: vec![true, false, true],
            value: Box::new(LogicalColumn::Utf8(vec!["hello".into(), "world".into()])),
        };
        let lt = LogicalType::Nullable {
            inner: Box::new(LogicalType::Utf8),
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_nullable_binary_with_nulls() {
        let col = LogicalColumn::Nullable {
            present: vec![false, true, true],
            value: Box::new(LogicalColumn::Binary(vec![vec![1, 2], vec![3, 4, 5]])),
        };
        let lt = LogicalType::Nullable {
            inner: Box::new(LogicalType::Binary),
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    // ---------------------------------------------------------------------- //
    // 4. List<Primitive>, List<Utf8> with empty rows                         //
    // ---------------------------------------------------------------------- //

    #[test]
    fn rt_list_primitive_with_empty_row() {
        let col = LogicalColumn::List {
            offsets: vec![0, 2, 2, 3],
            values: Box::new(LogicalColumn::Primitive(ColumnData::I32(vec![1, 2, 3]))),
        };
        let lt = LogicalType::List {
            inner: Box::new(LogicalType::Primitive {
                data_type: HDataType::I32,
            }),
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_list_utf8_with_empty() {
        let col = LogicalColumn::List {
            offsets: vec![0, 2, 2],
            values: Box::new(LogicalColumn::Utf8(vec!["a".into(), "b".into()])),
        };
        let lt = LogicalType::List {
            inner: Box::new(LogicalType::Utf8),
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    // ---------------------------------------------------------------------- //
    // 5. Map<Utf8, Primitive>                                                 //
    // ---------------------------------------------------------------------- //

    #[test]
    fn rt_map_utf8_to_i64() {
        let col = LogicalColumn::Map {
            offsets: vec![0, 2, 3],
            keys: Box::new(LogicalColumn::Utf8(vec![
                "a".into(),
                "b".into(),
                "c".into(),
            ])),
            values: Box::new(LogicalColumn::Primitive(ColumnData::I64(vec![10, 20, 30]))),
        };
        let lt = LogicalType::Map {
            key: Box::new(LogicalType::Utf8),
            value: Box::new(LogicalType::Primitive {
                data_type: HDataType::I64,
            }),
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    // ---------------------------------------------------------------------- //
    // 6. Struct with primitive + utf8 fields                                  //
    // ---------------------------------------------------------------------- //

    #[test]
    fn rt_struct_primitive_and_utf8() {
        let col = LogicalColumn::Struct {
            fields: vec![
                (
                    "id".into(),
                    LogicalColumn::Primitive(ColumnData::I32(vec![1, 2, 3])),
                ),
                (
                    "name".into(),
                    LogicalColumn::Utf8(vec!["a".into(), "b".into(), "c".into()]),
                ),
            ],
        };
        let lt = LogicalType::Struct {
            fields: vec![
                FieldSpec::primitive("id", HDataType::I32, vec![]),
                FieldSpec::utf8("name", vec![], vec![]),
            ],
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    // ---------------------------------------------------------------------- //
    // 7. Union with two variants                                              //
    // ---------------------------------------------------------------------- //

    #[test]
    fn rt_union_two_variants() {
        let col = LogicalColumn::Union {
            tags: vec![0, 1, 0, 1],
            variants: vec![
                (
                    "int_val".into(),
                    LogicalColumn::Primitive(ColumnData::I32(vec![10, 30])),
                ),
                (
                    "str_val".into(),
                    LogicalColumn::Utf8(vec!["x".into(), "y".into()]),
                ),
            ],
        };
        let lt = LogicalType::Union {
            variants: vec![
                (
                    "int_val".into(),
                    LogicalType::Primitive {
                        data_type: HDataType::I32,
                    },
                ),
                ("str_val".into(), LogicalType::Utf8),
            ],
        };
        let back = roundtrip(col.clone(), lt);
        // Compare tags and variant counts
        let LogicalColumn::Union {
            tags: back_tags,
            variants: back_vars,
        } = back
        else {
            panic!("expected Union");
        };
        let LogicalColumn::Union {
            tags: orig_tags,
            variants: orig_vars,
        } = col
        else {
            panic!("expected Union");
        };
        assert_eq!(back_tags, orig_tags);
        assert_eq!(back_vars.len(), orig_vars.len());
        for ((bn, bc), (on, oc)) in back_vars.iter().zip(orig_vars.iter()) {
            assert_eq!(bn, on);
            assert_eq!(bc, oc);
        }
    }

    // ---------------------------------------------------------------------- //
    // 8. Dict types                                                           //
    // ---------------------------------------------------------------------- //

    #[test]
    fn rt_dict_utf8() {
        let col = LogicalColumn::Dictionary {
            dictionary: Box::new(LogicalColumn::Utf8(vec!["apple".into(), "banana".into()])),
            indices: vec![0, 1, 0],
        };
        let lt = LogicalType::Dictionary {
            inner: Box::new(LogicalType::Utf8),
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    #[test]
    fn rt_dict_prim() {
        let col = LogicalColumn::Dictionary {
            dictionary: Box::new(LogicalColumn::Primitive(ColumnData::I32(vec![10, 20, 30]))),
            indices: vec![2, 0, 1],
        };
        let lt = LogicalType::Dictionary {
            inner: Box::new(LogicalType::Primitive {
                data_type: HDataType::I32,
            }),
        };
        assert_eq!(roundtrip(col.clone(), lt), col);
    }

    // ---------------------------------------------------------------------- //
    // 9b. Nullable<List<Struct>> — demanding composition                    //
    // ---------------------------------------------------------------------- //

    #[test]
    fn rt_nullable_list_struct() {
        // Nullable<List<Struct{id: I32, val: I64}>>
        // Row 0: [{ id=1, val=10 }, { id=2, val=20 }]
        // Row 1: null
        // Row 2: [{ id=3, val=30 }]
        let inner_struct_lt = LogicalType::Struct {
            fields: vec![
                FieldSpec::primitive("id", HDataType::I32, vec![]),
                FieldSpec::primitive("val", HDataType::I64, vec![]),
            ],
        };
        let list_lt = LogicalType::List {
            inner: Box::new(inner_struct_lt.clone()),
        };
        let lt = LogicalType::Nullable {
            inner: Box::new(list_lt.clone()),
        };

        // compact inner: rows 0 and 2 (row 1 is null)
        let compact_inner_list = LogicalColumn::List {
            offsets: vec![0, 2, 3],
            values: Box::new(LogicalColumn::Struct {
                fields: vec![
                    (
                        "id".into(),
                        LogicalColumn::Primitive(ColumnData::I32(vec![1, 2, 3])),
                    ),
                    (
                        "val".into(),
                        LogicalColumn::Primitive(ColumnData::I64(vec![10, 20, 30])),
                    ),
                ],
            }),
        };
        let col = LogicalColumn::Nullable {
            present: vec![true, false, true],
            value: Box::new(compact_inner_list),
        };

        let arr = to_arrow_array(&col, &lt).unwrap();
        assert_eq!(arr.len(), 3);
        assert_eq!(arr.null_count(), 1);
        let back = from_arrow_array(&arr, &lt).unwrap();
        assert_eq!(back, col);
    }

    /// A slice of an Arrow array still points into the whole child arrays.
    #[test]
    fn sliced_arrays_convert_only_their_own_rows() {
        let utf8 = || Box::new(LogicalType::Utf8);
        let ints = |v: Vec<i64>| Box::new(LogicalColumn::Primitive(ColumnData::I64(v)));
        let i64_type = || {
            Box::new(LogicalType::Primitive {
                data_type: HDataType::I64,
            })
        };
        let text = |n: usize| {
            Box::new(LogicalColumn::Utf8(
                (0..n).map(|i| format!("v{i}")).collect(),
            ))
        };
        let offsets = vec![0u32, 2, 2, 5, 6, 9, 9];
        let list = LogicalColumn::List {
            offsets: offsets.clone(),
            values: text(9),
        };
        let list_type = LogicalType::List { inner: utf8() };
        let cases = [
            (list.clone(), list_type.clone()),
            (
                LogicalColumn::Nullable {
                    present: vec![true; 6],
                    value: Box::new(list.clone()),
                },
                LogicalType::Nullable {
                    inner: Box::new(list_type.clone()),
                },
            ),
            (
                LogicalColumn::List {
                    offsets: vec![0, 1, 1, 3, 4, 6, 6],
                    values: Box::new(list),
                },
                LogicalType::List {
                    inner: Box::new(list_type),
                },
            ),
            (
                LogicalColumn::Map {
                    offsets,
                    keys: text(9),
                    values: ints((0..9).collect()),
                },
                LogicalType::Map {
                    key: utf8(),
                    value: i64_type(),
                },
            ),
            (
                LogicalColumn::Union {
                    tags: vec![0, 1, 1, 0, 1, 0],
                    variants: vec![
                        ("int".into(), *ints(vec![1, 2, 3])),
                        ("string".into(), *text(3)),
                    ],
                },
                LogicalType::Union {
                    variants: vec![("int".into(), *i64_type()), ("string".into(), *utf8())],
                },
            ),
        ];
        for (column, lt) in cases {
            let array = to_arrow_array(&column, &lt).unwrap();
            for (start, len) in [(0, 6), (0, 3), (2, 3), (4, 2), (6, 0)] {
                let slice = array.slice(start, len);
                let back = from_arrow_array(&slice, &lt).unwrap();
                let again = to_arrow_array(&back, &lt).unwrap();
                assert_eq!(&again, &slice, "{lt:?} rows {start}+{len}");
            }
        }
    }
}
