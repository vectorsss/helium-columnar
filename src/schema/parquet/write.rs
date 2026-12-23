//! Helium columns → Parquet file.

use std::borrow::Cow;
use std::sync::Arc;

use parquet::basic::{LogicalType as PqLogical, Repetition, TimeUnit as PqTimeUnit};
use parquet::basic::{Type as PqPhysical, Type::*};
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, DoubleType, FixedLenByteArray, FixedLenByteArrayType,
    FloatType, Int32Type, Int64Type,
};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::{SerializedFileWriter, SerializedRowGroupWriter};
use parquet::schema::types::{Type as PqType, TypePtr};

use crate::{
    ColumnData, DataType, HeliumError, LogicalColumn, LogicalType, Result, Schema, TimeUnit,
};

use super::pq_error;

/// Write a Helium schema + columns to a Parquet file.
///
/// Dictionaries are written as plain columns, for which Parquet builds its own
/// dictionaries. Lists and maps have the standard three-level structure.
///
/// Parquet has no times in seconds: they are written in milliseconds. It
/// keeps whether a `Datetime` has a time zone, but not its name. Dates are
/// written in days. Parquet has no durations: they are written as integers,
/// without their unit.
///
/// Parquet has no unions either: a union becomes a group with an optional field
/// for every variant, of which one is there in each row. Reading the file gives
/// a struct.
///
/// A single row group is written.
///
/// # Errors
///
/// - [`HeliumError::Schema`] for missing columns and for types that Parquet
///   cannot hold: structs without fields, and nullable values inside another
///   `Nullable` or as a variant of a union.
/// - [`HeliumError::Io`] / [`HeliumError::Format`] for Parquet-level errors.
pub fn write_parquet<W: std::io::Write + Send>(
    schema: &Schema,
    columns: &std::collections::HashMap<String, LogicalColumn>,
    writer: W,
) -> Result<()> {
    let fields = schema
        .columns
        .iter()
        .map(|spec| {
            parquet_field(&spec.name, &spec.logical_type, Repetition::REQUIRED)
                .map_err(|e| in_column(&spec.name, e))
        })
        .collect::<Result<_>>()?;
    let root = PqType::group_type_builder("schema")
        .with_fields(fields)
        .build()
        .map_err(|e| pq_error("schema build", e))?;
    let props = Arc::new(WriterProperties::builder().build());
    let mut file = SerializedFileWriter::new(writer, Arc::new(root), props)
        .map_err(|e| pq_error("writer init", e))?;
    let mut group = file
        .next_row_group()
        .map_err(|e| pq_error("row group", e))?;

    let mut row_count = None;
    for spec in &schema.columns {
        let column = columns.get(&spec.name).ok_or_else(|| HeliumError::Schema {
            column: spec.name.clone(),
            reason: "column in schema but missing from data map".into(),
        })?;
        let rows = column.row_count();
        let expected = *row_count.get_or_insert(rows);
        if rows != expected {
            return Err(HeliumError::Schema {
                column: spec.name.clone(),
                reason: format!("row count mismatch: expected {expected}, got {rows}"),
            });
        }
        write_column(&mut group, column, &spec.logical_type, Levels::rows(rows))
            .map_err(|e| in_column(&spec.name, e))?;
    }

    group.close().map_err(|e| pq_error("row group close", e))?;
    file.close().map_err(|e| pq_error("file close", e))?;
    Ok(())
}

fn unsupported(what: &str) -> HeliumError {
    HeliumError::Schema {
        column: String::new(),
        reason: format!("parquet writer does not yet support {what}"),
    }
}

/// `error` with the name of the top-level column.
fn in_column(name: &str, error: HeliumError) -> HeliumError {
    match error {
        HeliumError::Schema { reason, .. } => HeliumError::Schema {
            column: name.to_owned(),
            reason,
        },
        HeliumError::Format(message) => HeliumError::Format(format!("column '{name}': {message}")),
        other => other,
    }
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

fn parquet_field(name: &str, lt: &LogicalType, repetition: Repetition) -> Result<TypePtr> {
    let group = |fields, annotation| {
        PqType::group_type_builder(name)
            .with_repetition(repetition)
            .with_logical_type(annotation)
            .with_fields(fields)
            .build()
    };
    let repeated = |name: &str, fields| {
        PqType::group_type_builder(name)
            .with_repetition(Repetition::REPEATED)
            .with_fields(fields)
            .build()
            .map(Arc::new)
            .map_err(|e| pq_error("field build", e))
    };
    let leaf = |physical: PqPhysical, annotation| {
        PqType::primitive_type_builder(name, physical)
            .with_repetition(repetition)
            .with_logical_type(annotation)
            .build()
    };
    let integer = |bit_width, is_signed| {
        Some(PqLogical::Integer {
            bit_width,
            is_signed,
        })
    };
    let required = Repetition::REQUIRED;
    match lt {
        LogicalType::Dictionary { inner } => return parquet_field(name, inner, repetition),
        LogicalType::Nullable { .. } if repetition == Repetition::OPTIONAL => {
            return Err(unsupported("a nullable value inside another one"));
        }
        LogicalType::Nullable { inner } => {
            return parquet_field(name, inner, Repetition::OPTIONAL);
        }
        LogicalType::Union { variants } => {
            let fields = variants
                .iter()
                .map(|(name, variant)| match variant {
                    // A null here would look like a row of another variant.
                    LogicalType::Nullable { .. } => {
                        Err(unsupported("a Union with a nullable variant"))
                    }
                    _ => parquet_field(name, variant, Repetition::OPTIONAL),
                })
                .collect::<Result<_>>()?;
            group(fields, None)
        }
        LogicalType::Struct { fields } if fields.is_empty() => {
            return Err(unsupported("a Struct without fields"));
        }
        LogicalType::Struct { fields } => {
            let fields = fields
                .iter()
                .map(|f| parquet_field(&f.name, &f.logical_type, required))
                .collect::<Result<_>>()?;
            group(fields, None)
        }
        LogicalType::List { inner } => {
            let element = parquet_field("element", inner, required)?;
            group(
                vec![repeated("list", vec![element])?],
                Some(PqLogical::List),
            )
        }
        LogicalType::Map { key, value } => {
            let key = parquet_field("key", key, required)?;
            let value = parquet_field("value", value, required)?;
            group(
                vec![repeated("key_value", vec![key, value])?],
                Some(PqLogical::Map),
            )
        }
        LogicalType::Primitive { data_type } => match data_type {
            DataType::I8 => leaf(INT32, integer(8, true)),
            DataType::I16 => leaf(INT32, integer(16, true)),
            DataType::I32 => leaf(INT32, integer(32, true)),
            DataType::I64 => leaf(INT64, integer(64, true)),
            DataType::U8 => leaf(INT32, integer(8, false)),
            DataType::U16 => leaf(INT32, integer(16, false)),
            DataType::U32 => leaf(INT32, integer(32, false)),
            DataType::U64 => leaf(INT64, integer(64, false)),
            DataType::F16 => PqType::primitive_type_builder(name, FIXED_LEN_BYTE_ARRAY)
                .with_length(2)
                .with_repetition(repetition)
                .with_logical_type(Some(PqLogical::Float16))
                .build(),
            DataType::F32 => leaf(FLOAT, None),
            DataType::F64 => leaf(DOUBLE, None),
            DataType::Bytes => return Err(unsupported("raw bytes")),
        },
        LogicalType::Bool => leaf(BOOLEAN, None),
        LogicalType::Utf8 => leaf(BYTE_ARRAY, Some(PqLogical::String)),
        LogicalType::Binary => leaf(BYTE_ARRAY, None),
        LogicalType::Date { .. } => leaf(INT32, Some(PqLogical::Date)),
        LogicalType::Datetime { unit, timezone } => leaf(
            INT64,
            Some(PqLogical::Timestamp {
                is_adjusted_to_u_t_c: timezone.is_some(),
                unit: match unit {
                    TimeUnit::Seconds | TimeUnit::Millis => PqTimeUnit::MILLIS,
                    TimeUnit::Micros => PqTimeUnit::MICROS,
                    TimeUnit::Nanos => PqTimeUnit::NANOS,
                },
            }),
        ),
        LogicalType::Time { unit } => {
            let (physical, unit) = match unit {
                TimeUnit::Seconds | TimeUnit::Millis => (INT32, PqTimeUnit::MILLIS),
                TimeUnit::Micros => (INT64, PqTimeUnit::MICROS),
                TimeUnit::Nanos => (INT64, PqTimeUnit::NANOS),
            };
            leaf(
                physical,
                Some(PqLogical::Time {
                    is_adjusted_to_u_t_c: false,
                    unit,
                }),
            )
        }
        LogicalType::Duration { .. } => leaf(INT64, integer(64, true)),
        LogicalType::Uuid => PqType::primitive_type_builder(name, FIXED_LEN_BYTE_ARRAY)
            .with_length(16)
            .with_repetition(repetition)
            .with_logical_type(Some(PqLogical::Uuid))
            .build(),
        LogicalType::Decimal128 { precision, scale }
        | LogicalType::Decimal256 { precision, scale } => {
            let length = match lt {
                LogicalType::Decimal128 { .. } => 16,
                _ => 32,
            };
            let (precision, scale) = (i32::from(*precision), i32::from(*scale));
            PqType::primitive_type_builder(name, FIXED_LEN_BYTE_ARRAY)
                .with_length(length)
                .with_precision(precision)
                .with_scale(scale)
                .with_repetition(repetition)
                .with_logical_type(Some(PqLogical::Decimal { precision, scale }))
                .build()
        }
    }
    .map(Arc::new)
    .map_err(|e| pq_error("field build", e))
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// Where the values of a column go in the table.
///
/// Parquet stores a pair of numbers for each value and for each null or empty
/// list: `def` is how many of the nullable values and lists around it are
/// there, and `rep` is the depth of the list that it continues. The entries
/// with the full `def` are the values of the column, in order.
#[derive(Clone)]
struct Levels {
    def: Vec<i16>,
    rep: Vec<i16>,
    /// The full `def` and `rep` at this depth.
    max_def: i16,
    max_rep: i16,
}

impl Levels {
    fn rows(rows: usize) -> Self {
        Self {
            def: vec![0; rows],
            rep: vec![0; rows],
            max_def: 0,
            max_rep: 0,
        }
    }

    /// The levels of the present values.
    fn nullable(mut self, present: &[bool]) -> Result<Self> {
        let mut present = present.iter();
        for def in self.def.iter_mut().filter(|def| **def == self.max_def) {
            *def += i16::from(*present.next().ok_or_else(misshapen)?);
        }
        if present.next().is_some() {
            return Err(misshapen());
        }
        self.max_def += 1;
        Ok(self)
    }

    /// The levels of the items of lists, of which there are `items`.
    fn items(self, offsets: &[u32], items: usize) -> Result<Self> {
        let mut out = Self {
            def: Vec::with_capacity(items),
            rep: Vec::with_capacity(items),
            max_def: self.max_def + 1,
            max_rep: self.max_rep + 1,
        };
        let mut bounds = offsets.windows(2);
        for (def, rep) in self.def.into_iter().zip(self.rep) {
            let len = if def < self.max_def {
                0
            } else {
                match bounds.next() {
                    Some(&[start, end]) if start <= end => (end - start) as usize,
                    _ => return Err(misshapen()),
                }
            };
            if len == 0 {
                out.def.push(def);
                out.rep.push(rep);
            } else {
                out.def.resize(out.def.len() + len, out.max_def);
                out.rep.push(rep);
                out.rep.resize(out.def.len(), out.max_rep);
            }
        }
        let covers_all = offsets.first().is_none_or(|&o| o == 0)
            && offsets.last().map_or(0, |&o| o as usize) == items;
        if bounds.next().is_some() || !covers_all {
            return Err(misshapen());
        }
        Ok(out)
    }
}

fn misshapen() -> HeliumError {
    HeliumError::Format("column data does not match its type or its nulls and offsets".into())
}

fn write_column<W: std::io::Write + Send>(
    group: &mut SerializedRowGroupWriter<'_, W>,
    column: &LogicalColumn,
    lt: &LogicalType,
    levels: Levels,
) -> Result<()> {
    match (column, lt) {
        (LogicalColumn::Dictionary { .. }, LogicalType::Dictionary { inner }) => {
            let values = decode_dictionary(column)?;
            write_column(group, values.as_ref(), inner, levels)
        }
        (LogicalColumn::Nullable { present, value }, LogicalType::Nullable { inner }) => {
            write_column(group, value, inner, levels.nullable(present)?)
        }
        (LogicalColumn::Struct { fields }, LogicalType::Struct { fields: specs })
            if fields.len() == specs.len() =>
        {
            for ((_, field), spec) in fields.iter().zip(specs) {
                write_column(group, field, &spec.logical_type, levels.clone())?;
            }
            Ok(())
        }
        (LogicalColumn::Union { tags, variants }, LogicalType::Union { variants: types })
            if variants.len() == types.len()
                && tags.iter().all(|&tag| usize::from(tag) < types.len()) =>
        {
            for (i, ((_, variant), (_, lt))) in variants.iter().zip(types).enumerate() {
                let present: Vec<bool> = tags.iter().map(|&tag| usize::from(tag) == i).collect();
                write_column(group, variant, lt, levels.clone().nullable(&present)?)?;
            }
            Ok(())
        }
        (LogicalColumn::List { offsets, values }, LogicalType::List { inner }) => {
            let levels = levels.items(offsets, values.row_count())?;
            write_column(group, values, inner, levels)
        }
        (
            LogicalColumn::Map {
                offsets,
                keys,
                values,
            },
            LogicalType::Map { key, value },
        ) => {
            let levels = levels.items(offsets, keys.row_count())?;
            write_column(group, keys, key, levels.clone())?;
            write_column(group, values, value, levels)
        }
        _ => write_leaf(group, column, lt, &levels),
    }
}

fn write_leaf<W: std::io::Write + Send>(
    group: &mut SerializedRowGroupWriter<'_, W>,
    column: &LogicalColumn,
    lt: &LogicalType,
    levels: &Levels,
) -> Result<()> {
    let values = levels.def.iter().filter(|&&d| d == levels.max_def).count();
    if column.row_count() != values {
        return Err(misshapen());
    }
    let mut writer = group
        .next_column()
        .map_err(|e| pq_error("column writer", e))?
        .ok_or_else(|| HeliumError::Format("fewer Parquet columns than in the schema".into()))?;
    let def = (levels.max_def > 0).then_some(levels.def.as_slice());
    let rep = (levels.max_rep > 0).then_some(levels.rep.as_slice());
    macro_rules! put {
        ($type:ty, $values:expr) => {
            writer.typed::<$type>().write_batch($values, def, rep)
        };
    }
    // Unsigned numbers keep their bits, as Parquet specifies.
    macro_rules! put_as {
        ($type:ty, $values:expr, $to:ty) => {
            put!(
                $type,
                &$values.iter().map(|&x| x as $to).collect::<Vec<$to>>()
            )
        };
    }
    match (column, lt) {
        (LogicalColumn::Primitive(numbers), LogicalType::Primitive { data_type })
            if numbers.data_type() == *data_type =>
        {
            match numbers {
                ColumnData::I8(v) => put_as!(Int32Type, v, i32),
                ColumnData::I16(v) => put_as!(Int32Type, v, i32),
                ColumnData::I32(v) => put!(Int32Type, v),
                ColumnData::I64(v) => put!(Int64Type, v),
                ColumnData::U8(v) => put_as!(Int32Type, v, i32),
                ColumnData::U16(v) => put_as!(Int32Type, v, i32),
                ColumnData::U32(v) => put_as!(Int32Type, v, i32),
                ColumnData::U64(v) => put_as!(Int64Type, v, i64),
                ColumnData::F16(v) => put!(FixedLenByteArrayType, &fixed(v, |x| x.to_le_bytes())),
                ColumnData::F32(v) => put!(FloatType, v),
                ColumnData::F64(v) => put!(DoubleType, v),
                ColumnData::Bytes(_) => return Err(unsupported("raw bytes")),
            }
        }
        (LogicalColumn::Bool(v), LogicalType::Bool) => put!(BoolType, v),
        (LogicalColumn::Utf8(v), LogicalType::Utf8) => {
            let data: Vec<ByteArray> = v.iter().map(|s| s.as_bytes().into()).collect();
            put!(ByteArrayType, &data)
        }
        (LogicalColumn::Binary(v), LogicalType::Binary) => {
            let data: Vec<ByteArray> = v.iter().map(|b| b.as_slice().into()).collect();
            put!(ByteArrayType, &data)
        }
        (LogicalColumn::Decimal128 { values }, LogicalType::Decimal128 { .. }) => {
            put!(FixedLenByteArrayType, &fixed(values, |v| v.to_be_bytes()))
        }
        (LogicalColumn::Decimal256 { values }, LogicalType::Decimal256 { .. }) => {
            put!(FixedLenByteArrayType, &fixed(values, |v| v.to_be_bytes()))
        }
        (LogicalColumn::Uuid(values), LogicalType::Uuid) => {
            put!(FixedLenByteArrayType, &fixed(values, |v| v.to_be_bytes()))
        }
        (LogicalColumn::Duration { values }, LogicalType::Duration { .. }) => {
            put!(Int64Type, values)
        }
        (LogicalColumn::Time { values }, LogicalType::Time { unit }) => match unit {
            TimeUnit::Micros | TimeUnit::Nanos => put!(Int64Type, values),
            TimeUnit::Seconds | TimeUnit::Millis => {
                let factor = if *unit == TimeUnit::Seconds { 1_000 } else { 1 };
                let millis = values
                    .iter()
                    .map(|v| i32::try_from(v.checked_mul(factor)?).ok())
                    .collect::<Option<Vec<i32>>>()
                    .ok_or_else(|| out_of_range("a time in milliseconds"))?;
                put!(Int32Type, &millis)
            }
        },
        (LogicalColumn::Date32 { values }, LogicalType::Date { .. }) => put!(Int32Type, values),
        (LogicalColumn::Date64 { values }, LogicalType::Date { .. }) => {
            let days = values
                .iter()
                .map(|ms| i32::try_from(ms.div_euclid(86_400_000)).ok())
                .collect::<Option<Vec<i32>>>()
                .ok_or_else(|| out_of_range("a date"))?;
            put!(Int32Type, &days)
        }
        (LogicalColumn::Datetime { values }, LogicalType::Datetime { unit, .. }) => {
            if *unit == TimeUnit::Seconds {
                let millis = values
                    .iter()
                    .map(|s| s.checked_mul(1_000))
                    .collect::<Option<Vec<i64>>>()
                    .ok_or_else(|| out_of_range("a time in milliseconds"))?;
                put!(Int64Type, &millis)
            } else {
                put!(Int64Type, values)
            }
        }
        _ => return Err(misshapen()),
    }
    .map_err(|e| pq_error("column write", e))?;
    writer.close().map_err(|e| pq_error("column close", e))
}

fn fixed<T: Copy, const N: usize>(
    values: &[T],
    to_bytes: impl Fn(T) -> [u8; N],
) -> Vec<FixedLenByteArray> {
    values
        .iter()
        .map(|&v| to_bytes(v).to_vec().into())
        .collect()
}

fn out_of_range(what: &str) -> HeliumError {
    HeliumError::Schema {
        column: String::new(),
        reason: format!("a value is too large for {what} in Parquet"),
    }
}

/// `lc` with one value per row in place of a dictionary.
fn decode_dictionary(lc: &LogicalColumn) -> Result<Cow<'_, LogicalColumn>> {
    fn take<T: Clone>(values: &[T], indices: &[u32]) -> Result<Vec<T>> {
        indices
            .iter()
            .map(|&i| values.get(i as usize).cloned())
            .collect::<Option<_>>()
            .ok_or_else(|| HeliumError::Format("dictionary index out of range".into()))
    }
    let (dictionary, indices) = match lc {
        LogicalColumn::Dictionary {
            dictionary,
            indices,
        } => (dictionary.as_ref(), indices),
        _ => return Ok(Cow::Borrowed(lc)),
    };
    macro_rules! take_numbers {
        ($numbers:expr, $($variant:ident),+) => {
            match $numbers {
                $(ColumnData::$variant(v) => ColumnData::$variant(take(v, indices)?),)+
                ColumnData::Bytes(_) => {
                    return Err(HeliumError::Format("dictionary of raw bytes".into()));
                }
            }
        };
    }
    Ok(Cow::Owned(match dictionary {
        LogicalColumn::Primitive(numbers) => LogicalColumn::Primitive(take_numbers!(
            numbers, I8, I16, I32, I64, U8, U16, U32, U64, F16, F32, F64
        )),
        LogicalColumn::Bool(values) => LogicalColumn::Bool(take(values, indices)?),
        LogicalColumn::Utf8(strings) => LogicalColumn::Utf8(take(strings, indices)?),
        LogicalColumn::Binary(blobs) => LogicalColumn::Binary(take(blobs, indices)?),
        LogicalColumn::Decimal128 { values } => LogicalColumn::Decimal128 {
            values: take(values, indices)?,
        },
        LogicalColumn::Date32 { values } => LogicalColumn::Date32 {
            values: take(values, indices)?,
        },
        LogicalColumn::Date64 { values } => LogicalColumn::Date64 {
            values: take(values, indices)?,
        },
        LogicalColumn::Datetime { values } => LogicalColumn::Datetime {
            values: take(values, indices)?,
        },
        LogicalColumn::Time { values } => LogicalColumn::Time {
            values: take(values, indices)?,
        },
        LogicalColumn::Duration { values } => LogicalColumn::Duration {
            values: take(values, indices)?,
        },
        LogicalColumn::Decimal256 { values } => LogicalColumn::Decimal256 {
            values: take(values, indices)?,
        },
        LogicalColumn::Uuid(values) => LogicalColumn::Uuid(take(values, indices)?),
        _ => return Err(unsupported("a Dictionary of nested or nullable values")),
    }))
}
