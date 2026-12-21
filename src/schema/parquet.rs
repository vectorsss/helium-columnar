//! Parquet schema → Helium [`crate::Schema`] translator.
//!
//! # Feature flag: `parquet`
//!
//! ```toml
//! helium = { features = ["schema-parquet"] }
//! ```
//!
//! # Overview
//!
//! Reads the Parquet file schema from the **footer** (no row-data scanning) and
//! translates it to a Helium [`crate::Schema`].  Each top-level field of the Parquet
//! message becomes a top-level [`crate::ColumnSpec`].
//!
//! # Parquet → Helium type mapping
//!
//! | Parquet physical type | Logical / converted type | Helium `LogicalType` |
//! |---|---|---|
//! | `BOOLEAN` | — | `Bool` |
//! | any | `DECIMAL` | `Decimal128 { precision, scale }`; `Decimal256` with more than 38 digits; `Binary` with more than 76 |
//! | `INT32` | — | `Primitive(I32)` |
//! | `INT32` | `DATE` | `Date { Days }` |
//! | `INT32` / `INT64` | `TIME` | `Time { unit }` |
//! | `INT32` | `Integer { bits=8, signed=false }` | `Primitive(U8)` |
//! | `INT32` | `Integer { bits=8, signed=true }` | `Primitive(I8)` |
//! | `INT32` | `Integer { bits=16, signed=false }` | `Primitive(U16)` |
//! | `INT32` | `Integer { bits=16, signed=true }` | `Primitive(I16)` |
//! | `INT32` | `Integer { bits=32, signed=false }` | `Primitive(U32)` |
//! | `INT64` | — | `Primitive(I64)` |
//! | `INT64` | `TIMESTAMP` | `Datetime { unit, timezone }` |
//! | `INT64` | `Integer { bits=64, signed=false }` | `Primitive(U64)` |
//! | `INT96` | — | `Primitive(I64)` (legacy timestamp, in milliseconds) |
//! | `FLOAT` | — | `Primitive(F32)` |
//! | `DOUBLE` | — | `Primitive(F64)` |
//! | `BYTE_ARRAY` | `UTF8` / `String` | `Utf8` |
//! | `BYTE_ARRAY` | `ENUM` / `Enum` | `Dictionary { inner: Utf8 }` |
//! | `BYTE_ARRAY` | — | `Binary` |
//! | `FIXED_LEN_BYTE_ARRAY` | `UUID` | `Uuid` |
//! | `FIXED_LEN_BYTE_ARRAY` | `FLOAT16` | `Primitive(F16)` |
//! | `FIXED_LEN_BYTE_ARRAY` | — | `Binary` |
//! | Group with `LIST` annotation | — | `List { inner }` |
//! | Group with `MAP` annotation | — | `Map { key, value }` |
//! | Group (no annotation) | — | `Struct { fields }` |
//!
//! **Nullability**: Parquet `OPTIONAL` fields become `Nullable { inner }`
//! ([`crate::LogicalType::Nullable`]); `REQUIRED` fields are non-nullable.
//!
//! # Limitations
//!
//! * Non-standard `LIST` / `MAP` nesting patterns fall back to treating the
//!   group as a `Struct`.
//! * Recursive / self-referential Parquet schemas are not supported.

use std::path::Path;

use crate::{
    ColumnSpec, DataType, DateUnit, FieldSpec, HeliumError, LogicalType, Result, Schema, TimeUnit,
};
use parquet::basic::{ConvertedType, LogicalType as PqLogical, Repetition, Type as PqPhysical};
use parquet::schema::types::Type as PqType;

use super::encodings::default_encodings;

mod read;
mod write;

pub use read::{ParquetChunk, ParquetReader};
pub use write::write_parquet;

fn pq_error(what: &str, error: parquet::errors::ParquetError) -> HeliumError {
    HeliumError::Format(format!("Parquet {what} error: {error}"))
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

/// Infer a Helium [`Schema`] from a Parquet file at `path`.
///
/// Only the file footer / schema metadata is read — no row data is scanned.
///
/// # Errors
///
/// Returns [`HeliumError::Io`] if the file cannot be opened,
/// [`HeliumError::Format`] for Parquet parse errors, or
/// [`HeliumError::Schema`] if translation or validation fails.
pub fn schema_from_parquet(path: &Path) -> Result<Schema> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use std::fs::File;

    let file = File::open(path).map_err(HeliumError::Io)?;
    let reader = SerializedFileReader::new(file)
        .map_err(|e| HeliumError::Format(format!("Parquet open error: {e}")))?;
    let schema = reader.metadata().file_metadata().schema().clone();
    schema_from_parquet_schema(&schema)
}

/// Translate a [`parquet::schema::types::Type`] (root message group) to a
/// Helium [`Schema`].
///
/// Each field of the message becomes one top-level [`ColumnSpec`].  Use this
/// function when you already have a Parquet schema object (e.g. from
/// `parquet::schema::parser::parse_message_type`).
pub fn schema_from_parquet_schema(message: &PqType) -> Result<Schema> {
    if !message.is_group() {
        return Err(HeliumError::Schema {
            column: "<parquet>".into(),
            reason: "Parquet schema root must be a message (group) type".into(),
        });
    }
    let mut columns = Vec::new();
    for field in message.get_fields() {
        let name = field.name().to_string();
        let lt = parquet_field_to_logical_type(field, 0).map_err(|e| match e {
            HeliumError::Schema { reason, .. } => HeliumError::Schema {
                column: name.clone(),
                reason,
            },
            other => other,
        })?;
        let enc = default_encodings(&lt);
        columns.push(ColumnSpec::new(name, lt, enc));
    }
    let schema = Schema::new(columns);
    schema.validate()?;
    Ok(schema)
}

// ---------------------------------------------------------------------------
// Core translation
// ---------------------------------------------------------------------------

/// Maximum nesting depth for Parquet type translation.
const MAX_DEPTH: usize = 64;

/// Translate a single Parquet [`PqType`] field to a Helium [`LogicalType`].
fn parquet_field_to_logical_type(field: &PqType, depth: usize) -> Result<LogicalType> {
    if depth >= MAX_DEPTH {
        return Err(HeliumError::Schema {
            column: field.name().into(),
            reason: format!("Parquet schema nesting exceeds maximum depth of {MAX_DEPTH}"),
        });
    }

    let info = field.get_basic_info();
    let optional = info.has_repetition() && info.repetition() == Repetition::OPTIONAL;
    let repeated = is_repeated(field);

    let lt = if field.is_primitive() {
        translate_primitive(field)?
    } else {
        // Group type.
        let logical = info.logical_type_ref();
        let converted = info.converted_type();

        let is_list = matches!(logical, Some(PqLogical::List)) || converted == ConvertedType::LIST;
        let is_map = matches!(logical, Some(PqLogical::Map)) || converted == ConvertedType::MAP;

        if is_list {
            translate_list_group(field, depth)?
        } else if is_map {
            translate_map_group(field, depth)?
        } else {
            translate_plain_group(field, depth)?
        }
    };

    if optional {
        Ok(LogicalType::Nullable {
            inner: Box::new(lt),
        })
    } else if repeated {
        // A repeated field without the usual groups around it.
        Ok(LogicalType::List {
            inner: Box::new(lt),
        })
    } else {
        Ok(lt)
    }
}

// ---------------------------------------------------------------------------
// Primitive translation
// ---------------------------------------------------------------------------

fn translate_primitive(field: &PqType) -> Result<LogicalType> {
    let info = field.get_basic_info();
    let phys = field.get_physical_type();
    let logical = info.logical_type_ref();
    let converted = info.converted_type();

    let decimal = match logical {
        Some(PqLogical::Decimal { precision, scale }) => Some((*precision, *scale)),
        None if converted == ConvertedType::DECIMAL => {
            Some((field.get_precision(), field.get_scale()))
        }
        _ => None,
    };
    if let Some((precision, scale)) = decimal {
        let small = |n: i32| u8::try_from(n).ok().filter(|&n| n <= 76);
        return Ok(match (small(precision), small(scale)) {
            (Some(precision), Some(scale)) if precision <= 38 => {
                LogicalType::Decimal128 { precision, scale }
            }
            (Some(precision), Some(scale)) => LogicalType::Decimal256 { precision, scale },
            // More digits than Decimal256 has.
            _ => LogicalType::Binary,
        });
    }

    let lt = match phys {
        PqPhysical::BOOLEAN => LogicalType::Bool,
        PqPhysical::INT32 => translate_int32(logical, converted),
        PqPhysical::INT64 => translate_int64(logical, converted),
        // INT96 is a legacy 96-bit timestamp used by Impala/Hive.
        // TODO(meta): carry semantic hint "int96_timestamp" once ColumnSpec::meta exists.
        PqPhysical::INT96 => LogicalType::Primitive {
            data_type: DataType::I64,
        },
        PqPhysical::FLOAT => LogicalType::Primitive {
            data_type: DataType::F32,
        },
        PqPhysical::DOUBLE => LogicalType::Primitive {
            data_type: DataType::F64,
        },
        PqPhysical::BYTE_ARRAY => translate_byte_array(logical, converted),
        PqPhysical::FIXED_LEN_BYTE_ARRAY => match logical {
            Some(PqLogical::Uuid) => LogicalType::Uuid,
            Some(PqLogical::Float16) => LogicalType::Primitive {
                data_type: DataType::F16,
            },
            _ => LogicalType::Binary,
        },
    };
    Ok(lt)
}

fn translate_int32(logical: Option<&PqLogical>, converted: ConvertedType) -> LogicalType {
    if let Some(lt) = logical {
        return match lt {
            PqLogical::Date => LogicalType::Date {
                unit: DateUnit::Days,
            },
            PqLogical::Time { .. } => LogicalType::Time {
                unit: TimeUnit::Millis,
            },
            PqLogical::Integer {
                bit_width,
                is_signed,
            } => match (bit_width, is_signed) {
                (8, false) => LogicalType::Primitive {
                    data_type: DataType::U8,
                },
                (8, true) => LogicalType::Primitive {
                    data_type: DataType::I8,
                },
                (16, false) => LogicalType::Primitive {
                    data_type: DataType::U16,
                },
                (16, true) => LogicalType::Primitive {
                    data_type: DataType::I16,
                },
                (32, false) => LogicalType::Primitive {
                    data_type: DataType::U32,
                },
                _ => LogicalType::Primitive {
                    data_type: DataType::I32,
                },
            },
            _ => LogicalType::Primitive {
                data_type: DataType::I32,
            },
        };
    }
    match converted {
        ConvertedType::DATE => LogicalType::Date {
            unit: DateUnit::Days,
        },
        ConvertedType::TIME_MILLIS => LogicalType::Time {
            unit: TimeUnit::Millis,
        },
        ConvertedType::UINT_8 => LogicalType::Primitive {
            data_type: DataType::U8,
        },
        ConvertedType::UINT_16 => LogicalType::Primitive {
            data_type: DataType::U16,
        },
        ConvertedType::UINT_32 => LogicalType::Primitive {
            data_type: DataType::U32,
        },
        ConvertedType::INT_8 => LogicalType::Primitive {
            data_type: DataType::I8,
        },
        ConvertedType::INT_16 => LogicalType::Primitive {
            data_type: DataType::I16,
        },
        ConvertedType::INT_32 => LogicalType::Primitive {
            data_type: DataType::I32,
        },
        _ => LogicalType::Primitive {
            data_type: DataType::I32,
        },
    }
}

fn translate_int64(logical: Option<&PqLogical>, converted: ConvertedType) -> LogicalType {
    if let Some(lt) = logical {
        return match lt {
            PqLogical::Timestamp {
                unit,
                is_adjusted_to_u_t_c,
            } => {
                use parquet::basic::TimeUnit as PqTimeUnit;
                // Parquet's TimeUnit enum has MILLIS, MICROS, NANOS.
                // SECONDS is not a standard Parquet timestamp unit; treat as MILLIS.
                let helium_unit = match unit {
                    PqTimeUnit::MILLIS => TimeUnit::Millis,
                    PqTimeUnit::MICROS => TimeUnit::Micros,
                    PqTimeUnit::NANOS => TimeUnit::Nanos,
                };
                // Parquet `is_adjusted_to_UTC` true → timezone = Some("UTC").
                let timezone = if *is_adjusted_to_u_t_c {
                    Some("UTC".to_string())
                } else {
                    None
                };
                LogicalType::Datetime {
                    unit: helium_unit,
                    timezone,
                }
            }
            PqLogical::Time { unit, .. } => LogicalType::Time {
                unit: match unit {
                    parquet::basic::TimeUnit::NANOS => TimeUnit::Nanos,
                    _ => TimeUnit::Micros,
                },
            },
            PqLogical::Integer {
                bit_width,
                is_signed,
            } => match (bit_width, is_signed) {
                (64, false) => LogicalType::Primitive {
                    data_type: DataType::U64,
                },
                _ => LogicalType::Primitive {
                    data_type: DataType::I64,
                },
            },
            _ => LogicalType::Primitive {
                data_type: DataType::I64,
            },
        };
    }
    match converted {
        ConvertedType::TIMESTAMP_MILLIS => LogicalType::Datetime {
            unit: TimeUnit::Millis,
            timezone: Some("UTC".to_string()),
        },
        ConvertedType::TIMESTAMP_MICROS => LogicalType::Datetime {
            unit: TimeUnit::Micros,
            timezone: Some("UTC".to_string()),
        },
        ConvertedType::TIME_MICROS => LogicalType::Time {
            unit: TimeUnit::Micros,
        },
        ConvertedType::UINT_64 => LogicalType::Primitive {
            data_type: DataType::U64,
        },
        ConvertedType::INT_64 => LogicalType::Primitive {
            data_type: DataType::I64,
        },
        _ => LogicalType::Primitive {
            data_type: DataType::I64,
        },
    }
}

fn translate_byte_array(logical: Option<&PqLogical>, converted: ConvertedType) -> LogicalType {
    if let Some(lt) = logical {
        return match lt {
            PqLogical::String | PqLogical::Json => LogicalType::Utf8,
            PqLogical::Enum => LogicalType::Dictionary {
                inner: Box::new(LogicalType::Utf8),
            },
            _ => LogicalType::Binary,
        };
    }
    match converted {
        ConvertedType::UTF8 | ConvertedType::JSON => LogicalType::Utf8,
        ConvertedType::ENUM => LogicalType::Dictionary {
            inner: Box::new(LogicalType::Utf8),
        },
        _ => LogicalType::Binary,
    }
}

// ---------------------------------------------------------------------------
// Group type translation
// ---------------------------------------------------------------------------

fn is_repeated(field: &PqType) -> bool {
    let info = field.get_basic_info();
    info.has_repetition() && info.repetition() == Repetition::REPEATED
}

/// Translate a group with `LIST` annotation → [`LogicalType::List`].
///
/// Handles the standard Parquet 3-level LIST structure:
/// ```text
/// <list-rep> group <name> (LIST) {
///   repeated group list {
///     <element-rep> <type> element;
///   }
/// }
/// ```
/// Falls back to treating the group as a `Struct` for non-standard patterns.
fn translate_list_group(group: &PqType, depth: usize) -> Result<LogicalType> {
    if let [middle] = group.get_fields()
        && is_repeated(middle)
    {
        return if middle.is_group()
            && let [element] = middle.get_fields()
        {
            Ok(LogicalType::List {
                inner: Box::new(parquet_field_to_logical_type(element, depth + 1)?),
            })
        } else {
            // Older files repeat the items themselves.
            parquet_field_to_logical_type(middle, depth)
        };
    }
    // Non-standard: fall back to Struct.
    translate_plain_group(group, depth)
}

/// Translate a group with `MAP` annotation → [`LogicalType::Map`].
///
/// Handles the standard Parquet MAP structure:
/// ```text
/// <map-rep> group <name> (MAP) {
///   repeated group key_value {
///     required <key-type> key;
///     <value-rep> <value-type> value;
///   }
/// }
/// ```
fn translate_map_group(group: &PqType, depth: usize) -> Result<LogicalType> {
    let fields = group.get_fields();
    if fields.len() == 1 {
        let kv_group = &fields[0];
        if kv_group.is_group() && is_repeated(kv_group) {
            let kv_fields = kv_group.get_fields();
            if kv_fields.len() == 2 {
                let key_field = &kv_fields[0];
                let val_field = &kv_fields[1];
                let key_lt = parquet_field_to_logical_type(key_field, depth + 1)?;
                let value_lt = parquet_field_to_logical_type(val_field, depth + 1)?;
                return Ok(LogicalType::Map {
                    key: Box::new(key_lt),
                    value: Box::new(value_lt),
                });
            }
        }
    }
    // Non-standard: fall back to Struct.
    translate_plain_group(group, depth)
}

/// Translate an unannotated group → [`LogicalType::Struct`].
fn translate_plain_group(group: &PqType, depth: usize) -> Result<LogicalType> {
    if depth >= MAX_DEPTH {
        return Err(HeliumError::Schema {
            column: group.name().into(),
            reason: format!("Parquet schema nesting exceeds maximum depth of {MAX_DEPTH}"),
        });
    }
    let mut field_specs = Vec::new();
    for field in group.get_fields() {
        let name = field.name().to_string();
        let lt = parquet_field_to_logical_type(field, depth + 1)?;
        let enc = default_encodings(&lt);
        field_specs.push(FieldSpec::new(name, lt, enc));
    }
    Ok(LogicalType::Struct {
        fields: field_specs,
    })
}

// ---------------------------------------------------------------------------
// Unit tests for write_parquet
// ---------------------------------------------------------------------------

#[cfg(test)]
mod writer_tests {
    use super::*;
    use crate::schema::encodings::default_encodings;
    use crate::{ColumnData, ColumnSpec, DataType, LogicalColumn, LogicalType, Schema};
    use std::collections::HashMap;

    fn make_schema(cols: &[(&str, LogicalType)]) -> Schema {
        Schema::new(
            cols.iter()
                .map(|(name, lt)| {
                    let enc = default_encodings(lt);
                    ColumnSpec::new((*name).to_string(), lt.clone(), enc)
                })
                .collect(),
        )
    }

    #[test]
    fn write_parquet_flat_primitives() {
        let lt_i64 = LogicalType::Primitive {
            data_type: DataType::I64,
        };
        let lt_f64 = LogicalType::Primitive {
            data_type: DataType::F64,
        };
        let lt_utf8 = LogicalType::Utf8;
        let schema = make_schema(&[
            ("id", lt_i64.clone()),
            ("score", lt_f64.clone()),
            ("label", lt_utf8.clone()),
        ]);

        let mut cols: HashMap<String, LogicalColumn> = HashMap::new();
        cols.insert(
            "id".into(),
            LogicalColumn::Primitive(ColumnData::I64(vec![1, 2, 3])),
        );
        cols.insert(
            "score".into(),
            LogicalColumn::Primitive(ColumnData::F64(vec![1.1, 2.2, 3.3])),
        );
        cols.insert(
            "label".into(),
            LogicalColumn::Utf8(vec!["a".into(), "b".into(), "c".into()]),
        );

        // Write to a named temp file so we can re-open it for reading.
        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_parquet(&schema, &cols, tmp.as_file().try_clone().unwrap()).unwrap();

        // Verify it's a valid Parquet file by reading back.
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let file = std::fs::File::open(tmp.path()).unwrap();
        let reader = SerializedFileReader::new(file).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 3);
    }

    #[test]
    fn write_parquet_nullable_column() {
        // recursive shape — what HeliumReader actually returns for recursive Nullable schemas
        // and therefore what the CLI hands to write_parquet on real data.
        let lt = LogicalType::Nullable {
            inner: Box::new(LogicalType::Primitive {
                data_type: DataType::I32,
            }),
        };
        let schema = make_schema(&[("x", lt.clone())]);

        let mut cols: HashMap<String, LogicalColumn> = HashMap::new();
        cols.insert(
            "x".into(),
            LogicalColumn::Nullable {
                present: vec![true, false, true],
                value: Box::new(LogicalColumn::Primitive(ColumnData::I32(vec![10, 30]))),
            },
        );

        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_parquet(&schema, &cols, tmp.as_file().try_clone().unwrap()).unwrap();

        use parquet::file::reader::{FileReader, SerializedFileReader};
        let file = std::fs::File::open(tmp.path()).unwrap();
        let reader = SerializedFileReader::new(file).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 3);
    }

    #[test]
    fn write_parquet_nullable_utf8_and_binary() {
        // Regression: Nullable<Utf8> and Nullable<Binary> previously expanded
        // their compact value array to full row count with empty-ByteArray
        // placeholders, which made the parquet ByteArray writer panic on
        // `assert!(self.data.is_some())` for the placeholder rows. The fix is
        // to pass the COMPACT values directly — parquet's write_batch already
        // expects values.len() == count(def_level == max).
        let schema = make_schema(&[
            (
                "name",
                LogicalType::Nullable {
                    inner: Box::new(LogicalType::Utf8),
                },
            ),
            (
                "blob",
                LogicalType::Nullable {
                    inner: Box::new(LogicalType::Binary),
                },
            ),
        ]);

        let mut cols: HashMap<String, LogicalColumn> = HashMap::new();
        cols.insert(
            "name".into(),
            LogicalColumn::Nullable {
                present: vec![true, false, true, false, true],
                value: Box::new(LogicalColumn::Utf8(vec![
                    "alpha".into(),
                    "gamma".into(),
                    "epsilon".into(),
                ])),
            },
        );
        cols.insert(
            "blob".into(),
            LogicalColumn::Nullable {
                present: vec![true, false, true, false, true],
                value: Box::new(LogicalColumn::Binary(vec![
                    vec![0xde, 0xad],
                    vec![0xbe, 0xef],
                    vec![0xfe, 0xed],
                ])),
            },
        );

        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_parquet(&schema, &cols, tmp.as_file().try_clone().unwrap()).unwrap();

        use parquet::file::reader::{FileReader, SerializedFileReader};
        let file = std::fs::File::open(tmp.path()).unwrap();
        let reader = SerializedFileReader::new(file).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 5);
    }

    #[test]
    fn write_parquet_nested_type_error() {
        let lt = LogicalType::Struct { fields: vec![] };
        let schema = make_schema(&[("s", lt.clone())]);
        let mut cols: HashMap<String, LogicalColumn> = HashMap::new();
        cols.insert("s".into(), LogicalColumn::Struct { fields: vec![] });

        let tmp = tempfile::NamedTempFile::new().unwrap();
        let err = write_parquet(&schema, &cols, tmp.as_file().try_clone().unwrap());
        assert!(err.is_err(), "expected error for nested type");
        let msg = format!("{:?}", err.unwrap_err());
        assert!(
            msg.contains("parquet writer does not yet support"),
            "unexpected error: {msg}"
        );
    }
}
