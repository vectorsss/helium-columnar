//! Schema ↔ Arrow schema conversion.
//!
//! Converts between Helium [`Schema`] and Arrow [`arrow::datatypes::Schema`].
//!
//! # Inverse direction note
//!
//! `schema_from_arrow` fills in **default encodings** for each leaf using
//! [`crate::schema::encodings::default_encodings`]. The bridge does not
//! optimize encodings — that is the optimizer's job.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Fields, Schema as ArrowSchema,
    TimeUnit as ArrowTimeUnit, UnionFields, UnionMode,
};

/// Where Arrow keeps the name of an extension type, and its name for UUIDs.
const EXTENSION_TYPE_NAME_KEY: &str = "ARROW:extension:name";
const UUID_EXTENSION: &str = "arrow.uuid";

use crate::core::coder::DataType as HeliumDataType;
use crate::core::error::{HeliumError, Result};
use crate::core::schema::{ColumnSpec, DateUnit, FieldSpec, LogicalType, Schema, TimeUnit};
use crate::schema::encodings::default_encodings;

/// Convert a Helium [`Schema`] to an Arrow [`ArrowSchema`].
///
/// Each top-level column becomes an Arrow `Field`. The `nullable` flag is
/// `true` if the `LogicalType` allows nulls; otherwise `false`. The same rule
/// applies to struct fields, list items, map values and union variants.
pub fn schema_to_arrow(schema: &Schema) -> ArrowSchema {
    let fields: Vec<ArrowField> = schema
        .columns
        .iter()
        .map(|col| logical_type_to_arrow_field(&col.name, &col.logical_type))
        .collect();
    ArrowSchema::new(fields)
}

/// The Arrow field for a column, struct field, list item or the like.
pub(super) fn logical_type_to_arrow_field(name: &str, lt: &LogicalType) -> ArrowField {
    ArrowField::new(name, logical_type_to_arrow(lt), allows_nulls(lt)).with_metadata(metadata(lt))
}

/// The number of bytes of a UUID in Arrow.
const UUID_BYTES: i32 = 16;

fn uuid_metadata() -> HashMap<String, String> {
    HashMap::from([(EXTENSION_TYPE_NAME_KEY.into(), UUID_EXTENSION.into())])
}

/// Arrow marks UUIDs in the metadata of the field. It has no mark for
/// dictionaries of UUIDs.
fn metadata(lt: &LogicalType) -> HashMap<String, String> {
    match lt {
        LogicalType::Nullable { inner } => metadata(inner),
        LogicalType::Uuid => uuid_metadata(),
        _ => HashMap::new(),
    }
}

fn is_uuid(field: &ArrowField) -> bool {
    field.data_type() == &ArrowDataType::FixedSizeBinary(UUID_BYTES)
        && field
            .metadata()
            .get(EXTENSION_TYPE_NAME_KEY)
            .is_some_and(|name| name == UUID_EXTENSION)
}

/// Whether an Arrow field for values of type `lt` must be nullable.
///
/// Arrow has no null flags for unions and dictionaries of their own values: a row is
/// null if the value it refers to is.
pub(super) fn allows_nulls(lt: &LogicalType) -> bool {
    match lt {
        LogicalType::Nullable { .. } => true,
        LogicalType::Dictionary { inner } => allows_nulls(inner),
        LogicalType::Union { variants } => variants.iter().any(|(_, v)| allows_nulls(v)),
        _ => false,
    }
}

/// `schema` with dictionary types replaced by the type of their values, at any
/// depth, where `decode` accepts that type.
///
/// Whether a column is stored as a dictionary is usually the optimizer's choice, and
/// not something readers should have to deal with. [`super::to_arrow_array_as`]
/// converts the data to match.
pub fn decode_dictionaries(
    schema: &ArrowSchema,
    decode: impl Fn(&ArrowDataType) -> bool + Copy,
) -> ArrowSchema {
    fn plain_field(
        field: &Arc<ArrowField>,
        decode: impl Fn(&ArrowDataType) -> bool + Copy,
    ) -> Arc<ArrowField> {
        let plain = plain_type(field.data_type(), decode);
        let field = field.as_ref().clone();
        Arc::new(if plain == ArrowDataType::FixedSizeBinary(UUID_BYTES) {
            field.with_data_type(plain).with_metadata(uuid_metadata())
        } else {
            field.with_data_type(plain)
        })
    }
    fn plain_type(
        data_type: &ArrowDataType,
        decode: impl Fn(&ArrowDataType) -> bool + Copy,
    ) -> ArrowDataType {
        match data_type {
            ArrowDataType::Dictionary(_, value) if decode(value) => plain_type(value, decode),
            ArrowDataType::List(item) => ArrowDataType::List(plain_field(item, decode)),
            ArrowDataType::Map(entry, sorted) => {
                ArrowDataType::Map(plain_field(entry, decode), *sorted)
            }
            ArrowDataType::Struct(fields) => {
                ArrowDataType::Struct(fields.iter().map(|f| plain_field(f, decode)).collect())
            }
            other => other.clone(),
        }
    }
    let fields: Fields = schema
        .fields()
        .iter()
        .map(|f| plain_field(f, decode))
        .collect();
    ArrowSchema::new(fields)
}

/// Convert an Arrow [`ArrowSchema`] to a Helium [`Schema`].
///
/// Encodings are filled with defaults via [`default_encodings`]. No
/// optimization is performed.
///
/// Returns `HeliumError::Schema` if an Arrow DataType has no Helium
/// equivalent (e.g., `Interval`).
pub fn schema_from_arrow(arrow_schema: &ArrowSchema) -> Result<Schema> {
    let columns: Result<Vec<ColumnSpec>> = arrow_schema
        .fields()
        .iter()
        .map(|field| arrow_field_to_column_spec(field))
        .collect();
    Ok(Schema::new(columns?))
}

// ---------------------------------------------------------------------------
// Helium → Arrow DataType
// ---------------------------------------------------------------------------

/// Convert a Helium `LogicalType` to an Arrow `DataType`.
pub fn logical_type_to_arrow(lt: &LogicalType) -> ArrowDataType {
    match lt {
        LogicalType::Primitive { data_type } => helium_data_type_to_arrow(*data_type),
        LogicalType::Utf8 => ArrowDataType::Utf8,
        LogicalType::Binary => ArrowDataType::Binary,

        // recursive Dictionary{inner}
        LogicalType::Dictionary { inner } => ArrowDataType::Dictionary(
            Box::new(ArrowDataType::UInt32),
            Box::new(logical_type_to_arrow(inner)),
        ),

        // recursive types
        LogicalType::Struct { fields } => {
            let arrow_fields: Vec<ArrowField> = fields
                .iter()
                .map(|f| logical_type_to_arrow_field(&f.name, &f.logical_type))
                .collect();
            ArrowDataType::Struct(Fields::from(arrow_fields))
        }

        LogicalType::List { inner } => {
            ArrowDataType::List(Arc::new(logical_type_to_arrow_field("item", inner)))
        }

        LogicalType::Map { key, value } => {
            let struct_fields = Fields::from(vec![
                logical_type_to_arrow_field("key", key),
                logical_type_to_arrow_field("value", value),
            ]);
            let entries_field = Arc::new(ArrowField::new(
                "entries",
                ArrowDataType::Struct(struct_fields),
                false,
            ));
            ArrowDataType::Map(entries_field, false)
        }

        LogicalType::Nullable { inner } => {
            // The DataType itself doesn't change; nullability is a field property.
            logical_type_to_arrow(inner)
        }

        LogicalType::Union { variants } => {
            let union_fields: UnionFields = UnionFields::new(
                variants.iter().enumerate().map(|(i, _)| i as i8),
                variants
                    .iter()
                    .map(|(name, v_lt)| logical_type_to_arrow_field(name, v_lt)),
            );
            ArrowDataType::Union(union_fields, UnionMode::Dense)
        }

        // Semantic type extensions.
        LogicalType::Bool => ArrowDataType::Boolean,
        // Arrow uses `u8` for precision and `i8` for scale; precision fits u8 (1..=38);
        // scale fits i8 (0..=precision ≤ 38 ≤ 127).
        LogicalType::Decimal128 { precision, scale } => {
            ArrowDataType::Decimal128(*precision, *scale as i8)
        }
        LogicalType::Date {
            unit: DateUnit::Days,
        } => ArrowDataType::Date32,
        LogicalType::Date {
            unit: DateUnit::Millis,
        } => ArrowDataType::Date64,
        LogicalType::Datetime { unit, timezone } => {
            let arrow_unit = helium_time_unit_to_arrow(*unit);
            let tz = timezone.as_deref().map(Arc::from);
            ArrowDataType::Timestamp(arrow_unit, tz)
        }
        LogicalType::Time { unit } => match unit {
            TimeUnit::Seconds | TimeUnit::Millis => {
                ArrowDataType::Time32(helium_time_unit_to_arrow(*unit))
            }
            TimeUnit::Micros | TimeUnit::Nanos => {
                ArrowDataType::Time64(helium_time_unit_to_arrow(*unit))
            }
        },
        LogicalType::Duration { unit } => ArrowDataType::Duration(helium_time_unit_to_arrow(*unit)),
        LogicalType::Decimal256 { precision, scale } => {
            ArrowDataType::Decimal256(*precision, *scale as i8)
        }
        LogicalType::Uuid => ArrowDataType::FixedSizeBinary(UUID_BYTES),
    }
}

fn helium_time_unit_to_arrow(unit: TimeUnit) -> ArrowTimeUnit {
    match unit {
        TimeUnit::Seconds => ArrowTimeUnit::Second,
        TimeUnit::Millis => ArrowTimeUnit::Millisecond,
        TimeUnit::Micros => ArrowTimeUnit::Microsecond,
        TimeUnit::Nanos => ArrowTimeUnit::Nanosecond,
    }
}

fn arrow_time_unit_to_helium(unit: &ArrowTimeUnit) -> TimeUnit {
    match unit {
        ArrowTimeUnit::Second => TimeUnit::Seconds,
        ArrowTimeUnit::Millisecond => TimeUnit::Millis,
        ArrowTimeUnit::Microsecond => TimeUnit::Micros,
        ArrowTimeUnit::Nanosecond => TimeUnit::Nanos,
    }
}

fn helium_data_type_to_arrow(dt: HeliumDataType) -> ArrowDataType {
    match dt {
        HeliumDataType::I8 => ArrowDataType::Int8,
        HeliumDataType::I16 => ArrowDataType::Int16,
        HeliumDataType::I32 => ArrowDataType::Int32,
        HeliumDataType::I64 => ArrowDataType::Int64,
        HeliumDataType::U8 => ArrowDataType::UInt8,
        HeliumDataType::U16 => ArrowDataType::UInt16,
        HeliumDataType::U32 => ArrowDataType::UInt32,
        HeliumDataType::U64 => ArrowDataType::UInt64,
        HeliumDataType::F16 => ArrowDataType::Float16,
        HeliumDataType::F32 => ArrowDataType::Float32,
        HeliumDataType::F64 => ArrowDataType::Float64,
        HeliumDataType::Bytes => ArrowDataType::Binary,
    }
}

// ---------------------------------------------------------------------------
// Arrow → Helium LogicalType
// ---------------------------------------------------------------------------

fn arrow_data_type_to_helium(dt: &ArrowDataType) -> Result<LogicalType> {
    match dt {
        ArrowDataType::Int8 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::I8,
        }),
        ArrowDataType::Int16 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::I16,
        }),
        ArrowDataType::Int32 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::I32,
        }),
        ArrowDataType::Int64 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::I64,
        }),
        ArrowDataType::UInt8 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::U8,
        }),
        ArrowDataType::UInt16 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::U16,
        }),
        ArrowDataType::UInt32 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::U32,
        }),
        ArrowDataType::UInt64 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::U64,
        }),
        ArrowDataType::Float16 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::F16,
        }),
        ArrowDataType::Float32 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::F32,
        }),
        ArrowDataType::Float64 => Ok(LogicalType::Primitive {
            data_type: HeliumDataType::F64,
        }),
        ArrowDataType::Utf8 => Ok(LogicalType::Utf8),
        ArrowDataType::Binary => Ok(LogicalType::Binary),

        ArrowDataType::List(inner_field) => Ok(LogicalType::List {
            inner: Box::new(arrow_field_to_helium(inner_field)?),
        }),

        ArrowDataType::Map(entries_field, _) => {
            // entries_field should be a Struct with 2 fields: key, value
            let ArrowDataType::Struct(struct_fields) = entries_field.data_type() else {
                return Err(HeliumError::Schema {
                    column: "<arrow_schema>".into(),
                    reason: "Arrow Map entries field must be a Struct".into(),
                });
            };
            if struct_fields.len() != 2 {
                return Err(HeliumError::Schema {
                    column: "<arrow_schema>".into(),
                    reason: "Arrow Map struct must have exactly 2 fields (key, value)".into(),
                });
            }
            let key_lt = arrow_values_to_helium(&struct_fields[0])?;
            let val_lt = arrow_field_to_helium(&struct_fields[1])?;
            Ok(LogicalType::Map {
                key: Box::new(key_lt),
                value: Box::new(val_lt),
            })
        }

        ArrowDataType::Struct(fields) => {
            let spec_fields: Result<Vec<FieldSpec>> = fields
                .iter()
                .map(|f| arrow_field_to_field_spec(f))
                .collect();
            Ok(LogicalType::Struct {
                fields: spec_fields?,
            })
        }

        ArrowDataType::Union(union_fields, UnionMode::Dense) => {
            let variants: Result<Vec<(String, LogicalType)>> = union_fields
                .iter()
                .map(|(_, f)| Ok((f.name().to_string(), arrow_field_to_helium(f)?)))
                .collect();
            Ok(LogicalType::Union {
                variants: variants?,
            })
        }

        ArrowDataType::Dictionary(key_type, val_type) => {
            // We only support UInt32 index type
            if key_type.as_ref() != &ArrowDataType::UInt32 {
                return Err(HeliumError::Schema {
                    column: "<arrow_schema>".into(),
                    reason: format!(
                        "Arrow Dictionary key type {key_type} not supported; only UInt32 is"
                    ),
                });
            }
            // Produce recursive Dictionary{inner} for all value types.
            let inner_lt = match val_type.as_ref() {
                // Written from a dictionary of UUIDs, which has no mark.
                ArrowDataType::FixedSizeBinary(UUID_BYTES) => LogicalType::Uuid,
                other => arrow_data_type_to_helium(other)?,
            };
            Ok(LogicalType::Dictionary {
                inner: Box::new(inner_lt),
            })
        }

        // Semantic type extensions.
        ArrowDataType::Boolean => Ok(LogicalType::Bool),
        ArrowDataType::Decimal128(precision, scale)
        | ArrowDataType::Decimal256(precision, scale) => {
            // Arrow scale is i8 (can be negative for "super-integer" scaling);
            // Helium restricts to 0..=precision. Reject negative scale.
            let precision = *precision;
            let scale = u8::try_from(*scale).map_err(|_| HeliumError::Schema {
                column: "<arrow_schema>".into(),
                reason: format!(
                    "Arrow decimal scale {scale} is negative; Helium requires 0 ≤ scale ≤ precision"
                ),
            })?;
            Ok(match dt {
                ArrowDataType::Decimal128(..) => LogicalType::Decimal128 { precision, scale },
                _ => LogicalType::Decimal256 { precision, scale },
            })
        }

        ArrowDataType::Time32(unit) | ArrowDataType::Time64(unit) => Ok(LogicalType::Time {
            unit: arrow_time_unit_to_helium(unit),
        }),
        ArrowDataType::Duration(unit) => Ok(LogicalType::Duration {
            unit: arrow_time_unit_to_helium(unit),
        }),

        ArrowDataType::Date32 => Ok(LogicalType::Date {
            unit: DateUnit::Days,
        }),
        ArrowDataType::Date64 => Ok(LogicalType::Date {
            unit: DateUnit::Millis,
        }),

        ArrowDataType::Timestamp(unit, tz) => {
            let helium_unit = arrow_time_unit_to_helium(unit);
            let timezone = tz.as_deref().map(str::to_owned);
            Ok(LogicalType::Datetime {
                unit: helium_unit,
                timezone,
            })
        }

        other => Err(HeliumError::Schema {
            column: "<arrow_schema>".into(),
            reason: format!(
                "Arrow DataType {other} has no Helium equivalent; \
                 supported types include all integers, floats, Boolean, Utf8, Binary, \
                 Decimal128/256, Date32/64, Timestamp, Time32/64, Duration, UUID, List, Map, \
                 Struct, Union"
            ),
        }),
    }
}

/// The type of a field's values without its nulls.
fn arrow_values_to_helium(field: &ArrowField) -> Result<LogicalType> {
    if is_uuid(field) {
        return Ok(LogicalType::Uuid);
    }
    arrow_data_type_to_helium(field.data_type())
}

/// The type of a field's values, `Nullable` if the field may contain nulls.
fn arrow_field_to_helium(field: &ArrowField) -> Result<LogicalType> {
    let lt = arrow_values_to_helium(field)?;
    Ok(if field.is_nullable() {
        LogicalType::Nullable {
            inner: Box::new(lt),
        }
    } else {
        lt
    })
}

fn arrow_field_to_column_spec(field: &ArrowField) -> Result<ColumnSpec> {
    let lt = arrow_field_to_helium(field)?;
    let encodings = default_encodings(&lt);
    Ok(ColumnSpec::new(field.name().clone(), lt, encodings))
}

fn arrow_field_to_field_spec(field: &ArrowField) -> Result<FieldSpec> {
    let lt = arrow_field_to_helium(field)?;
    let encodings = default_encodings(&lt);
    Ok(FieldSpec::new(field.name().clone(), lt, encodings))
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::schema::Schema;

    #[test]
    fn schema_to_arrow_basic() {
        let schema = Schema::new(vec![
            ColumnSpec::primitive("id", HeliumDataType::I64, vec![]),
            ColumnSpec::utf8("name", vec![], vec![]),
        ]);
        let arrow_schema = schema_to_arrow(&schema);
        assert_eq!(arrow_schema.fields().len(), 2);
        assert_eq!(arrow_schema.field(0).name(), "id");
        assert_eq!(arrow_schema.field(0).data_type(), &ArrowDataType::Int64);
        assert!(!arrow_schema.field(0).is_nullable());
        assert_eq!(arrow_schema.field(1).name(), "name");
        assert_eq!(arrow_schema.field(1).data_type(), &ArrowDataType::Utf8);
    }

    #[test]
    fn schema_from_arrow_basic() {
        let arrow_schema = ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("label", ArrowDataType::Utf8, true),
        ]);
        let schema = schema_from_arrow(&arrow_schema).unwrap();
        assert_eq!(schema.columns.len(), 2);
        assert_eq!(schema.columns[0].name, "id");
        assert!(matches!(
            schema.columns[0].logical_type,
            LogicalType::Primitive {
                data_type: HeliumDataType::I64
            }
        ));
        assert_eq!(schema.columns[1].name, "label");
        // nullable=true in Arrow → Nullable { inner: Utf8 } in Helium
        assert!(matches!(
            schema.columns[1].logical_type,
            LogicalType::Nullable { .. }
        ));
    }

    #[test]
    fn schema_roundtrip_logical_types() {
        // Build a 5-column schema with varied types
        let schema = Schema::new(vec![
            ColumnSpec::primitive("a", HeliumDataType::I32, vec![]),
            ColumnSpec::utf8("b", vec![], vec![]),
            ColumnSpec::binary("c", vec![], vec![]),
            ColumnSpec::nullable(
                "d",
                LogicalType::Primitive {
                    data_type: HeliumDataType::F64,
                },
                vec![vec![], vec![]],
            ),
            ColumnSpec::list(
                "e",
                LogicalType::Primitive {
                    data_type: HeliumDataType::U32,
                },
                vec![vec![], vec![]],
            ),
        ]);
        let arrow_schema = schema_to_arrow(&schema);
        let back = schema_from_arrow(&arrow_schema).unwrap();
        // Compare logical types only (encodings differ by design)
        for (orig, rebuilt) in schema.columns.iter().zip(back.columns.iter()) {
            assert_eq!(orig.name, rebuilt.name, "column name mismatch");
            assert_eq!(
                orig.logical_type, rebuilt.logical_type,
                "logical type mismatch for column '{}'",
                orig.name
            );
        }
    }
}
