//! Default encoding pipelines for Helium column types.
//!
//! This is the **single canonical source** for encoding defaults used by all
//! format adapters (`avro`, `csv`, `json`, `parquet`). Every adapter calls
//! [`crate::schema::encodings::default_encodings`]; do not duplicate the policy in per-adapter code.
//!
//! # Policy summary
//!
//! | Physical column type | Default pipeline |
//! |---|---|
//! | `U8` — null flags of `Nullable` | `bitpack_auto → zstd` |
//! | `U8` — other values, union tags | `leb128 → zstd` |
//! | `Bool` | `pcodec` |
//! | `I8`–`I64`, `U16`–`U64` — integer **data** | `pcodec` |
//! | `F16` | `pcodec` |
//! | `F32`, `F64` — floating-point **data** | `decimal_float` |
//! | `Uuid` | `uuid` |
//! | `Bytes` — strings | `datetime_text` |
//! | `Bytes` — binary blobs | `zstd` |
//! | `U32` offsets (list, map, utf8, binary) | `delta → leb128 → zstd` |
//!
//! Integer data columns default to `pcodec`, which adapts per chunk internally
//! (no monotonic/time-series assumption); monotonic `offsets` keep `delta`. Floats
//! default to `decimal_float`, which is `pcodec` with a better layout for decimals.
//! Strings default to `datetime_text`, which is `zstd` unless all of them are datetimes.
//!
//! Composite types prepend one header encoding (offsets/present/tag) then
//! extend with the inner type's encodings.  [`crate::LogicalType::Struct`] always
//! has empty top-level encodings; leaf encodings live in child
//! [`crate::FieldSpec`] children.

use crate::{CoderSpec, DataType, DateUnit, LogicalType};

/// Generate default encoding pipeline vectors for a given [`LogicalType`].
///
/// The returned `Vec<Vec<CoderSpec>>` has one entry per physical encoding slot
/// required by the type (matching [`LogicalType::expected_encodings_len`]).
///
/// All format adapters call this function — it is the single place to update
/// the default encoding policy.
pub fn default_encodings(lt: &LogicalType) -> Vec<Vec<CoderSpec>> {
    match lt {
        LogicalType::Primitive { data_type } => vec![prim_coders(*data_type)],
        LogicalType::Utf8 => vec![offset_coders(), text_coders()],
        LogicalType::Binary => vec![offset_coders(), data_coders()],
        LogicalType::List { inner } => {
            let mut enc = vec![offset_coders()]; // offsets: U32
            enc.extend(default_encodings(inner));
            enc
        }
        LogicalType::Map { key, value } => {
            let mut enc = vec![offset_coders()]; // offsets: U32
            enc.extend(default_encodings(key));
            enc.extend(default_encodings(value));
            enc
        }
        LogicalType::Nullable { inner } => {
            let mut enc = vec![present_coders()]; // present: U8
            enc.extend(default_encodings(inner));
            enc
        }
        LogicalType::Union { variants } => {
            let mut enc = vec![u8_coders()]; // tag: U8
            for (_, v_lt) in variants {
                enc.extend(default_encodings(v_lt));
            }
            enc
        }
        // Struct: empty top-level; leaf encodings live in FieldSpec children.
        LogicalType::Struct { .. } => vec![],

        // Semantic type extensions.
        // Bool: one U8 leaf. pcodec needs at most one bit per value, and less when
        // values repeat.
        LogicalType::Bool => vec![vec![CoderSpec::new("pcodec")]],
        // Decimal128: two I64 leaves (high + low), both use the integer pipeline.
        LogicalType::Decimal128 { .. } => vec![
            prim_coders(DataType::I64), // high
            prim_coders(DataType::I64), // low
        ],
        // Date (Days): single I32 leaf.
        LogicalType::Date {
            unit: DateUnit::Days,
        } => vec![prim_coders(DataType::I32)],
        // Date (Millis): single I64 leaf.
        LogicalType::Date {
            unit: DateUnit::Millis,
        } => vec![prim_coders(DataType::I64)],
        // Datetime: single I64 leaf.
        LogicalType::Datetime { .. } | LogicalType::Time { .. } | LogicalType::Duration { .. } => {
            vec![prim_coders(DataType::I64)]
        }
        LogicalType::Decimal256 { .. } => vec![prim_coders(DataType::I64); 4],
        LogicalType::Uuid => vec![vec![CoderSpec::new("uuid")]],
        // Dictionary{inner}: inner type encodings + one U32 indices pipeline.
        LogicalType::Dictionary { inner } => {
            let mut enc = default_encodings(inner);
            enc.push(offset_coders()); // indices: U32
            enc
        }
    }
}

// ---------------------------------------------------------------------------
// Internal helpers (exported pub(crate) for use in adapter modules)
// ---------------------------------------------------------------------------

/// Pipeline for a primitive integer or float **data** physical type.
///
/// Integer data columns default to `pcodec`. pcodec adapts internally per chunk
/// (choosing mode/bit-width itself, with no monotonic or time-series
/// assumption), which is a far better blanket default than blindly `delta`-coding
/// every integer (harmful on non-sorted data) or `gorilla`-coding every float.
/// Floats default to `decimal_float`, which falls back to pcodec at the cost of one
/// byte when the values are not decimals.
/// The optimizer can still pick a different per-column pipeline when measured.
///
/// Note: this is for *data* leaves only — monotonic `offsets` keep `delta`
/// (see [`offset_coders`]).
pub(crate) fn prim_coders(dt: DataType) -> Vec<CoderSpec> {
    match dt {
        // Keep the light pipeline for small integers.
        DataType::U8 => u8_coders(),
        DataType::F32 | DataType::F64 => vec![CoderSpec::new("decimal_float")],
        _ => vec![CoderSpec::new("pcodec")],
    }
}

/// Pipeline for the null flags of a `Nullable` column: one bit per row, and zstd
/// finds the patterns that repeat.
pub(crate) fn present_coders() -> Vec<CoderSpec> {
    vec![CoderSpec::new("bitpack_auto"), CoderSpec::new("zstd")]
}

/// Pipeline for `U8` columns and union tags.
///
/// Skips `delta` — small tag indices don't benefit from differencing (a step down
/// produces a large unsigned wrap).
pub(crate) fn u8_coders() -> Vec<CoderSpec> {
    vec![CoderSpec::new("leb128"), CoderSpec::new("zstd")]
}

/// Pipeline for `U32` monotonically non-decreasing offset columns.
pub(crate) fn offset_coders() -> Vec<CoderSpec> {
    vec![
        CoderSpec::new("delta"),
        CoderSpec::new("leb128"),
        CoderSpec::new("zstd"),
    ]
}

/// Pipeline for the bytes of strings: zstd, except for datetimes of one format.
pub(crate) fn text_coders() -> Vec<CoderSpec> {
    vec![CoderSpec::new("datetime_text")]
}

/// Pipeline for raw `Bytes` payloads (binary blobs).
pub(crate) fn data_coders() -> Vec<CoderSpec> {
    vec![CoderSpec::new("zstd")]
}
