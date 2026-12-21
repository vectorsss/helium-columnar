//! JSON / NDJSON → Helium [`crate::Schema`] type inferrer.
//!
//! # Feature flag: `schema-json`
//!
//! ```toml
//! helium-columnar = { version = "0.1", features = ["schema-json"] }
//! ```
//!
//! # Input format
//!
//! Accepts either:
//! * A JSON **array** of objects: `[{...}, {...}, ...]`
//! * **NDJSON** (newline-delimited JSON): one object per line
//!
//! All top-level values must be JSON objects; other root shapes are rejected.
//!
//! # Type inference
//!
//! Every record is read, so a null, a new field or a different type anywhere in
//! the input is taken into account. For each field:
//!
//! | Observed JSON value(s) | Inferred [`crate::LogicalType`] |
//! |---|---|
//! | Integer numbers only | `Primitive(I64)` |
//! | Float numbers only | `Primitive(F64)` |
//! | Boolean values only | `Bool` |
//! | Integer + Boolean | `Primitive(I64)` (bool promotes to int) |
//! | Integer + Float | `Primitive(F64)` (int promotes to float) |
//! | Strings only | `Utf8`; `Uuid` if all are UUIDs in lower case with hyphens |
//! | Objects only | `Struct { fields }` (recursive) |
//! | Arrays only | `List { inner }` (element type merged across all rows) |
//! | `null` + one other type | `Nullable { inner: T }` |
//! | 2–3 incompatible non-null types | `Union { variants }` |
//! | ≥ 4 incompatible non-null types | `Utf8` (fallback) |
//! | Only `null` values | `Utf8` (no usable type information) |
//!
//! If a field is **absent** in some records it is considered nullable.
//!
//! # Limitations
//!
//! * Nested types are inferred recursively but depth is capped at
//!   16 levels (`JSON_MAX_DEPTH`) to avoid unbounded recursion.
//! * Arrays of mixed or heterogeneous types fall back to `List<Utf8>`.
//! * Union variant names are fixed: `"bool"`, `"int"`, `"float"`, `"string"`,
//!   `"object"`, `"array"` — these become wire-frozen once written to a `.he`
//!   file (per Helium Union semantics).

use std::collections::HashMap;
use std::path::Path;

use crate::{ColumnSpec, DataType, FieldSpec, HeliumError, LogicalType, Result, Schema};

use super::encodings::default_encodings;
use super::row_view::RowView;
use super::text::is_uuid;

/// Maximum JSON nesting depth for type inference.
///
/// Values deeper than this are treated as `Utf8` (raw JSON string).
/// The value 16 limits recursion during type inference to avoid unbounded
/// stack usage on pathologically nested input.
const JSON_MAX_DEPTH: usize = 16;

/// Maximum number of distinct non-null variant types before a mixed-type
/// field falls back from `Union` to `Utf8`.
const DEFAULT_MAX_UNION_VARIANTS: usize = 3;

// ---------------------------------------------------------------------------
// Public options
// ---------------------------------------------------------------------------

/// Options controlling JSON schema inference.
#[derive(Debug, Clone)]
pub struct JsonInferOptions {
    /// Maximum number of records (objects) to look at. Default: all of them.
    ///
    /// With a lower limit, loading fails if a later record has a null or a type
    /// that the first ones did not show.
    pub max_records: usize,
    /// Maximum number of distinct non-null variant types in a field before
    /// falling back from [`LogicalType::Union`] to [`LogicalType::Utf8`].
    /// Default: 3.
    pub max_union_variants: usize,
}

impl Default for JsonInferOptions {
    fn default() -> Self {
        Self {
            max_records: usize::MAX,
            max_union_variants: DEFAULT_MAX_UNION_VARIANTS,
        }
    }
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

/// Infer a Helium [`Schema`] from a JSON or NDJSON file at `path`.
pub fn schema_from_json(path: &Path) -> Result<Schema> {
    let content = std::fs::read_to_string(path).map_err(HeliumError::Io)?;
    schema_from_json_str_with_options(&content, &JsonInferOptions::default())
}

/// Infer a Helium [`Schema`] from a JSON or NDJSON file with custom options.
pub fn schema_from_json_with_options(path: &Path, opts: &JsonInferOptions) -> Result<Schema> {
    let content = std::fs::read_to_string(path).map_err(HeliumError::Io)?;
    schema_from_json_str_with_options(&content, opts)
}

/// Infer a Helium [`Schema`] from an in-memory JSON or NDJSON string.
pub fn schema_from_json_str(json: &str) -> Result<Schema> {
    schema_from_json_str_with_options(json, &JsonInferOptions::default())
}

/// Infer a Helium [`Schema`] from an in-memory JSON or NDJSON string with custom options.
pub fn schema_from_json_str_with_options(json: &str, opts: &JsonInferOptions) -> Result<Schema> {
    let mut acc = ObjAcc::default();
    for_each_json_record(json, opts.max_records, |record| acc.observe(&record, 0))?;
    if acc.total_records == 0 {
        return Err(HeliumError::Schema {
            column: "<json>".into(),
            reason: "JSON input has no objects to infer a schema from".into(),
        });
    }
    let columns = columns_from_acc(&acc, opts);
    let schema = Schema::new(columns);
    schema.validate()?;
    Ok(schema)
}

// ---------------------------------------------------------------------------
// Record parsing
// ---------------------------------------------------------------------------

/// Call `f` on up to `max_records` top-level objects of a JSON array or NDJSON
/// input (one object per line).
fn for_each_json_record(
    input: &str,
    max_records: usize,
    mut f: impl FnMut(serde_json::Map<String, serde_json::Value>),
) -> Result<()> {
    let input = input.trim();

    // Try JSON array first.
    if input.starts_with('[') {
        let items: Vec<serde_json::Value> = serde_json::from_str(input)
            .map_err(|e| HeliumError::Format(format!("JSON parse error: {e}")))?;
        for item in items.into_iter().take(max_records) {
            match item {
                serde_json::Value::Object(m) => f(m),
                _ => {
                    return Err(HeliumError::Schema {
                        column: "<json>".into(),
                        reason: "JSON array must contain only objects".into(),
                    });
                }
            }
        }
        return Ok(());
    }

    // Fall back to NDJSON.
    let lines = input
        .lines()
        .enumerate()
        .map(|(i, line)| (i + 1, line.trim()))
        .filter(|(_, line)| !line.is_empty());
    for (line_no, line) in lines.take(max_records) {
        match serde_json::from_str(line) {
            Ok(serde_json::Value::Object(m)) => f(m),
            Ok(_) => {
                return Err(HeliumError::Schema {
                    column: "<json>".into(),
                    reason: format!("NDJSON line {line_no} is not a JSON object"),
                });
            }
            Err(e) => {
                return Err(HeliumError::Format(format!(
                    "NDJSON parse error at line {line_no}: {e}"
                )));
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Type inference internals
// ---------------------------------------------------------------------------

/// Which basic JSON value kinds have been seen for one field.
///
/// Objects and arrays are tracked separately because merging their inner
/// structure requires recursive inference. `ArrAcc` is `Box`ed to break the
/// recursive type cycle (`FieldAcc → ArrAcc → FieldAcc`).
#[derive(Debug, Default)]
struct FieldAcc {
    seen_bool: bool,
    seen_int: bool,
    seen_float: bool,
    seen_str: bool,
    /// A string that is not a UUID.
    seen_text: bool,
    seen_null: bool,
    obj_acc: Option<ObjAcc>,
    arr_acc: Option<Box<ArrAcc>>,
    /// Number of records in which this field appeared (used to detect
    /// fields that are absent in some records → nullable).
    record_count: usize,
}

/// Accumulator for nested JSON object fields.
#[derive(Debug, Default)]
struct ObjAcc {
    field_order: Vec<String>,
    fields: HashMap<String, FieldAcc>,
    total_records: usize,
}

/// Accumulator for JSON array element types.
///
/// `inner` is `Box`ed to break the recursive cycle `FieldAcc → ArrAcc → FieldAcc`.
#[derive(Debug, Default)]
struct ArrAcc {
    inner: Box<FieldAcc>,
}

impl ObjAcc {
    /// Take one object into account. `depth` is the nesting depth of its values.
    ///
    /// A field that is missing here is nullable: its `record_count` stays below
    /// `total_records`.
    fn observe(&mut self, obj: &serde_json::Map<String, serde_json::Value>, depth: usize) {
        self.total_records += 1;
        for (key, value) in obj {
            if !self.fields.contains_key(key) {
                self.field_order.push(key.clone());
                self.fields.insert(key.clone(), FieldAcc::default());
            }
            if let Some(field) = self.fields.get_mut(key) {
                field.observe(value, depth);
                field.record_count += 1;
            }
        }
    }
}

impl FieldAcc {
    fn observe(&mut self, v: &serde_json::Value, depth: usize) {
        match v {
            serde_json::Value::Null => self.seen_null = true,
            serde_json::Value::Bool(_) => self.seen_bool = true,
            serde_json::Value::Number(n) => {
                if n.is_i64() || n.is_u64() {
                    self.seen_int = true;
                } else {
                    self.seen_float = true;
                }
            }
            serde_json::Value::String(s) => {
                self.seen_str = true;
                self.seen_text = self.seen_text || !is_uuid(s);
            }
            serde_json::Value::Object(obj) => {
                if depth < JSON_MAX_DEPTH {
                    self.obj_acc
                        .get_or_insert_with(ObjAcc::default)
                        .observe(obj, depth + 1);
                }
            }
            serde_json::Value::Array(arr) => {
                if depth < JSON_MAX_DEPTH {
                    let acc = self
                        .arr_acc
                        .get_or_insert_with(|| Box::new(ArrAcc::default()));
                    for elem in arr {
                        acc.inner.observe(elem, depth + 1);
                    }
                }
            }
        }
    }

    /// Convert the accumulated information to a [`LogicalType`].
    fn to_logical_type(&self, total_records: usize, max_union_variants: usize) -> LogicalType {
        let has_null = self.seen_null || (total_records > 0 && self.record_count < total_records);

        // Collect distinct non-null "kinds".
        let has_obj = self.obj_acc.is_some();
        let has_arr = self.arr_acc.is_some();

        let scalar_count = usize::from(self.seen_bool)
            + usize::from(self.seen_int)
            + usize::from(self.seen_float)
            + usize::from(self.seen_str);

        let total_kinds = scalar_count + usize::from(has_obj) + usize::from(has_arr);

        let leaf = if total_kinds == 0 {
            // Only nulls seen.
            LogicalType::Utf8
        } else if total_kinds == 1 {
            // Single non-null type.
            if has_obj {
                if let Some(acc) = self.obj_acc.as_ref() {
                    obj_acc_to_struct(acc, max_union_variants)
                } else {
                    LogicalType::Utf8
                }
            } else if has_arr {
                if let Some(acc) = self.arr_acc.as_ref() {
                    let inner = acc.inner.to_logical_type(0, max_union_variants);
                    LogicalType::List {
                        inner: Box::new(inner),
                    }
                } else {
                    LogicalType::Utf8
                }
            } else if self.seen_str && !self.seen_text {
                LogicalType::Uuid
            } else {
                single_scalar_type(
                    self.seen_bool,
                    self.seen_int,
                    self.seen_float,
                    self.seen_str,
                )
            }
        } else if total_kinds <= max_union_variants {
            // 2–N compatible or union types.
            // Try numeric promotions first.
            let all_numeric = !self.seen_str && !has_obj && !has_arr;
            if all_numeric {
                // bool → int, int → float promotions.
                if self.seen_float || (self.seen_bool && self.seen_int) {
                    // bool+int+float, or just float, or bool+float: promote to F64.
                    // If only bool+int (no float): promote to I64.
                    if self.seen_float {
                        LogicalType::Primitive {
                            data_type: DataType::F64,
                        }
                    } else {
                        // bool + int only
                        LogicalType::Primitive {
                            data_type: DataType::I64,
                        }
                    }
                } else if self.seen_bool && !self.seen_int {
                    LogicalType::Bool
                } else {
                    LogicalType::Primitive {
                        data_type: DataType::I64,
                    }
                }
            } else {
                // Incompatible types → Union (variant count ≤ max).
                build_union(self, max_union_variants)
            }
        } else {
            // Too many variants → fall back to Utf8.
            LogicalType::Utf8
        };

        if has_null {
            LogicalType::Nullable {
                inner: Box::new(leaf),
            }
        } else {
            leaf
        }
    }
}

fn single_scalar_type(
    seen_bool: bool,
    seen_int: bool,
    seen_float: bool,
    seen_str: bool,
) -> LogicalType {
    if seen_str {
        LogicalType::Utf8
    } else if seen_float {
        LogicalType::Primitive {
            data_type: DataType::F64,
        }
    } else if seen_int {
        LogicalType::Primitive {
            data_type: DataType::I64,
        }
    } else if seen_bool {
        LogicalType::Bool
    } else {
        LogicalType::Utf8
    }
}

fn obj_acc_to_struct(acc: &ObjAcc, max_union_variants: usize) -> LogicalType {
    let fields: Vec<FieldSpec> = acc
        .field_order
        .iter()
        .map(|name| {
            let field_acc = &acc.fields[name];
            let lt = field_acc.to_logical_type(acc.total_records, max_union_variants);
            let enc = default_encodings(&lt);
            FieldSpec::new(name.clone(), lt, enc)
        })
        .collect();
    LogicalType::Struct { fields }
}

/// Build a Union from a multi-kind [`FieldAcc`].
///
/// Variant names use stable identifiers that become wire-frozen in the Helium schema.
fn build_union(acc: &FieldAcc, max_union_variants: usize) -> LogicalType {
    let mut variants: Vec<(String, LogicalType)> = Vec::new();
    if acc.seen_bool {
        variants.push(("bool".into(), LogicalType::Bool));
    }
    if acc.seen_int {
        variants.push((
            "int".into(),
            LogicalType::Primitive {
                data_type: DataType::I64,
            },
        ));
    }
    if acc.seen_float {
        variants.push((
            "float".into(),
            LogicalType::Primitive {
                data_type: DataType::F64,
            },
        ));
    }
    if acc.seen_str {
        variants.push(("string".into(), LogicalType::Utf8));
    }
    if let Some(obj) = &acc.obj_acc {
        variants.push(("object".into(), obj_acc_to_struct(obj, max_union_variants)));
    }
    if let Some(arr) = &acc.arr_acc {
        let inner = arr.inner.to_logical_type(0, max_union_variants);
        variants.push((
            "array".into(),
            LogicalType::List {
                inner: Box::new(inner),
            },
        ));
    }
    if variants.len() > max_union_variants {
        return LogicalType::Utf8;
    }
    LogicalType::Union { variants }
}

// ---------------------------------------------------------------------------
// Top-level column accumulation
// ---------------------------------------------------------------------------

fn columns_from_acc(acc: &ObjAcc, opts: &JsonInferOptions) -> Vec<ColumnSpec> {
    acc.field_order
        .iter()
        .map(|name| {
            let lt = acc.fields[name].to_logical_type(acc.total_records, opts.max_union_variants);
            let enc = default_encodings(&lt);
            ColumnSpec::new(name.clone(), lt, enc)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// JSON / NDJSON writer
// ---------------------------------------------------------------------------

/// Write a Helium schema + columns to NDJSON format (one JSON object per line).
///
/// Each row is emitted as `{"col1": value, "col2": value, ...}\n`.
/// Column order matches `schema.columns`.
///
/// ## Value encoding
///
/// | Helium type | JSON form |
/// |---|---|
/// | `Primitive(int)` | JSON number |
/// | `Primitive(float)` | JSON number (NaN → `null`) |
/// | `Utf8` | JSON string |
/// | `Binary` | JSON string (lowercase hex) |
/// | `Decimal128`, `Decimal256` | JSON string with all the fractional digits of its scale |
/// | `Date` | JSON string, `YYYY-MM-DD` |
/// | `Datetime` | JSON string, `YYYY-MM-DDTHH:MM:SSZ`, with fractional seconds in the column's unit when there are any |
/// | `Time`, `Duration` | JSON string, `HH:MM:SS`, with fractional seconds likewise |
/// | `Uuid` | JSON string in lower case with hyphens |
/// | `Nullable<T>` | `null` or T's form |
/// | `Struct` | JSON object |
/// | `List<T>` | JSON array |
/// | `Map<K,V>` | JSON object (keys coerced to string) |
/// | `Union` | `{"variant_name": value}` |
///
/// # Errors
///
/// Returns [`HeliumError::Schema`] if a column in `schema` is missing from
/// `columns` or if row counts are inconsistent.
pub fn write_json<W: std::io::Write>(
    schema: &Schema,
    columns: &std::collections::HashMap<String, crate::LogicalColumn>,
    mut writer: W,
) -> crate::Result<()> {
    use crate::HeliumError;
    use std::io::Write as IoWrite;

    // Resolve columns in schema order.
    let cols: Vec<(&str, &crate::LogicalColumn, &LogicalType)> = schema
        .columns
        .iter()
        .map(|spec| {
            let lc = columns.get(&spec.name).ok_or_else(|| HeliumError::Schema {
                column: spec.name.clone(),
                reason: "column present in schema but missing from data map".into(),
            })?;
            Ok((spec.name.as_str(), lc, &spec.logical_type))
        })
        .collect::<crate::Result<_>>()?;

    if cols.is_empty() {
        return Ok(());
    }

    let row_count = cols[0].1.row_count();
    for (name, lc, _) in &cols {
        if lc.row_count() != row_count {
            return Err(HeliumError::Schema {
                column: (*name).to_string(),
                reason: format!(
                    "row count mismatch: expected {row_count}, got {}",
                    lc.row_count()
                ),
            });
        }
    }

    let views: Vec<(&str, RowView<'_>)> = cols
        .iter()
        .map(|(name, lc, lt)| Ok((*name, RowView::new(lc, lt)?)))
        .collect::<crate::Result<_>>()?;
    for row in 0..row_count {
        let mut obj = serde_json::Map::new();
        for (name, view) in &views {
            let val =
                logical_column_row_to_json_value(view, row).unwrap_or(serde_json::Value::Null);
            obj.insert((*name).to_string(), val);
        }
        let line = serde_json::to_string(&serde_json::Value::Object(obj))
            .map_err(|e| HeliumError::Format(format!("JSON serialisation error: {e}")))?;
        IoWrite::write_all(&mut writer, line.as_bytes()).map_err(HeliumError::Io)?;
        IoWrite::write_all(&mut writer, b"\n").map_err(HeliumError::Io)?;
    }
    Ok(())
}

/// Convert a single row of a [`LogicalColumn`] to a [`serde_json::Value`].
fn logical_column_row_to_json_value(view: &RowView<'_>, row: usize) -> Option<serde_json::Value> {
    use crate::LogicalColumn;
    use serde_json::{Value, json};

    match view.col {
        LogicalColumn::Primitive(cd) => Some(column_data_to_json(cd, row)),
        LogicalColumn::Utf8(v) => v.get(row).map(|s| Value::String(s.clone())),
        LogicalColumn::Binary(v) => v.get(row).map(|b| Value::String(hex_encode(b))),
        LogicalColumn::Nullable { .. } => match view.compact(row) {
            Some(idx) => logical_column_row_to_json_value(&view.children[0], idx),
            None => Some(Value::Null),
        },
        LogicalColumn::Struct { fields } => {
            let mut obj = serde_json::Map::new();
            for ((name, _), child) in fields.iter().zip(&view.children) {
                let val = logical_column_row_to_json_value(child, row).unwrap_or(Value::Null);
                obj.insert(name.clone(), val);
            }
            Some(Value::Object(obj))
        }
        LogicalColumn::List { offsets, .. } => {
            let start = *offsets.get(row)? as usize;
            let end = *offsets.get(row + 1)? as usize;
            let arr: Vec<Value> = (start..end)
                .map(|i| {
                    logical_column_row_to_json_value(&view.children[0], i).unwrap_or(Value::Null)
                })
                .collect();
            Some(Value::Array(arr))
        }
        LogicalColumn::Map { offsets, .. } => {
            let start = *offsets.get(row)? as usize;
            let end = *offsets.get(row + 1)? as usize;
            let mut obj = serde_json::Map::new();
            for i in start..end {
                let k = logical_column_row_to_json_value(&view.children[0], i)
                    .map(|v| match v {
                        Value::String(s) => s,
                        other => other.to_string(),
                    })
                    .unwrap_or_default();
                let v =
                    logical_column_row_to_json_value(&view.children[1], i).unwrap_or(Value::Null);
                obj.insert(k, v);
            }
            Some(Value::Object(obj))
        }
        LogicalColumn::Union { tags, variants } => {
            let tag = *tags.get(row)? as usize;
            let (vname, _) = variants.get(tag)?;
            let vrow = view.compact(row)?;
            let val =
                logical_column_row_to_json_value(&view.children[tag], vrow).unwrap_or(Value::Null);
            Some(json!({ vname.as_str(): val }))
        }
        // Dictionary{inner}: look up the dictionary entry for this row's index.
        LogicalColumn::Dictionary { indices, .. } => {
            let idx = *indices.get(row)? as usize;
            logical_column_row_to_json_value(&view.children[0], idx)
        }
        LogicalColumn::Bool(v) => v.get(row).map(|&b| Value::Bool(b)),
        // Semantic types — the same text as in CSV.
        LogicalColumn::Decimal128 { .. }
        | LogicalColumn::Date32 { .. }
        | LogicalColumn::Date64 { .. }
        | LogicalColumn::Datetime { .. }
        | LogicalColumn::Time { .. }
        | LogicalColumn::Duration { .. }
        | LogicalColumn::Decimal256 { .. }
        | LogicalColumn::Uuid(_) => view.text(row).map(Value::String),
    }
}

/// Convert a single element of [`ColumnData`] to a [`serde_json::Value`].
fn column_data_to_json(cd: &crate::ColumnData, row: usize) -> serde_json::Value {
    use crate::ColumnData;
    use serde_json::Value;
    match cd {
        ColumnData::I8(v) => v
            .get(row)
            .map(|x| Value::Number((*x as i64).into()))
            .unwrap_or(Value::Null),
        ColumnData::I16(v) => v
            .get(row)
            .map(|x| Value::Number((*x as i64).into()))
            .unwrap_or(Value::Null),
        ColumnData::I32(v) => v
            .get(row)
            .map(|x| Value::Number((*x as i64).into()))
            .unwrap_or(Value::Null),
        ColumnData::I64(v) => v
            .get(row)
            .map(|x| Value::Number((*x).into()))
            .unwrap_or(Value::Null),
        ColumnData::U8(v) => v
            .get(row)
            .map(|x| Value::Number((*x as u64).into()))
            .unwrap_or(Value::Null),
        ColumnData::U16(v) => v
            .get(row)
            .map(|x| Value::Number((*x as u64).into()))
            .unwrap_or(Value::Null),
        ColumnData::U32(v) => v
            .get(row)
            .map(|x| Value::Number((*x as u64).into()))
            .unwrap_or(Value::Null),
        ColumnData::U64(v) => v
            .get(row)
            .map(|x| Value::Number((*x).into()))
            .unwrap_or(Value::Null),
        ColumnData::F16(v) => v
            .get(row)
            .and_then(|x| serde_json::Number::from_f64(x.to_f64()))
            .map_or(Value::Null, Value::Number),
        ColumnData::F32(v) => v
            .get(row)
            .map(|x| {
                serde_json::Number::from_f64(*x as f64)
                    .map(Value::Number)
                    .unwrap_or(Value::Null)
            })
            .unwrap_or(Value::Null),
        ColumnData::F64(v) => v
            .get(row)
            .map(|x| {
                serde_json::Number::from_f64(*x)
                    .map(Value::Number)
                    .unwrap_or(Value::Null)
            })
            .unwrap_or(Value::Null),
        ColumnData::Bytes(v) => Value::String(hex_encode(v.as_slice())),
    }
}

/// Hex-encode a byte slice.
fn hex_encode(b: &[u8]) -> String {
    b.iter().map(|byte| format!("{byte:02x}")).collect()
}

// ---------------------------------------------------------------------------
// Unit tests for write_json
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnData, ColumnSpec, DataType, LogicalColumn, LogicalType, Schema};
    use std::collections::HashMap;

    fn ndjson_rows(output: &[u8]) -> Vec<serde_json::Value> {
        String::from_utf8_lossy(output)
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    #[test]
    fn write_json_basic() {
        use crate::schema::encodings::default_encodings;
        let lt_i64 = LogicalType::Primitive {
            data_type: DataType::I64,
        };
        let lt_utf8 = LogicalType::Utf8;
        let schema = Schema::new(vec![
            ColumnSpec::new("id".to_string(), lt_i64.clone(), default_encodings(&lt_i64)),
            ColumnSpec::new(
                "label".to_string(),
                lt_utf8.clone(),
                default_encodings(&lt_utf8),
            ),
        ]);
        let mut cols: HashMap<String, LogicalColumn> = HashMap::new();
        cols.insert(
            "id".to_string(),
            LogicalColumn::Primitive(ColumnData::I64(vec![10, 20])),
        );
        cols.insert(
            "label".to_string(),
            LogicalColumn::Utf8(vec!["x".to_string(), "y".to_string()]),
        );

        let mut out = Vec::new();
        write_json(&schema, &cols, &mut out).unwrap();
        let rows = ndjson_rows(&out);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], serde_json::json!(10));
        assert_eq!(rows[0]["label"], serde_json::json!("x"));
        assert_eq!(rows[1]["id"], serde_json::json!(20));
    }

    #[test]
    fn write_json_nullable_null_cell() {
        use crate::schema::encodings::default_encodings;
        let lt = LogicalType::Nullable {
            inner: Box::new(LogicalType::Primitive {
                data_type: DataType::I32,
            }),
        };
        let schema = Schema::new(vec![ColumnSpec::new(
            "val".to_string(),
            lt.clone(),
            default_encodings(&lt),
        )]);
        let mut cols: HashMap<String, LogicalColumn> = HashMap::new();
        cols.insert(
            "val".to_string(),
            LogicalColumn::Nullable {
                present: vec![true, false, true],
                value: Box::new(LogicalColumn::Primitive(ColumnData::I32(vec![1, 3]))),
            },
        );

        let mut out = Vec::new();
        write_json(&schema, &cols, &mut out).unwrap();
        let rows = ndjson_rows(&out);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["val"], serde_json::json!(1));
        assert_eq!(rows[1]["val"], serde_json::Value::Null);
        assert_eq!(rows[2]["val"], serde_json::json!(3));
    }
}
