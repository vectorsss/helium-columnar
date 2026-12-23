//! CSV → Helium [`crate::Schema`] type inferrer.
//!
//! # Feature flag: `csv`
//!
//! ```toml
//! helium-columnar = { version = "0.1", features = ["schema-csv"] }
//! ```
//!
//! # Algorithm
//!
//! Reads the **entire** CSV, so that the type of a column fits all of its values. To get
//! one schema for several files, use [`crate::schema::csv::CsvInferrer`].
//! The first type that holds for every non-null value of a column is taken:
//!
//! 1. Integers that an `i64` gives back as they are written → `DataType::I64`
//! 2. Numbers → `DataType::F64`
//! 3. UUIDs in lower case with hyphens → `LogicalType::Uuid`
//! 4. Anything else → `LogicalType::Utf8`
//!
//! Integers that a number type would change make the column `Utf8`: those with leading
//! zeros or a plus sign (`007`, `+49`), those too long for an `i64`, and those beyond
//! 2^53 in a column that also has fractions.
//!
//! A column without a name in the header is called `col_0`, `col_1`, … after its
//! position; see [`crate::schema::csv::column_names`].
//!
//! Default null sentinels: `""`, `"NULL"`, `"null"`, `"NA"`.
//!
//! # Limitations
//!
//! * Only flat schemas — no nested types inferred from CSV values.
//! * All columns are either `Primitive(I64)`, `Primitive(F64)`, `Uuid` or `Utf8`.
//! * An all-null column defaults to `Utf8` (not enough information to infer).

use std::path::Path;
use std::rc::Rc;

use crate::{
    ColumnData, ColumnSpec, DataType, HeliumError, LogicalColumn, LogicalType, Result, Schema,
};

use super::encodings::default_encodings;
use super::row_view::{PresenceIndex, RowView};
use super::text::is_uuid;

// ---------------------------------------------------------------------------
// Public options
// ---------------------------------------------------------------------------

/// Options controlling CSV schema inference.
#[derive(Debug, Clone)]
pub struct CsvInferOptions {
    /// Whether the first row is a header row with column names. Default: `true`.
    pub has_header: bool,
    /// Field delimiter byte. Default: `b','`.
    pub delimiter: u8,
    /// Values that are treated as null / missing. Default: `["", "NULL", "null", "NA"]`.
    pub null_values: Vec<String>,
}

impl Default for CsvInferOptions {
    fn default() -> Self {
        Self {
            has_header: true,
            delimiter: b',',
            null_values: vec![
                String::new(),
                "NULL".to_string(),
                "null".to_string(),
                "NA".to_string(),
            ],
        }
    }
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

/// Infer a Helium [`Schema`] from a CSV file at `path`.
///
/// Uses the default inference options.
///
/// # Errors
///
/// Returns [`HeliumError::Io`] if the file cannot be opened, [`HeliumError::Format`]
/// for CSV parse errors, or [`HeliumError::Schema`] if the resulting schema
/// fails validation.
pub fn schema_from_csv(path: &Path) -> Result<Schema> {
    let content = std::fs::read_to_string(path).map_err(HeliumError::Io)?;
    schema_from_csv_str_with_options(&content, &CsvInferOptions::default())
}

/// Infer a Helium [`Schema`] from a CSV file with custom [`CsvInferOptions`].
pub fn schema_from_csv_with_options(path: &Path, opts: &CsvInferOptions) -> Result<Schema> {
    let content = std::fs::read_to_string(path).map_err(HeliumError::Io)?;
    schema_from_csv_str_with_options(&content, opts)
}

/// Infer a Helium [`Schema`] from an in-memory CSV string.
///
/// Equivalent to [`schema_from_csv`] but accepts the CSV data as a `&str`.
/// Primarily used in tests and when the CSV is already loaded into memory.
pub fn schema_from_csv_str(csv: &str) -> Result<Schema> {
    schema_from_csv_str_with_options(csv, &CsvInferOptions::default())
}

/// Infer a Helium [`Schema`] from an in-memory CSV string with custom options.
pub fn schema_from_csv_str_with_options(csv: &str, opts: &CsvInferOptions) -> Result<Schema> {
    let mut inferrer = CsvInferrer::new(opts.clone());
    inferrer.add(csv)?;
    inferrer.schema()
}

/// The column names for the fields of a CSV header.
///
/// These are the fields themselves, except that an empty one, which a schema cannot
/// have, becomes `col_` and its position, counted from 0. Programs that write the row
/// numbers of a table often leave the name of that column empty.
pub fn column_names<'a>(header: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let header: Vec<&str> = header.into_iter().collect();
    header
        .iter()
        .enumerate()
        .map(|(i, &field)| {
            let mut name = field.to_string();
            if name.is_empty() {
                name = format!("col_{i}");
                while header.contains(&name.as_str()) {
                    name.push('_');
                }
            }
            name
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Implementation
// ---------------------------------------------------------------------------

/// Column type accumulator.
///
/// Tracks the widest type that has been inferred from non-null values and
/// whether any null sentinel was seen.
#[derive(Debug)]
struct ColState {
    has_null: bool,
    /// Whether there is an integer that an `f64` may round.
    has_wide_int: bool,
    kind: ScalarKind,
}

/// Type tag for a CSV column — ordered from most specific to least specific.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScalarKind {
    /// No non-null values seen yet (column might be all-null).
    None,
    /// All non-null values are integers that an `i64` gives back unchanged.
    Int,
    /// Some non-null values need `f64` but not wider.
    Float,
    /// All non-null values are UUIDs.
    Uuid,
    /// At least one value requires a string representation.
    Utf8,
}

impl ColState {
    fn new() -> Self {
        Self {
            has_null: false,
            has_wide_int: false,
            kind: ScalarKind::None,
        }
    }

    /// Update state for a single cell value.
    fn update(&mut self, value: &str, null_values: &[String]) {
        if null_values.iter().any(|nv| nv == value) {
            self.has_null = true;
            return;
        }
        if self.kind == ScalarKind::Utf8 {
            return;
        }
        let new_kind = if is_integer(value) {
            match value.parse::<i64>() {
                Ok(n) if is_canonical(value) => {
                    self.has_wide_int |= n.unsigned_abs() > MAX_EXACT_F64;
                    ScalarKind::Int
                }
                _ => ScalarKind::Utf8,
            }
        } else if value.parse::<f64>().is_ok() {
            ScalarKind::Float
        } else if is_uuid(value) {
            ScalarKind::Uuid
        } else {
            ScalarKind::Utf8
        };
        self.kind = match (self.kind, new_kind) {
            (ScalarKind::None, k) => k,
            (ScalarKind::Int, ScalarKind::Int) => ScalarKind::Int,
            (ScalarKind::Uuid, ScalarKind::Uuid) => ScalarKind::Uuid,
            (ScalarKind::Int, ScalarKind::Float)
            | (ScalarKind::Float, ScalarKind::Int)
            | (ScalarKind::Float, ScalarKind::Float) => ScalarKind::Float,
            _ => ScalarKind::Utf8,
        };
    }

    fn to_logical_type(&self) -> LogicalType {
        let leaf = match self.kind {
            ScalarKind::Int => LogicalType::Primitive {
                data_type: DataType::I64,
            },
            ScalarKind::Float if !self.has_wide_int => LogicalType::Primitive {
                data_type: DataType::F64,
            },
            ScalarKind::Uuid => LogicalType::Uuid,
            // Also for columns without any value.
            ScalarKind::Float | ScalarKind::Utf8 | ScalarKind::None => LogicalType::Utf8,
        };
        if self.has_null {
            LogicalType::Nullable {
                inner: Box::new(leaf),
            }
        } else {
            leaf
        }
    }
}

/// Integers up to here have an exact `f64`.
const MAX_EXACT_F64: u64 = 1 << 53;

/// Whether `value` is only digits, after an optional sign.
fn is_integer(value: &str) -> bool {
    let digits = value.strip_prefix(['-', '+']).unwrap_or(value);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Whether an integer is written the way that numbers are printed.
fn is_canonical(integer: &str) -> bool {
    let digits = integer.strip_prefix('-').unwrap_or(integer);
    integer == "0" || !digits.starts_with(['0', '+'])
}

/// Preprocess a CSV string so blank lines are replaced by null-sentinel rows.
///
/// The csv crate may skip completely blank lines without producing records.
/// Replacing them with `n_cols` empty quoted fields (`"","",…`) ensures they
/// are parsed as actual null rows.
fn normalize_blank_lines(csv: &str, n_cols: usize, delimiter: u8) -> String {
    // Build a null row: n_cols quoted empty fields separated by the delimiter.
    // Using `""` avoids ambiguity between "blank line" and "empty field".
    let delim = char::from(delimiter);
    let null_row: String = std::iter::repeat_n("\"\"", n_cols)
        .collect::<Vec<_>>()
        .join(&delim.to_string());

    let mut out = String::with_capacity(csv.len() + 16);
    let mut chars = csv.chars().peekable();
    // We track whether we're at the start of a line to detect blank lines.
    let mut at_line_start = true;
    let mut current_line_blank = true;

    while let Some(ch) = chars.next() {
        if ch == '\n' {
            if at_line_start || current_line_blank {
                // Blank line — replace with null row.
                out.push_str(&null_row);
            }
            out.push('\n');
            at_line_start = true;
            current_line_blank = true;
        } else if ch == '\r' {
            // Skip bare \r (will be followed by \n).
            if at_line_start || current_line_blank {
                if chars.peek() != Some(&'\n') {
                    out.push_str(&null_row);
                    out.push('\r');
                }
            } else {
                out.push(ch);
            }
        } else {
            out.push(ch);
            at_line_start = false;
            current_line_blank = false;
        }
    }
    // If the input ended without a final newline and the last "line" was blank,
    // replace it (rare, but handle gracefully).
    // (We don't add a trailing newline here; the csv crate handles EOFs fine.)
    out
}

/// Infers one [`Schema`] for the rows of several CSV files.
///
/// The type of a column fits its values in all files. A column that some files do not
/// have is nullable.
#[derive(Debug)]
pub struct CsvInferrer {
    opts: CsvInferOptions,
    columns: Vec<(String, ColState)>,
    files: usize,
}

impl CsvInferrer {
    /// Create an inferrer that has not seen any file.
    pub fn new(opts: CsvInferOptions) -> Self {
        Self {
            opts,
            columns: Vec::new(),
            files: 0,
        }
    }

    /// Take the rows of one more file into account.
    pub fn add(&mut self, csv: &str) -> Result<()> {
        let opts = &self.opts;
        let reader = |csv| {
            csv::ReaderBuilder::new()
                .delimiter(opts.delimiter)
                .has_headers(opts.has_header)
                .flexible(true)
                .from_reader(csv)
        };
        let error = |place: &str, e| HeliumError::Format(format!("CSV {place} error: {e}"));

        let mut header = reader(csv.as_bytes());
        let names = if opts.has_header {
            column_names(header.headers().map_err(|e| error("header", e))?)
        } else {
            let first = header.records().next().transpose();
            let columns = first.map_err(|e| error("peek", e))?.map_or(0, |r| r.len());
            (0..columns).map(|i| format!("col_{i}")).collect()
        };
        if names.is_empty() {
            return Err(HeliumError::Schema {
                column: "<csv>".into(),
                reason: "CSV has no columns (empty input or header with no fields)".into(),
            });
        }
        let places = places(&mut self.columns, names, self.files > 0);
        self.files += 1;

        // Blank lines may be silently skipped by the csv crate instead of producing an
        // empty record, so they become rows of empty fields.
        let normalized = normalize_blank_lines(csv, places.len(), opts.delimiter);
        for (row, record) in reader(normalized.as_bytes()).records().enumerate() {
            let record = record.map_err(|e| {
                HeliumError::Format(format!("CSV parse error at row {}: {e}", row + 1))
            })?;
            for (i, &place) in places.iter().enumerate() {
                // Fields that a short row does not have are null.
                let field = record.get(i).unwrap_or("");
                if let Some((_, state)) = self.columns.get_mut(place) {
                    state.update(field, &opts.null_values);
                }
            }
        }
        Ok(())
    }

    /// The schema for the files so far.
    pub fn schema(&self) -> Result<Schema> {
        let columns = self.columns.iter().map(|(name, state)| {
            let lt = state.to_logical_type();
            let encodings = default_encodings(&lt);
            ColumnSpec::new(name.clone(), lt, encodings)
        });
        let schema = Schema::new(columns.collect());
        schema.validate()?;
        Ok(schema)
    }
}

/// The positions in `columns` of the columns of a file. New ones are added at the end.
/// Columns that only some files have become nullable.
fn places(columns: &mut Vec<(String, ColState)>, names: Vec<String>, more: bool) -> Vec<usize> {
    let known = columns.len();
    let mut found = vec![false; known];
    let mut places = Vec::with_capacity(names.len());
    for name in names {
        let place = columns[..known].iter().position(|(n, _)| *n == name);
        // A second column with the same name is added too. The schema is then invalid.
        let place = place.filter(|&i| !std::mem::replace(&mut found[i], true));
        places.push(place.unwrap_or(columns.len()));
        if place.is_none() {
            let mut state = ColState::new();
            state.has_null = more;
            columns.push((name, state));
        }
    }
    for ((_, state), found) in columns.iter_mut().zip(found) {
        state.has_null |= !found;
    }
    places
}

// ---------------------------------------------------------------------------
// CSV writer — options
// ---------------------------------------------------------------------------

/// Options for [`write_csv_with_options`].
#[derive(Debug, Clone)]
pub struct CsvWriteOptions {
    /// When `true`, return an error instead of JSON-stringifying [`LogicalColumn::List`],
    /// [`LogicalColumn::Map`], and [`LogicalColumn::Union`] columns.
    ///
    /// [`LogicalColumn::Struct`] always flattens to dotted sub-columns regardless of this flag.
    pub strict: bool,
    /// Field delimiter byte. Default: `b','`.
    pub delimiter: u8,
}

impl Default for CsvWriteOptions {
    fn default() -> Self {
        Self {
            strict: false,
            delimiter: b',',
        }
    }
}

// ---------------------------------------------------------------------------
// CSV writer — internal flat column representation
// ---------------------------------------------------------------------------

/// A single flat CSV column produced by expanding the top-level schema.
///
/// For `Struct` types we recursively expand into one `FlatCol` per leaf field,
/// naming them `parent.field` (or `parent.middle.leaf` for deeper nesting).
/// For other types each top-level column maps to exactly one `FlatCol`.
struct FlatCol<'a> {
    /// Header label for this CSV column.
    header: String,
    /// The innermost column that supplies data for this flat column.
    source: RowView<'a>,
    /// The `Nullable<Struct>` wrappers around `source`, outermost first. Each
    /// one's bitmap is indexed by the rows its predecessor kept, so they are
    /// applied in order.
    gates: Vec<Rc<PresenceIndex<'a>>>,
}

impl FlatCol<'_> {
    /// Format the cell for logical row `row`; empty if any wrapper is null.
    fn cell_at(&self, row: usize) -> String {
        let mut idx = row;
        for gate in &self.gates {
            match gate.compact(idx) {
                Some(compacted) => idx = compacted,
                None => return String::new(),
            }
        }
        format_cell(&self.source, idx)
    }
}

/// Recursively flatten a top-level schema column into [`FlatCol`] entries.
///
/// `prefix` is the dotted name accumulated so far (column name at the top level).
///
/// For `Struct { fields }` we recurse into each field.  For
/// `Nullable { inner: Struct }` we recurse into each struct field carrying the
/// present bitmap along so all leaf sub-columns emit empty cells when the struct
/// row is null.  All other types produce exactly one `FlatCol`.
///
/// `gates` holds the presence index of every `Nullable<Struct>` wrapper entered
/// so far, outermost first.
fn flatten_column<'a>(
    prefix: &str,
    lc: &'a LogicalColumn,
    lt: &'a LogicalType,
    gates: &[Rc<PresenceIndex<'a>>],
    opts: &CsvWriteOptions,
    flat: &mut Vec<FlatCol<'a>>,
) -> Result<()> {
    match (lc, lt) {
        // ── Struct → recurse into fields (no extra nullability context) ───────
        (LogicalColumn::Struct { fields }, LogicalType::Struct { fields: types }) => {
            for ((field_name, field_col), spec) in fields.iter().zip(types) {
                let child_prefix = format!("{prefix}.{field_name}");
                flatten_column(
                    &child_prefix,
                    field_col,
                    &spec.logical_type,
                    gates,
                    opts,
                    flat,
                )?;
            }
        }

        // ── Nullable<Struct> → flatten struct fields, propagate nullability ──
        (LogicalColumn::Nullable { present, value }, LogicalType::Nullable { inner })
            if matches!(value.as_ref(), LogicalColumn::Struct { .. }) =>
        {
            // Leaf sub-columns must know when any enclosing struct row is null.
            let mut inner_gates = gates.to_vec();
            inner_gates.push(Rc::new(PresenceIndex::new(present)));
            flatten_column(prefix, value, inner, &inner_gates, opts, flat)?;
        }

        // ── Nullable<Nullable<…>> or Nullable<non-Struct> ────────────────────
        // The outer Nullable stays as a single flat column; `format_cell` already
        // handles Nullable variants recursively.
        (LogicalColumn::Nullable { .. }, _) => {
            push_simple(prefix, lc, lt, gates, flat)?;
        }

        // ── List / Map / Union → JSON-stringify or strict error ───────────────
        (
            LogicalColumn::List { .. } | LogicalColumn::Map { .. } | LogicalColumn::Union { .. },
            _,
        ) => {
            if opts.strict {
                let type_name = match lc {
                    LogicalColumn::List { .. } => "List",
                    LogicalColumn::Map { .. } => "Map",
                    LogicalColumn::Union { .. } => "Union",
                    _ => unreachable!(),
                };
                return Err(HeliumError::Schema {
                    column: prefix.to_string(),
                    reason: format!(
                        "CSV strict mode: column '{prefix}' has type {type_name} which cannot \
                         be losslessly represented in CSV; remove --csv-strict to \
                         JSON-stringify, or use --to json / --to parquet for full fidelity"
                    ),
                });
            }
            push_simple(prefix, lc, lt, gates, flat)?;
        }

        // ── Everything else → one flat column ────────────────────────────────
        _ => {
            push_simple(prefix, lc, lt, gates, flat)?;
        }
    }
    Ok(())
}

/// Push a single non-struct flat column that sits inside `gates`.
fn push_simple<'a>(
    header: &str,
    source: &'a LogicalColumn,
    lt: &'a LogicalType,
    gates: &[Rc<PresenceIndex<'a>>],
    flat: &mut Vec<FlatCol<'a>>,
) -> Result<()> {
    flat.push(FlatCol {
        header: header.to_string(),
        source: RowView::new(source, lt)?,
        gates: gates.to_vec(),
    });
    Ok(())
}

// ---------------------------------------------------------------------------
// CSV writer — public API
// ---------------------------------------------------------------------------

/// Write a Helium schema + columns to CSV format.
///
/// Emits a header row with column names (in `schema.columns` order), then one
/// row per logical row with cells formatted according to each column's
/// [`LogicalType`]:
///
/// - **Primitive**: Display representation (e.g. `42`, `3.14`).
/// - **Utf8**: the string, CSV-quoted if it contains commas, quotes, or newlines.
/// - **Binary**: lowercase hex encoding.
/// - **Decimal128**, **Decimal256**: all the fractional digits of its scale (`12.30`).
/// - **Date**: `YYYY-MM-DD`.
/// - **Datetime**: `YYYY-MM-DDTHH:MM:SSZ`, with fractional seconds in the
///   column's unit when there are any.
/// - **Time**, **Duration**: `HH:MM:SS`, with fractional seconds likewise.
/// - **Uuid**: lowercase with hyphens.
/// - **Nullable\<T\>**: empty cell when null, T-formatted when present.
/// - **Struct**: flattened to dotted sub-columns (`addr.street`, `addr.zip`).
///   Nested structs concatenate: `user.addr.street` etc. See
///   [`write_csv_with_options`] for the full flattening rules.
/// - **List / Map / Union**: serialised as a
///   compact JSON string. This is a lossy representation — it round-trips
///   through JSON, not back through Helium's type system.
///
/// Equivalent to `write_csv_with_options(schema, columns, writer, &CsvWriteOptions::default())`.
///
/// # Errors
///
/// Returns [`HeliumError::Schema`] if a column referenced in `schema` is
/// missing from `columns`, or if the row count is inconsistent.
pub fn write_csv<W: std::io::Write>(
    schema: &Schema,
    columns: &std::collections::HashMap<String, LogicalColumn>,
    writer: W,
) -> Result<()> {
    write_csv_with_options(schema, columns, writer, &CsvWriteOptions::default())
}

/// Write a Helium schema + columns to CSV format with custom [`CsvWriteOptions`].
///
/// Struct columns are always flattened to dotted sub-columns (e.g. `addr.street`).
/// When `options.strict` is `true`, List / Map / Union columns produce an error
/// instead of being JSON-stringified.
///
/// # Errors
///
/// Returns [`HeliumError::Schema`] if:
/// - A column referenced in `schema` is missing from `columns`.
/// - Row counts are inconsistent across top-level columns.
/// - `options.strict` is `true` and a List / Map / Union column is encountered.
pub fn write_csv_with_options<W: std::io::Write>(
    schema: &Schema,
    columns: &std::collections::HashMap<String, LogicalColumn>,
    mut writer: W,
    options: &CsvWriteOptions,
) -> Result<()> {
    use std::io::Write as IoWrite;

    // Resolve top-level columns in schema order.
    let top_cols: Vec<(&str, &LogicalColumn, &LogicalType)> = schema
        .columns
        .iter()
        .map(|spec| {
            let lc = columns.get(&spec.name).ok_or_else(|| HeliumError::Schema {
                column: spec.name.clone(),
                reason: "column present in schema but missing from data map".into(),
            })?;
            Ok((spec.name.as_str(), lc, &spec.logical_type))
        })
        .collect::<Result<_>>()?;

    if top_cols.is_empty() {
        return Ok(());
    }

    // Check row count consistency across top-level columns.
    let row_count = top_cols[0].1.row_count();
    for (name, lc, _) in &top_cols {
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

    // Flatten all top-level columns into a list of FlatCol entries.
    let mut flat: Vec<FlatCol<'_>> = Vec::new();
    for (col_name, lc, lt) in &top_cols {
        flatten_column(col_name, lc, lt, &[], options, &mut flat)?;
    }

    // Build a csv::Writer wrapping our writer.
    let mut csv_wtr = csv::WriterBuilder::new()
        .delimiter(options.delimiter)
        .from_writer(vec![]);

    // Header row.
    let header: Vec<&str> = flat.iter().map(|fc| fc.header.as_str()).collect();
    csv_wtr
        .write_record(&header)
        .map_err(|e| HeliumError::Format(format!("CSV write error: {e}")))?;

    // Data rows.
    for row in 0..row_count {
        let record: Vec<String> = flat.iter().map(|fc| fc.cell_at(row)).collect();
        csv_wtr
            .write_record(&record)
            .map_err(|e| HeliumError::Format(format!("CSV write error: {e}")))?;
    }

    let data = csv_wtr
        .into_inner()
        .map_err(|e| HeliumError::Format(format!("CSV flush error: {e}")))?;
    IoWrite::write_all(&mut writer, &data).map_err(HeliumError::Io)?;
    Ok(())
}

/// Format a single cell for the given column at the given row index.
///
/// This is called from [`FlatCol::cell_at`] after null-checks and compaction
/// have already been applied — `row` indexes the view's own column.
fn format_cell(view: &RowView<'_>, row: usize) -> String {
    match view.col {
        LogicalColumn::Primitive(cd) => format_column_data_cell(cd, row),
        LogicalColumn::Utf8(v) => v.get(row).cloned().unwrap_or_default(),
        LogicalColumn::Binary(v) => v.get(row).map(|b| hex_encode(b)).unwrap_or_default(),
        LogicalColumn::Nullable { .. } => view
            .compact(row)
            .map(|idx| format_cell(&view.children[0], idx))
            .unwrap_or_default(),
        // Semantic types — render as human-readable strings.
        LogicalColumn::Bool(v) => v.get(row).map(|b| b.to_string()).unwrap_or_default(),
        LogicalColumn::Decimal128 { .. }
        | LogicalColumn::Date32 { .. }
        | LogicalColumn::Date64 { .. }
        | LogicalColumn::Datetime { .. }
        | LogicalColumn::Time { .. }
        | LogicalColumn::Duration { .. }
        | LogicalColumn::Decimal256 { .. }
        | LogicalColumn::Uuid(_) => view.text(row).unwrap_or_default(),
        // Dictionary{inner}: look up the dictionary entry for this row's index.
        LogicalColumn::Dictionary { indices, .. } => {
            let idx = indices.get(row).copied().unwrap_or(0) as usize;
            format_cell(&view.children[0], idx)
        }
        // Nested / complex types: stringify as compact JSON.
        LogicalColumn::Struct { .. }
        | LogicalColumn::List { .. }
        | LogicalColumn::Map { .. }
        | LogicalColumn::Union { .. } => logical_column_row_to_json(view, row)
            .map(|v| v.to_string())
            .unwrap_or_default(),
    }
}

/// Format a [`ColumnData`] value at `row` as a display string.
fn format_column_data_cell(cd: &ColumnData, row: usize) -> String {
    match cd {
        ColumnData::I8(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::I16(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::I32(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::I64(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::U8(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::U16(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::U32(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::U64(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::F16(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::F32(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::F64(v) => v.get(row).map(|x| x.to_string()).unwrap_or_default(),
        ColumnData::Bytes(v) => hex_encode(v.as_slice()),
    }
}

/// Hex-encode a byte slice.
fn hex_encode(b: &[u8]) -> String {
    b.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Attempt to convert a single row of a [`LogicalColumn`] to a
/// [`serde_json::Value`] for use as a CSV cell.
fn logical_column_row_to_json(view: &RowView<'_>, row: usize) -> Option<serde_json::Value> {
    use serde_json::{Value, json};
    match view.col {
        LogicalColumn::Primitive(cd) => Some(column_data_row_to_json(cd, row)),
        LogicalColumn::Utf8(v) => v.get(row).map(|s| Value::String(s.clone())),
        LogicalColumn::Binary(v) => v.get(row).map(|b| Value::String(hex_encode(b))),
        LogicalColumn::Struct { fields } => {
            let mut obj = serde_json::Map::new();
            for ((name, _), child) in fields.iter().zip(&view.children) {
                if let Some(val) = logical_column_row_to_json(child, row) {
                    obj.insert(name.clone(), val);
                }
            }
            Some(Value::Object(obj))
        }
        LogicalColumn::List { offsets, .. } => {
            let start = *offsets.get(row)? as usize;
            let end = *offsets.get(row + 1)? as usize;
            let arr: Vec<Value> = (start..end)
                .filter_map(|i| logical_column_row_to_json(&view.children[0], i))
                .collect();
            Some(Value::Array(arr))
        }
        LogicalColumn::Map { offsets, .. } => {
            let start = *offsets.get(row)? as usize;
            let end = *offsets.get(row + 1)? as usize;
            let mut obj = serde_json::Map::new();
            for i in start..end {
                let k = logical_column_row_to_json(&view.children[0], i)
                    .map(|v| match v {
                        Value::String(s) => s,
                        other => other.to_string(),
                    })
                    .unwrap_or_default();
                let v = logical_column_row_to_json(&view.children[1], i).unwrap_or(Value::Null);
                obj.insert(k, v);
            }
            Some(Value::Object(obj))
        }
        LogicalColumn::Nullable { .. } => match view.compact(row) {
            Some(idx) => logical_column_row_to_json(&view.children[0], idx),
            None => Some(Value::Null),
        },
        LogicalColumn::Union { tags, variants } => {
            let tag = *tags.get(row)? as usize;
            let (vname, _) = variants.get(tag)?;
            let vrow = view.compact(row)?;
            let val = logical_column_row_to_json(&view.children[tag], vrow).unwrap_or(Value::Null);
            Some(json!({ vname.as_str(): val }))
        }
        // Dictionary{inner}: look up the dictionary entry for this row's index.
        LogicalColumn::Dictionary { indices, .. } => {
            let idx = *indices.get(row)? as usize;
            logical_column_row_to_json(&view.children[0], idx)
        }
        LogicalColumn::Bool(v) => v.get(row).map(|&b| Value::Bool(b)),
        // Semantic types — render as JSON strings.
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

/// Convert a single [`ColumnData`] element at `row` to a [`serde_json::Value`].
fn column_data_row_to_json(cd: &ColumnData, row: usize) -> serde_json::Value {
    use serde_json::Value;
    match cd {
        ColumnData::I8(v) => v
            .get(row)
            .map(|x| json_number(*x as i64))
            .unwrap_or(Value::Null),
        ColumnData::I16(v) => v
            .get(row)
            .map(|x| json_number(*x as i64))
            .unwrap_or(Value::Null),
        ColumnData::I32(v) => v
            .get(row)
            .map(|x| json_number(*x as i64))
            .unwrap_or(Value::Null),
        ColumnData::I64(v) => v.get(row).map(|x| json_number(*x)).unwrap_or(Value::Null),
        ColumnData::U8(v) => v
            .get(row)
            .map(|x| json_number(*x as i64))
            .unwrap_or(Value::Null),
        ColumnData::U16(v) => v
            .get(row)
            .map(|x| json_number(*x as i64))
            .unwrap_or(Value::Null),
        ColumnData::U32(v) => v
            .get(row)
            .map(|x| json_number(*x as i64))
            .unwrap_or(Value::Null),
        ColumnData::U64(v) => v
            .get(row)
            .map(|x| json_number(*x as i64))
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

fn json_number(n: i64) -> serde_json::Value {
    serde_json::Value::Number(serde_json::Number::from(n))
}

// ---------------------------------------------------------------------------
// Unit tests for write_csv
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnData, ColumnSpec, DataType, LogicalColumn, LogicalType, Schema};
    use std::collections::HashMap;

    fn flat_schema() -> Schema {
        Schema::new(vec![
            ColumnSpec::new(
                "id".to_string(),
                LogicalType::Primitive {
                    data_type: DataType::I64,
                },
                vec![vec![]],
            ),
            ColumnSpec::new("name".to_string(), LogicalType::Utf8, vec![vec![]]),
            ColumnSpec::new(
                "score".to_string(),
                LogicalType::Primitive {
                    data_type: DataType::F64,
                },
                vec![vec![]],
            ),
        ])
    }

    #[test]
    fn write_csv_basic_roundtrip() {
        let schema = flat_schema();
        let mut cols: HashMap<String, LogicalColumn> = HashMap::new();
        cols.insert(
            "id".to_string(),
            LogicalColumn::Primitive(ColumnData::I64(vec![1, 2, 3])),
        );
        cols.insert(
            "name".to_string(),
            LogicalColumn::Utf8(vec![
                "alice".to_string(),
                "bob".to_string(),
                "carol".to_string(),
            ]),
        );
        cols.insert(
            "score".to_string(),
            LogicalColumn::Primitive(ColumnData::F64(vec![1.0, 2.5, 3.99])),
        );

        let mut out = Vec::new();
        write_csv(&schema, &cols, &mut out).unwrap();
        let s = String::from_utf8(out).unwrap();
        assert!(s.starts_with("id,name,score\n"), "missing header: {s}");
        assert!(s.contains("1,alice,1"), "row 0 missing: {s}");
        assert!(s.contains("2,bob,2.5"), "row 1 missing: {s}");
    }

    #[test]
    fn write_csv_nullable_empty_cell() {
        use crate::schema::encodings::default_encodings;
        let lt = LogicalType::Nullable {
            inner: Box::new(LogicalType::Primitive {
                data_type: DataType::I32,
            }),
        };
        let schema = Schema::new(vec![ColumnSpec::new(
            "x".to_string(),
            lt.clone(),
            default_encodings(&lt),
        )]);
        let mut cols: HashMap<String, LogicalColumn> = HashMap::new();
        cols.insert(
            "x".to_string(),
            LogicalColumn::Nullable {
                present: vec![true, false, true],
                value: Box::new(LogicalColumn::Primitive(ColumnData::I32(vec![10, 30]))),
            },
        );

        let mut out = Vec::new();
        write_csv(&schema, &cols, &mut out).unwrap();
        let s = String::from_utf8(out).unwrap();
        let rows: Vec<&str> = s.lines().collect();
        assert_eq!(rows.len(), 4); // header + 3 data
        // The csv crate emits an empty string as "" (quoted); parse it back to verify it round-trips as empty.
        let parsed: Vec<Vec<String>> = rows[1..]
            .iter()
            .map(|row| {
                csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader(row.as_bytes())
                    .records()
                    .next()
                    .unwrap()
                    .unwrap()
                    .iter()
                    .map(|f| f.to_string())
                    .collect()
            })
            .collect();
        assert_eq!(parsed[1][0], ""); // null row produces empty cell
    }

    #[test]
    fn write_csv_binary_hex() {
        use crate::schema::encodings::default_encodings;
        let lt = LogicalType::Binary;
        let schema = Schema::new(vec![ColumnSpec::new(
            "blob".to_string(),
            lt.clone(),
            default_encodings(&lt),
        )]);
        let mut cols: HashMap<String, LogicalColumn> = HashMap::new();
        cols.insert(
            "blob".to_string(),
            LogicalColumn::Binary(vec![vec![0xde, 0xad], vec![0xbe, 0xef]]),
        );

        let mut out = Vec::new();
        write_csv(&schema, &cols, &mut out).unwrap();
        let s = String::from_utf8(out).unwrap();
        assert!(s.contains("dead"), "expected hex encoding: {s}");
        assert!(s.contains("beef"), "expected hex encoding: {s}");
    }
}
