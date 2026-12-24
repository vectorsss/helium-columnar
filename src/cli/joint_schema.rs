//! One schema for several files of the same kind.

use std::path::Path;

use anyhow::{Context, bail};
use helium::schema::csv::{CsvInferOptions, CsvInferrer};
use helium::schema::encodings::default_encodings;
use helium::schema::json::{JsonInferOptions, JsonInferrer};
use helium::{ColumnSpec, DataType, FieldSpec, LogicalType, Schema};

use super::loader::{Format, LoadOptions, infer_schema_for_fmt, read_chunks};
use super::stats::fmt_logical_type;
use super::widen::{changed_types, nullable};

const CHUNK_ROWS: usize = 100_000;

/// A schema that all values of `inputs` fit. Prints which columns got another type than
/// in the first file, and the files that are the reason.
pub fn infer(inputs: &[&Path], fmt: Format, opts: &LoadOptions<'_>) -> anyhow::Result<Schema> {
    if let [input] = inputs {
        return infer_schema_for_fmt(input, fmt, opts);
    }
    match fmt {
        Format::Csv => {
            let mut inferrer = CsvInferrer::new(CsvInferOptions {
                delimiter: opts.delimiter,
                ..Default::default()
            });
            infer_text(inputs, |text| {
                inferrer.add(text)?;
                Ok(inferrer.schema())
            })
        }
        Format::Json => {
            let mut inferrer = JsonInferrer::new(JsonInferOptions::default());
            infer_text(inputs, |text| {
                inferrer.add(text)?;
                Ok(inferrer.schema())
            })
        }
        Format::Parquet | Format::Avro => infer_typed(inputs, fmt, opts),
        Format::AvroSchema | Format::Ber => bail!("these files cannot share a schema"),
    }
}

/// The schema after the last of `inputs`. `add` takes the text of a file and returns the
/// schema for all files so far, if they are enough for one.
fn infer_text(
    inputs: &[&Path],
    mut add: impl FnMut(&str) -> helium::Result<helium::Result<Schema>>,
) -> anyhow::Result<Schema> {
    let mut changes = Changes::default();
    let mut missing = None;
    for input in inputs {
        let schema = std::fs::read_to_string(input)
            .map_err(helium::HeliumError::Io)
            .and_then(|text| add(&text))
            .with_context(|| format!("inferring schema from '{}'", input.display()))?;
        match schema {
            Ok(schema) => changes.add(input, schema),
            Err(e) => missing = Some(e),
        }
    }
    match missing {
        Some(e) if changes.schema.is_none() => Err(e.into()),
        _ => changes.finish(),
    }
}

/// For files that say which types they have.
fn infer_typed(inputs: &[&Path], fmt: Format, opts: &LoadOptions<'_>) -> anyhow::Result<Schema> {
    let schemas = inputs
        .iter()
        .map(|input| infer_schema_for_fmt(input, fmt, opts));
    let schemas = schemas.collect::<anyhow::Result<Vec<_>>>()?;
    // Large integers may not fit the fractions of another file. If so, they are text.
    let join_all = |exact| {
        let mut changes = Changes::default();
        for (input, schema) in inputs.iter().zip(&schemas) {
            let joint = match &changes.schema {
                None => schema.clone(),
                Some(joint) => join_schemas(joint, schema, exact)
                    .with_context(|| format!("adding the columns of '{}'", input.display()))?,
            };
            changes.add(input, joint);
        }
        anyhow::Ok(changes)
    };
    let (mut joint, exact) = (join_all(false)?, join_all(true)?);
    if joint.schema != exact.schema {
        let mut fits = true;
        let schema = joint
            .schema
            .clone()
            .unwrap_or_else(|| Schema::new(Vec::new()));
        for input in inputs {
            read_chunks(input, fmt, &schema, CHUNK_ROWS, opts, &mut |chunk| {
                let mut columns = schema.columns.iter().zip(&chunk.columns);
                fits = fits && columns.all(|(c, values)| values.read(&c.logical_type).is_ok());
                Ok(())
            })?;
        }
        if !fits {
            joint = exact;
        }
    }
    joint.finish()
}

/// The schema for the files so far, and how it came about.
#[derive(Default)]
struct Changes {
    first: Option<Schema>,
    schema: Option<Schema>,
    /// The columns that changed after the first file, with the files that did it.
    reasons: Vec<(String, Vec<String>)>,
}

impl Changes {
    fn add(&mut self, input: &Path, schema: Schema) {
        let Some(before) = self.schema.replace(schema.clone()) else {
            self.first = Some(schema);
            return;
        };
        for column in &schema.columns {
            let same = before
                .column(&column.name)
                .is_some_and(|c| c.logical_type == column.logical_type);
            if same {
                continue;
            }
            let file = format!("'{}'", input.display());
            match self
                .reasons
                .iter_mut()
                .find(|(name, _)| *name == column.name)
            {
                Some((_, files)) => files.push(file),
                None => self.reasons.push((column.name.clone(), vec![file])),
            }
        }
    }

    fn finish(self) -> anyhow::Result<Schema> {
        let (Some(first), Some(schema)) = (self.first, self.schema) else {
            bail!("no input files");
        };
        for (name, files) in &self.reasons {
            let Some(to) = schema.column(name).map(|c| &c.logical_type) else {
                continue;
            };
            let Some(from) = first.column(name) else {
                let to = fmt_logical_type(to);
                eprintln!("note: '{name}' is stored as {to}, because not all files have it");
                continue;
            };
            let mut changes = Vec::new();
            changed_types(&from.logical_type, to, name, &mut changes);
            // Some types change and change back, such as those of columns with only nulls.
            if changes.is_empty() {
                continue;
            }
            let (changes, files) = (changes.join(", "), files.join(", "));
            eprintln!("note: {changes}, because of {files}");
        }
        Ok(schema)
    }
}

/// The columns of both schemas. Those that one does not have are nullable.
fn join_schemas(a: &Schema, b: &Schema, exact: bool) -> anyhow::Result<Schema> {
    let fields = |schema: &Schema| -> Vec<FieldSpec> {
        let columns = schema.columns.iter().cloned();
        columns
            .map(|c| FieldSpec::new(c.name, c.logical_type, c.encodings))
            .collect()
    };
    let columns = join_fields(&fields(a), &fields(b), "", exact)?.into_iter();
    let columns = columns.map(|f| ColumnSpec::new(f.name, f.logical_type, f.encodings));
    let schema = Schema::new(columns.collect());
    schema.validate()?;
    Ok(schema)
}

fn join_fields(
    a: &[FieldSpec],
    b: &[FieldSpec],
    path: &str,
    exact: bool,
) -> anyhow::Result<Vec<FieldSpec>> {
    let with_type = |field: &FieldSpec, lt: LogicalType| {
        if lt == field.logical_type {
            return field.clone();
        }
        let encodings = default_encodings(&lt);
        FieldSpec::new(field.name.clone(), lt, encodings)
    };
    let new = b.iter().filter(|b| a.iter().all(|a| a.name != b.name));
    a.iter()
        .map(|a| {
            let Some(b) = b.iter().find(|b| b.name == a.name) else {
                return Ok(with_type(a, nullable(a.logical_type.clone())));
            };
            let path = format!("{path}{}", a.name);
            Ok(with_type(
                a,
                join(&a.logical_type, &b.logical_type, &path, exact)?,
            ))
        })
        .chain(new.map(|b| Ok(with_type(b, nullable(b.logical_type.clone())))))
        .collect()
}

/// A type for the values of both types. Without `exact`, some large integers may not fit.
fn join(a: &LogicalType, b: &LogicalType, path: &str, exact: bool) -> anyhow::Result<LogicalType> {
    use LogicalType as T;
    let inner = |a, b| Ok::<_, anyhow::Error>(Box::new(join(a, b, path, exact)?));
    Ok(match (a, b) {
        (a, b) if a == b => a.clone(),
        (T::Nullable { inner: a }, b) => nullable(join(a, b, path, exact)?),
        (a, T::Nullable { inner: b }) => nullable(join(a, b, path, exact)?),
        (T::Dictionary { inner: a }, b) => join(a, b, path, exact)?,
        (a, T::Dictionary { inner: b }) => join(a, b, path, exact)?,
        (T::List { inner: a }, T::List { inner: b }) => T::List {
            inner: inner(a, b)?,
        },
        (T::Map { key, value: a }, T::Map { key: k, value: b }) if key == k => T::Map {
            key: key.clone(),
            value: inner(a, b)?,
        },
        (T::Struct { fields: a }, T::Struct { fields: b }) => T::Struct {
            fields: join_fields(a, b, &format!("{path}."), exact)?,
        },
        (T::Primitive { data_type: a }, T::Primitive { data_type: b }) => {
            match join_numbers(*a, *b, exact) {
                Some(data_type) => T::Primitive { data_type },
                None => T::Utf8,
            }
        }
        (
            T::Utf8 | T::Bool | T::Uuid | T::Primitive { .. },
            T::Utf8 | T::Bool | T::Uuid | T::Primitive { .. },
        ) => T::Utf8,
        (
            T::Datetime { unit: a, timezone },
            T::Datetime {
                unit: b,
                timezone: z,
            },
        ) if timezone == z => T::Datetime {
            unit: finer(*a, *b),
            timezone: timezone.clone(),
        },
        (T::Time { unit: a }, T::Time { unit: b }) => T::Time {
            unit: finer(*a, *b),
        },
        (T::Duration { unit: a }, T::Duration { unit: b }) => T::Duration {
            unit: finer(*a, *b),
        },
        (
            T::Decimal128 { precision, scale },
            T::Decimal128 {
                precision: p,
                scale: s,
            },
        ) if precision.saturating_sub(*scale).max(p.saturating_sub(*s)) + scale.max(s) <= 38 => {
            T::Decimal128 {
                precision: precision.saturating_sub(*scale).max(p.saturating_sub(*s))
                    + scale.max(s),
                scale: *scale.max(s),
            }
        }
        _ => bail!(
            "'{path}' is {} here and {} before, and no type holds both",
            fmt_logical_type(b),
            fmt_logical_type(a)
        ),
    })
}

/// The smallest type of numbers with the values of both types, if there is one.
fn join_numbers(a: DataType, b: DataType, exact: bool) -> Option<DataType> {
    use DataType as D;
    // Integers by the bits of their positive numbers, and floats by those of the
    // integers that they give back.
    let integer = |t| match t {
        D::I8 => Some((7, true)),
        D::U8 => Some((8, false)),
        D::I16 => Some((15, true)),
        D::U16 => Some((16, false)),
        D::I32 => Some((31, true)),
        D::U32 => Some((32, false)),
        D::I64 => Some((63, true)),
        D::U64 => Some((64, false)),
        _ => None,
    };
    match (integer(a), integer(b)) {
        (Some((a, sign_a)), Some((b, sign_b))) => {
            let bits = a.max(b);
            let unsigned = [D::U8, D::U16, D::U32, D::U64];
            let signed = [D::I8, D::I16, D::I32, D::I64];
            let types = if sign_a || sign_b { signed } else { unsigned };
            types
                .into_iter()
                .find(|&t| integer(t).is_some_and(|(most, _)| most >= bits))
        }
        (Some((bits, _)), None) | (None, Some((bits, _))) => {
            (bits <= 32 || !exact).then_some(D::F64)
        }
        (None, None) => [D::F16, D::F32, D::F64]
            .into_iter()
            .rev()
            .find(|t| *t == a || *t == b),
    }
}

fn finer(a: helium::TimeUnit, b: helium::TimeUnit) -> helium::TimeUnit {
    use helium::TimeUnit as U;
    [U::Nanos, U::Micros, U::Millis]
        .into_iter()
        .find(|unit| *unit == a || *unit == b)
        .unwrap_or(U::Seconds)
}
