//! `helium convert --split` — a file for every kind of record in a BER input.

use std::fs::File;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use helium::optimizer::{Optimizer, reshape_to_schema_type};
use helium::schema::asn1::BerDecoder;
use helium::{HeliumWriter, LogicalColumn, Schema};

use super::convert::{
    ConvertOptions, Output, open_writer, optimize_sample_rows, print_written, write_columns,
};

/// The file for one kind of record.
struct Part {
    path: PathBuf,
    output: Output,
    schema: Schema,
    writer: HeliumWriter<File>,
    rows: usize,
}

/// Convert `opts.input`. Kinds of records that do not occur get no file.
pub fn run(opts: &ConvertOptions<'_>, decoder: &BerDecoder) -> anyhow::Result<()> {
    let types = decoder.record_types();
    if types.is_empty() {
        bail!(
            "--split needs a CHOICE of records, such as GPRSRecord; records of one type are in one file anyway"
        );
    }
    let has = |schema: &Schema, name: &String| schema.column_index(name).is_some();
    if let Some(name) = opts
        .bloom
        .iter()
        .find(|name| !types.iter().any(|(_, schema)| has(schema, name)))
    {
        bail!("convert: --bloom column '{name}' is not in the schema of any kind of record");
    }
    let has_all = |schema: &Schema, group: &[String]| group.iter().all(|name| has(schema, name));
    if let Some(group) = opts
        .groups
        .iter()
        .find(|group| !types.iter().any(|(_, schema)| has_all(schema, group)))
    {
        bail!(
            "convert: no kind of record has all columns of --group {}",
            group.join(",")
        );
    }

    let file = File::open(opts.input)
        .with_context(|| format!("opening BER file '{}'", opts.input.display()))?;
    let mut reader = decoder.reader(file);
    let mut parts: Vec<Option<Part>> = types.iter().map(|_| None).collect();
    let rows = opts.stripe_rows.unwrap_or(0);
    while let Some((kind, columns)) = reader
        .next_chunk_of_one_type(rows)
        .with_context(|| format!("loading data from '{}'", opts.input.display()))?
    {
        let (Some((name, schema)), Some(slot)) = (types.get(kind), parts.get_mut(kind)) else {
            bail!("internal error: unknown kind of record");
        };
        let part = match slot {
            Some(part) => {
                part.writer.finish_stripe().context("finishing stripe")?;
                part
            }
            None => slot.insert(create(opts, name, schema, &columns)?),
        };
        part.rows += columns.first().map_or(0, LogicalColumn::row_count);
        let mut data = Vec::with_capacity(columns.len());
        for (spec, column) in part.schema.columns.iter().zip(columns) {
            // An optimized schema may store the column as a dictionary.
            let column = reshape_to_schema_type(column, &spec.logical_type)?;
            data.push((spec.name.clone(), spec.logical_type.clone(), column));
        }
        write_columns(&mut part.writer, data)?;
    }
    super::loader::print_ber_warnings(&reader);

    // Files appear only when all of them are complete.
    let mut complete = Vec::new();
    for part in parts.into_iter().flatten() {
        part.writer.finish().context("finalising .he file")?;
        complete.push((part.output, part.path, part.rows));
    }
    if complete.is_empty() {
        eprintln!("the input has no records; no file was written");
    }
    for (output, path, rows) in complete {
        output.commit()?;
        print_written(&path, Some(rows));
    }
    Ok(())
}

fn create(
    opts: &ConvertOptions<'_>,
    kind: &str,
    schema: &Schema,
    columns: &[LogicalColumn],
) -> anyhow::Result<Part> {
    let schema = if opts.optimize {
        let rows = columns.first().map_or(0, LogicalColumn::row_count);
        let rows = rows.min(optimize_sample_rows(opts.stripe_rows));
        let mut sample = Vec::with_capacity(columns.len());
        for (spec, column) in schema.columns.iter().zip(columns) {
            let column = column.slice(0, rows)?;
            sample.push((spec.name.clone(), spec.logical_type.clone(), column));
        }
        Optimizer::new()
            .optimize(sample)
            .context("running optimizer")?
    } else {
        schema.clone()
    };
    let bloom: Vec<String> = opts
        .bloom
        .iter()
        .filter(|name| schema.column_index(name).is_some())
        .cloned()
        .collect();
    let has_all = |group: &&Vec<String>| group.iter().all(|n| schema.column_index(n).is_some());
    let groups: Vec<_> = opts.groups.iter().filter(has_all).cloned().collect();
    let schema = match opts.groups {
        [] => schema,
        _ => schema.with_column_groups(groups),
    };
    let path = part_path(opts.output, kind);
    let output = Output::new(&path);
    let writer = open_writer(&output, &schema, opts.catalog_dir, &bloom)?;
    Ok(Part {
        path,
        output,
        schema,
        writer,
        rows: 0,
    })
}

/// `cdr.he` and `sGWRecord` give `cdr.sGWRecord.he`.
fn part_path(output: &Path, kind: &str) -> PathBuf {
    let stem = output.file_stem().unwrap_or_default().to_string_lossy();
    let extension = output.extension().unwrap_or("he".as_ref());
    output.with_file_name(format!("{stem}.{kind}.{}", extension.to_string_lossy()))
}
