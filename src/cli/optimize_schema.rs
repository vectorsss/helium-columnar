//! `helium optimize-schema` — produce a measured-optimal schema.

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use helium::Schema;
use helium::optimizer::Optimizer;

use super::loader::{
    Format, LoadOptions, LoadedData, check_null_values, load_data_for_fmt, load_data_sample,
};

/// Rows on which encodings are measured by default.
pub const SAMPLE_ROWS: usize = 200_000;

/// Rows to take from every input if there are several. Fewer say little about how well
/// the data compresses.
const LEAST_ROWS: usize = 10_000;

/// Run the `optimize-schema` subcommand.
///
/// The types fit all values of all inputs, but the encodings are a structural decision
/// (delta vs gorilla vs pcodec, …), so they are measured on a sample of up to
/// `sample_rows` rows; 0 means all rows. The emitted schema then applies to all inputs
/// via `helium convert --schema`.
///
/// `opts` says how to read the inputs.
pub fn run(
    inputs: &[PathBuf],
    out_path: Option<&Path>,
    opts: &LoadOptions<'_>,
    sample_rows: usize,
    zstd_level: Option<i32>,
) -> anyhow::Result<()> {
    let inputs: Vec<&Path> = inputs.iter().map(PathBuf::as_path).collect();
    let Some(&first) = inputs.first() else {
        bail!("no input files");
    };
    let fmt = super::loader::detect_format(first)?;
    for input in &inputs {
        if super::loader::detect_format(input)? != fmt {
            bail!(
                "'{}' and '{}' have different formats",
                first.display(),
                input.display()
            );
        }
    }
    check_null_values(opts.null_values, fmt)?;
    let schema = optimize(&inputs, fmt, opts, sample_rows, zstd_level)?;

    let json = serde_json::to_string_pretty(&schema).context("serialising schema to JSON")?;

    if let Some(out) = out_path {
        std::fs::write(out, json.as_bytes())
            .with_context(|| format!("writing schema to '{}'", out.display()))?;
        eprintln!("optimised schema written to '{}'", out.display());
    } else {
        println!("{json}");
    }
    Ok(())
}

/// Choose types that fit all values of `inputs`, and the encodings and column groups by
/// measuring them on `sample_rows` rows (0 = all rows).
pub fn optimize(
    inputs: &[&Path],
    fmt: Format,
    opts: &LoadOptions<'_>,
    sample_rows: usize,
    zstd_level: Option<i32>,
) -> anyhow::Result<Schema> {
    let schema = super::joint_schema::infer(inputs, fmt, opts)?;
    let samples = samples(inputs, fmt, opts, &schema, sample_rows)?;
    let mut optimizer = Optimizer::new();
    if let Some(level) = zstd_level {
        optimizer = optimizer.with_zstd_level(level);
    }
    let optimized = optimizer.optimize_files(samples);
    let optimized = optimized.context("running optimizer")?;
    Ok(optimized.with_null_values(schema.null_values))
}

/// The first rows of `inputs`, or of some of them if they are large. Up to `sample_rows`
/// in total.
fn samples(
    inputs: &[&Path],
    fmt: Format,
    opts: &LoadOptions<'_>,
    schema: &Schema,
    sample_rows: usize,
) -> anyhow::Result<Vec<LoadedData>> {
    let load = |input: &Path, rows| {
        match rows {
            0 => load_data_for_fmt(input, fmt, Some(schema), opts),
            rows => load_data_sample(input, fmt, schema, rows, opts),
        }
        .with_context(|| format!("loading data from '{}'", input.display()))
    };
    let rows_of = |data: &LoadedData| data.first().map_or(0, |(_, _, column)| column.row_count());

    // Some of a series of files are spread over all of it: the first, the one in the
    // middle, the ones in the middle of each half and so on.
    let mut order: Vec<usize> = (0..inputs.len()).collect();
    if let (true, Some(bits)) = (sample_rows > 0, inputs.len().checked_next_power_of_two()) {
        order = (0..bits)
            .map(|i| match bits {
                1 => i,
                _ => i.reverse_bits() >> (usize::BITS - bits.ilog2()),
            })
            .filter(|&i| i < inputs.len())
            .collect();
    }
    let mut samples = Vec::new();
    let mut left = sample_rows;
    for (n, &i) in order.iter().enumerate() {
        let rows = (left / (order.len() - n)).max(LEAST_ROWS).min(left);
        let data = load(inputs[i], rows)?;
        left = left.saturating_sub(rows_of(&data));
        if samples.is_empty() || rows_of(&data) > 0 {
            samples.push(data);
        }
        if sample_rows > 0 && left == 0 {
            break;
        }
    }
    // An empty file has nothing to measure.
    if samples.len() > 1 && samples.first().is_some_and(|data| rows_of(data) == 0) {
        samples.remove(0);
    }
    Ok(samples)
}
