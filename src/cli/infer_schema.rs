//! `helium infer-schema` — emit a Tier-1 default schema for an input file.

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};

/// Run the `infer-schema` subcommand.
///
/// Calls the appropriate schema adapter, serialises the resulting
/// schema to JSON, and writes it to `out_path` (or stdout if `None`).
///
/// `type_name` and `imports` are for ASN.1 inputs: the type to convert, and more
/// modules. `delimiter` is the CSV field delimiter byte (ignored for non-CSV inputs), and
/// `null_values` are the texts in CSV files that mean null, instead of the usual ones.
pub fn run(
    input: &Path,
    type_name: Option<&str>,
    imports: &[PathBuf],
    out_path: Option<&Path>,
    delimiter: u8,
    null_values: &[String],
) -> anyhow::Result<()> {
    let schema = if super::asn1::is_asn1(input) {
        if !null_values.is_empty() {
            bail!("--null-value is only for CSV inputs");
        }
        let paths = std::iter::once(input).chain(imports.iter().map(PathBuf::as_path));
        super::asn1::load(paths, type_name).and_then(|(modules, name)| Ok(modules.schema(&name)?))
    } else if type_name.is_some() || !imports.is_empty() {
        bail!("--type and --import are only for .asn and .asn1 files");
    } else {
        let fmt = super::loader::detect_format(input)?;
        let opts = super::loader::LoadOptions {
            delimiter,
            null_values,
            ber: None,
        };
        super::loader::check_null_values(null_values, fmt)?;
        super::loader::infer_schema_for_fmt(input, fmt, &opts)
    }
    .with_context(|| format!("inferring schema from '{}'", input.display()))?;

    // Serialise to pretty JSON.
    let json = serde_json::to_string_pretty(&schema).context("serialising schema to JSON")?;

    if let Some(out) = out_path {
        std::fs::write(out, json.as_bytes())
            .with_context(|| format!("writing schema to '{}'", out.display()))?;
        eprintln!("schema written to '{}'", out.display());
    } else {
        println!("{json}");
    }
    Ok(())
}
