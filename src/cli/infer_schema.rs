//! `helium infer-schema` — emit a Tier-1 default schema for an input file.

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use helium::Schema;
use helium::schema::asn1::Asn1Modules;

/// Run the `infer-schema` subcommand.
///
/// Calls the appropriate schema adapter, serialises the resulting
/// schema to JSON, and writes it to `out_path` (or stdout if `None`).
///
/// `type_name` and `imports` are for ASN.1 inputs: the type to convert, and more
/// modules. `delimiter` is the CSV field delimiter byte (ignored for non-CSV inputs).
pub fn run(
    input: &Path,
    type_name: Option<&str>,
    imports: &[PathBuf],
    out_path: Option<&Path>,
    delimiter: u8,
) -> anyhow::Result<()> {
    let schema = if is_asn1(input) {
        asn1_schema(input, type_name, imports)
    } else if type_name.is_some() || !imports.is_empty() {
        bail!("--type and --import are only for .asn and .asn1 files");
    } else {
        let fmt = super::loader::detect_format(input)?;
        let opts = super::loader::LoadOptions { delimiter };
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

fn is_asn1(path: &Path) -> bool {
    path.extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("asn") || e.eq_ignore_ascii_case("asn1"))
}

fn asn1_schema(
    input: &Path,
    type_name: Option<&str>,
    imports: &[PathBuf],
) -> anyhow::Result<Schema> {
    let mut modules = Asn1Modules::new();
    add_modules(&mut modules, input)?;
    let records = modules.record_types().join(", ");
    for import in imports {
        if import.is_dir() {
            let mut files = Vec::new();
            for entry in std::fs::read_dir(import)
                .with_context(|| format!("reading directory '{}'", import.display()))?
            {
                files.push(entry?.path());
            }
            files.retain(|path| is_asn1(path) && path.is_file());
            files.sort();
            for file in &files {
                add_modules(&mut modules, file)?;
            }
        } else {
            add_modules(&mut modules, import)?;
        }
    }
    let Some(type_name) = type_name else {
        bail!("choose the type to convert with --type; the records of this file are: {records}");
    };
    Ok(modules.schema(type_name)?)
}

fn add_modules(modules: &mut Asn1Modules, path: &Path) -> anyhow::Result<()> {
    let bytes =
        std::fs::read(path).with_context(|| format!("reading ASN.1 file '{}'", path.display()))?;
    // Comments of old modules are often not UTF-8.
    modules
        .add(&String::from_utf8_lossy(&bytes))
        .with_context(|| format!("reading ASN.1 file '{}'", path.display()))
}
