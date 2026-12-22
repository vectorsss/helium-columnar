//! ASN.1 modules given on the command line.

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use helium::schema::asn1::Asn1Modules;

pub fn is_asn1(path: &Path) -> bool {
    path.extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("asn") || e.eq_ignore_ascii_case("asn1"))
}

/// Read modules from files and directories, and choose the type to convert: `type_name`,
/// or else the only one of the first module that no other type uses.
pub fn load(
    paths: impl IntoIterator<Item = impl AsRef<Path>>,
    type_name: Option<&str>,
) -> anyhow::Result<(Asn1Modules, String)> {
    let mut modules = Asn1Modules::new();
    for path in paths {
        let path = path.as_ref();
        if path.is_dir() {
            let files = files_in(path)
                .with_context(|| format!("reading directory '{}'", path.display()))?;
            for file in &files {
                add(&mut modules, file)?;
            }
        } else {
            add(&mut modules, path)?;
        }
    }
    if let Some(name) = type_name {
        return Ok((modules, name.to_string()));
    }
    let mut types = modules.file_types();
    match (types.pop(), types.as_slice()) {
        (Some(name), []) => {
            eprintln!("converting the type {name}; use --type to choose another one");
            Ok((modules, name))
        }
        (Some(last), others) => bail!(
            "choose the type to convert with --type; the types that no other type uses are: {}, {last}",
            others.join(", ")
        ),
        (None, _) => bail!("choose the type to convert with --type"),
    }
}

fn files_in(directory: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(directory)? {
        files.push(entry?.path());
    }
    files.retain(|path| is_asn1(path) && path.is_file());
    files.sort();
    Ok(files)
}

fn add(modules: &mut Asn1Modules, path: &Path) -> anyhow::Result<()> {
    let bytes =
        std::fs::read(path).with_context(|| format!("reading ASN.1 file '{}'", path.display()))?;
    // Comments of old modules are often not UTF-8.
    modules
        .add(&String::from_utf8_lossy(&bytes))
        .with_context(|| format!("reading ASN.1 file '{}'", path.display()))
}
