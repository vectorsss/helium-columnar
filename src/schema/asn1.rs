//! ASN.1 modules → Helium [`crate::Schema`].
//!
//! ASN.1 describes the records of many telecom systems, for example the charging
//! records of 3GPP TS 32.298. [`crate::schema::asn1::Asn1Modules`] reads the text of such modules and
//! converts one of their `SEQUENCE` or `SET` types to a schema with a column per
//! component. This module reads type definitions only, not encoded records.
//!
//! ```
//! use helium::schema::asn1::Asn1Modules;
//!
//! let mut modules = Asn1Modules::new();
//! modules.add(
//!     "Example DEFINITIONS IMPLICIT TAGS ::= BEGIN
//!          Call ::= SET { duration [0] INTEGER, answered [1] BOOLEAN OPTIONAL }
//!      END",
//! )?;
//! let schema = modules.schema("Call")?;
//! assert_eq!(schema.columns.len(), 2);
//! # Ok::<(), helium::HeliumError>(())
//! ```
//!
//! # Type mapping
//!
//! | ASN.1 | Helium |
//! |---|---|
//! | `SEQUENCE`, `SET` | `Struct`; `Binary` when no components are defined |
//! | `SEQUENCE OF`, `SET OF` | `List` |
//! | `CHOICE` | `Union` |
//! | `OPTIONAL`, `DEFAULT`, components after `...` | `Nullable` |
//! | `BOOLEAN` | `Bool` |
//! | `NULL` | `Bool`, true when present; `NULL OPTIONAL` is not `Nullable` |
//! | `INTEGER` | `I64`; `U64` or `Binary` when its range needs it |
//! | `ENUMERATED` | `I64`, the number and not the name |
//! | `REAL` | `F64` |
//! | `OCTET STRING`, `BIT STRING` | `Binary` |
//! | `OBJECT IDENTIFIER`, `RELATIVE-OID` | `Utf8` |
//! | `UTF8String`, `IA5String`, `GraphicString` and similar | `Utf8` |
//! | `TeletexString`, `T61String`, `VideotexString` | `Binary` |
//! | `UTCTime`, `GeneralizedTime`, `DATE`, `TIME-OF-DAY`, `DATE-TIME` | `Utf8` |
//! | `ANY`, `EXTERNAL`, `CLASS.&field` and other open types | `Binary` |
//!
//! Encoders do not always respect the range of an `INTEGER`, so a small range does
//! not give a smaller type. The names of enumerated values are not kept because a
//! record can hold numbers that the module does not list.
//!
//! # Limitations
//!
//! - Definitions are parsed when they are used. Syntax that is not supported matters
//!   only if the converted type needs it.
//! - Types with parameters that are types or sets, selection types (`a < T`) and
//!   recursive types are errors. Parameters that are values only change limits, which
//!   are not used.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::{
    ColumnSpec, DataType, FieldSpec, HeliumError, LogicalType, MAX_NESTED_DEPTH, Result, Schema,
};

use super::encodings::default_encodings;

/// Types a conversion may visit. References can make a short module expand to an
/// exponential number of columns.
const MAX_TYPES: usize = 100_000;

/// Nested references and types a conversion may follow.
const MAX_DEPTH: usize = 4 * MAX_NESTED_DEPTH;

/// Reserved words that cannot name a type or a component.
const RESERVED: &[&str] = &[
    "ABSENT",
    "ALL",
    "ANY",
    "APPLICATION",
    "AUTOMATIC",
    "BEGIN",
    "BIT",
    "BMPString",
    "BOOLEAN",
    "BY",
    "CHARACTER",
    "CHOICE",
    "CLASS",
    "COMPONENT",
    "COMPONENTS",
    "CONSTRAINED",
    "CONTAINING",
    "DATE",
    "DATE-TIME",
    "DEFAULT",
    "DEFINED",
    "DEFINITIONS",
    "DURATION",
    "EMBEDDED",
    "END",
    "ENUMERATED",
    "EXCEPT",
    "EXPLICIT",
    "EXPORTS",
    "EXTENSIBILITY",
    "EXTERNAL",
    "FALSE",
    "FROM",
    "GeneralString",
    "GeneralizedTime",
    "GraphicString",
    "IA5String",
    "IDENTIFIER",
    "IMPLICIT",
    "IMPLIED",
    "IMPORTS",
    "INCLUDES",
    "INSTANCE",
    "INTEGER",
    "INTERSECTION",
    "ISO646String",
    "MACRO",
    "MAX",
    "MIN",
    "NOTATION",
    "NULL",
    "NumericString",
    "OBJECT",
    "OCTET",
    "OF",
    "OPTIONAL",
    "ObjectDescriptor",
    "PATTERN",
    "PDV",
    "PRESENT",
    "PRIVATE",
    "PrintableString",
    "REAL",
    "RELATIVE-OID",
    "SEQUENCE",
    "SET",
    "SIZE",
    "STRING",
    "SYNTAX",
    "T61String",
    "TAGS",
    "TIME",
    "TIME-OF-DAY",
    "TRUE",
    "TeletexString",
    "UNION",
    "UNIQUE",
    "UNIVERSAL",
    "UTCTime",
    "UTF8String",
    "UniversalString",
    "VideotexString",
    "VisibleString",
    "WITH",
];

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// A set of ASN.1 modules that can refer to each other.
#[derive(Debug, Clone, Default)]
pub struct Asn1Modules {
    modules: Vec<Module>,
}

impl Asn1Modules {
    /// An empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add the modules in `text`. Adding the same module again has no effect.
    ///
    /// # Errors
    ///
    /// [`HeliumError::Schema`] if `text` holds no complete module, or a module that
    /// differs from one with the same name in the set.
    pub fn add(&mut self, text: &str) -> Result<()> {
        let tokens = tokenize(text)?;
        let mut added: Vec<Module> = Vec::new();
        let mut reader = Reader::new("<root>", "", &tokens, 0);
        while reader.peek().is_some() {
            let module = read_module(&mut reader)?;
            match self
                .modules
                .iter()
                .chain(&added)
                .find(|m| m.name == module.name)
            {
                None => added.push(module),
                Some(known) if known.same_text(&module) => {}
                Some(_) => {
                    return Err(schema_error(
                        &module.name,
                        "two different modules have this name",
                    ));
                }
            }
        }
        if added.is_empty() && tokens.is_empty() {
            return Err(schema_error("<root>", "the text contains no ASN.1 module"));
        }
        self.modules.extend(added);
        Ok(())
    }

    /// Convert a `SEQUENCE` or `SET` type to a schema with a column per component.
    ///
    /// `type_name` is `Type` or `Module.Type`. Without a module, the first added
    /// module that defines the type is used.
    ///
    /// # Errors
    ///
    /// [`HeliumError::Schema`] if the type is unknown or of another kind, if it needs
    /// a module that was not added, or if it uses unsupported syntax.
    pub fn schema(&self, type_name: &str) -> Result<Schema> {
        let (mut module, mut name) = self.find(type_name)?;
        let mut seen = HashSet::new();
        let kind = loop {
            if !seen.insert((module, name.clone())) {
                return Err(schema_error(type_name, "the type is defined by itself"));
            }
            match self.definition(module, &name)?.kind {
                Kind::Reference {
                    module: from,
                    name: target,
                } => match self.resolve(module, from.as_deref(), &target)? {
                    Resolved::Found(next) => (module, name) = (next, target),
                    Resolved::Missing(missing) => {
                        return Err(missing_modules(
                            type_name,
                            &BTreeMap::from([(missing, BTreeSet::from([target]))]),
                        ));
                    }
                },
                other => break other,
            }
        };
        let components = match kind {
            Kind::Struct(components) => components,
            Kind::Choice(components) => {
                let names: Vec<&str> = components
                    .iter()
                    .filter_map(|c| match c {
                        Component::Field(f) => match &f.field_type.kind {
                            Kind::Reference { name, .. } => Some(name.as_str()),
                            _ => None,
                        },
                        Component::Of(_) => None,
                    })
                    .collect();
                return Err(schema_error(
                    type_name,
                    format!(
                        "a CHOICE has no columns of its own; convert one of its types: {}",
                        names.join(", ")
                    ),
                ));
            }
            _ => {
                return Err(schema_error(
                    type_name,
                    "only a SEQUENCE or SET can become a schema",
                ));
            }
        };
        let mut converter = Converter::new(self);
        converter.active.push((module, name));
        let fields = converter.fields(module, components, 0)?;
        converter.finish(type_name)?;
        if fields.is_empty() {
            return Err(schema_error(type_name, "the type has no components"));
        }
        let schema = Schema::new(
            fields
                .into_iter()
                .map(|f| ColumnSpec::new(f.name, f.logical_type, f.encodings))
                .collect(),
        );
        schema.validate()?;
        Ok(schema)
    }

    /// Convert any type to a [`LogicalType`]. See [`Asn1Modules::schema`] for
    /// `type_name` and the errors.
    pub fn logical_type(&self, type_name: &str) -> Result<LogicalType> {
        let (module, name) = self.find(type_name)?;
        let mut converter = Converter::new(self);
        let logical_type = converter.named(module, name, None, 0)?;
        converter.finish(type_name)?;
        Ok(logical_type)
    }

    /// The `SEQUENCE` and `SET` types of the first module that are not part of another
    /// one: usually the records that a file contains.
    pub fn record_types(&self) -> Vec<String> {
        let Some(module) = self.modules.first() else {
            return Vec::new();
        };
        let mut names: Vec<&String> = module.definitions.keys().collect();
        names.sort_by_key(|n| module.definitions.get(*n).map(|d| d.start));
        let parsed: Vec<(&String, Kind)> = names
            .into_iter()
            .filter_map(|n| Some((n, self.definition(0, n).ok()?.kind)))
            .collect();
        let mut used = HashSet::new();
        for (_, kind) in &parsed {
            // A CHOICE often lists the records of a file.
            if !matches!(kind, Kind::Choice(_)) {
                kind.references(&mut |name| {
                    used.insert(name.to_string());
                });
            }
        }
        parsed
            .iter()
            .filter(|(name, kind)| matches!(kind, Kind::Struct(_)) && !used.contains(*name))
            .map(|(name, _)| (*name).clone())
            .collect()
    }

    fn find(&self, type_name: &str) -> Result<(usize, String)> {
        let (module, name) = match type_name.split_once('.') {
            Some((module, name)) => (Some(module), name),
            None => (None, type_name),
        };
        self.modules
            .iter()
            .position(|m| {
                module.is_none_or(|wanted| wanted == m.name) && m.definitions.contains_key(name)
            })
            .map(|i| (i, name.to_string()))
            .ok_or_else(|| schema_error(type_name, "no module defines this type"))
    }

    /// The module that defines a type `module` refers to.
    fn resolve(&self, module: usize, from: Option<&str>, name: &str) -> Result<Resolved> {
        let mut current = module;
        let mut from = from.map(str::to_string);
        // An imported module can import the type itself.
        for _ in 0..=self.modules.len() {
            let here = self.module(current)?;
            if from.is_none() && here.definitions.contains_key(name) {
                return Ok(Resolved::Found(current));
            }
            let Some(source) = from.take().or_else(|| here.imports.get(name).cloned()) else {
                return Err(schema_error(
                    name,
                    format!("module {} neither defines nor imports this type", here.name),
                ));
            };
            match self.modules.iter().position(|m| m.name == source) {
                Some(next) => current = next,
                None => return Ok(Resolved::Missing(source)),
            }
        }
        Err(schema_error(
            name,
            "the modules import this type in a circle",
        ))
    }

    fn module(&self, index: usize) -> Result<&Module> {
        self.modules
            .get(index)
            .ok_or_else(|| schema_error("<root>", "unknown module"))
    }

    fn definition(&self, module: usize, name: &str) -> Result<Type> {
        let module = self.module(module)?;
        let Some(definition) = module.definitions.get(name) else {
            return Err(schema_error(name, "no module defines this type"));
        };
        if definition.repeated {
            return Err(schema_error(
                name,
                format!("module {} defines this type twice", module.name),
            ));
        }
        let mut reader = Reader::new(name, &module.name, &module.tokens, definition.start);
        if definition.type_parameters {
            return Err(reader.error("types with type parameters are not supported"));
        }
        let parsed = reader.read_type(0)?;
        // The next definition, or the end of the module, must follow.
        match reader.peek() {
            None | Some(Token::Word(_)) => Ok(parsed),
            Some(_) => Err(reader.error("unexpected text after the type")),
        }
    }
}

enum Resolved {
    Found(usize),
    Missing(String),
}

fn schema_error(column: &str, reason: impl Into<String>) -> HeliumError {
    HeliumError::Schema {
        column: column.to_string(),
        reason: reason.into(),
    }
}

fn missing_modules(type_name: &str, missing: &BTreeMap<String, BTreeSet<String>>) -> HeliumError {
    let list: Vec<String> = missing
        .iter()
        .map(|(module, types)| {
            let types: Vec<&str> = types.iter().map(String::as_str).collect();
            format!("{module} (for {})", types.join(", "))
        })
        .collect();
    schema_error(
        type_name,
        format!("these imported modules are missing: {}", list.join("; ")),
    )
}

// ---------------------------------------------------------------------------
// Syntax tree
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Module {
    name: String,
    /// Imported name → module it comes from.
    imports: HashMap<String, String>,
    definitions: HashMap<String, Definition>,
    /// The text between `BEGIN` and `END`.
    tokens: Vec<Spanned>,
}

impl Module {
    fn same_text(&self, other: &Self) -> bool {
        self.tokens.len() == other.tokens.len()
            && self
                .tokens
                .iter()
                .zip(&other.tokens)
                .all(|(a, b)| a.token == b.token)
    }
}

#[derive(Debug, Clone)]
struct Definition {
    /// Index of the first token after `::=`.
    start: usize,
    /// Has parameters that can change the type.
    type_parameters: bool,
    repeated: bool,
}

/// Lowest and highest value of an `INTEGER`; `None` is unlimited.
type Range = (Option<i128>, Option<i128>);

#[derive(Debug, Clone)]
struct Type {
    kind: Kind,
    range: Option<Range>,
}

#[derive(Debug, Clone)]
enum Kind {
    Bool,
    Null,
    Integer,
    Enumerated,
    Real,
    Text,
    Bytes,
    Struct(Vec<Component>),
    Choice(Vec<Component>),
    List(Box<Type>),
    Reference {
        module: Option<String>,
        name: String,
    },
}

impl Kind {
    /// Call `visit` with every type name in the type.
    fn references(&self, visit: &mut dyn FnMut(&str)) {
        match self {
            Kind::Reference { name, .. } => visit(name),
            Kind::List(inner) => inner.kind.references(visit),
            Kind::Struct(components) | Kind::Choice(components) => {
                for component in components {
                    let inner = match component {
                        Component::Field(field) => &field.field_type,
                        Component::Of(inner) => inner,
                    };
                    inner.kind.references(visit);
                }
            }
            _ => {}
        }
    }
}

#[derive(Debug, Clone)]
enum Component {
    Field(Field),
    /// `COMPONENTS OF Type`
    Of(Type),
}

#[derive(Debug, Clone)]
struct Field {
    name: String,
    field_type: Type,
    /// `OPTIONAL` or `DEFAULT`.
    optional: bool,
    /// Follows `...`, so records of an older version do not have it.
    extension: bool,
}

// ---------------------------------------------------------------------------
// Conversion to Helium types
// ---------------------------------------------------------------------------

struct Converter<'a> {
    modules: &'a Asn1Modules,
    /// The named types being converted, to find recursion.
    active: Vec<(usize, String)>,
    /// Modules that were not added, and the types needed from them.
    missing: BTreeMap<String, BTreeSet<String>>,
    visited: usize,
}

impl<'a> Converter<'a> {
    fn new(modules: &'a Asn1Modules) -> Self {
        Self {
            modules,
            active: Vec::new(),
            missing: BTreeMap::new(),
            visited: 0,
        }
    }

    /// Report every missing module at once.
    fn finish(self, type_name: &str) -> Result<()> {
        if self.missing.is_empty() {
            Ok(())
        } else {
            Err(missing_modules(type_name, &self.missing))
        }
    }

    fn named(
        &mut self,
        module: usize,
        name: String,
        range: Option<Range>,
        depth: usize,
    ) -> Result<LogicalType> {
        let key = (module, name);
        if self.active.contains(&key) {
            return Err(schema_error(
                &key.1,
                "recursive types are not supported: this type contains itself",
            ));
        }
        let parsed = self.modules.definition(module, &key.1)?;
        self.active.push(key);
        let logical_type = self.convert(module, parsed, range, depth + 1);
        self.active.pop();
        logical_type
    }

    /// `outer` is the range given where the type is used; it replaces its own.
    fn convert(
        &mut self,
        module: usize,
        parsed: Type,
        outer: Option<Range>,
        depth: usize,
    ) -> Result<LogicalType> {
        self.visited += 1;
        if self.visited > MAX_TYPES || depth > MAX_DEPTH {
            let name = self.active.last().map_or("<root>", |(_, name)| name);
            return Err(schema_error(name, "the type is too large or too deep"));
        }
        let range = outer.or(parsed.range);
        Ok(match parsed.kind {
            Kind::Bool | Kind::Null => LogicalType::Bool,
            Kind::Integer => integer_type(range),
            Kind::Enumerated => primitive(DataType::I64),
            Kind::Real => primitive(DataType::F64),
            Kind::Text => LogicalType::Utf8,
            Kind::Bytes => LogicalType::Binary,
            Kind::Struct(components) => {
                let fields = self.fields(module, components, depth)?;
                if fields.is_empty() {
                    // Keep what a later version may put here.
                    LogicalType::Binary
                } else {
                    LogicalType::Struct { fields }
                }
            }
            Kind::Choice(components) => LogicalType::Union {
                variants: self
                    .fields(module, components, depth)?
                    .into_iter()
                    .map(|field| (field.name, field.logical_type))
                    .collect(),
            },
            Kind::List(inner) => LogicalType::List {
                inner: Box::new(self.convert(module, *inner, None, depth + 1)?),
            },
            Kind::Reference { module: from, name } => {
                match self.modules.resolve(module, from.as_deref(), &name)? {
                    Resolved::Found(target) => self.named(target, name, range, depth)?,
                    Resolved::Missing(source) => {
                        self.missing.entry(source).or_default().insert(name);
                        LogicalType::Binary
                    }
                }
            }
        })
    }

    /// The components of a `SEQUENCE`, `SET` or `CHOICE`.
    fn fields(
        &mut self,
        module: usize,
        components: Vec<Component>,
        depth: usize,
    ) -> Result<Vec<FieldSpec>> {
        let mut fields = Vec::with_capacity(components.len());
        for component in components {
            match component {
                Component::Field(field) => {
                    let is_null = self.is_null(module, &field.field_type.kind);
                    let mut logical_type =
                        self.convert(module, field.field_type, None, depth + 1)?;
                    if (field.optional || field.extension) && !is_null {
                        logical_type = LogicalType::Nullable {
                            inner: Box::new(logical_type),
                        };
                    }
                    let encodings = default_encodings(&logical_type);
                    fields.push(FieldSpec::new(field.name, logical_type, encodings));
                }
                Component::Of(source) => {
                    fields.extend(self.components_of(module, source, depth)?);
                }
            }
        }
        Ok(fields)
    }

    /// The components that `COMPONENTS OF` copies: all but those after `...`.
    fn components_of(
        &mut self,
        module: usize,
        source: Type,
        depth: usize,
    ) -> Result<Vec<FieldSpec>> {
        self.visited += 1;
        if self.visited > MAX_TYPES || depth > MAX_DEPTH {
            return Err(schema_error(
                "COMPONENTS OF",
                "the type is too large or too deep",
            ));
        }
        match source.kind {
            Kind::Struct(mut components) => {
                components.retain(|c| !matches!(c, Component::Field(f) if f.extension));
                self.fields(module, components, depth + 1)
            }
            Kind::Reference { module: from, name } => {
                match self.modules.resolve(module, from.as_deref(), &name)? {
                    Resolved::Found(target) => {
                        let parsed = self.modules.definition(target, &name)?;
                        self.components_of(target, parsed, depth + 1)
                    }
                    Resolved::Missing(source) => {
                        self.missing.entry(source).or_default().insert(name);
                        Ok(Vec::new())
                    }
                }
            }
            _ => Err(schema_error(
                "COMPONENTS OF",
                "only the components of a SEQUENCE or SET can be copied",
            )),
        }
    }

    /// Whether a type is `NULL`, also through references.
    fn is_null(&self, module: usize, kind: &Kind) -> bool {
        let mut module = module;
        let mut kind = kind.clone();
        for _ in 0..MAX_DEPTH {
            let Kind::Reference { module: from, name } = &kind else {
                break;
            };
            let Ok(Resolved::Found(target)) = self.modules.resolve(module, from.as_deref(), name)
            else {
                return false;
            };
            let Ok(parsed) = self.modules.definition(target, name) else {
                return false;
            };
            module = target;
            kind = parsed.kind;
        }
        matches!(kind, Kind::Null)
    }
}

fn primitive(data_type: DataType) -> LogicalType {
    LogicalType::Primitive { data_type }
}

fn integer_type(range: Option<Range>) -> LogicalType {
    let (low, high) = range.unwrap_or((None, None));
    let above = high.is_some_and(|v| v > i128::from(i64::MAX));
    let below = low.is_some_and(|v| v < i128::from(i64::MIN));
    if !above && !below {
        primitive(DataType::I64)
    } else if low.is_some_and(|v| v >= 0) && high.is_some_and(|v| v <= i128::from(u64::MAX)) {
        primitive(DataType::U64)
    } else {
        LogicalType::Binary
    }
}

// ---------------------------------------------------------------------------
// Tokens
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    /// A name or a reserved word.
    Word(String),
    /// A number without sign, at most `i128::MAX`.
    Number(i128),
    /// A string, such as `"abc"` or `'0F'H`.
    Quoted(String),
    /// `::=`
    Assign,
    /// `..`
    Range,
    /// `...`
    Ellipsis,
    Symbol(char),
}

#[derive(Debug, Clone)]
struct Spanned {
    token: Token,
    line: usize,
}

fn tokenize(text: &str) -> Result<Vec<Spanned>> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut tokens = Vec::new();
    let mut line = 1;
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        let (token, len) = if c.is_whitespace() {
            (None, c.len_utf8())
        } else if rest.starts_with("--") {
            (None, line_comment_len(rest))
        } else if rest.starts_with("/*") {
            let len = block_comment_len(rest).ok_or_else(|| {
                schema_error("<root>", format!("line {line}: the comment does not end"))
            })?;
            (None, len)
        } else if c == '"' || c == '\'' {
            let len = quoted_len(rest, c).ok_or_else(|| {
                schema_error("<root>", format!("line {line}: the string does not end"))
            })?;
            (Some(Token::Quoted(rest[..len].to_string())), len)
        } else if c.is_ascii_digit() {
            let len = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            let number = rest[..len].parse().unwrap_or(i128::MAX);
            (Some(Token::Number(number)), len)
        } else if c.is_alphabetic() {
            let len = word_len(rest);
            (Some(Token::Word(rest[..len].to_string())), len)
        } else if rest.starts_with("::=") {
            (Some(Token::Assign), 3)
        } else if rest.starts_with("...") {
            (Some(Token::Ellipsis), 3)
        } else if rest.starts_with("..") {
            (Some(Token::Range), 2)
        } else {
            (Some(Token::Symbol(c)), c.len_utf8())
        };
        if let Some(token) = token {
            tokens.push(Spanned { token, line });
        }
        line += rest[..len].matches('\n').count();
        rest = &rest[len..];
    }
    Ok(tokens)
}

/// A comment ends at the end of the line or at the next `--`.
fn line_comment_len(rest: &str) -> usize {
    let end = rest.find('\n').unwrap_or(rest.len());
    let line = &rest[..end];
    // A line of dashes is a separator, whatever their number.
    if line.trim_end().bytes().all(|b| b == b'-') {
        return end;
    }
    let Some(close) = line[2..].find("--").map(|i| i + 2) else {
        return end;
    };
    // `--- text ---`: the odd dash belongs to the comment.
    let dashes = line[close..].bytes().take_while(|b| *b == b'-').count();
    close + 2 + dashes % 2
}

/// Block comments can contain others.
fn block_comment_len(rest: &str) -> Option<usize> {
    let mut depth = 0usize;
    let mut at = 0;
    loop {
        let next = at + rest[at..].find(['/', '*'])?;
        if rest[next..].starts_with("/*") {
            depth += 1;
            at = next + 2;
        } else if rest[next..].starts_with("*/") {
            depth -= 1;
            at = next + 2;
            if depth == 0 {
                return Some(at);
            }
        } else {
            at = next + 1;
        }
    }
}

/// Length of a string with its quotes. `""` inside a string is a quote.
fn quoted_len(rest: &str, quote: char) -> Option<usize> {
    let mut at = 1;
    loop {
        at += rest[at..].find(quote)? + 1;
        if quote == '"' && rest[at..].starts_with('"') {
            at += 1;
        } else {
            return Some(at);
        }
    }
}

/// Letters, digits and single hyphens; a hyphen is not the last character.
fn word_len(rest: &str) -> usize {
    let mut len = 0;
    let mut chars = rest.char_indices().peekable();
    while let Some((at, c)) = chars.next() {
        let next_continues = chars
            .peek()
            .is_some_and(|(_, n)| n.is_alphanumeric() || *n == '_');
        if c.is_alphanumeric() || c == '_' || (c == '-' && next_continues) {
            len = at + c.len_utf8();
        } else {
            break;
        }
    }
    len
}

fn is_type_name(word: &str) -> bool {
    word.starts_with(char::is_uppercase) && !RESERVED.contains(&word)
}

// ---------------------------------------------------------------------------
// Parser
// ---------------------------------------------------------------------------

struct Reader<'a> {
    /// The definition and module being read, for errors.
    definition: &'a str,
    module: &'a str,
    tokens: &'a [Spanned],
    at: usize,
}

impl<'a> Reader<'a> {
    fn new(definition: &'a str, module: &'a str, tokens: &'a [Spanned], at: usize) -> Self {
        Self {
            definition,
            module,
            tokens,
            at,
        }
    }

    fn error(&self, reason: impl std::fmt::Display) -> HeliumError {
        let line = self
            .tokens
            .get(self.at)
            .or(self.tokens.last())
            .map_or(1, |t| t.line);
        let place = if self.module.is_empty() {
            format!("line {line}")
        } else {
            format!("module {}, line {line}", self.module)
        };
        schema_error(self.definition, format!("{place}: {reason}"))
    }

    fn peek_at(&self, offset: usize) -> Option<&'a Token> {
        self.tokens.get(self.at + offset).map(|t| &t.token)
    }

    fn peek(&self) -> Option<&'a Token> {
        self.peek_at(0)
    }

    fn is_symbol(&self, symbol: char) -> bool {
        self.peek() == Some(&Token::Symbol(symbol))
    }

    fn is_word(&self, word: &str) -> bool {
        matches!(self.peek(), Some(Token::Word(w)) if w == word)
    }

    fn take_symbol(&mut self, symbol: char) -> bool {
        let found = self.is_symbol(symbol);
        self.at += usize::from(found);
        found
    }

    fn take_word(&mut self, word: &str) -> bool {
        let found = self.is_word(word);
        self.at += usize::from(found);
        found
    }

    fn expect_symbol(&mut self, symbol: char) -> Result<()> {
        if self.take_symbol(symbol) {
            Ok(())
        } else {
            Err(self.error(format!("expected '{symbol}'")))
        }
    }

    fn expect_word(&mut self, word: &str) -> Result<()> {
        if self.take_word(word) {
            Ok(())
        } else {
            Err(self.error(format!("expected {word}")))
        }
    }

    fn name(&mut self, what: &str) -> Result<&'a str> {
        match self.peek() {
            Some(Token::Word(word)) if !RESERVED.contains(&word.as_str()) => {
                self.at += 1;
                Ok(word)
            }
            _ => Err(self.error(format!("expected {what}"))),
        }
    }

    /// Skip a bracket and everything up to the one that closes it. Returns what is
    /// between them.
    fn skip_brackets(&mut self) -> Result<&'a [Spanned]> {
        let start = self.at;
        let mut depth = 0usize;
        while let Some(token) = self.peek() {
            match token {
                Token::Symbol('{' | '(' | '[') => depth += 1,
                Token::Symbol('}' | ')' | ']') => depth = depth.saturating_sub(1),
                _ => {}
            }
            self.at += 1;
            if depth == 0 {
                return Ok(self.tokens.get(start + 1..self.at - 1).unwrap_or(&[]));
            }
        }
        self.at = start;
        Err(self.error("the bracket is not closed"))
    }

    /// Skip a value or an exception mark, up to the end of the component.
    fn skip_component_rest(&mut self) -> Result<()> {
        while let Some(token) = self.peek() {
            match token {
                Token::Symbol(',' | '}' | ']') => break,
                Token::Symbol('{' | '(' | '[') => {
                    self.skip_brackets()?;
                }
                _ => self.at += 1,
            }
        }
        Ok(())
    }

    fn read_type(&mut self, depth: usize) -> Result<Type> {
        if depth > MAX_NESTED_DEPTH {
            return Err(self.error("the type is nested too deeply"));
        }
        while self.is_symbol('[') {
            self.skip_brackets()?;
            let _ = self.take_word("IMPLICIT") || self.take_word("EXPLICIT");
        }
        let Some(Token::Word(word)) = self.peek() else {
            return Err(self.error("expected a type"));
        };
        self.at += 1;
        let kind = match word.as_str() {
            "BOOLEAN" => Kind::Bool,
            "NULL" => Kind::Null,
            "REAL" => Kind::Real,
            "INTEGER" => {
                if self.is_symbol('{') {
                    self.skip_brackets()?;
                }
                Kind::Integer
            }
            "ENUMERATED" => {
                if !self.is_symbol('{') {
                    return Err(self.error("expected '{'"));
                }
                self.skip_brackets()?;
                Kind::Enumerated
            }
            "BIT" => {
                self.expect_word("STRING")?;
                if self.is_symbol('{') {
                    self.skip_brackets()?;
                }
                Kind::Bytes
            }
            "OCTET" => {
                self.expect_word("STRING")?;
                Kind::Bytes
            }
            "CHARACTER" => {
                self.expect_word("STRING")?;
                Kind::Bytes
            }
            "EMBEDDED" => {
                self.expect_word("PDV")?;
                Kind::Bytes
            }
            "OBJECT" => {
                self.expect_word("IDENTIFIER")?;
                Kind::Text
            }
            "ANY" => {
                if self.take_word("DEFINED") {
                    self.expect_word("BY")?;
                    self.name("a component name")?;
                }
                Kind::Bytes
            }
            "INSTANCE" => {
                self.expect_word("OF")?;
                self.name("a class name")?;
                Kind::Bytes
            }
            "EXTERNAL" | "TeletexString" | "T61String" | "VideotexString" => Kind::Bytes,
            "RELATIVE-OID" | "UTF8String" | "IA5String" | "PrintableString" | "VisibleString"
            | "ISO646String" | "NumericString" | "GraphicString" | "GeneralString"
            | "BMPString" | "UniversalString" | "ObjectDescriptor" | "UTCTime"
            | "GeneralizedTime" | "DATE" | "TIME-OF-DAY" | "DATE-TIME" | "TIME" | "DURATION" => {
                Kind::Text
            }
            "SEQUENCE" | "SET" if self.is_symbol('{') => Kind::Struct(self.components(depth)?),
            "SEQUENCE" | "SET" => {
                // SEQUENCE (SIZE (1..5)) OF, or without the outer brackets.
                self.take_word("SIZE");
                if self.is_symbol('(') {
                    self.skip_brackets()?;
                }
                self.expect_word("OF")?;
                // The element can have a name.
                if let (Some(Token::Word(name)), Some(Token::Word(_) | Token::Symbol('['))) =
                    (self.peek(), self.peek_at(1))
                    && name.starts_with(char::is_lowercase)
                {
                    self.at += 1;
                }
                Kind::List(Box::new(self.read_type(depth + 1)?))
            }
            "CHOICE" => {
                if !self.is_symbol('{') {
                    return Err(self.error("expected '{'"));
                }
                Kind::Choice(self.components(depth)?)
            }
            name if is_type_name(name) => self.reference(name)?,
            other => {
                self.at -= 1;
                return Err(self.error(format!("'{other}' is not a supported type")));
            }
        };
        let mut range = None;
        while self.is_symbol('(') {
            range = read_range(self.skip_brackets()?).or(range);
        }
        Ok(Type { kind, range })
    }

    /// The rest of a reference: `Type`, `Module.Type` or `CLASS.&field`.
    fn reference(&mut self, first: &str) -> Result<Kind> {
        let mut module = None;
        let mut name = first.to_string();
        if self.take_symbol('.') {
            if self.take_symbol('&') {
                // The type depends on another component of the record.
                self.name("a field name")?;
                while self.take_symbol('.') {
                    self.expect_symbol('&')?;
                    self.name("a field name")?;
                }
                return Ok(Kind::Bytes);
            }
            module = Some(name);
            name = self.name("a type name")?.to_string();
        }
        // Arguments. The definition says whether they matter.
        if self.is_symbol('{') {
            self.skip_brackets()?;
        }
        Ok(Kind::Reference { module, name })
    }

    /// The components of a `SEQUENCE`, `SET` or `CHOICE`, with their brackets.
    fn components(&mut self, depth: usize) -> Result<Vec<Component>> {
        self.expect_symbol('{')?;
        let mut components = Vec::new();
        let mut extension = false;
        if self.take_symbol('}') {
            return Ok(components);
        }
        loop {
            // [[ ... ]] holds the components that one version added.
            let group = self.is_symbol('[');
            if group {
                self.expect_symbol('[')?;
                self.expect_symbol('[')?;
                if matches!(self.peek(), Some(Token::Number(_))) {
                    self.at += 1;
                    self.expect_symbol(':')?;
                }
            }
            loop {
                if self.peek() == Some(&Token::Ellipsis) {
                    self.at += 1;
                    extension = !extension;
                    self.skip_component_rest()?;
                } else if self.take_word("COMPONENTS") {
                    self.expect_word("OF")?;
                    components.push(Component::Of(self.read_type(depth + 1)?));
                } else {
                    let name = self.name("a component name")?.to_string();
                    let field_type = self.read_type(depth + 1)?;
                    let optional = self.take_word("OPTIONAL");
                    let default = !optional && self.take_word("DEFAULT");
                    if default {
                        self.skip_component_rest()?;
                    }
                    components.push(Component::Field(Field {
                        name,
                        field_type,
                        optional: optional || default,
                        extension,
                    }));
                }
                if !(group && self.take_symbol(',')) {
                    break;
                }
            }
            if group {
                self.expect_symbol(']')?;
                self.expect_symbol(']')?;
            }
            if self.take_symbol('}') {
                return Ok(components);
            }
            if !self.take_symbol(',') {
                return Err(self.error("expected ',' or '}'"));
            }
        }
    }
}

/// The range of a constraint such as `0..255` or `1 | 5..MAX`. `None` for all others,
/// also when more values can be added (`...`).
fn read_range(tokens: &[Spanned]) -> Option<Range> {
    let mut bounds: Vec<Option<i128>> = Vec::new();
    let mut negative = false;
    let (mut low_open, mut high_open) = (false, false);
    for spanned in tokens {
        match &spanned.token {
            Token::Symbol('-') => {
                negative = true;
                continue;
            }
            Token::Number(n) => bounds.push(Some(if negative { -*n } else { *n })),
            Token::Word(w) if w == "MIN" => low_open = true,
            Token::Word(w) if w == "MAX" => high_open = true,
            Token::Word(w) if w == "UNION" => {}
            Token::Range | Token::Symbol('|') => {}
            _ => return None,
        }
        negative = false;
    }
    let numbers: Vec<i128> = bounds.into_iter().flatten().collect();
    Some((
        numbers.iter().min().copied().filter(|_| !low_open),
        numbers.iter().max().copied().filter(|_| !high_open),
    ))
}

/// Read `Name { ... } DEFINITIONS ... ::= BEGIN ... END`.
fn read_module(reader: &mut Reader<'_>) -> Result<Module> {
    let name = reader.name("a module name")?.to_string();
    if reader.is_symbol('{') {
        reader.skip_brackets()?;
    }
    reader.expect_word("DEFINITIONS")?;
    while matches!(reader.peek(), Some(Token::Word(_))) {
        reader.at += 1;
    }
    if reader.peek() != Some(&Token::Assign) {
        return Err(reader.error("expected '::='"));
    }
    reader.at += 1;
    reader.expect_word("BEGIN")?;
    let start = reader.at;
    // Macros have their own BEGIN and END.
    let mut depth = 1usize;
    while depth > 0 {
        match reader.peek() {
            Some(Token::Word(w)) if w == "BEGIN" => depth += 1,
            Some(Token::Word(w)) if w == "END" => depth -= 1,
            Some(_) => {}
            None => return Err(reader.error(format!("module {name} has no END"))),
        }
        reader.at += 1;
    }
    let tokens = reader
        .tokens
        .get(start..reader.at - 1)
        .unwrap_or(&[])
        .to_vec();

    let mut body = Reader::new("<root>", &name, &tokens, 0);
    if body.take_word("EXPORTS") {
        while !body.take_symbol(';') {
            if body.peek().is_none() {
                return Err(body.error("EXPORTS does not end with ';'"));
            }
            body.at += 1;
        }
    }
    let imports = if body.take_word("IMPORTS") {
        read_imports(&mut body)?
    } else {
        HashMap::new()
    };
    let definitions = find_definitions(&tokens, body.at);
    Ok(Module {
        name,
        imports,
        definitions,
        tokens,
    })
}

/// Read `A, B FROM Module { ... } C FROM Other;`.
fn read_imports(reader: &mut Reader<'_>) -> Result<HashMap<String, String>> {
    let mut imports = HashMap::new();
    loop {
        if reader.take_symbol(';') {
            return Ok(imports);
        }
        let mut names = Vec::new();
        while !reader.take_word("FROM") {
            match reader.peek() {
                Some(Token::Word(word)) => names.push(word.clone()),
                Some(Token::Symbol(',' | '{' | '}')) => {}
                _ => return Err(reader.error("expected FROM or ';' in IMPORTS")),
            }
            reader.at += 1;
        }
        let module = reader.name("a module name")?.to_string();
        // The identifier of the module: { ... } or the name of a value.
        if reader.is_symbol('{') {
            reader.skip_brackets()?;
        } else if let Some(Token::Word(word)) = reader.peek()
            && word.starts_with(char::is_lowercase)
            && !matches!(reader.peek_at(1), Some(Token::Symbol(',')))
            && !matches!(reader.peek_at(1), Some(Token::Word(next)) if next == "FROM")
        {
            reader.at += 1;
        }
        if reader.take_word("WITH") {
            reader.at += 1;
        }
        imports.extend(names.into_iter().map(|name| (name, module.clone())));
    }
}

/// Find where the type definitions start, without parsing them.
fn find_definitions(tokens: &[Spanned], from: usize) -> HashMap<String, Definition> {
    let token = |i: Option<usize>| i.and_then(|i| tokens.get(i)).map(|t| &t.token);
    let mut definitions: HashMap<String, Definition> = HashMap::new();
    let mut depth = 0usize;
    // Where a bracket at the outer level opened last.
    let mut opened = from;
    for (i, spanned) in tokens.iter().enumerate().skip(from) {
        match spanned.token {
            Token::Symbol('{' | '(' | '[') => {
                if depth == 0 {
                    opened = i;
                }
                depth += 1;
                continue;
            }
            Token::Symbol('}' | ')' | ']') => {
                depth = depth.saturating_sub(1);
                continue;
            }
            Token::Assign if depth == 0 => {}
            _ => continue,
        }
        // `Name ::=`, or `Name {Parameter} ::=`.
        let parameters = token(i.checked_sub(1)) == Some(&Token::Symbol('}'));
        let name_at = if parameters {
            opened.checked_sub(1)
        } else {
            i.checked_sub(1)
        };
        let Some(Token::Word(name)) = token(name_at) else {
            continue;
        };
        if !is_type_name(name) || token(Some(i + 1)) == Some(&Token::Symbol('{')) {
            // A value, or a set of values or objects.
            continue;
        }
        // `value Type ::= 5` defines a value. In `a INTEGER ::= b Type ::= ...`,
        // b belongs to the definition before.
        let before = name_at
            .and_then(|i| i.checked_sub(1))
            .filter(|i| *i >= from);
        if let Some(Token::Word(word)) = token(before)
            && word.starts_with(char::is_lowercase)
            && token(before.and_then(|i| i.checked_sub(1))) != Some(&Token::Assign)
        {
            continue;
        }
        definitions
            .entry(name.clone())
            .and_modify(|d| d.repeated = true)
            .or_insert(Definition {
                start: i + 1,
                type_parameters: parameters && has_type_parameters(tokens, opened, i),
                repeated: false,
            });
    }
    definitions
}

/// Whether a parameter list, `{Governor : value, Type}`, has more than values.
fn has_type_parameters(tokens: &[Spanned], start: usize, end: usize) -> bool {
    let list = tokens.get(start..end).unwrap_or(&[]);
    list.iter().enumerate().any(|(i, spanned)| {
        let governor = list.get(i + 1).map(|t| &t.token) == Some(&Token::Symbol(':'));
        matches!(&spanned.token, Token::Word(w) if w.starts_with(char::is_uppercase) && !governor)
    })
}
