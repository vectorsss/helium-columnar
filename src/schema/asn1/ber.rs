//! Reads records that are encoded with BER, or DER, which is a subset of it.
//!
//! Every value is written as a tag, a length and its content (ITU-T X.690). The tag says
//! which component or alternative a value belongs to, and the length allows skipping
//! values that the module does not know.

use std::collections::BTreeMap;
use std::io::Read;

use crate::{ColumnData, HeliumError, LogicalColumn, Result, Schema};

use super::known::{Known, KnownValues};
use super::source::Source;
use super::{
    Class, Node, NodeField, NodeKind, Tag as ModuleTag, alternative_schemas, node_schema,
    part_name, schema_error,
};

/// Strings can be split in parts, which can be split again.
const MAX_STRING_DEPTH: usize = 16;

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Decodes records of one ASN.1 type. Made by
/// [`Asn1Modules::ber_decoder`](super::Asn1Modules::ber_decoder).
///
/// ```
/// use helium::schema::asn1::Asn1Modules;
///
/// let mut modules = Asn1Modules::new();
/// modules.add(
///     "Example DEFINITIONS IMPLICIT TAGS ::= BEGIN
///          Call ::= SET { duration [0] INTEGER, answered [1] BOOLEAN OPTIONAL }
///      END",
/// )?;
/// let decoder = modules.ber_decoder("Call")?;
/// // Two calls, of 60 and 5 seconds.
/// let file = [0x31, 6, 0x80, 1, 60, 0x81, 1, 0xFF, 0x31, 3, 0x80, 1, 5];
/// let mut reader = decoder.reader(&file[..]);
/// let columns = reader.next_chunk(1000)?.unwrap_or_default();
/// assert_eq!(columns.len(), decoder.schema().columns.len());
/// assert_eq!(columns[0].row_count(), 2);
/// # Ok::<(), helium::HeliumError>(())
/// ```
#[derive(Debug)]
pub struct BerDecoder {
    schema: Schema,
    record_types: Vec<(String, Schema)>,
    root: Plan,
    /// The name of the type, for messages.
    name: String,
    skip_unknown: bool,
}

impl BerDecoder {
    pub(super) fn new(type_name: &str, node: &Node) -> Result<Self> {
        Ok(Self {
            schema: node_schema(type_name, node)?,
            record_types: alternative_schemas(node)?,
            root: Plan::new(type_name, node)?,
            name: type_name.to_string(),
            skip_unknown: false,
        })
    }

    /// The schema of the columns that the decoder gives.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// The kinds of records of a type that is a `CHOICE`: the name of every alternative
    /// and the schema of its records, for [`BerReader::next_chunk_of_one_type`]. Empty for
    /// other types.
    pub fn record_types(&self) -> &[(String, Schema)] {
        &self.record_types
    }

    /// Leave out values whose tag the modules do not define, instead of giving an
    /// error. [`BerReader::skipped`] says which ones.
    pub fn skip_unknown(mut self, skip: bool) -> Self {
        self.skip_unknown = skip;
        self
    }

    /// Read the records in `input`. They follow each other without anything between them
    /// except zero bytes, or have the headers of 3GPP TS 32.297, which are recognized.
    /// Several files with such headers can follow each other.
    pub fn reader<R: Read>(&self, input: R) -> BerReader<'_, R> {
        BerReader {
            decoder: self,
            source: Source::new(input),
            context: Context {
                skip_unknown: self.skip_unknown,
                path: vec![self.name.clone()],
                skipped: BTreeMap::new(),
            },
            records: 0,
            rows: 0,
            started: false,
            record: Vec::new(),
            waiting: None,
        }
    }
}

/// Reads records in chunks. Made by [`BerDecoder::reader`].
#[derive(Debug)]
pub struct BerReader<'a, R> {
    decoder: &'a BerDecoder,
    source: Source<R>,
    context: Context,
    /// Records read, with skipped ones.
    records: u64,
    rows: u64,
    started: bool,
    /// The bytes of the current record.
    record: Vec<u8>,
    /// Records that [`BerReader::next_chunk_of_one_type`] has read and not returned.
    waiting: Option<Column>,
}

impl<R: Read> BerReader<'_, R> {
    /// The next `rows` records at most (0 = all), as the columns of
    /// [`BerDecoder::schema`]. `None` at the end. An input without records gives one
    /// chunk without rows.
    ///
    /// # Errors
    ///
    /// [`HeliumError::Format`] if the input cannot be read or does not match the type.
    /// The reader cannot be used after an error.
    pub fn next_chunk(&mut self, rows: usize) -> Result<Option<Vec<LogicalColumn>>> {
        let mut column = Column::new(&self.decoder.root, false);
        let mut count = 0usize;
        while (rows == 0 || count < rows) && self.read_known(&mut column)? {
            count += 1;
        }
        if count == 0 && self.started {
            return Ok(None);
        }
        self.started = true;
        Ok(Some(columns(&self.decoder.root, column)))
    }

    /// The next `rows` records at most (0 = all) of one kind, for a type that is a
    /// `CHOICE`: the index of the kind in [`BerDecoder::record_types`], and the columns of
    /// its schema. `None` at the end.
    ///
    /// Records of a kind keep their order. A chunk comes when it is full, so chunks with
    /// fewer rows come only at the end. Do not use it together with
    /// [`BerReader::next_chunk`].
    ///
    /// # Errors
    ///
    /// As for [`BerReader::next_chunk`], and [`HeliumError::Schema`] if the type is not a
    /// `CHOICE`.
    pub fn next_chunk_of_one_type(
        &mut self,
        rows: usize,
    ) -> Result<Option<(usize, Vec<LogicalColumn>)>> {
        let PlanKind::Choice(plans) = &self.decoder.root.kind else {
            return Err(schema_error(&self.decoder.name, "the type is not a CHOICE"));
        };
        let mut all = self
            .waiting
            .take()
            .unwrap_or_else(|| Column::new(&self.decoder.root, false));
        let full = loop {
            let known = self.read_known(&mut all)?;
            let Data::Choice { tags, fields } = &mut all.data else {
                break None;
            };
            if !known {
                break fields.iter().position(|f| f.rows() > 0);
            }
            let kind = tags.pop().map(usize::from);
            let is_full = |kind: &usize| fields.get(*kind).is_some_and(|f| f.rows() == rows);
            if let Some(kind) = kind.filter(is_full) {
                break Some(kind);
            }
        };
        let mut chunk = None;
        if let (Some(kind), Data::Choice { fields, .. }) = (full, &mut all.data)
            && let (Some(plan), Some(field)) = (plans.get(kind), fields.get_mut(kind))
        {
            let mut column = std::mem::replace(field, Column::new(&plan.plan, plan.nullable));
            if matches!(plan.plan.kind, PlanKind::Struct(_)) {
                // Only alternatives without components can be unknown inside.
                column.present = None;
            }
            chunk = Some((kind, columns(&plan.plan, column)));
        }
        self.waiting = Some(all);
        Ok(chunk)
    }

    /// Append the next record that is not skipped. Returns false at the end.
    fn read_known(&mut self, column: &mut Column) -> Result<bool> {
        loop {
            let start = self.source.position;
            self.record.clear();
            let found = self
                .source
                .read_record(&mut self.record)
                .map_err(|reason| self.error(start, &reason))?;
            if !found {
                break;
            }
            // Zero bytes before the record are not part of it.
            let start = self.source.position - self.record.len() as u64;
            let known = self
                .context
                .record(&self.decoder.root, &self.record, column)
                .map_err(|reason| self.error(start, &reason))?;
            self.records += 1;
            if known {
                self.rows += 1;
                return Ok(true);
            }
        }
        if self.records > 0 && self.rows == 0 {
            return Err(HeliumError::Format(format!(
                "none of the {} records is a {}",
                self.records, self.decoder.name
            )));
        }
        Ok(false)
    }

    /// Where the values that were left out belong, their tag, and their number. Empty
    /// without [`BerDecoder::skip_unknown`].
    pub fn skipped(&self) -> &BTreeMap<String, u64> {
        &self.context.skipped
    }

    /// What the headers of TS 32.297 say about records that are missing: a number that
    /// differs from the records in the file, or records that were lost before. Complete
    /// after the last chunk.
    pub fn warnings(&self) -> &[String] {
        &self.source.warnings
    }

    fn error(&self, start: u64, reason: &str) -> HeliumError {
        HeliumError::Format(format!(
            "record {} at byte {start}, {}: {reason}",
            self.records + 1,
            self.context.path.join(".")
        ))
    }
}

/// The columns of a schema for `plan`.
fn columns(plan: &Plan, column: Column) -> Vec<LogicalColumn> {
    match (&plan.kind, column.finish(plan)) {
        (PlanKind::Struct(_), LogicalColumn::Struct { fields }) => {
            fields.into_iter().map(|(_, column)| column).collect()
        }
        (_, column) => vec![column],
    }
}

// ---------------------------------------------------------------------------
// Tags, lengths and contents
// ---------------------------------------------------------------------------

/// A reason without its place, which is added by [`BerReader::error`].
pub(super) type Decoded<T> = std::result::Result<T, String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Tag {
    class: Class,
    number: u32,
}

impl std::fmt::Display for Tag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.class {
            Class::Universal => write!(f, "[UNIVERSAL {}]", self.number),
            Class::Application => write!(f, "[APPLICATION {}]", self.number),
            Class::Context => write!(f, "[{}]", self.number),
            Class::Private => write!(f, "[PRIVATE {}]", self.number),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Header {
    tag: Tag,
    constructed: bool,
    /// `None` if the value ends with an end mark instead.
    pub(super) len: Option<u64>,
}

impl Header {
    /// Read a header with a function that gives the next byte.
    pub(super) fn read(mut next: impl FnMut() -> Decoded<u8>) -> Decoded<Self> {
        let first = next()?;
        let class = match first >> 6 {
            0 => Class::Universal,
            1 => Class::Application,
            2 => Class::Context,
            _ => Class::Private,
        };
        let mut number = u32::from(first & 0x1F);
        if number == 0x1F {
            number = 0;
            loop {
                let byte = next()?;
                if number > u32::MAX >> 7 {
                    return Err("a tag has a number that is too large".into());
                }
                number = number << 7 | u32::from(byte & 0x7F);
                if byte & 0x80 == 0 {
                    break;
                }
            }
        }
        let constructed = first & 0x20 != 0;
        let len = match next()? {
            0x80 if constructed => None,
            0x80 => return Err("a value without parts has no length".into()),
            0xFF => return Err("a length is not valid".into()),
            short @ ..0x80 => Some(u64::from(short)),
            long => {
                let mut len = 0u64;
                for _ in 0..long & 0x7F {
                    if len > u64::MAX >> 8 {
                        return Err("a length is too large".into());
                    }
                    len = len << 8 | u64::from(next()?);
                }
                Some(len)
            }
        };
        Ok(Self {
            tag: Tag { class, number },
            constructed,
            len,
        })
    }

    /// Two zero bytes, which end a value without length.
    fn is_end(&self) -> bool {
        let tag = Tag {
            class: Class::Universal,
            number: 0,
        };
        self.tag == tag && !self.constructed && self.len == Some(0)
    }
}

/// Finds the end of a value without length.
pub(super) struct Open(usize);

impl Default for Open {
    fn default() -> Self {
        Self(1)
    }
}

impl Open {
    /// Take the next header. Returns the bytes to skip after it, or `None` at the end.
    pub(super) fn next(&mut self, header: &Header) -> Option<u64> {
        if header.is_end() {
            self.0 -= 1;
        } else if header.len.is_none() {
            self.0 += 1;
        }
        (self.0 > 0).then_some(header.len.unwrap_or(0))
    }
}

/// An encoded value.
#[derive(Debug, Clone, Copy)]
pub(super) struct Value<'a> {
    tag: Tag,
    constructed: bool,
    content: &'a [u8],
    /// With its tag and length.
    whole: &'a [u8],
}

/// The values in a buffer, one after the other.
pub(super) struct Values<'a> {
    pub(super) rest: &'a [u8],
}

impl<'a> Values<'a> {
    fn header(&mut self) -> Decoded<Header> {
        Header::read(|| {
            let (first, rest) = self.rest.split_first().ok_or("a value is cut off")?;
            self.rest = rest;
            Ok(*first)
        })
    }

    fn take(&mut self, len: u64) -> Decoded<&'a [u8]> {
        let (taken, rest) = usize::try_from(len)
            .ok()
            .and_then(|len| self.rest.split_at_checked(len))
            .ok_or("a value is longer than what contains it")?;
        self.rest = rest;
        Ok(taken)
    }

    pub(super) fn next(&mut self) -> Decoded<Option<Value<'a>>> {
        if self.rest.is_empty() {
            return Ok(None);
        }
        let start = self.rest;
        let header = self.header()?;
        let content = match header.len {
            Some(len) => self.take(len)?,
            None => {
                let content = self.rest;
                let mut open = Open::default();
                loop {
                    let before = self.rest.len();
                    let inner = self.header()?;
                    match open.next(&inner) {
                        Some(len) => {
                            self.take(len)?;
                        }
                        None => break content.get(..content.len() - before).unwrap_or(&[]),
                    }
                }
            }
        };
        Ok(Some(Value {
            tag: header.tag,
            constructed: header.constructed,
            content,
            whole: start.get(..start.len() - self.rest.len()).unwrap_or(&[]),
        }))
    }
}

impl<'a> Value<'a> {
    fn parts(&self) -> Decoded<Values<'a>> {
        if self.constructed {
            Ok(Values { rest: self.content })
        } else {
            Err(format!("{} should have parts", self.tag))
        }
    }

    /// The value inside an explicit tag.
    fn inner(&self) -> Decoded<Value<'a>> {
        let mut parts = self.parts()?;
        match (parts.next()?, parts.rest) {
            (Some(value), []) => Ok(value),
            _ => Err(format!("{} should have one part", self.tag)),
        }
    }

    fn primitive(&self) -> Decoded<&'a [u8]> {
        if self.constructed {
            Err(format!("{} should not have parts", self.tag))
        } else {
            Ok(self.content)
        }
    }
}

// ---------------------------------------------------------------------------
// What to expect
// ---------------------------------------------------------------------------

/// A type, prepared for decoding.
#[derive(Debug)]
struct Plan {
    /// Tags around the value; each has the next one as its only part.
    outer: Vec<Tag>,
    /// The tag of the value itself. `None` for `Choice` and `Any`.
    own: Option<Tag>,
    kind: PlanKind,
}

#[derive(Debug)]
enum PlanKind {
    Bool,
    Null,
    I64,
    U64,
    Real,
    Text(u32),
    /// The content as it is.
    Content,
    /// The content, which can be split in parts.
    Octets,
    Bits,
    /// With the name of the type.
    Known(Known, String),
    /// The whole value with its tag.
    Any,
    Struct(Vec<PlanField>),
    Choice(Vec<PlanField>),
    List(Box<Plan>),
}

#[derive(Debug)]
struct PlanField {
    name: String,
    plan: Plan,
    nullable: bool,
    /// The tags its values can start with. `None` is any tag.
    starts: Option<Vec<Tag>>,
}

impl Plan {
    fn new(name: &str, node: &Node) -> Result<Self> {
        let mut outer = node
            .tags
            .iter()
            .map(|tag| Tag::new(name, *tag))
            .collect::<Result<Vec<_>>>()?;
        let own = match node.kind {
            NodeKind::Choice(_) | NodeKind::Open => None,
            _ => outer.pop(),
        };
        let kind = match &node.kind {
            NodeKind::Bool => PlanKind::Bool,
            NodeKind::Null => PlanKind::Null,
            NodeKind::I64 => PlanKind::I64,
            NodeKind::U64 => PlanKind::U64,
            NodeKind::BigInteger => PlanKind::Content,
            NodeKind::Real => PlanKind::Real,
            NodeKind::Text(tag) => PlanKind::Text(*tag),
            NodeKind::Bytes(3) => PlanKind::Bits,
            // EXTERNAL and similar types are structures of their own.
            NodeKind::Bytes(8 | 11 | 29) => PlanKind::Content,
            NodeKind::Bytes(_) => PlanKind::Octets,
            NodeKind::Known(known, name) => PlanKind::Known(*known, name.clone()),
            NodeKind::Open => PlanKind::Any,
            NodeKind::Struct(fields) if fields.is_empty() => PlanKind::Content,
            NodeKind::Struct(fields) => PlanKind::Struct(PlanField::all(fields)?),
            NodeKind::Choice(fields) => PlanKind::Choice(PlanField::all(fields)?),
            NodeKind::List(inner) => PlanKind::List(Box::new(Plan::new(name, inner)?)),
        };
        Ok(Self { outer, own, kind })
    }

    /// The tags its values can start with. `None` is any tag.
    fn starts(&self) -> Option<Vec<Tag>> {
        if let Some(tag) = self.outer.first().or(self.own.as_ref()) {
            return Some(vec![*tag]);
        }
        match &self.kind {
            PlanKind::Choice(fields) => {
                let mut all = Vec::new();
                for field in fields {
                    all.extend(field.starts.as_ref()?);
                }
                Some(all)
            }
            _ => None,
        }
    }
}

impl PlanField {
    fn all(fields: &[NodeField]) -> Result<Vec<Self>> {
        fields
            .iter()
            .map(|field| {
                let plan = Plan::new(&field.name, &field.node)?;
                Ok(Self {
                    name: field.name.clone(),
                    nullable: field.nullable,
                    starts: plan.starts(),
                    plan,
                })
            })
            .collect()
    }

    fn accepts(&self, tag: Tag) -> bool {
        self.starts.as_ref().is_none_or(|tags| tags.contains(&tag))
    }
}

impl Tag {
    fn new(name: &str, tag: ModuleTag) -> Result<Self> {
        let number = tag.number.ok_or_else(|| {
            schema_error(name, "a tag must have a number; names are not supported")
        })?;
        Ok(Self {
            class: tag.class,
            number,
        })
    }
}

// ---------------------------------------------------------------------------
// Columns under construction
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Column {
    /// For nullable columns.
    present: Option<Vec<bool>>,
    data: Data,
}

#[derive(Debug)]
enum Data {
    Bool(Vec<bool>),
    I64(Vec<i64>),
    U64(Vec<u64>),
    F64(Vec<f64>),
    Text(Vec<String>),
    Bytes(Vec<Vec<u8>>),
    Known(KnownValues),
    Struct {
        rows: usize,
        fields: Vec<Column>,
    },
    Choice {
        tags: Vec<u8>,
        fields: Vec<Column>,
    },
    List {
        offsets: Vec<u32>,
        items: Box<Column>,
    },
}

impl Column {
    fn new(plan: &Plan, nullable: bool) -> Self {
        let columns = |fields: &[PlanField]| {
            fields
                .iter()
                .map(|f| Column::new(&f.plan, f.nullable))
                .collect()
        };
        Self {
            present: nullable.then(Vec::new),
            data: match &plan.kind {
                PlanKind::Bool | PlanKind::Null => Data::Bool(Vec::new()),
                PlanKind::I64 => Data::I64(Vec::new()),
                PlanKind::U64 => Data::U64(Vec::new()),
                PlanKind::Real => Data::F64(Vec::new()),
                PlanKind::Text(_) => Data::Text(Vec::new()),
                PlanKind::Content | PlanKind::Octets | PlanKind::Bits | PlanKind::Any => {
                    Data::Bytes(Vec::new())
                }
                PlanKind::Known(known, _) => Data::Known(KnownValues::new(*known)),
                PlanKind::Struct(fields) => Data::Struct {
                    rows: 0,
                    fields: columns(fields),
                },
                PlanKind::Choice(fields) => Data::Choice {
                    tags: Vec::new(),
                    fields: columns(fields),
                },
                PlanKind::List(inner) => Data::List {
                    offsets: vec![0],
                    items: Box::new(Column::new(inner, false)),
                },
            },
        }
    }

    fn rows(&self) -> usize {
        if let Some(present) = &self.present {
            return present.len();
        }
        match &self.data {
            Data::Bool(v) => v.len(),
            Data::I64(v) => v.len(),
            Data::U64(v) => v.len(),
            Data::F64(v) => v.len(),
            Data::Text(v) => v.len(),
            Data::Bytes(v) => v.len(),
            Data::Known(v) => v.rows(),
            Data::Struct { rows, .. } => *rows,
            Data::Choice { tags, .. } => tags.len(),
            Data::List { offsets, .. } => offsets.len() - 1,
        }
    }

    fn finish(self, plan: &Plan) -> LogicalColumn {
        let named = |fields: &[PlanField], columns: Vec<Column>| {
            fields
                .iter()
                .zip(columns)
                .map(|(f, c)| (f.name.clone(), c.finish(&f.plan)))
                .collect()
        };
        let column = match (self.data, &plan.kind) {
            (Data::Bool(v), _) => LogicalColumn::Bool(v),
            (Data::I64(v), _) => LogicalColumn::Primitive(ColumnData::I64(v)),
            (Data::U64(v), _) => LogicalColumn::Primitive(ColumnData::U64(v)),
            (Data::F64(v), _) => LogicalColumn::Primitive(ColumnData::F64(v)),
            (Data::Text(v), _) => LogicalColumn::Utf8(v),
            (Data::Bytes(v), _) => LogicalColumn::Binary(v),
            (Data::Known(v), _) => {
                let mut parts = v.finish();
                match (parts.len(), parts.pop()) {
                    (1, Some((_, only))) => only,
                    (_, last) => LogicalColumn::Struct {
                        fields: parts
                            .into_iter()
                            .chain(last)
                            .map(|(name, column)| (name.to_string(), column))
                            .collect(),
                    },
                }
            }
            (Data::Struct { fields, .. }, PlanKind::Struct(plans)) => LogicalColumn::Struct {
                fields: plans
                    .iter()
                    .zip(fields)
                    .flat_map(|(plan, column)| column.finish_component(plan))
                    .collect(),
            },
            (Data::Struct { .. }, _) => LogicalColumn::Struct { fields: Vec::new() },
            (Data::Choice { tags, fields }, kind) => LogicalColumn::Union {
                tags,
                variants: match kind {
                    PlanKind::Choice(plans) => named(plans, fields),
                    _ => Vec::new(),
                },
            },
            (Data::List { offsets, items }, kind) => LogicalColumn::List {
                offsets,
                values: Box::new(items.finish(match kind {
                    PlanKind::List(inner) => inner,
                    _ => plan,
                })),
            },
        };
        optional(self.present, column)
    }

    /// The columns for a component of a `SEQUENCE` or `SET`, as in `NodeField::columns`.
    fn finish_component(self, field: &PlanField) -> Vec<(String, LogicalColumn)> {
        match self.data {
            Data::Known(values) => values
                .finish()
                .into_iter()
                .enumerate()
                .map(|(i, (part, column))| {
                    let name = part_name(&field.name, i, part);
                    (name, optional(self.present.clone(), column))
                })
                .collect(),
            _ => vec![(field.name.clone(), self.finish(&field.plan))],
        }
    }
}

/// `column` holds the values of the rows that are `present`.
fn optional(present: Option<Vec<bool>>, column: LogicalColumn) -> LogicalColumn {
    let Some(mut present) = present else {
        return column;
    };
    match column {
        // One flag for both is enough.
        LogicalColumn::Nullable {
            present: inner,
            value,
        } => {
            let mut inner = inner.into_iter();
            for flag in &mut present {
                *flag = *flag && inner.next().unwrap_or(false);
            }
            LogicalColumn::Nullable { present, value }
        }
        column => LogicalColumn::Nullable {
            present,
            value: Box::new(column),
        },
    }
}

// ---------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Context {
    skip_unknown: bool,
    /// The names of the components being decoded. Stays as it is after an error.
    path: Vec<String>,
    skipped: BTreeMap<String, u64>,
}

impl Context {
    /// Decode a record. Returns false if it was skipped.
    fn record(&mut self, root: &Plan, record: &[u8], column: &mut Column) -> Decoded<bool> {
        let Some(value) = (Values { rest: record }).next()? else {
            return Ok(false);
        };
        if root.starts().is_some_and(|tags| !tags.contains(&value.tag)) {
            self.unknown(value.tag)?;
            return Ok(false);
        }
        self.decode(root, value, column)
    }

    /// A tag that the type does not have.
    fn unknown(&mut self, tag: Tag) -> Decoded<()> {
        if !self.skip_unknown {
            return Err(format!("the type does not define the tag {tag}"));
        }
        let place = format!("{} {tag}", self.path.join("."));
        *self.skipped.entry(place).or_default() += 1;
        Ok(())
    }

    fn field(&mut self, field: &PlanField, value: Value<'_>, column: &mut Column) -> Decoded<bool> {
        self.path.push(field.name.clone());
        let known = self.decode(&field.plan, value, column)?;
        self.path.pop();
        Ok(known)
    }

    /// Append a value to its column. Returns false, and appends nothing, if the value
    /// is an unknown alternative and the column cannot hold a null instead.
    fn decode(&mut self, plan: &Plan, value: Value<'_>, column: &mut Column) -> Decoded<bool> {
        let known = self.decode_present(plan, value, &mut column.data)?;
        Ok(match &mut column.present {
            Some(present) => {
                present.push(known);
                true
            }
            None => known,
        })
    }

    fn decode_present(
        &mut self,
        plan: &Plan,
        mut value: Value<'_>,
        data: &mut Data,
    ) -> Decoded<bool> {
        for tag in &plan.outer {
            value.check_tag(*tag)?;
            value = value.inner()?;
        }
        if let Some(tag) = plan.own {
            value.check_tag(tag)?;
        }
        match (&plan.kind, data) {
            (PlanKind::Struct(plans), Data::Struct { rows, fields }) => {
                self.decode_struct(plans, value, *rows, fields)?;
                *rows += 1;
            }
            (PlanKind::Choice(plans), Data::Choice { tags, fields }) => {
                let found = plans
                    .iter()
                    .zip(fields)
                    .enumerate()
                    .find(|(_, (plan, _))| plan.accepts(value.tag));
                let Some((index, (plan, column))) = found else {
                    self.unknown(value.tag)?;
                    return Ok(false);
                };
                if !self.field(plan, value, column)? {
                    return Ok(false);
                }
                tags.push(u8::try_from(index).map_err(|_| "too many alternatives")?);
            }
            (PlanKind::List(inner), Data::List { offsets, items }) => {
                let mut parts = value.parts()?;
                while let Some(item) = parts.next()? {
                    self.decode(inner, item, items)?;
                }
                offsets.push(u32::try_from(items.rows()).map_err(
                    |_| "too many list elements; read fewer records at a time (--stripe-rows)",
                )?);
            }
            (PlanKind::Bool, Data::Bool(out)) => match value.primitive()? {
                [byte] => out.push(*byte != 0),
                _ => return Err("a BOOLEAN must have one byte".into()),
            },
            (PlanKind::Null, Data::Bool(out)) => match value.primitive()? {
                [] => out.push(true),
                _ => return Err("a NULL must be empty".into()),
            },
            (PlanKind::I64, Data::I64(out)) => out.push(integer(value.primitive()?)?),
            (PlanKind::U64, Data::U64(out)) => out.push(integer(value.primitive()?)?),
            (PlanKind::Real, Data::F64(out)) => out.push(real(value.primitive()?)?),
            (PlanKind::Text(tag), Data::Text(out)) => out.push(text(*tag, value)?),
            (PlanKind::Content, Data::Bytes(out)) => out.push(value.content.to_vec()),
            (PlanKind::Any, Data::Bytes(out)) => out.push(value.whole.to_vec()),
            (PlanKind::Octets, Data::Bytes(out)) => {
                let mut bytes = Vec::new();
                octets(value, &mut bytes, 0)?;
                out.push(bytes);
            }
            (PlanKind::Known(_, name), Data::Known(out)) => {
                let mut bytes = Vec::new();
                octets(value, &mut bytes, 0)?;
                out.push(&bytes).map_err(|reason| {
                    format!("not a valid {name}: {reason}; --raw {name} keeps the bytes")
                })?;
            }
            (PlanKind::Bits, Data::Bytes(out)) => {
                let mut bits = vec![0];
                bit_string(value, &mut bits, 0)?;
                out.push(bits);
            }
            _ => return Err("internal error: the column has another type".into()),
        }
        Ok(true)
    }

    /// Append the components of a value; `rows` is the length of the columns before.
    fn decode_struct(
        &mut self,
        plans: &[PlanField],
        value: Value<'_>,
        rows: usize,
        fields: &mut [Column],
    ) -> Decoded<()> {
        let mut parts = value.parts()?;
        // Values usually come in the order of the module. In a SEQUENCE the position
        // can be what tells two components apart; in a SET any order is allowed.
        let mut next = 0;
        while let Some(part) = parts.next()? {
            let found = (next..plans.len()).chain(0..next).find(|&i| {
                plans.get(i).is_some_and(|p| p.accepts(part.tag))
                    && fields.get(i).is_some_and(|f| f.rows() == rows)
            });
            let Some((i, plan, column)) =
                found.and_then(|i| Some((i, plans.get(i)?, fields.get_mut(i)?)))
            else {
                if let Some(plan) = plans.iter().find(|p| p.accepts(part.tag)) {
                    self.path.push(plan.name.clone());
                    return Err("the component appears twice".into());
                }
                self.unknown(part.tag)?;
                continue;
            };
            next = i + 1;
            if !self.field(plan, part, column)? {
                self.path.push(plan.name.clone());
                return Err(
                    "a component that cannot be left out holds an unknown alternative".into(),
                );
            }
        }
        for (plan, column) in plans.iter().zip(fields) {
            if column.rows() > rows {
                continue;
            }
            match (&mut column.present, &mut column.data) {
                (Some(present), _) => present.push(false),
                (None, Data::Bool(values)) if matches!(plan.plan.kind, PlanKind::Null) => {
                    values.push(false);
                }
                _ => {
                    self.path.push(plan.name.clone());
                    return Err("the component is missing and is not OPTIONAL".into());
                }
            }
        }
        Ok(())
    }
}

impl Value<'_> {
    fn check_tag(&self, tag: Tag) -> Decoded<()> {
        if self.tag == tag {
            Ok(())
        } else {
            Err(format!("expected the tag {tag} and found {}", self.tag))
        }
    }
}

// ---------------------------------------------------------------------------
// Simple values
// ---------------------------------------------------------------------------

/// The bytes of a string, joined if it is split.
fn octets(value: Value<'_>, out: &mut Vec<u8>, depth: usize) -> Decoded<()> {
    if !value.constructed {
        out.extend_from_slice(value.content);
        return Ok(());
    }
    let mut parts = string_parts(value, depth)?;
    while let Some(part) = parts.next()? {
        // The parts are OCTET STRINGs, but some encoders repeat the type of the string.
        let string = matches!(part.tag.number, 4 | 12 | 18..=30);
        if part.tag.class != Class::Universal || !string {
            return Err(format!("a string has a part with the tag {}", part.tag));
        }
        octets(part, out, depth + 1)?;
    }
    Ok(())
}

/// The bits of a string, joined if it is split. The first byte is the number of unused
/// bits in the last one.
fn bit_string(value: Value<'_>, out: &mut Vec<u8>, depth: usize) -> Decoded<()> {
    if value.constructed {
        let mut parts = string_parts(value, depth)?;
        while let Some(part) = parts.next()? {
            part.check_tag(Tag {
                class: Class::Universal,
                number: 3,
            })?;
            bit_string(part, out, depth + 1)?;
        }
        return Ok(());
    }
    match (value.content, out.first_mut()) {
        ([unused @ 0..=7, bits @ ..], Some(last)) if *unused == 0 || !bits.is_empty() => {
            if *last != 0 {
                return Err("only the last part of a BIT STRING can have unused bits".into());
            }
            *last = *unused;
            out.extend_from_slice(bits);
            Ok(())
        }
        _ => Err("a BIT STRING is not valid".into()),
    }
}

fn string_parts(value: Value<'_>, depth: usize) -> Decoded<Values<'_>> {
    if depth >= MAX_STRING_DEPTH {
        return Err("a string is split too often".into());
    }
    value.parts()
}

/// An `INTEGER` or `ENUMERATED`: two's complement, highest byte first.
fn integer<T: TryFrom<i128>>(content: &[u8]) -> Decoded<T> {
    let first = content.first().ok_or("a number has no bytes")?;
    let sign: u8 = if first & 0x80 == 0 { 0 } else { 0xFF };
    let start = content
        .iter()
        .position(|b| *b != sign)
        .unwrap_or(content.len());
    let digits = content.get(start..).unwrap_or(&[]);
    let number = (digits.len() <= 8).then(|| {
        digits
            .iter()
            .fold(if sign == 0 { 0 } else { -1 }, |n: i128, b| {
                n << 8 | i128::from(*b)
            })
    });
    number
        .and_then(|n| T::try_from(n).ok())
        .ok_or_else(|| "a number does not fit in 64 bits".into())
}

fn real(content: &[u8]) -> Decoded<f64> {
    let Some((first, rest)) = content.split_first() else {
        return Ok(0.0);
    };
    let invalid = || "a REAL is not valid".to_string();
    match first {
        // Binary: sign, base, scale and length of the exponent.
        0x80.. => {
            let (exponent, mantissa) = match first & 3 {
                3 => rest
                    .split_first()
                    .and_then(|(len, rest)| rest.split_at_checked(usize::from(*len))),
                len => rest.split_at_checked(usize::from(len) + 1),
            }
            .ok_or_else(invalid)?;
            let bits = match first >> 4 & 3 {
                0 => 1,
                1 => 3,
                2 => 4,
                _ => return Err(invalid()),
            };
            // Far outside of what a float can hold in any case.
            let exponent = integer::<i64>(exponent)?.clamp(-100_000, 100_000);
            let mut exponent = exponent * bits + i64::from(first >> 2 & 3);
            let mut number = mantissa
                .iter()
                .fold(0.0, |n: f64, b| n * 256.0 + f64::from(*b));
            // 2^exponent alone can be outside of the range.
            while exponent != 0 && number != 0.0 && number.is_finite() {
                let step = exponent.clamp(-1000, 1000);
                number *= 2f64.powi(step as i32);
                exponent -= step;
            }
            Ok(if first & 0x40 == 0 { number } else { -number })
        }
        0x40 => Ok(f64::INFINITY),
        0x41 => Ok(f64::NEG_INFINITY),
        0x42 => Ok(f64::NAN),
        0x43 => Ok(-0.0),
        // Decimal, as text.
        0..=3 => std::str::from_utf8(rest)
            .ok()
            .and_then(|text| text.trim().replace(',', ".").parse().ok())
            .ok_or_else(invalid),
        _ => Err(invalid()),
    }
}

/// The text of a value; `tag` is the universal tag of its type.
fn text(tag: u32, value: Value<'_>) -> Decoded<String> {
    if let 6 | 13 = tag {
        return object_identifier(value.primitive()?, tag == 13);
    }
    let mut bytes = Vec::new();
    octets(value, &mut bytes, 0)?;
    let text = match tag {
        28 if bytes.len() % 4 == 0 => bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| c.iter().fold(0, |n, b| n << 8 | u32::from(*b)))
            .map(char::from_u32)
            .collect(),
        30 if bytes.len() % 2 == 0 => {
            let units = bytes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| c.iter().fold(0, |n, b| n << 8 | u16::from(*b)));
            char::decode_utf16(units)
                .collect::<std::result::Result<_, _>>()
                .ok()
        }
        28 | 30 => None,
        _ => String::from_utf8(bytes).ok(),
    };
    text.ok_or_else(|| {
        "a string is not valid text; declare it as OCTET STRING in the module to keep its bytes"
            .into()
    })
}

/// Numbers with 7 bits per byte. The first one holds two numbers, unless `relative`.
fn object_identifier(content: &[u8], relative: bool) -> Decoded<String> {
    let mut numbers = Vec::new();
    let mut number = 0u128;
    let mut complete = true;
    for byte in content {
        if number > u128::MAX >> 7 {
            return Err("an OBJECT IDENTIFIER has a number that is too large".into());
        }
        number = number << 7 | u128::from(byte & 0x7F);
        complete = byte & 0x80 == 0;
        if complete {
            if numbers.is_empty() && !relative {
                let first = (number / 40).min(2);
                numbers.push(first.to_string());
                number -= first * 40;
            }
            numbers.push(number.to_string());
            number = 0;
        }
    }
    if complete && !numbers.is_empty() {
        Ok(numbers.join("."))
    } else {
        Err("an OBJECT IDENTIFIER is cut off".into())
    }
}
