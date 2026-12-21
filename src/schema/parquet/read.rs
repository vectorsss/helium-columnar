//! Parquet file → Helium columns.

use std::fs::File;
use std::path::Path;

use parquet::column::page::{Page, PageMetadata, PageReader};
use parquet::column::reader::{ColumnReader, get_column_reader};
use parquet::data_type::{ByteArray, FixedLenByteArray, Int96};
use parquet::file::reader::{FileReader, SerializedFileReader};

use crate::{
    ColumnData, DataType, HeliumError, I256, LogicalColumn, LogicalType, Result, Schema, f16,
};

use super::{pq_error, schema_from_parquet_schema};

/// Reads a Parquet file in chunks of rows, for all the types that
/// [`schema_from_parquet`](super::schema_from_parquet) maps.
pub struct ParquetReader {
    file: SerializedFileReader<File>,
    schema: Schema,
    /// Schema positions of the selected columns.
    selected: Vec<usize>,
    /// The Parquet columns of the selected columns, in order.
    leaves: Vec<Leaf>,
    next_group: usize,
    rows_left_in_group: usize,
    any_chunk: bool,
}

/// Some rows of a Parquet file.
pub struct ParquetChunk {
    /// The number of rows, also when no column is selected.
    pub rows: usize,
    /// The selected columns, in the order of the selection.
    pub columns: Vec<LogicalColumn>,
}

impl ParquetReader {
    /// Open a file, with all its columns selected.
    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path).map_err(HeliumError::Io)?;
        let file = SerializedFileReader::new(file).map_err(|e| pq_error("open", e))?;
        let schema = schema_from_parquet_schema(file.metadata().file_metadata().schema())?;
        let mut reader = Self {
            file,
            selected: Vec::new(),
            leaves: Vec::new(),
            next_group: 0,
            rows_left_in_group: 0,
            any_chunk: false,
            schema,
        };
        reader.select((0..reader.schema.columns.len()).collect())?;
        Ok(reader)
    }

    /// The schema of the whole file.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Read only the columns at these positions in the schema. Call it before
    /// the first chunk.
    pub fn select(&mut self, columns: Vec<usize>) -> Result<()> {
        let mut leaves_of_columns = Vec::with_capacity(self.schema.columns.len());
        let mut index = 0;
        for spec in &self.schema.columns {
            let mut leaves = Vec::new();
            add_leaves(&spec.logical_type, 0, 0, &mut index, &mut leaves);
            leaves_of_columns.push(leaves);
        }
        let descriptor = self.file.metadata().file_metadata().schema_descr();
        let same = index == descriptor.num_columns()
            && leaves_of_columns.iter().flatten().all(|leaf| {
                let column = descriptor.column(leaf.index);
                (leaf.max_def, leaf.max_rep) == (column.max_def_level(), column.max_rep_level())
            });
        if !same {
            return Err(HeliumError::Format(
                "unsupported nesting in the Parquet schema".into(),
            ));
        }
        self.leaves.clear();
        for &column in &columns {
            let leaves = leaves_of_columns.get_mut(column).map(std::mem::take);
            self.leaves.extend(leaves.ok_or_else(|| {
                HeliumError::Format(format!("no column {column} in the Parquet file"))
            })?);
        }
        self.selected = columns;
        Ok(())
    }

    /// The next rows, at most `max_rows`; `None` after the last ones. A file
    /// without rows gives one empty chunk.
    pub fn next_chunk(&mut self, max_rows: usize) -> Result<Option<ParquetChunk>> {
        let mut rows = 0;
        while rows < max_rows {
            if self.rows_left_in_group == 0 && !self.open_next_group()? {
                break;
            }
            let take = self.rows_left_in_group.min(max_rows - rows);
            for leaf in &mut self.leaves {
                leaf.read(take)?;
            }
            self.rows_left_in_group -= take;
            rows += take;
        }
        if rows == 0 && self.any_chunk {
            return Ok(None);
        }
        self.any_chunk = true;
        let mut leaves = self.leaves.iter_mut();
        let columns = self
            .selected
            .iter()
            .map(|&column| {
                let spec = &self.schema.columns[column];
                assemble(&spec.logical_type, rows, 0, 0, &mut leaves).map_err(|e| match e {
                    HeliumError::Format(message) => {
                        HeliumError::Format(format!("column '{}': {message}", spec.name))
                    }
                    other => other,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Some(ParquetChunk { rows, columns }))
    }

    fn open_next_group(&mut self) -> Result<bool> {
        if self.next_group == self.file.num_row_groups() {
            return Ok(false);
        }
        let group = self
            .file
            .get_row_group(self.next_group)
            .map_err(|e| pq_error("row group", e))?;
        for leaf in &mut self.leaves {
            let pages = group
                .get_column_page_reader(leaf.index)
                .map_err(|e| pq_error("column", e))?;
            let column = group.metadata().schema_descr().column(leaf.index);
            leaf.reader = Some(get_column_reader(column, Box::new(NonEmptyPages(pages))));
        }
        self.rows_left_in_group = usize::try_from(group.metadata().num_rows())
            .map_err(|_| HeliumError::Format("negative row count in the Parquet file".into()))?;
        self.next_group += 1;
        Ok(true)
    }
}

/// Leaves out pages without values. pyarrow writes some, and the parquet crate
/// takes them for the end of the column.
struct NonEmptyPages(Box<dyn PageReader>);

impl NonEmptyPages {
    fn skip_empty(&mut self) -> parquet::errors::Result<Option<PageMetadata>> {
        while let Some(page) = self.0.peek_next_page()? {
            if page.is_dict || page.num_levels != Some(0) {
                return Ok(Some(page));
            }
            self.0.skip_next_page()?;
        }
        Ok(None)
    }
}

impl PageReader for NonEmptyPages {
    fn get_next_page(&mut self) -> parquet::errors::Result<Option<Page>> {
        self.skip_empty()?;
        self.0.get_next_page()
    }

    fn peek_next_page(&mut self) -> parquet::errors::Result<Option<PageMetadata>> {
        self.skip_empty()
    }

    fn skip_next_page(&mut self) -> parquet::errors::Result<()> {
        self.skip_empty()?;
        self.0.skip_next_page()
    }
}

impl Iterator for NonEmptyPages {
    type Item = parquet::errors::Result<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

/// One Parquet column, and what has been read of it for the next chunk.
struct Leaf {
    index: usize,
    /// The levels of a value that is there; see [`assemble`].
    max_def: i16,
    max_rep: i16,
    reader: Option<ColumnReader>,
    def: Vec<i16>,
    rep: Vec<i16>,
    values: Values,
}

/// Values as Parquet stores them.
enum Values {
    None,
    Bool(Vec<bool>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    I96(Vec<Int96>),
    F32(Vec<f32>),
    F64(Vec<f64>),
    Bytes(Vec<ByteArray>),
    Fixed(Vec<FixedLenByteArray>),
}

/// The Parquet columns of a column of type `lt`, in file order.
fn add_leaves(lt: &LogicalType, def: i16, rep: i16, index: &mut usize, leaves: &mut Vec<Leaf>) {
    match lt {
        LogicalType::Nullable { inner } => add_leaves(inner, def + 1, rep, index, leaves),
        LogicalType::List { inner } => add_leaves(inner, def + 1, rep + 1, index, leaves),
        LogicalType::Map { key, value } => {
            add_leaves(key, def + 1, rep + 1, index, leaves);
            add_leaves(value, def + 1, rep + 1, index, leaves);
        }
        LogicalType::Struct { fields } => {
            for field in fields {
                add_leaves(&field.logical_type, def, rep, index, leaves);
            }
        }
        _ => {
            leaves.push(Leaf {
                index: *index,
                max_def: def,
                max_rep: rep,
                reader: None,
                def: Vec::new(),
                rep: Vec::new(),
                values: Values::None,
            });
            *index += 1;
        }
    }
}

impl Leaf {
    /// Read the next `rows` rows, which are all in the current row group.
    fn read(&mut self, rows: usize) -> Result<()> {
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| HeliumError::Format("no open Parquet row group".into()))?;
        macro_rules! read {
            ($reader:expr, $variant:ident) => {{
                if matches!(self.values, Values::None) {
                    self.values = Values::$variant(Vec::new());
                }
                let Values::$variant(values) = &mut self.values else {
                    return Err(damaged());
                };
                let mut read = 0;
                while read < rows {
                    let (records, ..) = $reader
                        .read_records(
                            rows - read,
                            Some(&mut self.def),
                            Some(&mut self.rep),
                            values,
                        )
                        .map_err(|e| pq_error("read", e))?;
                    if records == 0 {
                        return Err(damaged());
                    }
                    read += records;
                }
            }};
        }
        match reader {
            ColumnReader::BoolColumnReader(r) => read!(r, Bool),
            ColumnReader::Int32ColumnReader(r) => read!(r, I32),
            ColumnReader::Int64ColumnReader(r) => read!(r, I64),
            ColumnReader::Int96ColumnReader(r) => read!(r, I96),
            ColumnReader::FloatColumnReader(r) => read!(r, F32),
            ColumnReader::DoubleColumnReader(r) => read!(r, F64),
            ColumnReader::ByteArrayColumnReader(r) => read!(r, Bytes),
            ColumnReader::FixedLenByteArrayColumnReader(r) => read!(r, Fixed),
        }
        Ok(())
    }

    /// `(def, rep)` of every value, null and empty list.
    fn levels(&self) -> impl Iterator<Item = (i16, i16)> + '_ {
        // Without lists there are no `rep`s, and all of them are 0.
        let rep = self.rep.iter().copied().chain(std::iter::repeat(0));
        self.def.iter().copied().zip(rep)
    }
}

/// Put a column together from its Parquet columns, which `leaves` gives in
/// order.
///
/// Parquet stores a pair of numbers for each value and for each null or empty
/// list: `def` is how many of the nullable values and lists around it are
/// there, and `rep` is the depth of the list that it continues. `def` and `rep`
/// here are how many of them are around this column; `rows` is how many values
/// it must have.
fn assemble(
    lt: &LogicalType,
    rows: usize,
    def: i16,
    rep: i16,
    leaves: &mut std::slice::IterMut<'_, Leaf>,
) -> Result<LogicalColumn> {
    match lt {
        LogicalType::Nullable { inner } => {
            let present: Vec<bool> = leaves
                .as_slice()
                .first()
                .ok_or_else(damaged)?
                .levels()
                .filter(|&(d, r)| r <= rep && d >= def)
                .map(|(d, _)| d > def)
                .collect();
            if present.len() != rows {
                return Err(damaged());
            }
            let values = present.iter().filter(|&&p| p).count();
            Ok(LogicalColumn::Nullable {
                present,
                value: Box::new(assemble(inner, values, def + 1, rep, leaves)?),
            })
        }
        LogicalType::List { inner } => {
            let offsets = list_offsets(leaves.as_slice().first(), rows, def, rep)?;
            let items = offsets.last().map_or(0, |&n| n as usize);
            Ok(LogicalColumn::List {
                offsets,
                values: Box::new(assemble(inner, items, def + 1, rep + 1, leaves)?),
            })
        }
        LogicalType::Map { key, value } => {
            let offsets = list_offsets(leaves.as_slice().first(), rows, def, rep)?;
            let items = offsets.last().map_or(0, |&n| n as usize);
            Ok(LogicalColumn::Map {
                offsets,
                keys: Box::new(assemble(key, items, def + 1, rep + 1, leaves)?),
                values: Box::new(assemble(value, items, def + 1, rep + 1, leaves)?),
            })
        }
        LogicalType::Struct { fields } => {
            let fields = fields
                .iter()
                .map(|field| {
                    let column = assemble(&field.logical_type, rows, def, rep, leaves)?;
                    Ok((field.name.clone(), column))
                })
                .collect::<Result<_>>()?;
            Ok(LogicalColumn::Struct { fields })
        }
        _ => {
            let leaf = leaves.next().ok_or_else(damaged)?;
            leaf.def.clear();
            leaf.rep.clear();
            let values = std::mem::replace(&mut leaf.values, Values::None);
            let column = leaf_column(lt, values)?;
            if column.row_count() != rows {
                return Err(damaged());
            }
            Ok(column)
        }
    }
}

fn list_offsets(leaf: Option<&Leaf>, lists: usize, def: i16, rep: i16) -> Result<Vec<u32>> {
    let mut offsets = Vec::with_capacity(lists + 1);
    let mut items = 0u32;
    for (d, r) in leaf.ok_or_else(damaged)?.levels() {
        if r <= rep && d >= def {
            offsets.push(items);
        }
        if r <= rep + 1 && d > def {
            items = items.checked_add(1).ok_or_else(|| {
                HeliumError::Format(
                    "too many list items for one stripe; use smaller stripes".into(),
                )
            })?;
        }
    }
    if offsets.len() != lists {
        return Err(damaged());
    }
    offsets.push(items);
    Ok(offsets)
}

fn damaged() -> HeliumError {
    HeliumError::Format("the Parquet columns do not fit together".into())
}

/// The values of a type without nested columns.
fn leaf_column(lt: &LogicalType, values: Values) -> Result<LogicalColumn> {
    // Numbers of up to 32 bits are stored as i32; unsigned ones keep their bits.
    macro_rules! cast {
        ($variant:ident, $values:expr, $to:ty) => {
            ColumnData::$variant($values.into_iter().map(|x| x as $to).collect())
        };
    }
    Ok(match (lt, values) {
        // Nothing was read, because there are no rows.
        (_, Values::None) => return empty(lt),
        (LogicalType::Bool, Values::Bool(v)) => LogicalColumn::Bool(v),
        (LogicalType::Primitive { data_type }, Values::I32(v)) => {
            LogicalColumn::Primitive(match data_type {
                DataType::I8 => cast!(I8, v, i8),
                DataType::I16 => cast!(I16, v, i16),
                DataType::I32 => ColumnData::I32(v),
                DataType::U8 => cast!(U8, v, u8),
                DataType::U16 => cast!(U16, v, u16),
                DataType::U32 => cast!(U32, v, u32),
                _ => return Err(damaged()),
            })
        }
        (LogicalType::Primitive { data_type }, Values::I64(v)) => {
            LogicalColumn::Primitive(match data_type {
                DataType::I64 => ColumnData::I64(v),
                DataType::U64 => cast!(U64, v, u64),
                _ => return Err(damaged()),
            })
        }
        (LogicalType::Primitive { .. }, Values::I96(v)) => {
            LogicalColumn::Primitive(ColumnData::I64(v.iter().map(Int96::to_millis).collect()))
        }
        (LogicalType::Primitive { .. }, Values::F32(v)) => {
            LogicalColumn::Primitive(ColumnData::F32(v))
        }
        (LogicalType::Primitive { .. }, Values::F64(v)) => {
            LogicalColumn::Primitive(ColumnData::F64(v))
        }
        (LogicalType::Primitive { .. }, Values::Fixed(v)) => {
            LogicalColumn::Primitive(ColumnData::F16(fixed(&v, f16::from_le_bytes)?))
        }
        (LogicalType::Uuid, Values::Fixed(v)) => {
            LogicalColumn::Uuid(fixed(&v, u128::from_be_bytes)?)
        }
        (LogicalType::Time { .. }, Values::I32(v)) => LogicalColumn::Time {
            values: v.into_iter().map(i64::from).collect(),
        },
        (LogicalType::Time { .. }, Values::I64(values)) => LogicalColumn::Time { values },
        (LogicalType::Date { .. }, Values::I32(values)) => LogicalColumn::Date32 { values },
        (LogicalType::Datetime { .. }, Values::I64(values)) => LogicalColumn::Datetime { values },
        (LogicalType::Decimal128 { .. }, values) => LogicalColumn::Decimal128 {
            values: match values {
                Values::I32(v) => v.into_iter().map(i128::from).collect(),
                Values::I64(v) => v.into_iter().map(i128::from).collect(),
                Values::Bytes(v) => v.iter().map(|b| decimal(b.data())).collect::<Result<_>>()?,
                Values::Fixed(v) => v.iter().map(|b| decimal(b.data())).collect::<Result<_>>()?,
                _ => return Err(damaged()),
            },
        },
        (LogicalType::Decimal256 { .. }, values) => LogicalColumn::Decimal256 {
            values: match values {
                Values::I32(v) => v.into_iter().map(|x| I256::from(i128::from(x))).collect(),
                Values::I64(v) => v.into_iter().map(|x| I256::from(i128::from(x))).collect(),
                Values::Bytes(v) => v
                    .iter()
                    .map(|b| decimal256(b.data()))
                    .collect::<Result<_>>()?,
                Values::Fixed(v) => v
                    .iter()
                    .map(|b| decimal256(b.data()))
                    .collect::<Result<_>>()?,
                _ => return Err(damaged()),
            },
        },
        (LogicalType::Utf8, Values::Bytes(v)) => LogicalColumn::Utf8(strings(v)?),
        (LogicalType::Dictionary { .. }, Values::Bytes(v)) => {
            LogicalColumn::dict_encode_utf8(strings(v)?)
        }
        (LogicalType::Binary, Values::Bytes(v)) => {
            LogicalColumn::Binary(v.iter().map(|b| b.data().to_vec()).collect())
        }
        (LogicalType::Binary, Values::Fixed(v)) => {
            LogicalColumn::Binary(v.iter().map(|b| b.data().to_vec()).collect())
        }
        // A decimal with too many digits, in the bytes of its integer.
        (LogicalType::Binary, Values::I32(v)) => {
            LogicalColumn::Binary(v.iter().map(|x| x.to_be_bytes().to_vec()).collect())
        }
        (LogicalType::Binary, Values::I64(v)) => {
            LogicalColumn::Binary(v.iter().map(|x| x.to_be_bytes().to_vec()).collect())
        }
        _ => return Err(damaged()),
    })
}

fn empty(lt: &LogicalType) -> Result<LogicalColumn> {
    Ok(match lt {
        LogicalType::Dictionary { .. } => LogicalColumn::dict_encode_utf8(Vec::new()),
        LogicalType::Bool => LogicalColumn::Bool(Vec::new()),
        LogicalType::Utf8 => LogicalColumn::Utf8(Vec::new()),
        LogicalType::Binary => LogicalColumn::Binary(Vec::new()),
        LogicalType::Date { .. } => LogicalColumn::Date32 { values: Vec::new() },
        LogicalType::Datetime { .. } => LogicalColumn::Datetime { values: Vec::new() },
        LogicalType::Decimal128 { .. } => LogicalColumn::Decimal128 { values: Vec::new() },
        LogicalType::Decimal256 { .. } => LogicalColumn::Decimal256 { values: Vec::new() },
        LogicalType::Time { .. } => LogicalColumn::Time { values: Vec::new() },
        LogicalType::Uuid => LogicalColumn::Uuid(Vec::new()),
        LogicalType::Primitive { data_type } => LogicalColumn::Primitive(match data_type {
            DataType::I8 => ColumnData::I8(Vec::new()),
            DataType::I16 => ColumnData::I16(Vec::new()),
            DataType::I32 => ColumnData::I32(Vec::new()),
            DataType::I64 => ColumnData::I64(Vec::new()),
            DataType::U8 => ColumnData::U8(Vec::new()),
            DataType::U16 => ColumnData::U16(Vec::new()),
            DataType::U32 => ColumnData::U32(Vec::new()),
            DataType::U64 => ColumnData::U64(Vec::new()),
            DataType::F16 => ColumnData::F16(Vec::new()),
            DataType::F32 => ColumnData::F32(Vec::new()),
            DataType::F64 => ColumnData::F64(Vec::new()),
            DataType::Bytes => return Err(damaged()),
        }),
        _ => return Err(damaged()),
    })
}

fn strings(values: Vec<ByteArray>) -> Result<Vec<String>> {
    values
        .iter()
        .map(|b| {
            std::str::from_utf8(b.data())
                .map(str::to_owned)
                .map_err(|e| HeliumError::Format(format!("text in the file is not UTF-8: {e}")))
        })
        .collect()
}

/// The integer of a decimal, from big-endian two's complement.
fn decimal256(bytes: &[u8]) -> Result<I256> {
    I256::from_be_slice(bytes)
        .ok_or_else(|| HeliumError::Format("a decimal has more than 76 digits".into()))
}

fn decimal(bytes: &[u8]) -> Result<i128> {
    i128::try_from(decimal256(bytes)?)
        .map_err(|()| HeliumError::Format("a decimal has more than 38 digits".into()))
}

/// Values with a fixed number of bytes each.
fn fixed<T, const N: usize>(
    values: &[FixedLenByteArray],
    from_bytes: impl Fn([u8; N]) -> T,
) -> Result<Vec<T>> {
    values
        .iter()
        .map(|b| Ok(from_bytes(b.data().try_into().map_err(|_| damaged())?)))
        .collect()
}
