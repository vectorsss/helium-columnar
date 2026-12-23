//! Choice of the columns to store as one table of distinct rows.
//!
//! See [`Schema::with_column_groups`].
//! Columns belong together if one of them, the key, nearly decides the others: the ID of
//! a cell decides its operator and frequency, and the time of a scan its position. So
//! every column is tried as the key, and the group that saves most is kept.
//!
//! The sample can have rows of several files that are stored one by one. A group is then
//! judged by what it saves in all of them. A file where it saves nothing does not use it.

use std::collections::{BTreeSet, HashMap};

use foldhash::HashSet;

use crate::core::parallel;
use crate::core::rows::{
    GROUP_OVERHEAD, distinct_rows, encode_row_numbers, number_values, take_rows,
};
use crate::{
    CoderRegistry, ColumnData, HeliumError, LogicalColumn, LogicalType, Pipeline, Result, Schema,
};

/// A column goes with a key if the two have at most this many times as many distinct
/// pairs as the key has values.
const LIMITS: [f64; 2] = [1.02, 1.3];

/// Groups must make the sample smaller by one part in this many. Reading single columns
/// of a group is a little slower, which less does not justify.
const LEAST_SAVING: u64 = 200;

/// A column must save one part in this many to be in a group.
const LEAST_COLUMN_SAVING: u64 = 5_000;

/// Wide tables have hundreds of possible groups. All are measured on this many rows, and
/// then [`FINALISTS`] of them on the whole sample.
const FEW_ROWS: usize = 20_000;
const FINALISTS: usize = 12;

/// Encoded physical columns: hash and size. Equal ones are stored once.
type Leaves = Vec<(blake3::Hash, u64)>;

struct Column<'a> {
    data: LogicalColumn,
    lt: &'a LogicalType,
    pipelines: &'a [Pipeline],
    /// The distinct values, numbered; `None` if the column cannot be in a group.
    numbers: Option<Vec<u32>>,
    distinct: usize,
    leaves: Leaves,
}

impl<'a> Column<'a> {
    fn new(data: LogicalColumn, lt: &'a LogicalType, pipelines: &'a [Pipeline]) -> Result<Self> {
        let numbers = number_values(&data);
        Ok(Self {
            leaves: encode(&data, pipelines, lt)?,
            distinct: numbers
                .iter()
                .flatten()
                .max()
                .map_or(0, |&n| n as usize + 1),
            data,
            lt,
            pipelines,
            numbers,
        })
    }

    fn first_rows(&self, rows: usize) -> Result<Self> {
        Self::new(self.data.slice(0, rows)?, self.lt, self.pipelines)
    }
}

/// A possible group.
struct Group {
    /// Positions in the schema, in order.
    columns: Vec<usize>,
    /// For every file, what it would store, or `None` if its rows do not repeat.
    files: Vec<Option<Stored>>,
}

struct Stored {
    /// The table, by column.
    tables: Vec<Leaves>,
    row_numbers: (blake3::Hash, u64),
}

/// Choose groups for `files`, which all have the columns of `schema`. Returns their names.
pub(super) fn choose(
    schema: &Schema,
    files: Vec<Vec<LogicalColumn>>,
    registry: &CoderRegistry,
    threads: usize,
) -> Result<Vec<Vec<String>>> {
    let pipelines = schema.resolve_all(registry)?;
    let columns = files.into_iter().flat_map(|file| {
        let types = schema.columns.iter().map(|spec| &spec.logical_type);
        file.into_iter().zip(&pipelines).zip(types)
    });
    let columns = parallel::map(columns.collect(), threads, |((data, pipelines), lt)| {
        Column::new(data, lt, pipelines)
    });
    let files = by_file(columns, schema.columns.len())?;

    let mut first = Vec::new();
    let mut left = FEW_ROWS;
    for file in &files {
        let rows = file.first().map_or(0, |c| c.data.row_count()).min(left);
        first.extend(
            file.iter()
                .filter(|_| rows > 0)
                .map(|column| (column, rows)),
        );
        left -= rows;
    }
    // Without more rows than these, the ranking would be the measurement itself.
    let more = files.iter().flat_map(|file| file.first());
    if more.map(|c| c.data.row_count()).sum::<usize>() <= FEW_ROWS {
        first.clear();
    }
    let few_rows = parallel::map(first, threads, |(column, rows)| column.first_rows(rows));
    let chooser = Chooser {
        few_rows: &by_file(few_rows, schema.columns.len())?,
        files: &files,
        threads,
    };
    let groups = chooser.choose()?;
    let name = |&i: &usize| schema.columns[i].name.clone();
    Ok(groups
        .iter()
        .map(|group| group.columns.iter().map(name).collect())
        .collect())
}

fn by_file<'a>(columns: Vec<Result<Column<'a>>>, width: usize) -> Result<Vec<Vec<Column<'a>>>> {
    let mut columns = columns.into_iter().peekable();
    let mut files = Vec::new();
    while columns.peek().is_some() {
        files.push(columns.by_ref().take(width).collect::<Result<_>>()?);
    }
    Ok(files)
}

fn encode(data: &LogicalColumn, pipelines: &[Pipeline], lt: &LogicalType) -> Result<Leaves> {
    let parts = data.clone().decompose(lt)?;
    parts
        .into_iter()
        .zip(pipelines)
        .map(|(part, pipeline)| match pipeline.encode(part)? {
            ColumnData::Bytes(bytes) => Ok((blake3::hash(&bytes), bytes.len() as u64)),
            _ => Err(HeliumError::Format("encodings must end in bytes".into())),
        })
        .collect()
}

fn stored_size<'a>(leaves: impl Iterator<Item = &'a (blake3::Hash, u64)>) -> u64 {
    let mut seen = HashSet::default();
    leaves
        .filter(|(hash, _)| seen.insert(*hash))
        .map(|(_, size)| size)
        .sum()
}

#[derive(Clone, Copy)]
struct Chooser<'a> {
    /// The columns of every file.
    files: &'a [Vec<Column<'a>>],
    /// The first [`FEW_ROWS`] rows, or empty if the sample is not longer.
    few_rows: &'a [Vec<Column<'a>>],
    threads: usize,
}

impl Chooser<'_> {
    fn choose(&self) -> Result<Vec<Group>> {
        let separate = self.size(&[]);
        let least = (separate / LEAST_SAVING).max(GROUP_OVERHEAD);
        let related = self.related();
        let mut groups: Vec<Group> = Vec::new();
        // Groups that were measured, by their columns, and `None` if rows do not repeat.
        let mut measured: HashMap<Vec<usize>, Option<Group>> = HashMap::new();
        let mut size = separate;
        loop {
            let used: BTreeSet<usize> = groups.iter().flat_map(|g| &g.columns).copied().collect();
            let mut wanted = BTreeSet::new();
            for with_key in &related {
                for limit in LIMITS {
                    let close = with_key.iter().filter(|(_, ratio)| *ratio <= limit);
                    let columns = close.map(|&(i, _)| i).filter(|i| !used.contains(i));
                    let columns: Vec<usize> = columns.collect();
                    if columns.len() > 1 {
                        wanted.insert(columns);
                    }
                }
            }
            let new = wanted
                .iter()
                .filter(|c| !measured.contains_key(*c))
                .cloned();
            let new = self.most_promising(new.collect())?;
            wanted.retain(|columns| measured.contains_key(columns) || new.contains(columns));
            let results = parallel::map(new, self.threads, |columns| {
                Ok((columns.clone(), self.measure(columns)?))
            });
            measured.extend(results.into_iter().collect::<Result<Vec<_>>>()?);

            let sizes = wanted.iter().filter_map(|columns| {
                let group = measured.get(columns)?.as_ref()?;
                let with = groups.iter().chain([group]);
                Some((self.size(&with.collect::<Vec<_>>()), columns))
            });
            let Some((new_size, best)) = sizes.min() else {
                return Ok(groups);
            };
            if new_size + least > size {
                return Ok(groups);
            }
            let Some(mut best) = measured.remove(best).flatten() else {
                return Ok(groups);
            };
            // Leave out the columns that hardly gain. Without them there may even be
            // fewer distinct rows.
            let useful = self.useful_columns(&best, separate / LEAST_COLUMN_SAVING);
            if useful.len() > 1
                && useful.len() < best.columns.len()
                && let Some(smaller) = self.measure(useful)?
            {
                best = smaller;
            }
            groups.push(best);
            size = self.size(&groups.iter().collect::<Vec<_>>());
        }
    }

    /// For every column as the key, the columns that go with it, and the ratio that
    /// [`LIMITS`] is about. The key itself is among them.
    fn related(&self) -> Vec<Vec<(usize, f64)>> {
        let width = self.files.first().map_or(0, Vec::len);
        // The sum over all files.
        let sum = |i: usize, f: fn(&Column) -> usize| -> usize {
            self.files.iter().map(|file| f(&file[i])).sum()
        };
        let varies = |&i: &usize| {
            // Constant columns are tiny already.
            let can_be_grouped = self.files.iter().all(|file| file[i].numbers.is_some());
            can_be_grouped && self.files.iter().any(|file| file[i].distinct > 1)
        };
        let columns: Vec<usize> = (0..width).filter(varies).collect();
        let keys = columns.iter().filter_map(|&key| {
            let distinct = sum(key, |c| c.distinct);
            (distinct < sum(key, |c| c.data.row_count()) / 10 * 9).then_some((key, distinct))
        });
        parallel::map(keys.collect(), self.threads, |(key, distinct)| {
            let most = (distinct as f64 * LIMITS[LIMITS.len() - 1]) as usize;
            let pairs = |i: usize| {
                self.files.iter().try_fold(0, |before, file| {
                    let (key, column) = (&file[key], &file[i]);
                    let (a, b) = (key.numbers.as_deref()?, column.numbers.as_deref()?);
                    Some(before + distinct_pairs(a, b, key.distinct, most.checked_sub(before)?)?)
                })
            };
            let ratio = |&i: &usize| Some((i, pairs(i)? as f64 / distinct as f64));
            columns.iter().filter_map(ratio).collect()
        })
    }

    /// The [`FINALISTS`] of `candidates` that save most on the first [`FEW_ROWS`] rows.
    fn most_promising(&self, candidates: Vec<Vec<usize>>) -> Result<Vec<Vec<usize>>> {
        if candidates.len() <= FINALISTS || self.few_rows.is_empty() {
            return Ok(candidates);
        }
        let few_rows = Chooser {
            files: self.few_rows,
            ..*self
        };
        let measured = parallel::map(candidates, self.threads, |columns| {
            (few_rows.measure(columns.clone()), columns)
        });
        let mut ranked = Vec::with_capacity(measured.len());
        for (group, columns) in measured {
            if let Some(group) = group? {
                ranked.push((few_rows.size(&[&group]), columns));
            }
        }
        ranked.sort();
        ranked.truncate(FINALISTS);
        Ok(ranked.into_iter().map(|(_, columns)| columns).collect())
    }

    /// `None` if the rows do not repeat in any file.
    fn measure(&self, columns: Vec<usize>) -> Result<Option<Group>> {
        let files = self.files.iter().map(|file| {
            let numbers = columns.iter().map(|&i| file[i].numbers.as_deref());
            let numbers = numbers.collect::<Option<Vec<_>>>().unwrap_or_default();
            let Some(rows) = distinct_rows(&numbers) else {
                return Ok(None);
            };
            let (_, bytes) = encode_row_numbers(&rows, 1)?;
            let tables = columns.iter().map(|&i| {
                let column = &file[i];
                let table = take_rows(&column.data, &rows.first)?;
                encode(&table, column.pipelines, column.lt)
            });
            Ok(Some(Stored {
                tables: tables.collect::<Result<_>>()?,
                row_numbers: (blake3::hash(&bytes), bytes.len() as u64),
            }))
        });
        let files: Vec<_> = files.collect::<Result<_>>()?;
        let repeats = files.iter().any(Option::is_some);
        Ok(repeats.then_some(Group { columns, files }))
    }

    /// The columns of `group` whose table saves at least `least` bytes.
    fn useful_columns(&self, group: &Group, least: u64) -> Vec<usize> {
        let columns = group.columns.iter().enumerate();
        let useful = columns.filter(|&(place, &i)| {
            let files = self.files.iter().zip(&group.files);
            let used = files.filter_map(|(file, stored)| Some((&file[i], stored.as_ref()?)));
            let (table, alone) = used.fold((0, 0), |(table, alone), (column, stored)| {
                (
                    table + stored_size(stored.tables[place].iter()),
                    alone + stored_size(column.leaves.iter()),
                )
            });
            table + least <= alone
        });
        useful.map(|(_, &i)| i).collect()
    }

    /// The size of all files if the given groups are used.
    fn size(&self, groups: &[&Group]) -> u64 {
        let files = self.files.iter().enumerate();
        files.map(|(i, file)| file_size(file, i, groups)).sum()
    }
}

/// The size of the file at position `place` with the given groups.
fn file_size(file: &[Column], place: usize, groups: &[&Group]) -> u64 {
    let size = |groups: &[(&Group, &Stored)]| {
        let grouped: BTreeSet<usize> = groups
            .iter()
            .flat_map(|(g, _)| &g.columns)
            .copied()
            .collect();
        let alone = file.iter().enumerate();
        let alone = alone
            .filter(|(i, _)| !grouped.contains(i))
            .flat_map(|(_, c)| &c.leaves);
        let groups = groups
            .iter()
            .flat_map(|(_, s)| s.tables.iter().flatten().chain([&s.row_numbers]));
        stored_size(alone.chain(groups))
    };
    let mut used = Vec::new();
    let mut least = size(&used);
    for group in groups {
        if let Some(stored) = &group.files[place] {
            used.push((*group, stored));
            let with = size(&used);
            if with + GROUP_OVERHEAD < least {
                least = with;
            } else {
                used.pop();
            }
        }
    }
    least
}

/// How many distinct pairs of numbers `a` and `b` have, or `None` if more than `most`.
/// `a` has the numbers below `distinct`.
fn distinct_pairs(a: &[u32], b: &[u32], distinct: usize, most: usize) -> Option<usize> {
    // Most keys come with only one value, which needs no hashing.
    let mut first = vec![u32::MAX; distinct];
    let mut others: HashSet<(u32, u32)> = HashSet::default();
    for (&a, &b) in a.iter().zip(b) {
        let known = &mut first[a as usize];
        if *known == u32::MAX {
            *known = b;
        } else if *known != b && others.insert((a, b)) && distinct + others.len() > most {
            return None;
        }
    }
    Some(distinct + others.len())
}
