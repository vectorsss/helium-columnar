//! Choice of the columns to store as one table of distinct rows.
//!
//! See [`Schema::with_column_groups`].
//! Columns belong together if one of them, the key, nearly decides the others: the ID of
//! a cell decides its operator and frequency, and the time of a scan its position. So
//! every column is tried as the key, and the group that saves most is kept.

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

/// A possible group, and the leaves that it would store.
struct Group {
    /// Positions in the schema, in order.
    columns: Vec<usize>,
    /// The table, by column.
    tables: Vec<Leaves>,
    row_numbers: (blake3::Hash, u64),
}

/// Choose groups for `data`, which has the columns of `schema`. Returns their names.
pub(super) fn choose(
    schema: &Schema,
    data: Vec<LogicalColumn>,
    registry: &CoderRegistry,
    threads: usize,
) -> Result<Vec<Vec<String>>> {
    let pipelines = schema.resolve_all(registry)?;
    let columns = data.into_iter().zip(&pipelines).zip(&schema.columns);
    let columns = parallel::map(columns.collect(), threads, |((data, pipelines), spec)| {
        Column::new(data, &spec.logical_type, pipelines)
    });
    let columns = columns.into_iter().collect::<Result<Vec<_>>>()?;
    let few_rows = if columns.iter().all(|c| c.data.row_count() > FEW_ROWS) {
        let columns: Vec<_> = columns.iter().collect();
        parallel::map(columns, threads, |column| column.first_rows(FEW_ROWS))
    } else {
        Vec::new()
    };
    let few_rows = few_rows.into_iter().collect::<Result<Vec<_>>>()?;
    let chooser = Chooser {
        few_rows: &few_rows,
        columns: &columns,
        threads,
    };
    let groups = chooser.choose()?;
    let name = |&i: &usize| schema.columns[i].name.clone();
    Ok(groups
        .iter()
        .map(|group| group.columns.iter().map(name).collect())
        .collect())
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
    columns: &'a [Column<'a>],
    /// The first [`FEW_ROWS`] rows, or empty if the sample is not longer.
    few_rows: &'a [Column<'a>],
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
        let keys = self.columns.iter().filter_map(|key| {
            let numbers = key.numbers.as_deref()?;
            let repeats = key.distinct > 1 && key.distinct < numbers.len() / 10 * 9;
            repeats.then_some((numbers, key.distinct))
        });
        parallel::map(keys.collect(), self.threads, |(key, distinct)| {
            let most = (distinct as f64 * LIMITS[LIMITS.len() - 1]) as usize;
            let columns = self.columns.iter().enumerate();
            columns
                .filter_map(|(i, column)| {
                    // Constant columns are tiny already.
                    let numbers = column.numbers.as_deref().filter(|_| column.distinct > 1)?;
                    let pairs = distinct_pairs(key, numbers, distinct, most)?;
                    Some((i, pairs as f64 / distinct as f64))
                })
                .collect()
        })
    }

    /// The [`FINALISTS`] of `candidates` that save most on the first [`FEW_ROWS`] rows.
    fn most_promising(&self, candidates: Vec<Vec<usize>>) -> Result<Vec<Vec<usize>>> {
        if candidates.len() <= FINALISTS || self.few_rows.is_empty() {
            return Ok(candidates);
        }
        let few_rows = Chooser {
            columns: self.few_rows,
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

    fn measure(&self, columns: Vec<usize>) -> Result<Option<Group>> {
        let numbers = columns.iter().map(|&i| self.columns[i].numbers.as_deref());
        let numbers = numbers.collect::<Option<Vec<_>>>().unwrap_or_default();
        let Some(rows) = distinct_rows(&numbers) else {
            return Ok(None);
        };
        let (_, bytes) = encode_row_numbers(&rows, 1)?;
        let tables = columns.iter().map(|&i| {
            let column = &self.columns[i];
            let table = take_rows(&column.data, &rows.first)?;
            encode(&table, column.pipelines, column.lt)
        });
        Ok(Some(Group {
            tables: tables.collect::<Result<_>>()?,
            columns,
            row_numbers: (blake3::hash(&bytes), bytes.len() as u64),
        }))
    }

    /// The columns of `group` whose table saves at least `least` bytes.
    fn useful_columns(&self, group: &Group, least: u64) -> Vec<usize> {
        let columns = group.columns.iter().zip(&group.tables);
        let useful = columns.filter(|&(&i, table)| {
            stored_size(table.iter()) + least <= stored_size(self.columns[i].leaves.iter())
        });
        useful.map(|(&i, _)| i).collect()
    }

    /// The size of all columns if the given groups are used.
    fn size(&self, groups: &[&Group]) -> u64 {
        let grouped: BTreeSet<usize> = groups.iter().flat_map(|g| &g.columns).copied().collect();
        let alone = self.columns.iter().enumerate();
        let alone = alone
            .filter(|(i, _)| !grouped.contains(i))
            .flat_map(|(_, c)| &c.leaves);
        let groups = groups
            .iter()
            .flat_map(|g| g.tables.iter().flatten().chain([&g.row_numbers]));
        stored_size(alone.chain(groups))
    }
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
