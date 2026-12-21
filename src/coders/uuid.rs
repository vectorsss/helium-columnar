use foldhash::HashMap;

use crate::core::coder::{BlockCoder, Coder, CoderKind, ColumnData, DataType};
use crate::core::error::{HeliumError, Result};

use super::pcodec::Pcodec;

const ID: &str = "uuid";
const BYTES: usize = 16;

/// More distinct UUIDs than this are not worth a dictionary.
const MAX_DISTINCT: usize = 1 << 16;

/// First byte of a block: what follows.
const HALVES: u8 = 0;
const DICTIONARY: u8 = 1;

/// UUIDs of 16 bytes each, which either are nearly random, start with a time, or
/// repeat, such as the id of a device.
///
/// Layouts, of which a block has the smaller one:
/// - `[0][halves]`
/// - `[1][length of the indices: u32 LE][indices][halves]`, with each UUID once and an
///   index per row.
///
/// The halves are `[length of the upper halves: u32 LE][upper halves][lower halves]`.
/// All parts are encoded with [`Pcodec`]. The version of a UUID, which is the same in
/// most columns, is moved to the top of its upper half. Between the other bits it would
/// cost 4 bits per UUID.
pub struct UuidCoder {
    halves: Pcodec,
    indices: Pcodec,
}

impl UuidCoder {
    /// Create the coder.
    pub fn new() -> Result<Self> {
        Ok(Self {
            halves: Pcodec::new(DataType::U64, None)?,
            indices: Pcodec::new(DataType::U32, None)?,
        })
    }

    fn encode_halves(&self, uuids: &[u128]) -> Result<Vec<u8>> {
        let (high, low) = split(uuids);
        let high = bytes(self.halves.encode_block(&ColumnData::U64(high))?)?;
        let low = bytes(self.halves.encode_block(&ColumnData::U64(low))?)?;
        with_length(high, &low)
    }

    fn decode_halves(&self, src: &[u8]) -> Result<Vec<u128>> {
        let (high, low) = split_at_length(src)?;
        let half = |part| match self.halves.decode_block(&part)? {
            ColumnData::U64(v) => Ok(v),
            _ => Err(corrupted("unexpected type")),
        };
        let (high, low) = (half(high)?, half(low)?);
        if high.len() != low.len() {
            return Err(corrupted("the halves differ in length"));
        }
        Ok(join(&high, &low))
    }
}

/// The distinct values in ascending order and the index of each row, or `None` if
/// there are too many of them.
fn dictionary(xs: &[u128]) -> Option<(Vec<u128>, Vec<u32>)> {
    let limit = (xs.len() / 2).min(MAX_DISTINCT);
    let mut slots: HashMap<u128, u32> = HashMap::default();
    for &x in xs {
        slots.insert(x, 0);
        if slots.len() > limit {
            return None;
        }
    }
    let mut values: Vec<u128> = slots.keys().copied().collect();
    values.sort_unstable();
    for (slot, value) in (0..).zip(&values) {
        slots.insert(*value, slot);
    }
    let indices = xs.iter().map(|x| slots[x]).collect();
    Some((values, indices))
}

fn split(uuids: &[u128]) -> (Vec<u64>, Vec<u64>) {
    uuids
        .iter()
        .map(|&v| {
            let high = (v >> 64) as u64;
            let version = high >> 12 & 0xf;
            (version << 60 | high >> 16 << 12 | high & 0xfff, v as u64)
        })
        .unzip()
}

/// The inverse of [`split`].
fn join(high: &[u64], low: &[u64]) -> Vec<u128> {
    high.iter()
        .zip(low)
        .map(|(&high, &low)| {
            let version = high >> 60;
            let high = high << 4 >> 16 << 16 | version << 12 | high & 0xfff;
            u128::from(high) << 64 | u128::from(low)
        })
        .collect()
}

/// `[length of a: u32 LE][a][b]`
fn with_length(a: Vec<u8>, b: &[u8]) -> Result<Vec<u8>> {
    let len = u32::try_from(a.len()).map_err(|_| HeliumError::CoderFailed {
        coder: ID.into(),
        reason: "more than 4 GB in one block".into(),
    })?;
    let mut out = len.to_le_bytes().to_vec();
    out.extend_from_slice(&a);
    out.extend_from_slice(b);
    Ok(out)
}

/// The inverse of [`with_length`].
fn split_at_length(src: &[u8]) -> Result<(ColumnData, ColumnData)> {
    src.split_first_chunk::<4>()
        .and_then(|(len, rest)| rest.split_at_checked(u32::from_le_bytes(*len) as usize))
        .map(|(a, b)| (ColumnData::Bytes(a.to_vec()), ColumnData::Bytes(b.to_vec())))
        .ok_or_else(|| corrupted("truncated block"))
}

fn bytes(data: ColumnData) -> Result<Vec<u8>> {
    match data {
        ColumnData::Bytes(b) => Ok(b),
        _ => Err(not_bytes()),
    }
}

fn not_bytes() -> HeliumError {
    HeliumError::RuntimeType {
        coder: ID.into(),
        expected: DataType::Bytes,
    }
}

fn corrupted(reason: &str) -> HeliumError {
    HeliumError::Corrupted {
        coder: ID.into(),
        reason: reason.into(),
    }
}

impl Coder for UuidCoder {
    fn id(&self) -> &'static str {
        ID
    }
    fn kind(&self) -> CoderKind {
        CoderKind::Block
    }
    fn accepted_input_type(&self) -> DataType {
        DataType::Bytes
    }
    fn produced_output_type(&self) -> DataType {
        DataType::Bytes
    }
}

impl BlockCoder for UuidCoder {
    fn encode_block(&self, input: &ColumnData) -> Result<ColumnData> {
        let ColumnData::Bytes(src) = input else {
            return Err(not_bytes());
        };
        let (chunks, rest) = src.as_chunks::<BYTES>();
        if !rest.is_empty() {
            return Err(HeliumError::CoderFailed {
                coder: ID.into(),
                reason: format!("{} bytes are not a whole number of UUIDs", src.len()),
            });
        }
        let uuids: Vec<u128> = chunks.iter().map(|&b| u128::from_be_bytes(b)).collect();
        let mut out = vec![HALVES];
        out.extend(self.encode_halves(&uuids)?);
        if let Some((values, indices)) = dictionary(&uuids) {
            let indices = bytes(self.indices.encode_block(&ColumnData::U32(indices))?)?;
            let block = with_length(indices, &self.encode_halves(&values)?)?;
            if block.len() + 1 < out.len() {
                out = vec![DICTIONARY];
                out.extend(block);
            }
        }
        Ok(ColumnData::Bytes(out))
    }

    fn decode_block(&self, input: &ColumnData) -> Result<ColumnData> {
        let ColumnData::Bytes(src) = input else {
            return Err(not_bytes());
        };
        let uuids = match src.split_first() {
            Some((&HALVES, body)) => self.decode_halves(body)?,
            Some((&DICTIONARY, body)) => {
                let (indices, values) = split_at_length(body)?;
                let values = self.decode_halves(&bytes(values)?)?;
                let ColumnData::U32(indices) = self.indices.decode_block(&indices)? else {
                    return Err(corrupted("unexpected type"));
                };
                indices
                    .iter()
                    .map(|&i| values.get(i as usize).copied())
                    .collect::<Option<_>>()
                    .ok_or_else(|| corrupted("index outside of the dictionary"))?
            }
            _ => return Err(corrupted("unknown layout")),
        };
        let out = uuids.iter().flat_map(|v| v.to_be_bytes()).collect();
        Ok(ColumnData::Bytes(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Values without any pattern.
    fn scrambled(i: u64) -> u128 {
        let x = u128::from(i + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835);
        (x ^ x >> 67).wrapping_mul(0xbf58_476d_1ce4_e5b9_94d0_49bb_1331_11eb)
    }

    fn encoded(xs: &[u128]) -> Vec<u8> {
        let coder = UuidCoder::new().unwrap();
        let input = ColumnData::Bytes(xs.iter().flat_map(|x| x.to_be_bytes()).collect());
        let out = coder.encode_block(&input).unwrap();
        assert_eq!(coder.decode_block(&out).unwrap(), input);
        bytes(out).unwrap()
    }

    #[test]
    fn every_bit_survives_the_split() {
        let mut values = vec![0, u128::MAX, 0x0198_c3a4_5e6f_7abc_8def_0123_4567_89ab];
        values.extend((0..128).map(|bit| 1u128 << bit));
        let (high, low) = split(&values);
        assert_eq!(join(&high, &low), values);
        // The version comes first.
        assert_eq!(high[2], 0x7019_8c3a_45e6_fabc);
    }

    #[test]
    fn picks_the_smaller_layout() {
        assert_eq!(encoded(&[])[0], HALVES);
        assert_eq!(encoded(&[7])[0], HALVES);
        let distinct: Vec<u128> = (0..20_000).map(scrambled).collect();
        assert_eq!(encoded(&distinct)[0], HALVES);
        let repeated: Vec<u128> = (0..20_000)
            .map(|i| scrambled(scrambled(i) as u64 % 2_000))
            .collect();
        let out = encoded(&repeated);
        assert_eq!(out[0], DICTIONARY);
        // 11 bits per row, and 16 bytes for each of the 2,000 values.
        assert!(
            out.len() < 20_000 * 12 / 8 + 2_000 * 16 + 500,
            "{}",
            out.len()
        );
    }

    #[test]
    fn damaged_blocks_are_errors() {
        let coder = UuidCoder::new().unwrap();
        let repeated: Vec<u128> = (0..20_000).map(|i| scrambled(i % 2_000)).collect();
        let good = encoded(&repeated);
        let mut long_indices = good.clone();
        long_indices[1..5].fill(0xff);
        for bad in [
            &[][..],
            &[9],
            &[DICTIONARY, 1],
            &long_indices,
            &good[..good.len() / 2],
        ] {
            assert!(
                coder
                    .decode_block(&ColumnData::Bytes(bad.to_vec()))
                    .is_err()
            );
        }
        // Not a whole number of UUIDs.
        assert!(coder.encode_block(&ColumnData::Bytes(vec![0; 17])).is_err());
    }
}
