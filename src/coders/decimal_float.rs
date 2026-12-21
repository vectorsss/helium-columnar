use pco::ChunkConfig;
use pco::data_types::Number;
use pco::standalone::{simple_compress, simple_decompress};

use super::pcodec::Pcodec;
use crate::core::coder::{BlockCoder, Coder, CoderKind, ColumnData, DataType};
use crate::core::error::{HeliumError, Result};

const ID: &str = "decimal_float";

/// Block compressor for floats that started out as decimal text, such as the output
/// of a logger.
///
/// It stores the decimal digits as an integer `m` and the position of the decimal
/// point as an exponent `e`, and compresses both with pco. The value is `m / 10^e`.
/// That division is correctly rounded, so any decimal of up to 15 digits comes back
/// as the float its text was parsed to. (ALP, which this is modelled on, multiplies by
/// `10^-e` instead; that is faster but misses some values.)
///
/// The encoder picks the smallest of three layouts, by the first byte:
///
/// | Byte | Layout |
/// |---|---|
/// | 0 | pco on the floats: they are not decimals |
/// | 1 | one exponent for all values: a fixed number of decimal places (`%.3f`) |
/// | 2 | one exponent per value: a fixed number of significant digits (`%g`, and `<<` in C++) |
///
/// Layouts 1 and 2 keep the values that do not fit, such as NaN and -0.0, in a list of
/// exceptions with their exact bits.
///
/// ```text
/// layout 1: [1] [e: u8]   [exceptions] [m: pco i64]
/// layout 2: [2] [e: pco u8, with length] [exceptions] [m: pco i64]
/// exceptions: [positions: pco u32, with length] [bits: pco u64, with length]
/// ```
///
/// Lengths are little-endian `u32`. An empty list of exceptions is one zero length.
/// The exponents of layout 2 are stored plus [`EXPONENT_BIAS`].
pub struct DecimalFloat {
    data_type: DataType,
    plain: Pcodec,
}

const PLAIN: u8 = 0;
const FIXED_PLACES: u8 = 1;
const FIXED_DIGITS: u8 = 2;

/// 10^22 is the largest power of ten that a double holds exactly.
const MAX_EXPONENT: i32 = 22;
const EXPONENT_BIAS: i32 = MAX_EXPONENT;

/// `m / 10^e` for `e` in `0..=22`, and `m * 10^-e` for negative `e`: with
/// `i = e + 22` that is `m * MULTIPLIER[i] / DIVISOR[i]`. One of the two is 1, so
/// the result is rounded only once.
const DIVISOR: [f64; 45] = powers(false);
const MULTIPLIER: [f64; 45] = powers(true);

const fn powers(negative: bool) -> [f64; 45] {
    // Exact: every product up to 10^22 fits in a double.
    let mut table = [1.0; 45];
    let mut power = 1.0;
    let mut e = 1;
    while e <= 22 {
        power *= 10.0;
        table[if negative { 22 - e } else { 22 + e }] = power;
        e += 1;
    }
    table
}

/// Integers up to here are exact as doubles.
const MAX_INTEGER: f64 = (1u64 << 53) as f64;

/// Columns longer than `SAMPLE` choose their layout on `SAMPLE_RUNS` runs of
/// neighbouring values.
const SAMPLE: usize = 8192;
const SAMPLE_RUNS: usize = 4;

/// Rough cost of one exception, and of one more decimal digit in every value, in bits.
/// Used to find the most promising exponents.
const EXCEPTION_BITS: f64 = 80.0;
const DIGIT_BITS: f64 = 3.32;

/// How to turn a value into an integer.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Layout {
    Plain,
    /// This many decimal places.
    Places(i32),
    /// This many significant digits.
    Digits(i32),
}

impl Layout {
    /// The exponent for a value with this many digits [`before_point`], or that of the
    /// value before it.
    #[inline]
    fn exponent(self, before_point: Option<i32>, previous: i32) -> i32 {
        match (self, before_point) {
            (Layout::Places(places), _) => places,
            (Layout::Digits(digits), Some(before_point)) => {
                (digits - before_point).clamp(-MAX_EXPONENT, MAX_EXPONENT)
            }
            _ => previous,
        }
    }
}

/// The number of digits before the decimal point: 3 for 123.4, and -1 for 0.01234.
/// `None` for zero, NaN and infinity.
#[inline]
fn before_point(x: f64) -> Option<i32> {
    (x != 0.0 && x.is_finite()).then(|| x.abs().log10().floor() as i32 + 1)
}

#[inline]
fn decode_one(m: i64, index: usize) -> f64 {
    m as f64 * MULTIPLIER[index] / DIVISOR[index]
}

/// The integer for `x` at `exponent`, if it gives back the same bits.
#[inline]
fn integer_for<F: Float>(x: F, exponent: i32) -> Option<i64> {
    let index = (exponent + EXPONENT_BIAS) as usize;
    let scaled = (x.to_f64() * DIVISOR[index] / MULTIPLIER[index]).round_ties_even();
    // Also false for NaN.
    if scaled.abs() <= MAX_INTEGER {
        let m = scaled as i64;
        (F::from_f64(decode_one(m, index)).to_bits64() == x.to_bits64()).then_some(m)
    } else {
        None
    }
}

/// `f32` or `f64`. Arithmetic is always done in double precision.
trait Float: Copy {
    fn to_f64(self) -> f64;
    fn from_f64(x: f64) -> Self;
    fn to_bits64(self) -> u64;
    /// `None` if `bits` do not fit the type.
    fn from_bits64(bits: u64) -> Option<Self>;
}

impl Float for f32 {
    fn to_f64(self) -> f64 {
        self.into()
    }
    fn from_f64(x: f64) -> Self {
        x as f32
    }
    fn to_bits64(self) -> u64 {
        self.to_bits().into()
    }
    fn from_bits64(bits: u64) -> Option<Self> {
        u32::try_from(bits).ok().map(f32::from_bits)
    }
}

impl Float for f64 {
    fn to_f64(self) -> f64 {
        self
    }
    fn from_f64(x: f64) -> Self {
        x
    }
    fn to_bits64(self) -> u64 {
        self.to_bits()
    }
    fn from_bits64(bits: u64) -> Option<Self> {
        Some(f64::from_bits(bits))
    }
}

impl DecimalFloat {
    /// Create a decimal float compressor. `data_type` must be `F32` or `F64`.
    pub fn new(data_type: DataType) -> Result<Self> {
        if !matches!(data_type, DataType::F32 | DataType::F64) {
            return Err(HeliumError::InvalidParam {
                coder: ID.into(),
                param: "<input_type>".into(),
                reason: format!("expected F32 or F64, got {data_type:?}"),
            });
        }
        Ok(Self {
            data_type,
            plain: Pcodec::new(data_type, None)?,
        })
    }

    fn encode_floats<F: Float>(
        &self,
        xs: &[F],
        wrap: impl Fn(Vec<F>) -> ColumnData,
    ) -> Result<Vec<u8>> {
        let encode = |xs: &[F], layout| match layout {
            Layout::Plain => self.encode_plain(&wrap(xs.to_vec())),
            _ => encode_decimals(xs, layout).map(|(bytes, _)| bytes),
        };
        if xs.len() <= SAMPLE {
            let mut best = encode(xs, Layout::Plain)?;
            for layout in shortlist(xs) {
                let bytes = encode(xs, layout)?;
                if bytes.len() < best.len() {
                    best = bytes;
                }
            }
            return Ok(best);
        }

        let run = SAMPLE / SAMPLE_RUNS;
        let gap = (xs.len() - run) / (SAMPLE_RUNS - 1);
        let sample: Vec<F> = (0..SAMPLE_RUNS)
            .flat_map(|r| &xs[r * gap..r * gap + run])
            .copied()
            .collect();
        let mut best = (encode(&sample, Layout::Plain)?.len(), Layout::Plain);
        for layout in shortlist(&sample) {
            let size = encode(&sample, layout)?.len();
            if size < best.0 {
                best = (size, layout);
            }
        }
        if best.1 == Layout::Plain {
            return encode(xs, Layout::Plain);
        }
        let (bytes, exceptions) = encode_decimals(xs, best.1)?;
        // The sample was not typical of the column.
        if exceptions > xs.len() / 8 {
            let plain = encode(xs, Layout::Plain)?;
            if plain.len() < bytes.len() {
                return Ok(plain);
            }
        }
        Ok(bytes)
    }

    fn encode_plain(&self, column: &ColumnData) -> Result<Vec<u8>> {
        let ColumnData::Bytes(body) = self.plain.encode_block(column)? else {
            return Err(self.wrong_type());
        };
        let mut out = Vec::with_capacity(body.len() + 1);
        out.push(PLAIN);
        out.extend(body);
        Ok(out)
    }

    fn wrong_type(&self) -> HeliumError {
        HeliumError::RuntimeType {
            coder: ID.into(),
            expected: self.data_type,
        }
    }
}

/// The most promising number of decimal places, and of significant digits, by a rough
/// estimate. Leaves out a kind that does not fit at least half of the values.
fn shortlist<F: Float>(sample: &[F]) -> Vec<Layout> {
    let sample: Vec<(F, Option<i32>)> = sample
        .iter()
        .map(|&x| (x, before_point(x.to_f64())))
        .collect();
    let limit = sample.len() / 2 + 1;
    let cheapest = |layouts: &mut dyn Iterator<Item = Layout>| {
        let mut best: Option<(f64, Layout)> = None;
        for (extra_digits, layout) in layouts.enumerate() {
            let misses = sample
                .iter()
                .filter(|&&(x, point)| integer_for(x, layout.exponent(point, 0)).is_none())
                .take(limit)
                .count();
            if misses < limit {
                let missed = misses as f64 / sample.len().max(1) as f64;
                let cost = extra_digits as f64 * DIGIT_BITS + missed * EXCEPTION_BITS;
                if best.is_none_or(|(lowest, _)| cost < lowest) {
                    best = Some((cost, layout));
                }
            }
            // More digits cannot fit more values.
            if misses == 0 {
                break;
            }
        }
        best.map(|(_, layout)| layout)
    };
    let places = cheapest(&mut (0..=17).map(Layout::Places));
    let digits = cheapest(&mut (1..=15).map(Layout::Digits));
    places.into_iter().chain(digits).collect()
}

/// Returns the encoded column and its number of exceptions.
fn encode_decimals<F: Float>(xs: &[F], layout: Layout) -> Result<(Vec<u8>, usize)> {
    let mut integers = Vec::with_capacity(xs.len());
    let mut exponents = Vec::new();
    let mut positions: Vec<u32> = Vec::new();
    let mut bits: Vec<u64> = Vec::new();
    // Zeros and exceptions repeat what came before, which costs next to nothing.
    let per_value = matches!(layout, Layout::Digits(_));
    let (mut exponent, mut previous) = (layout.exponent(None, 0), 0i64);
    for (i, &x) in xs.iter().enumerate() {
        if per_value {
            exponent = layout.exponent(before_point(x.to_f64()), exponent);
        }
        match integer_for(x, exponent) {
            Some(m) => previous = m,
            None => {
                let position = u32::try_from(i).map_err(|_| HeliumError::CoderFailed {
                    coder: ID.into(),
                    reason: "more than 2^32 values in a stripe".into(),
                })?;
                positions.push(position);
                bits.push(x.to_bits64());
            }
        }
        integers.push(previous);
        if per_value {
            exponents.push((exponent + EXPONENT_BIAS) as u8);
        }
    }

    let mut out = Vec::new();
    if let Layout::Places(places) = layout {
        out.extend([FIXED_PLACES, places as u8]);
    } else {
        out.push(FIXED_DIGITS);
        push_section(&mut out, &compress(&exponents)?)?;
    }
    if positions.is_empty() {
        push_section(&mut out, &[])?;
    } else {
        push_section(&mut out, &compress(&positions)?)?;
        push_section(&mut out, &compress(&bits)?)?;
    }
    out.extend(compress(&integers)?);
    Ok((out, positions.len()))
}

fn decode_decimals<F: Float>(layout: u8, mut src: &[u8]) -> Result<Vec<F>> {
    // Either one exponent for all values, or one for each.
    let (shared, exponents) = match layout {
        FIXED_PLACES => {
            let (&places, rest) = src.split_first().ok_or_else(|| corrupt("truncated"))?;
            src = rest;
            (places as usize + EXPONENT_BIAS as usize, None)
        }
        FIXED_DIGITS => (0, Some(decompress::<u8>(take_section(&mut src)?)?)),
        other => return Err(corrupt(&format!("unknown layout {other}"))),
    };
    let positions = take_section(&mut src)?;
    let exceptions = if positions.is_empty() {
        None
    } else {
        Some((decompress::<u32>(positions)?, take_section(&mut src)?))
    };
    let integers = decompress::<i64>(src)?;

    let mut out: Vec<F> = match exponents {
        None => {
            let divisor = *DIVISOR
                .get(shared)
                .ok_or_else(|| corrupt("exponent out of range"))?;
            integers
                .iter()
                .map(|&m| F::from_f64(m as f64 / divisor))
                .collect()
        }
        Some(exponents) => {
            if exponents.len() != integers.len()
                || exponents.iter().any(|&e| e as usize >= DIVISOR.len())
            {
                return Err(corrupt("exponents do not match the values"));
            }
            integers
                .iter()
                .zip(&exponents)
                .map(|(&m, &e)| F::from_f64(decode_one(m, e as usize)))
                .collect()
        }
    };
    if let Some((positions, bits)) = exceptions {
        let bits = decompress::<u64>(bits)?;
        if bits.len() != positions.len() {
            return Err(corrupt("exceptions do not match their positions"));
        }
        for (position, bits) in positions.into_iter().zip(bits) {
            let slot = out
                .get_mut(position as usize)
                .ok_or_else(|| corrupt("exception out of range"))?;
            *slot = F::from_bits64(bits).ok_or_else(|| corrupt("exception is not an f32"))?;
        }
    }
    Ok(out)
}

fn push_section(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    let len = u32::try_from(bytes.len()).map_err(|_| HeliumError::CoderFailed {
        coder: ID.into(),
        reason: "section exceeds 4 GiB".into(),
    })?;
    out.extend(len.to_le_bytes());
    out.extend(bytes);
    Ok(())
}

fn take_section<'a>(src: &mut &'a [u8]) -> Result<&'a [u8]> {
    let (len, rest) = src
        .split_first_chunk::<4>()
        .ok_or_else(|| corrupt("truncated"))?;
    let len = u32::from_le_bytes(*len) as usize;
    let (section, rest) = rest
        .split_at_checked(len)
        .ok_or_else(|| corrupt("truncated"))?;
    *src = rest;
    Ok(section)
}

fn compress<T: Number>(values: &[T]) -> Result<Vec<u8>> {
    let config = ChunkConfig::default().with_enable_8_bit(true);
    simple_compress(values, &config).map_err(|e| HeliumError::CoderFailed {
        coder: ID.into(),
        reason: e.to_string(),
    })
}

fn decompress<T: Number>(bytes: &[u8]) -> Result<Vec<T>> {
    simple_decompress(bytes).map_err(|e| corrupt(&e.to_string()))
}

fn corrupt(reason: &str) -> HeliumError {
    HeliumError::Corrupted {
        coder: ID.into(),
        reason: reason.into(),
    }
}

impl Coder for DecimalFloat {
    fn id(&self) -> &'static str {
        ID
    }
    fn kind(&self) -> CoderKind {
        CoderKind::Block
    }
    fn accepted_input_type(&self) -> DataType {
        self.data_type
    }
    fn produced_output_type(&self) -> DataType {
        DataType::Bytes
    }
}

impl BlockCoder for DecimalFloat {
    fn encode_block(&self, input: &ColumnData) -> Result<ColumnData> {
        let bytes = match (self.data_type, input) {
            (DataType::F32, ColumnData::F32(xs)) => self.encode_floats(xs, ColumnData::F32)?,
            (DataType::F64, ColumnData::F64(xs)) => self.encode_floats(xs, ColumnData::F64)?,
            _ => return Err(self.wrong_type()),
        };
        Ok(ColumnData::Bytes(bytes))
    }

    fn decode_block(&self, input: &ColumnData) -> Result<ColumnData> {
        let ColumnData::Bytes(src) = input else {
            return Err(HeliumError::RuntimeType {
                coder: ID.into(),
                expected: DataType::Bytes,
            });
        };
        let (&layout, body) = src.split_first().ok_or_else(|| corrupt("empty input"))?;
        if layout == PLAIN {
            return self.plain.decode_block(&ColumnData::Bytes(body.to_vec()));
        }
        Ok(match self.data_type {
            DataType::F32 => ColumnData::F32(decode_decimals(layout, body)?),
            _ => ColumnData::F64(decode_decimals(layout, body)?),
        })
    }
}
