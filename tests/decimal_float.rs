//! The `decimal_float` coder: exact round trips, sizes, and damaged input.

use helium::optimizer::Optimizer;
use helium::schema::encodings::default_encodings;
use helium::{
    BlockCoder, CoderRegistry, CoderSpec, ColumnData, DataType, DecimalFloat, LogicalColumn,
    LogicalType, Pipeline,
};

/// SplitMix64: enough randomness for test data, and the same on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// In `0.0..1.0`.
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// A slowly changing value between about 0.001 and 100, like the speed of a car.
fn speeds(n: usize) -> Vec<f64> {
    let mut rng = Rng(1);
    let mut log = 0.0;
    (0..n)
        .map(|_| {
            log = (log + rng.unit() - 0.5f64).clamp(-7.0, 4.6);
            f64::exp(log)
        })
        .collect()
}

/// `x` after being written with `digits` significant digits, like `%g`.
fn written(x: f64, digits: usize) -> f64 {
    format!("{x:.*e}", digits - 1).parse().unwrap()
}

fn encode(id: &str, column: &ColumnData) -> Vec<u8> {
    let data_type = column.data_type();
    let stage = CoderRegistry::default()
        .build(&CoderSpec::new(id), data_type)
        .unwrap();
    let pipeline = Pipeline::new(data_type, vec![stage]).unwrap();
    let encoded = pipeline.encode(column.clone()).unwrap();
    let ColumnData::Bytes(bytes) = &encoded else {
        panic!("expected bytes");
    };
    let bytes = bytes.clone();
    let decoded = pipeline.decode(encoded).unwrap();
    // Compare bits: NaN is not equal to itself, and -0.0 equals 0.0.
    match (column, &decoded) {
        (ColumnData::F64(a), ColumnData::F64(b)) => {
            assert!(
                a.iter()
                    .map(|x| x.to_bits())
                    .eq(b.iter().map(|x| x.to_bits()))
            );
        }
        (ColumnData::F32(a), ColumnData::F32(b)) => {
            assert!(
                a.iter()
                    .map(|x| x.to_bits())
                    .eq(b.iter().map(|x| x.to_bits()))
            );
        }
        _ => panic!("wrong type"),
    }
    bytes
}

const SPECIAL: [f64; 12] = [
    f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
    -0.0,
    0.0,
    f64::MAX,
    f64::MIN_POSITIVE,
    5e-324,
    1e22,
    1e23,
    9_007_199_254_740_993.0,
    0.1 + 0.2,
];

#[test]
fn exact_for_any_floats() {
    let mut rng = Rng(2);
    // Around the length where the encoder starts to sample.
    for n in [0, 1, 2, 100, 8191, 8192, 8193, 30_000] {
        let speeds = speeds(n);
        let columns: Vec<Vec<f64>> = vec![
            speeds.clone(),
            speeds.iter().map(|&x| written(x, 6)).collect(),
            speeds.iter().map(|&x| written(x * 1e12, 6)).collect(),
            speeds.iter().map(|&x| written(x * -1e-20, 15)).collect(),
            speeds
                .iter()
                .map(|&x| (x * 1000.0).round() / 1000.0)
                .collect(),
            speeds.iter().map(|&x| (x * 1000.0).round()).collect(),
            (0..n).map(|_| f64::from_bits(rng.next())).collect(),
            vec![f64::NAN; n],
            vec![-0.0; n],
            // Special values among decimals.
            speeds
                .iter()
                .enumerate()
                .map(|(i, &x)| {
                    if i % 37 == 5 {
                        SPECIAL[i % 12]
                    } else {
                        written(x, 6)
                    }
                })
                .collect(),
            (0..n).map(|i| SPECIAL[i % 12]).collect(),
        ];
        for column in columns {
            encode(
                "decimal_float",
                &ColumnData::F32(column.iter().map(|&x| x as f32).collect()),
            );
            encode("decimal_float", &ColumnData::F64(column));
        }
    }
}

/// Sizes of a column with `decimal_float` and with `pcodec`.
fn sizes(column: &ColumnData) -> (f64, f64) {
    let size = |id| encode(id, column).len() as f64;
    (size("decimal_float"), size("pcodec"))
}

#[test]
fn smaller_than_pcodec_for_decimals() {
    let speeds = speeds(50_000);
    for (digits, limit) in [(4, 0.9), (6, 0.75)] {
        let column = speeds.iter().map(|&x| written(x, digits)).collect();
        let (decimal, pco) = sizes(&ColumnData::F64(column));
        assert!(
            decimal < limit * pco,
            "{digits} digits: {decimal} against {pco}"
        );
    }
    let places = speeds.iter().map(|&x| (x * 1e5).round() / 1e5).collect();
    let (decimal, pco) = sizes(&ColumnData::F64(places));
    assert!(decimal < pco, "5 places: {decimal} against {pco}");
}

#[test]
fn optimizer_and_defaults_use_it() {
    let column = speeds(20_000).iter().map(|&x| written(x, 6)).collect();
    let schema = Optimizer::new()
        .optimize(vec![(
            "speed".into(),
            LogicalType::Primitive {
                data_type: DataType::F64,
            },
            LogicalColumn::Primitive(ColumnData::F64(column)),
        )])
        .unwrap();
    let expected = vec![vec![CoderSpec::new("decimal_float")]];
    assert_eq!(schema.columns[0].encodings, expected);
    for data_type in [DataType::F32, DataType::F64] {
        let lt = LogicalType::Primitive { data_type };
        assert_eq!(default_encodings(&lt), expected);
    }
}

#[test]
fn one_byte_more_than_pcodec_at_worst() {
    let mut rng = Rng(3);
    let noise: Vec<f64> = (0..50_000).map(|_| rng.unit()).collect();
    // The beginning looks like decimals, the parts between the samples do not.
    let mixed: Vec<f64> = (0..200_000)
        .map(|i| {
            let x = rng.unit();
            let sampled = [0, 65_984, 131_968, 197_952]
                .iter()
                .any(|&start| (start..start + 2048).contains(&i));
            if sampled {
                (x * 100.0).round() / 100.0
            } else {
                x
            }
        })
        .collect();
    for column in [noise, mixed] {
        let (decimal, pco) = sizes(&ColumnData::F64(column));
        assert!(decimal <= pco + 1.0, "{decimal} against {pco}");
    }
}

#[test]
fn damaged_input_is_an_error() {
    let decimals: Vec<f64> = speeds(500)
        .into_iter()
        .enumerate()
        .map(|(i, x)| if i == 7 { f64::NAN } else { written(x, 6) })
        .collect();
    let places = decimals
        .iter()
        .map(|&x| (x * 100.0).round() / 100.0)
        .collect();
    let coder = DecimalFloat::new(DataType::F64).unwrap();
    for column in [decimals, places] {
        let bytes = encode("decimal_float", &ColumnData::F64(column));
        assert_ne!(bytes[0], 0, "expected one of the decimal layouts");
        let decode = |bytes: &[u8]| coder.decode_block(&ColumnData::Bytes(bytes.to_vec()));
        for len in 0..bytes.len() {
            assert!(decode(&bytes[..len]).is_err(), "cut to {len} bytes");
        }
        let mut unknown = bytes.clone();
        unknown[0] = 9;
        assert!(decode(&unknown).is_err());
        // The other layout reads the sections in the wrong places.
        let mut swapped = bytes.clone();
        swapped[0] = 3 - swapped[0];
        assert!(decode(&swapped).is_err());
    }
    // An exponent beyond the table.
    let mut bytes = encode("decimal_float", &ColumnData::F64(vec![0.25; 300]));
    if bytes[0] == 1 {
        bytes[1] = 200;
        assert!(coder.decode_block(&ColumnData::Bytes(bytes)).is_err());
    }
}

#[test]
fn only_floats() {
    assert!(DecimalFloat::new(DataType::I64).is_err());
    assert!(DecimalFloat::new(DataType::Bytes).is_err());
}
