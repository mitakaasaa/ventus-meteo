use super::*;

const SYNOP: &[u8] = include_bytes!("../../tests/fixtures/dwd_synop.bufr");

fn values(message: &Message, tables: &Tables) -> Vec<(usize, u32, Value)> {
    let mut values = Vec::new();
    message
        .decode(tables, |subset, descriptor, value| {
            values.push((subset, descriptor, value));
        })
        .expect("decodes");
    values
}

/// Values of an element for each subset, the first one in it.
fn column(values: &[(usize, u32, Value)], descriptor: u32) -> Vec<Value> {
    let subsets = values.iter().map(|v| v.0).max().map_or(0, |n| n + 1);
    (0..subsets)
        .filter_map(|subset| {
            let mut own = values.iter().filter(|v| v.0 == subset);
            own.find(|v| v.1 == descriptor).map(|v| v.2.clone())
        })
        .collect()
}

#[test]
fn values_match_eccodes() {
    let tables = Tables::embedded().expect("tables");
    let found: Vec<_> = messages(SYNOP).collect::<Result<_, _>>().expect("valid");
    // DWD (local elements), Czechia, Armenia (table version 13), Crimea (compressed, 4 stations).
    let origins: Vec<_> = found.iter().map(|m| (m.origin.centre, m.subsets)).collect();
    assert_eq!(origins[..3], [(78, 1), (89, 1), (4, 1)]);
    assert_eq!(found[2].origin.version, 13);
    assert_eq!(found[3].subsets, 4);
    assert!(found[3].compressed);

    let number = |value: f64| Value::Number(value);
    let german = values(&found[0], &tables);
    assert_eq!(column(&german, 1_002), [number(356.0)]);
    assert_eq!(column(&german, 12_101), [number(279.45)]);
    assert_eq!(column(&german, 20_001), [number(45_520.0)]);

    let compressed = values(&found[3], &tables);
    assert_eq!(
        column(&compressed, 12_101),
        [278.45, 280.35, 276.95, 278.05].map(number)
    );
    assert_eq!(
        column(&compressed, 10_051),
        [
            number(101_930.0),
            number(101_960.0),
            number(102_240.0),
            Value::Missing
        ]
    );
    assert_eq!(
        column(&compressed, 1_015)[1].text(),
        Some("Simferopol"),
        "padding is cut"
    );
}

/// A file where a message is cut off or damaged: an error and not a panic, and the others are
/// intact.
#[test]
fn damaged_bytes_are_errors_not_panics() {
    let tables = Tables::embedded().expect("tables");
    for end in 0..SYNOP.len() {
        for message in messages(&SYNOP[..end]).flatten() {
            let _ = message.decode(&tables, |_, _, _| {});
        }
    }
    assert_eq!(
        messages(&SYNOP[..SYNOP.len() - 20]).last(),
        Some(Err(BufrError::Truncated))
    );
    // Pseudorandom damage: the set of cases is the same from run to run.
    let mut seed = 1_u32;
    let mut random = |below: usize| {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (seed >> 8) as usize % below
    };
    for _ in 0..20_000 {
        let mut bytes = SYNOP.to_vec();
        for _ in 0..=random(3) {
            let at = random(bytes.len());
            bytes[at] = random(256) as u8;
        }
        for message in messages(&bytes).flatten() {
            let _ = message.decode(&tables, |_, _, _| {});
        }
    }
}

/// A message made only of descriptors and data.
fn message(descriptors: &[u32], data: &[u8]) -> Vec<u8> {
    let u24 = |n: usize| [(n >> 16) as u8, (n >> 8) as u8, n as u8];
    let mut identification = vec![0; 22];
    identification[..3].copy_from_slice(&u24(22));
    identification[13] = 40;
    let mut description = u24(7 + descriptors.len() * 2).to_vec();
    description.extend([0, 0, 1, 0x80]);
    for d in descriptors {
        description.push((((d / 100_000) << 6) | (d / 1_000 % 100)) as u8);
        description.push((d % 1_000) as u8);
    }
    let mut section = u24(4 + data.len()).to_vec();
    section.push(0);
    section.extend(data);
    let body = [identification, description, section, b"7777".to_vec()].concat();
    let mut message = b"BUFR".to_vec();
    message.extend(u24(8 + body.len()));
    message.push(4);
    message.extend(body);
    message
}

fn decoded(descriptors: &[u32], data: &[u8]) -> Result<Vec<(u32, Value)>, BufrError> {
    let tables = Tables::embedded().expect("tables");
    let bytes = message(descriptors, data);
    let message = messages(&bytes).next().expect("found").expect("valid");
    let mut values = Vec::new();
    message.decode(&tables, |_, d, v| values.push((d, v)))?;
    Ok(values)
}

#[test]
fn operators_change_width_scale_and_reference() {
    // 012101: 16 bits, scale 2. With 201130 and 202129: 18 bits, scale 3.
    let wide = decoded(
        &[201_130, 202_129, 12_101],
        &[0b0100_0011, 0b0000_1010, 0b1000_0000],
    );
    let raw = f64::from(0b01_0000_1100_0010_1010_u32);
    assert_eq!(wide, Ok(vec![(12_101, Value::Number(raw / 1_000.0))]));
    // 203008: a new reference value, −5 (the most significant bit is the sign), then the value
    // itself.
    let shifted = decoded(
        &[203_008, 12_101, 203_255, 12_101],
        &[0b1000_0101, 0x00, 0x69],
    );
    assert_eq!(shifted, Ok(vec![(12_101, Value::Number(1.0))]));
}

#[test]
fn delayed_replication_repeats_as_many_times_as_the_data_says() {
    // The counter 031001 is 8 bits: two values of 001001 (7 bits).
    let twice = decoded(&[101_000, 31_001, 1_001], &[2, 0b0000_0010, 0b0000_1100]);
    let numbers = twice.map(|v| v.iter().filter_map(|(_, v)| v.number()).collect::<Vec<_>>());
    assert_eq!(numbers, Ok(vec![2.0, 1.0, 3.0]));
}

/// Nested repetitions of something that takes no space in the data would spin billions of times.
#[test]
fn replication_that_costs_no_data_is_bounded() {
    let bomb = [104_255, 103_255, 102_255, 101_255, 201_000];
    assert_eq!(decoded(&bomb, &[]), Err(BufrError::TooLong));
}

#[test]
fn unknown_descriptor_is_an_error() {
    assert_eq!(decoded(&[63_250], &[0; 8]), Err(BufrError::Unknown(63_250)));
}
