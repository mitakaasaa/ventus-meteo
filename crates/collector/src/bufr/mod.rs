//! Decoder of BUFR (FM 94, edition 4), the binary format of WMO in which weather services exchange
//! reports.
//!
//! A message describes its own data: it has a list of descriptors, and the values follow one after
//! another without separators. To read any of them one needs the widths of all those before it,
//! that is, the complete WMO tables ([`Tables`]). The decoder does not know what the elements mean:
//! it returns a stream (subset, descriptor, value), and the meaning is up to whoever reads it.
//!
//! A descriptor `FXXYYY` is a decimal number, as in the documentation: `012101`, `307080`.

use std::collections::HashMap;

use thiserror::Error;

/// WMO tables (version 47, <https://github.com/wmo-im/BUFR4>, MIT licence, © 2020–2024 WMO); built
/// by `tables/generate.py`.
const TABLE_B: &str = include_str!("tables/b.csv");
const TABLE_D: &str = include_str!("tables/d.csv");
/// Local elements of DWD, from ecCodes (ECMWF, Apache 2.0).
const TABLE_B_DWD: &str = include_str!("tables/b_dwd.csv");
/// Elements that used to have another width: Russia, Belarus and Kazakhstan write their reports by
/// version 13. From ecCodes too.
const TABLE_B_OLD: &str = include_str!("tables/b_old.csv");
/// The oldest version whose differences are known; even older ones are read as this one.
const OLDEST_VERSION: u8 = 13;
/// Number of DWD among the WMO centres: each centre has local elements of its own.
const CENTRE_DWD: u16 = 78;

/// No message has this many values: its replication counters are damaged or forged. A replication
/// may take not a single bit of data, and without a limit parsing would never end.
const MAX_VALUES: usize = 5_000_000;
/// Nesting depth: the WMO tables have up to ten.
const MAX_DEPTH: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum BufrError {
    #[error("message is truncated")]
    Truncated,
    #[error("message has no end section")]
    NoEnd,
    #[error("edition {0} is not supported")]
    Edition(u8),
    #[error("descriptor {0:06} is not in the tables")]
    Unknown(u32),
    #[error("descriptor {0:06} is not supported")]
    Unsupported(u32),
    #[error("bad replication")]
    Replication,
    #[error("too many values")]
    TooLong,
    #[error("bad table line {0:?}")]
    Table(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Number,
    /// A code from a table or flags: the width and scale operators do not apply to them.
    Code,
    Text,
}

#[derive(Debug, Clone, Copy)]
struct Element {
    scale: i32,
    reference: i64,
    bits: u32,
    kind: Kind,
}

/// Tables B (elements) and D (sequences).
#[derive(Debug)]
pub struct Tables {
    elements: HashMap<u32, Element>,
    dwd: HashMap<u32, Element>,
    /// By table version and descriptor.
    old: HashMap<(u8, u32), Element>,
    sequences: HashMap<u32, Vec<u32>>,
}

impl Tables {
    pub fn embedded() -> Result<Self, BufrError> {
        Ok(Self {
            elements: elements(TABLE_B)?,
            dwd: elements(TABLE_B_DWD)?,
            old: lines(TABLE_B_OLD)
                .map(|line| {
                    let old = line.split_once(',').and_then(|(version, rest)| {
                        let (descriptor, element) = element(rest)?;
                        Some(((version.parse().ok()?, descriptor), element))
                    });
                    old.ok_or_else(|| BufrError::Table(line.to_owned()))
                })
                .collect::<Result<_, _>>()?,
            sequences: lines(TABLE_D)
                .map(|line| {
                    sequence(line).ok_or_else(|| BufrError::Table(line.chars().take(40).collect()))
                })
                .collect::<Result<_, _>>()?,
        })
    }

    fn element(&self, origin: Origin, descriptor: u32) -> Option<Element> {
        let version = origin.version.max(OLDEST_VERSION);
        self.old
            .get(&(version, descriptor))
            .or_else(|| self.elements.get(&descriptor))
            .or_else(|| {
                let dwd = self.dwd.get(&descriptor);
                dwd.filter(|_| origin.centre == CENTRE_DWD)
            })
            .copied()
    }
}

/// Who composed the message and by which version of the WMO tables: the widths of the elements
/// depend on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Origin {
    pub centre: u16,
    pub version: u8,
}

fn lines(table: &str) -> impl Iterator<Item = &str> {
    table
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
}

fn elements(table: &str) -> Result<HashMap<u32, Element>, BufrError> {
    lines(table)
        .map(|line| element(line).ok_or_else(|| BufrError::Table(line.to_owned())))
        .collect()
}

fn element(line: &str) -> Option<(u32, Element)> {
    let mut fields = line.split(',');
    let mut next = || fields.next();
    let descriptor = next()?.parse().ok()?;
    let element = Element {
        scale: next()?.parse().ok()?,
        reference: next()?.parse().ok()?,
        bits: next()?.parse().ok()?,
        kind: match next()? {
            "n" => Kind::Number,
            "c" => Kind::Code,
            "s" => Kind::Text,
            _ => return None,
        },
    };
    Some((descriptor, element))
}

fn sequence(line: &str) -> Option<(u32, Vec<u32>)> {
    let (descriptor, parts) = line.split_once(',')?;
    let parts: Result<_, _> = parts.split(' ').map(str::parse).collect();
    Some((descriptor.parse().ok()?, parts.ok()?))
}

/// Value of an element. "No data" (all bits are ones) is [`Value::Missing`].
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Missing,
    Number(f64),
    Text(String),
}

impl Value {
    pub fn number(&self) -> Option<f64> {
        match self {
            Self::Number(value) => Some(*value),
            Self::Missing | Self::Text(_) => None,
        }
    }

    /// A non-empty string without spaces and zero bytes at the ends: they pad it to the needed
    /// length.
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Text(text) => {
                let blank = |c: char| c.is_whitespace() || c.is_control();
                Some(text.trim_matches(blank)).filter(|t| !t.is_empty())
            }
            Self::Missing | Self::Number(_) => None,
        }
    }
}

/// One message, not parsed yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message<'a> {
    pub origin: Origin,
    /// Kind of data (table A): 0 is surface stations.
    pub category: u8,
    /// How many subsets, usually stations.
    pub subsets: usize,
    compressed: bool,
    descriptors: Vec<u32>,
    data: &'a [u8],
}

/// Messages of a file one after another; there may be bulletin headers between them. After an
/// invalid message the search goes on.
pub fn messages(bytes: &[u8]) -> impl Iterator<Item = Result<Message<'_>, BufrError>> {
    let mut rest = bytes;
    std::iter::from_fn(move || {
        let start = rest.windows(4).position(|w| w == b"BUFR")?;
        let found = &rest[start..];
        let message = whole(found).and_then(parse);
        // An invalid one: `BUFR` could have occurred inside data too, so we go on right after it.
        let skip = if message.is_ok() { length(found) } else { None };
        rest = &found[skip.unwrap_or(4)..];
        Some(message)
    })
}

/// Length of the message from its header, if there are that many bytes.
fn length(bytes: &[u8]) -> Option<usize> {
    let length = u24(bytes.get(4..7)?);
    (12..=bytes.len()).contains(&length).then_some(length)
}

fn whole(bytes: &[u8]) -> Result<&[u8], BufrError> {
    let edition = *bytes.get(7).ok_or(BufrError::Truncated)?;
    if edition != 4 {
        return Err(BufrError::Edition(edition));
    }
    let message = &bytes[..length(bytes).ok_or(BufrError::Truncated)?];
    if message.ends_with(b"7777") {
        Ok(message)
    } else {
        Err(BufrError::NoEnd)
    }
}

fn u24(bytes: &[u8]) -> usize {
    bytes.iter().fold(0, |n, b| n << 8 | usize::from(*b))
}

/// A section: its first three bytes are its length. Returns it and everything after it.
fn section(bytes: &[u8], min: usize) -> Result<(&[u8], &[u8]), BufrError> {
    let length = u24(bytes.get(..3).ok_or(BufrError::Truncated)?);
    if length < min {
        return Err(BufrError::Truncated);
    }
    bytes.split_at_checked(length).ok_or(BufrError::Truncated)
}

fn parse(message: &[u8]) -> Result<Message<'_>, BufrError> {
    let (identification, mut rest) = section(&message[8..], 22)?;
    if identification[9] & 0x80 != 0 {
        rest = section(rest, 4)?.1;
    }
    let (description, rest) = section(rest, 7)?;
    let (data, _) = section(rest, 4)?;
    let descriptors = description[7..]
        .as_chunks::<2>()
        .0
        .iter()
        .map(|[high, y]| {
            let (f, x) = (high >> 6, high & 0x3f);
            u32::from(f) * 100_000 + u32::from(x) * 1_000 + u32::from(*y)
        })
        .collect();
    Ok(Message {
        origin: Origin {
            centre: u16::from_be_bytes([identification[4], identification[5]]),
            version: identification[13],
        },
        category: identification[10],
        subsets: usize::from(u16::from_be_bytes([description[4], description[5]])),
        compressed: description[6] & 0x40 != 0,
        descriptors,
        data: &data[4..],
    })
}

impl Message<'_> {
    /// Passes all values to `visit`: (subset number, descriptor, value). In a compressed message
    /// they go by columns, so subsets alternate, but the order of descriptors within each is kept.
    /// On an error a part of the values has already been passed.
    pub fn decode(
        &self,
        tables: &Tables,
        visit: impl FnMut(usize, u32, Value),
    ) -> Result<(), BufrError> {
        let mut decoder = Decoder {
            tables,
            origin: self.origin,
            bits: Bits {
                bytes: self.data,
                position: 0,
            },
            columns: self.compressed.then_some(self.subsets),
            subset: 0,
            operators: Operators::default(),
            values: 0,
            visit,
        };
        if self.compressed {
            return decoder.run(&self.descriptors, 0);
        }
        for subset in 0..self.subsets {
            decoder.subset = subset;
            // Operators apply until the end of the subset.
            decoder.operators = Operators::default();
            decoder.run(&self.descriptors, 0)?;
        }
        Ok(())
    }
}

/// Bits of the data, the most significant first.
struct Bits<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl Bits<'_> {
    /// Up to 64 bits.
    fn read(&mut self, count: u32) -> Result<u64, BufrError> {
        debug_assert!(count <= 64);
        let end = self.position + count as usize;
        if end > self.bytes.len() * 8 {
            return Err(BufrError::Truncated);
        }
        let mut value = 0_u64;
        while self.position < end {
            let byte = u64::from(self.bytes[self.position / 8]);
            let left = 8 - self.position % 8;
            let take = left.min(end - self.position);
            let chunk = (byte >> (left - take)) & ((1 << take) - 1);
            value = value << take | chunk;
            self.position += take;
        }
        Ok(value)
    }

    fn skip(&mut self, count: usize) -> Result<(), BufrError> {
        let end = self.position.saturating_add(count);
        if end > self.bytes.len() * 8 {
            return Err(BufrError::Truncated);
        }
        self.position = end;
        Ok(())
    }

    fn text(&mut self, bytes: usize) -> Result<Value, BufrError> {
        if self.position + bytes * 8 > self.bytes.len() * 8 {
            return Err(BufrError::Truncated);
        }
        let raw: Vec<u8> = (0..bytes)
            .map(|_| self.read(8).map(|b| b as u8))
            .collect::<Result<_, _>>()?;
        if raw.iter().all(|b| *b == 0xff) {
            return Ok(Value::Missing);
        }
        // ASCII by the standard, but names come in both UTF-8 and Latin-1.
        Ok(Value::Text(String::from_utf8(raw).unwrap_or_else(|e| {
            e.as_bytes().iter().map(|b| char::from(*b)).collect()
        })))
    }
}

/// The operators in effect (table C).
#[derive(Debug, Default)]
struct Operators {
    /// 201: addition to the width.
    width: i32,
    /// 202: addition to the scale.
    scale: i32,
    /// 207: raises the precision of everything at once: scale, reference value and width.
    precision: u32,
    /// 208: width of strings, bytes.
    text: Option<u32>,
    /// 203: new reference values of this width are being read.
    new_references: Option<u32>,
    references: HashMap<u32, i64>,
    /// 204: widths of the associated fields (quality) before each element.
    associated: Vec<u32>,
    /// 206: width of the next, local element.
    local: Option<u32>,
}

struct Decoder<'a, F> {
    tables: &'a Tables,
    origin: Origin,
    bits: Bits<'a>,
    /// Number of columns in a compressed message.
    columns: Option<usize>,
    subset: usize,
    operators: Operators,
    values: usize,
    visit: F,
}

impl<F: FnMut(usize, u32, Value)> Decoder<'_, F> {
    fn count(&mut self, values: usize) -> Result<(), BufrError> {
        self.values += values;
        if self.values > MAX_VALUES {
            return Err(BufrError::TooLong);
        }
        Ok(())
    }

    fn run(&mut self, descriptors: &[u32], depth: usize) -> Result<(), BufrError> {
        if depth > MAX_DEPTH {
            return Err(BufrError::TooLong);
        }
        let tables = self.tables;
        let mut rest = descriptors;
        while let [descriptor, after @ ..] = rest {
            rest = after;
            self.count(1)?;
            let (x, y) = (descriptor / 1_000 % 100, descriptor % 1_000);
            match descriptor / 100_000 {
                0 => {
                    self.element(*descriptor)?;
                }
                1 => {
                    let repeats = if y > 0 {
                        y
                    } else {
                        let [counter, after @ ..] = rest else {
                            return Err(BufrError::Replication);
                        };
                        rest = after;
                        // 031011 and 031012 repeat the data itself and not the descriptors.
                        if !matches!(counter, 31_000..=31_002) {
                            return Err(BufrError::Unsupported(*counter));
                        }
                        self.element(*counter)?.ok_or(BufrError::Replication)? as u32
                    };
                    let (body, after) = rest
                        .split_at_checked(x as usize)
                        .ok_or(BufrError::Replication)?;
                    rest = after;
                    for _ in 0..repeats {
                        self.count(1)?;
                        self.run(body, depth + 1)?;
                    }
                }
                2 => self.operator(*descriptor, x, y)?,
                _ => {
                    let sequence = tables.sequences.get(descriptor);
                    let sequence = sequence.ok_or(BufrError::Unknown(*descriptor))?;
                    self.run(sequence, depth + 1)?;
                }
            }
        }
        Ok(())
    }

    fn operator(&mut self, descriptor: u32, x: u32, y: u32) -> Result<(), BufrError> {
        let operators = &mut self.operators;
        let shift = if y == 0 { 0 } else { y as i32 - 128 };
        match (x, y) {
            (1, _) => operators.width = shift,
            (2, _) => operators.scale = shift,
            (3, 0) => operators.references.clear(),
            (3, 255) => operators.new_references = None,
            (3, 1..=64) => operators.new_references = Some(y),
            (4, 0) => {
                operators.associated.pop();
            }
            (4, 1..=64) => operators.associated.push(y),
            (5, _) => {
                // Inserted text.
                self.skip(y as usize * 8, 8)?;
            }
            (6, _) => operators.local = Some(y),
            (7, _) => operators.precision = y,
            (8, _) => operators.text = (y > 0).then_some(y),
            _ => return Err(BufrError::Unsupported(descriptor)),
        }
        Ok(())
    }

    /// Skips a value of `width` bits; in a compressed message, together with its increments.
    fn skip(&mut self, width: usize, unit: usize) -> Result<(), BufrError> {
        self.bits.skip(width)?;
        if self.columns.is_some() {
            self.increments(unit)?;
        }
        Ok(())
    }

    /// Skips the increments of a compressed column. Their width is given in units of `unit` bits:
    /// 8 for text.
    fn increments(&mut self, unit: usize) -> Result<(), BufrError> {
        let width = self.bits.read(6)? as usize * unit;
        self.bits.skip(width * self.columns.unwrap_or(0))
    }

    fn emit(&mut self, descriptor: u32, value: Value) -> Result<(), BufrError> {
        match self.columns {
            None => (self.visit)(self.subset, descriptor, value),
            Some(columns) => {
                self.count(columns)?;
                for subset in 0..columns {
                    (self.visit)(subset, descriptor, value.clone());
                }
            }
        }
        Ok(())
    }

    /// Reads an element and passes it on. Returns the number if it is the same for all subsets:
    /// descriptors are repeated by it.
    fn element(&mut self, descriptor: u32) -> Result<Option<f64>, BufrError> {
        let class = descriptor / 1_000;
        // Replication counters and values of the associated fields themselves have none.
        if class != 31 {
            for i in 0..self.operators.associated.len() {
                self.skip(self.operators.associated[i] as usize, 1)?;
            }
        }
        if let Some(width) = self.operators.local.take() {
            // The width is given in the message; what a local element holds is not always known.
            self.skip(width as usize, 1)?;
            self.emit(descriptor, Value::Missing)?;
            return Ok(None);
        }
        let element = self.tables.element(self.origin, descriptor);
        let element = element.ok_or(BufrError::Unknown(descriptor))?;
        if let Some(width) = self.operators.new_references {
            let raw = self.bits.read(width)?;
            let sign = 1_u64 << (width - 1);
            let magnitude = (raw & (sign - 1)) as i64;
            let reference = if raw & sign == 0 {
                magnitude
            } else {
                -magnitude
            };
            self.operators.references.insert(descriptor, reference);
            if self.columns.is_some() {
                self.increments(1)?;
            }
            return Ok(None);
        }
        if element.kind == Kind::Text {
            self.text(descriptor, element)?;
            return Ok(None);
        }
        self.number(descriptor, element)
    }

    fn text(&mut self, descriptor: u32, element: Element) -> Result<(), BufrError> {
        let bytes = self.operators.text.unwrap_or(element.bits / 8) as usize;
        let value = self.bits.text(bytes)?;
        let Some(columns) = self.columns else {
            return self.emit(descriptor, value);
        };
        let width = self.bits.read(6)? as usize;
        if width == 0 {
            return self.emit(descriptor, value);
        }
        self.count(columns)?;
        for subset in 0..columns {
            let value = self.bits.text(width)?;
            (self.visit)(subset, descriptor, value);
        }
        Ok(())
    }

    fn number(&mut self, descriptor: u32, element: Element) -> Result<Option<f64>, BufrError> {
        let operators = &self.operators;
        let (mut width, mut scale) = (element.bits as i32, element.scale);
        let reference = operators.references.get(&descriptor);
        let mut reference = *reference.unwrap_or(&element.reference) as f64;
        if element.kind == Kind::Number && descriptor / 1_000 != 31 {
            let precision = operators.precision as i32;
            width += operators.width;
            scale += operators.scale + precision;
            reference *= 10_f64.powi(precision);
            // Defined this way in table C: ⌈10·Y / 3⌉ bits.
            width += (10 * precision + 2) / 3;
        }
        let width = u32::try_from(width)
            .ok()
            .filter(|w| (1..=64).contains(w))
            .ok_or(BufrError::Unsupported(descriptor))?;
        // Dividing is more accurate than multiplying by 0.01.
        let value = |raw: u64| {
            let value = raw as f64 + reference;
            if scale >= 0 {
                value / 10_f64.powi(scale)
            } else {
                value * 10_f64.powi(-scale)
            }
        };
        // A one-bit element is "yes or no": it never has the value "no data".
        let missing = |raw: u64, width: u32| width > 1 && raw == u64::MAX >> (64 - width);

        let base = self.bits.read(width)?;
        let common = (!missing(base, width)).then(|| value(base));
        let columns = match self.columns {
            Some(columns) => {
                let increment = self.bits.read(6)? as u32;
                (increment > 0).then_some((columns, increment))
            }
            None => None,
        };
        let Some((columns, increment)) = columns else {
            self.emit(descriptor, common.map_or(Value::Missing, Value::Number))?;
            return Ok(common);
        };
        self.count(columns)?;
        for subset in 0..columns {
            let raw = self.bits.read(increment)?;
            // The increment "no data" is all ones, even if there is a single bit.
            let value = if raw == u64::MAX >> (64 - increment) {
                Value::Missing
            } else {
                Value::Number(value(base.saturating_add(raw)))
            };
            (self.visit)(subset, descriptor, value);
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
