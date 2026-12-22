//! The input of a decoder, read one record at a time: records that follow each other, or
//! the files of 3GPP TS 32.297, which have a header before the first record and before
//! every record.

use std::io::{BufReader, Cursor, Read};

use super::ber::{Decoded, Header, Open, Values};

const CUT_OFF: &str = "the input ends before the record does";

/// Bytes of a file header up to the first part with a variable length.
const FIXED_HEADER: usize = 50;

/// The longest file header: two parts with up to 65,534 bytes, a length, and two bytes
/// for releases.
const MAX_HEADER: usize = FIXED_HEADER + 2 * 65_534 + 2 + 2;

#[derive(Debug)]
pub(super) struct Source<R> {
    /// Bytes that were read to look for a file header, and are not part of one.
    ahead: Cursor<Vec<u8>>,
    input: BufReader<R>,
    pub(super) position: u64,
    file: Option<File>,
    pub(super) warnings: Vec<String>,
}

/// A file of TS 32.297 that is being read.
#[derive(Debug)]
struct File {
    /// Where the next file can start.
    end: u64,
    /// The number of records in its header.
    expected: u32,
    records: u64,
}

impl<R: Read> Source<R> {
    pub(super) fn new(input: R) -> Self {
        Self {
            ahead: Cursor::default(),
            input: BufReader::new(input),
            position: 0,
            file: None,
            warnings: Vec::new(),
        }
    }

    /// Read the next record into the empty `record`. Returns false at the end.
    pub(super) fn read_record(&mut self, record: &mut Vec<u8>) -> Decoded<bool> {
        // A file without records is followed by the next one.
        while self.file_can_start() && self.read_file_header()? {}
        if self.file.is_none() {
            return self.read_plain(record);
        }
        let found = self.read_framed(record)?;
        if found {
            if let Some(file) = &mut self.file {
                file.records += 1;
            }
        } else {
            self.end_file();
        }
        Ok(found)
    }

    fn file_can_start(&self) -> bool {
        match &self.file {
            None => self.position == 0,
            Some(file) => file.end == self.position,
        }
    }

    /// Start the next file. Returns false if there is none.
    fn read_file_header(&mut self) -> Decoded<bool> {
        let mut bytes = Vec::new();
        self.read(FIXED_HEADER as u64, &mut bytes)?;
        let mut header = FileHeader::length(&bytes);
        if let Some(len) = header {
            self.read((len - FIXED_HEADER) as u64, &mut bytes)?;
            header = header.filter(|_| FileHeader::is_valid(&bytes));
        }
        let start = self.position - bytes.len() as u64;
        if header.is_none() {
            // What is left of bytes that were put back before comes after these.
            let at = usize::try_from(self.ahead.position()).unwrap_or(usize::MAX);
            bytes.extend_from_slice(self.ahead.get_ref().get(at..).unwrap_or(&[]));
            self.ahead = Cursor::new(bytes);
            self.position = start;
            return Ok(false);
        }
        self.end_file();
        let lost = bytes.get(47).copied().unwrap_or(0);
        if lost != 0 {
            let count = match (lost & 0x7F, lost & 0x80 != 0) {
                (0, _) => "an unknown number of".to_string(),
                (127, _) => "127 or more".to_string(),
                (count, true) => count.to_string(),
                (count, false) => format!("{count} or more"),
            };
            self.warnings.push(format!(
                "the file header at byte {start} says that {count} records were lost before the file was written"
            ));
        }
        self.file = Some(File {
            end: start + u64::from(number(&bytes, 0)),
            expected: number(&bytes, 18),
            records: 0,
        });
        Ok(true)
    }

    fn end_file(&mut self) {
        if let Some(file) = self.file.take()
            && file.records != u64::from(file.expected)
        {
            self.warnings.push(format!(
                "the file header gives {} records, but the file has {}",
                file.expected, file.records
            ));
        }
    }

    /// A record after its header of 4 or 5 bytes.
    fn read_framed(&mut self, record: &mut Vec<u8>) -> Decoded<bool> {
        let (len, format) = loop {
            record.clear();
            let read = self.read(4, record)?;
            match *record.as_slice() {
                // The end, perhaps of a block that is filled with zeros.
                ref rest if read < 4 && rest.iter().all(|b| *b == 0) => {
                    record.clear();
                    return Ok(false);
                }
                [0, 0, 0, 0] => {}
                [high, low, release, format] => {
                    if release >> 5 == 7 {
                        self.read_all(1, record)?;
                    }
                    break (u16::from_be_bytes([high, low]), format >> 5);
                }
                _ => return Err(CUT_OFF.into()),
            }
        };
        record.clear();
        let encoding = match format {
            2 | 3 => "PER",
            4 => "XER",
            _ => {
                self.read_all(u64::from(len), record)?;
                let mut values = Values { rest: record };
                let found = values.next()?.is_some();
                return if found && values.rest.is_empty() {
                    Ok(true)
                } else {
                    Err("the record does not have the length that its header gives".into())
                };
            }
        };
        Err(format!(
            "the record is encoded with {encoding}, which is not supported"
        ))
    }

    /// A record without a header.
    fn read_plain(&mut self, record: &mut Vec<u8>) -> Decoded<bool> {
        // Some systems fill their blocks with zeros.
        loop {
            let read = self.read(1, record)?;
            match record.first() {
                _ if read == 0 => return Ok(false),
                Some(0) => record.clear(),
                _ => break,
            }
        }
        let mut first = record.first().copied();
        let header = self.header(&mut first, record)?;
        match header.len {
            Some(len) => self.read_all(len, record)?,
            None => {
                let mut open = Open::default();
                while let Some(len) = open.next(&self.header(&mut None, record)?) {
                    self.read_all(len, record)?;
                }
            }
        }
        Ok(true)
    }

    /// `first` is a byte that was read before.
    fn header(&mut self, first: &mut Option<u8>, record: &mut Vec<u8>) -> Decoded<Header> {
        Header::read(|| match first.take() {
            Some(byte) => Ok(byte),
            None => {
                self.read_all(1, record)?;
                record.last().copied().ok_or_else(|| CUT_OFF.to_string())
            }
        })
    }

    fn read_all(&mut self, len: u64, record: &mut Vec<u8>) -> Decoded<()> {
        if self.read(len, record)? == len {
            Ok(())
        } else {
            Err(CUT_OFF.into())
        }
    }

    /// Memory grows with what is there, not with what a length claims.
    fn read(&mut self, len: u64, record: &mut Vec<u8>) -> Decoded<u64> {
        let read = self
            .ahead
            .by_ref()
            .chain(self.input.by_ref())
            .take(len)
            .read_to_end(record)
            .map_err(|e| format!("reading the input: {e}"))? as u64;
        self.position += read;
        Ok(read)
    }
}

/// The header of a file, TS 32.297 clause 6.1.1.
struct FileHeader;

impl FileHeader {
    /// The length of the header that starts with `bytes`, or `None` if it is none.
    fn length(bytes: &[u8]) -> Option<usize> {
        let len = usize::try_from(number(bytes, 4)).ok()?;
        let possible = bytes.len() == FIXED_HEADER
            && (FIXED_HEADER..=MAX_HEADER).contains(&len)
            && number(bytes, 0) as usize >= len;
        possible.then_some(len)
    }

    /// Whether the lengths in a whole header fit together. Other data does not have
    /// this form, so a file needs no option to say that it has headers.
    fn is_valid(bytes: &[u8]) -> bool {
        // Bytes for releases after Rel-9.
        let releases = [8, 9]
            .into_iter()
            .filter(|i| bytes.get(*i).is_some_and(|b| b >> 5 == 7))
            .count();
        let short = |at: usize| match bytes.get(at..) {
            Some([high, low, ..]) => Some(usize::from(u16::from_be_bytes([*high, *low]))),
            _ => None,
        };
        let Some(filter) = short(FIXED_HEADER - 2) else {
            return false;
        };
        let end = FIXED_HEADER + filter;
        // The private extension can be left out together with its length.
        bytes.len() == end + releases
            || short(end).is_some_and(|private| bytes.len() == end + 2 + private + releases)
    }
}

/// Four bytes, highest first; 0 if they are not there.
fn number(bytes: &[u8], at: usize) -> u32 {
    match bytes.get(at..) {
        Some([a, b, c, d, ..]) => u32::from_be_bytes([*a, *b, *c, *d]),
        _ => 0,
    }
}
