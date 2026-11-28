//! Checksummed record log, shared by the write-ahead log and the manifest.
//!
//! ```text
//! record := crc32: u32 LE | len: u32 LE | payload: len bytes
//! crc32  := CRC-32 (IEEE) over the 4 length bytes followed by the payload
//! ```
//!
//! The reader validates records in order and stops at the first one that is incomplete or fails
//! its checksum. Everything before that point is returned; the caller decides whether the bad
//! suffix is a torn tail (truncate and continue) or corruption (refuse to open).

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use crate::coding::{put_u32, read_u32};

pub const HEADER_LEN: usize = 8;
/// Upper bound on a single record. Anything larger is treated as a corrupt length field.
pub const MAX_RECORD_LEN: usize = 1 << 30;

pub fn record_checksum(len_bytes: &[u8], payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(len_bytes);
    h.update(payload);
    h.finalize()
}

/// Appends records to a log file. Each `append` is a single `write` system call of the whole
/// framed record, so a crash can only ever leave the *last* record partially written.
pub struct LogWriter {
    file: File,
    scratch: Vec<u8>,
}

impl LogWriter {
    pub fn create(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().create_new(true).write(true).open(path)?;
        Ok(LogWriter { file, scratch: Vec::new() })
    }

    pub fn append(&mut self, payload: &[u8]) -> io::Result<()> {
        if payload.len() > MAX_RECORD_LEN {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "log record too large"));
        }
        let len_bytes = (payload.len() as u32).to_le_bytes();
        self.scratch.clear();
        put_u32(&mut self.scratch, record_checksum(&len_bytes, payload));
        self.scratch.extend_from_slice(&len_bytes);
        self.scratch.extend_from_slice(payload);
        self.file.write_all(&self.scratch)
    }

    /// Makes every appended record durable (`fdatasync` / `FlushFileBuffers`).
    pub fn sync(&mut self) -> io::Result<()> {
        self.file.sync_data()
    }
}

/// Why a log stopped before its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TailError {
    /// Fewer than 8 bytes left for a header.
    IncompleteHeader,
    /// The header claims more payload bytes than the file holds.
    IncompletePayload,
    /// The checksum does not match.
    ChecksumMismatch,
    /// The length field is implausibly large.
    BadLength,
}

/// Result of scanning a log.
#[derive(Debug)]
pub struct LogContents<'a> {
    pub records: Vec<&'a [u8]>,
    /// Byte length of the valid prefix (offset just past the last good record).
    pub valid_len: u64,
    /// `Some` when the scan stopped before the end of the data.
    pub error: Option<TailError>,
    /// `true` if the bad record does not reach the end of the file, i.e. there are bytes after
    /// it. A torn write can only damage the final record, so this signals real corruption.
    pub mid_log: bool,
}

pub fn read_log(data: &[u8]) -> LogContents<'_> {
    let mut records = Vec::new();
    let mut pos = 0usize;
    let finish =
        |records, pos: usize, error, mid_log| LogContents { records, valid_len: pos as u64, error, mid_log };
    while pos < data.len() {
        let rest = &data[pos..];
        if rest.len() < HEADER_LEN {
            return finish(records, pos, Some(TailError::IncompleteHeader), false);
        }
        let crc = read_u32(rest);
        let len = read_u32(&rest[4..]) as usize;
        if len > MAX_RECORD_LEN {
            return finish(records, pos, Some(TailError::BadLength), false);
        }
        let Some(payload) = rest.get(HEADER_LEN..HEADER_LEN + len) else {
            return finish(records, pos, Some(TailError::IncompletePayload), false);
        };
        if record_checksum(&rest[4..8], payload) != crc {
            let mid_log = rest.len() > HEADER_LEN + len;
            return finish(records, pos, Some(TailError::ChecksumMismatch), mid_log);
        }
        records.push(payload);
        pos += HEADER_LEN + len;
    }
    finish(records, pos, None, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(payloads: &[&[u8]]) -> Vec<u8> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut w = LogWriter::create(&path).unwrap();
        for p in payloads {
            w.append(p).unwrap();
        }
        std::fs::read(&path).unwrap()
    }

    #[test]
    fn roundtrip() {
        let data = frame(&[b"hello", b"", b"world!"]);
        let c = read_log(&data);
        assert_eq!(c.records, vec![&b"hello"[..], b"", b"world!"]);
        assert_eq!(c.error, None);
        assert_eq!(c.valid_len, data.len() as u64);
    }

    #[test]
    fn every_truncation_keeps_complete_prefix() {
        let data = frame(&[b"one", b"two", b"three"]);
        let boundaries = [0usize, 11, 22, 35];
        for cut in 0..=data.len() {
            let c = read_log(&data[..cut]);
            let complete = boundaries.iter().filter(|&&b| b <= cut).count() - 1;
            assert_eq!(c.records.len(), complete, "cut at {cut}");
            assert_eq!(c.valid_len as usize, boundaries[complete]);
            assert_eq!(c.error.is_some(), cut != boundaries[complete]);
            assert!(!c.mid_log);
        }
    }

    #[test]
    fn flipped_byte_detected_and_classified() {
        let data = frame(&[b"one", b"two", b"three"]);
        let mut bad = data.clone();
        bad[11 + 9] ^= 0x40; // inside the payload of record 2
        let c = read_log(&bad);
        assert_eq!(c.records.len(), 1);
        assert_eq!(c.error, Some(TailError::ChecksumMismatch));
        assert!(c.mid_log, "record 3 follows the damaged record");

        let mut bad_last = data.clone();
        let n = bad_last.len();
        bad_last[n - 1] ^= 1;
        let c = read_log(&bad_last);
        assert_eq!(c.records.len(), 2);
        assert!(!c.mid_log);
    }
}
