//! Segment headers (spec 5.3).
//!
//! 64 bytes: magic "DLOGSEG\0" @0 | version u16 @8 (= 1) | kind u8 @10 | reserved u8 @11 | crc u32 @12 (salted with
//! the header's own salt over bytes 0..12 and 16..64) | id u64 @16 | salt u64 @24 | generation u64 @32 |
//! first_seq u64 @40 | activated_at i64 @48 | expires_at i64 @56. Little-endian.

pub(crate) const HEADER_LEN: u64 = 64;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SegmentKind {
    Main = 1,
    Reap = 2,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Activation {
    pub generation: u64,
    pub first_seq: u64,
    pub activated_at: i64,
    pub expires_at: i64,
}

/// `activation` is `None` exactly when the four activation fields are all zero (a spare).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct SegmentHeader {
    pub kind: SegmentKind,
    pub id: u64,
    pub salt: u64,
    pub activation: Option<Activation>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum HeaderParse {
    Valid(SegmentHeader),
    AllZero,
    Damaged,
    UnsupportedVersion(u16),
}

impl SegmentHeader {
    pub(crate) fn encode(&self) -> [u8; 64] {
        todo!("G1 unit B")
    }

    /// Checks the CRC before the version.
    pub(crate) fn decode(bytes: &[u8; 64]) -> HeaderParse {
        let _ = bytes;
        todo!("G1 unit B")
    }
}
