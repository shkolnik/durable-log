//! Positions: an opaque (generation, seq) pair (spec section 11).

use crate::error::Result;

/// The generation of a journal open. Every successful open starts a higher one.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Generation(u64);

impl Generation {
    /// The generation number.
    pub fn get(self) -> u64 {
        self.0
    }

    pub(crate) fn new(generation: u64) -> Self {
        Generation(generation)
    }
}

/// Where a record sits in the journal. Orders like the journal: by generation, then by sequence number.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Position {
    generation: Generation,
    seq: u64,
}

impl Position {
    pub(crate) fn new(generation: Generation, seq: u64) -> Self {
        Position { generation, seq }
    }

    /// The generation the record was appended in.
    pub fn generation(&self) -> Generation {
        self.generation
    }

    pub(crate) fn seq(&self) -> u64 {
        self.seq
    }

    /// The 17-byte encoding: a version byte (1), then generation and seq big-endian. Sorts like `Ord`.
    pub fn encode(&self) -> [u8; 17] {
        todo!("G1 unit A")
    }

    /// Decodes [`Position::encode`]'s output. A wrong length or version is `Error::InvalidPosition`.
    pub fn decode(bytes: &[u8]) -> Result<Position> {
        let _ = bytes;
        todo!("G1 unit A")
    }
}

impl std::fmt::Display for Position {
    /// `g{generation}.{seq}`, for example `g8.103`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = f;
        todo!("G1 unit A")
    }
}

impl std::str::FromStr for Position {
    type Err = crate::error::Error;

    fn from_str(s: &str) -> Result<Position> {
        let _ = s;
        todo!("G1 unit A")
    }
}
