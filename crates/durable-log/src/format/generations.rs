//! The `generations` file (spec 5.5, 5.6).
//!
//! Header, 32 bytes: magic "DLOGGEN\0" @0 | version u16 @8 | reserved u16 @10 | crc u32 @12 (salted over 0..12 and
//! 16..32) | salt u64 @16 | reserved u64 @24. Entries, 32 bytes each from offset 32: generation u64 @0 |
//! first_seq u64 @8 | reserved 12 bytes @16 | crc u32 @28 (salted over 0..28). Little-endian.

use std::path::Path;

use crate::error::Result;
use crate::position::Position;
use crate::storage::Storage;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct GenEntry {
    pub generation: u64,
    pub first_seq: u64,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct Generations {
    pub salt: u64,
    pub entries: Vec<GenEntry>,
    /// The last entry on disk had a bad CRC; the next `append` writes over it.
    pub torn_tail: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum PosClass {
    Survived,
    Lost { ended_at: Option<Position> },
    Unknown,
}

impl Generations {
    /// Writes the header and syncs it.
    pub(crate) fn create(storage: &dyn Storage, path: &Path, salt: u64) -> Result<Generations> {
        let _ = (storage, path, salt);
        todo!("G1 unit B")
    }

    /// A bad last entry sets `torn_tail`; any other damage is `Corrupt`.
    pub(crate) fn load(storage: &dyn Storage, path: &Path) -> Result<Generations> {
        let _ = (storage, path);
        todo!("G1 unit B")
    }

    /// Rewrites the header and every entry in place, then syncs (spec 8.2).
    pub(crate) fn rewrite(&self, storage: &dyn Storage, path: &Path) -> Result<()> {
        let _ = (storage, path);
        todo!("G1 unit B")
    }

    /// Writes at `32 + 32 * entries.len()` (over a torn entry), syncs, clears `torn_tail`.
    pub(crate) fn append(&mut self, storage: &dyn Storage, path: &Path, entry: GenEntry) -> Result<()> {
        let _ = (storage, path, entry);
        todo!("G1 unit B")
    }

    /// Unknown: no entry for the generation, seq below its first seq, or (last entry) seq at or above
    /// `current_next_seq`. Lost: a next entry exists and seq is at or above its first seq; `ended_at` is
    /// `(g, next.first_seq - 1)`, or `None` when that is below g's first seq. Otherwise Survived.
    pub(crate) fn classify(&self, position: Position, current_next_seq: u64) -> PosClass {
        let _ = (position, current_next_seq);
        todo!("G1 unit B")
    }
}
