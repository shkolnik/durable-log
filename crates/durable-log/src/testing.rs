//! Test support: a frame scanner over a journal directory. Feature `fault-injection` only; not a stable API.

use std::path::Path;

use crate::storage::Storage;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ScannedKind {
    Record,
    ReapRef,
    Checkpoint,
    Reaped,
    GenerationStart,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ScannedFrame {
    pub segment: u64,
    pub offset: u64,
    pub kind: ScannedKind,
    pub generation: u64,
    pub seq: u64,
    pub payload: Vec<u8>,
}

/// Reads the salt from `generations`, then walks every main segment's valid frames in id order. Each segment stops at
/// the first zero or invalid head. No validation beyond the CRC.
pub fn scan_main(storage: &dyn Storage, dir: &Path) -> std::io::Result<Vec<ScannedFrame>> {
    let _ = (storage, dir);
    todo!("G1 unit B")
}

/// `(reap id, generation, seq, body)`.
pub type ReapBody = (u64, u64, u64, Vec<u8>);

/// Every valid reap body frame.
pub fn reap_bodies(storage: &dyn Storage, dir: &Path) -> std::io::Result<Vec<ReapBody>> {
    let _ = (storage, dir);
    todo!("G1 unit B")
}
