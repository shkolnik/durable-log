//! Frames (spec 5.2).
//!
//! A 28-byte head shared by main and reap frames; frames start at 8-byte aligned offsets. Little-endian.
//! - main: magic u16 @0 (0xD1A6) | kind u8 @2 | codec u8 @3 (0) | len u32 @4 | generation u64 @8 | seq u64 @16 |
//!   crc u32 @24 (salted over bytes 0..24 and the payload). Seq-less kinds carry seq 0.
//! - reap body: magic u16 @0 (0xD1A7) | reserved u16 @2 | len u32 @4 | generation @8 | seq @16 | crc @24.

pub(crate) const FRAME_HEAD: usize = 28;
/// Room for one `Checkpoint` (88 bytes) and one `Reaped` (48 bytes) frame.
pub(crate) const RESERVED_TAIL: u64 = 136;
pub(crate) const MAIN_MAGIC: u16 = 0xD1A6;
pub(crate) const REAP_MAGIC: u16 = 0xD1A7;

/// `align8(FRAME_HEAD + payload_len)`
pub(crate) fn frame_len(payload_len: usize) -> usize {
    let _ = payload_len;
    todo!("G1 unit B")
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum FrameKind {
    Record = 1,
    ReapRef = 2,
    Checkpoint = 3,
    Reaped = 4,
    GenerationStart = 5,
}

/// 28 bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct ReapRef {
    pub reap_id: u64,
    pub offset: u64,
    pub len: u32,
    pub expiry: i64,
}

/// 56 bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) struct CheckpointState {
    pub certified_generation: u64,
    pub certified_seq: u64,
    pub segment_id: u64,
    pub end_offset: u64,
    pub reaped_through: u64,
    pub next_reap_id: u64,
    pub clock_reading: i64,
}

/// 88 bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct GenerationStart {
    pub generation: u64,
    pub first_seq: u64,
    pub prev_generation: u64,
    pub prev_last_seq: u64,
    pub state: CheckpointState,
}

/// 16 bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Reaped {
    pub through: u64,
    pub clock_reading: i64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Payload<'a> {
    Record(&'a [u8]),
    ReapRef(ReapRef),
    Checkpoint(CheckpointState),
    Reaped(Reaped),
    GenerationStart(GenerationStart),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct MainFrame<'a> {
    pub generation: u64,
    pub seq: u64,
    pub payload: Payload<'a>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum HeadParse {
    Frame { kind: u8, len: u32, generation: u64, seq: u64 },
    Zero,
    Invalid,
}

/// Appends the frame and its zero padding to `out`.
pub(crate) fn encode_main(salt: u64, frame: &MainFrame<'_>, out: &mut Vec<u8>) {
    let _ = (salt, frame, out);
    todo!("G1 unit B")
}

pub(crate) fn encode_reap_body(salt: u64, generation: u64, seq: u64, body: &[u8], out: &mut Vec<u8>) {
    let _ = (salt, generation, seq, body, out);
    todo!("G1 unit B")
}

/// Checks the magic only; any kind passes through, so a frame with a valid CRC and an unknown kind can be reported as
/// `UnsupportedFormat`. Callers bound `len` by the bytes left in the segment before reading the payload.
pub(crate) fn parse_head(head: &[u8; FRAME_HEAD], expect_reap: bool) -> HeadParse {
    let _ = (head, expect_reap);
    todo!("G1 unit B")
}

pub(crate) fn check_frame(salt: u64, head: &[u8; FRAME_HEAD], payload: &[u8]) -> bool {
    let _ = (salt, head, payload);
    todo!("G1 unit B")
}

/// `None` for an unknown kind or a payload of the wrong size.
pub(crate) fn decode_payload(kind: u8, payload: &[u8]) -> Option<Payload<'_>> {
    let _ = (kind, payload);
    todo!("G1 unit B")
}
