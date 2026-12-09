//! Frames (spec 5.2).
//!
//! A 28-byte head shared by main and reap frames; frames start at 8-byte aligned offsets. Little-endian.
//! - main: magic u16 @0 (0xD1A6) | kind u8 @2 | codec u8 @3 (0) | len u32 @4 | generation u64 @8 | seq u64 @16 |
//!   crc u32 @24 (salted over bytes 0..24 and the payload). Seq-less kinds carry seq 0, except the close mark.
//! - reap body: magic u16 @0 (0xD1A7) | reserved u16 @2 | len u32 @4 | generation @8 | seq @16 | crc @24.

pub(crate) const FRAME_HEAD: usize = 28;
/// Room for one `Checkpoint` (88 bytes) and one `Reaped` (48 bytes) frame.
pub(crate) const RESERVED_TAIL: u64 = 136;
/// The reserve v1 kept: one v1 `Checkpoint` (88 bytes) and one `Reaped` (48 bytes) frame.
#[expect(dead_code, reason = "gate 2 unit A uses it")]
pub(crate) const V1_RESERVED_TAIL: u64 = 136;
/// The seq field of the `Checkpoint` that `close` writes as its last frame (spec 5.2, 9). Every other seq-less
/// frame carries 0. Readers that do not know the mark see an ordinary `Checkpoint`.
pub(crate) const CLOSE_MARK: u64 = 1;
/// The seq field of the `Checkpoint` that a clean open writes first (spec 5.2, 8).
#[expect(dead_code, reason = "gate 2 unit A uses it")]
pub(crate) const OPEN_MARK: u64 = 2;
/// A clean open writes the open mark and zeros up to `E + OPEN_PAD` (spec 8, C7).
pub(crate) const OPEN_PAD: u64 = 4096;
/// Payload size of a `Checkpoint`.
pub(crate) const CHECKPOINT_LEN: usize = 56;
/// Payload size of a `Checkpoint` that v1 wrote.
#[expect(dead_code, reason = "gate 2 unit A uses it")]
pub(crate) const V1_CHECKPOINT_LEN: usize = 56;
/// Payload size of a `GenerationStart`.
pub(crate) const GENERATION_START_LEN: usize = 88;
/// Payload size of a `GenerationStart` that v1 wrote.
#[expect(dead_code, reason = "gate 2 unit A uses it")]
pub(crate) const V1_GENERATION_START_LEN: usize = 88;
/// `GenerationStart` flag bit 0: the frame seals the segment its state names (spec 5.2).
#[expect(dead_code, reason = "gate 2 unit A uses it")]
pub(crate) const GEN_FLAG_SEALS: u64 = 1;
pub(crate) const MAIN_MAGIC: u16 = 0xD1A6;
pub(crate) const REAP_MAGIC: u16 = 0xD1A7;

/// `align8(FRAME_HEAD + payload_len)`
pub(crate) const fn frame_len(payload_len: usize) -> usize {
    (FRAME_HEAD + payload_len).next_multiple_of(8)
}

// Spec C7: the open pad holds at least a `GenerationStart`.
const _: () = assert!(OPEN_PAD as usize >= frame_len(GENERATION_START_LEN));

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum FrameKind {
    Record = 1,
    ReapRef = 2,
    Checkpoint = 3,
    Reaped = 4,
    GenerationStart = 5,
    /// Revision 2: a position given to an observer that panicked (spec 6.2).
    Withdrawn = 6,
    /// Revision 2: main segments up to an id are intentionally deleted (spec 10).
    Trimmed = 7,
}

/// 28 bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct ReapRef {
    pub reap_id: u64,
    pub offset: u64,
    pub len: u32,
    pub expiry: i64,
}

/// `CHECKPOINT_LEN` bytes. Revision 2 adds `trimmed_through` (64 bytes); v1 wrote the first 56.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) struct CheckpointState {
    pub certified_generation: u64,
    pub certified_seq: u64,
    pub segment_id: u64,
    pub end_offset: u64,
    pub reaped_through: u64,
    pub next_reap_id: u64,
    pub clock_reading: i64,
    /// Main segments with an id at or below this are trimmed (spec 10). Not yet encoded; decodes as 0.
    pub trimmed_through: u64,
}

/// `GENERATION_START_LEN` bytes. Revision 2 adds `flags` (104 bytes); v1 wrote 88.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct GenerationStart {
    pub generation: u64,
    pub first_seq: u64,
    pub prev_generation: u64,
    pub prev_last_seq: u64,
    pub state: CheckpointState,
    /// `GEN_FLAG_SEALS` and reserved bits. Not yet encoded; decodes as 0.
    pub flags: u64,
}

/// 16 bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Reaped {
    pub through: u64,
    pub clock_reading: i64,
}

/// 16 bytes. Main segments with an id at or below `through` are intentionally deleted (spec 10).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Trimmed {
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
    /// Empty: the position in the frame's head was burned by an observer panic (spec 6.2).
    #[expect(dead_code, reason = "gate 2 unit A decodes it")]
    Withdrawn,
    #[expect(dead_code, reason = "gate 2 unit A decodes it")]
    Trimmed(Trimmed),
}

/// What `decode_payload` makes of a frame with a valid CRC.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum PayloadParse<'a> {
    Ok(Payload<'a>),
    /// An unknown kind, a wrong payload size for a known kind, or an unknown flag: `UnsupportedFormat`, never a
    /// torn tail. The text says which.
    Unsupported(&'static str),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct MainFrame<'a> {
    pub generation: u64,
    pub seq: u64,
    pub payload: Payload<'a>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum HeadParse {
    /// `kind` is byte 2. `codec` is byte 3 of a main frame (0 = plain); reap frames have no codec (bytes 2..4 are
    /// reserved), so it is 0 there. Recovery reports a nonzero codec as `UnsupportedFormat` after the CRC check.
    Frame {
        kind: u8,
        codec: u8,
        len: u32,
        generation: u64,
        seq: u64,
    },
    Zero,
    Invalid,
}

/// Appends the frame and its zero padding to `out`.
pub(crate) fn encode_main(salt: u64, frame: &MainFrame<'_>, out: &mut Vec<u8>) {
    let mut fixed = Vec::new();
    let (kind, payload): (FrameKind, &[u8]) = match frame.payload {
        Payload::Record(bytes) => (FrameKind::Record, bytes),
        Payload::ReapRef(r) => {
            put_u64s(&mut fixed, &[r.reap_id, r.offset]);
            fixed.extend_from_slice(&r.len.to_le_bytes());
            put_u64s(&mut fixed, &[r.expiry as u64]);
            (FrameKind::ReapRef, &fixed)
        }
        Payload::Checkpoint(s) => {
            put_state(&mut fixed, &s);
            (FrameKind::Checkpoint, &fixed)
        }
        Payload::Reaped(r) => {
            put_u64s(&mut fixed, &[r.through, r.clock_reading as u64]);
            (FrameKind::Reaped, &fixed)
        }
        Payload::GenerationStart(g) => {
            put_u64s(&mut fixed, &[g.generation, g.first_seq, g.prev_generation, g.prev_last_seq]);
            put_state(&mut fixed, &g.state);
            (FrameKind::GenerationStart, &fixed)
        }
        Payload::Withdrawn => (FrameKind::Withdrawn, &[]),
        Payload::Trimmed(t) => {
            put_u64s(&mut fixed, &[t.through, t.clock_reading as u64]);
            (FrameKind::Trimmed, &fixed)
        }
    };
    let head = head_bytes(MAIN_MAGIC, [kind as u8, 0], payload.len(), frame.generation, frame.seq);
    write_frame(salt, head, payload, out);
}

pub(crate) fn encode_reap_body(salt: u64, generation: u64, seq: u64, body: &[u8], out: &mut Vec<u8>) {
    let head = head_bytes(REAP_MAGIC, [0, 0], body.len(), generation, seq);
    write_frame(salt, head, body, out);
}

/// Checks the magic only; any kind passes through, so a frame with a valid CRC and an unknown kind can be reported as
/// `UnsupportedFormat`. Callers bound `len` by the bytes left in the segment before reading the payload.
pub(crate) fn parse_head(head: &[u8; FRAME_HEAD], expect_reap: bool) -> HeadParse {
    if head.iter().all(|&b| b == 0) {
        return HeadParse::Zero;
    }
    let magic = u16::from_le_bytes([head[0], head[1]]);
    if magic != if expect_reap { REAP_MAGIC } else { MAIN_MAGIC } {
        return HeadParse::Invalid;
    }
    HeadParse::Frame {
        kind: head[2],
        codec: if expect_reap { 0 } else { head[3] },
        len: u32::from_le_bytes(head[4..8].try_into().unwrap()),
        generation: le_u64(head, 8),
        seq: le_u64(head, 16),
    }
}

pub(crate) fn check_frame(salt: u64, head: &[u8; FRAME_HEAD], payload: &[u8]) -> bool {
    let len = u32::from_le_bytes(head[4..8].try_into().unwrap());
    let stored = u32::from_le_bytes(head[24..28].try_into().unwrap());
    payload.len() as u64 == u64::from(len) && stored == crate::format::crc::salted(salt, &[&head[0..24], payload])
}

/// `Unsupported` for an unknown kind or a payload of the wrong size.
pub(crate) fn decode_payload(kind: u8, payload: &[u8]) -> PayloadParse<'_> {
    let u = |i: usize| le_u64(payload, 8 * i);
    let state = |at: usize| CheckpointState {
        certified_generation: u(at),
        certified_seq: u(at + 1),
        segment_id: u(at + 2),
        end_offset: u(at + 3),
        reaped_through: u(at + 4),
        next_reap_id: u(at + 5),
        clock_reading: u(at + 6) as i64,
        trimmed_through: 0,
    };
    let p = match (kind, payload.len()) {
        (k, _) if k == FrameKind::Record as u8 => Payload::Record(payload),
        (k, 28) if k == FrameKind::ReapRef as u8 => Payload::ReapRef(ReapRef {
            reap_id: u(0),
            offset: u(1),
            len: u32::from_le_bytes(payload[16..20].try_into().unwrap()),
            expiry: le_u64(payload, 20) as i64,
        }),
        (k, CHECKPOINT_LEN) if k == FrameKind::Checkpoint as u8 => Payload::Checkpoint(state(0)),
        (k, 16) if k == FrameKind::Reaped as u8 => {
            Payload::Reaped(Reaped { through: u(0), clock_reading: u(1) as i64 })
        }
        (k, GENERATION_START_LEN) if k == FrameKind::GenerationStart as u8 => {
            Payload::GenerationStart(GenerationStart {
                generation: u(0),
                first_seq: u(1),
                prev_generation: u(2),
                prev_last_seq: u(3),
                state: state(4),
                flags: 0,
            })
        }
        (k, _) if (FrameKind::Record as u8..=FrameKind::GenerationStart as u8).contains(&k) => {
            return PayloadParse::Unsupported("wrong payload size for its frame kind");
        }
        _ => return PayloadParse::Unsupported("unknown frame kind"),
    };
    PayloadParse::Ok(p)
}

fn le_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn put_u64s(out: &mut Vec<u8>, values: &[u64]) {
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
}

fn put_state(out: &mut Vec<u8>, s: &CheckpointState) {
    put_u64s(
        out,
        &[
            s.certified_generation,
            s.certified_seq,
            s.segment_id,
            s.end_offset,
            s.reaped_through,
            s.next_reap_id,
            s.clock_reading as u64,
        ],
    );
}

/// The head without its CRC. `bytes_2_3` is kind and codec (main) or the reserved u16 (reap).
fn head_bytes(magic: u16, bytes_2_3: [u8; 2], len: usize, generation: u64, seq: u64) -> [u8; FRAME_HEAD] {
    let len = u32::try_from(len).expect("frame payload over 4 GiB");
    let mut h = [0u8; FRAME_HEAD];
    h[0..2].copy_from_slice(&magic.to_le_bytes());
    h[2..4].copy_from_slice(&bytes_2_3);
    h[4..8].copy_from_slice(&len.to_le_bytes());
    h[8..16].copy_from_slice(&generation.to_le_bytes());
    h[16..24].copy_from_slice(&seq.to_le_bytes());
    h
}

/// Fills in the CRC, then appends head, payload and zero padding.
fn write_frame(salt: u64, mut head: [u8; FRAME_HEAD], payload: &[u8], out: &mut Vec<u8>) {
    let crc = crate::format::crc::salted(salt, &[&head[0..24], payload]);
    head[24..28].copy_from_slice(&crc.to_le_bytes());
    let start = out.len();
    out.extend_from_slice(&head);
    out.extend_from_slice(payload);
    out.resize(start + frame_len(payload.len()), 0);
}

#[cfg(test)]
mod tests {
    use super::*;

    const SALT: u64 = 0xfeed_beef_0bad_cafe;

    fn head_of(buf: &[u8]) -> [u8; FRAME_HEAD] {
        buf[..FRAME_HEAD].try_into().unwrap()
    }

    fn state() -> CheckpointState {
        CheckpointState {
            certified_generation: 4,
            certified_seq: 1000,
            segment_id: 12,
            end_offset: 4096,
            reaped_through: 3,
            next_reap_id: 9,
            clock_reading: -77,
            trimmed_through: 0,
        }
    }

    /// Encodes, parses, checks and decodes one frame.
    fn round_trip(frame: MainFrame<'_>) {
        let mut out = vec![0xAA]; // encode_main appends
        encode_main(SALT, &frame, &mut out);
        let buf = &out[1..];
        let payload_len = match frame.payload {
            Payload::Record(r) => r.len(),
            Payload::ReapRef(_) => 28,
            Payload::Checkpoint(_) => 56,
            Payload::Reaped(_) => 16,
            Payload::GenerationStart(_) => 88,
            Payload::Withdrawn => 0,
            Payload::Trimmed(_) => 16,
        };
        assert_eq!(buf.len(), frame_len(payload_len));
        assert!(buf[FRAME_HEAD + payload_len..].iter().all(|&b| b == 0), "padding is zero");
        let head = head_of(buf);
        let HeadParse::Frame { kind, len, generation, seq, .. } = parse_head(&head, false) else {
            panic!("not a frame")
        };
        assert_eq!((len as usize, generation, seq), (payload_len, frame.generation, frame.seq));
        let payload = &buf[FRAME_HEAD..FRAME_HEAD + payload_len];
        assert!(check_frame(SALT, &head, payload));
        assert_eq!(decode_payload(kind, payload), PayloadParse::Ok(frame.payload));
        assert_eq!(parse_head(&head, true), HeadParse::Invalid, "main frame is not a reap frame");
    }

    #[test]
    fn frame_round_trip_each_kind() {
        let big = vec![7u8; 1000];
        for payload in [
            Payload::Record(&[]),
            Payload::Record(b"x"),
            Payload::Record(&big),
            Payload::ReapRef(ReapRef { reap_id: 5, offset: 64, len: 200, expiry: i64::MIN }),
            Payload::Checkpoint(state()),
            Payload::Reaped(Reaped { through: 8, clock_reading: 123 }),
            Payload::GenerationStart(GenerationStart {
                generation: 5,
                first_seq: 1001,
                prev_generation: 4,
                prev_last_seq: 1000,
                state: state(),
                flags: 0,
            }),
        ] {
            let seq = if matches!(payload, Payload::Record(_) | Payload::ReapRef(_)) { 1000 } else { 0 };
            round_trip(MainFrame { generation: 4, seq, payload });
        }
    }

    #[test]
    fn reap_body_round_trip() {
        let mut out = Vec::new();
        encode_reap_body(SALT, 3, 17, b"secret", &mut out);
        assert_eq!(out.len(), frame_len(6));
        let head = head_of(&out);
        assert_eq!(parse_head(&head, true), HeadParse::Frame { kind: 0, codec: 0, len: 6, generation: 3, seq: 17 });
        assert_eq!(parse_head(&head, false), HeadParse::Invalid);
        assert!(check_frame(SALT, &head, b"secret"));
        assert!(!check_frame(SALT, &head, b"secreT"));
    }

    #[test]
    fn frame_len_aligns() {
        assert_eq!(frame_len(0), 32);
        assert_eq!(frame_len(4), 32);
        assert_eq!(frame_len(5), 40);
        assert_eq!(frame_len(12), 40);
        assert_eq!(frame_len(56), 88);
        assert_eq!(frame_len(16), 48);
    }

    #[test]
    fn reserved_tail_fits_internal_frames() {
        assert!(frame_len(56) + frame_len(16) <= RESERVED_TAIL as usize);
    }

    #[test]
    fn zeros_parse_as_zero() {
        assert_eq!(parse_head(&[0; FRAME_HEAD], false), HeadParse::Zero);
        assert_eq!(parse_head(&[0; FRAME_HEAD], true), HeadParse::Zero);
        let mut h = [0; FRAME_HEAD];
        h[20] = 1;
        assert_eq!(parse_head(&h, false), HeadParse::Invalid, "zero magic with other bytes set");
    }

    #[test]
    fn flipped_bit_fails_crc() {
        let mut good = Vec::new();
        let payload = *b"twelve bytes";
        encode_main(SALT, &MainFrame { generation: 2, seq: 9, payload: Payload::Record(&payload) }, &mut good);
        assert_eq!(good.len(), 40);
        for bit in 0..40 * 8 {
            let mut b = good.clone();
            b[bit / 8] ^= 1 << (bit % 8);
            let head = head_of(&b);
            let passes = match parse_head(&head, false) {
                HeadParse::Frame { len, .. } => {
                    (len as usize) <= b.len() - FRAME_HEAD
                        && check_frame(SALT, &head, &b[FRAME_HEAD..FRAME_HEAD + len as usize])
                }
                _ => false,
            };
            // A flipped padding bit keeps the frame valid but is never read as payload.
            assert_eq!(passes, bit / 8 >= FRAME_HEAD + payload.len(), "bit {bit}");
        }
    }

    #[test]
    fn wrong_salt_fails_crc() {
        let mut buf = Vec::new();
        encode_main(SALT, &MainFrame { generation: 1, seq: 1, payload: Payload::Record(b"abc") }, &mut buf);
        let head = head_of(&buf);
        assert!(check_frame(SALT, &head, &buf[FRAME_HEAD..FRAME_HEAD + 3]));
        assert!(!check_frame(SALT ^ 1, &head, &buf[FRAME_HEAD..FRAME_HEAD + 3]));
    }

    #[test]
    fn unknown_kind_decodes_none() {
        assert!(matches!(decode_payload(0, b""), PayloadParse::Unsupported(_)));
        assert!(matches!(decode_payload(6, b""), PayloadParse::Unsupported(_)));
        assert!(matches!(decode_payload(255, &[0; 56]), PayloadParse::Unsupported(_)));
        // Known kinds with the wrong payload size.
        assert!(matches!(decode_payload(FrameKind::ReapRef as u8, &[0; 27]), PayloadParse::Unsupported(_)));
        assert!(matches!(decode_payload(FrameKind::Checkpoint as u8, &[0; 57]), PayloadParse::Unsupported(_)));
        assert!(matches!(decode_payload(FrameKind::Reaped as u8, &[0; 15]), PayloadParse::Unsupported(_)));
        assert!(matches!(decode_payload(FrameKind::GenerationStart as u8, &[0; 56]), PayloadParse::Unsupported(_)));
        // A frame with an unknown kind and a valid CRC still parses and checks, so callers can report it.
        let mut buf = Vec::new();
        encode_main(SALT, &MainFrame { generation: 1, seq: 1, payload: Payload::Record(b"abcd") }, &mut buf);
        buf[2] = 9;
        let crc = crate::format::crc::salted(SALT, &[&buf[0..24], &buf[FRAME_HEAD..FRAME_HEAD + 4]]);
        buf[24..28].copy_from_slice(&crc.to_le_bytes());
        let head = head_of(&buf);
        assert!(matches!(parse_head(&head, false), HeadParse::Frame { kind: 9, .. }));
        assert!(check_frame(SALT, &head, &buf[FRAME_HEAD..FRAME_HEAD + 4]));
        assert!(matches!(decode_payload(9, &buf[FRAME_HEAD..FRAME_HEAD + 4]), PayloadParse::Unsupported(_)));
    }

    #[test]
    fn codec_byte_is_exposed() {
        let mut buf = Vec::new();
        encode_main(SALT, &MainFrame { generation: 1, seq: 1, payload: Payload::Record(b"abcd") }, &mut buf);
        assert!(matches!(parse_head(&head_of(&buf), false), HeadParse::Frame { kind: 1, codec: 0, .. }));
        // A frame with codec 1 and a valid CRC parses and checks, so recovery can report it as unsupported.
        buf[3] = 1;
        let crc = crate::format::crc::salted(SALT, &[&buf[0..24], &buf[FRAME_HEAD..FRAME_HEAD + 4]]);
        buf[24..28].copy_from_slice(&crc.to_le_bytes());
        let head = head_of(&buf);
        assert!(matches!(parse_head(&head, false), HeadParse::Frame { kind: 1, codec: 1, .. }));
        assert!(check_frame(SALT, &head, &buf[FRAME_HEAD..FRAME_HEAD + 4]));
        // Reap frames have no codec: bytes 2..4 are reserved, and codec reads as 0 whatever byte 3 holds.
        let mut reap = Vec::new();
        encode_reap_body(SALT, 3, 17, b"secret", &mut reap);
        reap[3] = 5;
        assert!(matches!(parse_head(&head_of(&reap), true), HeadParse::Frame { kind: 0, codec: 0, .. }));
    }
}
