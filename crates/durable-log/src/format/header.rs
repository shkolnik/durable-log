//! Segment headers (spec 5.2).
//!
//! 64 bytes: magic "DLOGSEG\0" @0 | version u16 @8 (1 or 2) | kind u8 @10 | reserved u8 @11 | crc u32 @12 (salted with
//! the header's own salt over bytes 0..12 and 16..64) | id u64 @16 | salt u64 @24 | generation u64 @32 |
//! first_seq u64 @40 | activated_at i64 @48 | expires_at i64 @56. Little-endian.

pub(crate) const HEADER_LEN: u64 = 64;
/// The format version this build writes into a new segment header (revision 2). Decode accepts this one and
/// `V1_HEADER_VERSION`.
pub(crate) const HEADER_VERSION: u16 = 2;
/// The version v1 wrote. This build reads such segments. An active v1 segment keeps version 1; a v1 spare that
/// this build activates gets a whole new header, so version 2.
pub(crate) const V1_HEADER_VERSION: u16 = 1;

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
    /// The format version of the build that prepared the file (spec 5.2).
    pub version: u16,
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
        let mut b = [0u8; 64];
        b[0..8].copy_from_slice(MAGIC);
        b[8..10].copy_from_slice(&self.version.to_le_bytes());
        b[10] = self.kind as u8;
        b[16..24].copy_from_slice(&self.id.to_le_bytes());
        b[24..32].copy_from_slice(&self.salt.to_le_bytes());
        if let Some(a) = self.activation {
            b[32..40].copy_from_slice(&a.generation.to_le_bytes());
            b[40..48].copy_from_slice(&a.first_seq.to_le_bytes());
            b[48..56].copy_from_slice(&a.activated_at.to_le_bytes());
            b[56..64].copy_from_slice(&a.expires_at.to_le_bytes());
        }
        let crc = header_crc(&b);
        b[12..16].copy_from_slice(&crc.to_le_bytes());
        b
    }

    /// Checks the CRC before the version.
    pub(crate) fn decode(bytes: &[u8; 64]) -> HeaderParse {
        if bytes.iter().all(|&b| b == 0) {
            return HeaderParse::AllZero;
        }
        let stored = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
        if &bytes[0..8] != MAGIC || stored != header_crc(bytes) {
            return HeaderParse::Damaged;
        }
        let version = u16::from_le_bytes([bytes[8], bytes[9]]);
        if version != HEADER_VERSION && version != V1_HEADER_VERSION {
            return HeaderParse::UnsupportedVersion(version);
        }
        let kind = match bytes[10] {
            1 => SegmentKind::Main,
            2 => SegmentKind::Reap,
            // Versions 1 and 2 have no other kind, so a valid CRC here means a bad writer.
            _ => return HeaderParse::Damaged,
        };
        let u = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let activation =
            Activation { generation: u(32), first_seq: u(40), activated_at: u(48) as i64, expires_at: u(56) as i64 };
        let activation = if bytes[32..64].iter().all(|&b| b == 0) { None } else { Some(activation) };
        HeaderParse::Valid(SegmentHeader { version, kind, id: u(16), salt: u(24), activation })
    }
}

const MAGIC: &[u8; 8] = b"DLOGSEG\0";

/// Salted with the salt stored in the header itself, over everything but the CRC field.
fn header_crc(b: &[u8; 64]) -> u32 {
    let salt = u64::from_le_bytes(b[24..32].try_into().unwrap());
    crate::format::crc::salted(salt, &[&b[0..12], &b[16..64]])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn active() -> SegmentHeader {
        SegmentHeader {
            version: HEADER_VERSION,
            kind: SegmentKind::Reap,
            id: 7,
            salt: 0x1234_5678_9abc_def0,
            activation: Some(Activation { generation: 3, first_seq: 101, activated_at: -5, expires_at: 1 << 62 }),
        }
    }

    fn spare() -> SegmentHeader {
        SegmentHeader { version: HEADER_VERSION, kind: SegmentKind::Main, id: 1, salt: 99, activation: None }
    }

    #[test]
    fn header_round_trip_spare_and_active() {
        for h in [spare(), active()] {
            let b = h.encode();
            assert_eq!(&b[0..8], b"DLOGSEG\0");
            assert_eq!(u16::from_le_bytes([b[8], b[9]]), 2);
            assert_eq!(SegmentHeader::decode(&b), HeaderParse::Valid(h));
        }
        assert!(spare().encode()[32..64].iter().all(|&x| x == 0));
    }

    #[test]
    fn header_all_zero_is_allzero() {
        assert_eq!(SegmentHeader::decode(&[0; 64]), HeaderParse::AllZero);
    }

    #[test]
    fn header_one_flipped_bit_is_damaged() {
        for h in [spare(), active()] {
            let good = h.encode();
            for bit in 0..64 * 8 {
                let mut b = good;
                b[bit / 8] ^= 1 << (bit % 8);
                assert_eq!(SegmentHeader::decode(&b), HeaderParse::Damaged, "bit {bit}");
            }
        }
    }

    /// `h` encoded with another version field and a valid CRC.
    fn with_version(h: SegmentHeader, version: u16) -> [u8; 64] {
        let mut b = h.encode();
        b[8..10].copy_from_slice(&version.to_le_bytes());
        let crc = crate::format::crc::salted(h.salt, &[&b[0..12], &b[16..64]]);
        b[12..16].copy_from_slice(&crc.to_le_bytes());
        b
    }

    #[test]
    fn header_future_version() {
        for v in [0, 3, u16::MAX] {
            assert_eq!(SegmentHeader::decode(&with_version(active(), v)), HeaderParse::UnsupportedVersion(v));
        }
    }

    /// Spec 5.2, revision 2: a header v1 prepared (version 1) still decodes, and keeps its version.
    #[test]
    fn header_version_1_decodes() {
        for h in [spare(), active()] {
            let b = with_version(h, 1);
            assert_eq!(SegmentHeader::decode(&b), HeaderParse::Valid(SegmentHeader { version: 1, ..h }));
        }
    }
}
