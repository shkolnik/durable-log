//! Positions: an opaque (generation, seq) pair (spec section 11).

use crate::error::{Error, Result};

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

    /// The position with this generation and sequence number. Every pair is accepted; whether the journal issued
    /// it is checked where the position is used.
    pub const fn from_parts(generation: u64, seq: u64) -> Position {
        Position { generation: Generation(generation), seq }
    }

    /// The `(generation, seq)` pair; [`Position::from_parts`] turns it back into this position.
    pub const fn parts(&self) -> (u64, u64) {
        (self.generation.0, self.seq)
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
        let mut out = [0u8; 17];
        out[0] = ENCODING_VERSION;
        out[1..9].copy_from_slice(&self.generation.0.to_be_bytes());
        out[9..17].copy_from_slice(&self.seq.to_be_bytes());
        out
    }

    /// Decodes [`Position::encode`]'s output. A wrong length or version is `Error::InvalidPosition`.
    pub fn decode(bytes: &[u8]) -> Result<Position> {
        let bytes: &[u8; 17] =
            bytes.try_into().map_err(|_| Error::InvalidPosition(format!("expected 17 bytes, got {}", bytes.len())))?;
        if bytes[0] != ENCODING_VERSION {
            return Err(Error::InvalidPosition(format!("unknown encoding version {}", bytes[0])));
        }
        let mut generation = [0u8; 8];
        let mut seq = [0u8; 8];
        generation.copy_from_slice(&bytes[1..9]);
        seq.copy_from_slice(&bytes[9..17]);
        Ok(Position::new(Generation(u64::from_be_bytes(generation)), u64::from_be_bytes(seq)))
    }
}

/// The version byte that starts every encoded position.
const ENCODING_VERSION: u8 = 1;

impl std::fmt::Display for Position {
    /// `g{generation}.{seq}`, for example `g8.103`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "g{}.{}", self.generation.0, self.seq)
    }
}

impl std::str::FromStr for Position {
    type Err = crate::error::Error;

    fn from_str(s: &str) -> Result<Position> {
        let bad = || Error::InvalidPosition(format!("expected g<generation>.<seq>, got {s:?}"));
        let rest = s.strip_prefix('g').ok_or_else(bad)?;
        let (generation, seq) = rest.split_once('.').ok_or_else(bad)?;
        let generation = parse_digits(generation).ok_or_else(bad)?;
        let seq = parse_digits(seq).ok_or_else(bad)?;
        Ok(Position::new(Generation(generation), seq))
    }
}

/// Parses ASCII digits only: no sign, no spaces, not empty, and no leading zero except "0" itself, so each position
/// has one text form.
fn parse_digits(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) || (s.len() > 1 && s.starts_with('0')) {
        return None;
    }
    s.parse().ok()
}

#[cfg(feature = "serde")]
impl serde::Serialize for Position {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serializer.collect_str(self)
        } else {
            serializer.serialize_bytes(&self.encode())
        }
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Position {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Position, D::Error> {
        if deserializer.is_human_readable() {
            deserializer.deserialize_str(PositionVisitor)
        } else {
            deserializer.deserialize_bytes(PositionVisitor)
        }
    }
}

#[cfg(feature = "serde")]
struct PositionVisitor;

#[cfg(feature = "serde")]
impl<'de> serde::de::Visitor<'de> for PositionVisitor {
    type Value = Position;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a position as g<generation>.<seq> or its 17-byte encoding")
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Position, E> {
        v.parse().map_err(E::custom)
    }

    fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> std::result::Result<Position, E> {
        Position::decode(v).map_err(E::custom)
    }

    /// Some formats hand bytes over as a sequence of u8.
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Position, A::Error> {
        let mut bytes = [0u8; 17];
        let mut len = 0;
        while let Some(b) = seq.next_element::<u8>()? {
            if len == bytes.len() {
                return Err(serde::de::Error::invalid_length(len + 1, &self));
            }
            bytes[len] = b;
            len += 1;
        }
        Position::decode(&bytes[..len]).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    fn pos(generation: u64, seq: u64) -> Position {
        Position::new(Generation::new(generation), seq)
    }

    /// Half the values are small, so equal generations and nearby seqs are common.
    fn random_u64(rng: &mut StdRng) -> u64 {
        if rng.random_bool(0.5) { rng.random_range(0..4) } else { rng.random() }
    }

    #[test]
    fn encode_sorts_like_ord() {
        let mut rng = StdRng::seed_from_u64(0x5eed);
        for _ in 0..1_000 {
            let a = pos(random_u64(&mut rng), random_u64(&mut rng));
            let b = pos(random_u64(&mut rng), random_u64(&mut rng));
            assert_eq!(a.cmp(&b), a.encode().cmp(&b.encode()), "{a} vs {b}");
        }
        let a = pos(1, u64::MAX);
        let b = pos(2, 0);
        assert!(a < b);
        assert_eq!(a.cmp(&b), a.encode().cmp(&b.encode()), "{a} vs {b}");
    }

    #[test]
    fn encode_decode_round_trip() {
        for p in [pos(0, 0), pos(1, 2), pos(8, 103), pos(u64::MAX, u64::MAX), pos(1, u64::MAX)] {
            let bytes = p.encode();
            assert_eq!(bytes[0], 1);
            assert_eq!(Position::decode(&bytes).unwrap(), p);
        }
        assert_eq!(pos(0x0102, 0x0304).encode(), [1, 0, 0, 0, 0, 0, 0, 0x01, 0x02, 0, 0, 0, 0, 0, 0, 0x03, 0x04]);
    }

    #[test]
    fn decode_rejects_bad_length_and_version() {
        let good = pos(8, 103).encode();
        for len in [0, 1, 16, 18] {
            let mut bytes = good.to_vec();
            bytes.resize(len, 0);
            assert!(matches!(Position::decode(&bytes), Err(Error::InvalidPosition(_))), "length {len}");
        }
        for version in [0u8, 2, 255] {
            let mut bytes = good;
            bytes[0] = version;
            assert!(matches!(Position::decode(&bytes), Err(Error::InvalidPosition(_))), "version {version}");
        }
    }

    #[test]
    fn display_from_str_round_trip() {
        let p: Position = "g8.103".parse().unwrap();
        assert_eq!(p, pos(8, 103));
        assert_eq!(p.to_string(), "g8.103");
        assert_eq!("g0.0".parse::<Position>().unwrap(), pos(0, 0));
        assert_eq!("g10.100".parse::<Position>().unwrap(), pos(10, 100));
        for p in [pos(0, 0), pos(u64::MAX, u64::MAX)] {
            assert_eq!(p.to_string().parse::<Position>().unwrap(), p);
        }
    }

    #[test]
    fn from_str_rejects() {
        for s in [
            "8.103",
            "g8",
            "g-1.2",
            "g1.2x",
            "g+1.2",
            "g1.+2",
            "g.2",
            "g1.",
            "",
            "g",
            "G1.2",
            " g1.2",
            "g1.2.3",
            "g18446744073709551616.0",
            "g007.1",
            "g1.01",
            "g00.0",
            "g0.00",
        ] {
            assert!(matches!(s.parse::<Position>(), Err(Error::InvalidPosition(_))), "{s:?}");
        }
    }

    #[cfg(feature = "serde")]
    #[test]
    fn serde_round_trip() {
        let p = pos(8, 103);
        let json = serde_json::to_string(&p).unwrap();
        assert_eq!(json, "\"g8.103\"");
        assert_eq!(serde_json::from_str::<Position>(&json).unwrap(), p);
        assert!(serde_json::from_str::<Position>("\"8.103\"").is_err());
        assert!(serde_json::from_str::<Position>("5").is_err());
    }
}
