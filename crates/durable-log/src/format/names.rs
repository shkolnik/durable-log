//! File and directory names (spec 5.1).

pub(crate) const MAIN_DIR: &str = "main";
pub(crate) const REAP_DIR: &str = "reap";
pub(crate) const GENERATIONS: &str = "generations";
pub(crate) const LOCK: &str = "LOCK";

/// `{id:020}.seg`
pub(crate) fn segment_name(id: u64) -> String {
    format!("{id:020}.seg")
}

/// `{id:020}.seg.tmp`
pub(crate) fn temp_name(id: u64) -> String {
    format!("{id:020}.seg.tmp")
}

/// Exactly 20 ASCII digits that fit a u64.
fn parse_id(digits: &str) -> Option<u64> {
    if digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()) { digits.parse().ok() } else { None }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SegName {
    Segment(u64),
    Temp(u64),
}

pub(crate) fn parse_segment_name(name: &str) -> Option<SegName> {
    if let Some(digits) = name.strip_suffix(".seg.tmp") {
        parse_id(digits).map(SegName::Temp)
    } else {
        parse_id(name.strip_suffix(".seg")?).map(SegName::Segment)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip() {
        assert_eq!(segment_name(42), "00000000000000000042.seg");
        assert_eq!(temp_name(42), "00000000000000000042.seg.tmp");
        for id in [0, 1, 42, u64::MAX] {
            assert_eq!(parse_segment_name(&segment_name(id)), Some(SegName::Segment(id)));
            assert_eq!(parse_segment_name(&temp_name(id)), Some(SegName::Temp(id)));
        }
        for bad in [
            "",
            "42.seg",
            "0000000000000000042.seg",
            "000000000000000000042.seg",
            "0000000000000000004x.seg",
            "+0000000000000000042.seg",
            "99999999999999999999.seg",
            "00000000000000000042.seg.tmp2",
            "00000000000000000042.segx",
            "00000000000000000042",
            "LOCK",
        ] {
            assert_eq!(parse_segment_name(bad), None, "{bad}");
        }
    }
}
