//! File and directory names (spec 5.6).

pub(crate) const MAIN_DIR: &str = "main";
pub(crate) const REAP_DIR: &str = "reap";
pub(crate) const GENERATIONS: &str = "generations";
pub(crate) const LOCK: &str = "LOCK";

/// `{id:020}.seg`
pub(crate) fn segment_name(id: u64) -> String {
    let _ = id;
    todo!("G1 unit B")
}

/// `{id:020}.seg.tmp`
pub(crate) fn temp_name(id: u64) -> String {
    let _ = id;
    todo!("G1 unit B")
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SegName {
    Segment(u64),
    Temp(u64),
}

pub(crate) fn parse_segment_name(name: &str) -> Option<SegName> {
    let _ = name;
    todo!("G1 unit B")
}
