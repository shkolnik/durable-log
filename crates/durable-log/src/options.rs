//! Journal options (spec section 13).

use std::time::Duration;

use crate::error::{Error, Result};

/// Options for opening a journal. `Options::default()` gives the documented defaults. `open` checks them and returns
/// `InvalidOptions` when one is out of range.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Options {
    /// How often the background sync runs when there is new data. Default 100 ms; 10 ms to 5 s.
    pub sync_interval: Duration,
    /// Unsynced bytes that start a sync before the next tick; appends never wait for it. Default 10 MiB; at least
    /// 64 KiB.
    pub sync_trigger_bytes: u64,
    /// Size of a main segment file. Default 32 MiB; a multiple of 64 KiB, at least 1 MiB. Existing segments keep
    /// their size after a change; a spare of the old size is removed at the next open.
    ///
    /// It sets the disk the journal holds beyond its history, `(1 + spare_segments) x segment_size`, how often a
    /// rollover makes the preparer write a segment of zeros, how much an open after an unclean stop zeros (up to one
    /// segment), and the grain of retention: a trim drops whole segments. It must be at least twice `max_record`.
    /// An open after a clean stop costs the same at any size. The README section "How to choose `segment_size`" has
    /// worked examples.
    pub segment_size: u64,
    /// Size of a reap side segment. Default 1 MiB; a multiple of 64 KiB, at least 256 KiB. A larger reapable record
    /// gets a segment of its own.
    pub reap_segment_size: u64,
    /// Largest record accepted; a larger one is `TooLarge`. Default 16 MiB; at most `segment_size / 2`.
    pub max_record: usize,
    /// Bytes of accepted appends that may wait for the writer; further appends wait for room. Default 32 MiB; at
    /// least `max_record + 64`, at most `u32::MAX`.
    pub queue_bytes: usize,
    /// Most bytes the writer takes from the queue for one write. Default 1 MiB; at least 64 KiB.
    pub max_batch_bytes: usize,
    /// Time to live of reapable records. Default none: reapable appends are refused with `NoReapTtl`.
    pub reap_ttl: Option<Duration>,
    /// How long one reap side segment takes new bodies. Default `reap_ttl / 16`, clamped to 10 s to 10 min.
    pub reap_roll: Option<Duration>,
    /// How often the reaper runs. Default 30 s; at least 1 s.
    pub reap_interval: Duration,
    /// Main segments kept filled with zeros and ready ahead of the writer, so a rollover never waits. Default 1; at
    /// least 1. Each costs `segment_size` of disk. Raise it for bursts larger than one segment. With a `reap_ttl`,
    /// one reap segment is kept ready as well, whatever this value.
    pub spare_segments: usize,
    /// When the spare segments are filled with zeros: in the background, inside `open`, or only on request. Default
    /// `Background`. See [`Prefill`].
    pub prefill: Prefill,
    /// Read file handles kept open. Default 32; at least 4.
    pub open_files: usize,
    /// Segments whose sparse read index stays in memory (about 8 KiB each). Default 16; 0 keeps none.
    pub index_cache_segments: usize,
    /// Open on a network or host-shared filesystem (NFS, SMB, 9p, virtiofs, FUSE and others), which `open` refuses
    /// with `UnsupportedFilesystem` by default. No durability guarantee holds there. Default false.
    pub allow_network_fs: bool,
    /// How often an idle journal with unreaped records writes its clock reading to disk, `C`. Default none: uses
    /// `reap_interval`; at least 1 s. No reading is written when another was written within `C`, or when every reap
    /// segment is reaped.
    ///
    /// After a crash with the system clock behind, a record that expired up to about `C` before the crash can be
    /// readable again for up to that long, and the open may move journal time ahead by up to `C`, so records may
    /// expire that much early. A longer `C` writes less to an idle journal and widens both.
    pub clock_checkpoint_interval: Option<Duration>,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            sync_interval: Duration::from_millis(100),
            sync_trigger_bytes: 10 * MIB,
            segment_size: 32 * MIB,
            reap_segment_size: MIB,
            max_record: 16 * MIB as usize,
            queue_bytes: 32 * MIB as usize,
            max_batch_bytes: MIB as usize,
            reap_ttl: None,
            reap_roll: None,
            reap_interval: Duration::from_secs(30),
            spare_segments: 1,
            prefill: Prefill::Background,
            open_files: 32,
            index_cache_segments: 16,
            allow_network_fs: false,
            clock_checkpoint_interval: None,
        }
    }
}

/// When the journal pays for filling its spare segments with zeros (spec 6.3).
///
/// Appends write into segments that were filled with zeros and synced in advance, so that an append never makes a
/// file grow and the background sync never waits for the filesystem to allocate (the README section "Why segments
/// are filled with zeros"). Each fill writes one segment. This option says when. Whatever the mode, a new journal
/// starts in a 1 MiB short segment, so its first open writes 1 MiB of zeros, and [`Journal::prepare`] fills the
/// spares now. `Info::main_spares_ready`, `Info::reap_spare_ready`, `Info::spare_waits` and
/// `Info::spare_wait_time` show the state.
///
/// [`Journal::prepare`]: crate::Journal::prepare
#[non_exhaustive]
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Prefill {
    /// A background thread fills spares whenever fewer than `spare_segments` are ready: after open and after each
    /// rollover. `open` does not wait for it.
    #[default]
    Background,
    /// As `Background`, and `open` returns only once the spares are ready: the fill is paid before the journal takes
    /// traffic. `open` returns `NoSpace` when the disk has no room for them.
    OnOpen,
    /// Spares are filled only by [`Journal::prepare`], or when an append needs a new segment and none is ready; that
    /// append then waits for one fill, counted in `Info::spare_waits`.
    ///
    /// [`Journal::prepare`]: crate::Journal::prepare
    Explicit,
}

const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;

/// The size of a short segment: the first segment of a new journal, and a segment an open has to make (spec 5.2).
pub(crate) const SHORT_SEGMENT: u64 = MIB;

/// Returns `InvalidOptions(msg)` unless `ok`.
fn check(ok: bool, msg: &str) -> Result<()> {
    if ok { Ok(()) } else { Err(Error::InvalidOptions(msg.to_string())) }
}

impl Options {
    /// Checks every rule; the error names the field.
    pub fn validate(&self) -> Result<()> {
        check(
            (Duration::from_millis(10)..=Duration::from_secs(5)).contains(&self.sync_interval),
            "sync_interval must be between 10 ms and 5 s",
        )?;
        check(self.sync_trigger_bytes >= 64 * KIB, "sync_trigger_bytes must be at least 64 KiB")?;
        check(
            self.segment_size.is_multiple_of(64 * KIB) && self.segment_size >= MIB,
            "segment_size must be a multiple of 64 KiB and at least 1 MiB",
        )?;
        check(self.max_record as u64 <= self.segment_size / 2, "max_record must be at most half of segment_size")?;
        check(
            self.max_record.checked_add(64).is_some_and(|min| self.queue_bytes >= min)
                && self.queue_bytes as u64 <= u64::from(u32::MAX),
            "queue_bytes must be at least max_record + 64 and at most u32::MAX",
        )?;
        check(
            self.reap_segment_size.is_multiple_of(64 * KIB) && self.reap_segment_size >= 256 * KIB,
            "reap_segment_size must be a multiple of 64 KiB and at least 256 KiB",
        )?;
        check(self.max_batch_bytes as u64 >= 64 * KIB, "max_batch_bytes must be at least 64 KiB")?;
        check(self.spare_segments >= 1, "spare_segments must be at least 1")?;
        check(self.open_files >= 4, "open_files must be at least 4")?;
        check(self.reap_interval >= Duration::from_secs(1), "reap_interval must be at least 1 s")?;
        check(
            self.clock_checkpoint_interval.is_none_or(|c| c >= Duration::from_secs(1)),
            "clock_checkpoint_interval must be at least 1 s",
        )?;
        Ok(())
    }

    /// `clock_checkpoint_interval`, or `reap_interval` when it is not set.
    pub(crate) fn effective_clock_checkpoint_interval(&self) -> Duration {
        self.clock_checkpoint_interval.unwrap_or(self.reap_interval)
    }

    /// `reap_roll`, or `reap_ttl / 16` clamped to 10 s ..= 10 min. `None` when no TTL is set.
    pub(crate) fn effective_reap_roll(&self) -> Option<Duration> {
        let ttl = self.reap_ttl?;
        Some(self.reap_roll.unwrap_or_else(|| (ttl / 16).clamp(Duration::from_secs(10), Duration::from_secs(600))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: usize = 1024;
    const MIB: usize = 1024 * 1024;

    #[test]
    fn defaults_validate() {
        let o = Options::default();
        assert_eq!(o.sync_interval, Duration::from_millis(100));
        assert_eq!(o.sync_trigger_bytes, 10 * MIB as u64);
        assert_eq!(o.segment_size, 32 * MIB as u64);
        assert_eq!(o.reap_segment_size, MIB as u64);
        assert_eq!(o.max_record, 16 * MIB);
        assert_eq!(o.queue_bytes, 32 * MIB);
        assert_eq!(o.max_batch_bytes, MIB);
        assert_eq!(o.reap_ttl, None);
        assert_eq!(o.reap_roll, None);
        assert_eq!(o.reap_interval, Duration::from_secs(30));
        assert_eq!(o.spare_segments, 1);
        assert_eq!(o.prefill, Prefill::Background);
        assert_eq!(o.open_files, 32);
        assert_eq!(o.index_cache_segments, 16);
        o.validate().unwrap();
    }

    fn rejects(field: &str, change: impl FnOnce(&mut Options)) {
        let mut o = Options::default();
        change(&mut o);
        match o.validate() {
            Err(Error::InvalidOptions(msg)) => assert!(msg.starts_with(field), "{field}: {msg}"),
            other => panic!("{field}: expected InvalidOptions, got {other:?}"),
        }
    }

    fn accepts(change: impl FnOnce(&mut Options)) {
        let mut o = Options::default();
        change(&mut o);
        o.validate().unwrap();
    }

    #[test]
    fn validate_rejects_each_rule() {
        // sync_interval in 10 ms ..= 5 s
        rejects("sync_interval", |o| o.sync_interval = Duration::from_millis(9));
        rejects("sync_interval", |o| o.sync_interval = Duration::from_millis(5001));
        accepts(|o| o.sync_interval = Duration::from_millis(10));
        accepts(|o| o.sync_interval = Duration::from_secs(5));
        // sync_trigger_bytes >= 64 KiB
        rejects("sync_trigger_bytes", |o| o.sync_trigger_bytes = 64 * KIB as u64 - 1);
        accepts(|o| o.sync_trigger_bytes = 64 * KIB as u64);
        // segment_size a multiple of 64 KiB and >= 1 MiB
        rejects("segment_size", |o| o.segment_size = 32 * MIB as u64 + 1);
        rejects("segment_size", |o| {
            o.segment_size = MIB as u64 - 64 * KIB as u64;
            o.max_record = 1024;
        });
        accepts(|o| {
            o.segment_size = MIB as u64;
            o.max_record = 512 * KIB;
        });
        // max_record <= segment_size / 2
        rejects("max_record", |o| o.max_record = 16 * MIB + 1);
        // max_record + 64 <= queue_bytes <= u32::MAX
        rejects("queue_bytes", |o| o.queue_bytes = 16 * MIB + 63);
        accepts(|o| o.queue_bytes = 16 * MIB + 64);
        rejects("queue_bytes", |o| o.queue_bytes = u32::MAX as usize + 1);
        accepts(|o| o.queue_bytes = u32::MAX as usize);
        // reap_segment_size a multiple of 64 KiB and >= 256 KiB
        rejects("reap_segment_size", |o| o.reap_segment_size = MIB as u64 + 1);
        rejects("reap_segment_size", |o| o.reap_segment_size = 192 * KIB as u64);
        accepts(|o| o.reap_segment_size = 256 * KIB as u64);
        // max_batch_bytes >= 64 KiB
        rejects("max_batch_bytes", |o| o.max_batch_bytes = 64 * KIB - 1);
        accepts(|o| o.max_batch_bytes = 64 * KIB);
        // spare_segments >= 1
        rejects("spare_segments", |o| o.spare_segments = 0);
        // open_files >= 4
        rejects("open_files", |o| o.open_files = 3);
        accepts(|o| o.open_files = 4);
        // reap_interval >= 1 s
        rejects("reap_interval", |o| o.reap_interval = Duration::from_millis(999));
        accepts(|o| o.reap_interval = Duration::from_secs(1));
    }

    #[test]
    fn effective_reap_roll_clamps() {
        let with_ttl = |ttl: Duration| Options { reap_ttl: Some(ttl), ..Options::default() };
        assert_eq!(Options::default().effective_reap_roll(), None);
        assert_eq!(with_ttl(Duration::from_secs(60)).effective_reap_roll(), Some(Duration::from_secs(10)));
        assert_eq!(with_ttl(Duration::from_secs(24 * 3600)).effective_reap_roll(), Some(Duration::from_secs(600)));
        assert_eq!(with_ttl(Duration::from_secs(3600)).effective_reap_roll(), Some(Duration::from_secs(225)));
        let explicit = Options { reap_roll: Some(Duration::from_secs(7)), ..with_ttl(Duration::from_secs(3600)) };
        assert_eq!(explicit.effective_reap_roll(), Some(Duration::from_secs(7)));
    }
}
