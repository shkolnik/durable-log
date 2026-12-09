//! Test support: a frame scanner over a journal directory, and a storage that counts writes and syncs. Feature
//! `fault-injection` only; not a stable API.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::format::frame::{FRAME_HEAD, FrameKind, HeadParse, check_frame, frame_len, parse_head};
use crate::format::header::HEADER_LEN;
use crate::format::names::{GENERATIONS, MAIN_DIR, REAP_DIR, SegName, parse_segment_name, segment_name};
use crate::storage::{LockGuard, OpenMode, Storage, StorageFile};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ScannedKind {
    Record,
    ReapRef,
    Checkpoint,
    Reaped,
    GenerationStart,
    Withdrawn,
    Trimmed,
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
    let salt = read_salt(storage, dir)?;
    let mut out = Vec::new();
    for id in segment_ids(storage, &dir.join(MAIN_DIR))? {
        let path = dir.join(MAIN_DIR).join(segment_name(id));
        for f in walk(storage, &path, salt, false)? {
            let kind = match f.kind {
                k if k == FrameKind::Record as u8 => ScannedKind::Record,
                k if k == FrameKind::ReapRef as u8 => ScannedKind::ReapRef,
                k if k == FrameKind::Checkpoint as u8 => ScannedKind::Checkpoint,
                k if k == FrameKind::Reaped as u8 => ScannedKind::Reaped,
                k if k == FrameKind::GenerationStart as u8 => ScannedKind::GenerationStart,
                k if k == FrameKind::Withdrawn as u8 => ScannedKind::Withdrawn,
                k if k == FrameKind::Trimmed as u8 => ScannedKind::Trimmed,
                // An unknown kind ends the segment, like an invalid head.
                _ => break,
            };
            out.push(ScannedFrame {
                segment: id,
                offset: f.offset,
                kind,
                generation: f.generation,
                seq: f.seq,
                payload: f.payload,
            });
        }
    }
    Ok(out)
}

/// `(reap id, generation, seq, body)`.
pub type ReapBody = (u64, u64, u64, Vec<u8>);

/// Every valid reap body frame.
pub fn reap_bodies(storage: &dyn Storage, dir: &Path) -> std::io::Result<Vec<ReapBody>> {
    let salt = read_salt(storage, dir)?;
    let mut out = Vec::new();
    for id in segment_ids(storage, &dir.join(REAP_DIR))? {
        let path = dir.join(REAP_DIR).join(segment_name(id));
        for f in walk(storage, &path, salt, true)? {
            out.push((id, f.generation, f.seq, f.payload));
        }
    }
    Ok(out)
}

struct RawFrame {
    offset: u64,
    kind: u8,
    generation: u64,
    seq: u64,
    payload: Vec<u8>,
}

/// The salt field of the `generations` header, unchecked.
fn read_salt(storage: &dyn Storage, dir: &Path) -> std::io::Result<u64> {
    let mut salt = [0u8; 8];
    storage.open(&dir.join(GENERATIONS), OpenMode::Read)?.read_exact_at(&mut salt, 16)?;
    Ok(u64::from_le_bytes(salt))
}

/// Ids of the `.seg` files in `dir`, ascending; temp files are skipped.
fn segment_ids(storage: &dyn Storage, dir: &Path) -> std::io::Result<Vec<u64>> {
    let mut ids: Vec<u64> = storage
        .list(dir)?
        .iter()
        .filter_map(|name| match parse_segment_name(name) {
            Some(SegName::Segment(id)) => Some(id),
            _ => None,
        })
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

/// Frames from just after the header until the first zero, invalid or damaged head, or one that overruns the file.
fn walk(storage: &dyn Storage, path: &Path, salt: u64, expect_reap: bool) -> std::io::Result<Vec<RawFrame>> {
    let file = storage.open(path, OpenMode::Read)?;
    let len = file.len()?;
    let mut out = Vec::new();
    let mut offset = HEADER_LEN;
    while offset + FRAME_HEAD as u64 <= len {
        let mut head = [0u8; FRAME_HEAD];
        file.read_exact_at(&mut head, offset)?;
        let HeadParse::Frame { kind, len: payload_len, generation, seq, .. } = parse_head(&head, expect_reap) else {
            break;
        };
        if u64::from(payload_len) > len - offset - FRAME_HEAD as u64 {
            break;
        }
        let mut payload = vec![0u8; payload_len as usize];
        file.read_exact_at(&mut payload, offset + FRAME_HEAD as u64)?;
        if !check_frame(salt, &head, &payload) {
            break;
        }
        out.push(RawFrame { offset, kind, generation, seq, payload });
        offset += frame_len(payload_len as usize) as u64;
    }
    Ok(out)
}

/// Admission bytes free right now (spec 6.1): `queue_bytes` once every accepted append has been answered.
pub fn queue_free_bytes(journal: &crate::Journal) -> usize {
    journal.inner.admission.available_permits()
}

/// A check, callable from any thread and at any time, of the journal's first failure cause (`None` while not
/// failed). It holds the journal's shared state, not a `Journal`.
pub fn failure_check(journal: &crate::Journal) -> impl Fn() -> Option<String> + Send + Sync + 'static {
    let shared = journal.inner.shared.clone();
    move || shared.failed().map(|cause| cause.what.clone())
}

/// A check, callable from any thread and at any time (also while `close` runs), whether a `Reaped` request waits in
/// the writer's slot.
pub fn reaped_request_check(journal: &crate::Journal) -> impl Fn() -> bool + Send + Sync + 'static {
    journal.inner.writer.reaped_pending_check()
}

/// The same check for a `Trimmed` request.
pub fn trimmed_request_check(journal: &crate::Journal) -> impl Fn() -> bool + Send + Sync + 'static {
    journal.inner.writer.trimmed_pending_check()
}

/// The main segment ids the writer's bookkeeping still tracks, with whether each is the active one. A rolled-over
/// segment leaves once it is fully synced.
pub fn tracked_main_segments(journal: &crate::Journal) -> Vec<(u64, bool)> {
    let book = journal.inner.shared.book.lock().unwrap_or_else(|e| e.into_inner());
    book.files.iter().filter(|f| f.kind == crate::format::header::SegmentKind::Main).map(|f| (f.id, f.active)).collect()
}

/// True when every byte the writer's bookkeeping counts as written is synced: no sync pass has work left.
pub fn all_synced(journal: &crate::Journal) -> bool {
    let book = journal.inner.shared.book.lock().unwrap_or_else(|e| e.into_inner());
    book.files.iter().all(|f| f.written == f.synced)
}

/// Threads asleep right now waiting for a synced offset (a trim waiting for its `Trimmed` frame's sync, the
/// reaper). Counted under the lock the sync thread publishes under: once a test sees a waiter, it stays asleep until
/// a later publish.
pub fn synced_offset_waiters(journal: &crate::Journal) -> usize {
    journal.inner.shared.synced.parked.load(std::sync::atomic::Ordering::SeqCst)
}

/// Main spare fills registered and not yet finished (R8): with `Prefill::Explicit`, 1 after an append found no
/// spare ready, until that fill is done.
pub fn pending_main_fills(journal: &crate::Journal) -> usize {
    journal.inner.main_preparer.pending_fills()
}

/// The reap segment ids whose read handles the journal's handle cache holds, in cache order.
pub fn cached_reap_handles(journal: &crate::Journal) -> Vec<u64> {
    journal.inner.read.cached(crate::format::header::SegmentKind::Reap)
}

/// The main segment ids whose read handles the journal's handle cache holds, in cache order.
pub fn cached_main_handles(journal: &crate::Journal) -> Vec<u64> {
    journal.inner.read.cached(crate::format::header::SegmentKind::Main)
}

/// A simulated disk holding a fixture's files (`tests/fixtures/v1/README.md`), in its page cache and on its disk.
///
/// The format is a list of entries, each `name_len u16 | name | file_len u64 | extent_count u32 | (offset u64, len
/// u32, bytes)*`, little-endian; a name ending in `/` is a directory. Every byte outside the extents is zero.
/// Panics on a malformed fixture: this is test-only input.
pub fn load_fixture(bytes: &[u8]) -> std::sync::Arc<crate::storage::SimStorage> {
    let sim = crate::storage::SimStorage::new();
    let rest = std::cell::Cell::new(bytes);
    let take = |n: usize| {
        let (out, tail) = rest.get().split_at(n);
        rest.set(tail);
        out
    };
    let mut dirs = Vec::new();
    while !rest.get().is_empty() {
        let name_len = u16::from_le_bytes(take(2).try_into().unwrap()) as usize;
        let name = std::str::from_utf8(take(name_len)).expect("fixture: a UTF-8 name").to_string();
        let file_len = u64::from_le_bytes(take(8).try_into().unwrap());
        let extents = u32::from_le_bytes(take(4).try_into().unwrap());
        if let Some(dir) = name.strip_suffix('/') {
            assert_eq!((file_len, extents), (0, 0), "fixture: directory {name} with contents");
            sim.create_dir(Path::new(dir)).expect("fixture: create_dir");
            dirs.push(dir.to_string());
            continue;
        }
        let mut content = vec![0u8; usize::try_from(file_len).unwrap()];
        for _ in 0..extents {
            let offset = u64::from_le_bytes(take(8).try_into().unwrap()) as usize;
            let len = u32::from_le_bytes(take(4).try_into().unwrap()) as usize;
            content[offset..offset + len].copy_from_slice(take(len));
        }
        let file = sim.open(Path::new(&name), OpenMode::CreateNew).expect("fixture: create");
        file.write_all_at(&content, 0).expect("fixture: write");
        file.sync_data().expect("fixture: sync");
    }
    // Each directory and its parent, so every name is durable too.
    for dir in &dirs {
        let dir = Path::new(dir);
        for d in [dir.parent().unwrap_or(dir), dir] {
            sim.sync_dir(d).expect("fixture: sync_dir");
        }
    }
    sim
}

/// A valid main frame for [`overwrite_main_frame`].
#[derive(Clone, Copy, Debug)]
pub enum TestFrame<'a> {
    Record {
        generation: u64,
        seq: u64,
        bytes: &'a [u8],
    },
    /// A `Checkpoint` with every field 0. Its frame is as long as a record frame with a 64-byte payload (96 bytes).
    Checkpoint {
        generation: u64,
    },
    /// A `Withdrawn` frame (empty payload, 32 bytes).
    Withdrawn {
        generation: u64,
        seq: u64,
    },
    /// A `ReapRef`. Its frame is as long as every other `ReapRef` frame.
    ReapRef {
        generation: u64,
        seq: u64,
        reap_id: u64,
        offset: u64,
        len: u32,
        expiry: i64,
    },
    /// A `Trimmed { through }` frame (48 bytes) with a zero clock reading.
    Trimmed {
        generation: u64,
        through: u64,
    },
}

/// Test state a running journal cannot make: rewrites the `Checkpoint` or `GenerationStart` frame at `offset` in
/// main segment `segment`, through `storage`, with its `trimmed_through` set to `through` and everything else kept.
/// Panics if no such frame is there.
pub fn set_trimmed_through(
    storage: &dyn Storage,
    dir: &Path,
    segment: u64,
    offset: u64,
    through: u64,
) -> std::io::Result<()> {
    use crate::format::frame::{MainFrame, Payload, PayloadParse, decode_payload, encode_main};
    let salt = read_salt(storage, dir)?;
    let path = dir.join(MAIN_DIR).join(segment_name(segment));
    let file = storage.open(&path, OpenMode::ReadWrite)?;
    let mut head = [0u8; FRAME_HEAD];
    file.read_exact_at(&mut head, offset)?;
    let HeadParse::Frame { kind, len, generation, seq, .. } = parse_head(&head, false) else {
        panic!("no frame at {offset} of segment {segment}");
    };
    let mut payload = vec![0u8; len as usize];
    file.read_exact_at(&mut payload, offset + FRAME_HEAD as u64)?;
    assert!(check_frame(salt, &head, &payload), "a damaged frame at {offset} of segment {segment}");
    let payload = match decode_payload(kind, &payload) {
        PayloadParse::Ok(Payload::Checkpoint(mut s)) => {
            s.trimmed_through = through;
            Payload::Checkpoint(s)
        }
        PayloadParse::Ok(Payload::GenerationStart(mut g)) => {
            g.state.trimmed_through = through;
            Payload::GenerationStart(g)
        }
        _ => panic!("no Checkpoint or GenerationStart at {offset} of segment {segment}"),
    };
    let mut buf = Vec::new();
    encode_main(salt, &MainFrame { generation, seq, payload }, &mut buf);
    file.write_all_at(&buf, offset)
}

/// Test damage that a CRC cannot catch: writes `frame`, encoded with the journal's salt, at `offset` in main
/// segment `segment`, through `storage` (for `SimStorage`, into the page cache). Returns the frame's length.
pub fn overwrite_main_frame(
    storage: &dyn Storage,
    dir: &Path,
    segment: u64,
    offset: u64,
    frame: TestFrame<'_>,
) -> std::io::Result<u64> {
    use crate::format::frame::{CheckpointState, MainFrame, Payload, encode_main};
    let salt = read_salt(storage, dir)?;
    let frame = match frame {
        TestFrame::Record { generation, seq, bytes } => MainFrame { generation, seq, payload: Payload::Record(bytes) },
        TestFrame::Checkpoint { generation } => {
            MainFrame { generation, seq: 0, payload: Payload::Checkpoint(CheckpointState::default()) }
        }
        TestFrame::Withdrawn { generation, seq } => MainFrame { generation, seq, payload: Payload::Withdrawn },
        TestFrame::ReapRef { generation, seq, reap_id, offset, len, expiry } => {
            let r = crate::format::frame::ReapRef { reap_id, offset, len, expiry };
            MainFrame { generation, seq, payload: Payload::ReapRef(r) }
        }
        TestFrame::Trimmed { generation, through } => {
            let t = crate::format::frame::Trimmed { through, clock_reading: 0 };
            MainFrame { generation, seq: 0, payload: Payload::Trimmed(t) }
        }
    };
    let mut buf = Vec::new();
    encode_main(salt, &frame, &mut buf);
    let path = dir.join(MAIN_DIR).join(segment_name(segment));
    storage.open(&path, OpenMode::ReadWrite)?.write_all_at(&buf, offset)?;
    Ok(buf.len() as u64)
}

/// What a [`CountingStorage`] has seen: calls that succeeded, from every thread of every journal that uses it.
#[derive(Default, Debug)]
pub struct StorageCounts {
    /// Bytes of every `write_all_at`.
    pub bytes_written: AtomicU64,
    /// `StorageFile::sync_data` calls.
    pub data_syncs: AtomicU64,
    /// Directory syncs: `sync_dir`, and `open_and_sync_dir` whose sync ran.
    pub dir_syncs: AtomicU64,
}

/// A [`Storage`] that passes every call to another one and counts writes and syncs, for the benchmark's open
/// statistics.
pub struct CountingStorage {
    inner: Arc<dyn Storage>,
    counts: Arc<StorageCounts>,
}

impl CountingStorage {
    /// `inner`, counted. Give the first value to a `TestEnv`'s `storage`; read the second one at any time.
    pub fn wrap(inner: Arc<dyn Storage>) -> (Arc<dyn Storage>, Arc<StorageCounts>) {
        let counts = Arc::new(StorageCounts::default());
        (Arc::new(CountingStorage { inner, counts: counts.clone() }), counts)
    }
}

impl Storage for CountingStorage {
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.inner.create_dir(path)
    }
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn StorageFile>> {
        let inner = self.inner.open(path, mode)?;
        Ok(Arc::new(CountingFile { inner, counts: self.counts.clone() }))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_file(path)
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.inner.list(dir)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.inner.exists(path)
    }
    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        self.inner.is_dir(path)
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.inner.sync_dir(dir)?;
        self.counts.dir_syncs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn open_and_sync_dir(&self, dir: &Path) -> io::Result<io::Result<()>> {
        let r = self.inner.open_and_sync_dir(dir)?;
        if r.is_ok() {
            self.counts.dir_syncs.fetch_add(1, Ordering::Relaxed);
        }
        Ok(r)
    }
    fn try_lock(&self, path: &Path) -> io::Result<Box<dyn LockGuard>> {
        self.inner.try_lock(path)
    }
    fn fs_type(&self, path: &Path) -> Option<String> {
        self.inner.fs_type(path)
    }
}

struct CountingFile {
    inner: Arc<dyn StorageFile>,
    counts: Arc<StorageCounts>,
}

impl StorageFile for CountingFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.inner.read_at(buf, offset)
    }
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.inner.read_exact_at(buf, offset)
    }
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.inner.write_all_at(buf, offset)?;
        self.counts.bytes_written.fetch_add(buf.len() as u64, Ordering::Relaxed);
        Ok(())
    }
    fn sync_data(&self) -> io::Result<()> {
        self.inner.sync_data()?;
        self.counts.data_syncs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn len(&self) -> io::Result<u64> {
        self.inner.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::frame::{
        CheckpointState, FRAME_HEAD, MainFrame, Payload, Reaped, encode_main, encode_reap_body,
    };
    use crate::format::generations::Generations;
    use crate::format::generations::mem::MemStorage;
    use crate::format::header::{Activation, HEADER_LEN, HEADER_VERSION, SegmentHeader, SegmentKind};
    use crate::format::names::{GENERATIONS, MAIN_DIR, REAP_DIR, segment_name, temp_name};
    use crate::storage::OpenMode;

    const SALT: u64 = 0x0123_4567_89ab_cdef;

    /// Writes a segment: header, the given frame bytes, then `zeros` zero bytes.
    fn write_segment(storage: &MemStorage, path: &Path, kind: SegmentKind, id: u64, frames: &[u8], zeros: usize) {
        let header = SegmentHeader {
            version: HEADER_VERSION,
            kind,
            id,
            salt: SALT,
            activation: Some(Activation { generation: 1, first_seq: 1, activated_at: 1, expires_at: 0 }),
        };
        let f = storage.open(path, OpenMode::CreateNew).unwrap();
        f.write_all_at(&header.encode(), 0).unwrap();
        let mut body = frames.to_vec();
        body.resize(frames.len() + zeros, 0);
        f.write_all_at(&body, HEADER_LEN).unwrap();
    }

    fn setup() -> (MemStorage, &'static Path) {
        let storage = MemStorage::default();
        let dir = Path::new("/j");
        storage.create_dir(dir).unwrap();
        storage.create_dir(&dir.join(MAIN_DIR)).unwrap();
        storage.create_dir(&dir.join(REAP_DIR)).unwrap();
        Generations::create(&storage, &dir.join(GENERATIONS), SALT).unwrap();
        (storage, dir)
    }

    #[test]
    fn scan_main_reads_written_frames() {
        let (storage, dir) = setup();
        let main = dir.join(MAIN_DIR);
        let cp = CheckpointState { certified_seq: 3, ..Default::default() };
        let mut seg1 = Vec::new();
        encode_main(SALT, &MainFrame { generation: 1, seq: 0, payload: Payload::Checkpoint(cp) }, &mut seg1);
        let rec_at = HEADER_LEN + seg1.len() as u64;
        encode_main(SALT, &MainFrame { generation: 1, seq: 1, payload: Payload::Record(b"hello") }, &mut seg1);
        let mut seg2 = Vec::new();
        let reaped = Reaped { through: 2, clock_reading: 5 };
        encode_main(SALT, &MainFrame { generation: 1, seq: 0, payload: Payload::Reaped(reaped) }, &mut seg2);
        // After a damaged frame, nothing more in the segment is read.
        let mut bad = Vec::new();
        encode_main(SALT, &MainFrame { generation: 1, seq: 2, payload: Payload::Record(b"bad") }, &mut bad);
        bad[FRAME_HEAD] ^= 1;
        seg2.extend_from_slice(&bad);
        encode_main(SALT, &MainFrame { generation: 1, seq: 3, payload: Payload::Record(b"after") }, &mut seg2);

        // Written out of id order; a temp file is ignored.
        write_segment(&storage, &main.join(segment_name(2)), SegmentKind::Main, 2, &seg2, 64);
        write_segment(&storage, &main.join(segment_name(1)), SegmentKind::Main, 1, &seg1, 64);
        write_segment(&storage, &main.join(temp_name(3)), SegmentKind::Main, 3, &seg1, 64);

        let frames = scan_main(&storage, dir).unwrap();
        let summary: Vec<_> = frames.iter().map(|f| (f.segment, f.offset, f.kind, f.generation, f.seq)).collect();
        assert_eq!(
            summary,
            vec![
                (1, HEADER_LEN, ScannedKind::Checkpoint, 1, 0),
                (1, rec_at, ScannedKind::Record, 1, 1),
                (2, HEADER_LEN, ScannedKind::Reaped, 1, 0),
            ]
        );
        assert_eq!(frames[1].payload, b"hello");
        assert_eq!(frames[0].payload.len(), 64);
        assert_eq!(frames[2].payload.len(), 16);
    }

    #[test]
    fn reap_bodies_reads_valid_bodies() {
        let (storage, dir) = setup();
        let reap = dir.join(REAP_DIR);
        let mut seg = Vec::new();
        encode_reap_body(SALT, 1, 4, b"one", &mut seg);
        encode_reap_body(SALT, 1, 6, b"", &mut seg);
        write_segment(&storage, &reap.join(segment_name(9)), SegmentKind::Reap, 9, &seg, 32);
        let mut seg = Vec::new();
        encode_reap_body(SALT ^ 1, 1, 7, b"wrong salt", &mut seg);
        write_segment(&storage, &reap.join(segment_name(11)), SegmentKind::Reap, 11, &seg, 0);
        assert_eq!(reap_bodies(&storage, dir).unwrap(), vec![(9, 1, 4, b"one".to_vec()), (9, 1, 6, vec![])]);
    }

    #[test]
    fn cached_main_handles_lists_the_main_segments_a_read_opened() {
        use crate::{Class, Journal, Limits, Options, Start, TestEnv};
        let (env, _sim, _clock) = TestEnv::sim(5);
        let options = Options { segment_size: 1 << 20, max_record: 512 << 10, ..Options::default() };
        let journal = Journal::open_with("/j", options, &env).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        // Three records of 400 KiB: the third rolls over into segment 2.
        for i in 0..3u8 {
            rt.block_on(journal.append(vec![i; 400 << 10], Class::Durable)).unwrap();
        }
        assert_eq!(cached_main_handles(&journal), Vec::<u64>::new());
        let batch = journal.read(Start::Beginning, Limits::default()).unwrap();
        assert_eq!(batch.records.len(), 3);
        let mut cached = cached_main_handles(&journal);
        cached.sort_unstable();
        assert_eq!(cached, vec![1, 2]);
        assert_eq!(cached_reap_handles(&journal), Vec::<u64>::new());
        rt.block_on(journal.close()).unwrap();
        env.threads.wait_all_exited();
    }
}
